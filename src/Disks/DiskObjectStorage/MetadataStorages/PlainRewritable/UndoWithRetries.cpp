#include <Disks/DiskObjectStorage/MetadataStorages/PlainRewritable/UndoWithRetries.h>

#include <Common/DynamicDelay.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>

#include <base/sleep.h>
#include <base/types.h>

#include <algorithm>
#include <tuple>

namespace ProfileEvents
{
    extern const Event DiskPlainRewritableUndoStageRetries;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int CORRUPTED_DATA;
    extern const int READONLY;
    extern const int ABORTED;
}

namespace
{

/// A stage fails because object storage is unavailable, so the pause grows until the retries cost nothing.
constexpr double FIRST_PAUSE_MS = 100;
constexpr double MAX_PAUSE_MS = 5000;
constexpr double PAUSE_FACTOR = 2;
/// Every transaction that object storage is failing right now retries on the same schedule, so each pause is spread to
/// keep them from coming back at the same moment.
constexpr Int64 MAX_JITTER_MS = 100;

/// See `UndoFence::Scope`.
thread_local UndoFence * current_undo_fence = nullptr;

}

void UndoFence::add(SharedPathWriterPtr writer)
{
    const UInt64 epoch = writer->getEpoch();
    entries.push_back(Entry{.writer = std::move(writer), .epoch = epoch});
}

void UndoFence::addSharedPath(std::string path)
{
    if (std::ranges::find(shared_paths, path) == shared_paths.end())
        shared_paths.push_back(std::move(path));
}

UndoFence * UndoFence::getOfCurrentTransactionForSharedDirectory(std::string_view normalized_directory)
{
    if (!current_undo_fence)
        return nullptr;

    for (const auto & prefix : current_undo_fence->shared_paths)
    {
        if (prefix.empty()
            || (normalized_directory.starts_with(prefix)
                && (normalized_directory.size() == prefix.size() || normalized_directory[prefix.size()] == '/')))
            return current_undo_fence;
    }

    return nullptr;
}

/// Both checks are on the paths, not on the writers: a path can be declared without a writer, and then this server is
/// taken as the writer at any time, but another server may still have written there. Otherwise a stage of an `undo`
/// that throws `ABORTED` because the stored state differs would be repeated for as long as it differs.
void UndoFence::onDirectoryRename()
{
    if (!shared_paths.empty())
        renamed_directory = true;
}

void UndoFence::onStoredStateDiffers()
{
    if (shared_paths.empty())
        return;

    stored_state_differs = true;
    std::ignore = mayUndo();
}

bool UndoFence::isWriterOfSharedPaths() const
{
    return std::ranges::all_of(entries, [](const Entry & entry) { return entry.writer->isWriterInEpoch(entry.epoch); });
}

bool UndoFence::mayUndo()
{
    if (refused)
        return false;

    refused = renamed_directory || stored_state_differs
        || std::ranges::any_of(entries, [](const Entry & entry) { return !entry.writer->isWriterInEpoch(entry.epoch); });

    if (!refused)
        return true;

    /// Every path that the transaction changes: what is stored there may differ from the memory of this server now.
    for (const auto & entry : entries)
        entry.writer->onRollbackAbandoned(entry.epoch);

    return false;
}

std::string_view UndoFence::getReasonOfRefusal() const
{
    if (renamed_directory)
        return "it has sent a request that renames a directory under a path that this server shares with other servers, "
            "and another server may have taken the directory under its new name";

    if (stored_state_differs)
        return "a directory under a path that this server shares with other servers is stored under another name "
            "than the one that this server has in memory, so another server has written there";

    return "this server is no longer the one that writes under a path that it shares with other servers";
}

UndoFence::Scope::Scope(UndoFence & fence)
    : previous(current_undo_fence)
{
    current_undo_fence = &fence;
}

UndoFence::Scope::~Scope()
{
    current_undo_fence = previous;
}

namespace
{

/// `throw_if_refused` runs before every attempt: what it throws is not a failure of the stage, so it is thrown past
/// the retries.
void repeatStage(
    const LoggerPtr & log,
    std::string_view description,
    const std::function<void()> & stage,
    const std::function<void()> & throw_if_refused,
    bool is_undo)
{
    DynamicDelay pause;
    pause.setConfiguration(FIRST_PAUSE_MS, MAX_PAUSE_MS, PAUSE_FACTOR);

    for (size_t attempt = 1;; ++attempt)
    {
        throw_if_refused();

        try
        {
            stage();
            return;
        }
        catch (...)
        {
            /// A logical error says that an invariant of this code does not hold, corrupted data says that the blob
            /// the stage restores is gone, and a read-only object storage refuses every write it is ever asked for.
            /// Repeating the stage repairs none of them. A stage that finishes a change throws `ABORTED` when another
            /// server has changed what it has to write over, and that does not change either.
            const int code = getCurrentExceptionCode();
            if (code == ErrorCodes::LOGICAL_ERROR || code == ErrorCodes::CORRUPTED_DATA || code == ErrorCodes::READONLY
                || (!is_undo && code == ErrorCodes::ABORTED))
                throw;

            if (is_undo)
                ProfileEvents::increment(ProfileEvents::DiskPlainRewritableUndoStageRetries);
            tryLogCurrentException(log, fmt::format("Attempt {} to {} failed", attempt, description));

            sleepForMilliseconds(pause.getCurrentDelayWithJitter(0, MAX_JITTER_MS));
            pause.up();
        }
    }
}

}

void undoWithRetries(const LoggerPtr & log, std::string_view description, const std::function<void()> & stage)
{
    repeatStage(log, description, stage, [&]
    {
        if (current_undo_fence && !current_undo_fence->mayUndo())
            throw Exception(
                ErrorCodes::ABORTED,
                "Not going to {}: what the failed transaction changed in the object storage is left as it is, because {}",
                description,
                current_undo_fence->getReasonOfRefusal());
    }, /*is_undo=*/ true);
}

void finishWithRetries(const LoggerPtr & log, std::string_view description, const std::function<void()> & stage)
{
    repeatStage(log, description, stage, [&]
    {
        if (current_undo_fence && !current_undo_fence->isWriterOfSharedPaths())
            throw Exception(
                ErrorCodes::ABORTED,
                "Not going to {}: this server is no longer the one that writes under a path that it shares with other servers, "
                "so what the transaction has changed in the object storage is left as it is",
                description);
    }, /*is_undo=*/ false);
}

}
