#include <algorithm>
#include <chrono>
#include <exception>
#include <filesystem>
#include <mutex>
#include <optional>
#include <ranges>
#include <variant>
#include <vector>
#include <fcntl.h>
#include <Coordination/Changelog.h>
#include <Coordination/ChangelogPrefiller.h>
#include <Coordination/Keeper4LWInfo.h>
#include <Coordination/KeeperContext.h>
#include <Coordination/CoordinationSettings.h>
#include <Coordination/KeeperCommon.h>
#include <Disks/DiskLocal.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>
#include <IO/ZstdDeflatingAppendableWriteBuffer.h>
#include <IO/ZstdInflatingReadBuffer.h>
#include <base/errnoToString.h>
#include <base/EnumReflection.h>
#include <base/scope_guard.h>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/trim.hpp>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/SipHash.h>
#include <Common/memory.h>
#include <Common/filesystemHelpers.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/logger_useful.h>
#include <Common/ThreadPool.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/VectorWithMemoryTracking.h>
#include <libnuraft/log_val_type.hxx>
#include <libnuraft/log_entry.hxx>
#include <libnuraft/raft_server.hxx>

namespace ProfileEvents
{
    extern const Event KeeperLogsEntryReadFromLatestCache;
    extern const Event KeeperLogsEntryReadFromFile;
    extern const Event KeeperLogsReadAheadFillReopens;
    extern const Event KeeperLogsReadAheadFillDecodedEntries;
    extern const Event KeeperLogsReadAheadCursorsInstalled;
    extern const Event KeeperLogsReadAheadPlanEpochMismatches;
    extern const Event KeeperLogsReadAheadScheduleRejected;
    extern const Event KeeperLogsReadAheadReadersCreated;
    extern const Event KeeperLogsReadAheadTimeoutFallbacks;
    extern const Event KeeperLogsEntryReadFromCommitReadAhead;
    extern const Event KeeperChangelogWrittenBytes;
    extern const Event KeeperChangelogFileSyncMicroseconds;
    extern const Event KeeperChangelogCompactions;
    extern const Event KeeperChangelogCompactMicroseconds;
    extern const Event KeeperChangelogStartupReadMicroseconds;
    extern const Event KeeperChangelogStartupStitchMicroseconds;
    extern const Event KeeperChangelogStartupReadEntries;
    extern const Event KeeperChangelogStartupReadBytes;
    extern const Event KeeperChangelogZeroTailTruncations;
    extern const Event DirectorySync;
    extern const Event DirectorySyncElapsedMicroseconds;
}

namespace CurrentMetrics
{
    extern const Metric KeeperChangelogReadAheadThreads;
    extern const Metric KeeperChangelogReadAheadThreadsActive;
    extern const Metric KeeperChangelogReadAheadThreadsScheduled;
    extern const Metric KeeperChangelogStartupReadThreads;
    extern const Metric KeeperChangelogStartupReadThreadsActive;
    extern const Metric KeeperChangelogStartupReadThreadsScheduled;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int CORRUPTED_DATA;
    extern const int UNKNOWN_FORMAT_VERSION;
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int SYSTEM_ERROR;
    extern const int FAULT_INJECTED;
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_FSYNC;
    extern const int CANNOT_READ_ALL_DATA;
}

namespace FailPoints
{
    extern const char keeper_changelog_read_plan_resolved[];
    extern const char keeper_changelog_removed_from_disk_set[];
    extern const char keeper_changelog_readahead_fill_wedge[];
    extern const char keeper_changelog_readahead_serve_wait[];
    extern const char keeper_changelog_readahead_park_armed[];
    extern const char keeper_changelog_readahead_pre_drain[];
    extern const char keeper_changelog_readahead_fill_exception[];
    extern const char keeper_changelog_preallocate_no_space[];
    extern const char keeper_changelog_write_thread_before_append[];
    extern const char keeper_changelog_zero_tail_truncate_error[];
    extern const char keeper_changelog_finalize_truncate_error[];
}

namespace
{

KeeperMoveResult moveChangelogBetweenDisks(
    DiskPtr disk_from,
    ChangelogFileDescriptionPtr description,
    DiskPtr disk_to,
    const std::string & path_to,
    const KeeperContextPtr & keeper_context)
{
    auto path_from = description->path;
    const auto move_result = moveFileBetweenDisks(
        disk_from,
        path_from,
        disk_to,
        path_to,
        [&]
        {
            /// a different thread could be trying to read from the file
            /// we should make sure the source disk contains the file while read is in progress
            description->withWriteLock(
                [&]
                {
                    description->disk = disk_to;
                    description->path = path_to;
                });
            return true;
        },
        getLogger("Changelog"),
        keeper_context);

    if (!move_result)
        LOG_WARNING(
            getLogger("Changelog"),
            "Failed to move changelog {} from disk {} to {} on disk {} at stage {}; keeping it at {} on disk {}",
            path_from,
            disk_from->getName(),
            path_to,
            disk_to->getName(),
            magic_enum::enum_name(move_result.error()),
            description->path,
            description->disk->getName());
    return move_result;
}

/// Move a changelog to `disk_to` before appending to it. When the move fails, the writer continues on
/// the source, so no file at the destination may survive: restart would select it, either because it
/// matches its move marker or by disk precedence, and lose the entries appended to the source. This
/// includes a destination that existed before the move: a move that failed to synchronize its marker
/// may still have published a marker it matches. The caller archives a retained recovery copy at the
/// destination before the move, so the file removed here is never the only copy of its entries.
/// Throws if the destination cannot be removed.
/// Throws if the source disk is not local: appending to it is supported only for `DiskLocal`. Then the
/// destination is kept: nothing is appended to the source, so it cannot lose entries.
/// Returns the source when the destination was published but the source could not be removed. The
/// caller must retire it before appending: it is a stale copy of the range that would compete with
/// the appended changelog on restart, and win once a rotation renames the appended one.
std::optional<std::pair<DiskPtr, std::string>> moveChangelogBetweenDisksForAppend(
    DiskPtr disk_from,
    ChangelogFileDescriptionPtr description,
    DiskPtr disk_to,
    const KeeperContextPtr & keeper_context)
{
    const auto path_to = description->path;
    const auto move_result = moveChangelogBetweenDisks(disk_from, description, disk_to, path_to, keeper_context);
    if (move_result)
        return std::nullopt;

    switch (move_result.error())
    {
        case KeeperMoveError::DestinationPublishedSourceRemovalFailed:
            /// The description already points to the destination.
            return std::make_pair(std::move(disk_from), path_to);
        case KeeperMoveError::FailedBeforeMarkerPublication:
            /// Nothing was copied, but a preexisting destination may match a marker that was written
            /// before its synchronization failed.
        case KeeperMoveError::MarkerPublishedCopyNotCompleted:
        case KeeperMoveError::CopyCompletedDestinationValidationFailed:
        case KeeperMoveError::MarkerRemovalFailed:
        case KeeperMoveError::CallbackRejectedOrThrew:
            break;
    }

    chassert(description->disk != disk_to);
    /// An append to object storage publishes its metadata only on finalization, so `sync` does not
    /// make the appended entries durable. Also, `ChangelogWriter` knows the initial size of the file
    /// only for `WriteBufferFromFile`, so the offsets of appended entries would be wrong, and reading
    /// them after they are evicted from the latest cache would return other entries.
    if (dynamic_cast<const DiskLocal *>(description->disk.get()) == nullptr)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot move changelog {} from disk {} to disk {}, and cannot append to it on disk {} because the disk is not of type "
            "DiskLocal",
            description->path,
            description->disk->getName(),
            disk_to->getName(),
            description->disk->getName());

    if (disk_to->existsFile(path_to))
    {
        LOG_WARNING(
            getLogger("Changelog"),
            "Removing unpublished copy {} of changelog {} from disk {} before appending to it on disk {}",
            path_to,
            description->path,
            disk_to->getName(),
            description->disk->getName());
    }
    /// A leftover move marker without its destination is an orphan that startup removes.
    removeKeeperFileIfExists(disk_to, path_to);
    return std::nullopt;
}

/// A recovery copy for the source of a changelog that was moved to another disk, but whose source
/// could not be removed. It is a stale copy of the range that must be retired with the range.
ChangelogFileDescriptionPtr makeLeftoverSourceCopy(const ChangelogFileDescription & description, DiskPtr disk, std::string path)
{
    auto copy = std::make_shared<ChangelogFileDescription>();
    copy->prefix = description.prefix;
    copy->from_log_index = description.from_log_index;
    copy->to_log_index = description.to_log_index;
    copy->extension = description.extension;
    copy->is_compressed = description.is_compressed;
    copy->disk = std::move(disk);
    copy->path = std::move(path);
    /// The move unlinks the source before it synchronizes the parent directory, so a failure of the
    /// synchronization leaves no file to remove.
    copy->may_be_absent = true;
    return copy;
}

constexpr auto DEFAULT_PREFIX = "changelog";

/// Size of a record header on disk: checksum, version, index, term, value type and blob size.
constexpr size_t CHANGELOG_RECORD_HEADER_BYTES
    = sizeof(Checksum) + sizeof(ChangelogVersion) + sizeof(uint64_t) + sizeof(uint64_t) + sizeof(int32_t) + sizeof(uint64_t);
static_assert(CHANGELOG_RECORD_HEADER_BYTES == 37);

bool isChangelogGapCoveredBySnapshot(uint64_t next_from_log_index, uint64_t last_commited_log_index)
{
    chassert(next_from_log_index > 0);
    return next_from_log_index - 1 <= last_commited_log_index;
}

/// Whether a retained recovery copy is the same file as the registered changelog of its range.
/// Recovery copies are never moved, so only the registered changelog needs the lock.
bool aliasesChangelog(const ChangelogFileDescription & recovery_copy, ChangelogFileDescription & registered)
{
    return registered.withReadLock([&] { return registered.disk == recovery_copy.disk && registered.path == recovery_copy.path; });
}

struct RemoveChangelog
{
    /// Set when removing a retained recovery copy: the registered changelog of the same range.
    ChangelogFileDescriptionPtr registered;
};

struct MoveChangelog
{
    std::string new_path;
    DiskPtr new_disk;
};

}

Checksum computeRecordChecksum(const ChangelogRecord & record)
{
    SipHash hash;
    hash.update(record.header.version);
    hash.update(record.header.index);
    hash.update(record.header.term);
    hash.update(record.header.value_type);
    hash.update(record.header.blob_size);
    if (record.header.blob_size != 0)
        hash.update(reinterpret_cast<char *>(record.blob->data_begin()), record.blob->size());
    return hash.get64();
}

using ChangelogFileOperationVariant = std::variant<RemoveChangelog, MoveChangelog>;

struct ChangelogFileOperation
{
    explicit ChangelogFileOperation(ChangelogFileDescriptionPtr changelog_, ChangelogFileOperationVariant operation_)
        : changelog(std::move(changelog_))
        , operation(std::move(operation_))
    {}

    ChangelogFileDescriptionPtr changelog;
    ChangelogFileOperationVariant operation;
    std::atomic<bool> done = false;

    void setError(const std::exception_ptr & e)
    {
        if (!e)
            return;
        std::lock_guard lock(error_mutex);
        if (!error)
            error = e;
    }

    std::exception_ptr getError() const
    {
        std::lock_guard lock(error_mutex);
        return error;
    }

private:
    mutable std::mutex error_mutex;
    std::exception_ptr error;
};

void ChangelogFileDescription::waitAllAsyncOperations()
{
    for (const auto & op : file_operations)
    {
        if (auto op_locked = op.lock())
        {
            op_locked->done.wait(false);
            if (auto error = op_locked->getError())
                std::rethrow_exception(error);
        }
    }

    file_operations.clear();

    std::exception_ptr error;
    {
        std::lock_guard lock(move_error_mutex);
        error = move_error;
    }
    if (error)
        std::rethrow_exception(error);
}

void ChangelogFileDescription::setMoveError(std::exception_ptr e)
{
    if (!e)
        return;
    std::lock_guard lock(move_error_mutex);
    if (!move_error)
        move_error = e;
}

void ChangelogFileDescription::ValidRuns::addLocatedRecord(uint64_t index, size_t position, size_t size_in_file)
{
    /// Backwards means re-locating an already-located index -- a bug. Fail fast.
    if (!runs.empty() && index < end_index)
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "Valid-run metadata: located record moves backwards (index {}, already located up to {})", index, end_index);
    /// A forward gap is legitimate (compaction drops pending locations before refreshCache folds them);
    /// any gap starts a fresh run. Reads clip to retained_start, so skipped indices are never queried.
    const bool extends_last_run = !runs.empty() && index == end_index && position == end_position;
    if (!extends_last_run)
        runs.push_back(Run{.start_position = position, .first_index = index});
    end_index = index + 1;
    end_position = position + size_in_file;
}

void ChangelogFileDescription::ValidRuns::truncateAt(uint64_t index, size_t new_end_position)
{
    while (!runs.empty() && runs.back().first_index >= index)
        runs.pop_back();
    if (runs.empty())
    {
        end_index = 0;
        end_position = 0;
        return;
    }
    end_index = index;
    end_position = new_end_position;
}

void ChangelogFileDescription::ValidRuns::clear()
{
    runs.clear();
    end_index = 0;
    end_position = 0;
}

std::string Changelog::formatChangelogPath(const std::string & name_prefix, uint64_t from_index, uint64_t to_index, const std::string & extension)
{
    return fmt::format("{}_{}_{}.{}", name_prefix, from_index, to_index, extension);
}

namespace
{

/// Throws on failure, unlike the `getDirectorySyncGuard` destructor.
void syncParentDirectory(const DiskPtr & disk, const std::string & file_path)
{
    const auto * local_disk = dynamic_cast<const DiskLocal *>(disk.get());
    if (!local_disk)
        return;

    const std::string directory = (fs::path(local_disk->getPath()) / file_path).parent_path().string();
    int fd = ::open(directory.c_str(), O_RDONLY | O_CLOEXEC);
    if (fd == -1)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_OPEN_FILE, directory, "Cannot open directory {}", directory);
    SCOPE_EXIT({ [[maybe_unused]] int err = ::close(fd); });

    ProfileEvents::increment(ProfileEvents::DirectorySync);
    Stopwatch watch;
    if (::fsync(fd) == -1)
        ErrnoException::throwFromPath(ErrorCodes::CANNOT_FSYNC, directory, "Cannot fsync directory {}", directory);
    ProfileEvents::increment(ProfileEvents::DirectorySyncElapsedMicroseconds, watch.elapsedMicroseconds());
}

}

/// Appendable log writer
/// New file on disk will be created when:
/// - we have already "rotation_interval" amount of logs in a single file
/// - maximum log file size is reached
/// At least 1 log record should be contained in each log
class ChangelogWriter
{
    using MoveChangelogCallback = std::function<void(ChangelogFileDescriptionPtr, std::string, DiskPtr)>;
public:
    ChangelogWriter(
        std::map<uint64_t, ChangelogFileDescriptionPtr> & existing_changelogs_,
        LogEntryStorage & entry_storage_,
        KeeperContextPtr keeper_context_,
        LogFileSettings log_file_settings_,
        MoveChangelogCallback move_changelog_cb_)
        : existing_changelogs(existing_changelogs_)
        , entry_storage(entry_storage_)
        , log_file_settings(log_file_settings_)
        , keeper_context(std::move(keeper_context_))
        , log(getLogger("Changelog"))
        , move_changelog_cb(std::move(move_changelog_cb_))
    {
        /// All gates of the prefill (see `ChangelogPrefiller`). If one is closed, there is no thread and no spare file.
        /// `force_sync` is not a gate: without it the prefill is safe, but it does not help, as there is no `fsync` to make faster.
        if (!log_file_settings.prefill_next_file)
            return;

#ifndef OS_LINUX
        LOG_INFO(log, "Prefill of the next changelog file is disabled: it is supported on Linux only");
#else
        const auto * local_disk = dynamic_cast<const DiskLocal *>(getLatestLogDisk().get());
        if (!local_disk)
        {
            LOG_INFO(log, "Prefill of the next changelog file is disabled: the latest log disk is not a local disk");
            return;
        }

        if (log_file_settings.max_size == 0)
        {
            LOG_INFO(log, "Prefill of the next changelog file is disabled: max_log_file_size is 0, the files are not preallocated");
            return;
        }

        if (log_file_settings.compress_logs)
        {
            /// A new file has the encoding of the setting. Zeros before the first record of a compressed file are not
            /// read as nothing: after an unclosed zstd frame they decode as empty blocks and misalign the next append.
            LOG_INFO(log, "Prefill of the next changelog file is disabled: compress_logs is on");
            return;
        }

        /// The sizes of the finished files give the size of the first spare. The newest file is skipped when there is an older
        /// one: after a crash it still has the zeros of its spare, and after a close without records it has 0 bytes. The thread
        /// starts to prepare the spare at once, while the startup read goes on.
        std::optional<size_t> last_file_size;
        constexpr size_t files_to_measure = 4;
        auto it = existing_changelogs.rbegin();
        if (existing_changelogs.size() > 1)
            ++it;
        for (size_t measured = 0; it != existing_changelogs.rend() && measured < files_to_measure; ++it, ++measured)
        {
            const auto & file = *it->second;
            if (file.disk->existsFile(file.path))
                last_file_size = std::max<size_t>(last_file_size.value_or(0), file.disk->getFileSize(file.path));
        }

        prefiller = std::make_unique<ChangelogPrefiller>(
            local_disk->getPath(), log_file_settings.max_size, log_file_settings.overallocate_size, last_file_size);
#endif
    }

    /// The start of the changelog: waits for the first spare, for a bounded time, and returns whether it is ready. The wait is bounded
    /// because a startup waits (writing the zeros of a spare takes a time that depends on the disk), and the usual way is always
    /// possible. Only the start waits: a rotation at run time never does, the writer is on the commit path of requests.
    bool waitForPrefilledFile()
    {
#ifdef OS_LINUX
        return prefiller && prefiller->waitForSpare(std::chrono::milliseconds(log_file_settings.prefill_startup_wait_ms));
#else
        return false;
#endif
    }

    /// The start has no spare and continues the last file: counts it, and asks for a spare.
    void noteNoPrefilledFile()
    {
#ifdef OS_LINUX
        if (prefiller)
            prefiller->noteNotReady();
#endif
    }

    /// For tests: a prefilled file is ready for the next rotation.
    bool isPrefilledFileReady() const
    {
#ifdef OS_LINUX
        return prefiller && prefiller->isReady();
#else
        return false;
#endif
    }

    void setFile(ChangelogFileDescriptionPtr file_description, WriteMode mode)
    {
        auto disk = getDisk();

        try
        {
            if (mode == WriteMode::Append && file_description->expectedEntriesCountInLog() != log_file_settings.rotate_interval)
                LOG_TRACE(
                    log,
                    "Looks like rotate_logs_interval was changed, current {}, expected entries in last log {}",
                    log_file_settings.rotate_interval,
                    file_description->expectedEntriesCountInLog());

            // we have a file we need to finalize first
            if (tryGetFileBaseBuffer() && prealloc_done)
            {
                chassert(current_file_description);
                // if we wrote at least 1 log in the log file we can rename the file to reflect correctly the
                // contained logs
                // file can be deleted from disk earlier by compaction
                if (current_file_description->marked_as_deleted)
                {
                    LOG_WARNING(log, "Log {} is already deleted", current_file_description->path);
                    prealloc_done = false;
                    cancelCurrentFile();
                }
                else
                {
                    finalizeCurrentFile();

                    auto log_disk = current_file_description->disk;
                    const auto & path = current_file_description->path;
                    std::string new_path = path;
                    if (last_index_written && *last_index_written != current_file_description->to_log_index)
                    {
                        new_path = Changelog::formatChangelogPath(
                            current_file_description->prefix,
                            current_file_description->from_log_index,
                            *last_index_written,
                            current_file_description->extension);

                        current_file_description->to_log_index = *last_index_written;
                    }

                    if (move_changelog_cb)
                        move_changelog_cb(current_file_description, std::move(new_path), disk);
                }
            }
            else
            {
                cancelCurrentFile();
            }

            auto file_disk = file_description->disk;
            chassert(file_disk);
            current_file_prefilled = false;
#ifdef OS_LINUX
            /// A new segment takes the spare, if one is ready: no rotation waits for it. A file that exists is opened as before.
            /// `flush` syncs the directory (`directory_sync_pending`) before the first records are durable, so a crash before that
            /// leaves at most a `tmp_` spare with no acknowledged record, which the next start removes.
            /// The spare is on the latest log disk, so only a file on that disk can take it.
            std::optional<std::string> prefilled_path;
            if (prefiller && mode == WriteMode::Rewrite && file_disk == getLatestLogDisk() && !file_disk->existsFile(file_description->path))
                prefilled_path = prefiller->take(file_description->path);
            current_file_prefilled = prefilled_path.has_value();

            if (prefilled_path)
                /// Not `O_TRUNC`, and not `O_APPEND`: the file has zeros from the spare, and the records are written over them from 0
                file_buf = std::make_unique<WriteBufferFromFile>(*prefilled_path, DBMS_DEFAULT_BUFFER_SIZE, O_WRONLY | O_CLOEXEC);
            else
#endif
                file_buf = file_disk->writeFile(file_description->path, DBMS_DEFAULT_BUFFER_SIZE, mode);
            chassert(file_buf);
            /// Record positions are offsets in the file as the disk reads it.
            /// A rewritten file starts empty, and object storage reports its old size until finalize.
            initial_file_size = mode == WriteMode::Append && file_disk->existsFile(file_description->path)
                ? file_disk->getFileSize(file_description->path) : 0;

            last_index_written.reset();
            current_file_description = std::move(file_description);
            directory_sync_pending = log_file_settings.force_sync;

            /// A reader decodes a changelog according to its extension, so the file keeps its encoding:
            /// only a new file follows `compress_logs`, see `rotate`.
            if (current_file_description->is_compressed)
                compressed_buffer = std::make_unique<ZstdDeflatingAppendableWriteBuffer>(
                    std::move(file_buf),
                    /* compression level = */ 3,
                    /* append_to_existing_file_ = */ mode == WriteMode::Append,
                    [file_disk, path = current_file_description->path, read_settings = getReadSettings()]
                    { return file_disk->readFile(path, read_settings); });

            prealloc_done = false;
        }
        catch (...)
        {
            tryLogCurrentException(log, "While setting new changelog file");
            throw;
        }
    }

    /// There is bug when compressed_buffer has value, file_buf's ownership transfer to compressed_buffer
    bool isFileSet() const { return compressed_buffer != nullptr || file_buf != nullptr; }

    ChangelogFileDescriptionPtr getCurrentFileDescription() const { return current_file_description; }

    bool appendRecord(ChangelogRecord && record)
    {
        const auto * file_buffer = tryGetFileBaseBuffer();
        if (!file_buffer || !current_file_description)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Log writer wasn't initialized for any file");

        chassert(record.header.index - getStartIndex() <= current_file_description->expectedEntriesCountInLog());
        // check if log file reached the limit for amount of records it can contain
        if (record.header.index - getStartIndex() == current_file_description->expectedEntriesCountInLog())
        {
            rotate(record.header.index);
        }
        else
        {
            // writing at least 1 log is requirement - we don't want empty log files
            // we use count() that can be unreliable for more complex WriteBuffers, so we should be careful if we change the type of it in the future
            const bool log_too_big = record.header.index != getStartIndex() && log_file_settings.max_size != 0
                && initial_file_size + file_buffer->count() > log_file_settings.max_size;

            if (log_too_big)
            {
                LOG_TRACE(log, "Log file reached maximum allowed size ({} bytes), creating new log file", log_file_settings.max_size);
                rotate(record.header.index);
            }
        }

        if (!prealloc_done) [[unlikely]]
        {
            tryPreallocateForFile();

            if (!prealloc_done)
                return false;
        }

        auto & write_buffer = getBuffer();
        const size_t bytes_before = write_buffer.count();

        auto current_position = initial_file_size + write_buffer.count();
        writeIntBinary(computeRecordChecksum(record), write_buffer);

        writeIntBinary(record.header.version, write_buffer);

        writeIntBinary(record.header.index, write_buffer);
        writeIntBinary(record.header.term, write_buffer);
        writeIntBinary(record.header.value_type, write_buffer);
        writeIntBinary(record.header.blob_size, write_buffer);

        if (record.header.blob_size != 0)
            write_buffer.write(reinterpret_cast<char *>(record.blob->data_begin()), record.blob->size());

        if (compressed_buffer)
        {
            /// Flush compressed data to file buffer
            compressed_buffer->next();
        }
        else
        {
            unflushed_indices_with_log_location.emplace_back(
                record.header.index,
                LogLocation{
                    .file_description = current_file_description,
                    .position = current_position,
                    .size_in_file = initial_file_size + write_buffer.count() - current_position});
        }

        chassert(!last_index_written || *last_index_written >= record.header.index || *last_index_written == record.header.index - 1);
        last_index_written = record.header.index;

        const size_t bytes_written = write_buffer.count() - bytes_before;
        ProfileEvents::increment(ProfileEvents::KeeperChangelogWrittenBytes, bytes_written);

        return true;
    }

    void flush()
    {
        auto * file_buffer = tryGetFileBaseBuffer();
        if (file_buffer)
        {
            /// Fsync file system if needed
            if (log_file_settings.force_sync)
            {
                Stopwatch watch;

                file_buffer->sync();

                if (!compressed_buffer)
                    ProfileEvents::increment(ProfileEvents::KeeperChangelogFileSyncMicroseconds, watch.elapsedMicroseconds());

                if (directory_sync_pending)
                {
                    syncParentDirectory(current_file_description->disk, current_file_description->path);
                    directory_sync_pending = false;
                }
            }
            else
            {
                file_buffer->next();
                /// The buffer of `DiskEncrypted` only encrypts into the buffer of the file it wraps.
                if (auto * decorator = dynamic_cast<WriteBufferDecorator<WriteBufferFromFileBase> *>(file_buffer))
                    decorator->getNestedBuffer()->next();
            }
        }
        entry_storage.addLogLocations(std::move(unflushed_indices_with_log_location));
        unflushed_indices_with_log_location.clear();
    }

    uint64_t getStartIndex() const
    {
        chassert(current_file_description);
        return current_file_description->from_log_index;
    }

    void rotate(uint64_t new_start_log_index)
    {
        /// Start new one
        auto new_description = std::make_shared<ChangelogFileDescription>();
        new_description->prefix = DEFAULT_PREFIX;
        new_description->from_log_index = new_start_log_index;
        new_description->to_log_index = new_start_log_index + log_file_settings.rotate_interval - 1;
        new_description->extension = "bin";
        new_description->disk = getLatestLogDisk();
        new_description->is_compressed = log_file_settings.compress_logs;

        if (log_file_settings.compress_logs)
            new_description->extension += "." + toContentEncodingName(CompressionMethod::Zstd);

        new_description->path = Changelog::formatChangelogPath(
            new_description->prefix,
            new_start_log_index,
            new_start_log_index + log_file_settings.rotate_interval - 1,
            new_description->extension);

        LOG_TRACE(log, "Starting new changelog {}", new_description->path);
        auto [it, inserted] = existing_changelogs.insert(std::make_pair(new_start_log_index, std::move(new_description)));
        if (!inserted)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Cannot start a new changelog at index {}, the changelog {} already starts there",
                new_start_log_index,
                it->second->path);

        setFile(it->second, WriteMode::Rewrite);
    }

    void finalize()
    {
        if (isFileSet() && prealloc_done)
            finalizeCurrentFile();
        else
            cancelCurrentFile();
    }

private:
    void finalizeCurrentFile()
    {
        chassert(prealloc_done);

        chassert(current_file_description);
        // compact can delete the file and we don't need to do anything
        chassert(!current_file_description->marked_as_deleted);

        if (compressed_buffer)
            compressed_buffer->finalize();

        flush();

        if (file_buf)
            file_buf->finalize();

        const auto * file_buffer = tryGetFileBuffer();

        if (log_file_settings.max_size != 0 && file_buffer)
        {
            const size_t file_size = initial_file_size + file_buffer->count();

#ifdef OS_LINUX
            if (prefiller)
                prefiller->setLastFileSize(file_size);
#endif

            /// Cuts the preallocated size, and the zeros of a prefilled file, after the last record
            if (truncateFile(file_buffer->getFD(), file_size) != 0)
            {
                LOG_WARNING(log, "Could not ftruncate file. Error: {}, errno: {}", errnoToString(), errno);

                /// The zeros of a prefilled file stay: nothing may append after them, as the next start stops reading there.
                if (current_file_prefilled)
                    current_file_description->broken_at_end = true;
            }
        }

        compressed_buffer.reset();
        file_buf.reset();
    }

    void cancelCurrentFile()
    {
        /// A prefilled file that got no record is all zeros: cut them off, or the file keeps them for ever. A file that is deleted
        /// (by compaction) is removed anyway. If this fails, the zeros stay, and nothing may append after them: broken at end.
        if (current_file_prefilled && current_file_description && !current_file_description->marked_as_deleted)
        {
            const auto * file_buffer = tryGetFileBuffer();
            if (file_buffer && truncateFile(file_buffer->getFD(), 0) != 0)
            {
                LOG_WARNING(
                    log, "Could not ftruncate the prefilled file that has no records. Error: {}, errno: {}", errnoToString(), errno);
                current_file_description->broken_at_end = true;
            }
        }
        current_file_prefilled = false;

        if (compressed_buffer)
            compressed_buffer->cancel();

        if (file_buf)
            file_buf->cancel();

        compressed_buffer.reset();
        file_buf.reset();
        /// The records of an abandoned file must not be published to entry_storage.
        unflushed_indices_with_log_location.clear();
    }

    static int truncateFile(int fd, off_t size)
    {
        bool inject_error = false;
        fiu_do_on(FailPoints::keeper_changelog_finalize_truncate_error, { inject_error = true; });
        if (inject_error)
        {
            errno = EIO;
            return -1;
        }

        int res = -1;
        do
        {
            res = ftruncate(fd, size);
        } while (res < 0 && errno == EINTR);
        return res;
    }

    WriteBuffer & getBuffer()
    {
        /// TODO: unify compressed_buffer and file_buf,
        /// compressed_buffer can use its NestedBuffer directly if compress_logs=false
        if (compressed_buffer)
            return *compressed_buffer;

        if (file_buf)
            return *file_buf;

        throw Exception(ErrorCodes::LOGICAL_ERROR, "Log writer wasn't initialized for any file");
    }

    WriteBufferFromFile & getFileBuffer()
    {
        auto * file_buffer = tryGetFileBuffer();

        if (!file_buffer)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Log writer wasn't initialized for any file");

        return *file_buffer;
    }

    const WriteBufferFromFile * tryGetFileBuffer() const { return const_cast<ChangelogWriter *>(this)->tryGetFileBuffer(); }

    WriteBufferFromFile * tryGetFileBuffer()
    {
        if (compressed_buffer)
            return dynamic_cast<WriteBufferFromFile *>(compressed_buffer->getNestedBuffer());

        return dynamic_cast<WriteBufferFromFile *>(file_buf.get());
    }

    WriteBufferFromFileBase * tryGetFileBaseBuffer()
    {
        if (compressed_buffer)
            return dynamic_cast<WriteBufferFromFileBase *>(compressed_buffer->getNestedBuffer());

        return file_buf.get();
    }

    void tryPreallocateForFile()
    {
        const auto * file_buffer = tryGetFileBuffer();

        /// The file of the spare is as large as the zeros are: the records are written from 0, so the file starts empty for the
        /// writer, and it is preallocated already. `initial_file_size` is not its size.
        if (current_file_prefilled)
        {
            initial_file_size = 0;
            prealloc_done = true;
            return;
        }

        if (log_file_settings.max_size == 0 || !file_buffer)
        {
            prealloc_done = true;
            return;
        }

#ifdef OS_LINUX
        {
            const size_t preallocate_size = log_file_settings.max_size + log_file_settings.overallocate_size;

            const auto preallocate = [&]
            {
                int result = -1;
                do
                {
                    result = fallocate(file_buffer->getFD(), FALLOC_FL_KEEP_SIZE, 0, preallocate_size);
                } while (result < 0 && errno == EINTR);

                fiu_do_on(FailPoints::keeper_changelog_preallocate_no_space,
                {
                    result = -1;
                    errno = ENOSPC;
                });
                return result;
            };

            int res = preallocate();

            /// The spare file reserves the same space: free it and try once more. The next rotation makes a new spare.
            if (res != 0 && errno == ENOSPC && prefiller && prefiller->dropSpare())
            {
                LOG_WARNING(log, "No space to preallocate the changelog file: the prefilled file is removed, and the preallocation is tried again");
                res = preallocate();
            }

            if (res != 0)
            {
                if (errno == ENOSPC)
                {
                    LOG_FATAL(log, "Failed to allocate enough space on disk for logs");
                    return;
                }

                LOG_WARNING(log, "Could not preallocate space on disk using fallocate. Error: {}, errno: {}", errnoToString(), errno);
            }
        }
#endif

        prealloc_done = true;
    }

    DiskPtr getLatestLogDisk() const { return keeper_context->getLatestLogDisk(); }

    DiskPtr getDisk() const { return keeper_context->getLogDisk(); }

    bool isLocalDisk() const { return dynamic_cast<DiskLocal *>(getDisk().get()) != nullptr; }

    std::map<uint64_t, ChangelogFileDescriptionPtr> & existing_changelogs;

    LogEntryStorage & entry_storage;

    std::vector<std::pair<uint64_t, LogLocation>> unflushed_indices_with_log_location;

    ChangelogFileDescriptionPtr current_file_description{nullptr};
    std::unique_ptr<WriteBufferFromFileBase> file_buf;
    std::optional<uint64_t> last_index_written;
    size_t initial_file_size{0};

    std::unique_ptr<ZstdDeflatingAppendableWriteBuffer> compressed_buffer;

    bool prealloc_done{false};

    /// A file fsync does not persist its directory entry, which is not known to be durable even for a segment left by a previous run.
    bool directory_sync_pending{false};

    LogFileSettings log_file_settings;

    KeeperContextPtr keeper_context;

    LoggerPtr const log;

    MoveChangelogCallback move_changelog_cb;

    /// The current file was the spare of `prefiller`: it is written from 0 over zeros, and is preallocated.
    bool current_file_prefilled{false};

#ifdef OS_LINUX
    /// Prepares the file of the next segment. Null if one of the gates is closed, see the constructor.
    std::unique_ptr<ChangelogPrefiller> prefiller;
#endif
};

namespace
{

struct ChangelogReadResult
{
    /// Total entries read from log including skipped.
    /// Useful when we decide to continue to write in the same log and want to know
    /// how many entries was already written in it.
    uint64_t total_entries_read_from_log{0};

    /// Physical bytes consumed while validating complete records, including records skipped for retention.
    uint64_t total_bytes_read_from_log{0};

    /// First index in log
    uint64_t log_start_index{0};

    /// First entry actually read log (not including skipped)
    uint64_t first_read_index{0};
    /// Last entry read from log (last entry in log)
    /// When we don't skip anything last_read_index - first_read_index = total_entries_read_from_log.
    /// But when some entries from the start of log can be skipped because they are not required.
    uint64_t last_read_index{0};

    /// last offset we were able to read from log
    off_t last_position;

    /// Whether the changelog file was written using compression
    bool compressed_log;
    bool error;

    /// The file ends with zeros after its last valid record (see `readChangelogRecordOrZeroTail`). This is the clean end
    /// of the file, not an error.
    bool zero_tail{false};
};

/// Reads the rest of a record whose checksum is already read. The header fields come from `header_buf` and the blob
/// from `read_buf`: these are the same buffer, or `header_buf` is a memory buffer with the header bytes that are
/// already read from `read_buf`.
ChangelogRecord
readChangelogRecordAfterChecksum(Checksum record_checksum, ReadBuffer & header_buf, ReadBuffer & read_buf, const std::string & filepath)
{
    /// Read header
    ChangelogRecord record;
    readIntBinary(record.header.version, header_buf);
    readIntBinary(record.header.index, header_buf);
    readIntBinary(record.header.term, header_buf);
    readIntBinary(record.header.value_type, header_buf);
    readIntBinary(record.header.blob_size, header_buf);

    if (record.header.version > CURRENT_CHANGELOG_VERSION)
        throw Exception(
            ErrorCodes::UNKNOWN_FORMAT_VERSION, "Unsupported changelog version {} on path {}", static_cast<uint8_t>(record.header.version), filepath);

    /// Read data
    if (record.header.blob_size != 0)
    {
        checkKeeperSerializedBufferSize(record.header.blob_size, "a changelog record");
        auto buffer = nuraft::buffer::alloc(record.header.blob_size);
        auto * buffer_begin = reinterpret_cast<char *>(buffer->data_begin());
        read_buf.readStrict(buffer_begin, record.header.blob_size);
        record.blob = buffer;
    }
    else
        record.blob = nullptr;

    /// Compare checksums
    Checksum checksum = computeRecordChecksum(record);
    if (checksum != record_checksum)
    {
        throw Exception(
            ErrorCodes::CHECKSUM_DOESNT_MATCH,
            "Checksums doesn't match for log {} (version {}), index {}, blob_size {}",
            filepath,
            record.header.version,
            record.header.index,
            record.header.blob_size);
    }

    return record;
}

ChangelogRecord readChangelogRecord(ReadBuffer & read_buf, const std::string & filepath)
{
    /// Read checksum
    Checksum record_checksum = 0;
    readIntBinary(record_checksum, read_buf);

    return readChangelogRecordAfterChecksum(record_checksum, read_buf, read_buf, filepath);
}

/// Whether all bytes of [begin, end) are zero. `memcmp` of the range with itself shifted by one byte is vectorized by libc.
bool isAllZero(const char * begin, const char * end)
{
    return begin == end || (*begin == 0 && memcmp(begin, begin + 1, end - begin - 1) == 0);
}

/// Consumes the rest of `buf`. Returns whether every byte of it is zero.
bool restOfBufferIsZero(ReadBuffer & buf)
{
    while (!buf.eof())
    {
        if (!isAllZero(buf.position(), buf.buffer().end()))
            return false;
        buf.position() = buf.buffer().end();
    }
    return true;
}

/// Reads the next record. Returns `nullopt` if the rest of the file is zeros: the end of a prefilled file after a crash.
/// A real record never starts with zeros (its index is never 0), so zeros followed by other data are corruption and throw.
std::optional<ChangelogRecord> readChangelogRecordOrZeroTail(ReadBuffer & read_buf, const std::string & filepath)
{
    char header_bytes[CHANGELOG_RECORD_HEADER_BYTES];
    const size_t bytes_read = read_buf.read(header_bytes, sizeof(header_bytes));
    const size_t header_position = read_buf.count() - bytes_read;

    if (bytes_read != 0 && isAllZero(header_bytes, header_bytes + bytes_read))
    {
        if (restOfBufferIsZero(read_buf))
            return std::nullopt;

        throw Exception(
            ErrorCodes::CHECKSUM_DOESNT_MATCH,
            "Found an all-zero record header at position {} of log {} followed by non-zero data",
            header_position,
            filepath);
    }

    if (bytes_read < sizeof(header_bytes))
        throw Exception(
            ErrorCodes::CANNOT_READ_ALL_DATA,
            "Cannot read the header of a record at position {} of log {}: {} bytes found, {} bytes expected",
            header_position,
            filepath,
            bytes_read,
            sizeof(header_bytes));

    ReadBufferFromMemory header_buf(header_bytes, sizeof(header_bytes));
    Checksum record_checksum = 0;
    readIntBinary(record_checksum, header_buf);

    return readChangelogRecordAfterChecksum(record_checksum, header_buf, read_buf, filepath);
}

LogEntryPtr logEntryFromRecord(const ChangelogRecord & record)
{
    return nuraft::cs_new<nuraft::log_entry>(record.header.term, record.blob, static_cast<nuraft::log_val_type>(record.header.value_type));
}

/// Decode one record from buf, validate the index, and emit the entry.
/// IO errors propagate as exceptions (caller decides the policy).
/// Returns false on index mismatch without throwing or logging.
/// Caller increments the appropriate ProfileEvent so a decode is never double-counted.
bool decodeOneRecord(ReadBuffer & buf, const String & path, uint64_t expected_index, LogEntryPtr & out)
{
    auto record = readChangelogRecord(buf, path);
    if (record.header.index != expected_index)
        return false;
    out = logEntryFromRecord(record);
    return true;
}

size_t logEntrySize(const LogEntryPtr & log_entry)
{
    return log_entry->get_buf().size();
}

/// Bytes charged for one entry in `latest_logs_cache` on top of the entry's own buffer. Besides the
/// payload buffer, each cached entry keeps three heap blocks alive.
/// Every block is then rounded up to the allocator's size class, which is what
/// `getActualAllocationSize` computes, so the total follows the allocator instead of being
/// hardcoded. It comes to 184 bytes with libc++ and jemalloc.
size_t cachedLogEntryFixedOverhead()
{
    /// A `shared_ptr` control block begins with a vtable pointer and the strong and weak counters,
    /// which libc++ declares as `long` - spelled `int64_t` here because `google-runtime-int` rejects
    /// the former, and the two agree on every platform ClickHouse supports.
    constexpr size_t control_block_header = sizeof(void *) + 2 * sizeof(int64_t);
    using BufferDeleter = void (*)(nuraft::buffer *);

    /// We don't account for the `unordered_map`'s buckets here because the overhead is small per-entry
    /// and the total number of entries is limited by the `latest_logs_cache_entry_count_threshold`.
    static const size_t overhead
        = ::Memory::getActualAllocationSize(control_block_header + sizeof(nuraft::log_entry))
        + ::Memory::getActualAllocationSize(control_block_header + sizeof(nuraft::buffer *) + sizeof(BufferDeleter))
        + ::Memory::getActualAllocationSize(sizeof(void *) + sizeof(size_t) + sizeof(IndexToLogEntry::value_type));

    return overhead;
}

}

size_t cachedLogEntryBytes(const LogEntryPtr & log_entry)
{
    /// `buffer::alloc` prepends two `ulong` of its own bookkeeping to the payload, and the allocator
    /// rounds the result up to a size class - for small entries that rounding alone is significant.
    return ::Memory::getActualAllocationSize(logEntrySize(log_entry) + 2 * sizeof(nuraft::ulong))
        + cachedLogEntryFixedOverhead();
}

class ChangelogReader
{
public:
    explicit ChangelogReader(ChangelogFileDescriptionPtr changelog_description_) : changelog_description(std::move(changelog_description_))
    {
        compression_method = chooseCompressionMethod(changelog_description->path, "");
        auto read_buffer_from_file = changelog_description->disk->readFile(changelog_description->path, getReadSettings());
        if (compression_method == CompressionMethod::Zstd)
        {
            /// `ZstdDeflatingAppendableWriteBuffer` flushes records without closing the frame.
            read_buf = std::make_unique<ZstdInflatingReadBuffer>(
                std::move(read_buffer_from_file), DBMS_DEFAULT_BUFFER_SIZE, nullptr, 0, 0, /* throw_on_truncated_input_= */ false);
        }
        else
            read_buf = wrapReadBufferWithCompressionMethod(std::move(read_buffer_from_file), compression_method);
    }

    /// start_log_index -- all entries with index < start_log_index will be skipped, but accounted into total_entries_read_from_log
    ChangelogReadResult readChangelog(LogEntryStorage & entry_storage, uint64_t start_log_index, LoggerPtr log)
    {
        ChangelogReadResult result{};
        result.compressed_log = compression_method != CompressionMethod::None;
        const auto & filepath = changelog_description->path;
        try
        {
            while (!read_buf->eof())
            {
                result.last_position = read_buf->count();

                auto maybe_record = readChangelogRecordOrZeroTail(*read_buf, filepath);
                if (!maybe_record)
                {
                    result.zero_tail = true;
                    break;
                }
                auto & record = *maybe_record;

                /// Check for duplicated changelog ids
                if (entry_storage.contains(record.header.index))
                    entry_storage.cleanAfter(record.header.index - 1);

                result.total_entries_read_from_log += 1;
                result.total_bytes_read_from_log = read_buf->count();

                /// Read but skip this entry because our state is already more fresh
                if (record.header.index < start_log_index)
                    continue;

                /// Create log entry for read data
                auto log_entry = logEntryFromRecord(record);
                if (result.first_read_index == 0)
                    result.first_read_index = record.header.index;

                /// Put it into in memory structure
                entry_storage.addEntryWithLocation(
                    record.header.index,
                    log_entry,
                    LogLocation{
                        .file_description = changelog_description,
                        .position = static_cast<size_t>(result.last_position),
                        .size_in_file = read_buf->count() - result.last_position});
                result.last_read_index = record.header.index;

                if (result.total_entries_read_from_log % 50000 == 0)
                    LOG_TRACE(log, "Reading changelog from path {}, entries {}", filepath, result.total_entries_read_from_log);
            }
        }
        catch (const Exception & ex)
        {
            if (ex.code() == ErrorCodes::UNKNOWN_FORMAT_VERSION || ex.code() == ErrorCodes::LOGICAL_ERROR)
                throw;

            result.error = true;
            LOG_WARNING(log, "Cannot completely read changelog on path {}, error: {}", filepath, ex.message());
        }
        catch (...)
        {
            result.error = true;
            tryLogCurrentException(log);
        }

        LOG_TRACE(log, "Totally read from changelog {} {} entries", filepath, result.total_entries_read_from_log);

        return result;
    }

private:
    ChangelogFileDescriptionPtr changelog_description;
    CompressionMethod compression_method;
    std::unique_ptr<ReadBuffer> read_buf;
};

namespace
{

/// One per validated record, in physical file order. Produced by readChangelogFile and
/// consumed by the stitch (replayStartupMetadata / materializeEntryStorage).
struct ChangelogEntryMetadata
{
    uint64_t index = 0;
    uint64_t term = 0;
    int32_t value_type = 0;
    size_t position = 0;
    size_t size_in_file = 0;

    /// Set only when the record must survive by value: nuraft::conf records >= start (feeds
    /// latest_config), or every record >= start in unlimited-cache mode (feeds the cache install).
    LogEntryPtr retained_entry;
};

struct ChangelogFileStartupReadResult
{
    ChangelogFileDescriptionPtr file_description;
    ChangelogReadResult read_result{};
    std::vector<ChangelogEntryMetadata> entries; /// records with index >= start_log_index, physical order
    std::exception_ptr fatal_exception;
};

/// Per-file metadata-only startup reader. Mirrors ChangelogReader::readChangelog's parse loop but
/// mutates no LogEntryStorage state; materializes entry values only where the stitch needs them by value.
ChangelogFileStartupReadResult readChangelogFile(
    const ChangelogFileDescriptionPtr & file_description,
    uint64_t start_log_index,
    const ReadSettings & read_settings,
    bool unlimited_cache_mode,
    LoggerPtr log)
{
    ChangelogFileStartupReadResult result;
    result.file_description = file_description;
    result.read_result.compressed_log = false; /// parallel path never runs when a file is compressed
    const auto & filepath = file_description->path;

    std::unique_ptr<ReadBuffer> read_buf;
    try
    {
        read_buf = file_description->disk->readFile(filepath, read_settings);
    }
    catch (...)
    {
        result.fatal_exception = std::current_exception();
        return result;
    }

    try
    {
        while (!read_buf->eof())
        {
            const size_t last_position = read_buf->count();
            result.read_result.last_position = static_cast<off_t>(last_position);

            auto maybe_record = readChangelogRecordOrZeroTail(*read_buf, filepath);
            if (!maybe_record)
            {
                result.read_result.zero_tail = true;
                break;
            }
            auto & record = *maybe_record;

            result.read_result.total_entries_read_from_log += 1;
            result.read_result.total_bytes_read_from_log = read_buf->count();

            if (record.header.index >= start_log_index)
            {
                ChangelogEntryMetadata meta;
                meta.index = record.header.index;
                meta.term = record.header.term;
                meta.value_type = record.header.value_type;
                meta.position = last_position;
                meta.size_in_file = read_buf->count() - last_position;

                if (result.read_result.first_read_index == 0)
                    result.read_result.first_read_index = record.header.index;
                result.read_result.last_read_index = record.header.index;

                if (record.header.value_type == nuraft::conf || unlimited_cache_mode)
                    meta.retained_entry = logEntryFromRecord(record);

                result.entries.push_back(std::move(meta));
            }

            if (result.read_result.total_entries_read_from_log % 50000 == 0)
                LOG_TRACE(log, "Reading changelog from path {}, entries {}", filepath, result.read_result.total_entries_read_from_log);
        }
    }
    catch (const Exception & ex)
    {
        if (ex.code() == ErrorCodes::UNKNOWN_FORMAT_VERSION)
            result.fatal_exception = std::current_exception();
        else
        {
            result.read_result.error = true;
            LOG_WARNING(log, "Cannot completely read changelog on path {}, error: {}", filepath, ex.message());
        }
    }
    catch (...)
    {
        result.read_result.error = true;
        tryLogCurrentException(log);
    }

    LOG_TRACE(log, "Totally read from changelog {} {} entries", filepath, result.read_result.total_entries_read_from_log);
    return result;
}

/// Keeps on the description what the startup read found at the end of the file. Both startup readers call it for every file
/// that they read.
/// - A read error: the file has garbage after its last record. Never append to it, also when it is not the last file: the
///   appended records would be after the garbage, where the next start does not read them.
/// - A zero tail: `finalizeChangelogsAfterRead` cuts the zeros off.
void applyReadResult(ChangelogFileDescription & file_description, const ChangelogReadResult & read_result)
{
    if (read_result.error)
        file_description.broken_at_end = true;
    if (read_result.zero_tail)
        file_description.zero_tail_valid_end = read_result.total_bytes_read_from_log;
}

/// Shared between the serial and parallel startup readers: validates the very first in-scope
/// changelog file against `reserved_logs_start`/`last_commited_log_index`. Throws CORRUPTED_DATA if
/// this file starts more than one index past what should already be committed (data loss); warns
/// (but doesn't fail) if fewer logs than requested are retained on disk.
void checkFirstChangelogFile(
    uint64_t from_log_index, uint64_t to_log_index, uint64_t last_commited_log_index, uint64_t reserved_logs_start, LoggerPtr log)
{
    LOG_INFO(
        log, "from log index: {}, to log index: {}, last committed log index: {}", from_log_index, to_log_index, last_commited_log_index);

    if (!isChangelogGapCoveredBySnapshot(from_log_index, last_commited_log_index))
        throw Exception(
            ErrorCodes::CORRUPTED_DATA,
            "Some records were lost, last committed log index {}, smallest available log index on disk {}. Manual intervention "
            "is necessary for recovery but removing changelogs can lead to data loss.",
            last_commited_log_index,
            from_log_index);

    if (from_log_index > reserved_logs_start)
        LOG_WARNING(
            log,
            "Don't have required amount of reserved log records. Need to read from {}, smallest available log index on disk "
            "{}.",
            reserved_logs_start,
            from_log_index);
}

/// Cross-file locals of the replay loop plus the outputs materializeEntryStorage consumes.
struct StitchState
{
    /// A contiguous run of physical records within one file's `entries`, in final (post-trim)
    /// index-ascending order. Segments are index-ascending across the vector too. Indices within a
    /// segment are consecutive (`first_index + k`): writers never leave gaps within a file.
    struct Segment
    {
        size_t result_idx = 0;
        size_t first_offset = 0;   /// offset into results[result_idx].entries
        size_t count = 0;
        uint64_t first_index = 0;  /// == results[result_idx].entries[first_offset].index
    };

    struct ConfigOwner
    {
        size_t result_idx = 0;
        size_t entry_offset = 0;
    };

    std::vector<Segment> segments;
    std::map<uint64_t, ConfigOwner> config_owner;

    std::optional<ChangelogReadResult> last_log_read_result;
    uint64_t last_read_index = 0; /// doubles as the new max_log_id
    uint64_t remove_logs_before_index = 0;
    bool last_log_is_not_complete = false;

    /// Indices into `results` of the files that the serial loop would have read, in order. The parallel driver
    /// applies the per-file effects of a read (which `replayStartupMetadata` must not do) to exactly these files.
    VectorWithMemoryTracking<size_t> read_result_indices;
};

/// Replays the serial control flow over metadata only -- decisions, no LogEntryStorage mutation.
/// Rethrows a file's captured fatal exception at the point the serial reader would have opened
/// that file; a fatal in a file the serial loop never reaches is ignored, matching serial.
StitchState replayStartupMetadata(
    const std::vector<ChangelogFileStartupReadResult> & results,
    uint64_t start_to_read_from,
    uint64_t reserved_logs_start,
    uint64_t last_commited_log_index,
    LoggerPtr log)
{
    StitchState stitch_state;

    auto accumulated_min_index = [&]
    {
        return stitch_state.segments.front().first_index;
    };
    auto accumulated_max_index = [&]
    {
        const auto & segment = stitch_state.segments.back();
        return segment.first_index + segment.count - 1;
    };

    /// Keep only entries with index <= cutoff_index (mirrors LogEntryStorage::cleanAfter(cutoff_index)).
    auto trim_after = [&](uint64_t cutoff_index)
    {
        while (!stitch_state.segments.empty())
        {
            auto & segment = stitch_state.segments.back();
            const uint64_t segment_last_index = segment.first_index + segment.count - 1;
            if (segment_last_index <= cutoff_index)
                break;
            if (segment.first_index > cutoff_index)
            {
                stitch_state.segments.pop_back();
                continue;
            }
            segment.count = cutoff_index - segment.first_index + 1;
            break;
        }
        stitch_state.config_owner.erase(stitch_state.config_owner.upper_bound(cutoff_index), stitch_state.config_owner.end());

    };

    for (size_t i = 0; i < results.size(); ++i)
    {
        const auto & result = results[i];
        const auto & file_description = result.file_description;

        if (!stitch_state.last_log_read_result)
        {
            checkFirstChangelogFile(
                file_description->from_log_index, file_description->to_log_index, last_commited_log_index, reserved_logs_start, log);
        }
        else if (file_description->from_log_index > stitch_state.last_read_index
                 && (file_description->from_log_index - stitch_state.last_read_index) > 1)
        {
            if (isChangelogGapCoveredBySnapshot(file_description->from_log_index, last_commited_log_index))
            {
                LOG_INFO(
                    log,
                    "Found gap in changelogs from {} to {}, but these entries are already present in the existing "
                    "snapshot (last committed: {}). Removing logs before index {}.",
                    stitch_state.last_read_index,
                    file_description->from_log_index,
                    last_commited_log_index,
                    file_description->from_log_index);

                stitch_state.remove_logs_before_index = file_description->from_log_index;

                /// Reset retained metadata: everything before the gap.
                stitch_state.segments.clear();
                stitch_state.config_owner.clear();
                stitch_state.last_log_read_result.reset();
            }
            else
            {
                if (!stitch_state.last_log_read_result->error)
                    throw Exception(
                        ErrorCodes::CORRUPTED_DATA,
                        "Some records were lost, last found log index {}, while the next log index on disk is {}. Manual intervention "
                        "is necessary for recovery but removing changelogs can lead to data loss.",
                        stitch_state.last_read_index,
                        file_description->from_log_index);

                LOG_WARNING(
                    log,
                    "The log ends at index {} with a read error, and the next changelog starts at index {}. The changelogs after the gap "
                    "are removed",
                    stitch_state.last_read_index,
                    file_description->from_log_index);
                break;
            }
        }

        /// Point where serial would have opened this file -- surface a captured fatal here.
        if (result.fatal_exception)
            std::rethrow_exception(result.fatal_exception);

        stitch_state.read_result_indices.push_back(i);

        for (size_t offset = 0; offset < result.entries.size(); ++offset)
        {
            const auto & entry = result.entries[offset];

            if (!stitch_state.segments.empty() && entry.index >= accumulated_min_index() && entry.index <= accumulated_max_index())
                trim_after(entry.index - 1);

            chassert(entry.index >= start_to_read_from); /// only such records are retained

            /// True when this record is physically the very next one (same file, no gap) after the
            /// last kept segment, so it can extend that segment instead of starting a new one.
            auto * last_segment = stitch_state.segments.empty() ? nullptr : &stitch_state.segments.back();
            if (last_segment && last_segment->result_idx == i && last_segment->first_offset + last_segment->count == offset)
            {
                chassert(entry.index == last_segment->first_index + last_segment->count);
                ++last_segment->count;
            }
            else
                stitch_state.segments.push_back(
                    StitchState::Segment{.result_idx = i, .first_offset = offset, .count = 1, .first_index = entry.index});

            if (entry.value_type == nuraft::conf)
                stitch_state.config_owner[entry.index] = StitchState::ConfigOwner{.result_idx = i, .entry_offset = offset};
        }

        if (result.read_result.first_read_index == 0)
        {
            LOG_TRACE(log, "Changelog is empty or contains only logs before {}", start_to_read_from);
            continue;
        }

        auto & last_log_read_result = stitch_state.last_log_read_result;
        last_log_read_result = result.read_result;
        last_log_read_result->log_start_index = file_description->from_log_index;

        if (last_log_read_result->last_read_index != 0)
            stitch_state.last_read_index = last_log_read_result->last_read_index;

        const uint64_t log_count = file_description->expectedEntriesCountInLog();
        stitch_state.last_log_is_not_complete
            = stitch_state.last_log_read_result->error || stitch_state.last_log_read_result->total_entries_read_from_log < log_count;
    }

    return stitch_state;
}

/// Walks the final segment list and builds the LogEntryStorage by-products (locations, valid_runs,
/// term info, config index, latest_config, and -- in unlimited-cache mode -- the cache). Mutates
/// `results`, freeing each file's `entries` once the walk moves past it.
void materializeEntryStorage(
    LogEntryStorage & entry_storage,
    std::vector<ChangelogFileStartupReadResult> & results,
    const StitchState & stitch_state,
    bool unlimited_cache_mode)
{
    /// Install the config first: it points into some file's `entries`, which freeing below could dangle.
    if (!stitch_state.config_owner.empty())
    {
        const auto & [index, owner] = *stitch_state.config_owner.rbegin();
        auto & meta = results[owner.result_idx].entries[owner.entry_offset];
        chassert(meta.retained_entry != nullptr);
        entry_storage.setLatestConfig(index, meta.retained_entry);
    }

    std::optional<size_t> previous_result_idx;
    for (const auto & segment : stitch_state.segments)
    {
        /// result_idx is non-decreasing, so once we move past a file its entries are no longer needed; reset them to reduce memory usage.
        if (previous_result_idx && *previous_result_idx != segment.result_idx)
            results[*previous_result_idx].entries = {};
        previous_result_idx = segment.result_idx;

        auto & result = results[segment.result_idx];
        for (size_t k = 0; k < segment.count; ++k)
        {
            auto & meta = result.entries[segment.first_offset + k];

            LogLocation location{
                .file_description = result.file_description,
                .position = meta.position,
                .size_in_file = meta.size_in_file};
            entry_storage.addLocation(meta.index, meta.term, meta.value_type, /*log_entry=*/nullptr, location);

            if (unlimited_cache_mode)
            {
                chassert(meta.retained_entry != nullptr);
                entry_storage.addEntryToLatestCache(meta.index, meta.retained_entry);
            }
        }
    }
}

}

void validateReadAheadSettings(const ReadAheadSettings & settings)
{
    if (settings.pool_threads != 0 && settings.pool_threads < settings.max_peer_readers)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "log_readahead_pool_threads must be 0 (auto) or >= log_readahead_max_peer_readers, got "
            "log_readahead_pool_threads={} and log_readahead_max_peer_readers={}",
            settings.pool_threads,
            settings.max_peer_readers);
}

void LogLocationIndex::add(uint64_t index, const LogLocation & location)
{
    static_assert(std::is_trivially_destructible_v<Slot> && sizeof(Slot) == 16);
    if (slots.empty())
    {
        first_index = index;
        /// An add that threw after `runs.push_back` can leave a run with no slot.
        runs.clear();
    }
    else if (index != lastIndex() + 1)
    {
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Location of log entry with index {} is not next to the located range [{}, {}]",
            index,
            first_index,
            lastIndex());
    }

    if (runs.empty() || runs.back().file != location.file_description)
        runs.push_back(FileRun{.first_index = index, .file = location.file_description});
    slots.push_back(Slot{.position = location.position, .size_in_file = location.size_in_file});
}

size_t LogLocationIndex::runOf(uint64_t index) const
{
    auto it = std::upper_bound(runs.begin(), runs.end(), index, [](uint64_t i, const FileRun & run) { return i < run.first_index; });
    chassert(it != runs.begin());
    return static_cast<size_t>(it - runs.begin()) - 1;
}

std::optional<LogLocationView> LogLocationIndex::find(uint64_t index) const
{
    if (!contains(index))
        return std::nullopt;
    const auto & slot = slots[index - first_index];
    return LogLocationView{runs[runOf(index)].file, slot.position, slot.size_in_file};
}

LogLocationView LogLocationIndex::at(uint64_t index) const
{
    if (auto view = find(index))
        return *view;
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Location of log entry with index {} is missing", index);
}

void LogLocationIndex::eraseBefore(uint64_t index)
{
    if (slots.empty() || index <= first_index)
        return;
    if (index > lastIndex())
    {
        clear();
        return;
    }
    /// Slot is trivially destructible: erasing the head only frees whole deque blocks.
    slots.erase(slots.begin(), slots.begin() + static_cast<std::ptrdiff_t>(index - first_index));
    first_index = index;
    size_t runs_to_drop = 0;
    while (runs_to_drop + 1 < runs.size() && runs[runs_to_drop + 1].first_index <= index)
        ++runs_to_drop;
    runs.erase(runs.begin(), runs.begin() + static_cast<std::ptrdiff_t>(runs_to_drop));
}

void LogLocationIndex::eraseAfter(uint64_t index)
{
    if (slots.empty() || index >= lastIndex())
        return;
    if (index < first_index)
    {
        clear();
        return;
    }
    slots.erase(slots.begin() + static_cast<std::ptrdiff_t>(index - first_index + 1), slots.end());
    while (runs.back().first_index > index)
        runs.pop_back();
}

void LogLocationIndex::clear()
{
    slots.clear();
    runs.clear();
    first_index = 0;
}

LogEntryStorage::LogEntryStorage(const LogFileSettings & log_settings, ReadAheadSettings readahead_settings_, KeeperContextPtr keeper_context_)
    : latest_logs_cache(log_settings.latest_logs_cache_size_threshold, log_settings.latest_logs_cache_entry_count_threshold)
    , keeper_context(std::move(keeper_context_))
    , log(getLogger("Changelog"))
    , readahead_settings(std::move(readahead_settings_))
{
}

void LogEntryStorage::ignoreLatestLogsCacheLimits()
{
    if (latest_logs_cache.hasUnlimitedSpace())
        return;

    chassert(latest_logs_cache.empty() && logs_location.empty());
    LOG_WARNING(
        log,
        "latest_logs_cache_size_threshold ({}) and latest_logs_cache_entry_count_threshold ({}) are ignored because compress_logs "
        "is enabled or compressed changelog files exist: their entries cannot be read back from disk, so the latest logs cache is "
        "unlimited",
        latest_logs_cache.size_threshold,
        latest_logs_cache.count_threshold);
    latest_logs_cache.size_threshold = 0;
    latest_logs_cache.count_threshold = 0;
}

LogEntryStorage::~LogEntryStorage()
{
    shutdown();
}

LogEntryStorage::InMemoryCache::InMemoryCache(size_t size_threshold_, size_t count_threshold_)
    : size_threshold(size_threshold_)
    , count_threshold(count_threshold_)
{}

void LogEntryStorage::InMemoryCache::updateStatsWithNewEntry(uint64_t index, size_t entry_bytes)
{
    cache_size += entry_bytes;

    if (cache.size() == 1)
    {
        min_index_in_cache = index;
        max_index_in_cache = index;
    }
    else
    {
        chassert(index > max_index_in_cache);
        max_index_in_cache = index;
    }
}

void LogEntryStorage::InMemoryCache::addEntry(uint64_t index, LogEntryPtr log_entry)
{
    /// Charged and refunded through `cachedLogEntryBytes` alone, so `cache_size` cannot drift.
    const size_t entry_bytes = cachedLogEntryBytes(log_entry);

    auto [_, inserted] = cache.emplace(index, std::move(log_entry));
    if (!inserted)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Trying to insert log with index {} which is already present in cache", index);

    updateStatsWithNewEntry(index, entry_bytes);
}

void LogEntryStorage::InMemoryCache::popOldestEntry()
{
    auto it = cache.find(min_index_in_cache);
    if (it == cache.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Couldn't find the oldest entry of index {} in logs cache", min_index_in_cache);
    cache_size -= cachedLogEntryBytes(it->second);
    cache.erase(it);
    ++min_index_in_cache;
}

bool LogEntryStorage::InMemoryCache::containsEntry(uint64_t index) const
{
    return !cache.empty() && index >= min_index_in_cache && index <= max_index_in_cache;
}

LogEntryPtr LogEntryStorage::InMemoryCache::getEntry(uint64_t index) const
{
    if (!containsEntry(index))
        return nullptr;

    auto it = cache.find(index);
    if (it == cache.end())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Index {} missing from cache while it should be present", index);

    return it->second;
}

void LogEntryStorage::InMemoryCache::cleanUpTo(uint64_t index)
{
    if (empty() || index <= min_index_in_cache)
        return;

    if (index > max_index_in_cache)
    {
        cache.clear();
        cache_size = 0;
        return;
    }

    for (size_t i = min_index_in_cache; i < index; ++i)
    {
        auto it = cache.find(i);
        if (it == cache.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Log entry with index {} unexpectedly missing from cache", i);

        cache_size -= cachedLogEntryBytes(it->second);
        cache.erase(it);
    }
    min_index_in_cache = index;
}

void LogEntryStorage::InMemoryCache::cleanAfter(uint64_t index)
{
    if (empty() || index >= max_index_in_cache)
        return;

    if (index < min_index_in_cache)
    {
        cache.clear();
        cache_size = 0;
        return;
    }

    for (size_t i = index + 1; i <= max_index_in_cache; ++i)
    {
        auto it = cache.find(i);
        if (it == cache.end())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Log entry with index {} unexpectedly missing from cache", i);

        cache_size -= cachedLogEntryBytes(it->second);
        cache.erase(it);
    }

    max_index_in_cache = index;
}

void LogEntryStorage::InMemoryCache::clear()
{
    cache.clear();
    cache_size = 0;
    min_index_in_cache = 0;
    max_index_in_cache = 0;
}

bool LogEntryStorage::InMemoryCache::hasUnlimitedSpace() const
{
    return size_threshold == 0 && count_threshold == 0;
}

bool LogEntryStorage::InMemoryCache::empty() const
{
    return cache.empty();
}

size_t LogEntryStorage::InMemoryCache::numberOfEntries() const
{
    return cache.size();
}

bool LogEntryStorage::InMemoryCache::hasSpaceAvailable(size_t entry_bytes) const
{
    if (hasUnlimitedSpace() || empty())
        return true;

    if (size_threshold != 0 && cache_size + entry_bytes > size_threshold)
        return false;

    if (count_threshold != 0 && numberOfEntries() + 1 > count_threshold)
        return false;

    return true;
}

void LogEntryStorage::addEntry(uint64_t index, const LogEntryPtr & log_entry)
{
    /// we update the cache for added entries on refreshCache call
    latest_logs_cache.addEntry(index, log_entry);

    if (log_entry->get_val_type() == nuraft::conf)
    {
        latest_config = log_entry;
        latest_config_index = index;
        logs_with_config_changes.insert(index);
    }

    updateTermInfoWithNewEntry(index, log_entry->get_term());
}

void LogEntryStorage::updateTermInfoWithNewEntry(uint64_t index, uint64_t term)
{
    if (!log_term_infos.empty() && log_term_infos.back().term == term)
        return;

    log_term_infos.push_back(LogTermInfo{.term = term, .first_index = index});
}

void LogEntryStorage::addEntryWithLocation(uint64_t index, const LogEntryPtr & log_entry, const LogLocation & log_location)
{
    addEntryToLatestCache(index, log_entry);
    addLocation(index, log_entry->get_term(), log_entry->get_val_type(), log_entry, log_location);
}

void LogEntryStorage::addLocation(uint64_t index, uint64_t term, int32_t value_type, const LogEntryPtr & log_entry, const LogLocation & log_location)
{
    log_location.file_description->valid_runs.addLocatedRecord(index, log_location.position, log_location.size_in_file);
    logs_location.add(index, log_location);

    if (value_type == nuraft::conf)
    {
        if (log_entry)
        {
            latest_config = log_entry;
            latest_config_index = index;
        }

        logs_with_config_changes.insert(index);
    }

    updateTermInfoWithNewEntry(index, term);
}

void LogEntryStorage::addEntryToLatestCache(uint64_t index, const LogEntryPtr & log_entry)
{
    /// Invariant across the loop, and every evaluation costs a size-class lookup.
    const size_t entry_bytes = cachedLogEntryBytes(log_entry);
    while (!latest_logs_cache.hasSpaceAvailable(entry_bytes))
        latest_logs_cache.popOldestEntry();
    latest_logs_cache.addEntry(index, log_entry);
}

void LogEntryStorage::setLatestConfig(uint64_t index, LogEntryPtr log_entry)
{
    latest_config = std::move(log_entry);
    latest_config_index = index;
}

void LogEntryStorage::cleanUpTo(uint64_t index)
{
    /// No valid-run bookkeeping here: compaction only drops a file's head, leaving runs that
    /// over-claim harmlessly -- planners clip every cursor to the plan's start (>= retained_start).
    latest_logs_cache.cleanUpTo(index);

    /// Drops whole deque blocks instead of erasing every compacted index one by one.
    logs_location.eraseBefore(index);

    {
        std::lock_guard lock(logs_location_mutex);
        if (!unapplied_indices_with_log_locations.empty())
        {
            auto last = std::ranges::lower_bound(
                unapplied_indices_with_log_locations,
                index,
                std::ranges::less{},
                [](const auto & index_with_location) { return index_with_location.first; });

            unapplied_indices_with_log_locations.erase(unapplied_indices_with_log_locations.begin(), last);
        }
    }

    std::erase_if(logs_with_config_changes, [&](const auto conf_index) { return conf_index < index; });
    if (auto it = std::max_element(logs_with_config_changes.begin(), logs_with_config_changes.end()); it != logs_with_config_changes.end())
    {
        latest_config_index = *it;
        latest_config = getEntry(latest_config_index);
    }
    else
        latest_config = nullptr;

    if (first_log_index < index)
        first_log_entry = nullptr;

    /// remove all the term infos we don't need (all terms that start before index)
    uint64_t last_removed_term = 0;
    while (!log_term_infos.empty() && log_term_infos.front().first_index < index)
    {
        last_removed_term = log_term_infos.front().term;
        log_term_infos.pop_front();
    }

    /// the last removed term info could contain terms for some indices we didn't cleanup
    /// so we add the last removed term info back but with new first index
    if (last_removed_term != 0 && (log_term_infos.empty() || log_term_infos.front().first_index > index))
        log_term_infos.push_front(LogTermInfo{.term = last_removed_term, .first_index = index});
}

void LogEntryStorage::cleanAfter(uint64_t index)
{
    /// Bumped before any mutation below; validators compare against a fresh load to detect a plan
    /// that straddled this truncation. cleanUpTo (compaction) doesn't bump it -- fenced by removed_from_disk.
    ++truncation_epoch;

    latest_logs_cache.cleanAfter(index);

    if (!logs_location.empty() && index < logs_location.lastIndex())
    {
        if (index < logs_location.firstIndex())
        {
            /// Everything located lies above index: clear runs for every distinct file first.
            logs_location.forEachFile(
                logs_location.firstIndex(), [](const ChangelogFileDescriptionPtr & file) { file->valid_runs.clear(); });

            logs_location.clear();
        }
        else
        {
            /// Use `boundary_loc` before `eraseAfter`, because a `LogLocationView` is valid only until the next change of the index.
            const auto boundary_loc = logs_location.at(index);
            const ChangelogFileDescriptionPtr boundary_file = boundary_loc.file_description;
            boundary_file->valid_runs.truncateAt(index + 1, boundary_loc.position + boundary_loc.size_in_file);

            /// Clear all runs of every later file, except the boundary file (already truncated above).
            logs_location.forEachFile(
                index + 1,
                [&](const ChangelogFileDescriptionPtr & file)
                {
                    if (file != boundary_file)
                        file->valid_runs.clear();
                });

            logs_location.eraseAfter(index);
        }
    }

    {
        std::lock_guard lock(logs_location_mutex);
        if (!unapplied_indices_with_log_locations.empty())
        {
            auto first = std::ranges::upper_bound(
                unapplied_indices_with_log_locations,
                index,
                std::ranges::less{},
                [](const auto & index_with_location) { return index_with_location.first; });

            unapplied_indices_with_log_locations.erase(first, unapplied_indices_with_log_locations.end());
        }
    }

    if (empty() || first_log_index > index)
    {
        /// if we don't store any logs or if the first log index changed, reset first log cache
        first_log_entry = nullptr;
    }

    std::erase_if(logs_with_config_changes, [&](const auto conf_index) { return conf_index > index; });
    if (auto it = std::max_element(logs_with_config_changes.begin(), logs_with_config_changes.end()); it != logs_with_config_changes.end())
    {
        latest_config_index = *it;
        latest_config = getEntry(latest_config_index);
    }
    else
        latest_config = nullptr;

    /// remove all the term infos we don't need (all terms that start after index)
    while (!log_term_infos.empty() && log_term_infos.back().first_index > index)
        log_term_infos.pop_back();

    /// Entries > index were rewritten; buffered decoded content is now stale.
    closeAllReaders();
}

bool LogEntryStorage::contains(uint64_t index) const
{
    return logs_location.contains(index) || latest_logs_cache.containsEntry(index);
}

namespace
{

/// logs_location positions are decompressed-stream offsets; seeking the raw compressed file would
/// decode garbage.
void assertNotCompressed(const ChangelogFileDescriptionPtr & file_description)
{
    if (file_description->is_compressed)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Reading log entries from disk is not supported for compressed changelog files ({}): recorded positions are "
            "decompressed offsets and the raw file cannot be seeked",
            file_description->getPathSafe());
}

}

LogEntryPtr LogEntryStorage::getEntryFromMemory(uint64_t index) const
{
    if (latest_config != nullptr && index == latest_config_index)
        return latest_config;

    if (first_log_entry != nullptr && index == first_log_index)
        return first_log_entry;

    if (auto entry = latest_logs_cache.getEntry(index))
    {
        ProfileEvents::increment(ProfileEvents::KeeperLogsEntryReadFromLatestCache);
        return entry;
    }

    return nullptr;
}

LogEntryPtr LogEntryStorage::getEntry(uint64_t index) const
{
    if (auto entry_from_memory = getEntryFromMemory(index))
        return entry_from_memory;

    LogEntryPtr entry = nullptr;

    if (auto location = logs_location.find(index))
    {
        assertNotCompressed(location->file_description);
        location->file_description->withReadLock(
            [&]
            {
                const auto & [changelog_description, position, size_in_file] = *location;
                auto file = changelog_description->disk->readFile(changelog_description->path, getReadSettings());
                file->seek(position, SEEK_SET);
                LOG_TRACE(
                    log,
                    "Reading log entry at index {} from path {}, position {}, size in file {}",
                    index,
                    changelog_description->path,
                    position,
                    size_in_file);

                if (!decodeOneRecord(*file, changelog_description->path, index, entry))
                    throw Exception(
                        ErrorCodes::LOGICAL_ERROR,
                        "Index mismatch while reading from {} at position {}, expected index {}",
                        changelog_description->path,
                        position,
                        index);
            });

        /// if we fetched the first log entry, we will cache it because it's often accessed
        if (first_log_entry == nullptr && index == getFirstIndex())
        {
            first_log_index = index;
            first_log_entry = entry;
        }

        ProfileEvents::increment(ProfileEvents::KeeperLogsEntryReadFromFile);
    }

    return entry;
}

void LogEntryStorage::clear()
{
    latest_logs_cache.clear();

    if (!logs_location.empty())
        logs_location.forEachFile(logs_location.firstIndex(), [](const ChangelogFileDescriptionPtr & file) { file->valid_runs.clear(); });

    logs_location.clear();

    unapplied_indices_with_log_locations.clear();

    logs_with_config_changes.clear();
    latest_config = nullptr;
    latest_config_index = 0;

    first_log_entry = nullptr;
    first_log_index = 0;

    log_term_infos.clear();
}

LogEntryPtr LogEntryStorage::getLatestConfigChange() const
{
    return latest_config;
}

uint64_t LogEntryStorage::termAt(uint64_t index) const
{
    if (log_term_infos.empty())
        return 0;

    auto it = std::ranges::upper_bound(log_term_infos, index, {}, &LogTermInfo::first_index);

    if (it == log_term_infos.begin())
        return 0;

    --it;
    return it->term;
}

void LogEntryStorage::addLogLocations(std::vector<std::pair<uint64_t, LogLocation>> && indices_with_log_locations)
{
    /// if we have unlimited space in latest logs cache we don't need log location
    if (latest_logs_cache.hasUnlimitedSpace())
        return;

    if (indices_with_log_locations.empty())
        return;

    std::lock_guard lock(logs_location_mutex);
    unapplied_indices_with_log_locations.insert(
        unapplied_indices_with_log_locations.end(),
        std::make_move_iterator(indices_with_log_locations.begin()),
        std::make_move_iterator(indices_with_log_locations.end()));
}

void LogEntryStorage::refreshCache()
{
    /// The only scan opportunity for deployments where serveReadAhead never runs (single-node,
    /// write-only, or peer read-ahead disabled).
    evictIdleReadersIfNeeded();

    /// if we have unlimited space in latest logs cache we don't need log location
    if (latest_logs_cache.hasUnlimitedSpace())
        return;

    std::vector<IndexWithLogLocation> new_unapplied_indices_with_log_locations;
    {
        std::lock_guard lock(logs_location_mutex);
        new_unapplied_indices_with_log_locations.swap(unapplied_indices_with_log_locations);
    }

    for (const auto & [index, log_location] : new_unapplied_indices_with_log_locations)
    {
        log_location.file_description->valid_runs.addLocatedRecord(index, log_location.position, log_location.size_in_file);
        logs_location.add(index, log_location);
    }

    if (logs_location.empty())
        return;

    const auto latest_log_cache_over_size_threshold = [&]
    {
        return latest_logs_cache.size_threshold != 0 && latest_logs_cache.cache_size > latest_logs_cache.size_threshold;
    };

    const auto latest_log_cache_over_count_threshold = [&]
    {
        return latest_logs_cache.count_threshold != 0 && latest_logs_cache.numberOfEntries() > latest_logs_cache.count_threshold;
    };
    while (latest_logs_cache.numberOfEntries() > 1 && latest_logs_cache.min_index_in_cache <= logs_location.lastIndex()
           && (latest_log_cache_over_size_threshold() || latest_log_cache_over_count_threshold()))
        latest_logs_cache.popOldestEntry();
}

LogReadPlan LogEntryStorage::getReadPlan(uint64_t start, uint64_t end, int64_t max_size_bytes, uint64_t retained_start) const
{
    LogReadPlan plan;
    plan.start_index = start;
    plan.epoch = truncation_epoch.load();
    /// max_size_bytes modes: -1 = backpressure (return empty), 0 = unlimited, >0 = byte budget.
    if (max_size_bytes == -1)
        return plan;

    plan.requested_entry_count = end - start;
    plan.items.reserve(plan.requested_entry_count);

    int64_t total_size = 0;
    /// Returns true when the byte budget is reached; as a side-effect accounts entry_size when not reached.
    const auto try_account_entry = [&](int64_t entry_size)
    {
        if (max_size_bytes == 0)
            return false;
        bool limit_reached = total_size > 0 && total_size + entry_size > max_size_bytes;
        if (!limit_reached)
            total_size += entry_size;
        return limit_reached;
    };

    std::optional<LogReadPlan::FileSpan> run;
    size_t next_position = 0;

    const auto set_new_file = [&](uint64_t idx, const LogLocationView & loc)
    {
        run.emplace(LogReadPlan::FileSpan{
            .file_description = loc.file_description,
            .position = loc.position,
            .first_index = idx,
            .count = 1,
        });
        next_position = loc.position + loc.size_in_file;
    };

    const auto flush_run = [&]
    {
        if (run)
        {
            plan.items.emplace_back(std::move(*run));
            run.reset();
        }
    };

    /// The cache is a contiguous suffix of the log (evicted entries always have a location), so below
    /// cache_start no cache lookup is needed.
    const uint64_t cache_start = latest_logs_cache.empty() ? end : latest_logs_cache.min_index_in_cache;

    for (size_t i = start; i < end; ++i)
    {
        if (i >= cache_start)
        {
            if (LogEntryPtr cached = latest_logs_cache.getEntry(i))
            {
                flush_run();
                if (try_account_entry(static_cast<int64_t>(cached->get_buf().size())))
                    break;
                plan.items.emplace_back(std::move(cached));
                continue;
            }
        }

        auto location = logs_location.find(i);
        if (!location)
        {
            if (i < retained_start)
            {
                /// Entry is below retained start - compacted away
                plan.logs_compacted = true;
                return plan;
            }
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Location of log entry with index {} is missing", i);
        }

        const auto & loc = *location;
        assertNotCompressed(loc.file_description);
        if (try_account_entry(static_cast<int64_t>(loc.size_in_file)))
            break;

        if (!run)
        {
            set_new_file(i, loc);
        }
        else if (run->file_description == loc.file_description && next_position == loc.position)
        {
            ++run->count;
            next_position += loc.size_in_file;
        }
        else
        {
            /// Same file, physical gap (rewrite hole): a new item starts here. appendRunCursors clips
            /// to run boundaries, so read-ahead never crosses into this item's (different) run.
            flush_run();
            set_new_file(i, loc);
        }
    }

    flush_run();
    return plan;
}

LogEntriesPtr LogEntryStorage::executeReadPlan(const LogReadPlan & plan, uint64_t read_deadline_ms) const
{
    if (plan.logs_compacted)
        return nullptr;

    auto ret = nuraft::cs_new<std::vector<nuraft::ptr<nuraft::log_entry>>>();
    ret->reserve(plan.requested_entry_count);

    Stopwatch watch;
    const auto deadline_hit = [&]() { return read_deadline_ms != 0 && watch.elapsedMilliseconds() > read_deadline_ms; };

    for (const auto & item : plan.items)
    {
        if (const auto * e = std::get_if<LogEntryPtr>(&item))
        {
            ret->push_back(*e);
            continue;
        }

        const auto & file_run = std::get<LogReadPlan::FileSpan>(item);
        bool compacted = false;
        bool deadline = false;

        file_run.file_description->withReadLock(
            [&]
            {
                if (file_run.file_description->removed_from_disk)
                {
                    compacted = true;
                    return;
                }

                const auto & path = file_run.file_description->path;
                LOG_TRACE(log, "Reading from path {} {} entries", path, file_run.count);

                auto raw_file = file_run.file_description->disk->readFile(path, getReadSettings());
                raw_file->seek(file_run.position, SEEK_SET);

                uint64_t expected = file_run.first_index;

                for (size_t k = 0; k < file_run.count; ++k)
                {
                    if (deadline_hit())
                    {
                        deadline = true;
                        return;
                    }
                    LogEntryPtr entry;
                    if (!decodeOneRecord(*raw_file, path, expected, entry))
                        throw Exception(
                            ErrorCodes::LOGICAL_ERROR, "Index mismatch while reading from {}, expected index {}", path, expected);
                    ret->push_back(std::move(entry));
                    ProfileEvents::increment(ProfileEvents::KeeperLogsEntryReadFromFile);
                    ++expected;
                }
            });

        if (compacted)
            return nullptr;
        if (deadline)
            return ret; /// return the prefix decoded so far
    }

    /// A concurrent writeAt may have truncated and rewritten entries since the plan's epoch snapshot,
    /// so positions above could describe a stale layout even without a decode error -- discard rather
    /// than serve possibly-stale content.
    if (plan.epoch != truncation_epoch.load())
    {
        ProfileEvents::increment(ProfileEvents::KeeperLogsReadAheadPlanEpochMismatches);
        return nullptr;
    }

    return ret;
}

/// ===== Decoded changelog read-ahead (shared by peer catch-up and commit consumers) =====
/// One ReadAheadReader instance backs either a follower's catch-up stream or, identified by
/// LogEntryStorage::COMMIT_READER_ID, the commit reader. Each is a decoded-entry buffer worked by
/// two actors that communicate via ReadAheadReader under fill_serve_mutex + fill_serve_cv:
///
///   - the SERVE path (consumer, on the request/commit thread): serveReadAhead / drainReader,
///   - the FILL task (producer, on the read-ahead thread pool): fillTask / fillFromCursor; one per
///     reader, scheduled once at creation (makeReaderLocked) on the shared readahead_pool.
///
/// A read request flows as:
///   1. Plan under changelog_lock (getReadAheadPlan / getCommitReadPlan): resolve which entries are
///      in memory vs. on disk, and build read-ahead cursors extending past the requested range.
///   2. Install (installPlanLocked): push those cursors into `pending_cursors` and wake the fill task,
///      kicking off prefetch of the entries just past this request.
///   3. Drain (drainReader): pop the contiguous available prefix from the deque; if the next needed
///      entry isn't decoded yet, wait up to serve_wait_timeout_ms for the fill, then fall back to a
///      direct disk read for the remaining tail.
///
/// Meanwhile the fill task decodes cursors from disk and pushes entries onto the deque — including
/// entries beyond the current request — so subsequent (sequential) requests are served from memory
/// instead of disk. Fill parks at the byte budget and resumes when the serve side consumes.
///
/// ReaderState is the single source of truth for lifecycle (Running / Error / Compacted / Closed);
/// serve and fill both branch on it, and a generation counter (bumped on rewind/close) discards any
/// fill work decoded against a superseded position. See ReaderState.

enum class ReaderState : uint8_t
{
    Running,    /// active: fill is decoding, or blocked on fill_serve_cv with nothing to do ("parked",
                /// e.g. window full or EOF with nothing queued yet); serve consuming
    Compacted,  /// underlying changelog file removed/compacted; serve returns nullptr
    Error,      /// fill hit a decode/IO/non-contiguous error; serve falls back to direct read
    Closed,     /// externally retired (eviction, reaping, rewind-recreate, shutdown)
};

struct ReadAheadReader
{
    std::mutex fill_serve_mutex;
    std::condition_variable fill_serve_cv; /// wakes serve when fill appends; wakes fill when serve consumes
    std::deque<LogEntryPtr> decoded_entries; /// decoded log entries, contiguous from decoded_front_index
    uint64_t decoded_front_index = 0; /// log index of decoded_entries.front(); also "next expected" when deque is empty
    size_t decoded_bytes = 0; /// sum of bytes across decoded_entries
    size_t window_budget_bytes = 0; /// fill parks when decoded_bytes reaches this
    uint64_t generation = 0; /// bumped on rewind; fill checks this per chunk
    ReaderState state = ReaderState::Running;

    std::deque<LogReadPlan::FileSpan> pending_cursors; /// new cursors passed from serve under fill_serve_mutex

    /// Decode stream kept open across fill parks to avoid re-seeking.
    /// Touched only by the fill task.
    std::unique_ptr<ReadBufferFromFileBase> held_buf;
    DiskPtr opened_disk;
    std::string opened_path;
    std::optional<LogReadPlan::FileSpan> resume_cursor;

    /// Guarded by LogEntryStorage::readers_mutex, not fill_serve_mutex.
    std::chrono::steady_clock::time_point last_access;

    /// === Lifecycle helpers (fill_serve_mutex held by caller unless noted) ===
    void setReaderStateLocked(ReaderState s) TSA_REQUIRES(fill_serve_mutex);
    void closeReaderLocked() TSA_REQUIRES(fill_serve_mutex);
    void markCompacted(); ///< self-locking (acquires fill_serve_mutex)

    /// === Decoded deque helpers (fill_serve_mutex held by caller) ===
    bool discardBeforeLocked(uint64_t index) TSA_REQUIRES(fill_serve_mutex);
    LogEntryPtr popFrontLocked() TSA_REQUIRES(fill_serve_mutex);
    void resetToIndexLocked(uint64_t index) TSA_REQUIRES(fill_serve_mutex);
    /// Exclusive upper bound of indices the fill will produce unaided (pending cursors > resume > deque > front).
    [[nodiscard]] uint64_t fillCoverageEndLocked() const TSA_REQUIRES(fill_serve_mutex);

    /// === Park/wake hysteresis (fill_serve_mutex held by caller) ===
    /// Fill parks at the full budget, wakes at half (hysteresis); all pop sites must agree on this.
    [[nodiscard]] size_t lowWaterMarkLocked() const TSA_REQUIRES(fill_serve_mutex) { return window_budget_bytes / 2; }
    /// Whether a pop from bytes_before crossed the low-water mark. Compare against decoded_bytes
    /// *before* the pop(s), not after.
    [[nodiscard]] bool crossedLowWaterLocked(size_t bytes_before) const TSA_REQUIRES(fill_serve_mutex)
    {
        return bytes_before > lowWaterMarkLocked() && decoded_bytes <= lowWaterMarkLocked();
    }

    /// === Fill cursor helpers (fill_serve_mutex held by caller) ===
    void setResumeCursorLocked(const ChangelogFileDescriptionPtr & file_description, size_t position, uint64_t first_index, size_t count)
        TSA_REQUIRES(fill_serve_mutex);
    /// Unlike resetToIndexLocked, also resets held_buf; only ever called from the fill task itself.
    void resetFillCursorLocked() TSA_REQUIRES(fill_serve_mutex);

    /// === Held-buffer helpers (fill task only, no lock required) ===
    void closeHeld();

    /// === Cursor handoff (self-locking) ===
    std::optional<LogReadPlan::FileSpan> takeNextCursor(uint64_t & local_generation, bool & should_exit);
    void waitForCursor(uint64_t local_generation);
};

/// Byte size of a decoded entry for decoded_bytes accounting. Counts only the serialized buffer, so
/// window budgets underestimate resident memory for tiny entries (per-entry object overhead is ignored).
static size_t entryBytes(const LogEntryPtr & entry)
{
    return entry ? entry->get_buf().size() : 0;
}

/// Exclusive upper bound of log indices a fill cursor will produce.
static uint64_t cursorCoverageEnd(const LogReadPlan::FileSpan & cursor)
{
    chassert(cursor.count > 0);
    return cursor.first_index + cursor.count;
}

void ReadAheadReader::setReaderStateLocked(ReaderState s)
{
    state = s;
    fill_serve_cv.notify_all();
}

void ReadAheadReader::closeReaderLocked()
{
    ++generation;
    setReaderStateLocked(ReaderState::Closed);
}

void ReadAheadReader::markCompacted()
{
    std::lock_guard fill_serve_lock(fill_serve_mutex);
    setReaderStateLocked(ReaderState::Compacted);
}

bool ReadAheadReader::discardBeforeLocked(uint64_t index)
{
    bool changed = false;
    while (!decoded_entries.empty() && decoded_front_index < index)
    {
        popFrontLocked();
        changed = true;
    }

    /// Deque drained before index: advance the cursor so serve does not see a gap.
    /// appendChunk skips entries below decoded_front_index, so fill catches up correctly.
    if (decoded_entries.empty() && decoded_front_index < index)
    {
        decoded_front_index = index;
        changed = true;
    }

    return changed;
}

LogEntryPtr ReadAheadReader::popFrontLocked()
{
    auto entry = std::move(decoded_entries.front());
    decoded_bytes -= entryBytes(entry);
    ++decoded_front_index;
    decoded_entries.pop_front();
    return entry;
}

void ReadAheadReader::resetToIndexLocked(uint64_t index)
{
    ++generation;
    decoded_entries.clear();
    pending_cursors.clear();
    decoded_bytes = 0;
    decoded_front_index = index;
    resume_cursor.reset();
}

uint64_t ReadAheadReader::fillCoverageEndLocked() const
{
    /// Cursors are bounded; coverage is purely positional (first_index + count), no file access needed.
    if (!pending_cursors.empty())
        return cursorCoverageEnd(pending_cursors.back());
    if (resume_cursor.has_value())
        return cursorCoverageEnd(*resume_cursor);
    if (!decoded_entries.empty())
        return decoded_front_index + decoded_entries.size();
    return decoded_front_index;
}

void ReadAheadReader::setResumeCursorLocked(
    const ChangelogFileDescriptionPtr & file_description, size_t position, uint64_t first_index, size_t count)
{
    resume_cursor = LogReadPlan::FileSpan{
        .file_description = file_description,
        .position = position,
        .first_index = first_index,
        .count = count,
    };
}

void ReadAheadReader::resetFillCursorLocked()
{
    held_buf.reset();
    resume_cursor.reset();
    /// Wakes a serve waiting on drainReader's cleared-cursor clause, now true.
    fill_serve_cv.notify_all();
}

void ReadAheadReader::closeHeld()
{
    held_buf.reset();
    opened_disk.reset();
    opened_path.clear();
}

std::optional<LogReadPlan::FileSpan> ReadAheadReader::takeNextCursor(uint64_t & local_generation, bool & should_exit)
{
    std::lock_guard fill_serve_lock(fill_serve_mutex);
    if (state != ReaderState::Running)
    {
        should_exit = true;
        return std::nullopt;
    }
    should_exit = false;
    local_generation = generation;
    if (!pending_cursors.empty())
    {
        auto cursor = std::move(pending_cursors.front());
        pending_cursors.pop_front();
        /// Publish into resume_cursor atomically with the pop, so drainReader's "nothing queued"
        /// fallback check never sees a cursor removed from the queue but not yet visible anywhere.
        resume_cursor = cursor;
        return cursor;
    }

    return resume_cursor;
}

void ReadAheadReader::waitForCursor(uint64_t local_generation)
{
    std::unique_lock fill_serve_lock(fill_serve_mutex);
    fill_serve_cv.wait(
        fill_serve_lock,
        [&] TSA_NO_THREAD_SAFETY_ANALYSIS
        {
            return state != ReaderState::Running || generation != local_generation || !pending_cursors.empty()
                || resume_cursor.has_value();
        });
}

namespace
{

enum class AppendChunkResult : uint8_t
{
    Appended,
    RestartCursor,
    Exit,
};

enum class DecodeChunkStatus : uint8_t
{
    Ready,
    EndOfFile,
    Compacted,
    Error,
    FileMoved,
};

struct DecodeChunkResult
{
    uint64_t first_index = 0;
    DecodeChunkStatus status = DecodeChunkStatus::Ready;
};

/// Outcome of processing one fill cursor's worth of entries.
enum class CursorOutcome : uint8_t
{
    Eof,      /// file EOF: outer loop should handle the cache-boundary check
    Restart,  /// generation changed or file moved: outer loop should retake the next cursor
    Terminal, /// reader state is no longer Running: fillTask should return
};

enum class OpenResult : uint8_t
{
    Ready,
    Compacted,
    Error
};

/// Open the held read buffer for cursor, setting opened_disk/opened_path. Does not seek.
/// On compaction marks the reader and returns false; caller maps to OpenResult::Compacted.
bool openHeldBuffer(ReadAheadReader & reader, const LogReadPlan::FileSpan & cursor)
{
    return cursor.file_description->withReadLock(
        [&]
        {
            if (cursor.file_description->removed_from_disk)
            {
                reader.markCompacted();
                return false;
            }

            const DiskPtr & disk = cursor.file_description->disk;
            const std::string & path = cursor.file_description->path;
            reader.held_buf = disk->readFile(path, getReadSettings());
            reader.opened_disk = disk;
            reader.opened_path = path;
            return true;
        });
}

/// Ensure the held read buffer is open and positioned at cursor.position.
/// Does NOT write resume_cursor — that is the caller's responsibility (single write point in fillFromCursor).
OpenResult ensureOpenAt(ReadAheadReader & reader, const LogReadPlan::FileSpan & cursor, LoggerPtr log)
{
    bool need_seek = false;

    bool cursor_compacted = cursor.file_description->withReadLock(
        [&]
        {
            if (cursor.file_description->removed_from_disk)
            {
                reader.markCompacted();
                return true;
            }

            if (reader.held_buf)
            {
                const DiskPtr cur_disk = cursor.file_description->disk;
                const std::string & cur_path = cursor.file_description->path;
                if (reader.opened_disk != cur_disk || reader.opened_path != cur_path)
                    reader.closeHeld();
                else if (static_cast<size_t>(reader.held_buf->getPosition()) != cursor.position)
                    need_seek = true;
            }

            return false;
        });

    if (cursor_compacted)
        return OpenResult::Compacted;

    if (reader.held_buf && !need_seek)
        return OpenResult::Ready;

    ProfileEvents::increment(ProfileEvents::KeeperLogsReadAheadFillReopens);

    try
    {
        if (!reader.held_buf && !openHeldBuffer(reader, cursor))
            return OpenResult::Compacted;

        /// held_buf is guaranteed non-null here: openHeldBuffer only returns true after assigning it
        /// (IDisk::readFile throws rather than returning null on failure).
        chassert(reader.held_buf);
        reader.held_buf->seek(static_cast<off_t>(cursor.position), SEEK_SET);
        return OpenResult::Ready;
    }
    catch (...)
    {
        tryLogCurrentException(log, "While opening a file for filling entries");
        std::lock_guard fill_serve_lock(reader.fill_serve_mutex);
        reader.setReaderStateLocked(ReaderState::Error);
        return OpenResult::Error;
    }
}

/// Decode up to chunk_size log entries, stopping early once headroom_bytes is used up so a chunk
/// can't overshoot the byte budget. Always decodes at least one entry, even if it alone exceeds
/// headroom_bytes, so the fill always makes forward progress.
DecodeChunkResult decodeChunk(
    ReadAheadReader & reader,
    const LogReadPlan::FileSpan & cursor,
    uint64_t file_to_index,
    size_t chunk_size,
    size_t headroom_bytes,
    uint64_t & expected_idx,
    size_t & next_position,
    std::vector<LogEntryPtr> & chunk,
    LoggerPtr log)
{
    DecodeChunkResult result;
    result.first_index = expected_idx;
    chunk.clear();

    result.status = cursor.file_description->withReadLock(
        [&]
        {
            if (cursor.file_description->removed_from_disk)
                return DecodeChunkStatus::Compacted;

            const DiskPtr cur_disk = cursor.file_description->disk;
            const std::string & cur_path = cursor.file_description->path;
            if (reader.opened_disk != cur_disk || reader.opened_path != cur_path)
            {
                reader.closeHeld();
                return DecodeChunkStatus::FileMoved;
            }

            for (size_t k = 0; k < chunk_size; ++k)
            {
                if (expected_idx > file_to_index)
                    return DecodeChunkStatus::EndOfFile;

                try
                {
                    LogEntryPtr entry;
                    if (!decodeOneRecord(*reader.held_buf, cur_path, expected_idx, entry))
                    {
                        LOG_ERROR(log, "Index mismatch while reading from {}, expected index {}", cur_path, expected_idx);
                        return DecodeChunkStatus::Error;
                    }
                    const size_t entry_size = entryBytes(entry);
                    chunk.push_back(std::move(entry));
                    next_position = static_cast<size_t>(reader.held_buf->getPosition());
                    ++expected_idx;

                    /// Stop as soon as this entry crosses the remaining headroom.
                    if (entry_size >= headroom_bytes)
                        return DecodeChunkStatus::Ready;
                    headroom_bytes -= entry_size;
                }
                catch (...)
                {
                    tryLogCurrentException(log, fmt::format("While reading log entry at index {} from {}", expected_idx, cur_path));
                    return DecodeChunkStatus::Error;
                }
            }
            return DecodeChunkStatus::Ready;
        });

    ProfileEvents::increment(ProfileEvents::KeeperLogsReadAheadFillDecodedEntries, chunk.size());
    return result;
}

/// Append a decoded chunk to the reader's deque under fill_serve_mutex.
AppendChunkResult
appendChunk(ReadAheadReader & reader, uint64_t local_generation, uint64_t chunk_first_index, std::vector<LogEntryPtr> & chunk, LoggerPtr log)
{
    std::lock_guard fill_serve_lock(reader.fill_serve_mutex);
    if (reader.state != ReaderState::Running)
        return AppendChunkResult::Exit;
    if (reader.generation != local_generation)
    {
        reader.resetFillCursorLocked();
        return AppendChunkResult::RestartCursor;
    }

    const uint64_t append_index = reader.decoded_front_index + static_cast<uint64_t>(reader.decoded_entries.size());
    if (append_index < chunk_first_index)
    {
        LOG_ERROR(
            log,
            "Read-ahead fill produced a non-contiguous chunk starting at index {} while next append index is {}",
            chunk_first_index,
            append_index);
        reader.setReaderStateLocked(ReaderState::Error);
        return AppendChunkResult::Exit;
    }

    const size_t first_entry_to_append = static_cast<size_t>(std::min<uint64_t>(append_index - chunk_first_index, chunk.size()));
    for (size_t i = first_entry_to_append; i < chunk.size(); ++i)
    {
        reader.decoded_bytes += entryBytes(chunk[i]);
        reader.decoded_entries.push_back(std::move(chunk[i]));
    }
    reader.fill_serve_cv.notify_all();
    return AppendChunkResult::Appended;
}

/// Stream entries from one fill cursor into the reader's deque.
CursorOutcome fillFromCursor(
    ReadAheadReader & reader,
    const LogReadPlan::FileSpan & cursor,
    uint64_t local_generation,
    const ReadAheadSettings & settings,
    LoggerPtr log) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    chassert(cursor.count > 0);
    const uint64_t file_to_index = cursor.first_index + cursor.count - 1;
    const size_t chunk_size = settings.chunk_size;

    uint64_t expected_idx = cursor.first_index;
    size_t next_position = reader.held_buf ? static_cast<size_t>(reader.held_buf->getPosition()) : cursor.position;

    std::vector<LogEntryPtr> chunk;
    chunk.reserve(chunk_size);

    while (true)
    {
        /// A fully-consumed cursor exits via Eof instead of publishing a dead resume cursor.
        if (expected_idx > file_to_index)
            return CursorOutcome::Eof;

        /// Save the current decode position so the fill can resume from here on the next wakeup.
        {
            std::lock_guard fill_serve_lock(reader.fill_serve_mutex);
            /// Must re-check before publishing below: a generation bump means a serve-side reset
            /// happened, and publishing stale coverage could make installPlanLocked skip a needed install.
            if (reader.state != ReaderState::Running)
                return CursorOutcome::Terminal;
            if (reader.generation != local_generation)
            {
                reader.resetFillCursorLocked();
                return CursorOutcome::Restart;
            }
            reader.setResumeCursorLocked(
                cursor.file_description,
                next_position,
                expected_idx,
                static_cast<size_t>(file_to_index - expected_idx + 1));
        }

        /// Failpoint: wedge the fill for testing.
        FailPointInjection::pauseFailPoint(FailPoints::keeper_changelog_readahead_fill_wedge);

        /// Park at the full budget, but wake only at the low-water mark (hysteresis) so the fill
        /// doesn't re-park immediately after a single popped entry.
        size_t headroom_bytes = 0;
        {
            std::unique_lock fill_serve_lock(reader.fill_serve_mutex);
            if (reader.decoded_bytes >= reader.window_budget_bytes)
            {
                FailPointInjection::pauseFailPoint(FailPoints::keeper_changelog_readahead_park_armed);
                reader.fill_serve_cv.wait(
                    fill_serve_lock,
                    [&] TSA_NO_THREAD_SAFETY_ANALYSIS
                    {
                        return reader.state != ReaderState::Running || reader.generation != local_generation
                            || reader.decoded_bytes <= reader.lowWaterMarkLocked();
                    });
                if (reader.state != ReaderState::Running)
                    return CursorOutcome::Terminal;
                if (reader.generation != local_generation)
                {
                    reader.resetFillCursorLocked();
                    return CursorOutcome::Restart;
                }
                continue;
            }
            chassert(reader.window_budget_bytes > reader.decoded_bytes);
            headroom_bytes = reader.window_budget_bytes - reader.decoded_bytes;
        }

        const auto decoded
            = decodeChunk(reader, cursor, file_to_index, chunk_size, headroom_bytes, expected_idx, next_position, chunk, log);

        switch (decoded.status)
        {
            case DecodeChunkStatus::Compacted: {
                reader.markCompacted();
                return CursorOutcome::Terminal;
            }
            case DecodeChunkStatus::Error: {
                std::lock_guard fill_serve_lock(reader.fill_serve_mutex);
                reader.setReaderStateLocked(ReaderState::Error);
                return CursorOutcome::Terminal;
            }
            case DecodeChunkStatus::FileMoved: {
                /// held_buf was reset after detecting a cross-disk move inside withReadLock.
                /// Resume cursor already snapshotted at the top of this iteration.
                std::lock_guard fill_serve_lock(reader.fill_serve_mutex);
                if (reader.state != ReaderState::Running)
                    return CursorOutcome::Terminal;
                return CursorOutcome::Restart;
            }
            case DecodeChunkStatus::Ready:
            case DecodeChunkStatus::EndOfFile: break;
        }

        /// Append the decoded chunk (both Ready and EndOfFile paths produce partial or full chunks).
        {
            const auto append_result = appendChunk(reader, local_generation, decoded.first_index, chunk, log);
            if (append_result == AppendChunkResult::Exit)
                return CursorOutcome::Terminal;
            if (append_result == AppendChunkResult::RestartCursor)
                return CursorOutcome::Restart;
        }

        if (decoded.status == DecodeChunkStatus::EndOfFile)
            return CursorOutcome::Eof;
    }
}
}

/// Mark a reader Closed and erase it from the map. Fill task observes the state change and self-exits.
/// Taken by value, not by reference into the map, since erasing the entry below would dangle a reference.
void LogEntryStorage::retireReaderLocked(int32_t reader_id, std::shared_ptr<ReadAheadReader> reader)
{
    {
        std::lock_guard fill_serve_lock(reader->fill_serve_mutex);
        reader->closeReaderLocked();
    }
    peer_readers.erase(reader_id);
}

/// Close and discard all per-peer readers (and the commit reader). Self-locking (acquires readers_mutex).
void LogEntryStorage::closeAllReaders()
{
    std::lock_guard map_lock(readers_mutex);
    for (auto & [pid, reader] : peer_readers)
    {
        std::lock_guard fill_serve_lock(reader->fill_serve_mutex);
        reader->closeReaderLocked();
    }
    peer_readers.clear();
    /// Also close and drop commit_reader: serialized against tryPopCommitReadAhead by changelog_lock,
    /// so callers there see either the pre-reset reader or a clean nullptr miss, never a torn state.
    retireCommitReaderLocked();
}

/// Append bounded fill cursors covering `file`'s valid runs over [from_index, end_limit).
/// PRECONDITION: caller holds changelog_lock (shared); from_index is located and its location is in
/// `file`. Returns the exclusive end of the emitted coverage (== from_index when nothing to emit).
uint64_t LogEntryStorage::appendRunCursors(
    LogReadPlan::ReadAheadWindow & window, const ChangelogFileDescriptionPtr & file, uint64_t from_index, uint64_t end_limit) const
{
    /// Defense in depth: never emit a fill cursor into a compressed file regardless of caller.
    assertNotCompressed(file);

    const auto & vr = file->valid_runs;
    /// Clamp to the flushed-and-located prefix: exact end for sealed files, live bound for the active file.
    const uint64_t effective_end = std::min<uint64_t>(vr.end_index, logs_location.lastIndex() + 1);
    const uint64_t end = std::min(effective_end, end_limit);
    if (from_index >= end)
        return from_index;

    auto next_it = std::ranges::upper_bound(vr.runs, from_index, {}, &ChangelogFileDescription::ValidRuns::Run::first_index);
    if (next_it == vr.runs.begin())
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Valid-run metadata of {} does not cover located index {}", file->getPathSafe(), from_index);

    auto run_it = std::prev(next_it);

    /// End of the run following `it` (exclusive), or vr.end_index if `it` is the last run.
    const auto run_end_after = [&](auto it)
    {
        auto next = std::next(it);
        return next == vr.runs.end() ? vr.end_index : next->first_index;
    };

    /// A located index falling in a gap after the selected run means the runs drifted from
    /// logs_location -- fail fast rather than silently under-report coverage.
    const uint64_t selected_run_end = run_end_after(run_it);
    if (from_index >= selected_run_end)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR, "Valid-run metadata of {} does not cover located index {}", file->getPathSafe(), from_index);

    for (; run_it != vr.runs.end(); ++run_it)
    {
        const uint64_t run_begin = std::max(from_index, run_it->first_index);
        const uint64_t run_end = std::min(end, run_end_after(run_it));
        if (run_begin >= run_end)
            break;
        LogReadPlan::FileSpan cursor;
        cursor.file_description = file;
        cursor.first_index = run_begin;
        cursor.count = run_end - run_begin;
        cursor.position = run_begin == run_it->first_index
            ? run_it->start_position
            : logs_location.at(run_begin).position; /// clipped start: one lookup, index is located
        window.push_back(std::move(cursor));
    }
    return end;
}

void LogEntryStorage::appendNextFileCursors(LogReadPlan::ReadAheadWindow & window, uint64_t coverage_end) const
{
    if (coverage_end > logs_location.lastIndex())
        return;
    const auto & next_loc = logs_location.at(coverage_end);
    appendRunCursors(window, next_loc.file_description, coverage_end, logs_location.lastIndex() + 1);
}

/// Build a read-ahead plan: direct-read items via getReadPlan, plus speculative fill cursors covering
/// each touched file's valid runs, clipped to that file's first planned index, plus one extra file
/// beyond the touched range so the fill task is already primed for the next file boundary.
/// PRECONDITION: caller holds changelog_lock (shared).
LogReadPlan LogEntryStorage::getReadAheadPlan(uint64_t start, uint64_t end, int64_t max_size_bytes, uint64_t retained_start) const
{
    LogReadPlan plan = getReadPlan(start, end, max_size_bytes, retained_start);
    if (plan.logs_compacted)
        return plan;

    if (!readahead_settings.enabled)
        return plan;

    /// Emit each touched file's valid runs, clipped to that file's first planned index. A physical
    /// gap (rewrite hole) shows up as adjacent same-file spans in plan.items; the runs already
    /// describe both sides, so the second span is skipped. A non-FileSpan item marks the start of
    /// the terminal latest-cache suffix and ends the walk.
    LogReadPlan::ReadAheadWindow window;
    ChangelogFileDescriptionPtr prev_file;
    uint64_t coverage_end = 0;
    for (const auto & item : plan.items)
    {
        const auto * run = std::get_if<LogReadPlan::FileSpan>(&item);
        if (!run)
            break;
        if (run->file_description == prev_file)
        {
            chassert(run->first_index < coverage_end);
            continue;
        }
        prev_file = run->file_description;
        coverage_end = appendRunCursors(window, run->file_description, run->first_index, std::numeric_limits<uint64_t>::max());
    }

    if (prev_file)
        appendNextFileCursors(window, coverage_end);

    if (!window.empty())
        plan.read_ahead_window = std::move(window);
    return plan;
}

/// Build a plan for entry `index` on the commit path: the single entry plus bounded fill cursors
/// covering the flushed prefix, up to the commit window budget. The base item is built directly
/// from logs_location, not getReadPlan. Caller already checked getEntryFromMemory under the same
/// lock, so `index` is not in latest_logs_cache. PRECONDITION: caller holds changelog_lock (shared).
LogReadPlan LogEntryStorage::getCommitReadPlan(uint64_t index, uint64_t retained_start) const
{
    LogReadPlan plan;
    plan.start_index = index;
    plan.requested_entry_count = 1;
    plan.epoch = truncation_epoch.load();

    auto base_location = logs_location.find(index);
    if (!base_location)
    {
        if (index < retained_start)
        {
            /// Entry is below retained start -- compacted away (same handling as getReadPlan).
            plan.logs_compacted = true;
            return plan;
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Location of log entry with index {} is missing", index);
    }
    const auto & base_loc = *base_location;
    assertNotCompressed(base_loc.file_description);
    plan.items.emplace_back(
        LogReadPlan::FileSpan{
            .file_description = base_loc.file_description, .position = base_loc.position, .first_index = index, .count = 1});

    const bool can_use_commit_readahead = readahead_settings.commit_window_bytes != 0 && !latest_logs_cache.hasUnlimitedSpace();
    if (!can_use_commit_readahead)
        return plan;

    /// N+1 planning: covers the base file's remainder plus one file beyond it, bounded by
    /// the last located index (not commit_window_bytes, which only gates enablement above). No
    /// per-batch renewal here, so crossing into a third file costs one serve-wait before the next rebuild.
    LogReadPlan::ReadAheadWindow window;
    uint64_t coverage_end = appendRunCursors(window, base_loc.file_description, index, logs_location.lastIndex() + 1);
    appendNextFileCursors(window, coverage_end);
    if (!window.empty())
        plan.read_ahead_window = std::move(window);
    return plan;
}

/// Long-lived fill task per ReadAheadReader, running on readahead_pool.
/// Parks when the deque reaches the byte budget; wakes when the serve side consumes entries.
/// Also parks (rather than exiting) on reaching a cache boundary with no pending cursor, so the
/// reader survives file boundaries and gets re-armed by a later installPlanLocked() instead of
/// being retired and recreated.
/// Exits when state transitions out of Running.
void LogEntryStorage::fillTask(std::shared_ptr<ReadAheadReader> reader) const
try
{
    /// Every return below is preceded by a state transition out of Running; skip the check while an
    /// exception is unwinding, since the catch handler (not this scope) transitions state to Error then.
    SCOPE_EXIT({
        if (std::uncaught_exceptions() == 0)
        {
            std::lock_guard fill_serve_lock(reader->fill_serve_mutex);
            chassert(reader->state != ReaderState::Running);
        }
    });

    while (true)
    {
        uint64_t local_generation = 0;
        bool should_exit = false;
        auto current_cursor = reader->takeNextCursor(local_generation, should_exit);
        if (should_exit)
            return;

        if (!current_cursor.has_value())
        {
            reader->waitForCursor(local_generation);
            continue;
        }

        fiu_do_on(FailPoints::keeper_changelog_readahead_fill_exception,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "keeper_changelog_readahead_fill_exception");
        });

        if (ensureOpenAt(*reader, *current_cursor, log) != OpenResult::Ready)
            return;

        switch (fillFromCursor(*reader, *current_cursor, local_generation, readahead_settings, log))
        {
            case CursorOutcome::Terminal: return;
            case CursorOutcome::Restart: continue;
            case CursorOutcome::Eof: {
                /// The held buffer does not see records appended after it was opened (a prefilled file shows stale zeros instead), and
                /// `ensureOpenAt` does not seek at the same position. A remote disk keeps the buffer: a reopen can be an expensive GET.
                if (reader->opened_disk && reader->opened_disk == keeper_context->getLatestLogDisk() && !reader->opened_disk->isRemote())
                    reader->closeHeld();

                std::lock_guard fill_serve_lock(reader->fill_serve_mutex);
                reader->resume_cursor.reset();
                if (reader->state != ReaderState::Running)
                    return;
                /// About to park with nothing queued: wake any drainReader blocked in its serve wait
                /// so it falls back immediately instead of sleeping out its deadline.
                if (reader->pending_cursors.empty())
                {
                    reader->fill_serve_cv.notify_all();
                    FailPointInjection::pauseFailPoint(FailPoints::keeper_changelog_readahead_park_armed);
                }
                continue;
            }
        }
    }
}
catch (...)
{
    /// Block MEMORY_LIMIT_EXCEEDED so the cleanup below can't itself throw under memory pressure.
    LockMemoryExceptionInThread blocker{VariableContext::Global};
    tryLogCurrentException(log, "Read-ahead fill task failed");
    std::lock_guard fill_serve_lock(reader->fill_serve_mutex);
    reader->setReaderStateLocked(ReaderState::Error);
}

void LogEntryStorage::ensureReadAheadPoolLocked()
{
    /// Don't recreate the pool after shutdown — a fill task would capture `this` after teardown.
    if (is_shutdown || readahead_pool)
        return;
    /// Commit read-ahead is independent of readahead_settings.enabled; when commit_window_bytes > 0
    /// the pool reserves +1 thread/queue slot for it, on top of the peer threads.
    size_t peer_threads = 0;
    if (readahead_settings.enabled)
    {
        peer_threads = readahead_settings.pool_threads;
        if (peer_threads == 0)
            peer_threads = readahead_settings.max_peer_readers;
    }
    const size_t threads = peer_threads + 1;
    /// Double the per-reader slot count: a retired reader's fill task keeps its slot until it
    /// observes Closed and returns, so retire/recreate overlap can transiently need up to 2x.
    readahead_pool = std::make_unique<ThreadPool>(
        CurrentMetrics::KeeperChangelogReadAheadThreads,
        CurrentMetrics::KeeperChangelogReadAheadThreadsActive,
        CurrentMetrics::KeeperChangelogReadAheadThreadsScheduled,
        threads,
        threads,
        2 * (readahead_settings.max_peer_readers + 1),
        /*shutdown_on_exception_=*/false); /// a failed fill must not disable read-ahead process-wide
}

void LogEntryStorage::evictIdleReadersLocked(std::chrono::steady_clock::time_point now)
{
    /// Gate: only scan when the map is at capacity or enough time has elapsed since the last scan.
    /// This keeps the eviction check off the hot path when the map is small and readers are warm.
    /// NOTE: an idle reader may be reaped slightly later than eviction_timeout_ms when the gate
    /// suppresses the scan; terminal reaping in acquireReaderLocked covers the per-peer case.
    const bool at_capacity = peer_readers.size() >= readahead_settings.max_peer_readers;
    const auto gate_interval = std::chrono::milliseconds(readahead_settings.eviction_timeout_ms);
    const auto last_scan = lastEvictionScanTimePoint();
    if (!at_capacity && (now - last_scan) < gate_interval)
        return;
    last_eviction_scan_ticks.store(now.time_since_epoch().count(), std::memory_order_relaxed);

    const auto eviction_timeout = std::chrono::milliseconds(readahead_settings.eviction_timeout_ms);
    for (auto it = peer_readers.begin(); it != peer_readers.end();)
    {
        auto & r = it->second;
        if (now - r->last_access > eviction_timeout)
        {
            LOG_DEBUG(log, "Evicting idle read-ahead reader for peer {}", it->first);
            {
                std::lock_guard fill_serve_lock(r->fill_serve_mutex);
                r->closeReaderLocked();
            }
            it = peer_readers.erase(it);
        }
        else
        {
            ++it;
        }
    }

    /// The commit reader is exempt from capacity pressure but not from idle eviction.
    if (commit_reader && (now - commit_reader->last_access > eviction_timeout))
    {
        LOG_DEBUG(log, "Evicting idle commit read-ahead reader");
        retireCommitReaderLocked();
    }
}

void LogEntryStorage::evictIdleReadersIfNeeded()
{
    /// Skip taking readers_mutex entirely when clearly inside the gate interval.
    const auto now = std::chrono::steady_clock::now();
    const auto gate_interval = std::chrono::milliseconds(readahead_settings.eviction_timeout_ms);
    const auto last_scan = lastEvictionScanTimePoint();
    if ((now - last_scan) < gate_interval)
        return;

    std::lock_guard map_lock(readers_mutex);
    evictIdleReadersLocked(now);
}

/// Whether `reader` is unusable for any new plan: any non-Running state. A reader parked with
/// nothing queued (EOF at a boundary) is still Running -- installPlanLocked re-arms it rather than
/// forcing a retire+recreate.
static bool isReaderTerminalForPlan(ReadAheadReader & reader)
{
    std::lock_guard fill_serve_lock(reader.fill_serve_mutex);
    return reader.state != ReaderState::Running;
}

std::shared_ptr<ReadAheadReader>
LogEntryStorage::makeReaderLocked(uint64_t start_index, size_t budget_bytes, std::chrono::steady_clock::time_point now)
{
    /// readahead_pool can be null if shutdown() set is_shutdown before this call.
    if (!readahead_pool)
        return nullptr;

    auto new_reader = std::make_shared<ReadAheadReader>();
    new_reader->last_access = now;
    new_reader->decoded_front_index = start_index;
    new_reader->window_budget_bytes = budget_bytes;

    /// trySchedule never blocks: pool threads can stay pinned to a parked reader indefinitely, so a
    /// full queue is expected, not an error. Blocking here while holding readers_mutex would deadlock
    /// every other caller that needs it. Fail closed: caller falls back to a direct read instead.
    if (!readahead_pool->trySchedule([this, new_reader]() mutable { fillTask(new_reader); }))
    {
        ProfileEvents::increment(ProfileEvents::KeeperLogsReadAheadScheduleRejected);
        return nullptr;
    }

    ProfileEvents::increment(ProfileEvents::KeeperLogsReadAheadReadersCreated);

    return new_reader;
}

std::shared_ptr<ReadAheadReader>
LogEntryStorage::acquireReaderLocked(int32_t reader_id, const LogReadPlan & plan, std::chrono::steady_clock::time_point now)
{
    auto it = peer_readers.find(reader_id);
    if (it != peer_readers.end() && isReaderTerminalForPlan(*it->second))
    {
        retireReaderLocked(reader_id, it->second);
        it = peer_readers.end();
    }

    if (it == peer_readers.end())
    {
        if (peer_readers.size() >= readahead_settings.max_peer_readers)
        {
            LOG_DEBUG(
                log, "Read-ahead max_peer_readers ({}) reached, falling back for peer {}", readahead_settings.max_peer_readers, reader_id);
            return nullptr;
        }

        auto new_reader = makeReaderLocked(plan.start_index, readahead_settings.window_bytes, now);
        if (!new_reader)
            return nullptr;

        try
        {
            peer_readers[reader_id] = new_reader;
        }
        catch (...)
        {
            /// The fill task already holds the only other reference; without this, an unregistered
            /// reader is never closed and shutdown's pool drain waits on it forever.
            std::lock_guard fill_serve_lock(new_reader->fill_serve_mutex);
            new_reader->closeReaderLocked();
            throw;
        }
        return new_reader;
    }

    it->second->last_access = now;
    return it->second;
}

void LogEntryStorage::installPlanLocked(ReadAheadReader & reader, const LogReadPlan & plan) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    /// Terminal states: leave untouched; drainReader falls back to direct read. A reader parked with
    /// nothing queued is still Running and falls through to the Covered/Gap handling below, which
    /// re-arms it with fresh cursors.
    if (reader.state != ReaderState::Running)
        return;

    const uint64_t start = plan.start_index;

    /// Compute coverage_end BEFORE any clearing so the filter uses the live fill state.
    uint64_t coverage_end = 0;
    if (start < reader.decoded_front_index)
    {
        /// Backward rewind: clear state and reinstall from start.
        reader.resetToIndexLocked(start);
        coverage_end = start;
    }
    else
    {
        coverage_end = reader.fillCoverageEndLocked();
        if (start >= coverage_end)
        {
            /// Gap or fresh reader: fill will not reach start unaided; reset and install all.
            reader.resetToIndexLocked(start);
            coverage_end = start;
        }
        else
        {
            /// Covered: the fill is already at or past start. Advance the deque front to free
            /// byte budget, but keep resume_cursor/pending_cursors so the fill runs uninterrupted.
            if (reader.discardBeforeLocked(start))
                reader.fill_serve_cv.notify_all();
        }
    }

    if (!plan.read_ahead_window || plan.read_ahead_window->empty())
        return;

    /// Install only cursors contiguous with the live fill coverage; stop at the first hole. A run that
    /// grew past coverage_end (straddler) can't be clipped here and is dropped whole, along with
    /// everything after it -- installing across the hole would trip appendChunk's contiguity check
    /// and kill the reader. A later plan re-arms via the reset branch above once coverage_end catches up.
    size_t installed = 0;
    uint64_t expected_next = coverage_end;
    for (const auto & cursor : *plan.read_ahead_window)
    {
        if (cursorCoverageEnd(cursor) <= expected_next)
            continue;
        if (cursor.first_index != expected_next)
            break;
        reader.pending_cursors.push_back(cursor);
        expected_next = cursorCoverageEnd(cursor);
        ++installed;
    }

    ProfileEvents::increment(ProfileEvents::KeeperLogsReadAheadCursorsInstalled, installed);

    if (installed > 0)
        reader.fill_serve_cv.notify_all();
}

LogEntriesPtr LogEntryStorage::drainReader(int32_t reader_id, const std::shared_ptr<ReadAheadReader> & reader, const LogReadPlan & plan)
    TSA_NO_THREAD_SAFETY_ANALYSIS
{
    const auto serve_deadline = std::chrono::steady_clock::now() + std::chrono::milliseconds(readahead_settings.serve_wait_timeout_ms);

    /// Failpoint: wedge the serve wait for testing.
    FailPointInjection::pauseFailPoint(FailPoints::keeper_changelog_readahead_serve_wait);

    LogEntriesPtr result = nuraft::cs_new<std::vector<nuraft::ptr<nuraft::log_entry>>>();
    result->reserve(plan.requested_entry_count);

    const auto retire_reader = [&]
    {
        std::lock_guard map_lock(readers_mutex);
        if (reader_id == COMMIT_READER_ID)
        {
            if (commit_reader == reader)
                retireCommitReaderLocked();
            return;
        }
        auto it = peer_readers.find(reader_id);
        if (it != peer_readers.end() && it->second == reader)
            retireReaderLocked(reader_id, reader);
    };

    const auto advance_reader_to = [&](uint64_t index)
    {
        std::lock_guard fill_serve_lock(reader->fill_serve_mutex);
        reader->discardBeforeLocked(index);
        reader->fill_serve_cv.notify_all();
    };

    uint64_t current_index = plan.start_index;

    const auto fallback_from = [&](size_t item_idx, size_t consumed_from_current_item) -> LogEntriesPtr
    {
        if (result->size() >= plan.requested_entry_count)
            return result;

        chassert(current_index == plan.start_index + result->size());

        LogReadPlan fallback_plan;
        fallback_plan.items.insert(fallback_plan.items.end(), plan.items.begin() + static_cast<ssize_t>(item_idx), plan.items.end());
        fallback_plan.requested_entry_count = plan.requested_entry_count - result->size();
        /// A FileSpan only records its run's first-entry position, so re-decode from the run start
        /// (current_index - consumed_from_current_item) and skip the already-served prefix below.
        fallback_plan.start_index = current_index - consumed_from_current_item;
        /// Carry over the original plan's epoch so the staleness check below compares against the
        /// snapshot this data was actually planned under, not a fresh default 0.
        fallback_plan.epoch = plan.epoch;

        auto tail = executeReadPlan(fallback_plan, /*read_deadline_ms=*/0);
        if (!tail)
            return nullptr;

        for (size_t i = consumed_from_current_item; i < tail->size(); ++i)
            result->push_back(std::move((*tail)[i]));

        advance_reader_to(plan.start_index + result->size());
        return result;
    };

    for (size_t item_idx = 0; item_idx < plan.items.size(); ++item_idx)
    {
        const auto & item = plan.items[item_idx];

        if (std::holds_alternative<LogEntryPtr>(item))
        {
            /// Once a LogEntryPtr item appears, every remaining item is one too (plan invariant), so
            /// serve them all in one shot; advance_reader_to(current_index) after the loop syncs the
            /// deque once instead of per item.
            for (size_t tail_idx = item_idx; tail_idx < plan.items.size(); ++tail_idx)
            {
                const auto * tail_entry = std::get_if<LogEntryPtr>(&plan.items[tail_idx]);
                chassert(tail_entry);
                result->push_back(*tail_entry);
                ++current_index;
            }
            break;
        }

        const auto & run = std::get<LogReadPlan::FileSpan>(item);
        for (size_t consumed = 0; consumed < run.count;)
        {
            const uint64_t needed_index = run.first_index + consumed;
            std::unique_lock fill_serve_lock(reader->fill_serve_mutex);

            while (true)
            {
                if (reader->discardBeforeLocked(needed_index))
                    reader->fill_serve_cv.notify_all();

                if (reader->state == ReaderState::Compacted)
                {
                    fill_serve_lock.unlock();
                    retire_reader();
                    return nullptr;
                }

                if (reader->state == ReaderState::Error)
                {
                    fill_serve_lock.unlock();
                    retire_reader();
                    return fallback_from(item_idx, consumed);
                }

                if (!reader->decoded_entries.empty())
                {
                    if (reader->decoded_front_index == needed_index)
                    {
                        /// Pop the whole contiguous available prefix under one fill_serve_mutex hold
                        /// instead of reacquiring per entry; notify once, after releasing the lock.
                        const size_t bytes_before_pop = reader->decoded_bytes;
                        size_t popped = 0;
                        while (consumed < run.count && !reader->decoded_entries.empty()
                               && reader->decoded_front_index == run.first_index + consumed)
                        {
                            result->push_back(reader->popFrontLocked());
                            if (reader_id == COMMIT_READER_ID)
                                ProfileEvents::increment(ProfileEvents::KeeperLogsEntryReadFromCommitReadAhead);
                            ++consumed;
                            ++popped;
                        }
                        current_index = run.first_index + consumed;
                        const bool crossed_low_water = popped > 0 && reader->crossedLowWaterLocked(bytes_before_pop);
                        fill_serve_lock.unlock();
                        if (crossed_low_water)
                            reader->fill_serve_cv.notify_one();
                        break;
                    }

                    if (reader->decoded_front_index > needed_index)
                    {
                        /// discardBeforeLocked only ever advances the front, so an overlapping/retried
                        /// request for an already-served index can't be replayed from the deque.
                        fill_serve_lock.unlock();
                        return fallback_from(item_idx, consumed);
                    }
                }

                /// A parked-but-Running reader (nothing queued) won't produce needed_index without a
                /// fresh plan install, which can't happen from inside this wait -- give up immediately.
                if (reader->state == ReaderState::Closed
                    || (reader->state == ReaderState::Running && reader->pending_cursors.empty() && !reader->resume_cursor.has_value()))
                {
                    fill_serve_lock.unlock();
                    return fallback_from(item_idx, consumed);
                }

                const bool ready = reader->fill_serve_cv.wait_until(
                    fill_serve_lock,
                    serve_deadline,
                    [&]
                    {
                        /// Last clause mirrors the parked-with-nothing-queued check above, so an EOF
                        /// reached during this wait falls back immediately instead of sleeping it out.
                        return !reader->decoded_entries.empty() || reader->state != ReaderState::Running
                            || (reader->pending_cursors.empty() && !reader->resume_cursor.has_value());
                    });

                if (!ready)
                {
                    /// Serve directly but leave the fill running: resetting it here made every entry
                    /// lose on storage slower than the deadline, restarting the fill from nothing on
                    /// each serve. advance_reader_to below moves the deque past what we serve, so the
                    /// next request pops from it. Overlap is clamped by appendChunk, and a concurrent
                    /// writeAt closes every reader in cleanAfter rather than relying on this reset.
                    fill_serve_lock.unlock();
                    ProfileEvents::increment(ProfileEvents::KeeperLogsReadAheadTimeoutFallbacks);
                    return fallback_from(item_idx, consumed);
                }
            }
        }
    }

    advance_reader_to(current_index);
    return result;
}

/// Serve a read request using the per-peer read-ahead deque.
/// PRECONDITION: called WITHOUT changelog_lock.
LogEntriesPtr LogEntryStorage::serveReadAhead(int32_t reader_id, const LogReadPlan & plan) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    if (!plan.read_ahead_window || plan.logs_compacted)
    {
        /// The direct-read path otherwise skips eviction entirely once all peers are caught up to the tip.
        evictIdleReadersIfNeeded();
        return executeReadPlan(plan, /*read_deadline_ms=*/0);
    }

    const auto now = std::chrono::steady_clock::now();
    std::shared_ptr<ReadAheadReader> reader;
    {
        std::lock_guard map_lock(readers_mutex);
        if (!is_shutdown)
        {
            if (plan.epoch != truncation_epoch.load())
            {
                ProfileEvents::increment(ProfileEvents::KeeperLogsReadAheadPlanEpochMismatches);
                return nullptr;
            }

            ensureReadAheadPoolLocked();
            evictIdleReadersLocked(now);
            reader = acquireReaderLocked(reader_id, plan, now);

            if (reader && plan.epoch != truncation_epoch.load())
            {
                /// The plan's file positions may no longer describe current content after a concurrent
                /// writeAt; fail outright rather than fall back to executeReadPlan, whose items are
                /// equally stale.
                ProfileEvents::increment(ProfileEvents::KeeperLogsReadAheadPlanEpochMismatches);
                return nullptr;
            }
        }
    }
    if (!reader)
        return executeReadPlan(plan, /*read_deadline_ms=*/0);

    FailPointInjection::pauseFailPoint(FailPoints::keeper_changelog_readahead_pre_drain);

    {
        std::lock_guard fill_serve_lock(reader->fill_serve_mutex);
        installPlanLocked(*reader, plan);
    }

    auto served = drainReader(reader_id, reader, plan);

    /// The pre-drain check above narrows but doesn't close the race: a write_at can still close/rewrite
    /// readers while the drain was in flight. Peer-only: the commit path already re-checks post-serve
    /// in entry_at_ext with retry semantics.
    if (served && plan.epoch != truncation_epoch.load())
    {
        ProfileEvents::increment(ProfileEvents::KeeperLogsReadAheadPlanEpochMismatches);
        return nullptr;
    }

    return served;
}

/// Reuse commit_reader unless terminal (Closed/Compacted/Error), else retire and recreate lazily.
/// Returns nullptr if the pool is unavailable (post-shutdown).
std::shared_ptr<ReadAheadReader>
LogEntryStorage::acquireCommitReaderLocked(const LogReadPlan & plan, std::chrono::steady_clock::time_point now)
{
    if (commit_reader && isReaderTerminalForPlan(*commit_reader))
        retireCommitReaderLocked();

    if (!commit_reader)
        commit_reader = makeReaderLocked(plan.start_index, readahead_settings.commit_window_bytes, now);
    else
        commit_reader->last_access = now;

    return commit_reader;
}

void LogEntryStorage::retireCommitReaderLocked()
{
    if (!commit_reader)
        return;
    {
        std::lock_guard fill_serve_lock(commit_reader->fill_serve_mutex);
        commit_reader->closeReaderLocked();
    }
    commit_reader.reset();
}

LogEntryPtr LogEntryStorage::tryPopCommitReadAhead(uint64_t index)
{
    std::shared_ptr<ReadAheadReader> reader;
    {
        std::lock_guard map_lock(readers_mutex);
        reader = commit_reader;
        /// Refresh last_access: this fast path doesn't otherwise touch readers_mutex.
        if (reader)
            reader->last_access = std::chrono::steady_clock::now();
    }
    if (!reader)
        return nullptr;

    LogEntryPtr entry;
    bool crossed_low_water = false;
    {
        std::lock_guard fill_serve_lock(reader->fill_serve_mutex);
        /// Closed/Compacted/Error readers may hold content invalidated by writeAt/compaction; treat
        /// as a miss and rebuild from logs_location.
        if (reader->state != ReaderState::Running)
            return nullptr;
        if (reader->decoded_entries.empty() || reader->decoded_front_index != index)
            return nullptr;

        /// NuRaft's commit loop consumes one at a time, so this stays single-pop, but still applies
        /// the low-water crossing check, notifying only after releasing fill_serve_mutex.
        const size_t bytes_before_pop = reader->decoded_bytes;
        entry = reader->popFrontLocked();
        crossed_low_water = reader->crossedLowWaterLocked(bytes_before_pop);
    }

    if (crossed_low_water)
        reader->fill_serve_cv.notify_one(); /// frees window budget: wakes a parked fill
    ProfileEvents::increment(ProfileEvents::KeeperLogsEntryReadFromCommitReadAhead);
    return entry;
}

/// Serve a single-entry commit read: entry_at_ext handles cheap hits and the fast path under
/// changelog_lock; this only runs the miss path, without the lock.
LogEntryPtr LogEntryStorage::serveCommitEntry(uint64_t index, const LogReadPlan & plan) TSA_NO_THREAD_SAFETY_ANALYSIS
{
    chassert(plan.start_index == index);

    const auto direct_read = [&]() -> LogEntryPtr
    {
        LogReadPlan direct = plan;
        direct.read_ahead_window.reset();
        auto entries = executeReadPlan(direct, /*read_deadline_ms=*/0);
        if (entries == nullptr || entries->empty())
            return nullptr; /// genuinely gone (compacted/removed), or a stale epoch -- the caller
                             /// tells these apart via currentTruncationEpoch and retries on the latter.
        return (*entries)[0];
    };

    if (!plan.read_ahead_window || plan.logs_compacted)
        return direct_read();

    const auto now = std::chrono::steady_clock::now();
    std::shared_ptr<ReadAheadReader> reader;
    bool epoch_stale = false;
    {
        std::lock_guard map_lock(readers_mutex);
        ensureReadAheadPoolLocked();
        reader = acquireCommitReaderLocked(plan, now);
        epoch_stale = plan.epoch != truncation_epoch.load();
    }
    if (!reader)
        return direct_read();

    if (epoch_stale)
    {
        /// This plan's cursors were computed before a completed writeAt; installing them would poison
        /// `reader` with pre-truncation file positions. Skip install/drain and skip the direct-read
        /// fallback too (it would be discarded as stale anyway) -- the caller retries with a fresh plan.
        return nullptr;
    }

    {
        std::lock_guard fill_serve_lock(reader->fill_serve_mutex);
        installPlanLocked(*reader, plan);
    }

    if (auto entries = drainReader(COMMIT_READER_ID, reader, plan); entries != nullptr && !entries->empty())
        return (*entries)[0];

    /// On Compacted, drainReader returns nullptr without reading; since nullptr is fatal in NuRaft,
    /// retry once via blocking direct read and return nullptr only if the entry is genuinely gone.
    return direct_read();
}

void LogEntryStorage::getKeeperLogInfo(KeeperLogInfo & log_info) const
{
    log_info.latest_logs_cache_entries = latest_logs_cache.numberOfEntries();
    log_info.latest_logs_cache_size = latest_logs_cache.cache_size;

    std::lock_guard map_lock(readers_mutex);
    if (commit_reader)
    {
        std::lock_guard fill_serve_lock(commit_reader->fill_serve_mutex);
        log_info.commit_logs_cache_entries = commit_reader->decoded_entries.size();
        log_info.commit_logs_cache_size = commit_reader->decoded_bytes;
    }
}

bool LogEntryStorage::isConfigLog(uint64_t index) const
{
    return logs_with_config_changes.contains(index);
}

size_t LogEntryStorage::empty() const
{
    return logs_location.empty() && latest_logs_cache.empty();
}

size_t LogEntryStorage::size() const
{
    if (empty())
        return 0;

    size_t min_index = 0;
    size_t max_index = 0;

    if (!logs_location.empty())
    {
        min_index = logs_location.firstIndex();
        max_index = logs_location.lastIndex();
    }
    else
        min_index = latest_logs_cache.min_index_in_cache;

    if (!latest_logs_cache.empty())
        max_index = latest_logs_cache.max_index_in_cache;

    return max_index - min_index + 1;
}

size_t LogEntryStorage::getFirstIndex() const
{
    if (!logs_location.empty())
        return logs_location.firstIndex();

    if (!latest_logs_cache.empty())
        return latest_logs_cache.min_index_in_cache;

    return 0;
}

void LogEntryStorage::checkValidRunsConsistency() const
{
    logs_location.forEach(
        [](uint64_t index, const LogLocationView & loc)
        {
            const auto & vr = loc.file_description->valid_runs;
            chassert(index < vr.end_index);

            auto run_it = std::ranges::upper_bound(vr.runs, index, {}, &ChangelogFileDescription::ValidRuns::Run::first_index);
            chassert(run_it != vr.runs.begin());
            --run_it;

            if (index == run_it->first_index)
                chassert(loc.position == run_it->start_position);
        });

    if (logs_location.empty())
        return;

    std::unordered_set<const ChangelogFileDescription *> checked_files;
    logs_location.forEachFile(
        logs_location.firstIndex(),
        [&](const ChangelogFileDescriptionPtr & file)
        {
            if (!checked_files.insert(file.get()).second)
                return;

            const auto & runs = file->valid_runs.runs;
            for (size_t i = 1; i < runs.size(); ++i)
                chassert(runs[i - 1].first_index < runs[i].first_index);
        });
}

size_t LogEntryStorage::getReaderDecodedBytesForTests(int32_t reader_id) const
{
    std::shared_ptr<ReadAheadReader> reader;
    {
        std::lock_guard map_lock(readers_mutex);
        if (reader_id == COMMIT_READER_ID)
            reader = commit_reader;
        else if (auto it = peer_readers.find(reader_id); it != peer_readers.end())
            reader = it->second;
    }
    if (!reader)
        return 0;

    std::lock_guard fill_serve_lock(reader->fill_serve_mutex);
    return reader->decoded_bytes;
}

bool LogEntryStorage::hasCommitReaderForTests() const
{
    std::lock_guard map_lock(readers_mutex);
    return commit_reader != nullptr;
}

void LogEntryStorage::shutdown()
{
    if (is_shutdown.exchange(true))
        return;

    /// Mark all readers Closed, then drain the pool (which joins all scheduled fill tasks).
    std::unique_ptr<ThreadPool> readahead_pool_to_drain;
    {
        std::lock_guard map_lock(readers_mutex);
        for (auto & [pid, reader] : peer_readers)
        {
            std::lock_guard fill_serve_lock(reader->fill_serve_mutex);
            reader->closeReaderLocked();
        }
        peer_readers.clear();
        if (commit_reader)
        {
            std::lock_guard fill_serve_lock(commit_reader->fill_serve_mutex);
            commit_reader->closeReaderLocked();
        }
        commit_reader.reset();
        readahead_pool_to_drain = std::move(readahead_pool);
    }
    if (readahead_pool_to_drain)
    {
        try
        {
            readahead_pool_to_drain->wait();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to drain readahead pool");
        }
    }
}


ChangelogFileDescriptionPtr Changelog::getChangelogFileDescription(const std::filesystem::path & path)
{
    // we can have .bin.zstd so we cannot use std::filesystem stem and extension
    std::string filename_with_extension = path.filename();
    std::string_view filename_with_extension_view = filename_with_extension;

    auto first_dot = filename_with_extension.find('.');
    if (first_dot == std::string::npos)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Invalid changelog file {}", path.generic_string());

    Strings filename_parts;
    boost::split(filename_parts, filename_with_extension_view.substr(0, first_dot), boost::is_any_of("_"));
    if (filename_parts.size() < 3)
        throw Exception(ErrorCodes::CORRUPTED_DATA, "Invalid changelog {}", path.generic_string());

    auto result = std::make_shared<ChangelogFileDescription>();
    result->prefix = filename_parts[0];
    result->from_log_index = parse<uint64_t>(filename_parts[1]);
    result->to_log_index = parse<uint64_t>(filename_parts[2]);
    result->extension = std::string(filename_with_extension.substr(first_dot + 1));
    result->path = path.generic_string();
    result->is_compressed = chooseCompressionMethod(result->path, "") != CompressionMethod::None;
    return result;
}

void Changelog::readChangelog(ChangelogFileDescriptionPtr changelog_description, LogEntryStorage & entry_storage)
{
    ChangelogReader reader(changelog_description);
    reader.readChangelog(entry_storage, changelog_description->from_log_index, getLogger("Changelog"));
}

void Changelog::spliceChangelog(ChangelogFileDescriptionPtr source_changelog, ChangelogFileDescriptionPtr destination_changelog)
{
    CoordinationSettingsPtr settings = std::make_shared<CoordinationSettings>();
    auto keeper_context = std::make_shared<KeeperContext>(true, settings);
    keeper_context->setLogDisk(destination_changelog->disk);
    LogFileSettings log_file_settings
    {
        .compress_logs = chooseCompressionMethod(destination_changelog->path, "auto") != CompressionMethod::None
    };
    LogEntryStorage entry_storage{log_file_settings, ReadAheadSettings{}, keeper_context};
    readChangelog(source_changelog, entry_storage);

    if (!entry_storage.contains(destination_changelog->from_log_index) || !entry_storage.contains(destination_changelog->to_log_index))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Index range [{}, {}) is out of entries read from changelog {}",
            destination_changelog->from_log_index,
            destination_changelog->to_log_index + 1,
            source_changelog->path);

    std::map<uint64_t, ChangelogFileDescriptionPtr> existing_changelogs;
    ChangelogWriter writer(existing_changelogs, entry_storage, keeper_context, log_file_settings, /*move_changelog_cb_=*/{});
    writer.setFile(destination_changelog, WriteMode::Rewrite);

    for (auto i = destination_changelog->from_log_index; i <= destination_changelog->to_log_index; ++i)
    {
        auto entry = entry_storage.getEntry(i);
        writer.appendRecord(buildRecord(i, entry));
    }

    writer.finalize();
}

namespace
{

struct DiskInventory
{
    DiskPtr disk;
    size_t precedence = 0;
    std::vector<ChangelogFileDescriptionPtr> files;
    std::vector<std::pair<String, String>> markers; /// target basename, marker path
};

struct ChangelogRecoveryMarker
{
    DiskPtr disk;
    String path;
};

struct ChangelogRecoveryCandidate
{
    ChangelogFileDescriptionPtr description;
    size_t precedence = 0;
    std::optional<ChangelogRecoveryMarker> marker;
    bool has_unknown_marker_version = false;
    /// The marker is malformed, empty (legacy), or does not match the file.
    bool has_mismatched_marker = false;
    size_t file_size = 0;
};

/// Rank old/current/latest changelog disks by precedence and list changelog files and move markers on
/// each.
std::vector<DiskInventory> inventoryDisks(
    const LoggerPtr & log,
    const String & changelogs_detached_dir,
    uint64_t startup_read_max_streams,
    const std::vector<DiskPtr> & old_disks,
    const DiskPtr & main_disk,
    const DiskPtr & latest_disk)
{
    /// Inventory every distinct configured disk without reading contents or mutating storage.
    std::vector<DiskInventory> inventories;
    /// Disks added later take precedence.
    size_t next_precedence = 0;
    const auto add_disk = [&](const DiskPtr & candidate)
    {
        const size_t precedence = next_precedence;
        ++next_precedence;
        auto it = std::ranges::find(inventories, candidate, &DiskInventory::disk);
        if (it == inventories.end())
            inventories.push_back({.disk = candidate, .precedence = precedence, .files = {}, .markers = {}});
        else
            it->precedence = std::max(it->precedence, precedence);
    };
    for (const auto & old_disk : old_disks)
        add_disk(old_disk);
    add_disk(main_disk);
    add_disk(latest_disk);

    const auto inventory_disk = [&](DiskInventory & inventory)
    {
        LOG_TRACE(log, "Inventorying changelog disk {}", inventory.disk->getName());
        for (auto it = inventory.disk->iterateDirectory(""); it->isValid(); it->next())
        {
            const auto & name = it->name();
            if (name == changelogs_detached_dir)
                continue;
            /// `ChangelogPrefiller` relies on this rule: its spare file is `tmp_zero_filled_changelog.bin`, which no changelog has the
            /// name `zero_filled_changelog.bin` for, so a spare that a crash left is removed as an orphan marker. Do not change it without it.
            if (name.starts_with(tmp_keeper_file_prefix))
            {
                /// A disk can hold snapshots too. The snapshot recovery handles their markers, and it keeps the marker
                /// of a retained snapshot recovery copy, which must not be removed here as an orphan.
                if (std::string_view(name).substr(tmp_keeper_file_prefix.size()).starts_with("snapshot_"))
                    continue;
                LOG_TRACE(log, "Found changelog move marker {} on disk {}", it->path(), inventory.disk->getName());
                inventory.markers.emplace_back(name.substr(tmp_keeper_file_prefix.size()), it->path());
                continue;
            }
            if (!name.starts_with(DEFAULT_PREFIX))
            {
                LOG_WARNING(log, "Unknown file found in log directory: {}", name);
                continue;
            }
            auto description = Changelog::getChangelogFileDescription(it->path());
            description->disk = inventory.disk;
            LOG_TRACE(log, "Found changelog {} on disk {}", description->path, inventory.disk->getName());
            inventory.files.push_back(std::move(description));
        }
    };

    if (inventories.size() == 1)
    {
        inventory_disk(inventories.front());
    }
    else
    {
        const size_t pool_size = std::min<size_t>(startup_read_max_streams, inventories.size() - 1);
        ThreadPool pool(
            CurrentMetrics::KeeperChangelogStartupReadThreads,
            CurrentMetrics::KeeperChangelogStartupReadThreadsActive,
            CurrentMetrics::KeeperChangelogStartupReadThreadsScheduled,
            pool_size,
            /*max_free_threads_*/ 0,
            /*queue_size_*/ 0);
        for (auto & inventory : inventories | std::views::drop(1))
            pool.scheduleOrThrowOnError([&inventory, &inventory_disk] { inventory_disk(inventory); });
        inventory_disk(inventories.front());
        pool.wait();
    }

    return inventories;
}

/// Pair changelog files with their move markers and group same-start-index candidates; markers left
/// over after pairing are orphaned.
std::pair<std::map<uint64_t, std::vector<ChangelogRecoveryCandidate>>, std::vector<std::pair<DiskPtr, String>>> groupRecoveryCandidates(
    std::vector<DiskInventory> inventories)
{
    /// Group changelog files based on the starting index
    std::map<uint64_t, std::vector<ChangelogRecoveryCandidate>> groups;
    std::vector<std::pair<DiskPtr, String>> orphan_markers;
    for (auto & inventory : inventories)
    {
        std::unordered_map<String, String> markers;
        for (auto & [target_name, marker_path] : inventory.markers)
            markers.emplace(target_name, marker_path);

        for (auto & description : inventory.files)
        {
            ChangelogRecoveryCandidate candidate{
                .description = description,
                .precedence = inventory.precedence,
                .marker = std::nullopt};
            const String basename = fs::path(description->path).filename();
            if (auto marker_it = markers.find(basename); marker_it != markers.end())
            {
                candidate.marker = ChangelogRecoveryMarker{.disk = inventory.disk, .path = marker_it->second};
                markers.erase(marker_it);
            }
            groups[description->from_log_index].push_back(std::move(candidate));
        }
        for (auto & [name, marker_path] : markers)
            orphan_markers.emplace_back(inventory.disk, marker_path);
    }

    return {std::move(groups), std::move(orphan_markers)};
}

/// Resolve one starting-index group down to a single candidate, validating move markers and disk
/// precedence; `duplicates` collects the losing copies to keep as recovery backups. Returns nullptr if
/// every candidate in the group was removed.
ChangelogFileDescriptionPtr selectRecoveryCandidate(
    const LoggerPtr & log, std::vector<ChangelogRecoveryCandidate> & candidates, std::vector<ChangelogFileDescriptionPtr> & duplicates)
{
    /// Disk precedence decides. Copies on one disk are ordered by the file size, then by the end index and the path, so
    /// the choice does not depend on the directory order. Keeper only appends to an existing changelog file and never
    /// truncates it, also in `writeAt`: a torn copy is smaller than its source, and a copy that an older version
    /// appended to is larger. Limit: an older version can rewrite a torn changelog in place at its first index (it
    /// reopens it with `WriteMode::Rewrite`), and then nothing on disk tells the copies apart.
    const auto selection_key = [](const ChangelogRecoveryCandidate & candidate)
    {
        return std::tuple{
            candidate.precedence, candidate.file_size, candidate.description->to_log_index, candidate.description->path};
    };

    /// Classify every candidate before removing anything, so the decision does not depend on the order of the candidates.
    for (auto & candidate : candidates)
    {
        candidate.file_size = candidate.description->disk->getFileSize(candidate.description->path);
        if (!candidate.marker)
            continue;

        const auto marker = readKeeperMoveMarker(candidate.marker->disk, candidate.marker->path);
        if (!marker)
        {
            switch (marker.error())
            {
                case KeeperMoveMarkerParseError::UnknownVersion:
                    /// Only a newer server writes other marker versions, so this can only happen after a downgrade.
                    candidate.has_unknown_marker_version = true;
                    continue;
                case KeeperMoveMarkerParseError::LegacyEmpty:
                    /// Only older versions write an empty marker for a changelog: their move created it
                    /// before the copy and removed it after the copy, so the copy may be incomplete.
                    /// Treat it as malformed, i.e. as a mismatch below.
                    [[fallthrough]];
                case KeeperMoveMarkerParseError::Malformed:
                    break; /// handled as a mismatch below
            }
        }
        else if (candidate.file_size == marker->size
            && computeKeeperFileDigest(candidate.description->disk, candidate.description->path) == *marker)
        {
            LOG_TRACE(
                log,
                "Changelog {} on disk {} matches move marker {}, removing the marker",
                candidate.description->path,
                candidate.description->disk->getName(),
                candidate.marker->path);
            keepKeeperFileAndRemoveMoveMarker(
                candidate.description->disk, candidate.description->path, candidate.marker->disk, candidate.marker->path);
            candidate.marker.reset();
            continue;
        }

        candidate.has_mismatched_marker = true;
    }

    /// A copy with a mismatched marker is the destination of an interrupted move, and the source of that move is
    /// another candidate. Remove the copy only if such a candidate exists. Otherwise nothing proves which copy is
    /// complete: keep all of them, without their markers, and select one by disk precedence below.
    const bool has_replacement = std::ranges::any_of(candidates, [](const auto & candidate) { return !candidate.has_mismatched_marker; });
    for (auto it = candidates.begin(); it != candidates.end();)
    {
        if (!it->has_mismatched_marker)
        {
            ++it;
            continue;
        }

        if (!has_replacement)
        {
            LOG_WARNING(
                log,
                "Changelog {} on disk {} does not match move marker {}, and no other copy replaces it; removing the marker and "
                "keeping the changelog as a recovery candidate",
                it->description->path,
                it->description->disk->getName(),
                it->marker->path);
            keepKeeperFileAndRemoveMoveMarker(
                it->description->disk, it->description->path, it->marker->disk, it->marker->path);
            it->marker.reset();
            it->has_mismatched_marker = false;
            ++it;
            continue;
        }

        LOG_TRACE(
            log,
            "Changelog {} on disk {} does not match move marker {}, removing the changelog and marker",
            it->description->path,
            it->description->disk->getName(),
            it->marker->path);
        removeKeeperFileIfExists(it->description->disk, it->description->path);
        removeKeeperFileIfExists(it->marker->disk, it->marker->path);
        it = candidates.erase(it);
    }

    if (candidates.empty())
        return nullptr;

    /// This can only happen after a downgrade (a newer server wrote the markers).
    /// Keep the highest-precedence copy instead of dropping the last one.
    if (std::ranges::all_of(candidates, &ChangelogRecoveryCandidate::has_unknown_marker_version))
    {
        const auto fallback = std::ranges::max_element(candidates, {}, selection_key);
        LOG_WARNING(
            log,
            "All changelog recovery candidates for index {} have an unknown marker version; removing marker {} and using {} on disk {}",
            fallback->description->from_log_index,
            fallback->marker->path,
            fallback->description->path,
            fallback->description->disk->getName());
        removeKeeperFileIfExists(fallback->marker->disk, fallback->marker->path);
        fallback->marker.reset();
        fallback->has_unknown_marker_version = false;
    }

    std::erase_if(candidates, [&](const auto & candidate)
    {
        if (!candidate.has_unknown_marker_version)
            return false;

        LOG_WARNING(
            log,
            "Keeping changelog {} and unknown-version marker {} on disk {} as a recovery copy; excluding it from replay selection",
            candidate.description->path,
            candidate.marker->path,
            candidate.description->disk->getName());
        candidate.description->recovery_marker_path = candidate.marker->path;
        duplicates.push_back(candidate.description);
        return true;
    });

    const auto selected = std::ranges::max_element(candidates, {}, selection_key);
    for (const auto & candidate : candidates)
    {
        if (&candidate != &*selected)
        {
            LOG_WARNING(
                log,
                "Keeping duplicate changelog {} on disk {} as a recovery copy; using {} on disk {}",
                candidate.description->path,
                candidate.description->disk->getName(),
                selected->description->path,
                selected->description->disk->getName());
            duplicates.push_back(candidate.description);
        }
    }
    LOG_TRACE(
        log,
        "Using changelog {} from disk {}",
        selected->description->path,
        selected->description->disk->getName());
    return selected->description;
}

/// One entry per recovered start index: the changelog to use and the duplicate copies kept as
/// recovery copies (empty for a single copy).
struct RecoveredChangelog
{
    uint64_t index = 0;
    ChangelogFileDescriptionPtr changelog;
    std::vector<ChangelogFileDescriptionPtr> duplicates;
};

/// Use a single copy without a move marker directly, and resolve the other groups in a thread pool.
std::vector<RecoveredChangelog> resolveRecoveryGroups(
    const LoggerPtr & log, std::map<uint64_t, std::vector<ChangelogRecoveryCandidate>> groups, uint64_t startup_read_max_streams)
{
    std::vector<RecoveredChangelog> recovered;

    /// Process independent logical groups concurrently. Markers are resolved before disk precedence.
    std::vector<std::pair<uint64_t, std::vector<ChangelogRecoveryCandidate> *>> unresolved_groups;
    for (auto & [index, candidates] : groups)
    {
        if (candidates.size() == 1 && !candidates.front().marker)
        {
            const auto & candidate = candidates.front();
            LOG_TRACE(log, "Using changelog {} from disk {}", candidate.description->path, candidate.description->disk->getName());
            recovered.push_back({.index = index, .changelog = candidate.description, .duplicates = {}});
        }
        else
            unresolved_groups.emplace_back(index, &candidates);
    }

    /// Reserve the unresolved slots up front so the thread pool below can write into `recovered`
    /// without triggering a reallocation.
    const size_t first_unresolved = recovered.size();
    recovered.resize(first_unresolved + unresolved_groups.size());
    for (size_t i = 0; i < unresolved_groups.size(); ++i)
        recovered[first_unresolved + i].index = unresolved_groups[i].first;

    if (!unresolved_groups.empty())
    {
        const size_t pool_size = std::min<size_t>(startup_read_max_streams, unresolved_groups.size());
        ThreadPool pool(
            CurrentMetrics::KeeperChangelogStartupReadThreads,
            CurrentMetrics::KeeperChangelogStartupReadThreadsActive,
            CurrentMetrics::KeeperChangelogStartupReadThreadsScheduled,
            pool_size,
            /*max_free_threads_*/ 0,
            /*queue_size_*/ 0);
        for (size_t group_index = 0; group_index < unresolved_groups.size(); ++group_index)
        {
            pool.scheduleOrThrowOnError(
                [&, group_index]
                {
                    auto & entry = recovered[first_unresolved + group_index];
                    entry.changelog = selectRecoveryCandidate(log, *unresolved_groups[group_index].second, entry.duplicates);
                });
        }
        pool.wait();
    }

    /// `selectRecoveryCandidate` returns nullptr only when it removed every candidate in the group,
    /// before any duplicate could have been recorded.
    std::erase_if(recovered, [](const auto & entry) { return !entry.changelog; });
    return recovered;
}

void removeOrphanMarkers(const LoggerPtr & log, const std::vector<std::pair<DiskPtr, String>> & orphan_markers)
{
    for (const auto & marker : orphan_markers)
    {
        LOG_TRACE(log, "Removing orphaned changelog move marker {} from disk {}", marker.second, marker.first->getName());
        removeKeeperFileIfExists(marker.first, marker.second);
    }
}

}

Changelog::Changelog(
    LoggerPtr log_,
    LogFileSettings log_file_settings,
    FlushSettings flush_settings_,
    ReadAheadSettings readahead_settings_,
    KeeperContextPtr keeper_context_)
    : changelogs_detached_dir("detached")
    , rotate_interval(log_file_settings.rotate_interval)
    , compress_logs(log_file_settings.compress_logs)
    , force_sync(log_file_settings.force_sync)
    , startup_read_max_streams(
          log_file_settings.startup_read_max_streams == 0 ? getNumberOfCPUCoresToUse() : log_file_settings.startup_read_max_streams)
    , startup_read_buffer_size(log_file_settings.startup_read_buffer_size)
    , log(log_)
    , entry_storage(log_file_settings, readahead_settings_, keeper_context_)
    , write_operations(std::numeric_limits<size_t>::max())
    , append_completion_queue(std::numeric_limits<size_t>::max())
    , keeper_context(std::move(keeper_context_))
    , flush_settings(flush_settings_)
{
    try
    {
        /// Settings-layer NonZeroUInt64 can be bypassed by direct construction (gtests); re-check here.
        if (log_file_settings.startup_read_buffer_size == 0)
            throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS, "startup_read_buffer_size must be greater than 0");

        if (auto latest_log_disk = getLatestLogDisk();
            log_file_settings.force_sync && dynamic_cast<const DiskLocal *>(latest_log_disk.get()) == nullptr)
        {
            throw DB::Exception(
                DB::ErrorCodes::BAD_ARGUMENTS,
                "force_sync is set to true for logs but disk '{}' cannot satisfy such guarantee because it's not of type DiskLocal.\n"
                "If you want to use force_sync and same disk for all logs, please set keeper_server.log_storage_disk to a local disk.\n"
                "If you want to use force_sync and different disk only for old logs, please set 'keeper_server.log_storage_disk' to any "
                "supported disk and 'keeper_server.latest_log_storage_disk' to a local disk.\n"
                "Otherwise, disable force_sync",
                latest_log_disk->getName());
        }

        auto disk = getDisk();
        auto inventories = inventoryDisks(
            log, changelogs_detached_dir, startup_read_max_streams, keeper_context->getOldLogDisks(), disk, getLatestLogDisk());
        auto [groups, orphan_markers] = groupRecoveryCandidates(std::move(inventories));

        for (auto & entry : resolveRecoveryGroups(log, std::move(groups), startup_read_max_streams))
        {
            existing_changelogs.emplace(entry.index, entry.changelog);
            if (!entry.duplicates.empty())
                retained_duplicate_changelogs.emplace(entry.index, std::move(entry.duplicates));
        }
        removeOrphanMarkers(log, orphan_markers);

        if (existing_changelogs.empty())
            LOG_WARNING(log, "No logs exists in {}. It's Ok if it's the first run of clickhouse-keeper.", disk->getPath());

        /// Made before the threads: its constructor can throw (it starts the thread of the prefill), and a `ThreadFromGlobalPool` that
        /// is not joined must not be destroyed. It needs the files that are found above, but not the threads of this class: its
        /// callback is called only when a file is finished, which is after the start.
        current_writer = std::make_unique<ChangelogWriter>(
            existing_changelogs,
            entry_storage,
            keeper_context,
            log_file_settings,
            /*move_changelog_cb=*/[&](ChangelogFileDescriptionPtr changelog, std::string new_path, DiskPtr new_disk)
            { moveChangelogAsync(std::move(changelog), std::move(new_path), std::move(new_disk)); });

        background_changelog_operations_thread = std::make_unique<ThreadFromGlobalPool>([this] { backgroundChangelogOperationsThread(); });

        write_thread = std::make_unique<ThreadFromGlobalPool>([this] { writeThread(); });

        append_completion_thread = std::make_unique<ThreadFromGlobalPool>([this] { appendCompletionThread(); });
    }
    catch (...)
    {
        tryLogCurrentException(log);
        throw;
    }
}

bool Changelog::isPrefilledFileReadyForTests() const
{
    std::lock_guard lock(writer_mutex);
    return current_writer && current_writer->isPrefilledFileReady();
}

void Changelog::readChangelogAndInitWriter(uint64_t last_commited_log_index, uint64_t logs_to_keep, bool load_last_commited_entry)
{
    std::lock_guard writer_lock(writer_mutex);

    /// We must start to read from this log index
    uint64_t start_to_read_from = last_commited_log_index + 1;

    /// If we need to have some reserved log read additional `logs_to_keep` logs
    if (start_to_read_from > logs_to_keep)
        start_to_read_from -= logs_to_keep;
    else
        start_to_read_from = 1;

    /// Fewer reserved logs on disk than `logs_to_keep` asks for are warned about
    const uint64_t reserved_logs_start = start_to_read_from;
    if (load_last_commited_entry && last_commited_log_index > 0)
        start_to_read_from = std::min(start_to_read_from, last_commited_log_index);

    /// Files with to_log_index >= start_to_read_from, in from_log_index order.
    std::vector<ChangelogFileDescriptionPtr> in_scope_files;
    for (const auto & [from_idx, file_description] : existing_changelogs)
        if (file_description->to_log_index >= start_to_read_from)
            in_scope_files.push_back(file_description);

    /// Raw-seek reads are invalid for compressed files; only in-scope files matter (a stale
    /// compressed file below the snapshot shouldn't disable the feature).
    const bool any_in_scope_compressed
        = std::ranges::any_of(in_scope_files, [](const auto & file_description) { return file_description->is_compressed; });

    /// Positions in compressed files are decompressed offsets, so their entries must never be evicted.
    if (compress_logs || any_in_scope_compressed)
        entry_storage.ignoreLatestLogsCacheLimits();

    /// A single in-scope file has no parallelism to exploit; `startup_read_max_streams <= 1`
    /// (explicitly requested, or auto-resolved to 1 on a single-core machine) selects serial too.
    const bool use_serial_read = compress_logs || any_in_scope_compressed || force_serial_startup_read_for_test
        || startup_read_max_streams <= 1 || in_scope_files.size() <= 1;

    if (use_serial_read)
        readChangelogAndInitWriterSerialLocked(last_commited_log_index, start_to_read_from, reserved_logs_start);
    else
        readChangelogAndInitWriterParallelLocked(last_commited_log_index, start_to_read_from, reserved_logs_start, std::move(in_scope_files));

    initialized = true;
}

/// Keep this control flow in sync with replayStartupMetadata, which mirrors it over metadata only.
void Changelog::readChangelogAndInitWriterSerialLocked(
    uint64_t last_commited_log_index, uint64_t start_to_read_from, uint64_t reserved_logs_start)
{
    std::optional<ChangelogReadResult> last_log_read_result;

    /// Last log has some free space to write
    bool last_log_is_not_complete = false;

    uint64_t last_read_index = 0;

    uint64_t remove_logs_before_index = 0;
    /// Got through changelog files in order of start_index
    for (const auto & [changelog_start_index, changelog_description_ptr] : existing_changelogs)
    {
        const auto & changelog_description = *changelog_description_ptr;
        /// [from_log_index.>=.......start_to_read_from.....<=.to_log_index]
        if (changelog_description.to_log_index >= start_to_read_from)
        {
            if (!last_log_read_result) /// still nothing was read
            {
                checkFirstChangelogFile(
                    changelog_description.from_log_index,
                    changelog_description.to_log_index,
                    last_commited_log_index,
                    reserved_logs_start,
                    log);
            }
            else if (changelog_description.from_log_index > last_read_index && (changelog_description.from_log_index - last_read_index) > 1)
            {
                /// If the gap is before the last committed log index, we can remove the logs before the gap
                /// because they are already present in the existing snapshot
                if (isChangelogGapCoveredBySnapshot(changelog_description.from_log_index, last_commited_log_index))
                {
                    LOG_INFO(
                        log,
                        "Found gap in changelogs from {} to {}, but these entries are already present in the existing snapshot (last committed: {}). "
                        "Removing logs before index {}.",
                        last_read_index,
                        changelog_description.from_log_index,
                        last_commited_log_index,
                        changelog_description.from_log_index);
                    remove_logs_before_index = changelog_description.from_log_index;
                    entry_storage.clear();
                    last_log_read_result.reset();
                }
                else
                {
                    if (!last_log_read_result->error)
                    {
                        throw Exception(
                            ErrorCodes::CORRUPTED_DATA,
                            "Some records were lost, last found log index {}, while the next log index on disk is {}. Manual intervention "
                            "is necessary for recovery but removing changelogs can lead to data loss.",
                            last_read_index,
                            changelog_description.from_log_index);
                    }

                    LOG_WARNING(
                        log,
                        "The log ends at index {} with a read error, and the next changelog starts at index {}. The changelogs after the "
                        "gap are removed",
                        last_read_index,
                        changelog_description.from_log_index);
                    break;
                }
            }

            ChangelogReader reader(changelog_description_ptr);
            auto log_read_result = reader.readChangelog(entry_storage, start_to_read_from, log);

            applyReadResult(*changelog_description_ptr, log_read_result);

            /// We didn't find the first required log in this changelog so we move to the next changelog
            /// This can happen in case we failed to rename changelog to a name with correct first and last log index
            if (log_read_result.first_read_index == 0)
            {
                LOG_TRACE(log, "Changelog is empty or contains only logs before {}", start_to_read_from);
                continue;
            }

            last_log_read_result = std::move(log_read_result);

            if (last_log_read_result->last_read_index != 0)
                last_read_index = last_log_read_result->last_read_index;

            last_log_read_result->log_start_index = changelog_description.from_log_index;

            if (last_log_read_result->last_read_index != 0)
                max_log_id.store(last_log_read_result->last_read_index, std::memory_order_relaxed);

            /// How many entries we have in the last changelog
            uint64_t log_count = changelog_description.expectedEntriesCountInLog();

            /// Unfinished log
            last_log_is_not_complete = last_log_read_result->error || last_log_read_result->total_entries_read_from_log < log_count;
        }
    }

    std::optional<LastChangelogReadOutcome> last_log_read_outcome;
    if (last_log_read_result)
        last_log_read_outcome = LastChangelogReadOutcome{
            .log_start_index = last_log_read_result->log_start_index,
            .last_read_index = last_log_read_result->last_read_index,
            .error = last_log_read_result->error,
            .compressed_log = last_log_read_result->compressed_log};

    finalizeChangelogsAfterRead(
        last_commited_log_index,
        remove_logs_before_index,
        last_log_read_outcome,
        last_log_is_not_complete);
}

bool Changelog::truncateZeroTail(ChangelogFileDescription & description, uint64_t valid_end)
{
    DiskPtr disk;
    std::string path;
    uint64_t size = 0;
    description.withReadLock(
        [&]
        {
            disk = description.disk;
            path = description.path;
        });

    try
    {
        fiu_do_on(FailPoints::keeper_changelog_zero_tail_truncate_error,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "keeper_changelog_zero_tail_truncate_error");
        });

        /// A compressed file or a file on a non-local disk cannot be cut: its positions or sizes are not those of the file
        /// on disk. This is rare (a torn zstd header that starts with zeros, or a failed cut at the finish before a move to
        /// the log disk). The caller then marks the file, and nothing appends after the zeros.
        if (description.is_compressed || !dynamic_cast<const DiskLocal *>(disk.get()))
        {
            LOG_WARNING(
                log,
                "Cannot truncate the zeros after the last record of changelog {}: it is {}",
                path,
                description.is_compressed ? "compressed" : "not on a local disk");
            return false;
        }

        size = disk->getFileSize(path);
        disk->truncateFile(path, valid_end);

        /// The new size must be durable before anything appends to the file or moves it.
        auto buffer = disk->writeFile(path, DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Append);
        buffer->sync();
        buffer->finalize();
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Cannot truncate the zero tail of changelog {}", path));
        return false;
    }

    ProfileEvents::increment(ProfileEvents::KeeperChangelogZeroTailTruncations);
    LOG_INFO(log, "Changelog {} ends with zeros after its last record, truncated from {} to {} bytes", path, size, valid_end);
    return true;
}

void Changelog::finalizeChangelogsAfterRead(
    uint64_t last_commited_log_index,
    uint64_t remove_logs_before_index,
    std::optional<LastChangelogReadOutcome> last_log_read_outcome,
    bool last_log_is_not_complete)
{
    if (remove_logs_before_index)
        removeAllLogFilesBefore(remove_logs_before_index);

    const auto disk = getDisk();
    const auto latest_log_disk = getLatestLogDisk();

    /// Changelogs whose startup move left an unpublished copy on `disk` that could not be removed.
    /// The failure is kept on the changelog, so the move is not retried during this startup.
    std::mutex unresolved_moves_mutex;
    std::unordered_set<const ChangelogFileDescription *> unresolved_moves;

    /// Move a changelog to `disk` at startup. A failed move is logged, and the changelog stays where it is.
    /// Returns a recovery copy for the source when the move published the changelog on `disk` but could
    /// not remove the source. The caller must register it in `retained_duplicate_changelogs`, so that
    /// `writeAt` retires it with its range: otherwise a rewrite that supersedes the range would remove
    /// only the registered changelog, and restart would replay the obsolete entries of the surviving
    /// source.
    const auto move_to_disk_at_startup = [&](const ChangelogFileDescriptionPtr & description) -> ChangelogFileDescriptionPtr
    {
        const auto source_disk = description->disk;
        const auto source_path = description->path;
        const auto move_result = moveChangelogBetweenDisks(source_disk, description, disk, source_path, keeper_context);
        if (move_result)
            return nullptr;

        if (move_result.error() == KeeperMoveError::DestinationPublishedSourceRemovalFailed)
        {
            LOG_WARNING(
                log,
                "Changelog {} was moved to disk {} at startup, but its source remained on disk {}; retiring it as a "
                "recovery copy",
                source_path,
                disk->getName(),
                source_disk->getName());
            return makeLeftoverSourceCopy(*description, source_disk, source_path);
        }

        /// As in the background moves, the unpublished destination must not survive: it may
        /// be complete and match its move marker, so it would resurrect the range on restart
        /// after `writeAt` rewrites or supersedes it. If it cannot be removed, the failure is
        /// kept on the changelog, and a `writeAt` that would touch the range fails, which terminates Keeper.
        if (description->withReadLock([&] { return description->disk != disk; }))
        {
            try
            {
                LOG_WARNING(
                    log,
                    "Removing unpublished copy {} of changelog {} from disk {} after a failed move at startup",
                    source_path,
                    description->getPathSafe(),
                    disk->getName());
                /// A leftover move marker without its destination is an orphan that startup removes.
                removeKeeperFileIfExists(disk, source_path);
            }
            catch (...)
            {
                tryLogCurrentException(log, fmt::format("Failed to remove unpublished copy {} of changelog", source_path));
                description->setMoveError(std::current_exception());
                std::lock_guard lock(unresolved_moves_mutex);
                unresolved_moves.insert(description.get());
            }
        }
        return nullptr;
    };

    /// Zero bytes after the last record are the clean end of a file, but nothing may be written after them: the writer
    /// opens an existing file with `O_APPEND`, and the records would land behind the zeros, where the next read stops.
    /// So cut the zeros off, and make that durable, before the writer is initialized or any file is moved.
    for (const auto & [start_index, description] : existing_changelogs)
    {
        if (!description->zero_tail_valid_end.has_value())
            continue;

        const bool truncated = truncateZeroTail(*description, *description->zero_tail_valid_end);
        description->zero_tail_valid_end.reset();
        if (truncated)
            continue;

        /// Fail closed: nothing ever appends after the zeros of this file (`Changelog::writeAt` rotates instead)
        description->broken_at_end = true;

        /// The last file is not continued either, the writer starts a new one as for a read error
        if (last_log_read_outcome && last_log_read_outcome->log_start_index == description->from_log_index)
            last_log_read_outcome->error = true;
    }

    const auto move_from_latest_logs_disks = [&](uint64_t start_index, auto & description)
    {
        /// check if we need to move completed log to another disk
        if (latest_log_disk != disk && latest_log_disk == description->disk
            && !isOccupiedByRetainedCopy(start_index, disk, description->path))
        {
            if (auto leftover_source = move_to_disk_at_startup(description))
                retained_duplicate_changelogs[start_index].push_back(std::move(leftover_source));
        }
    };

    /// With prefill, the start waits once, for a bounded time, for the first spare, before it decides what to do with the last file:
    /// a file that is reopened for append is never prefilled, so the unfinished last file is not continued if a spare is ready (see
    /// below). Without prefill this is false at once.
    const bool prefilled_file_ready = current_writer->waitForPrefilledFile();

    /// we can have empty log (with zero entries) and last_log_read_outcome will be initialized
    if (!last_log_read_outcome || entry_storage.empty()) /// We just may have no logs (only snapshot or nothing)
    {
        /// Just to be sure they don't exist
        removeAllLogs(/*remove_recovery_copies=*/false);
        max_log_id.store(last_commited_log_index, std::memory_order_relaxed);
    }
    else if (max_log_id.load(std::memory_order_relaxed) < last_commited_log_index) /// If we have more fresh snapshot than our logs
    {
        LOG_WARNING(
            log,
            "Our most fresh log_id {} is smaller than stored data in snapshot {}. It can indicate data loss. Removing outdated logs.",
            max_log_id.load(std::memory_order_relaxed),
            last_commited_log_index);

        removeAllLogs(/*remove_recovery_copies=*/true);
        max_log_id.store(last_commited_log_index, std::memory_order_relaxed);
    }
    else if (last_log_is_not_complete) /// if it's complete just start new one
    {
        chassert(last_log_read_outcome != std::nullopt);
        chassert(!existing_changelogs.empty());

        /// The files after the last file that the read used are removed (see `removeAllLogsAfter`): an empty one is deleted, any
        /// other is moved to `detached`. A file that stayed would be picked by `writeAt` (inside the range of the continued file)
        /// or reused by `rotate`.
        removeAllLogsAfter(last_log_read_outcome->log_start_index);

        /// Continue to write into incomplete existing log if it didn't finish with error
        auto & description = existing_changelogs[last_log_read_outcome->log_start_index];

        const auto remove_invalid_logs = [&]
        {
            /// This log, even if it finished with error shouldn't be removed
            chassert(existing_changelogs.contains(last_log_read_outcome->log_start_index));
            chassert(existing_changelogs.find(last_log_read_outcome->log_start_index)->first == existing_changelogs.rbegin()->first);
        };

        if (last_log_read_outcome->last_read_index == 0) /// If it's broken or empty log then remove it
        {
            LOG_INFO(log, "Removing changelog {} because it's empty", description->path);
            remove_invalid_logs();
            description->disk->removeFile(description->path);
            existing_changelogs.erase(last_log_read_outcome->log_start_index);
            entry_storage.cleanAfter(last_log_read_outcome->log_start_index - 1);
        }
        else if (last_log_read_outcome->error)
        {
            LOG_INFO(log, "Changelog {} read finished with error but some logs were read from it, file will not be removed", description->path);
            remove_invalid_logs();
            entry_storage.cleanAfter(last_log_read_outcome->last_read_index);
            description->broken_at_end = true;
            move_from_latest_logs_disks(last_log_read_outcome->log_start_index, description);
        }
        /// don't mix compressed and uncompressed writes
        else if (compress_logs == last_log_read_outcome->compressed_log)
        {
            if (prefilled_file_ready)
            {
                /// A file that is reopened for append is never prefilled. So when a spare is ready, finish the last file as a
                /// rotation does (name it by its last index, move it to the log disk), and the writer starts in the prefilled file.
                LOG_INFO(log, "Changelog {} is not continued because the next file is prefilled, a new changelog starts after it", description->path);

                std::string new_path = description->path;
                if (last_log_read_outcome->last_read_index != description->to_log_index)
                {
                    new_path = formatChangelogPath(
                        description->prefix, description->from_log_index, last_log_read_outcome->last_read_index, description->extension);
                    description->to_log_index = last_log_read_outcome->last_read_index;
                }

                moveChangelogAsync(description, std::move(new_path), getDisk());
                description->waitAllAsyncOperations();
            }
            else
            {
                current_writer->noteNoPrefilledFile();
                initWriter(description);
            }
        }
    }
    else if (last_log_read_outcome.has_value())
    {
        /// As above: the files after the last file that the read used are removed (see `removeAllLogsAfter`), a file that stayed
        /// would be reused by `rotate` at the next index
        removeAllLogsAfter(last_log_read_outcome->log_start_index);
        move_from_latest_logs_disks(
            last_log_read_outcome->log_start_index, existing_changelogs.at(last_log_read_outcome->log_start_index));
    }

    /// Changelogs that start after the last read index have no readable entries: for example, an
    /// empty changelog after the changelog the writer resumed, or one at the first index to write.
    /// The writer reaches their first index sooner or later: at startup below, or by a rotation,
    /// which can happen at any index when `max_size` is set. `rotate` would then reuse the existing
    /// description and rewrite the changelog in place, on a disk that may be neither the latest log
    /// disk nor one where `sync` makes the entries durable. Detach them so that the writer always
    /// creates its changelog on the latest log disk. Their recovery copies are retained until the
    /// writer appends: see `removeRetainedChangelogCopiesSupersededByWriter`.
    for (auto itr = existing_changelogs.upper_bound(max_log_id.load(std::memory_order_relaxed)); itr != existing_changelogs.end();)
    {
        const auto current = itr;
        ++itr;
        if (current->second->disk == latest_log_disk)
            continue;

        LOG_INFO(
            log,
            "Changelog {} on disk {} has no entries to read and the writer would reach its first index, detaching it",
            current->second->path,
            current->second->disk->getName());
        removeExistingLogs(current, itr, /*remove_recovery_copies=*/false);
    }

    /// Start new log if we don't initialize writer from previous log. All logs can be "complete".
    if (!current_writer->isFileSet())
        current_writer->rotate(max_log_id.load(std::memory_order_relaxed) + 1);

    /// Move files to correct disks
    auto latest_start_index = current_writer->getStartIndex();
    const auto last_index_to_place = max_log_id.load(std::memory_order_relaxed);
    std::vector<ChangelogFileDescriptionPtr> placement_moves;
    for (const auto & [start_index, description] : existing_changelogs)
    {
        /// The changelogs that start after the last read index and survived the cleanup above are on
        /// the latest log disk, and a later rotation can reuse them in place. They must stay there:
        /// `rotate` refuses to rewrite a changelog on another disk.
        if (start_index > last_index_to_place)
        {
            chassert(description->disk == latest_log_disk);
            continue;
        }

        /// The active log stays on the disk where the writer opened it.
        /// A move to latest_log_disk can fail during initialization.
        if (start_index == latest_start_index)
        {
            chassert(description == current_writer->getCurrentFileDescription());
            continue;
        }

        if (description->disk != disk && !unresolved_moves.contains(description.get())
            && !isOccupiedByRetainedCopy(start_index, disk, description->path))
            placement_moves.push_back(description);
    }
    if (!placement_moves.empty())
    {
        /// Sources that a move published to `disk` but could not remove. They are registered as recovery
        /// copies after the pool finishes.
        std::mutex leftover_sources_mutex;
        std::vector<ChangelogFileDescriptionPtr> leftover_sources;
        ThreadPool pool(
            CurrentMetrics::KeeperChangelogStartupReadThreads,
            CurrentMetrics::KeeperChangelogStartupReadThreadsActive,
            CurrentMetrics::KeeperChangelogStartupReadThreadsScheduled,
            std::min<uint64_t>(startup_read_max_streams, placement_moves.size()),
            /*max_free_threads_*/ 0,
            /*queue_size_*/ 0);
        for (const auto & description : placement_moves)
        {
            pool.scheduleOrThrowOnError(
                [&, description]
                {
                    if (auto copy = move_to_disk_at_startup(description))
                    {
                        std::lock_guard lock(leftover_sources_mutex);
                        leftover_sources.push_back(std::move(copy));
                    }
                });
        }
        pool.wait();

        for (auto & copy : leftover_sources)
        {
            const auto from_log_index = copy->from_log_index;
            retained_duplicate_changelogs[from_log_index].push_back(std::move(copy));
        }
    }
}

void Changelog::readChangelogAndInitWriterParallelLocked(
    uint64_t last_commited_log_index,
    uint64_t start_to_read_from,
    uint64_t reserved_logs_start,
    std::vector<ChangelogFileDescriptionPtr> in_scope_files)
{
    chassert(in_scope_files.size() > 1);
    chassert(startup_read_max_streams > 0);

    const bool unlimited_cache_mode = entry_storage.isUnlimitedCacheMode();

    ReadSettings read_settings = getReadSettings();
    read_settings.local_fs_settings.buffer_size = startup_read_buffer_size;
    read_settings.remote_fs_settings.buffer_size = startup_read_buffer_size;

    /// (1) parallel read. `results` outlives the pool, so its destructor joins all tasks first.
    /// Never more threads than files.
    const uint64_t pool_size = std::min<uint64_t>(startup_read_max_streams, in_scope_files.size());
    chassert(pool_size > 0);
    std::vector<ChangelogFileStartupReadResult> results(in_scope_files.size());
    Stopwatch read_watch;
    {
        ThreadPool pool(
            CurrentMetrics::KeeperChangelogStartupReadThreads,
            CurrentMetrics::KeeperChangelogStartupReadThreadsActive,
            CurrentMetrics::KeeperChangelogStartupReadThreadsScheduled,
            pool_size,
            /*max_free_threads_*/ 0,
            /*queue_size_*/ 0);
        for (size_t i = 0; i < in_scope_files.size(); ++i)
            pool.scheduleOrThrowOnError([&, i]
            {
                results[i] = readChangelogFile(in_scope_files[i], start_to_read_from, read_settings, unlimited_cache_mode, log);
            });
        /// Tasks catch into results[i] instead of rethrowing; replayStartupMetadata rethrows a
        /// fatal at the point serial would have opened that file.
        pool.wait();
    }
    ProfileEvents::increment(ProfileEvents::KeeperChangelogStartupReadMicroseconds, read_watch.elapsedMicroseconds());

    uint64_t total_entries = 0;
    uint64_t total_bytes = 0;
    for (const auto & result : results)
    {
        total_entries += result.read_result.total_entries_read_from_log;
        total_bytes += result.read_result.total_bytes_read_from_log;
    }
    ProfileEvents::increment(ProfileEvents::KeeperChangelogStartupReadEntries, total_entries);
    ProfileEvents::increment(ProfileEvents::KeeperChangelogStartupReadBytes, total_bytes);

    /// (2) metadata replay, decisions only. (3) build entry_storage state from the result.
    Stopwatch stitch_watch;
    StitchState stitch_state = replayStartupMetadata(results, start_to_read_from, reserved_logs_start, last_commited_log_index, log);
    for (const size_t i : stitch_state.read_result_indices)
        applyReadResult(*results[i].file_description, results[i].read_result);
    materializeEntryStorage(entry_storage, results, stitch_state, unlimited_cache_mode);
    max_log_id.store(stitch_state.last_read_index, std::memory_order_relaxed);
    ProfileEvents::increment(ProfileEvents::KeeperChangelogStartupStitchMicroseconds, stitch_watch.elapsedMicroseconds());

    /// (4) disposition -- same tail as the serial path
    std::optional<LastChangelogReadOutcome> last_log_read_outcome;
    if (stitch_state.last_log_read_result)
        last_log_read_outcome = LastChangelogReadOutcome{
            .log_start_index = stitch_state.last_log_read_result->log_start_index,
            .last_read_index = stitch_state.last_log_read_result->last_read_index,
            .error = stitch_state.last_log_read_result->error,
            .compressed_log = stitch_state.last_log_read_result->compressed_log};

    finalizeChangelogsAfterRead(
        last_commited_log_index,
        stitch_state.remove_logs_before_index,
        last_log_read_outcome,
        stitch_state.last_log_is_not_complete);

    /// (5) seed the cache with the last live entry (skipped in unlimited mode). Reads max_log_id,
    /// not stitch_state.last_read_index, since finalizeChangelogsAfterRead may have trimmed it.
    if (!unlimited_cache_mode && !entry_storage.empty())
    {
        const auto last_index = max_log_id.load(std::memory_order_relaxed);
        auto last_entry = entry_storage.getEntry(last_index);
        chassert(last_entry);
        entry_storage.addEntryToLatestCache(last_index, last_entry);
    }
}

void Changelog::initWriter(ChangelogFileDescriptionPtr description)
{
    if (description->expectedEntriesCountInLog() != rotate_interval)
        LOG_TRACE(
            log,
            "Looks like rotate_logs_interval was changed, current {}, expected entries in last log {}",
            rotate_interval,
            description->expectedEntriesCountInLog());

    LOG_TRACE(log, "Continue to write into {}", description->path);

    prepareChangelogForAppend(description);
    current_writer->setFile(std::move(description), WriteMode::Append);
}

void Changelog::prepareChangelogForAppend(const ChangelogFileDescriptionPtr & description)
{
    /// The sources that background moves of the changelog could not remove are stale copies of its range,
    /// retired with the other copies below.
    auto leftover_move_sources = description->withWriteLock([&] { return std::exchange(description->leftover_move_sources, {}); });
    for (auto & [source_disk, source_path] : leftover_move_sources)
        retained_duplicate_changelogs[description->from_log_index].push_back(
            makeLeftoverSourceCopy(*description, std::move(source_disk), std::move(source_path)));

    auto log_disk = description->disk;
    auto latest_log_disk = getLatestLogDisk();
    if (log_disk != latest_log_disk)
    {
        /// The move keeps the path and overwrites whatever is at it on the latest disk. A recovery copy
        /// that startup retained there was never compared with this changelog and can be the only
        /// complete copy of the range, so it is archived first.
        detachRetainedChangelogCopyAt(description->from_log_index, latest_log_disk, description->path);

        if (auto leftover_source = moveChangelogBetweenDisksForAppend(log_disk, description, latest_log_disk, keeper_context))
        {
            LOG_WARNING(
                log,
                "Changelog {} was moved to disk {}, but its source remained on disk {}; retiring it as a recovery copy",
                description->path,
                latest_log_disk->getName(),
                leftover_source->first->getName());
            retained_duplicate_changelogs[description->from_log_index].push_back(
                makeLeftoverSourceCopy(*description, std::move(leftover_source->first), std::move(leftover_source->second)));
        }
    }

    /// The registered changelog is now at its final location, so a retained recovery copy that a move
    /// landed on is recognized as the registered file itself. Every other copy of the range becomes
    /// stale once entries are appended or rewritten: a rotation can rename the appended changelog, and
    /// on restart a stale copy under the old name would then win and lose entries or leave a gap.
    removeRetainedChangelogCopies(description->from_log_index, *description);
}

namespace
{

    std::string getCurrentTimestampFolder()
    {
        const auto timestamp = LocalDateTime{std::time(nullptr)};
        return fmt::format(
            "{:02}{:02}{:02}T{:02}{:02}{:02}",
            timestamp.year(),
            timestamp.month(),
            timestamp.day(),
            timestamp.hour(),
            timestamp.minute(),
            timestamp.second());
    }

}

DiskPtr Changelog::getDisk() const
{
    return keeper_context->getLogDisk();
}

DiskPtr Changelog::getLatestLogDisk() const
{
    return keeper_context->getLatestLogDisk();
}

void Changelog::removeExistingLogs(ChangelogIter begin, ChangelogIter end, bool remove_recovery_copies)
{
    for (auto itr = begin; itr != end;)
    {
        const uint64_t from_log_index = itr->first;
        auto & changelog_description = itr->second;

        detachChangelogFile(*changelog_description);
        if (remove_recovery_copies)
            removeRetainedChangelogCopies(from_log_index, *changelog_description);
        itr = existing_changelogs.erase(itr);
    }
}

void Changelog::removeAllLogsAfter(uint64_t remove_after_log_start_index)
{
    auto start_to_remove_from_itr = existing_changelogs.upper_bound(remove_after_log_start_index);
    if (start_to_remove_from_itr == existing_changelogs.end())
        return;

    LOG_WARNING(log, "Removing changelogs after the last changelog that the read used");

    /// This runs at startup: the recovery copies of the removed ranges are kept until the writer
    /// appends, see `removeRetainedChangelogCopiesSupersededByWriter`.
    for (auto itr = start_to_remove_from_itr; itr != existing_changelogs.end();)
    {
        const auto & description = itr->second;
        const auto & file_disk = description->disk;

        if (!file_disk->existsFile(description->path))
        {
            itr = existing_changelogs.erase(itr);
        }
        else if (file_disk->getFileSize(description->path) == 0)
        {
            LOG_INFO(log, "Removing the empty changelog {}", description->path);
            removeKeeperFileIfExists(file_disk, description->path);
            itr = existing_changelogs.erase(itr);
        }
        else
        {
            auto next = std::next(itr);
            removeExistingLogs(itr, next, /*remove_recovery_copies=*/false);
            itr = next;
        }
    }
}

void Changelog::removeAllLogFilesBefore(uint64_t remove_before_log_start_index)
{
    auto end_to_remove_to_itr = existing_changelogs.lower_bound(remove_before_log_start_index);
    if (end_to_remove_to_itr == existing_changelogs.begin())
        return;

    /// Remove all changelogs that come before the specified index
    LOG_WARNING(log, "Removing changelogs that go before specified changelog entry");
    removeExistingLogs(existing_changelogs.begin(), end_to_remove_to_itr, /*remove_recovery_copies=*/true);
}

void Changelog::removeAllLogs(bool remove_recovery_copies)
{
    LOG_WARNING(log, "Removing all changelogs");
    removeExistingLogs(existing_changelogs.begin(), existing_changelogs.end(), remove_recovery_copies);
    entry_storage.clear();
}

ChangelogRecord Changelog::buildRecord(uint64_t index, const LogEntryPtr & log_entry)
{
    ChangelogRecord record;
    record.header.version = ChangelogVersion::V1;
    record.header.index = index;
    record.header.term = log_entry->get_term();
    record.header.value_type = log_entry->get_val_type();
    auto buffer = log_entry->get_buf_ptr();
    if (buffer)
        record.header.blob_size = buffer->size();
    else
        record.header.blob_size = 0;

    record.blob = buffer;

    return record;
}
void Changelog::appendCompletionThread()
{
    bool append_ok = false;
    while (append_completion_queue.pop(append_ok))
    {
        // we shouldn't start the raft_server before sending it here
        if (auto raft_server_locked = raft_server.lock())
            raft_server_locked->notify_log_append_completion(append_ok);
        else
            LOG_INFO(log, "Raft server is not set in LogStore.");
    }
}

void Changelog::writeThread()
{
    /// The only consumer of an exception escaping this thread is the catch-all below, which calls
    /// `std::terminate`. Rotation allocates (the file buffer, and the zstd buffer when logs are
    /// compressed), so under memory pressure a refused allocation kills the process outright.
    LockMemoryExceptionInThread blocker{VariableContext::Global};

    WriteOperation write_operation;
    bool batch_append_ok = true;
    size_t pending_appends = 0;

    /// Flush request that we delay to batch it with more appends and to limit the flush frequency.
    /// A newer Flush request subsumes an older pending one: its index is not less,
    /// and one completion notification is enough for both.
    std::optional<Flush> pending_flush;

    /// We don't start a flush earlier than min_time_between_fsyncs_ms after the start of the previous flush.
    std::chrono::steady_clock::time_point earliest_next_flush_time{};

    const auto flush_logs = [&](const Flush & flush)
    {
        LOG_TEST(log, "Flushing {} logs", pending_appends);

        earliest_next_flush_time
            = std::chrono::steady_clock::now() + std::chrono::milliseconds(flush_settings.min_time_between_fsyncs_ms);

        {
            std::lock_guard writer_lock(writer_mutex);
            current_writer->flush();
            batch_append_ok = !first_unwritten_index || *first_unwritten_index > flush.index;
        }

        {
            std::lock_guard lock{durable_idx_mutex};
            if (!batch_append_ok)
                *flush.failed = true;
            else if (flush.epoch == durable_idx_epoch)
                last_durable_idx = flush.index;
        }

        pending_appends = 0;
    };

    const auto notify_append_completion = [&]
    {
        durable_idx_cv.notify_all();

        // we need to call completion callback in another thread because it takes a global lock for the NuRaft server
        // NuRaft will in some places wait for flush to be done while having the same global lock leading to deadlock
        // -> future write operations are blocked by flush that cannot be completed because it cannot take NuRaft lock
        // -> NuRaft won't leave lock until its flush is done
        if (!append_completion_queue.push(batch_append_ok))
            LOG_WARNING(log, "Changelog is shut down");
    };

    try
    {
        /// NuRaft writes a batch of request by first calling multiple store requests, i.e. AppendLog
        /// finished by a flush request
        /// We assume that after some number of appends, we always get flush request
        while (true)
        {
            if (pending_flush)
            {
                bool do_flush = false;

                if (!batch_append_ok)
                {
                    /// An append failed, fail the flush without batching more operations.
                    do_flush = true;
                }
                else if (const auto now = std::chrono::steady_clock::now(); now < earliest_next_flush_time)
                {
                    /// Wait out the flush throttling interval, batching all appends that arrive in the meantime.
                    /// (The batch may exceed max_flush_batch_size since we can't flush earlier anyway.)
                    /// tryPop returns false either when the timeout expires or on shutdown; flush in both cases.
                    const auto timeout = std::chrono::ceil<std::chrono::milliseconds>(earliest_next_flush_time - now);
                    do_flush = !write_operations.tryPop(write_operation, timeout.count());
                }
                else
                {
                    /// Flush if we have the maximum allowed number of pending appends
                    /// or no more operations are immediately available for batching.
                    do_flush = pending_appends >= flush_settings.max_flush_batch_size || !write_operations.tryPop(write_operation);
                }

                if (do_flush)
                {
                    if (batch_append_ok)
                    {
                        flush_logs(*pending_flush);
                    }
                    else
                    {
                        std::lock_guard lock{durable_idx_mutex};
                        *pending_flush->failed = true;
                    }

                    notify_append_completion();
                    pending_flush.reset();
                    batch_append_ok = true;
                    continue;
                }
            }
            else if (!write_operations.pop(write_operation))
            {
                break;
            }

            chassert(initialized);

            if (auto * append_log = std::get_if<AppendLog>(&write_operation))
            {
                if (!batch_append_ok)
                    continue;

                FailPointInjection::pauseFailPoint(FailPoints::keeper_changelog_write_thread_before_append);

                std::lock_guard writer_lock(writer_mutex);
                chassert(current_writer);

                /// Writing an entry after an unwritten one would leave a gap in the changelog file.
                if (first_unwritten_index && append_log->index > *first_unwritten_index)
                {
                    batch_append_ok = false;
                    continue;
                }

                /// Startup keeps the recovery copies of the range of a new writer, and of the ranges it
                /// detached, as long as nothing is written. Once the writer appends, they are stale: a
                /// rotation can rename the active changelog, and on restart a stale copy under the old
                /// name would win and lose entries, or a copy of a detached range would be the only
                /// changelog of that range and replay its obsolete entries over the appended ones.
                if (!retained_duplicate_changelogs.empty())
                {
                    try
                    {
                        removeRetainedChangelogCopiesSupersededByWriter();
                    }
                    catch (...)
                    {
                        tryLogCurrentException(log, "Failed to remove retained recovery copies of the active changelog, failing the append");
                        batch_append_ok = false;
                        /// The entry is not written: record it as the first unwritten one, as a failed `appendRecord`
                        /// does, so that no later flush reports it durable and no later append leaves a gap before it.
                        first_unwritten_index = append_log->index;
                        continue;
                    }
                }

                batch_append_ok = current_writer->appendRecord(buildRecord(append_log->index, append_log->log_entry));
                if (batch_append_ok)
                    first_unwritten_index.reset();
                else
                    first_unwritten_index = append_log->index;
                ++pending_appends;
            }
            else
            {
                pending_flush = std::get<Flush>(write_operation);
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Write thread failed, aborting");
        std::terminate();
    }
}


void Changelog::appendEntry(uint64_t index, const LogEntryPtr & log_entry)
{
    if (!initialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Changelog must be initialized before appending records");

    entry_storage.addEntry(index, log_entry);
    max_log_id.store(index, std::memory_order_relaxed);

    if (!write_operations.push(AppendLog{index, log_entry}))
        LOG_WARNING(log, "Changelog is shut down");
}

void Changelog::waitSupersededChangelogRemovals(const std::vector<ChangelogFileOperationPtr> & removes, uint64_t index)
{
    for (const auto & op : removes)
    {
        op->done.wait(false);
        if (auto error = op->getError())
        {
            tryLogException(
                std::move(error),
                log,
                fmt::format(
                    "Failed to remove a superseded changelog while rewriting at index {}. Terminating to avoid an inconsistent changelog state",
                    index),
                LogsLevel::fatal);
            std::terminate();
        }
    }
}

void Changelog::writeAt(uint64_t index, const LogEntryPtr & log_entry)
{
    if (!initialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Changelog must be initialized before writing records");

    /// wait for all appends to finish before changing active changelog file
    flush();

    {
        /// After flush(), last_durable_idx == old max_log_id. But we are about to
        /// truncate entries from 'index' onward and rewrite them. The new entries
        /// are not durable until the write thread fsyncs them, so we must decrease
        /// last_durable_idx to reflect that entries at 'index' and beyond are no
        /// longer durably persisted. Without this, the NuRaft follower durability
        /// loop would see the stale high value and skip waiting for the fsync.
        std::lock_guard lock{durable_idx_mutex};
        ++durable_idx_epoch;
        last_durable_idx = std::min(last_durable_idx, index - 1);
    }

    /// Superseded-segment removals; wait outside writer_mutex so writeThread is not pinned on unlinks.
    std::vector<ChangelogFileOperationPtr> pending_superseded_removes;

    {
        std::lock_guard lock(writer_mutex);
        /// This write_at require to overwrite everything in this file and also in previous file(s)
        const bool go_to_previous_file = index < current_writer->getStartIndex();

        if (go_to_previous_file)
        {
            auto index_changelog = existing_changelogs.lower_bound(index);

            ChangelogFileDescriptionPtr description{nullptr};

            if (index_changelog->first == index) /// exactly this file starts from index
                description = index_changelog->second;
            else
                description = std::prev(index_changelog)->second;

            description->waitAllAsyncOperations();
            /// The rewrite supersedes every later changelog, which is removed below. Removal unlinks only
            /// the registered file: a copy left on another disk by a failed move of a superseded changelog
            /// would resurrect its obsolete entries on restart. Wait for the moves of the superseded
            /// changelogs, and fail the rewrite before modifying anything if one of them left such a copy.
            for (auto itr = existing_changelogs.upper_bound(index); itr != existing_changelogs.end(); ++itr)
                itr->second->waitAllAsyncOperations();

            /// Append only to a file that is not broken at end (the records would land after its garbage, where the next start
            /// does not read them). The writer keeps the encoding of the file, so a file of the other encoding than `compress_logs`
            /// is appended in its own encoding, and the next rotation starts a file in the encoding of the setting. Otherwise
            /// write a new file that starts at `index`.
            if (description->broken_at_end)
            {
                if (description->from_log_index == index)
                {
                    /// The rewrite supersedes the whole broken changelog. Remove it with its recovery copies
                    /// before starting the new changelog: otherwise the new changelog would collide with it
                    /// in `existing_changelogs`, and the writer would rewrite the broken file in place, on
                    /// a disk that may be neither the latest log disk nor one where `sync` is durable.
                    /// Wait under `writer_mutex`: the new changelog can reuse the path of the removed one.
                    LOG_INFO(log, "Removing changelog {} with broken end because it is rewritten from its start", description->path);
                    auto removes = removeChangelogAndRecoveryCopiesAsync(index, description);
                    existing_changelogs.erase(index);
                    waitSupersededChangelogRemovals(removes, index);
                }
                else
                {
                    /// The new changelog starting at `index` supersedes the retained copies from `index`
                    /// on, and the selected changelog wins over them for the entries before it.
                    removeRetainedChangelogCopies(description->from_log_index, *description);
                    LOG_INFO(log, "Cannot write into {} because it has broken changelog at end, rotating", description->path);
                }
                /// The active changelog starts after `index`, so it is removed below. Do not finalize and
                /// move it to the log disk: a failed move could leave a copy that the removal does not know.
                current_writer->getCurrentFileDescription()->marked_as_deleted = true;
                current_writer->rotate(index);
            }
            else
            {
                prepareChangelogForAppend(description);

                LOG_INFO(log, "Writing into {}", description->path);
                /// See above: the active changelog is removed below, so it must not be moved.
                current_writer->getCurrentFileDescription()->marked_as_deleted = true;
                current_writer->setFile(std::move(description), WriteMode::Append);
            }

            /// Remove all subsequent files if overwritten something in previous one
            auto to_remove_itr = existing_changelogs.upper_bound(index);
            for (auto itr = to_remove_itr; itr != existing_changelogs.end();)
            {
                auto pending_removes = removeChangelogAndRecoveryCopiesAsync(itr->first, itr->second);
                pending_superseded_removes.insert(
                    pending_superseded_removes.end(),
                    std::make_move_iterator(pending_removes.begin()),
                    std::make_move_iterator(pending_removes.end()));
                itr = existing_changelogs.erase(itr);
            }
        }
        else
        {
            removeRetainedChangelogCopies(current_writer->getStartIndex(), *current_writer->getCurrentFileDescription());
        }
    }

    /// Append the rewrite only after superseded changelog files are gone.
    waitSupersededChangelogRemovals(pending_superseded_removes, index);

    /// Remove redundant logs from memory
    /// Everything >= index must be removed
    entry_storage.cleanAfter(index - 1);

    /// Now we can actually override entry at index
    appendEntry(index, log_entry);
}

void Changelog::compact(uint64_t up_to_log_index)
{
    if (!initialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Changelog must be initialized before compacting records");

    Stopwatch watch;

    /// wait for all appends to finish before removing the active changelog file
    flush();

    std::lock_guard lock(writer_mutex);
    LOG_INFO(log, "Compact logs up to log index {}, our max log id is {}", up_to_log_index, max_log_id.load(std::memory_order_relaxed));

    bool remove_all_logs = false;
    if (up_to_log_index > max_log_id.load(std::memory_order_relaxed))
    {
        LOG_INFO(log, "Seems like this node recovers from leaders snapshot, removing all logs");
        /// If we received snapshot from leader we may compact up to more fresh log
        max_log_id.store(up_to_log_index, std::memory_order_relaxed);
        remove_all_logs = true;
    }

    /// No live record at or after first_unwritten_index is on disk, so a compaction past it covers every file.
    if (first_unwritten_index && *first_unwritten_index <= up_to_log_index)
        remove_all_logs = true;

    bool need_rotate = false;
    for (auto itr = existing_changelogs.begin(); itr != existing_changelogs.end();)
    {
        auto & changelog_description = *itr->second;
        auto path = changelog_description.getPathSafe();
        /// Remove all completely outdated changelog files
        if (remove_all_logs || changelog_description.to_log_index <= up_to_log_index)
        {
            if (current_writer && changelog_description.from_log_index == current_writer->getStartIndex())
            {
                LOG_INFO(
                    log,
                    "Trying to remove log {} which is current active log for write. Possibly this node recovers from snapshot",
                    path);
                need_rotate = true;
            }

            LOG_INFO(log, "Removing changelog {} because of compaction", path);
            removeChangelogAndRecoveryCopiesAsync(itr->first, itr->second);
            changelog_description.marked_as_deleted = true;

            itr = existing_changelogs.erase(itr);
        }
        else /// Files are ordered, so all subsequent should exist
            break;
    }

    entry_storage.cleanUpTo(up_to_log_index + 1);

    if (first_unwritten_index)
        first_unwritten_index = std::max(*first_unwritten_index, up_to_log_index + 1);

    if (need_rotate)
        current_writer->rotate(up_to_log_index + 1);

    ProfileEvents::increment(ProfileEvents::KeeperChangelogCompactions);
    ProfileEvents::increment(ProfileEvents::KeeperChangelogCompactMicroseconds, watch.elapsedMicroseconds());
    LOG_INFO(log, "Compaction up to {} finished new min index {}, new max index {}", up_to_log_index, getStartIndex(), max_log_id.load(std::memory_order_relaxed));
}

void Changelog::discardAllEntries(uint64_t last_log_index)
{
    if (!initialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Changelog must be initialized before discarding records");

    /// wait for all appends to finish before removing the files they write to
    flush();

    {
        /// The removal below unlinks only the registered changelog and its retained recovery copies. A failed move of
        /// a changelog can leave a complete copy on the destination disk that matches its move marker, if removing
        /// that copy failed too: the copy would survive the discard, and restart would replay its discarded entries
        /// above the installed snapshot. Wait for the moves, and fail the discard before modifying anything if one of
        /// them left such a copy, as `writeAt` does. The changelog on disk is then unchanged, so restart sees the
        /// conflict with the snapshot again.
        std::lock_guard lock(writer_mutex);
        for (const auto & [_, changelog_description] : existing_changelogs)
            changelog_description->waitAllAsyncOperations();
    }

    {
        std::lock_guard lock{durable_idx_mutex};
        ++durable_idx_epoch;
        last_durable_idx = std::min(last_durable_idx, last_log_index);
    }

    /// A file to remove, and for a retained recovery copy, the registered changelog of its range (see `RemoveChangelog`).
    std::vector<std::pair<ChangelogFileDescriptionPtr, ChangelogFileDescriptionPtr>> changelogs_to_remove;

    {
        std::lock_guard lock(writer_mutex);
        LOG_WARNING(
            log,
            "Discarding all logs, the next log index will be {}, our max log id is {}",
            last_log_index + 1,
            max_log_id.load(std::memory_order_relaxed));

        /// The retained recovery copies are discarded with the registered changelogs: a copy left alone would be
        /// the only changelog of its range on restart, and replay the discarded entries above the installed snapshot.
        /// This includes the copies of the ranges that startup detached, which have no registered changelog.
        VectorWithMemoryTracking<uint64_t> ranges;
        ranges.reserve(existing_changelogs.size() + retained_duplicate_changelogs.size());
        for (const auto & [from_log_index, _] : existing_changelogs)
            ranges.push_back(from_log_index);
        for (const auto & [from_log_index, _] : retained_duplicate_changelogs)
            ranges.push_back(from_log_index);
        std::ranges::sort(ranges, std::greater<>());
        ranges.erase(std::unique(ranges.begin(), ranges.end()), ranges.end());

        /// A copy of a range that is not registered cannot alias the file of the writer: the name of a changelog
        /// contains its first index.
        const auto writer_description = current_writer->getCurrentFileDescription();
        for (const auto from_log_index : ranges)
        {
            const auto registered_it = existing_changelogs.find(from_log_index);
            const auto registered = registered_it != existing_changelogs.end() ? registered_it->second : nullptr;

            /// The recovery copies of a range go before its registered changelog, see `removeChangelogAndRecoveryCopiesAsync`.
            if (auto duplicate_it = retained_duplicate_changelogs.find(from_log_index); duplicate_it != retained_duplicate_changelogs.end())
            {
                for (auto & duplicate : duplicate_it->second)
                    changelogs_to_remove.emplace_back(std::move(duplicate), registered ? registered : writer_description);
            }

            if (registered)
            {
                registered->marked_as_deleted = true;
                changelogs_to_remove.emplace_back(registered, nullptr);
            }
        }
        retained_duplicate_changelogs.clear();
        existing_changelogs.clear();
        max_log_id.store(last_log_index, std::memory_order_relaxed);
    }

    /// Newest first, each removal durable before the next one, so an interrupted discard leaves a prefix of the log.
    /// The new changelog can have the same path as a removed one.
    for (const auto & [changelog_description, registered] : changelogs_to_remove)
    {
        if (registered)
            LOG_INFO(
                log,
                "Removing retained recovery copy {} on disk {} because all logs are discarded",
                changelog_description->path,
                changelog_description->disk->getName());
        else
            LOG_INFO(log, "Removing changelog {} because all logs are discarded", changelog_description->getPathSafe());
        auto op = removeChangelogAsync(changelog_description, registered);
        op->done.wait(false);
        if (auto error = op->getError())
        {
            tryLogException(
                std::move(error),
                log,
                fmt::format(
                    "Failed to remove a changelog while discarding all logs up to {}. Terminating to avoid an inconsistent changelog state",
                    last_log_index),
                LogsLevel::fatal);
            std::terminate();
        }

        if (force_sync && !registered)
            changelog_description->withReadLock([&] { syncParentDirectory(changelog_description->disk, changelog_description->path); });
    }

    entry_storage.cleanUpTo(last_log_index + 1);
    entry_storage.cleanAfter(last_log_index);

    std::lock_guard lock(writer_mutex);
    /// Every file is removed, so no unwritten entry blocks the appends of the new log.
    first_unwritten_index.reset();
    current_writer->rotate(last_log_index + 1);
}

uint64_t Changelog::getNextEntryIndex() const
{
    return max_log_id.load(std::memory_order_relaxed) + 1;
}

uint64_t Changelog::getStartIndex() const
{
    return entry_storage.empty() ? max_log_id.load(std::memory_order_relaxed) + 1 : entry_storage.getFirstIndex();
}

LogEntryPtr Changelog::getLastEntry() const
{
    /// This entry treaded in special way by NuRaft
    static LogEntryPtr fake_entry = nuraft::cs_new<nuraft::log_entry>(0, nuraft::buffer::alloc(0));

    auto entry = entry_storage.getEntry(max_log_id.load(std::memory_order_relaxed));
    if (entry == nullptr)
        return fake_entry;

    return entry;
}


LogReadPlan Changelog::getReadPlan(uint64_t start, uint64_t end, int64_t max_size_bytes)
{
    /// getStartIndex() handles the empty-store case: returns max_log_id+1 when empty (NOT 0)
    return entry_storage.getReadPlan(start, end, max_size_bytes, /*retained_start=*/getStartIndex());
}

LogEntriesPtr Changelog::executeReadPlan(const LogReadPlan & plan, uint64_t read_deadline_ms)
{
    return entry_storage.executeReadPlan(plan, read_deadline_ms);
}

LogReadPlan Changelog::getReadAheadPlan(uint64_t start, uint64_t end, int64_t max_size_bytes) const
{
    return entry_storage.getReadAheadPlan(start, end, max_size_bytes, getStartIndex());
}

LogEntriesPtr Changelog::serveReadAhead(int32_t reader_id, const LogReadPlan & plan)
{
    return entry_storage.serveReadAhead(reader_id, plan);
}

bool Changelog::isPeerReadAheadEnabled() const
{
    return entry_storage.isPeerReadAheadEnabled();
}

LogEntryPtr Changelog::entryFromMemory(uint64_t index) const
{
    return entry_storage.getEntryFromMemory(index);
}

LogEntryPtr Changelog::tryPopCommitReadAhead(uint64_t index)
{
    return entry_storage.tryPopCommitReadAhead(index);
}

LogReadPlan Changelog::getCommitReadPlan(uint64_t index) const
{
    return entry_storage.getCommitReadPlan(index, getStartIndex());
}

LogEntryPtr Changelog::serveCommitEntry(uint64_t index, const LogReadPlan & plan)
{
    return entry_storage.serveCommitEntry(index, plan);
}

uint64_t Changelog::currentTruncationEpoch() const
{
    return entry_storage.currentTruncationEpoch();
}

LogEntryPtr Changelog::entryAt(uint64_t index) const
{
    return entry_storage.getEntry(index);
}

LogEntryPtr Changelog::getLatestConfigChange() const
{
    return entry_storage.getLatestConfigChange();
}

BufferPtr Changelog::serializeEntriesToBuffer(const LogEntries & entries)
{
    /// The same bytes as from `nuraft::log_entry::serialize`, which also rewinds the payload buffer. Other threads
    /// use the buffers of entries from `latest_logs_cache`, so they are only read here.
    constexpr size_t entry_header_size = sizeof(nuraft::ulong) + sizeof(nuraft::byte);

    size_t total_size = sizeof(int32_t);
    for (const auto & entry : entries)
        total_size += sizeof(int32_t) + entry_header_size + entry->get_buf().size();

    auto buffer = nuraft::buffer::alloc(total_size);
    buffer->put(static_cast<int32_t>(entries.size()));
    for (const auto & entry : entries)
    {
        const auto & payload = entry->get_buf();
        buffer->put(static_cast<int32_t>(entry_header_size + payload.size()));
        buffer->put(entry->get_term());
        buffer->put(static_cast<nuraft::byte>(entry->get_val_type()));
        buffer->put_raw(payload.data_begin(), payload.size());
    }
    return buffer;
}

void Changelog::applyEntriesFromBuffer(uint64_t index, nuraft::buffer & buffer)
{
    buffer.pos(0);
    int num_logs = buffer.get_int();

    for (int i = 0; i < num_logs; ++i)
    {
        uint64_t cur_index = index + i;
        int buf_size = buffer.get_int();
        if (buf_size < 0 || static_cast<size_t>(buf_size) > buffer.size() - buffer.pos())
            throw Exception(ErrorCodes::CORRUPTED_DATA, "Log entry {} in a log pack has invalid size {}", cur_index, buf_size);

        nuraft::ptr<nuraft::buffer> buf_local = nuraft::buffer::alloc(buf_size);
        buffer.get(buf_local);

        LogEntryPtr log_entry = nuraft::log_entry::deserialize(*buf_local);
        if (i == 0 && cur_index >= entry_storage.getFirstIndex() && cur_index <= max_log_id.load(std::memory_order_relaxed))
            writeAt(cur_index, log_entry);
        else
            appendEntry(cur_index, log_entry);
    }
}

bool Changelog::isConfigLog(uint64_t index) const
{
    return entry_storage.isConfigLog(index);
}

uint64_t Changelog::termAt(uint64_t index) const
{
    return entry_storage.termAt(index);
}

bool Changelog::flush()
{
    if (auto failed_ptr = flushAsync())
    {
        std::unique_lock lock{durable_idx_mutex};
        durable_idx_cv.wait(lock, [&] { return *failed_ptr || last_durable_idx == max_log_id.load(std::memory_order_relaxed); });

        return !*failed_ptr;
    }

    // if we are shutting down let's return true to avoid abort inside NuRaft
    // this can only happen when the config change is appended so no data loss should happen
    return true;
}

std::shared_ptr<bool> Changelog::flushAsync()
{
    if (!initialized)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Changelog must be initialized before flushing records");

    auto failed = std::make_shared<bool>(false);
    uint64_t epoch = 0;
    {
        std::lock_guard lock{durable_idx_mutex};
        epoch = durable_idx_epoch;
    }
    bool pushed = write_operations.push(Flush{max_log_id.load(std::memory_order_relaxed), failed, epoch});

    if (!pushed)
    {
        LOG_INFO(log, "Changelog is shut down");
        return nullptr;
    }

    entry_storage.refreshCache();
    return failed;
}

uint64_t Changelog::size() const
{
    return entry_storage.size();
}

void Changelog::shutdownWriteThreads()
{
    if (!changelog_operation_queue.isFinished())
        changelog_operation_queue.finish();

    if (background_changelog_operations_thread->joinable())
        background_changelog_operations_thread->join();

    if (!write_operations.isFinished())
        write_operations.finish();

    if (write_thread->joinable())
        write_thread->join();
}

void Changelog::shutdownAppendCompletionThread()
{
    if (!append_completion_queue.isFinished())
        append_completion_queue.finish();

    if (append_completion_thread->joinable())
        append_completion_thread->join();
}

void Changelog::shutdown()
{
    LOG_DEBUG(log, "Shutting down Changelog");
    shutdownWriteThreads();
    shutdownAppendCompletionThread();

    if (current_writer)
    {
        current_writer->finalize();
        current_writer.reset();
    }

    entry_storage.shutdown();
}

Changelog::~Changelog()
{
    if (initialized)
    {
        try
        {
            flush();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    try
    {
        shutdown();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

void Changelog::backgroundChangelogOperationsThread()
{
    /// A failed removal here is stored and rethrown by `writeAt`, whose only handling is
    /// `std::terminate`. A blocker on the write thread cannot help: the exception is created here,
    /// and suppression applies where an exception is raised, not where it is rethrown.
    LockMemoryExceptionInThread blocker{VariableContext::Global};

    ChangelogFileOperationPtr changelog_operation;
    while (changelog_operation_queue.pop(changelog_operation))
    {
        if (const auto * remove_operation = std::get_if<RemoveChangelog>(&changelog_operation->operation))
        {
            chassert(changelog_operation->changelog);
            auto & changelog = *changelog_operation->changelog; /// mutable: we set removed_from_disk
            /// Operations run in queue order, so none of the moves of the registered changelog is pending
            /// (its removal runs after the removal of its recovery copies).
            std::vector<ChangelogFileDescriptionPtr> leftover_sources;
            try
            {
                changelog.withWriteLock(
                    [&]
                    {
                        changelog.removed_from_disk = true; /// set BEFORE removeFile
                        FailPointInjection::pauseFailPoint(FailPoints::keeper_changelog_removed_from_disk_set);
                        if (remove_operation->registered)
                        {
                            retireRetainedChangelogCopy(changelog, *remove_operation->registered);
                        }
                        else
                        {
                            changelog.disk->removeFile(changelog.path);
                            LOG_INFO(log, "Removed changelog {} because of compaction.", changelog.path);
                            for (auto & [source_disk, source_path] : changelog.leftover_move_sources)
                                leftover_sources.push_back(makeLeftoverSourceCopy(changelog, std::move(source_disk), std::move(source_path)));
                            changelog.leftover_move_sources.clear();
                        }
                        /// `writeAt` waits for these removals before appending the rewrite, so they must
                        /// be durable: otherwise a removed suffix or recovery copy on a disk other than
                        /// the one the rewrite is synchronized on can reappear after a power loss, and
                        /// restart would replay it after the rewritten range. A failure is reported
                        /// as a failure of the removal.
                        syncKeeperParentDirectory(changelog.disk, changelog.path);
                    });

                /// The registered changelog is not locked here, because the rule takes its lock.
                for (const auto & leftover_source : leftover_sources)
                    retireRetainedChangelogCopy(*leftover_source, changelog);
            }
            catch (Exception & e)
            {
                LOG_WARNING(log, "Failed to remove changelog {} in compaction, error message: {}", changelog.path, e.message());
                changelog_operation->setError(std::current_exception());
            }
            catch (...)
            {
                tryLogCurrentException(log);
                changelog_operation->setError(std::current_exception());
            }
        }
        else if (auto * move_operation = std::get_if<MoveChangelog>(&changelog_operation->operation))
        {
            const auto & changelog = changelog_operation->changelog;

            if (move_operation->new_disk == changelog->disk)
            {
                if (move_operation->new_path != changelog->path)
                {
                    changelog->withWriteLock(
                        [&]
                        {
                            try
                            {
                                changelog->disk->moveFile(changelog->path, move_operation->new_path);
                            }
                            catch (...)
                            {
                                /// The file keeps its old name and the description keeps the old path, which is a
                                /// valid state, so the failure is only logged.
                                tryLogCurrentException(log, fmt::format("File rename failed on disk {}", changelog->disk->getName()));
                                return;
                            }
                            changelog->path = std::move(move_operation->new_path);
                        });
                }
            }
            else
            {
                try
                {
                    const auto source_disk = changelog->disk;
                    const auto source_path = changelog->getPathSafe();
                    /// A failed move is logged, and the changelog stays where it is.
                    const auto move_result
                        = moveChangelogBetweenDisks(source_disk, changelog, move_operation->new_disk, move_operation->new_path, keeper_context);
                    /// Unless the destination was published, it must not survive: it may be complete and
                    /// match its move marker, and the changelog that stays at the source can be rewritten
                    /// by `writeAt` before the next move, so restart would select the stale destination
                    /// and restore the overwritten entries. `writeAt` waits for this operation before
                    /// appending to the changelog, and a failure to remove the destination is reported
                    /// to it as a failure of the move, which is kept on the changelog. `writeAt` then
                    /// fails, and Keeper terminates.
                    if (!move_result && move_result.error() == KeeperMoveError::DestinationPublishedSourceRemovalFailed)
                    {
                        /// The changelog is at the destination now, and the source is a stale copy of its range
                        /// that the removal of the range, or an append to the range, retires. The removal of
                        /// the range runs in this thread after this operation, so it cannot miss the source.
                        changelog->withWriteLock([&] { changelog->leftover_move_sources.emplace_back(source_disk, source_path); });
                    }
                    else if (!move_result && changelog->withReadLock([&] { return changelog->disk != move_operation->new_disk; }))
                    {
                        LOG_WARNING(
                            log,
                            "Removing unpublished copy {} of changelog {} from disk {} after a failed move",
                            move_operation->new_path,
                            changelog->getPathSafe(),
                            move_operation->new_disk->getName());
                        /// A leftover move marker without its destination is an orphan that startup removes.
                        removeKeeperFileIfExists(move_operation->new_disk, move_operation->new_path);
                    }
                }
                catch (...)
                {
                    tryLogCurrentException(log, fmt::format("Failed to move changelog {}", changelog->getPathSafe()));
                    changelog_operation->setError(std::current_exception());
                    /// The operation may expire before `writeAt` waits for it, so keep the error on the changelog.
                    changelog->setMoveError(std::current_exception());
                }
            }
        }
        else
        {
            LOG_ERROR(log, "Unsupported operation detected for changelog {}", changelog_operation->changelog->path);
            chassert(false);
        }
        changelog_operation->done = true;
        /// Wake up `waitAllAsyncOperations`; a bare store does not wake an `std::atomic::wait`.
        changelog_operation->done.notify_all();
    }
}

void Changelog::modifyChangelogAsync(ChangelogFileOperationPtr changelog_operation)
{
    if (!changelog_operation_queue.tryPush(changelog_operation, 60 * 1000))
    {
        throw DB::Exception(
            ErrorCodes::SYSTEM_ERROR, "Background thread for changelog operations is stuck or not keeping up with operations");
    }

    changelog_operation->changelog->file_operations.push_back(changelog_operation);
}

ChangelogFileOperationPtr Changelog::removeChangelogAsync(ChangelogFileDescriptionPtr changelog, ChangelogFileDescriptionPtr registered)
{
    auto operation = std::make_shared<ChangelogFileOperation>(std::move(changelog), RemoveChangelog{.registered = std::move(registered)});
    modifyChangelogAsync(operation);
    return operation;
}

std::vector<ChangelogFileOperationPtr> Changelog::removeChangelogAndRecoveryCopiesAsync(
    uint64_t from_log_index, ChangelogFileDescriptionPtr changelog)
{
    std::vector<ChangelogFileOperationPtr> operations;

    /// The recovery copies go first. If Keeper stops between the removals, the registered changelog is left, which
    /// startup selected before: a copy left alone would be the only changelog of the range on restart, and replay
    /// its obsolete entries although the rewrite that superseded them was never appended.
    if (auto duplicate_it = retained_duplicate_changelogs.find(from_log_index); duplicate_it != retained_duplicate_changelogs.end())
    {
        operations.reserve(duplicate_it->second.size() + 1);
        for (auto & duplicate : duplicate_it->second)
            operations.push_back(removeChangelogAsync(std::move(duplicate), changelog));
        retained_duplicate_changelogs.erase(duplicate_it);
    }

    operations.push_back(removeChangelogAsync(changelog));
    return operations;
}

void Changelog::removeRetainedChangelogCopies(uint64_t from_log_index, ChangelogFileDescription & registered)
{
    auto duplicate_it = retained_duplicate_changelogs.find(from_log_index);
    if (duplicate_it == retained_duplicate_changelogs.end())
        return;

    for (const auto & duplicate : duplicate_it->second)
        retireRetainedChangelogCopy(*duplicate, registered);
    retained_duplicate_changelogs.erase(duplicate_it);
}

void Changelog::retireRetainedChangelogCopy(ChangelogFileDescription & copy, ChangelogFileDescription & registered)
{
    /// A move of the registered changelog can land on the path of a recovery copy. Then the copy
    /// is the registered file itself, which stays where it is if moving it away failed.
    if (aliasesChangelog(copy, registered))
        return;

    LOG_INFO(
        log,
        "Removing retained recovery copy {} on disk {} for changelog range starting at {}",
        copy.path,
        copy.disk->getName(),
        copy.from_log_index);
    /// The source of a move that published its destination was validated against it, so it holds
    /// nothing that the registered changelog lacks. Any other copy was only inventoried at startup,
    /// where the registered changelog was selected by disk precedence without comparing contents:
    /// the copy can hold entries that the registered changelog lacks, so it is detached, not removed.
    if (copy.may_be_absent)
        removeKeeperFileIfExists(copy.disk, copy.path);
    else
        detachChangelogFile(copy);
    if (copy.recovery_marker_path)
        removeKeeperFileIfExists(copy.disk, *copy.recovery_marker_path);
}

void Changelog::detachChangelogFile(ChangelogFileDescription & copy)
{
    const auto & disk = copy.disk;

    /// A previous call renamed the copy but failed to synchronize the rename. The copy is absent from
    /// its path, which does not prove that it stays absent after a power loss, so retry the
    /// synchronization instead of forgetting the copy.
    if (copy.unsynchronized_detached_path)
    {
        synchronizeDetachedChangelogCopy(copy);
        return;
    }

    if (!disk->existsFile(copy.path))
        return;

    /// The copy stays on its own disk: the startup scan skips the detached directory of every disk.
    const auto detached_folder = fs::path(changelogs_detached_dir) / getCurrentTimestampFolder();
    disk->createDirectories(detached_folder.generic_string());

    /// Copies of one range on different disks have the same name, and so does the registered changelog
    /// if it is detached too, so the name alone is not unique. Keep the file name intact (put the copy
    /// into a numbered subfolder instead of appending a suffix), so the log index range and the
    /// compression method can still be inferred from the name by `getChangelogFileDescription` and
    /// `ChangelogReader`.
    const auto file_name = fs::path(copy.path).filename();
    auto detached_path = (detached_folder / file_name).generic_string();
    for (size_t attempt = 1; disk->existsFile(detached_path); ++attempt)
        detached_path = (detached_folder / std::to_string(attempt) / file_name).generic_string();
    disk->createDirectories(fs::path(detached_path).parent_path().generic_string());

    LOG_WARNING(log, "Detaching changelog {} on disk {} to {}", copy.path, disk->getName(), detached_path);

    try
    {
        disk->moveFile(copy.path, detached_path);
    }
    catch (const DB::Exception & e)
    {
        if (e.code() != DB::ErrorCodes::NOT_IMPLEMENTED)
            throw;

        /// The disk cannot rename a file, so copy it and remove the source. The copy must not stay at
        /// its path, where restart would find it, so every failure is an error.
        const auto move_result
            = moveFileBetweenDisks(disk, copy.path, disk, detached_path, [] { return true; }, log, keeper_context);
        if (!move_result)
            throw Exception(
                ErrorCodes::SYSTEM_ERROR,
                "Cannot detach changelog {} on disk {} to {}: the move stopped at stage {}",
                copy.path,
                disk->getName(),
                detached_path,
                magic_enum::enum_name(move_result.error()));
        return;
    }

    copy.unsynchronized_detached_path = std::move(detached_path);
    synchronizeDetachedChangelogCopy(copy);
}

void Changelog::synchronizeDetachedChangelogCopy(ChangelogFileDescription & copy)
{
    chassert(copy.unsynchronized_detached_path);
    /// Synchronizing a directory does not make its own entry in its parent durable, so every directory
    /// on the way to the archived copy is synchronized: the timestamp directory that holds the copy,
    /// the detached directory that links the timestamp directory, and the changelog directory, which
    /// links the detached directory and no longer links the copy. The removal of the copy from its
    /// path comes last: it must not become durable before the archived copy is reachable.
    /// The copy can be in a numbered subfolder of the timestamp directory, see `detachChangelogFile`.
    for (fs::path path = *copy.unsynchronized_detached_path; path.has_relative_path(); path = path.parent_path())
        syncKeeperParentDirectory(copy.disk, path.generic_string());
    syncKeeperParentDirectory(copy.disk, copy.path);
    copy.unsynchronized_detached_path.reset();
}

void Changelog::detachRetainedChangelogCopyAt(uint64_t from_log_index, const DiskPtr & disk, const std::string & path)
{
    auto duplicate_it = retained_duplicate_changelogs.find(from_log_index);
    if (duplicate_it == retained_duplicate_changelogs.end())
        return;

    auto & copies = duplicate_it->second;
    for (auto copy_it = copies.begin(); copy_it != copies.end();)
    {
        auto & copy = **copy_it;
        /// The leftover source of a move was validated against the destination of that move, so it
        /// holds nothing that the registered changelog lacks.
        if (copy.may_be_absent || copy.disk != disk || copy.path != path)
        {
            ++copy_it;
            continue;
        }

        /// If this throws, the copy stays registered, and its location is not written to.
        detachChangelogFile(copy);
        if (copy.recovery_marker_path)
            removeKeeperFileIfExists(copy.disk, *copy.recovery_marker_path);
        copy_it = copies.erase(copy_it);
    }

    if (copies.empty())
        retained_duplicate_changelogs.erase(duplicate_it);
}

void Changelog::removeRetainedChangelogCopiesSupersededByWriter()
{
    const auto writer_start_index = current_writer->getStartIndex();

    /// The write thread calls this for every append, so skip the scan if nothing changed since the last one.
    if (retained_copies_checked_for_writer_start == writer_start_index
        && retained_copies_checked_count == retained_duplicate_changelogs.size())
        return;

    /// The writer supersedes its own range and every range after it. A range that is not registered
    /// was detached at startup: its retained copies are the only changelogs of that range, so restart
    /// would replay them whatever the range is, for example over the entries the writer appends past
    /// its first index. The copies of a registered range before the writer stay with that range.
    std::vector<uint64_t> superseded_ranges;
    for (const auto & [from_log_index, copies] : retained_duplicate_changelogs)
    {
        if (from_log_index >= writer_start_index || !existing_changelogs.contains(from_log_index))
            superseded_ranges.push_back(from_log_index);
    }

    for (const auto from_log_index : superseded_ranges)
    {
        /// A copy of a range that is not registered cannot be the file of the writer: the name of a
        /// changelog contains its first index.
        const auto registered = existing_changelogs.find(from_log_index);
        removeRetainedChangelogCopies(
            from_log_index, registered != existing_changelogs.end() ? *registered->second : *current_writer->getCurrentFileDescription());
    }

    retained_copies_checked_for_writer_start = writer_start_index;
    retained_copies_checked_count = retained_duplicate_changelogs.size();
}

bool Changelog::isOccupiedByRetainedCopy(uint64_t from_log_index, const DiskPtr & disk, const std::string & path) const
{
    auto duplicate_it = retained_duplicate_changelogs.find(from_log_index);
    if (duplicate_it == retained_duplicate_changelogs.end())
        return false;

    /// Recovery copies are never moved, so their location can be read without the lock.
    const bool occupied = std::ranges::any_of(
        duplicate_it->second, [&](const auto & duplicate) { return duplicate->disk == disk && duplicate->path == path; });
    if (occupied)
        LOG_INFO(
            log,
            "Not moving changelog range starting at {} to disk {} because its retained recovery copy occupies {} there",
            from_log_index,
            disk->getName(),
            path);
    return occupied;
}

void Changelog::moveChangelogAsync(ChangelogFileDescriptionPtr changelog, std::string new_path, DiskPtr new_disk)
{
    modifyChangelogAsync(
        std::make_shared<ChangelogFileOperation>(
            std::move(changelog), MoveChangelog{.new_path = std::move(new_path), .new_disk = std::move(new_disk)}));
}

void Changelog::setRaftServer(const nuraft::ptr<nuraft::raft_server> & raft_server_)
{
    chassert(raft_server_);
    raft_server = raft_server_;
}

bool Changelog::isInitialized() const
{
    return initialized;
}

void Changelog::getKeeperLogInfo(KeeperLogInfo & log_info) const
{
    if (!entry_storage.empty())
    {
        log_info.first_log_idx = getStartIndex();
        log_info.first_log_term = termAt(log_info.first_log_idx);

        log_info.last_log_idx = max_log_id.load(std::memory_order_relaxed);
        log_info.last_log_term = termAt(log_info.last_log_idx);
    }

    entry_storage.getKeeperLogInfo(log_info);
}

std::vector<KeeperChangelogStatus> Changelog::getChangelogsStatus() const
{
    std::lock_guard lock(writer_mutex);

    std::vector<KeeperChangelogStatus> result;
    result.reserve(existing_changelogs.size());

    ChangelogFileDescriptionPtr active_description;
    if (current_writer && current_writer->isFileSet())
        active_description = current_writer->getCurrentFileDescription();

    const uint64_t current_max_log_id = max_log_id.load(std::memory_order_relaxed);

    for (const auto & [from_index, description] : existing_changelogs)
    {
        chassert(description);

        const bool active = active_description && description == active_description;

        DiskPtr disk;
        String path;
        description->withReadLock(
            [&]
            {
                disk = description->disk;
                path = description->path;
            });
        const uint64_t to_log_index = description->to_log_index;

        std::optional<uint64_t> last_entry_index;
        if (active)
        {
            if (current_max_log_id >= description->from_log_index)
                last_entry_index = std::min(to_log_index, current_max_log_id);
        }
        else if (!description->broken_at_end)
        {
            last_entry_index = to_log_index;
        }

        result.push_back(KeeperChangelogStatus{
            .from_log_index = description->from_log_index,
            .to_log_index = to_log_index,
            .last_entry_index = last_entry_index,
            .path = std::move(path),
            .disk = std::move(disk),
            .is_compressed = description->is_compressed,
            .active = active,
            .is_broken = description->broken_at_end,
        });
    }

    return result;
}

}
