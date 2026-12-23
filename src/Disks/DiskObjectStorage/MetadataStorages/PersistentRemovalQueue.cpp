#include <Disks/DiskObjectStorage/MetadataStorages/PersistentRemovalQueue.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>

#include <Core/Defines.h>

#include <Common/Exception.h>
#include <Common/UniqueLock.h>
#include <Common/logger_useful.h>

#include <expected>
#include <filesystem>
#include <utility>
#include <vector>

namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

enum Version : UInt32
{
    V0 = 0, /// initial binary format
};

constexpr Version CURRENT_VERSION = Version::V0;

enum EntryType : UInt8
{
    ADD = 0,
    REMOVED = 1,
};

struct Entry
{
    EntryType type = EntryType::ADD;
    StoredObject object;
};

/// Binary format (V0): entry_type (UInt8) | remote_path (binary string) | local_path (binary string) | bytes_size (UInt64 LE)
void writeEntry(WriteBuffer & buf, EntryType type, const StoredObject & object)
{
    writeBinaryLittleEndian(static_cast<UInt8>(type), buf);
    writeStringBinary(object.remote_path, buf);
    writeStringBinary(object.local_path, buf);
    writeBinaryLittleEndian(object.bytes_size, buf);
}

Entry readEntry(ReadBuffer & buf)
{
    Entry entry;
    UInt8 type = 0;
    readBinaryLittleEndian(type, buf);
    entry.type = static_cast<EntryType>(type);
    readStringBinary(entry.object.remote_path, buf);
    readStringBinary(entry.object.local_path, buf);
    readBinaryLittleEndian(entry.object.bytes_size, buf);
    return entry;
}

void appendEntries(IDisk & disk, const std::string & log_path, EntryType entry_type, const StoredObjects & blobs)
{
    bool file_exists = disk.existsFile(log_path);
    auto buf = disk.writeFile(log_path, /* buf_size */ DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Append, /* settings */ {});

    if (!file_exists)
    {
        UInt32 version = CURRENT_VERSION;
        writeBinaryLittleEndian(version, *buf);
    }

    for (const auto & blob : blobs)
        writeEntry(*buf, entry_type, blob);

    /// Not synced: the entries become durable by the sync of `waitUntilApplied`.
    buf->finalize();
}

void rewriteLog(IDisk & disk, const std::string & log_path, const StoredObjects & queued, const std::vector<std::pair<EntryType, const StoredObjects *>> & unapplied)
{
    const auto tmp_path = log_path + ".tmp";

    auto buf = disk.writeFile(tmp_path, /* buf_size */ DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, /* settings */ {});

    UInt32 version = CURRENT_VERSION;
    writeBinaryLittleEndian(version, *buf);

    for (const auto & blob : queued)
        writeEntry(*buf, EntryType::ADD, blob);

    for (const auto & [type, blobs] : unapplied)
        for (const auto & blob : *blobs)
            writeEntry(*buf, type, blob);

    buf->finalize();
    buf->sync();

    disk.replaceFile(tmp_path, log_path);
}

std::expected<void, std::string> readLog(IDisk & disk, const std::string & log_path, const LoggerPtr & log, InMemoryRemovalQueue & queue, size_t & stale_entries)
{
    auto buf = disk.readFileIfExists(log_path, ReadSettings{});
    if (!buf)
        return {};

    UInt32 version = 0;
    try
    {
        readBinaryLittleEndian(version, *buf);
    }
    catch (...)
    {
        return std::unexpected(fmt::format("Cannot read the version header: {}", getCurrentExceptionMessage(false)));
    }

    if (version > CURRENT_VERSION)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unsupported removal log version: {}", version);

    while (!buf->eof())
    {
        Entry entry;
        try
        {
            entry = readEntry(*buf);
        }
        catch (...)
        {
            return std::unexpected(fmt::format("Cannot read an entry: {}", getCurrentExceptionMessage(false)));
        }

        if (entry.type == EntryType::ADD)
        {
            queue.submitForRemoval({std::move(entry.object)});
        }
        else if (entry.type == EntryType::REMOVED)
        {
            queue.markAsRemoved({entry.object});
            ++stale_entries;
        }
        else
        {
            LOG_WARNING(log, "Skipping unknown entry type '{}' in {}", static_cast<UInt16>(entry.type), log_path);
        }
    }

    return {};
}

}

PersistentRemovalQueue::PersistentRemovalQueue(DiskPtr disk_, const std::string & directory_, size_t compaction_threshold_)
    : disk(std::move(disk_))
    , directory(directory_)
    , log_path((fs::path(directory_) / "blobs_to_remove.log").string())
    , compaction_threshold(compaction_threshold_)
    , log(getLogger("PersistentRemovalQueue"))
{
}

void PersistentRemovalQueue::load()
{
    std::lock_guard guard(mutex);
    if (!disk->existsDirectory(directory))
        disk->createDirectory(directory);

    if (auto result = readLog(*disk, log_path, log, queue, stale_entries); !result)
    {
        LOG_WARNING(log, "Cannot read {}: {}. Rewriting it with the {} blobs loaded so far", log_path, result.error(), queue.size());
        compactLog();
    }

    LOG_INFO(log, "Loaded {} blobs pending removal from {}", queue.size(), log_path);
}

void PersistentRemovalQueue::submitForRemoval(const StoredObjects & blobs)
{
    if (blobs.empty())
        return;

    auto log_persist_error = [&](const std::string & message)
    {
        LOG_ERROR(log, "Failed to persist removal queue entry: {}. "
            "Blobs are tracked in memory but may become orphaned on crash.",
            message);
    };

    UniqueLock lock(mutex);
    try
    {
        appendToLog(/*removed=*/false, blobs);
    }
    catch (...)
    {
        log_persist_error(getCurrentExceptionMessage(false));
        queue.submitForRemoval(blobs);
        return;
    }

    PendingEntry entry(/*removed_=*/false, blobs);
    waitUntilApplied(lock.getUnderlyingLock(), entry);

    if (entry.log_error)
        log_persist_error(getExceptionMessage(entry.log_error, false));

    if (entry.apply_error)
        std::rethrow_exception(entry.apply_error);
}

int64_t PersistentRemovalQueue::markAsRemoved(const StoredObjects & blobs)
{
    if (blobs.empty())
        return 0;

    UniqueLock lock(mutex);
    appendToLog(/*removed=*/true, blobs);

    PendingEntry entry(/*removed_=*/true, blobs);
    waitUntilApplied(lock.getUnderlyingLock(), entry);

    if (entry.log_error)
        std::rethrow_exception(entry.log_error);

    if (entry.apply_error)
        std::rethrow_exception(entry.apply_error);

    if (stale_entries >= compaction_threshold)
        compactLog();

    return entry.removed_count;
}

void PersistentRemovalQueue::waitUntilApplied(std::unique_lock<std::mutex> & lock, PendingEntry & entry)
{
    if (pending_tail)
        pending_tail->next = &entry;
    else
        pending_head = &entry;
    pending_tail = &entry;

    /// One caller at a time, the leader, syncs the log for every entry written before it started,
    /// and applies them to `queue` in the order they were written.
    while (!entry.applied)
    {
        if (sync_in_progress)
        {
            synced_cv.wait(lock);
            continue;
        }

        sync_in_progress = true;
        PendingEntry * const last = pending_tail;
        std::exception_ptr error;

        if (log_needs_repair)
        {
            /// A failed append or sync may have damaged the log before the pending entries.
            try
            {
                compactLog();
                log_needs_repair = false;
            }
            catch (...)
            {
                error = std::current_exception();
            }
        }
        else
        {
            std::unique_ptr<WriteBufferFromFileBase> buf;
            try
            {
                buf = disk->writeFile(log_path, /* buf_size */ 1, WriteMode::Append, /* settings */ {});
            }
            catch (...)
            {
                error = std::current_exception();
            }

            if (buf)
            {
                lock.unlock();
                try
                {
                    buf->sync();
                    buf->finalize();
                }
                catch (...)
                {
                    error = std::current_exception();
                    buf->cancel();
                }
                buf.reset();
                lock.lock();
            }

            if (error)
                log_needs_repair = true;
        }

        for (PendingEntry * current = pending_head;;)
        {
            PendingEntry * const next = current->next;
            current->log_error = error;
            applyEntry(*current);
            current->applied = true;

            if (current == last)
            {
                pending_head = next;
                break;
            }
            current = next;
        }

        if (!pending_head)
            pending_tail = nullptr;

        sync_in_progress = false;
        synced_cv.notify_all();
    }
}

void PersistentRemovalQueue::applyEntry(PendingEntry & entry)
{
    try
    {
        if (!entry.removed)
        {
            queue.submitForRemoval(*entry.blobs);
        }
        else if (!entry.log_error)
        {
            entry.removed_count = queue.markAsRemoved(*entry.blobs);
            stale_entries += entry.blobs->size();
        }
    }
    catch (...)
    {
        entry.apply_error = std::current_exception();
    }
}

void PersistentRemovalQueue::appendToLog(bool removed, const StoredObjects & blobs)
{
    if (log_needs_repair)
    {
        compactLog();
        log_needs_repair = false;
    }

    try
    {
        appendEntries(*disk, log_path, removed ? EntryType::REMOVED : EntryType::ADD, blobs);
    }
    catch (...)
    {
        log_needs_repair = true;
        throw;
    }
}

void PersistentRemovalQueue::compactLog()
{
    /// Entries written but not applied yet must survive the rewrite.
    std::vector<std::pair<EntryType, const StoredObjects *>> unapplied;
    for (const PendingEntry * pending = pending_head; pending; pending = pending->next)
        unapplied.emplace_back(pending->removed ? EntryType::REMOVED : EntryType::ADD, pending->blobs);

    rewriteLog(*disk, log_path, queue.takeFirst(0), unapplied);
    stale_entries = 0;
}

}
