#include <Disks/DiskObjectStorage/MetadataStorages/PersistentRemovalQueue.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>

#include <Core/Defines.h>

#include <Common/Exception.h>
#include <Common/logger_useful.h>

#include <filesystem>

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

    buf->finalize();
    buf->sync();
}

void writeLog(IDisk & disk, const std::string & log_path, const StoredObjects & pending)
{
    const auto tmp_path = log_path + ".tmp";

    auto buf = disk.writeFile(tmp_path, /* buf_size */ DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Rewrite, /* settings */ {});

    UInt32 version = CURRENT_VERSION;
    writeBinaryLittleEndian(version, *buf);

    for (const auto & blob : pending)
        writeEntry(*buf, EntryType::ADD, blob);

    buf->finalize();
    buf->sync();

    disk.replaceFile(tmp_path, log_path);
}

/// Returns true if the log has to be rewritten: it is of an older version or ends with a truncated entry.
bool readLog(IDisk & disk, const std::string & log_path, const LoggerPtr & log, InMemoryRemovalQueue & queue, size_t & stale_entries)
{
    auto buf = disk.readFileIfExists(log_path, ReadSettings{});
    if (!buf)
        return false;

    bool needs_compaction = false;

    UInt32 version = 0;
    try
    {
        readBinaryLittleEndian(version, *buf);
    }
    catch (...)
    {
        LOG_WARNING(log, "Truncated version header in {}, starting with empty queue: {}", log_path, getCurrentExceptionMessage(false));
        return true;
    }

    if (version > CURRENT_VERSION)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unsupported removal log version: {}", version);

    if (version != CURRENT_VERSION)
        needs_compaction = true;

    while (!buf->eof())
    {
        Entry entry;
        try
        {
            entry = readEntry(*buf);
        }
        catch (...)
        {
            LOG_WARNING(log, "Cannot read entry in {}: {}", log_path, getCurrentExceptionMessage(false));
            needs_compaction = true;
            break;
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

    return needs_compaction;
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

    if (readLog(*disk, log_path, log, queue, stale_entries))
        compactLog();

    LOG_INFO(log, "Loaded {} blobs pending removal from {}", queue.size(), log_path);
}

void PersistentRemovalQueue::submitForRemoval(const StoredObjects & blobs)
{
    if (blobs.empty())
        return;

    std::lock_guard guard(mutex);
    try
    {
        appendToLog(/*removed=*/false, blobs);
    }
    catch (...)
    {
        LOG_ERROR(log, "Failed to persist removal queue entry: {}. "
            "Blobs are tracked in memory but may become orphaned on crash.",
            getCurrentExceptionMessage(false));
    }

    queue.submitForRemoval(blobs);
}

int64_t PersistentRemovalQueue::markAsRemoved(const StoredObjects & blobs)
{
    if (blobs.empty())
        return 0;

    std::lock_guard guard(mutex);
    appendToLog(/*removed=*/true, blobs);
    auto removed_count = queue.markAsRemoved(blobs);

    stale_entries += blobs.size();
    if (stale_entries >= compaction_threshold)
        compactLog();

    return removed_count;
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
    writeLog(*disk, log_path, queue.takeFirst(0));
    stale_entries = 0;
}

}
