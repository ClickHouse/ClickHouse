#include <Disks/DiskObjectStorage/MetadataStorages/PersistentRemovalQueue.h>

#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteHelpers.h>

#include <Core/Defines.h>

#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>

#include <exception>
#include <expected>
#include <filesystem>
#include <future>
#include <utility>
#include <vector>

namespace fs = std::filesystem;

namespace ProfileEvents
{
    extern const Event PersistentRemovalQueueWriterElapsedMicroseconds;
    extern const Event PersistentRemovalQueueFollowerWaitMicroseconds;
    extern const Event PersistentRemovalQueueWriterRequests;
    extern const Event PersistentRemovalQueueFollowerRequests;
}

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

void rewriteLog(IDisk & disk, const std::string & log_path, const StoredObjects & pending)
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

class PersistentRemovalQueue::PendingBatch
{
    struct RemovalRequest
    {
        const StoredObjects & blobs;
        std::promise<void> done;
    };

    using Batch = std::vector<RemovalRequest>;

public:
    [[nodiscard]] std::pair<bool, std::future<void>> add(const StoredObjects & blobs)
    {
        std::lock_guard guard(mutex);
        auto & request = requests.emplace_back(blobs);
        return {requests.size() == 1, request.done.get_future()};
    }

    [[nodiscard]] Batch take()
    {
        std::lock_guard guard(mutex);
        return std::exchange(requests, {});
    }

private:
    std::mutex mutex;
    Batch requests TSA_GUARDED_BY(mutex);
};

PersistentRemovalQueue::PersistentRemovalQueue(DiskPtr disk_, const std::string & directory_, size_t compaction_threshold_)
    : disk(std::move(disk_))
    , directory(directory_)
    , log_path((fs::path(directory_) / "blobs_to_remove.log").string())
    , compaction_threshold(compaction_threshold_)
    , log(getLogger("PersistentRemovalQueue"))
    , group_commit(std::make_unique<PendingBatch>())
{
}

PersistentRemovalQueue::~PersistentRemovalQueue() = default;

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

    auto [first, done] = group_commit->add(blobs);

    ProfileEvents::increment(
        first ? ProfileEvents::PersistentRemovalQueueWriterRequests
              : ProfileEvents::PersistentRemovalQueueFollowerRequests);

    ProfileEventTimeIncrement<Microseconds> submitting_time(
        first ? ProfileEvents::PersistentRemovalQueueWriterElapsedMicroseconds
              : ProfileEvents::PersistentRemovalQueueFollowerWaitMicroseconds);

    if (first)
    {
        std::lock_guard guard(mutex);
        flushBatch();
    }

    done.get();
}

void PersistentRemovalQueue::flushBatch()
{
    auto batch = group_commit->take();
    try
    {
        appendToLog([&](WriteBuffer & buf)
        {
            for (const auto & request : batch)
                for (const auto & blob : request.blobs)
                    writeEntry(buf, EntryType::ADD, blob);
        });
    }
    catch (...)
    {
        LOG_ERROR(log, "Failed to persist removal queue entry: {}. "
            "Blobs are tracked in memory but may become orphaned on crash.",
            getCurrentExceptionMessage(false));
    }

    for (auto & request : batch)
    {
        try
        {
            queue.submitForRemoval(request.blobs);
            request.done.set_value();
        }
        catch (...)
        {
            request.done.set_exception(std::current_exception());
        }
    }
}

int64_t PersistentRemovalQueue::markAsRemoved(const StoredObjects & blobs)
{
    if (blobs.empty())
        return 0;

    std::lock_guard guard(mutex);
    appendToLog([&](WriteBuffer & buf)
    {
        for (const auto & blob : blobs)
            writeEntry(buf, EntryType::REMOVED, blob);
    });
    auto removed_count = queue.markAsRemoved(blobs);

    stale_entries += blobs.size();
    if (stale_entries >= compaction_threshold)
        compactLog();

    return removed_count;
}

void PersistentRemovalQueue::appendToLog(const std::function<void(WriteBuffer &)> & write_entries)
{
    if (log_needs_repair)
    {
        compactLog();
        log_needs_repair = false;
    }

    try
    {
        const bool file_exists = disk->existsFile(log_path);
        auto buf = disk->writeFile(log_path, /* buf_size */ DBMS_DEFAULT_BUFFER_SIZE, WriteMode::Append, /* settings */ {});

        if (!file_exists)
        {
            UInt32 version = CURRENT_VERSION;
            writeBinaryLittleEndian(version, *buf);
        }

        write_entries(*buf);
        buf->finalize();
        buf->sync();
    }
    catch (...)
    {
        log_needs_repair = true;
        throw;
    }
}

void PersistentRemovalQueue::compactLog()
{
    rewriteLog(*disk, log_path, queue.takeFirst(0));
    stale_entries = 0;
}

}
