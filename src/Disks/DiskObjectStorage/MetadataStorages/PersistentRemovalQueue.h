#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/IRemovalQueue.h>
#include <Disks/DiskObjectStorage/MetadataStorages/InMemoryRemovalQueue.h>
#include <Disks/IDisk.h>

#include <Common/Logger.h>
#include <base/defines.h>

#include <functional>
#include <memory>
#include <mutex>

namespace DB
{

class WriteBuffer;

class PersistentRemovalQueue final : public IRemovalQueue
{
public:
    PersistentRemovalQueue(DiskPtr disk_, const std::string & directory, size_t compaction_threshold_);
    ~PersistentRemovalQueue() override;

    void load() override;

    void submitForRemoval(const StoredObjects & blobs) override;

    [[nodiscard]] StoredObjects takeFirst(int64_t max_count) const override { return queue.takeFirst(max_count); }

    int64_t markAsRemoved(const StoredObjects & blobs) override;

    [[nodiscard]] size_t size() const override { return queue.size(); }

private:
    class PendingBatch;

    void flushBatch() TSA_REQUIRES(mutex);
    void appendToLog(const std::function<void(WriteBuffer &)> & write_entries) TSA_REQUIRES(mutex);
    void compactLog() TSA_REQUIRES(mutex);

    const DiskPtr disk;
    const std::string directory;
    const std::string log_path;
    const size_t compaction_threshold;
    const LoggerPtr log;

    InMemoryRemovalQueue queue;

    const std::unique_ptr<PendingBatch> group_commit;

    std::mutex mutex;

    size_t stale_entries TSA_GUARDED_BY(mutex) = 0;

    bool log_needs_repair TSA_GUARDED_BY(mutex) = false;
};

}
