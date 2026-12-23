#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/IRemovalQueue.h>
#include <Disks/DiskObjectStorage/MetadataStorages/InMemoryRemovalQueue.h>
#include <Disks/IDisk.h>

#include <Common/Logger.h>
#include <base/defines.h>

#include <condition_variable>
#include <exception>
#include <mutex>

namespace DB
{

class PersistentRemovalQueue final : public IRemovalQueue
{
public:
    PersistentRemovalQueue(DiskPtr disk_, const std::string & directory, size_t compaction_threshold_);

    void load() override;

    void submitForRemoval(const StoredObjects & blobs) override;

    [[nodiscard]] StoredObjects takeFirst(int64_t max_count) const override { return queue.takeFirst(max_count); }

    int64_t markAsRemoved(const StoredObjects & blobs) override;

    [[nodiscard]] size_t size() const override { return queue.size(); }

private:
    /// An entry written to the log and not yet applied to `queue`. It lives on the stack of its caller.
    struct PendingEntry
    {
        PendingEntry(bool removed_, const StoredObjects & blobs_) : removed(removed_), blobs(&blobs_) {}

        const bool removed;
        const StoredObjects * const blobs;
        PendingEntry * next = nullptr;
        bool applied = false;
        std::exception_ptr log_error;
        std::exception_ptr apply_error;
        int64_t removed_count = 0;
    };

    void appendToLog(bool removed, const StoredObjects & blobs) TSA_REQUIRES(mutex);
    void compactLog() TSA_REQUIRES(mutex);
    void waitUntilApplied(std::unique_lock<std::mutex> & lock, PendingEntry & entry) TSA_REQUIRES(mutex);
    void applyEntry(PendingEntry & entry) TSA_REQUIRES(mutex);

    const DiskPtr disk;
    const std::string directory;
    const std::string log_path;
    const size_t compaction_threshold;
    const LoggerPtr log;

    InMemoryRemovalQueue queue;

    std::mutex mutex;
    std::condition_variable synced_cv;

    size_t stale_entries TSA_GUARDED_BY(mutex) = 0;

    bool log_needs_repair TSA_GUARDED_BY(mutex) = false;

    /// Entries in the order they were written. One caller at a time syncs the log for all of them.
    PendingEntry * pending_head TSA_GUARDED_BY(mutex) = nullptr;
    PendingEntry * pending_tail TSA_GUARDED_BY(mutex) = nullptr;
    bool sync_in_progress TSA_GUARDED_BY(mutex) = false;
};

}
