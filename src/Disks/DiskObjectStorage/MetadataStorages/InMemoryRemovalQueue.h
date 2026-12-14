#pragma once

#include <Disks/DiskObjectStorage/MetadataStorages/IRemovalQueue.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>

#include <base/defines.h>

#include <map>
#include <mutex>
#include <unordered_map>

namespace DB
{

class InMemoryRemovalQueue final : public IRemovalQueue
{
public:
    void load() override {}

    void submitForRemoval(const StoredObjects & blobs) override;

    [[nodiscard]] StoredObjects takeFirst(int64_t max_count) const override;

    int64_t markAsRemoved(const StoredObjects & blobs) override;

    [[nodiscard]] size_t size() const override;

private:
    mutable std::mutex mutex;
    int64_t next_slot TSA_GUARDED_BY(mutex) = 0;
    std::map<int64_t, StoredObject> queue TSA_GUARDED_BY(mutex);
    std::unordered_map<StoredObject, int64_t> index TSA_GUARDED_BY(mutex);
};

}
