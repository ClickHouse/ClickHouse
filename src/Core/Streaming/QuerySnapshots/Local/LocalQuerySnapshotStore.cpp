#include <Core/Streaming/QuerySnapshots/Local/LocalQuerySnapshotStore.h>

namespace DB
{

void LocalQuerySnapshotStore::commitSnapshot(QuerySnapshotPtr snapshot)
{
    VectorWithMemoryTracking<std::function<void()>> callbacks;
    {
        std::lock_guard lock(mutex);
        committed_snapshot = std::move(snapshot);
        callbacks.swap(commit_callbacks);
    }

    for (const auto & callback : callbacks)
        callback();
}

QuerySnapshotPtr LocalQuerySnapshotStore::getLastCommittedSnapshot()
{
    std::lock_guard lock(mutex);
    return committed_snapshot;
}

void LocalQuerySnapshotStore::notifyOnCommit(std::function<void()> callback)
{
    {
        std::lock_guard lock(mutex);
        if (!committed_snapshot)
        {
            commit_callbacks.push_back(std::move(callback));
            return;
        }
    }

    callback();
}

}
