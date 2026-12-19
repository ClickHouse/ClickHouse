#include <Core/Streaming/QuerySnapshots/Local/LocalQuerySnapshotStore.h>

namespace DB
{

void LocalQuerySnapshotStore::commitSnapshot(QuerySnapshotPtr snapshot)
{
    std::lock_guard lock(mutex);
    committed_snapshot = std::move(snapshot);
}

QuerySnapshotPtr LocalQuerySnapshotStore::getLastCommittedSnapshot()
{
    std::lock_guard lock(mutex);
    return committed_snapshot;
}

}
