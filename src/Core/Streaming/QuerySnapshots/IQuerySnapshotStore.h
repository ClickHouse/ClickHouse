#pragma once

#include <Core/Streaming/QuerySnapshots/QuerySnapshot.h>

#include <functional>
#include <memory>

namespace DB
{

/// Where the snapshots of one query are kept.
class IQuerySnapshotStore
{
public:
    virtual ~IQuerySnapshotStore() = default;

    /// Makes the snapshot the one a restart starts from.
    virtual void commitSnapshot(QuerySnapshotPtr snapshot) = 0;

    /// The last committed snapshot, null when there is none.
    virtual QuerySnapshotPtr getLastCommittedSnapshot() = 0;

    /// Calls the callback once a snapshot is committed: right away if one already is, otherwise from `commitSnapshot`.
    virtual void notifyOnCommit(std::function<void()> callback) = 0;
};

using QuerySnapshotStorePtr = std::shared_ptr<IQuerySnapshotStore>;

}
