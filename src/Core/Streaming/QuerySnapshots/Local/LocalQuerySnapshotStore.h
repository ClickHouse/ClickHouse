#pragma once

#include <Core/Streaming/QuerySnapshots/IQuerySnapshotStore.h>

#include <base/defines.h>

#include <mutex>

namespace DB
{

/// Keeps the last committed snapshot in memory.
class LocalQuerySnapshotStore final : public IQuerySnapshotStore
{
public:
    void commitSnapshot(QuerySnapshotPtr snapshot) override;
    QuerySnapshotPtr getLastCommittedSnapshot() override;

private:
    std::mutex mutex;
    QuerySnapshotPtr committed_snapshot TSA_GUARDED_BY(mutex);
};

}
