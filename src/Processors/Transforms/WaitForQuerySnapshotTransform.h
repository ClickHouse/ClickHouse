#pragma once

#include <Processors/IProcessor.h>

#include <memory>

namespace DB
{

class IQuerySnapshotStore;
using QuerySnapshotStorePtr = std::shared_ptr<IQuerySnapshotStore>;
struct EventFD;

/// Passes the rows of an `INSERT SELECT` for an incremental refresh through, and finishes after its input only once the
/// snapshot of the query is committed, i.e. every streaming read of the query gave its cursor.
///
/// A query can finish its output before all its reads give the cursor: e.g. a `DISTINCT` by constants closes the parallel
/// streams of a table when one of them gives the row, and each of them gives its cursor from its own shutdown later, see
/// `MergeTreeBoundedStream::handleStoppedRead`. The commit of the target (which may commit the cursor along with its data,
/// e.g. `Iceberg`) happens when its input is finished, so it gets the snapshot after all the rows that the query consumed.
/// It waits without taking a thread, as the reads may still need the threads of the query to give the cursor.
class WaitForQuerySnapshotTransform final : public IProcessor
{
public:
    WaitForQuerySnapshotTransform(SharedHeader header, QuerySnapshotStorePtr store_);

    String getName() const override { return "WaitForQuerySnapshotTransform"; }

    Status prepare() override;
    void work() override;
    int schedule() override;

private:
    const QuerySnapshotStorePtr store;
    /// Written to by the store when the snapshot is committed.
    std::shared_ptr<EventFD> snapshot_committed;
};

}
