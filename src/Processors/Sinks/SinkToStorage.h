#pragma once
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/InsertStartGates.h>
#include <Storages/TableLockHolder.h>
#include <Processors/Transforms/ExceptionKeepingTransform.h>

namespace DB
{

class Context;

/// Sink which is returned from Storage::write.
class SinkToStorage : public ExceptionKeepingTransform
{
/// PartitionedSink owns nested sinks.
friend class PartitionedSink;
friend class DeltaLakePartitionedSink;

public:
    explicit SinkToStorage(SharedHeader header);

    const Block & getHeader() const { return inputs.front().getHeader(); }
    void addTableLock(const TableLockHolder & lock) { table_locks.push_back(lock); }
    void addInterpreterContext(std::shared_ptr<const Context> context) { interpreter_context.emplace_back(std::move(context)); }

    virtual void setHasDependentMaterializedViews(bool /*has_dependent_views*/) {}
    virtual void setCheckPreconditionsOnStart(bool /*value*/) {}

    /// Registers the pre-write check of this sink in the gate (see `getPreWriteCheck`). With `isolate_check`
    /// (a materialized view branch whose errors are ignored) the failure of the check rejects only this sink,
    /// see `InsertStartGate::Check::isolated`. `view` is the materialized view of that branch: if the decision
    /// has been made already, the sink observes the outcome of the check registered in advance for the view,
    /// see `InsertStartGate::Check::enforced_by`.
    void setInsertStartGate(InsertStartGatePtr gate, bool isolate_check = false, std::weak_ptr<const void> view = {});

    /// Set for a sink of a group write - a flush of a `Buffer` (see `InsertStartGates::getFlushedBy`): after the
    /// decision of its gate has been made, the sink is rejected by a failed deferred check enforced by that buffer,
    /// see `InsertStartGate::rethrowFailedDeferredCheckOf`.
    void setInsertStartGateFlushOf(std::weak_ptr<const void> storage) { insert_start_flush_of = std::move(storage); }

    /// A sink that forwards the write through a nested INSERT running in this query's context
    /// (`AliasSink`) receives the per-query registry its gate came from and threads it into that
    /// nested INSERT, so the sinks created there share the gates of the outer query instead of
    /// creating their own. See InsertStartGates.h.
    virtual void setInsertStartGateRegistry(InsertStartGatesPtr /*gates*/) {}

    /// The deferred pre-write check of a table behind a forwarding sink (see `InsertStartGate::DeferredOutcome`).
    /// `forwarded_to` is the table the nested INSERT of the forwarding sink writes into, which is not
    /// necessarily the table of the check: the check may be further down the forwarding chain.
    struct HiddenPreWriteCheck
    {
        StorageID forwarded_to = StorageID::createEmpty();
        /// Null if the check could not be prepared: `outcome` holds that failure then.
        InsertStartGatePtr gate;
        std::shared_ptr<InsertStartGate::DeferredOutcome> outcome;
        /// False for a check behind a `Buffer` further down the forwarding chain: the buffer may only keep the
        /// rows in memory, so its destination's limits are enforced by the `BufferSink` of the nested INSERT,
        /// when it actually writes, and not by this sink.
        bool enforced_here = true;
    };

    /// Set by `InsertDependenciesBuilder` for a forwarding sink, which consults them before it writes, see
    /// `runHiddenPreWriteChecks`.
    void setHiddenPreWriteChecks(VectorWithMemoryTracking<HiddenPreWriteCheck> checks) { hidden_pre_write_checks = std::move(checks); }

protected:
    virtual void consume(Chunk & chunk) = 0;

    /// The check that may reject the query only before it has written anything - the `Too many parts`
    /// check. Empty if the sink has none. It must not keep the sink alive, see `InsertStartGate::Check`.
    virtual InsertStartGate::Check getPreWriteCheck() const { return {}; }

    /// Runs the pre-write checks once for the whole INSERT query, before any of its parallel sinks writes
    /// anything: the first sink to get here runs the checks of all the sinks sharing its gate, the others
    /// wait until it is finished. A sink that starts late would otherwise count the parts the query itself
    /// has just written and reject the query in the middle of it.
    void runPreWriteCheck();

    /// Called by a forwarding sink before it writes through a nested INSERT into `forwarded_to` (or into any
    /// of its targets, if it is null): makes the decision of the gates of the tables behind it, if it has not
    /// been made yet, and rethrows the failure of their deferred checks. The sinks created by the nested
    /// INSERT may come too late to take part in the decision, so this is where the limits of the hidden
    /// write are enforced.
    void runHiddenPreWriteChecks(const StorageID * forwarded_to = nullptr) const;

private:
    VectorWithMemoryTracking<TableLockHolder> table_locks;
    VectorWithMemoryTracking<std::shared_ptr<const Context>> interpreter_context;

    InsertStartGatePtr insert_start_gate;
    std::shared_ptr<InsertStartGate::DeferredOutcome> isolated_pre_write_outcome;
    std::weak_ptr<const void> insert_start_flush_of;
    VectorWithMemoryTracking<HiddenPreWriteCheck> hidden_pre_write_checks;

    void onConsume(Chunk chunk) override;
    GenerateResult onGenerate() override;

    Chunk cur_chunk;
};

using SinkToStoragePtr = std::shared_ptr<SinkToStorage>;


class NullSinkToStorage final : public SinkToStorage
{
public:
    using SinkToStorage::SinkToStorage;
    std::string getName() const override { return "NullSinkToStorage"; }
    void consume(Chunk &) override {}
};

using SinkPtr = std::shared_ptr<SinkToStorage>;
}
