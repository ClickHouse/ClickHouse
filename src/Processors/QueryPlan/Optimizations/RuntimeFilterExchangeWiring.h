#pragma once

#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{
class ActionsDAG;
}

namespace DB::QueryPlanOptimizations
{

struct RuntimeFilterApplication
{
    String filter_key; /// Value of the label constant: the rendezvous key.
    String key_column; /// The probed input column; empty when the probed key is not a plain column.
};

void collectRuntimeFilterApplications(const ActionsDAG & dag, VectorWithMemoryTracking<RuntimeFilterApplication> & out);
void collectStepApplications(const IQueryPlanStep & step, VectorWithMemoryTracking<RuntimeFilterApplication> & out);

/// Runs after the plan is cut into stages. Matches each `BuildRuntimeFilterStep` with the
/// `__applyFilter` sites of other stages by filter key and adds the exchanges that carry the filter:
/// the build tasks feed a merge tree of fan-in `RUNTIME_FILTER_MERGE_FAN_IN`, and its root sends the
/// union to the receiving tasks. `kind` is the kind of every exchange of the plan.
void wireRuntimeFilterExchangeTopology(
    DistributedQueryPlan & distributed_plan, size_t & next_exchange_id, ExchangeDescription::Kind kind);

}
