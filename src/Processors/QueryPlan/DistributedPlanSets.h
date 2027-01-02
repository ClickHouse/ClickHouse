#pragma once

#include <Interpreters/Context_fwd.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Common/LoggingFormatStringHelpers.h>

#include <memory>
#include <optional>
#include <vector>

namespace DB
{

class FutureSetFromSubquery;
using FutureSetFromSubqueryPtr = std::shared_ptr<FutureSetFromSubquery>;
class DelayedCreatingSetsStep;

/// Handling of `IN`-subquery sets for a distributed query plan (`make_distributed_plan`).
/// The sets are built once on the initiator and their values ship with the worker tasks;
/// see `QueryPlan::convertToDistributed` for how these functions are used around the cut.

/// The reason the sets of this step cannot be shipped with the worker tasks, or nullopt: a set
/// backed by an external table (`GLOBAL IN` / `GLOBAL JOIN` next to a classic remote read) lives in
/// the initiator's session as a temporary table, and a task carries set values, not tables. Called
/// from the pre-optimization decision, so no such set is built for a query that is rejected.
std::optional<PreformattedMessage> getReasonSetsCannotBeShipped(const DelayedCreatingSetsStep & step);

/// Detaches the IN-subquery sets from the delayed set steps and removes those steps from the
/// plan, so the fragments never carry them; the caller re-adds the sets to the initiator plan.
PreparedSets::Subqueries extractSetsForDistributedPlan(QueryPlan::Node *& root);

/// Makes a plan that has its exchanges already ready for `QueryPlan::cutIntoDistributedPlan`. No optimization pass changes it.
void preparePlanWithExchanges(QueryPlan & plan, QueryPlanOptimizationSettings & optimization_settings);

/// Cuts a plan that has its exchanges already into the parts for the nodes, and makes it the plan that runs them.
void cutPlanWithExchanges(QueryPlan & plan, QueryPlanOptimizationSettings optimization_settings);

/// The first part of `convertSetSourceForDistributedPlan`: adds the step that deduplicates the values and
/// optimizes the source with `optimization_settings`. Returns true when the optimized source is a distributed
/// plan. Returns false when the source builds the set locally on the initiator: a source with a step that cannot
/// be serialized is left as it is, and a source that cannot be distributed is optimized as a local plan, with
/// `make_distributed_plan` turned off in `optimization_settings`.
bool optimizeSetSourceForDistributedPlan(
    QueryPlan & source_plan, const ContextPtr & context, QueryPlanOptimizationSettings & optimization_settings);

/// Makes a set subquery source run as a distributed plan: the values are deduplicated on the
/// workers (bounded by `max_rows_to_transfer`, so an over-limit set fails during the build)
/// while the set itself is still filled on the initiator. A source that collapses to a single
/// stage, or that has a step that cannot be serialized, keeps running locally. A source that has its
/// exchanges already is only cut.
void convertSetSourceForDistributedPlan(QueryPlan & source_plan, const ContextPtr & context);

}
