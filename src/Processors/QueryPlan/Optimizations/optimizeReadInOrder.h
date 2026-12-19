#pragma once

#include <Core/SortDescription.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/QueryPlan.h>

#include <memory>
#include <optional>

namespace DB
{

class ReadFromMerge;
class SortingStep;
struct KeyDescription;
struct QueryPlanOptimizationSettings;
struct Settings;
struct InputOrderInfo;
using InputOrderInfoPtr = std::shared_ptr<const InputOrderInfo>;

namespace QueryPlanOptimizations
{

/// Returns the node of the reading step that `optimizeReadInOrder` would find below a sorting step placed on top of `node`,
/// descending only through the steps it descends itself (expressions, filters, preliminary `DISTINCT`, set-building steps,
/// and joins with `read_in_order_through_join`), or `nullptr` if there is no such read or it is already read in order.
QueryPlan::Node * findReadingStepForReadInOrder(QueryPlan::Node & node, bool read_in_order_through_join);

/// Returns the input order that `optimizeReadInOrder` would request to satisfy the query's `sorting` step by reading rows
/// in `sorting_key` order, or `nullptr` if reading in order would not be useful. Its `direction` is the reading direction,
/// which is the direction of the sort description flipped by the reverse flags of the sorting key.
InputOrderInfoPtr getInputOrderIfReadInOrderIsUseful(
    const SortingStep & sorting,
    const KeyDescription & sorting_key,
    const QueryPlan::Node & subtree_above_reading);

/// The same for a `Merge` table: the input order that `optimizeReadInOrder` would request from every selected child table,
/// or `nullptr` if reading in order would not be useful for some child or the children would be read in different orders.
/// Creates the child plans of `merge`.
InputOrderInfoPtr getInputOrderIfReadInOrderIsUseful(
    const SortingStep & sorting,
    ReadFromMerge & merge,
    const QueryPlan::Node & subtree_above_reading);

/// Makes an optimized `query_plan` return its rows as a single stream sorted by `description`, if that takes no sorting:
/// the plan reads from a source that can read in this order, in the way `optimizeReadInOrder` does it for `ORDER BY`,
/// and the whole description is covered by the order of reading, so the streams only have to be merged.
/// Otherwise, returns false and leaves the plan as it is, so the caller gets the order only when it is cheap.
///
/// The plan is also left as it is if it does per-row work above the reading (a filter that is not in `PREWHERE`,
/// an expression with functions, `ARRAY JOIN`, a join): merging the streams in order would make this work single-threaded.
///
/// `sorting_expression`, if set, calculates the columns of `description` and appends them to the columns of the plan
/// (the plan does not return them: they are removed after the merge). Without it, `description` refers to the columns
/// of the plan.
bool tryReadInOrderOfSortDescription(
    QueryPlan & query_plan,
    std::optional<ActionsDAG> sorting_expression,
    const SortDescription & description,
    const Settings & settings,
    const QueryPlanOptimizationSettings & optimization_settings);

}

}
