#pragma once

#include <Processors/QueryPlan/QueryPlan.h>
#include <Common/LoggingFormatStringHelpers.h>

#include <optional>

namespace DB
{

struct QueryPlanOptimizationSettings;
class ReadFromMergeTree;

namespace QueryPlanOptimizations
{

/// Whether the read becomes a stateless worker read in a distributed query plan. Such a read numbers its rows like the
/// initiator: `_part_starting_offset` and `_part_index` are sent to the worker.
bool isReadByStatelessWorker(const ReadFromMergeTree & read, const QueryPlanOptimizationSettings & optimization_settings);

/// The reason a read cannot be a distributed read, or nothing.
std::optional<PreformattedMessage> getReasonReadCannotBeDistributed(const ReadFromMergeTree * read, const QueryPlanOptimizationSettings & optimization_settings);

/// Global lazy materialization of `ORDER BY ... LIMIT` in a distributed query plan (`distributed_plan_global_lazy_materialization`).
///
/// `optimizeGlobalLazyMaterializationByJoin` rewrites
///     SELECT ... FROM t WHERE cond ORDER BY key LIMIT n OFFSET m
/// to
///     SELECT ... FROM t LEFT SEMI JOIN
///         (SELECT _part_starting_offset + _part_offset AS __global_row_index FROM t WHERE cond ORDER BY key LIMIT n OFFSET m) AS s
///         ON t._part_starting_offset + t._part_offset = s.__global_row_index
///     ORDER BY key LIMIT n
/// where the subquery reads only the columns of the sorting key and the filters. Both are in one distributed plan: the
/// subquery is the build side of a broadcast join, and the query, its probe side, starts at once. Every task of the join
/// builds the JOIN runtime filter on the global row index from the broadcast rows, before it reads, so the read skips the
/// granules that do not hold the selected rows. Every node numbers the rows like the initiator, see
/// `ReadFromMergeTree::sendsPartStartingOffsets`. The query does not evaluate `cond` (`WHERE` and `PREWHERE`, not the row
/// policy) again: the steps are deterministic, so the rows of the subquery passed it. It does if it reads a column with a
/// default expression, which a part written before the column was added evaluates when it is read.
///
/// Runs on the plan before it is distributed and before the JOIN optimizations, which add the runtime filter.
void optimizeGlobalLazyMaterializationByJoin(QueryPlan::Node & root, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & settings);

}

}
