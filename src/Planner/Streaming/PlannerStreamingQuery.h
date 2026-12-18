#pragma once

#include <Planner/CollectMaterializedCTE.h>
#include <Planner/Planner.h>
#include <Planner/PlannerSteps.h>

namespace DB
{

class PlannerExpressionsAnalysisResult;
class PlannerQueryProcessingInfo;

/// Whether the query is processed from `FetchColumns` to `Complete`, as `buildStreamingPlan` does. A query with an unbounded
/// STREAM over a `Distributed` table is processed in stages: up to an intermediate stage on the shards, and from the stage
/// that the shards return on the initiator. Since `validateStreamingQueryNode` leaves only the steps that do not wait for the
/// end of the stream (`WHERE`, `DISTINCT`, `LIMIT BY`, `LIMIT`), these stages are planned as usual.
bool isStreamingPlanStage(const PlannerQueryProcessingInfo & query_processing_info);

void buildStreamingPlan(
    QueryPlan & query_plan,
    PlannerContextPtr & planner_context,
    PlannerExpressionsAnalysisResult & expression_analysis_result,
    UsefulSets & useful_sets,
    const QueryTreeNodePtr & query_tree,
    const SelectQueryOptions & select_query_options,
    const PlannerQueryProcessingInfo & query_processing_info,
    const QueryAnalysisResult & query_analysis_result,
    const OrderedMaterializedCTEs & materialized_ctes);

}
