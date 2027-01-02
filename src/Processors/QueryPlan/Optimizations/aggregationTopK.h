#pragma once

#include <Interpreters/AdaptiveAggregation/TopK/BucketTopK.h>
#include <Processors/QueryPlan/QueryPlan.h>

#include <optional>

namespace DB
{

class AggregatingStep;
class SortingStep;

namespace QueryPlanOptimizations
{

/// A final aggregation whose leading sort column is an aggregate. The sort limit includes the offset.
/// A `HAVING` condition must keep a prefix of that order. The caller decides whether it can handle the
/// condition and additional sort columns.
struct AggregationTopK
{
    QueryPlan::Node & aggregating_node;
    AggregatingStep & aggregating;
    const SortingStep & sorting;
    size_t rank_index;
    std::optional<BucketTopK::HavingBound> having;
};

[[nodiscard]] std::optional<AggregationTopK> findAggregationTopK(QueryPlan::Node & limit_node);

}

}
