#pragma once

#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{
class AggregatingStep;
class ReadFromMergeTree;
struct QueryPlanOptimizationSettings;

namespace QueryPlanOptimizations
{
inline constexpr auto STRING_LENGTH_PROJECTION_NAME = "_string_length_projection";

/// Returns a source of aggregate states and removes the granules it covers from `reading`.
/// The caller merges the states with the remaining rows through `AggregatingProjectionStep`.
QueryPlanStepPtr tryReadGroupedStringLengths(
    QueryPlan::Node & input,
    const AggregatingStep & aggregation,
    ReadFromMergeTree & reading,
    const QueryPlanOptimizationSettings & settings);
}
}
