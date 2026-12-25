#pragma once

#include <Processors/QueryPlan/IQueryPlanStep.h>

namespace DB
{

struct StreamingAggregationParams;

void describeStreamingAggregation(const StreamingAggregationParams & params, IQueryPlanStep::FormatSettings & settings);
void describeStreamingAggregation(const StreamingAggregationParams & params, JSONBuilder::JSONMap & map);

}
