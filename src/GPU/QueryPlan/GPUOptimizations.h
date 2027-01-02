#pragma once

#include "config.h"

#if USE_GPU

#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{

struct QueryPlanOptimizationSettings;

namespace QueryPlanOptimizations
{

/// Replaces an aggregation, and all the steps below it, down to the reads of `MergeTree` tables, by steps on the device, one
/// by one: the reads of the compressed blocks of the columns, filters, expressions, `INNER JOIN`s and the `GROUP BY`, and the
/// groups sent back to the host. Under `allow_experimental_gpu_aggregation`, and only if the device does all of them.
bool optimizeOnGPU(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings);

}

}

#endif
