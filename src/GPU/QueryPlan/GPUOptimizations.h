#pragma once

#include "config.h"

#if USE_GPU

#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{

struct QueryPlanOptimizationSettings;

namespace QueryPlanOptimizations
{

/// Replaces an aggregation over the read of a `MergeTree` table, with an expression between them or none, by the read on
/// the device of the compressed blocks of the columns, its `PREWHERE` there, the arguments the expression computes and the
/// `GROUP BY`, and the groups sent back to the host, under `allow_experimental_gpu_aggregation`.
bool optimizeAggregationOnGPU(QueryPlan::Node & node, QueryPlan::Nodes & nodes, const QueryPlanOptimizationSettings & optimization_settings);

}

}

#endif
