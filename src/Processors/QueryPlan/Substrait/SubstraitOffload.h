#pragma once

#include "config.h"

#if USE_SUBSTRAIT

#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{
struct QueryPlanOptimizationSettings;
}

namespace DB::QueryPlanOptimizations
{

/// Replaces the largest subtree that has a Substrait form and reads only Parquet files with a `ReadFromSubstraitBackend` step.
void applySubstraitOffload(QueryPlan::Node & root, const QueryPlanOptimizationSettings & settings);

}

#endif
