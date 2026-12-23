#pragma once

#include <Interpreters/ActionsDAG.h>

namespace DB::QueryPlanOptimizations
{

/// adds the bounds that follow from chains of comparisons: a < 5 from a < b AND b < 5
const ActionsDAG::Node & addBoundsOfComparisonChains(ActionsDAG & dag, const ActionsDAG::Node & filter);

}
