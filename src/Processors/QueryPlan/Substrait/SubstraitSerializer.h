#pragma once

#include "config.h"

#if USE_SUBSTRAIT

#include <Interpreters/Context_fwd.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/Substrait/SubstraitCommon.h>
#include <base/types.h>

/// Top layer and public face of the Substrait serializer. Converts QueryPlan to substrait::Plan.
namespace DB
{

struct QueryPlanOptimizationSettings;

void disableSubstraitIncompatiblePlanning(const ContextMutablePtr & context);
QueryPlanOptimizationSettings makeSubstraitCompatibleOptimizationSettings(const ContextPtr & context);

struct SubstraitBlockingStep
{
    const QueryPlan::Node * node = nullptr;
    SubstraitBlockingReason reason;
};

using SubstraitBlockingSteps = VectorWithMemoryTracking<SubstraitBlockingStep>;

std::expected<substrait::Plan, SubstraitBlockingSteps>
convertQueryPlanToSubstrait(const QueryPlan::Node & root, size_t max_expression_nodes);

String serializeQueryPlanToSubstraitJSON(const QueryPlan & plan, const ContextPtr & context);

}

#endif
