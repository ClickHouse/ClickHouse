#pragma once

#include "config.h"

#if USE_SUBSTRAIT

#include <Interpreters/Context_fwd.h>
#include <base/types.h>

/// Top layer and public face of the Substrait serializer. Converts QueryPlan to substrait::Plan.

namespace DB
{

class QueryPlan;
struct QueryPlanOptimizationSettings;

void disableSubstraitIncompatiblePlanning(const ContextMutablePtr & context);
QueryPlanOptimizationSettings makeSubstraitCompatibleOptimizationSettings(QueryPlan & plan, const ContextPtr & context);

/// Throws NOT_IMPLEMENTED with the steps that have no Substrait representation.
String serializeQueryPlanToSubstraitJSON(const QueryPlan & plan, const ContextPtr & context);

}

#endif
