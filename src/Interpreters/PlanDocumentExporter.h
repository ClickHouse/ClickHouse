#pragma once

#include <Interpreters/PlanDocument.h>

namespace DB
{

class QueryPlan;

/// Writes an optimized query plan as a plan document, which `RUN PLAN` takes. The document has the operators and the
/// exchanges of the plan in the same order and the same places. Throws `NOT_IMPLEMENTED` when the plan has a step
/// or an expression that a plan document cannot say.
PlanDocument exportPlanDocument(const QueryPlan & plan);

}
