#pragma once

#include <Processors/QueryPlan/Optimizations/Cascades/PlanChoices.h>

namespace DB
{

class CascadesOptimizer;
struct PlanShape;

/// Finds in the memo the plan that has the operators and the exchanges of `shape` in the same places, and returns
/// the choices that make the plan extraction build this plan. The label of each choice is the id of its document node.
/// Throws when the memo has no such plan: the document is not a distributed plan that the optimizer can build, for
/// example an exchange is absent, or the inputs of a join have distributions that the join cannot use.
/// Call it after the search. It can add exchanges to the memo, so call it before anything that numbers the memo keys.
PlanPins pinPlanShape(CascadesOptimizer & optimizer, const PlanShape & shape, const DecisionKey & root_key);

}
