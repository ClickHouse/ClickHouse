#pragma once

#include <Common/MapWithMemoryTracking.h>
#include <Interpreters/PlanDocument.h>
#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{

class FutureSetFromSubquery;

/// For the set of an `IN`: the optimized plan that makes the rows of the set.
using PlansOfSets = MapWithMemoryTracking<const FutureSetFromSubquery *, QueryPlan>;

/// Writes an optimized query plan as a plan document, which `RUN PLAN` takes. The document has the operators and the
/// exchanges of the plan in the same order and the same places. Throws `NOT_IMPLEMENTED` when the plan has a step
/// or an expression that a plan document cannot say.
///
/// The plan of a set of an `IN` is taken from `plans_of_sets`. A set that is not there must have its optimized plan
/// itself. The optimization of a plan can fill a set of its `IN`, and such a set does not have its plan any more.
PlanDocument exportPlanDocument(const QueryPlan & plan, const PlansOfSets & plans_of_sets = {});

}
