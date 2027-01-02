#pragma once

#include <Common/MapWithMemoryTracking.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/PlanDocument.h>
#include <Processors/QueryPlan/QueryPlan.h>

namespace DB
{

struct SetAndKey;

/// For the set of an `IN`: the optimized plan that makes the rows of the set. The key is the state that the set fills,
/// see `FutureSetFromSubquery::getSetAndKey`: more than one object of a plan can use one state.
using PlansOfSets = MapWithMemoryTracking<const SetAndKey *, QueryPlan>;

/// Writes an optimized query plan as a plan document, which `RUN PLAN` takes. The document has the operators and the
/// exchanges of the plan in the same order and the same places. Throws `NOT_IMPLEMENTED` when the plan has a step
/// or an expression that a plan document cannot say, or a constant whose text the server would read as another value
/// with the settings of `context`.
///
/// The plan of a set of an `IN` is taken from `plans_of_sets`. A set that is not there must have its optimized plan
/// itself. The optimization of a plan can fill a set of its `IN`, and such a set does not have its plan any more.
///
/// A document shows the arguments of its functions as they are. Without `can_show_secrets`, a secret argument is an
/// exception.
PlanDocument exportPlanDocument(
    const QueryPlan & plan, const PlansOfSets & plans_of_sets, const ContextPtr & context, bool can_show_secrets);

/// Turns off, for the planning of a query that is written as a plan document, the optimizations whose result has no
/// form in a plan document: a read of something else than the rows of the table (a stored count, a projection, the
/// distances of a vector index, the columns of only the rows of the result, or a `FINAL` read that one more read of the
/// keys limits), an aggregation whose first phase is below a join, and an `ARRAY JOIN` that drops elements by a
/// condition.
void disablePlanningWithoutPlanDocumentForm(const ContextMutablePtr & context);

/// The query without the settings that `disablePlanningWithoutPlanDocumentForm` changes. Otherwise the `SETTINGS` clause of
/// the query would turn these optimizations on again.
ASTPtr withoutSettingsWithoutPlanDocumentForm(const ASTPtr & query);

}
