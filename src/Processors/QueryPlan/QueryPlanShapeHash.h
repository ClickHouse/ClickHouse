#pragma once

#include <base/types.h>


namespace DB
{

class Context;
struct PlanWalk;

/// The hash of the shape of a plan: equal for two plans that differ only in their constants, and
/// different whenever planning or optimization made a different choice.
///
/// One exception: the planner computes an expression that occurs several times once, and two
/// expressions that differ only in their constants are the same expression when their constants are
/// equal. So `sum(a + 5), max(a + 5)` computes one column and `sum(a + 5), max(a + 6)` two, and a
/// query gets another hash when two of its constants become equal or stop being equal.
///
/// Each step hashes what was chosen for it -- the step type, the shape of its expressions, its
/// keys, the table and indexes it reads, the join algorithm -- and none of its literals, runtime
/// data or names. Names are left out because the planner names a constant after its value
/// (`5_UInt8`) and that name propagates into every expression above it, so a column is identified
/// by its position in the step's input header instead.
///
/// Not stable across releases: a release that changes what the optimizer does changes the plans,
/// and their hashes with them.
///
/// Must run after the plan is optimized and before its pipeline is built, since building the
/// pipeline moves the `ActionsDAG` out of every expression step. `context` is the context of the
/// query, in which a temporary table is known by the name it was given.
UInt64 hashQueryPlanShape(const PlanWalk & walk, const Context & context);

/// `hash` as the fixed-width hex string the plan document carries it as. A JSON number cannot carry
/// it: readers that parse numbers as doubles, JavaScript among them, lose everything past 2^53.
String formatQueryPlanShapeHash(UInt64 hash);

}
