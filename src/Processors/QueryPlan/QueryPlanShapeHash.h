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
/// A step of a type without its own hashing hashes as its name, and a source of such a type as its
/// name and the names of the columns it produces. For those, two different choices can get the same
/// hash, and a literal in a column name a different one: among them are remote reads, reads from
/// parallel replicas, dictionaries, sealed views, `Log` tables, the data a source prepares without
/// reading the table, such as a trivial count or a read from the query result cache, and the joins
/// that evaluate their whole condition themselves. Likewise, the search of a text index read
/// directly adds a column named after the searched terms, a direct join is hashed without the
/// storage it looks the keys up in, and some flags are left out: whether `DISTINCT` runs in
/// parallel, whether `DISTINCT` and `LIMIT BY` skip merging the streams, the columns of a `LIMIT BY`
/// pushed into a sort, the totals mode of `WITH TOTALS`, and whether a set is built for a
/// preliminary `DISTINCT`.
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
