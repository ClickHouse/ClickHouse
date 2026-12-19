#pragma once

#include <Interpreters/QueryOracles/OracleExec.h>

#include <string>

namespace DB
{

/// The single comparison layer for oracles. Equality is same-serializer text equality: both sides
/// are TabSeparated rows produced by the identical server-side serializer, so NaN, -0.0, +/-inf,
/// NULL (\N), empty strings and integer extrema render deterministically and identically. The one
/// exception is `equalUpToZeroSign`, for the oracles that compare two forms of the fuzzed query.
class OracleCompare
{
public:
    static bool equal(const Rows & a, const Rows & b) { return a == b; }

    /// As `equal` for rows collected with `shape`, but a floating-point `-0` equals `0`, at the top
    /// level and inside arrays, tuples and maps. The two are one value wherever values are matched:
    /// DISTINCT, GROUP BY, min and max, a join or a correlated subquery keep whichever of them comes
    /// first (GROUP BY makes a key `0`), so two forms of a query that agree can show different
    /// representatives: `SELECT DISTINCT x` shows `-0` where `GROUP BY x`, a partition of the rows or
    /// another plan shows `0`. A String value `-0` compares equal to `0` as well; that can only hide a
    /// difference, never report a false one. One pass over each row.
    static bool equalUpToZeroSign(const Rows & a, const Rows & b, ResultShape shape = ResultShape::SortedBag);

    /// The shared "first <=max_diff differing rows" symmetric-diff walk over two sorted row
    /// sequences, for mismatch diagnostics. Every mismatch message uses this; none re-implements it.
    static std::string diffSummary(const Rows & a, const Rows & b, size_t max_diff = 5);
};

}
