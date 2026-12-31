#pragma once

#include <Interpreters/QueryOracles/OracleExec.h>

#include <functional>
#include <string>
#include <vector>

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

    /// The types of the columns of a result, for `equalUpToZeroSign`. Empty if they are not known.
    using ColumnTypesProvider = std::function<std::vector<std::string>()>;

    /// As `equal` for rows collected with `shape`, but a floating-point `-0` equals `0`, at the top
    /// level and inside arrays, tuples and maps. The two are one value wherever values are matched:
    /// DISTINCT, GROUP BY, min and max, a join or a correlated subquery keep whichever of them comes
    /// first (GROUP BY makes a key `0`), so two forms of a query that agree can show different
    /// representatives: `SELECT DISTINCT x` shows `-0` where `GROUP BY x`, a partition of the rows or
    /// another plan shows `0`.
    /// Only the values of a column whose type is or contains a float (`column_types`, asked for only
    /// when the rows differ) are normalized, and in them nothing inside a quoted string, with the quoting
    /// and escaping of the serializer: a String `-0`, also one in an array, is not a zero. A Dynamic,
    /// Variant, JSON, Object or Enum column is never normalized, since its text can hold an unquoted
    /// String. If the types are unknown every column is, outside quoted strings.
    /// One pass over each row.
    static bool equalUpToZeroSign(
        const Rows & a, const Rows & b, const ColumnTypesProvider & column_types, ResultShape shape = ResultShape::SortedBag);

    /// The shared "first <=max_diff differing rows" symmetric-diff walk over two sorted row
    /// sequences, for mismatch diagnostics. Every mismatch message uses this; none re-implements it.
    static std::string diffSummary(const Rows & a, const Rows & b, size_t max_diff = 5);
};

}
