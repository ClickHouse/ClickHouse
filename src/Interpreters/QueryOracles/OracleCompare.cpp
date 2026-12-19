#include <Interpreters/QueryOracles/OracleCompare.h>

#include <fmt/format.h>

#include <algorithm>
#include <string_view>

namespace DB
{

namespace
{

/// `row` (a TabSeparated row) with every `-0` value rewritten to `0`: a `-0` between the delimiters of a
/// field or of an element of an array, a tuple or a map. A quoted String element starts with a quote,
/// so its contents are not touched. One pass over the row: a row can be megabytes long, and this runs
/// after the query, outside its time limit.
std::string normalizeZeroSign(const std::string & row)
{
    constexpr std::string_view before = "\t[(,{:";
    constexpr std::string_view after = "\t])},:";
    std::string normalized;
    normalized.reserve(row.size());
    for (size_t pos = 0; pos < row.size(); ++pos)
    {
        const bool drop_minus = row[pos] == '-' && pos + 1 < row.size() && row[pos + 1] == '0'
            && (pos == 0 || before.contains(row[pos - 1]))
            && (pos + 2 == row.size() || after.contains(row[pos + 2]));
        if (!drop_minus)
            normalized.push_back(row[pos]);
    }
    return normalized;
}

}

bool OracleCompare::equalUpToZeroSign(const Rows & a, const Rows & b, ResultShape shape)
{
    if (a == b)
        return true;
    /// A set can lose rows to the normalization (`-0` and `0` become one), a bag or a sequence cannot.
    if (shape != ResultShape::SortedSet && a.size() != b.size())
        return false;
    auto normalize = [shape](const Rows & rows)
    {
        Rows normalized;
        normalized.reserve(rows.size());
        for (const auto & row : rows)
            normalized.push_back(normalizeZeroSign(row));
        if (shape != ResultShape::Ordered)
            std::sort(normalized.begin(), normalized.end());
        if (shape == ResultShape::SortedSet)
            normalized.erase(std::unique(normalized.begin(), normalized.end()), normalized.end());
        return normalized;
    };
    return normalize(a) == normalize(b);
}

std::string OracleCompare::diffSummary(const Rows & a, const Rows & b, size_t max_diff)
{
    /// Symmetric-diff walk over two sorted sequences: `< row` is present only in `a`, `> row`
    /// only in `b`. Assumes both inputs are sorted (SortedBag/SortedSet), which every equality
    /// oracle produces via OracleExec.
    std::string out;
    size_t shown = 0;
    size_t ai = 0;
    size_t bi = 0;
    while ((ai < a.size() || bi < b.size()) && shown < max_diff)
    {
        if (ai < a.size() && (bi >= b.size() || a[ai] < b[bi]))
        {
            out += fmt::format("  < {}\n", a[ai]);
            ++ai;
            ++shown;
        }
        else if (bi < b.size() && (ai >= a.size() || b[bi] < a[ai]))
        {
            out += fmt::format("  > {}\n", b[bi]);
            ++bi;
            ++shown;
        }
        else
        {
            ++ai;
            ++bi;
        }
    }
    return out;
}

}
