#include <Interpreters/QueryOracles/OracleCompare.h>

#include <fmt/format.h>

#include <algorithm>
#include <string_view>

namespace DB
{

namespace
{

/// Rewrites every `-0` value of `row` (a TabSeparated row) to `0`: a `-0` between the delimiters of a
/// field or of an element of an array, a tuple or a map. A quoted String element starts with a quote,
/// so its contents are not touched.
void normalizeZeroSign(std::string & row)
{
    constexpr std::string_view before = "\t[(,{:";
    constexpr std::string_view after = "\t])},:";
    for (size_t pos = row.find("-0"); pos != std::string::npos; pos = row.find("-0", pos + 1))
    {
        const bool left_boundary = pos == 0 || before.contains(row[pos - 1]);
        const size_t end = pos + 2;
        const bool right_boundary = end == row.size() || after.contains(row[end]);
        if (left_boundary && right_boundary)
            row.erase(pos, 1);
    }
}

}

bool OracleCompare::equalBagsUpToZeroSign(const Rows & a, const Rows & b)
{
    if (a == b)
        return true;
    if (a.size() != b.size())
        return false;
    Rows normalized_a = a;
    Rows normalized_b = b;
    for (auto * rows : {&normalized_a, &normalized_b})
    {
        for (auto & row : *rows)
            normalizeZeroSign(row);
        std::sort(rows->begin(), rows->end());
    }
    return normalized_a == normalized_b;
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
