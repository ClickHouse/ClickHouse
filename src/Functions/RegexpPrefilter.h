#pragma once

#include <Columns/ColumnString.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/StringSearcher.h>
#include <Common/Volnitsky.h>
#include <Functions/RegexpPrefilterStatistics.h>

#include <optional>
#include <string>
#include <string_view>
#include <type_traits>


namespace DB
{

/// Finds the rows of a `ColumnString` that can match a regular expression: it searches the whole column at once for the
/// substring that every match contains (see `OptimizedRegularExpression::analyze`), the way the RE2 path of `match` does.
/// A JIT-compiled matcher (see `CompileRegexp.h`) is then called only on those rows, instead of scanning every row.
/// If the pattern has no required substring, or `statistics` show that the search skips too few rows, every row is a
/// candidate. `statistics` are shared by all blocks that a function processes; without them, they cover only this block.
/// The case-insensitive search folds ASCII letters only, like the compiled matcher.
template <bool case_insensitive>
class RegexpPrefilter
{
public:
    RegexpPrefilter(
        std::string_view pattern,
        const ColumnString::Chars & data,
        const ColumnString::Offsets & offsets_,
        RegexpPrefilterStatistics * statistics_)
        : begin(data.data())
        , end(data.data() + data.size())
        , offsets(offsets_)
        , statistics(statistics_ ? *statistics_ : block_statistics)
    {
        const auto verdict = statistics.getVerdict();
        if (verdict == RegexpPrefilterStatistics::Verdict::DoNotSearch)
            return;

        RegexpAnalysisResult analysis = OptimizedRegularExpression::analyze(pattern);
        required_substring = std::move(analysis.required_substring);
        required_substring_is_prefix = analysis.required_substring_is_prefix;
        if (required_substring.empty())
        {
            /// Nothing to search for in the next blocks either.
            statistics.setVerdict(RegexpPrefilterStatistics::Verdict::DoNotSearch);
            return;
        }

        searcher.emplace(required_substring.data(), required_substring.size(), data.size());
        checking = verdict == RegexpPrefilterStatistics::Verdict::Unknown;
    }

    /// Whether it searches for the required substring. If not, every row is a candidate, and a plain loop over the rows
    /// can be used instead of `forEachRow`.
    [[nodiscard]] bool searches() const { return searcher.has_value(); }

    /// Calls `on_candidate(row, search_from)` for every row that can match, and `on_skipped(row)` for every other row, in
    /// the order of rows. `search_from` is the earliest position in the row where a match can start: a match starting
    /// with the required substring cannot start before its leftmost occurrence.
    template <typename OnCandidate, typename OnSkipped>
    void forEachRow(OnCandidate && on_candidate, OnSkipped && on_skipped)
    {
        const size_t rows = offsets.size();
        size_t row = 0;

        while (searcher && row < rows)
        {
            const UInt8 * search_from = nullptr;
            const size_t candidate = search(row, search_from);

            for (; row < candidate; ++row)
                on_skipped(row);

            if (candidate == rows)
                break;

            on_candidate(candidate, search_from);
            row = candidate + 1;
        }

        /// A block too small to decide passes what it has checked to the next blocks.
        if (checking)
            statistics.add(rows, rows_with_substring);

        /// Without the search, every row is a candidate.
        for (; row < rows; ++row)
            on_candidate(row, begin + offsets[static_cast<ssize_t>(row) - 1]);
    }

private:
    using Searcher = std::conditional_t<case_insensitive, VolnitskyCaseInsensitive, Volnitsky>;

    /// Returns the first row at or after `row` that contains the required substring, or the number of rows if there is none.
    size_t search(size_t row, const UInt8 *& search_from)
    {
        const size_t rows = offsets.size();
        const UInt8 * pos = begin + offsets[static_cast<ssize_t>(row) - 1];

        while (row < rows && pos < end && end != (pos = searcher->search(pos, end - pos)))
        {
            while (begin + offsets[row] <= pos)
                ++row;

            /// An occurrence that crosses the end of the row does not count, and there is no other one in this row.
            const UInt8 * row_end = begin + offsets[row];
            if (matchFitsInRow(*searcher, pos, row_end, required_substring.size()))
            {
                search_from = required_substring_is_prefix ? pos : begin + offsets[static_cast<ssize_t>(row) - 1];

                if (checking)
                {
                    ++rows_with_substring;
                    if (row + 1 >= RegexpPrefilterStatistics::rows_to_check)
                    {
                        checking = false;
                        statistics.add(row + 1, rows_with_substring);
                        if (statistics.getVerdict() == RegexpPrefilterStatistics::Verdict::DoNotSearch)
                            searcher.reset();
                    }
                }

                return row;
            }

            pos = row_end;
            ++row;
        }

        return rows;
    }

    const UInt8 * const begin;
    const UInt8 * const end;
    const ColumnString::Offsets & offsets;

    RegexpPrefilterStatistics block_statistics;
    RegexpPrefilterStatistics & statistics;

    std::string required_substring;
    bool required_substring_is_prefix = false;
    std::optional<Searcher> searcher;

    /// Whether the rows of this block still decide if the search pays off.
    bool checking = false;
    size_t rows_with_substring = 0;
};

}
