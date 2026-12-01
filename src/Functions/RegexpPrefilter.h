#pragma once

#include <Columns/ColumnString.h>
#include <Common/OptimizedRegularExpression.h>
#include <Common/StringSearcher.h>
#include <Common/Volnitsky.h>

#include <optional>
#include <string>
#include <string_view>
#include <type_traits>


namespace DB
{

/// The search for the required substring pays off only if it skips rows: once more than half of the first rows checked
/// contain the substring, it is switched off, and every remaining row is a candidate.
inline constexpr size_t regexp_prefilter_rows_to_check = 1024;

inline bool regexpPrefilterSkipsTooFewRows(size_t rows_with_substring, size_t rows)
{
    return 2 * rows_with_substring > rows;
}

/// Finds the rows of a `ColumnString` that can match a regular expression: it searches the whole column at once for the
/// substring that every match contains (see `OptimizedRegularExpression::analyze`), the way the RE2 path of `match` does.
/// A JIT-compiled matcher (see `CompileRegexp.h`) is then called only on those rows, instead of scanning every row.
/// If the pattern has no required substring, every row is a candidate.
/// The case-insensitive search folds ASCII letters only, like the compiled matcher.
template <bool case_insensitive>
class RegexpPrefilter
{
public:
    RegexpPrefilter(std::string_view pattern, const ColumnString::Chars & data, const ColumnString::Offsets & offsets_)
        : begin(data.data())
        , end(data.data() + data.size())
        , offsets(offsets_)
    {
        RegexpAnalysisResult analysis = OptimizedRegularExpression::analyze(pattern);
        required_substring = std::move(analysis.required_substring);
        required_substring_is_prefix = analysis.required_substring_is_prefix;
        if (!required_substring.empty())
            searcher.emplace(required_substring.data(), required_substring.size(), data.size());
    }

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
                return;

            on_candidate(candidate, search_from);
            row = candidate + 1;
        }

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

                ++rows_with_substring;
                if (!checked && row + 1 >= regexp_prefilter_rows_to_check)
                {
                    checked = true;
                    if (regexpPrefilterSkipsTooFewRows(rows_with_substring, row + 1))
                        searcher.reset();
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

    std::string required_substring;
    bool required_substring_is_prefix = false;
    std::optional<Searcher> searcher;

    size_t rows_with_substring = 0;
    bool checked = false;
};

}
