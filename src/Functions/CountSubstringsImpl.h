#pragma once

#include <Interpreters/CancellationBudget.h>
#include <Functions/PositionImpl.h>

#include <functional>
#include <string>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
    extern const int ILLEGAL_COLUMN;
}


/// Implementation of the countSubstrings() using helpers for position()
///
/// NOTE: Intersecting substrings in haystack accounted only once, i.e.:
///
///     countSubstrings('aaaa', 'aa') == 2
template <typename Name, typename Impl>
struct CountSubstringsImpl
{
    static constexpr bool use_default_implementation_for_constants = true;
    static constexpr bool supports_start_pos = true;
    static constexpr auto name = Name::name;

    static ColumnNumbers getArgumentsThatAreAlwaysConstant() { return {};}

    using ResultType = UInt64;

    /// Count occurrences of one substring in many strings.
    static void vectorConstant(
        ColumnString::CharsView haystack_data,
        ColumnString::OffsetsView haystack_offsets,
        const std::string & needle,
        const ColumnPtr & start_pos,
        PaddedPODArray<UInt64> & res,
        [[maybe_unused]] ColumnUInt8 * res_null,
        size_t input_rows_count)
    {
        /// `res_null` serves as an output parameter for implementing an XYZOrNull variant, and it's irrelevant for this function.
        chassert(!res_null);

        /// Checked once on entry so that a deadline already passed is observed even by a call that
        /// does no charged work, e.g. an empty needle returning all zeros.
        const std::function<void()> check_cancellation = makeCancellationCheck(name);
        if (check_cancellation)
            check_cancellation();
        CancellationBudget budget(check_cancellation);

        const UInt8 * const begin = haystack_data.data();
        const UInt8 * const end = haystack_data.data() + haystack_data.size();
        const UInt8 * pos = begin;

        memset(res.data(), 0, res.size() * sizeof(res[0]));

        if (needle.empty())
            return; /// Return all zeros; the entry checkpoint above already observed the deadline.

        /// Current index in the column of strings.
        size_t i = 0;

        /// `Impl::countChars` is O(n) for UTF-8 policies, so counting from the row start on every match
        /// would make the loop quadratic in the row size. Instead keep a cursor inside the current row and
        /// count only the bytes newly traversed since the previous match, visiting every byte at most once.
        /// `counted_row_begin` identifies the row the cursor belongs to: only a row containing a match sets
        /// the cursor, and such a row is non-empty (the index scan below leaves
        /// `haystack_offsets[static_cast<ssize_t>(i) - 1] <= pos < haystack_offsets[i]`), so two of them always differ in start offset.
        const UInt8 * counted_row_begin = nullptr;
        const UInt8 * counted_up_to = nullptr;
        size_t chars_before = 0;

        typename Impl::SearcherInBigHaystack searcher = Impl::createSearcherInBigHaystack(needle.data(), needle.size(), end - pos);

        /// Bytes already accounted for, so each iteration is charged only for what it newly traversed.
        const UInt8 * charged_up_to = pos;

        /// We will search for the next occurrence in all strings at once.
        while (pos < end && end != (pos = searcher.search(pos, end - pos)))
        {
            budget.charge(pos - charged_up_to);
            charged_up_to = pos;

            /// Determine which index it refers to.
            while (i < input_rows_count && begin + haystack_offsets[i] <= pos)
                ++i;

            if (i == input_rows_count)
                break;

            size_t start = 0;
            if (start_pos)
            {
                start = start_pos->getUInt(i);
                if (start)  /// Positions are 1-based.
                    --start;
            }

            /// We check that the entry does not pass through the boundaries of strings.
            if (const UInt8 * match_end = searcher.matchEnd(pos, begin + haystack_offsets[i]))
            {
                const UInt8 * const row_begin = begin + haystack_offsets[static_cast<ssize_t>(i) - 1];
                if (counted_row_begin != row_begin)
                {
                    /// The cursor belongs to an earlier row: restart it at the beginning of this one.
                    counted_row_begin = row_begin;
                    counted_up_to = row_begin;
                    chars_before = 0;
                }
                chars_before += Impl::countChars(reinterpret_cast<const char *>(counted_up_to), reinterpret_cast<const char *>(pos));
                counted_up_to = pos;

                auto found_offset = chars_before;
                if (found_offset < start)
                {
                    /// A skipped match may overlap a valid match at start_pos.
                    pos = reinterpret_cast<const UInt8 *>(Impl::advancePos(
                        reinterpret_cast<const char *>(pos),
                        reinterpret_cast<const char *>(begin + haystack_offsets[i]),
                        start - found_offset));
                }
                else
                {
                    ++res[i];
                    /// Intersecting substrings in haystack accounted only once.
                    pos = match_end;
                }
            }
            else
            {
                pos = begin + haystack_offsets[i];
                ++i;
            }
        }

        /// A block with no match at all never enters the loop above, so charge its bytes on the way out.
        budget.charge(end - charged_up_to);
    }

    /// Count number of occurrences of substring each time for a different inside each time different string.
    static void vectorVector(
        ColumnString::CharsView haystack_data,
        ColumnString::OffsetsView haystack_offsets,
        ColumnString::CharsView needle_data,
        ColumnString::OffsetsView needle_offsets,
        const ColumnPtr & start_pos,
        PaddedPODArray<UInt64> & res,
        [[maybe_unused]] ColumnUInt8 * res_null,
        size_t input_rows_count)
    {
        chassert(input_rows_count == haystack_offsets.size());

        /// `res_null` serves as an output parameter for implementing an XYZOrNull variant.
        chassert(!res_null);

        const std::function<void()> check_cancellation = makeCancellationCheck(name);
        if (check_cancellation)
            check_cancellation();
        CancellationBudget budget(check_cancellation);

        ColumnString::Offset prev_haystack_offset = 0;
        ColumnString::Offset prev_needle_offset = 0;

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            size_t needle_size = needle_offsets[i] - prev_needle_offset;
            size_t haystack_size = haystack_offsets[i] - prev_haystack_offset;

            /// A row without a match never reaches the inner charge below, yet still scans its bytes.
            budget.charge(haystack_size);

            size_t start = 0;
            if (start_pos)
            {
                start = start_pos->getUInt(i);
                if (start)  /// Positions are 1-based.
                    --start;
            }

            res[i] = 0;
            if (start > haystack_size)
            {
                /// 0 already
            }
            else if (0 == needle_size)
            {
                /// 0 already
            }
            else if (haystack_size == 0)
            {
                /// A non-empty needle is never found in an empty haystack; do not pay the searcher initialization.
            }
            else
            {
                /// It is assumed that the StringSearcher is not very difficult to initialize.
                typename Impl::SearcherInSmallHaystack searcher = Impl::createSearcherInSmallHaystack(
                    reinterpret_cast<const char *>(&needle_data[prev_needle_offset]), needle_size);

                const UInt8 * end = reinterpret_cast<const UInt8 *>(&haystack_data[haystack_offsets[i]]);
                const UInt8 * beg = reinterpret_cast<const UInt8 *>(Impl::advancePos(reinterpret_cast<const char *>(&haystack_data[prev_haystack_offset]), reinterpret_cast<const char *>(end), start));

                const UInt8 * pos = nullptr;
                /// searcher returns a pointer to the found substring or to the end of `haystack`.
                while ((pos = searcher.search(beg, end)) < end)
                {
                    budget.charge(pos - beg);
                    /// `search` returns only a match that ends before `end`.
                    const UInt8 * match_end = searcher.matchEnd(pos, end);
                    chassert(match_end);
                    ++res[i];
                    beg = match_end;
                }
            }

            prev_haystack_offset = haystack_offsets[i];
            prev_needle_offset = needle_offsets[i];
        }
    }

    /// Count number of substrings occurrences in the single string.
    static void constantVector(
        const String & haystack,
        ColumnString::CharsView needle_data,
        ColumnString::OffsetsView needle_offsets,
        const ColumnPtr & start_pos,
        PaddedPODArray<UInt64> & res,
        [[maybe_unused]] ColumnUInt8 * res_null,
        size_t input_rows_count)
    {
        chassert(input_rows_count == needle_offsets.size());

        /// `res_null` serves as an output parameter for implementing an XYZOrNull variant.
        chassert(!res_null);

        const std::function<void()> check_cancellation = makeCancellationCheck(name);
        if (check_cancellation)
            check_cancellation();
        CancellationBudget budget(check_cancellation);

        /// NOTE You could use haystack indexing. But this is a rare case.
        ColumnString::Offset prev_needle_offset = 0;

        for (size_t i = 0; i < input_rows_count; ++i)
        {
            /// A row whose needle is never found scans the whole haystack without reaching the charge below.
            budget.charge(haystack.size());

            res[i] = 0;
            size_t start = 0;
            if (start_pos)
            {
                start = start_pos->getUInt(i);
                if (start)  /// Positions are 1-based.
                    --start;
            }
            if (start <= haystack.size())
            {
                const char * needle_beg = reinterpret_cast<const char *>(&needle_data[prev_needle_offset]);
                size_t needle_size = needle_offsets[i] - prev_needle_offset;

                if (needle_size > 0 && !haystack.empty())
                {
                    typename Impl::SearcherInSmallHaystack searcher = Impl::createSearcherInSmallHaystack(needle_beg, needle_size);

                    const UInt8 * end = reinterpret_cast<const UInt8 *>(haystack.data() + haystack.size());
                    const UInt8 * beg = reinterpret_cast<const UInt8 *>(Impl::advancePos(haystack.data(), reinterpret_cast<const char *>(end), start));

                    const UInt8 * pos = nullptr;
                    while ((pos = searcher.search(beg, end)) < end)
                    {
                        budget.charge(pos - beg);
                        /// `search` returns only a match that ends before `end`.
                        const UInt8 * match_end = searcher.matchEnd(pos, end);
                        chassert(match_end);
                        ++res[i];
                        beg = match_end;
                    }
                }
            }

            prev_needle_offset = needle_offsets[i];
        }
    }

    template <typename... Args>
    static void vectorFixedConstant(Args &&...)
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Function '{}' doesn't support FixedString haystack argument", name);
    }

    template <typename... Args>
    static void vectorFixedVector(Args &&...)
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Function '{}' doesn't support FixedString haystack argument", name);
    }
};

}
