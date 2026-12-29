#pragma once

#include <iterator>
#include <type_traits>
#include <utility>

#include <base/Decimal.h>
#include <base/defines.h>

#include <Common/DequeWithMemoryTracking.h>

#include <boost/noncopyable.hpp>


namespace DB
{

/// Maintains the running combine ("sum") of per-bucket `SummaryType` values over a sliding window. Each value is
/// added with the largest timestamp it covers and dropped once that timestamp leaves the window; values must be
/// added in non-decreasing timestamp order. `getCurrentSum` returns the combine of the in-window values.
///
/// `SummaryType` is a monoid: a default-constructed value is the identity,
/// and `SummaryType::merge(const SummaryType &)` combines two of them (associative).
///
/// How values are removed depends on `SummaryType`.
///
/// 1. `SummaryType` is invertible: it has `unmerge(const SummaryType & leaving, const SummaryType * new_first)`.
///    A single running sum is kept: `add` merges into it, and `removeBefore` unmerges the values leaving the window.
///    An `unmerge` may return `bool`: false means that it could not subtract `leaving` exactly, and then the sum
///    is recomputed from the values which are left in the window.
///    The values are merged in time order, so `merge` can depend on the order.
///
/// 2. `SummaryType` is not invertible: a value cannot be subtracted.
///    Which of two neighbouring parts of the window is merged into the other one is not specified,
///    so `merge` should be commutative, at least up to rounding.
///    There are two strategies. The strategy is chosen by the number of values the window really holds,
///    so it can change from one grid point to another.
///
///    a) Recompute, while the window holds at most `SummaryType::MAX_SUMMARIES_TO_RECOMPUTE` values.
///       `getCurrentSum` adds up all the values of the window again, which is the fastest way for a few values.
///       A single value is returned as it is.
///       The constant is the size up to which recompute is not slower than two stacks. It was measured for every
///       summary with queries over a dense series with each strategy forced.
///
///    b) Two stacks, once the window holds more.
///       - The older ("front") entries hold suffix sums: each one is the sum of its own value and of all the newer
///         front entries. So removing a value is just a pop.
///       - The newer ("back") entries hold the values as they were added, and `back_sum` is their sum.
///       - When the front part is empty and a value has to be removed, the back entries become the front part
///         in place (a flip).
///       The sum of the window is the first front entry merged with `back_sum`.
///       For example, with four values in the window (`front | back`, letters side by side are a sum):
///           | a b c d        back_sum = abcd
///           bcd cd d | e     back_sum = e       `a` is removed with a flip of `b c d`, `e` is added
///           cd d | e f       back_sum = ef      `b` is removed by a pop, `f` is added
///           d | e f g        back_sum = efg     `c` is removed by a pop, `g` is added
///           | e f g h        back_sum = efgh    `d` is removed by a pop, `h` is added
///       A value takes part in at most two merges, and `getCurrentSum` does at most one more,
///       whatever the size of the window is.
///       The window goes back to recompute when a back entry is removed while the front part is empty and fewer than
///       `SummaryType::MAX_SUMMARIES_TO_RECOMPUTE` values are left. With exactly that many left it stays in two stacks,
///       so a window of a steady size does not switch at every grid point.
template <typename SummaryType>
class AggregateFunctionTimeseriesSlidingSum : private boost::noncopyable
{
public:
    /// The timestamps with the scale of the grid (see `AggregateFunctionTimeseriesBase`).
    using GridScaleTimestampType = DateTime64;

    /// `SummaryType` is invertible when it can subtract a previously merged value.
    static constexpr bool is_invertible = requires (SummaryType summary, const SummaryType & value)
        { summary.unmerge(value, &value); };

    /// Inlined, so that the value goes from the registers of the caller right into the window.
    ALWAYS_INLINE void add(SummaryType && value, GridScaleTimestampType timestamp)
    {
        if constexpr (is_invertible)
        {
            calculated_sum.merge(value);
            window.emplace_back(timestamp, std::move(value));
        }
        else if (!use_two_stacks)
        {
            current_sum = nullptr;
            window.emplace_back(timestamp, std::move(value));
            if (window.size() > SummaryType::MAX_SUMMARIES_TO_RECOMPUTE)
                switchToTwoStacks();
        }
        else
        {
            current_sum = nullptr;

            /// The value is merged before it is moved to the window, while it is still in the registers of the caller.
            const bool is_first_back_entry = (front_count == window.size());
            if (is_first_back_entry)
                back_sum = value;
            else
                back_sum.merge(value);
            window.emplace_back(timestamp, std::move(value));
        }
    }

    void removeBefore(GridScaleTimestampType cut_off)
    {
        if constexpr (is_invertible)
        {
            bool exact = true;
            while (!window.empty() && window.front().last_timestamp <= cut_off)
            {
                const SummaryType leaving = std::move(window.front().summary);
                window.pop_front();
                if (exact)
                    exact = unmergeFromCalculatedSum(leaving, window.empty() ? nullptr : &window.front().summary);
            }
            if (!exact)
                recomputeCalculatedSum();
        }
        else if (!use_two_stacks)
        {
            while (!window.empty() && window.front().last_timestamp <= cut_off)
            {
                window.pop_front();
                current_sum = nullptr;
            }
        }
        else
        {
            while (front_count != 0 && window.front().last_timestamp <= cut_off)
            {
                window.pop_front();
                --front_count;
                current_sum = nullptr;
            }

            /// The entries are in time order, so a back entry can leave the window only after all the front ones.
            if (front_count != 0 || window.empty() || window.front().last_timestamp > cut_off)
                return;

            /// The back entries which leave the window are dropped before the rest is merged,
            /// so a window that is replaced as a whole costs no merges.
            do
                window.pop_front();
            while (!window.empty() && window.front().last_timestamp <= cut_off);
            current_sum = nullptr;

            /// The entries which are left hold their own values, which is what recompute needs. As many of them as
            /// the limit of recompute is not enough to go back: a window which holds one value more than the limit
            /// at every grid point would go back here and switch to two stacks again in `add`.
            if (window.size() < SummaryType::MAX_SUMMARIES_TO_RECOMPUTE)
            {
                use_two_stacks = false;
                return;
            }

            /// Flip: the back entries which are left become the front part. From the newest to the oldest, each entry
            /// gets the sum of itself and of all the newer entries, so the values `b c d` become `bcd cd d`.
            /// Then the first entry is the sum of the whole front part, and it stays so while the entries are popped.
            if (!window.empty())
            {
                auto newer = window.rbegin();
                for (auto older = std::next(newer); older != window.rend(); ++older, ++newer)
                    older->summary.merge(newer->summary);
            }

            front_count = window.size();
            back_sum = SummaryType{};
        }
    }

    /// The reference is valid until the next `add` or `removeBefore`.
    /// Inlined: while the window does not change, it is only a check of `current_sum`.
    ALWAYS_INLINE const SummaryType & getCurrentSum() const
    {
        if constexpr (is_invertible)
        {
            return calculated_sum;
        }
        else
        {
            if (!current_sum)
                calculateSum();
            return *current_sum;
        }
    }

private:
    /// Returns false if `SummaryType::unmerge` could not subtract `leaving` exactly (a `void` `unmerge` always can).
    bool unmergeFromCalculatedSum(const SummaryType & leaving, const SummaryType * new_first)
    {
        if constexpr (std::is_same_v<decltype(calculated_sum.unmerge(leaving, new_first)), bool>)
            return calculated_sum.unmerge(leaving, new_first);
        else
        {
            calculated_sum.unmerge(leaving, new_first);
            return true;
        }
    }

    void recomputeCalculatedSum() const
    {
        calculated_sum = SummaryType{};
        for (const auto & entry : window)
            calculated_sum.merge(entry.summary);
    }

    /// Finds the sum of the window after it changed, and remembers it in `current_sum`.
    void calculateSum() const
    {
        if (!use_two_stacks)
        {
            if (window.size() == 1)
            {
                current_sum = &window.front().summary;
            }
            else
            {
                recomputeCalculatedSum();
                current_sum = &calculated_sum;
            }
        }
        else
        {
            if (front_count == 0)
            {
                /// Only back entries, or an empty window: `back_sum` is empty then.
                current_sum = &back_sum;
            }
            else if (front_count == window.size())
            {
                /// Only front entries.
                current_sum = &window.front().summary;
            }
            else
            {
                /// The first part is merged into an empty sum and not copied: a whole-struct copy of a summary
                /// that was just written field by field is slower.
                calculated_sum = SummaryType{};
                calculated_sum.merge(window.front().summary);
                calculated_sum.merge(back_sum);
                current_sum = &calculated_sum;
            }
        }
    }

    /// Called when the window grows over the limit of recompute.
    ALWAYS_INLINE void switchToTwoStacks()
    {
        /// All the entries hold their own values, so they are the back part of the two stacks,
        /// and the sum of the back part is the sum of the window, which recompute gives.
        back_sum = getCurrentSum();
        use_two_stacks = true;
    }

    struct Entry
    {
        Entry(GridScaleTimestampType last_timestamp_, SummaryType && summary_)
            : last_timestamp(last_timestamp_)
            , summary(std::move(summary_))
        {
        }

        /// The largest timestamp the value covers.
        GridScaleTimestampType last_timestamp;

        /// The value itself, or a suffix sum in a front entry of the two stacks.
        SummaryType summary;
    };

    /// The in-window values in time order.
    DequeWithMemoryTracking<Entry> window;

    /// Invertible: the sum of the window, which `add` and `removeBefore` keep up to date.
    /// Non-invertible: where `calculateSum` puts the sum of the window when no stored summary is equal to it.
    mutable SummaryType calculated_sum;

    /// The fields below are only for a non-invertible `SummaryType`.

    /// The sum of the window, or null until `calculateSum` finds it after the window changed.
    /// It is `calculated_sum`, `back_sum` or the summary of an entry of `window`.
    /// Because of this pointer the class is not copyable.
    mutable const SummaryType * current_sum = nullptr;

    /// Whether the window is kept in two stacks.
    bool use_two_stacks = false;

    /// The number of the front entries, which are the first ones in `window`.
    size_t front_count = 0;

    /// The sum of the back entries.
    SummaryType back_sum;
};

}
