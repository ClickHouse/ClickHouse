#pragma once

#include <memory>

#include <Common/VectorWithMemoryTracking.h>

namespace DB
{
using AggregateDataPtr = char *;
using AggregateDataPtrs = VectorWithMemoryTracking<AggregateDataPtr>;
using ConstAggregateDataPtr = const char *;

class IAggregateFunction;
using AggregateFunctionPtr = std::shared_ptr<const IAggregateFunction>;

/// How the finalized value of a state produced by `merge` relates to the finalized values of the
/// states being merged. Lets the top-K threshold merge (Fagin's Threshold Algorithm, see
/// `Aggregator::Params::ThresholdTopKParams`) bound the merged value of a group from its
/// per-thread partial values without merging them. See `IAggregateFunction::getMergedValueBound`.
enum class MergedValueBound : unsigned char
{
    /// No usable relation (the safe default).
    Unknown,
    /// merged <= sum(values), and every value is non-negative. The bound is one-sided on
    /// purpose: it is the only half the threshold merge consumes (it serves the descending
    /// order alone), and it is the only half a modular `UInt64` accumulator can promise -
    /// `count` and the unsigned-integer `sum` merge by wrapping addition, so two partials of
    /// `2^63` merge to `0`, which is below both of them. The upper half survives the
    /// wraparound: the modular sum never exceeds the saturating sum of the partials. Also
    /// declared by `uniqExact` (the size of a union of sets), which cannot wrap in practice.
    /// Do not add a lower-bound consumer without first splitting off a stronger variant that
    /// the wrapping accumulators do not advertise.
    Subadditive,
    /// merged == max(values).
    Maximum,
    /// merged == min(values).
    Minimum,
};

/// Which rows of a group the result of an aggregate function depends on, so that a caller may add fewer rows
/// than the group has without changing the result. The adaptive aggregator stages one record for the misses
/// of a key when every aggregate allows it (see `AdaptiveRowSelection`). See
/// `IAggregateFunction::getRowSelection`.
struct AggregateFunctionRowSelection
{
    enum class Kind : unsigned char
    {
        /// Every row (the safe default).
        AllRows,
        /// Only the number of rows, as for `count`.
        RowCount,
        /// Any one row of the group, as for `any`, whose result does not say which.
        AnyRow,
        /// The row with the largest value of argument `ordering_argument`, or the smallest unless `largest`,
        /// and of several rows with that value the first, as for `argMax`, `argMin`, `max` and `min`.
        BestRow,
        /// The distinct rows: a row whose arguments have the bytes of a row that the group already has leaves
        /// the result unchanged, as for `uniq`, `groupUniqArray` and `groupBitOr`.
        DistinctRows,
    };

    Kind kind = Kind::AllRows;
    size_t ordering_argument = 0;
    bool largest = false;
    /// Whether adding a row costs about one comparison of its arguments, as for `max` of a number.
    bool updates_by_comparison = false;

    /// Whether a row whose arguments have the bytes of a row that the group already has leaves the result
    /// unchanged, so that a caller may skip it. Of such rows a skip keeps the first, which `any` returns and
    /// the best row prefers on a tie.
    [[nodiscard]] bool ignoresRepeatedRows() const
    {
        return kind == Kind::AnyRow || kind == Kind::BestRow || kind == Kind::DistinctRows;
    }

    /// The selection of a combinator that hands a row to `nested`'s function or skips it by the row's own
    /// arguments, as `-If` and `-Null` do. A repeated row passes as the row it repeats did, so the combinator
    /// ignores repeated rows when the nested function does. It selects no best row, because it changes which
    /// rows compete.
    [[nodiscard]] static AggregateFunctionRowSelection ofRowFilter(const AggregateFunctionRowSelection & nested)
    {
        if (nested.ignoresRepeatedRows())
            return {.kind = Kind::DistinctRows, .updates_by_comparison = nested.updates_by_comparison};
        return {};
    }
};
}
