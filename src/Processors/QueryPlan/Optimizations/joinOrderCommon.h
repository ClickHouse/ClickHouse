#pragma once

#include <Processors/QueryPlan/Optimizations/joinOrder.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/IDataType.h>

#include <algorithm>
#include <array>
#include <bit>
#include <cmath>
#include <limits>

namespace DB
{

using PlanMemo = UnorderedMapWithMemoryTracking<BitSet, DPJoinEntryPtr>;

/// Result of estimating how much a set of join predicates reduces the cross product.
/// `reliable` tells whether `value` is backed by real column statistics; `has_equi` tells whether
/// an equality predicate connects the two sides at all. Both are needed because a missing NDV must
/// not be treated the same as a missing equi condition: the former still means a key lookup,
/// the latter means a cross product.
struct SelectivityEstimate
{
    double value = 1.0;
    /// Like `value`, but a key column without NDV statistics uses the row count of its relation
    /// (an upper bound of its NDV) instead. Reported by `EXPLAIN` as `estimated (NDV)` and used for the
    /// match fraction of semi/anti joins; the inner join cost model does not use it, because it says
    /// nothing about which side is the key.
    double reported_value = 1.0;
    bool reliable = false;
    bool has_equi = false;
};

struct ColumnDistinctValues
{
    /// Number of distinct values from real statistics, or nullopt when there are none.
    std::optional<UInt64> ndv;
    /// `ndv` if known, otherwise the row count of the column's relation; 0 when neither is known.
    UInt64 upper_bound = 0;
    /// The column is a unique key of its relation: it has as many distinct values as the relation has rows.
    /// A distinct count that a filter on the relation has cut to the row count does not tell this,
    /// and neither does a distinct count measured before the relation lost rows.
    bool is_unique_key = false;

    /// The range that encloses the values of the column, when the statistics have it for a discrete type.
    /// Ranges of different units do not compare: values of an integer, days of a `Date`.
    enum class RangeUnit : UInt8
    {
        None,
        Integer,
        Days,
    };
    RangeUnit range_unit = RangeUnit::None;
    double range_min = 0;
    double range_max = 0;
};

/// About three standard errors of `uniq_v2` statistics (`uniqCombined64` with 2^12 cells, 1.6% each).
constexpr double DISTINCT_COUNT_SKETCH_ERROR = 0.05;

/// A measured key count within the sketch error of the row count, or above it, is the row count: the key is unique.
inline UInt64 joinKeyDistinctValues(const ColumnStats & stats, std::optional<UInt64> rows)
{
    if (stats.ndv_provenance.origin == ColumnStatsOrigin::MeasuredStatistics && rows && *rows > 0
        && static_cast<double>(stats.num_distinct_values) >= (1.0 - DISTINCT_COUNT_SKETCH_ERROR) * static_cast<double>(*rows))
        return *rows;
    return stats.num_distinct_values;
}

/// Number of distinct values of a join-key column.
inline ColumnDistinctValues getColumnStats(
    const QueryGraph & query_graph,
    const PlanMemo & dp_table,
    const BitSet & rels,
    const String & column_name)
{
    const auto & relation_stats = query_graph.relation_stats;
    auto rel_id = rels.getSingleBit();
    if (!rel_id.has_value())
    {
        /// Look up NDV from the dp_table entry's column_stats (propagated through joins).
        if (auto it = dp_table.find(rels); it != dp_table.end())
        {
            auto col_it = it->second->column_stats.find(column_name);
            if (col_it != it->second->column_stats.end())
            {
                const UInt64 ndv = joinKeyDistinctValues(col_it->second, it->second->estimated_rows);
                return {ndv, ndv};
            }
            return {{}, it->second->estimated_rows.value_or(0)};
        }
        return {};
    }

    const auto & relation_stat = relation_stats.at(rel_id.value());
    if (auto it = relation_stat.column_stats.find(column_name); it != relation_stat.column_stats.end())
    {
        const UInt64 ndv = joinKeyDistinctValues(it->second, relation_stat.estimated_rows);
        const bool is_unique_key = relation_stat.estimated_rows && ndv >= *relation_stat.estimated_rows
            && !it->second.ndv_provenance.has(EstimatedRowCountClamp) && !it->second.ndv_provenance.has(RowSubset);
        return {ndv, ndv, is_unique_key};
    }
    return {{}, relation_stat.estimated_rows.value_or(0)};
}

/// A numeric statistics value as a double.
inline std::optional<double> statisticsNumber(const Field & value)
{
    switch (value.getType())
    {
        case Field::Types::UInt64: return static_cast<double>(value.safeGet<UInt64>());
        case Field::Types::Int64: return static_cast<double>(value.safeGet<Int64>());
        default: return std::nullopt;
    }
}

/// `getColumnStats` of a key column, with its value range.
inline ColumnDistinctValues getKeyColumnStats(const QueryGraph & query_graph, const PlanMemo & dp_table, const JoinActionRef & column)
{
    auto values = getColumnStats(query_graph, dp_table, column.getSourceRelations(), column.getColumnName());
    auto relation = column.getSourceRelations().getSingleBit();
    if (!relation)
        return values;

    const auto & column_stats = query_graph.relation_stats.at(*relation).column_stats;
    auto it = column_stats.find(column.getColumnName());
    if (it == column_stats.end())
        return values;

    const auto type = removeLowCardinalityAndNullable(column.getType());
    const auto unit = isInteger(type) ? ColumnDistinctValues::RangeUnit::Integer
        : (isDateOrDate32(type) ? ColumnDistinctValues::RangeUnit::Days : ColumnDistinctValues::RangeUnit::None);
    if (unit == ColumnDistinctValues::RangeUnit::None)
        return values;

    if (auto range = it->second.valueRange(ValueRangeGuarantee::Superset))
    {
        auto min = statisticsNumber(range->min);
        auto max = statisticsNumber(range->max);
        if (min && max && *min <= *max)
        {
            values.range_unit = unit;
            values.range_min = *min;
            values.range_max = *max;
        }
    }
    return values;
}

/// The two arguments of a condition that is an equality: their relations and their distinct values in these relations.
struct EquiConditionKeys
{
    bool is_equality = false;
    BitSet lhs_relations;
    BitSet rhs_relations;
    ColumnDistinctValues lhs;
    ColumnDistinctValues rhs;
};

using SelectivityCache = UnorderedMapWithMemoryTracking<JoinActionRef, EquiConditionKeys>;

inline EquiConditionKeys getEquiConditionKeys(const QueryGraph & query_graph, const PlanMemo & dp_table, const JoinActionRef & edge)
{
    auto [op, lhs, rhs] = edge.asBinaryPredicate();
    if (op != JoinConditionOperator::Equals && op != JoinConditionOperator::NullSafeEquals)
        return {};
    return {
        .is_equality = true,
        .lhs_relations = lhs.getSourceRelations(),
        .rhs_relations = rhs.getSourceRelations(),
        .lhs = getKeyColumnStats(query_graph, dp_table, lhs),
        .rhs = getKeyColumnStats(query_graph, dp_table, rhs)};
}

/// Accounts for an equality between key columns with the largest NDV `max_ndv` (0 if unknown)
/// and the largest NDV upper bound `max_ndv_upper_bound` (0 if unknown), see `ColumnDistinctValues`.
inline void applyEquiKeyDistinctValues(SelectivityEstimate & estimate, UInt64 max_ndv, UInt64 max_ndv_upper_bound)
{
    estimate.has_equi = true;
    if (max_ndv > 0)
    {
        estimate.value = std::min(estimate.value, 1.0 / static_cast<double>(max_ndv));
        estimate.reliable = true;
    }
    if (max_ndv_upper_bound > 0)
        estimate.reported_value = std::min(estimate.reported_value, 1.0 / static_cast<double>(max_ndv_upper_bound));
}

/// The range that encloses the values of the key columns of one input of a join.
struct JoinKeyRange
{
    ColumnDistinctValues::RangeUnit unit = ColumnDistinctValues::RangeUnit::None;
    double min = 0;
    double max = 0;
    bool mixed_units = false;

    void add(const ColumnDistinctValues & values)
    {
        using RangeUnit = ColumnDistinctValues::RangeUnit;
        if (values.range_unit == RangeUnit::None || mixed_units)
            return;
        if (unit == RangeUnit::None)
        {
            unit = values.range_unit;
            min = values.range_min;
            max = values.range_max;
        }
        else if (unit == values.range_unit)
        {
            min = std::max(min, values.range_min);
            max = std::min(max, values.range_max);
        }
        else
        {
            unit = RangeUnit::None;
            mixed_units = true;
        }
    }
};

/// The distinct values of a key column in an input of a join that has `input_rows` rows.
/// A unique key of a relation has one value per row, so an input that a join has reduced has at most `input_rows` of them.
/// The rows of the other input are spread over the keys of the relation in their value range, `other`. So the limit is
/// not below the number of these keys: the reduced input keeps as many of them as it has rows, but not only them.
inline ColumnDistinctValues distinctValuesInJoinInput(
    ColumnDistinctValues values, std::optional<UInt64> input_rows, const JoinKeyRange & other)
{
    using RangeUnit = ColumnDistinctValues::RangeUnit;
    if (!values.is_unique_key || !values.ndv || !input_rows || values.range_unit == RangeUnit::None || other.unit != values.range_unit)
        return values;

    const double width = values.range_max - values.range_min + 1;
    const double overlap = std::min(values.range_max, other.max) - std::max(values.range_min, other.min) + 1;
    /// The ranges have no common value, so no row has a match: the limit would only raise the estimate.
    if (overlap <= 0)
        return values;
    const double keys_in_range = std::ceil(static_cast<double>(*values.ndv) * std::clamp(overlap / width, 0.0, 1.0));

    const UInt64 limit = std::max({*input_rows, static_cast<UInt64>(keys_in_range), UInt64(1)});
    values.ndv = std::min(*values.ndv, limit);
    values.upper_bound = std::min(values.upper_bound, limit);
    return values;
}

/// Accounts for the equality of the key columns of the two inputs of a join: the columns of one equality, or of one
/// equivalence class. `for_each_column(f)` calls `f(side, values)` for each column of the left (0) and of the right (1) input.
/// `input_rows` are the row counts of the inputs, see `distinctValuesInJoinInput`, or nullopt to take the distinct counts
/// as they are in the relations.
template <typename ForEachColumn>
void applyEquiKeyColumns(
    SelectivityEstimate & estimate, const std::array<std::optional<UInt64>, 2> & input_rows, ForEachColumn && for_each_column)
{
    struct Side
    {
        bool has_columns = false;
        UInt64 ndv = 0;
        UInt64 upper_bound = 0;
        JoinKeyRange range;
    };
    std::array<Side, 2> sides;
    bool has_reduced_unique_key = false;
    for_each_column([&](size_t side, const ColumnDistinctValues & values)
    {
        sides[side].has_columns = true;
        sides[side].ndv = std::max(sides[side].ndv, values.ndv.value_or(0));
        sides[side].upper_bound = std::max(sides[side].upper_bound, values.upper_bound);
        sides[side].range.add(values);
        if (values.is_unique_key && input_rows[side] && *input_rows[side] < values.upper_bound)
            has_reduced_unique_key = true;
    });
    if (!sides[0].has_columns || !sides[1].has_columns)
        return;

    UInt64 max_ndv = std::max(sides[0].ndv, sides[1].ndv);
    UInt64 max_ndv_upper_bound = std::max(sides[0].upper_bound, sides[1].upper_bound);

    /// A second pass, because the limit of a column needs the range of all columns of the other input.
    if (has_reduced_unique_key)
    {
        max_ndv = 0;
        max_ndv_upper_bound = 0;
        for_each_column([&](size_t side, const ColumnDistinctValues & values)
        {
            const auto in_input = distinctValuesInJoinInput(values, input_rows[side], sides[1 - side].range);
            max_ndv = std::max(max_ndv, in_input.ndv.value_or(0));
            max_ndv_upper_bound = std::max(max_ndv_upper_bound, in_input.upper_bound);
        });
    }
    applyEquiKeyDistinctValues(estimate, max_ndv, max_ndv_upper_bound);
}

/// Expected number of rows an inner join of `lhs_rows` x `rhs_rows` keeps under `selectivity`.
/// An equi join without reliable NDV is assumed to be FK->PK (the smaller side is a unique key),
/// so it keeps the larger side. Without any equi condition (cross or range-only join) the result
/// is the full product.
inline double estimateJoinedRows(const SelectivityEstimate & selectivity, UInt64 lhs_rows, UInt64 rhs_rows)
{
    double lhs = static_cast<double>(lhs_rows);
    double rhs = static_cast<double>(rhs_rows);
    if (selectivity.reliable)
        return selectivity.value * lhs * rhs;
    if (selectivity.has_equi)
        return std::max(lhs, rhs);
    return lhs * rhs;
}

/// Single source of truth for join cardinality estimation. For outer joins the result is
/// floored by the number of rows from the preserved side(s), since those are always emitted
/// (NULL-padded when there is no match): LEFT keeps all left rows, RIGHT all right rows, FULL both.
///
/// Semi/anti joins are filters on their preserved side (LEFT preserves the left input, RIGHT the
/// right), so they never expand and must NOT be floored at the preserved side's row count. A
/// semijoin keeps the fraction of preserved rows that have >= 1 match; an antijoin keeps the rest.
/// Estimating them like outer joins (row count >= preserved side) is what makes the optimizer
/// refuse to push a selective semi/anti join down.
inline std::optional<UInt64> estimateJoinCardinality(
    std::optional<UInt64> left_rows,
    std::optional<UInt64> right_rows,
    const SelectivityEstimate & selectivity,
    JoinKind join_kind,
    JoinStrictness strictness = JoinStrictness::All)
{
    /// With one side unknown the result is unknown too: even for an inner equi join we cannot tell
    /// whether the known side is the key, and for an outer join the preserved side may be the unknown one.
    if (!left_rows || !right_rows)
        return {};

    double lhs = static_cast<double>(*left_rows);
    double rhs = static_cast<double>(*right_rows);

    if (strictness == JoinStrictness::Semi || strictness == JoinStrictness::Anti)
    {
        /// Preserved side is the left input for LEFT (and Inner/Cross, defensively), the right
        /// input for RIGHT; the other side is only probed for existence.
        const bool preserve_left = !isRight(join_kind);
        const double preserved = preserve_left ? lhs : rhs;
        const double other = preserve_left ? rhs : lhs;
        /// Expected fraction of preserved rows with at least one match. The selectivity is ~1/ndv,
        /// so `ndv_selectivity * other` approximates matches per preserved row; cap at 1. Without
        /// reliable statistics use the row-count upper bound of NDV (`reported_value`), which treats
        /// the join as FK->PK: e.g. a semi join of 1000 rows against 10 keys keeps ~10 rows.
        const double ndv_selectivity = selectivity.reliable ? selectivity.value : selectivity.reported_value;
        const double match_fraction = std::min(1.0, ndv_selectivity * other);
        const double kept = (strictness == JoinStrictness::Semi)
            ? preserved * match_fraction
            : preserved * (1.0 - match_fraction);
        const double semi_rows = std::max(kept, 1.0);
        if (semi_rows >= static_cast<double>(std::numeric_limits<UInt64>::max()))
            return std::numeric_limits<UInt64>::max();
        return static_cast<UInt64>(semi_rows);
    }

    double joined_rows = std::max(estimateJoinedRows(selectivity, *left_rows, *right_rows), 1.0);

    if (join_kind == JoinKind::Left)
        joined_rows = std::max(joined_rows, lhs);
    if (join_kind == JoinKind::Right)
        joined_rows = std::max(joined_rows, rhs);
    if (join_kind == JoinKind::Full)
        joined_rows = std::max(joined_rows, lhs + rhs);

    /// Use >= to avoid undefined behavior when joined_rows is very close to max UInt64
    /// Due to floating point precision, a value slightly less than max when compared
    /// as double could still overflow when cast to UInt64
    if (joined_rows >= static_cast<double>(std::numeric_limits<UInt64>::max()))
        return std::numeric_limits<UInt64>::max();
    if (joined_rows < 1)
        return 1;
    return static_cast<UInt64>(joined_rows);
}

inline std::optional<UInt64> estimateJoinCardinality(
    const DPJoinEntryPtr & left,
    const DPJoinEntryPtr & right,
    const SelectivityEstimate & selectivity,
    JoinKind join_kind = JoinKind::Inner)
{
    return estimateJoinCardinality(left->estimated_rows, right->estimated_rows, selectivity, join_kind);
}

/// A join with an input without a row count adds no cost: it is the only join of its graph (see `buildQueryGraph`),
/// so its plan is not compared with another one.
inline double computeJoinCost(const DPJoinEntryPtr & left, const DPJoinEntryPtr & right, const SelectivityEstimate & selectivity)
{
    double cost = left->cost + right->cost;
    if (left->estimated_rows && right->estimated_rows)
        cost += estimateJoinedRows(selectivity, *left->estimated_rows, *right->estimated_rows);
    return cost;
}

/// Per-row costs relative to a hash table probe, fitted on `parallel_hash` and `full_sorting_merge` timings of `MergeTree`
/// tables (release build with jemalloc, 32 threads, x86 and aarch64). One unit is about 0.75 ns.
constexpr double HASH_BUILD_ROW_COST = 6.8;
constexpr double HASH_PROBE_ROW_COST = 1.0;
/// A merge sharded by primary key ranges runs a merge per thread; an unsharded one is a single stream.
constexpr double MERGE_SHARDED_ROW_COST = 1.4;
constexpr double MERGE_UNSHARDED_ROW_COST = 25.0;
/// Paid once per merge join. Fitted at 3.9M on aarch64 (none on x86), with a margin.
constexpr double MERGE_JOIN_FIXED_COST = 15'000'000;
/// A sharded merge reads the shards of the probe side its build side overlaps, plus this share at their edges.
constexpr double MERGE_PROBE_READ_MARGIN = 0.06;
/// A full sort costs `SORT_ROW_COST * log2(rows)` per row, with the logarithm rounded up to an integer.
constexpr double SORT_ROW_COST = 0.8;

/// An input of a sort-merge join: the cost of its plan, its rows, and whether it is sorted by the merge key.
struct MergeJoinInput
{
    double cost = 0;
    UInt64 rows = 0;
    bool sorted = false;
    /// Sorted, and a sharded merge can split it by key ranges: a table read in order by its primary key, of a type the
    /// split supports, or the result of a sharded merge on the key.
    bool shardable = false;
    /// For a sorted input of a join on several keys that is sorted by the merge key only: the number of groups of equal
    /// merge keys the other keys are sorted within. 0 when it is sorted by all of them.
    double sort_groups = 0;
};

/// The work of a hash join: building the table from the smaller input, and probing it with the `probe_fraction` of the
/// larger one that its runtime filter lets it read. DPsub adds it to the cost of a hash join when merge joins compete.
inline double computeHashJoinWork(UInt64 left_rows, UInt64 right_rows, double probe_fraction)
{
    const auto build = static_cast<double>(std::min(left_rows, right_rows));
    const auto probe = static_cast<double>(std::max(left_rows, right_rows));
    return HASH_BUILD_ROW_COST * build + HASH_PROBE_ROW_COST * probe_fraction * probe;
}

/// Costs closer than this, relative to the smaller one, are a tie: the same terms summed in another order differ in the last bits.
constexpr double PLAN_COST_TIE_TOLERANCE = 1e-9;

/// Whether a plan of `cost` beats a stored plan of `stored_cost`. A tie goes to the plan with the smaller `rows_cost`, the
/// cost without the work of the joins, so that the work changes a plan only where it tells the plans apart.
inline bool isCheaperPlan(double cost, double rows_cost, double stored_cost, double stored_rows_cost)
{
    if (std::abs(cost - stored_cost) > PLAN_COST_TIE_TOLERANCE * std::min(cost, stored_cost))
        return cost < stored_cost;
    return rows_cost < stored_rows_cost;
}

/// A sort-merge join charges its own work, on the scale of a hash join with `computeHashJoinWork`, so plans of different
/// join trees compare, whichever methods they use. A sharded merge reads `probe_fraction` of the larger input, plus a margin.
inline double computeMergeJoinCost(
    const MergeJoinInput & left, const MergeJoinInput & right, const SelectivityEstimate & selectivity, bool sharded, double probe_fraction)
{
    const double row_cost = sharded ? MERGE_SHARDED_ROW_COST : MERGE_UNSHARDED_ROW_COST;
    const double probe_read = sharded ? std::min(1.0, probe_fraction + MERGE_PROBE_READ_MARGIN) : 1.0;
    const bool left_probes = left.rows >= right.rows;
    auto input_cost = [&](const MergeJoinInput & input, double read)
    {
        const auto rows = static_cast<double>(input.rows);
        double sort = 0;
        if (!input.sorted)
            sort = SORT_ROW_COST * rows * static_cast<double>(std::bit_width(input.rows));
        else if (input.sort_groups > 0)
            sort = SORT_ROW_COST * rows * static_cast<double>(std::bit_width(static_cast<UInt64>(rows / std::max(input.sort_groups, 1.0))));
        return sort + row_cost * read * rows;
    };
    const double merge_join = MERGE_JOIN_FIXED_COST + input_cost(left, left_probes ? probe_read : 1.0)
        + input_cost(right, left_probes ? 1.0 : probe_read);
    return left.cost + right.cost + estimateJoinedRows(selectivity, left.rows, right.rows) + merge_join;
}

}
