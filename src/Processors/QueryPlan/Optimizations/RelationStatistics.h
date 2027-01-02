#pragma once

#include <optional>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <unordered_map>

#include <Core/Joins.h>
#include <Interpreters/ActionsDAG.h>
#include <Processors/QueryPlan/RelationEstimateInfo.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <base/types.h>

namespace DB
{

struct RelationStats
{
    std::optional<UInt64> estimated_rows = {};
    std::optional<Float64> avg_row_bytes = {};
    UnorderedMapWithMemoryTracking<String, ColumnStats> column_stats = {};

    String table_name;
    bool imprecise_estimate = false;
    /// True only when `estimated_rows` is the exact number of rows produced by this node; read it through `exactRows`.
    /// This is independent of `imprecise_estimate`, which describes the estimator path.
    bool rows_exact = false;

    /// `table_name` is a chain of sub-joins that already shows their estimates, so `EXPLAIN` renders
    /// the chain on its own instead of appending one more estimate to it.
    bool composite = false;

    /// Where `estimated_rows` came from; see `RowEstimateSource`. A hash join reads it to tell an upper bound from a guess.
    /// `NoSource` means the producer of the estimate did not track it; set it wherever it is known.
    RowEstimateSource source = RowEstimateSource::NoSource;

    /// `estimated_rows` rests on a join key assumed unique for lack of NDV, see `joinEstimateAssumesUniqueKey`.
    bool estimate_assumes_unique_key = false;

    /// The number of rows produced by this node, if it is known exactly.
    [[nodiscard]] std::optional<UInt64> exactRows() const { return rows_exact ? estimated_rows : std::nullopt; }

    /// Records `transformation` on the statistics of every column.
    void addTransformation(ColumnStatsTransformation transformation)
    {
        for (auto & [_, stats] : column_stats)
            stats.addTransformation(transformation);
    }
};

namespace QueryPlanOptimizations
{

/// Clears `min_value` and `max_value` of `stats` unless they still enclose the values of the produced rows, i.e.
/// unless `valueRange` gives them for `ValueRangeGuarantee::Superset`. The NULL fraction and the provenance stay, for
/// diagnostics.
///
/// Not every reader of a value range consults its provenance: DPsub's interesting-order costing reads `min_value` and
/// `max_value` directly to estimate how much of a sorted probe side a runtime filter prunes. The estimator used to erase
/// value ranges at four sites: value-changing expressions, limits, sorts with a limit and grouping keys. There it keeps
/// them now only while they are enclosing bounds, so such a reader never sees a range the estimator used to clear
/// unless the range still bounds the produced values. Call it after the site has recorded all of its transformations.
void keepOnlyEnclosingValueRange(ColumnStats & stats);
void keepOnlyEnclosingValueRanges(UnorderedMapWithMemoryTracking<String, ColumnStats> & column_stats);

/// Returns the estimated number of distinct non-`NULL` results by capping the input's distinct count at the size of
/// the output range (the divisor for unsigned `modulo`). Returns `std::nullopt` if the count or bound is unknown.
/// Looks up the input column in `inputs` when `input_stats` is omitted.
std::optional<UInt64> estimateExpressionDistinctValues(
    const ActionsDAG::Node & expression,
    const UnorderedMapWithMemoryTracking<String, ColumnStats> & inputs,
    const ColumnStats * input_stats = nullptr);

/// Propagate per-column statistics through `actions`, rekeying the map in place by output name.
/// An output inherits an input's stats through aliases, deterministic unary functions and unsigned
/// `modulo` by a positive constant. The output range may tighten the distinct count. A function that may
/// change values records `NDVBoundExpression` and loses the value range, see `keepOnlyEnclosingValueRange`.
void remapColumnStats(UnorderedMapWithMemoryTracking<String, ColumnStats> & mapped, const ActionsDAG & actions);

/// The statistics of a direct grouping key of GROUP BY over `input_relation`, which preserves its distinct
/// set and value range. The distinct count is clamped to the input row count. The input NULL fraction is not
/// preserved because all NULL keys collapse into one output group.
ColumnStats makeGroupingKeyStats(const ColumnStats & input, const RelationStats & input_relation);

/// Tighten equi-join key NDVs to their minimum, respecting which side each join kind preserves.
/// Anti joins and full joins leave both inputs unchanged.
void updateJoinKeyDistinctCounts(
    ColumnStats & left_stats,
    ColumnStats & right_stats,
    JoinKind kind,
    JoinStrictness strictness);

/// Converts a row or distinct-value estimate to `UInt64`. Estimates can exceed the `UInt64` range (a cross
/// product of large inputs), so the result saturates at the maximum; NaN and non-positive values give 0.
UInt64 toUInt64Saturating(Float64 estimate);

}

}
