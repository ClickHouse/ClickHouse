#pragma once

#include <algorithm>
#include <functional>
#include <memory>
#include <optional>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <unordered_map>

#include <Core/Joins.h>
#include <Core/Names.h>
#include <Processors/QueryPlan/RelationEstimateInfo.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <base/types.h>

namespace DB
{

class ActionsDAG;

/// The effective numbers of distinct values of the columns of a read, estimated from the metadata of its data: see
/// the setting `estimate_distinct_values_from_metadata`. Such a number tells how often two rows hold equal values:
/// it is the number of equally frequent values that would make them equal as often. It does not tell how many
/// values there are: a column with one value in most of its rows has about one, whatever the number of its other
/// values. So it is kept apart from the distinct counts of the column statistics, which size the output of an
/// aggregation or of a `DISTINCT`, and only the selectivity of an equi-join reads it, see `KeyDistinctValues`.
///
/// It describes exactly the rows and the values that the read returns. A step that may drop, repeat or change rows
/// forgets it (`clear`), an expression passes it on only for the columns that hold the values of its input
/// (`remapDistinctValuesFromMetadata`), and a join takes it only for a relation that is one of its two inputs as a
/// whole.
///
/// The estimate of a column can read from the disk (the beginning of each data file of the column), so it is made
/// on request, for the columns that an equality between join keys asks for, and once for a column. The copies of
/// the statistics share the estimates without a lock: the plan of a query is optimized in one thread.
struct DistinctValuesFromMetadata
{
    /// Estimates the number of a column of the read by its name there; nullopt if the column gets none.
    using Estimator = std::function<std::optional<UInt64>(const String & column_name)>;

    /// The columns of the relation that can have a number: the name of each one, and the name of the column of the
    /// read whose values it holds.
    UnorderedMapWithMemoryTracking<String, String> columns;

    /// Sets the columns of the read `column_names` to be estimated by `estimator`.
    void set(const Names & column_names, Estimator estimator);

    /// The number of the column `column_name` of the relation, nullopt if it has none.
    [[nodiscard]] std::optional<UInt64> get(const String & column_name) const;

    void clear();

private:
    struct Source
    {
        Estimator estimator;
        UnorderedMapWithMemoryTracking<String, std::optional<UInt64>> estimates;
    };

    /// Shared by the copies of the statistics, so that a column is estimated once.
    std::shared_ptr<Source> source;
};

struct RelationStats
{
    std::optional<UInt64> estimated_rows = {};
    std::optional<Float64> avg_row_bytes = {};
    UnorderedMapWithMemoryTracking<String, ColumnStats> column_stats = {};

    /// See `DistinctValuesFromMetadata`: only a read that returns all rows of its parts with their stored values
    /// has them, and `addTransformation` forgets them.
    DistinctValuesFromMetadata distinct_values_from_metadata = {};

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

    /// Records `transformation` on the statistics of every column. The rows or the values are no longer those of
    /// the read, so the numbers of distinct values estimated from metadata are forgotten.
    void addTransformation(ColumnStatsTransformation transformation)
    {
        for (auto & [_, stats] : column_stats)
            stats.addTransformation(transformation);
        distinct_values_from_metadata.clear();
    }
};

/// Whether the distinct count of `stats` is measured: it counts the values of all rows of the column, so the column
/// cannot have many more of them. It comes from statistics (or from a test-only override), rather than from a guess of
/// the estimator in their absence, and since then:
/// - the statistics have covered every row (no `PartialStatisticsCoverage`): the count of the parts that have the
///   statistic tells nothing about the values of the other parts;
/// - no step has changed it in a way that is not modeled (no `Unmodeled`): a join, or the count of another column that
///   is not measured itself, see `updateJoinKeyDistinctCounts`.
/// Rows that were dropped and a function that cannot add values leave it an upper limit. A count lowered to the
/// estimated rows of its relation says that the column is unique there, which is what a column without a measured
/// count is taken for, so it passes as well.
inline bool hasMeasuredDistinctCount(const ColumnStats & stats)
{
    const auto & provenance = stats.ndv_provenance;
    return (provenance.origin == ColumnStatsOrigin::MeasuredStatistics || provenance.origin == ColumnStatsOrigin::SyntheticOverride)
        && provenance.hasOnly(RowSubset | NDVBoundExpression | EstimatedRowCountClamp);
}

/// The largest numbers of distinct values of the key columns of an equality or an equivalence class.
struct KeyDistinctValues
{
    UInt64 max_ndv = 0;
    UInt64 max_ndv_upper_bound = 0;
    /// The largest row count of a key whose number of distinct values is not measured (`hasMeasuredDistinctCount`):
    /// it has none, only a guess, or a count that can be far below the actual one.
    UInt64 max_rows_without_measured_ndv = 0;
    bool has_ndv_from_metadata = false;

    /// Adds a key column.
    /// `ndv` is its number of distinct values if it has one: measured, guessed by the estimator, or the effective
    /// number estimated from metadata (`from_metadata`, see `RelationStats::distinct_values_from_metadata`).
    /// `upper_bound` is `ndv` if there is one, otherwise the row count of the relation of the column.
    /// `rows_without_measured_ndv` is that row count for a column whose `ndv` is neither measured nor estimated
    /// from metadata, and 0 for other columns.
    void add(std::optional<UInt64> ndv, UInt64 upper_bound, bool from_metadata, UInt64 rows_without_measured_ndv)
    {
        max_ndv = std::max(max_ndv, ndv.value_or(0));
        max_ndv_upper_bound = std::max(max_ndv_upper_bound, upper_bound);
        max_rows_without_measured_ndv = std::max(max_rows_without_measured_ndv, rows_without_measured_ndv);
        has_ndv_from_metadata |= ndv && from_metadata;
    }

    /// The number of distinct values that the equality is estimated with, 0 if unknown.
    /// A number of distinct values from metadata can be far below the actual one: a foreign key with 10000 values
    /// of which a few make up most of the rows gets about as many as those few. The key it is joined with, unique in
    /// its relation of 10000 rows, would then make the join 100 times larger than its foreign key side, if it has
    /// no number of distinct values, or one that is not measured: the guess of the estimator, which is a fraction of
    /// its rows, or the count of the few parts that have statistics. With the row count of that key as well, the
    /// join of a foreign key with its primary key stays as large as the foreign key side, as when no key has a known
    /// number of distinct values.
    [[nodiscard]] UInt64 getNumberOfDistinctValues() const
    {
        if (has_ndv_from_metadata)
            return std::max(max_ndv, max_rows_without_measured_ndv);
        return max_ndv;
    }

    /// The upper limit of the number of distinct values, 0 if unknown: `max_ndv_upper_bound`, and where a key without
    /// a measured number takes its row count, that row count as well, so that the limit is not below the number.
    [[nodiscard]] UInt64 getUpperBound() const
    {
        if (has_ndv_from_metadata)
            return std::max(max_ndv_upper_bound, max_rows_without_measured_ndv);
        return max_ndv_upper_bound;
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

/// Propagate per-column statistics through `actions`, rekeying the map in place by output name.
/// An output inherits an input's stats when it is that input, an alias of it, or a deterministic
/// single-argument function of it (which cannot increase the distinct count). A function that may
/// change values records `NDVBoundExpression` and loses the value range, see `keepOnlyEnclosingValueRange`.
void remapColumnStats(UnorderedMapWithMemoryTracking<String, ColumnStats> & mapped, const ActionsDAG & actions);

/// Propagate the columns with numbers of distinct values estimated from metadata (`DistinctValuesFromMetadata::columns`)
/// through `actions`, rekeying the map in place by output name. An output keeps the number of an input only when it
/// holds the values of that input in every row: the input itself, an alias of it, or a function known to keep its
/// values. Another function of the input can make more of its rows equal, so its output gets no number.
void remapDistinctValuesFromMetadata(UnorderedMapWithMemoryTracking<String, String> & mapped, const ActionsDAG & actions);

/// The statistics of a direct grouping key of GROUP BY over `input_relation`, which preserves its distinct
/// set and value range. The distinct count is clamped to the input row count. The input NULL fraction is not
/// preserved because all NULL keys collapse into one output group.
ColumnStats makeGroupingKeyStats(const ColumnStats & input, const RelationStats & input_relation);

/// Tighten equi-join key NDVs to their minimum, respecting which side each join kind preserves.
/// Anti joins and full joins leave both inputs unchanged.
/// A key that takes the smaller count of the other key has a count as good as that one: if it is not measured
/// (`hasMeasuredDistinctCount`), the count of the key is not measured anymore, which `Unmodeled` records.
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
