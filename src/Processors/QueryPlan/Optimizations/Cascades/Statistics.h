#pragma once

#include <Storages/Statistics/ConditionSelectivityEstimator.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Processors/QueryPlan/Optimizations/RelationStatistics.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Common/EquivalenceClasses.h>
#include <Core/Block.h>
#include <base/types.h>
#include <limits>
#include <memory>
#include <optional>
#include <unordered_map>

namespace DB
{

class WriteBuffer;
class IDataType;
class IAggregateFunction;
class ActionsDAG;

struct ExpressionStatistics
{
    /// Number of rows estimated using probabilities, histograms, heuristics, etc.
    Float64 estimated_row_count = 0;
    /// Proven minimum number of rows
    Float64 min_row_count = 0;
    /// Proven maximum number of rows. E.g. after a `LIMIT` step
    Float64 max_row_count = Float64(std::numeric_limits<UInt64>::max());

    /// Estimated upper bound on the number of distinct rows. Tighter than `estimated_row_count`
    /// when an operator keeps duplicates but limits the possible values: every `INTERSECT` output
    /// value occurs in every input. A `Distinct` above clamps its estimate by this bound even
    /// when the distinct columns have no NDV statistics.
    Float64 estimated_distinct_bound = Float64(std::numeric_limits<UInt64>::max());

    /// Estimated average number of bytes per row in the output of this expression.
    /// Used to convert row-based costs into byte-based costs for network/memory/IO.
    Float64 estimated_bytes_per_row = 1.0;

    /// Bytes a table-read expression has to scan, as opposed to the bytes it outputs. A filter
    /// that the primary key cannot prune leaves the whole granule selection to scan, so the
    /// scan volume can exceed the output estimate by orders of magnitude. Zero when unknown or
    /// for non-read expressions; only the read cost consults it.
    Float64 physical_read_bytes = 0;

    /// Bytes of the columns that a table-read expression scans only for its filter (`PREWHERE`). These columns
    /// are not in its output, so `physical_read_bytes` does not have them. Zero when unknown or for non-read
    /// expressions; only the read cost consults it, with the weight `filter_column_read_weight`.
    Float64 physical_filter_read_bytes = 0;

    /// Statistics for output columns of the expression
    UnorderedMapWithMemoryTracking<String, ColumnStats> column_statistics;

    /// The effective numbers of distinct values of columns estimated from the metadata of the data, see
    /// `DistinctValuesFromMetadata`. They describe the rows of a read: the statistics of a read have them, an
    /// expression passes them on for the columns that hold the values of its input, and every other step forgets
    /// them (see `StatisticsDerivation::deriveStatistics`). Only the estimate of a join asks for them.
    DistinctValuesFromMetadata distinct_values_from_metadata;

    /// Classes of output columns that hold equal values on every row.
    EquivalenceClasses<String> equivalences;

    void dump(WriteBuffer & out) const;
    [[nodiscard]] String dump() const;
};

class IOptimizerStatistics
{
public:
    virtual ~IOptimizerStatistics() = default;
    [[nodiscard]] virtual std::optional<UInt64> getCardinality(const String & table_name) const = 0;
    [[nodiscard]] virtual std::optional<UInt64> getNumberOfDistinctValues(const String & table_name, const String & column_name) const = 0;
    [[nodiscard]] virtual std::optional<Float64> getAvgRowBytes(const String & table_name) const = 0;
    [[nodiscard]] virtual std::optional<Float64> getAvgColumnBytes(const String & /*table_name*/, const String & /*column_name*/) const { return std::nullopt; }
};

using OptimizerStatisticsPtr = std::unique_ptr<IOptimizerStatistics>;

OptimizerStatisticsPtr createEmptyStatistics();

class ReadFromMergeTree;
class ActionsDAG;

/// Average bytes per value of each column a read produces: real per-column storage sizes when the
/// parts carry them (scaled up to the table-level uncompressed total when compact parts hide part
/// of the data); otherwise type-based estimates scaled to match the measured row width.
UnorderedMapWithMemoryTracking<String, Float64> estimateReadColumnWidths(const ReadFromMergeTree & read_step);

/// Column widths for a read whose row width is hinted: type-based estimates scaled so that the columns
/// that the read emits sum to the hinted row width, ignoring the parts' sizes. The hint is the width of
/// the rows that a read of the table emits, whatever its columns. A column that the read needs only for
/// its filter gets its type-based estimate with the same scale.
UnorderedMapWithMemoryTracking<String, Float64> estimateReadColumnWidthsScaledToRow(const ReadFromMergeTree & read_step, Float64 row_bytes);

OptimizerStatisticsPtr createStatisticsFromHint(const String & statistics_hint_json);

/// Estimate average bytes of one value of the type.
Float64 estimateColumnWidthFromType(const IDataType & type);

/// Estimate average bytes per row from a step's output header using data type information.
Float64 estimateRowWidthFromHeader(const Block & header);

/// Estimate average bytes per row of the header, preferring the columns' known average sizes
/// over the type-based estimate.
Float64 estimateRowWidth(const Block & header, const UnorderedMapWithMemoryTracking<String, ColumnStats> & column_statistics);

/// Estimate average bytes per row that a step emits from input rows of `input_row_width` bytes. The sum of the
/// column sizes is the estimate if the size of each column is known: a size in the column statistics, or a type
/// that gives the size of its values. A value of a variable size with no known size (the result of `concat`, for
/// example) can be as wide as the columns that it is computed from, so the row then keeps at least the width of
/// the input row.
Float64 estimateOutputRowWidth(
    const Block & header, const UnorderedMapWithMemoryTracking<String, ColumnStats> & column_statistics, Float64 input_row_width);

/// The average bytes of a state of `function` that holds `distinct_values` values: the fixed part of the state
/// and the bytes of the values. Zero if the function does not give the bytes of a value
/// (`IAggregateFunction::getStateBytesPerDistinctInput`).
Float64 estimateAggregateStateBytes(const IAggregateFunction & function, Float64 distinct_values);

/// The distinct values that the aggregate states in the rows of `header` hold. The column statistics have the
/// size of a state, and the function of the state converts it to the count of the values. An exchange and a
/// merge of such states work for each value.
Float64 estimateDistinctValuesInStates(const Block & header, const ExpressionStatistics & statistics);

/// Changes the column statistics of the input of a step that runs `actions` into those of its output, which has
/// `output_header`. The outputs of `actions` get their statistics as in `remapColumnStats`. The step also emits
/// the input columns that `actions` do not read; these keep their statistics.
void remapColumnStatsOfStep(
    UnorderedMapWithMemoryTracking<String, ColumnStats> & mapped, const ActionsDAG & actions, const Block & output_header);

/// The same for the columns with numbers of distinct values estimated from metadata (`DistinctValuesFromMetadata::columns`):
/// the outputs of `actions` get them as in `remapDistinctValuesFromMetadata`, and the input columns that `actions` do
/// not read keep them.
void remapDistinctValuesFromMetadataOfStep(
    UnorderedMapWithMemoryTracking<String, String> & mapped, const ActionsDAG & actions, const Block & output_header);

std::optional<ExpressionStatistics> estimateStatistics(QueryPlan::Node & node);

/// Sets `physical_read_bytes` from the rows the primary key keeps (`physical_selected_rows`,
/// from the index analysis): a filter off the sorting key prunes no granules, and each
/// surviving granule is read whole. The output estimate acts as a lower bound: stat hints mark
/// tiny stand-in tables whose physical selection says nothing about the pretended size.
void fillPhysicalReadBytes(ExpressionStatistics & statistics, Float64 physical_selected_rows);

/// The same for a `MergeTree` read, and it also sets `physical_filter_read_bytes` from the widths of the columns
/// that the read needs and does not output. `statistics` must be those of the read itself.
void fillMergeTreeReadBytes(ExpressionStatistics & statistics, const ReadFromMergeTree & read_step, Float64 physical_selected_rows);


}
