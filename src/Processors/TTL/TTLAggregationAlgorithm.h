#pragma once

#include <Processors/TTL/ITTLAlgorithm.h>
#include <Interpreters/Aggregator.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Core/ColumnNumbers.h>
#include <Core/SortDescription.h>
#include <Common/VectorWithMemoryTracking.h>

#include <functional>
#include <optional>

namespace DB
{

/// Aggregates rows according to 'TTL expr GROUP BY key' description.
/// Aggregation key must be the prefix of the sorting key.
class TTLAggregationAlgorithm final : public ITTLAlgorithm
{
public:
    /// Recomputes, in a block of aggregated rows, the `MATERIALIZED` columns that read the columns assigned in `SET`.
    using DependentColumnsRecomputer = std::function<void(Block &)>;

    TTLAggregationAlgorithm(
        const TTLExpressions & ttl_expressions_,
        const TTLDescription & description_,
        const TTLInfo & old_ttl_info_,
        time_t current_time_,
        bool force_,
        const Block & header_,
        const NamesAndTypesList & part_columns_,
        const MergeTreeData & storage_,
        const StorageMetadataPtr & metadata_snapshot_,
        DependentColumnsRecomputer recompute_dependent_columns_);

    void execute(Block & block) override;
    void finalize(const MutableDataPartPtr & data_part) const override;

private:
    // Calculate aggregates of aggregate_columns into aggregation_result
    void calculateAggregates(const MutableColumns & aggregate_columns, size_t start_pos, size_t length);

    /// Finalize aggregation_result into result_columns, with `deleted_row_of_run` before or after it, or hold that row
    /// if nothing was aggregated. Returns whether it emitted aggregated rows.
    bool finalizeAggregates(MutableColumns & result_columns);

    void appendDeletedRowOfRun(MutableColumns & result_columns);

    /// Whether `deleted_row_of_run` is written before `aggregated_rows`: if its sorting key is less, or equal and it was read first.
    [[nodiscard]] bool isDeletedRowWrittenFirst(const Block & aggregated_rows) const;

    /// An aggregated row is emitted at the position of its group in the sorted stream, but `SET` may assign
    /// arbitrary values to the columns the sorting key is calculated from, so the row may be less than the
    /// previously emitted one. In such a row, the columns the sorting key is calculated from are replaced with
    /// the values of the previous row, so its sorting key becomes equal to the sorting key of the previous row
    /// and the output stays sorted. The sorting key columns of the header (they are used for the primary index)
    /// are recalculated from the data, because after `SET` they may hold the values calculated before it.
    void restoreSortOrder(Block & block, bool has_aggregated_rows);

    /// Calculates the sorting key columns from the columns of the block, which has the layout of `header`.
    [[nodiscard]] Columns calculateSortingKey(const Block & block) const;

    /// The names of the TTL description are resolved in the constructor: the `ColumnNumbers` below are positions in `header`.
    const Block header;
    const DependentColumnsRecomputer recompute_dependent_columns;
    ColumnNumbers group_by_columns;
    /// The columns that the parts of `description.set_parts` assign. With `group_by_columns` they are all columns of `header`.
    ColumnNumbers set_columns;
    /// `_row_exists`, if the header has it.
    std::optional<size_t> row_exists_column;
    /// The Array members of `Nested` columns that the new part stores: their sizes must match in every row.
    ColumnNumbers nested_array_columns;
    struct ArgumentExpression
    {
        ExpressionActionsPtr expression;
        /// One for each of the required columns of the expression.
        ColumnNumbers inputs;
        /// The columns of the result that go to the aggregation after the columns of `header`.
        Names outputs;
    };
    VectorWithMemoryTracking<ArgumentExpression> argument_expressions;
    /// Calculates the sorting key from the columns of the header. Empty if the table has no sorting key.
    ExpressionActionsPtr sorting_key_expression;
    /// The columns of the header the sorting key is calculated from.
    ColumnNumbers sorting_key_required_columns;
    /// `sorting_key_required_columns` and the columns of the same `Nested` that share array sizes with them.
    ColumnNumbers columns_to_replace;
    /// An explicit `SET` assigns a column of `sorting_key_required_columns`.
    bool set_changes_sorting_key = false;
    /// The full sorting key. The header may lack some of its columns: a mutation calculates only the primary key.
    SortDescription sort_description;
    /// The sorting key of the last emitted row and its `columns_to_replace`, to check the order across blocks.
    Columns last_row_sort_key;
    Columns last_row_required_columns;
    std::unique_ptr<Aggregator> aggregator;
    Row current_key_value;
    AggregatedDataVariantsPtr aggregation_result = std::make_shared<AggregatedDataVariants>();
    /// A row removed by a lightweight delete that is kept for the current run. Empty if there is none.
    MutableColumns deleted_row_of_run;
    /// Whether it was read before the first live row of the run.
    bool deleted_row_precedes_aggregated_row = false;
    /// Its run had no live rows, so it waits for the next run or for the next row written as is.
    bool deleted_row_is_held = false;
    ColumnRawPtrs key_columns;
    Aggregator::AggregateColumns columns_for_aggregator;
    bool no_more_keys = false;
};

}
