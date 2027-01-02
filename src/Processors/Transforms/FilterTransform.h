#pragma once
#include <Processors/ISimpleTransform.h>
#include <Columns/FilterDescription.h>
#include <Storages/MergeTree/MarkRange.h>
#include <Interpreters/SetSpillable.h>
#include <Interpreters/Cache/IQueryConditionCacheSink.h>
#include <Common/VectorWithMemoryTracking.h>
#include <optional>
#include <utility>

namespace DB
{

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

class ActionsDAG;

/** Implements WHERE, HAVING operations.
  * Takes an expression, which adds to the block one ColumnUInt8 column containing the filtering conditions.
  * The expression is evaluated and result chunks contain only the filtered rows.
  * If remove_filter_column is true, remove filter column from block.
  */
class FilterTransform final : public ISimpleTransform
{
public:
    FilterTransform(
        SharedHeader header_, ExpressionActionsPtr expression_, String filter_column_name_,
        bool remove_filter_column_, bool on_totals_ = false, std::shared_ptr<std::atomic<size_t>> rows_filtered_ = nullptr,
        std::optional<std::pair<UInt64, String>> condition_ = std::nullopt,
        bool update_row_numbers_info_ = false,
        std::optional<bool> optimize_constant_columns_after_filter_ = std::nullopt);

    /// Use this overload when the transformed header (the header after the expression, but before
    /// removing the filter column) is already known (computed once per step) to avoid recomputing
    /// it in every instance: the computation is linear in the size of the expression's DAG, and a
    /// step creates one transform per stream.
    FilterTransform(
        SharedHeader header_, SharedHeader transformed_header_, ExpressionActionsPtr expression_, String filter_column_name_,
        bool remove_filter_column_, bool on_totals_ = false, std::shared_ptr<std::atomic<size_t>> rows_filtered_ = nullptr,
        std::optional<std::pair<UInt64, String>> condition_ = std::nullopt,
        bool update_row_numbers_info_ = false,
        std::optional<bool> optimize_constant_columns_after_filter_ = std::nullopt);

    /// For an expression whose inputs are bound: `input_positions_[i]` is the position in `header_` that input `i` of
    /// the expression reads, if any, and the filter column is output `filter_output_` of the expression. The names
    /// choose neither the columns nor the filter column.
    FilterTransform(
        SharedHeader header_, SharedHeader transformed_header_, ExpressionActionsPtr expression_,
        const VectorWithMemoryTracking<std::optional<size_t>> & input_positions_, size_t filter_output_,
        bool remove_filter_column_, bool on_totals_ = false, std::shared_ptr<std::atomic<size_t>> rows_filtered_ = nullptr,
        std::optional<std::pair<UInt64, String>> condition_ = std::nullopt,
        bool update_row_numbers_info_ = false,
        std::optional<bool> optimize_constant_columns_after_filter_ = std::nullopt);

    /// Records the marks without matches into `sink` instead of the global query condition cache (a stateless worker
    /// sends them to the coordinator). Has no effect without a `condition`.
    void setQueryConditionCacheSink(QueryConditionCacheSinkPtr sink)
    {
        if (condition)
            query_condition_cache = std::move(sink);
    }

    static Block
    transformHeader(const Block & header, const ActionsDAG * expression, const String & filter_column_name, bool remove_filter_column);

    String getName() const override { return "FilterTransform"; }
    std::span<ISpillable * const> getSpillables() override { return set_spillables.get(); }

    Status prepare() override;

    void transform(Chunk & chunk) override;

    void onCancel() noexcept override;

    static bool canUseType(const DataTypePtr & type);

    /// Only steps that keep the rows lie between the read and this filter (see `updateQueryConditionCache`).
    void setRowsKeepPositionsForQueryConditionCache() { rows_keep_positions_for_query_condition_cache = true; }

private:
    /// What the expression reads and where the filter column is in the header after the expression.
    struct Binding
    {
        VectorWithMemoryTracking<ssize_t> input_positions;
        size_t filter_column_position = 0;
    };

    static Binding bindByNames(
        const Block & header, const Block & transformed_header, const ExpressionActions * expression, const String & filter_column_name);

    FilterTransform(
        SharedHeader header_, SharedHeader transformed_header_, ExpressionActionsPtr expression_, Binding binding_,
        bool remove_filter_column_, bool on_totals_, std::shared_ptr<std::atomic<size_t>> rows_filtered_,
        std::optional<std::pair<UInt64, String>> condition_,
        bool update_row_numbers_info_,
        std::optional<bool> optimize_constant_columns_after_filter_);

    ExpressionActionsPtr expression;
    SetSpillables set_spillables;
    /// The input header is fixed, so the mapping from the inputs of the expression to its columns is too.
    VectorWithMemoryTracking<ssize_t> input_positions;
    bool remove_filter_column;
    bool on_totals;
    /// When set, compose the applied filter into the chunk's `ChunkInfoRowNumbers` (if present) so
    /// downstream `_row_number` / positional-delete consumers keep correct physical row numbers.
    /// Opt-in because only callers whose upstream transforms all maintain the info may enable it
    /// (the data lake read filters: every transform above them preserves or updates it).
    bool update_row_numbers_info;
    bool always_false = false;
    /// Counting survivors first avoids reserving space for every input row when a runtime filter drops most rows.
    bool count_rows_before_filtering = false;
    size_t filter_column_position = 0;

    std::shared_ptr<std::atomic<size_t>> rows_filtered;

    /// If set, we need to update the query condition cache at runtime for every processed chunk
    std::optional<std::pair<UInt64, String>> condition;

    QueryConditionCacheSinkPtr query_condition_cache;

    MarkRangesInfoPtr buffered_mark_ranges_info; /// Buffers mark info for chunks from the same table and part.
                                                 /// The goal is to write less often into the query condition cache (reduce lock contention).
    bool rows_keep_positions_for_query_condition_cache = false;

    /// Header after expression, but before removing filter column.
    Block transformed_header;

    VectorWithMemoryTracking<size_t> constant_columns_after_filter;
    /// The value of `optimize_constant_columns_after_filter` from the context the filter was planned in.
    /// If not set, it is read from the query context.
    std::optional<bool> optimize_constant_columns_after_filter;

    bool are_prepared_sets_initialized = false;

    void doTransform(Chunk & chunk);
    void removeFilterIfNeed(Columns & columns) const;
    void applyConstantColumnsAfterFilter(Columns & columns, size_t num_rows) const;

    /// Records the marks of the chunk (or only `marks_without_matches` of them) as having no matches.
    void writeIntoQueryConditionCache(const MarkRangesInfoPtr & mark_ranges_info, const MarkRanges * marks_without_matches = nullptr);
    /// For a chunk of `num_rows` rows that is filtered only partially, see `MarkRangesInfo::rows_per_mark`.
    void writeMarksWithoutMatchesIntoQueryConditionCache(
        const MarkRangesInfoPtr & mark_ranges_info, const IFilterDescription & filter_description, size_t num_rows);
};

}
