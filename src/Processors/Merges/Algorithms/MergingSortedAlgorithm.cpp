#include <Common/VectorWithMemoryTracking.h>
#include <Processors/Merges/Algorithms/MergeTreeReadInfo.h>
#include <Processors/Merges/Algorithms/MergingSortedAlgorithm.h>
#include <Processors/Transforms/ColumnGathererTransform.h>
#include <Columns/IColumn.h>
#include <Common/FieldVisitorDump.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <ranges>
#include <fmt/ranges.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

static void rememberVirtualRowBoundary(const SortCursorImpl & cursor, Columns & virtual_row_boundary)
{
    virtual_row_boundary.clear();
    if (cursor.rows == 0)
        return;

    /// A virtual row announces the boundary of the source's next output: remember its sort key.
    for (const auto * sort_column : cursor.sort_columns)
        virtual_row_boundary.push_back(sort_column->cut(cursor.getRow(), 1));
}

static void checkVirtualRowBoundary(const SortCursorImpl & cursor, Columns & virtual_row_boundary, const SortDescription & description, size_t source_num)
{
    if (virtual_row_boundary.empty() || cursor.rows == 0)
        return;

    size_t row = cursor.getRow();
    for (size_t i = 0; i < description.size(); ++i)
    {
        int cmp = description[i].direction * virtual_row_boundary[i]->compareAt(0, row, *cursor.sort_columns[i], description[i].nulls_direction);
        if (cmp == 0)
            continue;

        if (cmp < 0)
            break;

        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "Virtual row boundary violated in MergingSortedAlgorithm for input {} on sort column '{}' {}: "
            "the virtual row announced {} but the source then produced {}, which would mis-order the merge",
            source_num, description[i].column_name, description[i].direction > 0 ? "ASC" : "DESC",
            applyVisitor(FieldVisitorDump(), (*virtual_row_boundary[i])[0]),
            applyVisitor(FieldVisitorDump(), (*cursor.sort_columns[i])[row]));
    }

    virtual_row_boundary.clear();
}

/// A virtual row announces the boundary of its source's next output,
/// but only for the sort columns present in its pk block.
/// Comparing those would make the merge trust a fictional boundary,
/// so the first merge that sees a virtual row must
/// have a sort description the row covers completely.
static void checkVirtualRowCoversSortDescription(const Block & pk_block, const SortDescription & description)
{
    for (const auto & column_description : description)
    {
        if (!pk_block.has(column_description.column_name))
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "Virtual row does not cover sort column '{}'. "
                "Virtual row columns: {}, sort description [{}]",
                column_description.column_name, pk_block.dumpNames(),
                fmt::join(description | std::views::transform([](const auto & d) { return d.column_name; }), ", "));
    }
}

#ifndef NDEBUG
constexpr static bool do_debug_checks = true;
#else
constexpr static bool do_debug_checks = false;
#endif


MergingSortedAlgorithm::MergingSortedAlgorithm(
    SharedHeader header_,
    size_t num_inputs,
    const SortDescription & description_,
    size_t max_block_size_,
    size_t max_block_size_bytes_,
    std::optional<size_t> max_dynamic_subcolumns_,
    SortingQueueStrategy sorting_queue_strategy_,
    UInt64 limit_,
    WriteBuffer * out_row_sources_buf_,
    bool use_average_block_sizes,
    bool apply_virtual_row_conversions_)
    : header(std::move(header_))
    , merged_data(use_average_block_sizes, max_block_size_, max_block_size_bytes_, max_dynamic_subcolumns_)
    , description(description_)
    , limit(limit_)
    , out_row_sources_buf(out_row_sources_buf_)
    , apply_virtual_row_conversions(apply_virtual_row_conversions_)
    , current_inputs(num_inputs)
    , sorting_queue_strategy(sorting_queue_strategy_)
    , cursors(num_inputs)
{
    DataTypes sort_description_types;
    sort_description_types.reserve(description.size());

    /// Replace column names in description to positions.
    for (const auto & column_description : description)
    {
        has_collation |= column_description.collator != nullptr;
        sort_description_types.emplace_back(header->getByName(column_description.column_name).type);
    }

    queue_variants = SortQueueVariants(sort_description_types, description);
    if (queue_variants.variantSupportJITCompilation())
        compileSortDescriptionIfNeeded(description, sort_description_types, true /*increase_compile_attempts*/);
}

void MergingSortedAlgorithm::addInput()
{
    current_inputs.emplace_back();
    cursors.emplace_back();
    virtual_row_boundary.emplace_back();
}

void MergingSortedAlgorithm::initialize(Inputs inputs)
{
    for (auto & input : inputs)
    {
        if (!isVirtualRow(input.chunk))
            continue;

        auto pk_block = setVirtualRow(input.chunk, *header, apply_virtual_row_conversions);
        if constexpr (do_debug_checks)
            checkVirtualRowCoversSortDescription(pk_block, description);
        input.skip_last_row = true;
    }

    removeReplicatedFromSortingColumns(header, inputs, description);
    removeConstAndSparse(inputs);
    merged_data.initialize(*header, inputs);

    /// Enable the row-by-row fast path in `MergedData` when no input column is `ColumnReplicated`.
    /// `removeReplicatedFromSortingColumns` already materialized the sort columns, but non-sort
    /// columns can still be replicated (for example from a JOIN with lazy replication). If none
    /// are, the per-row wrapping check in `insertRow` / `insertRows` is pure overhead. This is
    /// only ever raised back to `true` in `consume` (before those rows can reach `insertRow`).
    merged_data.setMayHaveReplicatedColumns(MergedData::hasReplicatedColumns(inputs));

    current_inputs = std::move(inputs);
    virtual_row_boundary.assign(current_inputs.size(), {});

    for (size_t source_num = 0; source_num < current_inputs.size(); ++source_num)
    {
        auto & chunk = current_inputs[source_num].chunk;
        if (!chunk)
            continue;

        cursors[source_num] = SortCursorImpl(*header, chunk.getColumns(), chunk.getNumRows(), description, source_num);
    }

    if constexpr (do_debug_checks)
    {
        for (size_t source_num = 0; source_num < current_inputs.size(); ++source_num)
        {
            if (current_inputs[source_num].skip_last_row && !has_collation)
                rememberVirtualRowBoundary(cursors[source_num], virtual_row_boundary[source_num]);
        }
    }

    if (sorting_queue_strategy == SortingQueueStrategy::Default)
        initializeDefaultQueue();
    else
        initializeBatchQueue();

}

void MergingSortedAlgorithm::consume(Input & input, size_t source_num)
{
    /// The deferred rows of the merged data can refer to the chunk that is replaced.
    merged_data.flushRows();

    bool is_virtual_row = isVirtualRow(input.chunk);
    if (is_virtual_row)
    {
        auto pk_block = setVirtualRow(input.chunk, *header, apply_virtual_row_conversions);
        if constexpr (do_debug_checks)
            checkVirtualRowCoversSortDescription(pk_block, description);
        input.skip_last_row = true;
    }

    removeReplicatedFromSortingColumns(header, input, description);
    removeConstAndSparse(input);

    /// A late-arriving chunk may bring non-sort `ColumnReplicated` columns even if the initial
    /// inputs had none. Raise the hint monotonically (never lower it) so `MergedData` restores the
    /// wrapping check before these rows are inserted. See `initialize`.
    if (!merged_data.mayHaveReplicatedColumns() && MergedData::hasReplicatedColumns(input.chunk))
        merged_data.setMayHaveReplicatedColumns(true);

    current_inputs[source_num].swap(input);
    cursors[source_num].reset(current_inputs[source_num].chunk.getColumns(), *header, current_inputs[source_num].chunk.getNumRows());

    if constexpr (do_debug_checks)
    {
        /// See `initialize` for why we gate on `apply_virtual_row_conversions`.
        if (is_virtual_row && !has_collation)
            rememberVirtualRowBoundary(cursors[source_num], virtual_row_boundary[source_num]);
        else
            checkVirtualRowBoundary(cursors[source_num], virtual_row_boundary[source_num], description, source_num);
    }

    if (sorting_queue_strategy == SortingQueueStrategy::Default)
        pushToDefaultQueue(source_num);
    else
        pushToBatchQueue(source_num);
}

IMergingAlgorithm::Status MergingSortedAlgorithm::merge()
{
    return sorting_queue_strategy == SortingQueueStrategy::Default ? mergeDefault() : mergeBatch();
}

void MergingSortedAlgorithm::insertRow(const SortCursorImpl & current)
{
    merged_data.insertRowsDeferred(current.all_columns, current.getRow(), 1, current.rows);

    if (out_row_sources_buf)
    {
        RowSourcePart row_source(current.order);
        out_row_sources_buf->write(row_source.data);
    }
}

void MergingSortedAlgorithm::insertRows(const SortCursorImpl & current, size_t num_rows)
{
    merged_data.insertRowsDeferred(current.all_columns, current.getRow(), num_rows, current.rows);

    if (out_row_sources_buf)
    {
        RowSourcePart row_source(current.order);

        for (size_t i = 0; i < num_rows; ++i)
            out_row_sources_buf->write(row_source.data);
    }
}

void MergingSortedAlgorithm::insertChunk(size_t source_num)
{
    Chunk chunk = std::move(current_inputs[source_num].chunk);
    size_t chunk_num_rows = chunk.getNumRows();

    if (out_row_sources_buf)
    {
        RowSourcePart row_source(source_num);
        for (size_t i = 0; i < chunk_num_rows; ++i)
            out_row_sources_buf->write(row_source.data);
    }

    merged_data.insertChunk(std::move(chunk), chunk_num_rows);
}

}
