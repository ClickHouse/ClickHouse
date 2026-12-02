#include <Processors/Transforms/FilterSortedStreamByRange.h>

#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Merges/Algorithms/MergeTreeReadInfo.h>

namespace DB
{

namespace
{

void markRangesInfoDroppedRows(Chunk & chunk)
{
    auto mark_ranges_info = chunk.getChunkInfos().extract<MarkRangesInfo>();
    if (!mark_ranges_info)
        return;

    /// `ChunkInfo` objects are held by `shared_ptr` and may be aliased: `get` returns the pointer
    /// itself and a collection copy shares it. Follow the copy-on-write convention instead of
    /// mutating in place.
    auto updated_info = std::static_pointer_cast<MarkRangesInfo>(mark_ranges_info->clone());
    updated_info->has_dropped_rows = true;
    chunk.getChunkInfos().add(std::move(updated_info));
}

}

FilterSortedStreamByRange::FilterSortedStreamByRange(
    SharedHeader header_,
    ExpressionActionsPtr expression_,
    String filter_column_name_,
    bool remove_filter_column_,
    bool on_totals_,
    std::optional<KeyRange> key_range_)
    : ISimpleTransform(
          header_,
          std::make_shared<const Block>(
              FilterTransform::transformHeader(*header_, &expression_->getActionsDAG(), filter_column_name_, remove_filter_column_)),
          true)
    , filter_transform(header_, expression_, filter_column_name_, remove_filter_column_, on_totals_)
    , key_range(on_totals_ ? std::nullopt : std::move(key_range_))
{
    assertBlocksHaveEqualStructure(
        *header_, getOutputPort().getHeader(), "Expression for FilterSortedStreamByRange should not change header");
}

void FilterSortedStreamByRange::onCancel() noexcept
{
    ISimpleTransform::onCancel();
    /// The pipeline cancels only this outer processor, so forward the cancellation
    /// into the inner FilterTransform to interrupt long-running functions in its expression.
    filter_transform.cancel();
}

bool FilterSortedStreamByRange::stopIfCancelled(Chunk & chunk)
{
    if (!isCancelled())
        return false;

    chunk.clear();
    stopReading();
    return true;
}

bool FilterSortedStreamByRange::tryFilterByKeyRange(Chunk & chunk)
{
    const size_t rows = chunk.getNumRows();
    if (!key_range || !rows || isVirtualRow(chunk))
        return false;

    const auto * key = typeid_cast<const ColumnTuple *>(chunk.getColumns()[key_range->column_position].get());
    if (!key || key->tupleSize() != 2 || !typeid_cast<const ColumnUInt64 *>(key->getColumnPtr(0).get()))
        return false;

    const auto * uuids = typeid_cast<const ColumnLowCardinality *>(key->getColumnPtr(1).get());
    if (!uuids || !typeid_cast<const ColumnUUID *>(uuids->getDictionary().getNestedColumn().get()))
        return false;

    const auto & lower = key_range->lower;
    const auto & upper = key_range->upper;
    /// Compare dictionary values independently for the chunk and the one-row boundaries.
    const bool starts_after_lower = !lower || key->compareAt(0, 0, *lower, 1) > 0;
    const bool ends_at_or_before_upper = !upper || key->compareAt(rows - 1, 0, *upper, 1) <= 0;

    if (stopIfCancelled(chunk) || (starts_after_lower && ends_at_or_before_upper))
        return true;

    const bool entirely_below = !starts_after_lower && key->compareAt(rows - 1, 0, *lower, 1) <= 0;
    const bool entirely_above = !ends_at_or_before_upper && key->compareAt(0, 0, *upper, 1) > 0;
    if (stopIfCancelled(chunk))
        return true;

    if (entirely_below || entirely_above)
    {
        /// Keep the chunk infos so the consumer can see that rows from its mark range were dropped.
        (void)chunk.detachColumns();
        markRangesInfoDroppedRows(chunk);
    }
    else
        filterFullChunk(chunk, rows);
    return true;
}

void FilterSortedStreamByRange::filterFullChunk(Chunk & chunk, size_t rows_before_filtration)
{
    if (stopIfCancelled(chunk))
        return;

    filter_transform.transform(chunk);
    if (stopIfCancelled(chunk))
        return;
    if (chunk.getNumRows() != rows_before_filtration)
        markRangesInfoDroppedRows(chunk);
}

void FilterSortedStreamByRange::transform(Chunk & chunk)
{
    /// A task that was already dispatched by the executor when the cancellation landed still runs,
    /// so a chunk buffered in the input port can still arrive here after `KILL QUERY`. Do not enter
    /// the filter expression while cancelled: drop the chunk and stop reading. The inner
    /// `FilterTransform` observes the cancellation only once it is already inside
    /// `ExpressionActions::execute`, so without this the killed query would evaluate at least
    /// one action of the filter expression for this chunk.
    if (stopIfCancelled(chunk))
        return;

    if (tryFilterByKeyRange(chunk))
        return;

    const UInt64 rows_before_filtration = chunk.getNumRows();
    if (rows_before_filtration < 2)
    {
        filterFullChunk(chunk, rows_before_filtration);
        return;
    }

    // Evaluate expression on just the first and the last row.
    // If both of them satisfies conditions, then skip calculation for all the rows in between.
    auto quick_check_columns = chunk.cloneEmptyColumns();
    auto src_columns = chunk.detachColumns();
    for (auto row : {static_cast<UInt64>(0), rows_before_filtration - 1})
    {
        for (size_t col = 0; col < quick_check_columns.size(); ++col)
            quick_check_columns[col]->insertFrom(*src_columns[col].get(), row);
    }
    chunk.setColumns(std::move(quick_check_columns), 2);
    filter_transform.transform(chunk);

    /// The query was killed while the probe was being evaluated: the inner transform returned
    /// an empty chunk, which must not be mistaken for a failed quick check — that would re-run
    /// the full expression on the whole chunk just to unwind. Return an empty chunk instead.
    if (stopIfCancelled(chunk))
        return;

    const bool all_rows_will_pass_filter = chunk.getNumRows() == 2;

    chunk.setColumns(std::move(src_columns), rows_before_filtration);

    if (!all_rows_will_pass_filter)
        filterFullChunk(chunk, rows_before_filtration);
}

}
