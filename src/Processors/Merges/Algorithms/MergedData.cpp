#include <Common/VectorWithMemoryTracking.h>
#include <Columns/IColumn.h>
#include <Core/Block.h>
#include <Processors/Merges/Algorithms/MergedData.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnDynamic.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnObject.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVariant.h>
#include <Common/checkStackSize.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace
{

bool byteSizeAtCanUnderestimateGrowth(const IColumn & column)
{
    if (column.getDataType() == TypeIndex::AggregateFunction
        || column.isReplicated()
        || column.hasDynamicStructure())
        return true;

    bool result = false;
    column.forEachSubcolumn([&](const ColumnPtr & subcolumn)
    {
        result = result || byteSizeAtCanUnderestimateGrowth(*subcolumn);
    });
    return result;
}

/// How much inserting a row of `src` grows `dst` beyond `src.byteSizeAt(row)` when the values keep their place, or nullopt.
/// A merge fixes the dynamic structure of `dst`, so a row whose paths and variants are all in `dst` is copied as is,
/// and `dst` only adds a default (a discriminator and an offset) to each dynamic path that `src` does not have.
std::optional<size_t> extraBytesPerInsertedRow(const IColumn & dst, const IColumn & src)
{
    checkStackSize();

    /// For `LowCardinality` the sum of `byteSizeAt` is a close, mostly pessimistic estimate: a repeated value adds just an index entry.
    if (!byteSizeAtCanUnderestimateGrowth(dst) && !byteSizeAtCanUnderestimateGrowth(src))
        return 0;

    const auto * dst_object = typeid_cast<const ColumnObject *>(&dst);
    const auto * src_object = typeid_cast<const ColumnObject *>(&src);
    if (dst_object && src_object && !dst_object->canAddNewDynamicPath())
    {
        size_t extra = 0;
        auto add_paths = [&](const auto & dst_paths, const auto & src_paths)
        {
            for (const auto & [path, src_column] : src_paths)
            {
                auto it = dst_paths.find(path);
                auto path_extra = it == dst_paths.end() ? std::nullopt : extraBytesPerInsertedRow(*it->second, *src_column);
                if (!path_extra)
                    return false;
                extra += *path_extra;
            }
            return true;
        };
        if (!add_paths(dst_object->getTypedPaths(), src_object->getTypedPaths())
            || !add_paths(dst_object->getDynamicPaths(), src_object->getDynamicPaths()))
            return std::nullopt;

        size_t missing_paths = dst_object->getDynamicPaths().size() - src_object->getDynamicPaths().size();
        /// A value in the shared data of `src` could be moved into one of the missing paths.
        if (missing_paths && !src_object->getSharedDataNestedColumn().getData().empty())
            return std::nullopt;
        return extra + missing_paths * (sizeof(ColumnVariant::Discriminator) + sizeof(ColumnVariant::Offset));
    }

    const auto * dst_dynamic = typeid_cast<const ColumnDynamic *>(&dst);
    const auto * src_dynamic = typeid_cast<const ColumnDynamic *>(&src);
    if (dst_dynamic && src_dynamic && !dst_dynamic->canAddNewVariant())
    {
        const auto & dst_info = dst_dynamic->getVariantInfo();
        const auto & src_info = src_dynamic->getVariantInfo();
        /// A value in the shared variant of `src` could be moved into a variant of `dst`.
        if (dst_info.variant_names != src_info.variant_names && !src_dynamic->getSharedVariant().empty())
            return std::nullopt;

        for (size_t src_discr = 0; src_discr != src_info.variant_names.size(); ++src_discr)
        {
            auto it = dst_info.variant_name_to_discriminator.find(src_info.variant_names[src_discr]);
            /// A row fills one variant, so a non-zero bound of one variant would be charged to the rows of the others.
            if (it == dst_info.variant_name_to_discriminator.end()
                || extraBytesPerInsertedRow(
                       dst_dynamic->getVariantColumn().getVariantByGlobalDiscriminator(it->second),
                       src_dynamic->getVariantColumn().getVariantByGlobalDiscriminator(src_discr))
                    != 0uz)
                return std::nullopt;
        }
        return 0;
    }

    const auto * dst_array = typeid_cast<const ColumnArray *>(&dst);
    const auto * src_array = typeid_cast<const ColumnArray *>(&src);
    /// The bound of the elements is per element, and a row can have any number of them.
    if (dst_array && src_array && extraBytesPerInsertedRow(dst_array->getData(), src_array->getData()) == 0uz)
        return 0;

    const auto * dst_map = typeid_cast<const ColumnMap *>(&dst);
    const auto * src_map = typeid_cast<const ColumnMap *>(&src);
    if (dst_map && src_map)
        return extraBytesPerInsertedRow(dst_map->getNestedColumn(), src_map->getNestedColumn());

    const auto * dst_nullable = typeid_cast<const ColumnNullable *>(&dst);
    const auto * src_nullable = typeid_cast<const ColumnNullable *>(&src);
    if (dst_nullable && src_nullable)
        return extraBytesPerInsertedRow(dst_nullable->getNestedColumn(), src_nullable->getNestedColumn());

    const auto * dst_tuple = typeid_cast<const ColumnTuple *>(&dst);
    const auto * src_tuple = typeid_cast<const ColumnTuple *>(&src);
    if (dst_tuple && src_tuple && dst_tuple->tupleSize() == src_tuple->tupleSize())
    {
        size_t extra = 0;
        for (size_t i = 0; i != dst_tuple->tupleSize(); ++i)
        {
            auto element_extra = extraBytesPerInsertedRow(dst_tuple->getColumn(i), src_tuple->getColumn(i));
            if (!element_extra)
                return std::nullopt;
            extra += *element_extra;
        }
        return extra;
    }

    return std::nullopt;
}

}

void MergedData::initialize(const Block & header, const IMergingAlgorithm::Inputs & inputs)
{
    columns = header.cloneEmptyColumns();
    VectorWithMemoryTracking<VectorWithMemoryTracking<ColumnPtr>> source_columns(columns.size());
    VectorWithMemoryTracking<bool> is_replicated(columns.size());
    for (const auto & input : inputs)
    {
        if (!input.chunk)
            continue;

        const auto & input_columns = input.chunk.getColumns();
        for (size_t i = 0; i != input_columns.size(); ++i)
        {
            source_columns[i].push_back(input_columns[i]);
            is_replicated[i] = is_replicated[i] || input_columns[i]->isReplicated();
        }
    }

    for (size_t i = 0; i != columns.size(); ++i)
    {
        /// Sometimes header can contain Sparse columns, we don't support Sparse in merge algorithms.
        /// `recursiveRemoveSparse` takes `const ColumnPtr &` and may return its argument unchanged when
        /// no sparse representation is present. Keep the result in a separate statement, so the temporary
        /// `ColumnPtr` materialized from `columns[i]` is destroyed before `IColumn::mutate`: otherwise it
        /// sees `use_count() == 2` and deep-clones the column on the no-op path. `IColumn::mutate` also
        /// guarantees unique ownership needed by `ColumnReplicated::create` and the
        /// `chooseDynamicStructureForMerge` / `takeOrCalculateStatisticsFrom` hooks below.
        ColumnPtr column_without_sparse = recursiveRemoveSparse(std::move(columns[i]));
        columns[i] = IColumn::mutate(std::move(column_without_sparse));
        if (is_replicated[i])
            columns[i] = ColumnReplicated::create(std::move(columns[i]));
        /// Columns with dynamic structure (like JSON/Dynamic) need their structure to be
        /// merged from all source columns before the merge starts.
        if (columns[i]->hasDynamicStructure())
            columns[i]->chooseDynamicStructureForMerge(source_columns[i], max_dynamic_subcolumns);
        /// Columns with statistics (like Map with adaptive buckets) need their statistics to be
        /// merged from all source columns before the merge starts.
        /// Must be called after `chooseDynamicStructureForMerge` for columns that have both.
        if (columns[i]->hasStatistics())
            columns[i]->takeOrCalculateStatisticsFrom(source_columns[i], {});
    }

    immediate_columns.clear();
    deferred_columns.clear();
    for (size_t i = 0; i != columns.size(); ++i)
    {
        size_t bytes = 0;
        size_t rows = 0;
        for (const auto & column : source_columns[i])
        {
            bytes += column->byteSize();
            rows += column->size();
        }

        if (rows && bytes > rows * max_deferred_bytes_per_row)
            immediate_columns.push_back(i);
        else
            deferred_columns.push_back(i);
    }
}

bool MergedData::hasReplicatedColumns(const Chunk & chunk)
{
    if (!chunk)
        return false;
    for (const auto & column : chunk.getColumns())
    {
        if (column->isReplicated())
            return true;
    }
    return false;
}

bool MergedData::hasReplicatedColumns(const IMergingAlgorithm::Inputs & inputs)
{
    for (const auto & input : inputs)
    {
        if (hasReplicatedColumns(input.chunk))
            return true;
    }
    return false;
}

void MergedData::insertRow(const ColumnRawPtrs & raw_columns, size_t row, size_t block_size)
{
    flushRows();

    size_t num_columns = raw_columns.size();
    chassert(columns.size() == num_columns);

    /// Fast path: the merge cannot receive any `ColumnReplicated` source (e.g. a plain sort with
    /// no JOIN), so skip the per-column wrapping check entirely. This is the hot path for wide
    /// row-by-row sorts. See `mayHaveReplicatedColumns`.
    if (!may_have_replicated_columns)
    {
        for (size_t i = 0; i < num_columns; ++i)
            columns[i]->insertFrom(*raw_columns[i], row);
    }
    else
    {
        for (size_t i = 0; i < num_columns; ++i)
        {
            /// If the source is `ColumnReplicated` but the destination is not, wrap the destination
            /// in `ColumnReplicated` so its `insertFrom` can consume both regular and replicated
            /// sources through the same optimized path. This preserves the lazy replication
            /// optimization instead of eagerly materializing the source.
            ///
            /// This can happen when `initialize` set the destination type based on the initial
            /// inputs (none of which were `ColumnReplicated`), but a later chunk arrives via
            /// `consume` with non-sort `ColumnReplicated` columns (for example, from a JOIN
            /// with `enable_lazy_columns_replication = 1`).
            if (raw_columns[i]->isReplicated() && !columns[i]->isReplicated())
                columns[i] = ColumnReplicated::create(std::move(columns[i]));

            columns[i]->insertFrom(*raw_columns[i], row);
        }
    }

    ++total_merged_rows;
    ++merged_rows;
    sum_blocks_granularity += block_size;
}

void MergedData::insertRowsDeferred(const ColumnRawPtrs & raw_columns, size_t start_index, size_t length, size_t block_size)
{
    /// With a limit of bytes, the size of the columns is checked after each insertion. A `ColumnReplicated` source can
    /// require wrapping the destination column first.
    if (max_block_size_bytes || may_have_replicated_columns)
    {
        insertRows(raw_columns, start_index, length, block_size);
        return;
    }

    if (!immediate_columns.empty())
    {
        insertRowsDeferredSlow(raw_columns, start_index, length, block_size);
        return;
    }

    deferRows(raw_columns, start_index, length, block_size);
}

ALWAYS_INLINE void MergedData::deferRows(const ColumnRawPtrs & raw_columns, size_t start_index, size_t length, size_t block_size)
{
    deferred_ranges[num_deferred_ranges] = {.columns = &raw_columns, .start = start_index, .length = length};
    ++num_deferred_ranges;
    if (num_deferred_ranges == max_deferred_ranges)
        flushDeferredRows();

    total_merged_rows += length;
    merged_rows += length;
    sum_blocks_granularity += block_size * length;
}

NO_INLINE void MergedData::insertRowsDeferredSlow(const ColumnRawPtrs & raw_columns, size_t start_index, size_t length, size_t block_size)
{
    if (deferred_columns.empty())
    {
        insertRows(raw_columns, start_index, length, block_size);
        return;
    }

    for (size_t i : immediate_columns)
    {
        if (length == 1)
            columns[i]->insertFrom(*raw_columns[i], start_index);
        else
            columns[i]->insertRangeFrom(*raw_columns[i], start_index, length);
    }

    deferRows(raw_columns, start_index, length, block_size);
}

void MergedData::flushDeferredRows()
{
    for (size_t i : deferred_columns)
    {
        for (size_t j = 0; j < num_deferred_ranges; ++j)
        {
            const auto & range = deferred_ranges[j];
            column_ranges[j] = {.column = (*range.columns)[i], .start = range.start, .length = range.length};
        }
        columns[i]->insertRangesFrom({column_ranges.data(), num_deferred_ranges});
    }

    num_deferred_ranges = 0;
}

void MergedData::insertRows(const ColumnRawPtrs & raw_columns, size_t start_index, size_t length, size_t block_size)
{
    flushRows();

    size_t num_columns = raw_columns.size();
    chassert(columns.size() == num_columns);

    /// Fast path: see `insertRow`. No `ColumnReplicated` source is possible, skip the wrap check.
    if (!may_have_replicated_columns)
    {
        for (size_t i = 0; i < num_columns; ++i)
        {
            if (length == 1)
                columns[i]->insertFrom(*raw_columns[i], start_index);
            else
                columns[i]->insertRangeFrom(*raw_columns[i], start_index, length);
        }
    }
    else
    {
        for (size_t i = 0; i < num_columns; ++i)
        {
            /// See comment in `insertRow` for why this wrapping is needed.
            if (raw_columns[i]->isReplicated() && !columns[i]->isReplicated())
                columns[i] = ColumnReplicated::create(std::move(columns[i]));

            if (length == 1)
                columns[i]->insertFrom(*raw_columns[i], start_index);
            else
                columns[i]->insertRangeFrom(*raw_columns[i], start_index, length);
        }
    }

    total_merged_rows += length;
    merged_rows += length;
    sum_blocks_granularity += (block_size * length);
}

void MergedData::insertChunk(Chunk && chunk, size_t rows_size)
{
    flushRows();

    if (merged_rows)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot insert to MergedData from Chunk because MergedData is not empty.");

    UInt64 num_rows = chunk.getNumRows();
    UInt64 num_columns = chunk.getNumColumns();
    chassert(columns.size() == num_columns);
    auto chunk_columns = chunk.mutateColumns();

    /// Here is a special code for constant columns.
    /// Currently, 'columns' will contain constants, but 'chunk_columns' will not.
    /// We want to keep constants in the result, so just re-create them carefully.
    for (size_t i = 0; i < num_columns; ++i)
    {
        if (isColumnConst(*columns[i]))
        {
            columns[i] = columns[i]->cloneResized(num_rows);
        }
        /// For columns with dynamic structure (like JSON/Dynamic) we cannot just take the column from
        /// the input chunk because the resulting column may have different dynamic structure
        /// (after calling `chooseDynamicStructureForMerge`).
        /// We need to use `cloneEmpty` + `insertRangeFrom` to properly re-insert data.
        ///
        /// If `chunk_columns[i]` is `ColumnReplicated`, wrap the empty destination in
        /// `ColumnReplicated` so `insertRangeFrom` consumes the source via the optimized path
        /// without eagerly materializing it. This preserves the lazy replication optimization.
        else if (columns[i]->hasDynamicStructure())
        {
            columns[i] = columns[i]->cloneEmpty();
            if (chunk_columns[i]->isReplicated() && !columns[i]->isReplicated())
                columns[i] = ColumnReplicated::create(std::move(columns[i]));
            columns[i]->insertRangeFrom(*chunk_columns[i], 0, num_rows);
        }
        /// For columns with statistics (like Map with adaptive buckets) we can reuse the column
        /// from the input chunk, but need to preserve the merged statistics computed during `initialize`.
        else if (columns[i]->hasStatistics())
        {
            /// We cannot call takeOrCalculateStatisticsFrom for non-replicated column with replicated arguments.
            if (columns[i]->getPtr()->isReplicated() && !chunk_columns[i]->isReplicated())
                chunk_columns[i] = ColumnReplicated::create(std::move(chunk_columns[i]));

            chunk_columns[i]->takeOrCalculateStatisticsFrom({columns[i]->getPtr()}, {});
            columns[i] = std::move(chunk_columns[i]);
        }
        else if (columns[i]->isReplicated())
        {
            /// Destination is `ColumnReplicated` (set during `initialize`). If the chunk is also
            /// `ColumnReplicated` move it through; otherwise wrap the regular chunk column.
            if (chunk_columns[i]->isReplicated())
                columns[i] = std::move(chunk_columns[i]);
            else
                columns[i] = ColumnReplicated::create(std::move(chunk_columns[i]));
        }
        else
        {
            /// Simple case: move the chunk column into the destination. If the chunk is
            /// `ColumnReplicated`, the destination becomes `ColumnReplicated` — this preserves
            /// the lazy replication optimization.
            columns[i] = std::move(chunk_columns[i]);
        }
    }

    if (rows_size < num_rows)
    {
        size_t pop_size = num_rows - rows_size;
        for (auto & column : columns)
            column->popBack(pop_size);
    }

    need_flush = true;
    total_merged_rows += rows_size;
    merged_rows = rows_size;
}

Chunk MergedData::pull()
{
    flushRows();

    MutableColumns empty_columns;
    empty_columns.reserve(columns.size());

    for (const auto & column : columns)
        empty_columns.emplace_back(column->cloneEmpty());

    empty_columns.swap(columns);
    for (auto & column : empty_columns)
        finishMergedReplicatedColumn(column);
    Chunk chunk(std::move(empty_columns), merged_rows);

    merged_rows = 0;
    sum_blocks_granularity = 0;
    ++total_chunks;
    total_allocated_bytes += chunk.bytes();
    need_flush = false;

    return chunk;
}

bool MergedData::hasEnoughRows() const
{
    /// If full chunk was or is going to be inserted, then we must pull it.
    /// It is needed for fast-forward optimization.
    if (need_flush)
        return true;

    /// Never return more than max_block_size.
    if (merged_rows >= max_block_size)
        return true;

    /// Never return more than max_block_size_bytes
    if (merged_rows && max_block_size_bytes)
    {
        size_t merged_bytes = 0;
        for (const auto & column : columns)
        {
            merged_bytes += column->byteSize();
            if (merged_bytes >= max_block_size_bytes)
                return true;
        }
    }

    if (!use_average_block_size)
        return false;

    /// Zero rows always not enough.
    if (merged_rows == 0)
        return false;

    size_t average = sum_blocks_granularity / merged_rows;
    return merged_rows >= average;
}

std::optional<size_t> MergedData::extraBytesPerRow(const ColumnRawPtrs & raw_columns) const
{
    chassert(columns.size() == raw_columns.size());

    size_t extra_bytes_per_row = 0;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        auto extra = extraBytesPerInsertedRow(*columns[i], *raw_columns[i]);
        if (!extra)
            return std::nullopt;
        extra_bytes_per_row += *extra;
    }
    return extra_bytes_per_row;
}

size_t MergedData::rowsToInsertBeforeFlush(
    const ColumnRawPtrs & raw_columns,
    size_t start_index,
    size_t max_rows,
    size_t block_size,
    std::optional<size_t> extra_bytes_per_row) const
{
    chassert(max_rows > 0);

    size_t rows_to_insert = max_rows;

    if (use_average_block_size)
    {
        for (size_t length = 1; length <= rows_to_insert; ++length)
        {
            const size_t merged_rows_after_insert = merged_rows + length;
            const size_t average_block_size
                = (sum_blocks_granularity + block_size * length) / merged_rows_after_insert;

            if (merged_rows_after_insert >= average_block_size)
            {
                rows_to_insert = length;
                break;
            }
        }
    }

    if (!max_block_size_bytes || rows_to_insert == 1)
        return rows_to_insert;

    /// A destination column wrapped in `ColumnReplicated` (see `insertRow`) after the bound was computed makes it stale.
    if (may_have_replicated_columns)
        extra_bytes_per_row = extraBytesPerRow(raw_columns);
    /// Without a bound on the growth, let `hasEnoughRows` measure the actual size after inserting one row.
    if (!extra_bytes_per_row)
        return 1;

    size_t merged_bytes = 0;
    for (const auto & column : columns)
        merged_bytes += column->byteSize();

    for (size_t length = 1; length <= rows_to_insert; ++length)
    {
        merged_bytes += *extra_bytes_per_row;
        const size_t row = start_index + length - 1;
        for (const auto * column : raw_columns)
            merged_bytes += column->byteSizeAt(row);

        if (merged_bytes >= max_block_size_bytes)
            return length;
    }

    return rows_to_insert;
}

}
