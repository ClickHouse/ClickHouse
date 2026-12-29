#include <Processors/Transforms/SortingTransform.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <type_traits>

#include <Columns/ColumnFixedSizeHelper.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Common/assert_cast.h>
#include <Core/SortDescription.h>
#include <Core/SortCursor.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/memcpySmall.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char merge_sorter_cancel_pause[];
}

namespace
{

/// Both arrays are padded, so a short run is copied with 16-byte moves that may read and write past its end.
ALWAYS_INLINE inline void copyFixedSizeRows(char * __restrict to, const char * __restrict from, size_t bytes)
{
    if (bytes <= 64)
        memcpySmallAllowReadWriteOverflow15(to, from, bytes);
    else
        memcpy(to, from, bytes);
}

/// Computes the exact (or fixed-width) materialized byte size of a `ColumnReplicated`.
/// Used only for low-row-ratio replicated sort columns and exact expanded-size accounting so
/// skewed joins with repeated wide values stay replicated instead of spiking memory.
size_t computeReplicatedMaterializedBytes(const ColumnReplicated & replicated)
{
    const size_t num_rows = replicated.size();
    const IColumn & nested = *replicated.getNestedColumn();
    if (num_rows == 0 || nested.size() == 0)
        return 0;

    if (nested.valuesHaveFixedSize())
        return num_rows * nested.sizeOfValueIfFixed();

    const IColumn & indexes_col = *replicated.getIndexesColumn();
    const auto * nested_str = typeid_cast<const ColumnString *>(&nested);

    auto sum_bytes = [&]<typename IndexColumn>(const IndexColumn & typed_indexes)
    {
        const auto & data = typed_indexes.getData();
        size_t total = 0;
        if (nested_str)
        {
            for (size_t row = 0; row < num_rows; ++row)
                total += nested_str->byteSizeAt(data[row]);
        }
        else
        {
            for (size_t row = 0; row < num_rows; ++row)
                total += nested.byteSizeAt(data[row]);
        }
        return total;
    };

    if (const auto * idx8 = typeid_cast<const ColumnUInt8 *>(&indexes_col))
        return sum_bytes(*idx8);
    if (const auto * idx16 = typeid_cast<const ColumnUInt16 *>(&indexes_col))
        return sum_bytes(*idx16);
    if (const auto * idx32 = typeid_cast<const ColumnUInt32 *>(&indexes_col))
        return sum_bytes(*idx32);
    if (const auto * idx64 = typeid_cast<const ColumnUInt64 *>(&indexes_col))
        return sum_bytes(*idx64);

    const ColumnIndex & indexes = replicated.getIndexes();
    size_t total = 0;
    for (size_t row = 0; row < num_rows; ++row)
        total += nested.byteSizeAt(indexes.getIndexAt(row));
    return total;
}

}

MergeSorter::MergeSorter(
    SharedHeader header, Chunks chunks_, const PositionalSortDescription & description,
    size_t max_merged_block_size_, UInt64 limit_, Mode mode_, size_t preferred_block_bytes, size_t group_limit_)
    : chunks(std::move(chunks_))
    , max_merged_block_size(max_merged_block_size_)
    , limit(limit_)
    , mode(mode_)
    , group_limit(group_limit_)
{
    chassert(group_limit > 0);
    Chunks nonempty_chunks;
    nonempty_chunks.reserve(chunks.size());

    sort_column_positions.reserve(description.size());
    for (const auto & column_desc : description)
        sort_column_positions.push_back(column_desc.column_number);

    VectorWithMemoryTracking<UInt8> replicated_sort_columns(description.size(), 0);
    VectorWithMemoryTracking<size_t> replicated_rows_total(description.size(), 0);
    VectorWithMemoryTracking<size_t> replicated_nested_rows_total(description.size(), 0);

    for (auto & chunk : chunks)
    {
        /// Materializing the sparse, constant and replicated keys below is O(rows) per chunk,
        /// and the constructor is called on the whole accumulated heap of a re-merge, so poll
        /// once per chunk.
        CurrentThread::checkIfNotCancelled();

        if (chunk.getNumRows() == 0)
            continue;

        /// Skip sparse columns for now, because we don't have a good way to handle them in MergeSorter.
        convertToFullIfSparse(chunk);
        /// Merge cursors expect full columns.
        convertToFullIfConst(chunk);

        const size_t num_rows = chunk.getNumRows();
        total_input_rows += num_rows;
        const auto & chunk_columns = chunk.getColumns();
        for (size_t i = 0; i < sort_column_positions.size(); ++i)
        {
            const IColumn & col = *chunk_columns[sort_column_positions[i]];
            replicated_rows_total[i] += num_rows;
            if (col.isReplicated())
            {
                replicated_sort_columns[i] = 1;
                replicated_nested_rows_total[i] += assert_cast<const ColumnReplicated &>(col).getNestedColumn()->size();
            }
            else
            {
                replicated_nested_rows_total[i] += num_rows;
            }
        }

        nonempty_chunks.emplace_back(std::move(chunk));
    }

    /// Only keep a sort column replicated when it achieves at least 2x row deduplication, OR when
    /// a low-row-ratio replicated column still expands bytes by more than 1.5x (e.g. skewed joins
    /// that repeat wide strings many times among mostly unrepeated short strings).
    VectorWithMemoryTracking<UInt8> materialize_low_ratio_columns(description.size(), 0);
    VectorWithMemoryTracking<UInt8> use_exact_expanded_bytes(description.size(), 0);
    bool has_low_ratio_replicated = false;
    for (size_t i = 0; i < sort_column_positions.size(); ++i)
    {
        if (!replicated_sort_columns[i])
            continue;
        if (replicated_rows_total[i] >= 2 * replicated_nested_rows_total[i])
        {
            has_replicated_sort_column = true;
            continue;
        }

        size_t compact_bytes = 0;
        size_t materialized_bytes = 0;
        for (const auto & chunk : nonempty_chunks)
        {
            const IColumn & col = *chunk.getColumns()[sort_column_positions[i]];
            if (!col.isReplicated())
                continue;
            const auto & replicated = assert_cast<const ColumnReplicated &>(col);
            compact_bytes += replicated.byteSize();
            materialized_bytes += computeReplicatedMaterializedBytes(replicated);
        }

        if (materialized_bytes <= compact_bytes || materialized_bytes - compact_bytes <= compact_bytes / 2)
        {
            replicated_sort_columns[i] = 0;
            materialize_low_ratio_columns[i] = 1;
            has_low_ratio_replicated = true;
        }
        else
        {
            has_replicated_sort_column = true;
            use_exact_expanded_bytes[i] = 1;
        }
    }

    if (has_low_ratio_replicated)
    {
        for (auto & chunk : nonempty_chunks)
        {
            const auto & chunk_columns = chunk.getColumns();
            bool needs_materialize = false;
            for (size_t i = 0; i < sort_column_positions.size(); ++i)
            {
                if (materialize_low_ratio_columns[i] && chunk_columns[sort_column_positions[i]]->isReplicated())
                {
                    needs_materialize = true;
                    break;
                }
            }
            if (!needs_materialize)
                continue;
            const size_t num_rows = chunk.getNumRows();
            auto columns = chunk.detachColumns();
            for (size_t i = 0; i < sort_column_positions.size(); ++i)
            {
                if (materialize_low_ratio_columns[i])
                    columns[sort_column_positions[i]] = columns[sort_column_positions[i]]->convertToFullColumnIfReplicated();
            }
            chunk.setColumns(std::move(columns), num_rows);
        }
    }

    PositionalSortDescription effective_description = description;
    if (has_replicated_sort_column)
    {
        /// JIT sort description operates on raw contiguous buffers and does not support `ColumnReplicated`.
        effective_description.compiled_sort_description = nullptr;
        effective_description.compiled_sort_description_holder.reset();
        for (auto & chunk : nonempty_chunks)
        {
            const auto & chunk_columns = chunk.getColumns();
            bool needs_wrap = false;
            for (size_t i = 0; i < sort_column_positions.size(); ++i)
            {
                if (replicated_sort_columns[i] && !chunk_columns[sort_column_positions[i]]->isReplicated())
                {
                    needs_wrap = true;
                    break;
                }
            }
            if (!needs_wrap)
                continue;

            const size_t num_rows = chunk.getNumRows();
            auto columns = chunk.detachColumns();
            /// If a sort column is replicated in any chunk, wrap non-replicated counterparts so
            /// `compareAt` always dispatches through `ColumnReplicated`.
            for (size_t i = 0; i < sort_column_positions.size(); ++i)
            {
                if (replicated_sort_columns[i] && !columns[sort_column_positions[i]]->isReplicated())
                    columns[sort_column_positions[i]] = ColumnReplicated::create(columns[sort_column_positions[i]]);
            }
            chunk.setColumns(std::move(columns), num_rows);
        }
    }

    chunks.swap(nonempty_chunks);
    cursors.reserve(chunks.size());
    for (size_t chunk_index = 0; chunk_index < chunks.size(); ++chunk_index)
        cursors.emplace_back(chunks[chunk_index].getColumns(), chunks[chunk_index].getNumRows(), effective_description, chunk_index);

    queue_variants = SortQueueVariants(*header, effective_description, has_replicated_sort_column);

    for (const auto & chunk : chunks)
    {
        input_rows += chunk.getNumRows();
        size_t chunk_bytes = chunk.allocatedBytes();
        if (has_replicated_sort_column)
        {
            const auto & chunk_columns = chunk.getColumns();
            /// Replicated sort columns are materialized on output in `read()`, so include their expanded
            /// size here to keep byte-sized output and external-merge blocks within `prefer_external_sort_block_bytes`.
            for (size_t i = 0; i < sort_column_positions.size(); ++i)
            {
                if (!replicated_sort_columns[i])
                    continue;
                const size_t pos = sort_column_positions[i];
                bool already_counted = false;
                for (size_t j = 0; j < i; ++j)
                {
                    if (replicated_sort_columns[j] && sort_column_positions[j] == pos)
                    {
                        already_counted = true;
                        break;
                    }
                }
                if (already_counted)
                    continue;

                const IColumn & col = *chunk_columns[pos];
                if (!col.isReplicated())
                    continue;

                const auto & replicated = assert_cast<const ColumnReplicated &>(col);
                size_t expanded_bytes = 0;
                if (use_exact_expanded_bytes[i])
                {
                    expanded_bytes = computeReplicatedMaterializedBytes(replicated);
                }
                else
                {
                    const auto & nested = replicated.getNestedColumn();
                    const size_t nested_size = nested->size();
                    const size_t num_rows = col.size();
                    if (nested_size)
                    {
                        const size_t nested_bytes = nested->byteSize();
                        expanded_bytes = (nested_bytes / nested_size) * num_rows + ((nested_bytes % nested_size) * num_rows) / nested_size;
                    }
                }

                const size_t current_bytes = col.allocatedBytes();
                if (expanded_bytes > current_bytes)
                    chunk_bytes += expanded_bytes - current_bytes;
            }
        }
        input_bytes += chunk_bytes;
    }

    if (preferred_block_bytes && input_rows)
        max_merged_block_size = calculateMaxMergedBlockSize(max_merged_block_size, preferred_block_bytes, input_rows, input_bytes);

    queue_variants.callOnBatchVariant([&](auto & queue)
    {
        using QueueType = std::decay_t<decltype(queue)>;
        queue = QueueType(cursors);
    });

    initFixedSizeColumns();
}

void MergeSorter::initFixedSizeColumns()
{
    if (cursors.empty())
        return;

    size_t num_columns = chunks[0].getNumColumns();
    for (size_t position = 0; position < num_columns; ++position)
    {
        const IColumn & first = *cursors[0].all_columns[position];
        /// `ColumnVector`, `ColumnDecimal` and `ColumnFixedString`: padded arrays written with `insertRawUninitialized`.
        bool is_fixed_size = dynamic_cast<const ColumnFixedSizeHelper *>(&first) != nullptr;

        FixedSizeColumn column{.position = position, .value_size = is_fixed_size ? first.sizeOfValueIfFixed() : 0, .chunk_data = {}};
        if (is_fixed_size)
        {
            column.chunk_data.reserve(cursors.size());
            for (const auto & cursor : cursors)
            {
                const IColumn & chunk_column = *cursor.all_columns[position];
                if (!first.structureEquals(chunk_column))
                {
                    is_fixed_size = false;
                    break;
                }
                column.chunk_data.push_back(chunk_column.getRawData().data());
            }
        }

        if (is_fixed_size)
            fixed_size_columns.push_back(std::move(column));
        else
            other_columns.push_back(position);
    }

    fixed_size_output.resize(fixed_size_columns.size());
}


size_t MergeSorter::calculateMaxMergedBlockSize(
    size_t max_block_rows, size_t preferred_block_bytes, size_t input_rows, size_t input_bytes)
{
    chassert(input_rows);
    if (!preferred_block_bytes)
        return max_block_rows;

    /// Smaller spill blocks reduce the decoded memory held by each merge input. Average row size
    /// gives a byte target rather than a strict bound for uneven rows. The minimum of
    /// `MIN_BYTE_SIZED_BLOCK_ROWS` avoids excessive per-block overhead, while the explicit row limit
    /// still takes precedence. Compact column representations can use less than one allocated byte per row.
    const size_t average_row_bytes = std::max<size_t>(1, input_bytes / input_rows);
    return std::min(max_block_rows, std::max(MIN_BYTE_SIZED_BLOCK_ROWS, preferred_block_bytes / average_row_bytes));
}

Chunk MergeSorter::read()
{
    /// One `read` merges a whole output block, which can take tens of milliseconds, and a
    /// re-merge calls it in a loop over the whole accumulated heap; poll before the work, so a
    /// cancelled query does not start another block. `CurrentThread::checkIfNotCancelled` and
    /// not `IProcessor::isCancelled`: the executor also sets the processor flag for
    /// `CancelReason::CancelledByTimeout` (`timeout_overflow_mode = 'break'`) and for
    /// `PartialResult`, where the query must still return the rows it has.
    FailPointInjection::pauseFailPoint(FailPoints::merge_sorter_cancel_pause);
    CurrentThread::checkIfNotCancelled();

    if (chunks.empty())
        return Chunk();

    if (chunks.size() == 1 && chunks.front().getNumRows() <= max_merged_block_size
        && (!limit || chunks.front().getNumRows() <= limit))
    {
        auto res = std::move(chunks[0]);
        chunks.clear();
        materializeSortColumns(res);
        return res;
    }

    Chunk result = queue_variants.callOnBatchVariant([&](auto & queue)
    {
        /// No group can hold more rows than the whole input.
        if (mode == Mode::LimitGroupRows && group_limit < total_input_rows)
            return mergeBatchImpl<Mode::LimitGroupRows>(queue);
        if (mode == Mode::WithTies && limit)
            return mergeBatchImpl<Mode::WithTies>(queue);
        return mergeBatchImpl<Mode::PreserveRows>(queue);
    });

    materializeSortColumns(result);
    return result;
}

void MergeSorter::materializeSortColumns(Chunk & chunk) const
{
    /// Downstream consumers (`AggregatingInOrderTransform`, `LimitTransform` ties comparison)
    /// require non-replicated sort key columns in emitted chunks. Payload columns stay replicated.
    if (!has_replicated_sort_column || !chunk.hasRows())
        return;

    const auto & existing_columns = chunk.getColumns();
    bool needs_materialize = false;
    for (size_t pos : sort_column_positions)
    {
        if (existing_columns[pos]->isReplicated())
        {
            needs_materialize = true;
            break;
        }
    }
    if (!needs_materialize)
        return;

    size_t num_rows = chunk.getNumRows();
    auto columns = chunk.detachColumns();
    for (size_t pos : sort_column_positions)
        columns[pos] = columns[pos]->convertToFullColumnIfReplicated();
    chunk.setColumns(std::move(columns), num_rows);
}


template <typename Cursor>
MergeSorter::GroupLimitedRows MergeSorter::insertRowsWithinGroupLimit(
    Cursor & current, size_t first_row, size_t batch_size, size_t max_rows, MutableColumns & merged_columns)
{
    size_t inserted_rows = 0;
    size_t range_start = first_row;
    size_t range_length = 0;
    auto flush_range = [&]
    {
        if (range_length == 0)
            return;
        for (size_t i = 0; i < merged_columns.size(); ++i)
            merged_columns[i]->insertRangeFrom(*current->all_columns[i], range_start, range_length);
        inserted_rows += range_length;
        range_length = 0;
    };

    size_t row = first_row;
    for (; row < first_row + batch_size && inserted_rows + range_length < max_rows; ++row)
    {
        /// Keys are nondecreasing, so a key that is not greater than the last consumed key is equal to it.
        /// Chunk order chooses which rows come first but does not participate in key equality.
        bool same_key = false;
        if (last_key_cursor == current.impl)
            same_key = !current.template greaterAt<false>(current, row, last_key_row);
        else if (last_key_cursor)
            same_key = !current.template greaterAt<false>(Cursor(last_key_cursor), row, last_key_row);

        last_key_rows = same_key ? last_key_rows + 1 : 1;
        last_key_cursor = current.impl;
        last_key_row = row;

        if (last_key_rows > group_limit)
            flush_range();
        else if (range_length == 0)
        {
            range_start = row;
            range_length = 1;
        }
        else
            ++range_length;
    }
    flush_range();

    return {.consumed_rows = row - first_row, .inserted_rows = inserted_rows};
}


template <MergeSorter::Mode merge_mode, typename TSortingQueue>
Chunk MergeSorter::mergeBatchImpl(TSortingQueue & queue)
{
    MutableColumns merged_columns = createMergedColumns();

    /// Reserve the whole block: `MergeSortingTransform::remerge` keeps merged blocks and judges itself by their allocated bytes.
    /// Reserve at most one output block because reserved capacity counts toward tracked memory.
    size_t size_to_reserve = std::min(total_input_rows, max_merged_block_size);
    for (auto & column : merged_columns)
        column->reserve(size_to_reserve);

    /// Written in place below the smallest capacity; a run that does not fit grows them as the other columns grow.
    size_t fixed_size_capacity = 0;
    auto expose_fixed_size_capacity = [&]
    {
        fixed_size_capacity = std::numeric_limits<size_t>::max();
        for (size_t i = 0; i < fixed_size_columns.size(); ++i)
        {
            IColumn & column = *merged_columns[fixed_size_columns[i].position];
            const size_t size = column.size();
            const size_t capacity = column.capacity();
            fixed_size_output[i] = column.insertRawUninitialized(capacity - size).data() - size * fixed_size_columns[i].value_size;
            fixed_size_capacity = std::min(fixed_size_capacity, capacity);
        }
    };
    auto drop_unwritten_rows = [&](size_t rows)
    {
        for (const auto & column : fixed_size_columns)
        {
            IColumn & merged = *merged_columns[column.position];
            if (merged.size() > rows)
                merged.popBack(merged.size() - rows);
        }
    };
    /// `insertRowsWithinGroupLimit` appends to all columns, so a group limit above one writes nothing in place.
    const bool insert_within_group_limit = merge_mode == Mode::LimitGroupRows && group_limit > 1;
    if (!fixed_size_columns.empty() && !insert_within_group_limit)
        expose_fixed_size_capacity();

    /// Runs of rows that are not inserted into `other_columns` yet. Each column inserts them with one call.
    struct OtherColumnsRun
    {
        const ColumnRawPtrs * columns = nullptr;
        size_t start = 0;
        size_t length = 0;
    };
    static constexpr size_t max_other_columns_runs = 256;
    std::array<OtherColumnsRun, max_other_columns_runs> other_columns_runs;
    std::array<IColumn::SourceRange, max_other_columns_runs> other_column_ranges;
    size_t num_other_columns_runs = 0;
    auto insert_other_columns_runs = [&]
    {
        if (num_other_columns_runs == 0)
            return;
        for (size_t position : other_columns)
        {
            for (size_t i = 0; i < num_other_columns_runs; ++i)
            {
                const auto & run = other_columns_runs[i];
                other_column_ranges[i] = {.column = (*run.columns)[position], .start = run.start, .length = run.length};
            }
            merged_columns[position]->insertRangesFrom({other_column_ranges.data(), num_other_columns_runs});
        }
        num_other_columns_runs = 0;
    };

    size_t consumed_rows = 0;
    size_t merged_rows = 0;
    bool limit_reached = false;
    while (queue.isValid())
    {
        auto [current_ptr, batch_size] = queue.current();
        auto & current = *current_ptr;
        const size_t first_row = current->getRow();
        batch_size = std::min(batch_size, max_merged_block_size - consumed_rows);

        size_t rows_to_insert = 0;
        if (insert_within_group_limit)
        {
            /// Several rows of a key can follow each other within a batch, so each row is compared with the
            /// last consumed one.
            const size_t max_rows = limit ? limit - total_merged_rows : std::numeric_limits<size_t>::max();
            const auto rows = insertRowsWithinGroupLimit(current, first_row, batch_size, max_rows, merged_columns);
            batch_size = rows.consumed_rows;
            rows_to_insert = rows.inserted_rows;
            limit_reached = limit && rows_to_insert == max_rows;
        }
        else
        {
            size_t skipped_rows = 0;
            if constexpr (merge_mode == Mode::LimitGroupRows)
            {
                /// Only a different input chunk can repeat the last emitted key.
                if (last_key_cursor && last_key_cursor != current.impl)
                {
                    using Cursor = std::decay_t<decltype(current)>;
                    const Cursor previous(last_key_cursor);
                    /// Keys are nondecreasing, so a key that is not greater is equal. Source order chooses
                    /// the first payload but does not participate in key equality.
                    skipped_rows = !current.template greaterAt<false>(previous, first_row, last_key_row);
                }
            }

            rows_to_insert = batch_size - skipped_rows;
            if constexpr (merge_mode == Mode::WithTies)
            {
                size_t rows = 0;
                if (!last_key_cursor && rows_to_insert >= limit - total_merged_rows)
                {
                    rows = limit - total_merged_rows;
                    last_key_cursor = current.impl;
                    last_key_row = first_row + rows - 1;
                }

                /// past the limit, only the rows with the key of the last row within it are taken
                if (last_key_cursor)
                {
                    using Cursor = std::decay_t<decltype(current)>;
                    const Cursor last_key(last_key_cursor);
                    while (rows < batch_size && !current.template greaterAt<false>(last_key, first_row + rows, last_key_row))
                        ++rows;
                    limit_reached = rows < batch_size;
                    rows_to_insert = batch_size = rows;
                }
            }
            else
            {
                if (limit && rows_to_insert >= limit - total_merged_rows)
                {
                    rows_to_insert = limit - total_merged_rows;
                    batch_size = rows_to_insert + skipped_rows;
                    limit_reached = true;
                }
            }

            if (rows_to_insert)
            {
                /// With a group limit of one, each input batch is internally unique. Only its first row can repeat
                /// the last emitted key, so the remaining rows form one contiguous range.
                const size_t row = first_row + skipped_rows;
                auto insert_rows = [&](size_t position)
                {
                    if (rows_to_insert == 1)
                        merged_columns[position]->insertFrom(*current->all_columns[position], row);
                    else
                        merged_columns[position]->insertRangeFrom(*current->all_columns[position], row, rows_to_insert);
                };

                if (!fixed_size_columns.empty())
                {
                    if (merged_rows + rows_to_insert <= fixed_size_capacity)
                    {
                        const size_t chunk_index = current.impl - cursors.data();
                        const bool has_next_row = row + rows_to_insert < current->rows;
                        for (size_t i = 0; i < fixed_size_columns.size(); ++i)
                        {
                            const auto & column = fixed_size_columns[i];
                            const char * from = column.chunk_data[chunk_index] + row * column.value_size;
                            const size_t bytes = rows_to_insert * column.value_size;
                            copyFixedSizeRows(fixed_size_output[i] + merged_rows * column.value_size, from, bytes);

                            /// The merge alternates between more streams than the hardware prefetcher follows.
                            if (has_next_row)
                                __builtin_prefetch(from + bytes + 64);
                        }
                    }
                    else
                    {
                        drop_unwritten_rows(merged_rows);
                        for (const auto & column : fixed_size_columns)
                            insert_rows(column.position);
                        expose_fixed_size_capacity();
                    }
                }

                if (!other_columns.empty())
                {
                    other_columns_runs[num_other_columns_runs] = {.columns = &current->all_columns, .start = row, .length = rows_to_insert};
                    ++num_other_columns_runs;
                    if (num_other_columns_runs == max_other_columns_runs)
                        insert_other_columns_runs();
                }

                if constexpr (merge_mode == Mode::LimitGroupRows)
                {
                    last_key_cursor = current.impl;
                    last_key_row = first_row + batch_size - 1;
                }
            }
        }

        total_merged_rows += rows_to_insert;
        merged_rows += rows_to_insert;
        consumed_rows += batch_size;

        if (limit_reached)
            break;

        queue.next(batch_size);

        /// Bound work by consumed rows so duplicate-only batches return control to the caller.
        if (consumed_rows == max_merged_block_size)
            break;
    }

    insert_other_columns_runs();
    drop_unwritten_rows(merged_rows);

    if (limit_reached || !queue.isValid())
    {
        last_key_cursor = nullptr;
        chunks.clear();
    }

    if (merged_rows == 0 && chunks.empty())
        return {};

    for (auto & column : merged_columns)
        finishMergedReplicatedColumn(column);

    return Chunk(std::move(merged_columns), merged_rows);
}

MutableColumns MergeSorter::createMergedColumns() const
{
    size_t num_columns = chunks[0].getNumColumns();
    VectorWithMemoryTracking<bool> is_replicated(num_columns, false);
    for (const auto & chunk : chunks)
    {
        for (size_t i = 0; i != chunk.getNumColumns(); ++i)
            is_replicated[i] = is_replicated[i] || chunk.getColumns()[i]->isReplicated();
    }
    MutableColumns merged_columns = chunks[0].cloneEmptyColumns();
    for (size_t i = 0; i != num_columns; ++i)
    {
        if (is_replicated[i] && !merged_columns[i]->isReplicated())
            merged_columns[i] = ColumnReplicated::create(std::move(merged_columns[i]));
    }

    return merged_columns;
}


void MergeSorterSource::cancel(CancelReason reason) noexcept
{
    /// A partial result must finish processing data already read into the in-memory tail.
    if (reason == CancelReason::PartialResult)
        return;

    ISource::cancel(reason);
}

SortingTransform::SortingTransform(
    SharedHeader header,
    const PositionalSortDescription & description_,
    size_t max_merged_block_size_,
    UInt64 limit_,
    bool increase_sort_description_compile_attempts)
    : IProcessor({header}, {header})
    , description(description_)
    , max_merged_block_size(max_merged_block_size_)
    , limit(limit_)
{
    const auto & sample = inputs.front().getHeader();

    /// Remove constants from header and map old indexes to new.
    size_t num_columns = sample.columns();
    positions_without_constants.assign(num_columns, num_columns);
    const_columns_to_remove.assign(num_columns, true);
    for (size_t pos = 0; pos < num_columns; ++pos)
    {
        const auto & column = sample.getByPosition(pos);
        if (!(column.column && isColumnConst(*column.column)))
        {
            positions_without_constants[pos] = header_without_constants.columns();
            header_without_constants.insert(column);
            const_columns_to_remove[pos] = false;
        }
    }

    description = removeConstantsFromDescription(description);

    DataTypes sort_description_types;
    sort_description_types.reserve(description.size());
    for (const auto & column : description)
        sort_description_types.emplace_back(header_without_constants.getByPosition(column.column_number).type);

    if (SortQueueVariants(sort_description_types, description).variantSupportJITCompilation())
        compileSortDescriptionIfNeeded(description, sort_description_types, increase_sort_description_compile_attempts /*increase_compile_attempts*/);
}

SortingTransform::~SortingTransform() = default;

PositionalSortDescription SortingTransform::removeConstantsFromDescription(PositionalSortDescription sort_description) const
{
    std::erase_if(sort_description, [&](const auto & column) { return const_columns_to_remove.at(column.column_number); });
    for (auto & column : sort_description)
        column.column_number = positions_without_constants[column.column_number];
    return sort_description;
}

IProcessor::Status SortingTransform::prepare()
{
    if (stage == Stage::Serialize)
    {
        if (!processors.empty())
            return Status::UpdatePipeline;

        auto status = prepareSerialize();
        if (status != Status::Finished)
            return status;

        stage = Stage::Consume;
    }

    if (stage == Stage::Consume)
    {
        auto status = prepareConsume();
        if (status != Status::Finished)
            return status;

        stage = Stage::Generate;
    }

    /// stage == Stage::Generate

    if (!generated_prefix || !chunks.empty())
        return Status::Ready;

    if (!processors.empty())
        return Status::UpdatePipeline;

    return prepareGenerate();
}

IProcessor::Status SortingTransform::prepareConsume()
{
    auto & input = inputs.front();
    auto & output = outputs.front();

    /// Check can output.

    if (output.isFinished())
    {
        input.close();
        return Status::Finished;
    }

    if (!output.canPush())
    {
        input.setNotNeeded();
        return Status::PortFull;
    }

    if (generated_chunk)
        output.push(std::move(generated_chunk));

    /// Check can input.
    if (!current_chunk)
    {
        if (input.isFinished())
            return Status::Finished;

        if (!input.hasData())
        {
            input.setNeeded();
            return Status::NeedData;
        }

        current_chunk = input.pull(true);
    }

    /// Now consume.
    return Status::Ready;
}

IProcessor::Status SortingTransform::prepareSerialize()
{
    auto & output = outputs.back();

    if (output.isFinished())
        return Status::Finished;

    if (!output.canPush())
        return Status::PortFull;

    if (current_chunk)
        output.push(std::move(current_chunk));

    if (merge_sorter)
        return Status::Ready;

    output.finish();
    return Status::Finished;
}

IProcessor::Status SortingTransform::prepareGenerate()
{
    auto & output = outputs.front();

    if (output.isFinished())
    {
        for (auto & input : inputs)
            input.close();

        return Status::Finished;
    }

    if (!output.canPush())
        return Status::PortFull;

    if (merge_sorter)
    {
        if (!generated_chunk)
            return Status::Ready;

        output.push(std::move(generated_chunk));
        return Status::PortFull;
    }

    auto & input = inputs.back();

    if (generated_chunk)
        output.push(std::move(generated_chunk));

    if (input.isFinished())
    {
        output.finish();
        return Status::Finished;
    }

    input.setNeeded();

    if (!input.hasData())
        return Status::NeedData;

    auto chunk = input.pull();
    enrichChunkWithConstants(chunk);
    output.push(std::move(chunk));
    return Status::PortFull;
}

void SortingTransform::work()
{
    if (stage == Stage::Consume)
        consume(std::move(current_chunk));

    if (stage == Stage::Serialize)
        serialize();

    if (stage == Stage::Generate)
        generate();
}

void SortingTransform::removeConstColumns(Chunk & chunk)
{
    size_t num_columns = chunk.getNumColumns();
    size_t num_rows = chunk.getNumRows();

    if (num_columns != const_columns_to_remove.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Block has different number of columns with header: {} vs {}",
                        num_columns, const_columns_to_remove.size());

    auto columns = chunk.detachColumns();
    Columns column_without_constants;
    column_without_constants.reserve(header_without_constants.columns());

    for (size_t position = 0; position < num_columns; ++position)
    {
        if (!const_columns_to_remove[position])
            column_without_constants.push_back(std::move(columns[position]));
    }

    chunk.setColumns(std::move(column_without_constants), num_rows);
}

void SortingTransform::enrichChunkWithConstants(Chunk & chunk)
{
    size_t num_rows = chunk.getNumRows();
    size_t num_result_columns = const_columns_to_remove.size();

    auto columns = chunk.detachColumns();
    Columns column_with_constants;
    column_with_constants.reserve(num_result_columns);

    const auto & header = inputs.front().getHeader();

    size_t next_non_const_column = 0;
    for (size_t i = 0; i < num_result_columns; ++i)
    {
        if (const_columns_to_remove[i])
            column_with_constants.emplace_back(header.getByPosition(i).column->cloneResized(num_rows));
        else
        {
            if (next_non_const_column >= columns.size())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Can't enrich chunk with constants because run out of non-constant columns.");

            column_with_constants.emplace_back(std::move(columns[next_non_const_column]));
            ++next_non_const_column;
        }
    }

    chunk.setColumns(std::move(column_with_constants), num_rows);
}

void SortingTransform::serialize()
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method 'serialize' is not implemented for {} processor", getName());
}

}
