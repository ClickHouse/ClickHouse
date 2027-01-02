#include <Processors/Transforms/SortingTransform.h>
#include <Common/VectorWithMemoryTracking.h>

#include <algorithm>
#include <array>
#include <cstring>
#include <limits>
#include <memory>
#include <type_traits>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnFixedSizeHelper.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/IColumn.h>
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

/// Appends to `merged` the default rows counted in `defaults`, if any.
void insertDefaults(IColumn & merged, size_t & defaults)
{
    if (defaults)
        merged.insertManyDefaults(defaults);
    defaults = 0;
}

/// Appends the rows [start, start + length) of a column holding no sparse one to the full column `merged`.
void insertDenseRows(IColumn & merged, const IColumn & column, size_t start, size_t length)
{
    if (length == 1)
        merged.insertFrom(column, start);
    else
        merged.insertRangeFrom(column, start, length);
}

/// The bytes of the rows of a chunk as a merge copies them out, into full columns; counted below, with the other bytes.
size_t materializedChunkBytes(const Chunk & chunk);

/// Whether the two columns hold sparse ones in the same places.
bool sameSparseShape(const IColumn & a, const IColumn & b)
{
    if (const auto * replicated = checkAndGetColumn<ColumnReplicated>(&a))
    {
        const auto * other = checkAndGetColumn<ColumnReplicated>(&b);
        return other && sameSparseShape(*replicated->getNestedColumn(), *other->getNestedColumn());
    }
    if (const auto * tuple = checkAndGetColumn<ColumnTuple>(&a))
    {
        const auto * other = checkAndGetColumn<ColumnTuple>(&b);
        if (!other || tuple->getColumns().size() != other->getColumns().size())
            return false;
        for (size_t i = 0; i != tuple->getColumns().size(); ++i)
            if (!sameSparseShape(*tuple->getColumns()[i], *other->getColumns()[i]))
                return false;
        return true;
    }
    return a.isSparse() == b.isSparse();
}

/// The columns that every chunk holds as a `Replicated` one with a sparse nested one of the structure of the first
/// chunk: a merge keeps the structure, so their rows are inserted as they are and a spill keeps them compact.
void columnsKeptSparse(const Chunks & chunks, VectorWithMemoryTracking<bool> & kept)
{
    if (chunks.empty())
        return;
    const auto & first = chunks.front().getColumns();
    kept.assign(first.size(), true);
    for (const auto & chunk : chunks)
    {
        const auto & columns = chunk.getColumns();
        for (size_t i = 0; i != kept.size(); ++i)
            kept[i] = kept[i] && columns[i]->isReplicated() && recursiveHasSparse(columns[i]->getPtr())
                && sameSparseShape(*first[i], *columns[i]);
    }
}

/// Whether the column is `Replicated` or holds a `Replicated` one in a `Tuple`.
bool holdsReplicated(const IColumn & column)
{
    if (column.isReplicated())
        return true;
    const auto * tuple = checkAndGetColumn<ColumnTuple>(&column);
    return tuple && std::any_of(tuple->getColumns().begin(), tuple->getColumns().end(), [](const ColumnPtr & element)
    {
        return element->isReplicated();
    });
}

}

ALWAYS_INLINE void MergeSorter::insertRowsFromPlainSparse(
    IColumn & merged, SparseCursor & cursor, size_t start, size_t length, size_t & defaults)
{
    const size_t end = start + length;
    for (size_t row = start; row < end;)
    {
        /// The rows of the source only advance: go on from the previous run.
        while (cursor.next < cursor.num_offsets && cursor.offsets[cursor.next] < row)
            ++cursor.next;
        /// Defaults up to the next value or to the end of the rows.
        const size_t till = cursor.next < cursor.num_offsets ? std::min<size_t>(cursor.offsets[cursor.next], end) : end;
        defaults += till - row;
        row = till;
        if (row == end)
            break;

        /// Consecutive rows hold consecutive values.
        const size_t first = cursor.next + 1;
        size_t rows = 0;
        for (; row < end && cursor.next < cursor.num_offsets && cursor.offsets[cursor.next] == row; ++row, ++cursor.next)
            ++rows;
        insertDefaults(merged, defaults);
        merged.insertRangeFrom(*cursor.values, first, rows);
    }
}

void MergeSorter::insertRowsFromSparseColumn(
    IColumn & merged,
    const IColumn & column,
    size_t start,
    size_t length,
    size_t & defaults,
    VectorWithMemoryTracking<SparseCursor> & cursors,
    size_t & next_cursor)
{
    if (const auto * sparse = checkAndGetColumn<ColumnSparse>(&column))
    {
        if (cursors.size() <= next_cursor)
        {
            const auto offsets = sparse->getOffsetsData();
            cursors.push_back(
                {.offsets = offsets.data(), .values = &sparse->getValuesColumn(), .num_offsets = offsets.size(), .next = 0});
        }
        auto & cursor = cursors[next_cursor];
        ++next_cursor;
        insertRowsFromPlainSparse(merged, cursor, start, length, defaults);
        return;
    }

    /// The fields of a `Replicated` `Tuple` are not at hand: such a run goes through a temporary, as before.
    if (merged.isReplicated())
    {
        insertDefaults(merged, defaults);
        merged.insertRangeFrom(*recursiveRemoveSparse(column.cut(start, length)), 0, length);
        return;
    }

    auto & tuple = assert_cast<ColumnTuple &>(merged);
    const auto & source_fields = assert_cast<const ColumnTuple &>(column).getColumns();
    for (size_t i = 0; i < source_fields.size(); ++i)
    {
        if (recursiveHasSparse(source_fields[i]->getPtr()))
        {
            size_t field_defaults = 0;
            insertRowsFromSparseColumn(tuple.getColumn(i), *source_fields[i], start, length, field_defaults, cursors, next_cursor);
            insertDefaults(tuple.getColumn(i), field_defaults);
        }
        else
            tuple.getColumn(i).insertRangeFrom(*source_fields[i], start, length);
    }
}

void MergeSorter::insertRowsFromSource(IColumn & merged, Source & source, size_t start, size_t length, size_t & defaults)
{
    if (source.plain_sparse)
    {
        insertRowsFromPlainSparse(merged, source.cursor, start, length, defaults);
        return;
    }
    size_t next_cursor = 0;
    insertRowsFromSparseColumn(merged, *source.column, start, length, defaults, source.state->tuple_cursors, next_cursor);
}

void MergeSorter::insertRowsMaterializing(IColumn & merged, Source & source, size_t start, size_t length)
{
    if (!source.holds_sparse)
    {
        insertDenseRows(merged, *source.column, start, length);
        return;
    }
    size_t defaults = 0;
    insertRowsFromSource(merged, source, start, length, defaults);
    insertDefaults(merged, defaults);
}

MergeSorter::MergeSorter(
    SharedHeader header, Chunks chunks_, const PositionalSortDescription & description,
    size_t max_merged_block_size_, UInt64 limit_, Mode mode_, size_t preferred_block_bytes, size_t group_limit_,
    size_t max_reserved_rows_)
    : chunks(std::move(chunks_))
    , max_merged_block_size(max_merged_block_size_)
    , limit(limit_)
    , mode(mode_)
    , group_limit(group_limit_)
    , max_reserved_rows(max_reserved_rows_)
    , queue_variants(*header, description)
{
    chassert(group_limit > 0);
    Chunks nonempty_chunks;
    size_t chunks_size = chunks.size();
    const bool materialize_everything = !limit;
    VectorWithMemoryTracking<bool> is_sort_key(header->columns(), false);
    for (const auto & column_desc : description)
        is_sort_key[column_desc.column_number] = true;

    for (size_t chunk_index = 0; chunk_index < chunks_size; ++chunk_index)
    {
        /// Materializing the sparse, constant and replicated keys below is O(rows) per chunk,
        /// and the constructor is called on the whole accumulated heap of a re-merge, so poll
        /// once per chunk.
        CurrentThread::checkIfNotCancelled();

        auto & chunk = chunks[chunk_index];
        if (chunk.getNumRows() == 0)
            continue;

        /// Merge cursors expect full columns.
        convertToFullIfConst(chunk);

        /// With a `limit`, the other columns are materialized only as their rows are copied to the result.
        {
            auto columns = chunk.getColumns();
            for (size_t position = 0; position < columns.size(); ++position)
                if (materialize_everything || is_sort_key[position])
                    columns[position] = recursiveRemoveSparse(columns[position]);
            chunk.setColumns(std::move(columns), chunk.getNumRows());
        }

        size_t num_rows = chunk.getNumRows();
        total_input_rows += num_rows;
        auto columns = chunk.detachColumns();
        /// Sort cursors compare materialized keys; replicated payloads retain their representation.
        for (const auto & column_desc : description)
        {
            size_t column_number = column_desc.column_number;
            columns[column_number] = columns[column_number]->convertToFullColumnIfReplicated();
        }
        chunk.setColumns(std::move(columns), num_rows);

        cursors.emplace_back(chunk.getColumns(), chunk.getNumRows(), description, chunk_index);

        nonempty_chunks.emplace_back(std::move(chunk));
    }

    chunks.swap(nonempty_chunks);
    columnsKeptSparse(chunks, nested_stays_sparse);

    for (const auto & chunk : chunks)
    {
        input_rows += chunk.getNumRows();
        input_bytes += materializedChunkBytes(chunk);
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

    source_column_index.assign(num_columns, NO_SOURCES);
    for (size_t position : other_columns)
    {
        /// A column has sources only when a chunk holds a sparse column in it and the merged one is full.
        const bool has_sparse = !nested_stays_sparse[position]
            && std::any_of(cursors.begin(), cursors.end(), [&](const auto & cursor)
            {
                return recursiveHasSparse(cursor.all_columns[position]->getPtr());
            });
        if (has_sparse)
        {
            source_column_index[position] = source_columns;
            ++source_columns;
        }
    }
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
        /// Full columns, as a merge of it would return.
        convertToFullIfSparse(res);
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

    return result;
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
        const size_t cursor_index = static_cast<size_t>(current.impl - cursors.data());
        for (size_t i = 0; i < merged_columns.size(); ++i)
        {
            /// A column without sources is written in place or copied as it is; here its rows are only copied.
            if (source_column_index[i] == NO_SOURCES)
                insertDenseRows(*merged_columns[i], *cursors[cursor_index].all_columns[i], range_start, range_length);
            else
                insertRowsMaterializing(*merged_columns[i], sourceOf(cursor_index, i), range_start, range_length);
        }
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

namespace
{
    /// By offsets, or by one `IColumn::byteSizeAt` per row of a `LowCardinality`, `Sparse` or `Replicated` column.
    /// Never by `byteSizeAt` of an `Array`: it visits every element, and no byte limit bounds that.
    enum class Counting
    {
        ByOffsets,
        ByByteSizeAt,
        NotAtAll,
    };

    bool holdsArray(const IColumn & column)
    {
        if (checkAndGetColumn<ColumnArray>(&column) || checkAndGetColumn<ColumnMap>(&column))
            return true;
        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&column))
            return holdsArray(nullable->getNestedColumn());
        if (const auto * tuple = checkAndGetColumn<ColumnTuple>(&column))
            for (const auto & element : tuple->getColumns())
                if (holdsArray(*element))
                    return true;
        return false;
    }

    Counting countingOf(const IColumn & column);

    /// A wrapper: counted by `byteSizeAt` of the column nested in it, which must then hold no `Array`.
    Counting countingOfWrapped(const IColumn & nested)
    {
        const Counting nested_counting = countingOf(nested);
        if (nested_counting == Counting::NotAtAll || holdsArray(nested))
            return Counting::NotAtAll;
        return Counting::ByByteSizeAt;
    }

    Counting countingOf(const IColumn & column)
    {
        if (column.isFixedAndContiguous() || checkAndGetColumn<ColumnString>(&column))
            return Counting::ByOffsets;
        if (const auto * array = checkAndGetColumn<ColumnArray>(&column))
            return countingOf(array->getData()) == Counting::ByOffsets ? Counting::ByOffsets : Counting::NotAtAll;
        if (const auto * map = checkAndGetColumn<ColumnMap>(&column))
            return countingOf(map->getNestedColumn());
        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&column))
            return countingOf(nullable->getNestedColumn());
        if (const auto * tuple = checkAndGetColumn<ColumnTuple>(&column))
        {
            Counting res = Counting::ByOffsets;
            for (const auto & element : tuple->getColumns())
                res = std::max(res, countingOf(*element));
            return res;
        }
        if (const auto * low_cardinality = checkAndGetColumn<ColumnLowCardinality>(&column))
            return countingOfWrapped(*low_cardinality->getDictionary().getNestedColumn());
        if (const auto * sparse = checkAndGetColumn<ColumnSparse>(&column))
            return countingOfWrapped(*sparse->getValuesPtr());
        if (const auto * replicated = checkAndGetColumn<ColumnReplicated>(&column))
            return countingOfWrapped(*replicated->getNestedColumn());
        return Counting::NotAtAll;
    }

    /// The bytes of the rows [begin, end), as `IColumn::byteSizeAt` counts them.
    size_t bytesOfRows(const IColumn & column, size_t begin, size_t end)
    {
        if (begin == end)
            return 0;

        if (column.isFixedAndContiguous())
            return (end - begin) * column.byteSizeAt(begin);

        if (const auto * strings = checkAndGetColumn<ColumnString>(&column))
        {
            const auto & offsets = strings->getOffsets();
            /// The bytes with the terminators, and the offset of each string.
            return offsets[end - 1] - (begin ? offsets[begin - 1] : 0)
                + (end - begin) * sizeof(ColumnString::Offset);
        }

        if (const auto * array = checkAndGetColumn<ColumnArray>(&column))
        {
            const auto & offsets = array->getOffsets();
            return (end - begin) * sizeof(ColumnArray::Offset)
                + bytesOfRows(array->getData(), begin ? offsets[begin - 1] : 0, offsets[end - 1]);
        }

        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&column))
            return (end - begin) * sizeof(UInt8) + bytesOfRows(nullable->getNestedColumn(), begin, end);

        if (const auto * tuple = checkAndGetColumn<ColumnTuple>(&column))
        {
            size_t bytes = 0;
            for (const auto & element : tuple->getColumns())
                bytes += bytesOfRows(*element, begin, end);
            return bytes;
        }

        if (const auto * map = checkAndGetColumn<ColumnMap>(&column))
            return bytesOfRows(map->getNestedColumn(), begin, end);

        size_t bytes = 0;
        for (size_t row = begin; row < end; ++row)
            bytes += column.byteSizeAt(row);
        return bytes;
    }

    size_t bytesOfRow(const IColumn & column, size_t row)
    {
        return bytesOfRows(column, row, row + 1);
    }

    /// The bytes of a row when every row takes the same, else 0.
    size_t bytesOfRowIfFixed(const IColumn & column)
    {
        if (column.isFixedAndContiguous())
            return column.sizeOfValueIfFixed();

        if (const auto * nullable = checkAndGetColumn<ColumnNullable>(&column);
            nullable && nullable->getNestedColumn().isFixedAndContiguous())
            return sizeof(UInt8) + nullable->getNestedColumn().sizeOfValueIfFixed();

        return 0;
    }

    size_t materializedColumnBytes(const IColumn & column, size_t rows);

    /// A `Replicated` column is counted as compact as it is unless it holds a sparse column: the nested one is read
    /// as full, so its rows are counted as the full column, with the indexes.
    size_t materializedFieldBytes(const IColumn & column, size_t rows)
    {
        if (!recursiveHasSparse(column.getPtr()))
            return column.allocatedBytes();
        if (const auto * replicated = checkAndGetColumn<ColumnReplicated>(&column))
        {
            const IColumn & nested = *replicated->getNestedColumn();
            return materializedColumnBytes(nested, nested.size()) + replicated->getIndexesColumn()->allocatedBytes();
        }
        return materializedColumnBytes(column, rows);
    }

    /// The bytes of the rows of a column in the full column a merge copies them into: of a sparse one, its values
    /// and a default row for the rest; of a `Tuple`, field by field.
    size_t materializedColumnBytes(const IColumn & column, size_t rows)
    {
        if (const auto * sparse = checkAndGetColumn<ColumnSparse>(&column))
        {
            const IColumn & values = sparse->getValuesColumn();
            return bytesOfRows(values, 1, values.size()) + (rows - (values.size() - 1)) * bytesOfRow(values, 0);
        }
        size_t bytes = 0;
        for (const auto & field : assert_cast<const ColumnTuple &>(column).getColumns())
            bytes += materializedFieldBytes(*field, rows);
        return bytes;
    }

    size_t materializedChunkBytes(const Chunk & chunk)
    {
        size_t bytes = 0;
        for (const auto & column : chunk.getColumns())
            bytes += materializedFieldBytes(*column, chunk.getNumRows());
        return bytes;
    }
}

size_t MergeSorter::materializedBytesOf(const Chunks & chunks)
{
    size_t bytes = 0;
    for (const auto & chunk : chunks)
        bytes += materializedChunkBytes(chunk);
    return bytes;
}

bool MergeSorter::canCountRowBytes(const Block & header)
{
    for (const auto & column : header)
        if (countingOf(*column.column) == Counting::NotAtAll)
            return false;
    return true;
}

size_t MergeSorter::byteSizeOfMergedRows(
    const Block & header,
    const Chunks & chunks,
    const PositionalSortDescription & description,
    size_t rows,
    size_t max_bytes)
{
    /// Counted as the chunks hold the columns: a column read from a part may be `Sparse` where the header has it plain.
    /// The merge below materializes its sort keys for every buffered row: a sparse or a `Replicated` key keeps the
    /// full threshold.
    VectorWithMemoryTracking<bool> is_sort_key(header.columns(), false);
    for (const auto & column_desc : description)
        is_sort_key[column_desc.column_number] = true;
    for (const auto & chunk : chunks)
        for (size_t position = 0; position < chunk.getNumColumns(); ++position)
        {
            const auto & column = *chunk.getColumns()[position];
            const bool materialized_key
                = is_sort_key[position] && (recursiveHasSparse(column.getPtr()) || column.isReplicated());
            if (materialized_key || countingOf(column) == Counting::NotAtAll)
                return std::numeric_limits<size_t>::max();
        }

    size_t total_rows = 0;
    for (const auto & chunk : chunks)
        total_rows += chunk.getNumRows();

    /// With every column of the same row size, the bytes do not depend on which rows are kept.
    size_t row_bytes = 0;
    bool fixed_size_rows = !chunks.empty();
    for (const auto & column : chunks.front().getColumns())
    {
        const size_t bytes = bytesOfRowIfFixed(*column);
        if (!bytes)
        {
            fixed_size_rows = false;
            break;
        }
        row_bytes += bytes;
    }
    if (fixed_size_rows)
        return std::min(rows, total_rows) * row_bytes;

    /// Over copies of the chunks, the sort keys materialized as by the merge; the columns are shared.
    Chunks inputs;
    inputs.reserve(chunks.size());
    for (const auto & chunk : chunks)
        inputs.emplace_back(chunk.getColumns(), chunk.getNumRows());

    MergeSorter sorter(std::make_shared<const Block>(header), std::move(inputs), description, rows, rows);

    return sorter.queue_variants.callOnBatchVariant(
        [&](auto & queue)
        {
            size_t bytes = 0;
            size_t left = std::min(rows, sorter.total_input_rows);
            while (left && queue.isValid())
            {
                auto [current_ptr, batch_size] = queue.current();
                const auto & current = *current_ptr;
                /// In steps, so that the lookup can stop as soon as its question is answered.
                const size_t batch_rows = std::min({batch_size, left, size_t(64)});
                const size_t first_row = current->getRow();
                for (size_t row = first_row; row < first_row + batch_rows; ++row)
                    for (const auto * column : current->all_columns)
                        bytes += bytesOfRow(*column, row);
                if (bytes > max_bytes)
                    return bytes;
                left -= batch_rows;
                queue.next(batch_rows);
            }
            return bytes;
        });
}

MergeSorter::Source & MergeSorter::sourceOf(size_t cursor, size_t position)
{
    if (sources.empty())
        sources.resize(cursors.size() * source_columns);
    Source & source = sources[cursor * source_columns + source_column_index[position]];
    if (!source.column)
    {
        const IColumn * column = cursors[cursor].all_columns[position];
        /// The rows of the merged column go on reusing the nested ones of a `Replicated` column.
        if (recursiveHasSparse(column->getPtr()) && holdsReplicated(*column))
        {
            source.state = std::make_unique<SparseState>();
            source.state->converted = recursiveRemoveSparse(column->getPtr());
            column = source.state->converted.get();
        }
        source.holds_sparse = recursiveHasSparse(column->getPtr());
        if (const auto * sparse = checkAndGetColumn<ColumnSparse>(column))
        {
            const auto offsets = sparse->getOffsetsData();
            source.cursor
                = {.offsets = offsets.data(), .values = &sparse->getValuesColumn(), .num_offsets = offsets.size()};
            source.plain_sparse = true;
        }
        else if (source.holds_sparse && !source.state)
            source.state = std::make_unique<SparseState>();
        source.column = column;
    }
    return source;
}

template <MergeSorter::Mode merge_mode, typename TSortingQueue>
Chunk MergeSorter::mergeBatchImpl(TSortingQueue & queue)
{
    MutableColumns merged_columns = createMergedColumns();

    /// Reserve the whole block: `MergeSortingTransform::remerge` keeps merged blocks and judges itself by their allocated bytes.
    /// Reserve at most one output block because reserved capacity counts toward tracked memory.
    size_t size_to_reserve = std::min({total_input_rows, max_merged_block_size, max_reserved_rows});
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
        size_t cursor = 0;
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
            /// The runs of a column without a sparse one go in one call, the default rows of a sparse one too.
            const bool has_sources = source_column_index[position] != NO_SOURCES;
            size_t first_full = 0;
            size_t defaults = 0;
            auto insert_full_runs = [&](size_t last_full)
            {
                if (last_full == first_full)
                    return;
                insertDefaults(*merged_columns[position], defaults);
                for (size_t i = first_full; i < last_full; ++i)
                {
                    const auto & run = other_columns_runs[i];
                    other_column_ranges[i - first_full] = {
                        .column = has_sources ? sourceOf(run.cursor, position).column : cursors[run.cursor].all_columns[position],
                        .start = run.start,
                        .length = run.length};
                }
                merged_columns[position]->insertRangesFrom({other_column_ranges.data(), last_full - first_full});
            };
            for (size_t i = 0; i < num_other_columns_runs; ++i)
            {
                const auto & run = other_columns_runs[i];
                if (!has_sources)
                    continue;
                auto & source = sourceOf(run.cursor, position);
                if (!source.holds_sparse)
                    continue;
                insert_full_runs(i);
                first_full = i + 1;
                insertRowsFromSource(*merged_columns[position], source, run.start, run.length, defaults);
            }
            insert_full_runs(num_other_columns_runs);
            insertDefaults(*merged_columns[position], defaults);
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
                    insertDenseRows(*merged_columns[position], *current->all_columns[position], row, rows_to_insert);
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
                    const size_t cursor_index = static_cast<size_t>(current.impl - cursors.data());
                    other_columns_runs[num_other_columns_runs] = {
                        .cursor = cursor_index, .start = row, .length = rows_to_insert};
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
        /// The copies a source made of its input go with it: the last output is processed while the merge is alive.
        sources.clear();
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
        /// Full, as the rows are materialized as they are inserted; of a `Replicated` column kept sparse, as cloned.
        if (!nested_stays_sparse[i] && recursiveHasSparse(merged_columns[i]->getPtr()))
            merged_columns[i] = IColumn::mutate(recursiveRemoveSparse(merged_columns[i]->getPtr()));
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
