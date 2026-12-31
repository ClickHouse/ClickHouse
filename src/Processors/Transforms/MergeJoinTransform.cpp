#include <algorithm>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/iota.h>
#include <cstddef>
#include <cstring>
#include <limits>
#include <memory>
#include <optional>
#include <ranges>
#include <span>
#include <vector>

#include <base/arithmeticOverflow.h>
#include <base/defines.h>
#include <base/types.h>
#include <base/unaligned.h>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/IColumn.h>
#include <Columns/findEqualRangeEndAssumeSorted.h>
#include <Core/Defines.h>
#include <Core/SortCursor.h>
#include <Core/SortDescription.h>
#include <Columns/ColumnSparse.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/FullSortingMergeJoin.h>
#include <Interpreters/JoinParameters.h>
#include <Processors/Chunk.h>
#include <Processors/Port.h>
#include <Processors/Transforms/MergeJoinTransform.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Whether two keys are equal if and only if their values are bytewise equal.
bool equalKeysHaveEqualBytes(const Block & header, const VectorWithMemoryTracking<size_t> & key_positions)
{
    return std::ranges::all_of(key_positions, [&](size_t position)
    {
        auto type = recursiveRemoveLowCardinality(header.getByPosition(position).type);
        return !type->isNullable() && !WhichDataType(type).isFloat() && type->isValueUnambiguouslyRepresentedInContiguousMemoryRegion();
    });
}

FullMergeJoinCursor createCursor(const JoinClauseSpec & clause, JoinTableSide side, JoinStrictness strictness, const Block & header)
{
    VectorWithMemoryTracking<size_t> indices;
    indices.reserve(clause.keys.size());
    for (const auto & key : clause.keys)
        indices.emplace_back(side == JoinTableSide::Left ? key.left : key.right);
    const bool compare_by_bytes = strictness == JoinStrictness::All && equalKeysHaveEqualBytes(header, indices);
    return FullMergeJoinCursor(std::move(indices), strictness == JoinStrictness::Asof, compare_by_bytes);
}


template <typename T>
int nullableCompareAt(const T & left_column, std::optional<NullMapView> left_null_map,
                      const T & right_column, std::optional<NullMapView> right_null_map,
                      size_t lpos, size_t rpos, int null_direction_hint)
{
    if (left_null_map && (*left_null_map)[lpos])
        return null_direction_hint;

    if (right_null_map && (*right_null_map)[rpos])
        return -null_direction_hint;

    return left_column.compareAt(lpos, rpos, right_column, null_direction_hint);
}

std::optional<NullMapView> getNullMapData(const ColumnPtr & column)
{
    if (!column)
        return std::nullopt;
    return assert_cast<const ColumnUInt8 &>(*column).getData();
}

template <typename TCursor>
int ALWAYS_INLINE compareCursors(const TCursor & lhs, size_t lpos,
                                 const TCursor & rhs, size_t rpos,
                                 int null_direction_hint, size_t from_key = 0)
{
    chassert(lhs.sort_columns.size() == rhs.sort_columns.size());
    size_t key_length = lhs.sort_columns.size();
    for (size_t i = from_key; i < key_length; ++i)
    {
        const auto & left_column = *lhs.sort_columns[i];
        const auto & right_column = *rhs.sort_columns[i];

        int cmp = 0;
        if constexpr (TCursor::has_null_maps)
            cmp = nullableCompareAt(left_column, getNullMapData(lhs.null_maps[i]), right_column, getNullMapData(rhs.null_maps[i]), lpos, rpos, null_direction_hint);
        else
            cmp = left_column.compareAt(lpos, rpos, right_column, null_direction_hint);

        if (cmp != 0)
            return cmp;
    }
    return 0;
}

template <typename TCursor>
int ALWAYS_INLINE compareCursors(const TCursor & lhs, const TCursor & rhs, int null_direction_hint)
{
    return compareCursors(lhs, lhs.getRow(), rhs, rhs.getRow(), null_direction_hint);
}

struct FirstKeyCompare
{
    /// Comparison of the first key columns of the current rows.
    int cmp = 0;
    /// Number of rows of the lesser side known to be less than the other side's current row
    /// (0 when the run was not tracked: a NULL row, or the first key columns are equal).
    size_t track = 0;
};

/// Compares only the first key column of the current rows. A nonzero result decides the whole
/// tuple comparison regardless of the remaining key columns, and the run of lesser rows on the
/// lesser side (a prefix of the sorted block) can be skipped at once (see skipTracked).
FirstKeyCompare ALWAYS_INLINE trackCursorsFirstKey(const FullMergeJoinCursor & lhs, const FullMergeJoinCursor & rhs, int null_direction_hint)
{
    const size_t lpos = lhs.getRow();
    const size_t rpos = rhs.getRow();
    const IColumn & left_column = *lhs.sort_columns.front();
    const IColumn & right_column = *rhs.sort_columns.front();
    const auto left_null_map = getNullMapData(lhs.null_maps.front());
    const auto right_null_map = getNullMapData(rhs.null_maps.front());

    /// Rows with NULL in the first key column are ordered by the null map, not by the values
    /// of the nested column; their runs are skipped by nextDistinct.
    if (left_null_map && (*left_null_map)[lpos])
        return {null_direction_hint, 0};
    if (right_null_map && (*right_null_map)[rpos])
        return {-null_direction_hint, 0};

    /// A single virtual call fuses the comparison and the run search.
    if (!left_null_map && !right_null_map)
    {
        Int64 track = left_column.compareTrackAt(lpos, rpos, right_column, null_direction_hint);
        if (track < 0)
            return {-1, static_cast<size_t>(-track)};
        if (track > 0)
            return {1, static_cast<size_t>(track)};
        return {0, 0};
    }

    /// With a nullable first key column the values of the nested column at NULL positions are
    /// unspecified and break the sortedness compareTrackAt relies on, so the run search checks
    /// the null map in the predicate (NULL rows sort to the block edge and never satisfy it).
    int cmp = left_column.compareAt(lpos, rpos, right_column, null_direction_hint);
    if (cmp == 0)
        return {0, 0};

    const IColumn & column = cmp < 0 ? left_column : right_column;
    const IColumn & other = cmp < 0 ? right_column : left_column;
    const size_t pos = cmp < 0 ? lpos : rpos;
    const size_t other_pos = cmp < 0 ? rpos : lpos;
    const size_t rows = cmp < 0 ? lhs.rows : rhs.rows;
    const auto & null_map = cmp < 0 ? left_null_map : right_null_map;

    auto is_less = [&](size_t row)
    {
        return (!null_map || !(*null_map)[row])
            && column.compareAt(row, other_pos, other, null_direction_hint) < 0;
    };

    /// Resolve a run of length one with a single comparison before paying the run-search setup cost.
    size_t run_end = 0;
    if (pos + 1 >= rows || !is_less(pos + 1))
        run_end = pos + 1;
    else
    {
        /// Every probe is a virtual compareAt call, which is expensive, so keep the linear probe short.
        static constexpr size_t linear_probe = 8;
        run_end = findEqualRangeEndAssumeSorted(pos + 1, rows, linear_probe, is_less);
    }
    return {cmp, run_end - pos};
}


int compareAsofCursors(const FullMergeJoinCursor & lhs, const FullMergeJoinCursor & rhs, int null_direction_hint)
{
    return nullableCompareAt(
        *lhs.asof_column, getNullMapData(lhs.null_maps.back()),
        *rhs.asof_column, getNullMapData(rhs.null_maps.back()),
        lhs.getRow(), rhs.getRow(), null_direction_hint);
}

bool ALWAYS_INLINE totallyLess(FullMergeJoinCursor & lhs, FullMergeJoinCursor & rhs, int null_direction_hint)
{
    /// The last row of left cursor is less than the current row of the right cursor.
    int cmp = compareCursors(lhs, lhs.rows - 1, rhs, rhs.getRow(), null_direction_hint);
    return cmp < 0;
}

int ALWAYS_INLINE totallyCompare(FullMergeJoinCursor & lhs, FullMergeJoinCursor & rhs, int null_direction_hint)
{
    if (totallyLess(lhs, rhs, null_direction_hint))
        return -1;
    if (totallyLess(rhs, lhs, null_direction_hint))
        return 1;
    return 0;
}

ColumnPtr indexColumn(const ColumnPtr & column, const DataTypePtr & type, PaddedSpan<const UInt64> indices)
{
    /// Runs of at least this many rows are inserted with one call, shorter runs row by row.
    static constexpr size_t min_run = 8;

    /// Repeated and consecutive rows of columns with `LowCardinality` inside are inserted row by row.
    bool has_low_cardinality = column->lowCardinality();
    column->forEachSubcolumnRecursively([&](const IColumn & subcolumn) { has_low_cardinality |= subcolumn.lowCardinality(); });
    const size_t min_run_of_rows = has_low_cardinality ? std::numeric_limits<size_t>::max() : min_run;

    auto new_col = column->cloneEmpty();
    new_col->reserve(indices.size());
    const size_t rows = column->size();
    const size_t count = indices.size();
    for (size_t i = 0; i < count;)
    {
        const UInt64 idx = indices[i];
        size_t j = i + 1;
        /// Rows where a default should be inserted have index == size. Fill them through the
        /// data type: types whose default is not all-zero (e.g. Enum, whose default is the
        /// first member) must not get a raw zero. Every non-joined-row fill in this file goes
        /// through the data type for the same reason.
        if (idx >= rows)
        {
            while (j < count && indices[j] >= rows)
                ++j;
            if (j - i >= min_run)
            {
                type->insertManyDefaultsInto(*new_col, j - i);
            }
            else
            {
                for (size_t k = i; k < j; ++k)
                    type->insertDefaultInto(*new_col);
            }
        }
        else if (j < count && indices[j] == idx)
        {
            while (j < count && indices[j] == idx)
                ++j;
            if (j - i >= min_run_of_rows)
            {
                new_col->insertManyFrom(*column, idx, j - i);
            }
            else
            {
                for (size_t k = i; k < j; ++k)
                    new_col->insertFrom(*column, idx);
            }
        }
        else
        {
            while (j < count && indices[j] == indices[j - 1] + 1 && indices[j] < rows)
                ++j;
            if (j - i >= min_run_of_rows)
            {
                new_col->insertRangeFrom(*column, idx, j - i);
            }
            else
            {
                for (size_t k = i; k < j; ++k)
                    new_col->insertFrom(*column, indices[k]);
            }
        }
        i = j;
    }
    return new_col;
}

Columns indexColumns(const Columns & columns, const DataTypes & types, PaddedSpan<const UInt64> indices)
{
    Columns new_columns;
    new_columns.reserve(columns.size());
    for (size_t i = 0; i < columns.size(); ++i)
        new_columns.emplace_back(indexColumn(columns[i], types[i], indices));
    return new_columns;
}

bool ALWAYS_INLINE valuesEqual(const char * lhs, const char * rhs, size_t value_size)
{
    if (value_size == sizeof(UInt64))
        return unalignedLoad<UInt64>(lhs) == unalignedLoad<UInt64>(rhs);
    return memcmp(lhs, rhs, value_size) == 0;
}

/// The number of leading values that are bytewise equal in two arrays of `count` values of `value_size` bytes.
size_t equalPrefixLength(const char * lhs, const char * rhs, size_t value_size, size_t count)
{
    static constexpr size_t values_per_block = 64;
    size_t i = 0;
    while (i < count)
    {
        const size_t block = std::min(values_per_block, count - i);
        if (memcmp(lhs + i * value_size, rhs + i * value_size, block * value_size) != 0)
            break;
        i += block;
    }
    while (i < count && valuesEqual(lhs + i * value_size, rhs + i * value_size, value_size))
        ++i;
    return i;
}

/// The number of leading values of the array in which every value differs from the previous one.
template <size_t value_size>
size_t distinctPrefixLengthImpl(const char * data, size_t count)
{
    for (size_t i = 1; i < count; ++i)
        if (memcmp(data + i * value_size, data + (i - 1) * value_size, value_size) == 0)
            return i;
    return count;
}

size_t distinctPrefixLength(const char * data, size_t value_size, size_t count)
{
    switch (value_size)
    {
        case 1: return distinctPrefixLengthImpl<1>(data, count);
        case 2: return distinctPrefixLengthImpl<2>(data, count);
        case 4: return distinctPrefixLengthImpl<4>(data, count);
        case 8: return distinctPrefixLengthImpl<8>(data, count);
        case 16: return distinctPrefixLengthImpl<16>(data, count);
        case 32: return distinctPrefixLengthImpl<32>(data, count);
        default: break;
    }
    for (size_t i = 1; i < count; ++i)
        if (memcmp(data + i * value_size, data + (i - 1) * value_size, value_size) == 0)
            return i;
    return count;
}

/// For cursors at an equal key, the number of rows W from the current positions such that, for every m < W,
/// the keys of all inputs are bytewise equal and, for m >= 1, differ from the keys at m - 1. Rows 0 .. W-2
/// are then single matching rows in every input. Returns 0 when the keys are not compared by bytes.
size_t alignedUniqueRun(const FullMergeJoinCursor & first, std::span<const FullMergeJoinCursor> others, size_t limit)
{
    const size_t num_keys = first.fixed_keys.size();
    if (num_keys == 0)
        return 0;

    limit = std::min(limit, first.rowsLeft());
    for (const auto & other : others)
    {
        limit = std::min(limit, other.rowsLeft());
        if (!first.canCompareByBytes(other))
            return 0;
    }

    auto key_data = [](const FullMergeJoinCursor & cursor, size_t k, size_t row)
    {
        const auto & key = cursor.fixed_keys[k];
        return key.data + (cursor.getRow() + row) * key.value_size;
    };

    auto differs_from_previous = [&](size_t row)
    {
        for (size_t k = 0; k < num_keys; ++k)
        {
            const size_t value_size = first.fixed_keys[k].value_size;
            const char * data = key_data(first, k, row);
            if (!valuesEqual(data, data - value_size, value_size))
                return true;
        }
        return false;
    };

    if (limit < 2)
        return limit;

    /// Repeated keys often start at the current row, no other input has to be compared then.
    if (!differs_from_previous(1))
        return 1;

    /// One input can match to the end of the block while another ends the run early: windows keep the work linear in the run.
    static constexpr size_t first_window = 64;
    size_t run = 1;
    for (size_t window = first_window; run < limit; window *= 2)
    {
        const size_t window_rows = std::min(window, limit - run);
        size_t rows = window_rows;
        for (size_t i = 0; i < others.size() && rows > 0; ++i)
            for (size_t k = 0; k < num_keys && rows > 0; ++k)
                rows = equalPrefixLength(key_data(others[i], k, run), key_data(first, k, run), first.fixed_keys[k].value_size, rows);

        if (num_keys == 1)
        {
            rows = distinctPrefixLength(key_data(first, 0, run - 1), first.fixed_keys[0].value_size, rows + 1) - 1;
        }
        else
        {
            size_t distinct_rows = 0;
            while (distinct_rows < rows && differs_from_previous(run + distinct_rows))
                ++distinct_rows;
            rows = distinct_rows;
        }

        run += rows;
        if (rows < window_rows)
            break;
    }

    chassert(run == 1 || compareCursors(first, first.getRow(), first, first.getRow() + run - 1, /*null_direction_hint=*/ 1) < 0);
    return run;
}

size_t ALWAYS_INLINE nextDistinct(FullMergeJoinCursor & impl)
{
    chassert(impl.isValid());
    const size_t start_pos = impl.getRow();

    /// Find the end of the run of rows that share the same (multi-column) key, starting at start_pos.
    const size_t run_end = impl.key_runs.findRunEnd(
        start_pos,
        impl.rows,
        [&](size_t i, size_t from, size_t bound)
        {
            const auto nm = getNullMapData(impl.null_maps[i]);
            const bool ref_is_null = nm && (*nm)[from] != 0;

            size_t column_run_end = bound;
            if (nm)
                column_run_end
                    = findEqualRangeEndAssumeSorted(from, column_run_end, 16, [&](size_t row) { return ((*nm)[row] != 0) == ref_is_null; });

            if (!ref_is_null)
                column_run_end = impl.sort_columns[i]->getEqualRangeEndAssumeSorted(from, column_run_end, 1);

            return column_run_end;
        });
    impl.pos = run_end;
    return run_end - start_pos;
}

/// Lookup the equal range of the cursor, without moving the cursor
/// Needed for EXPLAIN ANALYZE to compute the matches
size_t ALWAYS_INLINE countMatchedRowsAheadIfNeeded(FullMergeJoinCursor & cursor, const JoinKeyRow & row_to_compare, bool collect_matches)
{
    if (!collect_matches || !row_to_compare.equals(cursor))
        return 0;
    size_t start = cursor.pos;
    size_t len = nextDistinct(cursor);
    cursor.pos = start;
    return len;
}

/// Is used to compute the length of equal range between chunks
/// Needed for EXPLAIN ANALYZE to ocmpute the matches
size_t ALWAYS_INLINE consumeEqualRange(FullMergeJoinCursor & cursor, const JoinKeyRow & matched_range, size_t & matched_rows)
{
    const bool matched = matched_range.equals(cursor);
    const size_t length = nextDistinct(cursor);
    if (matched)
        matched_rows += length;
    return length;
}

/// Advances the cursor past the tracked run of lesser rows (see trackCursorsFirstKey); when the
/// run was not tracked, skips the run of equal keys. Returns the number of rows skipped.
size_t ALWAYS_INLINE skipTracked(FullMergeJoinCursor & cursor, size_t tracked_rows)
{
    if (tracked_rows == 0)
        return nextDistinct(cursor);
    cursor.pos += tracked_rows;
    return tracked_rows;
}

ColumnPtr replicateRow(const IColumn & column, size_t num)
{
    MutableColumnPtr res = column.cloneEmpty();
    res->insertManyFrom(column, 0, num);
    return res;
}

template <typename TColumns>
void copyColumnsResized(const TColumns & cols, size_t start, size_t size, Chunk & result_chunk)
{
    for (const auto & col : cols)
    {
        if (col->empty())
        {
            /// add defaults
            result_chunk.addColumn(col->cloneResized(size));
        }
        else if (col->size() == 1)
        {
            /// copy same row n times
            result_chunk.addColumn(replicateRow(*col, size));
        }
        else
        {
            /// cut column
            chassert(start + size <= col->size());
            result_chunk.addColumn(col->cut(start, size));
        }
    }
}

Chunk copyChunkResized(const Chunk & lhs, const Chunk & rhs, size_t start, size_t num_rows)
{
    Chunk result;
    copyColumnsResized(lhs.getColumns(), start, num_rows, result);
    copyColumnsResized(rhs.getColumns(), start, num_rows, result);
    return result;
}

Chunk getRowFromChunk(const Chunk & chunk, size_t pos)
{
    Chunk result;
    copyColumnsResized(chunk.getColumns(), pos, 1, result);
    return result;
}

void inline addRange(PaddedPODArray<UInt64> & values, UInt64 start, UInt64 end)
{
    chassert(end > start);
    for (UInt64 i = start; i < end; ++i)
        values.push_back(i);
}

void inline addMany(PaddedPODArray<UInt64> & values, UInt64 value, size_t num)
{
    if (num == 1)
        values.push_back(value);
    else
        values.resize_fill(values.size() + num, value);
}

/// A cheap check whether a run of at least three matching unique keys starts at two equal keys that have one row each:
/// the next two keys must be equal on both sides too and differ from each other. The last key column changes most often,
/// it is compared first.
class UniqueRunProbe
{
public:
    UniqueRunProbe(const FullMergeJoinCursor & left_cursor_, const FullMergeJoinCursor & right_cursor_)
        : left_cursor(left_cursor_)
        , right_cursor(right_cursor_)
    {
        if (!left_cursor.canCompareByBytes(right_cursor) || left_cursor.rows <= rows_ahead || right_cursor.rows <= rows_ahead)
            return;
        num_other_keys = left_cursor.fixed_keys.size() - 1;
        value_size = left_cursor.fixed_keys.back().value_size;
        left_ahead = left_cursor.fixed_keys.back().data + rows_ahead * value_size;
        right_ahead = right_cursor.fixed_keys.back().data + rows_ahead * value_size;
        left_end = left_cursor.rows - rows_ahead;
        right_end = right_cursor.rows - rows_ahead;
    }

    [[nodiscard]] bool ALWAYS_INLINE mayStartAt(size_t lpos, size_t rpos) const
    {
        if (lpos >= left_end || rpos >= right_end)
            return false;
        const char * left = left_ahead + lpos * value_size;
        const char * right = right_ahead + rpos * value_size;
        if (!valuesEqual(left, right, value_size) || !valuesEqual(left - value_size, right - value_size, value_size))
            return false;
        if (num_other_keys != 0
            && (!otherKeysEqual(left_cursor, lpos + rows_ahead, right_cursor, rpos + rows_ahead)
                || !otherKeysEqual(left_cursor, lpos + 1, right_cursor, rpos + 1)))
            return false;
        return !valuesEqual(left, left - value_size, value_size)
            || (num_other_keys != 0 && !otherKeysEqual(left_cursor, lpos + rows_ahead, left_cursor, lpos + 1));
    }

private:
    [[nodiscard]] bool otherKeysEqual(const FullMergeJoinCursor & lhs, size_t lhs_row, const FullMergeJoinCursor & rhs, size_t rhs_row) const
    {
        for (size_t k = 0; k < num_other_keys; ++k)
        {
            const auto & lhs_key = lhs.fixed_keys[k];
            const auto & rhs_key = rhs.fixed_keys[k];
            if (!valuesEqual(lhs_key.data + lhs_row * lhs_key.value_size, rhs_key.data + rhs_row * rhs_key.value_size, lhs_key.value_size))
                return false;
        }
        return true;
    }

    /// To find a run of two keys costs more than it saves.
    static constexpr size_t rows_ahead = 2;

    const FullMergeJoinCursor & left_cursor;
    const FullMergeJoinCursor & right_cursor;
    size_t num_other_keys = 0;
    size_t value_size = 0;
    const char * left_ahead = nullptr;
    const char * right_ahead = nullptr;
    size_t left_end = 0;
    size_t right_end = 0;
};

/// Moves the cursors to the last row of the run of matching unique keys that starts at the current rows, and appends
/// the rows before it. Returns their number.
NO_INLINE size_t appendAlignedUniqueRun(
    FullMergeJoinCursor & left_cursor,
    FullMergeJoinCursor & right_cursor,
    size_t max_block_size,
    PaddedPODArray<UInt64> & left_map,
    PaddedPODArray<UInt64> & right_map)
{
    const size_t limit = max_block_size
        ? max_block_size - std::min(max_block_size, std::max(left_map.size(), right_map.size()))
        : left_cursor.rowsLeft();
    const size_t run = alignedUniqueRun(left_cursor, std::span(&right_cursor, 1), limit);
    if (run <= 1)
        return 0;

    const size_t rows = run - 1;
    auto append = [rows](PaddedPODArray<UInt64> & map, FullMergeJoinCursor & cursor)
    {
        const size_t old_size = map.size();
        map.resize(old_size + rows);
        iota<UInt64>(map.data() + old_size, rows, cursor.pos);
        cursor.pos += rows;
    };
    append(left_map, left_cursor);
    append(right_map, right_cursor);
    return rows;
}

}

JoinKeyRow::JoinKeyRow(const FullMergeJoinCursor & cursor, size_t pos)
{
    bool is_null = std::ranges::any_of(cursor.null_maps | std::views::transform(getNullMapData), [pos](const std::optional<NullMapView> & nm) { return nm && (*nm)[pos]; });
    if (is_null)
        return;

    row.reserve(cursor.sort_columns.size());
    for (const auto & col : cursor.sort_columns)
    {
        auto new_col = col->cloneEmpty();
        new_col->insertFrom(*col, pos);
        row.push_back(std::move(new_col));
    }

    if (cursor.asof_column)
    {
        auto new_col = cursor.asof_column->cloneEmpty();
        new_col->insertFrom(*cursor.asof_column, pos);
        row.push_back(std::move(new_col));
    }
}

void JoinKeyRow::reset()
{
    row.clear();
}

bool JoinKeyRow::equals(const FullMergeJoinCursor & cursor) const
{
    if (row.empty())
        return false;

    size_t pos = cursor.getRow();
    if (std::ranges::any_of(cursor.null_maps | std::views::transform(getNullMapData), [pos](const std::optional<NullMapView> & nm) { return nm && (*nm)[pos]; }))
        return false;

    for (size_t i = 0; i < cursor.sort_columns.size(); ++i)
    {
        int cmp = row[i]->compareAt(0, pos, *cursor.sort_columns[i], 1);
        if (cmp != 0)
            return false;
    }
    return true;
}

bool JoinKeyRow::asofMatch(const FullMergeJoinCursor & cursor, ASOFJoinInequality asof_inequality) const
{
    if (!equals(cursor))
        return false;

    chassert(row.size() == cursor.sort_columns.size() + 1);
    chassert(cursor.asof_column);

    const auto & asof_row = row.back();
    int cmp = cursor.asof_column->compareAt(cursor.getRow(), 0, *asof_row, 1);

    return (asof_inequality == ASOFJoinInequality::Less && cmp < 0)
        || (asof_inequality == ASOFJoinInequality::LessOrEquals && cmp <= 0)
        || (asof_inequality == ASOFJoinInequality::Greater && cmp > 0)
        || (asof_inequality == ASOFJoinInequality::GreaterOrEquals && cmp >= 0);
}

void AnyJoinState::set(size_t source_num, const FullMergeJoinCursor & cursor)
{
    chassert(cursor.rows);
    keys[source_num] = JoinKeyRow(cursor, cursor.rows - 1);
}

void AnyJoinState::reset(size_t source_num)
{
    keys[source_num].reset();
    value.clear();
}

void AnyJoinState::setValue(Chunk value_)
{
    value = std::move(value_);
}

bool AnyJoinState::empty() const { return keys[0].row.empty() && keys[1].row.empty(); }


void AsofJoinState::set(const FullMergeJoinCursor & rcursor, size_t rpos)
{
    key = JoinKeyRow(rcursor, rpos);
    value = rcursor.getCurrent().clone();
    value_row = rpos;
}

void AsofJoinState::reset()
{
    key.reset();
    value.clear();
}

FullMergeJoinCursor::FullMergeJoinCursor(VectorWithMemoryTracking<size_t> key_indices_, bool is_asof_, bool equal_keys_have_equal_bytes_)
    : key_indices(std::move(key_indices_))
    , is_asof(is_asof_)
    , equal_keys_have_equal_bytes(equal_keys_have_equal_bytes_)
{
    if (key_indices.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Got empty sort description for FullMergeJoinCursor");
}

const Chunk & FullMergeJoinCursor::getCurrent() const
{
    return current_chunk;
}

void FullMergeJoinCursor::setChunk(Chunk && chunk)
{
    chassert(!received_all_blocks || !chunk);
    chassert(!isValid() || !chunk);

    // should match the structure of sample_block (after materialization)
    convertToFullIfConst(chunk);
    removeSpecialColumnRepresentations(chunk);
    current_chunk = std::move(chunk);
    pos = 0;
    rows = current_chunk.getNumRows();
    sort_columns.clear();
    null_maps.clear();
    fixed_keys.clear();
    key_runs.reset(0);
    asof_column = nullptr;

    if (!current_chunk)
        return;

    const auto & all_columns = current_chunk.getColumns();
    for (size_t i : key_indices)
    {
        auto column = all_columns.at(i);
        column = column->convertToFullColumnIfLowCardinality();
        ColumnPtr null_map = nullptr;
        if (const auto * column_nullable = checkAndGetColumn<ColumnNullable>(column.get()))
        {
            null_map = column_nullable->tryGetNullMapColumnPtr();
            column = column_nullable->getNestedColumnPtr();
        }
        null_maps.push_back(std::move(null_map));
        sort_columns.push_back(std::move(column));
    }

    if (is_asof)
    {
        asof_column = std::move(sort_columns.back());
        sort_columns.pop_back();
    }

    key_runs.reset(sort_columns.size());

    if (equal_keys_have_equal_bytes
        && std::ranges::all_of(sort_columns, [](const ColumnPtr & column) { return column->isFixedAndContiguous(); }))
    {
        for (const auto & column : sort_columns)
        {
            auto & key = fixed_keys.emplace_back();
            key.data = column->getRawData().data();
            key.value_size = column->sizeOfValueIfFixed();
        }
    }
}

bool FullMergeJoinCursor::canCompareByBytes(const FullMergeJoinCursor & other) const
{
    return !fixed_keys.empty() && std::ranges::equal(fixed_keys, other.fixed_keys, {}, &FixedKey::value_size, &FixedKey::value_size);
}

bool FullMergeJoinCursor::fullyCompleted() const
{
    return !isValid() && received_all_blocks;
}

/// clang-tidy-21 false positive, loses track during the brace-initialization of the std::array.
/// error: Potential leak of memory pointed to by field '__value_' [clang-analyzer-cplusplus.NewDeleteLeaks,-warnings-as-errors]
/// NOLINTBEGIN(clang-analyzer-cplusplus.NewDeleteLeaks)
MergeJoinAlgorithm::MergeJoinAlgorithm(
    JoinKind kind_,
    JoinStrictness strictness_,
    const JoinClauseSpec & clause_,
    SharedHeaders & input_headers_,
    size_t max_block_size_,
    JoinAnalyzeMode analyze_mode_)
    : input_headers(input_headers_)
    , kind(kind_)
    , strictness(strictness_)
    , analyze_mode(analyze_mode_)
    , max_block_size(max_block_size_)
    , log(getLogger("MergeJoinAlgorithm"))
{
    if (input_headers.size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeJoinAlgorithm requires exactly two inputs");

    if (strictness != JoinStrictness::Any && strictness != JoinStrictness::All && strictness != JoinStrictness::Asof)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "MergeJoinAlgorithm is not implemented for strictness {}", strictness);

    if (strictness == JoinStrictness::Asof)
    {
        if (kind != JoinKind::Left && kind != JoinKind::Inner)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "MergeJoinAlgorithm does not implement ASOF {} join", kind);
    }

    if (!isInner(kind) && !isLeft(kind) && !isRight(kind) && !isFull(kind))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "MergeJoinAlgorithm is not implemented for kind {}", kind);

    cursors = std::array<FullMergeJoinCursor, 2>{
        createCursor(clause_, JoinTableSide::Left, strictness, *input_headers[0]),
        createCursor(clause_, JoinTableSide::Right, strictness, *input_headers[1]),
    };
}
/// NOLINTEND(clang-analyzer-cplusplus.NewDeleteLeaks)

MergeJoinAlgorithm::MergeJoinAlgorithm(
    JoinPtr join_ptr,
    SharedHeaders & input_headers_,
    size_t max_block_size_)
    : MergeJoinAlgorithm(
        join_ptr->getJoinSpec().kind,
        join_ptr->getJoinSpec().strictness,
        join_ptr->getJoinSpec().getOnlyClause(),
        input_headers_,
        max_block_size_,
        join_ptr->getParameters().settings.join_analyze_mode)
{
    /// This algorithm matches rows on the equality keys (plus the `ASOF` inequality) only, so a
    /// mixed `ON` condition reaching here would be dropped instead of applied.
    if (join_ptr->getJoinSpec().mixed)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "MergeJoinAlgorithm cannot evaluate a mixed JOIN ON condition");

    const auto * smj_ptr = typeid_cast<const FullSortingMergeJoin *>(join_ptr.get());
    if (smj_ptr)
        null_direction_hint = smj_ptr->getNullDirection();

    if (strictness == JoinStrictness::Asof)
        setAsofInequality(join_ptr->getJoinSpec().asof);
}

void MergeJoinAlgorithm::setAsofInequality(ASOFJoinInequality asof_inequality_)
{
    if (strictness != JoinStrictness::Asof)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "setAsofInequality is only supported for ASOF joins");

    if (asof_inequality_ == ASOFJoinInequality::None)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ASOF inequality cannot be None");

    asof_inequality = asof_inequality_;
}

void MergeJoinAlgorithm::logElapsed(double seconds)
{
    LOG_TRACE(log,
        "Finished pocessing in {:.3f} seconds"
        ", left: {} blocks, {} rows; right: {} blocks, {} rows"
        ", max blocks loaded to memory: {}",
        seconds, stat.num_blocks[0], stat.num_rows[0], stat.num_blocks[1], stat.num_rows[1],
        stat.max_blocks_loaded);
}

IMergingAlgorithm::MergedStats MergeJoinAlgorithm::getMergedStats() const
{
    return
    {
        .bytes = stat.num_bytes[0] + stat.num_bytes[1],
        .rows = stat.num_rows[0] + stat.num_rows[1],
        .blocks = stat.num_blocks[0] + stat.num_blocks[1],
    };
}

void MergeJoinAlgorithm::initialize(Inputs inputs)
{
    if (inputs.size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Two inputs are required, got {}", inputs.size());

    for (size_t i = 0; i < inputs.size(); ++i)
    {
        consume(inputs[i], i);
    }
}

void MergeJoinAlgorithm::consume(Input & input, size_t source_num)
{
    if (input.skip_last_row)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "skip_last_row is not supported");

    if (input.permutation)
        throw DB::Exception(ErrorCodes::NOT_IMPLEMENTED, "permutation is not supported");

    if (input.chunk)
    {
        stat.num_blocks[source_num] += 1;
        stat.num_rows[source_num] += input.chunk.getNumRows();
        stat.num_bytes[source_num] += input.chunk.allocatedBytes();
    }

    if (!input.chunk)
        cursors[source_num].setCompleted();
    cursors[source_num].setChunk(std::move(input.chunk));
}

template <JoinKind kind>
struct AllJoinImpl
{
    constexpr static bool enabled = isInner(kind) || isLeft(kind) || isRight(kind) || isFull(kind);

    static void join(FullMergeJoinCursor & left_cursor,
                     FullMergeJoinCursor & right_cursor,
                     size_t max_block_size,
                     PaddedPODArray<UInt64> & left_map,
                     PaddedPODArray<UInt64> & right_map,
                     std::unique_ptr<AllJoinState> & state,
                     int null_direction_hint,
                     MatchedRows & matched_rows)
    {
        right_map.clear();
        right_map.reserve(max_block_size);
        left_map.clear();
        left_map.reserve(max_block_size);

        size_t rpos = std::numeric_limits<size_t>::max();
        size_t lpos = std::numeric_limits<size_t>::max();
        int cmp = 0;
        chassert(left_cursor.isValid() && right_cursor.isValid());
        size_t matched_left = 0;
        size_t matched_right = 0;
        const UniqueRunProbe unique_run_probe(left_cursor, right_cursor);
        while (left_cursor.isValid() && right_cursor.isValid())
        {
            lpos = left_cursor.getRow();
            rpos = right_cursor.getRow();

            /// Compare the first key column once: a nonzero result decides the whole tuple
            /// comparison and carries the run of lesser rows that can be skipped at once.
            FirstKeyCompare first_key = trackCursorsFirstKey(left_cursor, right_cursor, null_direction_hint);
            cmp = first_key.cmp != 0 ? first_key.cmp : compareCursors(left_cursor, lpos, right_cursor, rpos, null_direction_hint, /*from_key=*/ 1);

            if (cmp == 0)
            {
                size_t lnum = nextDistinct(left_cursor);
                size_t rnum = nextDistinct(right_cursor);
                if (lnum == 1 && rnum == 1 && unique_run_probe.mayStartAt(lpos, rpos))
                {
                    /// Take all rows of the run but the last one, which may have equal rows after it.
                    left_cursor.pos = lpos;
                    right_cursor.pos = rpos;
                    size_t rows = appendAlignedUniqueRun(left_cursor, right_cursor, max_block_size, left_map, right_map);
                    matched_left += rows;
                    matched_right += rows;
                    lpos += rows;
                    rpos += rows;
                    lnum = nextDistinct(left_cursor);
                    rnum = nextDistinct(right_cursor);
                }
                matched_left += lnum;
                matched_right += rnum;
                bool all_fit_in_block = !max_block_size || std::max(left_map.size(), right_map.size()) + lnum * rnum <= max_block_size;
                bool have_all_ranges = left_cursor.isValid() && right_cursor.isValid();
                if (all_fit_in_block && have_all_ranges)
                {
                    /// fast path if all joined rows fit in one block
                    for (size_t i = 0; i < rnum; ++i)
                    {
                        addRange(left_map, lpos, left_cursor.getRow());
                        addMany(right_map, rpos + i, lnum);
                    }
                }
                else
                {
                    chassert(state == nullptr);
                    state = std::make_unique<AllJoinState>(left_cursor, lpos, right_cursor, rpos);
                    state->addRange(0, left_cursor.getCurrent().clone(), lpos, lnum);
                    state->addRange(1, right_cursor.getCurrent().clone(), rpos, rnum);
                    matched_rows.left += matched_left;
                    matched_rows.right += matched_right;
                    return;
                }
            }
            else if (cmp < 0)
            {
                /// When a later key column decided the order, only the run of equal keys can be skipped.
                size_t num = skipTracked(left_cursor, first_key.track);
                if constexpr (isLeftOrFull(kind))
                {
                    right_map.resize_fill(right_map.size() + num, right_cursor.rows);
                    for (size_t i = lpos; i < left_cursor.getRow(); ++i)
                        left_map.push_back(i);
                }
            }
            else
            {
                size_t num = skipTracked(right_cursor, first_key.track);
                if constexpr (isRightOrFull(kind))
                {
                    left_map.resize_fill(left_map.size() + num, left_cursor.rows);
                    for (size_t i = rpos; i < right_cursor.getRow(); ++i)
                        right_map.push_back(i);
                }
            }
        }
        matched_rows.left += matched_left;
        matched_rows.right += matched_right;
    }
};

template <template<JoinKind> class Impl, typename ... Args>
void dispatchKind(JoinKind kind, Args && ... args)
{
    if (Impl<JoinKind::Inner>::enabled && kind == JoinKind::Inner)
        return Impl<JoinKind::Inner>::join(std::forward<Args>(args)...);
    if (Impl<JoinKind::Left>::enabled && kind == JoinKind::Left)
        return Impl<JoinKind::Left>::join(std::forward<Args>(args)...);
    if (Impl<JoinKind::Right>::enabled && kind == JoinKind::Right)
        return Impl<JoinKind::Right>::join(std::forward<Args>(args)...);
    if (Impl<JoinKind::Full>::enabled && kind == JoinKind::Full)
        return Impl<JoinKind::Full>::join(std::forward<Args>(args)...);
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported join kind: \"{}\"", kind);
}

void MergeJoinAlgorithm::getEmptyResultColumns(MutableColumns & result_cols, size_t pos) const
{
    for (const auto & sample_col : input_headers[pos]->getColumns())
    {
        ColumnPtr col = sample_col->cloneEmpty();
        col = col->convertToFullColumnIfConst();
        col = removeSpecialRepresentations(col);
        result_cols.push_back(IColumn::mutate(std::move(col)));
    }
}

MutableColumns MergeJoinAlgorithm::getEmptyResultColumns() const
{
    MutableColumns result_cols;
    for (size_t i = 0; i < 2; ++i)
        getEmptyResultColumns(result_cols, i);
    return result_cols;
}

DataTypes MergeJoinAlgorithm::getOutputTypes() const
{
    /// Types of the columns produced by getEmptyResultColumns(): left header columns
    /// followed by right header columns. Used to fill non-joined rows with the proper
    /// type default (e.g. the first Enum member) instead of a raw zero.
    DataTypes types;
    for (size_t i = 0; i < 2; ++i)
    {
        const auto & header_types = input_headers[i]->getDataTypes();
        types.insert(types.end(), header_types.begin(), header_types.end());
    }
    return types;
}

Columns MergeJoinAlgorithm::getEmptyResultColumns(size_t pos) const
{
    MutableColumns mutable_cols;
    getEmptyResultColumns(mutable_cols, pos);

    Columns result_cols;
    for (auto && col : mutable_cols)
        result_cols.push_back(std::move(col));
    return result_cols;
}

std::optional<MergeJoinAlgorithm::Status> MergeJoinAlgorithm::handleAllJoinState()
{
    if (all_join_state && all_join_state->finished())
    {
        all_join_state.reset();
    }

    if (all_join_state)
    {
        chassert(cursors.size() == 2);
        /// Accumulate blocks with same key in all_join_state
        for (size_t i = 0; i < 2; ++i)
        {
            if (cursors[i].isValid() && all_join_state->keys[i].equals(cursors[i]))
            {
                size_t pos = cursors[i].getRow();
                size_t num = nextDistinct(cursors[i]);
                stat.matched_rows.side(i) += num;
                all_join_state->addRange(i, cursors[i].getCurrent().clone(), pos, num);
            }
        }

        for (size_t i = 0; i < cursors.size(); ++i)
        {
            if (!cursors[i].isValid() && !cursors[i].fullyCompleted())
            {
                return Status(i);
            }
        }
        /// If current position is valid, then we've found new key, can join accumulated data

        stat.max_blocks_loaded = std::max(stat.max_blocks_loaded, all_join_state->blocksStored());

        /// join all rows with current key
        MutableColumns result_cols = getEmptyResultColumns();

        size_t total_rows = 0;
        while (!max_block_size || total_rows < max_block_size)
        {
            const auto & left_range = all_join_state->getLeft();
            const auto & right_range = all_join_state->getRight();

            total_rows += left_range.length;

            size_t i = 0;
            /// Copy left block
            for (const auto & col : left_range.chunk.getColumns())
            {
                result_cols[i]->insertRangeFrom(*col, left_range.begin, left_range.length);
                ++i;
            }
            /// And replicate current right column
            for (const auto & col : right_range.chunk.getColumns())
            {
                result_cols[i]->insertManyFrom(*col, right_range.current, left_range.length);
                ++i;
            }
            bool valid = all_join_state->next();
            if (!valid)
                break;
        }

        if (total_rows)
            return Status(Chunk(std::move(result_cols), total_rows));
    }
    return {};
}

std::optional<MergeJoinAlgorithm::Status> MergeJoinAlgorithm::handleAsofJoinState()
{
    if (strictness != JoinStrictness::Asof)
        return {};

    if (!cursors[1].fullyCompleted())
        return {};

    auto & left_cursor = cursors[0];
    const auto & left_columns = left_cursor.getCurrent().getColumns();

    MutableColumns result_cols = getEmptyResultColumns();
    const auto output_types = getOutputTypes();

    while (left_cursor.isValid() && asof_join_state.hasMatch(left_cursor, asof_inequality))
    {
        size_t i = 0;
        for (const auto & col : left_columns)
        {
            result_cols[i]->insertFrom(*col, left_cursor.getRow());
            ++i;
        }
        for (const auto & col : asof_join_state.value.getColumns())
        {
            result_cols[i]->insertFrom(*col, asof_join_state.value_row);
            ++i;
        }
        chassert(i == result_cols.size());
        ++stat.matched_rows.left;
        left_cursor.next();
    }

    while (isLeft(kind) && left_cursor.isValid())
    {
        /// return row with default values at right side
        size_t i = 0;
        for (const auto & col : left_columns)
        {
            result_cols[i]->insertFrom(*col, left_cursor.getRow());
            ++i;
        }
        for (; i < result_cols.size(); ++i)
            /// Type-aware default (Enum -> first member) rather than a raw zero.
            output_types[i]->insertDefaultInto(*result_cols[i]);
        chassert(i == result_cols.size());

        left_cursor.next();
    }

    size_t result_rows = result_cols.empty() ? 0 : result_cols.front()->size();
    if (result_rows)
        return Status(Chunk(std::move(result_cols), result_rows));

    return {};
}


MergeJoinAlgorithm::Status MergeJoinAlgorithm::allJoin()
{
    PaddedPODArray<UInt64> idx_map[2];

    dispatchKind<AllJoinImpl>(kind, cursors[0], cursors[1], max_block_size, idx_map[0], idx_map[1], all_join_state, null_direction_hint, stat.matched_rows);
    chassert(idx_map[0].size() == idx_map[1].size());

    Chunk result;

    const auto & left_types = input_headers[0]->getDataTypes();
    const auto & right_types = input_headers[1]->getDataTypes();

    Columns rcols = indexColumns(cursors[1].getCurrent().getColumns(), right_types, idx_map[1]);
    Columns lcols = indexColumns(cursors[0].getCurrent().getColumns(), left_types, idx_map[0]);

    for (auto & col : lcols)
        result.addColumn(std::move(col));

    for (auto & col : rcols)
        result.addColumn(std::move(col));

    return Status(std::move(result));
}


template <JoinKind kind>
struct AnyJoinImpl
{
    constexpr static bool enabled = isInner(kind) || isLeft(kind) || isRight(kind);

    static void join(FullMergeJoinCursor & left_cursor,
                     FullMergeJoinCursor & right_cursor,
                     PaddedPODArray<UInt64> & left_map,
                     PaddedPODArray<UInt64> & right_map,
                     AnyJoinState & any_join_state,
                     int null_direction_hint,
                     MatchedRows & matched_rows)
    {
        chassert(enabled);

        size_t num_rows = isLeft(kind) ? left_cursor.rowsLeft() :
                          isRight(kind) ? right_cursor.rowsLeft() :
                          std::min(left_cursor.rowsLeft(), right_cursor.rowsLeft());

        if constexpr (isLeft(kind) || isInner(kind))
            right_map.reserve(num_rows);

        if constexpr (isRight(kind) || isInner(kind))
            left_map.reserve(num_rows);

        size_t rpos = std::numeric_limits<size_t>::max();
        size_t lpos = std::numeric_limits<size_t>::max();
        chassert(left_cursor.isValid() && right_cursor.isValid());
        int cmp = 0;
        bool count_matches = any_join_state.count_matches;
        size_t matched_left = 0;
        size_t matched_right = 0;

        while (left_cursor.isValid() && right_cursor.isValid())
        {
            lpos = left_cursor.getRow();
            rpos = right_cursor.getRow();

            /// Compare the first key column once: a nonzero result decides the whole tuple
            /// comparison and carries the run of lesser rows that can be skipped at once.
            FirstKeyCompare first_key = trackCursorsFirstKey(left_cursor, right_cursor, null_direction_hint);
            cmp = first_key.cmp != 0 ? first_key.cmp : compareCursors(left_cursor, lpos, right_cursor, rpos, null_direction_hint, /*from_key=*/ 1);

            if (cmp == 0)
            {
                if (count_matches)
                {
                    any_join_state.matched.left = JoinKeyRow(left_cursor, lpos);
                    any_join_state.matched.right = JoinKeyRow(right_cursor, rpos);
                }

                if constexpr (isLeftOrFull(kind))
                {
                    size_t lnum = nextDistinct(left_cursor);
                    matched_left += lnum;
                    right_map.resize_fill(right_map.size() + lnum, rpos);
                }

                if constexpr (isRightOrFull(kind))
                {
                    size_t rnum = nextDistinct(right_cursor);
                    matched_right += rnum;
                    left_map.resize_fill(left_map.size() + rnum, lpos);
                }

                if constexpr (isInner(kind))
                {
                    size_t lnum = nextDistinct(left_cursor);
                    size_t rnum = nextDistinct(right_cursor);

                    matched_left += lnum;
                    matched_right += rnum;

                    left_map.emplace_back(lpos);
                    right_map.emplace_back(rpos);
                }
            }
            else if (cmp < 0)
            {
                matched_left += countMatchedRowsAheadIfNeeded(left_cursor, any_join_state.matched.left, count_matches);
                /// When a later key column decided the order, only the run of equal keys can be skipped.
                size_t num = skipTracked(left_cursor, first_key.track);
                if constexpr (isLeftOrFull(kind))
                    right_map.resize_fill(right_map.size() + num, right_cursor.rows);
            }
            else
            {
                matched_right += countMatchedRowsAheadIfNeeded(right_cursor, any_join_state.matched.right, count_matches);
                size_t num = skipTracked(right_cursor, first_key.track);
                if constexpr (isRightOrFull(kind))
                    left_map.resize_fill(left_map.size() + num, left_cursor.rows);
            }
        }
        matched_rows.left += matched_left;
        matched_rows.right += matched_right;

        /// Remember last joined row to propagate it to next block

        any_join_state.setValue({});
        if (!left_cursor.isValid())
        {
            any_join_state.set(0, left_cursor);
            if (cmp == 0 && isLeft(kind))
                any_join_state.setValue(getRowFromChunk(right_cursor.getCurrent(), rpos));
        }

        if (!right_cursor.isValid())
        {
            any_join_state.set(1, right_cursor);
            if (cmp == 0 && isRight(kind))
                any_join_state.setValue(getRowFromChunk(left_cursor.getCurrent(), lpos));
        }
    }
};

std::optional<MergeJoinAlgorithm::Status> MergeJoinAlgorithm::handleAnyJoinState()
{
    if (any_join_state.empty())
        return {};

    Chunk result;

    for (size_t source_num = 0; source_num < 2; ++source_num)
    {
        auto & current = cursors[source_num];
        if (any_join_state.keys[source_num].equals(current))
        {
            size_t start_pos = current.getRow();
            size_t length = consumeEqualRange(current, any_join_state.matched.side(source_num), stat.matched_rows.side(source_num));

            if (length && isLeft(kind) && source_num == 0)
            {
                if (any_join_state.value)
                    result = copyChunkResized(current.getCurrent(), any_join_state.value, start_pos, length);
                else
                    result = createBlockWithDefaults(source_num, start_pos, length);
            }

            if (length && isRight(kind) && source_num == 1)
            {
                if (any_join_state.value)
                    result = copyChunkResized(any_join_state.value, current.getCurrent(), start_pos, length);
                else
                    result = createBlockWithDefaults(source_num, start_pos, length);
            }

            if (current.isValid())
                any_join_state.keys[source_num].reset();
        }
        else
        {
            any_join_state.keys[source_num].reset();
        }
    }

    if (result)
        return Status(std::move(result));
    return {};
}

MergeJoinAlgorithm::Status MergeJoinAlgorithm::anyJoin()
{
    if (auto result = handleAnyJoinState())
        return std::move(*result);

    auto & current_left = cursors[0];
    if (!current_left.isValid())
        return Status(0);

    auto & current_right = cursors[1];
    if (!current_right.isValid())
        return Status(1);

    /// join doesn't build result block, but returns indices where result rows should be placed
    PaddedPODArray<UInt64> idx_map[2];
    size_t prev_pos[] = {current_left.getRow(), current_right.getRow()};

    any_join_state.count_matches = analyze_mode == JoinAnalyzeMode::Exact;
    dispatchKind<AnyJoinImpl>(kind, cursors[0], cursors[1], idx_map[0], idx_map[1], any_join_state, null_direction_hint, stat.matched_rows);

    chassert(idx_map[0].empty() || idx_map[1].empty() || idx_map[0].size() == idx_map[1].size());
    size_t num_result_rows = std::max(idx_map[0].size(), idx_map[1].size());

    /// build result block from indices
    Chunk result;
    for (size_t source_num = 0; source_num < 2; ++source_num)
    {
        /// empty map means identity mapping
        if (!idx_map[source_num].empty())
        {
            const auto & source_types = input_headers[source_num]->getDataTypes();
            const auto & source_columns = cursors[source_num].getCurrent().getColumns();
            for (size_t i = 0; i < source_columns.size(); ++i)
            {
                result.addColumn(indexColumn(source_columns[i], source_types[i], idx_map[source_num]));
            }
        }
        else
        {
            for (const auto & col : cursors[source_num].getCurrent().getColumns())
            {
                result.addColumn(col->cut(prev_pos[source_num], num_result_rows));
            }
        }
    }
    return Status(std::move(result));
}

JoinAnalysisCounters MergeJoinAlgorithm::getJoinAnalysisCounters() const
{
    JoinAnalysisCounters counters;
    counters.left_rows = stat.num_rows[0];
    counters.right_rows = stat.num_rows[1];

    if (strictness == JoinStrictness::Any && analyze_mode != JoinAnalyzeMode::Exact)
        return counters;

    counters.matched_left = stat.matched_rows.left;

    /// ASOF visits only the nearest right row of a key group, not every right row that satisfies
    /// the `ON` condition, so the right side cannot be counted.
    if (strictness != JoinStrictness::Asof)
        counters.matched_right = stat.matched_rows.right;

    return counters;
}

MergeJoinAlgorithm::Status MergeJoinAlgorithm::asofJoin()
{
    auto & left_cursor = cursors[0];
    if (!left_cursor.isValid())
        return Status(0);

    auto & right_cursor = cursors[1];
    if (!right_cursor.isValid())
        return Status(1);

    const auto & left_columns = left_cursor.getCurrent().getColumns();
    const auto & right_columns = right_cursor.getCurrent().getColumns();

    MutableColumns result_cols = getEmptyResultColumns();
    const auto output_types = getOutputTypes();

    while (left_cursor.isValid() && right_cursor.isValid())
    {
        auto lpos = left_cursor.getRow();
        auto rpos = right_cursor.getRow();
        auto cmp = compareCursors(left_cursor, right_cursor, null_direction_hint);
        if (cmp == 0)
        {
            const auto lhs_null_map = getNullMapData(left_cursor.null_maps.back());
            if (lhs_null_map && (*lhs_null_map)[lpos])
                cmp = -1;
            const auto rhs_null_map = getNullMapData(right_cursor.null_maps.back());
            if (rhs_null_map && (*rhs_null_map)[rpos])
                cmp = 1;
        }

        if (cmp == 0)
        {
            auto asof_cmp = compareAsofCursors(left_cursor, right_cursor, null_direction_hint);

            if ((asof_inequality == ASOFJoinInequality::Less && asof_cmp <= -1)
             || (asof_inequality == ASOFJoinInequality::LessOrEquals && asof_cmp <= 0))
            {
                /// First row in right table that is greater (or equal) than current row in left table
                /// matches asof join condition the best
                size_t i = 0;
                for (const auto & col : left_columns)
                {
                    result_cols[i]->insertFrom(*col, lpos);
                    ++i;
                }
                for (const auto & col : right_columns)
                {
                    result_cols[i]->insertFrom(*col, rpos);
                    ++i;
                }
                chassert(i == result_cols.size());
                ++stat.matched_rows.left;

                left_cursor.next();
                continue;
            }

            if (asof_inequality == ASOFJoinInequality::Less || asof_inequality == ASOFJoinInequality::LessOrEquals)
            {
                /// Asof condition is not (yet) satisfied, skip row in right table
                right_cursor.next();
                continue;
            }

            if ((asof_inequality == ASOFJoinInequality::Greater && asof_cmp >= 1)
             || (asof_inequality == ASOFJoinInequality::GreaterOrEquals && asof_cmp >= 0))
            {
                /// condition is satisfied, remember this row and move next to try to find better match
                asof_join_state.set(right_cursor, rpos);
                right_cursor.next();
                continue;
            }

            if (asof_inequality == ASOFJoinInequality::Greater || asof_inequality == ASOFJoinInequality::GreaterOrEquals)
            {
                /// Asof condition is not satisfied anymore, use last matched row from right table
                if (asof_join_state.hasMatch(left_cursor, asof_inequality))
                {
                    size_t i = 0;
                    for (const auto & col : left_columns)
                    {
                        result_cols[i]->insertFrom(*col, lpos);
                        ++i;
                    }
                    for (const auto & col : asof_join_state.value.getColumns())
                    {
                        result_cols[i]->insertFrom(*col, asof_join_state.value_row);
                        ++i;
                    }
                    chassert(i == result_cols.size());
                    ++stat.matched_rows.left;
                }
                else
                {
                    asof_join_state.reset();
                    if (isLeft(kind))
                    {
                        /// return row with default values at right side
                        size_t i = 0;
                        for (const auto & col : left_columns)
                        {
                            result_cols[i]->insertFrom(*col, lpos);
                            ++i;
                        }
                        for (; i < result_cols.size(); ++i)
                            output_types[i]->insertDefaultInto(*result_cols[i]);
                        chassert(i == result_cols.size());
                    }
                }
                left_cursor.next();
                continue;
            }

            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "TODO: implement ASOF equality join");
        }
        if (cmp < 0)
        {
            if (asof_join_state.hasMatch(left_cursor, asof_inequality))
            {
                size_t i = 0;
                for (const auto & col : left_columns)
                {
                    result_cols[i]->insertFrom(*col, lpos);
                    ++i;
                }
                for (const auto & col : asof_join_state.value.getColumns())
                {
                    result_cols[i]->insertFrom(*col, asof_join_state.value_row);
                    ++i;
                }
                chassert(i == result_cols.size());
                ++stat.matched_rows.left;
                left_cursor.next();
                continue;
            }

            asof_join_state.reset();


            /// no matches for rows in left table, just pass them through
            size_t num = nextDistinct(left_cursor);

            if (isLeft(kind) && num)
            {
                /// return them with default values at right side
                size_t i = 0;
                for (const auto & col : left_columns)
                {
                    result_cols[i]->insertRangeFrom(*col, lpos, num);
                    ++i;
                }
                for (; i < result_cols.size(); ++i)
                    output_types[i]->insertManyDefaultsInto(*result_cols[i], num);
                chassert(i == result_cols.size());
            }
        }
        else
        {
            /// skip rows in right table until we find match for current row in left table
            nextDistinct(right_cursor);
        }
    }
    size_t num_rows = result_cols.empty() ? 0 : result_cols.front()->size();
    return Status(Chunk(std::move(result_cols), num_rows));
}


/// if `source_num == 0` get data from left cursor and fill defaults at right
/// otherwise - vice versa
Chunk MergeJoinAlgorithm::createBlockWithDefaults(size_t source_num, size_t start, size_t num_rows) const
{
    ColumnRawPtrs cols;
    /// Parallel to `cols`: used to fill non-joined rows through the data type (see indexColumn).
    DataTypes types;
    const auto & columns_left = source_num == 0 ? cursors[0].getCurrent().getColumns() : getEmptyResultColumns(0);
    const auto & columns_right = source_num == 1 ? cursors[1].getCurrent().getColumns() : getEmptyResultColumns(1);
    const auto & types_left = input_headers[0]->getDataTypes();
    const auto & types_right = input_headers[1]->getDataTypes();

    for (size_t i = 0; i < columns_left.size(); ++i)
    {
        cols.push_back(columns_left[i].get());
        types.push_back(types_left[i]);
    }

    for (size_t i = 0; i < columns_right.size(); ++i)
    {
        cols.push_back(columns_right[i].get());
        types.push_back(types_right[i]);
    }

    Chunk result_chunk;
    for (size_t i = 0; i < cols.size(); ++i)
    {
        const auto & col = cols[i];
        if (col->empty())
        {
            /// add defaults (through the data type, not cloneResized which would zero-fill)
            auto default_col = col->cloneEmpty();
            types[i]->insertManyDefaultsInto(*default_col, num_rows);
            result_chunk.addColumn(std::move(default_col));
        }
        else if (col->size() == 1)
        {
            /// copy same row n times
            result_chunk.addColumn(replicateRow(*col, num_rows));
        }
        else
        {
            /// cut column
            chassert(start + num_rows <= col->size());
            result_chunk.addColumn(col->cut(start, num_rows));
        }
    }
    return result_chunk;
}

/// This function also flushes cursor
Chunk MergeJoinAlgorithm::createBlockWithDefaults(size_t source_num)
{
    Chunk result_chunk = createBlockWithDefaults(source_num, cursors[source_num].getRow(), cursors[source_num].rowsLeft());
    cursors[source_num].setChunk(Chunk());
    return result_chunk;
}

IMergingAlgorithm::Status MergeJoinAlgorithm::merge()
{
    if (!cursors[0].isValid() && !cursors[0].fullyCompleted())
        return Status(0);

    if (!cursors[1].isValid() && !cursors[1].fullyCompleted())
        return Status(1);

    if (auto result = handleAllJoinState())
        return std::move(*result);

    if (auto result = handleAsofJoinState())
        return std::move(*result);

    /// The paths below that drop rows instead of emitting them are the only chance to count a
    /// dropped equal range that continues an already matched one. Only `ANY` needs it: it is the
    /// only strictness that carries such a range in `any_join_state.matched`, while `ALL` and
    /// `ASOF` close theirs in handleAllJoinState/handleAsofJoinState right above.
    const bool analyze_exact_stats = analyze_mode == JoinAnalyzeMode::Exact;
    const bool count_discarded_matches = analyze_exact_stats && strictness == JoinStrictness::Any;

    if (cursors[0].fullyCompleted() || cursors[1].fullyCompleted())
    {
        if (!cursors[0].fullyCompleted() && isLeftOrFull(kind))
            return Status(createBlockWithDefaults(0));

        if (!cursors[1].fullyCompleted() && isRightOrFull(kind))
            return Status(createBlockWithDefaults(1));

        if (count_discarded_matches && cursors[0].isValid())
            consumeEqualRange(cursors[0], any_join_state.matched.left, stat.matched_rows.left);
        if (count_discarded_matches && cursors[1].isValid())
            consumeEqualRange(cursors[1], any_join_state.matched.right, stat.matched_rows.right);
        return Status({}, true);
    }

    /// check if blocks are not intersecting at all
    if (int cmp = totallyCompare(cursors[0], cursors[1], null_direction_hint); cmp != 0 && strictness != JoinStrictness::Asof)
    {
        if (cmp < 0)
        {
            if (isLeftOrFull(kind))
                return Status(createBlockWithDefaults(0));
            if (count_discarded_matches)
                consumeEqualRange(cursors[0], any_join_state.matched.left, stat.matched_rows.left);
            cursors[0].setChunk(Chunk());
            return Status(0);
        }

        if (cmp > 0)
        {
            if (isRightOrFull(kind))
                return Status(createBlockWithDefaults(1));
            if (count_discarded_matches)
                consumeEqualRange(cursors[1], any_join_state.matched.right, stat.matched_rows.right);
            cursors[1].setChunk(Chunk());
            return Status(1);
        }
    }

    if (strictness == JoinStrictness::Any)
        return anyJoin();

    if (strictness == JoinStrictness::All)
        return allJoin();

    if (strictness == JoinStrictness::Asof)
        return asofJoin();

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported strictness '{}'", strictness);
}

MergeJoinTransform::MergeJoinTransform(
        JoinPtr table_join,
        SharedHeaders & input_headers,
        SharedHeader output_header,
        size_t max_block_size,
        UInt64 limit_hint_)
    : IMergingTransform<MergeJoinAlgorithm>(
        input_headers,
        std::move(output_header),
        /* have_all_inputs_= */ true,
        limit_hint_,
        /* always_read_till_end_= */ false,
        /* empty_chunk_on_finish_= */ true,
        table_join, input_headers, max_block_size)
{
}

MergeJoinTransform::MergeJoinTransform(
        JoinKind kind_,
        JoinStrictness strictness_,
        const JoinClauseSpec & clause_,
        SharedHeaders & input_headers,
        SharedHeader output_header,
        size_t max_block_size,
        UInt64 limit_hint_)
    : IMergingTransform<MergeJoinAlgorithm>(
        input_headers,
        std::move(output_header),
        /* have_all_inputs_= */ true,
        limit_hint_,
        /* always_read_till_end_= */ false,
        /* empty_chunk_on_finish_= */ true,
        kind_, strictness_, clause_, input_headers, max_block_size)
{
}

void MergeJoinTransform::onFinish()
{
    algorithm.logElapsed(static_cast<double>(merging_elapsed_ns) / 1000000000ULL);
}

namespace
{

bool hasNullKey(const FullMergeJoinCursor & cursor, size_t row)
{
    for (const auto & null_map : cursor.null_maps)
        if (null_map && assert_cast<const ColumnUInt8 &>(*null_map).getData()[row])
            return true;
    return false;
}

/// A NULL in a key never matches. Returns whether the cursor still has rows.
bool skipNullKeys(FullMergeJoinCursor & cursor)
{
    while (cursor.isValid() && hasNullKey(cursor, cursor.getRow()))
        nextDistinct(cursor);
    return cursor.isValid();
}

}

/// The rows of one key that continue in the next chunks of the inputs, or whose product does not fit into a block.
struct MultiwayMergeJoinAlgorithm::RangeState
{
    struct Range
    {
        Chunk chunk;
        size_t begin = 0;
        size_t length = 0;
    };

    struct InputRanges
    {
        JoinKeyRow key;
        VectorWithMemoryTracking<Range> ranges;
        /// No more rows of this input have the key.
        bool closed = false;
        /// The current row of the product: a range and a row in it.
        size_t range = 0;
        size_t row = 0;
    };

    VectorWithMemoryTracking<InputRanges> inputs;
    bool emitting = false;

    /// Moves to the next row of the product, the last input changing fastest. The row of the
    /// last input is advanced by the caller. Returns false after the last row.
    bool advance()
    {
        for (size_t i = inputs.size(); i > 0; --i)
        {
            auto & input = inputs[i - 1];
            if (i != inputs.size())
                ++input.row;
            if (input.row < input.ranges[input.range].length)
                return true;
            input.row = 0;
            ++input.range;
            if (input.range < input.ranges.size())
                return true;
            input.range = 0;
        }
        return false;
    }
};

void MultiwayMergeJoinAlgorithm::InputBatch::materialize()
{
    if (!contiguous)
        return;
    indices.resize(size);
    for (size_t i = 0; i < size; ++i)
        indices[i] = begin + i;
    contiguous = false;
}

void MultiwayMergeJoinAlgorithm::InputBatch::appendRange(size_t from, size_t count)
{
    if (contiguous)
    {
        if (size == 0)
            begin = from;
        if (from == begin + size)
        {
            size += count;
            return;
        }
        materialize();
    }
    size_t old_size = indices.size();
    indices.resize(old_size + count);
    for (size_t i = 0; i < count; ++i)
        indices[old_size + i] = from + i;
    size += count;
}

void MultiwayMergeJoinAlgorithm::InputBatch::appendRepeated(size_t row, size_t count)
{
    if (count == 1)
    {
        appendRange(row, 1);
        return;
    }
    materialize();
    indices.resize_fill(indices.size() + count, row);
    size += count;
}

void MultiwayMergeJoinAlgorithm::InputBatch::clear()
{
    contiguous = true;
    begin = 0;
    size = 0;
    indices.clear();
}

MultiwayMergeJoinAlgorithm::MultiwayMergeJoinAlgorithm(
    const SharedHeaders & input_headers,
    const VectorWithMemoryTracking<Names> & key_names,
    VectorWithMemoryTracking<OutputColumn> output_columns_,
    size_t max_block_size_,
    int null_direction_hint_)
    : output_columns(std::move(output_columns_))
    , max_block_size(max_block_size_ ? max_block_size_ : DEFAULT_BLOCK_SIZE)
    , null_direction_hint(null_direction_hint_)
    , log(getLogger("MultiwayMergeJoinAlgorithm"))
{
    if (input_headers.size() < 2 || input_headers.size() != key_names.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR,
            "MultiwayMergeJoinAlgorithm requires at least two inputs with a key each, got {} inputs and {} keys",
            input_headers.size(), key_names.size());

    cursors.reserve(input_headers.size());
    for (size_t i = 0; i < input_headers.size(); ++i)
    {
        if (key_names[i].size() != key_names[0].size())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "MultiwayMergeJoinAlgorithm got keys of different sizes");

        VectorWithMemoryTracking<size_t> key_positions;
        for (const auto & name : key_names[i])
            key_positions.push_back(input_headers[i]->getPositionByName(name));
        const bool compare_by_bytes = equalKeysHaveEqualBytes(*input_headers[i], key_positions);
        cursors.emplace_back(std::move(key_positions), /*is_asof_=*/false, compare_by_bytes);
    }

    for (const auto & [input, position] : output_columns)
        if (input >= input_headers.size() || position >= input_headers[input]->columns())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "MultiwayMergeJoinAlgorithm got an output column out of its inputs");

    batches.resize(input_headers.size());
}

MultiwayMergeJoinAlgorithm::~MultiwayMergeJoinAlgorithm() = default;

void MultiwayMergeJoinAlgorithm::initialize(Inputs inputs)
{
    if (inputs.size() != cursors.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "{} inputs are required, got {}", cursors.size(), inputs.size());

    for (size_t i = 0; i < inputs.size(); ++i)
        consume(inputs[i], i);
}

void MultiwayMergeJoinAlgorithm::consume(Input & input, size_t source_num)
{
    if (input.skip_last_row)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "skip_last_row is not supported");

    if (input.permutation)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "permutation is not supported");

    if (input.chunk)
    {
        stat.num_blocks += 1;
        stat.num_rows += input.chunk.getNumRows();
        stat.num_bytes += input.chunk.allocatedBytes();
    }
    else
        cursors[source_num].setCompleted();

    cursors[source_num].setChunk(std::move(input.chunk));
}

void MultiwayMergeJoinAlgorithm::logElapsed(double seconds) const
{
    LOG_TRACE(log, "Finished processing of {} inputs in {:.3f} seconds, {} blocks, {} rows",
        cursors.size(), seconds, stat.num_blocks, stat.num_rows);
}

IMergingAlgorithm::MergedStats MultiwayMergeJoinAlgorithm::getMergedStats() const
{
    return {.bytes = stat.num_bytes, .rows = stat.num_rows, .blocks = stat.num_blocks};
}

/// Advances the cursors until all of them are at the same key without NULLs. `target` is the cursor
/// the others are compared with. Returns false when a cursor runs out of rows (`required_source`).
bool MultiwayMergeJoinAlgorithm::align(size_t & target, ssize_t & required_source)
{
    if (!skipNullKeys(cursors[target]))
    {
        required_source = static_cast<ssize_t>(target);
        return false;
    }

    bool restart = true;
    while (restart)
    {
        restart = false;
        for (size_t i = 0; i < cursors.size() && !restart; ++i)
        {
            if (i == target)
                continue;

            auto & cursor = cursors[i];
            while (true)
            {
                if (!skipNullKeys(cursor))
                {
                    required_source = static_cast<ssize_t>(i);
                    return false;
                }

                const auto & target_cursor = cursors[target];
                FirstKeyCompare first_key = trackCursorsFirstKey(cursor, target_cursor, null_direction_hint);
                int cmp = first_key.cmp != 0
                    ? first_key.cmp
                    : compareCursors(cursor, cursor.getRow(), target_cursor, target_cursor.getRow(), null_direction_hint, /*from_key=*/ 1);

                if (cmp < 0)
                {
                    skipTracked(cursor, first_key.track);
                    continue;
                }

                /// A greater key is the new target. Each restart raises the target, so the loop ends.
                if (cmp > 0)
                {
                    target = i;
                    restart = true;
                }
                break;
            }
        }
    }
    return true;
}

/// Appends the cartesian product of the ranges `[starts[i], starts[i] + lengths[i])`, input 0 changing slowest.
void MultiwayMergeJoinAlgorithm::appendProduct(const VectorWithMemoryTracking<size_t> & starts, const VectorWithMemoryTracking<size_t> & lengths)
{
    size_t product = 1;
    for (size_t length : lengths)
        product *= length;

    size_t outer = 1;
    for (size_t i = 0; i < cursors.size(); ++i)
    {
        const size_t inner = product / outer / lengths[i];
        for (size_t o = 0; o < outer; ++o)
            for (size_t j = 0; j < lengths[i]; ++j)
                batches[i].appendRepeated(starts[i] + j, inner);
        outer *= lengths[i];
    }
}

Chunk MultiwayMergeJoinAlgorithm::emitBatch(size_t num_rows)
{
    VectorWithMemoryTracking<ColumnPtr> index_columns(cursors.size());
    Columns result;
    result.reserve(output_columns.size());
    for (const auto & [input, position] : output_columns)
    {
        const auto & column = cursors[input].getCurrent().getColumns()[position];
        auto & batch = batches[input];
        chassert(batch.size == num_rows);

        if (batch.contiguous)
        {
            if (batch.begin == 0 && batch.size == column->size())
                result.push_back(column);
            else
                result.push_back(column->cut(batch.begin, batch.size));
            continue;
        }

        auto & index_column = index_columns[input];
        if (!index_column)
        {
            auto indices = ColumnUInt64::create();
            indices->getData().swap(batch.indices);
            index_column = std::move(indices);
        }
        result.push_back(column->index(*index_column, 0));
    }
    return Chunk(std::move(result), num_rows);
}

std::optional<IMergingAlgorithm::Status> MultiwayMergeJoinAlgorithm::handleRangeState()
{
    auto & state = *range_state;
    const size_t num_inputs = cursors.size();

    if (!state.emitting)
    {
        for (size_t i = 0; i < num_inputs; ++i)
        {
            auto & input = state.inputs[i];
            if (input.closed)
                continue;

            auto & cursor = cursors[i];
            if (!cursor.isValid())
            {
                if (!cursor.fullyCompleted())
                    return Status(i);
                input.closed = true;
                continue;
            }

            if (input.key.equals(cursor))
            {
                size_t begin = cursor.getRow();
                size_t length = nextDistinct(cursor);
                input.ranges.push_back({cursor.getCurrent().clone(), begin, length});
                if (!cursor.isValid())
                    return Status(i);
            }
            input.closed = true;
        }
        state.emitting = true;
    }

    MutableColumns result;
    result.reserve(output_columns.size());
    for (const auto & [input, position] : output_columns)
        result.push_back(state.inputs[input].ranges.front().chunk.getColumns()[position]->cloneEmpty());

    const size_t last = num_inputs - 1;
    size_t num_rows = 0;
    bool finished = false;
    while (num_rows < max_block_size)
    {
        auto & last_input = state.inputs[last];
        const auto & last_range = last_input.ranges[last_input.range];
        const size_t length = std::min(last_range.length - last_input.row, max_block_size - num_rows);

        for (size_t c = 0; c < output_columns.size(); ++c)
        {
            const auto & [input_num, position] = output_columns[c];
            const auto & input = state.inputs[input_num];
            const auto & range = input.ranges[input.range];
            const auto & column = *range.chunk.getColumns()[position];
            if (input_num == last)
                result[c]->insertRangeFrom(column, range.begin + input.row, length);
            else
                result[c]->insertManyFrom(column, range.begin + input.row, length);
        }

        num_rows += length;
        last_input.row += length;
        if (!state.advance())
        {
            finished = true;
            break;
        }
    }

    if (finished)
        range_state.reset();

    return Status(Chunk(std::move(result), num_rows));
}

IMergingAlgorithm::Status MultiwayMergeJoinAlgorithm::merge()
{
    if (range_state)
    {
        if (auto status = handleRangeState())
            return std::move(*status);
    }

    const size_t num_inputs = cursors.size();
    for (size_t i = 0; i < num_inputs; ++i)
    {
        if (!cursors[i].isValid())
        {
            /// No row can match once an input is exhausted.
            if (cursors[i].fullyCompleted())
                return Status({}, true);
            return Status(i);
        }
    }

    /// The rows of an input that are all less than the current row of another input cannot match.
    size_t target = 0;
    for (size_t i = 1; i < num_inputs; ++i)
        if (compareCursors(cursors[i], cursors[target], null_direction_hint) > 0)
            target = i;

    for (size_t i = 0; i < num_inputs; ++i)
    {
        if (i != target
            && compareCursors(cursors[i], cursors[i].rows - 1, cursors[target], cursors[target].getRow(), null_direction_hint) < 0)
        {
            cursors[i].setChunk({});
            return Status(i);
        }
    }

    for (auto & batch : batches)
        batch.clear();

    VectorWithMemoryTracking<size_t> starts(num_inputs);
    VectorWithMemoryTracking<size_t> lengths(num_inputs);
    size_t num_rows = 0;
    ssize_t required_source = -1;

    while (num_rows < max_block_size)
    {
        if (!align(target, required_source))
            break;

        if (size_t run = alignedUniqueRun(cursors.front(), std::span(cursors).subspan(1), max_block_size - num_rows); run > 1)
        {
            /// The last row of the run may have equal rows after it, the general path takes it.
            for (size_t i = 0; i < num_inputs; ++i)
            {
                batches[i].appendRange(cursors[i].getRow(), run - 1);
                cursors[i].pos += run - 1;
            }
            num_rows += run - 1;
            continue;
        }

        bool continues_in_next_chunk = false;
        bool too_large = false;
        size_t product = 1;
        for (size_t i = 0; i < num_inputs; ++i)
        {
            starts[i] = cursors[i].getRow();
            lengths[i] = nextDistinct(cursors[i]);
            continues_in_next_chunk |= !cursors[i].isValid();
            too_large |= common::mulOverflow(product, lengths[i], product);
        }
        too_large |= product > max_block_size;

        if (continues_in_next_chunk || too_large)
        {
            range_state = std::make_unique<RangeState>();
            range_state->inputs.resize(num_inputs);
            for (size_t i = 0; i < num_inputs; ++i)
            {
                auto & input = range_state->inputs[i];
                input.key = JoinKeyRow(cursors[i], starts[i]);
                input.ranges.push_back({cursors[i].getCurrent().clone(), starts[i], lengths[i]});
                input.closed = cursors[i].isValid();
            }
            break;
        }

        if (product > max_block_size - num_rows)
        {
            /// The next block takes the whole product.
            for (size_t i = 0; i < num_inputs; ++i)
                cursors[i].pos = starts[i];
            break;
        }

        appendProduct(starts, lengths);
        num_rows += product;
    }

    if (num_rows == 0)
    {
        if (range_state)
        {
            if (auto status = handleRangeState())
                return std::move(*status);
        }

        if (required_source < 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "MultiwayMergeJoinAlgorithm made no progress");
        return Status(static_cast<size_t>(required_source));
    }

    Status status(emitBatch(num_rows));
    status.required_source = required_source;
    return status;
}

MultiwayMergeJoinTransform::MultiwayMergeJoinTransform(
    const SharedHeaders & input_headers,
    SharedHeader output_header,
    const VectorWithMemoryTracking<Names> & key_names,
    VectorWithMemoryTracking<MultiwayMergeJoinAlgorithm::OutputColumn> output_columns,
    size_t max_block_size,
    int null_direction_hint)
    : IMergingTransform<MultiwayMergeJoinAlgorithm>(
        input_headers,
        std::move(output_header),
        /* have_all_inputs_= */ true,
        /* limit_hint_= */ 0,
        /* always_read_till_end_= */ false,
        /* empty_chunk_on_finish_= */ true,
        input_headers, key_names, std::move(output_columns), max_block_size, null_direction_hint)
{
}

void MultiwayMergeJoinTransform::onFinish()
{
    algorithm.logElapsed(static_cast<double>(merging_elapsed_ns) / 1000000000ULL);
}

}
