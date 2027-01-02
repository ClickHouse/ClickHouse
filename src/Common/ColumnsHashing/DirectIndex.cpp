#include <Common/ColumnsHashing/DirectIndex.h>

#include <Columns/ColumnVector.h>
#include <Common/typeid_cast.h>
#include <base/IPv4andIPv6.h>
#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <array>
#include <limits>

namespace DB::ColumnsHashing
{

namespace
{

/// Fewer rows do not pay for the passes over the keys.
constexpr size_t min_rows = 256;
/// With fewer rows per distinct key, the hash table is faster.
constexpr size_t min_rows_per_key = 32;
/// After this many blocks in a row that do not qualify, only one block in `retry_period` is tried.
constexpr size_t max_failed_blocks = 8;
constexpr size_t retry_period = 64;
/// Keeps the cells within `UInt32`, whatever the setting.
constexpr UInt64 max_cells_limit = 1 << 24;
/// The keys of a packed key of at most 16 bytes.
constexpr size_t max_keys = 16;

/// Rows per chunk of the passes over the keys, so that a block is given up after the chunk that decides it.
constexpr size_t chunk_rows = 4096;
/// The rows that are counted at once when they share one cell.
constexpr size_t count_group_rows = 16;

/// Calls `f` with the values of `column` and returns its result. Returns false if the column does not hold integers of up to 8 bytes.
template <typename F>
bool withIntegerValues(const IColumn & column, F && f)
{
    const auto try_type = [&]<typename T>()
    {
        const auto * typed_column = typeid_cast<const ColumnVector<T> *>(&column);
        return typed_column && f(typed_column->getData().data());
    };
    const auto try_types = [&]<typename... Ts>() { return (try_type.template operator()<Ts>() || ...); };
    return try_types.template operator()<UInt8, UInt16, UInt32, UInt64, Int8, Int16, Int32, Int64, IPv4>();
}

template <typename T>
ALWAYS_INLINE auto toInteger(T value)
{
    if constexpr (std::is_same_v<T, IPv4>)
        return value.toUnderType();
    else
        return value;
}

/// The smallest of `rows` values and the number of values from it to the largest one; false if that exceeds `max_range`.
template <typename T>
bool findRange(const T * __restrict data, size_t rows, UInt64 max_range, UInt64 & min_out, UInt64 & range_out)
{
    auto min_value = toInteger(data[0]);
    auto max_value = min_value;
    for (size_t chunk_begin = 0; chunk_begin < rows; chunk_begin += chunk_rows)
    {
        const size_t chunk_end = std::min(rows, chunk_begin + chunk_rows);
        for (size_t i = chunk_begin; i < chunk_end; ++i)
        {
            min_value = std::min(min_value, toInteger(data[i]));
            max_value = std::max(max_value, toInteger(data[i]));
        }
        /// The difference of the two's complement representations is right for signed keys as well.
        if (common::subIgnoreOverflow(static_cast<UInt64>(max_value), static_cast<UInt64>(min_value)) >= max_range)
            return false;
    }
    min_out = static_cast<UInt64>(min_value);
    range_out = common::subIgnoreOverflow(static_cast<UInt64>(max_value), static_cast<UInt64>(min_value)) + 1;
    return true;
}

template <bool first, typename T>
void addKeyToCells(const T * __restrict data, size_t rows, UInt64 min_value, UInt32 stride, UInt32 * __restrict cells)
{
    for (size_t i = 0; i < rows; ++i)
    {
        const UInt32 offset = static_cast<UInt32>(common::subIgnoreOverflow(static_cast<UInt64>(toInteger(data[i])), min_value)) * stride;
        if constexpr (first)
            cells[i] = offset;
        else
            cells[i] += offset;
    }
}

}

bool DirectIndex::build(
    const ColumnRawPtrs & key_columns, size_t row_begin_, size_t row_end, UInt64 max_cells, bool count_rows, DirectIndexStats & stats)
{
    const size_t rows = row_end - row_begin_;
    if (rows < min_rows || rows > std::numeric_limits<UInt32>::max() || max_cells == 0 || key_columns.size() > max_keys)
        return false;
    if (stats.failed_blocks >= max_failed_blocks)
    {
        ++stats.skipped_blocks;
        if (stats.skipped_blocks % retry_period != 0)
            return false;
    }

    row_begin = row_begin_;
    counts_rows = count_rows;
    if (!findCells(key_columns, rows, std::min(max_cells, max_cells_limit)))
    {
        ++stats.failed_blocks;
        return false;
    }
    stats.failed_blocks = 0;
    return true;
}

bool DirectIndex::findCells(const ColumnRawPtrs & key_columns, size_t rows, UInt64 max_cells)
{
    const size_t keys_size = key_columns.size();
    std::array<UInt64, max_keys> mins{};
    std::array<UInt64, max_keys> ranges{};
    size_t num_cells = 1;
    for (size_t j = 0; j < keys_size; ++j)
    {
        if (!withIntegerValues(*key_columns[j], [&](const auto * data)
            {
                return findRange(data + row_begin, rows, max_cells / num_cells, mins[j], ranges[j]);
            }))
            return false;
        num_cells *= ranges[j];
    }

    row_cells.resize(rows);
    counts.assign(num_cells, UInt32{0});
    first_rows.resize(num_cells);
    const size_t max_used_cells = rows / min_rows_per_key;
    used_cells.resize(max_used_cells);

    UInt32 * __restrict row_cells_data = row_cells.data();
    UInt32 * __restrict counts_data = counts.data();
    UInt32 * __restrict first_rows_data = first_rows.data();
    UInt32 * __restrict used_cells_data = used_cells.data();
    size_t used = 0;

    /// Registers the first row of a cell; false when the block has too many distinct keys.
    const auto use_cell = [&](UInt32 cell, size_t row) ALWAYS_INLINE
    {
        if (used == max_used_cells)
            return false;
        first_rows_data[cell] = static_cast<UInt32>(row);
        used_cells_data[used] = cell;
        ++used;
        return true;
    };
    const auto count_row = [&](size_t row) ALWAYS_INLINE
    {
        const UInt32 cell = row_cells_data[row];
        const UInt32 count = counts_data[cell];
        counts_data[cell] = count + 1;
        return count != 0 || use_cell(cell, row);
    };

    for (size_t chunk_begin = 0; chunk_begin < rows; chunk_begin += chunk_rows)
    {
        const size_t chunk_end = std::min(rows, chunk_begin + chunk_rows);

        /// The cell of a row: the offsets of its keys from the smallest ones, the last key varying fastest.
        UInt32 stride = 1;
        for (size_t k = keys_size; k > 0; --k)
        {
            const size_t j = k - 1;
            withIntegerValues(*key_columns[j], [&](const auto * data)
            {
                const auto * chunk_data = data + row_begin + chunk_begin;
                if (k == keys_size)
                    addKeyToCells<true>(chunk_data, chunk_end - chunk_begin, mins[j], stride, row_cells_data + chunk_begin);
                else
                    addKeyToCells<false>(chunk_data, chunk_end - chunk_begin, mins[j], stride, row_cells_data + chunk_begin);
                return true;
            });
            stride *= static_cast<UInt32>(ranges[j]);
        }

        size_t row = chunk_begin;
        if (!counts_rows)
        {
            for (; row < chunk_end; ++row)
            {
                const UInt32 cell = row_cells_data[row];
                if (counts_data[cell] == 0)
                {
                    if (!use_cell(cell, row))
                        return false;
                    counts_data[cell] = 1;
                }
            }
            continue;
        }

        /// A group of rows of one cell is added at once: counting it row by row makes each row wait for the previous store.
        for (; row + count_group_rows <= chunk_end; row += count_group_rows)
        {
            const UInt32 cell = row_cells_data[row];
            UInt32 diff = 0;
            for (size_t k = 1; k < count_group_rows; ++k)
                diff |= row_cells_data[row + k] ^ cell;
            if (diff == 0)
            {
                if (counts_data[cell] == 0 && !use_cell(cell, row))
                    return false;
                counts_data[cell] += static_cast<UInt32>(count_group_rows);
                continue;
            }
            for (size_t k = row; k < row + count_group_rows; ++k)
                if (!count_row(k))
                    return false;
        }
        for (; row < chunk_end; ++row)
            if (!count_row(row))
                return false;
    }

    num_used_cells = used;
    return true;
}

}
