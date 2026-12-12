#include <DataTypes/Serializations/StringDeduplicator.h>

#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnString.h>
#include <Common/BitHelpers.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>
#include <DataTypes/Serializations/SerializationString.h>
#include <IO/ReadBuffer.h>
#include <IO/VarInt.h>
#include <base/StringViewHash.h>
#include <base/unaligned.h>

#include <bit>
#include <cstring>


namespace ProfileEvents
{
    extern const Event StringDeduplicationValuesRead;
    extern const Event StringDeduplicationValuesDeduplicated;
    extern const Event StringDeduplicationBytesDeduplicated;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int TOO_LARGE_STRING_SIZE;
}

void StringDeduplicationStats::update(size_t values, size_t stored, size_t deduplicated_bytes) const
{
    ProfileEvents::increment(ProfileEvents::StringDeduplicationValuesRead, values);
    ProfileEvents::increment(ProfileEvents::StringDeduplicationValuesDeduplicated, values - stored);
    ProfileEvents::increment(ProfileEvents::StringDeduplicationBytesDeduplicated, deduplicated_bytes);

    const size_t total_read = values_read.fetch_add(values, std::memory_order_relaxed) + values;
    const size_t total_stored = values_stored.fetch_add(stored, std::memory_order_relaxed) + stored;

    if (total_read >= MIN_VALUES_TO_EVALUATE && total_stored * 100 > total_read * MAX_STORED_VALUES_PERCENT)
        disabled.store(true, std::memory_order_relaxed);
}

StringDeduplicationStatsPtr StringDeduplicationController::getStats(const String & column_name)
{
    std::lock_guard lock(mutex);
    auto & res = stats_by_column[column_name];
    if (!res)
        res = std::make_shared<const StringDeduplicationStats>();
    return res;
}

StringDeduplicator::StringDeduplicator(StringDeduplicationStatsPtr stats_) : stats(std::move(stats_))
{
}

namespace
{

/// The largest position and size of a value that a cell of the table can hold.
constexpr size_t MAX_CELL_VALUE = std::numeric_limits<UInt32>::max();

/// Up to eight first bytes of a value, without reading past its end.
ALWAYS_INLINE UInt64 loadPrefix(const char * data, size_t size)
{
    if (size >= 8)
        return unalignedLoad<UInt64>(data);
    if (size >= 4)
        return unalignedLoad<UInt32>(data) | (static_cast<UInt64>(unalignedLoad<UInt32>(data + size - 4)) << 32);
    if (size > 0)
        return static_cast<UInt8>(data[0])
            | (static_cast<UInt64>(static_cast<UInt8>(data[size >> 1])) << 8)
            | (static_cast<UInt64>(static_cast<UInt8>(data[size - 1])) << 16);
    return 0;
}

/// The first bytes alone make a poor hash: values of one column often share a long prefix
/// (URLs of one site), and then all of them would compete for one cell of the table. The size and
/// the last bytes tell such values apart. The arithmetic wraps around on purpose.
ALWAYS_INLINE_NO_SANITIZE_UNSIGNED_OVERFLOW UInt64 hashValue(const char * data, size_t size)
{
    UInt64 x = loadPrefix(data, size) ^ (size * 0x9E3779B97F4A7C15ULL);
    if (size > 8)
    {
        const UInt64 suffix = unalignedLoad<UInt64>(data + size - 8);
        x = (x ^ std::rotl(suffix, 29)) + suffix;
    }
    return x * 0xD6E8FEB86659FD93ULL;
}

ALWAYS_INLINE bool equalBytes(const char * lhs, const char * rhs, size_t size)
{
#if defined(__SSE2__) || (defined(__aarch64__) && defined(__ARM_NEON))
    return memequalWide(lhs, rhs, size);
#else
    return 0 == memcmp(lhs, rhs, size);
#endif
}

}

template <typename SizeReader>
void StringDeduplicator::deserializeImpl(ColumnReplicated & column, ReadBuffer & istr, size_t limit, SizeReader && read_size)
{
    /// The limit may be much greater than the number of values in the stream, and it sizes the buffer of indexes.
    while (limit)
    {
        const size_t batch_limit = std::min(limit, MAX_BATCH_SIZE);
        const size_t num_values = deserializeBatch(column, istr, batch_limit, read_size);
        if (num_values < batch_limit)
            break;
        limit -= num_values;
    }
}

template <typename SizeReader>
size_t StringDeduplicator::deserializeBatch(ColumnReplicated & column, ReadBuffer & istr, size_t limit, SizeReader & read_size)
{
    auto & nested = assert_cast<ColumnString &>(*column.getNestedColumn());
    ColumnString::Chars & chars = nested.getChars();
    ColumnString::Offsets & offsets = nested.getOffsets();

    /// A new column: forget the rows of the previous one, so that the result does not depend on it.
    if (table.empty() || offsets.empty())
        table.assign(TABLE_SIZE, Cell{.row = NO_ROW, .tag = 0, .begin = 0, .size = 0});

    const size_t initial_nested_rows = offsets.size();
    const size_t initial_offset = chars.size();

    /// The rows of the nested column are numbered with 32 bits in the table and in the buffer of indexes.
    /// A column that large does not happen, but if it does, stop looking for repetitions.
    /// Stop it as well when the values of the column turned out to be different, which is found out
    /// between the batches (by this reader or by another one): the column of the block that is being read
    /// is a `ColumnReplicated` already, but the rest of its values do not have to pay for the lookups.
    const bool find_matches = initial_nested_rows + limit < NO_ROW && stats->isEnabled();

    indexes_buffer.resize(limit);
    UInt32 * indexes = indexes_buffer.data();
    Cell * cells = table.data();

    size_t nested_rows = initial_nested_rows;
    size_t offset = initial_offset;
    size_t num_values = 0;
    size_t deduplicated_bytes = 0;

    /// The row of the nested column that holds the previous value. Checking it first is cheaper
    /// than the table and catches the runs of equal values, which are frequent in sorted data.
    size_t prev_row = NO_ROW;
    size_t prev_begin = 0;
    size_t prev_size = 0;

    /// Avoid resizing in the loop: let the size be the capacity, and set the real size at the end.
    chars.resize(std::max(chars.capacity(), static_cast<size_t>(4096)));

    try
    {
        for (; num_values < limit; ++num_values)
        {
            UInt64 size = 0;
            if (!read_size(size))
                break;

            if (unlikely(size > SerializationString::MAX_STRING_SIZE))
                throw Exception(
                    ErrorCodes::TOO_LARGE_STRING_SIZE,
                    "Too large string size: {}. The maximum is: {}.",
                    size,
                    SerializationString::MAX_STRING_SIZE);

            /// Make room for the value even if it is not going to be stored: a value that is not
            /// entirely in the buffer is read into its future place and is dropped from there if it repeats.
            if (unlikely(offset + size > chars.size()))
                chars.resize_exact(roundUpToPowerOfTwoOrZero(std::max<size_t>(offset + size, chars.size() * 2)));

            char * const place = reinterpret_cast<char *>(chars.data()) + offset;

            /// An empty value is "read" into its place too: the buffer may be empty and its pointers null.
            const char * value = place;
            bool in_buffer = false;
            if (size)
            {
                if (likely(size <= istr.available()))
                {
                    value = istr.position();
                    in_buffer = true;
                }
                else
                    istr.readStrict(place, size);
            }

            const char * const chars_data = reinterpret_cast<const char *>(chars.data());

            size_t row = NO_ROW;
            size_t row_begin = 0;
            Cell * cell = nullptr;
            UInt32 tag = 0;

            if (size == prev_size && prev_row != NO_ROW && equalBytes(chars_data + prev_begin, value, size))
            {
                row = prev_row;
                row_begin = prev_begin;
            }
            else if (find_matches)
            {
                const UInt64 hash = hashValue(value, size);
                cell = &cells[hash >> (64 - TABLE_BITS)];
                tag = static_cast<UInt32>(hash >> (64 - TABLE_BITS - 32));

                /// The tag and the size reject almost every different value. The offsets tell that
                /// the cell is about a row of this column, and then the bytes to compare are inside of it.
                if (cell->tag == tag
                    && cell->size == size
                    && cell->row < nested_rows
                    && offsets[static_cast<ssize_t>(cell->row) - 1] == cell->begin
                    && offsets[cell->row] == cell->begin + size
                    && equalBytes(chars_data + cell->begin, value, size))
                {
                    row = cell->row;
                    row_begin = cell->begin;
                }
            }

            if (row == NO_ROW)
            {
                if (in_buffer)
                    memcpy(place, value, size);

                row = nested_rows;
                row_begin = offset;
                offset += size;
                offsets.push_back(offset);
                ++nested_rows;

                /// A value that is too far or too long for a cell is stored without being remembered.
                if (cell && row_begin <= MAX_CELL_VALUE && size <= MAX_CELL_VALUE)
                {
                    *cell = Cell{
                        .row = static_cast<UInt32>(row),
                        .tag = tag,
                        .begin = static_cast<UInt32>(row_begin),
                        .size = static_cast<UInt32>(size)};
                }
            }
            else
            {
                deduplicated_bytes += size;
            }

            if (in_buffer)
                istr.position() += size;

            indexes[num_values] = static_cast<UInt32>(row);

            /// Without the match finder every value has to be stored, the equal ones too.
            if (find_matches)
            {
                prev_row = row;
                prev_begin = row_begin;
                prev_size = size;
            }
        }
    }
    catch (...)
    {
        /// Leave the column as it was: the indexes of the values read by this call are not there yet.
        offsets.resize_assume_reserved(initial_nested_rows);
        chars.resize_assume_reserved(initial_offset);
        throw;
    }

    /// The capacity stays for the next call for the same column.
    chars.resize_assume_reserved(offset);

    if (find_matches)
    {
        column.getIndexes().insertIndexes(indexes, num_values, nested_rows ? nested_rows - 1 : 0);
        stats->update(num_values, nested_rows - initial_nested_rows, deduplicated_bytes);
    }
    else
    {
        /// Every value was stored.
        column.getIndexes().insertIndexesRange(initial_nested_rows, num_values);
    }

    return num_values;
}

void StringDeduplicator::deserializeWithInlineSizes(ColumnReplicated & column, ReadBuffer & istr, size_t limit)
{
    deserializeImpl(column, istr, limit, [&](UInt64 & size)
    {
        if (istr.eof())
            return false;
        readVarUInt(size, istr);
        return true;
    });
}

void StringDeduplicator::deserializeWithKnownSizes(ColumnReplicated & column, ReadBuffer & istr, const UInt64 * sizes, size_t num_values)
{
    deserializeImpl(column, istr, num_values, [&](UInt64 & size)
    {
        size = *sizes;
        ++sizes;
        return true;
    });
}

}
