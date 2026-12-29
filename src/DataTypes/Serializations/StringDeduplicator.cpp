#include <DataTypes/Serializations/StringDeduplicator.h>

#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsCommon.h>
#include <Common/BitHelpers.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/assert_cast.h>
#include <Common/memcpySmall.h>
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

namespace
{

/// The share of the values that may turn out to be different for the deduplication to go on.
/// A costly function is calculated once for the values that repeat, so a few of them are enough.
/// An operation that skips the repeated values does not save more on a value than finding it has cost,
/// so most of the values have to repeat: measured on `GROUP BY` by a column of URLs, it still loses 5% to 8%
/// with 16 threads when 64% of the values repeat, and wins 5% to 10% when 90% of them repeat.
size_t getMaxStoredValuesPercent(StringDeduplicationUse use)
{
    switch (use)
    {
        case StringDeduplicationUse::None: return 0;
        case StringDeduplicationUse::RepeatedValuesAreSkipped: return 25;
        case StringDeduplicationUse::CostlyFunction: return 80;
        case StringDeduplicationUse::Unconditional: return 50;
    }
}

}

StringDeduplicationStats::StringDeduplicationStats(StringDeduplicationUse use_)
    : use(use_), max_stored_values_percent(getMaxStoredValuesPercent(use_))
{
}

void StringDeduplicationStats::update(size_t values, size_t stored, size_t stored_bytes, size_t deduplicated_bytes) const
{
    ProfileEvents::increment(ProfileEvents::StringDeduplicationValuesRead, values);
    ProfileEvents::increment(ProfileEvents::StringDeduplicationValuesDeduplicated, values - stored);
    ProfileEvents::increment(ProfileEvents::StringDeduplicationBytesDeduplicated, deduplicated_bytes);

    const size_t total_read = values_read.fetch_add(values, std::memory_order_relaxed) + values;
    const size_t total_stored = values_stored.fetch_add(stored, std::memory_order_relaxed) + stored;
    bytes_stored.fetch_add(stored_bytes, std::memory_order_relaxed);

    if (total_read >= MIN_VALUES_TO_EVALUATE && total_stored * 100 > total_read * max_stored_values_percent)
        disabled.store(true, std::memory_order_relaxed);
}

StringDeduplicationStats::Expectation StringDeduplicationStats::getExpectedToBeStored(size_t values) const
{
    const size_t total_read = values_read.load(std::memory_order_relaxed);
    if (!total_read)
        return {};

    /// The counters are updated one after another, so they may be a batch apart: it is an estimate.
    /// It is not extrapolated beyond the values read so far: the number of values asked for may be much greater
    /// than the number of values in the stream, and a few long values read first would make it expect gigabytes
    /// (a column of strings of a few megabytes, of which only a couple were read, and a batch of thousands of values).
    const double share = std::min(1.0, static_cast<double>(values) / static_cast<double>(total_read));
    return {
        .values = std::min(values, static_cast<size_t>(share * static_cast<double>(values_stored.load(std::memory_order_relaxed)))),
        .bytes = std::min(MAX_EXPECTED_BYTES, static_cast<size_t>(share * static_cast<double>(bytes_stored.load(std::memory_order_relaxed))))};
}

StringDeduplicationController::StringDeduplicationController(double min_compression_ratio_, std::optional<Uses> uses_)
    : min_compression_ratio(min_compression_ratio_), uses(std::move(uses_))
{
}

StringDeduplicationUse StringDeduplicationController::getUse(const String & column_name) const
{
    if (!uses)
        return StringDeduplicationUse::Unconditional;

    const auto it = uses->find(column_name);
    return it == uses->end() ? StringDeduplicationUse::None : it->second;
}

StringDeduplicationStatsPtr StringDeduplicationController::getStats(const String & column_name)
{
    std::lock_guard lock(mutex);
    auto & res = stats_by_column[column_name];
    if (!res)
        res = std::make_shared<const StringDeduplicationStats>(getUse(column_name));
    return res;
}

StringDeduplicator::StringDeduplicator(StringDeduplicationStatsPtr stats_) : stats(std::move(stats_))
{
}

bool StringDeduplicator::isEnabled() const
{
    if (!stats->isEnabled())
        return false;

    /// What skips the repeated values saves on a row about as much as finding its value has cost, and skipping
    /// a value that is not needed costs about as much as copying it. So when only a few rows of the block are
    /// needed, there is too little to win. A costly function is still worth it: it runs on the needed rows only.
    if (stats->getUse() == StringDeduplicationUse::RepeatedValuesAreSkipped
        && rows_filter.data && rows_filter.num_needed * MIN_NEEDED_ROWS_DIVISOR < rows_filter.size)
        return false;

    return true;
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
void StringDeduplicator::deserializeImpl(
    ColumnReplicated & column, ReadBuffer & istr, size_t limit, SizeReader && read_size, bool sizes_are_inline)
{
    if (column.empty() || current_column != &column || current_column_rows != column.size())
    {
        /// Another column. If it is not empty, somebody else has filled it, so the sizes of its values are not known.
        current_column = column.empty() ? &column : nullptr;
        current_column_rows = 0;
        current_column_bytes = 0;
    }

    /// The limit may be much greater than the number of values in the stream, and it sizes the buffer of indexes.
    while (limit)
    {
        const size_t batch_limit = std::min(limit, stats->isEvaluated() ? MAX_BATCH_SIZE : MAX_BATCH_SIZE_BEFORE_EVALUATION);

        /// The filter is about the rows of the column, and the batch continues the column.
        /// The rows that the filter does not cover are needed.
        const size_t first_row = column.size();
        const UInt8 * needed = nullptr;
        if (rows_filter.data && first_row + batch_limit <= rows_filter.size)
            needed = rows_filter.data + first_row;

        const size_t num_values = deserializeBatch(column, istr, batch_limit, read_size, sizes_are_inline, needed, rows_filter.skip_all);
        if (num_values < batch_limit)
            break;
        limit -= num_values;
    }
}

template <typename SizeReader>
size_t StringDeduplicator::deserializeBatch(
    ColumnReplicated & column, ReadBuffer & istr, size_t limit, SizeReader & read_size, bool sizes_are_inline,
    const UInt8 * needed, bool skip_all)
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

    /// The values that are not needed (see `RowsFilter`): how many of them there are, and the row
    /// of the nested column that their rows refer to. It is an empty value if the column has no other yet.
    size_t num_skipped = 0;
    size_t num_placeholders = 0;
    size_t placeholder_row = NO_ROW;

    /// The total size of the values, the ones that are not stored too.
    size_t total_bytes = 0;

    /// The bytes of the values that are skipped and are not passed in the stream yet: the values that follow
    /// one another are skipped at once, which is cheaper than to pass every one of them.
    size_t bytes_to_skip = 0;

    /// The row of the nested column that holds the previous value. Checking it first is cheaper
    /// than the table and catches the runs of equal values, which are frequent in sorted data.
    size_t prev_row = NO_ROW;
    size_t prev_begin = 0;
    size_t prev_size = 0;

    /// Avoid resizing in the loop: let the size be the capacity, and set the real size at the end.
    /// The capacity is what the values are expected to take, by the values of the column read so far
    /// (in this block or in another one, by this reader or by another one): a column that grows
    /// by doubling is copied on every step, which costs as much as storing its values once more.
    if (find_matches && !skip_all)
    {
        const size_t num_needed = needed ? countBytesInFilter(needed, 0, limit) : limit;
        const auto expected = stats->getExpectedToBeStored(num_needed);
        chars.reserve(initial_offset + expected.bytes + expected.bytes / 8);
        offsets.reserve(initial_nested_rows + expected.values + expected.values / 8);
    }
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

            total_bytes += size;

            if (skip_all || (needed && !needed[num_values]))
            {
                if (sizes_are_inline)
                    istr.ignore(size);
                else
                    bytes_to_skip += size;

                if (unlikely(placeholder_row == NO_ROW))
                {
                    if (nested_rows == 0)
                    {
                        offsets.push_back(offset);
                        ++nested_rows;
                        ++num_placeholders;
                    }
                    placeholder_row = nested_rows - 1;
                }

                indexes[num_values] = static_cast<UInt32>(placeholder_row);
                ++num_skipped;
                continue;
            }

            if (bytes_to_skip)
            {
                istr.ignore(bytes_to_skip);
                bytes_to_skip = 0;
            }

            /// Make room for the value even if it is not going to be stored: a value that is not
            /// entirely in the buffer is read into its future place and is dropped from there if it repeats.
            if (unlikely(offset + size > chars.size()))
                chars.resize_exact(roundUpToPowerOfTwoOrZero(std::max<size_t>(offset + size, chars.size() * 2)));

            char * const place = reinterpret_cast<char *>(chars.data()) + offset;

            /// An empty value is "read" into its place too: the buffer may be empty and its pointers null.
            const char * value = place;
            bool in_buffer = false;
            /// Whether the value can be copied from the buffer in pieces of 16 bytes, reading up to 15 bytes
            /// after its end. The column always has that many bytes after the place of a value (its padding).
            bool can_overread = false;
            if (size)
            {
                if (likely(size <= istr.available()))
                {
                    value = istr.position();
                    in_buffer = true;
                    can_overread = size + 15 <= istr.available();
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
                if (likely(can_overread))
                    memcpySmallAllowReadWriteOverflow15(place, value, size);
                else if (in_buffer)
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

        if (bytes_to_skip)
            istr.ignore(bytes_to_skip);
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

    if (current_column == &column)
    {
        current_column_rows += num_values;
        current_column_bytes += total_bytes;
    }

    if (find_matches)
    {
        column.getIndexes().insertIndexes(indexes, num_values, nested_rows ? nested_rows - 1 : 0);
        /// Only the values that went through the match finder tell how well the column deduplicates.
        if (num_values != num_skipped)
            stats->update(
                num_values - num_skipped, nested_rows - initial_nested_rows - num_placeholders, offset - initial_offset, deduplicated_bytes);
    }
    else if (num_skipped)
    {
        column.getIndexes().insertIndexes(indexes, num_values, nested_rows ? nested_rows - 1 : 0);
    }
    else
    {
        /// Every value was stored.
        column.getIndexes().insertIndexesRange(initial_nested_rows, num_values);
    }

    return num_values;
}

std::optional<size_t> StringDeduplicator::tryGetBytesOfValues(const IColumn & column) const
{
    if (current_column != &column || current_column_rows != column.size())
        return {};
    return current_column_bytes;
}

void StringDeduplicator::deserializeWithInlineSizes(ColumnReplicated & column, ReadBuffer & istr, size_t limit)
{
    deserializeImpl(column, istr, limit, [&](UInt64 & size)
    {
        if (istr.eof())
            return false;
        readVarUInt(size, istr);
        return true;
    }, /*sizes_are_inline=*/ true);
}

void StringDeduplicator::deserializeWithKnownSizes(ColumnReplicated & column, ReadBuffer & istr, const UInt64 * sizes, size_t num_values)
{
    deserializeImpl(column, istr, num_values, [&](UInt64 & size)
    {
        size = *sizes;
        ++sizes;
        return true;
    }, /*sizes_are_inline=*/ false);
}

}
