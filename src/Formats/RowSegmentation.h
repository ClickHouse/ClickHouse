#pragma once

#include <Common/ByteMatchMask.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/ReadBuffer.h>

#include <algorithm>
#include <bit>
#include <limits>

namespace DB
{

namespace detail
{

/// Advances `pos` over at most `max_rows` rows ending with '\n' in [pos, end) and returns their number.
/// Stops at the first byte that is one of `special` (`pos` then points to it), after the `max_rows`-th '\n'
/// (`pos` then points just past it), or at the last whole 64-byte block before `end`; the caller handles the rest.
template <char... special>
size_t skipRowsEndingWithNewline(char *& pos, const char * end, size_t max_rows)
{
    /// The engines that handle '\r' take "\n\r" as one row end, so a '\n' counts only if the byte after it is known not to be
    /// '\r': not the last byte of the bytes examined in a block, which is left to the next block or to the engine.
    constexpr bool cr_is_special = ((special == '\r') || ...);

    size_t rows = 0;
    while (rows < max_rows && end - pos >= 64)
    {
        UInt64 newlines = byteMatchMask64(pos, '\n');
        const UInt64 specials = (UInt64{0} | ... | byteMatchMask64(pos, special));
        const size_t block_size = specials ? std::countr_zero(specials) : 64;
        if (specials)
            newlines &= (UInt64{1} << block_size) - 1; /// `block_size` < 64 here.

        size_t advance = block_size;
        if constexpr (cr_is_special)
        {
            if (block_size && (newlines >> (block_size - 1)) & 1)
            {
                newlines &= ~(UInt64{1} << (block_size - 1));
                advance = block_size - 1;
            }
        }

        const size_t count = std::popcount(newlines);
        if (count >= max_rows - rows)
        {
            for (size_t i = rows + 1; i < max_rows; ++i)
                newlines &= newlines - 1; /// Clear the lowest set bit.
            pos += std::countr_zero(newlines) + 1;
            return max_rows;
        }

        rows += count;
        pos += advance;
        if (specials)
            break;
    }
    return rows;
}

/// For the file segmentation engines of text formats whose rows end with '\n' (see `FormatFactory::FileSegmentationEngine`).
///
/// Such an engine searches for the end of every row separately, and with short rows that search becomes the bottleneck
/// of parallel parsing, which runs the engine in a single thread. Called at the start of each iteration of the engine
/// loop (through `RowSkipper`), it counts the following rows in bulk, as long as they contain none of the bytes `special` (whatever the
/// engine handles other than a plain '\n', e.g. quotes, escapes, '\r') and none of them can end the segment.
/// It leaves `pos` in the middle of the data the engine has not examined yet, so the engine continues as before,
/// and decides where the segment ends exactly as before.
///
/// The engine ends the segment after a row once it has read at least `min_rows` rows and either `max_rows` rows
/// (0 means no limit) or `min_bytes` bytes counted up to the end of the row.
template <char... special>
void skipRowsThatCanNotEndSegment(
    ReadBuffer & in, const Memory<> & memory, char *& pos, size_t & number_of_rows, size_t min_bytes, size_t min_rows, size_t max_rows)
{
    char * end = in.buffer().end();
    auto rows_before_max = [&]() -> size_t
    {
        if (!max_rows)
            return std::numeric_limits<size_t>::max();
        return max_rows > number_of_rows + 1 ? max_rows - number_of_rows - 1 : 0;
    };

    /// A row before the `min_rows`-th can not end the segment, whatever its size.
    if (number_of_rows + 1 < min_rows)
    {
        const size_t rows_to_skip = std::min(rows_before_max(), min_rows - number_of_rows - 1);
        const size_t skipped = skipRowsEndingWithNewline<special...>(pos, end, rows_to_skip);
        number_of_rows += skipped;
        if (skipped < rows_to_skip)
            return;
    }

    /// After that, a row can end the segment by size: skip only the rows ending before `min_bytes`. The engines count the
    /// bytes of a row up to its '\n', or past it and a '\r' that follows it, so the '\n' of a row that can reach `min_bytes`
    /// is at offset `bytes_needed - 2` or later.
    const size_t bytes_needed = min_bytes > memory.size() ? min_bytes - memory.size() : 0;
    if (bytes_needed <= 2)
        return;
    const char * limit = in.position() + std::min(bytes_needed - 2, static_cast<size_t>(end - in.position()));
    if (pos >= limit)
        return;
    number_of_rows += skipRowsEndingWithNewline<special...>(pos, limit, rows_before_max());
}

}

/// Calls `detail::skipRowsThatCanNotEndSegment` only while it pays: when the special bytes are dense (e.g. a quoted value in every
/// row), a call skips at most one row and only adds to the search of the engine, so after such a call the next
/// 1, 3, ..., 63 calls do nothing. Create one for each call of the engine.
class RowSkipper
{
public:
    template <char... special>
    void skip(ReadBuffer & in, const Memory<> & memory, char *& pos, size_t & number_of_rows, size_t min_bytes, size_t min_rows, size_t max_rows)
    {
        if (calls_to_pass)
        {
            --calls_to_pass;
            return;
        }

        const size_t rows_before = number_of_rows;
        detail::skipRowsThatCanNotEndSegment<special...>(in, memory, pos, number_of_rows, min_bytes, min_rows, max_rows);
        if (number_of_rows - rows_before <= 1)
        {
            gap = std::min<size_t>(2 * gap + 1, 63);
            calls_to_pass = gap;
        }
        else
            gap = 0;
    }

private:
    size_t gap = 0;
    size_t calls_to_pass = 0;
};

}
