#pragma once

#include <Common/ByteMatchMask.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/ReadBuffer.h>

#include <algorithm>
#include <limits>

namespace DB
{

/// For the file segmentation engines of text formats whose rows end with '\n' (see `FormatFactory::FileSegmentationEngine`).
///
/// Such an engine searches for the end of every row separately, and with short rows that search becomes the bottleneck
/// of parallel parsing, which runs the engine in a single thread. Call this at the start of each iteration of the engine
/// loop: it counts the following rows in bulk, as long as they contain none of the bytes `special` (whatever the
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
    if constexpr (!has_byte_match_mask)
        return;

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
