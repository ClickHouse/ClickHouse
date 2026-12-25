#pragma once

#include <Common/ByteMatchMask.h>
#include <Formats/DelimitedTextFieldIndex.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/ReadBuffer.h>

#include <algorithm>
#include <bit>
#include <limits>

namespace DB
{

/// Skips up to `max_rows` rows of the text in [begin, end), for the formats where every '\n' ends a row and no other byte matters.
/// Unlike with `DelimitedTextFieldIndex::skipRowsTSV`, both `begin` and the returned `end` can be in the middle of a row:
/// the returned `end` is where the scan has stopped, so the caller does not scan anything twice.
inline DelimitedTextFieldIndex::SkippedRows skipRowsEndingWithNewline(const char * begin, const char * end, size_t max_rows)
{
    const char * pos = begin;
    size_t rows = 0;
    for (; rows < max_rows && end - pos >= 64; pos += 64)
    {
        UInt64 newlines = byteMatchMask64(pos, '\n');
        const size_t count = std::popcount(newlines);
        if (count >= max_rows - rows)
        {
            for (size_t i = rows + 1; i < max_rows; ++i)
                newlines &= newlines - 1; /// Clear the lowest set bit.
            return {.rows = max_rows, .end = pos + std::countr_zero(newlines) + 1};
        }
        rows += count;
    }
    return {.rows = rows, .end = pos};
}

/// For the file segmentation engines of text formats (see `FormatFactory::FileSegmentationEngine`).
///
/// The loop of such an engine finds the end of every row with a separate search, which is slow for short rows, and it runs
/// in a single thread. So, before that search, the next rows are skipped many at a time if none of them can end the segment:
/// neither by the number of rows, nor by the size. The loop does the rest: the rows that are not skipped,
/// and the decision where the segment ends.
///
/// After the rows that are skipped, the loop finds the end of the next row, the one that the skipping has stopped at.
/// If too few rows are skipped to be worth it, or none, the loop also finds the ends of the rows after it: of one,
/// then of twice as many every time. Create one `RowSkipper` for each call of the engine.
class RowSkipper
{
public:
    /// Moves `pos` and increases `number_of_rows`. Returns the number of the skipped rows.
    /// `skip_rows(begin, end, max_rows)` returns `DelimitedTextFieldIndex::SkippedRows`.
    /// The engine ends the segment after a row if it has `max_rows` rows (0 means no limit) or at least `min_bytes` bytes.
    template <typename SkipRows>
    size_t skip(
        ReadBuffer & in, const Memory<> & memory, char *& pos, size_t & number_of_rows, size_t min_bytes, size_t max_rows, SkipRows && skip_rows)
    {
        if (rows_to_find_one_by_one)
        {
            --rows_to_find_one_by_one;
            return 0;
        }

        /// The line feed of a skipped row is in the scanned text, so with the text scanned up to `min_bytes - 1` bytes
        /// of the segment the size of the segment after the row is less than `min_bytes`.
        const size_t segment_bytes = memory.size() + static_cast<size_t>(pos - in.position());
        const size_t bytes_to_scan = segment_bytes + 1 < min_bytes
            ? std::min(static_cast<size_t>(in.buffer().end() - pos), min_bytes - segment_bytes - 1)
            : 0;
        const size_t rows_to_skip = !max_rows
            ? std::numeric_limits<size_t>::max()
            : (max_rows > number_of_rows + 1 ? max_rows - number_of_rows - 1 : 0);

        const DelimitedTextFieldIndex::SkippedRows skipped = skip_rows(pos, pos + bytes_to_scan, rows_to_skip);
        number_of_rows += skipped.rows;
        pos = const_cast<char *>(skipped.end);

        if (skipped.rows >= min_rows_to_skip_at_once)
        {
            next_rows_to_find_one_by_one = 1;
        }
        else
        {
            rows_to_find_one_by_one = next_rows_to_find_one_by_one;
            next_rows_to_find_one_by_one = std::min(next_rows_to_find_one_by_one * 2, max_rows_to_find_one_by_one);
        }

        return skipped.rows;
    }

private:
    static constexpr size_t min_rows_to_skip_at_once = 8;
    static constexpr size_t max_rows_to_find_one_by_one = 64;

    size_t rows_to_find_one_by_one = 0;
    size_t next_rows_to_find_one_by_one = 1;
};

}
