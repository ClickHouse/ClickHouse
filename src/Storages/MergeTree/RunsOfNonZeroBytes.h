#pragma once

#include <Columns/ColumnsCommon.h>
#include <base/types.h>

#include <bit>
#include <cstring>

namespace DB
{

/// Calls `f(begin, end)` for every maximal run of non-zero bytes, from left to right. The cost depends on the number
/// of runs and not on the number of non-zero bytes, and there is no branch per byte.
template <typename F>
void forEachRunOfNonZeroBytes(const UInt8 * bytes, size_t size, F && f)
{
    size_t run_begin = 0;
    bool in_run = false;

    auto process_word = [&](UInt64 word, size_t offset)
    {
        /// Bits that differ from their predecessor are the borders of the runs.
        UInt64 borders = word ^ ((word << 1) | static_cast<UInt64>(in_run));
        while (borders)
        {
            const size_t position = offset + std::countr_zero(borders);
            borders &= borders - 1;
            if (in_run)
                f(run_begin, position);
            else
                run_begin = position;
            in_run = !in_run;
        }
    };

    size_t pos = 0;
    for (; pos + 64 <= size; pos += 64)
        process_word(bytes64MaskToBits64Mask(bytes + pos), pos);

    if (pos < size)
    {
        UInt8 tail[64] = {};
        memcpy(tail, bytes + pos, size - pos);
        process_word(bytes64MaskToBits64Mask(tail), pos);
    }

    if (in_run)
        f(run_begin, size);
}

}
