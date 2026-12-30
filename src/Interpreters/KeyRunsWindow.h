#pragma once

#include <base/defines.h>
#include <base/simd.h>
#include <base/types.h>

#include <bit>

namespace DB
{

/// `runEndsInWindow` marks the run ends of a window in a `UInt64`, one bit per row, so a window has 64 rows.
constexpr size_t key_runs_window_rows = 64;

/// Sets bit `i` when the keys of rows `i` and `i + 1` of a window differ, and always the bit of its last row.
/// The caller guarantees that `keys` holds 65 keys: the window's rows and the row after it. The callers use it
/// only on little-endian targets.
template <typename Key>
ALWAYS_INLINE UInt64 runEndsInWindow(const Key * keys)
{
    static constexpr size_t lanes = 32 / sizeof(Key);
    using Keys = VectorType<Key, lanes>;
    static_assert(std::endian::native == std::endian::little);

    UInt64 run_ends = 0;
    for (size_t i = 0; i < key_runs_window_rows; i += lanes)
    {
        Keys current;
        Keys next;
        SIMD::load(current, keys + i);
        SIMD::load(next, keys + i + 1);
        run_ends |= static_cast<UInt64>(SIMD::bitMaskOfNonZero(Keys(current ^ next))) << i;
    }
    return run_ends | (1ULL << (key_runs_window_rows - 1));
}

}
