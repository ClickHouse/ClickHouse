#pragma once

#include <Columns/findEqualRangeEndAssumeSorted.h>
#include <base/defines.h>
#include <base/types.h>
#include <Common/NaNUtils.h>

#include <algorithm>
#include <bit>
#include <cstddef>
#include <cstring>
#include <type_traits>

namespace DB
{

/// How `findEqualRangeEndOfValuesAssumeSorted` compares the values with the value `ref` at the start of the run; for
/// floats the result is the same as `CompareHelper<T>::equals`.
enum class RunEquality : uint8_t
{
    /// `value == ref`: integers, and floats when `ref` is not `NaN` and `nan_direction_hint != 0`.
    Equal,
    /// `value` is `NaN`: floats when `ref` is `NaN` and `nan_direction_hint != 0`.
    NaN,
    /// `value == ref` or `value` is `NaN`: floats when `ref` is not `NaN` and `nan_direction_hint == 0`.
    EqualOrNaN,
};

namespace detail
{

/// Compares 64 bytes of values with `ref` at once. Floats and integers of up to 8 bytes are lanes; wider integers are
/// compared by their 8-byte words, which is the same as comparing them.
template <typename T, RunEquality equality>
class EqualRangeEndOfValues
{
    using Lane = std::conditional_t<
        std::is_floating_point_v<T>,
        T,
        std::conditional_t<
            sizeof(T) == 1,
            uint8_t,
            std::conditional_t<sizeof(T) == 2, uint16_t, std::conditional_t<sizeof(T) == 4, uint32_t, uint64_t>>>>;
    static constexpr size_t words = sizeof(T) / sizeof(Lane);
    static constexpr size_t lanes = 64 / sizeof(Lane);
    using Lanes = Lane __attribute__((ext_vector_type(lanes)));
    using Mask = bool __attribute__((ext_vector_type(lanes)));
    using MaskBits = std::conditional_t<
        lanes == 8,
        uint8_t,
        std::conditional_t<lanes == 16, uint16_t, std::conditional_t<lanes == 32, uint32_t, uint64_t>>>;
    static_assert(sizeof(T) % sizeof(Lane) == 0 && sizeof(Mask) == sizeof(MaskBits));
    static_assert(std::endian::native == std::endian::little);

public:
    /// Values in a block of 64 bytes.
    static constexpr size_t block = lanes / words;

    ALWAYS_INLINE EqualRangeEndOfValues(const char * data_, size_t begin)
        : data(data_)
        , ref(load(begin))
    {
        if constexpr (words == 1)
        {
            ref_lanes = std::bit_cast<Lane>(ref);
        }
        else
        {
            Lane ref_words[words];
            memcpy(ref_words, &ref, sizeof(T));
            Lane ref_lanes_array[lanes];
            for (size_t i = 0; i < lanes; ++i)
                ref_lanes_array[i] = ref_words[i % words];
            memcpy(&ref_lanes, ref_lanes_array, sizeof(ref_lanes));
        }
    }

    [[nodiscard]] ALWAYS_INLINE T load(size_t row) const
    {
        T value;
        memcpy(&value, data + row * sizeof(T), sizeof(T));
        return value;
    }

    [[nodiscard]] ALWAYS_INLINE bool notEqual(size_t row) const
    {
        const T value = load(row);
        if constexpr (equality == RunEquality::Equal)
            return value != ref;
        else if constexpr (equality == RunEquality::NaN)
            return !isNaN(value);
        else
            return value != ref && !isNaN(value);
    }

    /// The offset of the first value that differs from `ref` in the block of values at `row`, or `block` if none.
    [[nodiscard]] ALWAYS_INLINE size_t firstNotEqualInBlock(size_t row) const
    {
        Lanes values;
        memcpy(&values, data + row * sizeof(T), sizeof(values));
        Mask not_equal;
        if constexpr (equality == RunEquality::Equal)
            not_equal = __builtin_convertvector(values != ref_lanes, Mask);
        else if constexpr (equality == RunEquality::NaN)
            not_equal = __builtin_convertvector(values == values, Mask);
        else
            not_equal = __builtin_convertvector((values != ref_lanes) & (values == values), Mask);
        if (!__builtin_reduce_or(not_equal))
            return block;
        return std::countr_zero(std::bit_cast<MaskBits>(not_equal)) / words;
    }

    /// Scans two blocks one after another, then blocks at doubling distances, and finds the end between the last block
    /// that was equal and the first block that starts with a different value by binary search down to one block.
    [[nodiscard]] ALWAYS_INLINE size_t find(size_t begin, size_t end) const
    {
        /// Resolve a run of length one with a single comparison. This is the common case for high-cardinality keys,
        /// where it avoids the fixed cost of a block.
        if (begin + 1 == end || notEqual(begin + 1))
            return begin + 1;

        if (end - begin < block)
        {
            for (size_t row = begin + 2; row < end; ++row)
                if (notEqual(row))
                    return row;
            return end;
        }

        /// The values in `[begin, lo)` are equal to `ref`.
        size_t lo = begin;
        for (size_t i = 0; i < 2; ++i)
        {
            const size_t row = std::min(lo, end - block);
            const size_t offset = firstNotEqualInBlock(row);
            if (offset != block)
                return row + offset;
            lo = row + block;
            if (lo == end)
                return end;
        }

        /// The value at `hi` is not equal to `ref`.
        size_t hi = 0;
        while (true)
        {
            const size_t row = std::min(lo + (lo - begin), end - block);
            const size_t offset = firstNotEqualInBlock(row);
            if (offset == block)
            {
                lo = row + block;
                if (lo == end)
                    return end;
                continue;
            }
            /// The value at `row` is equal to `ref` (or `row` is `lo`), so the run ends inside the block.
            if (offset != 0 || row <= lo)
                return row + offset;
            hi = row;
            break;
        }

        while (hi - lo > block)
        {
            const size_t mid = lo + (hi - lo) / 2;
            if (notEqual(mid))
                hi = mid;
            else
                lo = mid + 1;
        }
        const size_t row = hi - block;
        return row + firstNotEqualInBlock(row);
    }

private:
    const char * data;
    T ref;
    Lanes ref_lanes;
};

}

/** Returns the end (exclusive) of the run of values equal to the value at `begin` within the sorted range `[begin, end)`
  * of the array of values of type `T` at `data`, as `findEqualRangeEndAssumeSorted` does, but compares 64 bytes of
  * values at once: two blocks of 64 bytes one after another, then blocks at doubling distances, then a binary search
  * down to one block. `T` is an integer (compared by its bits) or a float (see `RunEquality`).
  */
template <typename T, RunEquality equality = RunEquality::Equal>
size_t findEqualRangeEndOfValuesAssumeSorted(const void * data, size_t begin, size_t end)
{
    /// An empty range contains no run, so its end is `begin`.
    if (begin >= end)
        return begin;
    const detail::EqualRangeEndOfValues<T, equality> search(static_cast<const char *>(data), begin);
    const size_t run_end = search.find(begin, end);
    checkEqualRangeEndAssumeSorted(begin, end, run_end, [&](size_t i) { return !search.notEqual(i); });
    return run_end;
}

}
