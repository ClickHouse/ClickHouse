#pragma once

#include <Columns/ColumnsCommon.h>
#include <Columns/CompressTable.h>
#include <base/defines.h>
#include <base/simd.h>
#include <base/simd_intrinsics.h>
#include <base/types.h>

#include <bit>
#include <cstring>


namespace DB
{

/// Clears the lowest set bit. Clang turns this into `blsr` where the target has BMI.
inline UInt64 blsr(UInt64 mask)
{
    return mask & (mask - 1);
}

#if defined(__SSSE3__) || CH_SIMD_ARM

/// One shuffle stores a whole vector of `COMPRESS_ROWS` elements from the current count, which can be past all selected rows.
template <size_t ELEMENT_WIDTH>
constexpr size_t COMPRESS_MAX_OVERWRITE = COMPRESS_ROWS<ELEMENT_WIDTH> * ELEMENT_WIDTH;

/// Writes the rows of the block at `data_pos` selected by `mask` to `res` and returns their number. Mixed blocks are compressed
/// with a table-driven byte shuffle. Up to `COMPRESS_MAX_OVERWRITE` bytes past the returned count may be written.
/// `res` may alias `data_pos` if it is not ahead of it (filtering in place): each store ends within the rows already loaded.
template <typename T, size_t SIMD_ELEMENTS>
ALWAYS_INLINE size_t compressBlock(UInt64 mask, const T * data_pos, T * res)
{
    static_assert(SIMD_ELEMENTS == 64 && (sizeof(T) == 1 || sizeof(T) == 2 || sizeof(T) == 4 || sizeof(T) == 8));
    static constexpr size_t ELEMENT_WIDTH = sizeof(T);
    static constexpr size_t ROWS = COMPRESS_ROWS<ELEMENT_WIDTH>;
    static constexpr size_t BYTES = ROWS * ELEMENT_WIDTH;
    static constexpr UInt64 ROWS_MASK = (1ULL << ROWS) - 1;

    if (mask == static_cast<UInt64>(-1))
    {
        memmove(res, data_pos, SIMD_ELEMENTS * ELEMENT_WIDTH);
        return SIMD_ELEMENTS;
    }

    size_t count = 0;
    if (static_cast<size_t>(std::popcount(mask)) <= SIMD_ELEMENTS / ROWS)
    {
        /// Few selected rows: copying them one by one is cheaper than one shuffle per `ROWS` rows.
        while (mask)
        {
            res[count] = data_pos[std::countr_zero(mask)];
            ++count;
            mask = blsr(mask);
        }
        return count;
    }

    for (size_t i = 0; i < SIMD_ELEMENTS; i += ROWS, mask >>= ROWS)
    {
        const UInt64 rows_mask = mask & ROWS_MASK;
#if defined(__AVX2__)
        if constexpr (COMPRESS_DWORDS<ELEMENT_WIDTH>)
        {
            UInt32x8 source;
            SIMD::load(source, data_pos + i);
            UInt8x8 control_bytes;
            SIMD::load(control_bytes, compress_table<ELEMENT_WIDTH>[rows_mask].data());
            const UInt32x8 compressed = permute(source, __builtin_convertvector(control_bytes, UInt32x8));
            SIMD::store(res + count, compressed);
            count += std::popcount(rows_mask);
            continue;
        }
#endif
        UInt8x16 source{};
        memcpy(&source, data_pos + i, BYTES);
        UInt8x16 control;
        SIMD::load(control, compress_table<ELEMENT_WIDTH>[rows_mask].data());
        const UInt8x16 compressed = SIMD::shuffleBytes(source, control);
        memcpy(res + count, &compressed, BYTES);
        count += std::popcount(rows_mask);
    }
    return count;
}

/// Filters whole blocks of `SIMD_ELEMENTS` rows into `res_data`.
template <typename T, typename Container, size_t SIMD_ELEMENTS>
void doFilterAlignedShuffle(const UInt8 *& filt_pos, const UInt8 *& filt_end_aligned, const T *& data_pos, Container & res_data)
{
    /// The writes of `compressBlock` past the selected rows land in the right padding, so an exact `result_size_hint` is kept.
    static_assert(Container::pad_right >= COMPRESS_MAX_OVERWRITE<sizeof(T)>);

    size_t current_offset = res_data.size();
    /// Use the capacity reserved from `result_size_hint` without reallocating.
    size_t reserve_size = res_data.capacity();
    res_data.resize(reserve_size);
    size_t alloc_size = SIMD_ELEMENTS * 2;
    /// A local copy: the compiler cannot keep `res_data.data()` in a register across byte stores that may alias it.
    T * res = res_data.data();

    while (filt_pos < filt_end_aligned)
    {
        const UInt64 mask = bytes64MaskToBits64Mask(filt_pos);
        /// Skipping empty blocks also keeps an empty array, which points to shared static memory, from being written.
        if (mask)
        {
            if (reserve_size - current_offset < static_cast<size_t>(std::popcount(mask))) [[unlikely]]
            {
                reserve_size += alloc_size;
                res_data.resize(reserve_size);
                res = res_data.data();
                alloc_size *= 2;
            }
            current_offset += compressBlock<T, SIMD_ELEMENTS>(mask, data_pos, res + current_offset);
        }

        filt_pos += SIMD_ELEMENTS;
        data_pos += SIMD_ELEMENTS;
    }
    res_data.resize_exact(current_offset);
}

/// Filters whole blocks of `SIMD_ELEMENTS` rows in place: `res` is the start of the values at `data_pos`. Returns the number of
/// values kept.
template <typename T, size_t SIMD_ELEMENTS>
size_t doFilterAlignedShuffleInPlace(const UInt8 *& filt_pos, const UInt8 * filt_end_aligned, const T *& data_pos, T * res)
{
    size_t count = 0;
    for (; filt_pos < filt_end_aligned; filt_pos += SIMD_ELEMENTS, data_pos += SIMD_ELEMENTS)
        count += compressBlock<T, SIMD_ELEMENTS>(bytes64MaskToBits64Mask(filt_pos), data_pos, res + count);
    return count;
}

#endif

}
