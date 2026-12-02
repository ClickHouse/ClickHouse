#pragma once

#include <base/defines.h>
#include <base/types.h>

#include <array>

#if defined(__SSSE3__) || (defined(__aarch64__) && defined(__ARM_NEON))
namespace DB
{

/// Returns `source[control[i]]` in lane `i`; every index must be less than the number of lanes. Clang lowers this loop to one
/// `vpermd` for the dwords of a 32-byte vector (AVX2) and to one `pshufb` (SSSE3) or `tbl` (NEON) for the bytes of a 16-byte one.
template <typename Vector>
ALWAYS_INLINE inline Vector permute(Vector source, Vector control)
{
    Vector res{};
    for (size_t i = 0; i < sizeof(Vector) / sizeof(source[0]); ++i)
        res[i] = source[control[i]];
    return res;
}

#if defined(__AVX2__)
using UInt32x8 = UInt32 __attribute__((vector_size(32)));
using UInt8x8 = UInt8 __attribute__((vector_size(8)));

/// 4 and 8-byte elements are permuted as dwords in a 32-byte vector (`vpermd`), which moves twice as many rows per lookup.
/// It needs AVX2: without it the 32-byte permute is split or scalarized and is slower than two 16-byte shuffles.
/// NEON has no such permute, so ARM keeps the 16-byte shuffle.
template <size_t ELEMENT_WIDTH>
constexpr bool COMPRESS_DWORDS = ELEMENT_WIDTH >= 4;
#else
template <size_t ELEMENT_WIDTH>
constexpr bool COMPRESS_DWORDS = false;
#endif

/// The bytes one shuffle reads: 32 for `COMPRESS_DWORDS`, otherwise 16. A caller can ask for 32-byte byte shuffles
/// (`ColumnVector::filter` on AArch64 uses the two-register `tbl` for 4 and 8-byte elements).
template <size_t ELEMENT_WIDTH>
constexpr size_t COMPRESS_SHUFFLE_BYTES = COMPRESS_DWORDS<ELEMENT_WIDTH> ? 32 : 16;

/// One shuffle handles 8 rows of 1-byte elements (a 256-entry table of 16 bytes would be too large for 16 rows),
/// otherwise the rows of `SHUFFLE_BYTES` bytes.
template <size_t ELEMENT_WIDTH, size_t SHUFFLE_BYTES = COMPRESS_SHUFFLE_BYTES<ELEMENT_WIDTH>>
constexpr size_t COMPRESS_ROWS = ELEMENT_WIDTH == 1 ? 8 : SHUFFLE_BYTES / ELEMENT_WIDTH;

/// Bytes per entry of `compress_table`: byte indices into 32 bytes take 32 (8 KiB for 4-byte elements), otherwise 16.
template <size_t ELEMENT_WIDTH, size_t SHUFFLE_BYTES = COMPRESS_SHUFFLE_BYTES<ELEMENT_WIDTH>>
constexpr size_t COMPRESS_CONTROL_BYTES = SHUFFLE_BYTES == 32 && !COMPRESS_DWORDS<ELEMENT_WIDTH> ? 32 : 16;

/// For each mask of `COMPRESS_ROWS` rows, the control that moves the selected elements to the front: byte indices,
/// or dword indices for `COMPRESS_DWORDS`. Aligned to the entry size, so that no entry crosses a cache line.
template <size_t ELEMENT_WIDTH, size_t SHUFFLE_BYTES = COMPRESS_SHUFFLE_BYTES<ELEMENT_WIDTH>>
alignas(COMPRESS_CONTROL_BYTES<ELEMENT_WIDTH, SHUFFLE_BYTES>) constexpr auto compress_table = []
{
    constexpr size_t rows = COMPRESS_ROWS<ELEMENT_WIDTH, SHUFFLE_BYTES>;
    constexpr size_t units = COMPRESS_DWORDS<ELEMENT_WIDTH> ? ELEMENT_WIDTH / 4 : ELEMENT_WIDTH;
    std::array<std::array<UInt8, COMPRESS_CONTROL_BYTES<ELEMENT_WIDTH, SHUFFLE_BYTES>>, 1 << rows> table{};
    for (size_t mask = 0; mask < table.size(); ++mask)
    {
        size_t out = 0;
        for (size_t row = 0; row < rows; ++row)
        {
            if ((mask >> row) & 1)
            {
                for (size_t unit = 0; unit < units; ++unit)
                    table[mask][out++] = static_cast<UInt8>(row * units + unit);
            }
        }
    }
    return table;
}();

}
#endif
