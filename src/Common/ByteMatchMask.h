#pragma once

#include <base/simd.h>
#include <base/types.h>

#include <cstddef>

namespace DB
{

/// Bit `i` is set iff `data[i] == byte`, for `i` in [0, 64): one comparison pass over a 64-byte block, so that the callers
/// visit the occurrences of a byte with bit operations instead of a search call per occurrence, which dominates when the
/// occurrences are dense (short rows, short strings).
inline UInt64 byteMatchMask64(const char * data, char byte)
{
#if CH_SIMD_ARM
    /// As in `bytes64MaskToBits64Mask`: NEON has no instruction that extracts a bit per lane, so each lane keeps its own bit
    /// of the result and a pairwise-add tree folds the four groups into one register.
    const UInt8x16 bitmask = {0x01, 0x02, 0x4, 0x8, 0x10, 0x20, 0x40, 0x80, 0x01, 0x02, 0x4, 0x8, 0x10, 0x20, 0x40, 0x80};
    const UInt8x16 needle = UInt8x16{} + static_cast<uint8_t>(byte);
    const UInt8x16 t0 = simdEqual(simdLoad16(data), needle) & bitmask;
    const UInt8x16 t1 = simdEqual(simdLoad16(data + 16), needle) & bitmask;
    const UInt8x16 t2 = simdEqual(simdLoad16(data + 32), needle) & bitmask;
    const UInt8x16 t3 = simdEqual(simdLoad16(data + 48), needle) & bitmask;
    UInt8x16 sum0 = simdPairwiseAdd(t0, t1);
    UInt8x16 sum1 = simdPairwiseAdd(t2, t3);
    sum0 = simdPairwiseAdd(sum0, sum1);
    sum0 = simdPairwiseAdd(sum0, sum0);
    return simdLow64(sum0);
#else
    /// Compiles to `vpcmpeqb` plus `vpmovmskb` at `x86-64-v3`.
    UInt8x64 bytes;
    SIMD::load(bytes, data);
    return SIMD::bitMask<64>(SIMD::equal(bytes, UInt8x64{} + static_cast<uint8_t>(byte)));
#endif
}

}
