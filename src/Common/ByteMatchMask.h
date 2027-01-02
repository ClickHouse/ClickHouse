#pragma once

#include <base/defines.h>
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

/// The bit `i` of the result is the XOR of the bits from 0 to `i` of `x`.
inline ALWAYS_INLINE UInt64 prefixXor(UInt64 x)
{
    x ^= x << 1;
    x ^= x << 2;
    x ^= x << 4;
    x ^= x << 8;
    x ^= x << 16;
    x ^= x << 32;
    return x;
}

/** The bytes of a 64-byte block that are escaped by a backslash: those preceded by a run of backslashes of odd length.
  * They are found for the whole block at once by the method of simdjson:
  * adding the mask of the starts of the runs to the mask of backslashes carries a bit through every run,
  * and the parity of the position where the carry stops, relative to the parity of the start, tells the length.
  * `prev_escaped` is 1 if the first byte of the block is escaped by the last one of the previous block. It is set for the next block.
  */
inline ALWAYS_INLINE UInt64 escapedBytesMask(UInt64 backslashes, UInt64 & prev_escaped)
{
    backslashes &= ~prev_escaped;
    const UInt64 follows_escape = (backslashes << 1) | prev_escaped;
    const UInt64 even_bits = 0x5555555555555555ULL;
    const UInt64 odd_sequence_starts = backslashes & ~even_bits & ~follows_escape;
    UInt64 sequences_starting_on_even_bits = 0;
    prev_escaped = __builtin_add_overflow(odd_sequence_starts, backslashes, &sequences_starting_on_even_bits);
    const UInt64 invert_mask = sequences_starting_on_even_bits << 1;
    return (even_bits ^ invert_mask) & follows_escape;
}

}
