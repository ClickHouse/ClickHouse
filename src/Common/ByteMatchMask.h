#pragma once

#include <base/simd.h>
#include <base/types.h>

#include <bit>
#include <cstddef>

namespace DB
{

/// Bit `i` is set iff `data[i] == byte`, for `i` in [0, 64): one comparison pass over a 64-byte block, so that the callers
/// visit the occurrences of a byte with bit operations instead of a search call per occurrence, which dominates when the
/// occurrences are dense (short rows, short strings).
inline UInt64 byteMatchMask64(const char * data, char byte)
{
#if defined(__aarch64__) && defined(__ARM_NEON)
    /// As in `bytes64MaskToBits64Mask`: NEON has no instruction that extracts a bit per lane, so each lane keeps its own bit
    /// of the result and a pairwise-add tree folds the four groups into one register.
    const SimdUInt8x16 bitmask = {0x01, 0x02, 0x4, 0x8, 0x10, 0x20, 0x40, 0x80, 0x01, 0x02, 0x4, 0x8, 0x10, 0x20, 0x40, 0x80};
    const SimdUInt8x16 needle = SimdUInt8x16{} + static_cast<uint8_t>(byte);
    const SimdUInt8x16 t0 = simdEqual(simdLoad16(data), needle) & bitmask;
    const SimdUInt8x16 t1 = simdEqual(simdLoad16(data + 16), needle) & bitmask;
    const SimdUInt8x16 t2 = simdEqual(simdLoad16(data + 32), needle) & bitmask;
    const SimdUInt8x16 t3 = simdEqual(simdLoad16(data + 48), needle) & bitmask;
    SimdUInt8x16 sum0 = simdPairwiseAdd(t0, t1);
    SimdUInt8x16 sum1 = simdPairwiseAdd(t2, t3);
    sum0 = simdPairwiseAdd(sum0, sum1);
    sum0 = simdPairwiseAdd(sum0, sum0);
    return simdLow64(sum0);
#else
    if constexpr (std::endian::native == std::endian::little)
    {
        /// Compiles to `vpcmpeqb` plus `vpmovmskb` at `x86-64-v3`.
        using ByteVector = unsigned char __attribute__((ext_vector_type(64)));
        using BitMask = bool __attribute__((ext_vector_type(64)));
        static_assert(sizeof(BitMask) == sizeof(UInt64), "A lane of `BitMask` must be one bit");

        ByteVector bytes;
        __builtin_memcpy(&bytes, data, sizeof(bytes));

        /// Converting to `bool` lanes is `!= 0`, as in `bytes64MaskToBits64Mask`.
        const BitMask differs = __builtin_convertvector(bytes ^ static_cast<unsigned char>(byte), BitMask);
        return ~std::bit_cast<UInt64>(differs);
    }
    else
    {
        /// A bitcast of a vector of bits follows the endianness of the target.
        UInt64 mask = 0;
        for (size_t i = 0; i < 64; ++i)
            mask |= static_cast<UInt64>(data[i] == byte) << i;
        return mask;
    }
#endif
}

}
