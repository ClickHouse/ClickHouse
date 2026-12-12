#pragma once

#include <base/types.h>

#include <bit>
#include <cstddef>

namespace DB
{

/// Bit `i` is set iff `data[i] == byte`, for `i` in [0, 64): one comparison pass over a 64-byte block, so that the callers
/// visit the occurrences of a byte with bit operations instead of a search call per occurrence, which dominates when the
/// occurrences are dense (short rows, short strings). Compiles to `vpcmpeqb` plus `vpmovmskb` at `x86-64-v3`.
inline UInt64 byteMatchMask64(const char * data, char byte)
{
    if constexpr (std::endian::native == std::endian::little)
    {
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
}

}
