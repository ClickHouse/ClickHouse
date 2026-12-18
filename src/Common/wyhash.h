#pragma once

/** wyhash, the "final version 3", with the default secret and the default `WYHASH_CONDOM=1`.
  * Adapted from https://github.com/wangyi-fudan/wyhash (public domain, The Unlicense, see `LICENSE.wyhash.md`
  * in this directory). Author: Wang Yi.
  *
  * The result must stay bit-identical to the original, because it is exposed as the SQL function `wyHash64`.
  * Input is read as little-endian on every platform, as in the original.
  */

#include <base/defines.h>
#include <base/types.h>
#include <base/unaligned.h>

#include <cstddef>

namespace DB
{

namespace wyhash_detail
{

inline constexpr UInt64 secret[4] = {0xa0761d6478bd642full, 0xe7037ed1a0b428dbull, 0x8ebc6af09c88c6e3ull, 0x589965cc75374cc3ull};

/// Multiply and xor the halves of the 128-bit product.
inline UInt64 mix(UInt64 a, UInt64 b)
{
    unsigned __int128 r = static_cast<unsigned __int128>(a) * b;
    return static_cast<UInt64>(r) ^ static_cast<UInt64>(r >> 64);
}

inline UInt64 read8(const UInt8 * p)
{
    return unalignedLoadLittleEndian<UInt64>(p);
}

inline UInt64 read4(const UInt8 * p)
{
    return unalignedLoadLittleEndian<UInt32>(p);
}

/// Reads 1 to 3 bytes.
inline UInt64 read3(const UInt8 * p, size_t k)
{
    return (static_cast<UInt64>(p[0]) << 16) | (static_cast<UInt64>(p[k >> 1]) << 8) | p[k - 1];
}

}

inline UInt64 wyhash(const char * key, size_t len, UInt64 seed)
{
    using namespace wyhash_detail;

    const auto * p = reinterpret_cast<const UInt8 *>(key);
    seed ^= secret[0];
    UInt64 a = 0;
    UInt64 b = 0;

    if (likely(len <= 16))
    {
        if (likely(len >= 4))
        {
            a = (read4(p) << 32) | read4(p + ((len >> 3) << 2));
            b = (read4(p + len - 4) << 32) | read4(p + len - 4 - ((len >> 3) << 2));
        }
        else if (likely(len > 0))
        {
            a = read3(p, len);
        }
    }
    else
    {
        size_t i = len;
        if (unlikely(i > 48))
        {
            UInt64 see1 = seed;
            UInt64 see2 = seed;
            do
            {
                seed = mix(read8(p) ^ secret[1], read8(p + 8) ^ seed);
                see1 = mix(read8(p + 16) ^ secret[2], read8(p + 24) ^ see1);
                see2 = mix(read8(p + 32) ^ secret[3], read8(p + 40) ^ see2);
                p += 48;
                i -= 48;
            } while (likely(i > 48));
            seed ^= see1 ^ see2;
        }
        while (unlikely(i > 16))
        {
            seed = mix(read8(p) ^ secret[1], read8(p + 8) ^ seed);
            i -= 16;
            p += 16;
        }
        a = read8(p + i - 16);
        b = read8(p + i - 8);
    }

    return mix(secret[1] ^ len, mix(a ^ secret[1], b ^ seed));
}

}
