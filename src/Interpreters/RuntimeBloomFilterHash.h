#pragma once

#include <Common/HashTable/Hash.h>
#include <base/types.h>
#include <base/unaligned.h>

#include <city.h>

namespace DB
{

/// The hash of a key in the `SplitBlockBloomFilter` of a JOIN runtime filter. It depends only on the bytes of the key, so a
/// key gets the same hash from a column, read as fixed-size values or by `getDataAt`, and from the hash table of a join.
struct RuntimeBloomFilterHash
{
    static constexpr UInt64 seed = 42;

    template <typename T>
    static UInt64 ofInteger(const char * data)
    {
        return intHash64(static_cast<UInt64>(unalignedLoad<T>(data)) ^ seed);
    }

    static UInt64 ofBytes(const char * data, size_t size)
    {
        switch (size)
        {
            case 1: return ofInteger<UInt8>(data);
            case 2: return ofInteger<UInt16>(data);
            case 4: return ofInteger<UInt32>(data);
            case 8: return ofInteger<UInt64>(data);
            default: return ofLongBytes(data, size);
        }
    }

    /// Of a key longer than 8 bytes.
    static UInt64 ofLongBytes(const char * data, size_t size) { return CityHash_v1_0_2::CityHash64WithSeed(data, size, seed); }

    /// Of a `PackedStringJoinKey`: the inline bytes of a short string, or the hash of a long one.
    static UInt64 ofPackedString(UInt128 key)
    {
        return intHash64(key.items[0] ^ intHash64(key.items[1] ^ seed));
    }
};

}
