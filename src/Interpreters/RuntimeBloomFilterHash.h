#pragma once

#include <Common/HashTable/Hash.h>
#include <base/types.h>
#include <base/unaligned.h>

#include <city.h>

namespace DB
{

/// The build and probe must hash identical key bytes, whether they come from a column or the join's hash table.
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
            default: return cityHash(data, size);
        }
    }

    static UInt64 cityHash(const char * data, size_t size) { return CityHash_v1_0_2::CityHash64WithSeed(data, size, seed); }

    /// `PackedStringJoinKey` stores short strings inline and long strings as hashes.
    static UInt64 ofPackedString(UInt128 key)
    {
        return intHash64(key.items[0] ^ intHash64(key.items[1] ^ seed));
    }
};

}
