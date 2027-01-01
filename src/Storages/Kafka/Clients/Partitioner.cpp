#include <Storages/Kafka/Clients/Partitioner.h>

#include <Storages/Kafka/Clients/Error.h>

#include <Common/thread_local_rng.h>
#include <base/defines.h>

#include <array>
#include <cstring>
#include <random>

namespace DB::Kafka
{

/// The multiplications of a hash wrap around on purpose.
NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 murmur2(std::string_view data)
{
    /// Transcribed from rd_murmur2 in contrib/librdkafka/src/rdmurmur2.c,
    /// itself MurmurHashNeutral2 by Austin Appleby. Bit-compatible with the
    /// Java client's Utils.murmur2, which uses this exact seed and constants.
    constexpr UInt32 m = 0x5bd1e995;
    constexpr UInt32 r = 24;

    UInt32 h = 0x9747b28c ^ static_cast<UInt32>(data.size());

    const auto * bytes = reinterpret_cast<const UInt8 *>(data.data());
    size_t len = data.size();

    while (len >= 4)
    {
        /// A 4-byte little-endian chunk. All platforms ClickHouse supports are
        /// little-endian, so a plain memcpy load matches the reference's
        /// htole32 path (and its byte-assembling unaligned path).
        UInt32 k = 0;
        std::memcpy(&k, bytes, 4);

        k *= m;
        k ^= k >> r;
        k *= m;
        h *= m;
        h ^= k;

        bytes += 4;
        len -= 4;
    }

    /// The remaining sub-word.
    switch (len)
    {
        case 3:
            h ^= static_cast<UInt32>(bytes[2]) << 16;
            [[fallthrough]];
        case 2:
            h ^= static_cast<UInt32>(bytes[1]) << 8;
            [[fallthrough]];
        case 1:
            h ^= static_cast<UInt32>(bytes[0]);
            h *= m;
            break;
        default: /// len == 0: nothing left.
            break;
    }

    h ^= h >> 13;
    h *= m;
    h ^= h >> 15;

    return h;
}

Int32 partitionForKey(std::string_view key, Int32 partition_count)
{
    if (partition_count <= 0)
        throw Exception(ErrorKind::Config, "Partition count must be positive, got {}", partition_count);

    /// Java's Utils.toPositive: clear the sign bit, then take the modulo.
    return static_cast<Int32>(murmur2(key) & 0x7fffffff) % partition_count;
}

UInt32 crc32(std::string_view data)
{
    static constexpr auto table = []
    {
        std::array<UInt32, 256> res{};
        for (UInt32 i = 0; i < 256; ++i)
        {
            UInt32 value = i;
            for (int bit = 0; bit < 8; ++bit)
                value = (value & 1) ? (0xEDB88320U ^ (value >> 1)) : (value >> 1);
            res[i] = value;
        }
        return res;
    }();

    UInt32 crc = 0xFFFFFFFFU;
    for (const char c : data)
        crc = table[(crc ^ static_cast<UInt8>(c)) & 0xFF] ^ (crc >> 8);
    return crc ^ 0xFFFFFFFFU;
}

/// The multiplications of a hash, and the negation at the end, wrap around on purpose.
NO_SANITIZE_UNSIGNED_OVERFLOW UInt32 fnv1a(std::string_view data)
{
    UInt32 hash = 0x811C9DC5U;
    for (const char c : data)
    {
        hash ^= static_cast<UInt8>(c);
        hash *= 0x01000193U;
    }
    /// The absolute value of the hash as a signed number; the minimum stays as it is.
    if (hash & 0x80000000U)
        hash = 0U - hash;
    return hash;
}

std::optional<PartitionerType> tryParsePartitionerType(std::string_view name)
{
    if (name == "consistent_random")
        return PartitionerType::ConsistentRandom;
    if (name == "consistent")
        return PartitionerType::Consistent;
    if (name == "murmur2_random")
        return PartitionerType::Murmur2Random;
    if (name == "murmur2")
        return PartitionerType::Murmur2;
    if (name == "fnv1a_random")
        return PartitionerType::FNV1ARandom;
    if (name == "fnv1a")
        return PartitionerType::FNV1A;
    if (name == "random")
        return PartitionerType::Random;
    return std::nullopt;
}

std::optional<Int32> choosePartition(PartitionerType type, const std::optional<RecordBytes> & key, Int32 partition_count)
{
    if (partition_count <= 0)
        throw Exception(ErrorKind::Config, "Partition count must be positive, got {}", partition_count);

    const auto count = static_cast<UInt32>(partition_count);
    switch (type)
    {
        case PartitionerType::Random:
            return std::uniform_int_distribution<Int32>(0, partition_count - 1)(thread_local_rng);
        case PartitionerType::ConsistentRandom:
            if (!key || key->empty())
                return std::nullopt;
            return static_cast<Int32>(crc32(*key) % count);
        case PartitionerType::Consistent:
            return static_cast<Int32>(crc32(key ? std::string_view(*key) : std::string_view()) % count);
        case PartitionerType::Murmur2Random:
            if (!key)
                return std::nullopt;
            return partitionForKey(*key, partition_count);
        case PartitionerType::Murmur2:
            return partitionForKey(key ? std::string_view(*key) : std::string_view(), partition_count);
        case PartitionerType::FNV1ARandom:
            if (!key)
                return std::nullopt;
            return static_cast<Int32>(fnv1a(*key) % count);
        case PartitionerType::FNV1A:
            return static_cast<Int32>(fnv1a(key ? std::string_view(*key) : std::string_view()) % count);
    }
    throw Exception(ErrorKind::Config, "Unknown partitioner");
}

Int32 StickyPartitioner::partition(Int32 partition_count)
{
    if (partition_count <= 0)
        throw Exception(ErrorKind::Config, "Partition count must be positive, got {}", partition_count);

    if (current < 0 || partition_count != known_partition_count)
    {
        current = std::uniform_int_distribution<Int32>(0, partition_count - 1)(thread_local_rng);
        known_partition_count = partition_count;
    }

    return current;
}

void StickyPartitioner::reset()
{
    /// Keep known_partition_count: a reset followed by a call with the same
    /// count must still pick a fresh partition.
    current = -1;
}

}
