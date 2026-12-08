#pragma once

#include <Storages/Kafka/Clients/Types.h>
#include <base/types.h>

#include <optional>
#include <string_view>

namespace DB::Kafka
{

/// MurmurHash2, bit-compatible with the Apache Kafka Java client's
/// Utils.murmur2 (and librdkafka's rd_murmur2): the hash behind the default
/// partitioner, so keyed records land on the same partitions as other clients.
UInt32 murmur2(std::string_view data);

/// Partition for a keyed record: Java's Utils.toPositive(murmur2(key)) % count.
Int32 partitionForKey(std::string_view key, Int32 partition_count);

/// CRC-32 (IEEE 802.3, the one of zlib): the hash behind the `consistent` partitioners of librdkafka.
UInt32 crc32(std::string_view data);

/// FNV-1a with the absolute value taken, as in librdkafka's `rd_fnv1a` (compatible with the default
/// partitioner of the Sarama client).
UInt32 fnv1a(std::string_view data);

/// The partitioners of librdkafka, under the names of its `partitioner` property.
enum class PartitionerType : UInt8
{
    /// CRC-32 of the key; records with an empty key or without a key go to the sticky partition.
    /// The default of librdkafka.
    ConsistentRandom,
    /// CRC-32 of the key, also of an empty one. A record without a key is hashed as a record with
    /// an empty key, so all such records go to one partition: the partition 0.
    Consistent,
    /// The partitioner of the Java client: `murmur2` of the key; records without a key go to the
    /// sticky partition.
    Murmur2Random,
    /// `murmur2` of the key; a record without a key is hashed as a record with an empty key.
    Murmur2,
    /// FNV-1a of the key; records without a key go to the sticky partition.
    FNV1ARandom,
    /// FNV-1a of the key; a record without a key is hashed as a record with an empty key.
    FNV1A,
    /// A random partition for every record.
    Random,
};

std::optional<PartitionerType> tryParsePartitionerType(std::string_view name);

/// The partition for a record, or nothing when the record goes to the sticky partition: this is
/// what the partitioners with the `_random` suffix do for a record without a key (librdkafka sends
/// such records to a sticky partition since it has sticky partitioning, and to a random one before
/// that). The partitioners without the suffix always hash the key, as in librdkafka: the partition
/// of a record without a key is a function of the number of partitions only.
std::optional<Int32> choosePartition(PartitionerType type, const std::optional<RecordBytes> & key, Int32 partition_count);

/// Sticky choice for unkeyed records (the Java >= 2.4 behavior): all records
/// go to one random partition until the owner re-sticks, which batches far
/// better than round-robin. Not thread-safe, like the producers that use it.
class StickyPartitioner
{
public:
    /// The current sticky partition, picking one on first use or when the
    /// partition count changed.
    Int32 partition(Int32 partition_count);
    /// Pick a new random partition on the next call (e.g. after a batch).
    void reset();

private:
    Int32 current = -1;
    Int32 known_partition_count = 0;
};

}
