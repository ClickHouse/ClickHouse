#pragma once

/// ListOffsets (api_key 2), supported range: v1-v7.
///
/// v1 (Kafka 0.10.1) is the first version that returns a single offset per
/// partition (v0 returned a list of segment offsets). Later versions add:
/// `isolation_level` and the response `throttle_time_ms` (v2),
/// `current_leader_epoch` and the response `leader_epoch` (v4), the flexible
/// encoding (v6). v7 only added the MAX_TIMESTAMP semantic for timestamp = -3
/// (KIP-734). A field that a version does not have is not written, and keeps
/// its default when decoding.

#include <Storages/Kafka/Clients/Protocol/APIKey.h>
#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <vector>

namespace DB::Kafka::Protocol
{

/// Sentinel timestamps defined by the protocol.
inline constexpr Int64 list_offsets_earliest = -2;
inline constexpr Int64 list_offsets_latest = -1;

struct ListOffsetsPartition
{
    Int32 partition_index = 0;
    Int32 current_leader_epoch = -1; /// v4+
    Int64 timestamp = 0;

    bool operator==(const ListOffsetsPartition &) const = default;
};

struct ListOffsetsTopic
{
    String name;
    VectorWithMemoryTracking<ListOffsetsPartition> partitions;

    bool operator==(const ListOffsetsTopic &) const = default;
};

struct ListOffsetsPartitionResponse
{
    Int32 partition_index = 0;
    Int16 error_code = 0;
    Int64 timestamp = -1;
    Int64 offset = -1;
    Int32 leader_epoch = -1; /// v4+

    bool operator==(const ListOffsetsPartitionResponse &) const = default;
};

struct ListOffsetsTopicResponse
{
    String name;
    VectorWithMemoryTracking<ListOffsetsPartitionResponse> partitions;

    bool operator==(const ListOffsetsTopicResponse &) const = default;
};

struct ListOffsetsResponse
{
    Int32 throttle_time_ms = 0; /// v2+
    VectorWithMemoryTracking<ListOffsetsTopicResponse> topics;

    bool operator==(const ListOffsetsResponse &) const = default;

    static ListOffsetsResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

struct ListOffsetsRequest
{
    using Response = ListOffsetsResponse;
    static constexpr APIKey api_key = APIKey::ListOffsets;
    static constexpr Int16 min_version = 1;
    static constexpr Int16 max_version = 7;
    static constexpr bool flexible(Int16 version) { return version >= 6; }
    static constexpr bool responseHeaderFlexible(Int16 version) { return version >= 6; }

    Int32 replica_id = -1;
    Int8 isolation_level = 0; /// v2+
    VectorWithMemoryTracking<ListOffsetsTopic> topics;

    bool operator==(const ListOffsetsRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static ListOffsetsRequest decode(Reader & r, Int16 version);
};

}
