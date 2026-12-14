#pragma once

/// OffsetCommit (api_key 8), supported range: v2-v9.
///
/// v2 (Kafka 0.9) stores offsets in Kafka with the broker-side timestamp; it
/// carries `retention_time_ms`, which exists only in v2-v4. Later versions add:
/// the response `throttle_time_ms` (v3), `committed_leader_epoch` (v6),
/// `group_instance_id` (v7), the flexible encoding (v8). v9 only renamed
/// generation_id to generation_id_or_member_epoch (KIP-848) — the wire layout
/// is identical. Group-less commits (ClickHouse-managed assignment) send
/// generation -1 and an empty member id. A field that a version does not have
/// is not written, and keeps its default when decoding.

#include <Storages/Kafka/Clients/Protocol/APIKey.h>
#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <optional>
#include <vector>

namespace DB::Kafka::Protocol
{

struct OffsetCommitPartition
{
    Int32 partition_index = 0;
    Int64 committed_offset = 0;
    Int32 committed_leader_epoch = -1; /// v6+
    std::optional<String> committed_metadata;

    bool operator==(const OffsetCommitPartition &) const = default;
};

struct OffsetCommitTopic
{
    String name;
    VectorWithMemoryTracking<OffsetCommitPartition> partitions;

    bool operator==(const OffsetCommitTopic &) const = default;
};

struct OffsetCommitPartitionResponse
{
    Int32 partition_index = 0;
    Int16 error_code = 0;

    bool operator==(const OffsetCommitPartitionResponse &) const = default;
};

struct OffsetCommitTopicResponse
{
    String name;
    VectorWithMemoryTracking<OffsetCommitPartitionResponse> partitions;

    bool operator==(const OffsetCommitTopicResponse &) const = default;
};

struct OffsetCommitResponse
{
    Int32 throttle_time_ms = 0; /// v3+
    VectorWithMemoryTracking<OffsetCommitTopicResponse> topics;

    bool operator==(const OffsetCommitResponse &) const = default;

    static OffsetCommitResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

struct OffsetCommitRequest
{
    using Response = OffsetCommitResponse;
    static constexpr APIKey api_key = APIKey::OffsetCommit;
    static constexpr Int16 min_version = 2;
    static constexpr Int16 max_version = 9;
    static constexpr bool flexible(Int16 version) { return version >= 8; }
    static constexpr bool responseHeaderFlexible(Int16 version) { return version >= 8; }

    String group_id;
    /// -1 for group-less commits (no membership).
    Int32 generation_id_or_member_epoch = -1;
    String member_id;
    /// v7+ (static membership, KIP-345).
    std::optional<String> group_instance_id;
    /// v2-v4 only; -1 = the broker's `offsets.retention.minutes`.
    Int64 retention_time_ms = -1;
    VectorWithMemoryTracking<OffsetCommitTopic> topics;

    bool operator==(const OffsetCommitRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static OffsetCommitRequest decode(Reader & r, Int16 version);
};

}
