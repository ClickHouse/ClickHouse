#pragma once

/// Metadata (api_key 3), supported range: v4-v12 (flexible since v9).
///
/// What each version adds:
///   v4  `allow_auto_topic_creation` in the request (the oldest supported: Kafka 0.11);
///   v5  `offline_replicas` in the response partitions;
///   v7  `leader_epoch` in the response partitions;
///   v8  `include_cluster_authorized_operations` / `include_topic_authorized_operations`
///       in the request, the authorized operations in the response;
///   v9  flexible encoding;
///   v10 topic UUIDs (Fetch v13 needs them; older brokers fetch by name),
///       nullable topic name in the request;
///   v11 no cluster authorized operations anymore (request and response);
///   v12 nullable topic name in the response.
///
/// Fields that are absent in the negotiated version decode to the "unknown"
/// values: `leader_epoch` is -1, the topic id is zero.

#include <Storages/Kafka/Clients/Protocol/APIKey.h>
#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <optional>
#include <vector>

namespace DB::Kafka::Protocol
{

struct MetadataRequestTopic
{
    TopicID topic_id; /// zero UUID = look up by name
    std::optional<String> name;

    bool operator==(const MetadataRequestTopic &) const = default;
};

struct MetadataBroker
{
    Int32 node_id = 0;
    String host;
    Int32 port = 0;
    std::optional<String> rack;

    bool operator==(const MetadataBroker &) const = default;
};

struct MetadataPartition
{
    Int16 error_code = 0;
    Int32 partition_index = 0;
    Int32 leader_id = 0;
    /// v7+; decoded as -1 (unknown) from older versions.
    Int32 leader_epoch = 0;
    VectorWithMemoryTracking<Int32> replica_nodes;
    VectorWithMemoryTracking<Int32> isr_nodes;
    /// v5+.
    VectorWithMemoryTracking<Int32> offline_replicas;

    bool operator==(const MetadataPartition &) const = default;
};

struct MetadataTopic
{
    Int16 error_code = 0;
    std::optional<String> name;
    /// v10+.
    TopicID topic_id;
    bool is_internal = false;
    VectorWithMemoryTracking<MetadataPartition> partitions;
    /// v8+.
    Int32 topic_authorized_operations = 0;

    bool operator==(const MetadataTopic &) const = default;
};

struct MetadataResponse
{
    Int32 throttle_time_ms = 0;
    VectorWithMemoryTracking<MetadataBroker> brokers;
    std::optional<String> cluster_id;
    Int32 controller_id = 0;
    VectorWithMemoryTracking<MetadataTopic> topics;

    bool operator==(const MetadataResponse &) const = default;

    static MetadataResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

struct MetadataRequest
{
    using Response = MetadataResponse;
    static constexpr APIKey api_key = APIKey::Metadata;
    static constexpr Int16 min_version = 4;
    static constexpr Int16 max_version = 12;
    static constexpr bool flexible(Int16 version) { return version >= 9; }
    static constexpr bool responseHeaderFlexible(Int16 version) { return version >= 9; }

    /// nullopt requests metadata for every topic the client can access.
    std::optional<VectorWithMemoryTracking<MetadataRequestTopic>> topics;
    bool allow_auto_topic_creation = false;
    /// v8+.
    bool include_topic_authorized_operations = false;

    bool operator==(const MetadataRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static MetadataRequest decode(Reader & r, Int16 version);
};

}
