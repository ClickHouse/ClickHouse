#pragma once

/// Fetch (api_key 1), supported range: v4-v13.
///
/// v4 (Kafka 0.11) is the first version with the record batch format v2
/// (magic 2), the isolation level and the aborted transactions. Later versions
/// add: `log_start_offset` (v5), fetch sessions and the top-level error code
/// (v7), `current_leader_epoch` (v9), `rack_id` and `preferred_read_replica`
/// (v11), the flexible encoding and `last_fetched_epoch` (v12), topic ids
/// instead of topic names (v13; the ids come from Metadata v10+). The request
/// carries `replica_id` = -1 for ordinary consumers. A field that a version
/// does not have is not written, and keeps its default when decoding.

#include <Storages/Kafka/Clients/Protocol/APIKey.h>
#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <optional>
#include <string_view>
#include <vector>

namespace DB::Kafka::Protocol
{

struct FetchPartition
{
    Int32 partition = 0;
    Int32 current_leader_epoch = -1; /// v9+
    Int64 fetch_offset = 0;
    Int32 last_fetched_epoch = -1; /// v12+
    Int64 log_start_offset = -1; /// v5+
    Int32 partition_max_bytes = 1 << 20;

    bool operator==(const FetchPartition &) const = default;
};

struct FetchTopic
{
    /// Used by v13+; fill both name and id so the codec can emit either.
    TopicID topic_id;
    /// Used by v4-v12.
    String name;
    VectorWithMemoryTracking<FetchPartition> partitions;

    bool operator==(const FetchTopic &) const = default;
};

struct ForgottenTopic
{
    TopicID topic_id;
    String name;
    VectorWithMemoryTracking<Int32> partitions;

    bool operator==(const ForgottenTopic &) const = default;
};

struct AbortedTransaction
{
    Int64 producer_id = 0;
    Int64 first_offset = 0;

    bool operator==(const AbortedTransaction &) const = default;
};

struct FetchPartitionResponse
{
    Int32 partition_index = 0;
    Int16 error_code = 0;
    Int64 high_watermark = -1;
    Int64 last_stable_offset = -1;
    Int64 log_start_offset = -1; /// v5+
    std::optional<VectorWithMemoryTracking<AbortedTransaction>> aborted_transactions;
    Int32 preferred_read_replica = -1; /// v11+
    /// Encoded record-batch blob — zero-copy: a view into the buffer the
    /// response was decoded from (the connection's receive buffer), valid
    /// until the next request on that connection. nullopt = null bytes.
    std::optional<std::string_view> records;

    bool operator==(const FetchPartitionResponse &) const = default;
};

struct FetchTopicResponse
{
    TopicID topic_id; /// v13+
    String name; /// v4-v12
    VectorWithMemoryTracking<FetchPartitionResponse> partitions;

    bool operator==(const FetchTopicResponse &) const = default;
};

struct FetchResponse
{
    Int32 throttle_time_ms = 0;
    Int16 error_code = 0; /// v7+
    Int32 session_id = 0; /// v7+
    VectorWithMemoryTracking<FetchTopicResponse> responses;

    bool operator==(const FetchResponse &) const = default;

    static FetchResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

struct FetchRequest
{
    using Response = FetchResponse;
    static constexpr APIKey api_key = APIKey::Fetch;
    static constexpr Int16 min_version = 4;
    static constexpr Int16 max_version = 13;
    static constexpr bool flexible(Int16 version) { return version >= 12; }
    static constexpr bool responseHeaderFlexible(Int16 version) { return version >= 12; }
    /// True when this version routes by topic UUID instead of topic name.
    static constexpr bool usesTopicIds(Int16 version) { return version >= 13; }
    /// The newest version for a request, by whether the metadata has the ids of all its topics. It can have
    /// none when `inter.broker.protocol.version` of the cluster is below 2.8, whatever versions the brokers
    /// speak: the request is of the last version with the names then, as in librdkafka.
    static constexpr Int16 maxVersion(bool topics_have_ids) { return topics_have_ids ? max_version : Int16{12}; }

    Int32 replica_id = -1;
    Int32 max_wait_ms = 500;
    Int32 min_bytes = 1;
    Int32 max_bytes = 50 << 20;
    Int8 isolation_level = 0; /// 0 = read_uncommitted
    Int32 session_id = 0; /// v7+
    Int32 session_epoch = -1; /// v7+; -1 = sessionless (KIP-227 not used)
    VectorWithMemoryTracking<FetchTopic> topics;
    VectorWithMemoryTracking<ForgottenTopic> forgotten_topics_data; /// v7+
    String rack_id; /// v11+

    bool operator==(const FetchRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static FetchRequest decode(Reader & r, Int16 version);
};

}
