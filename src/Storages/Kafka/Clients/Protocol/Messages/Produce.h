#pragma once

/// Produce (api_key 0), supported range: v3-v9.
///
/// v3 (Kafka 0.11) is the first version with the record batch format v2
/// (magic 2) and `transactional_id`. v9 is the first flexible version. The
/// request layout is the same for v3-v8; the response gains `log_start_offset`
/// at v5 and `record_errors`/`error_message` at v8. Kafka 2.2 speaks up to v7,
/// Kafka 2.4 up to v8.

#include <Storages/Kafka/Clients/Protocol/APIKey.h>
#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <optional>
#include <string_view>
#include <vector>

namespace DB::Kafka::Protocol
{

/// Brokers accept zstd-compressed batches only in Produce v7+ (KIP-110, Kafka 2.1);
/// an older version gets UNSUPPORTED_COMPRESSION_TYPE.
inline constexpr Int16 produce_zstd_min_version = 7;

struct ProducePartitionData
{
    Int32 index = 0;
    /// Encoded record-batch blob — zero-copy view; the caller keeps the blob
    /// alive for the duration of the call. nullopt = null bytes.
    std::optional<std::string_view> records;

    bool operator==(const ProducePartitionData &) const = default;
};

struct ProduceTopicData
{
    String name;
    VectorWithMemoryTracking<ProducePartitionData> partition_data;

    bool operator==(const ProduceTopicData &) const = default;
};

struct RecordError
{
    Int32 batch_index = 0;
    std::optional<String> batch_index_error_message;

    bool operator==(const RecordError &) const = default;
};

struct ProducePartitionResponse
{
    Int32 index = 0;
    Int16 error_code = 0;
    Int64 base_offset = -1;
    Int64 log_append_time_ms = -1;
    Int64 log_start_offset = -1; /// v5+
    VectorWithMemoryTracking<RecordError> record_errors; /// v8+
    std::optional<String> error_message; /// v8+

    bool operator==(const ProducePartitionResponse &) const = default;
};

struct ProduceTopicResponse
{
    String name;
    VectorWithMemoryTracking<ProducePartitionResponse> partition_responses;

    bool operator==(const ProduceTopicResponse &) const = default;
};

struct ProduceResponse
{
    VectorWithMemoryTracking<ProduceTopicResponse> responses;
    Int32 throttle_time_ms = 0;

    bool operator==(const ProduceResponse &) const = default;

    static ProduceResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

struct ProduceRequest
{
    using Response = ProduceResponse;
    static constexpr APIKey api_key = APIKey::Produce;
    static constexpr Int16 min_version = 3;
    static constexpr Int16 max_version = 9;
    static constexpr bool flexible(Int16 version) { return version >= 9; }
    static constexpr bool responseHeaderFlexible(Int16 version) { return version >= 9; }

    std::optional<String> transactional_id;
    /// -1 = all in-sync replicas, 1 = leader only, 0 = fire-and-forget.
    Int16 acks = -1;
    Int32 timeout_ms = 30'000;
    VectorWithMemoryTracking<ProduceTopicData> topic_data;

    bool operator==(const ProduceRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static ProduceRequest decode(Reader & r, Int16 version);
};

}
