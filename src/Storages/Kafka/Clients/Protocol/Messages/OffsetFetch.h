#pragma once

/// OffsetFetch (api_key 9), supported range: v1-v8.
///
/// v8 is the batched-groups form; v1-v7 carry a single group at the top level —
/// the codec maps them onto groups[0], so callers see the same structures for
/// every version. v1 (Kafka 0.8.2) is the first version that reads the offsets
/// stored in Kafka. Later versions add: a nullable topic array ("all topics")
/// and the group-level error code (v2), the response `throttle_time_ms` (v3),
/// `committed_leader_epoch` (v5), the flexible encoding (v6), `require_stable`
/// (v7). v9 added MemberID/MemberEpoch (KIP-848); v8 omits them, which is
/// exactly right for group-less usage. A field that a version does not have is
/// not written, and keeps its default when decoding (in particular, the
/// group-level error code of a v1 response is always NONE).

#include <Storages/Kafka/Clients/Protocol/APIKey.h>
#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <optional>
#include <vector>

namespace DB::Kafka::Protocol
{

struct OffsetFetchTopic
{
    String name;
    VectorWithMemoryTracking<Int32> partition_indexes;

    bool operator==(const OffsetFetchTopic &) const = default;
};

struct OffsetFetchGroup
{
    String group_id;
    /// nullopt means "all topics this group has committed offsets for" (v2+).
    std::optional<VectorWithMemoryTracking<OffsetFetchTopic>> topics;

    bool operator==(const OffsetFetchGroup &) const = default;
};

struct OffsetFetchPartitionResponse
{
    Int32 partition_index = 0;
    Int64 committed_offset = -1;
    Int32 committed_leader_epoch = -1; /// v5+
    std::optional<String> metadata;
    Int16 error_code = 0;

    bool operator==(const OffsetFetchPartitionResponse &) const = default;
};

struct OffsetFetchTopicResponse
{
    String name;
    VectorWithMemoryTracking<OffsetFetchPartitionResponse> partitions;

    bool operator==(const OffsetFetchTopicResponse &) const = default;
};

struct OffsetFetchGroupResponse
{
    String group_id; /// v8+ (not echoed back by older versions)
    VectorWithMemoryTracking<OffsetFetchTopicResponse> topics;
    Int16 error_code = 0; /// v2+

    bool operator==(const OffsetFetchGroupResponse &) const = default;
};

struct OffsetFetchResponse
{
    Int32 throttle_time_ms = 0; /// v3+
    VectorWithMemoryTracking<OffsetFetchGroupResponse> groups;

    bool operator==(const OffsetFetchResponse &) const = default;

    static OffsetFetchResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

struct OffsetFetchRequest
{
    using Response = OffsetFetchResponse;
    static constexpr APIKey api_key = APIKey::OffsetFetch;
    static constexpr Int16 min_version = 1;
    static constexpr Int16 max_version = 8;
    static constexpr bool flexible(Int16 version) { return version >= 6; }
    static constexpr bool responseHeaderFlexible(Int16 version) { return version >= 6; }

    VectorWithMemoryTracking<OffsetFetchGroup> groups;
    bool require_stable = false; /// v7+

    bool operator==(const OffsetFetchRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static OffsetFetchRequest decode(Reader & r, Int16 version);
};

}
