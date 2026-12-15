#pragma once

/// Consumer group membership (the "classic" rebalance protocol):
///   JoinGroup  (api_key 11), supported range: v1-v9 (flexible since v6);
///   Heartbeat  (api_key 12), supported range: v0-v4 (flexible since v4);
///   LeaveGroup (api_key 13), supported range: v0-v5 (flexible since v4);
///   SyncGroup  (api_key 14), supported range: v0-v5 (flexible since v4).
///
/// The lower bounds are what Kafka 0.11 speaks. `JoinGroup` v0 is not
/// supported, because it has no separate rebalance timeout.

#include <Storages/Kafka/Clients/Protocol/APIKey.h>
#include <Storages/Kafka/Clients/Protocol/Wire.h>

#include <optional>
#include <vector>

namespace DB::Kafka::Protocol
{

struct JoinGroupProtocol
{
    /// The name of the assignment strategy, e.g. `range`.
    String name;
    /// An encoded `ConsumerSubscription`.
    Bytes metadata;

    bool operator==(const JoinGroupProtocol &) const = default;
};

struct JoinGroupMember
{
    String member_id;
    std::optional<String> group_instance_id; /// v5+
    /// An encoded `ConsumerSubscription`.
    Bytes metadata;

    bool operator==(const JoinGroupMember &) const = default;
};

struct JoinGroupResponse
{
    Int32 throttle_time_ms = 0; /// v2+
    Int16 error_code = 0;
    Int32 generation_id = -1;
    std::optional<String> protocol_type; /// v7+
    /// The assignment strategy chosen by the coordinator; null (v7+) when the join failed.
    std::optional<String> protocol_name;
    String leader;
    bool skip_assignment = false; /// v9+
    String member_id;
    /// Filled only for the group leader.
    VectorWithMemoryTracking<JoinGroupMember> members;

    bool operator==(const JoinGroupResponse &) const = default;

    static JoinGroupResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

struct JoinGroupRequest
{
    using Response = JoinGroupResponse;
    static constexpr APIKey api_key = APIKey::JoinGroup;
    static constexpr Int16 min_version = 1;
    static constexpr Int16 max_version = 9;
    static constexpr bool flexible(Int16 version) { return version >= 6; }
    static constexpr bool responseHeaderFlexible(Int16 version) { return version >= 6; }

    String group_id;
    Int32 session_timeout_ms = 45'000;
    Int32 rebalance_timeout_ms = 300'000;
    /// Empty on the first join.
    String member_id;
    std::optional<String> group_instance_id; /// v5+
    String protocol_type = "consumer";
    VectorWithMemoryTracking<JoinGroupProtocol> protocols;
    std::optional<String> reason; /// v8+

    bool operator==(const JoinGroupRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static JoinGroupRequest decode(Reader & r, Int16 version);
};

struct SyncGroupAssignment
{
    String member_id;
    /// An encoded `ConsumerAssignment`.
    Bytes assignment;

    bool operator==(const SyncGroupAssignment &) const = default;
};

struct SyncGroupResponse
{
    Int32 throttle_time_ms = 0; /// v1+
    Int16 error_code = 0;
    std::optional<String> protocol_type; /// v5+
    std::optional<String> protocol_name; /// v5+
    /// An encoded `ConsumerAssignment`; empty when the member got nothing or the sync failed.
    Bytes assignment;

    bool operator==(const SyncGroupResponse &) const = default;

    static SyncGroupResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

struct SyncGroupRequest
{
    using Response = SyncGroupResponse;
    static constexpr APIKey api_key = APIKey::SyncGroup;
    static constexpr Int16 min_version = 0;
    static constexpr Int16 max_version = 5;
    static constexpr bool flexible(Int16 version) { return version >= 4; }
    static constexpr bool responseHeaderFlexible(Int16 version) { return version >= 4; }

    String group_id;
    Int32 generation_id = -1;
    String member_id;
    std::optional<String> group_instance_id; /// v3+
    std::optional<String> protocol_type; /// v5+
    std::optional<String> protocol_name; /// v5+
    /// Filled only by the group leader.
    VectorWithMemoryTracking<SyncGroupAssignment> assignments;

    bool operator==(const SyncGroupRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static SyncGroupRequest decode(Reader & r, Int16 version);
};

struct HeartbeatResponse
{
    Int32 throttle_time_ms = 0; /// v1+
    Int16 error_code = 0;

    bool operator==(const HeartbeatResponse &) const = default;

    static HeartbeatResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

struct HeartbeatRequest
{
    using Response = HeartbeatResponse;
    static constexpr APIKey api_key = APIKey::Heartbeat;
    static constexpr Int16 min_version = 0;
    static constexpr Int16 max_version = 4;
    static constexpr bool flexible(Int16 version) { return version >= 4; }
    static constexpr bool responseHeaderFlexible(Int16 version) { return version >= 4; }

    String group_id;
    Int32 generation_id = -1;
    String member_id;
    std::optional<String> group_instance_id; /// v3+

    bool operator==(const HeartbeatRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static HeartbeatRequest decode(Reader & r, Int16 version);
};

struct LeaveGroupMemberResponse
{
    String member_id;
    std::optional<String> group_instance_id;
    Int16 error_code = 0;

    bool operator==(const LeaveGroupMemberResponse &) const = default;
};

struct LeaveGroupResponse
{
    Int32 throttle_time_ms = 0; /// v1+
    Int16 error_code = 0;
    VectorWithMemoryTracking<LeaveGroupMemberResponse> members; /// v3+

    bool operator==(const LeaveGroupResponse &) const = default;

    static LeaveGroupResponse decode(Reader & r, Int16 version);
    void encode(Writer & w, Int16 version) const;
};

/// Below v3 the request carries a single member id; from v3 on, a list of members.
/// The struct always describes one member: this client never leaves on behalf of others.
struct LeaveGroupRequest
{
    using Response = LeaveGroupResponse;
    static constexpr APIKey api_key = APIKey::LeaveGroup;
    static constexpr Int16 min_version = 0;
    static constexpr Int16 max_version = 5;
    static constexpr bool flexible(Int16 version) { return version >= 4; }
    static constexpr bool responseHeaderFlexible(Int16 version) { return version >= 4; }

    String group_id;
    String member_id;
    std::optional<String> group_instance_id; /// v3+
    std::optional<String> reason; /// v5+

    bool operator==(const LeaveGroupRequest &) const = default;

    void encode(Writer & w, Int16 version) const;
    static LeaveGroupRequest decode(Reader & r, Int16 version);
};

}
