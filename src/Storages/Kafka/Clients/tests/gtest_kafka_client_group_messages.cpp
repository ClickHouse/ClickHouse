/// The messages of the consumer group membership (`JoinGroup`, `SyncGroup`, `Heartbeat`,
/// `LeaveGroup`) and the embedded "consumer" protocol (subscription and assignment).
/// Byte-exact layouts are written by hand from the protocol message schemas.

#include <gtest/gtest.h>

#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Protocol/ConsumerProtocol.h>
#include <Storages/Kafka/Clients/Protocol/Messages/GroupMembership.h>

using namespace DB::Kafka;
using namespace DB::Kafka::Protocol;
using DB::VectorWithMemoryTracking;

namespace
{

String bytes(std::initializer_list<UInt8> list)
{
    String out;
    for (UInt8 b : list)
        out.push_back(static_cast<char>(b));
    return out;
}

template <typename Message>
String encoded(const Message & message, Int16 version)
{
    Writer w;
    message.encode(w, version);
    return w.take();
}

template <typename Message>
Message decoded(const String & body, Int16 version)
{
    Reader r(body);
    Message message = Message::decode(r, version);
    EXPECT_TRUE(r.empty());
    return message;
}

template <typename Message>
Message roundTrip(const Message & message, Int16 version)
{
    return decoded<Message>(encoded(message, version), version);
}

/// `ConsumerSubscription{{"t"}}`: version 0, one topic, null user data.
const String subscription_t = bytes({
    0x00, 0x00,
    0x00, 0x00, 0x00, 0x01,
    0x00, 0x01, 't',
    0xFF, 0xFF, 0xFF, 0xFF,
});

/// `ConsumerAssignment{{"t", {0, 1}}}`: version 0, one topic with two partitions, null user data.
const String assignment_t_0_1 = bytes({
    0x00, 0x00,
    0x00, 0x00, 0x00, 0x01,
    0x00, 0x01, 't',
    0x00, 0x00, 0x00, 0x02,
    0x00, 0x00, 0x00, 0x00,
    0x00, 0x00, 0x00, 0x01,
    0xFF, 0xFF, 0xFF, 0xFF,
});

}

TEST(KafkaClientGroupMessages, VersionRangesAndFlexibility)
{
    EXPECT_EQ(toWire(JoinGroupRequest::api_key), 11);
    EXPECT_EQ(toWire(HeartbeatRequest::api_key), 12);
    EXPECT_EQ(toWire(LeaveGroupRequest::api_key), 13);
    EXPECT_EQ(toWire(SyncGroupRequest::api_key), 14);

    EXPECT_EQ(JoinGroupRequest::min_version, 1);
    EXPECT_EQ(JoinGroupRequest::max_version, 9);
    EXPECT_FALSE(JoinGroupRequest::flexible(5));
    EXPECT_TRUE(JoinGroupRequest::flexible(6));
    EXPECT_FALSE(JoinGroupRequest::responseHeaderFlexible(5));
    EXPECT_TRUE(JoinGroupRequest::responseHeaderFlexible(6));

    EXPECT_EQ(SyncGroupRequest::min_version, 0);
    EXPECT_EQ(SyncGroupRequest::max_version, 5);
    EXPECT_FALSE(SyncGroupRequest::flexible(3));
    EXPECT_TRUE(SyncGroupRequest::flexible(4));

    EXPECT_EQ(HeartbeatRequest::min_version, 0);
    EXPECT_EQ(HeartbeatRequest::max_version, 4);
    EXPECT_FALSE(HeartbeatRequest::flexible(3));
    EXPECT_TRUE(HeartbeatRequest::flexible(4));

    EXPECT_EQ(LeaveGroupRequest::min_version, 0);
    EXPECT_EQ(LeaveGroupRequest::max_version, 5);
    EXPECT_FALSE(LeaveGroupRequest::flexible(3));
    EXPECT_TRUE(LeaveGroupRequest::flexible(4));

    /// Versions out of the range are refused, not silently written in some other layout.
    Writer w;
    EXPECT_THROW(JoinGroupRequest{}.encode(w, 0), Exception);
    EXPECT_THROW(JoinGroupRequest{}.encode(w, 10), Exception);
    EXPECT_THROW(SyncGroupRequest{}.encode(w, 6), Exception);
    EXPECT_THROW(HeartbeatRequest{}.encode(w, 5), Exception);
    EXPECT_THROW(LeaveGroupRequest{}.encode(w, 6), Exception);
}

TEST(KafkaClientGroupMessages, JoinGroupRoundTripsOverAllVersions)
{
    for (Int16 version = JoinGroupRequest::min_version; version <= JoinGroupRequest::max_version; ++version)
    {
        SCOPED_TRACE(version);

        JoinGroupRequest request;
        request.group_id = "group";
        request.session_timeout_ms = 10'000;
        request.rebalance_timeout_ms = 60'000;
        request.member_id = "member";
        request.protocols = {{"range", subscription_t}, {"roundrobin", subscription_t}};
        if (version >= 5)
            request.group_instance_id = "instance";
        if (version >= 8)
            request.reason = "why not";
        EXPECT_EQ(roundTrip(request, version), request);

        JoinGroupResponse response;
        if (version >= 2)
            response.throttle_time_ms = 7;
        response.generation_id = 4;
        if (version >= 7)
            response.protocol_type = "consumer";
        response.protocol_name = "range";
        response.leader = "member";
        if (version >= 9)
            response.skip_assignment = true;
        response.member_id = "member";
        JoinGroupMember first;
        first.member_id = "member";
        first.metadata = subscription_t;
        JoinGroupMember second;
        second.member_id = "other";
        if (version >= 5)
            second.group_instance_id = "instance";
        second.metadata = subscription_t;
        response.members = {first, second};
        EXPECT_EQ(roundTrip(response, version), response);
    }
}

TEST(KafkaClientGroupMessages, JoinGroupRequestBytes)
{
    JoinGroupRequest request;
    request.group_id = "g";
    request.session_timeout_ms = 10'000;
    request.rebalance_timeout_ms = 60'000;
    request.protocols = {{"range", subscription_t}};

    /// v5, not flexible: the first join, no member id and no instance id yet.
    EXPECT_EQ(encoded(request, 5), bytes({
        0x00, 0x01, 'g',
        0x00, 0x00, 0x27, 0x10,
        0x00, 0x00, 0xEA, 0x60,
        0x00, 0x00,
        0xFF, 0xFF,
        0x00, 0x08, 'c', 'o', 'n', 's', 'u', 'm', 'e', 'r',
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x05, 'r', 'a', 'n', 'g', 'e',
        0x00, 0x00, 0x00, 0x0D,
    }) + subscription_t);

    /// v4 is the same without the instance id (what Kafka 2.2 speaks).
    EXPECT_EQ(encoded(request, 4), bytes({
        0x00, 0x01, 'g',
        0x00, 0x00, 0x27, 0x10,
        0x00, 0x00, 0xEA, 0x60,
        0x00, 0x00,
        0x00, 0x08, 'c', 'o', 'n', 's', 'u', 'm', 'e', 'r',
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x05, 'r', 'a', 'n', 'g', 'e',
        0x00, 0x00, 0x00, 0x0D,
    }) + subscription_t);

    /// v9, flexible: compact strings and arrays, tagged fields, the reason.
    request.member_id = "m";
    request.group_instance_id = "i";
    request.reason = "r";
    EXPECT_EQ(encoded(request, 9), bytes({
        0x02, 'g',
        0x00, 0x00, 0x27, 0x10,
        0x00, 0x00, 0xEA, 0x60,
        0x02, 'm',
        0x02, 'i',
        0x09, 'c', 'o', 'n', 's', 'u', 'm', 'e', 'r',
        0x02,
        0x06, 'r', 'a', 'n', 'g', 'e',
        0x0E,
    }) + subscription_t + bytes({
        0x00,
        0x02, 'r',
        0x00,
    }));
    EXPECT_EQ(decoded<JoinGroupRequest>(encoded(request, 9), 9), request);
}

TEST(KafkaClientGroupMessages, JoinGroupResponseBytes)
{
    /// v5, not flexible: a successful join of the group leader.
    const String v5 = bytes({
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x00,
        0x00, 0x00, 0x00, 0x03,
        0x00, 0x05, 'r', 'a', 'n', 'g', 'e',
        0x00, 0x02, 'm', '1',
        0x00, 0x02, 'm', '1',
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x02, 'm', '1',
        0xFF, 0xFF,
        0x00, 0x00, 0x00, 0x0D,
    }) + subscription_t;

    JoinGroupResponse leader;
    leader.generation_id = 3;
    leader.protocol_name = "range";
    leader.leader = "m1";
    leader.member_id = "m1";
    JoinGroupMember member;
    member.member_id = "m1";
    member.metadata = subscription_t;
    leader.members = {member};
    EXPECT_EQ(encoded(leader, 5), v5);
    EXPECT_EQ(decoded<JoinGroupResponse>(v5, 5), leader);

    /// v9, flexible: the coordinator hands out a member id and wants the request repeated.
    const String v9 = bytes({
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x4F,
        0xFF, 0xFF, 0xFF, 0xFF,
        0x00,
        0x00,
        0x01,
        0x00,
        0x03, 'm', '1',
        0x01,
        0x00,
    });

    JoinGroupResponse member_id_required;
    member_id_required.error_code = BrokerError::MEMBER_ID_REQUIRED;
    member_id_required.protocol_name = std::nullopt;
    member_id_required.member_id = "m1";
    EXPECT_EQ(encoded(member_id_required, 9), v9);
    EXPECT_EQ(decoded<JoinGroupResponse>(v9, 9), member_id_required);
}

/// The members of a `JoinGroupResponse` are not a nullable field. A response with null there is refused:
/// read as "no members", it made the leader of a group assign nothing to anybody.
TEST(KafkaClientGroupMessages, JoinGroupResponseWithNullMembersIsRefused)
{
    /// v5, not flexible.
    const String v5 = bytes({
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x00,
        0x00, 0x00, 0x00, 0x03,
        0x00, 0x05, 'r', 'a', 'n', 'g', 'e',
        0x00, 0x02, 'm', '1',
        0x00, 0x02, 'm', '1',
        0xFF, 0xFF, 0xFF, 0xFF,
    });
    EXPECT_THROW(decoded<JoinGroupResponse>(v5, 5), Exception);

    /// v9, flexible: the same response as in `JoinGroupResponseBytes`, where the members are an empty array (0x01).
    const String v9 = bytes({
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x4F,
        0xFF, 0xFF, 0xFF, 0xFF,
        0x00,
        0x00,
        0x01,
        0x00,
        0x03, 'm', '1',
        0x00,
        0x00,
    });
    EXPECT_THROW(decoded<JoinGroupResponse>(v9, 9), Exception);
}

TEST(KafkaClientGroupMessages, SyncGroupRoundTripsOverAllVersions)
{
    for (Int16 version = SyncGroupRequest::min_version; version <= SyncGroupRequest::max_version; ++version)
    {
        SCOPED_TRACE(version);

        SyncGroupRequest request;
        request.group_id = "group";
        request.generation_id = 4;
        request.member_id = "member";
        if (version >= 3)
            request.group_instance_id = "instance";
        if (version >= 5)
        {
            request.protocol_type = "consumer";
            request.protocol_name = "range";
        }
        request.assignments = {{"member", assignment_t_0_1}, {"other", String{}}};
        EXPECT_EQ(roundTrip(request, version), request);

        SyncGroupResponse response;
        if (version >= 1)
            response.throttle_time_ms = 7;
        if (version >= 5)
        {
            response.protocol_type = "consumer";
            response.protocol_name = "range";
        }
        response.assignment = assignment_t_0_1;
        EXPECT_EQ(roundTrip(response, version), response);
    }
}

TEST(KafkaClientGroupMessages, SyncGroupRequestBytes)
{
    /// v2, not flexible: the leader sends the assignment of the only member.
    SyncGroupRequest leader;
    leader.group_id = "g";
    leader.generation_id = 3;
    leader.member_id = "m1";
    leader.assignments = {{"m1", assignment_t_0_1}};
    EXPECT_EQ(encoded(leader, 2), bytes({
        0x00, 0x01, 'g',
        0x00, 0x00, 0x00, 0x03,
        0x00, 0x02, 'm', '1',
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x02, 'm', '1',
        0x00, 0x00, 0x00, 0x19,
    }) + assignment_t_0_1);

    /// v5, flexible: a follower sends no assignments, but names the protocol.
    SyncGroupRequest follower;
    follower.group_id = "g";
    follower.generation_id = 3;
    follower.member_id = "m1";
    follower.protocol_type = "consumer";
    follower.protocol_name = "range";
    const String v5 = bytes({
        0x02, 'g',
        0x00, 0x00, 0x00, 0x03,
        0x03, 'm', '1',
        0x00,
        0x09, 'c', 'o', 'n', 's', 'u', 'm', 'e', 'r',
        0x06, 'r', 'a', 'n', 'g', 'e',
        0x01,
        0x00,
    });
    EXPECT_EQ(encoded(follower, 5), v5);
    EXPECT_EQ(decoded<SyncGroupRequest>(v5, 5), follower);
}

TEST(KafkaClientGroupMessages, SyncGroupResponseBytes)
{
    /// v2, not flexible.
    const String v2 = bytes({
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x00,
        0x00, 0x00, 0x00, 0x19,
    }) + assignment_t_0_1;
    SyncGroupResponse assigned;
    assigned.assignment = assignment_t_0_1;
    EXPECT_EQ(encoded(assigned, 2), v2);
    EXPECT_EQ(decoded<SyncGroupResponse>(v2, 2), assigned);

    /// v0 has no throttle time.
    EXPECT_EQ(encoded(assigned, 0), bytes({0x00, 0x00, 0x00, 0x00, 0x00, 0x19}) + assignment_t_0_1);

    /// v5, flexible: the group started another rebalance.
    const String v5 = bytes({
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x1B,
        0x00,
        0x00,
        0x01,
        0x00,
    });
    SyncGroupResponse rebalance;
    rebalance.error_code = BrokerError::REBALANCE_IN_PROGRESS;
    EXPECT_EQ(encoded(rebalance, 5), v5);
    EXPECT_EQ(decoded<SyncGroupResponse>(v5, 5), rebalance);

    /// Null where the schema says "bytes": some brokers send it for an empty assignment.
    EXPECT_EQ(
        decoded<SyncGroupResponse>(bytes({0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xFF, 0xFF, 0xFF, 0xFF}), 2), SyncGroupResponse{});
    EXPECT_EQ(decoded<SyncGroupResponse>(bytes({0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0x00}), 5), SyncGroupResponse{});
}

TEST(KafkaClientGroupMessages, HeartbeatRoundTripsOverAllVersions)
{
    for (Int16 version = HeartbeatRequest::min_version; version <= HeartbeatRequest::max_version; ++version)
    {
        SCOPED_TRACE(version);

        HeartbeatRequest request;
        request.group_id = "group";
        request.generation_id = 4;
        request.member_id = "member";
        if (version >= 3)
            request.group_instance_id = "instance";
        EXPECT_EQ(roundTrip(request, version), request);

        HeartbeatResponse response;
        if (version >= 1)
            response.throttle_time_ms = 7;
        response.error_code = BrokerError::REBALANCE_IN_PROGRESS;
        EXPECT_EQ(roundTrip(response, version), response);
    }
}

TEST(KafkaClientGroupMessages, HeartbeatBytes)
{
    HeartbeatRequest request;
    request.group_id = "g";
    request.generation_id = 3;
    request.member_id = "m1";

    /// v2, not flexible.
    const String request_v2 = bytes({
        0x00, 0x01, 'g',
        0x00, 0x00, 0x00, 0x03,
        0x00, 0x02, 'm', '1',
    });
    EXPECT_EQ(encoded(request, 2), request_v2);
    EXPECT_EQ(decoded<HeartbeatRequest>(request_v2, 2), request);

    /// v4, flexible, a static member.
    request.group_instance_id = "i";
    const String request_v4 = bytes({
        0x02, 'g',
        0x00, 0x00, 0x00, 0x03,
        0x03, 'm', '1',
        0x02, 'i',
        0x00,
    });
    EXPECT_EQ(encoded(request, 4), request_v4);
    EXPECT_EQ(decoded<HeartbeatRequest>(request_v4, 4), request);

    HeartbeatResponse response;
    response.error_code = BrokerError::REBALANCE_IN_PROGRESS;
    EXPECT_EQ(encoded(response, 0), bytes({0x00, 0x1B}));
    EXPECT_EQ(encoded(response, 2), bytes({0x00, 0x00, 0x00, 0x00, 0x00, 0x1B}));
    EXPECT_EQ(encoded(response, 4), bytes({0x00, 0x00, 0x00, 0x00, 0x00, 0x1B, 0x00}));
    EXPECT_EQ(decoded<HeartbeatResponse>(bytes({0x00, 0x00, 0x00, 0x00, 0x00, 0x1B}), 2), response);
    EXPECT_EQ(decoded<HeartbeatResponse>(bytes({0x00, 0x00, 0x00, 0x00, 0x00, 0x1B, 0x00}), 4), response);
}

TEST(KafkaClientGroupMessages, LeaveGroupRoundTripsOverAllVersions)
{
    for (Int16 version = LeaveGroupRequest::min_version; version <= LeaveGroupRequest::max_version; ++version)
    {
        SCOPED_TRACE(version);

        LeaveGroupRequest request;
        request.group_id = "group";
        request.member_id = "member";
        if (version >= 3)
            request.group_instance_id = "instance";
        if (version >= 5)
            request.reason = "the consumer is closed";
        EXPECT_EQ(roundTrip(request, version), request);

        LeaveGroupResponse response;
        if (version >= 1)
            response.throttle_time_ms = 7;
        response.error_code = BrokerError::UNKNOWN_MEMBER_ID;
        if (version >= 3)
            response.members = {{"member", std::nullopt, BrokerError::UNKNOWN_MEMBER_ID}, {"other", "instance", 0}};
        EXPECT_EQ(roundTrip(response, version), response);
    }
}

TEST(KafkaClientGroupMessages, LeaveGroupRequestBytes)
{
    LeaveGroupRequest request;
    request.group_id = "g";
    request.member_id = "m1";
    /// Not on the wire below v5.
    request.reason = "bye";

    /// v2: a single member id.
    const String v2 = bytes({
        0x00, 0x01, 'g',
        0x00, 0x02, 'm', '1',
    });
    EXPECT_EQ(encoded(request, 2), v2);
    EXPECT_EQ(encoded(request, 0), v2);
    EXPECT_EQ(decoded<LeaveGroupRequest>(v2, 2).member_id, "m1");

    /// v3: an array of members (with the only one), still not flexible.
    const String v3 = bytes({
        0x00, 0x01, 'g',
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x02, 'm', '1',
        0xFF, 0xFF,
    });
    EXPECT_EQ(encoded(request, 3), v3);
    EXPECT_EQ(decoded<LeaveGroupRequest>(v3, 3).member_id, "m1");

    /// v4: the same, flexible.
    EXPECT_EQ(encoded(request, 4), bytes({
        0x02, 'g',
        0x02,
        0x03, 'm', '1',
        0x00,
        0x00,
        0x00,
    }));

    /// v5: with the reason.
    const String v5 = bytes({
        0x02, 'g',
        0x02,
        0x03, 'm', '1',
        0x00,
        0x04, 'b', 'y', 'e',
        0x00,
        0x00,
    });
    EXPECT_EQ(encoded(request, 5), v5);
    EXPECT_EQ(decoded<LeaveGroupRequest>(v5, 5), request);

    /// The client never leaves on behalf of other members, and does not pretend to understand such a request.
    EXPECT_THROW(
        decoded<LeaveGroupRequest>(bytes({
            0x00, 0x01, 'g',
            0x00, 0x00, 0x00, 0x02,
            0x00, 0x02, 'm', '1',
            0xFF, 0xFF,
            0x00, 0x02, 'm', '2',
            0xFF, 0xFF,
        }), 3),
        Exception);
}

TEST(KafkaClientGroupMessages, LeaveGroupResponseBytes)
{
    /// v2: no members.
    LeaveGroupResponse simple;
    EXPECT_EQ(encoded(simple, 0), bytes({0x00, 0x00}));
    EXPECT_EQ(encoded(simple, 2), bytes({0x00, 0x00, 0x00, 0x00, 0x00, 0x00}));
    EXPECT_EQ(decoded<LeaveGroupResponse>(bytes({0x00, 0x00, 0x00, 0x00, 0x00, 0x00}), 2), simple);

    /// v5, flexible: the result for every member.
    const String v5 = bytes({
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x00,
        0x02,
        0x03, 'm', '1',
        0x00,
        0x00, 0x19,
        0x00,
        0x00,
    });
    LeaveGroupResponse with_members;
    with_members.members = {{"m1", std::nullopt, BrokerError::UNKNOWN_MEMBER_ID}};
    EXPECT_EQ(encoded(with_members, 5), v5);
    EXPECT_EQ(decoded<LeaveGroupResponse>(v5, 5), with_members);
}

TEST(KafkaClientGroupMessages, ConsumerSubscriptionBytes)
{
    EXPECT_EQ(ConsumerSubscription{{"t"}}.encode(), subscription_t);
    EXPECT_EQ((ConsumerSubscription{{"a", "bc"}}.encode()), bytes({
        0x00, 0x00,
        0x00, 0x00, 0x00, 0x02,
        0x00, 0x01, 'a',
        0x00, 0x02, 'b', 'c',
        0xFF, 0xFF, 0xFF, 0xFF,
    }));
    EXPECT_EQ(ConsumerSubscription::decode(subscription_t), ConsumerSubscription{{"t"}});
    EXPECT_EQ(ConsumerSubscription::decode(ConsumerSubscription{{"a", "bc"}}.encode()).topics, (VectorWithMemoryTracking<String>{"a", "bc"}));
}

TEST(KafkaClientGroupMessages, ConsumerSubscriptionOfANewerVersionIsReadWithoutTheNewFields)
{
    /// Version 3, as a Java client of Kafka 3.5+ writes it: user data, owned partitions,
    /// the generation and the rack follow the topics.
    const String v3 = bytes({
        0x00, 0x03,
        0x00, 0x00, 0x00, 0x02,
        0x00, 0x01, 't',
        0x00, 0x01, 'u',
        0x00, 0x00, 0x00, 0x02, 0xCA, 0xFE,
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x01, 't',
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x05,
        0x00, 0x04, 'r', 'a', 'c', 'k',
    });
    EXPECT_EQ(ConsumerSubscription::decode(v3).topics, (VectorWithMemoryTracking<String>{"t", "u"}));

    /// Garbage is not a subscription.
    EXPECT_THROW(ConsumerSubscription::decode(bytes({0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00})), Exception);
    EXPECT_THROW(ConsumerSubscription::decode(bytes({0x00})), Exception);
    EXPECT_THROW(ConsumerSubscription::decode(bytes({0x00, 0x00, 0x00, 0x00, 0x00, 0x05, 0x00, 0x01, 't'})), Exception);
}

TEST(KafkaClientGroupMessages, ConsumerAssignmentBytes)
{
    ConsumerAssignment assignment;
    assignment.partitions["t"] = {0, 1};
    EXPECT_EQ(assignment.encode(), assignment_t_0_1);
    EXPECT_EQ(ConsumerAssignment::decode(assignment_t_0_1), assignment);

    /// A member that got nothing: an assignment without topics, or no bytes at all.
    EXPECT_EQ(ConsumerAssignment{}.encode(), bytes({0x00, 0x00, 0x00, 0x00, 0x00, 0x00, 0xFF, 0xFF, 0xFF, 0xFF}));
    EXPECT_TRUE(ConsumerAssignment::decode(ConsumerAssignment{}.encode()).partitions.empty());
    EXPECT_TRUE(ConsumerAssignment::decode({}).partitions.empty());

    /// Several topics are written in the order of their names.
    ConsumerAssignment two_topics;
    two_topics.partitions["b"] = {2};
    two_topics.partitions["a"] = {0};
    EXPECT_EQ(two_topics.encode(), bytes({
        0x00, 0x00,
        0x00, 0x00, 0x00, 0x02,
        0x00, 0x01, 'a',
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x01, 'b',
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x00, 0x00, 0x02,
        0xFF, 0xFF, 0xFF, 0xFF,
    }));
    EXPECT_EQ(ConsumerAssignment::decode(two_topics.encode()), two_topics);
}

TEST(KafkaClientGroupMessages, ConsumerAssignmentFromAnotherClientIsNormalized)
{
    /// Version 1 with user data, the topic repeated, the partitions unsorted and duplicated:
    /// the result is one entry per topic with sorted partitions.
    const String other = bytes({
        0x00, 0x01,
        0x00, 0x00, 0x00, 0x03,
        0x00, 0x01, 't',
        0x00, 0x00, 0x00, 0x02,
        0x00, 0x00, 0x00, 0x03,
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x01, 'a',
        0x00, 0x00, 0x00, 0x01,
        0x00, 0x00, 0x00, 0x07,
        0x00, 0x01, 't',
        0x00, 0x00, 0x00, 0x02,
        0x00, 0x00, 0x00, 0x00,
        0x00, 0x00, 0x00, 0x03,
        0x00, 0x00, 0x00, 0x01, 0x2A,
    });
    const auto assignment = ConsumerAssignment::decode(other);
    ASSERT_EQ(assignment.partitions.size(), 2);
    EXPECT_EQ(assignment.partitions.at("a"), (VectorWithMemoryTracking<Int32>{7}));
    EXPECT_EQ(assignment.partitions.at("t"), (VectorWithMemoryTracking<Int32>{0, 1, 3}));

    EXPECT_THROW(ConsumerAssignment::decode(bytes({0xFF, 0xFF, 0x00, 0x00, 0x00, 0x00})), Exception);
    EXPECT_THROW(ConsumerAssignment::decode(bytes({0x00, 0x00, 0x00, 0x00, 0x00, 0x01})), Exception);
}

/// The arrays of the "consumer" protocol are not nullable either. What another member of the group wrote
/// with a null array is refused, and is not read as "no topics" or "no partitions".
TEST(KafkaClientGroupMessages, ConsumerProtocolWithANullArrayIsRefused)
{
    /// The topics of a subscription.
    EXPECT_THROW(
        ConsumerSubscription::decode(bytes({
            0x00, 0x00,
            0xFF, 0xFF, 0xFF, 0xFF,
            0xFF, 0xFF, 0xFF, 0xFF,
        })),
        Exception);

    /// The topics of an assignment.
    EXPECT_THROW(
        ConsumerAssignment::decode(bytes({
            0x00, 0x00,
            0xFF, 0xFF, 0xFF, 0xFF,
            0xFF, 0xFF, 0xFF, 0xFF,
        })),
        Exception);

    /// The partitions of a topic of an assignment.
    EXPECT_THROW(
        ConsumerAssignment::decode(bytes({
            0x00, 0x00,
            0x00, 0x00, 0x00, 0x01,
            0x00, 0x01, 't',
            0xFF, 0xFF, 0xFF, 0xFF,
            0xFF, 0xFF, 0xFF, 0xFF,
        })),
        Exception);
}
