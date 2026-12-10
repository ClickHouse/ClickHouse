/// The partition assignment strategies of the group leader. The expected results are the
/// ones of the Java client (`RangeAssignorTest`, `RoundRobinAssignorTest`): a group with
/// members of both implementations must not shuffle partitions when the leader changes.

#include <gtest/gtest.h>

#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/Clients/GroupAssignor.h>

using namespace DB::Kafka;
using DB::MapWithMemoryTracking;
using DB::VectorWithMemoryTracking;

namespace
{

using Partitions = VectorWithMemoryTracking<Int32>;
using MemberAssignment = MapWithMemoryTracking<String, Partitions>;

GroupMemberSubscription member(String member_id, VectorWithMemoryTracking<String> topics, std::optional<String> group_instance_id = {})
{
    return {std::move(member_id), std::move(group_instance_id), std::move(topics)};
}

}

TEST(KafkaClientAssignor, SupportedStrategies)
{
    EXPECT_TRUE(isAssignmentStrategySupported("range"));
    EXPECT_TRUE(isAssignmentStrategySupported("roundrobin"));
    EXPECT_FALSE(isAssignmentStrategySupported("sticky"));
    EXPECT_FALSE(isAssignmentStrategySupported("cooperative-sticky"));
    EXPECT_FALSE(isAssignmentStrategySupported(""));
    EXPECT_FALSE(isAssignmentStrategySupported("Range"));
}

TEST(KafkaClientAssignor, UnknownStrategyIsNotSupported)
{
    try
    {
        assignPartitions("cooperative-sticky", {member("consumer1", {"topic1"})}, {{"topic1", 3}});
        FAIL() << "An unknown strategy must not assign anything";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.getKind(), ErrorKind::NotSupported);
        EXPECT_NE(e.message().find("cooperative-sticky"), String::npos);
    }
}

TEST(KafkaClientAssignor, RangeOneMemberGetsEverything)
{
    const auto assignment = assignPartitions("range", {member("consumer1", {"topic1", "topic2"})}, {{"topic1", 3}, {"topic2", 2}});
    ASSERT_EQ(assignment.size(), 1);
    EXPECT_EQ(assignment.at("consumer1"), (MemberAssignment{{"topic1", {0, 1, 2}}, {"topic2", {0, 1}}}));
}

TEST(KafkaClientAssignor, RangeTwoMembersTwoTopicsSixPartitions)
{
    /// Every topic is divided separately, so the first member gets the extra partition of both.
    const auto assignment = assignPartitions(
        "range",
        {member("consumer2", {"topic1", "topic2"}), member("consumer1", {"topic1", "topic2"})},
        {{"topic1", 3}, {"topic2", 3}});
    ASSERT_EQ(assignment.size(), 2);
    EXPECT_EQ(assignment.at("consumer1"), (MemberAssignment{{"topic1", {0, 1}}, {"topic2", {0, 1}}}));
    EXPECT_EQ(assignment.at("consumer2"), (MemberAssignment{{"topic1", {2}}, {"topic2", {2}}}));
}

TEST(KafkaClientAssignor, RangeUnevenDivision)
{
    const VectorWithMemoryTracking<GroupMemberSubscription> members = {member("a", {"t"}), member("b", {"t"}), member("c", {"t"})};

    auto assignment = assignPartitions("range", members, {{"t", 8}});
    EXPECT_EQ(assignment.at("a"), (MemberAssignment{{"t", {0, 1, 2}}}));
    EXPECT_EQ(assignment.at("b"), (MemberAssignment{{"t", {3, 4, 5}}}));
    EXPECT_EQ(assignment.at("c"), (MemberAssignment{{"t", {6, 7}}}));

    assignment = assignPartitions("range", members, {{"t", 7}});
    EXPECT_EQ(assignment.at("a"), (MemberAssignment{{"t", {0, 1, 2}}}));
    EXPECT_EQ(assignment.at("b"), (MemberAssignment{{"t", {3, 4}}}));
    EXPECT_EQ(assignment.at("c"), (MemberAssignment{{"t", {5, 6}}}));

    /// More members than partitions: the last ones get nothing, but are in the result.
    assignment = assignPartitions("range", members, {{"t", 2}});
    ASSERT_EQ(assignment.size(), 3);
    EXPECT_EQ(assignment.at("a"), (MemberAssignment{{"t", {0}}}));
    EXPECT_EQ(assignment.at("b"), (MemberAssignment{{"t", {1}}}));
    EXPECT_TRUE(assignment.at("c").empty());
}

TEST(KafkaClientAssignor, RangeMembersWithDifferentSubscriptions)
{
    const auto assignment = assignPartitions(
        "range",
        {member("consumer1", {"topic1"}), member("consumer2", {"topic1", "topic2"}), member("consumer3", {"topic1"})},
        {{"topic1", 3}, {"topic2", 2}});
    ASSERT_EQ(assignment.size(), 3);
    EXPECT_EQ(assignment.at("consumer1"), (MemberAssignment{{"topic1", {0}}}));
    EXPECT_EQ(assignment.at("consumer2"), (MemberAssignment{{"topic1", {1}}, {"topic2", {0, 1}}}));
    EXPECT_EQ(assignment.at("consumer3"), (MemberAssignment{{"topic1", {2}}}));
}

TEST(KafkaClientAssignor, RangeStaticMembersGoFirst)
{
    /// The member with a group instance id is ordered before the dynamic ones whatever its
    /// member id is, and static members are ordered by the instance id.
    auto assignment = assignPartitions("range", {member("a", {"t"}), member("z", {"t"}, "instance")}, {{"t", 3}});
    EXPECT_EQ(assignment.at("z"), (MemberAssignment{{"t", {0, 1}}}));
    EXPECT_EQ(assignment.at("a"), (MemberAssignment{{"t", {2}}}));

    assignment = assignPartitions(
        "range",
        {member("a", {"t"}, "instance-2"), member("b", {"t"}, "instance-1"), member("0", {"t"})},
        {{"t", 4}});
    EXPECT_EQ(assignment.at("b"), (MemberAssignment{{"t", {0, 1}}}));
    EXPECT_EQ(assignment.at("a"), (MemberAssignment{{"t", {2}}}));
    EXPECT_EQ(assignment.at("0"), (MemberAssignment{{"t", {3}}}));
}

TEST(KafkaClientAssignor, RangeTopicsThatDoNotExistAreNotAssigned)
{
    const auto assignment = assignPartitions(
        "range",
        {member("consumer1", {"topic1", "missing"}), member("consumer2", {"missing"}), member("consumer3", {"empty"})},
        {{"topic1", 2}, {"empty", 0}});
    /// Every member has an entry, also the ones that got nothing.
    ASSERT_EQ(assignment.size(), 3);
    EXPECT_EQ(assignment.at("consumer1"), (MemberAssignment{{"topic1", {0, 1}}}));
    EXPECT_TRUE(assignment.at("consumer2").empty());
    EXPECT_TRUE(assignment.at("consumer3").empty());
}

TEST(KafkaClientAssignor, RangeWithoutMembers)
{
    EXPECT_TRUE(assignPartitions("range", {}, {{"t", 3}}).empty());
    EXPECT_TRUE(assignPartitions("roundrobin", {}, {{"t", 3}}).empty());
}

TEST(KafkaClientAssignor, RoundRobinOneMemberGetsEverything)
{
    const auto assignment = assignPartitions("roundrobin", {member("consumer1", {"topic1", "topic2"})}, {{"topic1", 3}, {"topic2", 2}});
    ASSERT_EQ(assignment.size(), 1);
    EXPECT_EQ(assignment.at("consumer1"), (MemberAssignment{{"topic1", {0, 1, 2}}, {"topic2", {0, 1}}}));
}

TEST(KafkaClientAssignor, RoundRobinTwoMembersTwoTopicsSixPartitions)
{
    /// The circle goes on from one topic to the next.
    const auto assignment = assignPartitions(
        "roundrobin",
        {member("consumer2", {"topic1", "topic2"}), member("consumer1", {"topic1", "topic2"})},
        {{"topic1", 3}, {"topic2", 3}});
    ASSERT_EQ(assignment.size(), 2);
    EXPECT_EQ(assignment.at("consumer1"), (MemberAssignment{{"topic1", {0, 2}}, {"topic2", {1}}}));
    EXPECT_EQ(assignment.at("consumer2"), (MemberAssignment{{"topic1", {1}}, {"topic2", {0, 2}}}));
}

TEST(KafkaClientAssignor, RoundRobinUnevenDivision)
{
    const auto assignment
        = assignPartitions("roundrobin", {member("a", {"t"}), member("b", {"t"}), member("c", {"t"})}, {{"t", 7}});
    EXPECT_EQ(assignment.at("a"), (MemberAssignment{{"t", {0, 3, 6}}}));
    EXPECT_EQ(assignment.at("b"), (MemberAssignment{{"t", {1, 4}}}));
    EXPECT_EQ(assignment.at("c"), (MemberAssignment{{"t", {2, 5}}}));
}

TEST(KafkaClientAssignor, RoundRobinMembersWithDifferentSubscriptions)
{
    /// The members that are not subscribed to a topic are skipped in the circle.
    const auto assignment = assignPartitions(
        "roundrobin",
        {member("consumer1", {"topic1"}), member("consumer2", {"topic1", "topic2"}), member("consumer3", {"topic1"})},
        {{"topic1", 3}, {"topic2", 2}});
    ASSERT_EQ(assignment.size(), 3);
    EXPECT_EQ(assignment.at("consumer1"), (MemberAssignment{{"topic1", {0}}}));
    EXPECT_EQ(assignment.at("consumer2"), (MemberAssignment{{"topic1", {1}}, {"topic2", {0, 1}}}));
    EXPECT_EQ(assignment.at("consumer3"), (MemberAssignment{{"topic1", {2}}}));
}

TEST(KafkaClientAssignor, RoundRobinStaticMembersGoFirst)
{
    const auto assignment = assignPartitions("roundrobin", {member("a", {"t"}), member("z", {"t"}, "instance")}, {{"t", 3}});
    EXPECT_EQ(assignment.at("z"), (MemberAssignment{{"t", {0, 2}}}));
    EXPECT_EQ(assignment.at("a"), (MemberAssignment{{"t", {1}}}));
}

TEST(KafkaClientAssignor, RoundRobinTopicsThatDoNotExistAreNotAssigned)
{
    const auto assignment = assignPartitions(
        "roundrobin",
        {member("consumer1", {"missing", "topic1"}), member("consumer2", {"missing"}), member("consumer3", {"topic1"})},
        {{"topic1", 3}});
    ASSERT_EQ(assignment.size(), 3);
    EXPECT_EQ(assignment.at("consumer1"), (MemberAssignment{{"topic1", {0, 2}}}));
    EXPECT_TRUE(assignment.at("consumer2").empty());
    EXPECT_EQ(assignment.at("consumer3"), (MemberAssignment{{"topic1", {1}}}));
}
