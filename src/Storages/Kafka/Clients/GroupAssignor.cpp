#include <Storages/Kafka/Clients/GroupAssignor.h>

#include <Storages/Kafka/Clients/Error.h>

#include <Common/SetWithMemoryTracking.h>

#include <algorithm>

namespace DB::Kafka
{

namespace
{

/// The order of `MemberInfo` in the Java client: members with a group instance id go first,
/// ordered by it; the rest are ordered by the member id.
bool memberLess(const GroupMemberSubscription * lhs, const GroupMemberSubscription * rhs)
{
    if (lhs->group_instance_id && rhs->group_instance_id)
        return *lhs->group_instance_id < *rhs->group_instance_id;
    if (lhs->group_instance_id || rhs->group_instance_id)
        return lhs->group_instance_id.has_value();
    return lhs->member_id < rhs->member_id;
}

VectorWithMemoryTracking<const GroupMemberSubscription *> sortedMembers(const VectorWithMemoryTracking<GroupMemberSubscription> & members)
{
    VectorWithMemoryTracking<const GroupMemberSubscription *> res;
    res.reserve(members.size());
    for (const auto & member : members)
        res.push_back(&member);
    std::sort(res.begin(), res.end(), memberLess);
    return res;
}

bool subscribedTo(const GroupMemberSubscription & member, const String & topic)
{
    return std::find(member.topics.begin(), member.topics.end(), topic) != member.topics.end();
}

SetWithMemoryTracking<String> allTopics(const VectorWithMemoryTracking<GroupMemberSubscription> & members)
{
    SetWithMemoryTracking<String> topics;
    for (const auto & member : members)
        topics.insert(member.topics.begin(), member.topics.end());
    return topics;
}

/// For every topic separately: lay the partitions out in the numeric order and the subscribed
/// members in their order, and give every member a contiguous range. The first members get
/// one partition more when the division is not even.
GroupAssignment assignRange(
    const VectorWithMemoryTracking<GroupMemberSubscription> & members, const std::map<String, Int32> & partition_counts, GroupAssignment res)
{
    const auto ordered = sortedMembers(members);
    for (const auto & topic : allTopics(members))
    {
        const auto count_it = partition_counts.find(topic);
        if (count_it == partition_counts.end() || count_it->second <= 0)
            continue;

        VectorWithMemoryTracking<const GroupMemberSubscription *> subscribers;
        for (const auto * member : ordered)
            if (subscribedTo(*member, topic))
                subscribers.push_back(member);
        if (subscribers.empty())
            continue;

        const size_t num_partitions = static_cast<size_t>(count_it->second);
        const size_t per_member = num_partitions / subscribers.size();
        const size_t with_extra = num_partitions % subscribers.size();
        for (size_t i = 0; i < subscribers.size(); ++i)
        {
            const size_t start = per_member * i + std::min(i, with_extra);
            const size_t length = per_member + (i < with_extra ? 1 : 0);
            if (length == 0)
                continue;
            auto & dst = res[subscribers[i]->member_id][topic];
            for (size_t partition = start; partition < start + length; ++partition)
                dst.push_back(static_cast<Int32>(partition));
        }
    }
    return res;
}

/// Lay all partitions of all topics out in the order of (topic, partition) and deal them to
/// the members in a circle, skipping the members that are not subscribed to the topic.
GroupAssignment assignRoundRobin(
    const VectorWithMemoryTracking<GroupMemberSubscription> & members, const std::map<String, Int32> & partition_counts, GroupAssignment res)
{
    const auto ordered = sortedMembers(members);
    if (ordered.empty())
        return res;

    size_t next = 0;
    for (const auto & topic : allTopics(members))
    {
        const auto count_it = partition_counts.find(topic);
        if (count_it == partition_counts.end() || count_it->second <= 0)
            continue;
        /// The topic comes from the subscriptions, so at least one member is subscribed to it
        /// and the search below always ends.
        for (Int32 partition = 0; partition < count_it->second; ++partition)
        {
            while (!subscribedTo(*ordered[next % ordered.size()], topic))
                ++next;
            res[ordered[next % ordered.size()]->member_id][topic].push_back(partition);
            ++next;
        }
    }
    return res;
}

}

bool isAssignmentStrategySupported(std::string_view strategy)
{
    return strategy == "range" || strategy == "roundrobin";
}

GroupAssignment assignPartitions(
    std::string_view strategy,
    const VectorWithMemoryTracking<GroupMemberSubscription> & members,
    const std::map<String, Int32> & partition_counts)
{
    GroupAssignment res;
    for (const auto & member : members)
        res[member.member_id];

    if (strategy == "range")
        return assignRange(members, partition_counts, std::move(res));
    if (strategy == "roundrobin")
        return assignRoundRobin(members, partition_counts, std::move(res));
    throw Exception(
        ErrorKind::NotSupported,
        "The partition assignment strategy '{}' is not supported; the supported ones are 'range' and 'roundrobin'",
        strategy);
}

}
