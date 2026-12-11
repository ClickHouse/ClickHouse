#pragma once

/// Partition assignment strategies of the eager (classic) rebalance protocol: `range` and
/// `roundrobin`. Only the group leader runs an assignor, for all members of the group, so
/// the results do not have to match other clients bit by bit. They do match the Java client
/// (`RangeAssignor`, `RoundRobinAssignor`) and librdkafka anyway, so that a rolling
/// replacement of members does not shuffle more partitions than needed.

#include <Storages/Kafka/Clients/Types.h>

#include <Common/MapWithMemoryTracking.h>

#include <map>
#include <optional>
#include <string_view>
#include <vector>

namespace DB::Kafka
{

struct GroupMemberSubscription
{
    String member_id;
    /// Static membership (KIP-345): such members come first in the order used by the assignors.
    std::optional<String> group_instance_id;
    VectorWithMemoryTracking<String> topics;
};

/// Member id -> topic -> sorted partitions. Every member has an entry, possibly an empty one.
/// The members and their topics are what the other members of the group have sent, and the partitions are
/// as many as the brokers say, so the containers are the ones with memory tracking.
using GroupAssignment = MapWithMemoryTracking<String, MapWithMemoryTracking<String, VectorWithMemoryTracking<Int32>>>;

bool isAssignmentStrategySupported(std::string_view strategy);

/// `partition_counts`: topic -> number of partitions. Topics that are absent from it
/// (they do not exist) are not assigned to anybody.
GroupAssignment assignPartitions(
    std::string_view strategy,
    const VectorWithMemoryTracking<GroupMemberSubscription> & members,
    const std::map<String, Int32> & partition_counts);

}
