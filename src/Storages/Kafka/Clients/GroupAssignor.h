#pragma once

/// Partition assignment strategies of the eager (classic) rebalance protocol: `range` and
/// `roundrobin`. Only the group leader runs an assignor, for all members of the group, so
/// the results do not have to match other clients bit by bit. They do match the Java client
/// (`RangeAssignor`, `RoundRobinAssignor`) and librdkafka anyway, so that a rolling
/// replacement of members does not shuffle more partitions than needed.

#include <Storages/Kafka/Clients/Types.h>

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
    std::vector<String> topics;
};

/// Member id -> topic -> sorted partitions. Every member has an entry, possibly an empty one.
using GroupAssignment = std::map<String, std::map<String, std::vector<Int32>>>;

bool isAssignmentStrategySupported(std::string_view strategy);

/// `partition_counts`: topic -> number of partitions. Topics that are absent from it
/// (they do not exist) are not assigned to anybody.
GroupAssignment assignPartitions(
    std::string_view strategy,
    const std::vector<GroupMemberSubscription> & members,
    const std::map<String, Int32> & partition_counts);

}
