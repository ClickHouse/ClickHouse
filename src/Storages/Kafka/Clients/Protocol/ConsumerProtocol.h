#pragma once

/// The "consumer" embedded protocol: what consumer group members put into the opaque
/// `metadata` of `JoinGroup` (a subscription) and into the `assignment` of `SyncGroup`.
/// The broker does not look inside, only the members do, so the format has its own
/// versioning and is never flexible.
///
/// Subscription: version INT16, topics [STRING], user_data NULLABLE_BYTES,
///   v1+: owned_partitions [topic STRING, partitions [INT32]], v2+: generation_id INT32,
///   v3+: rack_id NULLABLE_STRING.
/// Assignment: version INT16, assigned_partitions [topic STRING, partitions [INT32]],
///   user_data NULLABLE_BYTES.
///
/// This client writes version 0 of both, which every implementation understands, and
/// reads any version, ignoring the fields added after version 0: they matter only for
/// the cooperative and rack-aware assignors, which are not implemented.

#include <Storages/Kafka/Clients/Types.h>

#include <Common/MapWithMemoryTracking.h>

#include <string_view>

namespace DB::Kafka::Protocol
{

struct ConsumerSubscription
{
    VectorWithMemoryTracking<String> topics;

    bool operator==(const ConsumerSubscription &) const = default;

    [[nodiscard]] Bytes encode() const;
    static ConsumerSubscription decode(std::string_view data);
};

struct ConsumerAssignment
{
    /// Topic -> partitions, both sorted.
    MapWithMemoryTracking<String, VectorWithMemoryTracking<Int32>> partitions;

    bool operator==(const ConsumerAssignment &) const = default;

    [[nodiscard]] Bytes encode() const;
    /// Empty bytes decode as an empty assignment.
    static ConsumerAssignment decode(std::string_view data);
};

}
