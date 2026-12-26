#pragma once

#include <Core/ParallelReplicasProtocolDefines.h>
#include <Core/ProtocolDefines.h>
#include <base/types.h>

namespace DB
{

/// The version of the formats of the data that the tasks of a distributed plan exchange, sent with every task. Allocate a new
/// version for a format change. Keep existing mappings intact and only enable the required `Native` gates.
class DistributedExecutionFormatsVersion
{
public:
    /// Version 1 is release 26.11, which sends no version. Version 2 added the row count for blocks without columns.
    /// Version 3 preserves a single empty string in a `groupConcat` state.
    static constexpr UInt64 min = 1;
    static constexpr UInt64 max = 3;

    constexpr DistributedExecutionFormatsVersion() = default;
    constexpr explicit DistributedExecutionFormatsVersion(UInt64 value_) : value(value_) {}

    [[nodiscard]] constexpr UInt64 get() const { return value; }
    [[nodiscard]] constexpr bool isSupported() const { return min <= value && value <= max; }

    /// The `Native` revision of exchange data, its temporary files and runtime filter sets. Release 26.11 wrote at its
    /// `DBMS_TCP_PROTOCOL_VERSION`.
    [[nodiscard]] constexpr UInt64 nativeRevision() const
    {
        if (value >= 3)
            return DBMS_MIN_REVISION_WITH_GROUP_CONCAT_EMPTY_STRING;
        return value >= 2 ? 54498 : 54497;
    }
    /// The version of the marks in the read buckets that the tasks carry.
    [[nodiscard]] constexpr UInt64 readBucketMarksVersion() const { return 9; }
    /// The version of the part info in those marks.
    [[nodiscard]] constexpr UInt64 mergeTreePartInfoVersion() const { return 1; }
    /// The version of the streaming exchange protocol (`StreamingExchangeProtocol::PROTOCOL_VERSION`).
    [[nodiscard]] constexpr UInt64 exchangeProtocolVersion() const { return 3; }

private:
    UInt64 value = max;
};

/// Every version stays reachable through the setting and from older initiators, so each must be one this server writes and reads.
consteval bool distributedExecutionFormatsAreSupported()
{
    for (UInt64 value = DistributedExecutionFormatsVersion::min; value <= DistributedExecutionFormatsVersion::max; ++value)
    {
        const DistributedExecutionFormatsVersion formats(value);
        if (formats.nativeRevision() > DBMS_TCP_PROTOCOL_VERSION
            || formats.readBucketMarksVersion() > DBMS_PARALLEL_REPLICAS_PROTOCOL_VERSION
            || formats.mergeTreePartInfoVersion() == 0 || formats.mergeTreePartInfoVersion() > DBMS_MERGE_TREE_PART_INFO_VERSION)
            return false;
    }
    return true;
}
static_assert(distributedExecutionFormatsAreSupported());

/// The version for a value of `distributed_execution_formats_version`: 0 is the newest. Throws `BAD_ARGUMENTS` for an unknown one.
UInt64 resolveDistributedExecutionFormatsVersion(UInt64 setting_value);

/// Throws `BAD_ARGUMENTS` for an unknown version.
DistributedExecutionFormatsVersion getDistributedExecutionFormats(UInt64 version);

/// The version of an initiator that sends none, from the plan version it wrote the plan at.
UInt64 distributedExecutionFormatsVersionOfPlanVersion(UInt64 plan_version);

}
