#pragma once

#include <Core/ProtocolDefines.h>
#include <base/types.h>

#include <iterator>

namespace DB
{

/// The formats of the data that the tasks of a distributed plan exchange.
struct DistributedPlanFormats
{
    /// The `Native` revision of exchange data, its temporary files and runtime filter sets.
    UInt64 native_revision = 0;
    /// The version of the marks in the read buckets that the tasks carry.
    UInt64 read_bucket_marks_version = 0;
    /// The version of the part info in those marks.
    UInt64 merge_tree_part_info_version = 0;
    /// The version of the streaming exchange protocol (`StreamingExchangeProtocol::PROTOCOL_VERSION`).
    UInt64 exchange_protocol_version = 0;
};

/// The formats of each value of `distributed_plan_formats_version`, which the initiator sends with every task. A new version is
/// allocated on master and its entry never changes. A version backported to a release branch goes to every newer release
/// branch too, so a worker knows the version of every initiator it serves.
static constexpr DistributedPlanFormats DISTRIBUTED_PLAN_FORMATS_BY_VERSION[] = {
    /// 0 is not a version: the value of the setting for the newest one.
    {},
    /// 1: release 26.11, which sends no version and wrote at its `DBMS_TCP_PROTOCOL_VERSION` and `DBMS_PARALLEL_REPLICAS_PROTOCOL_VERSION`.
    {.native_revision = 54497, .read_bucket_marks_version = 9, .merge_tree_part_info_version = 1, .exchange_protocol_version = 3},
    /// 2: release 26.12.
    {.native_revision = 54498, .read_bucket_marks_version = 9, .merge_tree_part_info_version = 1, .exchange_protocol_version = 3},
};

/// The newest version, which this server writes unless `distributed_plan_formats_version` says otherwise.
static constexpr UInt64 DBMS_DISTRIBUTED_PLAN_FORMATS_VERSION = std::size(DISTRIBUTED_PLAN_FORMATS_BY_VERSION) - 1;
static constexpr DistributedPlanFormats DBMS_DISTRIBUTED_PLAN_FORMATS = DISTRIBUTED_PLAN_FORMATS_BY_VERSION[DBMS_DISTRIBUTED_PLAN_FORMATS_VERSION];
static_assert(DBMS_DISTRIBUTED_PLAN_FORMATS.native_revision <= DBMS_TCP_PROTOCOL_VERSION);
static_assert(DBMS_DISTRIBUTED_PLAN_FORMATS.read_bucket_marks_version <= DBMS_PARALLEL_REPLICAS_PROTOCOL_VERSION);
static_assert(DBMS_DISTRIBUTED_PLAN_FORMATS.merge_tree_part_info_version <= DBMS_MERGE_TREE_PART_INFO_VERSION);

/// The version for a value of `distributed_plan_formats_version`: 0 is the newest. Throws `BAD_ARGUMENTS` for an unknown one.
UInt64 resolveDistributedPlanFormatsVersion(UInt64 setting_value);

/// Throws `BAD_ARGUMENTS` for an unknown version.
DistributedPlanFormats getDistributedPlanFormats(UInt64 version);

/// The version of an initiator that sends none, from the plan version it wrote the plan at.
UInt64 distributedPlanFormatsVersionOfPlanVersion(UInt64 plan_version);

}
