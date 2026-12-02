#pragma once

#include <base/types.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <map>
#include <string_view>
#include <vector>

namespace DB
{

/// The formats a tenant and its stateless workers exchange, each versioned on its own. Workers report the versions of their
/// build; the tenant runs a query on them only when every format version equals its own, writing each plan step at a version all read.
namespace StatelessWorkerProtocol
{
/// `DBMS_QUERY_PLAN_SERIALIZATION_VERSION`.
inline constexpr std::string_view PLAN = "plan";
/// `DBMS_DISTRIBUTED_TASK_SERIALIZATION_VERSION`.
inline constexpr std::string_view TASK = "task";
/// `DBMS_DISTRIBUTED_PLAN_NATIVE_REVISION`: the revision of `Native` blocks in exchanges, temporary files and runtime filter sets.
inline constexpr std::string_view NATIVE = "native";
/// `DBMS_DISTRIBUTED_PLAN_READ_BUCKET_MARKS_VERSION`: the marks of the buckets of a distributed read.
inline constexpr std::string_view PARALLEL_REPLICAS = "parallel_replicas";
/// `StreamingExchangeProtocol::PROTOCOL_VERSION`.
inline constexpr std::string_view EXCHANGE = "exchange";
/// `RUNTIME_FILTER_STATE_VERSION`.
inline constexpr std::string_view RUNTIME_FILTER_STATE = "runtime_filter_state";
/// `READ_FROM_OBJECT_STORAGE_SERDE_VERSION`.
inline constexpr std::string_view READ_FROM_OBJECT_STORAGE = "read_from_object_storage";
/// `OBJECT_STORAGE_STATE_SERDE_VERSION`.
inline constexpr std::string_view OBJECT_STORAGE_STATE = "object_storage_state";
/// `STATELESS_WORKER_CONTROL_PROTOCOL_VERSION`.
inline constexpr std::string_view CONTROL = "control";
}

struct StatelessWorkerProtocolVersions
{
    /// Version per format name.
    std::map<String, UInt64, std::less<>> formats;
    /// The serialization versions of every query plan step, by step name (`QueryPlanStepRegistry`).
    MapWithMemoryTracking<String, VectorWithMemoryTracking<UInt64>, std::less<>> plan_steps;

    [[nodiscard]] bool empty() const { return formats.empty() && plan_steps.empty(); }
    bool operator==(const StatelessWorkerProtocolVersions &) const = default;
};

/// The versions of this build. The object storage formats exist only in the Cloud build.
StatelessWorkerProtocolVersions getStatelessWorkerProtocolVersions();

}
