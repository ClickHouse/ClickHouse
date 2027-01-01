#include <Core/Settings.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/DatabaseReplicated.h>
#include <Interpreters/ReplicatedDatabaseQueryStatusSource.h>
#include <Interpreters/Context.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>

namespace DB
{
namespace Setting
{
extern const SettingsBool database_replicated_enforce_synchronous_settings;
extern const SettingsDistributedDDLOutputMode distributed_ddl_output_mode;
}
namespace ErrorCodes
{
extern const int TIMEOUT_EXCEEDED;
extern const int LOGICAL_ERROR;
extern const int FAULT_INJECTED;
}
namespace FailPoints
{
extern const char replicated_database_status_finished_node_missing[];
extern const char replicated_database_status_finished_node_fallback_get_fault[];
}

ReplicatedDatabaseQueryStatusSource::ReplicatedDatabaseQueryStatusSource(
    const String & zookeeper_name_,
    const String & zk_node_path,
    const String & zk_replicas_path,
    ContextPtr context_,
    const Strings & hosts_to_wait,
    DDLGuardPtr && database_guard_)
    : DistributedQueryStatusSource(
        zookeeper_name_,
        zk_node_path,
        zk_replicas_path,
        std::make_shared<const Block>(getSampleBlock()),
        context_,
        hosts_to_wait,
        "ReplicatedDatabaseQueryStatusSource")
    , database_guard(std::move(database_guard_))
{
}

ExecutionStatus ReplicatedDatabaseQueryStatusSource::checkStatus(const String & host_id)
{
    /// A present finished/<host_id> for a Replicated database always holds status 0; an absent one is the benign
    /// cleaner/retry race, not a remote error. This is a debug/sanitizer-only cross-check.
#ifdef DEBUG_OR_SANITIZER_BUILD
    const String status_path = zkutil::joinZooKeeperPath(node_path, "finished", host_id);
    bool node_exists = true;
    ExecutionStatus status(-1, "Cannot obtain error message");
    if (finished_node_data_available)
    {
        /// generate() already listed finished/<host_id> together with its payload atomically, so read the
        /// status from that snapshot instead of a separate get that could race the cleaner. Absence from the
        /// snapshot means the node is gone; a present payload is deserialized atomically (a corrupt one keeps
        /// the sentinel).
        auto it = finished_node_data.find(host_id);
        node_exists = it != finished_node_data.end();
        if (node_exists)
            status.tryDeserializeText(it->second);
    }
    else
    {
        /// The atomic list-with-data snapshot is not available (feature flags absent, or synchronous
        /// settings waited on synced/), so fall back to the per-host get.
        /// The failpoint lets a test assert the atomic path was actually taken: when it is enabled a normal
        /// finished/ DDL must still succeed (never reaching this fallback), while a synchronous-settings DDL
        /// or a Keeper without the feature flags must hit this and fail with the injected error.
        fiu_do_on(FailPoints::replicated_database_status_finished_node_fallback_get_fault,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED,
                "Injected fault in the per-host finished-node get fallback for {}", status_path);
        });
        status = getExecutionStatus(status_path, &node_exists);
    }
    /// Simulate the absent-node read (tryGet false -> node_exists false and the getExecutionStatus sentinel).
    fiu_do_on(FailPoints::replicated_database_status_finished_node_missing,
    {
        node_exists = false;
        status = ExecutionStatus(-1, "Cannot obtain error message");
    });
    /// Only the absent-node case is the benign race, so report success like the non-debug branch for it. A present
    /// node holds a real deserialized status (positive code), or the (-1) sentinel when its payload is corrupt
    /// (tryDeserializeText is atomic, so the sentinel survives) which the cross-check must still surface.
    if (!node_exists)
    {
        LOG_DEBUG(log, "finished node {} is absent (benign cleaner/retry race), reporting success", status_path);
        return ExecutionStatus{0};
    }
    if (status.code < 0)
        LOG_WARNING(log, "finished node {} is present but its status payload could not be deserialized, "
                    "surfacing it via the cross-check", status_path);
    return status;
#else
    UNUSED(host_id);
    return ExecutionStatus{0};
#endif
}

Chunk ReplicatedDatabaseQueryStatusSource::generateChunkWithUnfinishedHosts() const
{
    NameSet unfinished_hosts = waiting_hosts;
    for (const auto & host_id : finished_hosts)
        unfinished_hosts.erase(host_id);

    NameSet active_hosts_set = NameSet{current_active_hosts.begin(), current_active_hosts.end()};

    /// Query is not finished on the rest hosts, so fill the corresponding rows with NULLs.
    MutableColumns columns = output.getHeader().cloneEmptyColumns();
    for (const String & host_id : unfinished_hosts)
    {
        size_t num = 0;
        auto [shard, replica] = DatabaseReplicated::parseFullReplicaName(host_id);
        columns[num]->insert(shard);
        ++num;
        columns[num]->insert(replica);
        ++num;
        if (active_hosts_set.contains(host_id))
        {
            columns[num]->insert(QueryStatus::IN_PROGRESS);
            ++num;
        }
        else
        {
            columns[num]->insert(QueryStatus::QUEUED);
            ++num;
        }

        columns[num]->insert(unfinished_hosts.size());
        ++num;
        columns[num]->insert(current_active_hosts.size());
        ++num;
    }
    return Chunk(std::move(columns), unfinished_hosts.size());
}

Strings ReplicatedDatabaseQueryStatusSource::getNodesToWait()
{
    String node_to_wait = "finished";
    if (context->getSettingsRef()[Setting::database_replicated_enforce_synchronous_settings])
    {
        node_to_wait = "synced";
    }

    return {zkutil::joinZooKeeperPath(node_path, node_to_wait), zkutil::joinZooKeeperPath(node_path, "active")};
}

bool ReplicatedDatabaseQueryStatusSource::wantsFinishedNodeData() const
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    /// checkStatus consumes the cached payload only in debug/sanitizer builds, so keep the atomic list-with-data
    /// request confined to those builds too: a release build issues no with_data listing and keeps the plain path.
    /// checkStatus reads the cached payload as a serialized finished/<host_id> ExecutionStatus. That is only valid
    /// when we actually wait on finished/. Under synchronous settings getNodesToWait() waits on synced/, whose
    /// nodes have an empty payload, so keep the plain listing and let checkStatus do the per-host finished/ get.
    return !context->getSettingsRef()[Setting::database_replicated_enforce_synchronous_settings];
#else
    return false;
#endif
}

Chunk ReplicatedDatabaseQueryStatusSource::handleTimeoutExceeded()
{
    timeout_exceeded = true;

    size_t num_unfinished_hosts = waiting_hosts.size() - num_hosts_finished;
    size_t num_active_hosts = current_active_hosts.size();

    constexpr auto msg_format = "ReplicatedDatabase DDL task {} is not finished on {} of {} hosts "
                                "({} of them are currently executing the task, {} are inactive). "
                                "They are going to execute the query in background. Was waiting for {:.3f} seconds{}";

    if (throw_on_timeout || (throw_on_timeout_only_active && !stop_waiting_offline_hosts))
    {
        if (!first_exception)
            first_exception = std::make_unique<Exception>(Exception(
                ErrorCodes::TIMEOUT_EXCEEDED,
                msg_format,
                node_path,
                num_unfinished_hosts,
                waiting_hosts.size(),
                num_active_hosts,
                offline_hosts.size(),
                watch.elapsedSeconds(),
                stop_waiting_offline_hosts ? "" : ", which is longer than distributed_ddl_task_timeout"));

        /// For Replicated database print a list of unfinished hosts as well. Will return empty block on next iteration.
        return generateChunkWithUnfinishedHosts();
    }

    LOG_INFO(
        log,
        msg_format,
        node_path,
        num_unfinished_hosts,
        waiting_hosts.size(),
        num_active_hosts,
        offline_hosts.size(),
        watch.elapsedSeconds(),
        stop_waiting_offline_hosts ? "" : "which is longer than distributed_ddl_task_timeout");

    return generateChunkWithUnfinishedHosts();
}

Chunk ReplicatedDatabaseQueryStatusSource::stopWaitingOfflineHosts()
{
    // Same logic as timeout exceeded
    return handleTimeoutExceeded();
}

void ReplicatedDatabaseQueryStatusSource::handleNonZeroStatusCode(const ExecutionStatus & status, const String & host_id)
{
    chassert(status.code != 0);

    if (!first_exception && context->getSettingsRef()[Setting::distributed_ddl_output_mode] != DistributedDDLOutputMode::NEVER_THROW)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There was an error on {}: {} (probably it's a bug)", host_id, status.message);
    }
}

void ReplicatedDatabaseQueryStatusSource::fillHostStatus(const String & host_id, const ExecutionStatus & status, MutableColumns & columns)
{
    size_t num = 0;
    if (status.code != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "There was an error on {}: {} (probably it's a bug)", host_id, status.message);
    auto [shard, replica] = DatabaseReplicated::parseFullReplicaName(host_id);
    columns[num]->insert(shard);
    ++num;
    columns[num]->insert(replica);
    ++num;
    columns[num]->insert(QueryStatus::OK);
    ++num;
    columns[num]->insert(waiting_hosts.size() - num_hosts_finished);
    ++num;
    columns[num]->insert(current_active_hosts.size());
    ++num;
}

Block ReplicatedDatabaseQueryStatusSource::getSampleBlock()
{
    return Block{
        {make_intrusive<DataTypeString>(), "shard"},
        {make_intrusive<DataTypeString>(), "replica"},
        {getStatusEnum(), "status"},
        {make_intrusive<DataTypeUInt64>(), "num_hosts_remaining"},
        {make_intrusive<DataTypeUInt64>(), "num_hosts_active"},
    };
}
}
