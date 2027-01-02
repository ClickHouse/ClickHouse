#include <unordered_set>
#include <Core/Settings.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/DatabaseReplicated.h>
#include <Interpreters/DDLOnClusterQueryStatusSource.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTSQLClusterQuery.h>
#include <Parsers/IAST.h>
#include <Common/DNSResolver.h>
#include <Common/HiddenSecret.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/isLocalAddress.h>

namespace DB
{
namespace Setting
{
extern const SettingsDistributedDDLOutputMode distributed_ddl_output_mode;
}

namespace ErrorCodes
{
extern const int TIMEOUT_EXCEEDED;
}

DDLOnClusterQueryStatusSource::DDLOnClusterQueryStatusSource(
    const String & zk_node_path,
    const String & zk_replicas_path,
    ContextPtr context_,
    const Strings & hosts_to_wait,
    const ASTPtr & query)
    : DistributedQueryStatusSource(
          "default",
          zk_node_path,
          zk_replicas_path,
          std::make_shared<const Block>(getSampleBlock(context_->getSettingsRef()[Setting::distributed_ddl_output_mode])),
          context_,
          hosts_to_wait,
          "DDLOnClusterQueryStatusSource")
    , output_mode(context_->getSettingsRef()[Setting::distributed_ddl_output_mode])
    /// Only `CREATE CLUSTER` and `ALTER CLUSTER`: an older worker that does not know them quotes the whole query
    /// (with `secret` and `password`) in its syntax error. Other DDL with secret parts, such as `CREATE TABLE` with
    /// a `disk(...)` definition, keep the worker's error text: it is the only description of what went wrong.
    , hide_worker_error_text(
          query && (query->as<ASTCreateSQLClusterQuery>() || query->as<ASTAlterSQLClusterQuery>()) && query->hasSecretParts())
{
}

String DDLOnClusterQueryStatusSource::publishedWorkerError(const ExecutionStatus & status) const
{
    /// A worker that cannot parse the entry (an older server during a rolling upgrade) quotes
    /// `entry.query` in `status.message`. Constructing `Exception` from that text registers it in
    /// `system.errors`, and `logQueryException` copies it into `system.query_log`. Neither table checks
    /// `displaySecretsInShowAndSelect`. Hide the text before either of those, and in the result column.
    /// The status code is unchanged. A finished host with code 0 keeps its empty message.
    if (hide_worker_error_text && status.code != 0)
        return String(HIDDEN_SECRET);
    return status.message;
}

ExecutionStatus DDLOnClusterQueryStatusSource::checkStatus(const String & host_id)
{
    return getExecutionStatus(zkutil::joinZooKeeperPath(node_path, "finished", host_id));
}

Chunk DDLOnClusterQueryStatusSource::generateChunkWithUnfinishedHosts() const
{
    NameSet unfinished_hosts = waiting_hosts;
    for (const auto & host_id : finished_hosts)
        unfinished_hosts.erase(host_id);

    NameSet active_hosts_set = NameSet{current_active_hosts.begin(), current_active_hosts.end()};
    MutableColumns columns = output.getHeader().cloneEmptyColumns();
    auto nullable_err_status = nullableErrorAndStatusFields(output_mode);
    for (const String & host_id : unfinished_hosts)
    {
        size_t num = 0;
        auto [host, port] = parseHostAndPort(host_id);
        columns[num]->insert(host);
        ++num;
        columns[num]->insert(port);
        ++num;
        columns[num]->insert(nullable_err_status ? Field{} : QueryStatus::UNFINISHED);
        ++num;
        columns[num]->insert(nullable_err_status ? Field{} : "Unfinished");
        ++num;
        columns[num]->insert(unfinished_hosts.size());
        ++num;
        columns[num]->insert(current_active_hosts.size());
        ++num;
    }
    return Chunk(std::move(columns), unfinished_hosts.size());
}

Strings DDLOnClusterQueryStatusSource::getNodesToWait()
{
    return {zkutil::joinZooKeeperPath(node_path, "finished"), zkutil::joinZooKeeperPath(node_path, "active")};
}
Chunk DDLOnClusterQueryStatusSource::handleTimeoutExceeded()
{
    timeout_exceeded = true;

    size_t num_unfinished_hosts = waiting_hosts.size() - num_hosts_finished;
    size_t num_active_hosts = current_active_hosts.size();

    constexpr auto msg_format = "Distributed DDL task {} is not finished on {} of {} hosts "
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

        return {};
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
Chunk DDLOnClusterQueryStatusSource::stopWaitingOfflineHosts()
{
    // Same logic as timeout exceeded
    return handleTimeoutExceeded();
}
void DDLOnClusterQueryStatusSource::handleNonZeroStatusCode(const ExecutionStatus & status, const String & host_id)
{
    chassert(status.code != 0);

    if (!first_exception && context->getSettingsRef()[Setting::distributed_ddl_output_mode] != DistributedDDLOutputMode::NEVER_THROW)
    {
        auto [host, port] = parseHostAndPort(host_id);
        /// Substitute before `Exception` is constructed: its constructor publishes `system.errors`.
        const String message = publishedWorkerError(status);
        first_exception = std::make_unique<Exception>(
            Exception(status.code, "There was an error on [{}:{}]: {}", host, port, message));
    }
}
void DDLOnClusterQueryStatusSource::fillHostStatus(const String & host_id, const ExecutionStatus & status, MutableColumns & columns)
{
    size_t num = 0;
    auto [host, port] = parseHostAndPort(host_id);
    columns[num]->insert(host);
    ++num;
    columns[num]->insert(port);
    ++num;
    columns[num]->insert(status.code);
    ++num;
    columns[num]->insert(publishedWorkerError(status));
    ++num;
    columns[num]->insert(waiting_hosts.size() - num_hosts_finished);
    ++num;
    columns[num]->insert(current_active_hosts.size());
    ++num;
}

bool DDLOnClusterQueryStatusSource::nullableErrorAndStatusFields(DistributedDDLOutputMode output_mode)
{
    return !(
        output_mode == DistributedDDLOutputMode::THROW || ///
        output_mode == DistributedDDLOutputMode::NONE || ///
        output_mode == DistributedDDLOutputMode::NONE_ONLY_ACTIVE ///
    );
}

Block DDLOnClusterQueryStatusSource::getSampleBlock(DistributedDDLOutputMode output_mode)
{
    auto nullable_error_status = nullableErrorAndStatusFields(output_mode);
    auto maybe_make_nullable = [nullable_error_status](const DataTypePtr & type) -> DataTypePtr
    { return nullable_error_status ? make_intrusive<DataTypeNullable>(type) : type; };


    return Block{
        {make_intrusive<DataTypeString>(), "host"},
        {make_intrusive<DataTypeUInt16>(), "port"},
        {maybe_make_nullable(make_intrusive<DataTypeInt64>()), "status"},
        {maybe_make_nullable(make_intrusive<DataTypeString>()), "error"},
        {make_intrusive<DataTypeUInt64>(), "num_hosts_remaining"},
        {make_intrusive<DataTypeUInt64>(), "num_hosts_active"},
    };
}
}
