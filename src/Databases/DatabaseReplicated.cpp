#include <Core/UUID.h>
#include <Access/AccessControl.h>
#include <Access/Common/AccessRightsElement.h>
#include <Common/CurrentThread.h>
#include <DataTypes/DataTypeString.h>

#include <algorithm>
#include <array>
#include <atomic>
#include <deque>
#include <tuple>
#include <utility>

#include <Backups/IRestoreCoordination.h>
#include <Backups/RestorerFromBackup.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/DatabaseReplicated.h>
#include <Databases/DatabaseReplicatedWorker.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Databases/TablesDependencyGraph.h>
#include <Databases/enableAllExperimentalSettings.h>
#include <IO/ReadBufferFromFile.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadSettings.h>
#include <IO/SharedThreadPools.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ApplyWithSubqueryVisitor.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/InterpreterSetQuery.h>
#include <Interpreters/KeeperPathOwner.h>
#include <Interpreters/NormalizeSelectWithUnionQueryVisitor.h>
#include <Interpreters/SelectIntersectExceptQueryVisitor.h>
#include <Interpreters/ReplicatedDatabaseQueryStatusSource.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/getNamedCollectionsOfQuery.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/ASTAlterQuery.h>
#include <Parsers/ASTDeleteQuery.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTRenameQuery.h>
#include <Parsers/ASTUpdateQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/Prometheus/CreateQueryTimeSeriesSettings.h>
#include <Parsers/parseQuery.h>
#include <Processors/Sinks/EmptySink.h>
#include <Storages/AlterCommands.h>
#include <Storages/StorageKeeperMap.h>
#include <Storages/StorageProxy.h>
#include <base/chrono_io.h>
#include <base/defines.h>
#include <base/getFQDNOrHostName.h>
#include <base/scope_guard.h>
#include <Common/AsyncLoader.h>
#include <Common/QueryScope.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Hex.h>
#include <Common/Macros.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/PoolId.h>
#include <Common/SipHash.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/scope_guard_safe.h>
#include <Common/SecretString.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/thread_local_rng.h>
#include <base/arithmeticOverflow.h>
#include <Poco/RandomStream.h>


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 database_replicated_allow_replicated_engine_arguments;
    extern const SettingsBool database_replicated_always_detach_permanently;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
    extern const SettingsDistributedDDLOutputMode distributed_ddl_output_mode;
    extern const SettingsInt64 distributed_ddl_task_timeout;
    extern const SettingsBool throw_on_unsupported_query_inside_transaction;
    extern const SettingsSetOperationMode except_default_mode;
    extern const SettingsSetOperationMode intersect_default_mode;
    extern const SettingsSetOperationMode union_default_mode;
    extern const SettingsUInt64 keeper_max_retries;
    extern const SettingsUInt64 keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 keeper_retry_max_backoff_ms;
}

namespace ServerSetting
{
    extern const ServerSettingsBool database_replicated_allow_detach_permanently;
    extern const ServerSettingsUInt32 max_database_replicated_create_table_thread_pool_size;
    extern const ServerSettingsBool database_replicated_drop_broken_tables;
}

namespace DatabaseReplicatedSetting
{
    extern const DatabaseReplicatedSettingsString collection_name;
    extern const DatabaseReplicatedSettingsFloat max_broken_tables_ratio;
    extern const DatabaseReplicatedSettingsNonZeroUInt64 max_replication_lag_to_enqueue;
    extern const DatabaseReplicatedSettingsNonZeroUInt32 logs_to_keep;
    extern const DatabaseReplicatedSettingsString default_replica_path;
    extern const DatabaseReplicatedSettingsString default_replica_shard_name;
    extern const DatabaseReplicatedSettingsString default_replica_name;
    extern const DatabaseReplicatedSettingsBool internal_replication;
}

namespace ErrorCodes
{
    extern const int NO_ZOOKEEPER;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
    extern const int REPLICA_ALREADY_EXISTS;
    extern const int DATABASE_REPLICATION_FAILED;
    extern const int UNKNOWN_DATABASE;
    extern const int UNKNOWN_TABLE;
    extern const int NOT_IMPLEMENTED;
    extern const int UNFINISHED;
    extern const int INCORRECT_QUERY;
    extern const int ALL_CONNECTION_TRIES_FAILED;
    extern const int NO_ACTIVE_REPLICAS;
    extern const int CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int QUERY_IS_PROHIBITED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int ASYNC_LOAD_CANCELED;
    extern const int KEEPER_EXCEPTION;
    extern const int SYNTAX_ERROR;
    extern const int FAULT_INJECTED;
    extern const int UNFINISHED;
    }
namespace FailPoints
{
    extern const char database_replicated_startup_pause[];
    extern const char keeper_path_pause_before_creating_object[];
    extern const char keeper_path_pause_before_using_object[];
    extern const char keeper_path_fail_to_withdraw_database_name[];
    extern const char keeper_path_fail_to_publish_database_name[];
    extern const char database_replicated_drop_before_removing_keeper_failed[];
    extern const char database_replicated_drop_after_removing_keeper_failed[];
    extern const char database_replicated_drop_pause_before_marking_replica[];
    extern const char database_replicated_drop_pause_before_removing_replica[];
    extern const char database_replicated_force_metadata_digest_check[];
    extern const char database_replicated_pause_after_reading_log_pointer[];
    extern const char database_replicated_pause_after_snapshot_identity_check[];
    extern const char database_replicated_pause_after_database_name_fetch[];
    extern const char database_replicated_throw_on_stop_replication[];
    extern const char database_replicated_restore_table_created_by_other_replica[];
}

static constexpr const char * REPLICATED_DATABASE_MARK = "DatabaseReplicated";
static constexpr const char * DROPPED_MARK = "DROPPED";
static constexpr const char * FIRST_REPLICA_DATABASE_NAME = "first_replica_database_name";

ZooKeeperPtr DatabaseReplicated::getZooKeeper() const
{
    return getContext()->getDefaultOrAuxiliaryZooKeeper(zookeeper_name);
}

static inline String getHostID(ContextPtr global_context, const UUID & db_uuid, bool secure)
{
    auto host_port = global_context->getInterserverIOAddress();
    UInt16 port = secure ? global_context->getTCPPortSecure().value_or(DBMS_DEFAULT_SECURE_PORT) : global_context->getTCPPort();
    return Cluster::Address::toString(host_port.first, port) + ':' + toString(db_uuid);
}

// Return <address, port, uuid>
static inline std::tuple<String, UInt16, UUID> parseHostID(const String & content)
{
    auto pos = content.find_last_of(':');
    if (pos == std::string::npos || pos + 1 >= content.size())
        throw Exception(ErrorCodes::SYNTAX_ERROR, "Invalid host ID '{}'", content);

    auto [address, port] = Cluster::Address::fromString(content.substr(0, pos));
    UUID db_uuid;
    if (!tryParse(db_uuid, content.substr(pos + 1)))
        throw Exception(ErrorCodes::SYNTAX_ERROR, "Invalid host ID '{}'", content);

    return {address, port, db_uuid};
}

/// Nil for a value that is not a host ID, such as `DROPPED`
static UUID getDatabaseUUIDFromHostID(const String & host_id)
{
    try
    {
        return std::get<2>(parseHostID(host_id));
    }
    catch (const Exception &)
    {
        return UUIDHelpers::Nil;
    }
}

static inline UInt64 getMetadataHash(const String & table_name, const String & metadata)
{
    SipHash hash;
    hash.update(table_name);
    hash.update(metadata);
    return hash.get64();
}

DatabaseReplicated::~DatabaseReplicated() = default;

namespace
{
    String normalizeZooKeeperPath(const String & path) noexcept
    {
        if (path.empty())
            return path;

        if (path == "/")
            return path;

        String normalized_path = path;

        if (!normalized_path.starts_with("/"))
            normalized_path = '/'+ normalized_path;

        if (normalized_path.ends_with("/"))
            normalized_path.pop_back();

        return normalized_path;
    }
}

DatabaseReplicated::DatabaseReplicated(
    const String & name_,
    const String & metadata_path_,
    UUID uuid,
    const String & zookeeper_name_,
    const String & zookeeper_path_,
    const String & shard_name_,
    const String & replica_name_,
    bool arguments_depend_on_database_name_,
    DatabaseReplicatedSettings db_settings_,
    bool loading_from_existing_metadata,
    ContextPtr context_)
    : DatabaseAtomic(name_, metadata_path_, uuid, "DatabaseReplicated (" + name_ + ")", context_)
    , zookeeper_name(zookeeper_name_)
    , zookeeper_path(normalizeZooKeeperPath(zookeeper_path_))
    , shard_name(shard_name_)
    , replica_name(replica_name_)
    , replica_path(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", getFullReplicaName(shard_name, replica_name)))
    , arguments_depend_on_database_name(arguments_depend_on_database_name_)
    , db_settings(std::move(db_settings_))
    , tables_metadata_digest(0)
{
    LOG_INFO(log, "DatabaseReplicatedSettings {}", db_settings.toString());

    if (zookeeper_path.empty() || shard_name.empty() || replica_name.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "ZooKeeper path, shard and replica names must be non-empty");
    if (shard_name.contains('/') || replica_name.contains('/'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Shard and replica names should not contain '/'");
    if (shard_name.contains('|') || replica_name.contains('|'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Shard and replica names should not contain '|'");

    if (!db_settings[DatabaseReplicatedSetting::collection_name].value.empty())
        fillClusterAuthInfo(db_settings[DatabaseReplicatedSetting::collection_name].value, context_, loading_from_existing_metadata);

    replica_group_name = context_->getConfigRefSlow().getString("replica_group_name", "");

    if (!replica_group_name.empty() && database_name.starts_with(DatabaseReplicated::ALL_GROUPS_CLUSTER_PREFIX))
    {
        auto constexpr message_format_string = "There's a Replicated database with a name starting from '{}', "
                                            "and replica_group_name is configured. It may cause collisions in cluster names.";
        context_->addOrUpdateWarningMessage(
            Context::WarningType::REPLICATED_DB_WITH_ALL_GROUPS_CLUSTER_PREFIX,
            PreformattedMessage::create(message_format_string, ALL_GROUPS_CLUSTER_PREFIX));
    }
}

String DatabaseReplicated::getFullReplicaName(const String & shard, const String & replica)
{
    return shard + '|' + replica;
}

void DatabaseReplicated::getStatus(ReplicatedStatus & response, const bool with_zk_fields) const
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::getStatus");
    auto zookeeper = getZooKeeper();

    response.is_readonly = is_readonly;
    response.is_session_expired = !zookeeper || zookeeper->expired();
    response.max_log_ptr = 0;

    response.replica_name = replica_name;
    response.replica_path = replica_path;
    response.shard_name = shard_name;
    response.zookeeper_path = zookeeper_path;

    response.total_replicas = 0;

    if (!with_zk_fields || response.is_session_expired)
        return;

    try
    {
        std::vector<std::string> paths;

        paths.push_back(zookeeper_path + "/max_log_ptr");
        paths.push_back(zkutil::joinZooKeeperPath(replica_path, "log_ptr"));

        auto get_result = zookeeper->tryGet(paths);
        chassert(get_result.size() == paths.size());

        const auto & max_log_pointer_str = get_result[0].data;
        if (get_result[0].error == Coordination::Error::ZNONODE)
            throw zkutil::KeeperException(get_result[0].error);

        response.max_log_ptr = max_log_pointer_str.empty() ? 0 : parse<UInt32>(max_log_pointer_str);

        const auto & log_ptr_str = get_result[1].data;
        if (get_result[1].error == Coordination::Error::ZNONODE)
            throw zkutil::KeeperException(get_result[1].error);

        response.log_ptr = log_ptr_str.empty() ? 0 : parse<UInt32>(log_ptr_str);

        paths.clear();

        const Strings all_replicas = zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "replicas"));
        response.total_replicas = static_cast<UInt32>(all_replicas.size());
    }
    catch (const Coordination::Exception &)
    {
        response.zookeeper_exception = getCurrentExceptionMessage(false);
    }
}

String DatabaseReplicated::getFullReplicaName() const
{
    return getFullReplicaName(shard_name, replica_name);
}

std::pair<String, String> DatabaseReplicated::parseFullReplicaName(const String & name)
{
    String shard;
    String replica;
    auto pos = name.find('|');
    if (pos == std::string::npos || name.find('|', pos + 1) != std::string::npos)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Incorrect replica identifier: {}", name);
    shard = name.substr(0, pos);
    replica = name.substr(pos + 1);
    return {shard, replica};
}

ClusterPtr DatabaseReplicated::tryGetCluster() const
{
    {
        std::lock_guard lock{mutex};
        if (cluster)
            return cluster;

        /// Database is probably not created or not initialized yet, it's ok to return nullptr
        if (is_readonly)
            return cluster;
    }

    try
    {
        /// A quick fix for stateless tests with DatabaseReplicated. Its ZK
        /// node can be destroyed at any time. If another test lists
        /// system.clusters to get client command line suggestions, it will
        /// get an error when trying to get the info about DB from ZK.
        /// Just ignore these inaccessible databases. A good example of a
        /// failing test is `01526_client_start_and_exit`.
        return updateCluster(false /* all_groups */, false /* force_overwrite */);
    }
    catch (...)
    {
        /// Coordination errors (`KEEPER_EXCEPTION`), connection failures
        /// (`ALL_CONNECTION_TRIES_FAILED`), and the "no active replicas"
        /// state (`NO_ACTIVE_REPLICAS`, thrown by `updateCluster` when
        /// `/replicas` exists but is empty -- i.e. the first replica is
        /// not fully created yet or the last replica was just dropped)
        /// are all expected during concurrent database lifecycle
        /// operations. The caller treats nullptr as "no cluster info
        /// available for this database, skip it". Logging those at
        /// `error` is misleading and noisy: the test runner forwards
        /// server logs at `warning` and above to the client stderr,
        /// which makes any otherwise-passing test that touches
        /// `system.clusters` flaky (e.g. `01293_show_clusters`). Log
        /// them at `information` so administrators still see the message
        /// in normal server logs but it does not propagate to clients.
        /// Anything else is unexpected (malformed Keeper payloads, logic
        /// bugs in `updateCluster`, ...) and stays at the default
        /// `error` level so operators notice it.
        const auto code = getCurrentExceptionCode();
        if (code == ErrorCodes::KEEPER_EXCEPTION
            || code == ErrorCodes::ALL_CONNECTION_TRIES_FAILED
            || code == ErrorCodes::NO_ACTIVE_REPLICAS)
            tryLogCurrentException(log, "Failed to get cluster info (possibly due to concurrent database lifecycle operations)", LogsLevel::information);
        else
            tryLogCurrentException(log);
    }

    return nullptr;
}

ClusterPtr DatabaseReplicated::tryGetAllGroupsCluster() const
{
    {
        std::lock_guard lock{mutex};
        if (replica_group_name.empty())
            return nullptr;

        if (cluster_all_groups)
            return cluster_all_groups;

        /// Database is probably not created or not initialized yet, it's ok to return nullptr
        if (is_readonly)
            return cluster_all_groups;
    }

    try
    {
        return updateCluster(true /* all_groups */, false /* force_overwrite */);
    }
    catch (...)
    {
        /// See the note in `tryGetCluster` above: downgrade the expected
        /// coordination/connection failures and the "no active replicas"
        /// state (all reachable through `updateCluster`) to
        /// `information`, leave anything else at the default `error`
        /// level so unexpected problems are visible.
        const auto code = getCurrentExceptionCode();
        if (code == ErrorCodes::KEEPER_EXCEPTION
            || code == ErrorCodes::ALL_CONNECTION_TRIES_FAILED
            || code == ErrorCodes::NO_ACTIVE_REPLICAS)
            tryLogCurrentException(log, "Failed to get all-groups cluster info (possibly due to concurrent database lifecycle operations)", LogsLevel::information);
        else
            tryLogCurrentException(log);
    }

    return nullptr;
}

void DatabaseReplicated::setClusterLocked(ClusterPtr && new_cluster, bool all_groups)
{
    if (all_groups)
        cluster_all_groups = std::move(new_cluster);
    else
        cluster = std::move(new_cluster);
}

ClusterPtr DatabaseReplicated::updateCluster(bool all_groups, bool force_overwrite) const
{
    std::lock_guard update_lock(cluster_update_mutex);
    {
        std::lock_guard lock{mutex};
        if (!force_overwrite
            && ((all_groups && cluster_all_groups) || (!all_groups && cluster)))
        {
            return all_groups ? cluster_all_groups : cluster;
        }
    }
    Shards shards = fetchClusterTopology(all_groups);

    UInt16 default_port = 0;
    if (cluster_auth_info.cluster_secure_connection)
        default_port = getContext()->getTCPPortSecure().value_or(DBMS_DEFAULT_SECURE_PORT);
    else
        default_port = getContext()->getTCPPort();

    bool treat_local_as_remote = false;
    bool treat_local_port_as_remote = getContext()->getApplicationType() == Context::ApplicationType::LOCAL;

    std::lock_guard lock{mutex};

    String cluster_name = database_name;
    if (all_groups)
        cluster_name = ALL_GROUPS_CLUSTER_PREFIX + cluster_name;

    /// The read of `database_name` above and the publication of the new cluster below must happen
    /// under the same `mutex` lock. Otherwise a concurrent `RENAME DATABASE` slips in between and
    /// the published cluster keeps the old name in its connection parameters, which breaks the
    /// interserver handshake when `cluster_secret` is used. This pause point sits exactly in that
    /// window to make it observable for tests.
    FailPointInjection::pauseFailPoint(FailPoints::database_replicated_pause_after_database_name_fetch);

    ClusterConnectionParameters params{
        cluster_auth_info.cluster_username,
        cluster_auth_info.cluster_password,
        default_port,
        treat_local_as_remote,
        treat_local_port_as_remote,
        cluster_auth_info.cluster_secure_connection,
        /* bind_host= */ "",
        Priority{1},
        cluster_name,
        cluster_auth_info.cluster_secret};

    /// The shard-scope identity (see `Cluster::getShardScopeIdentity`) is keyed by the Keeper name and
    /// path rather than by `cluster_name`: `<db>` and `all_groups.<db>` are two spellings of this one
    /// database, and while both see the same ordered shards a `_shard_num` produced through either denotes
    /// the same shard, so a parallel replicas read must not be declined for crossing from one spelling to
    /// the other. The key also survives `RENAME DATABASE` and differing local names on other replicas,
    /// and it separates two databases that happen to share a local name and their shard names. The path
    /// alone is not enough: it is unique only inside one Keeper, and two unrelated databases mounted at
    /// the same path on two auxiliary Keepers must not authenticate each other's shard numbers.
    auto new_cluster = std::make_shared<Cluster>(
        getContext()->getSettingsRef(),
        shards,
        params,
        db_settings[DatabaseReplicatedSetting::internal_replication],
        /* shard_scope_key = */ Cluster::makeKeeperScopeKey(zookeeper_name, zookeeper_path));

    if (all_groups)
    {
        cluster_all_groups = std::move(new_cluster);
        return cluster_all_groups;
    }

    cluster = std::move(new_cluster);
    return cluster;
}

DatabaseReplicated::Shards DatabaseReplicated::fetchClusterTopology(bool all_groups) const
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::fetchClusterTopology");
    Strings unfiltered_hosts;
    Strings hosts;
    Strings host_ids;
    Strings host_groups;

    auto zookeeper = getZooKeeper();
    constexpr int max_retries = 10;
    int iteration = 0;
    bool success = false;
    ++iteration;
    while (iteration <= max_retries)
    {
        host_ids.resize(0);
        host_groups.resize(0);
        Coordination::Stat stat;
        unfiltered_hosts = zookeeper->getChildren(zookeeper_path + "/replicas", &stat);
        if (unfiltered_hosts.empty())
            throw Exception(ErrorCodes::NO_ACTIVE_REPLICAS, "No replicas of database {} found. "
                            "It's possible if the first replica is not fully created yet "
                            "or if the last replica was just dropped or due to logical error", zookeeper_path);

        ::sort(unfiltered_hosts.begin(), unfiltered_hosts.end());

        /// Read the replica group of every replica in a single batch; it's used to filter hosts
        /// and/or to carry the group of every address of the cluster (e.g. `system.clusters` shows it).
        /// Hosts are sorted beforehand so that `hosts`, `host_groups` and `host_ids` keep index alignment.
        std::vector<String> group_paths;
        group_paths.reserve(unfiltered_hosts.size());
        for (const auto & host : unfiltered_hosts)
            group_paths.emplace_back(zookeeper_path + "/replicas/" + host + "/replica_group");

        auto replica_groups = zookeeper->tryGet(group_paths);

        if (all_groups)
        {
            /// The cluster consists of the replicas of all the groups.
            hosts = unfiltered_hosts;
            host_groups.resize(hosts.size());
            for (size_t i = 0; i < hosts.size(); ++i)
            {
                if (replica_groups[i].error == Coordination::Error::ZOK)
                    host_groups[i] = std::move(replica_groups[i].data);
            }
        }
        else
        {
            /// The cluster consists of the replicas of the local replica group only.
            hosts.clear();
            for (size_t i = 0; i < unfiltered_hosts.size(); ++i)
            {
                if (replica_groups[i].data == replica_group_name)
                    hosts.push_back(unfiltered_hosts[i]);
            }
            host_groups.assign(hosts.size(), replica_group_name);
        }

        Int32 cversion = stat.cversion;

        std::vector<String> host_paths;
        host_paths.reserve(hosts.size());
        host_ids.reserve(hosts.size());

        for (const auto & host : hosts)
            host_paths.emplace_back(zookeeper_path + "/replicas/" + host);

        auto host_result = zookeeper->tryGet(host_paths);

        success = true;
        for (size_t i = 0; i < hosts.size(); ++i)
        {
            auto & res = host_result[i];
            if (res.error != Coordination::Error::ZOK)
                success = false;
            host_ids.emplace_back(std::move(res.data));
        }

        zookeeper->get(zookeeper_path + "/replicas", &stat);
        if (cversion != stat.cversion)
            success = false;
        if (success)
            break;
        ++iteration;
    }
    if (!success)
        throw Exception(ErrorCodes::ALL_CONNECTION_TRIES_FAILED, "Cannot get consistent cluster snapshot, "
                                                                 "because replicas are created or removed concurrently");

    LOG_TRACE(log, "Got a list of hosts after {} iterations. All hosts: [{}], filtered: [{}], ids: [{}]", iteration,
              fmt::join(unfiltered_hosts, ", "), fmt::join(hosts, ", "), fmt::join(host_ids, ", "));

    chassert(!hosts.empty());
    chassert(hosts.size() == host_ids.size());
    chassert(hosts.size() == host_groups.size());
    String current_shard;
    Shards shards;
    for (size_t i = 0; i < hosts.size(); ++i)
    {
        const auto & id = host_ids[i];
        if (id == DROPPED_MARK)
            continue;
        auto [shard, replica] = parseFullReplicaName(hosts[i]);
        auto pos = id.rfind(':');
        String host_port = id.substr(0, pos);
        if (shard != current_shard)
        {
            current_shard = shard;
            shards.emplace_back();
        }
        String hostname = unescapeForFileName(host_port);
        shards.back().push_back(DatabaseReplicaInfo{std::move(hostname), std::move(shard), std::move(replica), {}, std::move(host_groups[i])});
    }

    if (shards.empty())
        throw Exception(ErrorCodes::ALL_CONNECTION_TRIES_FAILED, "No active replicas");

    return shards;
}

Strings DatabaseReplicated::getReplicasInfoPaths(const Cluster & cluster_) const
{
    Strings paths;
    paths.emplace_back(zkutil::joinZooKeeperPath(zookeeper_path, "max_log_ptr"));

    const auto & addresses_with_failover = cluster_.getShardsAddresses();
    const auto & shards_info = cluster_.getShardsInfo();
    for (size_t shard_index = 0; shard_index < shards_info.size(); ++shard_index)
    {
        for (const auto & replica : addresses_with_failover[shard_index])
        {
            String full_name = getFullReplicaName(replica.database_shard_name, replica.database_replica_name);
            paths.emplace_back(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", full_name, "active"));
            paths.emplace_back(zkutil::joinZooKeeperPath(zookeeper_path, "replicas", full_name, "log_ptr"));
        }
    }
    return paths;
}

template <typename MultiGetResponses>
ReplicasInfo DatabaseReplicated::parseReplicasInfo(const Cluster & cluster_, MultiGetResponses & responses) const
{
    const auto & max_log_ptr_zk = responses[0];
    if (max_log_ptr_zk.error != Coordination::Error::ZOK)
        throw Coordination::Exception(max_log_ptr_zk.error);

    UInt32 max_log_ptr = parse<UInt32>(max_log_ptr_zk.data);

    UInt64 local_recovery_time = 0;
    bool unsynced_after_recovery = false;
    {
        /// `ddl_worker` is reset under `ddl_worker_mutex` in shutdown(), so every
        /// access to it must hold the lock. Read both members here.
        std::lock_guard lock(ddl_worker_mutex);
        if (ddl_worker)
        {
            local_recovery_time = ddl_worker->getCurrentInitializationDurationMs();
            unsynced_after_recovery = ddl_worker->isUnsyncedAfterRecovery();
        }
    }

    std::vector<ReplicaInfo> replicas_info;
    replicas_info.resize((responses.size() - 1) / 2);

    const auto & addresses_with_failover = cluster_.getShardsAddresses();
    const auto & shards_info = cluster_.getShardsInfo();
    size_t global_replica_index = 0;
    for (size_t shard_index = 0; shard_index < shards_info.size(); ++shard_index)
    {
        for (const auto & replica : addresses_with_failover[shard_index])
        {
            const auto & replica_active = responses[2 * global_replica_index + 1];
            const auto & replica_log_ptr = responses[2 * global_replica_index + 2];

            replicas_info[global_replica_index] = ReplicaInfo{
                .is_active = replica_active.error == Coordination::Error::ZOK,
                .unsynced_after_recovery = unsynced_after_recovery,
                .replication_lag = replica_log_ptr.error != Coordination::Error::ZNONODE ? std::optional(max_log_ptr - parse<UInt32>(replica_log_ptr.data)) : std::nullopt,
                .recovery_time = replica.is_local ? local_recovery_time : 0,
            };

            ++global_replica_index;
        }
    }

    return ReplicasInfo{.replicas = std::move(replicas_info), .replicas_belong_to_shared_catalog = false};
}

/// Logs the exception being handled; `code` is its `getCurrentExceptionCode`. Same rationale as in `tryGetCluster`: the caller (e.g. `system.clusters`)
/// treats an empty `ReplicasInfo` as "skip the replica state columns for this database", and the Keeper state of a
/// `Replicated` database can be in flux during normal lifecycle operations. Log expected coordination/connection
/// failures at `information` so they do not leak into the client stderr at the default `send_logs_level = warning`,
/// but keep anything unexpected at the default `error` level.
static void logReplicasInfoFailure(const LoggerPtr & log, int code)
{
    if (code == ErrorCodes::KEEPER_EXCEPTION || code == ErrorCodes::ALL_CONNECTION_TRIES_FAILED)
        tryLogCurrentException(log, "Failed to get replicas info (possibly due to concurrent database lifecycle operations)", LogsLevel::information);
    else
        tryLogCurrentException(log);
}

ReplicasInfo DatabaseReplicated::tryGetReplicasInfo(const ClusterPtr & cluster_) const
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::tryGetReplicasInfo");
    try
    {
        auto responses = getZooKeeper()->tryGet(getReplicasInfoPaths(*cluster_));
        return parseReplicasInfo(*cluster_, responses);
    }
    catch (...)
    {
        logReplicasInfoFailure(log, getCurrentExceptionCode());
        return {};
    }
}

std::vector<ReplicasInfo> DatabaseReplicated::tryGetReplicasInfoBatch(std::span<const ReplicasInfoTarget> targets)
{
    /// The component name is the one of the method that did the whole read before, for the continuity of its metrics.
    auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::tryGetReplicasInfo");

    /// The Keeper session is shared with everything else on the server (e.g. `ReplicatedMergeTree` tables), so the
    /// requests of one query are bounded. With the MultiRead feature it is one request per target, a quarter of the
    /// client request queue; without it, a target sends `1 + 2 * replicas` requests and the queue applies backpressure.
    static constexpr size_t max_targets_in_flight = 256;

    struct InFlight
    {
        size_t index;
        zkutil::ZooKeeper::MultiTryGetResponse responses;
    };

    std::vector<ReplicasInfo> result(targets.size());
    std::deque<InFlight> in_flight;

    auto wait_oldest = [&]
    {
        auto oldest = std::move(in_flight.front());
        in_flight.pop_front();
        const auto & target = targets[oldest.index];
        try
        {
            result[oldest.index] = target.database->parseReplicasInfo(*target.cluster, oldest.responses);
        }
        catch (...)
        {
            logReplicasInfoFailure(target.database->log, getCurrentExceptionCode());
        }
    };

    for (size_t i = 0; i < targets.size(); ++i)
    {
        if (in_flight.size() >= max_targets_in_flight)
            wait_oldest();

        const auto & target = targets[i];
        try
        {
            in_flight.push_back({i, target.database->getZooKeeper()->asyncTryGet(target.database->getReplicasInfoPaths(*target.cluster))});
        }
        catch (...)
        {
            logReplicasInfoFailure(target.database->log, getCurrentExceptionCode());
        }
    }

    while (!in_flight.empty())
        wait_oldest();

    return result;
}

/// Makes a secret that no other server knows.
static SecretString generateRandomClusterSecret()
{
    static constexpr size_t num_random_bytes = 32;

    /// Gets bytes from operating system generator.
    Poco::RandomInputStream random;
    std::array<char, num_random_bytes * 2> hex{};
    for (size_t i = 0; i < num_random_bytes; ++i)
        writeHexByteLowercase(static_cast<UInt8>(random.get()), &hex[i * 2]);
    return SecretString(std::string_view(hex.data(), hex.size()));
}

void DatabaseReplicated::fillClusterAuthInfo(const String & collection_name, const ContextPtr & local_context, bool loading_from_existing_metadata)
{
    /// The administrator chooses the default of the server configuration, so it is read with the global context, not with the grants of the user.
    const bool is_server_default = collection_name == local_context->getDatabaseReplicatedSettings()[DatabaseReplicatedSetting::collection_name].value;
    auto collection = NamedCollectionFactory::instance().get(collection_name, is_server_default ? local_context->getGlobalContext() : local_context);

    /// A peer that knows `cluster_secret` can run a query as any user without a password.
    /// So only the server config can set it. A user must not set it with `CREATE NAMED COLLECTION`.
    /// Read the secret once, so the check and the stored value agree.
    auto cluster_secret = collection->getOrDefault<SecretString>("cluster_secret");
    if (!cluster_secret.empty() && collection->getSourceId() != NamedCollection::SourceId::CONFIG)
    {
        if (!loading_from_existing_metadata)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Named collection `{}` sets `cluster_secret`, but it is not defined in the server config. "
                "A `Replicated` database accepts `cluster_secret` only from a named collection defined in the server config",
                collection_name);

        /// Stored metadata must still load.
        /// A random secret keeps interserver mode, so a remote query never runs as `cluster_username`.
        /// Other replicas do not know this secret, so they reject queries of this cluster.
        LOG_WARNING(log,
            "Named collection `{}` sets `cluster_secret`, but it is not defined in the server config. "
            "The database ignores this `cluster_secret`, and queries to other replicas of the cluster `{}` will fail with an authentication error. "
            "To fix it, drop this named collection, define it with the same name in the server config, and restart the server",
            collection_name, getDatabaseName());
        cluster_secret = generateRandomClusterSecret();
    }

    cluster_auth_info.cluster_username = collection->getOrDefault<String>("cluster_username", "");
    cluster_auth_info.cluster_password = collection->getOrDefault<SecretString>("cluster_password");
    cluster_auth_info.cluster_secret = std::move(cluster_secret);
    cluster_auth_info.cluster_secure_connection = collection->getOrDefault<bool>("cluster_secure_connection", false);
}

void DatabaseReplicated::tryConnectToZooKeeperAndInitDatabase(LoadingStrictnessLevel mode)
{
    try
    {
        if (!getContext()->hasZooKeeper())
        {
            throw Exception(ErrorCodes::NO_ZOOKEEPER, "Can't create replicated database without ZooKeeper");
        }

        /// The query that creates the database is gone after the first initialization.
        const auto check_access_to_path = std::exchange(check_access_to_keeper_path, {});

        auto current_zookeeper = getZooKeeper();
        bool is_first_replica = false;
        if (!expectsExistingState(mode) && !current_zookeeper->exists(zookeeper_path))
        {
            /// Create new database, multiple nodes can execute it concurrently
            is_first_replica = createDatabaseNodesInZooKeeper(current_zookeeper, check_access_to_path);
        }

        /// The path was checked before the database was looked for there, and another query could create the database
        /// in between. So a definition that turns out to be one more replica is checked now, when the database
        /// is known to exist and nothing of this replica is written yet.
        KeeperPathObject database_in_keeper;
        if (!is_first_replica && check_access_to_path)
        {
            database_in_keeper = check_access_to_path().object;
            FailPointInjection::pauseFailPoint(FailPoints::keeper_path_pause_before_using_object);
        }

        try
        {
            initDatabaseReplica(current_zookeeper, mode, database_in_keeper);
        }
        catch (...)
        {
            /// The database could be dropped after the check, and another one could be created at its path.
            /// It is not the database that the query was checked for, and what is thrown can tell what it has:
            /// its replicas and their addresses. So it is not thrown then.
            throwIfObjectAtKeeperPathIsReplaced(current_zookeeper, database_in_keeper);
            throw;
        }
    }
    catch (...)
    {
        if (!isLoadingFromExistingMetadata(mode))
            throw;

        /// It's server startup, ignore error.
        /// Worker thread will try to setup ZooKeeper connection
        tryLogCurrentException(log);
    }
}

void DatabaseReplicated::initDatabaseReplica(
    const ZooKeeperPtr & current_zookeeper, LoadingStrictnessLevel mode, const KeeperPathObject & database_in_keeper)
{
    bool is_create_query = mode == LoadingStrictnessLevel::CREATE || mode == LoadingStrictnessLevel::RESTORE;

    /// What a query that adds a replica writes to the nodes of a replica that exists, it writes only to the database
    /// that the query was checked for: the request makes sure of it by itself, see `addKeeperPathObjectChecks`.
    auto write = [&](const Coordination::RequestPtr & request)
    {
        Coordination::Requests requests;
        const size_t num_checks_of_database = addKeeperPathObjectChecks(requests, current_zookeeper, database_in_keeper);
        requests.push_back(request);

        Coordination::Responses responses;
        const auto code = current_zookeeper->tryMulti(requests, responses);
        if (isKeeperPathObjectCheckFailed(code, responses, num_checks_of_database))
            throwObjectAtKeeperPathIsReplaced(database_in_keeper);
        zkutil::KeeperMultiException::check(code, requests, responses);
    };

    String replica_host_id;
    bool replica_exists_in_zk = current_zookeeper->tryGet(replica_path, replica_host_id);

    LOG_TEST(log, "Replica {} exists in Keeper {}", replica_path, replica_exists_in_zk);

    if (replica_exists_in_zk)
    {
        if (replica_host_id == DROPPED_MARK && !is_create_query)
        {
                LOG_WARNING(log, "Database {} exists locally, but marked dropped in ZooKeeper ({}). "
                                 "Will not try to start it up", getDatabaseName(), replica_path);
            is_probably_dropped = true;
            return;
        }

        String host_id = getHostID(getContext(), db_uuid, cluster_auth_info.cluster_secure_connection);
        String host_id_default = getHostID(getContext(), db_uuid, false);

        if (replica_host_id != host_id && replica_host_id != host_id_default)
        {
            UUID uuid_in_keeper = UUIDHelpers::Nil;
            try
            {
                uuid_in_keeper = std::get<2>(parseHostID(replica_host_id));
            }
            catch (const Exception & e)
            {
                LOG_WARNING(log, "Failed to parse host_id {} in zookeeper, error {}", replica_host_id, e.what());
            }

            if (uuid_in_keeper != db_uuid)
                throw Exception(
                    ErrorCodes::REPLICA_ALREADY_EXISTS,
                    "Replica {} of shard {} of replicated database at {} already exists. Replica host ID: '{}', current host ID: '{}'",
                    replica_name,
                    shard_name,
                    zookeeper_path,
                    replica_host_id,
                    host_id);

            // After restarting, InterserverIOAddress might change (e.g: config updated, `getFQDNOrHostName` returns a different one)
            // If the UUID in the keeper is the same as the current server UUID, we will update the host_id in keeper
            LOG_INFO(
                log,
                "Replicated database replica: {}, shard {}, zk_path: {} already exists with the same UUID, replica host ID: '{}', "
                "current host ID: '{}', will set the host_id to the current host ID",
                replica_name,
                shard_name,
                zookeeper_path,
                replica_host_id,
                host_id);
            write(zkutil::makeSetRequest(replica_path, host_id, -1));
            createEmptyLogEntry(current_zookeeper);
        }

        /// Before 24.6 we always created host_id with insecure port, even if cluster_auth_info.cluster_secure_connection was true.
        /// So not to break compatibility, we need to update host_id to secure one if cluster_auth_info.cluster_secure_connection is true.
        if (host_id != host_id_default && replica_host_id == host_id_default)
        {
            write(zkutil::makeSetRequest(replica_path, host_id, -1));
            createEmptyLogEntry(current_zookeeper);
        }

        /// Check that replica_group_name in ZooKeeper matches the local one and change it if necessary.
        String zk_replica_group_name;
        if (!current_zookeeper->tryGet(replica_path + "/replica_group", zk_replica_group_name))
        {
            /// Replica groups were introduced in 23.10, so the node might not exist
            write(zkutil::makeCreateRequest(replica_path + "/replica_group", replica_group_name, zkutil::CreateMode::Persistent));
            if (!replica_group_name.empty())
                createEmptyLogEntry(current_zookeeper);
        }
        else if (zk_replica_group_name != replica_group_name)
        {
            write(zkutil::makeSetRequest(replica_path + "/replica_group", replica_group_name, -1));
            createEmptyLogEntry(current_zookeeper);
        }

        /// Needed to mark all the queries
        /// in the range (max log ptr at replica ZooKeeper nodes creation, max log ptr after replica recovery] as successful.
        String max_log_ptr_at_creation_str;
        if (current_zookeeper->tryGet(replica_path + "/max_log_ptr_at_creation", max_log_ptr_at_creation_str))
            max_log_ptr_at_creation = parse<UInt32>(max_log_ptr_at_creation_str);
    }

    if (is_create_query)
    {
        /// Create replica nodes in ZooKeeper. If newly initialized nodes already exist, reuse them.
        createReplicaNodesInZooKeeper(current_zookeeper, database_in_keeper);
    }
    else if (!replica_exists_in_zk)
    {
        /// It's not CREATE query, but replica does not exist. Probably it was dropped.
        /// Do not create anything, continue as readonly.
            LOG_WARNING(log, "Database {} exists locally, but its replica does not exist in ZooKeeper ({}). "
                             "Assuming it was dropped, will not try to start it up", getDatabaseName(), replica_path);
        is_probably_dropped = true;
        return;
    }

    /// If not exist, create a node with the database name for introspection.
    /// Technically, the database may have different names on different replicas, but this is not a usual case and we only save the first one
    {
        std::lock_guard lock(name_in_keeper_mutex);
        writeNameToKeeper(current_zookeeper);
    }

    is_readonly = false;
}

Coordination::Requests DatabaseReplicated::buildDatabaseNodesInZooKeeper()
{
    Coordination::Requests ops;
    ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path, REPLICATED_DATABASE_MARK, zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/log", "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/replicas", "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/counter", "", zkutil::CreateMode::Persistent));
    /// We create and remove counter/cnt- node to increment sequential number of counter/ node and make log entry numbers start from 1.
    /// New replicas are created with log pointer equal to 0 and log pointer is a number of the last executed entry.
    /// It means that we cannot have log entry with number 0.
    ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/counter/cnt-", "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeRemoveRequest(zookeeper_path + "/counter/cnt-", -1));
    ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/metadata", "", zkutil::CreateMode::Persistent));
    ops.emplace_back(zkutil::makeCreateRequest(zookeeper_path + "/max_log_ptr", "1", zkutil::CreateMode::Persistent));
    auto logs_to_keep = db_settings[DatabaseReplicatedSetting::logs_to_keep];
    ops.emplace_back(
        zkutil::makeCreateRequest(zookeeper_path + "/logs_to_keep", std::to_string(logs_to_keep), zkutil::CreateMode::Persistent));

    /// The name of the database is written by the request that creates the path. A path of a database without the name
    /// is the path of a database of a version that does not write it, and what such a path belongs to is not known
    /// (see `KeeperPathOwner.h`). Another replica that is created at the same moment must not see the path this way:
    /// it finds the path right after this request, and it is one more replica of a database with this name.
    ops.emplace_back(zkutil::makeCreateRequest(
        zkutil::joinZooKeeperPath(zookeeper_path, FIRST_REPLICA_DATABASE_NAME), getDatabaseName(), zkutil::CreateMode::Persistent));

    return ops;
}

Coordination::Requests DatabaseReplicated::buildReplicaNodesInZooKeeper(const String & max_log_ptr_at_creation_) const
{
    /// Write host name to replica_path, it will protect from multiple replicas with the same name
    const auto host_id = getHostID(getContext(), db_uuid, cluster_auth_info.cluster_secure_connection);

    return {
        zkutil::makeCreateRequest(replica_path, host_id, zkutil::CreateMode::Persistent),
        zkutil::makeCreateRequest(replica_path + "/log_ptr", "0", zkutil::CreateMode::Persistent),
        zkutil::makeCreateRequest(replica_path + "/digest", "0", zkutil::CreateMode::Persistent),
        zkutil::makeCreateRequest(replica_path + "/replica_group", replica_group_name, zkutil::CreateMode::Persistent),

        /// Previously, this method was not idempotent and max_log_ptr_at_creation could be stored in memory.
        /// we need to store max_log_ptr_at_creation in ZooKeeper to make this method idempotent during replica creation.
        zkutil::makeCreateRequest(replica_path + "/max_log_ptr_at_creation", max_log_ptr_at_creation_, zkutil::CreateMode::Persistent),
    };
}

bool DatabaseReplicated::createDatabaseNodesInZooKeeper(
    const zkutil::ZooKeeperPtr & current_zookeeper, const std::function<KeeperPathConditions()> & check_access_to_path)
{
    for (size_t i = 0; i < 1000; ++i)
    {
        /// The path is checked once more, now for the request that creates it: an object could be created above the path
        /// after the query has checked it. A path that is checked gets the nodes above it from the same request,
        /// so that nothing is written inside the path of such an object. See `KeeperPathOwner.h`.
        KeeperPathConditions keeper_path_conditions;
        if (check_access_to_path)
            keeper_path_conditions = check_access_to_path();

        Coordination::Requests ops;
        if (keeper_path_conditions.is_checked)
            addKeeperPathConditions(ops, current_zookeeper, keeper_path_conditions);
        else
            current_zookeeper->createAncestors(zookeeper_path);

        for (auto & op : buildDatabaseNodesInZooKeeper())
            ops.emplace_back(std::move(op));

        /// A path that is checked gets the first replica from the same request. A database that has no replica yet
        /// is not held by anything: a replica that another query adds and drops takes the database out of Keeper
        /// along with it, and one more query can create another database at the path. So a replica that is added
        /// by a request of its own could become a replica of a database that the query has not created. The nodes
        /// are the ones that `createReplicaNodesInZooKeeper` finds as the nodes of a replica that is just created.
        if (keeper_path_conditions.is_checked)
        {
            /// The number of the last entry of the log of a database that is just created, see `buildDatabaseNodesInZooKeeper`.
            for (auto & op : buildReplicaNodesInZooKeeper("1"))
                ops.emplace_back(std::move(op));
        }

        FailPointInjection::pauseFailPoint(FailPoints::keeper_path_pause_before_creating_object);

        Coordination::Responses responses;
        auto res = current_zookeeper->tryMulti(ops, responses);
        if (res == Coordination::Error::ZOK)
            return true;    /// Created new database (it's the first replica)

        if (res == Coordination::Error::ZNODEEXISTS)
        {
            /// Database exists, we will add new replica
            if (!keeper_path_conditions.is_checked || current_zookeeper->exists(zookeeper_path))
                return false;

            /// A node above the path, or an object there, has been created at the same moment.
            /// The next attempt checks the path again, which tells if something is wrong with it.
            LOG_INFO(log, "The nodes above the path {} were changed by another query at the same moment, will retry", zookeeper_path);
            continue;
        }

        /// Other codes are unexpected, will throw
        zkutil::KeeperMultiException::check(res, ops, responses);
        UNREACHABLE();
    }

    throw Exception(ErrorCodes::UNFINISHED,
        "Cannot create the database in Keeper: the nodes above its path {} were changing all the time", zookeeper_path);
}

bool DatabaseReplicated::isRootNodeValue(const String & value)
{
    return value.starts_with(REPLICATED_DATABASE_MARK);
}

String DatabaseReplicated::getDatabaseNameNodePath(const String & zookeeper_path)
{
    return zkutil::joinZooKeeperPath(zookeeper_path, FIRST_REPLICA_DATABASE_NAME);
}

bool DatabaseReplicated::looksLikeReplicatedDatabasePath(
    const ZooKeeperPtr & current_zookeeper, const String & path, const KeeperPathObject & database_in_keeper)
{
    Coordination::Stat stat;
    String maybe_database_mark;
    if (!current_zookeeper->tryGet(path, maybe_database_mark, &stat))
        return false;
    if (maybe_database_mark.starts_with(REPLICATED_DATABASE_MARK))
        return true;
    if (!maybe_database_mark.empty())
        return false;

    /// Old versions did not have REPLICATED_DATABASE_MARK. Check specific nodes exist and add mark.
    /// A query that adds a replica writes the mark only to the database that it was checked for,
    /// see `addKeeperPathObjectChecks`.
    Coordination::Requests ops;
    addKeeperPathObjectChecks(ops, current_zookeeper, database_in_keeper);
    ops.emplace_back(zkutil::makeCheckRequest(path + "/log", -1));
    ops.emplace_back(zkutil::makeCheckRequest(path + "/replicas", -1));
    ops.emplace_back(zkutil::makeCheckRequest(path + "/counter", -1));
    ops.emplace_back(zkutil::makeCheckRequest(path + "/metadata", -1));
    ops.emplace_back(zkutil::makeCheckRequest(path + "/max_log_ptr", -1));
    ops.emplace_back(zkutil::makeCheckRequest(path + "/logs_to_keep", -1));
    ops.emplace_back(zkutil::makeSetRequest(path, REPLICATED_DATABASE_MARK, stat.version));
    Coordination::Responses responses;
    auto res = current_zookeeper->tryMulti(ops, responses);
    if (res == Coordination::Error::ZOK)
        return true;

    /// Recheck database mark (just in case of concurrent update).
    if (!current_zookeeper->tryGet(path, maybe_database_mark, &stat))
        return false;

    return maybe_database_mark.starts_with(REPLICATED_DATABASE_MARK);
}

void DatabaseReplicated::createEmptyLogEntry(const ZooKeeperPtr & current_zookeeper)
{
    /// On replica creation add empty entry to log. Can be used to trigger some actions on other replicas (e.g. update cluster info).
    DDLLogEntry entry{};
    DatabaseReplicatedDDLWorker::enqueueQueryImpl(current_zookeeper, entry, this, true);
}

bool DatabaseReplicated::waitForReplicaToProcessAllEntries(UInt64 timeout_ms, SyncReplicaMode mode)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::waitForReplicaToProcessAllEntries");
    chassert(mode == SyncReplicaMode::DEFAULT || mode == SyncReplicaMode::STRICT);
    /// The worker can be stopped and replaced concurrently (`SYSTEM RESTORE DATABASE REPLICA`, `DROP DATABASE`):
    /// the reference keeps it alive, and a stopped worker returns from the wait.
    auto worker = tryGetDDLWorker();
    if (!worker)
        return false;

    if (mode == SyncReplicaMode::DEFAULT)
        return worker->waitForReplicaToProcessAllEntries(timeout_ms);

    /// In STRICT mode the sync is satisfied as soon as our replication lag is within the
    /// max_replication_lag_to_enqueue threshold - we do not require every entry to be fully
    /// processed. Check that condition before blocking, and otherwise wait in short bounded
    /// steps and re-check, so a sync that is (or becomes) within-threshold returns promptly
    /// instead of blocking for the whole timeout. Blocking for the full budget would make a
    /// successful sync arrive at the same boundary as the client's own read timeout.
    static constexpr UInt64 wait_step_ms = 100;
    Stopwatch elapsed;
    while (true)
    {
        UInt32 our_log_ptr = worker->getLogPointer();
        UInt32 max_log_ptr = parse<UInt32>(getZooKeeper()->get(zkutil::joinZooKeeperPath(zookeeper_path, "max_log_ptr")));
        bool became_synced = our_log_ptr + db_settings[DatabaseReplicatedSetting::max_replication_lag_to_enqueue] >= max_log_ptr;
        if (became_synced)
            return true;

        UInt64 elapsed_ms = elapsed.elapsedMilliseconds();
        if (elapsed_ms >= timeout_ms)
            return false;

        /// Block until the worker fully processes the queue or wait_step_ms elapses. Full
        /// processing (our_log_ptr == max_log_ptr) is strictly stronger than the STRICT
        /// threshold, so return immediately in that case; otherwise loop and re-check the
        /// threshold above, re-reading max_log_ptr, which might have advanced while we waited.
        if (worker->waitForReplicaToProcessAllEntries(std::min(wait_step_ms, timeout_ms - elapsed_ms)))
            return true;

        /// The worker was stopped (e.g. by `SYSTEM RESTORE DATABASE REPLICA` or `DROP DATABASE`), it will not make progress.
        if (worker->isStopped())
            return false;
    }
}

void DatabaseReplicated::createReplicaNodesInZooKeeper(
    const zkutil::ZooKeeperPtr & current_zookeeper, const KeeperPathObject & database_in_keeper)
{
    if (!looksLikeReplicatedDatabasePath(current_zookeeper, zookeeper_path, database_in_keeper))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot add new database replica: provided path {} "
                        "already contains some data and it does not look like Replicated database path.", zookeeper_path);

    const auto host_id = getHostID(getContext(), db_uuid, cluster_auth_info.cluster_secure_connection);

    const std::vector<String> check_paths = {
        replica_path,
        replica_path + "/replica_group",
        replica_path + "/digest",
    };
    bool nodes_exist = true;
    auto check_responses = current_zookeeper->tryGet(check_paths);
    for (size_t i = 0; i < check_responses.size(); ++i)
    {
        const auto response = check_responses[i];

        if (response.error == Coordination::Error::ZNONODE)
        {
            nodes_exist = false;
            break;
        }
        if (response.error != Coordination::Error::ZOK)
        {
            throw zkutil::KeeperException::fromPath(response.error, check_paths[i]);
        }
    }

    if (nodes_exist)
    {
        const std::vector<String> expected_data = {
            host_id,
            replica_group_name,
            "0",
        };
        for (size_t i = 0; i != expected_data.size(); ++i)
        {
            if (check_responses[i].data != expected_data[i])
            {
                throw Exception(
                    ErrorCodes::REPLICA_ALREADY_EXISTS,
                    "Replica node {} in ZooKeeper already exists and contains unexpected value: {}",
                    quoteString(check_paths[i]), quoteString(check_responses[i].data));
            }
        }

        /// The replica was created by a request that has failed for this server, or by the request that has created
        /// the database, and the database is not dropped from Keeper as long as it has a replica. So if the database
        /// is the one that the query was checked for, the replica is a replica of it.
        throwIfObjectAtKeeperPathIsReplaced(current_zookeeper, database_in_keeper);

        LOG_DEBUG(log, "Newly initialized replica nodes found in ZooKeeper, reusing them");
        createEmptyLogEntry(current_zookeeper);
        return;
    }

    for (int attempts = 10; attempts > 0; --attempts)
    {
        Coordination::Stat stat;
        const String max_log_ptr_str = current_zookeeper->get(zookeeper_path + "/max_log_ptr", &stat);

        /// The replica is created only in the database that the query was checked for. See `KeeperPathOwner.h`.
        Coordination::Requests ops;
        const size_t num_checks_of_database = addKeeperPathObjectChecks(ops, current_zookeeper, database_in_keeper);
        for (auto & op : buildReplicaNodesInZooKeeper(max_log_ptr_str))
            ops.emplace_back(std::move(op));
        ops.emplace_back(zkutil::makeCheckRequest(zookeeper_path + "/max_log_ptr", stat.version));

        Coordination::Responses ops_responses;
        const auto code = current_zookeeper->tryMulti(ops, ops_responses);

        /// The database has been dropped since the query was checked, and another one could be created at its path.
        /// Nothing is written to it.
        if (isKeeperPathObjectCheckFailed(code, ops_responses, num_checks_of_database))
            throwObjectAtKeeperPathIsReplaced(database_in_keeper);

        if (code == Coordination::Error::ZOK)
        {
            max_log_ptr_at_creation = parse<UInt32>(max_log_ptr_str);
            createEmptyLogEntry(current_zookeeper);
            return;
        }

        if (attempts == 1)
        {
            zkutil::KeeperMultiException::check(code, ops, ops_responses);
        }
    }
}

ASTPtr DatabaseReplicated::getCreateDatabaseQueryImpl() const
{
    ASTPtr ast = DatabaseOnDisk::getCreateDatabaseQueryImpl();

    /// The metadata file may still hold a `logs_to_keep` above `MAX_LOGS_TO_KEEP`, if written by an older server.
    auto * create = ast->as<ASTCreateQuery>();
    if (create && create->storage && create->storage->settings)
        DatabaseReplicatedSettings::checkOrClampLogsToKeep(*create->storage->settings, true /* clamp_on_overflow */);

    return ast;
}

void DatabaseReplicated::beforeLoadingMetadata(ContextMutablePtr context_, LoadingStrictnessLevel mode)
{
    DatabaseAtomic::beforeLoadingMetadata(context_, mode);
    auto compoment_guard = Coordination::setCurrentComponent("DatabaseReplicated::beforeLoadingMetadata");
    tryConnectToZooKeeperAndInitDatabase(mode);
}

UInt64 DatabaseReplicated::getMetadataHash(const String & table_name) const
{
    return DB::getMetadataHash(table_name, readMetadataFile(table_name));
}

LoadTaskPtr DatabaseReplicated::startupDatabaseAsync(AsyncLoader & async_loader, LoadJobSet startup_after, LoadingStrictnessLevel mode)
{
    auto base = DatabaseAtomic::startupDatabaseAsync(async_loader, std::move(startup_after), mode);
    auto job = makeLoadJob(
        base->goals(),
        TablesLoaderBackgroundStartupPoolId,
        fmt::format("startup Replicated database {}", getDatabaseName()),
        [this] (AsyncLoader &, const LoadJobPtr &)
        {
            auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::startupDatabaseAsync");
            UInt64 digest = 0;
            {
                std::lock_guard lock{mutex};
                for (const auto & table : tables)
                    digest = common::addIgnoreOverflow(digest, getMetadataHash(table.first));
                LOG_DEBUG(log, "Calculated metadata digest of {} tables: {}", tables.size(), digest);
            }

            {
                std::lock_guard lock{metadata_mutex};
                chassert(!tables_metadata_digest);
                tables_metadata_digest = digest;
            }

            if (is_probably_dropped)
            {
                LOG_TRACE(log, "Cannot startup database {} because it is probably dropped.", getDatabaseName());
                return;
            }

            FailPointInjection::pauseFailPoint(FailPoints::database_replicated_startup_pause);

            std::lock_guard lock{ddl_worker_mutex};
            initDDLWorkerUnlocked();
        });
    std::scoped_lock lock(mutex);
    startup_replicated_database_task = makeLoadTask(async_loader, {job});
    return startup_replicated_database_task;
}

void DatabaseReplicated::waitDatabaseStarted() const
{
    LoadTaskPtr task;
    {
        std::scoped_lock lock(mutex);
        task = startup_replicated_database_task;
    }
    if (task)
        waitLoad(currentPoolOr(TablesLoaderForegroundPoolId), task);
}

void DatabaseReplicated::stopLoading()
{
    LoadTaskPtr stop_startup_replicated_database;
    {
        std::scoped_lock lock(mutex);
        stop_startup_replicated_database.swap(startup_replicated_database_task);
    }
    stop_startup_replicated_database.reset();
    DatabaseAtomic::stopLoading();
}

void DatabaseReplicated::initDDLWorkerUnlocked()
{
    chassert(!ddl_worker);
    chassert(!is_probably_dropped.load());
    chassert(!ddl_worker_initialized.load());

    replaceDDLWorkerUnlocked(std::make_shared<DatabaseReplicatedDDLWorker>(this, getContext()));
    ddl_worker->startup();
    ddl_worker_initialized = true;
}

std::shared_ptr<DatabaseReplicatedDDLWorker> DatabaseReplicated::tryGetDDLWorker() const
{
    std::lock_guard lock{ddl_worker_mutex};
    if (!ddl_worker || is_probably_dropped)
        return nullptr;
    return ddl_worker;
}

std::shared_ptr<DatabaseReplicatedDDLWorker> DatabaseReplicated::replaceDDLWorkerUnlocked(std::shared_ptr<DatabaseReplicatedDDLWorker> new_worker)
{
    std::lock_guard lock{ddl_worker_ptr_mutex};
    std::swap(ddl_worker, new_worker);
    return new_worker;
}

bool DatabaseReplicated::isDDLWorkerCurrentlyActive() const
{
    std::shared_ptr<DatabaseReplicatedDDLWorker> worker;
    {
        std::lock_guard lock{ddl_worker_ptr_mutex};
        worker = ddl_worker;
    }
    return worker && worker->isCurrentlyActive();
}

void DatabaseReplicated::restoreDatabaseNodesInKeeper(const ZooKeeperPtr & zookeeper)
{
    auto local_context = getContext();

    zookeeper->createAncestors(zookeeper_path);

    Coordination::Requests ops;
    auto add_ops = [&ops](Coordination::Requests && others)
    { ops.insert(ops.end(), std::make_move_iterator(others.begin()), std::make_move_iterator(others.end())); };

    add_ops(buildDatabaseNodesInZooKeeper());

    /// Hold metadata_mutex so that the digest and keeper path nodes are consistent:
    /// both are computed from the same set of tables under the same lock.
    {
        std::lock_guard lock{metadata_mutex};
        UInt64 digest = 0;

        for (auto existing_tables_it = getTablesIterator(local_context, {}, /*skip_not_loaded=*/false); existing_tables_it->isValid();
             existing_tables_it->next())
        {
            const String table_name = existing_tables_it->name();
            LOG_TEST(log, "Restoring metadata in Keeper of table {}", table_name);

            const String statement = readMetadataFile(table_name);
            const String table_metadata_zk_path = zookeeper_path + "/metadata/" + escapeForFileName(table_name);
            add_ops({zkutil::makeCreateRequest(table_metadata_zk_path, statement, zkutil::CreateMode::Persistent)});

            digest = common::addIgnoreOverflow(digest, DB::getMetadataHash(table_name, statement));
        }

        tables_metadata_digest = digest;
    }
    Coordination::Responses responses;
    auto code = zookeeper->tryMulti(ops, responses);

    if (code == Coordination::Error::ZOK)
        return;

    zkutil::KeeperMultiException::check(code, ops, responses);
    UNREACHABLE();
}

void DatabaseReplicated::reinitializeDDLWorker()
{
    std::lock_guard lock{ddl_worker_mutex};

    if (is_probably_dropped.exchange(false, std::memory_order_relaxed))
    {
        LOG_TRACE(log, "Flag is_probably_dropped is being reset to restore database metadata in keeper.");
    }

    if (ddl_worker)
    {
        LOG_TRACE(log, "Resetting DDL worker.");
        ddl_worker->shutdown();
        {
            ddl_worker_initialized = false;
            replaceDDLWorkerUnlocked(nullptr);
        }
    }

    LOG_TRACE(log, "Initializing DDL worker to restore database metadata in keeper.");
    initDDLWorkerUnlocked();
}

ASTPtr DatabaseReplicated::tryGetCreateOrAttachTableQuery(const String & name, ContextPtr local_context) const
{
    auto res = tryGetCreateTableQuery(name, local_context);
    auto & create = res->as<ASTCreateQuery &>();
    create.attach = false;
    if (create.is_materialized_view_with_inner_table())
        create.attach = true;
    if (create.storage && create.storage->engine && (create.storage->engine->name == "TimeSeries"))
    {
        /// The stored form.
        create.attach = true;
        removeTimeSeriesVersionIfZero(create);
    }
    return res;
}

void DatabaseReplicated::tryCompareLocalAndZooKeeperTablesAndDumpDiffForDebugOnly(const ContextPtr & local_context) const
{
    UInt32 max_log_ptr{};
    auto table_name_to_metadata_in_zk = tryGetConsistentMetadataSnapshot(getZooKeeper(), max_log_ptr);
    auto table_names_local = getAllTableNames(local_context);

    if (table_name_to_metadata_in_zk.size() != table_names_local.size())
    {
        LOG_ERROR(log, "Amount of tables in coordinator {} differs from number of tables locally {}",
            table_name_to_metadata_in_zk.size(), table_names_local.size());
    }

    std::unordered_set<std::string> checked_tables;

    for (const auto & table_name : table_names_local)
    {
        checked_tables.insert(table_name);

        auto local_ast_ptr = tryGetCreateOrAttachTableQuery(table_name, local_context);
        auto zk_metadata_it = table_name_to_metadata_in_zk.find(table_name);

        auto on_disk_ast_ptr = parseQueryFromMetadataOnDisk(table_name);

        ASTPtr zk_ast_ptr;
        if (zk_metadata_it != table_name_to_metadata_in_zk.end())
            zk_ast_ptr = parseQueryFromMetadataInZooKeeper(
                getContext(),
                /*database_name_=*/getDatabaseName(),
                /*zookeeper_path_=*/zookeeper_path,
                /*node_name=*/table_name,
                /*query=*/zk_metadata_it->second);

        auto local_query_with_secrets = local_ast_ptr ? local_ast_ptr->formatWithSecretsOneLine() : "";
        auto zookeeper_query_with_secrets = zk_ast_ptr ? zk_ast_ptr->formatWithSecretsOneLine() : "";
        auto on_disk_query_with_secrets = on_disk_ast_ptr ? on_disk_ast_ptr->formatWithSecretsOneLine() : "";

        if (local_query_with_secrets != zookeeper_query_with_secrets || local_query_with_secrets != on_disk_query_with_secrets)
        {
            /// NOTE: due to transaction will be committed **before**
            /// tryCompareLocalAndZooKeeperTablesAndDumpDiffForDebugOnly()
            /// runs, you will almost never enter this code path, since it will
            /// update on disk metadata. But the checkDigestValid() will still
            /// throw LOGICAL_ERROR since database relies on the on-disk data
            /// (for tracking tables_metadata_digest)
            LOG_ERROR(log, "AST differs for table {}", table_name);
            LOG_ERROR(log, "\t  in memory: {}", local_ast_ptr ? local_ast_ptr->formatForLogging() : "nullptr");
            LOG_ERROR(log, "\tcoordinator: {}", zk_ast_ptr ? zk_ast_ptr->formatForLogging() : "nullptr");
            LOG_ERROR(log, "\t    on disk: {}", on_disk_ast_ptr ? on_disk_ast_ptr->formatForLogging() : "nullptr");
        }
        else
        {
            LOG_DEBUG(log, "AST for table {} is the same", table_name);
            LOG_DEBUG(log, "\t  in memory: {}", local_ast_ptr ? local_ast_ptr->formatForLogging() : "nullptr");
            LOG_DEBUG(log, "\tcoordinator: {}", zk_ast_ptr ? zk_ast_ptr->formatForLogging() : "nullptr");
            LOG_DEBUG(log, "\t    on disk: {}", on_disk_ast_ptr ? on_disk_ast_ptr->formatForLogging() : "nullptr");
        }
    }
    for (const auto & [table_name, table_metadata] : table_name_to_metadata_in_zk)
    {
        if (!checked_tables.contains(table_name))
        {
            auto zk_ast_ptr = parseQueryFromMetadataInZooKeeper(
                getContext(),
                /*database_name_=*/getDatabaseName(),
                /*zookeeper_path_=*/zookeeper_path,
                /*node_name=*/table_name,
                table_metadata);
            auto zookeeper_query = zk_ast_ptr ? zk_ast_ptr->formatForLogging() : "nullptr";
            LOG_ERROR(log, "Table {} exists in ZK, but missing locally: {}", table_name, zookeeper_query);
        }
    }
}

void DatabaseReplicated::checkTableEngine(const ASTCreateQuery & query, ASTStorage & storage, ContextPtr query_context) const
{
    bool replicated_table = storage.engine &&
        (startsWith(storage.engine->name, "Replicated") || startsWith(storage.engine->name, "Shared"));
    if (!replicated_table || !storage.engine->arguments)
        return;

    ASTs & args_ref = storage.engine->arguments->children;
    ASTs args = args_ref;
    if (args.size() < 2)
        return;

    /// It can be a constant expression. Try to evaluate it, ignore exception if we cannot.
    bool has_expression_argument = args_ref[0]->as<ASTFunction>() || args_ref[1]->as<ASTFunction>();
    if (has_expression_argument)
    {
        try
        {
            args[0] = evaluateConstantExpressionAsLiteral(args_ref[0]->clone(), query_context);
            args[1] = evaluateConstantExpressionAsLiteral(args_ref[1]->clone(), query_context);
        }
        catch (const Exception &) // NOLINT(bugprone-empty-catch)
        {
        }
    }

    ASTLiteral * arg1 = args[0]->as<ASTLiteral>();
    ASTLiteral * arg2 = args[1]->as<ASTLiteral>();
    if (!arg1 || !arg2 || arg1->value.getType() != Field::Types::String || arg2->value.getType() != Field::Types::String)
        return;

    String maybe_path = arg1->value.safeGet<String>();
    String maybe_replica = arg2->value.safeGet<String>();

    /// Looks like it's ReplicatedMergeTree with explicit zookeeper_path and replica_name arguments.
    /// Let's ensure that some macros are used.
    /// NOTE: we cannot check here that substituted values will be actually different on shards and replicas.

    Macros::MacroExpansionInfo info;
    info.table_id = {getDatabaseName(), query.getTable(), query.uuid};
    info.shard = getShardName();
    info.replica = getReplicaName();
    query_context->getMacros()->expand(maybe_path, info);
    bool maybe_shard_macros = info.expanded_other;
    info.expanded_other = false;
    query_context->getMacros()->expand(maybe_replica, info);
    bool maybe_replica_macros = info.expanded_other;
    bool enable_functional_tests_helper = getContext()->getConfigRefSlow().has("_functional_tests_helper_database_replicated_replace_args_macros");

    if (maybe_shard_macros && maybe_replica_macros)
        return;

    if (enable_functional_tests_helper && !has_expression_argument)
    {
        if (maybe_path.empty() || maybe_path.back() != '/')
            maybe_path += '/';
        args_ref[0]->as<ASTLiteral>()->value = maybe_path + "auto_{shard}";
        args_ref[1]->as<ASTLiteral>()->value = maybe_replica + "auto_{replica}";
        return;
    }

    /// We will replace it with default arguments if the setting is 2
    if (query_context->getSettingsRef()[Setting::database_replicated_allow_replicated_engine_arguments] != 2)
        throw Exception(ErrorCodes::INCORRECT_QUERY,
                    "Explicit zookeeper_path and replica_name are specified in ReplicatedMergeTree arguments. "
                    "If you really want to specify it explicitly, then you should use some macros "
                    "to distinguish different shards and replicas");
}

void DatabaseReplicated::assertDigestWithProbability(const ContextPtr & local_context) const
{
#if defined(DEBUG_OR_SANITIZER_BUILD)
    /// Reduce number of debug checks, unless a failpoint forces the check.
    bool force_check = false;
    fiu_do_on(FailPoints::database_replicated_force_metadata_digest_check, { force_check = true; });
    if (!force_check && thread_local_rng() % 16)
        return;

    if (!checkDigestValid(local_context))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Digest does not match");
#else
    UNUSED(local_context);
#endif
}

void DatabaseReplicated::assertDigest(const ContextPtr & local_context)
{
#if defined(DEBUG_OR_SANITIZER_BUILD)
    if (local_context->isInternalQuery())
    {
        if (auto txn = local_context->getZooKeeperMetadataTransaction())
        {
            /// Weak because the `Context` owns this transaction. It cannot expire here:
            /// `commit` runs the finalizer while its caller still holds that `Context`.
            txn->addFinalizer([this, weak_context = ContextWeakPtr{local_context}]()
            {
                auto context = weak_context.lock();
                chassert(context);
                std::lock_guard lock{metadata_mutex};
                assertDigestWithProbability(context);
            });
        }
    }
    else
        assertDigestWithProbability(local_context);
#else
    UNUSED(local_context);
#endif
}

void DatabaseReplicated::assertDigestInTransactionOrInline(const ContextPtr & local_context, const ZooKeeperMetadataTransactionPtr & txn)
{
#if defined(DEBUG_OR_SANITIZER_BUILD)
    if (txn)
    {
        /// Weak for the same reason as in `assertDigest` above.
        txn->addFinalizer([this, weak_context = ContextWeakPtr{local_context}]()
        {
            auto context = weak_context.lock();
            chassert(context);
            std::lock_guard lock{metadata_mutex};
            assertDigestWithProbability(context);
        });
    }
    else
        assertDigestWithProbability(local_context);
#else
    UNUSED(local_context);
    UNUSED(txn);
#endif
}

bool DatabaseReplicated::checkDigestValid(const ContextPtr & local_context) const
{
    LOG_TEST(log, "Current in-memory metadata digest: {}", tables_metadata_digest);

    /// Database is probably being dropped
    if (!local_context->getZooKeeperMetadataTransaction() && !isDDLWorkerCurrentlyActive())
        return true;

    /// SYSTEM RESTART REPLICA temporarily removes a table from the in-memory tables map
    /// without updating tables_metadata_digest, so the check would produce a false mismatch.
    if (tables_being_restarted.load() > 0)
        return true;

    UInt64 local_digest = 0;
    {
        std::lock_guard lock{mutex};
        for (const auto & table : tables)
            local_digest = common::addIgnoreOverflow(local_digest, getMetadataHash(table.first));
    }

    if (local_digest != tables_metadata_digest)
    {
        LOG_ERROR(log, "Digest of local metadata ({}) is not equal to in-memory digest ({})", local_digest, tables_metadata_digest);

#ifndef NDEBUG
        tryCompareLocalAndZooKeeperTablesAndDumpDiffForDebugOnly(local_context);
#endif

        return false;
    }

    /// Do not check digest in Keeper after internal subquery, it's probably not committed yet
    if (local_context->isInternalSubquery())
        return true;

    /// Check does not make sense to check digest in Keeper during recovering
    if (is_recovering)
        return true;

    String zk_digest = getZooKeeper()->get(replica_path + "/digest");
    String local_digest_str = toString(local_digest);
    if (zk_digest != local_digest_str)
    {
        LOG_ERROR(log, "Digest of local metadata ({}) is not equal to digest in Keeper ({})", local_digest_str, zk_digest);
#ifndef NDEBUG
        tryCompareLocalAndZooKeeperTablesAndDumpDiffForDebugOnly(local_context);
#endif
        return false;
    }

    return true;
}

void DatabaseReplicated::checkQueryValid(const ASTPtr & query, ContextPtr query_context) const
{
    /// Replicas will set correct name of current database in query context (database name can be different on replicas)
    if (auto * ddl_query = dynamic_cast<ASTQueryWithTableAndOutput *>(query.get()))
    {
        if (ddl_query->getDatabase() != getDatabaseName())
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database was renamed");
        ddl_query->reset(ddl_query->database);

        if (auto * create = query->as<ASTCreateQuery>())
        {
            if (create->storage)
                checkTableEngine(*create, *create->storage, query_context);

            if (create->targets)
            {
                for (const auto & inner_table_engine : create->targets->getInnerEngines())
                    checkTableEngine(*create, *inner_table_engine, query_context);
            }
        }
    }

    if (auto * rename = query->as<ASTRenameQuery>(); rename && !rename->database)
    {
        for (const auto & elem : rename->getElements())
        {
            String from_database = elem.from.database ? elem.from.getDatabase() : query_context->getCurrentDatabase();
            String to_database = elem.to.database ? elem.to.getDatabase() : query_context->getCurrentDatabase();
            if (from_database != getDatabaseName())
                throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database was renamed");
            if (to_database != getDatabaseName())
            {
                DatabaseCatalog::instance().assertDatabaseExists(to_database);
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Moving tables between databases is not supported for Replicated engine");
            }
        }

        rename->resetDatabases();
    }

    if (const auto * query_alter = query->as<ASTAlterQuery>())
    {
        /// The other table of a partition command must be in this database. A table of another database is a different table
        /// on each replica, and an empty database, which the access check resolves with the current database of the query,
        /// would be resolved with the name of this database on the replicas. The name of this database is removed, because it
        /// may be different on the other replicas.
        auto remove_name_of_this_database = [&](String & database)
        {
            const String & resolved = database.empty() ? query_context->getCurrentDatabase() : database;
            if (resolved != getDatabaseName())
            {
                throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                    "A partition command with a table of another database ({}) is not supported for Replicated engine", resolved);
            }
            database.clear();
        };

        for (const auto & command_ast : query_alter->command_list->children)
        {
            auto & command = command_ast->as<ASTAlterCommand &>();
            if (!isSupportedAlterTypeForOnClusterDDLQuery(command.type))
            {
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported type of ALTER query");
            }

            if (command.type == ASTAlterCommand::MOVE_PARTITION && command.move_destination_type == DataDestinationType::TABLE)
            {
                remove_name_of_this_database(command.to_database);
            }

            if (command.type == ASTAlterCommand::REPLACE_PARTITION)
            {
                if (command.from_database.empty()
                    && query_context->tryResolveStorageID(StorageID{command.from_database, command.from_table}, Context::ResolveExternal))
                {
                    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "A temporary table cannot be the source of a partition in a query replicated by a Replicated database");
                }
                remove_name_of_this_database(command.from_database);
            }
        }
    }

    if (auto * query_drop = query->as<ASTDropQuery>())
    {
        if (query_drop->kind == ASTDropQuery::Kind::Detach
            && query_context->getSettingsRef()[Setting::database_replicated_always_detach_permanently])
            query_drop->permanently = true;
        if (query_drop->kind == ASTDropQuery::Kind::Detach && !query_drop->permanently)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "DETACH TABLE is not allowed for Replicated databases. "
                                                         "Use DETACH TABLE PERMANENTLY or SYSTEM RESTART REPLICA or set "
                                                         "database_replicated_always_detach_permanently to 1");
    }
}

BlockIO DatabaseReplicated::tryEnqueueReplicatedDDL(const ASTPtr & query, ContextPtr query_context, QueryFlags flags, DDLGuardPtr && database_guard)
{
    auto compoment_guard = Coordination::setCurrentComponent("DatabaseReplicated::tryEnqueueReplicatedDDL");

    waitDatabaseStarted();

    if (!DatabaseCatalog::instance().canPerformReplicatedDDLQueries())
        throw Exception(ErrorCodes::QUERY_IS_PROHIBITED, "Replicated DDL queries are disabled");

    if (query_context->getCurrentTransaction() && query_context->getSettingsRef()[Setting::throw_on_unsupported_query_inside_transaction])
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Distributed DDL queries inside transactions are not supported");

    if (is_readonly)
        throw Exception(ErrorCodes::NO_ZOOKEEPER, "Database is in readonly mode, because it cannot connect to ZooKeeper");

    /// Hold our own reference: `SYSTEM RESTORE DATABASE REPLICA` or `DROP DATABASE` can stop and replace the worker
    /// while this query waits in `tryEnqueueAndExecuteEntry`. A stopped worker makes it throw instead of executing.
    auto worker = tryGetDDLWorker();
    if (!worker)
        throw Exception(ErrorCodes::DATABASE_REPLICATION_FAILED, "Database is not initialized or is being dropped");
    String host_fqdn_id = worker->getCommonHostID();

    if (!flags.internal && query_context->isDDLOrOnClusterInternal())
        throw Exception(ErrorCodes::INCORRECT_QUERY, "It's not initial query. ON CLUSTER is not allowed for Replicated database.");

    /// The replicas have only these rights on named collections, see `DDLWorker::processTask`. A query of `RESTORE` is
    /// internal, but it creates what the user restores, so it is checked too: here, on the database that enqueues it, after
    /// the restore replaced what it replaces by `Null`. `RestorerFromBackup::checkAccessForObjectsFoundInBackup` checks
    /// the same rights before the restore, but the database can be replaced by a `Replicated` one after that check.
    /// On a host of `RESTORE ... ON CLUSTER` these are the rights that the initiator checked, given to the host for the replay.
    if (!flags.internal || flags.distributed_backup_restore)
        query_context->checkAccess(getNamedCollectionsOfQuery(query).getRights());

    checkQueryValid(query, query_context);
    LOG_DEBUG(log, "Proposing query: {}", query->formatForLogging());

    DDLLogEntry entry;
    entry.query = query->formatWithSecretsOneLine();
    entry.initiator = host_fqdn_id;
    entry.setSettingsIfRequired(query_context);
    entry.tracing_context = OpenTelemetry::CurrentContext();
    entry.initial_query_id = query_context->getClientInfo().initial_query_id;
    entry.is_backup_restore = flags.distributed_backup_restore;
    entry.setInitiatorUserIfRequired(query_context);
    String node_path = worker->tryEnqueueAndExecuteEntry(entry, query_context, flags);

    Strings hosts_to_wait;
    Strings unfiltered_hosts = getZooKeeper()->getChildren(zookeeper_path + "/replicas");

    std::vector<String> paths;
    for (const auto & host : unfiltered_hosts)
        paths.push_back(zookeeper_path + "/replicas/" + host + "/replica_group");

    auto replica_groups = getZooKeeper()->tryGet(paths);

    for (size_t i = 0; i < paths.size(); ++i)
    {
        if (replica_groups[i].data == replica_group_name)
            hosts_to_wait.push_back(unfiltered_hosts[i]);
    }


    return getQueryStatus(
        zookeeper_name,
        node_path,
        zkutil::joinZooKeeperPath(zookeeper_path, "replicas"),
        query_context,
        hosts_to_wait,
        std::move(database_guard));
}

static UUID getTableUUIDIfReplicated(const String & metadata, ContextPtr context)
{
    bool looks_like_replicated = metadata.contains("Replicated");
    bool looks_like_shared = metadata.contains("Shared");
    bool looks_like_merge_tree = metadata.contains("MergeTree");
    bool looks_like_keeper_map = metadata.contains("KeeperMap");
    if (!((looks_like_replicated || looks_like_shared) && looks_like_merge_tree) && !looks_like_keeper_map)
        return UUIDHelpers::Nil;

    ParserCreateQuery parser;
    auto size = context->getSettingsRef()[Setting::max_query_size];
    auto depth = context->getSettingsRef()[Setting::max_parser_depth];
    auto backtracks = context->getSettingsRef()[Setting::max_parser_backtracks];
    ASTPtr query = parseQuery(parser, metadata, size, depth, backtracks);
    const ASTCreateQuery & create = query->as<const ASTCreateQuery &>();
    if (!create.storage || !create.storage->engine)
        return UUIDHelpers::Nil;
    const String & engine_name = create.storage->engine->name;
    bool is_replicated_merge_tree = (startsWith(engine_name, "Replicated") || startsWith(engine_name, "Shared"))
        && endsWith(engine_name, "MergeTree");
    if (!is_replicated_merge_tree && engine_name != "KeeperMap")
        return UUIDHelpers::Nil;
    chassert(create.uuid != UUIDHelpers::Nil);
    return create.uuid;
}

void DatabaseReplicated::recoverLostReplica(const ZooKeeperPtr & current_zookeeper, UInt32 our_log_ptr, UInt32 & max_log_ptr,
                                            int64_t expected_max_log_ptr_czxid)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::recoverLostReplica");
    waitDatabaseStarted();

    is_recovering = true;
    SCOPE_EXIT({ is_recovering = false; });

    /// Let's compare local (possibly outdated) metadata with (most actual) metadata stored in ZooKeeper
    /// and try to update the set of local tables.
    /// We could drop all local tables and create the new ones just like it's new replica.
    /// But it will cause all ReplicatedMergeTree tables to fetch all data parts again and data in other tables will be lost.

    bool new_replica = our_log_ptr == 0;
    if (new_replica)
        LOG_INFO(log, "Will create new replica from log pointer {}", max_log_ptr);
    else
        LOG_WARNING(log, "Will recover replica with staled log pointer {} from log pointer {}", our_log_ptr, max_log_ptr);

    auto table_name_to_metadata = tryGetConsistentMetadataSnapshot(current_zookeeper, max_log_ptr, expected_max_log_ptr_czxid);

    auto make_query_context = [this, current_zookeeper]()
    {
        auto query_context = Context::createCopy(getContext());
        query_context->makeQueryContext();
        query_context->setDDLOrOnClusterInternal(true);
        query_context->setQueryKindReplicatedDatabaseInternal();
        query_context->setCurrentDatabase(getDatabaseName());
        query_context->setCurrentQueryId({});

        /// The CREATE queries below come from metadata this database already stored, so they must be
        /// accepted as they are: they re-derive tables that exist.
        query_context->setRecoveryFromStoredMetadata(true);

        /// We will execute some CREATE queries for recovery (not ATTACH queries),
        /// so we need to allow experimental features that can be used in a CREATE query
        enableAllExperimentalSettings(query_context);

        query_context->setSetting("database_replicated_allow_explicit_uuid", 3);
        query_context->setSetting("database_replicated_allow_replicated_engine_arguments", 3);

        /// We apply the flatten_nested setting after writing the CREATE query to the DDL log,
        /// but before writing metadata to ZooKeeper. So we have to apply the setting on secondary replicas, but not in recovery mode.
        /// Set it to false, so it will do nothing on recovery. The metadata in ZooKeeper should be used as is.
        /// Same for data_type_default_nullable.
        query_context->setSetting("flatten_nested", false);
        query_context->setSetting("data_type_default_nullable", false);

        auto txn = std::make_shared<ZooKeeperMetadataTransaction>(current_zookeeper, zookeeper_path, false, "");
        query_context->initZooKeeperMetadataTransaction(txn);
        return query_context;
    };

    /// A failed `SYSTEM RESTART REPLICA` leaves its table detached, with the metadata file and data in place, so `CREATE` below
    /// would refuse the name. Attach such tables back; they are compared with ZooKeeper below like any other local table.
    /// A detached entry can outlive its metadata file (a table an earlier recovery moved to another database): skip it.
    auto db_disk = getDisk();
    for (auto detached_it = getDetachedTablesIterator(getContext(), {}, /*skip_not_loaded=*/false); detached_it->isValid(); detached_it->next())
    {
        if (detached_it->isPermanently() || !db_disk->existsFile(getObjectMetadataPath(detached_it->table())))
            continue;

        auto attach_query = make_intrusive<ASTCreateQuery>();
        attach_query->attach = true;
        attach_query->if_not_exists = true;
        attach_query->setDatabase(getDatabaseName());
        attach_query->setTable(detached_it->table());
        LOG_INFO(log, "Will ATTACH TABLE {}, it is detached locally", backQuoteIfNeed(detached_it->table()));
        auto attach_query_context = make_query_context();
        InterpreterCreateQuery(attach_query, attach_query_context).execute();
    }

    /// For ReplicatedMergeTree tables we can compare only UUIDs to ensure that it's the same table.
    /// Metadata can be different, it's handled on table replication level.
    /// KeeperMap tables are matched by UUID too: their data is stored in Keeper, so re-creating them would lose it.
    /// We need to handle renamed tables only.
    /// TODO maybe we should also update MergeTree SETTINGS if required?
    std::unordered_map<UUID, String> zk_replicated_id_to_name;
    for (const auto & zk_table : table_name_to_metadata)
    {
        UUID zk_replicated_id = getTableUUIDIfReplicated(zk_table.second, getContext());
        if (zk_replicated_id != UUIDHelpers::Nil)
            zk_replicated_id_to_name.emplace(zk_replicated_id, zk_table.first);
    }

    /// We will drop or move tables which exist only in local metadata
    Strings tables_to_detach;

    struct RenameEdge
    {
        String from;
        String intermediate;
        String to;
    };

    /// This is needed to generate intermediate name
    String salt = toString(thread_local_rng());

    std::vector<RenameEdge> replicated_tables_to_rename;
    size_t total_tables = 0;
    std::vector<UUID> replicated_ids;
    for (auto existing_tables_it = getTablesIterator(getContext(), {}, /*skip_not_loaded=*/false); existing_tables_it->isValid();
         existing_tables_it->next(), ++total_tables)
    {
        String name = existing_tables_it->name();
        LOG_TEST(log, "Existing table {}", name);

        UUID local_replicated_id = UUIDHelpers::Nil;
        if (existing_tables_it->table()->supportsReplication()
            || castStorage<StorageKeeperMap>(existing_tables_it->table(), DeferredTable::Load))
        {
            /// Check if replicated tables have the same UUID
            local_replicated_id = existing_tables_it->table()->getStorageID().uuid;
            auto it = zk_replicated_id_to_name.find(local_replicated_id);
            if (it != zk_replicated_id_to_name.end())
            {
                if (name != it->second)
                {
                    String intermediate_name;
                    /// Possibly we failed to rename it on previous iteration
                    /// And this table was already renamed to an intermediate name
                    if (startsWith(name, ".rename-") && !startsWith(it->second, ".rename-"))
                        intermediate_name = name;
                    else
                        intermediate_name = fmt::format(".rename-{}-{}", name, sipHash64(fmt::format("{}-{}", name, salt)));
                    /// Need just update table name
                    replicated_tables_to_rename.push_back({name, intermediate_name, it->second});
                }
                continue;
            }
        }

        auto in_zk = table_name_to_metadata.find(name);
        if (in_zk == table_name_to_metadata.end() || in_zk->second != readMetadataFile(name))
        {
            LOG_DEBUG(log, "Table to detach {}", name);
            /// Local table does not exist in ZooKeeper or has different metadata
            tables_to_detach.emplace_back(std::move(name));
        }
    }

    String db_name = getDatabaseName();
    String to_db_name = getDatabaseName() + BROKEN_TABLES_SUFFIX;
    String to_db_name_replicated = getDatabaseName() + BROKEN_REPLICATED_TABLES_SUFFIX;
    if (static_cast<double>(total_tables) * static_cast<double>(db_settings[DatabaseReplicatedSetting::max_broken_tables_ratio])
        < static_cast<double>(tables_to_detach.size()))
        throw Exception(ErrorCodes::DATABASE_REPLICATION_FAILED, "Too many tables to recreate: {} of {}", tables_to_detach.size(), total_tables);

    bool drop_broken_tables = getContext()->getServerSettings()[ServerSetting::database_replicated_drop_broken_tables];
    if (!drop_broken_tables && !tables_to_detach.empty())
    {
        LOG_WARNING(log, "Will recreate {} broken tables to recover replica", tables_to_detach.size());
        /// It's too dangerous to automatically drop tables, so we will move them to special database.
        /// We use Ordinary engine for destination database, because it's the only way to discard table UUID
        /// and make possible creation of new table with the same UUID.
        String query = fmt::format("CREATE DATABASE IF NOT EXISTS {} ENGINE=Ordinary", backQuoteIfNeed(to_db_name));
        auto query_context = Context::createCopy(getContext());
        query_context->makeQueryContext();
        query_context->setSetting("allow_deprecated_database_ordinary", 1);
        query_context->setSetting("cloud_mode", false);
        query_context->setCurrentQueryId({});
        {
            QueryScope query_scope;
            if (!CurrentThread::getGroup())
                query_scope = QueryScope::create(query_context);

            executeQuery(query, query_context, QueryFlags{.internal = true});
        }

        /// But we want to avoid discarding UUID of ReplicatedMergeTree tables, because it will not work
        /// if zookeeper_path contains {uuid} macro. Replicated database do not recreate replicated tables on recovery,
        /// so it's ok to save UUID of replicated table.
        query = fmt::format("CREATE DATABASE IF NOT EXISTS {} ENGINE=Atomic", backQuoteIfNeed(to_db_name_replicated));
        query_context = Context::createCopy(getContext());
        query_context->makeQueryContext();
        query_context->setSetting("cloud_mode", false);
        query_context->setCurrentQueryId({});
        {
            QueryScope query_scope;
            if (!CurrentThread::getGroup())
                query_scope = QueryScope::create(query_context);

            executeQuery(query, query_context, QueryFlags{.internal = true});
        }
    }

    size_t moved_tables = 0;
    std::vector<UUID> dropped_tables;
    size_t dropped_dictionaries = 0;

    for (const auto & table_name : tables_to_detach)
    {
        DDLGuardPtr table_guard = DatabaseCatalog::instance().getDDLGuard(db_name, table_name, this);

        auto table = tryGetTable(table_name, getContext());
        if (!table)
        {
            LOG_WARNING(log, "Was going to detach local table {}.{} but it's gone", db_name, table_name);
            continue;
        }

        auto move_table_to_database = [&](const String & broken_table_name, const String & to_database_name)
        {
            /// Table probably stores some data. Let's move it to another database.
            String to_name = fmt::format("{}_{}_{}", broken_table_name, max_log_ptr, thread_local_rng() % 1000);
            LOG_DEBUG(log, "Will RENAME TABLE {} TO {}.{}", backQuoteIfNeed(broken_table_name), backQuoteIfNeed(to_database_name), backQuoteIfNeed(to_name));
            chassert(db_name < to_database_name);
            DDLGuardPtr to_table_guard = DatabaseCatalog::instance().getDDLGuard(to_database_name, to_name, nullptr);
            auto to_db_ptr = DatabaseCatalog::instance().getDatabase(to_database_name);

            std::lock_guard lock{metadata_mutex};
            UInt64 new_digest = tables_metadata_digest;
            new_digest = common::subIgnoreOverflow(new_digest, getMetadataHash(broken_table_name));
            DatabaseAtomic::renameTable(make_query_context(), broken_table_name, *to_db_ptr, to_name, /* exchange */ false, /* dictionary */ false);
            tables_metadata_digest = new_digest;
            assertDigest(getContext());
            ++moved_tables;
        };

        if (drop_broken_tables || !table->storesDataOnDisk())
        {
            LOG_DEBUG(log, "Will DROP TABLE {}, because it does not store data on disk and can be safely dropped", backQuoteIfNeed(table_name));
            dropped_tables.push_back(tryGetTableUUID(table_name));
            dropped_dictionaries += table->isDictionary();
            table->flushAndShutdown(/*is_drop=*/true);

            if (table->getName() == "MaterializedView" || table->getName() == "TimeSeries")
            {
                /// These storages own inner tables. Drop them here, while the recovery metadata transaction is
                /// available: the deferred drop runs without one, so the inner DROP would be re-routed into the
                /// replicated DDL log, rejected, and retried forever, and waitTableFinallyDropped never returns.
                /// Yep, I hate inner tables of materialized views.
                auto mv_drop_inner_table_context = make_query_context();
                table->dropInnerTableIfAny(/* sync */ true, mv_drop_inner_table_context);
                mv_drop_inner_table_context->getZooKeeperMetadataTransaction()->commit();
            }

            std::lock_guard lock{metadata_mutex};
            UInt64 new_digest = tables_metadata_digest;
            new_digest = common::subIgnoreOverflow(new_digest, getMetadataHash(table_name));

            DatabaseAtomic::dropTableImpl(make_query_context(), table_name, /* sync */ true);

            tables_metadata_digest = new_digest;
            assertDigest(getContext());
        }
        else if (!table->supportsReplication())
        {
            move_table_to_database(table_name, to_db_name);
        }
        else
        {
            move_table_to_database(table_name, to_db_name_replicated);
        }
    }

    if (!tables_to_detach.empty())
        LOG_WARNING(log, "Cleaned {} outdated objects: dropped {} dictionaries and {} tables, moved {} tables",
                    tables_to_detach.size(), dropped_dictionaries, dropped_tables.size() - dropped_dictionaries, moved_tables);

    /// Now database is cleared from outdated tables, let's rename ReplicatedMergeTree tables to actual names
    /// We have to take into account that tables names could be changed with two general queries
    /// 1) RENAME TABLE. There could be multiple pairs of tables (e.g. RENAME b TO c, a TO b, c TO d)
    /// But it is equal to multiple subsequent RENAMEs each of which operates only with two tables
    /// 2) EXCHANGE TABLE. This query swaps two names atomically and could not be represented with two separate RENAMEs
    auto rename_table = [&](const String & from, const String & to)
    {
        LOG_DEBUG(log, "Will RENAME TABLE {} TO {}", backQuoteIfNeed(from), backQuoteIfNeed(to));
        DDLGuardPtr table_guard = DatabaseCatalog::instance().getDDLGuard(db_name, std::min(from, to), this);
        DDLGuardPtr to_table_guard = DatabaseCatalog::instance().getDDLGuard(db_name, std::max(from, to), this);

        std::lock_guard lock{metadata_mutex};
        UInt64 new_digest = tables_metadata_digest;
        String statement = readMetadataFile(from);
        new_digest = common::subIgnoreOverflow(new_digest, DB::getMetadataHash(from, statement));
        new_digest = common::addIgnoreOverflow(new_digest, DB::getMetadataHash(to, statement));

        DatabaseAtomic::renameTable(make_query_context(), from, *this, to, false, false);

        tables_metadata_digest = new_digest;
        assertDigest(getContext());
    };

    LOG_DEBUG(log, "Starting first stage of renaming process. Will rename tables to intermediate names");
    for (auto & [from, intermediate, _] : replicated_tables_to_rename)
    {
        /// Due to some unknown failures there could be tables
        /// which are already in an intermediate state
        /// For them we skip the first stage
        if (from == intermediate)
            continue;
        rename_table(from, intermediate);
    }
    LOG_DEBUG(log, "Starting second stage of renaming process. Will rename tables from intermediate to desired names");
    for (auto & [_, intermediate, to] : replicated_tables_to_rename)
        rename_table(intermediate, to);

    LOG_DEBUG(log, "Renames completed successfully");

    for (const auto & id : dropped_tables)
        DatabaseCatalog::instance().waitTableFinallyDropped(id);

    /// The tables are created with the UUIDs stored in ZooKeeper, so a table can get the data path and part names
    /// of a dropped table with the same UUID, and the caches keyed by them must not serve the dropped table's data.
    if (std::ranges::any_of(table_name_to_metadata, [&](const auto & table) { return !isTableExist(table.first, getContext()); }))
        getContext()->clearCaches();

    /// Create all needed tables in a proper order
    TablesDependencyGraph tables_dependencies("DatabaseReplicated (" + getDatabaseName() + ")");

    LOG_TEST(log, "table_name_to_metadata size={}", table_name_to_metadata.size());

    for (const auto & [table_name, create_table_query] : table_name_to_metadata)
    {
        LOG_TEST(log, "table_name_to_metadata: table_name={}", table_name);
        /// Note that table_name could contain a dot inside (e.g. .inner.1234-1234-1234-1234)
        /// And QualifiedTableName::parseFromString doesn't handle this.
        auto qualified_name = QualifiedTableName{.database = getDatabaseName(), .table = table_name};
        auto query_ast = parseQueryFromMetadataInZooKeeper(
            getContext(),
            /*database_name_=*/getDatabaseName(),
            /*zookeeper_path_=*/zookeeper_path,
            /*node_name=*/table_name,
            /*query=*/create_table_query);
        tables_dependencies.addDependencies(qualified_name, getDependenciesFromCreateQuery(getContext()->getGlobalContext(), qualified_name, query_ast, getContext()->getCurrentDatabase()).dependencies);
    }

    tables_dependencies.checkNoCyclicDependencies();

    /// 0 means "choose the number of threads automatically"
    auto allow_concurrent_table_creation = getContext()->getServerSettings()[ServerSetting::max_database_replicated_create_table_thread_pool_size] != 1;
    auto tables_to_create_by_level = tables_dependencies.getTablesSplitByDependencyLevel();

    ThreadPoolCallbackRunnerLocal<void> runner(getDatabaseReplicatedCreateTablesThreadPool().get(), ThreadName::CREATE_TABLES);

    for (const auto & tables_to_create : tables_to_create_by_level)
    {
        for (const auto & table_id : tables_to_create)
        {
            /// Note that passing references here to runner is fine:
            /// table_id is part of tables_to_create, which is part of tables_to_create_by_level, which is alive until runner is destroyed
            /// Same for table_name_to_metadata and make_query_context
            auto task = [this, &table_id, &table_name_to_metadata, &make_query_context]()
            {
                /// The task might run on a different thread, so we need to set current component for it
                auto inner_component_guard = Coordination::setCurrentComponent("DatabaseReplicated::recoverLostReplica");
                auto table_name = table_id.getTableName();

                auto metadata_it = table_name_to_metadata.find(table_name);
                if (metadata_it == table_name_to_metadata.end())
                {
                    /// getTablesSortedByDependency() may return some not existing tables or tables from other databases
                    LOG_WARNING(log, "Got table name {} when resolving table dependencies, "
                                "but database {} does not have metadata for that table. Ignoring it", table_id.getNameForLogs(), getDatabaseName());
                    return;
                }

                const auto & create_query_string = metadata_it->second;
                if (isTableExist(table_name, getContext()))
                {
                    chassert(create_query_string == readMetadataFile(table_name) || getTableUUIDIfReplicated(create_query_string, getContext()) != UUIDHelpers::Nil);
                    return;
                }

                auto query_ast = parseQueryFromMetadataInZooKeeper(
                    getContext(),
                    /*database_name_=*/getDatabaseName(),
                    /*zookeeper_path_=*/zookeeper_path,
                    /*node_name=*/table_name,
                    /*query=*/create_query_string);
                auto create_query_context = make_query_context();

                {
                    SelectIntersectExceptQueryVisitor::Data data{create_query_context->getSettingsRef()[Setting::intersect_default_mode], create_query_context->getSettingsRef()[Setting::except_default_mode]};
                    SelectIntersectExceptQueryVisitor{data}.visit(query_ast);
                }
                {
                    NormalizeSelectWithUnionQueryVisitor::Data data{create_query_context->getSettingsRef()[Setting::union_default_mode]};
                    NormalizeSelectWithUnionQueryVisitor{data}.visit(query_ast);
                }

                /// Check larger comment in DatabaseOnDisk::createTableFromAST
                /// TL;DR applySettingsFromQuery will move the settings from engine to query level
                /// making it possible to overcome a backward incompatible change.
                InterpreterSetQuery::applySettingsFromQuery(query_ast, create_query_context);
                LOG_INFO(log, "Executing {}", query_ast->formatForLogging());
                InterpreterCreateQuery(query_ast, create_query_context).execute();
            };

            if (allow_concurrent_table_creation)
                runner.enqueueAndKeepTrack(std::move(task));
            else
                task();
        }

        runner.waitForAllToFinishAndRethrowFirstError();
    }
    LOG_INFO(log, "All tables are created successfully");

    UInt32 first_entry_to_mark_finished = new_replica ? max_log_ptr_at_creation : our_log_ptr;
    /// NOTE first_entry_to_mark_finished can be 0 if our replica has crashed just after creating its nodes in ZK,
    /// so it's a new replica, but after restarting we don't know max_log_ptr_at_creation anymore...
    /// It's a very rare case, and it's okay if some queries throw TIMEOUT_EXCEEDED when waiting for all replicas
    if (first_entry_to_mark_finished)
    {
        /// Skip non-existing entries that were removed a long time ago (if the replica was offline for a long time)
        Strings all_nodes = current_zookeeper->getChildren(zkutil::joinZooKeeperPath(zookeeper_path, "log"));
        std::erase_if(all_nodes, [] (const String & s) { return !startsWith(s, "query-"); });
        auto oldest_node = std::min_element(all_nodes.begin(), all_nodes.end());
        if (oldest_node != all_nodes.end())
        {
            UInt32 oldest_entry = DDLTaskBase::getLogEntryNumber(*oldest_node);
            first_entry_to_mark_finished = std::max(oldest_entry, first_entry_to_mark_finished);
        }

        /// If the replica is new and some of the queries applied during recovery
        /// where issued after the replica was created, then other nodes might be
        /// waiting for this node to notify them that the query was applied.
        for (UInt32 ptr = first_entry_to_mark_finished; ptr <= max_log_ptr; ++ptr)
        {
            auto entry_name = DDLTaskBase::getLogEntryName(ptr);

            const String log_entry_path = zkutil::joinZooKeeperPath(zookeeper_path, "log", entry_name);
            const String finished = zkutil::joinZooKeeperPath(log_entry_path, "finished", getFullReplicaName());
            const String synced = zkutil::joinZooKeeperPath(log_entry_path, "synced", getFullReplicaName());

            auto status = ExecutionStatus(0).serializeText();
            auto res_finished = current_zookeeper->tryCreate(finished, status, zkutil::CreateMode::Persistent);
            auto res_synced = current_zookeeper->tryCreate(synced, status, zkutil::CreateMode::Persistent);
            if (res_finished == Coordination::Error::ZOK && res_synced == Coordination::Error::ZOK)
                LOG_INFO(log, "Marked recovered {} as finished", entry_name);
            else
                LOG_INFO(log, "Failed to marked {} as finished (finished={}, synced={}). Ignoring.", entry_name, res_finished, res_synced);
        }
    }

    std::lock_guard lock{metadata_mutex};
    assertDigest(getContext());
    current_zookeeper->set(replica_path + "/digest", toString(tables_metadata_digest));
}

std::map<String, String> DatabaseReplicated::tryGetConsistentMetadataSnapshot(const ZooKeeperPtr & zookeeper, UInt32 & max_log_ptr,
                                                                              int64_t expected_max_log_ptr_czxid) const
{
    return getConsistentMetadataSnapshotImpl(zookeeper, {}, /* max_retries= */ 10, max_log_ptr, expected_max_log_ptr_czxid);
}

std::map<String, String> DatabaseReplicated::getConsistentMetadataSnapshotImpl(
    const ZooKeeperPtr & zookeeper,
    const FilterByNameFunction & filter_by_table_name,
    size_t max_retries,
    UInt32 & max_log_ptr,
    int64_t expected_max_log_ptr_czxid) const
{
    std::map<String, String> table_name_to_metadata;

    /// Capture the `czxid` of `/max_log_ptr` at the start of the snapshot operation. `czxid` is
    /// set when the node is created and is stable across `Set`s, so any change implies the entire
    /// database subtree was dropped by `DROP DATABASE` and a new `Replicated` database was
    /// created at the same Keeper path during the snapshot. This identity check is strictly
    /// stronger than the `max_log_ptr` rollback guards below: it catches recreates regardless of
    /// whether the new database's pointer ended up below or above the original, and it applies
    /// to every caller of this function (`getTablesForBackup`, `recoverLostReplica`,
    /// `tryCompareLocalAndZooKeeperTablesAndDumpDiffForDebugOnly`).
    ///
    /// Use `tryGet` instead of `get`: if the node is already gone at function entry the database
    /// has been dropped concurrently (the in-memory `DatabaseReplicated` object is stale), and we
    /// surface the same `Replicated database was dropped` error as the post-snapshot identity
    /// check below, instead of leaking a generic `KEEPER_EXCEPTION` to the caller.
    Coordination::Stat initial_max_log_ptr_stat;
    String unused_initial_value;
    if (!zookeeper->tryGet(zookeeper_path + "/max_log_ptr", unused_initial_value, &initial_max_log_ptr_stat))
    {
        throw Exception(
            ErrorCodes::CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT,
            "Replicated database was dropped and a new one was created at the same Keeper path during the operation "
            "(max_log_ptr node missing at snapshot start)");
    }

    /// If the caller pre-observed a specific identity (`getTablesForBackup` reads `/max_log_ptr`
    /// to fix `snapshot_version` before this call; `DatabaseReplicatedWorker` reads it before
    /// calling `recoverLostReplica`), reject mismatches at function entry. Without this, a
    /// `DROP`+recreate that happens between the caller's read and the function-entry stat read
    /// above would advance both the value and the `czxid` to the new database; subsequent
    /// in-function identity checks would then compare new-to-new and pass, silently substituting
    /// the recreated database's metadata for the dropped one. The internal
    /// `max_log_ptr > new_max_log_ptr` rollback check only catches recreates where the new
    /// database has not yet advanced past the caller's pointer, so this entry-time identity
    /// check is required to close the remaining race window.
    if (expected_max_log_ptr_czxid != 0 && initial_max_log_ptr_stat.czxid != expected_max_log_ptr_czxid)
    {
        throw Exception(
            ErrorCodes::CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT,
            "Replicated database was dropped and a new one was created at the same Keeper path during the operation "
            "(Keeper path identity changed between caller's read and snapshot start)");
    }

    /// Test-only: pause here, after the entry-time identity check has already passed with the
    /// original `czxid`, but before any metadata or `max_log_ptr` is read below. A test enables
    /// this failpoint, triggers a snapshot, waits for the pause, runs `DROP DATABASE` + recreate
    /// so the new database starts with a smaller `max_log_ptr`, then resumes. On resume the
    /// in-function `max_log_ptr > new_max_log_ptr` rollback guard fires. Unlike
    /// `database_replicated_pause_after_reading_log_pointer` (which pauses before the entry
    /// identity check and is therefore caught by it), this failpoint deterministically exercises
    /// the rollback guard itself, so a regression of that guard is detectable.
    FailPointInjection::pauseFailPoint(FailPoints::database_replicated_pause_after_snapshot_identity_check);

    if (zookeeper->isFeatureEnabled(KeeperFeatureFlag::FILTERED_LIST) &&
        zookeeper->isFeatureEnabled(KeeperFeatureFlag::MULTI_READ) &&
        zookeeper->isFeatureEnabled(KeeperFeatureFlag::LIST_WITH_STAT_AND_DATA) &&
        !filter_by_table_name)
    {
        std::vector<std::string> paths = {
            zookeeper_path + "/metadata",
            zookeeper_path
        };

        /// Use `tryGetChildren` so a concurrent `DROP DATABASE` between the entry-time
        /// stat read and this multi-read surfaces as `ZNONODE` per response rather than
        /// throwing a generic `KEEPER_EXCEPTION` from the multi-call boundary. We then
        /// map `ZNONODE` to the same operation-level `CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT`
        /// error as every other drop/recreate guard in this function.
        auto responses = zookeeper->tryGetChildren(paths, Coordination::ListRequestType::ALL, /* with_stat = */ false, /* with_data = */ true);

        /// Handle every non-`ZOK` per-path error explicitly. `ZNONODE` is the drop/recreate
        /// race and maps to the operation-level error; any other Keeper error (e.g. a
        /// connection loss on one path) must propagate rather than be silently ignored,
        /// otherwise `responses[0].names` could be empty and we would accept an
        /// incomplete/empty metadata snapshot as if the database had no tables.
        for (size_t i = 0; i < paths.size(); ++i)
        {
            if (responses[i].error == Coordination::Error::ZNONODE)
            {
                throw Exception(
                    ErrorCodes::CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT,
                    "Replicated database was dropped and a new one was created at the same Keeper path during the operation "
                    "(node {} missing during snapshot read)",
                    paths[i]);
            }
            if (responses[i].error != Coordination::Error::ZOK)
                throw Coordination::Exception::fromPath(responses[i].error, paths[i]);
        }

        for (size_t i = 0; i < responses[0].names.size(); ++i)
            table_name_to_metadata.emplace(unescapeForFileName(responses[0].names[i]), std::move(responses[0].data[i]));

        auto it = std::find(responses[1].names.begin(), responses[1].names.end(), "max_log_ptr");
        if (it == responses[1].names.end())
        {
            /// `/max_log_ptr` is created together with the database root and only disappears
            /// when the whole subtree is removed by `DROP DATABASE`. Treat its absence as
            /// the same drop/recreate race surfaced by the other guards in this function,
            /// so callers see one operation-level error rather than a `LOGICAL_ERROR`
            /// depending on whether the multi-read landed before or after the drop.
            throw Exception(
                ErrorCodes::CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT,
                "Replicated database was dropped and a new one was created at the same Keeper path during the operation "
                "(max_log_ptr node missing in children of {})",
                zookeeper_path);
        }

        UInt32 new_max_log_ptr = parse<UInt32>(responses[1].data[it - responses[1].names.begin()]);
        if (max_log_ptr > new_max_log_ptr)
        {
            /// Same backwards-rollback check as the retry-loop branch below: if the
            /// caller observed a higher pointer just before this call (typically by
            /// reading `/max_log_ptr` themselves) but this read returns a lower one,
            /// the only explanation is `DROP DATABASE` + recreate at the same Keeper
            /// path. Refuse to substitute the new database's metadata for the old.
            throw Exception(
                ErrorCodes::CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT,
                "Replicated database was dropped and a new one was created at the same Keeper path during the operation "
                "(log pointer moved from {} to {})",
                max_log_ptr, new_max_log_ptr);
        }
        max_log_ptr = new_max_log_ptr;

        /// Revalidate identity after the snapshot: catches the case where the recreated database
        /// advanced past the original `max_log_ptr` before this read and would otherwise pass
        /// the monotonicity guard above silently. Also catches the in-between case where the
        /// node has been removed by `DROP DATABASE` but not yet recreated (`tryGet` returns
        /// `false` for a missing node, which we treat as identity changed).
        Coordination::Stat final_max_log_ptr_stat;
        String unused_value;
        bool final_exists = zookeeper->tryGet(zookeeper_path + "/max_log_ptr", unused_value, &final_max_log_ptr_stat);
        if (!final_exists || final_max_log_ptr_stat.czxid != initial_max_log_ptr_stat.czxid)
        {
            throw Exception(
                ErrorCodes::CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT,
                "Replicated database was dropped and a new one was created at the same Keeper path during the operation "
                "(Keeper path identity changed)");
        }

        LOG_DEBUG(log, "Got consistent metadata snapshot for log pointer {}", max_log_ptr);
        return table_name_to_metadata;
    }

    size_t iteration = 0;
    auto metadata_path = zookeeper_path + "/metadata";
    for (++iteration; iteration <= max_retries; ++iteration)
    {
        table_name_to_metadata.clear();

        /// Symmetric to the fast-path `tryGet` at the top of the function: if the metadata node
        /// is gone, the database was dropped concurrently. Surface the same
        /// `Replicated database was dropped` error instead of a generic `KEEPER_EXCEPTION`.
        Coordination::Stat prev_metadata_path_stat;
        String unused_metadata_value;
        if (!zookeeper->tryGet(metadata_path, unused_metadata_value, &prev_metadata_path_stat))
        {
            throw Exception(
                ErrorCodes::CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT,
                "Replicated database was dropped and a new one was created at the same Keeper path during the operation "
                "(metadata node missing at retry iteration {})",
                iteration);
        }

        LOG_DEBUG(log, "Trying to get consistent metadata snapshot for log pointer {}", max_log_ptr);

        Strings escaped_table_names;
        /// Use `tryGetChildren` so a concurrent `DROP DATABASE` between the prior
        /// `tryGet(metadata_path, ...)` and this list call surfaces as `ZNONODE`
        /// instead of leaking a generic `KEEPER_EXCEPTION`. Map it to the same
        /// `CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT` operation-level error as the
        /// surrounding drop/recreate guards.
        auto get_children_err = zookeeper->tryGetChildren(metadata_path, escaped_table_names);
        if (get_children_err == Coordination::Error::ZNONODE)
        {
            throw Exception(
                ErrorCodes::CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT,
                "Replicated database was dropped and a new one was created at the same Keeper path during the operation "
                "(metadata node missing during list at retry iteration {})",
                iteration);
        }
        /// Any other non-`ZOK` error (e.g. connection loss) must propagate instead of
        /// leaving `escaped_table_names` empty and silently producing an empty snapshot.
        if (get_children_err != Coordination::Error::ZOK)
            throw Coordination::Exception::fromPath(get_children_err, metadata_path);
        if (filter_by_table_name)
            std::erase_if(escaped_table_names, [&](const String & table) { return !filter_by_table_name(unescapeForFileName(table)); });

        std::vector<String> paths_to_fetch;
        paths_to_fetch.reserve(escaped_table_names.size() + 1);

        for (const auto & table : escaped_table_names)
            paths_to_fetch.push_back(metadata_path + "/" + table);

        paths_to_fetch.push_back(zookeeper_path + "/max_log_ptr");

        auto table_metadata_and_version = zookeeper->tryGet(paths_to_fetch);

        /// Symmetric to the `tryGet` at the top of this iteration: if `DROP DATABASE` removed
        /// `/metadata` between the initial check and here, surface the same operation-level
        /// error as the other drop/recreate windows instead of leaking a `KEEPER_EXCEPTION`.
        Coordination::Stat current_metadata_path_stat;
        String unused_current_metadata_value;
        if (!zookeeper->tryGet(metadata_path, unused_current_metadata_value, &current_metadata_path_stat))
        {
            throw Exception(
                ErrorCodes::CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT,
                "Replicated database was dropped and a new one was created at the same Keeper path during the operation "
                "(metadata node missing during retry iteration {})",
                iteration);
        }

        if (current_metadata_path_stat.czxid != prev_metadata_path_stat.czxid)
        {
            LOG_DEBUG(
                log,
                "Database zookeeper path was recreated. Created time before {}, current {}",
                prev_metadata_path_stat.czxid,
                current_metadata_path_stat.czxid);
            continue;
        }

        for (size_t i = 0; i < escaped_table_names.size(); ++i)
        {
            auto & res = table_metadata_and_version[i];
            if (res.error != Coordination::Error::ZOK)
                break;

            table_name_to_metadata.emplace(unescapeForFileName(escaped_table_names[i]), std::move(res.data));
        }

        auto current_max_log_ptr_idx = paths_to_fetch.size() - 1;
        auto current_max_log_ptr = table_metadata_and_version[current_max_log_ptr_idx];

        if (current_max_log_ptr.error == Coordination::Error::ZNONODE)
        {
            /// Symmetric to the fast-path handling: a missing `/max_log_ptr` here means
            /// `DROP DATABASE` removed the subtree between the children read and this
            /// multi-get. Surface the operation-level error instead of a generic Keeper
            /// exception so all drop/recreate windows produce the same outcome.
            throw Exception(
                ErrorCodes::CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT,
                "Replicated database was dropped and a new one was created at the same Keeper path during the operation "
                "(max_log_ptr node missing during retry iteration {})",
                iteration);
        }
        if (current_max_log_ptr.error != Coordination::Error::ZOK)
            throw Coordination::Exception::fromPath(current_max_log_ptr.error, zookeeper_path + "/max_log_ptr");

        UInt32 new_max_log_ptr = parse<UInt32>(current_max_log_ptr.data);
        if (new_max_log_ptr == max_log_ptr && escaped_table_names.size() == table_name_to_metadata.size())
            break;

        if (max_log_ptr < new_max_log_ptr)
        {
            LOG_DEBUG(log, "Log pointer moved from {} to {}, will retry", max_log_ptr, new_max_log_ptr);
            max_log_ptr = new_max_log_ptr;
        }
        else if (max_log_ptr > new_max_log_ptr)
        {
            /// `max_log_ptr` should never move backwards under normal operation. The
            /// only way to observe this is if the entire Keeper subtree was removed
            /// by `DROP DATABASE` and a new `Replicated` database was created at the
            /// same Keeper path: that new database starts with `max_log_ptr = 0`,
            /// below whatever pointer this snapshot iteration had previously
            /// observed. The caller still holds a reference to the old
            /// `DatabaseReplicated` in-memory object, but the metadata it would now
            /// read from Keeper belongs to a different, unrelated database. Refuse
            /// to use the dropped database rather than silently substituting the
            /// new one. This is reachable from any caller of
            /// `getConsistentMetadataSnapshotImpl` (`getTablesForBackup`,
            /// `recoverLostReplica`, `tryCompareLocalAndZooKeeperTablesAndDumpDiffForDebugOnly`),
            /// so the message is phrased without referring to a specific operation.
            throw Exception(
                ErrorCodes::CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT,
                "Replicated database was dropped and a new one was created at the same Keeper path during the operation "
                "(log pointer moved from {} to {})",
                max_log_ptr, new_max_log_ptr);
        }
        else
        {
            chassert(escaped_table_names.size() != table_name_to_metadata.size());
            LOG_DEBUG(log, "Cannot get metadata of some tables due to ZooKeeper error, will retry");
        }
    }

    if (max_retries < iteration)
        throw Exception(ErrorCodes::CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT, "Cannot get consistent metadata snapshot");

    /// Revalidate identity at the end of the retry loop too: see the matching check at the top
    /// of the fast path. The retry loop already rejects rollback (`max_log_ptr > new_max_log_ptr`)
    /// and uses a `czxid` check on `/metadata` for retry, but neither catches the case where the
    /// recreated database advanced its pointer past the original before the loop saw a stable
    /// state.
    Coordination::Stat final_max_log_ptr_stat;
    String unused_value;
    bool final_exists = zookeeper->tryGet(zookeeper_path + "/max_log_ptr", unused_value, &final_max_log_ptr_stat);
    if (!final_exists || final_max_log_ptr_stat.czxid != initial_max_log_ptr_stat.czxid)
    {
        throw Exception(
            ErrorCodes::CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT,
            "Replicated database was dropped and a new one was created at the same Keeper path during the operation "
            "(Keeper path identity changed)");
    }

    LOG_DEBUG(log, "Got consistent metadata snapshot for log pointer {}", max_log_ptr);

    return table_name_to_metadata;
}

ASTPtr DatabaseReplicated::parseQueryFromMetadata(
    ContextPtr context_, const String & database_name_, const String & table_name, const String & query, const String & description)
{
    ParserCreateQuery parser;
    auto ast = parseQuery(
        parser,
        query,
        description,
        0,
        context_->getSettingsRef()[Setting::max_parser_depth],
        context_->getSettingsRef()[Setting::max_parser_backtracks]);

    auto & create = ast->as<ASTCreateQuery &>();
    if (create.uuid == UUIDHelpers::Nil || create.getTable() != TABLE_WITH_UUID_NAME_PLACEHOLDER || create.database)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Got unexpected query from {}: {}", table_name, query);

    create.setDatabase(database_name_);
    create.setTable(table_name);
    create.attach = false;

    /// In both cases we need to set attach = true to avoid creating inner table(s) twice.
    if (create.is_materialized_view_with_inner_table())
        create.attach = true;
    if (create.storage && create.storage->engine && (create.storage->engine->name == "TimeSeries"))
        create.attach = true;

    if (create.select && create.isView())
        ApplyWithSubqueryVisitor::visit(*create.select, /*max_expanded_ast_elements=*/ 0); /// Bounded when it was created.

    return ast;
}
ASTPtr DatabaseReplicated::parseQueryFromMetadataInZooKeeper(
    ContextPtr context_, const String & database_name_, const String & zookeeper_path_, const String & node_name, const String & query)
{
    String description = fmt::format("in ZooKeeper {}/metadata/{}", zookeeper_path_, escapeForFileName(node_name));
    return parseQueryFromMetadata(context_, database_name_, node_name, query, description);
}
ASTPtr DatabaseReplicated::parseQueryFromMetadataOnDisk(const String & table_name) const
{
    auto file_path = getObjectMetadataPath(table_name);
    String description = fmt::format("in metadata {}", file_path);
    auto db_disk = getDisk();
    String query = DB::readMetadataFile(db_disk, file_path);
    return parseQueryFromMetadata(getContext(), getDatabaseName(), table_name, query, description);
}

void DatabaseReplicated::dropReplica(
    DatabaseReplicated * database,
    const String & zookeeper_name,
    const String & database_zookeeper_path,
    const String & shard,
    const String & replica,
    bool throw_if_noop)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::dropReplica");
    chassert(!database || database_zookeeper_path == database->zookeeper_path);

    String full_replica_name = shard.empty() ? replica : getFullReplicaName(shard, replica);

    if (full_replica_name.contains('/'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid replica name, '/' is not allowed: {}", full_replica_name);

    auto zookeeper = Context::getGlobalContextInstance()->getDefaultOrAuxiliaryZooKeeper(zookeeper_name);

    String database_mark;
    bool db_path_exists = zookeeper->tryGet(database_zookeeper_path, database_mark);
    if (!db_path_exists && !throw_if_noop)
        return;
    if (database_mark != REPLICATED_DATABASE_MARK)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Path {} does not look like a path of Replicated database", database_zookeeper_path);

    String database_replica_path = zkutil::joinZooKeeperPath(database_zookeeper_path, "replicas", full_replica_name);
    if (!zookeeper->exists(database_replica_path))
    {
        if (!throw_if_noop)
            return;
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Replica {} does not exist (database path: {})",
                        full_replica_name, database_zookeeper_path);
    }

    if (zookeeper->exists(database_replica_path + "/active"))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Replica {} is active, cannot drop it (database path: {})",
                        full_replica_name, database_zookeeper_path);

    zookeeper->set(database_replica_path, DROPPED_MARK, -1);
    /// Notify other replicas that cluster configuration was changed (if we can)
    if (database)
        database->createEmptyLogEntry(zookeeper);

    zookeeper->tryRemoveRecursive(database_replica_path);
    if (zookeeper->tryRemove(database_zookeeper_path + "/replicas") == Coordination::Error::ZOK)
    {
        /// It was the last replica, remove all metadata
        zookeeper->tryRemoveRecursive(database_zookeeper_path);
    }
}

void DatabaseReplicated::restoreDatabaseInKeeper(ContextPtr)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::restoreDatabaseMetadataInKeeper");
    waitDatabaseStarted();

    /// Concurrent restores of the same database would stop and re-create the DDL worker under each other
    /// and race on the replication state that `initDatabaseReplica` rewrites (e.g. `max_log_ptr_at_creation`).
    std::lock_guard restore_lock{restore_in_keeper_mutex};

    auto zookeeper = getZooKeeper();
    if (!zookeeper)
        throw Exception(ErrorCodes::NO_ZOOKEEPER, "No ZooKeeper");

    /// Stop this replica's DDL worker before the calls below re-initialize replication state:
    /// its recovery reads `max_log_ptr_at_creation` and compares the Keeper metadata with the
    /// local table set, which those calls rewrite, and a recovery running against a half-updated
    /// view detaches local tables into `<db>_broken_replicated_tables`.
    std::shared_ptr<DatabaseReplicatedDDLWorker> old_worker;
    {
        std::lock_guard lock{ddl_worker_mutex};
        old_worker = ddl_worker;
    }

    /// Initial queries admitted by the worker execute and commit on their own threads, and `shutdown` does not wait
    /// for them. Wait for them before rewriting the replication state: otherwise a query could commit its metadata
    /// while the recovery of the new worker compares the Keeper snapshot with the local tables, and the recovery
    /// would move the just created table to `<db>_broken_replicated_tables` (or drop it).
    /// Stop admitting new initial queries, but keep the worker running while waiting: an admitted query may depend
    /// on it, e.g. an `ALTER` of a `ReplicatedMergeTree` table with `alter_sync` waits for its `ALTER_METADATA` entry,
    /// which the table executes only while `canExecuteReplicatedMetadataAlter` is true.
    /// Not under `ddl_worker_mutex`, because these queries may need it.
    if (old_worker)
    {
        LOG_TRACE(log, "Waiting for initial queries before restoring database metadata in Keeper.");
        old_worker->stopInitialQueries();
        old_worker->waitForForegroundTasks();
    }

    {
        std::lock_guard lock{ddl_worker_mutex};
        /// Only `restoreDatabaseInKeeper` (serialized by `restore_in_keeper_mutex`) creates a new worker after startup,
        /// so the worker is either still the same or was removed by a concurrent `DROP DATABASE`.
        chassert(!ddl_worker || ddl_worker == old_worker);
        if (ddl_worker)
        {
            LOG_TRACE(log, "Stopping DDL worker before restoring database metadata in Keeper.");
            ddl_worker->shutdown();
            ddl_worker_initialized = false;
            replaceDDLWorkerUnlocked(nullptr);
        }
    }
    old_worker.reset();

    /// If the restore fails, reinitialize the DDL worker so the database remains functional.
    /// SAFE: the body runs while an exception propagates and can itself throw (thread
    /// creation), which must not replace the restore's own error.
    bool need_reinitialize_ddl_worker = true;
    SCOPE_EXIT_SAFE({
        if (need_reinitialize_ddl_worker)
            reinitializeDDLWorker();
    });

    try
    {
        restoreDatabaseNodesInKeeper(zookeeper);
    }
    catch (const zkutil::KeeperMultiException & e)
    {
        if (Coordination::Error::ZNODEEXISTS != e.code)
            throw;

        LOG_INFO(log, "Metadata was restored previously: {}.", e.what());
    }

    initDatabaseReplica(zookeeper, LoadingStrictnessLevel::CREATE);

    /// Force the database to recover to update the restored metadata
    auto current_zookeeper = getZooKeeper();
    current_zookeeper->set(replica_path + "/digest", DatabaseReplicatedDDLWorker::FORCE_AUTO_RECOVERY_DIGEST);

    need_reinitialize_ddl_worker = false;
    reinitializeDDLWorker();
}

void DatabaseReplicated::drop(ContextPtr context_)
{
    if (is_probably_dropped)
    {
        /// Don't need to drop anything from ZooKeeper
        DatabaseAtomic::drop(context_);
        return;
    }

    auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::drop");

    waitDatabaseStarted();

    auto current_zookeeper = getZooKeeper();
    /// The replica can be gone after a failed earlier attempt of this drop or SYSTEM DROP DATABASE REPLICA, and its path may belong to another database by then.
    /// A node created again at the same path has another `czxid`, so with `CheckStat` only the node that was read is changed.
    const bool check_stat = current_zookeeper->isFeatureEnabled(KeeperFeatureFlag::CHECK_STAT);
    Coordination::Stat replica_stat;
    auto add_check_replica_node = [&](Coordination::Requests & ops)
    {
        if (check_stat)
            ops.emplace_back(zkutil::makeCheckRequest(replica_path, /*version=*/ -1, /*not_exists=*/ false, Coordination::Stat{
                .czxid = replica_stat.czxid, .mzxid = -1, .ctime = -1, .mtime = -1, .version = -1, .cversion = -1,
                .aversion = -1, .ephemeralOwner = -1, .dataLength = -1, .numChildren = -1, .pzxid = -1}));
    };

    while (true)
    {
        String replica_host_id;
        /// `DROPPED` is final: only a drop writes it before removing the node, and no database can use such a node again
        if (!current_zookeeper->tryGet(replica_path, replica_host_id, &replica_stat)
            || (replica_host_id != DROPPED_MARK && getDatabaseUUIDFromHostID(replica_host_id) != db_uuid))
        {
            LOG_WARNING(log, "Replica {} of database {} does not exist in Keeper or belongs to another database, dropping the database only locally",
                replica_path, getDatabaseName());
            DatabaseAtomic::drop(context_);
            return;
        }

        FailPointInjection::pauseFailPoint(FailPoints::database_replicated_drop_pause_before_marking_replica);

        Coordination::Requests ops;
        add_check_replica_node(ops);
        ops.emplace_back(zkutil::makeSetRequest(replica_path, DROPPED_MARK, replica_stat.version));
        Coordination::Responses responses;
        auto code = current_zookeeper->tryMulti(ops, responses);
        if (code == Coordination::Error::ZOK)
            break;
        /// The node was changed or removed after it was read
        if (code != Coordination::Error::ZBADVERSION && code != Coordination::Error::ZNONODE)
            throw zkutil::KeeperMultiException(code, ops, responses);
    }
    createEmptyLogEntry(current_zookeeper);

    DatabaseAtomic::drop(context_);

    fiu_do_on(FailPoints::database_replicated_drop_before_removing_keeper_failed,
    {
        throw Exception(ErrorCodes::KEEPER_EXCEPTION, "Injecting fault when before removing keeper path from '{}'", replica_path);
    });

    /// The replica node has only leaf children, and our mark gave it the version `replica_stat.version + 1`
    bool replica_removed = false;
    while (true)
    {
        Strings replica_children;
        if (current_zookeeper->tryGetChildren(replica_path, replica_children) != Coordination::Error::ZOK)
            break;

        FailPointInjection::pauseFailPoint(FailPoints::database_replicated_drop_pause_before_removing_replica);

        Coordination::Requests ops;
        add_check_replica_node(ops);
        const size_t first_child_op = ops.size();
        for (const auto & child : replica_children)
            ops.emplace_back(zkutil::makeRemoveRequest(zkutil::joinZooKeeperPath(replica_path, child), -1));
        ops.emplace_back(zkutil::makeRemoveRequest(replica_path, replica_stat.version + 1));
        Coordination::Responses responses;
        auto code = current_zookeeper->tryMulti(ops, responses);
        if (code == Coordination::Error::ZOK)
        {
            replica_removed = true;
            break;
        }
        /// A listed child can disappear before the removal: the ephemeral `active` node of an expired session
        size_t failed_op = zkutil::getFailedOpIndex(code, responses);
        if (code != Coordination::Error::ZNONODE || failed_op < first_child_op || failed_op + 1 >= ops.size())
            break;
    }
    if (!replica_removed)
        LOG_WARNING(log, "Replica {} of database {} was removed or changed in Keeper after it was marked dropped, not removing it",
            replica_path, getDatabaseName());
    /// TODO it may leave garbage in ZooKeeper if the last node lost connection here
    if (replica_removed && current_zookeeper->tryRemove(zookeeper_path + "/replicas") == Coordination::Error::ZOK)
    {
        /// It was the last replica, remove all metadata
        current_zookeeper->tryRemoveRecursive(zookeeper_path);
    }

    fiu_do_on(FailPoints::database_replicated_drop_after_removing_keeper_failed,
    {
        throw Exception(ErrorCodes::KEEPER_EXCEPTION, "Injecting fault when after removing keeper path from '{}'", replica_path);
    });
}

void DatabaseReplicated::renameDatabase(ContextPtr query_context, const String & new_name)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::renameDatabase");

    const auto & settings = query_context->getSettingsRef();
    const ZooKeeperRetriesInfo retries_info{
        settings[Setting::keeper_max_retries],
        settings[Setting::keeper_retry_initial_backoff_ms],
        settings[Setting::keeper_retry_max_backoff_ms],
        query_context->getProcessListElement()};

    /// Writes the name that the database has. By then the rename is done, or it has failed with its own exception,
    /// and a failure of this write does not undo it. So the failure is not thrown: the write is repeated,
    /// see `repeatWriteOfNameToKeeper`.
    auto publish_name = [&]
    {
        try
        {
            ZooKeeperRetriesControl publish_retries{"DatabaseReplicated::publishNameInKeeper", log, retries_info};
            publish_retries.retryLoop([&] { publishNameInKeeper(); });
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot write the name of the database to Keeper after a rename, the write will be repeated");
        }
    };

    /// The name of the database in Keeper tells who may use its path. A rename cannot change the name of the database
    /// and the name in Keeper at once, and a request to Keeper can fail. So when the names are checked, the name is taken
    /// out of Keeper before the rename, and the name that the database has is written after it: a name that the database
    /// does not have anymore is not there at any moment. See the comment of `name_in_keeper_mutex`.
    if (!query_context->getAccessControl().doesKeeperPathOfAnotherObjectRequireAlterGrant())
    {
        /// The names are not checked: the database only writes its name after the rename.
        DatabaseAtomic::renameDatabase(query_context, new_name);
        publish_name();
        return;
    }

    /// A database that cannot start is not renamed, see `DatabaseAtomic::renameDatabase`.
    /// It is found out before the name is taken out.
    waitDatabaseStarted();

    /// If the name cannot be taken out, the database is not renamed.
    ZooKeeperRetriesControl withdraw_retries{"DatabaseReplicated::withdrawNameInKeeper", log, retries_info};
    withdraw_retries.retryLoop([&] { withdrawNameInKeeper(); });

    /// The name that the database has after that: the new one, or the one that it had if it is not renamed.
    /// Until it is written, the database has no name in Keeper.
    SCOPE_EXIT({ publish_name(); });

    DatabaseAtomic::renameDatabase(query_context, new_name);
}

void DatabaseReplicated::writeNameToKeeper(const ZooKeeperPtr & current_zookeeper)
{
    /// A database that is being renamed has no name in Keeper.
    const String name = is_name_in_keeper_withdrawn ? String() : getDatabaseName();
    const String db_name_path = zkutil::joinZooKeeperPath(zookeeper_path, FIRST_REPLICA_DATABASE_NAME);

    /// Until the name is written.
    name_in_keeper_is_outdated = true;

    auto error_code = current_zookeeper->trySet(db_name_path, name);
    if (error_code == Coordination::Error::ZNONODE)
    {
        /// The path of a database of a version that does not write the name.
        error_code = current_zookeeper->tryCreate(db_name_path, name, zkutil::CreateMode::Persistent);

        /// Another replica has created the node at the same moment.
        if (error_code == Coordination::Error::ZNODEEXISTS)
            error_code = current_zookeeper->trySet(db_name_path, name);

        /// If there is no path at all, there is nothing to write the name to.
        if (error_code == Coordination::Error::ZNONODE)
            error_code = Coordination::Error::ZOK;
    }
    if (error_code != Coordination::Error::ZOK)
        throw Coordination::Exception::fromPath(error_code, db_name_path);

    name_in_keeper_is_outdated = false;
}

void DatabaseReplicated::withdrawNameInKeeper()
{
    fiu_do_on(FailPoints::keeper_path_fail_to_withdraw_database_name,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault before the name of the database is taken out of Keeper");
    });

    std::lock_guard lock(name_in_keeper_mutex);

    /// From now on the node is written without the name, by whoever writes it.
    is_name_in_keeper_withdrawn = true;

    try
    {
        writeNameToKeeper(getZooKeeper());
    }
    catch (...)
    {
        /// The database is not going to be renamed. A request that has failed could reach Keeper,
        /// so the name is written once more: `name_in_keeper_is_outdated` is set.
        is_name_in_keeper_withdrawn = false;
        throw;
    }
}

void DatabaseReplicated::publishNameInKeeper()
{
    std::lock_guard lock(name_in_keeper_mutex);

    is_name_in_keeper_withdrawn = false;
    name_in_keeper_is_outdated = true;

    fiu_do_on(FailPoints::keeper_path_fail_to_publish_database_name,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault before the name of the database is written to Keeper");
    });

    writeNameToKeeper(getZooKeeper());
}

void DatabaseReplicated::repeatWriteOfNameToKeeper()
{
    if (!name_in_keeper_is_outdated)
        return;

    try
    {
        std::lock_guard lock(name_in_keeper_mutex);
        if (name_in_keeper_is_outdated)
            writeNameToKeeper(getZooKeeper());
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot write the name of the database to Keeper, the write will be repeated");
    }
}

void DatabaseReplicated::exchangeDatabase(ContextPtr query_context, IDatabase & other_database)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::exchangeDatabase");

    auto * other = typeid_cast<DatabaseReplicated *>(&other_database);
    if (!other)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Exchanging databases of different engines is not supported");

    /// The arguments of the engine are expanded on every load of the database, with the name it has by then.
    if (arguments_depend_on_database_name || other->arguments_depend_on_database_name)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Cannot exchange Replicated databases whose engine arguments contain the macro {{database}}");

    {
        /// The DDL workers apply the replication logs by the names of the databases. There is no wait for them,
        /// because the caller holds the locks that the entries of the logs need.
        std::unique_lock replay_lock{replay_mutex, std::try_to_lock};
        std::unique_lock other_replay_lock{other->replay_mutex, std::try_to_lock};
        if (!replay_lock || !other_replay_lock)
            throw Exception(ErrorCodes::UNFINISHED,
                "Cannot exchange databases {} and {}, because one of them is applying its replication log. Try again later",
                backQuoteIfNeed(getDatabaseName()), backQuoteIfNeed(other->getDatabaseName()));

        DatabaseAtomic::exchangeDatabase(query_context, other_database);
    }

    tryUpdateDatabaseNameInZooKeeper();
    other->tryUpdateDatabaseNameInZooKeeper();
}

void DatabaseReplicated::tryUpdateDatabaseNameInZooKeeper() const
{
    /// The node is for introspection only, and it is also written when the database is loaded.
    try
    {
        getZooKeeper()->set(zkutil::joinZooKeeperPath(zookeeper_path, FIRST_REPLICA_DATABASE_NAME), getDatabaseName());
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot write the new name of the database to ZooKeeper");
    }
}

void DatabaseReplicated::onDatabaseRenamed()
{
    setClusterLocked(nullptr, false /* all_groups */);
    setClusterLocked(nullptr, true /* all_groups */);
}

void DatabaseReplicated::stopReplication()
{
    try
    {
        /// Make sure startupDatabaseAsync doesn't start ddl_worker after stopReplication().
        waitDatabaseStarted();
    }
    catch (Exception & e)
    {
        if (e.code() != ErrorCodes::ASYNC_LOAD_CANCELED)
            tryLogCurrentException("DatabaseReplicated", "Async loading failed", LogsLevel::warning);
    }

    std::lock_guard lock{ddl_worker_mutex};
    if (ddl_worker)
        ddl_worker->shutdown();
}

void DatabaseReplicated::shutdown()
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::shutdown");

    /// DatabaseAtomic::shutdown() (below) is what releases this database's table references (the
    /// UUID -> storage mappings and the tables). stopReplication() runs first and can throw before
    /// we get there (e.g. a ZooKeeper timeout in the DDL worker's tryRemove). If we let that escape,
    /// the cleanup is skipped and the storages survive until DatabaseCatalog is destroyed at process
    /// exit, which aborts. So remember the first error, still run the cleanup, then rethrow it.
    std::exception_ptr first_error;
    try
    {
        fiu_do_on(FailPoints::database_replicated_throw_on_stop_replication,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault while stopping replication of database {}", backQuoteIfNeed(getDatabaseName()));
        });
        stopReplication();
    }
    catch (...)
    {
        first_error = std::current_exception();
        tryLogCurrentException(log, fmt::format("Failed to stop replication of database {}", backQuoteIfNeed(getDatabaseName())));
    }

    {
        std::lock_guard lock{ddl_worker_mutex};
        ddl_worker_initialized = false;
        replaceDDLWorkerUnlocked(nullptr);
    }

    DatabaseAtomic::shutdown();

    if (first_error)
        std::rethrow_exception(first_error);
}

void DatabaseReplicated::dropTable(ContextPtr local_context, const String & table_name, bool sync)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::dropTable");
    waitDatabaseStarted();

    auto txn = local_context->getZooKeeperMetadataTransaction();
    chassert(txn || !isDDLWorkerCurrentlyActive() || startsWith(table_name, ".inner_id.") || startsWith(table_name, ".tmp.inner_id."));
    if (txn && txn->isInitialQuery() && !txn->isCreateOrReplaceQuery())
    {
        String metadata_zk_path = zookeeper_path + "/metadata/" + escapeForFileName(table_name);
        txn->addOp(zkutil::makeRemoveRequest(metadata_zk_path, -1));
    }

    auto table = tryGetTable(table_name, getContext());
    if (!table)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table {} doesn't exist", table_name);
    if (table->getName() == "MaterializedView" || table->getName() == "SharedSet" || table->getName() == "SharedJoin"
        || table->getName() == "TimeSeries")
    {
        /// Drop inner tables here while the metadata transaction is available, so the background
        /// dropTableFinally task does not re-route the inner DROP through the replicated DDL log.
        /// Avoid recursive locking of metadata_mutex
        table->dropInnerTableIfAny(sync, local_context);
    }

    std::lock_guard lock{metadata_mutex};
    UInt64 new_digest = tables_metadata_digest;
    new_digest = common::subIgnoreOverflow(new_digest, getMetadataHash(table_name));
    if (txn && !txn->isCreateOrReplaceQuery() && !is_recovering)
        txn->addOp(zkutil::makeSetRequest(replica_path + "/digest", toString(new_digest), -1));

    DatabaseAtomic::dropTableImpl(local_context, table_name, sync);

    tables_metadata_digest = new_digest;
    assertDigest(local_context);
}

void DatabaseReplicated::renameTable(ContextPtr local_context, const String & table_name, IDatabase & to_database,
                                     const String & to_table_name, bool exchange, bool dictionary)
{
    auto txn = local_context->getZooKeeperMetadataTransaction();
    chassert(txn);

    if (this != &to_database)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Moving tables between databases is not supported for Replicated engine");
    if (table_name == to_table_name)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Cannot rename table to itself");
    if (!isTableExist(table_name, local_context))
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table {} does not exist", table_name);
    if (exchange && !to_database.isTableExist(to_table_name, local_context))
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table {} does not exist", to_table_name);

    waitDatabaseStarted();

    std::lock_guard lock{metadata_mutex};

    String statement = readMetadataFile(table_name);
    String statement_to;
    if (exchange)
        statement_to = readMetadataFile(to_table_name);

    if (txn->isInitialQuery())
    {
        String metadata_zk_path = zookeeper_path + "/metadata/" + escapeForFileName(table_name);
        String metadata_zk_path_to = zookeeper_path + "/metadata/" + escapeForFileName(to_table_name);

        String zk_statement;
        Coordination::Stat stat;
        String zk_statement_to;
        Coordination::Stat stat_to;

        /// When performing an ALTER operation on ReplicatedMergeTree tables,
        ///  we update the metadata in ZooKeeper before updating it locally.
        /// To prevent overwriting the new version of the metadata, we fetch and
        ///  use the latest version and ensure it hasn't changed using a version check.
        auto zookeeper = txn->getZooKeeper();
        zookeeper->tryGet(metadata_zk_path, zk_statement, &stat);
        zookeeper->tryGet(metadata_zk_path_to, zk_statement_to, &stat_to);

        if (!txn->isCreateOrReplaceQuery())
            txn->addOp(zkutil::makeRemoveRequest(metadata_zk_path, stat.version));

        if (exchange)
        {
            txn->addOp(zkutil::makeRemoveRequest(metadata_zk_path_to, stat_to.version));
            if (!txn->isCreateOrReplaceQuery())
                txn->addOp(zkutil::makeCreateRequest(metadata_zk_path, zk_statement_to, zkutil::CreateMode::Persistent));
        }

        /// In case of CREATE OR REPLACE there is no statement for the temporary table in ZK, so we use the local definition
        if (txn->isCreateOrReplaceQuery())
            txn->addOp(zkutil::makeCreateRequest(metadata_zk_path_to, statement, zkutil::CreateMode::Persistent));
        else
            txn->addOp(zkutil::makeCreateRequest(metadata_zk_path_to, zk_statement, zkutil::CreateMode::Persistent));
    }

    UInt64 new_digest = tables_metadata_digest;
    new_digest = common::subIgnoreOverflow(new_digest, DB::getMetadataHash(table_name, statement));
    new_digest = common::addIgnoreOverflow(new_digest, DB::getMetadataHash(to_table_name, statement));
    if (exchange)
    {
        new_digest = common::subIgnoreOverflow(new_digest, DB::getMetadataHash(to_table_name, statement_to));
        new_digest = common::addIgnoreOverflow(new_digest, DB::getMetadataHash(table_name, statement_to));
    }
    if (txn && !is_recovering)
        txn->addOp(zkutil::makeSetRequest(replica_path + "/digest", toString(new_digest), -1));

    DatabaseAtomic::renameTable(local_context, table_name, to_database, to_table_name, exchange, dictionary);

    tables_metadata_digest = new_digest;
    assertDigest(local_context);
}

void DatabaseReplicated::commitCreateTable(const ASTCreateQuery & query, const StoragePtr & table,
                       const String & table_metadata_tmp_path, const String & table_metadata_path,
                       const String & statement, ContextPtr query_context)
{
    auto txn = query_context->getZooKeeperMetadataTransaction();
    chassert(txn || !isDDLWorkerCurrentlyActive());

    /// For CREATE OR REPLACE, the metadata node for the temporary table is intentionally omitted
    /// from the transaction because renameTable will create it under the final name atomically.
    /// However, inner tables (`.inner_id.*`) are NOT renamed during the exchange — they keep
    /// their UUID-based name — so their metadata nodes must still be created here, as part of
    /// the rename transaction that commits everything. Without this, an explicit DROP TABLE
    /// after CREATE OR REPLACE would fail with a ZooKeeper "No node" error when trying to
    /// remove the inner table's metadata node.
    const bool is_inner_table = query.getTable().starts_with(".inner_id.");
    if (txn && txn->isInitialQuery() && (!txn->isCreateOrReplaceQuery() || is_inner_table))
    {
        String metadata_zk_path = zookeeper_path + "/metadata/" + escapeForFileName(query.getTable());
        /// zk::multi(...) will throw if `metadata_zk_path` exists
        txn->addOp(zkutil::makeCreateRequest(metadata_zk_path, statement, zkutil::CreateMode::Persistent));
    }

    std::lock_guard lock{metadata_mutex};
    UInt64 new_digest = tables_metadata_digest;
    new_digest = common::addIgnoreOverflow(new_digest, DB::getMetadataHash(query.getTable(), statement));
    if (txn && !txn->isCreateOrReplaceQuery() && !is_recovering)
        txn->addOp(zkutil::makeSetRequest(replica_path + "/digest", toString(new_digest), -1));

    DatabaseAtomic::commitCreateTable(query, table, table_metadata_tmp_path, table_metadata_path, statement, query_context);
    tables_metadata_digest = new_digest;

    /// commitCreateTable() commits the txn, so no need to try to attach it to txn
    assertDigest(query_context);
}

void DatabaseReplicated::commitAlterTable(const StorageID & table_id,
                                          const String & table_metadata_tmp_path, const String & table_metadata_path,
                                          const String & statement, ContextPtr query_context)
{
    auto txn = query_context->getZooKeeperMetadataTransaction();
    chassert(txn || !isDDLWorkerCurrentlyActive());
    if (txn && txn->isInitialQuery())
    {
        String metadata_zk_path = zookeeper_path + "/metadata/" + escapeForFileName(table_id.table_name);
        txn->addOp(zkutil::makeSetRequest(metadata_zk_path, statement, -1));
    }

    std::lock_guard lock{metadata_mutex};
    UInt64 new_digest = tables_metadata_digest;
    new_digest = common::subIgnoreOverflow(new_digest, getMetadataHash(table_id.table_name));
    new_digest = common::addIgnoreOverflow(new_digest, DB::getMetadataHash(table_id.table_name, statement));
    if (txn && !is_recovering)
        txn->addOp(zkutil::makeSetRequest(replica_path + "/digest", toString(new_digest), -1));

    DatabaseAtomic::commitAlterTable(table_id, table_metadata_tmp_path, table_metadata_path, statement, query_context);
    tables_metadata_digest = new_digest;

    /// commitCreateTable() commits the txn, so no need to try to attach it to txn
    assertDigest(query_context);
}


bool DatabaseReplicated::canExecuteReplicatedMetadataAlter() const
{
    /// ReplicatedMergeTree may call commitAlterTable from its background threads when executing ALTER_METADATA entries.
    /// It may update the metadata digest (both locally and in ZooKeeper)
    /// before DatabaseReplicatedDDLWorker::initializeReplication() has finished.
    /// We should not update metadata until the database is initialized.
    std::lock_guard lock{ddl_worker_mutex};
    return ddl_worker_initialized && ddl_worker->isCurrentlyActive();
}

void DatabaseReplicated::detachTablePermanently(ContextPtr local_context, const String & table_name)
{
    waitDatabaseStarted();

    if (!local_context->getServerSettings()[ServerSetting::database_replicated_allow_detach_permanently])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Support for DETACH TABLE PERMANENTLY is disabled");

    auto txn = local_context->getZooKeeperMetadataTransaction();
    chassert(txn || !isDDLWorkerCurrentlyActive());
    if (txn && txn->isInitialQuery())
    {
        /// We have to remove metadata from zookeeper, because we do not distinguish permanently detached tables
        /// from attached tables when recovering replica.
        String metadata_zk_path = zookeeper_path + "/metadata/" + escapeForFileName(table_name);
        txn->addOp(zkutil::makeRemoveRequest(metadata_zk_path, -1));
    }

    std::lock_guard lock{metadata_mutex};
    UInt64 new_digest = tables_metadata_digest;
    new_digest = common::subIgnoreOverflow(new_digest, getMetadataHash(table_name));
    if (txn && !is_recovering)
        txn->addOp(zkutil::makeSetRequest(replica_path + "/digest", toString(new_digest), -1));

    if (txn && !local_context->isInternalSubquery())
        txn->commit();      /// Commit point (a sort of) for Replicated database
    /// Before the local detach: writing the detached flag can fail after the table has left the tables map.
    tables_metadata_digest = new_digest;

    DatabaseAtomic::detachTablePermanently(local_context, table_name);
    assertDigest(local_context);
}

void DatabaseReplicated::removeDetachedPermanentlyFlag(ContextPtr local_context, const String & table_name, const String & table_metadata_path, bool attach)
{
    waitDatabaseStarted();

    auto txn = local_context->getZooKeeperMetadataTransaction();
    chassert(txn || !isDDLWorkerCurrentlyActive());
    if (txn && txn->isInitialQuery() && attach)
    {
        String metadata_zk_path = zookeeper_path + "/metadata/" + escapeForFileName(table_name);
        String statement = readMetadataFile(table_name);
        txn->addOp(zkutil::makeCreateRequest(metadata_zk_path, statement, zkutil::CreateMode::Persistent));
    }

    std::lock_guard lock{metadata_mutex};
    UInt64 new_digest = tables_metadata_digest;
    if (attach)
    {
        new_digest = common::addIgnoreOverflow(new_digest, getMetadataHash(table_name));
        if (txn && !is_recovering)
            txn->addOp(zkutil::makeSetRequest(replica_path + "/digest", toString(new_digest), -1));
    }

    DatabaseAtomic::removeDetachedPermanentlyFlag(local_context, table_name, table_metadata_path, attach);
    tables_metadata_digest = new_digest;

    /// In case of create it is called from the DatabaseReplicated::commitCreateTable() when lock already held
    if (attach)
    {
        assertDigestInTransactionOrInline(local_context, txn);
    }
}

void DatabaseReplicated::adjustDigestOnTableLostFromRestart(const String & table_name)
{
    std::lock_guard lock{metadata_mutex};
    tables_metadata_digest = common::subIgnoreOverflow(tables_metadata_digest, getMetadataHash(table_name));
    LOG_WARNING(log, "Table {} was lost from in-memory tables map due to failed SYSTEM RESTART REPLICA. "
                     "Adjusted in-memory digest to {}. The table will be restored on server restart or recovery.",
                table_name, tables_metadata_digest);
}

String DatabaseReplicated::readMetadataFile(const String & table_name) const
{
    auto db_disk = getDisk();
    auto file_path = getObjectMetadataPath(table_name);
    return DB::readMetadataFile(db_disk, file_path);
}


std::vector<std::pair<ASTPtr, StoragePtr>>
DatabaseReplicated::getTablesForBackup(const FilterByNameFunction & filter, const ContextPtr &) const
{
    waitDatabaseStarted();

    /// Here we read metadata from ZooKeeper. We could do that by simple call of DatabaseAtomic::getTablesForBackup() however
    /// reading from ZooKeeper is better because thus we won't be dependent on how fast the replication queue of this database is.
    auto zookeeper = getZooKeeper();

    /// Read `/max_log_ptr` together with its `Stat` so we can pin the database identity
    /// (`czxid` of the node) at this point. The expected `czxid` is forwarded to
    /// `getConsistentMetadataSnapshotImpl`, which rejects the snapshot if it observes a
    /// different identity at function entry. Without this, a `DROP`+recreate that lands
    /// between this read and `getConsistentMetadataSnapshotImpl`'s own initial read can
    /// advance both the value and the `czxid` to the new database, after which all
    /// in-function checks compare new-to-new and silently substitute the wrong instance.
    ///
    /// The residual window *before* this first read — where the backup collector still holds a
    /// stale `DatabaseReplicated` object (looked up earlier in the same attempt) and a `DROP`+recreate
    /// completes before we read `/max_log_ptr` here — cannot make the *written* backup substitute a
    /// different database. `BackupEntriesCollector` re-gathers all metadata from scratch on every
    /// attempt: it clears `database_infos`/`table_infos` and re-fetches a fresh `DatabasePtr` from
    /// `DatabaseCatalog`, so a stale object never carries across attempts, and `compareWithPrevious`
    /// requires two consecutive attempts to agree on both the database `CREATE` text and the full
    /// table set. A transitional attempt that mixes the stale object's old `CREATE` (different UUID)
    /// with the recreated subtree's new tables therefore disagrees with the next (all-new) attempt
    /// and is discarded; the loop converges to a consistent snapshot of the current database or fails
    /// with `INCONSISTENT_METADATA_FOR_BACKUP` at the deadline. The `czxid` pinning below only has to
    /// close the narrower intra-operation window between this read and the reads inside
    /// `getConsistentMetadataSnapshotImpl`.
    /// Use `tryGet` (not `get`): a concurrent `DROP DATABASE` can remove the Keeper subtree after
    /// the backup captured this (now stale) `DatabaseReplicated` object but before this read. Map
    /// the missing node to the same `CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT` that
    /// `getConsistentMetadataSnapshotImpl` surfaces for the drop/recreate race, instead of leaking
    /// a generic Keeper `ZNONODE` to the caller.
    Coordination::Stat snapshot_version_stat;
    String snapshot_version_str;
    if (!zookeeper->tryGet(zookeeper_path + "/max_log_ptr", snapshot_version_str, &snapshot_version_stat))
    {
        throw Exception(
            ErrorCodes::CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT,
            "Replicated database was dropped and a new one was created at the same Keeper path during the operation "
            "(max_log_ptr node missing before backup snapshot start)");
    }
    UInt32 snapshot_version = parse<UInt32>(snapshot_version_str);

    /// Test-only: deterministically reproduce the DROP+RECREATE race that originally
    /// surfaced as a `chassert(max_log_ptr == new_max_log_ptr)` LOGICAL_ERROR. The test
    /// enables this failpoint, submits a backup, waits for the pause, runs DROP+RECREATE
    /// to give `/max_log_ptr` a new `czxid`, then notifies the failpoint. On resume,
    /// `getConsistentMetadataSnapshotImpl` is called with the `czxid` captured above as
    /// `expected_max_log_ptr_czxid`; because this pause happens before that call, the
    /// recreate is caught by the function's entry-time `czxid` identity check (which
    /// fires regardless of whether the new pointer ended up below or above the original),
    /// not by the in-loop `max_log_ptr > new_max_log_ptr` rollback guard. Either way it
    /// throws `Replicated database was dropped` instead of firing the pre-fix chassert /
    /// retry-exhaustion path. The rollback guard itself is exercised separately by
    /// `04320_backup_replicated_db_recreate_rollback_guard.sh`, which pauses after the
    /// entry-time identity check via `database_replicated_pause_after_snapshot_identity_check`.
    FailPointInjection::pauseFailPoint(FailPoints::database_replicated_pause_after_reading_log_pointer);

    auto snapshot = getConsistentMetadataSnapshotImpl(
        zookeeper, filter, /* max_retries= */ 20, snapshot_version, snapshot_version_stat.czxid);

    std::vector<std::pair<ASTPtr, StoragePtr>> res;
    for (const auto & [table_name, metadata] : snapshot)
    {
        ParserCreateQuery parser;
        auto create_table_query = parseQuery(
            parser, metadata, 0, getContext()->getSettingsRef()[Setting::max_parser_depth], getContext()->getSettingsRef()[Setting::max_parser_backtracks]);

        auto & create = create_table_query->as<ASTCreateQuery &>();
        create.attach = false;
        create.setTable(table_name);
        create.setDatabase(getDatabaseName());

        StoragePtr storage;
        if (create.uuid != UUIDHelpers::Nil)
            storage = DatabaseCatalog::instance().tryGetByUUID(create.uuid).second;

        /// Pointer `storage` is allowed to be null here (that means that this storage exists on other replicas
        /// but it has not been created on this replica yet).

        /// There is no need to call `storage->applyMetadataChangesToCreateQueryForBackup()` here
        /// because a consistent metadata snapshot contains table definitions with already applied metadata changes.

        res.emplace_back(create_table_query, storage);
    }

    return res;
}


void DatabaseReplicated::createTableRestoredFromBackup(
    const ASTPtr & create_table_query,
    ContextMutablePtr local_context,
    std::shared_ptr<IRestoreCoordination> restore_coordination,
    UInt64 timeout_ms)
{
    auto component_guard = Coordination::setCurrentComponent("DatabaseReplicated::createTableRestoredFromBackup");
    waitDatabaseStarted();

    /// Because of the replication multiple nodes can try to restore the same tables again and failed with "Table already exists"
    /// because of some table could be restored already on other node and then replicated to this node.
    /// To solve this problem we use the restore coordination: the first node calls
    /// IRestoreCoordination::acquireCreatingTableInReplicatedDatabase() and then for other nodes this function returns false which means
    /// this table is already being created by some other node.
    String table_name = create_table_query->as<const ASTCreateQuery &>().getTable();
    bool acquired = restore_coordination->acquireCreatingTableInReplicatedDatabase(getZooKeeperPath(), table_name);
    /// Pretend that another replica has acquired the creation of the table but has not created it (yet).
    fiu_do_on(FailPoints::database_replicated_restore_table_created_by_other_replica, { acquired = false; });
    if (acquired)
    {
        DatabaseAtomic::createTableRestoredFromBackup(create_table_query, local_context, restore_coordination, timeout_ms);
    }

    /// Wait until the table is actually created no matter if it's created by the current or another node and replicated to the
    /// current node afterwards. We have to wait because `RestorerFromBackup` is going to restore data of the table then.
    /// TODO: The following code doesn't look very reliable, probably we need to rewrite it somehow.
    auto timeout = std::chrono::milliseconds{timeout_ms};
    auto start_time = std::chrono::steady_clock::now();
    /// Check for cancellation (`KILL QUERY`, or the cancellation of all backups and restores on shutdown)
    /// as `RestorerFromBackup` does: otherwise a cancelled restore keeps waiting here for the whole timeout.
    auto process_list_element = local_context->getProcessListElementSafe();
    while (!isTableExist(table_name, local_context))
    {
        if (process_list_element)
            process_list_element->checkTimeLimit();

        waitForReplicaToProcessAllEntries(50);

        auto elapsed = std::chrono::steady_clock::now() - start_time;
        if (elapsed > timeout)
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                            "Couldn't restore table {}.{} on other node or sync it (elapsed {})",
                            backQuoteIfNeed(getDatabaseName()), backQuoteIfNeed(table_name), to_string(elapsed));
    }
}

bool DatabaseReplicated::shouldReplicateQuery(const ContextPtr & query_context, const ASTPtr & query_ptr) const
{
    if (query_context->getClientInfo().is_replicated_database_internal)
        return false;

    /// we never replicate KeeperMap operations for some types of queries because it doesn't make sense
    const auto is_keeper_map_table = [&](const ASTPtr & ast)
    {
        auto table_id = query_context->resolveStorageID(ast, Context::ResolveOrdinary);
        StoragePtr table = DatabaseCatalog::instance().getTable(table_id, query_context);

        return castStorage<StorageKeeperMap>(table, DeferredTable::Load) != nullptr;
    };

    const auto is_replicated_table = [&](const ASTPtr & ast)
    {
        auto table_id = query_context->resolveStorageID(ast, Context::ResolveOrdinary);
        StoragePtr table = DatabaseCatalog::instance().getTable(table_id, query_context);

        return table->supportsReplication();
    };

    const auto has_many_shards = [&]()
    {
        /// If there is only 1 shard then there is no need to replicate some queries.
        auto current_cluster = tryGetCluster();
        return
            !current_cluster || /// Couldn't get the cluster, so we don't know how many shards there are.
            current_cluster->getShardsInfo().size() > 1;
    };

    /// Some ALTERs are not replicated on database level
    if (const auto * alter = query_ptr->as<const ASTAlterQuery>())
    {
        if (alter->isAttachAlter() || alter->isFetchAlter() || alter->isDropPartitionAlter() || alter->isFreezeAlter()
            || alter->isUnlockSnapshot() || alter->isReplacePartitionAlter())
            return false;

        /// A `KeeperMap` `ALTER` the storage applies rewrites the `CREATE` statement kept in Keeper and
        /// needs a metadata transaction, so this predicate is deliberately wider than the storage's set.
        if (is_keeper_map_table(query_ptr) && !alter->isSettingsOrCommentAlter())
            return false;

        if (has_many_shards() || !is_replicated_table(query_ptr))
            return true;

        try
        {
            /// Metadata alter should go through database
            for (const auto & child : alter->command_list->children)
                if (AlterCommand::parse(child->as<ASTAlterCommand>()))
                    return true;

            /// It's ALTER PARTITION or mutation, doesn't involve database
            return false;
        }
        catch (...)
        {
            tryLogCurrentException(log);
        }

        return true;
    }

    /// DROP DATABASE is not replicated
    if (const auto * drop = query_ptr->as<const ASTDropQuery>())
    {
        if (drop->table.get())
            return drop->kind != ASTDropQuery::Truncate || !is_keeper_map_table(query_ptr);

        return false;
    }

    if (query_ptr->as<const ASTDeleteQuery>() || query_ptr->as<const ASTUpdateQuery>())
    {
        if (is_keeper_map_table(query_ptr))
            return false;

        return has_many_shards() || !is_replicated_table(query_ptr);
    }

    return true;
}

void registerDatabaseReplicated(DatabaseFactory & factory);
void registerDatabaseReplicated(DatabaseFactory & factory)
{
    auto create_fn = [](const DatabaseFactory::Arguments & args)
    {
        auto * engine_define = args.create_query.storage;
        ASTFunction * engine = engine_define->engine;

        /// Fill in default parameters
        if (!args.create_query.attach) // STYLE_CHECK_ALLOW_ATTACH_FLAG
        {
            if (!engine->arguments)
            {
                engine->arguments = make_intrusive<ASTExpressionList>();
                engine->children.push_back(engine->arguments);
            }

            auto settings = args.context->getDatabaseReplicatedSettings();
            if (engine->arguments->children.empty())
                engine->arguments->children.emplace_back(make_intrusive<ASTLiteral>(settings[DatabaseReplicatedSetting::default_replica_path].value));
            if (engine->arguments->children.size() == 1)
                engine->arguments->children.emplace_back(make_intrusive<ASTLiteral>(settings[DatabaseReplicatedSetting::default_replica_shard_name].value));
            if (engine->arguments->children.size() == 2)
                engine->arguments->children.emplace_back(make_intrusive<ASTLiteral>(settings[DatabaseReplicatedSetting::default_replica_name].value));
        }

        if (!engine->arguments || engine->arguments->children.size() != 3)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Replicated database requires 3 arguments: zookeeper path, shard name and replica name");

        auto & arguments = engine->arguments->children;
        for (auto & engine_arg : arguments)
            engine_arg = evaluateConstantExpressionOrIdentifierAsLiteral(engine_arg, args.context);

        String zookeeper_path = safeGetLiteralValue<String>(arguments[0], "Replicated");
        String shard_name = safeGetLiteralValue<String>(arguments[1], "Replicated");
        String replica_name  = safeGetLiteralValue<String>(arguments[2], "Replicated");

        /// Expand macros.
        Macros::MacroExpansionInfo info;
        info.expand_for_database = true;
        info.table_id.database_name = args.database_name;

        const bool is_on_cluster = args.context->isDDLOrOnClusterInternal();
        /// Allow implicit {uuid} macros only for zookeeper_path in ON CLUSTER queries
        /// and if UUID was explicitly passed in CREATE DATABASE (like for ATTACH)
        bool allow_uuid_macro = is_on_cluster || args.create_query.attach || args.create_query.has_uuid; // STYLE_CHECK_ALLOW_ATTACH_FLAG
        if (allow_uuid_macro)
            info.table_id.uuid = args.uuid;
        zookeeper_path = args.context->getMacros()->expand(zookeeper_path, info);
        auto zookeeper_name = zkutil::extractZooKeeperName(zookeeper_path);
        zookeeper_path = zkutil::extractZooKeeperPath(zookeeper_path, /*check_starts_with_slash*/false);

        info.level = 0;
        info.table_id.uuid = UUIDHelpers::Nil;
        shard_name = args.context->getMacros()->expand(shard_name, info);

        info.level = 0;
        replica_name = args.context->getMacros()->expand(replica_name, info);

        /// The path may be the one of another database. Only a definition that the user supplies now is checked:
        /// a `CREATE`, a full-syntax `ATTACH` and a `RESTORE`, whose backup may be written by the user.
        /// The database repeats the check before it creates the path, and if it finds out that it is one more replica
        /// of a database that exists.
        std::function<KeeperPathConditions()> check_access_to_keeper_path;
        if (!args.isLoadingFromExistingMetadata() && !args.create_query.attach_short_syntax)
        {
            check_access_to_keeper_path = [context = args.context, zookeeper_name, zookeeper_path, database_name = args.database_name]
            {
                return checkAccessToKeeperPath(
                    context, zookeeper_name, zookeeper_path, KeeperPathKind::ReplicatedDatabase, database_name, /* table_name= */ {});
            };
            check_access_to_keeper_path();
        }

        const auto & initial_storage_settings = args.context->getDatabaseReplicatedSettings();
        DatabaseReplicatedSettings database_replicated_settings{initial_storage_settings};

        /// Whether the definition is replayed from stored metadata (startup, short-syntax ATTACH, RESTORE)
        /// rather than supplied by the user now. A full-syntax ATTACH is user input, validated like CREATE.
        /// Not `args.internal`: wrappers such as `PARALLEL WITH` run fresh user statements as internal queries.
        const bool loading_from_existing_metadata = args.is_metadata_replay
            || args.create_query.attach_short_syntax
            || args.is_restore_from_backup
            || isLoadingFromExistingMetadata(args.mode);

        if (engine_define->settings)
            database_replicated_settings.loadFromQuery(*engine_define, loading_from_existing_metadata);

        auto database = std::make_shared<DatabaseReplicated>(
            args.database_name,
            args.metadata_path,
            args.uuid,
            zookeeper_name,
            zookeeper_path,
            shard_name,
            replica_name,
            info.expanded_database,
            std::move(database_replicated_settings), loading_from_existing_metadata, args.context);
        database->setCheckOfAccessToKeeperPath(std::move(check_access_to_keeper_path));
        return database;
    };
    factory.registerDatabase("Replicated", create_fn, SecretArgumentsSpec{}, {.supports_arguments = true, .supports_settings = true, .has_builtin_setting_fn = DatabaseReplicatedSettings::hasBuiltin}, Documentation{
        .description = R"DOCS_MD(
The engine is based on the [Atomic](/reference/engines/database-engines/atomic) engine. It supports replication of metadata via DDL log being written to ZooKeeper and executed on all of the replicas for a given database.

One ClickHouse server can have multiple replicated databases running and updating at the same time. But there can't be multiple replicas of the same replicated database.

## Creating a database {#creating-a-database}
```sql
CREATE DATABASE testdb [UUID '...'] ENGINE = Replicated('zoo_path', 'shard_name', 'replica_name') [SETTINGS ...]
```

**Engine Parameters**

- `zoo_path` — ZooKeeper path. The same ZooKeeper path corresponds to the same database.
- `shard_name` — Shard name. Database replicas are grouped into shards by `shard_name`.
- `replica_name` — Replica name. Replica names must be different for all replicas of the same shard.

Parameters can be omitted, in such case missing parameters are substituted with defaults.

If `zoo_path` contains macro `{uuid}`, it is required to specify explicit UUID or add [ON CLUSTER](/reference/statements/distributed-ddl) to create statement to ensure all replicas use the same UUID for this database.

For [ReplicatedMergeTree](/reference/engines/table-engines/mergetree-family/replication) tables if no arguments provided, then default arguments are used: `/clickhouse/tables/{uuid}/{shard}` and `{replica}`. These can be changed in the server settings [default_replica_path](/reference/settings/server-settings/settings/default-replica#default_replica_path) and [default_replica_name](/reference/settings/server-settings/settings/default-replica#default_replica_name). Macro `{uuid}` is unfolded to table's uuid, `{shard}` and `{replica}` are unfolded to values from server config, not from database engine arguments. But in the future, it will be possible to use `shard_name` and `replica_name` of Replicated database.

Auxiliary ZooKeeper cluster is also supported for storing metadata of a replicated database instead of using the default ZooKeeper cluster. We can use SQL to create the replicated database with auxiliary ZooKeeper cluster as follows:

```sql
CREATE DATABASE database_name ENGINE = Replicated('zookeeper_name_configured_in_auxiliary_zookeepers:path', 'shard_name', 'replica_name')
```

## Specifics and recommendations {#specifics-and-recommendations}

DDL queries with `Replicated` database work in a similar way to [ON CLUSTER](/reference/statements/distributed-ddl) queries, but with minor differences.

First, the DDL request tries to execute on the initiator (the host that originally received the request from the user). If the request is not fulfilled, then the user immediately receives an error, other hosts do not try to fulfill it. If the request has been successfully completed on the initiator, then all other hosts will automatically retry until they complete it. The initiator will try to wait for the query to be completed on other hosts (no longer than [distributed_ddl_task_timeout](/reference/settings/session-settings/distributed-ddl#distributed_ddl_task_timeout)) and will return a table with the query execution statuses on each host.

The behavior in case of errors is regulated by the [distributed_ddl_output_mode](/reference/settings/session-settings/distributed-ddl#distributed_ddl_output_mode) setting, for a `Replicated` database it is better to set it to `null_status_on_timeout` — i.e. if some hosts did not have time to execute the request for [distributed_ddl_task_timeout](/reference/settings/session-settings/distributed-ddl#distributed_ddl_task_timeout), then do not throw an exception, but show the `NULL` status for them in the table.

The [system.clusters](/reference/system-tables/clusters) system table contains a cluster named like the replicated database, which consists of all replicas of the database. This cluster is updated automatically when creating/deleting replicas, and it can be used for [Distributed](/reference/engines/table-engines/special/distributed) tables.

When creating a new replica of the database, this replica creates tables by itself. If the replica has been unavailable for a long time and has lagged behind the replication log — it checks its local metadata with the current metadata in ZooKeeper, moves the extra tables with data to a separate non-replicated database (so as not to accidentally delete anything superfluous), creates the missing tables, updates the table names if they have been renamed. The data is replicated at the `ReplicatedMergeTree` level, i.e. if the table is not replicated, the data will not be replicated (the database is responsible only for metadata).

[`ALTER TABLE FREEZE|ATTACH|FETCH|DROP|DROP DETACHED|DETACH PARTITION|PART`](/reference/statements/alter/partition) queries are allowed but not replicated. The database engine will only add/fetch/remove the partition/part to the current replica. However, if the table itself uses a Replicated table engine, then the data will be replicated after using `ATTACH`.

The other table of [`MOVE PARTITION ... TO TABLE`](/reference/statements/alter/partition#move-partition-to-table) and [`REPLACE PARTITION ... FROM`](/reference/statements/alter/partition#replace-partition) must be in the same database when the query is replicated: a table of another database is a different table on each replica, so such a query is refused.

In case you need only configure a cluster without maintaining table replication, refer to [Cluster Discovery](/guides/oss/deployment-and-scaling/cluster-discovery) feature.

## Usage example {#usage-example}

Creating a cluster with three hosts:

```sql
node1 :) CREATE DATABASE r ENGINE=Replicated('some/path/r','shard1','replica1');
node2 :) CREATE DATABASE r ENGINE=Replicated('some/path/r','shard1','other_replica');
node3 :) CREATE DATABASE r ENGINE=Replicated('some/path/r','other_shard','{replica}');
```

Creating database on cluster with implicit parameters:

```sql
CREATE DATABASE r ON CLUSTER default ENGINE=Replicated;
```

Running the DDL-query:

```sql
CREATE TABLE r.rmt (n UInt64) ENGINE=ReplicatedMergeTree ORDER BY n;
```

```text
┌─────hosts────────────┬──status─┬─error─┬─num_hosts_remaining─┬─num_hosts_active─┐
│ shard1|replica1      │    0    │       │          2          │        0         │
│ shard1|other_replica │    0    │       │          1          │        0         │
│ other_shard|r1       │    0    │       │          0          │        0         │
└──────────────────────┴─────────┴───────┴─────────────────────┴──────────────────┘
```

Showing the system table:

```sql
SELECT cluster, shard_num, replica_num, host_name, host_address, port, is_local
FROM system.clusters WHERE cluster='r';
```

```text
┌─cluster─┬─shard_num─┬─replica_num─┬─host_name─┬─host_address─┬─port─┬─is_local─┐
│ r       │     1     │      1      │   node3   │  127.0.0.1   │ 9002 │     0    │
│ r       │     2     │      1      │   node2   │  127.0.0.1   │ 9001 │     0    │
│ r       │     2     │      2      │   node1   │  127.0.0.1   │ 9000 │     1    │
└─────────┴───────────┴─────────────┴───────────┴──────────────┴──────┴──────────┘
```

Creating a distributed table and inserting the data:

```sql
node2 :) CREATE TABLE r.d (n UInt64) ENGINE=Distributed('r','r','rmt', n % 2);
node3 :) INSERT INTO r.d SELECT * FROM numbers(10);
node1 :) SELECT materialize(hostName()) AS host, groupArray(n) FROM r.d GROUP BY host;
```

```text
┌─hosts─┬─groupArray(n)─┐
│ node3 │  [1,3,5,7,9]  │
│ node2 │  [0,2,4,6,8]  │
└───────┴───────────────┘
```

Adding replica on the one more host:

```sql
node4 :) CREATE DATABASE r ENGINE=Replicated('some/path/r','other_shard','r2');
```

Adding replica on the one more host if macro `{uuid}` is used in `zoo_path`:
```sql
node1 :) SELECT uuid FROM system.databases WHERE database='r';
node4 :) CREATE DATABASE r UUID '<uuid from previous query>' ENGINE=Replicated('some/path/{uuid}','other_shard','r2');
```

The cluster configuration will look like this:

```text
┌─cluster─┬─shard_num─┬─replica_num─┬─host_name─┬─host_address─┬─port─┬─is_local─┐
│ r       │     1     │      1      │   node3   │  127.0.0.1   │ 9002 │     0    │
│ r       │     1     │      2      │   node4   │  127.0.0.1   │ 9003 │     0    │
│ r       │     2     │      1      │   node2   │  127.0.0.1   │ 9001 │     0    │
│ r       │     2     │      2      │   node1   │  127.0.0.1   │ 9000 │     1    │
└─────────┴───────────┴─────────────┴───────────┴──────────────┴──────┴──────────┘
```

The distributed table also will get data from the new host:

```sql
node2 :) SELECT materialize(hostName()) AS host, groupArray(n) FROM r.d GROUP BY host;
```

```text
┌─hosts─┬─groupArray(n)─┐
│ node2 │  [1,3,5,7,9]  │
│ node4 │  [0,2,4,6,8]  │
└───────┴───────────────┘
```

## Settings {#settings}
The following settings are supported:

<Note>
The `default_replica_path`, `default_replica_shard_name` and `default_replica_name` settings were introduced in ClickHouse 25.10. On earlier versions these settings are not recognized, and configuring them fails with `Code: 115. DB::Exception: Unknown setting '<name>': in DatabaseReplicated config`.
</Note>

| Setting                                                                      | Default                        | Description                                                                                                                                                                                                                                                                                                                           |
|------------------------------------------------------------------------------|--------------------------------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `max_broken_tables_ratio`                                                    | 1                              | Do not recover replica automatically if the ratio of staled tables to all tables is greater                                                                                                                                                                                                                                           |
| `max_replication_lag_to_enqueue`                                             | 50                             | Replica will throw exception on attempt to execute query if its replication lag greater. Must be greater than `0`; `0` is rejected with `BAD_ARGUMENTS` (minimum is `1`)                                                                                                                                                              |
| `wait_entry_commited_timeout_sec`                                            | 3600                           | Replicas will try to cancel query if timeout exceed, but initiator host has not executed it yet                                                                                                                                                                                                                                       |
| `collection_name`                                                            |                                | A name of a collection defined in server's config where all info for cluster authentication is defined                                                                                                                                                                                                                                |
| `check_consistency`                                                          | true                           | Check consistency of local metadata and metadata in Keeper, do replica recovery on inconsistency                                                                                                                                                                                                                                      |
| `max_retries_before_automatic_recovery`                                      | 10                             | Max number of attempts to execute a queue entry before marking replica as lost recovering it from snapshot (0 means infinite)                                                                                                                                                                                                         |
| `allow_skipping_old_temporary_tables_ddls_of_refreshable_materialized_views` | false                          | If enabled, when processing DDLs in Replicated databases, it skips creating and exchanging DDLs of the temporary tables of refreshable materialized views if possible                                                                                                                                                                 |
| `logs_to_keep`                                                               | 1000                           | Default number of logs to keep in ZooKeeper for Replicated database. The value must not exceed `2147483647`; a larger value is rejected with `BAD_ARGUMENTS` in a user-supplied definition (`CREATE` or a full-syntax `ATTACH`) and clamped with a warning when existing metadata is replayed |
| `default_replica_path`                                                       | `/clickhouse/databases/{uuid}` | The path to the database in ZooKeeper. Used during database creation if arguments are omitted.                                                                                                                                                                                                                                        |
| `default_replica_shard_name`                                                 | `{shard}`                      | The shard name of the replica in the database. Used during database creation if arguments are omitted.                                                                                                                                                                                                                                |
| `default_replica_name`                                                       | `{replica}`                    | The name of the replica in the database. Used during database creation if arguments are omitted.                                                                                                                                                                                                                                      |
| `internal_replication`                                                       | false                          | Whether a Distributed table created with the cluster of this Replicated database will send data to one of replicas (internal replication means that cluster's replicas do replication by themselves) or to all replicas (no internal replication means that the Distributed table will send the inserted data to all of the replicas) |

Default values may be overwritten in the configuration file
```xml
<clickhouse>
    <database_replicated>
        <max_broken_tables_ratio>0.75</max_broken_tables_ratio>
        <max_replication_lag_to_enqueue>100</max_replication_lag_to_enqueue>
        <wait_entry_commited_timeout_sec>1800</wait_entry_commited_timeout_sec>
        <collection_name>postgres1</collection_name>
        <check_consistency>false</check_consistency>
        <max_retries_before_automatic_recovery>5</max_retries_before_automatic_recovery>
        <default_replica_path>/clickhouse/databases/{uuid}</default_replica_path>
        <default_replica_shard_name>{shard}</default_replica_shard_name>
        <default_replica_name>{replica}</default_replica_name>
        <internal_replication>false</internal_replication>
    </database_replicated>
</clickhouse>
```
)DOCS_MD",
        .syntax = "ENGINE = Replicated('zoo_path', 'shard_name', 'replica_name')",
        .related = {"Atomic"}});
}

BlockIO DatabaseReplicated::getQueryStatus(
    const String & zookeeper_name,
    const String & node_path,
    const String & replicas_path,
    ContextPtr context_,
    const Strings & hosts_to_wait,
    DDLGuardPtr && database_guard)
{
    BlockIO io;
    if (context_->getSettingsRef()[Setting::distributed_ddl_task_timeout] == 0)
        return io;

    auto source = std::make_shared<ReplicatedDatabaseQueryStatusSource>(zookeeper_name, node_path, replicas_path, context_, hosts_to_wait, std::move(database_guard));
    io.pipeline = QueryPipeline(std::move(source));

    if (context_->getSettingsRef()[Setting::distributed_ddl_output_mode] == DistributedDDLOutputMode::NONE
        || context_->getSettingsRef()[Setting::distributed_ddl_output_mode] == DistributedDDLOutputMode::NONE_ONLY_ACTIVE)
        io.pipeline.complete(std::make_shared<EmptySink>(io.pipeline.getSharedHeader()));

    return io;
}
}
