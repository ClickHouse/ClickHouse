#pragma once

#include <Core/Types.h>
#include <Interpreters/Cluster.h>
#include <Interpreters/DDLGuard.h>
#include <Common/OpenTelemetryTracingContext.h>
#include <Common/SettingsChanges.h>
#include <Common/ZooKeeper/Types.h>
#include <Common/ZooKeeper/ZooKeeperPathUtils.h>
#include <filesystem>
#include <optional>
#include <utility>
#include <vector>

namespace Poco
{
class Logger;
}

namespace zkutil
{
class ZooKeeper;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

class ASTQueryWithOnCluster;
using ZooKeeperPtr = std::shared_ptr<zkutil::ZooKeeper>;
using ClusterPtr = std::shared_ptr<Cluster>;
class DatabaseReplicated;

class ZooKeeperMetadataTransaction;
using ZooKeeperMetadataTransactionPtr = std::shared_ptr<ZooKeeperMetadataTransaction>;

struct HostID
{
    String host_name;
    UInt16 port{};

    HostID() = default;

    explicit HostID(const Cluster::Address & address)
        : host_name(address.host_name), port(address.port) {}

    HostID(const String & host_name_, UInt16 port_)
        : host_name(host_name_), port(port_) {}

    static HostID fromString(const String & host_port_str);

    [[nodiscard]] String toString() const
    {
        return Cluster::Address::toString(host_name, port);
    }

    [[nodiscard]] String readableString() const;

    [[nodiscard]] bool isLocalAddress(UInt16 clickhouse_port) const;
    [[nodiscard]] bool isLoopbackHost() const;

    static String applyToString(const HostID & host_id)
    {
        return host_id.toString();
    }
};


struct DDLLogEntry
{
    /// The oldest supported version.
    static constexpr const UInt64 NORMALIZE_CREATE_ON_INITIATOR_VERSION = 3;
    static constexpr const UInt64 OPENTELEMETRY_ENABLED_VERSION = 4;
    static constexpr const UInt64 PRESERVE_INITIAL_QUERY_ID_VERSION = 5;
    static constexpr const UInt64 BACKUP_RESTORE_FLAG_IN_ZK_VERSION = 6;
    static constexpr const UInt64 PARENT_TABLE_UUID_VERSION = 7;
    static constexpr const UInt64 INITIATOR_USER_VERSION = 8;
    /// Add new version here

    /// Remember to update the value below once new version is added
    static constexpr const UInt64 DDL_ENTRY_FORMAT_MAX_VERSION = 8;

    /// Servers that wrote version 3 as 2 reject version 3 in a mixed-version cluster.
    UInt64 version = OPENTELEMETRY_ENABLED_VERSION;
    String query;
    std::vector<HostID> hosts;
    String initiator; // optional
    std::optional<SettingsChanges> settings;
    OpenTelemetry::TracingContext tracing_context;
    String initial_query_id;
    bool is_backup_restore = false;
    /// If present, this entry should be executed only if table with this uuid exists.
    /// Only for DatabaseReplicated.
    std::optional<UUID> parent_table_uuid;

    String initiator_user;
    Strings initiator_user_roles;

    void setSettingsIfRequired(ContextPtr context);
    /// The version becomes at least `INITIATOR_USER_VERSION`, so that the entry stores the user.
    void setInitiatorUserIfRequired(ContextPtr context);
    [[nodiscard]] String toString() const;
    void parse(const String & data);
    void assertVersion() const;
};

struct DDLTaskBase
{
    const String entry_name;
    const String entry_path;

    DDLLogEntry entry;

    String host_id_str;
    ASTPtr query;

    String query_str;
    String query_for_logging;

    bool is_initial_query = false;
    bool is_circular_replicated = false;
    bool execute_on_single_replica = false;

    /// Set when the initial query runs as the submitting user, see `QueryFlags::run_as_submitting_user`.
    ContextPtr submitting_user_context;

    QueryExecutionStartedCallback query_execution_started_callback;

    Coordination::Requests ops;
    ExecutionStatus execution_status;
    bool was_executed = false;

    std::atomic_bool completely_processed = false;

    DDLTaskBase(const String & name, const String & path) : entry_name(name), entry_path(path) {}
    DDLTaskBase(const DDLTaskBase &) = delete;
    virtual ~DDLTaskBase() = default;

    virtual void parseQueryFromEntry(ContextPtr context);

    /// The initiator's user and its roles, resolved on this host, when
    /// `distributed_ddl_use_initial_user_and_roles` preserves them for the execution of the entry.
    /// `std::nullopt` when that server setting is disabled, when the entry carries no user, or - only if
    /// `throw_if_not_found` is false - when the user or one of the roles does not exist on this host.
    std::optional<std::pair<UUID, std::vector<UUID>>> resolveInitiatorUserAndRoles(ContextPtr from_context, bool throw_if_not_found) const;
    void formatRewrittenQuery(ContextPtr context);

    virtual String getShardID() const = 0;

    virtual ContextMutablePtr makeQueryContext(ContextPtr from_context, const ZooKeeperPtr & zookeeper);
    virtual Coordination::RequestPtr getOpToUpdateLogPointer() { return nullptr; }

    virtual void createSyncedNodeIfNeed(const ZooKeeperPtr & /*zookeeper*/) {}

    String getActiveNodePath() const { return zkutil::joinZooKeeperPath(entry_path, "active", host_id_str); }
    String getFinishedNodePath() const { return zkutil::joinZooKeeperPath(entry_path, "finished", host_id_str); }
    String getShardNodePath() const { return zkutil::joinZooKeeperPath(entry_path, "shards", getShardID()); }
    String getSyncedNodePath() const { return zkutil::joinZooKeeperPath(entry_path, "synced", host_id_str); }

    static String getLogEntryName(UInt32 log_entry_number);
    static UInt32 getLogEntryNumber(const String & log_entry_name);
};

struct DDLTask : public DDLTaskBase
{
    DDLTask(const String & name, const String & path) : DDLTaskBase(name, path) {}

    bool findCurrentHostID(ContextPtr global_context, LoggerPtr log, const ZooKeeperPtr & zookeeper, const std::optional<std::string> & config_host_name);

    void setClusterInfo(ContextPtr context, LoggerPtr log);

    String getShardID() const override;

    static bool
    isSelfHostID(LoggerPtr log, const HostID & checking_host_id, std::optional<UInt16> maybe_self_secure_port, UInt16 self_port);
    static bool
    isSelfHostname(LoggerPtr log, const String & checking_host_name, std::optional<UInt16> maybe_self_secure_port, UInt16 self_port);

private:
    bool tryFindHostInCluster();
    bool tryFindHostInClusterViaResolving(ContextPtr context);

    HostID host_id;
    String cluster_name;
    ClusterPtr cluster;
    Cluster::Address address_in_cluster;
    size_t host_shard_num = 0;
    size_t host_replica_num = 0;
};

struct DatabaseReplicatedTask : public DDLTaskBase
{
    DatabaseReplicatedTask(const String & name, const String & path, DatabaseReplicated * database_);

    String getShardID() const override;
    void parseQueryFromEntry(ContextPtr context) override;
    ContextMutablePtr makeQueryContext(ContextPtr from_context, const ZooKeeperPtr & zookeeper) override;
    Coordination::RequestPtr getOpToUpdateLogPointer() override;
    void createSyncedNodeIfNeed(const ZooKeeperPtr & zookeeper) override;

    /// The node that `SYSTEM STOP REPLICATED DDL QUERIES` creates in the replica path of every `Replicated` database
    /// to fence the initial DDL entries of this server that are already queued. It is located in the replica path,
    /// because it belongs to this server, and the server already has write access to it, while it may have no access
    /// to other paths in Keeper.
    static String getStopReplicatedDDLQueriesFlagPath(const DatabaseReplicated & database);

    DatabaseReplicated * database;
};

/// The main purpose of ZooKeeperMetadataTransaction is to execute all zookeeper operation related to query
/// in a single transaction when we performed all required checks and ready to "commit" changes.
/// For example, create ALTER_METADATA entry in ReplicatedMergeTree log,
/// create path/to/entry/finished/host_id node in distributed DDL queue to mark query as executed and
/// update metadata in path/to/replicated_database/metadata/table_name
/// It's used for DatabaseReplicated.
/// TODO we can also use it for ordinary ON CLUSTER queries
class ZooKeeperMetadataTransaction
{
    enum State
    {
        CREATED,
        COMMITTED,
        FAILED
    };

    State state = CREATED;
    ZooKeeperPtr current_zookeeper;
    String zookeeper_path;
    bool is_initial_query;
    String task_path;
    Coordination::Requests ops;

    using FinalizerCallback = std::function<void()>;
    FinalizerCallback finalizer;

    /// CREATE OR REPLACE is special query that consists of 3 separate DDL queries (CREATE, RENAME, DROP)
    /// and not all changes should be applied to metadata in ZooKeeper
    /// (otherwise we may get partially applied changes on connection loss).
    /// So we need this flag to avoid doing unnecessary operations with metadata.
    bool is_create_or_replace_query = false;

public:
    ZooKeeperMetadataTransaction(const ZooKeeperPtr & current_zookeeper_, const String & zookeeper_path_, bool is_initial_query_, const String & task_path_)
    : current_zookeeper(current_zookeeper_)
    , zookeeper_path(zookeeper_path_)
    , is_initial_query(is_initial_query_)
    , task_path(task_path_)
    {
    }

    bool isInitialQuery() const { return is_initial_query; }

    bool isExecuted() const { return state != CREATED; }

    String getDatabaseZooKeeperPath() const { return zookeeper_path; }

    String getTaskZooKeeperPath() const { return task_path; }

    ZooKeeperPtr getZooKeeper() const { return current_zookeeper; }

    void setIsCreateOrReplaceQuery() { is_create_or_replace_query = true; }

    bool isCreateOrReplaceQuery() const { return is_create_or_replace_query; }

    void addOp(Coordination::RequestPtr && op)
    {
        if (isExecuted())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot add ZooKeeper operation because query is executed. It's a bug.");
        ops.emplace_back(op);
    }

    /// Allow to run arbitrary code after executing transaction
    void addFinalizer(FinalizerCallback && callback)
    {
        if (isExecuted())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot add finalizer because transaction had been already executed. It's a bug.");
        if (finalizer)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Finalizer already set. It's a bug.");
        finalizer = std::move(callback);
    }

    void moveOpsTo(Coordination::Requests & other_ops)
    {
        if (isExecuted())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot add ZooKeeper operation because query is executed. It's a bug.");
        if (finalizer)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot move ZooKeeper operations out from transaction with finalizer. It's a bug.");
        std::move(ops.begin(), ops.end(), std::back_inserter(other_ops));
        ops.clear();
        state = COMMITTED;
    }

    void commit();

    /// (It would be nice to assert something like the following:
    ///    chassert(isExecuted() || std::uncaught_exceptions() || ops.empty());
    ///  But we can't do it because it would cause rare false positives because
    ///  ZooKeeperMetadataTransaction can be inside a weak_ptr
    ///  (in QueryStatus -> WithContext -> Context -> ContextData), enabling the following
    ///  scenario:
    ///   0. There's a query whose Context has a ZooKeeperMetadataTransactionPtr.
    ///   1. A `select * from system.process_list` looks at this query's QueryStatus and does
    ///      weak_ptr::lock() on the query's Context.
    ///   2. The query fails with any exception and destroys its ContextPtr. But the Context
    ///      and its ZooKeeperMetadataTransaction are still held alive by the temporary
    ///      shared_ptr from the previous step.
    ///   3. The temporary shared_ptr<Context> gets destroyed, and ~ZooKeeperMetadataTransaction
    ///      is called with std::uncaught_exceptions() == 0.)
    ~ZooKeeperMetadataTransaction() = default;
};

/// Whether the query re-executes a DDL that its initiator already validated and committed: an entry of a `Replicated`
/// database queue, or a Shared Catalog replay (marked in the client info, not in a metadata transaction).
bool isSecondaryDDLReplay(const ContextPtr & context);

ClusterPtr tryGetReplicatedDatabaseCluster(const String & cluster_name);

/// Whether `cluster_name` belongs to a `Replicated` database, i.e. `tryGetReplicatedDatabaseCluster` would look it up
/// in an existing database. True even if the database cannot build its cluster at the moment (e.g. Keeper is unavailable).
bool isReplicatedDatabaseClusterName(const String & cluster_name);

/// The name of the database that would own `cluster_name` if it were a `Replicated` database: `cluster_name` itself,
/// or the name without the all-groups prefix. Empty if there is no such name.
String getReplicatedDatabaseNameForCluster(const String & cluster_name);

/// The database-level `DDLGuard` for the database that would own `cluster_name` (see `getReplicatedDatabaseNameForCluster`),
/// or nullptr if there is no such name. `CREATE`, `ATTACH` and `RENAME DATABASE` take this guard, so holding it while
/// checking `isReplicatedDatabaseClusterName` and installing a SQL cluster excludes a concurrent database creation.
DDLGuardPtr getDDLGuardForReplicatedDatabaseClusterName(const String & cluster_name);

}
