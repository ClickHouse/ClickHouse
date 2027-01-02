#pragma once

#include <atomic>
#include <functional>
#include <optional>
#include <span>

#include <Databases/DatabaseAtomic.h>
#include <Databases/DatabaseReplicatedSettings.h>
#include <Interpreters/KeeperPathOwner.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/QueryFlags.h>
#include <Parsers/SyncReplicaMode.h>
#include <QueryPipeline/BlockIO.h>
#include <base/defines.h>
#include <Common/SecretString.h>
#include <Common/ZooKeeper/IKeeper.h>


namespace zkutil
{
class ZooKeeper;
}

namespace DB
{

class DatabaseReplicatedDDLWorker;
using ZooKeeperPtr = std::shared_ptr<zkutil::ZooKeeper>;

class Cluster;
using ClusterPtr = std::shared_ptr<Cluster>;

class ZooKeeperMetadataTransaction;
using ZooKeeperMetadataTransactionPtr = std::shared_ptr<ZooKeeperMetadataTransaction>;

struct DatabaseReplicaInfo;

struct ReplicaInfo
{
    bool is_active{};
    bool unsynced_after_recovery{};
    std::optional<UInt32> replication_lag;
    UInt64 recovery_time{};
};

struct ReplicasInfo
{
    std::vector<ReplicaInfo> replicas;
    bool replicas_belong_to_shared_catalog = false;
};

class DatabaseReplicated;

/// A cluster of a `Replicated` database whose replica state is requested by `DatabaseReplicated::tryGetReplicasInfoBatch`.
struct ReplicasInfoTarget
{
    const DatabaseReplicated * database;
    ClusterPtr cluster;
};

class DatabaseReplicated : public DatabaseAtomic
{
public:
    static constexpr auto ALL_GROUPS_CLUSTER_PREFIX = "all_groups.";
    static constexpr auto REPLICA_UNSYNCED_MARKER = "\tUNSYNCED";
    static constexpr auto BROKEN_TABLES_SUFFIX = "_broken_tables";
    static constexpr auto BROKEN_REPLICATED_TABLES_SUFFIX = "_broken_replicated_tables";

    /** For the system table database replicas. */
    struct ReplicatedStatus
    {
        bool is_readonly{};
        bool is_session_expired{};
        UInt32 max_log_ptr{};
        String replica_name;
        String replica_path;
        String zookeeper_path;
        String shard_name;
        UInt32 log_ptr{};
        UInt32 total_replicas{};
        String zookeeper_exception;
    };

    DatabaseReplicated(const String & name_, const String & metadata_path_, UUID uuid,
                       const String & zookeeper_name_, const String & zookeeper_path_,
                       const String & shard_name_, const String & replica_name_,
                       bool arguments_depend_on_database_name_,
                       DatabaseReplicatedSettings db_settings_,
                       bool loading_from_existing_metadata,
                       ContextPtr context);

    ~DatabaseReplicated() override;

    String getEngineName() const override { return "Replicated"; }

    /// If current query is initial, then the following methods add metadata updating ZooKeeper operations to current ZooKeeperMetadataTransaction.
    void dropTable(ContextPtr, const String & table_name, bool sync) override;
    /// A DROP must also update the metadata and the digest in Keeper, which needs the storage.
    ASTPtr tryGetCreateQueryOfTableFailedToLoad(const String & /*name*/) const override { return nullptr; }
    void renameTable(ContextPtr context, const String & table_name, IDatabase & to_database,
                     const String & to_table_name, bool exchange, bool dictionary) override;
    void detachTablePermanently(ContextPtr context, const String & table_name) override;
    void removeDetachedPermanentlyFlag(ContextPtr context, const String & table_name, const String & table_metadata_path, bool attach) override;

    bool waitForReplicaToProcessAllEntries(UInt64 timeout_ms, SyncReplicaMode mode = SyncReplicaMode::DEFAULT);

    /// Try to execute DLL query on current host as initial query. If query is succeed,
    /// then it will be executed on all replicas.
    BlockIO tryEnqueueReplicatedDDL(const ASTPtr & query, ContextPtr query_context, QueryFlags flags, DDLGuardPtr && database_guard) override;

    bool canExecuteReplicatedMetadataAlter() const override;

    /// RAII guard to suppress digest checks during SYSTEM RESTART REPLICA.
    /// The table is temporarily removed from the in-memory tables map during restart,
    /// making it inconsistent with tables_metadata_digest (which remains correct).
    struct RestartReplicaGuard
    {
        explicit RestartReplicaGuard(DatabaseReplicated & db_) : db(db_) { db.tables_being_restarted.fetch_add(1); }
        ~RestartReplicaGuard() { db.tables_being_restarted.fetch_sub(1); }
        RestartReplicaGuard(const RestartReplicaGuard &) = delete;
        RestartReplicaGuard & operator=(const RestartReplicaGuard &) = delete;
    private:
        DatabaseReplicated & db;
    };

    /// Called when SYSTEM RESTART REPLICA fails after detaching a table.
    /// Adjusts tables_metadata_digest to account for the table being absent
    /// from the in-memory tables map, preventing false "Digest does not match" assertions.
    void adjustDigestOnTableLostFromRestart(const String & table_name);

    bool hasReplicationThread() const override { return true; }

    void stopReplication() override;

    String getShardName() const { return shard_name; }
    String getReplicaName() const { return replica_name; }
    String getReplicaGroupName() const { return replica_group_name; }
    String getFullReplicaName() const;
    static String getFullReplicaName(const String & shard, const String & replica);

    /// Whether `value` is what the root node of the path of a database in Keeper holds.
    static bool isRootNodeValue(const String & value);
    /// The node of the path of a database that keeps the name of the database:
    /// the one of the replica that has written it last, because a database may have different names on its replicas.
    static String getDatabaseNameNodePath(const String & zookeeper_path);

    /// Sets the check that the query creating the database does of the path in Keeper. The database repeats it
    /// when it is initialized: before it creates the path, and if it finds out that it is one more replica
    /// of a database that exists. See `KeeperPathOwner.h`.
    void setCheckOfAccessToKeeperPath(std::function<KeeperPathConditions()> check) { check_access_to_keeper_path = std::move(check); }
    static std::pair<String, String> parseFullReplicaName(const String & name);

    const String & getZooKeeperName() const { return zookeeper_name; }
    const String & getZooKeeperPath() const { return zookeeper_path; }

    void getStatus(ReplicatedStatus& response, bool with_zk_fields) const;

    /// Returns cluster consisting of database replicas
    ClusterPtr tryGetCluster() const;
    ClusterPtr tryGetAllGroupsCluster() const;

    void drop(ContextPtr /*context*/) override;

    void beforeLoadingMetadata(ContextMutablePtr context_, LoadingStrictnessLevel mode) override;

    LoadTaskPtr startupDatabaseAsync(AsyncLoader & async_loader, LoadJobSet startup_after, LoadingStrictnessLevel mode) override;

    void shutdown() override;

    std::vector<std::pair<ASTPtr, StoragePtr>> getTablesForBackup(const FilterByNameFunction & filter, const ContextPtr &) const override;
    void createTableRestoredFromBackup(const ASTPtr & create_table_query, ContextMutablePtr local_context, std::shared_ptr<IRestoreCoordination> restore_coordination, UInt64 timeout_ms) override;

    bool shouldReplicateQuery(const ContextPtr & query_context, const ASTPtr & query_ptr) const override;

    static void dropReplica(
        DatabaseReplicated * database,
        const String & zookeeper_name,
        const String & database_zookeeper_path,
        const String & shard,
        const String & replica,
        bool throw_if_noop);

    void restoreDatabaseInKeeper(ContextPtr ctx);

    /// The replica state of one cluster of this database. A failed request yields an empty `ReplicasInfo` and is logged.
    ReplicasInfo tryGetReplicasInfo(const ClusterPtr & cluster_) const;
    /// `result[i]` is what `targets[i].database->tryGetReplicasInfo(targets[i].cluster)` returns, but the requests
    /// of several targets are in flight at once instead of one round trip per target.
    static std::vector<ReplicasInfo> tryGetReplicasInfoBatch(std::span<const ReplicasInfoTarget> targets);

    void renameDatabase(ContextPtr query_context, const String & new_name) override;
    void exchangeDatabase(ContextPtr query_context, IDatabase & other_database) override;

    static ASTPtr parseQueryFromMetadataInZooKeeper(
        ContextPtr context_, const String & database_name_, const String & zookeeper_path_, const String & node_name, const String & query);

    friend struct DatabaseReplicatedTask;
    friend class DatabaseReplicatedDDLWorker;

protected:
    void commitCreateTable(const ASTCreateQuery & query, const StoragePtr & table,
                           const String & table_metadata_tmp_path, const String & table_metadata_path,
                           const String & statement, ContextPtr query_context) override;
    void commitAlterTable(const StorageID & table_id,
                          const String & table_metadata_tmp_path, const String & table_metadata_path,
                          const String & statement, ContextPtr query_context) override;
    /// We need to reset the cached cluster objects, if `cluster_secret` is used, since the authentication is affected.
    void onDatabaseRenamed() override TSA_REQUIRES(mutex);

private:
    using Shard = std::vector<DatabaseReplicaInfo>;
    using Shards = std::vector<Shard>;

    void tryConnectToZooKeeperAndInitDatabase(LoadingStrictnessLevel mode);

    /// The check of the path in Keeper of the query that creates the database. It is used by the first initialization only.
    std::function<KeeperPathConditions()> check_access_to_keeper_path;
    /// `database_in_keeper` is the database that the query that adds a replica was checked for: what the query writes
    /// to the path until the replica is created, it writes only to this database, see `addKeeperPathObjectChecks`.
    void initDatabaseReplica(
        const ZooKeeperPtr & current_zookeeper, LoadingStrictnessLevel mode, const KeeperPathObject & database_in_keeper = {});
    Coordination::Requests buildDatabaseNodesInZooKeeper();
    /// The nodes that a replica has when it is created.
    Coordination::Requests buildReplicaNodesInZooKeeper(const String & max_log_ptr_at_creation_) const;
    bool createDatabaseNodesInZooKeeper(
        const ZooKeeperPtr & current_zookeeper, const std::function<KeeperPathConditions()> & check_access_to_path);
    static bool looksLikeReplicatedDatabasePath(
        const ZooKeeperPtr & current_zookeeper, const String & path, const KeeperPathObject & database_in_keeper = {});
    void createReplicaNodesInZooKeeper(const ZooKeeperPtr & current_zookeeper, const KeeperPathObject & database_in_keeper);
    /// For Replicated database will return ATTACH for MVs with inner table
    ASTPtr tryGetCreateOrAttachTableQuery(const String & name, ContextPtr context) const;

    struct
    {
        String cluster_username{"default"};
        SecretString cluster_password;
        SecretString cluster_secret;
        bool cluster_secure_connection{false};
    } cluster_auth_info;

    void fillClusterAuthInfo(const String & collection_name, const ContextPtr & local_context, bool loading_from_existing_metadata);

    void checkQueryValid(const ASTPtr & query, ContextPtr query_context) const;
    void checkTableEngine(const ASTCreateQuery & query, ASTStorage & storage, ContextPtr query_context) const;


    /// `expected_max_log_ptr_czxid` lets the caller pin the database identity it observed in the
    /// pre-read of `/max_log_ptr` (in `DatabaseReplicatedWorker`) so that a `DROP`+recreate at the
    /// same Keeper path between that read and the snapshot inside this call is rejected with
    /// `CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT` instead of silently substituting metadata from a
    /// different database instance. Pass `0` from callers that have not pre-observed an identity.
    void recoverLostReplica(const ZooKeeperPtr & current_zookeeper, UInt32 our_log_ptr, UInt32 & max_log_ptr,
                            int64_t expected_max_log_ptr_czxid = 0);

    std::map<String, String> tryGetConsistentMetadataSnapshot(const ZooKeeperPtr & zookeeper, UInt32 & max_log_ptr,
                                                              int64_t expected_max_log_ptr_czxid = 0) const;

    /// `expected_max_log_ptr_czxid` lets the caller pin the database identity it
    /// observed before this call: if it is non-zero, the snapshot is aborted with
    /// `CANNOT_GET_REPLICATED_DATABASE_SNAPSHOT` when the `czxid` of `/max_log_ptr`
    /// at function entry differs (the database was dropped and recreated at the same
    /// Keeper path between the caller's read and the snapshot). Pass `0` from
    /// callers that have not pre-observed an identity.
    std::map<String, String> getConsistentMetadataSnapshotImpl(const ZooKeeperPtr & zookeeper, const FilterByNameFunction & filter_by_table_name,
                                                               size_t max_retries, UInt32 & max_log_ptr,
                                                               int64_t expected_max_log_ptr_czxid = 0) const;

    static ASTPtr parseQueryFromMetadata(
        ContextPtr context_, const String & database_name_, const String & table_name, const String & query, const String & description);
    ASTPtr parseQueryFromMetadataOnDisk(const String & table_name) const;
    String readMetadataFile(const String & table_name) const;

    ASTPtr getCreateDatabaseQueryImpl() const override TSA_REQUIRES(mutex);

    Shards fetchClusterTopology(bool all_groups) const TSA_REQUIRES(cluster_update_mutex);
    ClusterPtr updateCluster(bool all_groups, bool force_overwrite) const;
    void setClusterLocked(ClusterPtr && new_cluster, bool all_groups = false) TSA_REQUIRES(mutex);

    void createEmptyLogEntry(const ZooKeeperPtr & current_zookeeper);

    bool allowMoveTableToOtherDatabaseEngine(IDatabase & to_database) const override
    {
        return is_recovering && typeid_cast<DatabaseAtomic *>(&to_database);
    }

    UInt64 getMetadataHash(const String & table_name) const;
    bool checkDigestValid(const ContextPtr & local_context) const TSA_REQUIRES(metadata_mutex);
    void assertDigestWithProbability(const ContextPtr & local_context) const TSA_REQUIRES(metadata_mutex);

    /// Assert digest either inline or in transaction if it is internal query (using finalizer)
    /// (since in case of internal queries it is not submitted in place)
    void assertDigest(const ContextPtr & local_context) TSA_REQUIRES(metadata_mutex);
    /// If @txn is set check digest in transaction, otherwise - inline.
    void assertDigestInTransactionOrInline(const ContextPtr & local_context, const ZooKeeperMetadataTransactionPtr & txn) TSA_REQUIRES(metadata_mutex);

    /// For debug purposes only, don't use in production code
    void tryCompareLocalAndZooKeeperTablesAndDumpDiffForDebugOnly(const ContextPtr & local_context) const;

    void waitDatabaseStarted() const override;
    void stopLoading() override;

    void initDDLWorkerUnlocked() TSA_REQUIRES(ddl_worker_mutex);
    /// Returns a reference to the DDL worker taken under `ddl_worker_mutex`, or nullptr if the database
    /// is not initialized yet or is being dropped.
    std::shared_ptr<DatabaseReplicatedDDLWorker> tryGetDDLWorker() const;
    /// Assigns `ddl_worker` and returns the previous worker. Requires both mutexes, see `ddl_worker_ptr_mutex`.
    std::shared_ptr<DatabaseReplicatedDDLWorker> replaceDDLWorkerUnlocked(std::shared_ptr<DatabaseReplicatedDDLWorker> new_worker)
        TSA_REQUIRES(ddl_worker_mutex);
    /// Whether the current DDL worker exists and is active. Does not take `ddl_worker_mutex`,
    /// so it is safe to call from the callbacks of DDL queries executed by the worker.
    bool isDDLWorkerCurrentlyActive() const;

    void restoreDatabaseNodesInKeeper(const ZooKeeperPtr & zookeeper);
    void reinitializeDDLWorker();

    static BlockIO getQueryStatus(
        const String & zookeeper_name,
        const String & node_path,
        const String & replicas_path,
        ContextPtr context,
        const Strings & hosts_to_wait,
        DDLGuardPtr && database_guard);

    const String zookeeper_name;
    const String zookeeper_path;
    const String shard_name;
    const String replica_name;
    const String replica_path;
    /// Whether the implicit `{database}` macro was expanded in the arguments of the engine.
    const bool arguments_depend_on_database_name;

    String replica_group_name;
    DatabaseReplicatedSettings db_settings;

    ZooKeeperPtr getZooKeeper() const;

    void tryUpdateDatabaseNameInZooKeeper() const;

    /// Keeper paths of the replica state of one cluster of this database: `max_log_ptr`, then `active` and `log_ptr` of every replica.
    Strings getReplicasInfoPaths(const Cluster & cluster_) const;
    /// Parses the responses to `getReplicasInfoPaths`, waiting for them if they are still in flight; throws when `max_log_ptr` is missing.
    /// `MultiGetResponses` is `zkutil::ZooKeeper::MultiTryGetResponse`: a template only to keep `ZooKeeper.h` out of this header.
    template <typename MultiGetResponses>
    ReplicasInfo parseReplicasInfo(const Cluster & cluster_, MultiGetResponses & responses) const;

    std::atomic_bool is_readonly = true;
    std::atomic_bool is_probably_dropped = false;
    std::atomic_bool is_recovering = false;
    std::atomic_bool ddl_worker_initialized = false;
    /// Shared, so that a query thread that uses the worker outside of `ddl_worker_mutex` (e.g. waiting in
    /// `tryEnqueueAndExecuteEntry`) keeps it alive while `shutdown`, `restoreDatabaseInKeeper` or
    /// `reinitializeDDLWorker` concurrently stop and replace it. Such a thread must take its own reference
    /// under the mutex with `tryGetDDLWorker` and never dereference this member without the lock.
    std::shared_ptr<DatabaseReplicatedDDLWorker> ddl_worker;
    mutable std::mutex ddl_worker_mutex;
    /// Protects only the `ddl_worker` pointer itself: it is assigned under both mutexes and can be read under either.
    /// Unlike `ddl_worker_mutex`, it is never held while the worker is shut down (and its threads are joined),
    /// so the callbacks of DDL queries (`commitCreateTable`, `dropTable`, ...) can take it with `isDDLWorkerCurrentlyActive`
    /// even when they are executed by the worker's threads or concurrently with `SYSTEM RESTORE DATABASE REPLICA`.
    mutable std::mutex ddl_worker_ptr_mutex;
    UInt32 max_log_ptr_at_creation = 0;
    /// Serializes `restoreDatabaseInKeeper`. Taken before `ddl_worker_mutex`.
    std::mutex restore_in_keeper_mutex;

    /// Usually operation with metadata are single-threaded because of the way replication works,
    /// but StorageReplicatedMergeTree may call alterTable outside from DatabaseReplicatedDDLWorker causing race conditions.
    std::mutex metadata_mutex;

    /// Held by the DDL worker while it applies an entry of the replication log or recovers the replica.
    /// Excludes `EXCHANGE DATABASES`.
    std::mutex replay_mutex;

    /// Used to serialize cluster topology fetching in `updateCluster`.
    /// The intended lock order: `cluster_update_mutex` -> `mutex`.
    mutable std::mutex cluster_update_mutex;

    /// Sum of hashes of pairs (table_name, table_create_statement).
    /// We calculate this sum from local metadata files and compare it will value in ZooKeeper.
    /// It allows to detect if metadata is broken and recover replica.
    UInt64 tables_metadata_digest TSA_GUARDED_BY(metadata_mutex);

    /// Counter for tables currently being restarted by SYSTEM RESTART REPLICA.
    /// During restart, the table is temporarily removed from the in-memory tables map,
    /// making it inconsistent with tables_metadata_digest. We skip digest checks
    /// while any restart is in progress to avoid false LOGICAL_ERROR exceptions in debug builds.
    std::atomic<int> tables_being_restarted{0};

    /// The name of the database in Keeper (the node `first_replica_database_name`) tells who may use the path
    /// of the database, see `KeeperPathOwner.h`. A name that the database does not have anymore must not be there.
    /// So with `access_control_improvements.keeper_path_of_another_object_requires_alter_grant` the database takes its name
    /// out of Keeper before it is renamed, and it is not renamed if it cannot. After the rename it writes the name
    /// that it has, and a write that has failed is repeated when the database looks at its log the next time
    /// (see `DatabaseReplicatedDDLWorker::scheduleTasks`), and when the server starts. In between the database
    /// has no name in Keeper, and its path requires the grant on everything.
    /// Without the setting the names are not checked, and the database only writes its name after the rename.
    /// A failure of this write does not fail the rename, which is done by then, and the write is repeated the same way.
    ///
    /// The name is written under this mutex: the last write has the last name.
    mutable std::mutex name_in_keeper_mutex;
    /// The database is being renamed: whoever writes the node writes it without the name.
    bool is_name_in_keeper_withdrawn TSA_GUARDED_BY(name_in_keeper_mutex) = false;
    /// Until the name that the database has is written.
    std::atomic_bool name_in_keeper_is_outdated = false;

    /// Writes the name that the database has to Keeper, or no name if it is taken out. Throws if it cannot.
    void writeNameToKeeper(const ZooKeeperPtr & current_zookeeper) TSA_REQUIRES(name_in_keeper_mutex);
    /// Before a rename: takes the name out of Keeper. Throws if it cannot.
    void withdrawNameInKeeper();
    /// After a rename, or instead of it if the database is not renamed: writes the name that the database has.
    /// Throws if it cannot, and then the write is repeated.
    void publishNameInKeeper();
    /// Repeats a write of the name that has failed. Does not throw.
    void repeatWriteOfNameToKeeper();

    /// If `cluster_secret` is used, the connection handshake depends on the database name.
    /// Thus cluster object should be protected by `mutex` to synchronize with concurrent `RENAME DATABASE ...` query.
    mutable ClusterPtr cluster TSA_GUARDED_BY(mutex);
    mutable ClusterPtr cluster_all_groups TSA_GUARDED_BY(mutex);

    LoadTaskPtr startup_replicated_database_task TSA_GUARDED_BY(mutex);
};

}
