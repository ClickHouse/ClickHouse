#pragma once

#include <Interpreters/SecretArgumentsSpec.h>
#include <Storages/IStorage.h>
#include <Storages/Distributed/DistributedAsyncInsertDirectoryQueue.h>
#include <Storages/getStructureOfRemoteTable.h>
#include <Columns/IColumn.h>
#include <Common/SimpleIncrement.h>
#include <Common/ActionBlocker.h>
#include <Interpreters/Cluster.h>

#include <pcg_random.hpp>

#include <filesystem>
#include <map>
#include <mutex>

namespace DB
{

class AccessFlags;

struct DistributedSettings;
struct Settings;
class Context;

class IVolume;
using VolumePtr = std::shared_ptr<IVolume>;

class IDisk;
using DiskPtr = std::shared_ptr<IDisk>;

class ExpressionActions;
using ExpressionActionsPtr = std::shared_ptr<ExpressionActions>;

struct TreeRewriterResult;
using TreeRewriterResultPtr = std::shared_ptr<const TreeRewriterResult>;

class SettingsChanges;

class ConnectionPoolWithFailover;
using ConnectionPoolWithFailoverPtr = std::shared_ptr<ConnectionPoolWithFailover>;

class IStorageCluster;
struct DistributedBucketMap;
class DistributedBucketMapWatcher;
struct DistributedBucketMap;
class QueryStatus;

/// `parallel_distributed_insert_select = 2`: the shards read from and insert into the underlying tables.
inline constexpr UInt64 PARALLEL_DISTRIBUTED_INSERT_SELECT_ALL = 2;

/** A distributed table that resides on multiple servers.
  * Uses data from the specified database and tables on each server.
  *
  * You can pass one address, not several.
  * In this case, the table can be considered remote, rather than distributed.
  */
class StorageDistributed final : public IStorage, WithContext
{
    friend class DistributedSink;
    friend class DistributedAsyncInsertBatch;
    friend class DistributedAsyncInsertDirectoryQueue;
    friend class StorageSystemDistributionQueue;

public:
    StorageDistributed(
        const StorageID & id_,
        const ColumnsDescription & columns_,
        const ConstraintsDescription & constraints_,
        const String & comment,
        const String & remote_database_,
        const String & remote_table_,
        const String & cluster_name_,
        ContextPtr context_,
        const ASTPtr & sharding_key_,
        const String & storage_policy_name_,
        const String & relative_data_path_,
        const DistributedSettings & distributed_settings_,
        LoadingStrictnessLevel mode,
        /// Whether the sharding key comes from a definition the user supplies now, rather than from
        /// stored metadata being replayed - see the constructor.
        bool is_fresh_definition,
        ClusterPtr owned_cluster_ = {},
        ASTPtr remote_table_function_ptr_ = {},
        bool is_remote_function_ = false,
        bool is_remote_database_proxy_ = false);

    ~StorageDistributed() override;

    std::string getName() const override { return "Distributed"; }

    bool supportsSampling() const override { return true; }
    bool supportsFinal() const override { return true; }
    bool supportsPrewhere() const override { return true; }
    bool supportsSubcolumns() const override { return true; }
    /// Distributed only serializes the query to shards; it never reads columns locally, so rewriting
    /// functions to subcolumns brings no benefit and breaks shard-side skip-index analysis (a rewritten
    /// subcolumn no longer matches an index defined on the original expression). Same as IStorageCluster.
    bool supportsOptimizationToSubcolumns() const override { return false; }
    bool supportsColumnsWithDynamicStructure() const override { return true; }
    bool supportsQuantizedCodec() const override { return true; }
    StoragePolicyPtr getStoragePolicy() const override;

    /// Do not apply moving to PREWHERE optimization for distributed tables,
    /// because we can't be sure that underlying table supports PREWHERE.
    bool canMoveConditionsToPrewhere() const override { return false; }

    bool isRemote() const override { return true; }
    bool readsFromOtherTables() const override { return true; }

    QueryProcessingStage::Enum
    getQueryProcessingStage(ContextPtr, QueryProcessingStage::Enum, const StorageSnapshotPtr &, SelectQueryInfo &) const override;

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t /*max_block_size*/,
        size_t /*num_streams*/) override;

    bool supportsParallelInsert() const override { return true; }
    /// Every sink sends its blocks to the shard in a separate insert, and the engine of the table
    /// on the shard is not known here, so parallel sinks can change the order in which that table gets the blocks.
    bool isInsertOrderSensitive() const override { return true; }
    std::optional<UInt64> totalBytes(ContextPtr) const override;

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & /*metadata_snapshot*/, ContextPtr context, bool /*async_insert*/) override;

    std::optional<QueryPipeline> distributedWrite(const ASTInsertQuery & query, ContextPtr context) override;

    /// Removes temporary data in local filesystem.
    void truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, TableExclusiveLockHolder &) override;

    void rename(const String & new_path_to_table_data, const StorageID & new_table_id) override;

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const override;

    /// in the sub-tables, you need to manually add and delete columns
    /// the structure of the sub-table is not checked
    void alter(const AlterCommands & params, ContextPtr context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;

    void initializeFromDisk();
    void startup() override;
    void shutdown(bool is_drop) override;
    void flushAndPrepareForShutdown() override;
    void drop() override;

    bool storesDataOnDisk() const override { return data_volume != nullptr; }
    /// The local background `INSERT` queue is a transient send buffer, not data of this table.
    bool hasUnreplicatedTableDataOnDisk() const override { return false; }
    Strings getDataPaths() const override;

    ActionLock getActionLock(StorageActionBlockType type) override;

    /// Used by InterpreterInsertQuery
    std::string getRemoteDatabaseName() const { return remote_database; }
    std::string getRemoteTableName() const { return remote_table; }
    ClusterPtr getCluster() const;
    /// Returns nullptr instead of throwing if the cluster is not known, e.g. before cluster discovery has started.
    ClusterPtr tryGetCluster() const;

    /// Used by `SYSTEM FLUSH DISTRIBUTED`
    void flushClusterNodesAllData(ContextPtr context, const SettingsChanges & settings_changes);

    size_t getShardCount() const;

    /// The index of the shard of every sharding key slot: from the bucket map of the table if it has one,
    /// otherwise from the shard weights of `cluster`. `cluster` must be the full cluster of the table.
    /// With `insert_context`, every call of the same query returns the same version of the bucket map.
    std::shared_ptr<const Cluster::SlotToShard> getSlotToShard(const ClusterPtr & cluster, const ContextPtr & insert_context = nullptr) const;

    /// The latest bucket map of the table, checked to fit `cluster`, or nullptr if the table does not have a bucket map.
    std::shared_ptr<const DistributedBucketMap> getBucketMap(const ClusterPtr & cluster, const ContextPtr & insert_context = nullptr) const;

    /// Used by StorageSystemDistributedBucketMaps. Returns nullptr if the table does not have a bucket map.
    DistributedBucketMapWatcher * getBucketMapWatcher() const { return bucket_map_watcher.get(); }

    bool initializeDiskOnConfigChange(const std::set<String> & new_added_disks) override;

private:
    void renameOnDisk(const String & new_path_to_table_data);

    const ExpressionActionsPtr & getShardingKeyExpr() const { return sharding_key_expr; }
    /// A stored key whose `IN` set is never built still loads, so this is checked again before the key is used.
    void checkShardingKeySetsAreBuilt() const;
    const String & getShardingKeyColumnName() const { return sharding_key_column_name; }
    const String & getRelativeDataPath() const { return relative_data_path; }

    /// @param flush - if true the do flush (DistributedAsyncInsertDirectoryQueue::flushAllData()),
    /// otherwise only shutdown (DistributedAsyncInsertDirectoryQueue::shutdownWithoutFlush())
    void flushClusterNodesAllDataImpl(ContextPtr context, const SettingsChanges & settings_changes, bool flush);

    /// create directory monitors for each existing subdirectory
    void initializeDirectoryQueuesForDisk(const DiskPtr & disk);

    /// Rename a subdirectory whose name is not one `DistributedSink` writes, so that it is not
    /// taken for a directory queue. The files in it are left untouched, and the old name is saved
    /// in a file next to them.
    void renameUnrecognizedDirectoryQueue(const DiskPtr & disk, const std::filesystem::path & dir_path) const;

    /// Remove the subdirectories quarantined by renameUnrecognizedDirectoryQueue(). They have no
    /// directory queue, so `TRUNCATE TABLE` has to drop them separately.
    void removeUnrecognizedDirectoryQueues(const DiskPtr & disk) const;

    /// A guard that syncs the directory on destruction if `fsync_directories` is set, nullptr otherwise.
    SyncGuardPtr getDirectorySyncGuard(const DiskPtr & disk, const std::string & relative_path) const;

    /// Get directory queue thread and connection pool created by disk and subdirectory name
    ///
    /// Used for the INSERT into Distributed in case of distributed_foreground_insert==1, from DistributedSink.
    std::shared_ptr<DistributedAsyncInsertDirectoryQueue> getDirectoryQueue(const DiskPtr & disk, const std::string & name);

    /// Parse the address corresponding to the directory name of the directory queue
    Cluster::Addresses parseAddresses(const std::string & name) const;

    /// Return list of metrics for all created monitors
    /// (note that monitors are created lazily, i.e. until at least one INSERT executed)
    ///
    /// Used by StorageSystemDistributionQueue
    std::vector<DistributedAsyncInsertDirectoryQueue::Status> getDirectoryQueueStatuses() const;

    IColumn::Selector createSelector(const Cluster::SlotToShard & slot_to_shard, const ColumnWithTypeAndName & result) const;
    /// Apply the following settings:
    /// - optimize_skip_unused_shards
    /// - force_optimize_skip_unused_shards
    ///
    /// Sets `query_info.slot_to_shard` if it returns a cluster.
    ClusterPtr getOptimizedCluster(
        ContextPtr local_context,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info) const;

    ClusterPtr skipUnusedShardsWithAnalyzer(
        ClusterPtr cluster, SelectQueryInfo & query_info, const StorageSnapshotPtr & storage_snapshot, ContextPtr context) const;

    /// This method returns optimal query processing stage.
    ///
    /// Here is the list of stages (from the less optimal to more optimal):
    /// - WithMergeableState
    /// - WithMergeableStateAfterAggregation
    /// - WithMergeableStateAfterAggregationAndLimit
    /// - Complete
    ///
    /// Some simple queries without GROUP BY/DISTINCT can use more optimal stage.
    ///
    /// Also in case of optimize_distributed_group_by_sharding_key=1 the queries
    /// with GROUP BY/DISTINCT sharding_key can also use more optimal stage.
    /// (see also optimize_skip_unused_shards/allow_nondeterministic_optimize_skip_unused_shards)
    ///
    /// @return QueryProcessingStage or empty std::optoinal
    /// (in this case regular WithMergeableState should be used)
    std::optional<QueryProcessingStage::Enum> getOptimizedQueryProcessingStageAnalyzer(const SelectQueryInfo & query_info, const Settings & settings) const;

    /// The stage `getQueryProcessingStage` returns, chosen after the shards to query are known.
    QueryProcessingStage::Enum chooseQueryProcessingStage(
        QueryProcessingStage::Enum to_stage, const Settings & settings, size_t nodes, const SelectQueryInfo & query_info) const;

    bool isShardingKeySuitsQueryTreeNodeExpression(const QueryTreeNodePtr & expr, const SelectQueryInfo & query_info) const;

    /// Throws when the remote table has a column among `key_columns` whose conversion to the type
    /// declared here does not preserve the order and distinctness (see `conversionPreservesOrder`),
    /// because the shards then sort or reduce by one type and the initiator relies on another.
    /// `std::nullopt` means the key columns are unknown, and then every column is checked. The remote table is only
    /// visible when a shard of `cluster` is this server; nothing is checked otherwise.
    void checkRemoteTableConversionPreservesOrder(
        ContextPtr local_context,
        const StorageSnapshotPtr & storage_snapshot,
        const ClusterPtr & cluster,
        const std::optional<NameSet> & key_columns) const;

    /// The implicit `rand()` sharding key of a `Remote` database proxy (see `DatabaseRemote`) exists
    /// only to spread `INSERT` rows across the shards; it says nothing about data placement. The read
    /// path (shard pruning under `optimize_skip_unused_shards`/`force_optimize_skip_unused_shards`,
    /// the distributed group-by optimization) must behave as if such a table has no sharding key,
    /// exactly like a `Distributed` table declared without one.
    bool hasShardingKeyForReads() const { return has_sharding_key && !is_remote_database_proxy; }

    size_t getRandomShardIndex(const Cluster::ShardsInfo & shards);
    std::string getClusterName() const { return cluster_name.empty() ? "<remote>" : cluster_name; }

    const DistributedSettings & getDistributedSettingsRef() const { return *distributed_settings; }

    void delayInsertOrThrowIfNeeded(const std::function<bool()> & is_cancelled) const;

    std::optional<QueryPipeline>
    distributedWriteFromClusterStorage(IStorageCluster & src_storage_cluster, const ASTInsertQuery & query, ContextPtr context) const;
    std::optional<QueryPipeline> distributedWriteBetweenDistributedTables(const StorageDistributed & src_distributed, const ASTInsertQuery & query, ContextPtr context) const;

    static VirtualColumnsDescription createVirtuals();

    String remote_database;
    String remote_table;
    ASTPtr remote_table_function_ptr;
    StorageID remote_storage;

    LoggerPtr log;

    /// Used to implement TableFunctionRemote.
    std::shared_ptr<Cluster> owned_cluster;

    /// Is empty if this storage implements TableFunctionRemote.
    const String cluster_name;

    bool has_sharding_key;
    ASTPtr sharding_key;
    bool sharding_key_is_deterministic = false;
    /// Fixed within a query but possibly not across queries (`dictGet`); see the INSERT SELECT guard
    /// in `distributedWriteFromClusterStorage`.
    bool sharding_key_is_deterministic_in_scope_of_query = false;
    ExpressionActionsPtr sharding_key_expr;
    bool sharding_key_has_unbuilt_set = false;
    String sharding_key_column_name;

    /// Used for global monotonic ordering of files to send.
    SimpleIncrement file_names_increment;

    ActionBlocker async_insert_blocker;

    String relative_data_path;

    /// Can be empty if relative_data_path is empty. In this case, a directory for the data to be sent is not created.
    StoragePolicyPtr storage_policy;
    /// The main volume to store data.
    /// Storage policy may have several configured volumes, but second and other volumes are used for parts movement in MergeTree engine.
    /// For Distributed engine such configuration doesn't make sense and only the first (main) volume will be used to store data.
    /// Other volumes will be ignored. It's needed to allow using the same multi-volume policy both for Distributed and other engines.
    VolumePtr data_volume;

    std::unique_ptr<DistributedSettings> distributed_settings;

    /// Is set if the table has the `bucket_map_zookeeper_path` setting.
    std::unique_ptr<DistributedBucketMapWatcher> bucket_map_watcher;

    /// The bucket map of every running INSERT query: all sinks of a query route rows with the same version.
    /// The entry of a finished query is removed by the next INSERT.
    mutable std::mutex insert_bucket_maps_mutex;
    mutable std::map<std::weak_ptr<QueryStatus>, std::shared_ptr<const DistributedBucketMap>, std::owner_less<>> insert_bucket_maps
        TSA_GUARDED_BY(insert_bucket_maps_mutex);

    struct ClusterNodeData
    {
        std::shared_ptr<DistributedAsyncInsertDirectoryQueue> directory_queue;
        ConnectionPoolWithFailoverPtr connection_pool;
        Cluster::Addresses addresses;
        size_t clusters_version{};
    };
    std::unordered_map<std::string, ClusterNodeData> cluster_nodes_data;
    mutable std::mutex cluster_nodes_mutex;

    // For random shard index generation
    mutable std::mutex rng_mutex;
    pcg64 rng;

    bool is_remote_function;

    /// The storage is a table of a `Remote` database: a transient proxy over the remote table with
    /// no data of its own. Such a proxy enforces the caller's own rights on
    /// `remote_database.remote_table` in `read`/`write` when a shard points to this server, where
    /// the query runs directly under the caller and the stored engine credentials do not apply
    /// (the ordinary resolution path of the database validates only `SHOW_COLUMNS`; the `remote`
    /// table function performs the same check at storage construction time instead, in
    /// `TableFunctionRemote::executeImpl`, because there the query kind is known by then). It also
    /// rejects `TRUNCATE`, which for a `Distributed` storage only clears the on-disk async-insert
    /// spool: the proxy has none, so it would be a silent no-op reported as success.
    bool is_remote_database_proxy;

    void checkLocalShardAccess(const AccessFlags & access, const ContextPtr & local_context) const;
};

/// The `SecretArgumentsSpec` of the `remote`/`remoteSecure` table functions and the `Remote`/`RemoteSecure` table engines.
SecretArgumentsSpec remoteSecretArguments();

}
