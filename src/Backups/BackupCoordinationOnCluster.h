#pragma once

#include <Backups/IBackupCoordination.h>
#include <Backups/BackupCoordinationCleaner.h>
#include <Backups/BackupCoordinationFileInfos.h>
#include <Backups/BackupCoordinationReplicatedAccess.h>
#include <Backups/BackupCoordinationReplicatedDirectories.h>
#include <Backups/BackupCoordinationReplicatedTables.h>
#include <Backups/BackupCoordinationKeeperMapTables.h>
#include <Backups/BackupCoordinationStageSync.h>
#include <Backups/BackupSettings.h>
#include <Backups/WithRetries.h>


namespace DB
{

/// Implementation of the IBackupCoordination interface performing coordination via ZooKeeper. It's necessary for "BACKUP ON CLUSTER".
class BackupCoordinationOnCluster : public IBackupCoordination
{
public:
    /// Empty string as the current host is used to mark the initiator of a BACKUP ON CLUSTER query.
    static const constexpr std::string_view kInitiator = BackupCoordinationStageSync::kInitiator;

    BackupCoordinationOnCluster(
        const BackupSettings & backup_settings_,
        const String & root_zookeeper_path_,
        zkutil::GetZooKeeper get_zookeeper_,
        const BackupKeeperSettings & keeper_settings_,
        const String & current_host_,
        const Strings & all_hosts_,
        bool allow_concurrent_backup_,
        BackupConcurrencyCounters & concurrency_counters_,
        ThreadPoolCallbackRunnerUnsafe<void> schedule_,
        QueryStatusPtr process_list_element_);

    ~BackupCoordinationOnCluster() override;

    void startup() override;

    void setQueryIsSentToOtherHosts() override;
    bool isQuerySentToOtherHosts() const override;
    Strings setStage(const String & new_stage, const String & message, bool sync) override;
    void setError(std::exception_ptr exception, bool throw_if_error) override;
    bool isErrorSet() const override;
    void waitOtherHostsFinish(bool throw_if_error) const override;
    void finish(bool throw_if_error) override;
    bool finished() const override;
    bool allHostsFinished() const override;
    void cleanup(bool throw_if_error) override;

    void addReplicatedPartNames(
        const String & table_zk_path,
        const String & table_name_for_logs,
        const String & replica_name,
        const std::vector<PartNameAndChecksum> & part_names_and_checksums) override;

    Strings getReplicatedPartNames(const String & table_zk_path, const String & replica_name) const override;

    void addReplicatedMutations(
        const String & table_zk_path,
        const String & table_name_for_logs,
        const String & replica_name,
        const std::vector<MutationInfo> & mutations) override;

    std::vector<MutationInfo> getReplicatedMutations(const String & table_zk_path, const String & replica_name) const override;

    void addReplicatedDataPath(const String & table_zk_path, const String & data_path) override;
    Strings getReplicatedDataPaths(const String & table_zk_path) const override;

    void addReplicatedAccessFilePath(const String & access_zk_path, AccessEntityType access_entity_type, const String & file_path) override;
    Strings getReplicatedAccessFilePaths(const String & access_zk_path, AccessEntityType access_entity_type) const override;

    void addReplicatedSQLObjectsDir(const String & loader_zk_path, UserDefinedSQLObjectType object_type, const String & dir_path) override;
    Strings getReplicatedSQLObjectsDirs(const String & loader_zk_path, UserDefinedSQLObjectType object_type) const override;

    void addReplicatedWorkloadEntitiesDir(const String & loader_zk_path, WorkloadEntityType entity_type, const String & dir_path) override;
    Strings getReplicatedWorkloadEntitiesDirs(const String & loader_zk_path, WorkloadEntityType entity_type) const override;

    void addReplicatedNamedCollectionsDir(const String & replication_id, const String & dir_path) override;
    Strings getReplicatedNamedCollectionsDirs(const String & replication_id) const override;

    bool doesInitiatorTakeNamedCollectionsExportDecision() const override;
    bool doesInitiatorSupportBlobsListContainer() const override;

    void addReplicatedSQLDefinedHandlersDir(const String & replication_id, const String & dir_path) override;
    Strings getReplicatedSQLDefinedHandlersDirs(const String & replication_id) const override;

    void addKeeperMapTable(const String & table_zookeeper_root_path, const String & table_id, const String & data_path_in_backup) override;
    String getKeeperMapDataPath(const String & table_zookeeper_root_path) const override;

    void addRocksDBTable(const String & rocksdb_dir, const String & election_id, const String & data_path_in_backup) override;
    String getRocksDBDataPath(const String & rocksdb_dir) const override;
    String getRocksDBDataOwnerElectionId(const String & rocksdb_dir) const override;

    void addFileInfos(BackupFileInfos && file_infos) override;
    const BackupFileInfos & getFileInfos() const override;
    void forEachFileInfoForAllHosts(const std::function<void(const BackupFileInfo &)> & callback) const override;
    size_t getNumEntries() const override;
    UInt64 getSizeOfEntries() const override;
    bool startWritingFile(size_t data_file_index) override;

    ZooKeeperRetriesInfo getOnClusterInitializationKeeperRetriesInfo() const override;

    static Strings excludeInitiator(const Strings & all_hosts);
    static size_t findCurrentHostIndex(const String & current_host, const Strings & all_hosts);

private:
    void createRootNodes();

    void serializeToMultipleZooKeeperNodes(const String & path, const String & value, const String & logging_name);
    String deserializeFromMultipleZooKeeperNodes(const String & path, const String & logging_name) const;

    /// Creates the node `<parent_path>/<key_segments...>/<current_host>` keeping `value` and the nodes for the key segments,
    /// each of them if it doesn't exist.
    void createNodeOfCurrentHost(
        const String & parent_path, std::initializer_list<String> key_segments, const String & value, const String & logging_name);

    /// Reads data of all objects from ZooKeeper that replicas have added to backup and add it to the corresponding
    /// BackupCoordinationReplicated* objects.
    /// After that, calling addReplicated* functions is not allowed and throws an exception.
    void prepareReplicatedTables() const TSA_REQUIRES(replicated_tables_mutex);
    void prepareReplicatedAccess() const TSA_REQUIRES(replicated_access_mutex);
    void prepareReplicatedSQLObjects() const TSA_REQUIRES(replicated_sql_objects_mutex);
    void prepareReplicatedWorkloadEntities() const TSA_REQUIRES(replicated_workload_entities_mutex);
    void prepareReplicatedNamedCollections() const TSA_REQUIRES(replicated_named_collections_mutex);
    void prepareReplicatedSQLDefinedHandlers() const TSA_REQUIRES(replicated_sql_defined_handlers_mutex);
    void prepareKeeperMapTables() const TSA_REQUIRES(keeper_map_tables_mutex);
    void prepareRocksDBTables() const TSA_REQUIRES(rocksdb_tables_mutex);
    void prepareFileInfos() const TSA_REQUIRES(file_infos_mutex);

    const UUID backup_uuid;
    const String root_zookeeper_path;
    const String zookeeper_path;
    const BackupKeeperSettings keeper_settings;
    const Strings all_hosts;
    const Strings all_hosts_without_initiator;
    const String current_host;
    const size_t current_host_index;
    const bool plain_backup;
    const BackupDataFileNameGeneratorType data_file_name_gen;
    const size_t data_file_name_prefix_length;
    const QueryStatusPtr process_list_element;
    const LoggerPtr log;

    /// The order is important: `stage_sync` must be initialized after `with_retries` and `cleaner`.
    const WithRetries with_retries;
    BackupCoordinationCleaner cleaner;
    BackupCoordinationStageSync stage_sync;

    mutable std::optional<BackupCoordinationReplicatedTables> replicated_tables TSA_GUARDED_BY(replicated_tables_mutex);
    mutable std::optional<BackupCoordinationReplicatedAccess> replicated_access TSA_GUARDED_BY(replicated_access_mutex);
    mutable std::optional<BackupCoordinationReplicatedDirectories<std::pair<String, UserDefinedSQLObjectType>>> replicated_sql_objects TSA_GUARDED_BY(replicated_sql_objects_mutex);
    mutable std::optional<BackupCoordinationReplicatedDirectories<std::pair<String, WorkloadEntityType>>> replicated_workload_entities TSA_GUARDED_BY(replicated_workload_entities_mutex);
    mutable std::optional<BackupCoordinationReplicatedDirectories<String>> replicated_named_collections TSA_GUARDED_BY(replicated_named_collections_mutex);
    mutable std::optional<BackupCoordinationReplicatedDirectories<String>> replicated_sql_defined_handlers TSA_GUARDED_BY(replicated_sql_defined_handlers_mutex);
    mutable std::optional<BackupCoordinationFileInfos> file_infos TSA_GUARDED_BY(file_infos_mutex);
    mutable std::optional<BackupCoordinationKeeperMapTables> keeper_map_tables TSA_GUARDED_BY(keeper_map_tables_mutex);
    mutable std::optional<BackupCoordinationKeeperMapTables> rocksdb_tables TSA_GUARDED_BY(rocksdb_tables_mutex);
    std::unordered_set<size_t> writing_files TSA_GUARDED_BY(writing_files_mutex);

    mutable std::mutex replicated_tables_mutex;
    mutable std::mutex replicated_access_mutex;
    mutable std::mutex replicated_sql_objects_mutex;
    mutable std::mutex replicated_workload_entities_mutex;
    mutable std::mutex replicated_named_collections_mutex;
    mutable std::mutex replicated_sql_defined_handlers_mutex;
    mutable std::mutex file_infos_mutex;
    mutable std::mutex writing_files_mutex;
    mutable std::mutex keeper_map_tables_mutex;
    mutable std::mutex rocksdb_tables_mutex;
};

}
