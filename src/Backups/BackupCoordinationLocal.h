#pragma once

#include <Backups/IBackupCoordination.h>
#include <Backups/BackupConcurrencyCheck.h>
#include <Backups/BackupCoordinationFileInfos.h>
#include <Backups/BackupCoordinationReplicatedAccess.h>
#include <Backups/BackupCoordinationReplicatedDirectories.h>
#include <Backups/BackupCoordinationReplicatedTables.h>
#include <Backups/BackupCoordinationKeeperMapTables.h>
#include <Backups/BackupSettings.h>
#include <base/defines.h>
#include <cstddef>
#include <mutex>
#include <optional>
#include <unordered_set>


namespace Poco { class Logger; }

namespace DB
{

/// Implementation of the IBackupCoordination interface performing coordination in memory.
class BackupCoordinationLocal : public IBackupCoordination
{
public:
    /// `is_stored_` is false for a backup that is sent to its reader while it is made (`BACKUP ... TO Client`):
    /// it is a part of a transfer of data, such as `ALTER TABLE ... FETCH PARTITION ... FROM remote(...)`, not
    /// a backup of its own, so it neither needs the server setting `allow_concurrent_backups` nor counts for it.
    explicit BackupCoordinationLocal(
        const BackupSettings & backup_settings_,
        bool allow_concurrent_backup_,
        BackupConcurrencyCounters & concurrency_counters_,
        bool is_stored_ = true);

    ~BackupCoordinationLocal() override;

    void setQueryIsSentToOtherHosts() override {}
    bool isQuerySentToOtherHosts() const override { return false; }
    Strings setStage(const String &, const String &, bool) override { return {}; }
    void setError(std::exception_ptr, bool) override { is_error_set = true; }  /// BackupStarter::onException() has already logged the error.
    bool isErrorSet() const override { return is_error_set; }
    void waitOtherHostsFinish(bool) const override {}
    void finish(bool) override { is_finished = true; }
    bool finished() const override { return is_finished; }
    bool allHostsFinished() const override { return finished(); }
    void cleanup(bool) override {}

    void addReplicatedPartNames(const String & table_zk_path, const String & table_name_for_logs, const String & replica_name,
                                const std::vector<PartNameAndChecksum> & part_names_and_checksums) override;
    Strings getReplicatedPartNames(const String & table_zk_path, const String & replica_name) const override;

    void addReplicatedMutations(const String & table_zk_path, const String & table_name_for_logs, const String & replica_name,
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

    /// A backup without ON CLUSTER has no initiating host: the query itself takes the decision
    /// against its own user (see `backupNamedCollections`).
    bool doesInitiatorTakeNamedCollectionsExportDecision() const override { return true; }
    bool doesInitiatorSupportBlobsListContainer() const override { return true; }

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

private:
    LoggerPtr const log;
    std::optional<BackupConcurrencyCheck> concurrency_check;

    BackupCoordinationReplicatedTables replicated_tables TSA_GUARDED_BY(replicated_tables_mutex);
    BackupCoordinationReplicatedAccess replicated_access TSA_GUARDED_BY(replicated_access_mutex);
    BackupCoordinationReplicatedDirectories<std::pair<String, UserDefinedSQLObjectType>> replicated_sql_objects TSA_GUARDED_BY(replicated_sql_objects_mutex);
    BackupCoordinationReplicatedDirectories<std::pair<String, WorkloadEntityType>> replicated_workload_entities TSA_GUARDED_BY(replicated_workload_entities_mutex);
    BackupCoordinationReplicatedDirectories<String> replicated_named_collections TSA_GUARDED_BY(replicated_named_collections_mutex);
    BackupCoordinationReplicatedDirectories<String> replicated_sql_defined_handlers TSA_GUARDED_BY(replicated_sql_defined_handlers_mutex);
    BackupCoordinationFileInfos file_infos TSA_GUARDED_BY(file_infos_mutex);
    BackupCoordinationKeeperMapTables keeper_map_tables TSA_GUARDED_BY(keeper_map_tables_mutex);
    BackupCoordinationKeeperMapTables rocksdb_tables TSA_GUARDED_BY(rocksdb_tables_mutex);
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

    std::atomic<bool> is_finished = false;
    std::atomic<bool> is_error_set = false;
};

}
