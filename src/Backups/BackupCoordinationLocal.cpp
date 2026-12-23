#include <Backups/BackupCoordinationLocal.h>

#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/logger_useful.h>


namespace DB
{

BackupCoordinationLocal::BackupCoordinationLocal(
    const BackupSettings & backup_settings_, bool allow_concurrent_backup_, BackupConcurrencyCounters & concurrency_counters_, bool is_stored_)
    : log(getLogger("BackupCoordinationLocal"))
    , file_infos(
          BackupCoordinationFileInfos::Config{
              !backup_settings_.deduplicate_files,
              backup_settings_.data_file_name_generator,
              *backup_settings_.data_file_name_prefix_length,
              backup_settings_.backup_use_packed_format,
              backup_settings_.backup_pack_size,
              backup_settings_.backup_pack_min_size})
{
    if (is_stored_)
        concurrency_check.emplace(
            /* is_restore = */ false, /* on_cluster = */ false, /* zookeeper_path = */ "", allow_concurrent_backup_, concurrency_counters_);
}

BackupCoordinationLocal::~BackupCoordinationLocal() = default;

ZooKeeperRetriesInfo BackupCoordinationLocal::getOnClusterInitializationKeeperRetriesInfo() const
{
    return {};
}

void BackupCoordinationLocal::addReplicatedPartNames(const String & table_zk_path, const String & table_name_for_logs, const String & replica_name, const std::vector<PartNameAndChecksum> & part_names_and_checksums)
{
    std::lock_guard lock{replicated_tables_mutex};
    replicated_tables.addPartNames({table_zk_path, table_name_for_logs, replica_name, part_names_and_checksums});
}

Strings BackupCoordinationLocal::getReplicatedPartNames(const String & table_zk_path, const String & replica_name) const
{
    std::lock_guard lock{replicated_tables_mutex};
    return replicated_tables.getPartNames(table_zk_path, replica_name);
}


void BackupCoordinationLocal::addReplicatedMutations(const String & table_zk_path, const String & table_name_for_logs, const String & replica_name, const std::vector<MutationInfo> & mutations)
{
    std::lock_guard lock{replicated_tables_mutex};
    replicated_tables.addMutations({table_zk_path, table_name_for_logs, replica_name, mutations});
}

std::vector<IBackupCoordination::MutationInfo> BackupCoordinationLocal::getReplicatedMutations(const String & table_zk_path, const String & replica_name) const
{
    std::lock_guard lock{replicated_tables_mutex};
    return replicated_tables.getMutations(table_zk_path, replica_name);
}


void BackupCoordinationLocal::addReplicatedDataPath(const String & table_zk_path, const String & data_path)
{
    std::lock_guard lock{replicated_tables_mutex};
    replicated_tables.addDataPath({table_zk_path, data_path});
}

Strings BackupCoordinationLocal::getReplicatedDataPaths(const String & table_zk_path) const
{
    std::lock_guard lock{replicated_tables_mutex};
    return replicated_tables.getDataPaths(table_zk_path);
}


void BackupCoordinationLocal::addReplicatedAccessFilePath(const String & access_zk_path, AccessEntityType access_entity_type, const String & file_path)
{
    std::lock_guard lock{replicated_access_mutex};
    replicated_access.addFilePath({access_zk_path, access_entity_type, "", file_path});
}

Strings BackupCoordinationLocal::getReplicatedAccessFilePaths(const String & access_zk_path, AccessEntityType access_entity_type) const
{
    std::lock_guard lock{replicated_access_mutex};
    return replicated_access.getFilePaths(access_zk_path, access_entity_type, "");
}


void BackupCoordinationLocal::addReplicatedSQLObjectsDir(const String & loader_zk_path, UserDefinedSQLObjectType object_type, const String & dir_path)
{
    std::lock_guard lock{replicated_sql_objects_mutex};
    replicated_sql_objects.addDirectory({{loader_zk_path, object_type}, "", dir_path});
}

Strings BackupCoordinationLocal::getReplicatedSQLObjectsDirs(const String & loader_zk_path, UserDefinedSQLObjectType object_type) const
{
    std::lock_guard lock{replicated_sql_objects_mutex};
    return replicated_sql_objects.getDirectories({loader_zk_path, object_type}, "");
}

void BackupCoordinationLocal::addReplicatedWorkloadEntitiesDir(const String & loader_zk_path, WorkloadEntityType entity_type, const String & dir_path)
{
    std::lock_guard lock{replicated_workload_entities_mutex};
    replicated_workload_entities.addDirectory({{loader_zk_path, entity_type}, "", dir_path});
}

Strings BackupCoordinationLocal::getReplicatedWorkloadEntitiesDirs(const String & loader_zk_path, WorkloadEntityType entity_type) const
{
    std::lock_guard lock{replicated_workload_entities_mutex};
    return replicated_workload_entities.getDirectories({loader_zk_path, entity_type}, "");
}

void BackupCoordinationLocal::addReplicatedNamedCollectionsDir(const String & replication_id, const String & dir_path)
{
    std::lock_guard lock{replicated_named_collections_mutex};
    replicated_named_collections.addDirectory({replication_id, "", dir_path});
}

Strings BackupCoordinationLocal::getReplicatedNamedCollectionsDirs(const String & replication_id) const
{
    std::lock_guard lock{replicated_named_collections_mutex};
    return replicated_named_collections.getDirectories(replication_id, "");
}

void BackupCoordinationLocal::addReplicatedSQLDefinedHandlersDir(const String & replication_id, const String & dir_path)
{
    std::lock_guard lock{replicated_sql_defined_handlers_mutex};
    replicated_sql_defined_handlers.addDirectory({replication_id, "", dir_path});
}

Strings BackupCoordinationLocal::getReplicatedSQLDefinedHandlersDirs(const String & replication_id) const
{
    std::lock_guard lock{replicated_sql_defined_handlers_mutex};
    return replicated_sql_defined_handlers.getDirectories(replication_id, "");
}

void BackupCoordinationLocal::addKeeperMapTable(const String & table_zookeeper_root_path, const String & table_id, const String & data_path_in_backup)
{
    std::lock_guard lock(keeper_map_tables_mutex);
    keeper_map_tables.addTable(table_zookeeper_root_path, table_id, data_path_in_backup);
}

String BackupCoordinationLocal::getKeeperMapDataPath(const String & table_zookeeper_root_path) const
{
    std::lock_guard lock(keeper_map_tables_mutex);
    return keeper_map_tables.getDataPath(table_zookeeper_root_path);
}

void BackupCoordinationLocal::addRocksDBTable(const String & rocksdb_dir, const String & election_id, const String & data_path_in_backup)
{
    std::lock_guard lock(rocksdb_tables_mutex);
    rocksdb_tables.addTable(rocksdb_dir, election_id, data_path_in_backup);
}

String BackupCoordinationLocal::getRocksDBDataPath(const String & rocksdb_dir) const
{
    std::lock_guard lock(rocksdb_tables_mutex);
    return rocksdb_tables.getDataPath(rocksdb_dir);
}

String BackupCoordinationLocal::getRocksDBDataOwnerElectionId(const String & rocksdb_dir) const
{
    std::lock_guard lock(rocksdb_tables_mutex);
    return rocksdb_tables.getTableId(rocksdb_dir);
}


void BackupCoordinationLocal::addFileInfos(BackupFileInfos && file_infos_)
{
    std::lock_guard lock{file_infos_mutex};
    file_infos.addFileInfos(std::move(file_infos_), "");
}

const BackupFileInfos & BackupCoordinationLocal::getFileInfos() const
{
    std::lock_guard lock{file_infos_mutex};
    return file_infos.getFileInfos("");
}

void BackupCoordinationLocal::forEachFileInfoForAllHosts(const std::function<void(const BackupFileInfo &)> & callback) const
{
    std::lock_guard lock{file_infos_mutex};
    file_infos.forEachFileInfoForAllHosts(callback);
}

size_t BackupCoordinationLocal::getNumEntries() const
{
    std::lock_guard lock{file_infos_mutex};
    return file_infos.getNumEntries();
}

UInt64 BackupCoordinationLocal::getSizeOfEntries() const
{
    std::lock_guard lock{file_infos_mutex};
    return file_infos.getSizeOfEntries();
}

bool BackupCoordinationLocal::startWritingFile(size_t data_file_index)
{
    std::lock_guard lock{writing_files_mutex};
    /// Return false if this function was already called with this `data_file_index`.
    return writing_files.emplace(data_file_index).second;
}

}
