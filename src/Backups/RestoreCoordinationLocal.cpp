#include <Backups/RestoreCoordinationLocal.h>

#include <Parsers/ASTCreateQuery.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/logger_useful.h>

#include <algorithm>


namespace DB
{

RestoreCoordinationLocal::RestoreCoordinationLocal(
    bool allow_concurrent_restore_, BackupConcurrencyCounters & concurrency_counters_)
    : log(getLogger("RestoreCoordinationLocal"))
    , concurrency_check(/* is_restore = */ true, /* on_cluster = */ false, /* zookeeper_path = */ "", allow_concurrent_restore_, concurrency_counters_)
{
}

RestoreCoordinationLocal::~RestoreCoordinationLocal() = default;

ZooKeeperRetriesInfo RestoreCoordinationLocal::getOnClusterInitializationKeeperRetriesInfo() const
{
    return {};
}

bool RestoreCoordinationLocal::acquireCreatingSharedDatabase(const String & database_name)
{
    std::lock_guard lock{mutex};
    return acquired_shared_databases.emplace(database_name).second;
}

bool RestoreCoordinationLocal::acquireCreatingTableInReplicatedDatabase(const String & database_zk_path, const String & table_name)
{
    std::lock_guard lock{mutex};
    return acquired_tables_in_replicated_databases.emplace(std::pair<String, String>{database_zk_path, table_name}).second;
}

bool RestoreCoordinationLocal::acquireInsertingDataIntoReplicatedTable(const String & table_zk_path)
{
    std::lock_guard lock{mutex};
    return acquired_data_in_replicated_tables.emplace(table_zk_path).second;
}

bool RestoreCoordinationLocal::acquireReplicatedAccessStorage(const String &)
{
    return true;
}

bool RestoreCoordinationLocal::acquireReplicatedSQLObjects(const String &, UserDefinedSQLObjectType)
{
    return true;
}

void RestoreCoordinationLocal::addReplicatedSQLObjectsDir(const String & loader_zk_path, UserDefinedSQLObjectType object_type, const String & dir_path)
{
    std::lock_guard lock{mutex};
    auto & dirs = replicated_sql_objects_dirs[{loader_zk_path, object_type}];
    if (std::find(dirs.begin(), dirs.end(), dir_path) == dirs.end())
        dirs.push_back(dir_path);
}

Strings RestoreCoordinationLocal::getReplicatedSQLObjectsDirs(const String & loader_zk_path, UserDefinedSQLObjectType object_type) const
{
    std::lock_guard lock{mutex};
    auto it = replicated_sql_objects_dirs.find({loader_zk_path, object_type});
    if (it == replicated_sql_objects_dirs.end())
        return {};
    return it->second;
}

bool RestoreCoordinationLocal::acquireReplicatedWorkloadEntities(const String &)
{
    return true;
}

bool RestoreCoordinationLocal::acquireReplicatedNamedCollections(const String &)
{
    return true;
}

void RestoreCoordinationLocal::addReplicatedNamedCollectionsDir(const String & replication_id, const String & dir_path)
{
    std::lock_guard lock{mutex};
    auto & dirs = replicated_named_collections_dirs[replication_id];
    if (std::find(dirs.begin(), dirs.end(), dir_path) == dirs.end())
        dirs.push_back(dir_path);
}

Strings RestoreCoordinationLocal::getReplicatedNamedCollectionsDirs(const String & replication_id) const
{
    std::lock_guard lock{mutex};
    auto it = replicated_named_collections_dirs.find(replication_id);
    if (it == replicated_named_collections_dirs.end())
        return {};
    return it->second;
}

bool RestoreCoordinationLocal::acquireReplicatedSQLDefinedHandlers(const String &)
{
    return true;
}

void RestoreCoordinationLocal::addReplicatedSQLDefinedHandlersDir(const String & replication_id, const String & dir_path)
{
    std::lock_guard lock{mutex};
    auto & dirs = replicated_sql_defined_handlers_dirs[replication_id];
    if (std::find(dirs.begin(), dirs.end(), dir_path) == dirs.end())
        dirs.push_back(dir_path);
}

Strings RestoreCoordinationLocal::getReplicatedSQLDefinedHandlersDirs(const String & replication_id) const
{
    std::lock_guard lock{mutex};
    auto it = replicated_sql_defined_handlers_dirs.find(replication_id);
    if (it == replicated_sql_defined_handlers_dirs.end())
        return {};
    return it->second;
}

bool RestoreCoordinationLocal::acquireInsertingDataForKeeperMap(const String & root_zk_path, const String & /*table_unique_id*/)
{
    std::lock_guard lock{mutex};
    return acquired_data_in_keeper_map_tables.emplace(root_zk_path).second;
}

void RestoreCoordinationLocal::addRocksDBTable(const String & rocksdb_dir, const String & election_id)
{
    std::lock_guard lock{mutex};
    auto [it, inserted] = rocksdb_data_owner.emplace(rocksdb_dir, election_id);
    if (!inserted && election_id > it->second)
        it->second = election_id;
}

String RestoreCoordinationLocal::getRocksDBDataOwnerElectionId(const String & rocksdb_dir) const
{
    std::lock_guard lock{mutex};
    auto it = rocksdb_data_owner.find(rocksdb_dir);
    return it != rocksdb_data_owner.end() ? it->second : String{};
}

void RestoreCoordinationLocal::generateUUIDForTable(ASTCreateQuery & create_query)
{
    String query_str = create_query.formatWithSecretsOneLine();

    auto find_in_map = [&]() TSA_REQUIRES(mutex)
    {
        auto it = create_query_uuids.find(query_str);
        if (it != create_query_uuids.end())
        {
            it->second.copyToQuery(create_query);
            return true;
        }
        return false;
    };

    {
        std::lock_guard lock{mutex};
        if (find_in_map())
            return;
    }

    CreateQueryUUIDs new_uuids{create_query, /* generate_random= */ true, /* for_restore= */ true};
    new_uuids.copyToQuery(create_query);

    {
        std::lock_guard lock{mutex};
        if (find_in_map())
            return;
        create_query_uuids[query_str] = new_uuids;
    }
}

}
