#include <Backups/BackupCoordinationOnCluster.h>

#include <Access/Common/AccessEntityType.h>
#include <Backups/BackupCoordinationReplicatedAccess.h>
#include <Backups/BackupCoordinationStage.h>
#include <Common/ZooKeeper/Common.h>
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/FailPoint.h>
#include <Common/escapeForFileName.h>
#include <Functions/UserDefined/UserDefinedSQLObjectType.h>
#include <Common/Scheduler/Workload/IWorkloadEntityStorage.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <base/range.h>

#include <boost/algorithm/string.hpp>


namespace DB
{

namespace ErrorCodes
{
    extern const int FAULT_INJECTED;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char backup_coordination_fail_reading_file_infos[];
}

namespace
{
    using PartNameAndChecksum = IBackupCoordination::PartNameAndChecksum;
    using MutationInfo = IBackupCoordination::MutationInfo;

    struct ReplicatedPartNames
    {
        std::vector<PartNameAndChecksum> part_names_and_checksums;
        String table_name_for_logs;

        static String serialize(const std::vector<PartNameAndChecksum> & part_names_and_checksums_, const String & table_name_for_logs_)
        {
            WriteBufferFromOwnString out;
            writeBinary(part_names_and_checksums_.size(), out);
            for (const auto & part_name_and_checksum : part_names_and_checksums_)
            {
                writeBinary(part_name_and_checksum.part_name, out);
                writeBinary(part_name_and_checksum.checksum, out);
            }
            writeBinary(table_name_for_logs_, out);
            return out.str();
        }

        static ReplicatedPartNames deserialize(const String & str)
        {
            ReadBufferFromString in{str};
            ReplicatedPartNames res;
            size_t num = 0;
            readBinary(num, in);
            res.part_names_and_checksums.resize(num);
            for (size_t i = 0; i != num; ++i)
            {
                readBinary(res.part_names_and_checksums[i].part_name, in);
                readBinary(res.part_names_and_checksums[i].checksum, in);
            }
            readBinary(res.table_name_for_logs, in);
            return res;
        }
    };

    struct ReplicatedMutations
    {
        std::vector<MutationInfo> mutations;
        String table_name_for_logs;

        static String serialize(const std::vector<MutationInfo> & mutations_, const String & table_name_for_logs_)
        {
            WriteBufferFromOwnString out;
            writeBinary(mutations_.size(), out);
            for (const auto & mutation : mutations_)
            {
                writeBinary(mutation.id, out);
                writeBinary(mutation.entry, out);
            }
            writeBinary(table_name_for_logs_, out);
            return out.str();
        }

        static ReplicatedMutations deserialize(const String & str)
        {
            ReadBufferFromString in{str};
            ReplicatedMutations res;
            size_t num = 0;
            readBinary(num, in);
            res.mutations.resize(num);
            for (size_t i = 0; i != num; ++i)
            {
                readBinary(res.mutations[i].id, in);
                readBinary(res.mutations[i].entry, in);
            }
            readBinary(res.table_name_for_logs, in);
            return res;
        }
    };

    struct FileInfos
    {
        BackupFileInfos file_infos;

        static String serialize(const BackupFileInfos & file_infos_)
        {
            WriteBufferFromOwnString out;
            writeBinary(file_infos_.size(), out);
            for (const auto & info : file_infos_)
            {
                writeBinary(info.file_name, out);
                writeBinary(info.size, out);
                writeBinary(info.checksum, out);
                writeBinary(info.base_size, out);
                writeBinary(info.base_checksum, out);
                writeBinary(info.encrypted_by_disk, out);
                writeBinary(info.referenceTarget(), out);
                /// We don't store `info.data_file_name` and `info.data_file_index` because they're determined automalically
                /// after reading file infos for all the hosts (see the class BackupCoordinationFileInfos).
            }
            return out.str();
        }

        static FileInfos deserialize(const String & str)
        {
            ReadBufferFromString in{str};
            FileInfos res;
            size_t num = 0;
            readBinary(num, in);
            res.file_infos.resize(num);
            for (size_t i = 0; i != num; ++i)
            {
                auto & info = res.file_infos[i];
                readBinary(info.file_name, in);
                readBinary(info.size, in);
                readBinary(info.checksum, in);
                readBinary(info.base_size, in);
                readBinary(info.base_checksum, in);
                readBinary(info.encrypted_by_disk, in);
                String reference_target;
                readBinary(reference_target, in);
                info.setReferenceTarget(std::move(reference_target));
            }
            return res;
        }
    };

    /// Names of the ZooKeeper nodes keeping the directories of each type: part of the ZooKeeper layout shared by all hosts.
    String getZooKeeperNodeName(UserDefinedSQLObjectType object_type)
    {
        switch (object_type)
        {
            case UserDefinedSQLObjectType::Function: return "functions";
            case UserDefinedSQLObjectType::Type: return "types";
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown user-defined SQL object type: {}", static_cast<size_t>(object_type));
    }

    String getZooKeeperNodeName(WorkloadEntityType entity_type)
    {
        switch (entity_type)
        {
            case WorkloadEntityType::Workload: return "workloads";
            case WorkloadEntityType::Resource: return "resources";
            case WorkloadEntityType::MAX: break;
        }
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unknown workload entity type: {}", static_cast<size_t>(entity_type));
    }

    /// Reads the directories the hosts have added under `path`: each child is named after a host and keeps its directory.
    template <typename Key>
    void readDirectoriesOfHosts(
        const Coordination::ZooKeeperWithFaultInjection::Ptr & zk,
        const String & path,
        const Key & key,
        std::vector<typename BackupCoordinationReplicatedDirectories<Key>::DirectoryPath> & directories)
    {
        for (const String & host_id : zk->getChildren(path))
            directories.push_back({key, host_id, zk->get(path + "/" + host_id)});
    }
}

Strings BackupCoordinationOnCluster::excludeInitiator(const Strings & all_hosts)
{
    Strings all_hosts_without_initiator = all_hosts;
    [[maybe_unused]] bool has_initiator = (std::erase(all_hosts_without_initiator, kInitiator) > 0);
    chassert(has_initiator);
    return all_hosts_without_initiator;
}

size_t BackupCoordinationOnCluster::findCurrentHostIndex(const String & current_host, const Strings & all_hosts)
{
    auto it = std::find(all_hosts.begin(), all_hosts.end(), current_host);
    if (it == all_hosts.end())
        return all_hosts.size();
    return it - all_hosts.begin();
}


BackupCoordinationOnCluster::BackupCoordinationOnCluster(
    const BackupSettings & backup_settings_,
    const String & root_zookeeper_path_,
    zkutil::GetZooKeeper get_zookeeper_,
    const BackupKeeperSettings & keeper_settings_,
    const String & current_host_,
    const Strings & all_hosts_,
    bool allow_concurrent_backup_,
    BackupConcurrencyCounters & concurrency_counters_,
    ThreadPoolCallbackRunnerUnsafe<void> schedule_,
    QueryStatusPtr process_list_element_)
    : backup_uuid(*backup_settings_.backup_uuid)
    , root_zookeeper_path(root_zookeeper_path_)
    , zookeeper_path(root_zookeeper_path_ + "/backup-" + toString(backup_uuid))
    , keeper_settings(keeper_settings_)
    , all_hosts(all_hosts_)
    , all_hosts_without_initiator(excludeInitiator(all_hosts))
    , current_host(current_host_)
    , current_host_index(findCurrentHostIndex(current_host, all_hosts))
    , plain_backup(!backup_settings_.deduplicate_files)
    , data_file_name_gen(backup_settings_.data_file_name_generator)
    , data_file_name_prefix_length(*backup_settings_.data_file_name_prefix_length)
    , process_list_element(process_list_element_)
    , log(getLogger("BackupCoordinationOnCluster"))
    , with_retries(log, std::move(get_zookeeper_), keeper_settings, process_list_element_, [root_zookeeper_path_](Coordination::ZooKeeperWithFaultInjection::Ptr zk) { zk->sync(root_zookeeper_path_); })
    , cleaner(/* is_restore = */ false, zookeeper_path, with_retries, log)
    , stage_sync(/* is_restore = */ false, zkutil::joinZooKeeperPath(zookeeper_path, "stage"), current_host, all_hosts, allow_concurrent_backup_, concurrency_counters_, with_retries, std::move(schedule_), process_list_element_, log)
{
    /// If the current host isn't the initiator then there are other hosts working on this backup (at least the initiator itself).
    if (current_host != kInitiator)
        setQueryIsSentToOtherHosts();
}

BackupCoordinationOnCluster::~BackupCoordinationOnCluster() = default;

void BackupCoordinationOnCluster::startup()
{
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::startup");
    stage_sync.startup();
    createRootNodes();
}

void BackupCoordinationOnCluster::createRootNodes()
{
    with_retries.retryLoop("createRootNodes", WithRetries::kInitialization,
    [&](const WithRetries::FaultyKeeper & zk)
    {
        zk->createAncestors(zookeeper_path);
        zk->createIfNotExists(zookeeper_path, "");
        zk->createIfNotExists(zookeeper_path + "/repl_part_names", "");
        zk->createIfNotExists(zookeeper_path + "/repl_mutations", "");
        zk->createIfNotExists(zookeeper_path + "/repl_data_paths", "");
        zk->createIfNotExists(zookeeper_path + "/repl_access", "");
        zk->createIfNotExists(zookeeper_path + "/repl_sql_objects", "");
        zk->createIfNotExists(zookeeper_path + "/repl_workload_entities", "");
        zk->createIfNotExists(zookeeper_path + "/repl_named_collections", "");
        zk->createIfNotExists(zookeeper_path + "/repl_sql_defined_handlers", "");
        zk->createIfNotExists(zookeeper_path + "/keeper_map_tables", "");
        zk->createIfNotExists(zookeeper_path + "/rocksdb_tables", "");
        zk->createIfNotExists(zookeeper_path + "/file_infos", "");
        zk->createIfNotExists(zookeeper_path + "/writing_files", "");
    });
}

void BackupCoordinationOnCluster::setQueryIsSentToOtherHosts()
{
    stage_sync.setQueryIsSentToOtherHosts();
}

bool BackupCoordinationOnCluster::isQuerySentToOtherHosts() const
{
    return stage_sync.isQuerySentToOtherHosts();
}

Strings BackupCoordinationOnCluster::setStage(const String & new_stage, const String & message, bool sync)
{
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::setStage");
    stage_sync.setStage(new_stage, message);
    if (sync)
        return stage_sync.waitHostsReachStage(all_hosts_without_initiator, new_stage);
    return {};
}

void BackupCoordinationOnCluster::setError(std::exception_ptr exception, bool throw_if_error)
{
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::setError");
    stage_sync.setError(exception, throw_if_error);
}

bool BackupCoordinationOnCluster::isErrorSet() const
{
    return stage_sync.isErrorSet();
}

void BackupCoordinationOnCluster::waitOtherHostsFinish(bool throw_if_error) const
{
    stage_sync.waitOtherHostsFinish(throw_if_error);
}

void BackupCoordinationOnCluster::finish(bool throw_if_error)
{
    stage_sync.finish(throw_if_error);
}

bool BackupCoordinationOnCluster::finished() const
{
    return stage_sync.finished();
}

bool BackupCoordinationOnCluster::allHostsFinished() const
{
    return stage_sync.allHostsFinished();
}

void BackupCoordinationOnCluster::cleanup(bool throw_if_error)
{
    cleaner.cleanup(throw_if_error);
}

ZooKeeperRetriesInfo BackupCoordinationOnCluster::getOnClusterInitializationKeeperRetriesInfo() const
{
    return ZooKeeperRetriesInfo{keeper_settings.max_retries_while_initializing,
                                static_cast<UInt64>(keeper_settings.retry_initial_backoff_ms.count()),
                                static_cast<UInt64>(keeper_settings.retry_max_backoff_ms.count()),
                                process_list_element};
}

void BackupCoordinationOnCluster::serializeToMultipleZooKeeperNodes(const String & path, const String & value, const String & logging_name)
{
    with_retries.retryLoop(logging_name + "::create",
    [&](const WithRetries::FaultyKeeper & zk)
    {
        zk->createIfNotExists(path, "");
    });

    if (value.empty())
        return;

    size_t max_part_size = keeper_settings.value_max_size;
    if (!max_part_size)
        max_part_size = value.size();

    size_t num_parts = (value.size() + max_part_size - 1) / max_part_size; /// round up

    for (size_t i = 0; i != num_parts; ++i)
    {
        size_t begin = i * max_part_size;
        size_t end = std::min(begin + max_part_size, value.size());
        String part = value.substr(begin, end - begin);
        String part_path = fmt::format("{}/{:06}", path, i);

        with_retries.retryLoop(logging_name + "::createPart",
        [&](const WithRetries::FaultyKeeper & zk)
        {
            zk->createIfNotExists(part_path, part);
        });
    }
}

String BackupCoordinationOnCluster::deserializeFromMultipleZooKeeperNodes(const String & path, const String & logging_name) const
{
    Strings part_names;

    with_retries.retryLoop(logging_name + "::getChildren",
    [&](const WithRetries::FaultyKeeper & zk)
    {
        part_names = zk->getChildren(path);
        std::sort(part_names.begin(), part_names.end());
    });

    String res;
    for (const String & part_name : part_names)
    {
        String part;
        String part_path = path + "/" + part_name;
        with_retries.retryLoop(logging_name + "::get",
        [&](const WithRetries::FaultyKeeper & zk)
        {
            part = zk->get(part_path);
        });
        res += part;
    }
    return res;
}

void BackupCoordinationOnCluster::createNodeOfCurrentHost(
    const String & parent_path, std::initializer_list<String> key_segments, const String & value, const String & logging_name)
{
    with_retries.retryLoop(logging_name,
        [&](const WithRetries::FaultyKeeper & zk)
    {
        String path = parent_path;
        for (const String & key_segment : key_segments)
        {
            path += "/" + key_segment;
            zk->createIfNotExists(path, "");
        }
        path += "/" + current_host;
        zk->createIfNotExists(path, value);
    });
}


void BackupCoordinationOnCluster::addReplicatedPartNames(
    const String & table_zk_path,
    const String & table_name_for_logs,
    const String & replica_name,
    const std::vector<PartNameAndChecksum> & part_names_and_checksums)
{
    {
        std::lock_guard lock{replicated_tables_mutex};
        if (replicated_tables)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "addReplicatedPartNames() must not be called after preparing");
    }

    with_retries.retryLoop("addReplicatedPartNames",
    [&](const WithRetries::FaultyKeeper & zk)
    {
        String path = zookeeper_path + "/repl_part_names/" + escapeForFileName(table_zk_path);
        zk->createIfNotExists(path, "");
        path += "/" + escapeForFileName(replica_name);
        zk->createIfNotExists(path, ReplicatedPartNames::serialize(part_names_and_checksums, table_name_for_logs));
    });
}

Strings BackupCoordinationOnCluster::getReplicatedPartNames(const String & table_zk_path, const String & replica_name) const
{
    std::lock_guard lock{replicated_tables_mutex};
    prepareReplicatedTables();
    return replicated_tables->getPartNames(table_zk_path, replica_name);
}

void BackupCoordinationOnCluster::addReplicatedMutations(
    const String & table_zk_path,
    const String & table_name_for_logs,
    const String & replica_name,
    const std::vector<MutationInfo> & mutations)
{
    {
        std::lock_guard lock{replicated_tables_mutex};
        if (replicated_tables)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "addReplicatedMutations() must not be called after preparing");
    }

    with_retries.retryLoop("addReplicatedMutations",
        [&](const WithRetries::FaultyKeeper & zk)
        {
            String path = zookeeper_path + "/repl_mutations/" + escapeForFileName(table_zk_path);
            zk->createIfNotExists(path, "");
            path += "/" + escapeForFileName(replica_name);
            zk->createIfNotExists(path, ReplicatedMutations::serialize(mutations, table_name_for_logs));
        });
}

std::vector<IBackupCoordination::MutationInfo> BackupCoordinationOnCluster::getReplicatedMutations(const String & table_zk_path, const String & replica_name) const
{
    std::lock_guard lock{replicated_tables_mutex};
    prepareReplicatedTables();
    return replicated_tables->getMutations(table_zk_path, replica_name);
}


void BackupCoordinationOnCluster::addReplicatedDataPath(
    const String & table_zk_path, const String & data_path)
{
    {
        std::lock_guard lock{replicated_tables_mutex};
        if (replicated_tables)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "addReplicatedDataPath() must not be called after preparing");
    }

    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::addReplicatedDataPath");
    with_retries.retryLoop("addReplicatedDataPath",
    [&](const WithRetries::FaultyKeeper & zk)
    {
        String path = zookeeper_path + "/repl_data_paths/" + escapeForFileName(table_zk_path);
        zk->createIfNotExists(path, "");
        path += "/" + escapeForFileName(data_path);
        zk->createIfNotExists(path, "");
    });
}

Strings BackupCoordinationOnCluster::getReplicatedDataPaths(const String & table_zk_path) const
{
    std::lock_guard lock{replicated_tables_mutex};
    prepareReplicatedTables();
    return replicated_tables->getDataPaths(table_zk_path);
}


void BackupCoordinationOnCluster::prepareReplicatedTables() const
{
    if (replicated_tables)
        return;

    std::vector<BackupCoordinationReplicatedTables::PartNamesForTableReplica> part_names_for_replicated_tables;
    with_retries.retryLoop("prepareReplicatedTables::repl_part_names",
        [&](const WithRetries::FaultyKeeper & zk)
    {
        part_names_for_replicated_tables.clear();

        String path = zookeeper_path + "/repl_part_names";
        for (const String & escaped_table_zk_path : zk->getChildren(path))
        {
            String table_zk_path = unescapeForFileName(escaped_table_zk_path);
            String path2 = path + "/" + escaped_table_zk_path;
            for (const String & escaped_replica_name : zk->getChildren(path2))
            {
                String replica_name = unescapeForFileName(escaped_replica_name);
                auto part_names = ReplicatedPartNames::deserialize(zk->get(path2 + "/" + escaped_replica_name));
                part_names_for_replicated_tables.push_back(
                    {table_zk_path, part_names.table_name_for_logs, replica_name, part_names.part_names_and_checksums});
            }
        }
    });

    std::vector<BackupCoordinationReplicatedTables::MutationsForTableReplica> mutations_for_replicated_tables;
    with_retries.retryLoop("prepareReplicatedTables::repl_mutations",
        [&](const WithRetries::FaultyKeeper & zk)
    {
        mutations_for_replicated_tables.clear();

        String path = zookeeper_path + "/repl_mutations";
        for (const String & escaped_table_zk_path : zk->getChildren(path))
        {
            String table_zk_path = unescapeForFileName(escaped_table_zk_path);
            String path2 = path + "/" + escaped_table_zk_path;
            for (const String & escaped_replica_name : zk->getChildren(path2))
            {
                String replica_name = unescapeForFileName(escaped_replica_name);
                auto mutations = ReplicatedMutations::deserialize(zk->get(path2 + "/" + escaped_replica_name));
                mutations_for_replicated_tables.push_back(
                    {table_zk_path, mutations.table_name_for_logs, replica_name, mutations.mutations});
            }
        }
    });

    std::vector<BackupCoordinationReplicatedTables::DataPathForTableReplica> data_paths_for_replicated_tables;
    with_retries.retryLoop("prepareReplicatedTables::repl_data_paths",
        [&](const WithRetries::FaultyKeeper & zk)
    {
        data_paths_for_replicated_tables.clear();

        String path = zookeeper_path + "/repl_data_paths";
        for (const String & escaped_table_zk_path : zk->getChildren(path))
        {
            String table_zk_path = unescapeForFileName(escaped_table_zk_path);
            String path2 = path + "/" + escaped_table_zk_path;
            for (const String & escaped_data_path : zk->getChildren(path2))
            {
                String data_path = unescapeForFileName(escaped_data_path);
                data_paths_for_replicated_tables.push_back({table_zk_path, data_path});
            }
        }
    });

    replicated_tables.emplace();
    for (auto & part_names : part_names_for_replicated_tables)
        replicated_tables->addPartNames(std::move(part_names));
    for (auto & mutations : mutations_for_replicated_tables)
        replicated_tables->addMutations(std::move(mutations));
    for (auto & data_paths : data_paths_for_replicated_tables)
        replicated_tables->addDataPath(std::move(data_paths));
}

void BackupCoordinationOnCluster::addReplicatedAccessFilePath(const String & access_zk_path, AccessEntityType access_entity_type, const String & file_path)
{
    {
        std::lock_guard lock{replicated_access_mutex};
        if (replicated_access)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "addReplicatedAccessFilePath() must not be called after preparing");
    }

    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::addReplicatedAccessFilePath");
    createNodeOfCurrentHost(
        zookeeper_path + "/repl_access",
        {escapeForFileName(access_zk_path), AccessEntityTypeInfo::get(access_entity_type).name},
        file_path,
        "addReplicatedAccessFilePath");
}

Strings BackupCoordinationOnCluster::getReplicatedAccessFilePaths(const String & access_zk_path, AccessEntityType access_entity_type) const
{
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::getReplicatedAccessFilePaths");
    std::lock_guard lock{replicated_access_mutex};
    prepareReplicatedAccess();
    return replicated_access->getFilePaths(access_zk_path, access_entity_type, current_host);
}

void BackupCoordinationOnCluster::prepareReplicatedAccess() const
{
    if (replicated_access)
        return;

    std::vector<BackupCoordinationReplicatedAccess::FilePathForAccessEntity> file_path_for_access_entities;
    with_retries.retryLoop("prepareReplicatedAccess",
        [&](const WithRetries::FaultyKeeper & zk)
    {
        file_path_for_access_entities.clear();

        String path = zookeeper_path + "/repl_access";
        for (const String & escaped_access_zk_path : zk->getChildren(path))
        {
            String access_zk_path = unescapeForFileName(escaped_access_zk_path);
            String path2 = path + "/" + escaped_access_zk_path;
            for (const String & type_str : zk->getChildren(path2))
            {
                AccessEntityType type = AccessEntityTypeInfo::parseType(type_str);
                String path3 = path2 + "/" + type_str;
                for (const String & host_id : zk->getChildren(path3))
                {
                    String file_path = zk->get(path3 + "/" + host_id);
                    file_path_for_access_entities.push_back({access_zk_path, type, host_id, file_path});
                }
            }
        }
    });

    replicated_access.emplace();
    for (auto & file_path : file_path_for_access_entities)
        replicated_access->addFilePath(std::move(file_path));
}

void BackupCoordinationOnCluster::addReplicatedSQLObjectsDir(const String & loader_zk_path, UserDefinedSQLObjectType object_type, const String & dir_path)
{
    {
        std::lock_guard lock{replicated_sql_objects_mutex};
        if (replicated_sql_objects)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "addReplicatedSQLObjectsDir() must not be called after preparing");
    }

    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::addReplicatedSQLObjectsDir");
    createNodeOfCurrentHost(
        zookeeper_path + "/repl_sql_objects",
        {escapeForFileName(loader_zk_path), getZooKeeperNodeName(object_type)},
        dir_path,
        "addReplicatedSQLObjectsDir");
}

Strings BackupCoordinationOnCluster::getReplicatedSQLObjectsDirs(const String & loader_zk_path, UserDefinedSQLObjectType object_type) const
{
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::getReplicatedSQLObjectsDirs");
    std::lock_guard lock{replicated_sql_objects_mutex};
    prepareReplicatedSQLObjects();
    return replicated_sql_objects->getDirectories({loader_zk_path, object_type}, current_host);
}

void BackupCoordinationOnCluster::prepareReplicatedSQLObjects() const
{
    if (replicated_sql_objects)
        return;

    std::vector<BackupCoordinationReplicatedDirectories<std::pair<String, UserDefinedSQLObjectType>>::DirectoryPath> directories_for_sql_objects;
    with_retries.retryLoop("prepareReplicatedSQLObjects",
        [&](const WithRetries::FaultyKeeper & zk)
    {
        directories_for_sql_objects.clear();

        String path = zookeeper_path + "/repl_sql_objects";
        for (const String & escaped_loader_zk_path : zk->getChildren(path))
        {
            String loader_zk_path = unescapeForFileName(escaped_loader_zk_path);
            String objects_path = path + "/" + escaped_loader_zk_path;

            for (auto object_type : {UserDefinedSQLObjectType::Function, UserDefinedSQLObjectType::Type})
            {
                if (String type_path = objects_path + "/" + getZooKeeperNodeName(object_type); zk->exists(type_path))
                    readDirectoriesOfHosts(zk, type_path, std::pair{loader_zk_path, object_type}, directories_for_sql_objects);
            }
        }
    });

    replicated_sql_objects.emplace();
    for (auto & directory : directories_for_sql_objects)
        replicated_sql_objects->addDirectory(std::move(directory));
}

void BackupCoordinationOnCluster::addReplicatedWorkloadEntitiesDir(const String & loader_zk_path, WorkloadEntityType entity_type, const String & dir_path)
{
    {
        std::lock_guard lock{replicated_workload_entities_mutex};
        if (replicated_workload_entities)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "addReplicatedWorkloadEntitiesDir() must not be called after preparing");
    }

    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::addReplicatedWorkloadEntitiesDir");
    createNodeOfCurrentHost(
        zookeeper_path + "/repl_workload_entities",
        {escapeForFileName(loader_zk_path), getZooKeeperNodeName(entity_type)},
        dir_path,
        "addReplicatedWorkloadEntitiesDir");
}

Strings BackupCoordinationOnCluster::getReplicatedWorkloadEntitiesDirs(const String & loader_zk_path, WorkloadEntityType entity_type) const
{
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::getReplicatedWorkloadEntitiesDirs");
    std::lock_guard lock{replicated_workload_entities_mutex};
    prepareReplicatedWorkloadEntities();
    return replicated_workload_entities->getDirectories({loader_zk_path, entity_type}, current_host);
}

void BackupCoordinationOnCluster::prepareReplicatedWorkloadEntities() const
{
    if (replicated_workload_entities)
        return;

    std::vector<BackupCoordinationReplicatedDirectories<std::pair<String, WorkloadEntityType>>::DirectoryPath> directories_for_workload_entities;
    with_retries.retryLoop("prepareReplicatedWorkloadEntities",
        [&](const WithRetries::FaultyKeeper & zk)
    {
        directories_for_workload_entities.clear();

        String path = zookeeper_path + "/repl_workload_entities";
        for (const String & escaped_loader_zk_path : zk->getChildren(path))
        {
            String loader_zk_path = unescapeForFileName(escaped_loader_zk_path);
            String entities_path = path + "/" + escaped_loader_zk_path;

            for (auto entity_type : collections::range(WorkloadEntityType::MAX))
            {
                if (String type_path = entities_path + "/" + getZooKeeperNodeName(entity_type); zk->exists(type_path))
                    readDirectoriesOfHosts(zk, type_path, std::pair{loader_zk_path, entity_type}, directories_for_workload_entities);
            }
        }
    });

    replicated_workload_entities.emplace();
    for (auto & directory : directories_for_workload_entities)
        replicated_workload_entities->addDirectory(std::move(directory));
}

void BackupCoordinationOnCluster::addReplicatedNamedCollectionsDir(const String & replication_id, const String & dir_path)
{
    {
        std::lock_guard lock{replicated_named_collections_mutex};
        if (replicated_named_collections)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "addReplicatedNamedCollectionsDir() must not be called after preparing");
    }

    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::addReplicatedNamedCollectionsDir");
    createNodeOfCurrentHost(
        zookeeper_path + "/repl_named_collections",
        {escapeForFileName(replication_id)},
        dir_path,
        "addReplicatedNamedCollectionsDir");
}

Strings BackupCoordinationOnCluster::getReplicatedNamedCollectionsDirs(const String & replication_id) const
{
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::getReplicatedNamedCollectionsDirs");
    std::lock_guard lock{replicated_named_collections_mutex};
    prepareReplicatedNamedCollections();
    return replicated_named_collections->getDirectories(replication_id, current_host);
}

bool BackupCoordinationOnCluster::doesInitiatorTakeNamedCollectionsExportDecision() const
{
    return stage_sync.doesInitiatorTakeNamedCollectionsAccessDecisions();
}

bool BackupCoordinationOnCluster::doesInitiatorSupportBlobsListContainer() const
{
    return stage_sync.doesInitiatorSupportBlobsListContainer();
}

void BackupCoordinationOnCluster::prepareReplicatedNamedCollections() const
{
    if (replicated_named_collections)
        return;

    std::vector<BackupCoordinationReplicatedDirectories<String>::DirectoryPath> directories_for_named_collections;
    with_retries.retryLoop("prepareReplicatedNamedCollections",
        [&](const WithRetries::FaultyKeeper & zk)
    {
        directories_for_named_collections.clear();

        String path = zookeeper_path + "/repl_named_collections";
        for (const String & escaped_replication_id : zk->getChildren(path))
        {
            String replication_id = unescapeForFileName(escaped_replication_id);
            String collections_path = path + "/" + escaped_replication_id;
            readDirectoriesOfHosts(zk, collections_path, replication_id, directories_for_named_collections);
        }
    });

    replicated_named_collections.emplace();
    for (auto & directory : directories_for_named_collections)
        replicated_named_collections->addDirectory(std::move(directory));
}

void BackupCoordinationOnCluster::addReplicatedSQLDefinedHandlersDir(const String & replication_id, const String & dir_path)
{
    {
        std::lock_guard lock{replicated_sql_defined_handlers_mutex};
        if (replicated_sql_defined_handlers)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "`addReplicatedSQLDefinedHandlersDir` must not be called after preparing");
    }

    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::addReplicatedSQLDefinedHandlersDir");
    createNodeOfCurrentHost(
        zookeeper_path + "/repl_sql_defined_handlers",
        {escapeForFileName(replication_id)},
        dir_path,
        "addReplicatedSQLDefinedHandlersDir");
}

Strings BackupCoordinationOnCluster::getReplicatedSQLDefinedHandlersDirs(const String & replication_id) const
{
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::getReplicatedSQLDefinedHandlersDirs");
    std::lock_guard lock{replicated_sql_defined_handlers_mutex};
    prepareReplicatedSQLDefinedHandlers();
    return replicated_sql_defined_handlers->getDirectories(replication_id, current_host);
}

void BackupCoordinationOnCluster::prepareReplicatedSQLDefinedHandlers() const
{
    if (replicated_sql_defined_handlers)
        return;

    std::vector<BackupCoordinationReplicatedDirectories<String>::DirectoryPath> directories_for_handlers;
    with_retries.retryLoop("prepareReplicatedSQLDefinedHandlers",
        [&](const WithRetries::FaultyKeeper & zk)
    {
        directories_for_handlers.clear();

        String path = zookeeper_path + "/repl_sql_defined_handlers";
        for (const String & escaped_replication_id : zk->getChildren(path))
        {
            String replication_id = unescapeForFileName(escaped_replication_id);
            String handlers_path = path + "/" + escaped_replication_id;
            readDirectoriesOfHosts(zk, handlers_path, replication_id, directories_for_handlers);
        }
    });

    replicated_sql_defined_handlers.emplace();
    for (auto & directory : directories_for_handlers)
        replicated_sql_defined_handlers->addDirectory(std::move(directory));
}

void BackupCoordinationOnCluster::addKeeperMapTable(const String & table_zookeeper_root_path, const String & table_id, const String & data_path_in_backup)
{
    {
        std::lock_guard lock{keeper_map_tables_mutex};
        if (keeper_map_tables)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "addKeeperMapTable() must not be called after preparing");
    }

    with_retries.retryLoop("addKeeperMapTable",
    [&](const WithRetries::FaultyKeeper & zk)
    {
        String path = zookeeper_path + "/keeper_map_tables/" + escapeForFileName(table_id);
        if (auto res
            = zk->tryCreate(path, fmt::format("{}\n{}", table_zookeeper_root_path, data_path_in_backup), zkutil::CreateMode::Persistent);
            res != Coordination::Error::ZOK && res != Coordination::Error::ZNODEEXISTS)
            throw zkutil::KeeperException(res);
    });
}

void BackupCoordinationOnCluster::prepareKeeperMapTables() const
{
    if (keeper_map_tables)
        return;

    std::vector<std::pair<std::string, BackupCoordinationKeeperMapTables::KeeperMapTableInfo>> keeper_map_table_infos;
    with_retries.retryLoop("prepareKeeperMapTables",
        [&](const WithRetries::FaultyKeeper & zk)
    {
        keeper_map_table_infos.clear();

        const String tables_path = zkutil::joinZooKeeperPath(zookeeper_path, "keeper_map_tables");

        auto tables = zk->getChildren(tables_path);
        keeper_map_table_infos.reserve(tables.size());

        for (auto & table : tables)
            table = zkutil::joinZooKeeperPath(tables_path, table);

        auto tables_info = zk->get(tables);
        for (size_t i = 0; i < tables_info.size(); ++i)
        {
            const auto & table_info = tables_info[i];

            if (table_info.error != Coordination::Error::ZOK)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Path in Keeper {} is unexpectedly missing", tables[i]);

            std::vector<std::string> data;
            boost::split(data, table_info.data, [](char c) { return c == '\n'; });
            keeper_map_table_infos.emplace_back(
                std::move(data[0]),
                BackupCoordinationKeeperMapTables::KeeperMapTableInfo{
                    .table_id = zkutil::zooKeeperNodeName(tables[i]), .data_path_in_backup = std::move(data[1])});
        }
    });

    keeper_map_tables.emplace();
    for (const auto & [zk_root_path, table_info] : keeper_map_table_infos)
        keeper_map_tables->addTable(zk_root_path, table_info.table_id, table_info.data_path_in_backup);

}

String BackupCoordinationOnCluster::getKeeperMapDataPath(const String & table_zookeeper_root_path) const
{
    std::lock_guard lock(keeper_map_tables_mutex);
    prepareKeeperMapTables();
    return keeper_map_tables->getDataPath(table_zookeeper_root_path);
}

void BackupCoordinationOnCluster::addRocksDBTable(const String & rocksdb_dir, const String & election_id, const String & data_path_in_backup)
{
    {
        std::lock_guard lock{rocksdb_tables_mutex};
        if (rocksdb_tables)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "addRocksDBTable() must not be called after preparing");
    }

    /// rocksdb_dir is a host-local filesystem path, so two different hosts may pass the same string for
    /// distinct physical directories. Scope the coordination path by a per-host-qualified directory node
    /// so those are never wrongly de-duplicated, and so identical local table names on different hosts do
    /// not collide on the election_id child. Tables sharing one directory are always on the same host, so
    /// this keeps them grouped for owner election. Mirrors the restore-side structure in
    /// RestoreCoordinationOnCluster::addRocksDBTable.
    auto dir_key = escapeForFileName(fmt::format("{}\n{}", current_host, rocksdb_dir));
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::addRocksDBTable");
    with_retries.retryLoop("addRocksDBTable",
    [&](const WithRetries::FaultyKeeper & zk)
    {
        String dir_path = zookeeper_path + "/rocksdb_tables/" + dir_key;
        zk->createIfNotExists(dir_path, "");
        String path = dir_path + "/" + escapeForFileName(election_id);
        if (auto res = zk->tryCreate(path, data_path_in_backup, zkutil::CreateMode::Persistent);
            res != Coordination::Error::ZOK && res != Coordination::Error::ZNODEEXISTS)
            throw zkutil::KeeperException(res);
    });
}

void BackupCoordinationOnCluster::prepareRocksDBTables() const
{
    if (rocksdb_tables)
        return;

    std::vector<std::pair<std::string, BackupCoordinationKeeperMapTables::KeeperMapTableInfo>> rocksdb_table_infos;
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::prepareRocksDBTables");
    with_retries.retryLoop("prepareRocksDBTables",
        [&](const WithRetries::FaultyKeeper & zk)
    {
        rocksdb_table_infos.clear();

        const String tables_path = zkutil::joinZooKeeperPath(zookeeper_path, "rocksdb_tables");

        /// Two-level tree: rocksdb_tables/<escaped host-qualified dir>/<escaped election_id>, payload =
        /// data_path_in_backup. The dir node groups all tables sharing one host-local directory; the
        /// election_id child with the greatest value owns the shared data (see BackupCoordinationKeeperMapTables).
        for (const auto & escaped_dir_key : zk->getChildren(tables_path))
        {
            auto qualified_dir = unescapeForFileName(escaped_dir_key);
            const String dir_path = zkutil::joinZooKeeperPath(tables_path, escaped_dir_key);

            auto election_children = zk->getChildren(dir_path);
            std::vector<std::string> election_paths;
            election_paths.reserve(election_children.size());
            for (const auto & child : election_children)
                election_paths.push_back(zkutil::joinZooKeeperPath(dir_path, child));

            auto election_info = zk->get(election_paths);
            for (size_t i = 0; i < election_info.size(); ++i)
            {
                if (election_info[i].error != Coordination::Error::ZOK)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Path in Keeper {} is unexpectedly missing", election_paths[i]);

                rocksdb_table_infos.emplace_back(
                    qualified_dir,
                    BackupCoordinationKeeperMapTables::KeeperMapTableInfo{
                        .table_id = unescapeForFileName(zkutil::zooKeeperNodeName(election_paths[i])),
                        .data_path_in_backup = election_info[i].data});
            }
        }
    });

    rocksdb_tables.emplace();
    for (const auto & [qualified_dir, table_info] : rocksdb_table_infos)
        rocksdb_tables->addTable(qualified_dir, table_info.table_id, table_info.data_path_in_backup);
}

String BackupCoordinationOnCluster::getRocksDBDataPath(const String & rocksdb_dir) const
{
    std::lock_guard lock(rocksdb_tables_mutex);
    prepareRocksDBTables();
    return rocksdb_tables->getDataPath(fmt::format("{}\n{}", current_host, rocksdb_dir));
}

String BackupCoordinationOnCluster::getRocksDBDataOwnerElectionId(const String & rocksdb_dir) const
{
    std::lock_guard lock(rocksdb_tables_mutex);
    prepareRocksDBTables();
    return rocksdb_tables->getTableId(fmt::format("{}\n{}", current_host, rocksdb_dir));
}


void BackupCoordinationOnCluster::addFileInfos(BackupFileInfos && file_infos_)
{
    {
        std::lock_guard lock{file_infos_mutex};
        if (file_infos)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "addFileInfos() must not be called after preparing");
    }

    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::addFileInfos");
    /// Serialize `file_infos_` and write it to ZooKeeper's nodes.
    String file_infos_str = FileInfos::serialize(file_infos_);

    /// Release the infos as soon as they are serialized: for millions of files they are gigabytes, and the
    /// caller reads them back from the coordination. `swap`, not `clear`, which keeps the capacity.
    BackupFileInfos{}.swap(file_infos_);

    serializeToMultipleZooKeeperNodes(zookeeper_path + "/file_infos/" + current_host, file_infos_str, "addFileInfos");
}

const BackupFileInfos & BackupCoordinationOnCluster::getFileInfos() const
{
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::getFileInfos");
    std::lock_guard lock{file_infos_mutex};
    prepareFileInfos();
    return file_infos->getFileInfos(current_host);
}

void BackupCoordinationOnCluster::forEachFileInfoForAllHosts(const std::function<void(const BackupFileInfo &)> & callback) const
{
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::forEachFileInfoForAllHosts");
    std::lock_guard lock{file_infos_mutex};
    prepareFileInfos();
    file_infos->forEachFileInfoForAllHosts(callback);
}

size_t BackupCoordinationOnCluster::getNumEntries() const
{
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::getNumEntries");
    std::lock_guard lock{file_infos_mutex};
    prepareFileInfos();
    return file_infos->getNumEntries();
}

UInt64 BackupCoordinationOnCluster::getSizeOfEntries() const
{
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::getSizeOfEntries");
    std::lock_guard lock{file_infos_mutex};
    prepareFileInfos();
    return file_infos->getSizeOfEntries();
}

void BackupCoordinationOnCluster::prepareFileInfos() const
{
    if (file_infos)
        return;

    Strings hosts_with_file_infos;
    with_retries.retryLoop("prepareFileInfos::get_hosts",
        [&](const WithRetries::FaultyKeeper & zk)
    {
        hosts_with_file_infos = zk->getChildren(zookeeper_path + "/file_infos");
    });

    /// Only on the initiator, which reads the infos after the data files are written: a `ONCE` failpoint is consumed by the first host to reach it.
    if (current_host == kInitiator)
    {
        fiu_do_on(FailPoints::backup_coordination_fail_reading_file_infos,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED, "Failpoint backup_coordination_fail_reading_file_infos is triggered");
        });
    }

    /// The infos are kept only when all of them are read: after a failure the next call reads them again.
    /// The cleanup of the backup lists the files to remove through them (see `BackupImpl::tryRemoveAllFiles`).
    BackupCoordinationFileInfos new_file_infos{BackupCoordinationFileInfos::Config{plain_backup, data_file_name_gen, data_file_name_prefix_length}};
    for (const String & host : hosts_with_file_infos)
    {
        String file_infos_str = deserializeFromMultipleZooKeeperNodes(zookeeper_path + "/file_infos/" + host, "prepareFileInfos");
        auto deserialized_file_infos = FileInfos::deserialize(file_infos_str).file_infos;
        new_file_infos.addFileInfos(std::move(deserialized_file_infos), host);
    }
    file_infos.emplace(std::move(new_file_infos));
}

bool BackupCoordinationOnCluster::startWritingFile(size_t data_file_index)
{
    {
        /// Check if this host is already writing this file.
        std::lock_guard lock{writing_files_mutex};
        if (writing_files.contains(data_file_index))
            return false;
    }
    auto component_guard = Coordination::setCurrentComponent("BackupCoordinationOnCluster::startWritingFile");

    /// Store in Zookeeper that this host is the only host which is allowed to write this file.
    bool host_is_assigned = false;
    String full_path = zookeeper_path + "/writing_files/" + std::to_string(data_file_index);
    String host_index_str = std::to_string(current_host_index);

    with_retries.retryLoop("startWritingFile",
            [&](const WithRetries::FaultyKeeper & zk)
    {
        auto code = zk->tryCreate(full_path, host_index_str, zkutil::CreateMode::Persistent);

        if (code == Coordination::Error::ZOK)
            host_is_assigned = true; /// If we've just created this ZooKeeper's node, this host is assigned.
        else if (code == Coordination::Error::ZNODEEXISTS)
            host_is_assigned = (zk->get(full_path) == host_index_str); /// The previous retry could write this ZooKeeper's node and then fail.
        else
            throw zkutil::KeeperException::fromPath(code, full_path);
    });

    if (!host_is_assigned)
        return false; /// Other host is writing this file.

    {
        /// Check if this host is already writing this file,
        /// and if it's not, mark that this host is writing this file.
        /// We have to check that again because we were accessing ZooKeeper with the mutex unlocked.
        std::lock_guard lock{writing_files_mutex};
        return writing_files.emplace(data_file_index).second; /// Return false if this host is already writing this file.
    }
}

}
