#include <Access/AccessControl.h>
#include <Common/CurrentThread.h>
#include <Access/Common/AccessEntityType.h>
#include <Backups/BackupCoordinationStage.h>
#include <Backups/BackupPathUtils.h>
#include <Backups/BackupEntriesCollector.h>
#include <Backups/BackupEntryFromMemory.h>
#include <Backups/BackupUtils.h>
#include <Backups/DDLAdjustingForBackupVisitor.h>
#include <Backups/IBackupCoordination.h>
#include <Core/Settings.h>
#include <Databases/IDatabase.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/StorageID.h>
#include <Parsers/ASTCreateQuery.h>
#include <Storages/IStorage.h>
#include <Storages/MergeTree/extractZooKeeperPathFromReplicatedTableDef.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageTimeSeries.h>
#include <base/chrono_io.h>
#include <base/insertAtEnd.h>
#include <base/scope_guard.h>
#include <base/sleep.h>
#include <base/sort.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/escapeForFileName.h>
#include <Common/intExp2.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/typeid_cast.h>

#include <algorithm>

#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedDatabaseCatalog.h>
#endif

namespace ProfileEvents
{
    extern const Event BackupEntriesCollectorMicroseconds;
    extern const Event BackupEntriesCollectorForTablesDataMicroseconds;
    extern const Event BackupEntriesCollectorRunPostTasksMicroseconds;
}

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 backup_restore_keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 backup_restore_keeper_retry_max_backoff_ms;
    extern const SettingsUInt64 backup_restore_keeper_max_retries;
    extern const SettingsSeconds lock_acquire_timeout;

    /// Cloud only
    extern const SettingsBool cloud_mode;
}

namespace ErrorCodes
{
    extern const int INCONSISTENT_METADATA_FOR_BACKUP;
    extern const int CANNOT_BACKUP_TABLE;
    extern const int UNKNOWN_TABLE;
    extern const int LOGICAL_ERROR;
    extern const int BAD_ARGUMENTS;
}


namespace Stage = BackupCoordinationStage;

namespace
{
    /// Outputs "table <name>" or "temporary table <name>"
    String tableNameWithTypeToString(const String & database_name, const String & table_name, bool first_upper)
    {
        String str;
        if (database_name == DatabaseCatalog::TEMPORARY_DATABASE)
            str = fmt::format("temporary table {}", backQuoteIfNeed(table_name));
        else
            str = fmt::format("table {}.{}", backQuoteIfNeed(database_name), backQuoteIfNeed(table_name));
        if (first_upper)
            str[0] = static_cast<char>(std::toupper(str[0]));
        return str;
    }

    String tableNameWithTypeToString(const QualifiedTableName & table_name, bool first_upper)
    {
        return tableNameWithTypeToString(table_name.database, table_name.table, first_upper);
    }

    /// How long we should sleep after finding an inconsistency error.
    std::chrono::milliseconds getSleepTimeAfterInconsistencyError(int attempt_no, unsigned int attempts_before_sleep, std::chrono::milliseconds min_sleep, std::chrono::milliseconds max_sleep)
    {
        attempts_before_sleep = std::max(attempts_before_sleep, 1U);
        if (((attempt_no + 1) % attempts_before_sleep) != 0)
            return std::chrono::milliseconds::zero(); /// no sleep

        int sleep_counter = attempt_no / attempts_before_sleep;
        std::chrono::milliseconds sleep_time = intExp2(std::min(sleep_counter, 10)) * min_sleep;
        return std::min(sleep_time, max_sleep);
    }

    /// Checks that a table named by EXCEPT DATA FROM TABLE/TABLES is a table whose data can be excluded at all.
    void checkTableCanHaveDataExcluded(const String & database_name, const String & table_name)
    {
        /// Inner tables are never named by the BACKUP query: they are backed up through their outer table
        /// (a materialized view, a TimeSeries table), which is also where the exclusion has to be written.
        if (BackupUtils::isInnerTable(database_name, table_name))
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Inner table names cannot be specified directly in EXCEPT DATA FROM TABLE clause. "
                "Table: {}.{}. Use the outer table name instead.",
                backQuoteIfNeed(database_name),
                backQuoteIfNeed(table_name));
        }
    }
}


BackupEntriesCollector::BackupEntriesCollector(
    const ASTBackupQuery::Elements & backup_query_elements_,
    const BackupSettings & backup_settings_,
    const String & backup_id_,
    std::shared_ptr<IBackupCoordination> backup_coordination_,
    const ReadSettings & read_settings_,
    const ContextPtr & context_,
    ThreadPool & threadpool_)
    : backup_query_elements(backup_query_elements_)
    , backup_settings(backup_settings_)
    , backup_id(backup_id_)
    , backup_coordination(backup_coordination_)
    , read_settings(read_settings_)
    , context(context_)
    , process_list_element(context->getProcessListElement())
    , collect_metadata_timeout(context->getConfigRefSlow().getUInt64(
          "backups.collect_metadata_timeout", context->getConfigRefSlow().getUInt64("backups.consistent_metadata_snapshot_timeout", 600000)))
    , attempts_to_collect_metadata_before_sleep(context->getConfigRefSlow().getUInt("backups.attempts_to_collect_metadata_before_sleep", 2))
    , min_sleep_before_next_attempt_to_collect_metadata(
          context->getConfigRefSlow().getUInt64("backups.min_sleep_before_next_attempt_to_collect_metadata", 100))
    , max_sleep_before_next_attempt_to_collect_metadata(
          context->getConfigRefSlow().getUInt64("backups.max_sleep_before_next_attempt_to_collect_metadata", 5000))
    , compare_collected_metadata(context->getConfigRefSlow().getBool(
          "backups.compare_collected_metadata",
          !context->getSettingsRef()[Setting::cloud_mode])) /// Collected metadata shouldn't be compared by default in our Cloud
    /// (because in the Cloud only Replicated databases are used)
    , log(getLogger("BackupEntriesCollector"))
    , zookeeper_retries_info(
          context->getSettingsRef()[Setting::backup_restore_keeper_max_retries],
          context->getSettingsRef()[Setting::backup_restore_keeper_retry_initial_backoff_ms],
          context->getSettingsRef()[Setting::backup_restore_keeper_retry_max_backoff_ms],
          context->getProcessListElementSafe())
    , threadpool(threadpool_)
{
}

BackupEntriesCollector::~BackupEntriesCollector() = default;

BackupEntries BackupEntriesCollector::run()
{
    auto timer = DB::CurrentThread::getProfileEvents().timer(ProfileEvents::BackupEntriesCollectorMicroseconds);

    /// run() can be called onle once.
    if (!current_stage.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Already making backup entries");

    /// Find other hosts working along with us to execute this ON CLUSTER query.
    all_hosts
        = BackupSettings::Util::filterHostIDs(backup_settings.cluster_host_ids, backup_settings.shard_num, backup_settings.replica_num);

    /// Do renaming in the create queries according to the renaming config.
    renaming_map = BackupUtils::makeRenamingMap(backup_query_elements);

    /// Calculate the root path for collecting backup entries, it's either empty or has the format "shards/<shard_num>/replicas/<replica_num>/".
    calculateRootPathInBackup();

    /// Find databases and tables which we're going to put to the backup.
    gatherMetadataAndCheckConsistency();

    /// Make backup entries for the definitions of the found databases.
    makeBackupEntriesForDatabasesDefs();

    /// Make backup entries for the definitions of the found tables.
    makeBackupEntriesForTablesDefs();

    /// Make backup entries for the data of the found tables.
    setStage(Stage::EXTRACTING_DATA_FROM_TABLES);

    {
        auto timer2 = DB::CurrentThread::getProfileEvents().timer(ProfileEvents::BackupEntriesCollectorForTablesDataMicroseconds);
        makeBackupEntriesForTablesData();
    }

    /// Run all the tasks added with addPostCollectingTask().
    setStage(Stage::RUNNING_POST_TASKS);

    {
        auto timer2 = DB::CurrentThread::getProfileEvents().timer(ProfileEvents::BackupEntriesCollectorRunPostTasksMicroseconds);
        runPostTasks();
    }

    /// No more backup entries or tasks are allowed after this point.

    return std::move(backup_entries);
}

Strings BackupEntriesCollector::setStage(const String & new_stage, const String & message)
{
    LOG_TRACE(log, "Setting stage: {}", new_stage);
    checkIsQueryCancelled();

    current_stage = new_stage;
    return backup_coordination->setStage(new_stage, message, /* sync = */ true);
}

void BackupEntriesCollector::checkIsQueryCancelled() const
{
    if (process_list_element)
        process_list_element->checkTimeLimit();
}

/// Calculates the root path for collecting backup entries,
/// it's either empty or has the format "shards/<shard_num>/replicas/<replica_num>/".
void BackupEntriesCollector::calculateRootPathInBackup()
{
    root_path_in_backup = "/";
    if (!backup_settings.host_id.empty())
    {
        auto [shard_num, replica_num]
            = BackupSettings::Util::findShardNumAndReplicaNum(backup_settings.cluster_host_ids, backup_settings.host_id);
        root_path_in_backup = joinBackupPath(
            root_path_in_backup, "shards", std::to_string(shard_num), "replicas", std::to_string(replica_num));
    }
    LOG_TRACE(log, "Will use path in backup: {}", doubleQuoteString(root_path_in_backup));
}

/// Finds databases and tables which we will put to the backup.
void BackupEntriesCollector::gatherMetadataAndCheckConsistency()
{
    /// With the default values the metadata collecting works in the following way:
    /// 1) it tries to collect the metadata for the first time; then
    /// 2) it tries to collect it again, and compares the results from the first and the second collecting; if they match, it's done; otherwise
    /// 3) it sleeps 100 millisecond and tries to collect again, then compares the results from the second and the third collecting; if they match, it's done; otherwise
    /// 4) it tries to collect again, then compares the results from the third and the fourth collecting; if they match, it's done; otherwise
    /// 5) it sleeps 200 milliseconds and tries to collect again, then compares the results from the fourth and the fifth collecting; if they match, it's done;
    /// ...
    /// and so on, the sleep time is doubled each time until it reaches 5000 milliseconds.
    /// And such attempts will be continued until 600000 milliseconds pass.

    auto component_guard = Coordination::setCurrentComponent("BackupEntriesCollector::gatherMetadataAndCheckConsistency");

    setStage(Stage::formatGatheringMetadata(0));

    collect_metadata_end_time = std::chrono::steady_clock::now() + collect_metadata_timeout;

    for (int attempt_no = 0;; ++attempt_no)
    {
        std::optional<Exception> inconsistency_error;
        bool need_another_attempt = false;
        tryGatherMetadataAndCompareWithPrevious(attempt_no, inconsistency_error, need_another_attempt);
        syncMetadataGatheringWithOtherHosts(attempt_no, inconsistency_error, need_another_attempt);

        if (inconsistency_error && (std::chrono::steady_clock::now() > collect_metadata_end_time))
            inconsistency_error->rethrow();

        /// Rethrow or just log the inconsistency error.
        if (!need_another_attempt)
            break;

        /// It's going to be another attempt, we need to sleep a bit.
        if (inconsistency_error)
        {
            auto sleep_time = getSleepTimeAfterInconsistencyError(
                attempt_no,
                attempts_to_collect_metadata_before_sleep,
                min_sleep_before_next_attempt_to_collect_metadata,
                max_sleep_before_next_attempt_to_collect_metadata);
            if (sleep_time.count())
            {
                LOG_TRACE(log, "Sleeping {} before next attempt to collect metadata", to_string(sleep_time));
                sleepForMilliseconds(std::chrono::duration_cast<std::chrono::milliseconds>(sleep_time).count());
            }
        }
    }

    /// All hosts managed to gather metadata and everything is consistent, so we can go further to writing the backup.
    LOG_INFO(log, "Will backup {} databases and {} tables", database_infos.size(), table_infos.size());
}

void BackupEntriesCollector::tryGatherMetadataAndCompareWithPrevious(int attempt_no, std::optional<Exception> & inconsistency_error, bool & need_another_attempt)
{
    try
    {
        /// Collect information about databases and tables specified in the BACKUP query.
        data_owners.clear();
        database_infos.clear();
        table_infos.clear();
        gatherDatabasesMetadata();
        gatherTablesMetadata();
        lockTablesForReading();
    }
    catch (Exception & e)
    {
        if (e.code() != ErrorCodes::INCONSISTENT_METADATA_FOR_BACKUP)
            throw;

        /// If gatherDatabasesMetadata() or gatherTablesMetadata() threw a INCONSISTENT_METADATA_FOR_BACKUP error then the metadata is not consistent by itself,
        /// for example a CREATE QUERY could contain a wrong table name if the table has been just renamed. We need another attempt in that case.
        inconsistency_error = e;
        need_another_attempt = true;
        return;
    }

    if (!compare_collected_metadata)
        return;

    /// We have to check consistency of collected information to protect from the case when some table or database is
    /// renamed during this collecting making the collected information invalid.
    String mismatch_description;
    if (!compareWithPrevious(mismatch_description))
    {
        /// Usually two passes is minimum.
        /// (Because we need to compare with table names from the previous pass to be sure we are not going to miss anything).
        if (attempt_no >= 1)
            inconsistency_error = Exception{ErrorCodes::INCONSISTENT_METADATA_FOR_BACKUP, "{}", mismatch_description};
        need_another_attempt = true;
    }
}

void BackupEntriesCollector::syncMetadataGatheringWithOtherHosts(int attempt_no, std::optional<Exception> & inconsistency_error, bool & need_another_attempt)
{
    String next_stage = Stage::formatGatheringMetadata(attempt_no + 1);

    if (inconsistency_error)
    {
        /// Failed to gather metadata or something wasn't consistent. We'll let other hosts know that and try again.
        LOG_WARNING(log, "Found inconsistency: {}", inconsistency_error->displayText());
        setStage(next_stage, inconsistency_error->displayText());
        return;
    }

    /// We've gathered metadata, cool! But we have to check that other hosts coped with that too.
    auto all_hosts_results = setStage(next_stage, need_another_attempt ? "need_another_attempt" : "consistent");
    size_t count = std::min(all_hosts.size(), all_hosts_results.size());

    for (size_t i = 0; i != count; ++i)
    {
        const auto & other_host = all_hosts[i];
        const auto & other_host_result = all_hosts_results[i];
        if ((other_host_result != "consistent") && (other_host_result != "need_another_attempt"))
        {
            LOG_WARNING(log, "Found inconsistency on host {}: {}", other_host, other_host_result);
            inconsistency_error = Exception{ErrorCodes::INCONSISTENT_METADATA_FOR_BACKUP, "Found inconsistency on host {}: {}", other_host, other_host_result};
            need_another_attempt = true;
            return;
        }
    }

    if (need_another_attempt)
    {
        LOG_TRACE(log, "Needs another attempt of collecting metadata");
        return;
    }

    for (size_t i = 0; i != count; ++i)
    {
        const auto & other_host = all_hosts[i];
        const auto & other_host_result = all_hosts_results[i];
        if (other_host_result == "need_another_attempt")
        {
            LOG_TRACE(log, "Host {} needs another attempt of collecting metadata", other_host);
            need_another_attempt = true;
            return;
        }
    }
}

void BackupEntriesCollector::gatherDatabasesMetadata()
{
    /// Collect information about databases and tables specified in the BACKUP query.
    for (const auto & element : backup_query_elements)
    {
        switch (element.type)
        {
            case ASTBackupQuery::ElementType::TABLE:
            {
                gatherDatabaseMetadata(
                    element.database_name,
                    /* throw_if_database_not_found= */ true,
                    /* backup_create_database_query= */ backup_settings.backup_create_database_for_tables,
                    element.table_name,
                    /* throw_if_table_not_found= */ true,
                    element.partitions,
                    /* exclude_table_data= */ element.except_data,
                    /* all_tables= */ false,
                    /* except_table_names= */ {},
                    /* except_data_table_names= */ {});
                break;
            }

            case ASTBackupQuery::ElementType::TEMPORARY_TABLE:
            {
                gatherDatabaseMetadata(
                    DatabaseCatalog::TEMPORARY_DATABASE,
                    /* throw_if_database_not_found= */ true,
                    /* backup_create_database_query= */ false,
                    element.table_name,
                    /* throw_if_table_not_found= */ true,
                    element.partitions,
                    /* exclude_table_data= */ element.except_data,
                    /* all_tables= */ false,
                    /* except_table_names= */ {},
                    /* except_data_table_names= */ {});
                break;
            }

            case ASTBackupQuery::ElementType::DATABASE:
            {
                gatherDatabaseMetadata(
                    element.database_name,
                    /* throw_if_database_not_found= */ true,
                    /* backup_create_database_query= */ true,
                    /* table_name= */ {},
                    /* throw_if_table_not_found= */ false,
                    /* partitions= */ {},
                    /* exclude_table_data= */ false,
                    /* all_tables= */ true,
                    /* except_table_names= */ element.except_tables,
                    /* except_data_table_names= */ element.except_data_tables);
                break;
            }

            case ASTBackupQuery::ElementType::ALL:
            {
                for (const auto & [database_name, database] : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = true, .with_remote_databases = true}))
                {
                    if (!element.except_databases.contains(database_name))
                    {
                        gatherDatabaseMetadata(
                            database_name,
                            /* throw_if_database_not_found= */ false,
                            /* backup_create_database_query= */ true,
                            /* table_name= */ {},
                            /* throw_if_table_not_found= */ false,
                            /* partitions= */ {},
                            /* exclude_table_data= */ false,
                            /* all_tables= */ true,
                            /* except_table_names= */ element.except_tables,
                            /* except_data_table_names= */ element.except_data_tables);
                    }
                }
                break;
            }
        }
    }
}

void BackupEntriesCollector::gatherDatabaseMetadata(
    const String & database_name,
    bool throw_if_database_not_found,
    bool backup_create_database_query,
    const std::optional<String> & table_name,
    bool throw_if_table_not_found,
    const std::optional<ASTs> & partitions,
    bool exclude_table_data,
    bool all_tables,
    const SetWithMemoryTracking<DatabaseAndTableName> & except_table_names,
    const SetWithMemoryTracking<DatabaseAndTableName> & except_data_table_names)
{
    checkIsQueryCancelled();

#if CLICKHOUSE_CLOUD
    if (database_name == SharedDatabaseCatalog::INTERNAL_DATABASE_TO_DROP)
        return;
#endif

    auto it = database_infos.find(database_name);
    if (it == database_infos.end())
    {
        DatabasePtr database;
        if (throw_if_database_not_found)
        {
            database = DatabaseCatalog::instance().getDatabase(database_name);
        }
        else
        {
            database = DatabaseCatalog::instance().tryGetDatabase(database_name);
            if (!database)
                return;
        }

        DatabaseInfo new_database_info;
        new_database_info.database = database;
        it = database_infos.emplace(database_name, new_database_info).first;
    }

    DatabaseInfo & database_info = it->second;

    if (backup_create_database_query && !database_info.create_database_query && (database_name != DatabaseCatalog::TEMPORARY_DATABASE))
    {
        ASTPtr create_database_query;
        try
        {
            create_database_query = database_info.database->getCreateDatabaseQuery();
        }
        catch (...)
        {
            /// Probably the database has been just removed.
            if (throw_if_database_not_found)
                throw;
            LOG_WARNING(log, "Couldn't get a create query for database {}", backQuoteIfNeed(database_name));
            return;
        }

        auto * create = create_database_query->as<ASTCreateQuery>();
        if (create->getDatabase() != database_name)
        {
            /// Probably the database has been just renamed. Use the older name for backup to keep the backup consistent.
            LOG_WARNING(log, "Got a create query with unexpected name {} for database {}",
                        backQuoteIfNeed(create->getDatabase()), backQuoteIfNeed(database_name));
            create_database_query = create_database_query->clone();
            create = create_database_query->as<ASTCreateQuery>();
            create->setDatabase(database_name);
        }

        database_info.create_database_query = create_database_query;
        String new_database_name = renaming_map.getNewDatabaseName(database_name);
        database_info.metadata_path_in_backup
            = joinBackupPath(root_path_in_backup, "metadata", escapeForFileName(new_database_name) + ".sql");
    }

    if (table_name)
    {
        if (exclude_table_data)
            checkTableCanHaveDataExcluded(database_name, *table_name);

        auto & table_params = database_info.tables.try_emplace(*table_name).first->second;
        if (throw_if_table_not_found)
            table_params.throw_if_table_not_found = true;

        /// One call naming a table is one single-table element of the query, so this is where an element's
        /// own view of the table gets recorded. The partition scope and the exclusion are kept together and
        /// per element: they are one request, and merging them across elements is what let one element's
        /// request erase another's (see `DatabaseInfo::TableParams`).
        auto & element_info = table_params.elements.emplace_back();
        element_info.partitions = partitions;
        element_info.except_data = exclude_table_data;
    }

    if (all_tables)
    {
        /// One call with `all_tables` is one DATABASE or ALL element covering this database, so this is where an
        /// element's own view of the database gets recorded.
        auto & element_info = database_info.all_tables_elements.emplace_back();

        for (const auto & except_table_name : except_table_names)
        {
            if (except_table_name.first != database_name)
                continue;

            element_info.except_table_names.emplace(except_table_name.second);
        }

        /// Only a DATABASE or ALL element can name other tables in EXCEPT DATA FROM TABLE/TABLES, and it can
        /// only name tables it selects itself, i.e. tables of the databases it enumerates.
        for (const auto & except_data_table_name : except_data_table_names)
        {
            if (except_data_table_name.first != database_name)
                continue;

            checkTableCanHaveDataExcluded(except_data_table_name.first, except_data_table_name.second);
            element_info.except_data_table_names.emplace(except_data_table_name.second);
        }
    }
}

void BackupEntriesCollector::gatherTablesMetadata()
{
    checkIsQueryCancelled();

    table_infos.clear();

    /// Collect target tables of refreshable materialized views that use the REPLACE
    /// refresh strategy (APPEND is excluded) among the tables being backed up.
    /// We build this snapshot from the storages we've already found, so the decision
    /// in `shouldBackupTableData` doesn't need to query `DatabaseCatalog` again and
    /// is scoped to the tables within the backup.
    std::unordered_set<StorageID, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual> rmv_replace_target_ids;

    for (const auto & [database_name, database_info] : database_infos)
    {
        std::vector<std::pair<ASTPtr, StoragePtr>> db_tables = findTablesInDatabase(database_name);

        for (const auto & db_table : db_tables)
        {
            const auto & create_table_query = db_table.first;
            const auto & storage = db_table.second;
            const auto & create = create_table_query->as<const ASTCreateQuery &>();
            String table_name = create.getTable();

            String metadata_path_in_backup;
            String data_path_in_backup;
            auto table_name_in_backup = renaming_map.getNewTableName({database_name, table_name});
            if (table_name_in_backup.database == DatabaseCatalog::TEMPORARY_DATABASE)
            {
                metadata_path_in_backup = joinBackupPath(
                    root_path_in_backup, "temporary_tables", "metadata", escapeForFileName(table_name_in_backup.table) + ".sql");
                data_path_in_backup = joinBackupPath(
                    root_path_in_backup, "temporary_tables", "data", escapeForFileName(table_name_in_backup.table));
            }
            else
            {
                metadata_path_in_backup = joinBackupPath(
                    root_path_in_backup,
                    "metadata",
                    escapeForFileName(table_name_in_backup.database),
                    escapeForFileName(table_name_in_backup.table) + ".sql");
                data_path_in_backup = joinBackupPath(
                    root_path_in_backup,
                    "data",
                    escapeForFileName(table_name_in_backup.database),
                    escapeForFileName(table_name_in_backup.table));
            }

            const auto qualified_name = QualifiedTableName{database_name, table_name};
            auto & res_table_info = table_infos[qualified_name];
            res_table_info.database = database_info.database;
            res_table_info.storage = storage;
            res_table_info.create_table_query = create_table_query;
            res_table_info.metadata_path_in_backup = metadata_path_in_backup;
            res_table_info.data_path_in_backup = data_path_in_backup;

            /// Record REPLACE targets of refreshable materialized views from the create query, not
            /// the storage object: for Replicated/Shared databases `getTablesForBackup` resolves it
            /// from a ZooKeeper snapshot and may return null if not yet created on this replica.
            if (create.is_materialized_view && create.refresh_strategy && !create.refresh_strategy->isAppend()
                && create.hasTargetTableID(ViewTarget::To))
            {
                StorageID target_id = create.getTargetTableID(ViewTarget::To);
                if (!target_id.hasDatabase())
                    target_id.database_name = database_name;
                rmv_replace_target_ids.insert(target_id);
            }
        }
    }

    /// Second pass: now that we have the full snapshot of tables and RMV targets,
    /// decide whether the data of each table should be backed up and validate
    /// partition-related constraints.
    for (auto & [qualified_name, res_table_info] : table_infos)
    {
        res_table_info.should_backup_data = shouldBackupTableData(qualified_name, res_table_info.storage, res_table_info.create_table_query, rmv_replace_target_ids);

        const auto & database_info = database_infos.at(qualified_name.database);

        /// Only a single-table element can name partitions, so the engines that cannot back them up are
        /// validated against those elements alone.
        ///
        /// Validated before `should_backup_data` is acted on, so it holds however the data came to be left
        /// out - `EXCEPT DATA FROM TABLE`, `structure_only`, or a refreshable materialized view target.
        /// Naming a partition of an engine that has none is a user error in each of those cases, and
        /// answering it by silently ignoring the clause is worse than refusing the query.
        auto it = database_info.tables.find(qualified_name.table);
        const bool partitions_named = it != database_info.tables.end() && it->second.anyElementNamedPartitions();
        if (partitions_named && res_table_info.storage && !res_table_info.storage->supportsBackupPartition())
        {
            throw Exception(
                ErrorCodes::CANNOT_BACKUP_TABLE,
                "Table engine {} doesn't support partitions, cannot backup {}",
                res_table_info.storage->getName(),
                tableNameWithTypeToString(qualified_name.database, qualified_name.table, false));
        }

        /// The data of a table on a storage policy marked `backup_metadata_only` is never backed up, the storage provides
        /// it. A backup of some of its partitions would be restored as the whole table, so refuse it.
        if (partitions_named
            && BackupUtils::isDataOnBackupMetadataOnlyStoragePolicy(res_table_info.storage, res_table_info.create_table_query, context))
        {
            throw Exception(
                ErrorCodes::CANNOT_BACKUP_TABLE,
                "Cannot backup specific partitions of {}: it is on a storage policy marked backup_metadata_only, so only its "
                "definition is backed up, and it is restored with all the data of its storage",
                tableNameWithTypeToString(qualified_name.database, qualified_name.table, false));
        }

        /// An excluded table contributes no partitions, so the scope below is left unset for it.
        if (!res_table_info.should_backup_data)
            continue;

        res_table_info.partitions = database_info.partitionsWithData(qualified_name.table);
    }
}

std::vector<std::pair<ASTPtr, StoragePtr>> BackupEntriesCollector::findTablesInDatabase(const String & database_name) const
{
    const auto & database_info = database_infos.at(database_name);
    const auto & database = database_info.database;

    checkIsQueryCancelled();

    auto filter_by_table_name = [&](const String & table_name)
    {
        /// Only the reserved `.inner*` families can be told from the name. This filter is all a database
        /// engine gets, and it is called with a name and nothing else - for a `Replicated` database while
        /// walking the Keeper metadata listing, before any table definition has been read - so the inner
        /// tables which take a definition to recognise are dropped from the result below instead.
        if (BackupUtils::isInnerTable(database_name, table_name))
            return false;

        return database_info.isTableSelectedByAnyElement(table_name);
    };

    std::vector<std::pair<ASTPtr, StoragePtr>> db_tables;

    try
    {
        /// Database or table could be replicated - so may use ZooKeeper. We need to retry.
        ZooKeeperRetriesControl retries_ctl("getTablesForBackup", log, zookeeper_retries_info);
        retries_ctl.retryLoop([&](){ db_tables = database->getTablesForBackup(filter_by_table_name, context); });
    }
    catch (Exception & e)
    {
        e.addMessage("While collecting tables for backup in database {}", backQuoteIfNeed(database_name));
        throw;
    }

    std::unordered_set<String> found_table_names;
    for (auto & db_table : db_tables)
    {
        auto create_table_query = db_table.first;
        auto * create = create_table_query->as<ASTCreateQuery>();
        found_table_names.emplace(create->getTable());

        if (database_name == DatabaseCatalog::TEMPORARY_DATABASE)
        {
            if (!create->isTemporary())
            {
                throw Exception(ErrorCodes::LOGICAL_ERROR,
                                "Got a non-temporary create query for {}",
                                tableNameWithTypeToString(database_name, create->getTable(), false));
            }
        }
        else
        {
            if (create->getDatabase() != database_name)
            {
                /// Probably the table has been just renamed. Use the older name for backup to keep the backup consistent.
                LOG_WARNING(log, "Got a create query with unexpected database name {} for {}",
                            backQuoteIfNeed(create->getDatabase()),
                            tableNameWithTypeToString(database_name, create->getTable(), false));
                create_table_query = create_table_query->clone();
                create = create_table_query->as<ASTCreateQuery>();
                create->setDatabase(database_name);
                db_table.first = create_table_query;
            }
        }
    }

    /// Check that all tables were found.
    for (const auto & [table_name, table_info] : database_info.tables)
    {
        if (table_info.throw_if_table_not_found && !found_table_names.contains(table_name))
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "{} was not found", tableNameWithTypeToString(database_name, table_name, true));
    }

    return db_tables;
}

namespace
{
    /// Resolve only targets whose data is backed up through their owner. A TO table and a
    /// replaceable refresh target have independent lifetimes.
    StoragePtr getInnerTableForBackup(const IStorage & owner, ViewTarget::Kind kind, const ContextPtr & context)
    {
        if (kind == ViewTarget::To)
        {
            const auto * view = typeid_cast<const StorageMaterializedView *>(&owner);
            if (view && view->hasInnerTable() && (!view->isRefreshable() || view->isAppendRefreshStrategy()))
                return view->tryGetTargetTable();
        }
        else if (const auto * series = typeid_cast<const StorageTimeSeries *>(&owner); series && series->hasTarget(kind) && series->isInnerTable(kind))
            return series->tryGetTargetTable(kind, context);
        return {};
    }
}

void BackupEntriesCollector::lockTablesForReading()
{
    for (auto & [table_name, table_info] : table_infos)
    {
        auto storage = table_info.storage;
        if (!storage)
            continue;

        checkIsQueryCancelled();

        table_info.table_lock = storage->tryLockForShare(context->getInitialQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout]);

        if (!table_info.table_lock || !table_info.should_backup_data)
            continue;

        /// DatabaseMemory collects temporary tables by their session names, but their
        /// storage IDs contain internal names. Never infer the session name from the ID.
        if (table_name.database == DatabaseCatalog::TEMPORARY_DATABASE)
            data_owners.emplace(storage, DataOwner{table_name, std::nullopt});

        /// Inner tables have no independent archive definition. Remember the actual storage
        /// selected by the owner, irrespective of renames or a target-specific subdirectory.
        auto remember_inner = [&](ViewTarget::Kind kind)
        {
            auto inner = getInnerTableForBackup(*storage, kind, context);
            if (inner && inner->isMergeTree())
                data_owners.emplace(std::move(inner), DataOwner{table_name, kind});
        };
        const auto & create = table_info.create_table_query->as<const ASTCreateQuery &>();
        if (create.is_materialized_view_with_inner_table())
            remember_inner(ViewTarget::To);
        else if (create.is_time_series_table)
        {
            for (auto kind : StorageTimeSeries::getTargetKinds())
                remember_inner(kind);
        }
    }

    std::erase_if(
        table_infos,
        [](const std::pair<QualifiedTableName, TableInfo> & key_value)
        {
            const auto & table_info = key_value.second;
            return table_info.storage && !table_info.table_lock; /// Table was dropped while acquiring the lock.
        });
}

/// Check consistency of collected information about databases and tables.
bool BackupEntriesCollector::compareWithPrevious(String & mismatch_description)
{
    /// We need to scan tables at least twice to be sure that we haven't missed any table which could be renamed
    /// while we were scanning.
    std::vector<std::pair<String, String>> databases_metadata;
    std::vector<std::pair<QualifiedTableName, String>> tables_metadata;

    databases_metadata.reserve(database_infos.size());
    tables_metadata.reserve(table_infos.size());

    for (const auto & [database_name, database_info] : database_infos)
        databases_metadata.emplace_back(database_name, database_info.create_database_query ? database_info.create_database_query->formatWithSecretsOneLine() : "");
    for (const auto & [table_name, table_info] : table_infos)
        tables_metadata.emplace_back(table_name, table_info.create_table_query->formatWithSecretsOneLine());

    /// We need to sort the lists to make the comparison below correct.
    ::sort(databases_metadata.begin(), databases_metadata.end());
    ::sort(tables_metadata.begin(), tables_metadata.end());

    SCOPE_EXIT({
        previous_databases_metadata = std::move(databases_metadata);
        previous_tables_metadata = std::move(tables_metadata);
    });

    enum class MismatchType : uint8_t
    {
        ADDED,
        REMOVED,
        CHANGED,
        NONE
    };

    /// Helper function - used to compare the metadata of databases and tables.
    auto find_mismatch = [](const auto & metadata, const auto & previous_metadata)
        -> std::pair<MismatchType, typename std::remove_cvref_t<decltype(metadata)>::value_type::first_type>
    {
        auto [mismatch, p_mismatch] = std::mismatch(metadata.begin(), metadata.end(), previous_metadata.begin(), previous_metadata.end());

        if ((mismatch != metadata.end()) && (p_mismatch != previous_metadata.end()))
        {
            if (mismatch->first == p_mismatch->first)
                return {MismatchType::CHANGED, mismatch->first};
            if (mismatch->first < p_mismatch->first)
                return {MismatchType::ADDED, mismatch->first};
            return {MismatchType::REMOVED, mismatch->first};
        }
        if (mismatch != metadata.end())
        {
            return {MismatchType::ADDED, mismatch->first};
        }
        if (p_mismatch != previous_metadata.end())
        {
            return {MismatchType::REMOVED, p_mismatch->first};
        }

        return {MismatchType::NONE, {}};
    };

    /// Databases must be the same as during the previous scan.
    if (auto mismatch = find_mismatch(databases_metadata, previous_databases_metadata); mismatch.first != MismatchType::NONE)
    {
        if (mismatch.first == MismatchType::ADDED)
            mismatch_description = fmt::format("Database {} was added during scanning", backQuoteIfNeed(mismatch.second));
        else if (mismatch.first == MismatchType::REMOVED)
            mismatch_description = fmt::format("Database {} was removed during scanning", backQuoteIfNeed(mismatch.second));
        else
            mismatch_description = fmt::format("Database {} changed its definition during scanning", backQuoteIfNeed(mismatch.second));
        return false;
    }

    /// Tables must be the same as during the previous scan.
    if (auto mismatch = find_mismatch(tables_metadata, previous_tables_metadata); mismatch.first != MismatchType::NONE)
    {
        if (mismatch.first == MismatchType::ADDED)
            mismatch_description = fmt::format("{} was added during scanning", tableNameWithTypeToString(mismatch.second, true));
        else if (mismatch.first == MismatchType::REMOVED)
            mismatch_description = fmt::format("{} was removed during scanning", tableNameWithTypeToString(mismatch.second, true));
        else
            mismatch_description = fmt::format("{} changed its definition during scanning", tableNameWithTypeToString(mismatch.second, true));
        return false;
    }

    return true;
}

/// Make backup entries for all the definitions of all the databases found.
void BackupEntriesCollector::makeBackupEntriesForDatabasesDefs()
{
    for (const auto & [database_name, database_info] : database_infos)
    {
        if (!database_info.create_database_query)
            continue; /// We store CREATE DATABASE queries only if there was BACKUP DATABASE specified.

        LOG_TRACE(log, "Adding the definition of database {} to backup", backQuoteIfNeed(database_name));
        checkIsQueryCancelled();

        ASTPtr new_create_query = database_info.create_database_query;
        adjustCreateQueryForBackup(new_create_query, context->getGlobalContext());
        renameDatabaseAndTableNameInCreateQuery(new_create_query, renaming_map, context->getGlobalContext());

        const String & metadata_path_in_backup = database_info.metadata_path_in_backup;
        backup_entries.emplace_back(metadata_path_in_backup, std::make_shared<BackupEntryFromMemory>(new_create_query->formatWithSecretsOneLine()));
    }
}

/// Calls IDatabase::backupTable() for all the tables found to make backup entries for tables.
void BackupEntriesCollector::makeBackupEntriesForTablesDefs()
{
    for (auto & [table_name, table_info] : table_infos)
    {
        LOG_TRACE(log, "Adding the definition of {} to backup", tableNameWithTypeToString(table_name.database, table_name.table, false));
        checkIsQueryCancelled();

        /// Adjustments and renames mutate the AST. Keep the collected definition for
        /// the data phase even when the optional second metadata pass is disabled.
        ASTPtr new_create_query = table_info.should_backup_data ? table_info.create_table_query->clone() : table_info.create_table_query;
        table_info.replicated_table_zk_path = extractZooKeeperPathFromReplicatedTableDef(new_create_query->as<const ASTCreateQuery &>(), context);
        adjustCreateQueryForBackup(new_create_query, context->getGlobalContext());
        renameDatabaseAndTableNameInCreateQuery(new_create_query, renaming_map, context->getGlobalContext());

        const String & metadata_path_in_backup = table_info.metadata_path_in_backup;
        backup_entries.emplace_back(metadata_path_in_backup, std::make_shared<BackupEntryFromMemory>(new_create_query->formatWithSecretsOneLine()));
    }
}

void BackupEntriesCollector::makeBackupEntriesForTablesData()
{
    /// No early return for `structure_only` here: the export of the named collections through the
    /// data of `system.named_collections` is kept even then (see `shouldBackupTableData`), so with
    /// `structure_only` everything except that table has `should_backup_data = false`.
    ThreadPoolCallbackRunnerLocal<void> runner(threadpool, ThreadName::BACKUP_COLLECTOR);
    /// Using a lambda with references is fine, since it only uses `this` and `it.first` which is part of table_infos (`this`)
    /// So they will outlive runner even if an exception is thrown
    for (const auto & it : table_infos)
    {
        if (!it.second.should_backup_data)
            continue;
        runner.enqueueAndKeepTrack([&]()
        {
            makeBackupEntriesForTableData(it.first);
        });
    }
    runner.waitForAllToFinishAndRethrowFirstError();
}

void BackupEntriesCollector::makeBackupEntriesForTableData(const QualifiedTableName & table_name)
{
    const auto & table_info = table_infos.at(table_name);
    if (!table_info.should_backup_data)
        return;

    const auto & storage = table_info.storage;
    const auto & data_path_in_backup = table_info.data_path_in_backup;

    if (!storage)
    {
        /// If storage == null that means this storage exists on other replicas but it has not been created on this replica yet.
        /// If this table is replicated in this case we call IBackupCoordination::addReplicatedDataPath() which will cause
        /// other replicas to fill the storage's data in the backup.
        /// If this table is not replicated we'll do nothing leaving the storage's data empty in the backup.
        if (table_info.replicated_table_zk_path)
            backup_coordination->addReplicatedDataPath(*table_info.replicated_table_zk_path, data_path_in_backup);
        return;
    }

    LOG_TRACE(log, "Collecting data of {} for backup", tableNameWithTypeToString(table_name.database, table_name.table, false));
    checkIsQueryCancelled();

    try
    {
        storage->backupData(*this, data_path_in_backup, table_info.partitions);
    }
    catch (Exception & e)
    {
        e.addMessage("While collecting data of {} for backup", tableNameWithTypeToString(table_name.database, table_name.table, false));
        throw;
    }
}

bool BackupEntriesCollector::shouldBackupTableData(
    const QualifiedTableName & table_name,
    const StoragePtr & storage,
    const ASTPtr & create_table_query,
    const std::unordered_set<StorageID, StorageID::DatabaseAndTableNameHash, StorageID::DatabaseAndTableNameEqual> & rmv_replace_target_ids) const
{
    /// The "data" of `system.named_collections` is the collections' definitions, which objects
    /// restored from a schema-only backup may resolve inside their CREATE, so `structure_only`
    /// keeps it. The other export controls - `backup_named_collections` (see
    /// `backupNamedCollections`) and `EXCEPT DATA FROM TABLE` below - still apply.
    if (backup_settings.structure_only && !BackupUtils::isSystemNamedCollectionsTable(table_name))
        return false;

    if (!backup_settings.backup_data_from_refreshable_materialized_view_targets
        && rmv_replace_target_ids.contains(StorageID{table_name.database, table_name.table}))
    {
        LOG_TRACE(log, "Skipping table data for {} (a target of a refreshable materialized view)", table_name.getFullName());
        return false;
    }

    if (isTableDataExcluded(table_name))
    {
        LOG_TRACE(log, "Skipping table data for {} (excluded via EXCEPT DATA FROM TABLE)", table_name.getFullName());
        return false;
    }

    if (BackupUtils::isDataOnBackupMetadataOnlyStoragePolicy(storage, create_table_query, context))
    {
        LOG_INFO(log, "Skipping table data for {} (on a storage policy marked backup_metadata_only)", table_name.getFullName());
        return false;
    }

    return true;
}

bool BackupEntriesCollector::DatabaseInfo::TableParams::anyElementNamedPartitions() const
{
    return std::ranges::any_of(elements, [](const auto & element) { return element.partitions.has_value(); });
}

std::optional<ASTs> BackupEntriesCollector::DatabaseInfo::TableParams::partitionsWithData() const
{
    std::optional<ASTs> res;

    for (const auto & element : elements)
    {
        /// The element asks for none of the table's data, so it contributes no partitions.
        if (element.except_data)
            continue;

        /// The element asks for the whole table, which subsumes any partition another element named.
        if (!element.partitions)
            return {};

        if (!res)
            res.emplace();
        insertAtEnd(*res, *element.partitions);
    }

    return res;
}

bool BackupEntriesCollector::DatabaseInfo::TableParams::isDataExcluded() const
{
    return std::ranges::all_of(elements, [](const auto & element) { return element.except_data; });
}

std::optional<ASTs> BackupEntriesCollector::DatabaseInfo::partitionsWithData(const String & table_name) const
{
    /// A DATABASE or ALL element cannot name partitions - only a single-table element can - so such an
    /// element selecting the table without excluding its data is asking for the table's data in full, and
    /// that subsumes any partition a single-table element named. Least exclusion wins here as everywhere
    /// else: naming a partition asks for more data, it never licenses dropping the rest.
    for (const auto & element : all_tables_elements)
    {
        /// The element does not select the table at all, so it expresses no wish about its data.
        if (element.except_table_names.contains(table_name))
            continue;

        if (!element.except_data_table_names.contains(table_name))
            return {};
    }

    auto it = tables.find(table_name);
    if (it == tables.end())
        return {};

    return it->second.partitionsWithData();
}

bool BackupEntriesCollector::DatabaseInfo::isTableSelectedByAnyElement(const String & table_name) const
{
    /// A table named by an element of its own is selected even when a wider element excludes it: the element
    /// naming it asks for it, and that request wins.
    if (tables.contains(table_name))
        return true;

    /// A DATABASE or ALL element selects every table of the database except the ones its own EXCEPT TABLES
    /// names. The elements are asked one by one rather than through a merged set of names, because a name
    /// excluded by one element says nothing about the others - one element selecting the table is enough.
    for (const auto & element : all_tables_elements)
    {
        if (!element.except_table_names.contains(table_name))
            return true;
    }

    return false;
}

TableLockHolder BackupEntriesCollector::getLockForUnchangedTable(IStorage & storage) const
{
    const auto name = storage.getStorageID().getQualifiedName();
    auto owner = data_owners.find(storage.shared_from_this());
    const bool is_inner = owner != data_owners.end() && owner->second.inner_kind.has_value();
    auto table = table_infos.find(owner == data_owners.end() ? name : owner->second.name);
    if (table == table_infos.end() || !table->second.storage || (!is_inner && table->second.storage.get() != &storage))
        throw Exception(ErrorCodes::INCONSISTENT_METADATA_FOR_BACKUP, "Cannot verify the original definition of {} for backup", name.getFullName());

    const auto & [owner_name, info] = *table;
    auto lock = is_inner ? storage.lockForShare(context->getInitialQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout])
                         : info.table_lock;

    /// Do not wait for ALTER under a share lock or hold an ALTER lock during the merge.
    auto owner_alter_lock = info.storage->tryLockForAlter(Poco::Timespan(0));
    const bool is_temporary = owner_name.database == DatabaseCatalog::TEMPORARY_DATABASE;
    if (!owner_alter_lock || (!is_temporary && info.storage->getStorageID().getQualifiedName() != owner_name))
        throw Exception(ErrorCodes::INCONSISTENT_METADATA_FOR_BACKUP, "Concurrent DDL on {} during backup", owner_name.getFullName());

    ASTPtr current;
    if (is_temporary)
    {
        /// Use the same session lookup and name adjustment as the metadata pass. A
        /// dropped and recreated table with an identical definition must not match.
        auto matches = info.database->getTablesForBackup([&](const String & session_name) { return session_name == owner_name.table; }, context);
        if (matches.size() != 1 || matches.front().second != info.storage)
            throw Exception(ErrorCodes::INCONSISTENT_METADATA_FOR_BACKUP, "Temporary table {} changed during backup", owner_name.table);
        current = matches.front().first;
    }
    else
    {
        current = info.database->getCreateTableQuery(owner_name.table, context);
        info.storage->applyMetadataChangesToCreateQueryForBackup(current);
    }

    if (current->formatWithSecretsOneLine() != info.create_table_query->formatWithSecretsOneLine())
        throw Exception(ErrorCodes::INCONSISTENT_METADATA_FOR_BACKUP, "Definition of {} changed during backup", owner_name.getFullName());

    if (is_inner)
    {
        const auto kind = *owner->second.inner_kind;
        auto inner_alter_lock = storage.tryLockForAlter(Poco::Timespan(0));
        if (!inner_alter_lock || owner_name.database != name.database || storage.getStorageID().getQualifiedName() != name
            || getInnerTableForBackup(*info.storage, kind, context).get() != &storage)
            throw Exception(ErrorCodes::INCONSISTENT_METADATA_FOR_BACKUP, "Cannot verify the inner table of {} for backup", owner_name.getFullName());

        /// RESTORE recreates the inner table from the owner. A direct ALTER of the inner table
        /// can change its definition without changing the owner's CREATE query.
        const auto & create = info.create_table_query->as<const ASTCreateQuery &>();
        const auto * engine = create.getTargetInnerEngine(kind);
        const auto * columns = kind == ViewTarget::To ? create.columns_list : create.getTargetInnerColumns(kind);
        auto inner_query = info.database->getCreateTableQuery(name.table, context);
        const auto & inner = inner_query->as<const ASTCreateQuery &>();
        if (!engine || !inner.storage || !columns || !columns->columns || !inner.columns_list
            || engine->formatWithSecretsOneLine() != inner.storage->formatWithSecretsOneLine())
            throw Exception(ErrorCodes::INCONSISTENT_METADATA_FOR_BACKUP, "Cannot verify the inner definition of {} for backup", owner_name.getFullName());

        /// TimeSeries stores generated codecs before type-dependent defaults are expanded,
        /// e.g. Delta becomes Delta(8) for DateTime64. Compare the resolved columns in that case.
        if (columns->formatWithSecretsOneLine() != inner.columns_list->formatWithSecretsOneLine())
        {
            auto has_other_clauses = [](const ASTColumns & list)
            {
                return list.indices || list.constraints || list.projections || list.primary_key || list.primary_key_from_columns;
            };
            const auto metadata = storage.getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/true);
            if (kind == ViewTarget::To || has_other_clauses(*columns) || has_other_clauses(*inner.columns_list)
                || InterpreterCreateQuery::getColumnsDescription(*columns, Context::createCopy(context), LoadingStrictnessLevel::ATTACH)
                    != metadata->getColumns())
                throw Exception(
                    ErrorCodes::INCONSISTENT_METADATA_FOR_BACKUP,
                    "Columns of {} differ from the definition of {}", name.getFullName(), owner_name.getFullName());
        }
    }
    return lock;
}

bool BackupEntriesCollector::isTableDataExplicitlySelectedForBackup(const QualifiedTableName & table_name) const
{
    auto it = database_infos.find(table_name.database);
    if (it == database_infos.end())
        return false;

    /// `DatabaseInfo::tables` holds only the tables named by TABLE elements; a DATABASE or ALL
    /// element selecting the table records itself in `all_tables_elements` instead. An explicit
    /// element excluding the table's data (`EXCEPT DATA FROM TABLE`) asks only for the table's
    /// definition, so it does not make the data selection explicit; the data of such a table is
    /// being backed up because a wildcard element asked for it.
    auto table_it = it->second.tables.find(table_name.table);
    return (table_it != it->second.tables.end()) && !table_it->second.isDataExcluded();
}

bool BackupEntriesCollector::isTableDataExcluded(const QualifiedTableName & table_name) const
{
    auto it = database_infos.find(table_name.database);
    if (it == database_infos.end())
        return false;

    const auto & database_info = it->second;

    /// The data is dropped only when every element selecting this table also excludes its data. An element
    /// asking for the table without the clause is asking for its data, and that request wins: backing up data
    /// the user meant to exclude is a far smaller harm than silently dropping data they asked for.
    ///
    /// Whether the table is selected at all is the same question `findTablesInDatabase` asks, so it is asked
    /// through the same predicate: the two must not be able to drift apart.
    if (!database_info.isTableSelectedByAnyElement(table_name.table))
        return false;

    bool wanted_by_any_element = false;

    /// `TableParams::isDataExcluded` asks every single-table element naming this table, so it is false as
    /// soon as one of them asked for the data.
    if (auto table_it = database_info.tables.find(table_name.table); table_it != database_info.tables.end())
        wanted_by_any_element = !table_it->second.isDataExcluded();

    for (const auto & element : database_info.all_tables_elements)
    {
        /// The element does not select the table at all, so it expresses no wish about its data.
        if (element.except_table_names.contains(table_name.table))
            continue;

        if (!element.except_data_table_names.contains(table_name.table))
            wanted_by_any_element = true;
    }

    return !wanted_by_any_element;
}

void BackupEntriesCollector::addBackupEntryUnlocked(const String & file_name, BackupEntryPtr backup_entry)
{
    if (current_stage == Stage::WRITING_BACKUP)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Adding backup entries is not allowed");
    backup_entries.emplace_back(file_name, backup_entry);
    BackupUtils::checkMemoryLimitPeriodically(backup_entries.size());
}

void BackupEntriesCollector::addBackupEntry(const String & file_name, BackupEntryPtr backup_entry)
{
    std::lock_guard lock(mutex);
    addBackupEntryUnlocked(file_name, backup_entry);
}

void BackupEntriesCollector::addBackupEntry(const std::pair<String, BackupEntryPtr> & backup_entry)
{
    std::lock_guard lock(mutex);
    addBackupEntryUnlocked(backup_entry.first, backup_entry.second);
}

/// `addBackupEntries` is called per part of a table, so the entries are appended with `insert`, which grows the vector
/// geometrically. `insertAtEnd` reserves the exact size, which reallocates the whole vector on every call.
void BackupEntriesCollector::addBackupEntries(const BackupEntries & backup_entries_)
{
    std::lock_guard lock(mutex);
    if (current_stage == Stage::WRITING_BACKUP)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Adding of backup entries is not allowed");
    size_t num_entries_before = backup_entries.size();
    backup_entries.insert(backup_entries.end(), backup_entries_.begin(), backup_entries_.end());
    BackupUtils::checkMemoryLimitPeriodically(num_entries_before, backup_entries.size());
}

void BackupEntriesCollector::addBackupEntries(BackupEntries && backup_entries_)
{
    std::lock_guard lock(mutex);
    if (current_stage == Stage::WRITING_BACKUP)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Adding of backup entries is not allowed");
    size_t num_entries_before = backup_entries.size();
    backup_entries.insert(
        backup_entries.end(), std::make_move_iterator(backup_entries_.begin()), std::make_move_iterator(backup_entries_.end()));
    BackupUtils::checkMemoryLimitPeriodically(num_entries_before, backup_entries.size());
}

void BackupEntriesCollector::addPostTask(std::function<void()> task)
{
    std::lock_guard lock(mutex);
    if (current_stage == Stage::WRITING_BACKUP)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Adding of post tasks is not allowed");
    post_tasks.push(std::move(task));
}

void BackupEntriesCollector::countBackupEntriesHeldByPostTask(size_t num_entries)
{
    std::lock_guard lock(mutex);
    size_t num_entries_before = num_backup_entries_held_by_post_tasks;
    num_backup_entries_held_by_post_tasks += num_entries;
    BackupUtils::checkMemoryLimitPeriodically(num_entries_before, num_backup_entries_held_by_post_tasks);
}

/// Runs all the tasks added with addPostCollectingTask().
void BackupEntriesCollector::runPostTasks()
{
    LOG_TRACE(log, "Will run {} post tasks", post_tasks.size());

    /// Post collecting tasks can add other post collecting tasks, our code is fine with that.
    while (!post_tasks.empty())
    {
        checkIsQueryCancelled();

        auto task = std::move(post_tasks.front());
        post_tasks.pop();
        std::move(task)();
    }

    LOG_TRACE(log, "All post tasks successfully executed");
}

std::unordered_map<UUID, AccessEntityPtr> BackupEntriesCollector::getAllAccessEntities()
{
    std::lock_guard lock(mutex);
    if (!all_access_entities)
    {
        all_access_entities.emplace();
        auto entities_with_ids = context->getAccessControl().readAllWithIDs();
        for (const auto & [id, entity] : entities_with_ids)
        {
            if (entity->isBackupAllowed())
                all_access_entities->emplace(id, entity);
        }
    }
    return *all_access_entities;
}

}
