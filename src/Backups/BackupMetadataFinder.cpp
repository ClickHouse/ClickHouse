#include <Backups/BackupMetadataFinder.h>

#include <Backups/BackupPathUtils.h>
#include <Backups/BackupSettings.h>
#include <Backups/BackupUtils.h>
#include <Backups/IBackup.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <base/insertAtEnd.h>
#include <Common/escapeForFileName.h>
#include <Common/FailPoint.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>
#include <Common/threadPoolCallbackRunner.h>

#include <fmt/ranges.h>
#include <ranges>

#include <IO/ReadHelpers.h>


namespace DB
{

namespace ErrorCodes
{
extern const int BACKUP_ENTRY_NOT_FOUND;
extern const int CANNOT_RESTORE_TABLE;
extern const int CANNOT_RESTORE_DATABASE;
extern const int FAULT_INJECTED;
}

namespace FailPoints
{
extern const char backup_metadata_finder_fail_to_track_task[];
}

BackupMetadataFinder::BackupMetadataFinder(
    const RestoreSettings & restore_settings_,
    const BackupPtr & backup_,
    const ContextMutablePtr & context_,
    ThreadPool & thread_pool_)
    : restore_settings(restore_settings_)
    , backup(backup_)
    , context(context_)
    , process_list_element(context->getProcessListElement())
    , log(getLogger("BackupMetadataFinder"))
    , tables_dependencies("BackupMetadataFinder")
    , thread_pool(thread_pool_)
{
}

String BackupMetadataFinder::tableNameWithTypeToString(const String & database_name, const String & table_name, bool first_upper)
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

void BackupMetadataFinder::waitFutures(bool throw_if_error)
{
    std::exception_ptr error;

    for (;;)
    {
        ListWithMemoryTracking<std::future<void>> futures_to_wait;
        {
            std::lock_guard lock{mutex};
            std::swap(futures_to_wait, futures);
        }

        if (futures_to_wait.empty())
            break;

        /// Wait for all tasks to finish.
        for (auto & future : futures_to_wait)
        {
            try
            {
                future.get();
            }
            catch (...)
            {
                if (!error)
                    error = std::current_exception();
                exception_caught = true;
            }
        }
    }

    if (error)
    {
        if (throw_if_error)
            std::rethrow_exception(error);
        else
            tryLogException(error, log);
    }
}

size_t BackupMetadataFinder::getNumFutures() const
{
    std::lock_guard lock{mutex};
    return futures.size();
}

void BackupMetadataFinder::schedule(std::function<void()> && task_, ThreadName thread_name_)
{
    if (exception_caught)
        return;

    checkIsQueryCancelled();

    /// Allocate the place for the future before scheduling: a task the pool accepted has to be tracked, so that it is waited for.
    ListWithMemoryTracking<std::future<void>> new_future(1);
    fiu_do_on(FailPoints::backup_metadata_finder_fail_to_track_task,
    {
        throw Exception(ErrorCodes::FAULT_INJECTED, "Failpoint backup_metadata_finder_fail_to_track_task is triggered");
    });

    auto future = scheduleFromThreadPoolUnsafe<void>(
        [this, task = std::move(task_)]() mutable
        {
            if (exception_caught)
                return;
            checkIsQueryCancelled();

            std::move(task)();
        },
        thread_pool,
        thread_name_);

    new_future.front() = std::move(future);
    std::lock_guard lock{mutex};
    futures.splice(futures.end(), new_future);
}

void BackupMetadataFinder::checkIsQueryCancelled() const
{
    if (process_list_element)
        process_list_element->checkTimeLimit();
}

void BackupMetadataFinder::applyCustomStoragePolicy(ASTPtr)
{
    /// Default implementation does nothing. RestorerFromBackup overrides this.
}

void BackupMetadataFinder::findRootPathsInBackup()
{
    size_t shard_num = 1;
    size_t replica_num = 1;
    if (!restore_settings.host_id.empty())
    {
        std::tie(shard_num, replica_num)
            = BackupSettings::Util::findShardNumAndReplicaNum(restore_settings.cluster_host_ids, restore_settings.host_id);
    }

    root_paths_in_backup.clear();

    /// Start with "" as the root path and then we will add shard- and replica-related part to it.
    String root_path = "/";
    root_paths_in_backup.push_back(root_path);

    /// Add shard-related part to the root path.
    Strings shards_in_backup = backup->listFiles(joinBackupPath(root_path, "shards"), /*recursive*/ false);
    if (shards_in_backup.empty())
    {
        if (restore_settings.shard_num_in_backup > 1)
            throw Exception(ErrorCodes::BACKUP_ENTRY_NOT_FOUND, "No shard #{} in backup", restore_settings.shard_num_in_backup);
    }
    else
    {
        String shard_name;
        if (restore_settings.shard_num_in_backup)
            shard_name = std::to_string(restore_settings.shard_num_in_backup);
        else if (shards_in_backup.size() == 1)
            shard_name = shards_in_backup.front();
        else
            shard_name = std::to_string(shard_num);
        if (std::find(shards_in_backup.begin(), shards_in_backup.end(), shard_name) == shards_in_backup.end())
            throw Exception(ErrorCodes::BACKUP_ENTRY_NOT_FOUND, "No shard #{} in backup", shard_name);
        root_path = joinBackupPath(root_path, "shards", shard_name);
        root_paths_in_backup.push_back(root_path);
    }

    /// Add replica-related part to the root path.
    Strings replicas_in_backup = backup->listFiles(joinBackupPath(root_path, "replicas"), /*recursive*/ false);
    if (replicas_in_backup.empty())
    {
        if (restore_settings.replica_num_in_backup > 1)
            throw Exception(ErrorCodes::BACKUP_ENTRY_NOT_FOUND, "No replica #{} in backup", restore_settings.replica_num_in_backup);
    }
    else
    {
        String replica_name;
        if (restore_settings.replica_num_in_backup)
        {
            replica_name = std::to_string(restore_settings.replica_num_in_backup);
            if (std::find(replicas_in_backup.begin(), replicas_in_backup.end(), replica_name) == replicas_in_backup.end())
                throw Exception(ErrorCodes::BACKUP_ENTRY_NOT_FOUND, "No replica #{} in backup", replica_name);
        }
        else
        {
            replica_name = std::to_string(replica_num);
            if (std::find(replicas_in_backup.begin(), replicas_in_backup.end(), replica_name) == replicas_in_backup.end())
                replica_name = replicas_in_backup.front();
        }
        root_path = joinBackupPath(root_path, "replicas", replica_name);
        root_paths_in_backup.push_back(root_path);
    }

    /// Revert the list of root paths, because we need it in the following order:
    /// "/shards/<shard_num>/replicas/<replica_num>/" (first we search tables here)
    /// "/shards/<shard_num>/" (then here)
    /// "/" (and finally here)
    std::reverse(root_paths_in_backup.begin(), root_paths_in_backup.end());

    LOG_TRACE(
        log,
        "Will use paths in backup: {}",
        fmt::join(
            root_paths_in_backup
                | std::views::transform([](const String & path) -> String { return doubleQuoteString(path); }),
            ", "));
}

void BackupMetadataFinder::findTableInBackup(
    const QualifiedTableName & table_name_in_backup, bool skip_if_inner_table, const std::optional<ASTs> & partitions)
{
    schedule(
        [this, table_name_in_backup, skip_if_inner_table, partitions]()
        { findTableInBackupImpl(table_name_in_backup, skip_if_inner_table, partitions); },
        ThreadName::RESTORE_FIND_TABLE);
}

void BackupMetadataFinder::findTableInBackupImpl(
    const QualifiedTableName & table_name_in_backup, bool skip_if_inner_table, const std::optional<ASTs> & partitions)
{
    bool is_temporary_table = (table_name_in_backup.database == DatabaseCatalog::TEMPORARY_DATABASE);

    std::optional<String> metadata_path;
    std::optional<String> root_path_in_use;
    for (const auto & root_path_in_backup : root_paths_in_backup)
    {
        String try_metadata_path;
        if (is_temporary_table)
        {
            try_metadata_path = joinBackupPath(
                root_path_in_backup, "temporary_tables", "metadata", escapeForFileName(table_name_in_backup.table) + ".sql");
        }
        else
        {
            try_metadata_path = joinBackupPath(
                root_path_in_backup,
                "metadata",
                escapeForFileName(table_name_in_backup.database),
                escapeForFileName(table_name_in_backup.table) + ".sql");
        }

        if (backup->fileExists(try_metadata_path))
        {
            metadata_path = try_metadata_path;
            root_path_in_use = root_path_in_backup;
            break;
        }
    }

    if (!metadata_path)
        throw Exception(
            ErrorCodes::BACKUP_ENTRY_NOT_FOUND,
            "{} not found in backup",
            tableNameWithTypeToString(table_name_in_backup.database, table_name_in_backup.table, true));

    String data_path_in_backup;
    if (is_temporary_table)
    {
        data_path_in_backup
            = joinBackupPath(*root_path_in_use, "temporary_tables", "data", escapeForFileName(table_name_in_backup.table));
    }
    else
    {
        data_path_in_backup = joinBackupPath(
            *root_path_in_use, "data", escapeForFileName(table_name_in_backup.database), escapeForFileName(table_name_in_backup.table));
    }

    QualifiedTableName table_name = renaming_map.getNewTableName(table_name_in_backup);
    if (skip_if_inner_table && BackupUtils::isInnerTable(table_name))
        return;

    auto read_buffer = backup->readFile(*metadata_path);
    String create_query_str;
    readStringUntilEOF(create_query_str, *read_buffer);
    read_buffer.reset();
    ParserCreateQuery create_parser;
    ASTPtr create_table_query
        = parseQuery(create_parser, create_query_str, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);

    /// `BACKUP` writes the full definition, without `AS` (see `cleanupObjectDefinitionFromTemporaryFlags`). A definition that
    /// inherits its engine with `AS` would let the access check of the restore see no engine, so it is rejected.
    if (const auto & create = create_table_query->as<const ASTCreateQuery &>(); !create.as_table.empty())
        throw Exception(
            ErrorCodes::CANNOT_RESTORE_TABLE,
            "The definition of {} in the backup uses AS {}, which BACKUP never writes",
            tableNameWithTypeToString(table_name_in_backup.database, table_name_in_backup.table, false),
            backQuoteIfNeed(create.as_table));

    /// `BACKUP` never writes `ATTACH ... FROM` either. It would take a directory in `user_files` as the data of the table.
    if (create_table_query->as<const ASTCreateQuery &>().has_attach_from_path)
        throw Exception(
            ErrorCodes::CANNOT_RESTORE_TABLE,
            "The definition of {} in the backup uses ATTACH ... FROM, which BACKUP never writes",
            tableNameWithTypeToString(table_name_in_backup.database, table_name_in_backup.table, false));

    /// Nor `AS SELECT` for a table that is not a view. A restore takes the data from the backup, and the hosts of
    /// `ON CLUSTER` would analyze the query without the rights of the user.
    if (const auto & create = create_table_query->as<const ASTCreateQuery &>(); create.select && !create.isView())
        throw Exception(
            ErrorCodes::CANNOT_RESTORE_TABLE,
            "The definition of {} in the backup uses AS SELECT, which BACKUP never writes for a table",
            tableNameWithTypeToString(table_name_in_backup.database, table_name_in_backup.table, false));

    /// The rights of a restore are checked for the table of the backup entry, so its definition must be of that table.
    if (const auto & create = create_table_query->as<const ASTCreateQuery &>();
        create.getTable() != table_name_in_backup.table || create.isTemporary() != is_temporary_table
        || (!is_temporary_table && create.getDatabase() != table_name_in_backup.database))
        throw Exception(
            ErrorCodes::CANNOT_RESTORE_TABLE,
            "The definition of {} in the backup is of another object: {}",
            tableNameWithTypeToString(table_name_in_backup.database, table_name_in_backup.table, false),
            create_table_query->formatForErrorMessage());

    /// `BACKUP` writes `CREATE`. A restore creates the table, so an `ATTACH` definition is validated like `CREATE` too,
    /// and `OR REPLACE` must not replace an existing table, which `create_table_mode` decides about.
    {
        auto & create = create_table_query->as<ASTCreateQuery &>();
        create.attach = false;
        create.replace_table = false;
        create.create_or_replace = false;
        create.replace_view = false;
    }

    /// Servers before 26.10 wrote the resolved columns of an `Alias` table into its definition. `BACKUP` drops them now
    /// (see `DDLAdjustingForBackupVisitor`), and so does a restore of an older backup.
    if (auto & create = create_table_query->as<ASTCreateQuery &>();
        create.storage && create.storage->engine && create.storage->engine->name == "Alias")
        create.reset(create.columns_list);

    /// Older versions accepted a setting repeated in the definition of a `MergeTree` table. The restored table is created
    /// as a new one, which must not repeat a setting, so only the effective occurrences are kept.
    {
        auto & create = create_table_query->as<ASTCreateQuery &>();
        if (create.storage)
            InterpreterCreateQuery::removeOverriddenStorageSettings(*create.storage);
        if (create.is_materialized_view_with_inner_table())
            if (auto * inner_engine = create.getTargetInnerEngine(ViewTarget::To))
                InterpreterCreateQuery::removeOverriddenStorageSettings(*inner_engine);
    }

    applyCustomStoragePolicy(create_table_query);
    renameDatabaseAndTableNameInCreateQuery(create_table_query, renaming_map, context->getGlobalContext());
    String create_table_query_str = create_table_query->formatWithSecretsOneLine();

    bool is_predefined_table = DatabaseCatalog::instance().isPredefinedTable(StorageID{table_name.database, table_name.table});
    auto table_dependencies = getDependenciesFromCreateQuery(context, table_name, create_table_query, context->getCurrentDatabase(), /*can_throw*/ false, /*validate_current_database*/ false);
    bool table_has_data = backup->hasFiles(data_path_in_backup);

    std::lock_guard lock{mutex};

    if (auto it = table_infos.find(table_name); it != table_infos.end())
    {
        const TableInfo & table_info = it->second;
        if (table_info.create_table_query && (table_info.create_table_query_str != create_table_query_str))
        {
            throw Exception(
                ErrorCodes::CANNOT_RESTORE_TABLE,
                "Extracted two different create queries for the same {}: {} and {}",
                tableNameWithTypeToString(table_name.database, table_name.table, false),
                table_info.create_table_query->formatForErrorMessage(),
                create_table_query->formatForErrorMessage());
        }
    }

    TableInfo & res_table_info = table_infos[table_name];
    res_table_info.create_table_query = create_table_query;
    res_table_info.create_table_query_str = create_table_query_str;
    res_table_info.is_predefined_table = is_predefined_table;
    res_table_info.has_data = table_has_data;
    res_table_info.data_path_in_backup = data_path_in_backup;
    res_table_info.metadata_path_in_backup = *metadata_path;

    tables_dependencies.addDependencies(table_name, table_dependencies.dependencies);

    if (partitions)
    {
        if (!res_table_info.partitions)
            res_table_info.partitions.emplace();
        insertAtEnd(*res_table_info.partitions, *partitions);
    }
}

void BackupMetadataFinder::findDatabaseInBackup(
    const String & database_name_in_backup, const SetWithMemoryTracking<DatabaseAndTableName> & except_table_names)
{
    schedule(
        [this, database_name_in_backup, except_table_names]() { findDatabaseInBackupImpl(database_name_in_backup, except_table_names); },
        ThreadName::RESTORE_FIND_TABLE);
}

void BackupMetadataFinder::findDatabaseInBackupImpl(
    const String & database_name_in_backup, const SetWithMemoryTracking<DatabaseAndTableName> & except_table_names)
{
    std::optional<String> metadata_path;
    std::unordered_set<String> table_names_in_backup;
    for (const auto & root_path_in_backup : root_paths_in_backup)
    {
        String try_metadata_path;
        String try_tables_metadata_path;
        if (database_name_in_backup == DatabaseCatalog::TEMPORARY_DATABASE)
        {
            try_tables_metadata_path = joinBackupPath(root_path_in_backup, "temporary_tables", "metadata");
        }
        else
        {
            try_metadata_path
                = joinBackupPath(root_path_in_backup, "metadata", escapeForFileName(database_name_in_backup) + ".sql");
            try_tables_metadata_path = joinBackupPath(root_path_in_backup, "metadata", escapeForFileName(database_name_in_backup));
        }

        if (!metadata_path && !try_metadata_path.empty() && backup->fileExists(try_metadata_path))
            metadata_path = try_metadata_path;

        Strings file_names = backup->listFiles(try_tables_metadata_path, /*recursive*/ false);
        for (const String & file_name : file_names)
        {
            if (!file_name.ends_with(".sql"))
                continue;
            String file_name_without_ext = file_name.substr(0, file_name.length() - strlen(".sql"));
            table_names_in_backup.insert(unescapeForFileName(file_name_without_ext));
        }
    }

    if (!metadata_path && table_names_in_backup.empty())
        throw Exception(ErrorCodes::BACKUP_ENTRY_NOT_FOUND, "Database {} not found in backup", backQuoteIfNeed(database_name_in_backup));

    if (metadata_path)
    {
        auto read_buffer = backup->readFile(*metadata_path);
        String create_query_str;
        readStringUntilEOF(create_query_str, *read_buffer);
        read_buffer.reset();
        ParserCreateQuery create_parser;
        ASTPtr create_database_query
            = parseQuery(create_parser, create_query_str, 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS);
        /// The same for the definition of a database.
        if (const auto & create = create_database_query->as<const ASTCreateQuery &>();
            create.table || create.getDatabase() != database_name_in_backup)
            throw Exception(
                ErrorCodes::CANNOT_RESTORE_DATABASE,
                "The definition of database {} in the backup is of another object: {}",
                backQuoteIfNeed(database_name_in_backup),
                create_database_query->formatForErrorMessage());

        create_database_query->as<ASTCreateQuery &>().attach = false;

        ASTPtr create_database_query_with_disk = create_database_query->clone();
        if (BackupUtils::removeDiskOfBigLakeCatalogWithGoogleCredentials(create_database_query->as<ASTCreateQuery &>()))
            LOG_WARNING(log, "The `disk` setting of the BigLake catalog {} in the backup is combined with Google credentials. "
                "It is restored without `disk`, so its data files are read with the credentials of the catalog",
                backQuoteIfNeed(database_name_in_backup));
        else
            create_database_query_with_disk = nullptr;

        renameDatabaseAndTableNameInCreateQuery(create_database_query, renaming_map, context->getGlobalContext());
        if (create_database_query_with_disk)
            renameDatabaseAndTableNameInCreateQuery(create_database_query_with_disk, renaming_map, context->getGlobalContext());
        String create_database_query_str = create_database_query->formatWithSecretsOneLine();

        String database_name = renaming_map.getNewDatabaseName(database_name_in_backup);
        bool is_predefined_database = DatabaseCatalog::isPredefinedDatabase(database_name);

        std::lock_guard lock{mutex};

        DatabaseInfo & database_info = database_infos[database_name];

        if (database_info.create_database_query && (database_info.create_database_query_str != create_database_query_str))
        {
            throw Exception(
                ErrorCodes::CANNOT_RESTORE_DATABASE,
                "Extracted two different create queries for the same database {}: {} and {}",
                backQuoteIfNeed(database_name),
                database_info.create_database_query->formatForErrorMessage(),
                create_database_query->formatForErrorMessage());
        }

        database_info.create_database_query = create_database_query;
        database_info.create_database_query_str = create_database_query_str;
        database_info.create_database_query_with_disk = create_database_query_with_disk;
        database_info.is_predefined_database = is_predefined_database;
        database_info.metadata_path_in_backup = *metadata_path;
    }

    for (const String & table_name_in_backup : table_names_in_backup)
    {
        if (except_table_names.contains({database_name_in_backup, table_name_in_backup}))
            continue;

        findTableInBackup({database_name_in_backup, table_name_in_backup}, /* skip_if_inner_table= */ true, /* partitions= */ {});
    }
}

void BackupMetadataFinder::findEverythingInBackup(
    const SetWithMemoryTracking<String> & except_database_names, const SetWithMemoryTracking<DatabaseAndTableName> & except_table_names)
{
    std::unordered_set<String> database_names_in_backup;

    for (const auto & root_path_in_backup : root_paths_in_backup)
    {
        Strings file_names = backup->listFiles(joinBackupPath(root_path_in_backup, "metadata"), /*recursive*/ false);
        for (String & file_name : file_names)
        {
            if (file_name.ends_with(".sql"))
                file_name.resize(file_name.length() - strlen(".sql"));
            database_names_in_backup.emplace(unescapeForFileName(file_name));
        }

        if (backup->hasFiles(joinBackupPath(root_path_in_backup, "temporary_tables", "metadata")))
            database_names_in_backup.emplace(DatabaseCatalog::TEMPORARY_DATABASE);
    }

    for (const String & database_name_in_backup : database_names_in_backup)
    {
        if (except_database_names.contains(database_name_in_backup))
            continue;

        findDatabaseInBackup(database_name_in_backup, except_table_names);
    }
}

size_t BackupMetadataFinder::getNumDatabases() const
{
    std::lock_guard lock{mutex};
    return database_infos.size();
}

size_t BackupMetadataFinder::getNumTables() const
{
    std::lock_guard lock{mutex};
    return table_infos.size();
}

}
