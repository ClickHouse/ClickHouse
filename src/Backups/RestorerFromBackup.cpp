#include <Access/AccessBackup.h>
#include <Access/AccessControl.h>
#include <Access/AccessRights.h>
#include <Access/ContextAccess.h>
#include <Access/User.h>
#include <Access/Role.h>
#include <Access/SettingsProfile.h>
#include <Access/SettingsProfileElement.h>
#include <Access/resolveEffectiveSettings.h>
#include <Backups/BackupCoordinationStage.h>
#include <Backups/BackupMetadataFinder.h>
#include <Backups/BackupSettings.h>
#include <Backups/BackupUtils.h>
#include <Backups/DDLAdjustingForBackupVisitor.h>
#include <Backups/IBackup.h>
#include <Backups/IBackupEntry.h>
#include <Backups/IRestoreCoordination.h>
#include <Backups/RestorerFromBackup.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/DatabaseBackup.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/DatabasesCommon.h>
#include <Databases/IDatabase.h>
#include <Disks/DiskFromAST.h>
#include <Interpreters/Context.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/getNamedCollectionsOfQuery.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateNamedCollectionQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTDictionary.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTFunctionWithKeyValueArguments.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/IStorage.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/StreamingSQLSecurity.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Common/FailPoint.h>
#include <Common/NamedCollections/NamedCollections.h>
#include <Common/NamedCollections/NamedCollectionsBackup.h>
#include <Common/SQLDefinedHandlers/SQLDefinedHandlersBackup.h>
#include <Common/ZooKeeper/ZooKeeperRetries.h>
#include <Common/escapeForFileName.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>

#include <boost/algorithm/string/join.hpp>
#include <Poco/String.h>

#include <ranges>

#include <boost/algorithm/string.hpp>

#if CLICKHOUSE_CLOUD
#include <Backups/BackupsHelper.h>
#include <Interpreters/SharedDatabaseCatalog.h>
#endif


namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 backup_restore_keeper_retry_initial_backoff_ms;
    extern const SettingsUInt64 backup_restore_keeper_retry_max_backoff_ms;
    extern const SettingsUInt64 backup_restore_keeper_max_retries;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool restore_replicated_merge_tree_to_shared_merge_tree;
    extern const SettingsBool restore_replace_external_engines_to_null;
    extern const SettingsBool restore_replace_external_table_functions_to_null;
    extern const SettingsBool restore_replace_external_dictionary_source_to_null;
}

namespace ServerSetting
{
    extern const ServerSettingsBool distributed_ddl_use_initial_user_and_roles;
}

namespace FailPoints
{
    extern const char restore_pause_before_data_restore_tasks[];
}

namespace ErrorCodes
{
    extern const int CANNOT_RESTORE_TABLE;
    extern const int CANNOT_RESTORE_DATABASE;
    extern const int INCORRECT_QUERY;
    extern const int LOGICAL_ERROR;
}


namespace Stage = BackupCoordinationStage;

namespace
{
    /// Whether a specified name corresponds one of the tables backuping ACL.
    bool isSystemAccessTableName(const QualifiedTableName & table_name)
    {
        if (table_name.database != DatabaseCatalog::SYSTEM_DATABASE)
            return false;

#if CLICKHOUSE_CLOUD
        /// `system.masking_policies` backs an access entity, so it belongs to this list.
        if (table_name.table == "masking_policies")
            return true;
#endif

        return (table_name.table == "users") || (table_name.table == "roles") || (table_name.table == "settings_profiles")
            || (table_name.table == "row_policies") || (table_name.table == "quotas");
    }

    /// Whether a specified name corresponds one of the tables backuping ACL.
    bool isSystemFunctionsTableName(const QualifiedTableName & table_name)
    {
        return (table_name.database == DatabaseCatalog::SYSTEM_DATABASE) && (table_name.table == "functions");
    }

    /// Whether a specified name corresponds to the table backuping named collections.
    bool isSystemNamedCollectionsTableName(const QualifiedTableName & table_name)
    {
        return (table_name.database == DatabaseCatalog::SYSTEM_DATABASE) && (table_name.table == "named_collections");
    }

    /// Whether a specified name corresponds to the system table backing WORKLOAD entities.
    bool isSystemWorkloadsTableName(const QualifiedTableName & table_name)
    {
        return (table_name.database == DatabaseCatalog::SYSTEM_DATABASE) && (table_name.table == "workloads");
    }

    /// Whether a specified name corresponds to the system table backing RESOURCE entities.
    bool isSystemResourcesTableName(const QualifiedTableName & table_name)
    {
        return (table_name.database == DatabaseCatalog::SYSTEM_DATABASE) && (table_name.table == "resources");
    }

    /// Whether a specified name corresponds to the system table backing SQL-defined handlers (`CREATE HANDLER`).
    bool isSystemHandlersTableName(const QualifiedTableName & table_name)
    {
        return (table_name.database == DatabaseCatalog::SYSTEM_DATABASE) && (table_name.table == "handlers");
    }

    constexpr auto REPLACE_EXTERNAL_ENGINES_TO_NULL_SETTING = "restore_replace_external_engines_to_null";
    constexpr auto REPLACE_EXTERNAL_TABLE_FUNCTIONS_TO_NULL_SETTING = "restore_replace_external_table_functions_to_null";
    constexpr auto REPLACE_EXTERNAL_DICTIONARY_SOURCE_TO_NULL_SETTING = "restore_replace_external_dictionary_source_to_null";

    /// Engine name if the database is skipped by the restore, so neither it nor any table under it
    /// is created; empty otherwise.
    String getSkippedDatabaseEngine(const ASTPtr & create_database_query, const ContextPtr & context)
    {
        if (!context->getSettingsRef()[Setting::restore_replace_external_engines_to_null] || !create_database_query)
            return {};

        const auto & create = create_database_query->as<const ASTCreateQuery &>();
        if (create.storage && create.storage->engine
            && DatabaseFactory::instance().isDatabaseExternal(create.storage->engine->name))
            return create.storage->engine->name;

        return {};
    }

    /// The restored values of a `SimpleAggregateFunction` column are aggregated by the function of the definition in the backup.
    void checkSimpleAggregateFunctionsAsInBackup(
        const StoragePtr & storage,
        const ASTCreateQuery & create_from_backup,
        const IBackup & backup,
        const String & data_path_in_backup,
        const ContextPtr & context)
    {
        auto check = [&](const ASTColumns * columns_in_backup, const StoragePtr & table)
        {
            /// No data is restored into an `Alias`, and its target is a table with grants of its own.
            if (!columns_in_backup || !columns_in_backup->columns || !table || typeid_cast<const StorageAlias *>(table.get()))
                return;

            const auto metadata = table->getInMemoryMetadataPtr(context, /*bypass_metadata_cache=*/ true);
            for (const auto & ast : columns_in_backup->columns->children)
            {
                const auto & column_in_backup = ast->as<const ASTColumnDeclaration &>();
                /// The values of these columns are not stored, so the backup does not have them.
                if (column_in_backup.default_specifier == ColumnDefaultSpecifier::Alias
                    || column_in_backup.default_specifier == ColumnDefaultSpecifier::Ephemeral)
                    continue;

                const auto column = metadata->getColumns().tryGetPhysical(column_in_backup.name);
                if (!column)
                    continue;

                const auto type_in_backup = InterpreterCreateQuery::getColumnType(
                    column_in_backup, /*make_columns_nullable=*/ false, /*pin_current_state_version=*/ false, /*stored_definition=*/ true);
                if (!haveSameSimpleAggregateFunctions(type_in_backup, column->type))
                    throw Exception(
                        ErrorCodes::CANNOT_RESTORE_TABLE,
                        "Column {} does not have the same SimpleAggregateFunction functions and parameters as in the backup: {}. "
                        "Restore the table under another name and copy the data with INSERT INTO ... SELECT instead",
                        backQuote(column_in_backup.name), type_in_backup->getName());
            }
        };

        /// Only tables that receive data are compared: the inner tables of a TimeSeries table that have files in the backup,
        /// and the inner table of a materialized view.
        const auto * view = typeid_cast<const StorageMaterializedView *>(storage.get());
        if (const auto * time_series = typeid_cast<const StorageTimeSeries *>(storage.get()))
        {
            for (auto kind : StorageTimeSeries::getTargetKinds())
                if (time_series->isInnerTable(kind)
                    && backup.hasFiles(StorageTimeSeries::getTargetDataPathInBackup(backup, data_path_in_backup, kind)))
                    check(create_from_backup.getTargetInnerColumns(kind), time_series->tryGetTargetTable(kind, context));
        }
        else if (view)
        {
            if (view->isInnerTableDataInBackup())
                check(create_from_backup.columns_list, view->tryGetTargetTable());
        }
        else
            check(create_from_backup.columns_list, storage);
    }
 }


RestorerFromBackup::RestorerFromBackup(
    const ASTBackupQuery::Elements & restore_query_elements_,
    const RestoreSettings & restore_settings_,
    std::shared_ptr<IRestoreCoordination> restore_coordination_,
    const BackupPtr & backup_,
    const ContextMutablePtr & context_,
    ThreadPool & thread_pool_,
    const std::function<void()> & after_task_callback_)
    : BackupMetadataFinder(restore_settings_, backup_, context_, thread_pool_)
    , restore_query_elements(restore_query_elements_)
    , restore_coordination(restore_coordination_)
    , after_task_callback(after_task_callback_)
    , create_table_timeout(context->getConfigRefSlow().getUInt64("backups.create_table_timeout", 300000))
    , zookeeper_retries_info(
          context->getSettingsRef()[Setting::backup_restore_keeper_max_retries],
          context->getSettingsRef()[Setting::backup_restore_keeper_retry_initial_backoff_ms],
          context->getSettingsRef()[Setting::backup_restore_keeper_retry_max_backoff_ms],
          context->getProcessListElementSafe())
{
}

RestorerFromBackup::~RestorerFromBackup()
{
    /// If an exception occurs we can come here to the destructor having some tasks still unfinished.
    /// We have to wait until they finish.
    if (getNumFutures() > 0)
    {
        LOG_INFO(log, "Waiting for {} tasks to finish", getNumFutures());
        waitFutures(/* throw_if_error= */ false);
    }
}

void RestorerFromBackup::run(Mode mode_)
{
    /// run() can be called onle once.
    if (!current_stage.empty())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Already restoring");

    mode = mode_;

    /// Find other hosts working along with us to execute this ON CLUSTER query.
    all_hosts = BackupSettings::Util::filterHostIDs(
        restore_settings.cluster_host_ids, restore_settings.shard_num, restore_settings.replica_num);

    /// Do renaming in the create queries according to the renaming config.
    renaming_map = BackupUtils::makeRenamingMap(restore_query_elements);

    /// Calculate the root path in the backup for restoring, it's either empty or has the format "shards/<shard_num>/replicas/<replica_num>/".
    findRootPathsInBackup();

    /// Find all the databases and tables which we will read from the backup.
    setStage(Stage::FINDING_TABLES_IN_BACKUP);
    findDatabasesAndTablesInBackup();
    logNumberOfDatabasesAndTablesToRestore();

    /// Only the initiator of `ON CLUSTER` runs this mode, and its hosts restore without a session to hold a temporary table.
    if (mode == Mode::CHECK_ACCESS_ONLY)
    {
        std::lock_guard lock{mutex};
        for (const auto & table_name : table_infos | std::views::keys)
            if (table_name.database == DatabaseCatalog::TEMPORARY_DATABASE)
                throw Exception(
                    ErrorCodes::INCORRECT_QUERY, "Temporary table {} cannot be restored ON CLUSTER", backQuoteIfNeed(table_name.table));
    }

    /// While still in the FINDING_TABLES_IN_BACKUP stage, tell the other hosts which directory of
    /// the backup this host would restore the named collections from: with a shared (replicated)
    /// named-collections storage the one host restoring it processes the directories of all the
    /// hosts sharing it (see restoreNamedCollections below), and the stage barrier below makes
    /// every registration visible to it before it reads them.
    registerNamedCollectionsForRestore();

    /// The same for the SQL-defined handlers, which are restored with the data of tables (see `restoreSQLDefinedHandlers`).
    registerSQLDefinedHandlersForRestore();

    /// Check access rights.
    setStage(Stage::CHECKING_ACCESS_RIGHTS);
    loadSystemAccessTables();
    checkAccessForObjectsFoundInBackup();
    checkDefinitionsOfDatabasesToCreate();
    checkSettingsOfAccessEntitiesToRestore();

    if (mode == Mode::CHECK_ACCESS_ONLY)
        return;

    context->onQueryExecutionStarted();

    /// Restore named collections before any database or table is created: database engines (e.g.
    /// `Remote(collection)`, or `Replicated` with the `collection_name` setting) and table engines
    /// resolve named collections inside CREATE. This runs at the end of the CHECKING_ACCESS_RIGHTS
    /// stage rather than in a stage of its own, because stage names are synchronised across hosts
    /// through the coordination, and a new stage would require every host to be on a version that
    /// knows it.
    restoreNamedCollections();

    /// Create databases using the create queries read from the backup.
    setStage(Stage::CREATING_DATABASES);

    /// With a replicated named-collections storage only one host has written the restored
    /// collections (see restoreNamedCollections above); the other hosts observe the write through
    /// an asynchronous Keeper watch. The stage barrier above guarantees the writer has finished,
    /// so make the collections visible on this host synchronously before a database or table
    /// CREATE resolves one of them.
    if (named_collections_restored)
        reloadNamedCollectionsAfterRestore();

    createAndCheckDatabases();

    /// Create tables using the create queries read from the backup.
    setStage(Stage::CREATING_TABLES);
    removeUnresolvedDependencies();
    createAndCheckTables();

    /// All what's left is to insert data to tables.
    setStage(Stage::INSERTING_DATA_TO_TABLES);
    insertDataToTables();
    runDataRestoreTasks();

    setStage(Stage::FINALIZING_TABLES);
    finalizeTables();

    /// Restored successfully!
    setStage(Stage::COMPLETED);
}

void RestorerFromBackup::setStage(const String & new_stage, const String & message)
{
    LOG_TRACE(log, "Setting stage: {}", new_stage);

    if (getNumFutures() != 0)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot change the stage while some tasks ({}) are still running", getNumFutures());

    checkIsQueryCancelled();

    current_stage = new_stage;

    if (restore_coordination)
    {
        /// There is no need to sync Stage::COMPLETED with other hosts because it's the last stage.
        restore_coordination->setStage(new_stage, message, /* sync = */ (new_stage != Stage::COMPLETED));
    }
}

void RestorerFromBackup::schedule(std::function<void()> && task_, ThreadName thread_name_)
{
    BackupMetadataFinder::schedule(
        [this, task = std::move(task_)]() mutable
        {
            std::move(task)();

            if (after_task_callback)
                after_task_callback();
        },
        thread_name_);
}

void RestorerFromBackup::findDatabasesAndTablesInBackup()
{
    for (const auto & element : restore_query_elements)
    {
        switch (element.type)
        {
            case ASTBackupQuery::ElementType::TABLE:
            {
                findTableInBackup({element.database_name, element.table_name}, /* skip_if_inner_table= */ false, element.partitions);
                break;
            }
            case ASTBackupQuery::ElementType::TEMPORARY_TABLE:
            {
                findTableInBackup({DatabaseCatalog::TEMPORARY_DATABASE, element.table_name}, /* skip_if_inner_table= */ false, element.partitions);
                break;
            }
            case ASTBackupQuery::ElementType::DATABASE:
            {
                findDatabaseInBackup(element.database_name, element.except_tables);
                break;
            }
            case ASTBackupQuery::ElementType::ALL:
            {
                findEverythingInBackup(element.except_databases, element.except_tables);
                break;
            }
        }
    }
    waitFutures();
}

void RestorerFromBackup::logNumberOfDatabasesAndTablesToRestore() const
{
    std::string_view action = (mode == CHECK_ACCESS_ONLY) ? "check access rights for restoring" : "restore";
    LOG_INFO(log, "Will {} {} databases and {} tables", action, getNumDatabases(), getNumTables());
}

void RestorerFromBackup::loadSystemAccessTables()
{
    if (!restore_settings.shouldRestoreAccessEntities())
        return;

    /// Special handling for ACL-related system tables.
    std::lock_guard lock{mutex};
    for (const auto & [table_name, table_info] : table_infos)
    {
        if (isSystemAccessTableName(table_name))
        {
            if (!access_restorer)
                access_restorer = std::make_unique<AccessRestorerFromBackup>(backup, restore_settings);
            access_restorer->addDataPath(table_info.data_path_in_backup);
        }
    }

    if (access_restorer)
        access_restorer->loadFromBackup();
}

void RestorerFromBackup::checkAccessForObjectsFoundInBackup() const
{
    AccessRightsElements required_access;
    AccessRights required_access_rights;
    std::optional<String> sql_defined_handlers_data_path;

    /// The hosts of `RESTORE ... ON CLUSTER` and the replicas of a `Replicated` database create the objects without the user,
    /// with only the rights on named collections derived from their definitions, which they cannot verify: so their initiator
    /// requires them. A local `RESTORE` into another database creates them with the user's context, which checks their
    /// collections, except for the source of a dictionary, which is loaded with the global context.
    auto named_collection_rights = [&](const ASTCreateQuery & create, const ReplacedToNullOnRestore & replaced, bool created_by_replicas)
    {
        if (mode == Mode::CHECK_ACCESS_ONLY || created_by_replicas)
            return getNamedCollectionsOfDefinition(create, replaced).getRights();
        AccessRightsElements rights;
        if (!replaced.external_dictionary_source)
        {
            if (auto collection_name = InterpreterCreateQuery::getNamedCollectionOfDictionarySource(create); collection_name && !collection_name->empty())
                rights.emplace_back(AccessType::NAMED_COLLECTION, *collection_name);
        }
        return rights;
    };

    /// The hosts open the base backups that the metadata of the backup names, with the rights on their collections
    /// (see `BackupImpl::getBaseBackupUnlocked`). Opening them here, with the user's context, checks those rights.
    if (mode == Mode::CHECK_ACCESS_ONLY)
    {
        BackupUtils::openBaseBackups(*backup);
    }

    /// Whether the hosts that create the objects replace them by `Null` ones. Only a value in the query reaches the hosts of
    /// `ON CLUSTER`: a host may drop a session value.
    auto replaced_to_null = [&](const auto & setting, std::string_view setting_name)
    {
        return context->getSettingsRef()[setting]
            && (mode != Mode::CHECK_ACCESS_ONLY || restore_settings.core_settings.tryGet(setting_name) != nullptr);
    };

    /// The definitions that this restore creates, with what of them the hosts replace by `Null`, and whether the replicas of
    /// a `Replicated` database create the object. The objects are created by
    /// internal queries, which read the collections with full access on the hosts of `ON CLUSTER`: the initiator requires the
    /// rights on the collections of exactly these definitions, and the hosts get exactly these rights.
    auto for_each_created_definition = [&](const std::unordered_map<String, DatabaseInfo> & databases,
                                           const std::map<QualifiedTableName, TableInfo> & tables, auto && function)
    {
        const bool engines_replaced_to_null
            = replaced_to_null(Setting::restore_replace_external_engines_to_null, REPLACE_EXTERNAL_ENGINES_TO_NULL_SETTING);
        /// Whether the database is `Replicated`, whether it exists or the restore creates it from the backup.
        auto is_replicated_database = [&](const String & database_name)
        {
            if (auto database = DatabaseCatalog::instance().tryGetDatabase(database_name))
                return database->getEngineName() == "Replicated";
            const auto it = databases.find(database_name);
            if (it == databases.end() || !it->second.create_database_query)
                return false;
            const auto & create_database = it->second.create_database_query->as<const ASTCreateQuery &>();
            return create_database.storage && create_database.storage->engine && create_database.storage->engine->name == "Replicated";
        };
        if (restore_settings.create_database != RestoreDatabaseCreationMode::kMustExist)
        {
            for (const auto & [database_name, database_info] : databases)
            {
                if (database_info.is_predefined_database || !database_info.create_database_query)
                    continue;
                if (engines_replaced_to_null && !getSkippedDatabaseEngine(database_info.create_database_query, context).empty())
                    continue;
                function(database_info.create_database_query->as<const ASTCreateQuery &>(), ReplacedToNullOnRestore{}, /*created_by_replicas=*/ false);
            }
        }
        if (restore_settings.create_table == RestoreTableCreationMode::kMustExist)
            return;
        for (const auto & [table_name, table_info] : tables)
        {
            if (table_info.is_predefined_table || !table_info.create_table_query)
                continue;
            /// A skipped database creates none of its tables. Only a value in the query skips it on every host.
            const auto database_it = databases.find(table_name.database);
            if (engines_replaced_to_null && database_it != databases.end()
                && !getSkippedDatabaseEngine(database_it->second.create_database_query, context).empty())
                continue;
            const auto & create = table_info.create_table_query->as<const ASTCreateQuery &>();
            ReplacedToNullOnRestore replaced;
            replaced.external_engines = table_name.database != DatabaseCatalog::TEMPORARY_DATABASE && engines_replaced_to_null;
            /// As `setNullDictionarySourceIfExternal` does; a `clickhouse` source is kept if it is local.
            replaced.external_dictionary_source
                = replaced_to_null(Setting::restore_replace_external_dictionary_source_to_null, REPLACE_EXTERNAL_DICTIONARY_SOURCE_TO_NULL_SETTING)
                && create.dictionary && create.dictionary->source
                && Poco::toLower(create.dictionary->source->name) != "clickhouse";
            if (create.as_table_function)
            {
                const auto properties = TableFunctionFactory::instance().tryGetProperties(
                    create.as_table_function->as<const ASTFunction &>().name);
                replaced.external_table_function
                    = replaced_to_null(Setting::restore_replace_external_table_functions_to_null, REPLACE_EXTERNAL_TABLE_FUNCTIONS_TO_NULL_SETTING)
                    && !(properties && properties->allow_readonly);
            }
            function(create, replaced, is_replicated_database(table_name.database));
        }
    };

    /// Under `CHECK_ACCESS_ONLY` the initiator checks access on behalf of every host of `RESTORE ... ON CLUSTER`,
    /// so it must predict whether each host will replace external engines with `Null` and thus need only the weaker
    /// `TABLE_ENGINE Null` grant. A session value of the setting is forwarded to the hosts in the DDL entry, but each
    /// host clamps that to its own constraints and may drop it, so a session value is not a reliable signal here.
    /// Only a value written in the query's `SETTINGS` clause is sure to take effect on every host, so treat the
    /// engines as replaced only then.
    const bool engines_replaced_to_null
        = replaced_to_null(Setting::restore_replace_external_engines_to_null, REPLACE_EXTERNAL_ENGINES_TO_NULL_SETTING);

    {
        std::lock_guard lock{mutex};
        /// A host of `RESTORE ... ON CLUSTER` checks and creates the objects with the rights on the named collections of their
        /// definitions, which its initiator checked on the same definitions. Added before the checks below, which use them
        /// (`DatabaseBackup::parseAndAuthorizeLocator`).
        if (context->isReplayWithNamedCollectionRights())
        {
            NamedCollectionsOfQuery collections;
            for_each_created_definition(database_infos, table_infos, [&](const ASTCreateQuery & create, const ReplacedToNullOnRestore & replaced, bool)
            {
                collections.merge(getNamedCollectionsOfDefinition(create, replaced));
            });
            context->addReplayNamedCollectionRights(collections.getRights());
        }

        for_each_created_definition(database_infos, table_infos, [&](const ASTCreateQuery & create, const ReplacedToNullOnRestore & replaced, bool created_by_replicas)
        {
            required_access.append_range(named_collection_rights(create, replaced, created_by_replicas));
            required_access.append_range(InterpreterCreateQuery::getFileAccessOfDictionary(create, replaced.external_dictionary_source));
        });

        for (const auto & [database_name, database_info] : database_infos)
        {
            if (database_info.is_predefined_database)
                continue;

            AccessFlags flags;

            if (restore_settings.create_database != RestoreDatabaseCreationMode::kMustExist)
            {
                flags |= AccessType::CREATE_DATABASE;

                /// The last point on this path that still runs as the real user. An existing local
                /// database means nothing is created here, and `create_fn` authorizes it if it is
                /// dropped in between. Under CHECK_ACCESS_ONLY the creating host is a different one,
                /// so a local existence answer says nothing about it.
                const bool database_exists_so_nothing_is_created
                    = (mode != Mode::CHECK_ACCESS_ONLY) && DatabaseCatalog::instance().isDatabaseExist(database_name);

                if (!engines_replaced_to_null && !database_exists_so_nothing_is_created && database_info.create_database_query)
                {
                    const auto & create = database_info.create_database_query->as<const ASTCreateQuery &>();
                    if (create.storage && create.storage->engine && create.storage->engine->name == "Backup"
                        && create.storage->engine->arguments)
                        std::ignore = DatabaseBackup::parseAndAuthorizeLocator(*create.storage, context);
                }

                /// The database is created by an internal query that checks nothing, so its engine is authorized here,
                /// as for `CREATE`. Under `CHECK_ACCESS_ONLY` a session value of the setting is forwarded to the hosts
                /// in the DDL entry, but each host clamps that to its own constraints and may drop it, so a session
                /// value is not a reliable signal here; only a value in the query's `SETTINGS` clause is sure to take
                /// effect on every host, so treat the engine as replaced only then.
                if (database_info.create_database_query)
                {
                    const auto & create = database_info.create_database_query->as<const ASTCreateQuery &>();
                    const bool skipped = !getSkippedDatabaseEngine(database_info.create_database_query, context).empty()
                        && engines_replaced_to_null;
                    if (!skipped && create.storage && create.storage->engine)
                        required_access.emplace_back(AccessType::TABLE_ENGINE, create.storage->engine->name);
                }
                /// The hosts of `RESTORE ... ON CLUSTER` build the disks without the user, as for `CREATE ... ON CLUSTER`.
                if (mode == Mode::CHECK_ACCESS_ONLY && DiskFromAST::usesCustomDisk(database_info.create_database_query, context))
                    required_access.emplace_back(AccessType::READ | AccessType::WRITE);
            }

            if (!flags)
                flags = AccessType::SHOW_DATABASES;

            required_access.emplace_back(flags, database_name);
        }

        for (const auto & [table_name, table_info] : table_infos)
        {
            if (table_info.is_predefined_table)
            {
                if (isSystemFunctionsTableName(table_name))
                {
                    /// CREATE_FUNCTION privilege is required to restore the "system.functions" table.
                    if (table_info.has_data && restore_settings.shouldRestoreFunctions())
                    {
                        required_access.emplace_back(AccessType::CREATE_FUNCTION);
                        if (restore_settings.create_function == RestoreUDFCreationMode::kReplace)
                            required_access.emplace_back(AccessType::DROP_FUNCTION);
                    }
                }
                else if (isSystemNamedCollectionsTableName(table_name))
                {
                    /// CREATE_NAMED_COLLECTION privilege is required to restore the "system.named_collections" table.
                    if (table_info.has_data && restore_settings.shouldRestoreNamedCollections())
                    {
                        required_access.emplace_back(AccessType::CREATE_NAMED_COLLECTION);
                        if (restore_settings.create_named_collection == RestoreNamedCollectionCreationMode::kReplace)
                            required_access.emplace_back(AccessType::DROP_NAMED_COLLECTION);
                    }
                }
                else if (isSystemWorkloadsTableName(table_name))
                {
                    /// CREATE_WORKLOAD privilege is required to restore WORKLOAD entities from the "system.workloads" table.
                    /// (RESTORE creates them via storeEntity(), bypassing InterpreterCreateWorkloadQuery's own access check.)
                    if (table_info.has_data && restore_settings.shouldRestoreTableData())
                    {
                        required_access.emplace_back(AccessType::CREATE_WORKLOAD);
                        /// In 'replace' mode a restored entity can overwrite an existing one (storeEntity() with
                        /// replace_if_exists), which is a DROP followed by a CREATE, so it also requires DROP_WORKLOAD
                        /// -- mirroring the access required by CREATE OR REPLACE WORKLOAD.
                        if (restore_settings.create_workloads_and_resources == RestoreWorkloadsAndResourcesCreationMode::kReplace)
                            required_access.emplace_back(AccessType::DROP_WORKLOAD);
                    }
                }
                else if (isSystemResourcesTableName(table_name))
                {
                    /// CREATE_RESOURCE privilege is required to restore RESOURCE entities from the "system.resources" table.
                    /// (RESTORE creates them via storeEntity(), bypassing InterpreterCreateResourceQuery's own access check.)
                    if (table_info.has_data && restore_settings.shouldRestoreTableData())
                    {
                        required_access.emplace_back(AccessType::CREATE_RESOURCE);
                        /// In 'replace' mode a restored entity can overwrite an existing one (storeEntity() with
                        /// replace_if_exists), which is a DROP followed by a CREATE, so it also requires DROP_RESOURCE
                        /// -- mirroring the access required by CREATE OR REPLACE RESOURCE.
                        if (restore_settings.create_workloads_and_resources == RestoreWorkloadsAndResourcesCreationMode::kReplace)
                            required_access.emplace_back(AccessType::DROP_RESOURCE);
                    }
                }
                else if (isSystemHandlersTableName(table_name))
                {
                    /// The `CREATE HANDLER` privilege is required to restore SQL-defined handlers from the `system.handlers`
                    /// table. Every restored handler is also checked against the user as `CREATE HANDLER` checks it
                    /// (see `restoreSQLDefinedHandlers`).
                    if (table_info.has_data && restore_settings.shouldRestoreTableData())
                    {
                        required_access.emplace_back(AccessType::CREATE_HANDLER);
                        /// In the `'replace'` mode an existing handler gets the definition from the backup, as
                        /// `ALTER HANDLER` setting every clause would give it, so it also requires `ALTER HANDLER`.
                        if (restore_settings.create_handler == RestoreHandlerCreationMode::kReplace)
                            required_access.emplace_back(AccessType::ALTER_HANDLER);
                        sql_defined_handlers_data_path = table_info.data_path_in_backup;
                    }
                }
                /// Privileges required to restore ACL system tables are checked separately
                /// (see access_restore_task->getRequiredAccess() below).
                continue;
            }

            const ASTCreateQuery & create = table_info.create_table_query->as<const ASTCreateQuery &>();
            const bool is_temporary = (table_name.database == DatabaseCatalog::TEMPORARY_DATABASE);
            /// Temporary tables keep their engine.
            const bool engine_replaced_to_null = !is_temporary && engines_replaced_to_null;

            /// The definition comes from the backup, and the table is created by an internal query that checks
            /// nothing, so settings that send the data elsewhere are authorized here, as for `CREATE`.
            /// An external engine replaced by `Null` sends nothing.
            if (restore_settings.create_table != RestoreTableCreationMode::kMustExist && !engine_replaced_to_null)
                required_access.append_range(StorageFactory::instance().getExportAccess(create));

            /// Engines with creation grants are never replaced by `Null`.
            if (restore_settings.create_table != RestoreTableCreationMode::kMustExist)
            {
                required_access.append_range(StorageFactory::instance().getCreateAccess(create));
                /// The hosts of `ON CLUSTER` run without the user unless the entry carries it, as `executeDDLQueryOnCluster` decides.
                const bool hosts_run_without_user = mode == Mode::CHECK_ACCESS_ONLY
                    && !context->getServerSettings()[ServerSetting::distributed_ddl_use_initial_user_and_roles];
                /// A table of a streaming engine parses the data it consumes with the rights of its definer, see
                /// `StreamingSQLSecurity`. `Null` does not support `SQL SECURITY`, so such an engine replaced by it drops the clause.
                if (!(engine_replaced_to_null && StreamingSQLSecurity::parsesBackgroundDataAsDefiner(create)))
                    required_access.append_range(InterpreterCreateQuery::getSQLSecurityAccess(create, context, hosts_run_without_user));
            }

            /// A skipped database creates none of its tables, so their targets are never written to. Only a value in the
            /// query skips it on every host.
            const auto database_it = database_infos.find(table_name.database);
            const bool database_skipped = (database_it != database_infos.end())
                && engines_replaced_to_null
                && !getSkippedDatabaseEngine(database_it->second.create_database_query, context).empty();

            /// The restored `CREATE` runs as internal, so `getRequiredAccess` imposes nothing; targets are authorized here.
            if (restore_settings.create_table != RestoreTableCreationMode::kMustExist && create.targets && !database_skipped)
            {
                for (const auto & target : create.targets->targets)
                {
                    const auto & target_id = target.table_id;
                    if (target_id)
                        required_access.emplace_back(
                            AccessType::SELECT | AccessType::INSERT, target_id.database_name, target_id.table_name);
                }
            }

            if (is_temporary)
            {
                if (restore_settings.create_table != RestoreTableCreationMode::kMustExist)
                {
                    if (create.isView())
                        required_access.emplace_back(AccessType::CREATE_TEMPORARY_VIEW);
                    else if (create.storage && create.storage->engine && create.storage->engine->name != "Memory")
                        required_access.emplace_back(AccessType::CREATE_ARBITRARY_TEMPORARY_TABLE);
                    else
                        required_access.emplace_back(AccessType::CREATE_TEMPORARY_TABLE);
                }
                continue;
            }

            AccessFlags flags;

            if (restore_settings.create_table != RestoreTableCreationMode::kMustExist)
            {
                if (create.is_dictionary)
                    flags |= AccessType::CREATE_DICTIONARY;
                else if (create.is_ordinary_view || create.is_materialized_view)
                    flags |= AccessType::CREATE_VIEW;
                else
                    flags |= AccessType::CREATE_TABLE;

                /// The hosts of `RESTORE ... ON CLUSTER` create the tables without the user, so the engines they will
                /// create are checked here.
                if (mode == Mode::CHECK_ACCESS_ONLY)
                {
                    auto add_engine = [&](const ASTStorage & storage)
                    {
                        if (!storage.engine)
                            return;
                        if (engines_replaced_to_null
                            && StorageFactory::instance().getStorageFeatures(storage.engine->name).source_access_type)
                            required_access.emplace_back(AccessType::TABLE_ENGINE, "Null");
                        else
                            required_access.emplace_back(AccessType::TABLE_ENGINE, storage.engine->name);
                    };
                    if (create.storage)
                        add_engine(*create.storage);
                    if (create.targets)
                    {
                        for (const ASTStorage * inner_engine : create.targets->getInnerEngines())
                            add_engine(*inner_engine);
                    }
                    if (create.as_table_function)
                    {
                        const auto properties = TableFunctionFactory::instance().tryGetProperties(
                            create.as_table_function->as<const ASTFunction &>().name);
                        /// The hosts replace the function as `setEngine` does.
                        const bool hosts_replace_table_function_to_null
                            = replaced_to_null(Setting::restore_replace_external_table_functions_to_null, REPLACE_EXTERNAL_TABLE_FUNCTIONS_TO_NULL_SETTING)
                            && !(properties && properties->allow_readonly);
                        /// The hosts parse the structure with the setting that `createTable` enables.
                        auto table_function_context = Context::createCopy(context);
                        table_function_context->setSetting("allow_suspicious_aggregate_function_version_0", 1);
                        if (hosts_replace_table_function_to_null)
                            required_access.emplace_back(AccessType::TABLE_ENGINE, "Null");
                        else if (auto access = InterpreterCreateQuery::getRequiredAccessOfTableFunction(
                                     create.as_table_function->ptr(),
                                     table_function_context,
                                     /*is_replayed_definition=*/ false,
                                     LoadingStrictnessLevel::RESTORE))
                            required_access.push_back(std::move(*access));
                    }

                    if (DiskFromAST::usesCustomDisk(table_info.create_table_query, context))
                        required_access.emplace_back(AccessType::READ | AccessType::WRITE);
                }
            }

            if (restore_settings.shouldRestoreTableData() && table_info.has_data)
            {
                flags |= AccessType::INSERT;
            }

            if (!flags)
            {
                if (create.is_dictionary)
                    flags = AccessType::SHOW_DICTIONARIES;
                else
                    flags = AccessType::SHOW_TABLES;
            }

            required_access.emplace_back(flags, table_name.database, table_name.table);
        }

        required_access_rights = AccessRights{required_access};
        /// Partial revokes in restored grants must not remove the rights required to restore other objects.
        if (access_restorer)
            required_access_rights.makeUnion(access_restorer->getRequiredAccess());
    }

    /// The hosts of `RESTORE ... ON CLUSTER` may run the query with full access, and they cannot check the queries of the
    /// restored handlers against the initiating user as `restoreSQLDefinedHandlers` does without `ON CLUSTER`. So the
    /// handlers this host would restore are checked here, on the initiator.
    if (mode == Mode::CHECK_ACCESS_ONLY && sql_defined_handlers_data_path)
        checkAccessToRestoreSQLDefinedHandlersOnCluster(*this, *sql_defined_handlers_data_path);

    const auto & current_user_access_rights = context->getAccess()->getAccessRightsWithImplicit();
    if (current_user_access_rights->contains(required_access_rights))
        return;

    context->checkAccess(required_access_rights.getElements());
}

void RestorerFromBackup::checkDefinitionsOfDatabasesToCreate()
{
    if (restore_settings.create_database == RestoreDatabaseCreationMode::kMustExist)
        return;

    /// The hosts of `RESTORE ... ON CLUSTER` create the databases without the user, so an engine replaced by `Null` is
    /// skipped only for a value in the query, which reaches every host: a host may drop a session value.
    const bool replace_external_engines_to_null = context->getSettingsRef()[Setting::restore_replace_external_engines_to_null]
        && (mode != Mode::CHECK_ACCESS_ONLY || restore_settings.core_settings.tryGet("restore_replace_external_engines_to_null"));

    std::vector<std::pair<String, ASTPtr>> definitions_to_check;
    {
        std::lock_guard lock{mutex};
        for (const auto & [database_name, database_info] : database_infos)
        {
            if (database_info.is_predefined_database || !database_info.create_database_query)
                continue;
            definitions_to_check.emplace_back(database_name, database_info.create_database_query->clone());
        }
    }

    /// The named collections are restored after the checks and before the databases are created, so a definition is checked with
    /// a collection that the restore installs. The backup is read only when a definition first names such a collection.
    std::optional<NamedCollectionsInBackup> named_collections_to_restore;
    const GetNamedCollectionFn get_named_collection = [&](const String & collection_name) -> NamedCollectionPtr
    {
        /// The initiating host of `ON CLUSTER` may have other collections than the hosts, and may not have the key to decrypt those
        /// that they restore. So it checks a definition as if the collection stored no keys: `checkAccessForObjectsFoundInBackup`
        /// has required the right to override any key, the constraints apply to every value that the definition can get, and the
        /// hosts, which check the definition too, reject an override of a key that is `NOT OVERRIDABLE`.
        if (mode == Mode::CHECK_ACCESS_ONLY)
        {
            ASTCreateNamedCollectionQuery create_query;
            create_query.collection_name = collection_name;
            return NamedCollectionFromSQL::create(create_query);
        }
        if (!doesRestoreInstallNamedCollection(restore_settings, collection_name))
            return nullptr;
        if (!named_collections_to_restore)
            named_collections_to_restore = readNamedCollectionsToRestore(*this, findNamedCollectionsDataPathInBackup());
        return getNamedCollectionInBackup(*named_collections_to_restore, collection_name);
    };

    for (auto & [database_name, definition] : definitions_to_check)
    {
        auto & create = definition->as<ASTCreateQuery &>();
        if (!create.storage || !create.storage->engine)
            continue;
        const auto * features = DatabaseFactory::instance().tryGetDatabaseEngineFeatures(create.storage->engine->name);
        if (!features || !features->check_definition_fn)
            continue;
        if (replace_external_engines_to_null && features->is_external)
            continue;
        /// An existing local database means nothing is created here, and its definition is compared with the one in the
        /// backup as it is. Under CHECK_ACCESS_ONLY the creating host is a different one, so a local existence answer says
        /// nothing about it.
        if (mode != Mode::CHECK_ACCESS_ONLY && DatabaseCatalog::instance().isDatabaseExist(database_name))
            continue;

        const ASTPtr definition_in_backup = definition->clone();
        try
        {
            features->check_definition_fn(
                *create.storage, context, get_named_collection, /*is_on_cluster=*/ mode == Mode::CHECK_ACCESS_ONLY);
        }
        catch (Exception & e)
        {
            e.addMessage("While checking the definition of database {} in the backup", backQuoteIfNeed(database_name));
            throw;
        }

        if (mode == Mode::CHECK_ACCESS_ONLY)
        {
            /// The hosts read the definition from the backup, not from here, so they would evaluate again without the user what
            /// the check has replaced, possibly to something else than what it checked.
            if (definition->formatWithSecretsOneLine() != definition_in_backup->formatWithSecretsOneLine())
                throw Exception(
                    ErrorCodes::CANNOT_RESTORE_DATABASE,
                    "Cannot restore database {} with ON CLUSTER, because its definition in the backup has expressions that the "
                    "hosts would evaluate without the user, such as a computed key of an override of a named collection: {}. "
                    "Restore it without ON CLUSTER",
                    backQuoteIfNeed(database_name), definition_in_backup->formatForErrorMessage());
        }
        else
        {
            /// The database is created from the definition as checked, and compared with it after that.
            std::lock_guard lock{mutex};
            database_infos.at(database_name).create_database_query = definition;
        }
    }
}

AccessEntitiesToRestore RestorerFromBackup::getAccessEntitiesToRestore(const String & data_path_in_backup) const
{
    std::lock_guard lock{mutex};
    if (!access_restorer)
        return {};
    access_restorer->generateRandomIDsAndResolveDependencies(context->getAccessControl());
    auto entities = access_restorer->getEntitiesToRestore(data_path_in_backup);

    if (restore_settings.restore_access_entities_with_current_grants)
    {
        /// Limit restored grants to what the current user is allowed to grant (same as GRANT CURRENT GRANTS).
        auto current_user_grantable_rights = context->getAccess()->getGrantableRights();

        for (auto & [id, entity] : entities.new_entities)
        {
            auto entity_type = entity->getType();
            if (entity_type == User::TYPE)
            {
                const auto & user = typeid_cast<const User &>(*entity);
                AccessRights limited_access = user.access;
                limited_access.makeIntersection(current_user_grantable_rights);
                if (limited_access != user.access)
                {
                    auto cloned = entity->clone();
                    typeid_cast<User &>(*cloned).access = std::move(limited_access);
                    entity = cloned;
                }
            }
            else if (entity_type == Role::TYPE)
            {
                const auto & role = typeid_cast<const Role &>(*entity);
                AccessRights limited_access = role.access;
                limited_access.makeIntersection(current_user_grantable_rights);
                if (limited_access != role.access)
                {
                    auto cloned = entity->clone();
                    typeid_cast<Role &>(*cloned).access = std::move(limited_access);
                    entity = cloned;
                }
            }
        }
    }

    return entities;
}

void RestorerFromBackup::checkSettingsOfAccessEntitiesToRestore() const
{
    std::lock_guard lock{mutex};
    if (!access_restorer)
        return;

    auto & access_control = context->getAccessControl();

    /// References must be resolved by name first: the backup's UUIDs are unknown here, and a profile the check cannot read is skipped.
    auto restorer_copy = access_restorer->makeCopyForChecking();
    restorer_copy.generateRandomIDsAndResolveDependencies(access_control);

    /// An entity existing here may not exist on another host of `RESTORE ON CLUSTER`, so it is checked too.
    auto entities = restorer_copy.getEntitiesFromBackup();
    for (const auto & [id, entity] : entities)
    {
        if (const auto * user = typeid_cast<const User *>(entity.get()))
            context->checkSettingsConstraints(AlterSettingsProfileElements{user->settings}, SettingSource::USER);
        else if (const auto * role = typeid_cast<const Role *>(entity.get()))
            context->checkSettingsConstraints(AlterSettingsProfileElements{role->settings}, SettingSource::ROLE);
        else if (const auto * profile = typeid_cast<const SettingsProfile *>(entity.get()))
            context->checkSettingsConstraints(AlterSettingsProfileElements{profile->elements}, SettingSource::PROFILE);
    }

    if (restore_settings.create_access != RestoreAccessCreationMode::kReplace)
        return;

    /// Profiles restored by this `RESTORE` are not readable yet, so they are substituted by their elements.
    std::unordered_map<UUID, SettingsProfilePtr> restored_profiles;
    for (const auto & [id, entity] : entities)
    {
        if (auto profile = typeid_cast<SettingsProfilePtr>(entity))
            restored_profiles.emplace(id, profile);
    }
    auto get_profile = [&](const UUID & profile_id) -> SettingsProfilePtr
    {
        auto it = restored_profiles.find(profile_id);
        return (it != restored_profiles.end()) ? it->second : access_control.tryRead<SettingsProfile>(profile_id);
    };
    auto substitute = [&](SettingsProfileElements & elements)
    {
        std::vector<UUID> profiles;
        std::vector<UUID> substituted_profiles;
        std::unordered_map<UUID, String> names_of_substituted_profiles;
        substituteProfiles(elements, get_profile, profiles, substituted_profiles, names_of_substituted_profiles);
    };

    std::vector<AccessEntityPtr> new_entities;
    for (const auto & [id, entity] : entities)
    {
        auto new_entity = entity->clone();
        if (auto * user = typeid_cast<User *>(new_entity.get()))
            substitute(user->settings);
        else if (auto * role = typeid_cast<Role *>(new_entity.get()))
            substitute(role->settings);
        else if (auto * profile = typeid_cast<SettingsProfile *>(new_entity.get()))
            substitute(profile->elements);
        else
            continue;
        new_entities.push_back(new_entity);
    }

    context->checkSettingsConstraintsForOverwrite(new_entities, access_control.getStorageForRestore()->getStorageName());
}

void RestorerFromBackup::createAndCheckDatabases()
{
    Strings database_names;
    {
        std::lock_guard lock{mutex};
        database_names.reserve(database_infos.size());
        std::ranges::copy(database_infos | std::views::keys, std::back_inserter(database_names));
    }

    /// An `Overlay` database checks on creation that its sources exist, and they cannot be other `Overlay` databases,
    /// so the sources restored with it are created first.
    auto is_overlay = [&](const String & database_name)
    {
        std::lock_guard lock{mutex};
        const auto & create_query = database_infos.at(database_name).create_database_query;
        if (!create_query)
            return false;
        const auto & create = create_query->as<const ASTCreateQuery &>();
        return create.storage && create.storage->engine && create.storage->engine->name == "Overlay";
    };
    const auto overlays = std::ranges::partition(database_names, std::not_fn(is_overlay));

    for (const auto & database_name : std::ranges::subrange(database_names.begin(), overlays.begin()))
        createAndCheckDatabase(database_name);
    waitFutures();

    for (const auto & database_name : overlays)
        createAndCheckDatabase(database_name);
    waitFutures();
}

void RestorerFromBackup::createAndCheckDatabase(const String & database_name)
{
    schedule([this, database_name]() { createAndCheckDatabaseImpl(database_name); }, ThreadName::RESTORE_MAKE_DATABASE);
}

void RestorerFromBackup::createAndCheckDatabaseImpl(const String & database_name)
{
    checkIsQueryCancelled();

    /// Skip external database engines (e.g. MySQL, PostgreSQL, S3, DataLakeCatalog) when
    /// restore_replace_external_engines_to_null is set - there is no meaningful way to
    /// replace a database engine with Null, so we skip both creation and verification.
    {
        std::lock_guard lock{mutex};
        const String skipped_engine = getSkippedDatabaseEngine(database_infos.at(database_name).create_database_query, context);
        if (!skipped_engine.empty())
        {
            LOG_TRACE(log, "Skipping external database {} with engine {} because restore_replace_external_engines_to_null is set",
                backQuoteIfNeed(database_name), skipped_engine);
            skipped_databases.emplace(database_name);
            return;
        }
    }

    createDatabase(database_name);
    checkDatabase(database_name);
}

void RestorerFromBackup::createDatabase(const String & database_name) const
{
    try
    {
        boost::intrusive_ptr<ASTCreateQuery> create_database_query;
        {
            std::lock_guard lock{mutex};
            const auto & database_info = database_infos.at(database_name);

            /// Predefined databases always exist, we don't need to create them while restoring.
            if (database_info.is_predefined_database)
                return;

            /// In `must-exist` mode RESTORE does not create the database, and the backup may not even contain
            /// its definition (e.g. when restoring individual tables into an already-existing database), so there
            /// is nothing to check or create here.
            if (!database_info.create_database_query)
                return;

            create_database_query = boost::static_pointer_cast<ASTCreateQuery>(database_info.create_database_query->clone());
        }

        /// Restoring a MaterializedPostgreSQL database is not supported. Such a database replicates from the live
        /// PostgreSQL source (its startup schedules `tryStartSynchronization`), so restoring the backup snapshot
        /// on top of it would mix the snapshot with the current remote state. This is true whether RESTORE recreates
        /// the database or reuses an existing one (`create_database = 'must-exist'`), so this check must run before
        /// the `kMustExist` early return below: it makes the whole RESTORE fail during the `CREATING_DATABASES`
        /// stage, before any backed-up table data is inserted into a live `MaterializedPostgreSQL` database. Fail
        /// closed and direct the user to restore the data of individual tables instead - the data is still captured
        /// by the backup (see `StorageMaterializedPostgreSQL::backupData`). In a database backup each table's stored
        /// definition is already the synthetic nested `ReplacingMergeTree` (not the `MaterializedPostgreSQL` engine),
        /// so a table can be restored straight into a new, not-yet-existing table.
        {
            const auto * storage = create_database_query->storage;
            const String database_engine_name = storage && storage->engine ? storage->engine->name : "";
            if (database_engine_name == "MaterializedPostgreSQL")
                throw Exception(
                    ErrorCodes::CANNOT_RESTORE_DATABASE,
                    "Restoring a MaterializedPostgreSQL database ({}) is not supported, because the database "
                    "replicates from the live PostgreSQL source, so restoring the backup snapshot would mix it with "
                    "the current remote state. Restore the data of individual tables instead - each table's "
                    "definition in the backup is already a ReplacingMergeTree, so it can be restored into a new "
                    "table, e.g.: RESTORE TABLE <src_database>.<table> AS <database>.<new_table> FROM <backup> "
                    "SETTINGS allow_different_table_def = 1.",
                    backQuoteIfNeed(database_name));
        }

        /// In `must-exist` mode RESTORE does not create the database; it must already exist. We still had to run
        /// the MaterializedPostgreSQL check above before returning, to fail closed for an existing live target.
        if (restore_settings.create_database == RestoreDatabaseCreationMode::kMustExist)
            return;

        /// Generate a new UUID for a database.
        /// The generated UUID will be ignored if the database does not support UUIDs.
        restore_coordination->generateUUIDForTable(*create_database_query);

        /// Add the clause `IF NOT EXISTS` if that is specified in the restore settings.
        create_database_query->if_not_exists = (restore_settings.create_database == RestoreTableCreationMode::kCreateIfNotExists);

#if CLICKHOUSE_CLOUD
        bool shared_catalog  = SharedDatabaseCatalog::initialized();
        auto & create = create_database_query->as<ASTCreateQuery &>();
        auto engine_name = create.storage != nullptr && create.storage->engine != nullptr ? create.storage->engine->name : "";

        if (shared_catalog && (engine_name == "Replicated" || engine_name == "Atomic"))
        {
            auto engine = make_intrusive<ASTFunction>();

            engine->name = "Shared";
            engine->setNoEmptyArgs(true);

            create.storage->set(create.storage->engine, engine);
        }
        else if (!shared_catalog && engine_name == "Shared")
        {
            // Change engine to Replicated
            auto engine = makeASTFunction("Replicated",
                    make_intrusive<ASTLiteral>("/clickhouse/databases/{uuid}"),
                    make_intrusive<ASTLiteral>("{shard}"),
                    make_intrusive<ASTLiteral>("{replica}")
                );

            create.storage->set(create.storage->engine, engine);
        }
#endif

        LOG_TRACE(log, "Creating database {}: {}", backQuoteIfNeed(database_name), create_database_query->formatForLogging());

        /// Use the restore-owned `context` (a copy of the original query context made when the restore started),
        /// not the live query context: for a "RESTORE ASYNC" query the original query context may already be gone
        /// or concurrently mutated by its thread while we run here in the background.
        auto create_query_context = Context::createCopy(context);
        create_query_context->setSetting("allow_deprecated_database_ordinary", 1);

#if CLICKHOUSE_CLOUD
        if (shared_catalog && SharedDatabaseCatalog::instance().shouldRestoreDatabase(create_database_query))
        {
            SharedDatabaseCatalog::instance().createDatabaseRestoredFromBackup(
                database_name,
                create_database_query,
                create_query_context,
                restore_coordination,
                std::chrono::duration_cast<std::chrono::milliseconds>(create_table_timeout).count());

            return;
        }
#endif

        /// Execute CREATE DATABASE query.
        InterpreterCreateQuery interpreter{create_database_query, create_query_context};
        interpreter.setInternal(true);
        /// The `ON CLUSTER` path gets the same flag from `QueryFlags::distributed_backup_restore` in `DDLWorker`.
        interpreter.setIsRestoreFromBackup(true);
        interpreter.execute();
    }
    catch (Exception & e)
    {
        e.addMessage("While creating database {}", backQuoteIfNeed(database_name));
        throw;
    }
}

void RestorerFromBackup::checkDatabase(const String & database_name)
{
    try
    {
        /// We must be able to find the database now (either because it has been just created or because it existed before this RESTORE).
        DatabasePtr database = DatabaseCatalog::instance().getDatabase(database_name);

        ASTPtr database_def_from_backup;
        ASTPtr database_def_from_backup_with_disk;
        bool is_predefined_database = false;

        {
            std::lock_guard lock{mutex};
            auto & database_info = database_infos.at(database_name);
            database_info.database = database;
            database_def_from_backup = database_info.create_database_query;
            database_def_from_backup_with_disk = database_info.create_database_query_with_disk;
            is_predefined_database = database_info.is_predefined_database;
        }

        auto is_shared = [](ASTPtr ast) -> bool
        {
            auto create = ast->as<ASTCreateQuery &>();
            return create.storage && create.storage->engine && create.storage->engine->name == "Shared";
        };
        bool shared_migration = is_shared(database_def_from_backup) != is_shared(database->getCreateDatabaseQuery());

        /// Check that the database's definition is the same as expected.
        if (!restore_settings.allow_different_database_def && !is_predefined_database && !shared_migration)
        {
            ASTPtr existing_database_def = database->getCreateDatabaseQuery();
            if (!BackupUtils::compareRestoredDatabaseDef(
                    *existing_database_def, *database_def_from_backup, database_def_from_backup_with_disk.get(), context->getGlobalContext()))
            {
                throw Exception(
                    ErrorCodes::CANNOT_RESTORE_DATABASE,
                    "The database has a different definition: {} "
                    "comparing to its definition in the backup: {}",
                    existing_database_def->formatForErrorMessage(),
                    database_def_from_backup->formatForErrorMessage());
            }
        }
    }
    catch (Exception & e)
    {
        e.addMessage("While checking database {}", backQuoteIfNeed(database_name));
        throw;
    }
}

String RestorerFromBackup::findNamedCollectionsDataPathInBackup() const
{
    std::lock_guard lock{mutex};
    for (const auto & [table_name, table_info] : table_infos)
    {
        if (isSystemNamedCollectionsTableName(table_name) && table_info.has_data)
        {
            if (table_info.partitions)
                throw Exception(
                    ErrorCodes::CANNOT_RESTORE_TABLE,
                    "Cannot restore the `system.named_collections` table with a PARTITIONS clause: "
                    "it doesn't support partitions");

            return table_info.data_path_in_backup;
        }
    }
    return {};
}

void RestorerFromBackup::registerNamedCollectionsForRestore()
{
    /// The initiating host of a RESTORE ON CLUSTER query checks access rights through a restorer
    /// without a coordination (see BackupsWorker) and restores nothing, so it registers nothing.
    if (!restore_coordination || !restore_settings.shouldRestoreNamedCollections())
        return;

    String data_path_in_backup = findNamedCollectionsDataPathInBackup();
    if (data_path_in_backup.empty())
        return;

    DB::registerNamedCollectionsDirForRestore(*this, data_path_in_backup);
}

void RestorerFromBackup::registerSQLDefinedHandlersForRestore()
{
    /// The initiating host of a RESTORE ON CLUSTER query checks access rights through a restorer
    /// without a coordination (see BackupsWorker) and restores nothing, so it registers nothing.
    if (!restore_coordination || !restore_settings.shouldRestoreTableData())
        return;

    String data_path_in_backup;
    {
        std::lock_guard lock{mutex};
        for (const auto & [table_name, table_info] : table_infos)
        {
            if (isSystemHandlersTableName(table_name) && table_info.has_data)
            {
                data_path_in_backup = table_info.data_path_in_backup;
                break;
            }
        }
    }

    if (data_path_in_backup.empty())
        return;

    DB::registerSQLDefinedHandlersDirForRestore(*this, data_path_in_backup);
}

void RestorerFromBackup::restoreNamedCollections()
{
    if (!restore_settings.shouldRestoreNamedCollections())
        return;

    /// The data path is empty when this host's part of the backup holds no named collections, but
    /// a host sharing a replicated storage with this one may still restore the collections of its
    /// own part, and then this host has to reload them after the stage barrier; the return value
    /// covers both.
    named_collections_restored = DB::restoreNamedCollections(*this, findNamedCollectionsDataPathInBackup());
}

void RestorerFromBackup::applyCustomStoragePolicy(ASTPtr query_ptr)
{
    constexpr auto setting_name = "storage_policy";
    if (query_ptr && restore_settings.storage_policy.has_value())
    {
        auto & create_query = query_ptr->as<ASTCreateQuery &>();

        /// A materialized view with an inner table keeps its engine (and thus its `storage_policy` setting)
        /// in the target definition rather than in `storage`, so we have to look there too.
        ASTStorage * storage = create_query.storage;
        if (!storage && create_query.is_materialized_view_with_inner_table())
            storage = create_query.getTargetInnerEngine(ViewTarget::To);

        if (storage && storage->settings)
        {
            if (restore_settings.storage_policy.value().empty())
                /// it has been set to "" deliberately, so the source storage policy is erased
                storage->settings->changes.removeSetting(setting_name); // NOLINT
            else
                /// it has been set to a custom value, so it either overwrites the existing value or is added as a new one
                storage->settings->changes.setSetting(setting_name, restore_settings.storage_policy.value());
        }
    }
}

void RestorerFromBackup::removeUnresolvedDependencies()
{
    std::lock_guard lock{mutex};

    auto need_exclude_dependency = [&](const StorageID & table_id) TSA_REQUIRES(mutex) -> bool {
        /// Table will be restored.
        if (table_infos.contains(table_id.getQualifiedName()))
            return false;

        /// Only a database with its own tables answers from memory. Any other one resolves a name on access, and checking
        /// it reaches the data (a path, a remote server), which can be unavailable or not allowed.
        auto database = DatabaseCatalog::instance().tryGetDatabase(table_id.database_name);
        const auto * database_with_own_tables = dynamic_cast<const DatabaseWithOwnTablesBase *>(database.get());
        if (!database || (database_with_own_tables && !database_with_own_tables->isTableExist(table_id.table_name, context)))
        {
            LOG_WARNING(
                log,
                "Tables {} in backup depend on {}, but seems like {} is not in the backup and does not exist. "
                "Will try to ignore that and restore tables",
                fmt::join(tables_dependencies.getDependents(table_id), ", "),
                table_id,
                table_id);
        }

        size_t num_dependencies = 0;
        size_t num_dependents = 0;
        tables_dependencies.getNumberOfAdjacents(table_id, num_dependencies, num_dependents);
        if (num_dependencies || !num_dependents)
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Table {} in backup doesn't have dependencies and dependent tables as it expected to. It's a bug",
                table_id);

        LOG_TRACE(log, "Excluding dependency {}", table_id.getQualifiedName().getFullName());
        return true; /// Exclude this dependency.
    };

    tables_dependencies.removeTablesIf(need_exclude_dependency); // NOLINT

    if (tables_dependencies.getNumberOfTables() != table_infos.size())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Number of tables to be restored is not as expected. It's a bug");

    if (tables_dependencies.hasCyclicDependencies())
    {
        LOG_WARNING(
            log,
            "Tables {} in backup have cyclic dependencies: {}. Will try to ignore that and restore tables",
            fmt::join(tables_dependencies.getTablesWithCyclicDependencies(), ", "),
            tables_dependencies.describeCyclicDependencies());
    }
}

void RestorerFromBackup::createAndCheckTables()
{
    /// We need to create tables considering their dependencies.
    std::vector<std::vector<StorageID>> tables_to_create;
    {
        std::lock_guard lock{mutex};
        tables_dependencies.log();
        tables_to_create = tables_dependencies.getTablesSplitByDependencyLevel();
    }

    for (const auto & table_ids : tables_to_create)
        createAndCheckTablesWithSameDependencyLevel(table_ids);
}

void RestorerFromBackup::createAndCheckTablesWithSameDependencyLevel(const std::vector<StorageID> & table_ids)
{
    for (const auto & table_id : table_ids)
        createAndCheckTable(table_id.getQualifiedName());
    waitFutures();
}

void RestorerFromBackup::createAndCheckTable(const QualifiedTableName & table_name)
{
    schedule(
        [this, table_name]() { createAndCheckTableImpl(table_name); },
        ThreadName::RESTORE_MAKE_TABLE);
}

void RestorerFromBackup::createAndCheckTableImpl(const QualifiedTableName & table_name)
{
    checkIsQueryCancelled();

    /// Skip tables belonging to databases that were skipped during restore
    /// (external database engines when restore_replace_external_engines_to_null is set).
    {
        std::lock_guard lock{mutex};
        if (skipped_databases.contains(table_name.database))
        {
            LOG_TRACE(log, "Skipping table {}.{} because its database was skipped",
                backQuoteIfNeed(table_name.database), backQuoteIfNeed(table_name.table));
            return;
        }
    }

    createTable(table_name);
    checkTable(table_name);
}

void RestorerFromBackup::createTable(const QualifiedTableName & table_name)
{
    try
    {
        if (restore_settings.create_table == RestoreTableCreationMode::kMustExist)
            return;

        boost::intrusive_ptr<ASTCreateQuery> create_table_query;
        DatabasePtr database;
#if CLICKHOUSE_CLOUD
        String data_path_in_backup;
        std::optional<ASTs> partitions;
#endif

        {
            std::lock_guard lock{mutex};
            const auto & table_info = table_infos.at(table_name);

            /// Predefined tables always exist, we don't need to create them while restoring.
            if (table_info.is_predefined_table)
                return;

            create_table_query = boost::static_pointer_cast<ASTCreateQuery>(table_info.create_table_query->clone());
            database = table_info.database;
#if CLICKHOUSE_CLOUD
            data_path_in_backup = table_info.data_path_in_backup;
            partitions = table_info.partitions;
#endif
        }

#if CLICKHOUSE_CLOUD
        /// Capture the source table's UUID before it is overwritten below; a mounted table needs it to
        /// scope its restore revalidation to the source table's per-part locks.
        String source_table_uuid;
        if (create_table_query->has_uuid)
            source_table_uuid = toString(create_table_query->uuid);

        /// For a lightweight restore, resolve the mount provenance to be persisted when the table is
        /// created (handed to the storage via the create-query context below).
        auto snapshot_mount_provenance = computeSnapshotMountProvenance(
            restore_settings, backup, backup_info_for_restore, context, *create_table_query, data_path_in_backup, source_table_uuid);

        /// Partition-filtered mount restore is unimplemented: provenance is persisted in the table-creation
        /// multi-op, before the PARTITIONS filter runs in the data phase, so a no-match would strand an empty
        /// mounted table that reopens an unpinned source. Reject up front, before any table is created.
        if (snapshot_mount_provenance && partitions && !partitions->empty())
            throw Exception(
                ErrorCodes::CANNOT_RESTORE_TABLE,
                "mount_readonly_parts_from_snapshot does not support a PARTITIONS filter. Restore the whole table "
                "as a mount, or restore the selected partitions without mount_readonly_parts_from_snapshot.");
#endif

        /// Without the data the table has nothing to find on the storage, so it is restored as an ordinary empty table,
        /// with a new UUID: keeping the UUID would show all the data of the storage in a `structure_only` restore.
        if (create_table_query->uuid != UUIDHelpers::Nil && restore_settings.shouldRestoreTableData()
            && BackupUtils::isCreatedOnBackupMetadataOnlyStoragePolicy(*create_table_query, context))
        {
            /// The table finds its data on the storage under a path derived from its UUID, so it keeps its UUID from the backup.
            /// The other table can be in any database, so its name is not shown: the user may not be allowed to see it.
            auto existing_table = DatabaseCatalog::instance().tryGetByUUID(create_table_query->uuid).second;
            if (existing_table)
            {
                auto existing_table_id = existing_table->getStorageID();
                if (existing_table_id.database_name != table_name.database || existing_table_id.table_name != table_name.table)
                    throw Exception(
                        ErrorCodes::CANNOT_RESTORE_TABLE,
                        "Cannot restore {}: it is on a storage policy marked backup_metadata_only, so it keeps its UUID {} from "
                        "the backup to find its data on the storage, but another table already has this UUID",
                        tableNameWithTypeToString(table_name.database, table_name.table, false),
                        toString(create_table_query->uuid));
            }
        }
        else
        {
            /// Generate a new UUID for a table (the same table on different hosts must use the same UUID, `restore_coordination` will make it so).
            /// The generated UUID will be ignored if the database does not support UUIDs.
            restore_coordination->generateUUIDForTable(*create_table_query);
        }

        /// Add the clause `IF NOT EXISTS` if that is specified in the restore settings.
        create_table_query->if_not_exists = (restore_settings.create_table == RestoreTableCreationMode::kCreateIfNotExists);

        if (context->getSettingsRef()[Setting::restore_replicated_merge_tree_to_shared_merge_tree])
        {
            LOG_INFO(log, "`restore_replicated_merge_tree_to_shared_merge_tree` enabled, will try to replace Replicated engine with Shared");
            ASTStorage * storage = create_table_query->storage;
            if (storage != nullptr && storage->engine != nullptr)
                boost::replace_first(storage->engine->name, "Replicated", "Shared");
            else if (create_table_query->is_materialized_view_with_inner_table())
            {
                storage = create_table_query->targets->getInnerEngine(ViewTarget::To);
                if (storage != nullptr && storage->engine != nullptr)
                    boost::replace_first(storage->engine->name, "Replicated", "Shared");
            }
        }

        LOG_TRACE(
            log,
            "Creating {}: {}",
            BackupMetadataFinder::tableNameWithTypeToString(table_name.database, table_name.table, false),
            create_table_query->formatForLogging());

        if (!database)
        {
            /// The database containing this table is expected to exist already
            /// (either because it was created by the same RESTORE or because it existed before this RESTORE).
            database = DatabaseCatalog::instance().getDatabase(table_name.database);
            std::lock_guard lock{mutex};
            auto & table_info = table_infos.at(table_name);
            if (!table_info.database)
                table_info.database = database;
        }

        /// Use the restore-owned `context` (a copy of the original query context made when the restore started),
        /// not the live query context: for a "RESTORE ASYNC" query the original query context may already be gone
        /// or concurrently mutated by its thread while we run here in the background.
        auto create_query_context = Context::createCopy(context);
        create_query_context->setSetting("database_replicated_allow_explicit_uuid", 3);
        create_query_context->setSetting("database_replicated_allow_replicated_engine_arguments", 3);
        create_query_context->setSetting("allow_suspicious_aggregate_function_version_0", 1);

        /// Creating of replicated tables may need retries.
        create_query_context->setSetting("keeper_max_retries", zookeeper_retries_info.max_retries);
        create_query_context->setSetting("keeper_initial_backoff_ms", zookeeper_retries_info.initial_backoff_ms);
        create_query_context->setSetting("keeper_max_backoff_ms", zookeeper_retries_info.max_backoff_ms);

        create_query_context->setUnderRestore(true);
#if CLICKHOUSE_CLOUD
        create_query_context->setSnapshotMountProvenanceToPersist(snapshot_mount_provenance);
#endif

        /// Execute CREATE TABLE query (we call IDatabase::createTableRestoredFromBackup() to allow the database to do some
        /// database-specific things).
        database->createTableRestoredFromBackup(
            create_table_query,
            create_query_context,
            restore_coordination,
            std::chrono::duration_cast<std::chrono::milliseconds>(create_table_timeout).count());
    }
    catch (Exception & e)
    {
        e.addMessage("While creating {}", tableNameWithTypeToString(table_name.database, table_name.table, false));
        throw;
    }
}

void RestorerFromBackup::checkTable(const QualifiedTableName & table_name)
{
    try
    {
        auto resolved_id = (table_name.database == DatabaseCatalog::TEMPORARY_DATABASE)
            ? context->resolveStorageID(StorageID{"", table_name.table}, Context::ResolveExternal)
            : context->resolveStorageID(StorageID{table_name.database, table_name.table}, Context::ResolveGlobal);

        DatabasePtr database;

        {
            std::lock_guard lock{mutex};
            const auto & table_info = table_infos.at(table_name);
            database = table_info.database;
        }

        if (!database)
            database = DatabaseCatalog::instance().getDatabase(table_name.database);

        /// We must be able to find the database now (either because it has been just created or because it existed before this RESTORE).
        StoragePtr storage = database->getTable(resolved_id.table_name, context);

        /// We will keep the table lock until this RESTORE finishes.
        auto table_lock = storage->lockForShare(context->getInitialQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout]);

        ASTPtr table_def_from_backup;
        bool is_predefined_table = false;
        bool has_data = false;
        String data_path_in_backup;

        {
            std::lock_guard lock{mutex};
            auto & table_info = table_infos.at(table_name);
            if (!table_info.database)
                table_info.database = database;
            table_info.storage = storage;
            table_info.table_lock = table_lock;
            table_def_from_backup = table_info.create_table_query;
            is_predefined_table = table_info.is_predefined_table;
            has_data = table_info.has_data;
            data_path_in_backup = table_info.data_path_in_backup;
        }

        if (!restore_settings.allow_different_table_def && !is_predefined_table &&
            !context->getSettingsRef()[Setting::restore_replicated_merge_tree_to_shared_merge_tree])
        {
            ASTPtr existing_table_def = database->getCreateTableQuery(resolved_id.table_name, context);
            if (!BackupUtils::compareRestoredTableDef(*existing_table_def, *table_def_from_backup, context->getGlobalContext(), context->getUserName()))
            {
                throw Exception(
                    ErrorCodes::CANNOT_RESTORE_TABLE,
                    "The table has a different definition: {} "
                    "comparing to its definition in the backup: {}",
                    existing_table_def->formatForErrorMessage(),
                    table_def_from_backup->formatForErrorMessage());
            }

            std::lock_guard lock{mutex};
            tables_with_same_definition.insert(storage.get());
        }
        else if (!is_predefined_table && has_data && restore_settings.shouldRestoreTableData())
        {
            checkSimpleAggregateFunctionsAsInBackup(
                storage, table_def_from_backup->as<const ASTCreateQuery &>(), *backup, data_path_in_backup, context);
        }
    }
    catch (Exception & e)
    {
        e.addMessage("While checking {}", tableNameWithTypeToString(table_name.database, table_name.table, false));
        throw;
    }
}

bool RestorerFromBackup::isTableDefinitionSameAsInBackup(const IStorage & storage) const
{
    std::lock_guard lock{mutex};
    return tables_with_same_definition.contains(&storage);
}

void RestorerFromBackup::insertDataToTables()
{
    std::vector<QualifiedTableName> table_names;
    {
        std::lock_guard lock{mutex};
        table_names.reserve(table_infos.size());
        std::ranges::copy(table_infos | std::views::keys, std::back_inserter(table_names));
    }

    for (const auto & table_name : table_names)
        insertDataToTable(table_name);

    waitFutures();
}

void RestorerFromBackup::insertDataToTable(const QualifiedTableName & table_name)
{
    if (isSystemAccessTableName(table_name))
    {
        if (!restore_settings.shouldRestoreAccessEntities())
            return;
    }
    else if (isSystemFunctionsTableName(table_name))
    {
        if (!restore_settings.shouldRestoreFunctions())
            return;
    }
    else if (isSystemNamedCollectionsTableName(table_name))
    {
        /// Named collections were already restored before the databases and tables were created
        /// (see restoreNamedCollections), don't restore them twice.
        return;
    }
    else if (!restore_settings.shouldRestoreTableData())
    {
        return;
    }

    {
        std::lock_guard lock{mutex};
        if (skipped_databases.contains(table_name.database))
            return;
    }

    StoragePtr storage;
    String data_path_in_backup;
    std::optional<ASTs> partitions;
    ASTPtr create_table_query_from_backup;
    {
        std::lock_guard lock{mutex};
        auto & table_info = table_infos.at(table_name);
        storage = table_info.storage;
        data_path_in_backup = table_info.data_path_in_backup;
        partitions = table_info.partitions;
        create_table_query_from_backup = table_info.create_table_query;
    }

    if (BackupUtils::isDataOnBackupMetadataOnlyStoragePolicy(storage, context))
    {
        skipTableDataOnBackupMetadataOnlyStoragePolicy(table_name, storage, partitions, create_table_query_from_backup);
        return;
    }

    schedule(
        [this, table_name, storage, data_path_in_backup, partitions]() { insertDataToTableImpl(table_name, storage, data_path_in_backup, partitions); },
        ThreadName::RESTORE_TABLE_DATA);
}

void RestorerFromBackup::skipTableDataOnBackupMetadataOnlyStoragePolicy(
    const QualifiedTableName & table_name, const StoragePtr & storage, const std::optional<ASTs> & partitions, const ASTPtr & create_table_query_from_backup) const
{
    if (partitions)
        throw Exception(
            ErrorCodes::CANNOT_RESTORE_TABLE,
            "Cannot restore specific partitions of {}: it is on a storage policy marked backup_metadata_only, so it shows "
            "all the data of its storage and the partition filter cannot be applied",
            tableNameWithTypeToString(table_name.database, table_name.table, false));

    /// The table must have its UUID from the backup, under which the storage keeps the data. This catches what `createTable`
    /// doesn't, e.g. an existing table with `create_table = 'must-exist'`, or a database without UUIDs.
    const auto * create_query = create_table_query_from_backup ? create_table_query_from_backup->as<ASTCreateQuery>() : nullptr;
    if (!create_query)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The backup has no definition of {}", tableNameWithTypeToString(table_name.database, table_name.table, false));

    const UUID uuid = storage->getStorageID().uuid;
    const UUID uuid_in_backup = create_query->uuid;
    if (uuid == UUIDHelpers::Nil || uuid_in_backup == UUIDHelpers::Nil)
        throw Exception(
            ErrorCodes::CANNOT_RESTORE_TABLE,
            "Cannot restore {}: it is on a storage policy marked backup_metadata_only, so its data is not restored and it "
            "must have its UUID from the backup to find the data on the storage, but {}",
            tableNameWithTypeToString(table_name.database, table_name.table, false),
            uuid == UUIDHelpers::Nil ? "its database doesn't give tables UUIDs" : "the backup records no UUID for it");

    if (uuid != uuid_in_backup)
        throw Exception(
            ErrorCodes::CANNOT_RESTORE_TABLE,
            "Cannot restore {}: it is on a storage policy marked backup_metadata_only, so its data is not restored and it "
            "must have its UUID from the backup to find the data on the storage, but the table with UUID {} in the backup "
            "has UUID {}",
            tableNameWithTypeToString(table_name.database, table_name.table, false),
            toString(uuid_in_backup),
            toString(uuid));

    LOG_INFO(log, "Not restoring the data of {}: it is on a storage policy marked backup_metadata_only",
        tableNameWithTypeToString(table_name.database, table_name.table, false));
}

void RestorerFromBackup::insertDataToTableImpl(const QualifiedTableName & table_name, StoragePtr storage, const String & data_path_in_backup, const std::optional<ASTs> & partitions)
{
    try
    {
        if (partitions && !storage->supportsBackupPartition())
        {
            throw Exception(
                ErrorCodes::CANNOT_RESTORE_TABLE,
                "Table engine {} doesn't support partitions",
                storage->getName());
        }
        storage->restoreDataFromBackup(*this, data_path_in_backup, partitions);
    }
    catch (Exception & e)
    {
        e.addMessage("While restoring data of {}", tableNameWithTypeToString(table_name.database, table_name.table, false));
        throw;
    }
}

void RestorerFromBackup::addDataRestoreTask(DataRestoreTask && new_task)
{
    if (current_stage != Stage::INSERTING_DATA_TO_TABLES)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Adding of data-restoring tasks is not allowed");

    std::lock_guard lock{mutex};
    data_restore_tasks.push_back(std::move(new_task));
}

void RestorerFromBackup::runDataRestoreTasks()
{
    /// Every earlier stage has joined its own tasks, so this is the first point where a test can
    /// arm a fail point and be sure the next task to reach it is one of several concurrent ones.
    FailPointInjection::pauseFailPoint(FailPoints::restore_pause_before_data_restore_tasks);

    /// Iterations are required here because data restore tasks are allowed to call addDataRestoreTask() and add other data restore tasks.
    for (;;)
    {
        std::vector<DataRestoreTask> tasks_to_run;
        {
            std::lock_guard lock{mutex};
            std::swap(tasks_to_run, data_restore_tasks);
        }

        if (tasks_to_run.empty())
            break;

        for (auto & task : tasks_to_run)
            schedule(std::move(task), ThreadName::RESTORE_TABLE_TASK);

        waitFutures();
    }
}

void RestorerFromBackup::finalizeTables()
{
    std::vector<StoragePtr> tables;
    {
        std::lock_guard lock{mutex};
        tables.reserve(table_infos.size());
        for (const auto & [table_name, info] : table_infos)
        {
            if (!skipped_databases.contains(table_name.database) && info.storage)
                tables.push_back(info.storage);
        }
    }

    for (const auto & storage : tables)
        storage->finalizeRestoreFromBackup();
}

void RestorerFromBackup::throwTableIsNotEmpty(const StorageID & storage_id)
{
    throw Exception(
        ErrorCodes::CANNOT_RESTORE_TABLE,
        "Cannot restore the table {} because it already contains some data. You can set structure_only=true, "
        "restore_table_data=false or allow_non_empty_tables=true to overcome that in the way you want",
        storage_id.getFullTableName());
}
}
