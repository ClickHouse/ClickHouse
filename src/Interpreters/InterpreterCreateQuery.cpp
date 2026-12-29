#include <array>
#include <base/pathToString.h>
#include <memory>

#include <filesystem>
#include <unordered_set>

#include <Access/AccessControl.h>
#include <Access/Common/RowPolicyDefs.h>
#include <Access/ContextAccess.h>
#include <Access/EnabledRowPolicies.h>
#include <Access/User.h>
#include <Disks/DiskFromAST.h>

#include <Core/Settings.h>
#include <Core/QualifiedTableName.h>
#include <Interpreters/InterpreterAlterQuery.h>
#include <Parsers/ASTOrderByElement.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Parsers/ASTPartition.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTViewTargets.h>
#include <Interpreters/getNamedCollectionsOfQuery.h>
#include <Parsers/Prometheus/CreateQueryTimeSeriesSettings.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Parsers/stripQuerySettings.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <Common/FailPoint.h>
#include <Common/PoolId.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/atomicRename.h>
#include <Common/checkStackSize.h>
#include <Common/filesystemHelpers.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <Common/typeid_cast.h>

#include <Core/Defines.h>
#include <Core/SettingsEnums.h>
#include <Core/ServerSettings.h>
#include <Core/UUID.h>

#include <IO/WriteHelpers.h>

#include <Parsers/ASTAsterisk.h>
#include <Parsers/ASTCodecDeclaration.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTColumnsMatcher.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTCreateSQLFunctionQuery.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTDictionaryAttributeDeclaration.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTFunctionWithKeyValueArguments.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTQualifiedAsterisk.h>
#include <Parsers/ASTSelectIntersectExceptQuery.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ExpressionListParsers.h>
#include <Parsers/parseQuery.h>

#include <Storages/MaterializedView/RefreshSet.h>
#include <Storages/MaterializedView/RefreshTask.h>
#include <Storages/IndicesDescription.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageDictionary.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StreamingSQLSecurity.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/SubcolumnCodecs.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageJoin.h>
#include <Storages/StorageSet.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/TimeSeries/normalizeTimeSeriesDefinition.h>

#include <Interpreters/Context.h>
#include <Interpreters/CreateQueryUUIDs.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/executeQuery.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Interpreters/misc.h>
#include <Analyzer/Resolve/FunctionCompositionRewrite.h>
#include <Interpreters/QueryConstructionSettings.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/replaceLegacyToTime.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/InterpreterRenameQuery.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Interpreters/TemporaryReplaceTableName.h>

#include <Access/Common/AccessRightsElement.h>

#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/dataTypeToAST.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/Serializations/SerializationQuantizedVector.h>
#include <DataTypes/hasNullable.h>

#include <Databases/DatabaseBackup.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/DatabaseOrdinary.h>
#include <Databases/TablesLoader.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/NormalizeAndEvaluateConstantsVisitor.h>

#include <Dictionaries/getDictionaryConfigurationFromAST.h>

#include <Compression/CompressionFactory.h>

#include <Interpreters/InterpreterDropQuery.h>
#include <Interpreters/MutationsInterpreter.h>
#include <Interpreters/QueryLog.h>
#include <Interpreters/QueryMetadataCache.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Interpreters/ApplyWithSubqueryVisitor.h>

#include <TableFunctions/TableFunctionFactory.h>
#include <WindowFunctions/WindowFunctionFactory.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Functions/FunctionFactory.h>
#include <Functions/UserDefined/UserDefinedExecutableFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>

#include "config.h"


namespace CurrentMetrics
{
    extern const Metric AttachedTable;
    extern const Metric AttachedReplicatedTable;
    extern const Metric AttachedDictionary;
    extern const Metric AttachedView;
}

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 max_expanded_ast_elements;
    extern const SettingsBool enable_xgboost;
    extern const SettingsBool allow_default_expressions_that_always_fail;
    extern const SettingsBool enable_database_materialized_postgresql;
    extern const SettingsBool enable_full_text_index;
    extern const SettingsBool enable_subcolumn_codecs;
    extern const SettingsBool allow_statistics;
    extern const SettingsBool allow_materialized_view_with_bad_select;
    extern const SettingsBool allow_reserved_column_names;
    extern const SettingsBool cloud_mode;
    extern const SettingsBool compatibility_ignore_collation_in_create_table;
    extern const SettingsBool compatibility_ignore_auto_increment_in_create_table;
    extern const SettingsBool create_if_not_exists;
    extern const SettingsFloat create_replicated_merge_tree_fault_injection_probability;
    extern const SettingsBool database_atomic_wait_for_drop_and_detach_synchronously;
    extern const SettingsUInt64 database_replicated_allow_explicit_uuid;
    extern const SettingsBool database_replicated_allow_heavy_create;
    extern const SettingsBool database_replicated_allow_only_replicated_engine;
    extern const SettingsBool data_type_default_nullable;
    extern const SettingsSQLSecurityType default_materialized_view_sql_security;
    extern const SettingsSQLSecurityType default_streaming_table_sql_security;
    extern const SettingsSQLSecurityType default_normal_view_sql_security;
    extern const SettingsDefaultTableEngine default_table_engine;
    extern const SettingsDefaultTableEngine default_temporary_table_engine;
    extern const SettingsString default_view_definer;
    extern const SettingsBool flatten_nested;
    extern const SettingsBool force_primary_key_reverse_order;
    extern const SettingsBool fsync_metadata;
    extern const SettingsBool insert_allow_materialized_columns;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsBool materialized_views_populate_atomically;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_temporary_tables;
    extern const SettingsBool restore_replace_external_engines_to_null;
    extern const SettingsBool restore_replace_external_table_functions_to_null;
    extern const SettingsBool restore_replace_external_dictionary_source_to_null;
    extern const SettingsBool stop_refreshable_materialized_views_on_startup;
    extern const SettingsBool use_legacy_to_time;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool enable_block_number_column;
    extern const MergeTreeSettingsBool enable_block_offset_column;
    extern const MergeTreeSettingsFloat ratio_of_defaults_for_sparse_serialization;
}

namespace ServerSetting
{
    extern const ServerSettingsBool ignore_empty_sql_security_in_create_view_query;
    extern const ServerSettingsBool apply_default_sql_security_to_streaming_tables;
    extern const ServerSettingsBool create_table_as_table_function_with_engine;
}

namespace FailPoints
{
    extern const char create_or_replace_before_rename[];
    extern const char atomic_populate_fail_before_subscription[];
    extern const char atomic_populate_pause_before_subscription[];
    extern const char atomic_populate_pause_after_view_publication[];
    extern const char atomic_populate_pause_before_source_guard[];
    extern const char atomic_populate_pause_before_population[];
    extern const char attach_from_path_pause_before_relocation[];
}

namespace ErrorCodes
{
    extern const int TABLE_ALREADY_EXISTS;
    extern const int UNKNOWN_TABLE;
    extern const int DICTIONARY_ALREADY_EXISTS;
    extern const int EMPTY_LIST_OF_COLUMNS_PASSED;
    extern const int INCORRECT_QUERY;
    extern const int UNKNOWN_DATABASE_ENGINE;
    extern const int DUPLICATE_COLUMN;
    extern const int DATABASE_ALREADY_EXISTS;
    extern const int BAD_ARGUMENTS;
    extern const int BAD_DATABASE_FOR_TEMPORARY_TABLE;
    extern const int ILLEGAL_SYNTAX_FOR_DATA_TYPE;
    extern const int ILLEGAL_COLUMN;
    extern const int ILLEGAL_INDEX;
    extern const int LOGICAL_ERROR;
    extern const int UNKNOWN_DATABASE;
    extern const int PATH_ACCESS_DENIED;
    extern const int ACCESS_DENIED;
    extern const int NOT_IMPLEMENTED;
    extern const int ENGINE_REQUIRED;
    extern const int UNKNOWN_STORAGE;
    extern const int SYNTAX_ERROR;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TOO_MANY_TABLES;
    extern const int TOO_MANY_DATABASES;
    extern const int THERE_IS_NO_COLUMN;
    extern const int CANNOT_RESTORE_TABLE;
    extern const int FAULT_INJECTED;
    extern const int THERE_IS_NO_DEFAULT_VALUE;
}

namespace fs = std::filesystem;

namespace
{


/// How many tables a single `CREATE` adds to the database. Usually one, but the engines with
/// hidden inner tables (`MaterializedView`, `TimeSeries`) issue nested internal `CREATE`s from
/// their constructors, before the outer object itself is attached. The whole group must be
/// accounted for in the `max_tables` check at once: otherwise the inner tables are created first
/// and the outer attach is then rejected by the quota, leaving them behind.
size_t getNumberOfTablesToCreate(const ASTCreateQuery & create, LoadingStrictnessLevel mode)
{
    /// On `ATTACH` the inner tables already exist and are attached by their own queries.
    if (expectsExistingState(mode))
        return 1;

    size_t result = 1;

    if (create.is_materialized_view_with_inner_table())
        ++result;

    if (create.is_time_series_table)
    {
        /// The query must be already normalized here (see getTablePropertiesAndNormalizeCreateQuery).
        chassert(hasExplicitTimeSeriesVersion(create));
        result += countTimeSeriesInnerTables(create);
    }

    return result;
}

/// An unknown engine and arguments of an engine that takes none are reported by `DatabaseFactory`.
void checkDatabaseEngineArgumentsAreDeterministic(const ASTFunction & engine, const ContextPtr & context)
{
    const auto * features = DatabaseFactory::instance().tryGetDatabaseEngineFeatures(engine.name);
    if (features && features->supports_arguments)
        checkEngineArgumentsAreDeterministic(engine, "database engine", "database", /* is_expression_argument = */ nullptr, context);
}

/// An unknown table function is reported when the function is parsed.
void checkTableFunctionArgumentsAreDeterministic(const ASTFunction & function, const ContextPtr & context)
{
    if (const auto properties = TableFunctionFactory::instance().tryGetProperties(function.name))
        checkEngineArgumentsAreDeterministic(function, "table function", "table", properties->is_expression_argument_fn, context);
}

/// Whether `path` is a directory without data: it holds only directories and a top-level `format_version.txt`,
/// which is all a MergeTree, Log, Set or Join table writes on `CREATE` before its first insert.
bool holdsNoTableData(const fs::path & path)
{
    std::error_code ec;
    if (!fs::is_directory(fs::symlink_status(path, ec)))
        return false;
    for (fs::recursive_directory_iterator it(path, ec); !ec && it != fs::recursive_directory_iterator(); it.increment(ec))
    {
        const auto status = it->symlink_status(ec);
        if (ec)
            return false;
        if (fs::is_directory(status))
            continue;
        if (it.depth() == 0 && fs::is_regular_file(status) && it->path().filename() == MergeTreeData::FORMAT_VERSION_FILE_NAME)
            continue;
        return false;
    }
    return !ec;
}

}

InterpreterCreateQuery::InterpreterCreateQuery(const ASTPtr & query_ptr_, ContextMutablePtr context_)
    : WithMutableContext(context_), query_ptr(query_ptr_)
{
}


BlockIO InterpreterCreateQuery::createDatabase(ASTCreateQuery & create)
{
    auto component_guard = Coordination::setCurrentComponent("InterpreterCreateQuery::createDatabase");
    String database_name = create.getDatabase();

    auto guard = DatabaseCatalog::instance().getDDLGuard(database_name, "", nullptr);

    /// Database can be created before or it can be created concurrently in another thread, while we were waiting in DDLGuard
    if (DatabaseCatalog::instance().isDatabaseExist(database_name))
    {
        if (create.if_not_exists)
            return {};
        throw Exception(ErrorCodes::DATABASE_ALREADY_EXISTS, "Database {} already exists.", database_name);
    }

    auto db_num_limit = getContext()->getGlobalContext()->getMaxDatabaseNumToThrow();
    if (db_num_limit > 0 && !internal)
    {
        size_t db_count = DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = true, .with_remote_databases = true}).size();
        std::initializer_list<std::string_view> system_databases =
        {
            DatabaseCatalog::TEMPORARY_DATABASE,
            DatabaseCatalog::SYSTEM_DATABASE,
            DatabaseCatalog::INFORMATION_SCHEMA,
            DatabaseCatalog::INFORMATION_SCHEMA_UPPERCASE,
        };

        for (const auto & system_database : system_databases)
        {
            if (db_count > 0 && DatabaseCatalog::instance().isDatabaseExist(system_database))
                --db_count;
        }

        if (db_count >= db_num_limit)
            throw Exception(ErrorCodes::TOO_MANY_DATABASES,
                            "Too many databases. "
                            "The limit (server configuration parameter `max_database_num_to_throw`) is set to {}, the current number of databases is {}",
                            db_num_limit, db_count);
    }

    auto default_db_disk = getContext()->getDatabaseDisk();

    /// Will write file with database metadata, if needed.
    default_db_disk->createDirectories(pathToGenericString(DatabaseCatalog::getMetadataDirPath()));
    auto metadata_file_path = DatabaseCatalog::getMetadataFilePath(database_name);
    auto metadata_tmp_file_path = DatabaseCatalog::getMetadataTmpFilePath(database_name);

    /// A storage node with nothing left in it is the same as no storage node at all: it is what remains
    /// of a `SETTINGS` clause written without an `ENGINE` after `applySettingsFromQuery` hoisted every
    /// one of its settings onto the query context.
    const bool has_storage_definition = create.storage && !create.storage->isEmpty();

    fs::path metadata_path;
    if (!has_storage_definition && create.attach)
    {
        if (!default_db_disk->existsFile(pathToGenericString(metadata_file_path)))
            throw Exception(ErrorCodes::UNKNOWN_DATABASE_ENGINE, "Database engine must be specified for ATTACH DATABASE query");
        /// Short syntax: try read database definition from file
        auto ast = DatabaseOnDisk::parseQueryFromMetadata(nullptr, getContext(), default_db_disk, pathToGenericString(metadata_file_path));
        create = ast->as<ASTCreateQuery &>();
        if (create.table || !create.storage)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Metadata file {} contains incorrect CREATE DATABASE query", metadata_file_path.string());
        create.attach = true;
        create.attach_short_syntax = true;
        create.setDatabase(database_name);
        getContext()->addReplayNamedCollectionRights(getNamedCollectionsOfDefinition(create).getRights());
    }
    else if (!create.storage || !create.storage->engine)
    {
        /// For new-style databases engine is explicitly specified in .sql
        /// When attaching old-style database during server startup, we must always use Ordinary engine.
        /// A `SETTINGS` clause without an `ENGINE` is the one exception: it can only describe a
        /// new-style database (`Atomic`, the engine filled in below), so it is allowed to attach.
        /// Note that `Atomic` then also requires an explicit `UUID` in the query.
        if (create.attach && !(create.storage && create.storage->settings))
            throw Exception(ErrorCodes::UNKNOWN_DATABASE_ENGINE, "Database engine must be specified for ATTACH DATABASE query");
        if (!create.storage)
        {
            auto storage = make_intrusive<ASTStorage>();
            create.set(create.storage, storage);
        }
        auto engine = make_intrusive<ASTFunction>();
        engine->name = "Atomic";
        engine->setNoEmptyArgs(true);
        create.storage->set(create.storage->engine, engine);
        create.storage->normalizeChildrenOrder();
    }
    else if ((create.columns_list
              && ((create.columns_list->indices && !create.columns_list->indices->children.empty())
                  || (create.columns_list->projections && !create.columns_list->projections->children.empty()))))
    {
        /// Currently, there are no database engines, that support any arguments.
        throw Exception(ErrorCodes::UNKNOWN_DATABASE_ENGINE, "Unknown database engine: {}", create.storage->formatForErrorMessage());
    }

    if (create.storage && !create.storage->engine)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Database engine must be specified");

    if (create.storage->engine->name == "Atomic"
        || create.storage->engine->name == "Replicated"
        || create.storage->engine->name == "MaterializedPostgreSQL")
    {
        if (create.attach && create.uuid == UUIDHelpers::Nil)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "UUID must be specified for ATTACH. "
                            "If you want to attach existing database, use just ATTACH DATABASE {};", create.getDatabase());
        if (create.uuid == UUIDHelpers::Nil)
            create.uuid = UUIDHelpers::generateV4();

        metadata_path = DatabaseCatalog::getStoreDirPath(create.uuid);

        if (!create.attach && default_db_disk->existsDirectory(pathToGenericString(metadata_path)) && !default_db_disk->isDirectoryEmpty(pathToGenericString(metadata_path)))
            throw Exception(ErrorCodes::DATABASE_ALREADY_EXISTS, "Metadata directory {} already exists and is not empty", metadata_path.string());
    }
    else
    {
        bool is_on_cluster = getContext()->isDDLOrOnClusterInternal();
        if (create.uuid != UUIDHelpers::Nil && !is_on_cluster && !internal)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Ordinary database engine does not support UUID");

        /// The database doesn't support UUID so we'll ignore it. The UUID could be set here because of either
        /// a) the initiator of `ON CLUSTER` query generated it to ensure the same UUIDs are used on different hosts; or
        /// b) `RESTORE from backup` query generated it to ensure the same UUIDs are used on different hosts.
        create.uuid = UUIDHelpers::Nil;
        metadata_path = DatabaseCatalog::getMetadataDirPath(database_name);
    }

    /// `loadMetadata` replays a stored full definition.
    const bool full_definition = create.attach && !create.attach_short_syntax && !is_metadata_replay;
    auto mode = getLoadingStrictnessLevel(create.attach, force_attach, has_force_restore_data_flag, /*secondary*/ false, full_definition, is_restore_from_backup);

    if (isFreshDefinition(mode))
        checkDatabaseEngineArgumentsAreDeterministic(*create.storage->engine, getContext());

    if (create.storage->engine->name == "MaterializedPostgreSQL"
        && !getContext()->getSettingsRef()[Setting::enable_database_materialized_postgresql] && !internal && isFreshDefinition(mode))
    {
        throw Exception(ErrorCodes::UNKNOWN_DATABASE_ENGINE,
                        "MaterializedPostgreSQL is an experimental database engine. "
                        "Enable setting `enable_database_materialized_postgresql` to use it");
    }

    bool need_write_metadata = !create.attach || !default_db_disk->existsFile(pathToGenericString(metadata_file_path));
    bool need_lock_uuid = internal || need_write_metadata;

    /// Lock uuid, so we will known it's already in use.
    /// We do it when attaching databases on server startup (internal) and on CREATE query (!create.attach);
    TemporaryLockForUUIDDirectory uuid_lock;
    if (need_lock_uuid)
        uuid_lock = TemporaryLockForUUIDDirectory{create.uuid};
    else if (create.uuid != UUIDHelpers::Nil)
    {
        /// A detached database keeps its UUID reserved, so its full definition must name the same UUID.
        if (!create.attach_short_syntax)
        {
            auto stored_ast = DatabaseOnDisk::parseQueryFromMetadata(nullptr, getContext(), default_db_disk, pathToGenericString(metadata_file_path));
            if (stored_ast->as<ASTCreateQuery &>().uuid != create.uuid)
                throw Exception(ErrorCodes::INCORRECT_QUERY,
                    "Cannot attach database {} with UUID {}: the detached database with this name has a different UUID. "
                    "If you want to attach the detached database, use just ATTACH DATABASE {};",
                    backQuoteIfNeed(database_name), create.uuid, backQuoteIfNeed(database_name));
        }
        if (!DatabaseCatalog::instance().hasUUIDMapping(create.uuid))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find UUID mapping for {}, it's a bug", create.uuid);
    }

    DatabasePtr database = DatabaseFactory::instance().get(
        create, pathToGenericString(metadata_path / ""), getContext(), mode, internal, is_metadata_replay, is_restore_from_backup);

    if (create.uuid != UUIDHelpers::Nil)
        create.setDatabase(TABLE_WITH_UUID_NAME_PLACEHOLDER);

    if (need_write_metadata)
    {
        create.attach = true;
        create.if_not_exists = false;

        WriteBufferFromOwnString statement_buf;
        IAST::FormatSettings format_settings(/*one_line=*/false);
        create.format(statement_buf, format_settings);
        writeChar('\n', statement_buf);
        String statement = statement_buf.str();

        /// Needed to make database creation retriable if it fails after the file is created
        default_db_disk->removeFileIfExists(pathToGenericString(metadata_tmp_file_path));

        /// Exclusive flag guarantees, that database is not created right now in another thread.
        writeMetadataFile(
            default_db_disk,
            /*file_path=*/pathToGenericString(metadata_tmp_file_path),
            /*content=*/statement,
            /*fsync_metadata=*/getContext()->getSettingsRef()[Setting::fsync_metadata]);
    }

    /// We attach database before loading it's tables, so do not allow concurrent DDL queries
    auto db_guard = DatabaseCatalog::instance().getExclusiveDDLGuardForDatabase(database_name);

    bool added = false;
    bool renamed = false;
    try
    {
        /// TODO Attach db only after it was loaded. Now it's not possible because of view dependencies
        DatabaseCatalog::instance().attachDatabase(database_name, database);
        added = true;

        if (need_write_metadata)
        {
            /// Prevents from overwriting metadata of detached database
            default_db_disk->moveFile(pathToGenericString(metadata_tmp_file_path), pathToGenericString(metadata_file_path));
            renamed = true;
        }

        if (!load_database_without_tables)
        {
            /// The tables are loaded from stored metadata even when the database definition is fresh.
            auto tables_mode = mode;
            if (mode == LoadingStrictnessLevel::ATTACH_FULL_DEFINITION)
                tables_mode = LoadingStrictnessLevel::ATTACH;
            else if (mode == LoadingStrictnessLevel::RESTORE)
                tables_mode = LoadingStrictnessLevel::CREATE;
            /// We use global context here, because storages lifetime is bigger than query context lifetime
            TablesLoader loader{getContext()->getGlobalContext(), {{database_name, database}}, tables_mode};
            auto load_tasks = loader.loadTablesAsync();
            auto startup_tasks = loader.startupTablesAsync();
            /// First prioritize, schedule and wait all the load table tasks
            waitLoad(currentPoolOr(TablesLoaderForegroundPoolId), load_tasks);
            /// Only then prioritize, schedule and wait all the startup tasks
            waitLoad(currentPoolOr(TablesLoaderForegroundPoolId), startup_tasks);
        }
    }
    catch (...)
    {
        if (renamed)
        {
            chassert(default_db_disk->existsFile(pathToGenericString(metadata_file_path)));
            default_db_disk->removeFileIfExists(pathToGenericString(metadata_file_path));
        }
        if (added)
            DatabaseCatalog::instance().detachDatabase(getContext(), database_name, false, false);

        throw;
    }

    return {};
}


ASTPtr InterpreterCreateQuery::formatColumns(const NamesAndTypesList & columns)
{
    auto columns_list = make_intrusive<ASTExpressionList>();

    for (const auto & column : columns)
    {
        const auto column_declaration = make_intrusive<ASTColumnDeclaration>();

        column_declaration->name = column.name;
        column_declaration->setType(dataTypeToAST(column.type));

        columns_list->children.emplace_back(column_declaration);
    }

    return columns_list;
}

ASTPtr InterpreterCreateQuery::formatColumns(const NamesAndTypesList & columns, const NamesAndAliases & alias_columns)
{
    boost::intrusive_ptr<ASTExpressionList> columns_list = boost::static_pointer_cast<ASTExpressionList>(formatColumns(columns));

    for (const auto & alias_column : alias_columns)
    {
        const auto column_declaration = make_intrusive<ASTColumnDeclaration>();

        column_declaration->name = alias_column.name;
        column_declaration->setType(dataTypeToAST(alias_column.type));

        column_declaration->default_specifier = ColumnDefaultSpecifier::Alias;

        const auto & alias = alias_column.expression;
        const char * alias_pos = alias.data();
        const char * alias_end = alias_pos + alias.size();
        ParserExpression expression_parser;
        column_declaration->setDefaultExpression(parseQuery(expression_parser, alias_pos, alias_end, "expression", 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS));

        columns_list->children.emplace_back(column_declaration);
    }

    return columns_list;
}

ASTPtr InterpreterCreateQuery::formatColumns(const ColumnsDescription & columns)
{
    auto columns_list = make_intrusive<ASTExpressionList>();

    for (const auto & column : columns)
    {
        const auto column_declaration = make_intrusive<ASTColumnDeclaration>();
        ASTPtr column_declaration_ptr{column_declaration};

        column_declaration->name = column.name;
        column_declaration->setType(dataTypeToAST(column.type));

        if (column.default_desc.expression)
        {
            column_declaration->default_specifier = toColumnDefaultSpecifier(column.default_desc.kind);
            column_declaration->setDefaultExpression(column.default_desc.expression->clone());
        }

        column_declaration->ephemeral_default = column.default_desc.ephemeral_default;

        if (!column.comment.empty())
        {
            column_declaration->setComment(make_intrusive<ASTLiteral>(Field(column.comment)));
        }

        if (column.codec)
        {
            column_declaration->setCodec(column.codec->clone());
        }

        if (column.statistics.hasExplicitStatistics())
        {
            column_declaration->setStatisticsDesc(column.statistics.getAST());
        }

        if (column.ttl)
        {
            column_declaration->setTTL(column.ttl->clone());
        }

        if (!column.settings.empty())
        {
            auto settings = make_intrusive<ASTSetQuery>();
            settings->is_standalone = false;
            settings->changes = column.settings;
            column_declaration->setSettings(std::move(settings));
        }

        columns_list->children.push_back(column_declaration_ptr);
    }

    return columns_list;
}

ASTPtr InterpreterCreateQuery::formatCodecDeclarations(const ColumnsDescription & columns)
{
    auto res = make_intrusive<ASTExpressionList>();

    for (const auto & column : columns)
        for (const auto & [subcolumn_name, codec] : column.subcolumn_codecs)
            res->children.push_back(make_intrusive<ASTCodecDeclaration>(column.name + "." + subcolumn_name, codec->clone()));

    return res;
}

ASTPtr InterpreterCreateQuery::formatIndices(const IndicesDescription & indices)
{
    auto res = make_intrusive<ASTExpressionList>();

    for (const auto & index : indices)
        if (!index.isImplicitlyCreated())
            res->children.push_back(index.definition_ast->clone());

    return res;
}

ASTPtr InterpreterCreateQuery::formatConstraints(const ConstraintsDescription & constraints)
{
    auto res = make_intrusive<ASTExpressionList>();

    for (const auto & constraint : constraints.getConstraints())
        res->children.push_back(constraint->clone());

    return res;
}

ASTPtr InterpreterCreateQuery::formatProjections(const ProjectionsDescription & projections)
{
    auto res = make_intrusive<ASTExpressionList>();

    for (const auto & projection : projections)
        res->children.push_back(projection.definition_ast->clone());

    return res;
}

DataTypePtr InterpreterCreateQuery::getColumnType(
    const ASTColumnDeclaration & col_decl, const bool make_columns_nullable, const bool pin_current_state_version, const bool stored_definition)
{
    auto col_type = col_decl.getType();
    if (!col_type)
    {
        /// we're creating dummy DataTypeUInt8 in order to prevent the NullPointerException in ExpressionActions
        return make_intrusive<DataTypeUInt8>();
    }

    DataTypePtr column_type = stored_definition ? getStoredDataType(col_type) : DataTypeFactory::instance().get(col_type);

    /// A stored `T NULL` is read like a stored `Nullable(T)`, as `applyNullModifier` does for a replayed `ALTER`:
    /// for `T` = `SimpleAggregateFunction(f, U)` it is `SimpleAggregateFunction(f, Nullable(U))`.
    bool null_modifier_applied = false;
    if (stored_definition && col_decl.null_modifier && *col_decl.null_modifier && !column_type->isNullable())
    {
        column_type = getStoredDataType(makeASTDataType("Nullable", col_type));
        null_modifier_applied = true;
    }

    if (pin_current_state_version)
        /// Spell the state version the column is going to be written with out in the type, so that
        /// it gets into the table metadata and the data stays readable when a newer server changes
        /// the default: an unversioned name in stored metadata denotes the layout from before the
        /// function became versioned (the branch below pins it to 0).
        pinCurrentStateVersionToAggregateFunctions(column_type);
    else
        /// The query replays formatted metadata rather than a user-written definition: an `ATTACH`
        /// reads the stored `.sql` file, a DDL worker (`ON CLUSTER` / `Replicated` database -
        /// including the initiator, which re-executes the entry it wrote to the log) replays a
        /// query normalized on the initiator (so a version the initiator pinned is spelled out in
        /// the type), and a restore replays the `CREATE` query saved in the backup. In all of these
        /// an unversioned name denotes the layout from before the function became versioned, and
        /// the data that goes with it is written in that layout - pin it to version 0.
        setVersionToAggregateFunctions(column_type, true);

    if (col_decl.null_modifier)
    {
        if (!null_modifier_applied)
        {
            if (column_type->isNullable())
                throw Exception(ErrorCodes::ILLEGAL_SYNTAX_FOR_DATA_TYPE, "Can't use [NOT] NULL modifier with Nullable type");
            if (*col_decl.null_modifier)
                column_type = makeNullable(column_type);
        }
    }
    else if (make_columns_nullable)
    {
        column_type = makeNullable(column_type);
    }
    else if (auto default_expr = col_decl.getDefaultExpression();
        col_decl.default_specifier == ColumnDefaultSpecifier::Default && default_expr
        && default_expr->as<ASTLiteral>() && default_expr->as<ASTLiteral>()->value.isNull()
        && !canContainNull(*column_type) && !hasNullable(column_type))
    {
        /// Rewrapping the dictionary type would drop a custom name of the LowCardinality type.
        if (column_type->lowCardinality() && !column_type->hasCustomName())
        {
            const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(column_type.get());
            chassert(low_cardinality_type);
            column_type = make_intrusive<DataTypeLowCardinality>(makeNullable(low_cardinality_type->getDictionaryType()));
        }
        else
            column_type = makeNullable(column_type);
    }
    return column_type;
}

namespace
{

/// A stored definition, or one re-created from it for a view (a context with a parent table), had its codecs checked when it was written.
bool isStoredCodecDefinition(const ContextPtr & context, LoadingStrictnessLevel mode)
{
    return !isFreshDefinition(mode) || context->getParentTable();
}

CodecValidationSettings getCodecValidationSettings(const ContextPtr & context, LoadingStrictnessLevel mode)
{
    if (isStoredCodecDefinition(context, mode))
        return CodecValidationSettings::trusted();
    return CodecValidationSettings(context->getSettingsRef());
}

/// The gate guards only new declarations; tables that have them load, are altered and are refreshed without it.
void checkSubcolumnCodecsAreEnabled(const ContextPtr & context, LoadingStrictnessLevel mode)
{
    if (!isStoredCodecDefinition(context, mode) && !context->getSettingsRef()[Setting::enable_subcolumn_codecs])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Subcolumn codecs are experimental. Set enable_subcolumn_codecs = 1 to use them");
}

bool hasInnerTables(const ASTCreateQuery & create)
{
    if (create.is_materialized_view)
        return create.is_materialized_view_with_inner_table();
    if (create.is_time_series_table)
        return countTimeSeriesInnerTables(create) != 0;
    return false;
}

/// Applies the `CODEC name (...)` entries of a column list to the columns they name.
void applyCodecDeclarations(
    const ASTExpressionList & declarations,
    ColumnsDescription & columns,
    const ContextPtr & context,
    LoadingStrictnessLevel mode)
{
    const CodecValidationSettings codec_validation_settings = getCodecValidationSettings(context, mode);

    /// The name is resolved as in a query: a column with this name wins, otherwise it is a subcolumn.
    for (const auto & ast : declarations.children)
    {
        const auto & declaration = ast->as<const ASTCodecDeclaration &>();
        auto target = columns.tryGetColumn(GetColumnsOptions(GetColumnsOptions::All).withRegularSubcolumns(), declaration.name);
        if (!target)
        {
            /// An ALIAS column has no subcolumns, so the name of its element is not found.
            for (size_t dot = declaration.name.find('.'); dot != String::npos; dot = declaration.name.find('.', dot + 1))
                if (columns.hasAlias(declaration.name.substr(0, dot)))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot specify codec for column type ALIAS");

            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot declare codec for {}: there is no such column or subcolumn{}",
                backQuote(declaration.name), columns.getHintsMessage(declaration.name));
        }

        const String owner_name = target->getNameInStorage();
        const auto & owner = columns.get(owner_name);
        if (owner.default_desc.kind == ColumnDefaultKind::Alias)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot specify codec for column type ALIAS");

        if (target->isSubcolumn())
        {
            checkSubcolumnCodecsAreEnabled(context, mode);
            if (owner.subcolumn_codecs.contains(target->getSubcolumnName()))
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Codec for subcolumn {} is declared more than once", backQuote(declaration.name));
            columns.modify(owner_name, [&](ColumnDescription & column)
            {
                column.subcolumn_codecs.set(target->getSubcolumnName(), declaration.getCodec());
            });
        }
        else
        {
            if (owner.codec)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Codec for column {} is declared more than once", backQuote(declaration.name));
            /// The same as the inline clause of the column, validated the same way.
            auto codec = CompressionCodecFactory::instance().validateCodecAndGetPreprocessedAST(
                declaration.getCodec(), owner.type, codec_validation_settings);
            columns.modify(owner_name, [&](ColumnDescription & column)
            {
                column.codec = codec;
                /// The column was added without the codec, so what `add` does for a `Quantized` codec is done here.
                attachQuantizeSerializationIfNeeded(column);
            });
        }
    }

    validateColumnCodecs(columns, codec_validation_settings);
}

}

ColumnsDescription InterpreterCreateQuery::getColumnsDescription(
    const ASTColumns & columns_list,
    ContextPtr context_,
    LoadingStrictnessLevel mode,
    bool is_restore_from_backup,
    bool check_defaults_over_virtual_columns,
    bool reject_always_failing_defaults)
{
    if (!columns_list.columns)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Column list is empty");
    const auto & columns_ast = *columns_list.columns;

    /// First, deduce implicit types.

    /** all default_expressions as a single expression list,
     *  mixed with conversion-columns for each explicitly specified type */

    DefaultExpressionsInfo default_expr_info;
    default_expr_info.expr_list = make_intrusive<ASTExpressionList>();
    NamesAndTypesList column_names_and_types;

    /// On a DDL worker (ON CLUSTER / Replicated database) the query was already normalized on the initiator.
    const bool already_normalized_on_initiator = context_->isDDLOrOnClusterInternal();

    bool make_columns_nullable = mode == LoadingStrictnessLevel::CREATE
        && !already_normalized_on_initiator
        && !is_restore_from_backup
        && context_->getSettingsRef()[Setting::data_type_default_nullable];

    /// The current aggregate-function state version is pinned into the type only for a definition
    /// the user wrote. A normalized query already spells any pinned version out in the type name,
    /// so in it (and in stored metadata, and in a backup) an unversioned name denotes the layout
    /// from before the function became versioned and must stay version 0 - see `getColumnType`.
    bool pin_current_state_version = mode == LoadingStrictnessLevel::CREATE
        && !already_normalized_on_initiator
        && !is_restore_from_backup;

    for (const auto & ast : columns_ast.children)
    {
        const auto & col_decl = ast->as<ASTColumnDeclaration &>();

        if (col_decl.getCollation() && !context_->getSettingsRef()[Setting::compatibility_ignore_collation_in_create_table])
        {
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED, "Cannot support collation, please set compatibility_ignore_collation_in_create_table=true");
        }


        column_names_and_types.emplace_back(
            col_decl.name,
            getColumnType(
                col_decl,
                make_columns_nullable,
                pin_current_state_version,
                /*stored_definition=*/ mode != LoadingStrictnessLevel::CREATE || context_->isRecoveryFromStoredMetadata()));

        /// add column to postprocessing if there is a default_expression specified
        getDefaultExpressionInfoInto(col_decl, column_names_and_types.back().type, default_expr_info);
    }

    Block defaults_sample_block;
    /// Set missing types and wrap default_expression's in a conversion-function if necessary.
    /// We try to avoid that validation while restoring from a backup because it might be slow or troublesome
    /// (for example, a default expression can contain dictGet() and that dictionary can access remote servers or
    /// require different users to authenticate).
    if (!default_expr_info.expr_list->children.empty()
        && (default_expr_info.has_columns_with_default_without_type || (isFreshDefinition(mode) && !is_restore_from_backup)))
    {
        /// Ordinary views never evaluate column defaults over an insert block, so a default over a
        /// virtual column is inert there and must not be rejected.
        NameSet insert_time_default_columns;
        if (check_defaults_over_virtual_columns)
            insert_time_default_columns = default_expr_info.insert_time_default_columns;
        defaults_sample_block = validateColumnsDefaultsAndGetSampleBlock(
            default_expr_info.expr_list,
            column_names_and_types,
            context_,
            insert_time_default_columns,
            reject_always_failing_defaults);
    }

    bool skip_checks = !isFreshDefinition(mode);
    CodecValidationSettings codec_validation_settings = getCodecValidationSettings(context_, mode);

    ColumnsDescription res;
    auto name_type_it = column_names_and_types.begin();
    for (auto ast_it = columns_ast.children.begin(); ast_it != columns_ast.children.end(); ++ast_it, ++name_type_it)
    {
        ColumnDescription column;

        auto & col_decl = (*ast_it)->as<ASTColumnDeclaration &>();

        column.name = col_decl.name;

        /// ignore or not other database extensions depending on compatibility settings
        if (col_decl.default_specifier == ColumnDefaultSpecifier::AutoIncrement
            && !context_->getSettingsRef()[Setting::compatibility_ignore_auto_increment_in_create_table])
        {
            throw Exception(ErrorCodes::SYNTAX_ERROR,
                            "AUTO_INCREMENT is not supported. To ignore the keyword "
                            "in column declaration, set `compatibility_ignore_auto_increment_in_create_table` to true");
        }

        if (auto default_expression = col_decl.getDefaultExpression())
        {
            if (context_->hasQueryContext() && context_->getQueryContext().get() == context_.get())
            {
                /// Normalize query only for original CREATE query, not on metadata loading.
                /// And for CREATE query we can pass local context, because result will not change after restart.
                NormalizeAndEvaluateConstantsVisitor::Data visitor_data{context_};
                NormalizeAndEvaluateConstantsVisitor visitor(visitor_data);
                visitor.visit(default_expression);
            }

            ASTPtr default_expr = default_expression->clone();

            if (col_decl.getType())
                column.type = name_type_it->type;
            else
            {
                column.type = defaults_sample_block.getByName(column.name).type;
                /// set nullability for case of column declaration w/o type but with default expression
                if (col_decl.null_modifier.value_or(make_columns_nullable))
                    column.type = makeNullable(column.type);
            }

            column.default_desc.kind = toColumnDefaultKind(col_decl.default_specifier);
            column.default_desc.expression = default_expr;
            column.default_desc.ephemeral_default = col_decl.ephemeral_default;
        }
        else if (col_decl.getType())
            column.type = name_type_it->type;
        else
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Neither default value expression nor type is provided for a column");

        if (auto comment = col_decl.getComment())
            column.comment = comment->as<ASTLiteral &>().value.safeGet<String>();

        if (auto codec = col_decl.getCodec())
        {
            if (col_decl.default_specifier == ColumnDefaultSpecifier::Alias)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot specify codec for column type ALIAS");
            column.codec
                = CompressionCodecFactory::instance().validateCodecAndGetPreprocessedAST(codec, column.type, codec_validation_settings);
        }

        if (auto statistics_desc = col_decl.getStatisticsDesc())
        {
            if (!skip_checks && !context_->getSettingsRef()[Setting::allow_statistics])
                throw Exception(
                    ErrorCodes::INCORRECT_QUERY, "Create table with statistics is disabled. Turn on allow_statistics");

            column.statistics = ColumnStatisticsDescription::fromStatisticsDescriptionAST(statistics_desc, column.name, column.type);
        }

        if (auto ttl = col_decl.getTTL())
            column.ttl = ttl;

        if (auto settings = col_decl.getSettings())
        {
            column.settings = settings->as<ASTSetQuery &>().changes;
            MergeTreeColumnSettings::validate(column.settings);
        }

        res.add(std::move(column));
    }

    if (mode == LoadingStrictnessLevel::CREATE && !already_normalized_on_initiator
        && !is_restore_from_backup && context_->getSettingsRef()[Setting::flatten_nested])
        res.flattenNested();

    if (res.getAllPhysical().empty())
        throw Exception(ErrorCodes::EMPTY_LIST_OF_COLUMNS_PASSED, "Cannot CREATE table without physical columns");

    if (isFreshDefinition(mode) && !is_restore_from_backup && res.getInsertable().empty())
        throw Exception(ErrorCodes::EMPTY_LIST_OF_COLUMNS_PASSED, "Cannot CREATE table without insertable columns");

    if (columns_list.codec_declarations)
        applyCodecDeclarations(*columns_list.codec_declarations, res, context_, mode);

    return res;
}


ConstraintsDescription InterpreterCreateQuery::getConstraintsDescription(
    const ASTExpressionList * constraints,
    const ColumnsDescription & columns,
    ContextPtr local_context,
    bool validate_expressions)
{
    ASTs constraints_data;
    const auto column_names_and_types = columns.getAllPhysical();
    if (constraints)
        for (const auto & constraint : constraints->children)
        {
            /// A grandfathered `CHECK` constraint with a subquery (fresh definitions reject it before this point)
            /// is not analyzed: `TreeRewriter` would execute its scalar subqueries.
            if (validate_expressions && !ConstraintsDescription::hasForbiddenSubquery(constraint, local_context))
            {
                auto clone = constraint->clone();
                TreeRewriter(local_context).analyze(clone, column_names_and_types);
            }
            constraints_data.push_back(constraint->clone());
        }
    return ConstraintsDescription{constraints_data};
}

namespace
{

void forceReverse(ASTPtr & node)
{
    if (auto * elem = node->as<ASTStorageOrderByElement>())
    {
        elem->direction = -1;
        return;
    }

    auto new_elem = make_intrusive<ASTStorageOrderByElement>();
    new_elem->direction = -1;
    new_elem->children.push_back(node);
    node = new_elem;
}

void applyForceReverseOrder(ASTStorage * storage)
{
    /// Only the `MergeTree` family supports reverse sorting keys. Other engines with an `ORDER BY` clause
    /// (e.g. `MaterializedPostgreSQL` or `IcebergLocal`) are left as is.
    if (!storage || !storage->engine || !storage->engine->name.ends_with("MergeTree"))
        return;

    /// `MergeTree` treats `PRIMARY KEY` without `ORDER BY` as the sorting key. Materialize it as `ORDER BY`,
    /// so that such tables get a reversed sorting key too. `PRIMARY KEY` stays as is, because it inherits
    /// the directions from the sorting key.
    if (!storage->order_by && storage->primary_key)
        storage->set(storage->order_by, storage->primary_key->clone());

    /// The deprecated `MergeTree` syntax keeps the sorting key in the engine arguments, e.g. `MergeTree(date, key, 8192)`.
    /// It is left as is: that syntax has no way to express `DESC`, and a rewritten engine argument could not be parsed back.
    if (!storage->order_by)
        return;

    if (auto * func = storage->order_by->as<ASTFunction>(); func && func->name == "tuple" && func->arguments)
    {
        for (auto & child : func->arguments->children)
            forceReverse(child);

        /// `ORDER BY (a, b)` is parsed as a tuple operator, while a list with `DESC` elements is parsed as a
        /// `tuple` function. Make the rewritten key look like the parsed one, otherwise it is formatted
        /// differently, and comparisons of key definitions (e.g. in `CLONE AS`) fail.
        func->setIsOperator(false);
        /// A grouped key such as `ORDER BY ((a, b))` or `ORDER BY (tuple(a, b))` keeps the `parenthesized` flag on
        /// the tuple, which would be formatted as `(tuple(a DESC, b DESC))`. `DESC` is not allowed inside such
        /// an expression, so the stored metadata could not be parsed back.
        func->setParenthesized(false);
    }
    else
    {
        if (auto * elem = storage->order_by->as<ASTStorageOrderByElement>())
        {
            elem->direction = -1;
        }
        else
        {
            auto new_elem = make_intrusive<ASTStorageOrderByElement>();
            new_elem->direction = -1;
            new_elem->children.push_back(storage->order_by->clone());
            storage->set(storage->order_by, new_elem);
        }
    }
}

/// Applies `force_primary_key_reverse_order` to the table engine and to the engines of hidden inner tables.
void applyForceReverseOrder(ASTCreateQuery & create)
{
    applyForceReverseOrder(create.storage);

    /// The engines of hidden inner tables, e.g. `CREATE MATERIALIZED VIEW ... ENGINE = ...`, are kept in
    /// `create.targets` rather than in `create.storage`. The inner tables are created by internal queries,
    /// which skip the rewrite, so it is applied here to the definitions they are created from.
    if (create.targets)
    {
        for (auto * inner_engine : create.targets->getInnerEngines())
            applyForceReverseOrder(inner_engine);
    }
}

}

namespace
{

/// A table function whose storage is chosen by the current user's grants cannot be persisted at any
/// nesting depth: the outermost one is refused through `canBeUsedToCreateTable`, but the same
/// function nested in an argument of another table function, e.g. `remote(..., viewIfPermitted(...))`
/// or `remote(..., loop(viewIfPermitted(...)))`, would be persisted along with it and later resolved
/// on a local shard under the connection's credentials instead of the reader's grants, disclosing
/// the guarded structure or data. The same carrier exists in a table engine definition: the `Remote`
/// and `RemoteSecure` engines store a table function target in `remote_table_function_ptr`, so the
/// veto is applied to the engine arguments as well.
void throwIfTableFunctionsDependOnCurrentUserGrants(const IAST & ast, const ContextPtr & context, bool is_table_function_position);

/// The arguments of a table function or of a table engine, where another table function may stand, e.g. `remote(..., f(...))`,
/// also as the value of a named argument.
void throwIfTableFunctionArgumentsDependOnCurrentUserGrants(const ASTFunction & function, const ContextPtr & context)
{
    if (!function.arguments)
    {
        return;
    }
    for (const auto & argument : function.arguments->children)
    {
        /// A named argument may hold a table function as well, e.g. `remote(named_collection, database = f(...))`.
        const auto * named_argument = argument->as<ASTFunction>();
        if (named_argument && named_argument->name == "equals" && named_argument->arguments
            && named_argument->arguments->children.size() == 2)
        {
            throwIfTableFunctionsDependOnCurrentUserGrants(*named_argument->arguments->children[0], context, /* is_table_function_position = */ false);
            throwIfTableFunctionsDependOnCurrentUserGrants(*named_argument->arguments->children[1], context, /* is_table_function_position = */ true);
            continue;
        }
        throwIfTableFunctionsDependOnCurrentUserGrants(*argument, context, /* is_table_function_position = */ true);
    }
}

/// Only a function at a position of a table function is one: in a `FROM` clause or as a table function argument of a table
/// function. Elsewhere, e.g. in the projection of the query of `view`, a function of the same name is an ordinary function,
/// such as a SQL UDF.
void throwIfTableFunctionsDependOnCurrentUserGrants(const IAST & ast, const ContextPtr & context, bool is_table_function_position)
{
    if (const auto * function = ast.as<ASTFunction>(); function && is_table_function_position)
    {
        if (const auto nested_table_function = TableFunctionFactory::instance().tryGet(function->name, context))
        {
            if (nested_table_function->dependsOnCurrentUserGrants())
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Table function '{}' cannot be used to create a table, neither directly nor nested in another table "
                    "function or in a table engine argument",
                    function->name);
            }
            throwIfTableFunctionArgumentsDependOnCurrentUserGrants(*function, context);
            return;
        }
    }

    const auto * table_expression = ast.as<ASTTableExpression>();
    for (const auto & child : ast.children)
    {
        const bool is_table_function = table_expression && child.get() == table_expression->table_function.get();
        throwIfTableFunctionsDependOnCurrentUserGrants(*child, context, is_table_function);
    }
}

void throwIfNestedTableFunctionDependsOnCurrentUserGrants(const ASTPtr & ast, const ContextPtr & context)
{
    /// The outermost function, a table function or a table engine, is checked by the caller.
    if (const auto * function = ast->as<ASTFunction>())
    {
        throwIfTableFunctionArgumentsDependOnCurrentUserGrants(*function, context);
        return;
    }
    throwIfTableFunctionsDependOnCurrentUserGrants(*ast, context, /* is_table_function_position = */ false);
}

/// The veto for `CREATE TABLE ... AS f(...)` over a table function `f`. It has to run before the table function is
/// resolved in any way: without a column list the structure is inferred from the function, and that
/// resolution has side effects of its own (`remote(...)` connects to the shards, an `ELSE` arm of
/// `viewIfPermitted` is analyzed), which would otherwise turn a deterministic `BAD_ARGUMENTS` into
/// a connection error, or happen at all for a definition that is refused anyway.
void throwIfTableFunctionCannotBeUsedToCreateTable(const ASTPtr & table_function_ast, const ITableFunction & table_function, const ContextPtr & context)
{
    if (!table_function.canBeUsedToCreateTable())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' cannot be used to create a table", table_function.getName());
    table_function.checkCanBeUsedToCreateTable(context);

    throwIfNestedTableFunctionDependsOnCurrentUserGrants(table_function_ast, context);
}

/// Like its column types, the table function structure and the index expressions of an attached table may keep a state version 0.
ContextPtr getAttachContext(const ASTCreateQuery & create, const ContextPtr & context)
{
    if (!create.attach)
        return context;
    auto attach_context = Context::createCopy(context);
    attach_context->setSetting("allow_suspicious_aggregate_function_version_0", 1);
    return attach_context;
}

/// Whether `database_replicated_allow_only_replicated_engine` restricts the table being defined.
bool isOnlyReplicatedEngineAllowed(LoadingStrictnessLevel mode, const DatabasePtr & database, const ContextPtr & context)
{
    return (isFreshDefinition(mode) || mode == LoadingStrictnessLevel::SECONDARY_CREATE)
        && context->getSettingsRef()[Setting::database_replicated_allow_only_replicated_engine]
        && database && database->getEngineName() == "Replicated";
}

[[noreturn]] void throwUnreplicatedTableDataNotAllowed()
{
    throw Exception(ErrorCodes::UNKNOWN_STORAGE,
                    "Only tables with a replicated engine or tables which do not store their own data on disk "
                    "are allowed in a Replicated database");
}

/// `TABLE ENGINE ON <name>` cannot be granted for an unregistered name, so it is reported as unknown if that is the first missing grant.
void throwIfEngineIsUnknownAndNotGranted(
    const String & engine_name, bool is_database_engine, const AccessRightsElements & required_before, const ContextPtr & context)
{
    if (is_database_engine ? DatabaseFactory::instance().getDatabaseEngines().contains(engine_name)
                           : StorageFactory::instance().getAllStorages().contains(engine_name))
        return;
    const auto access = context->getAccess();
    if (access->isGranted(AccessType::TABLE_ENGINE, engine_name) || !access->isGranted(required_before))
        return;
    if (is_database_engine)
        throw Exception(ErrorCodes::UNKNOWN_DATABASE_ENGINE, "Unknown database engine {}{}",
                        engine_name, DatabaseFactory::instance().getHintsMessage(engine_name));
    throw Exception(ErrorCodes::UNKNOWN_STORAGE, "Unknown table engine {}{}",
                    engine_name, StorageFactory::instance().getHintsMessage(engine_name));
}

}

namespace
{

/// The table and, if it is an `Alias`, all tables behind it. A table of an `Overlay` database is an `Alias` too.
/// The default is computed without the user, so a target that the user cannot see is found as well.
std::vector<StorageID> getTablesBehindName(const String & database, const String & table, const ContextPtr & context)
{
    std::vector<StorageID> tables{{database, table}};
    const auto storage = database.empty() ? nullptr : DatabaseCatalog::instance().tryGetTable(tables.front(), context->getGlobalContext());
    if (const auto * alias = storage ? storage->as<StorageAlias>() : nullptr)
        for (const auto & [target_database, target_table] : alias->getTargetChain())
            tables.emplace_back(target_database, target_table);
    return tables;
}

/// The columns of an existing table that `IN` reads, or that `joinGet` reads when its arguments are passed.
/// Empty if they are not known, for example for a table that does not exist.
Names getColumnsOfTableInExpression(const String & database, const String & table, const ASTs * join_get_arguments, const ContextPtr & context)
{
    const auto storage = unwrapStorageProxy(DatabaseCatalog::instance().tryGetTable({database, table}, context));
    if (!storage)
        return {};

    const auto metadata = storage->getInMemoryMetadataPtr(context, false);
    const auto & columns = metadata->getColumns();
    /// `IN` uses a `Set` table as it is, with all its columns, and reads another table as `SELECT *` does.
    if (!join_get_arguments)
        return castStorage<StorageSet>(storage, DeferredTable::Load) ? columns.getNamesOfPhysical() : columns.getOrdinary().getNames();

    const auto storage_join = castStorage<StorageJoin>(storage, DeferredTable::Load);
    const auto * attribute = join_get_arguments->size() > 1 ? (*join_get_arguments)[1]->as<ASTLiteral>() : nullptr;
    if (!storage_join || !attribute || attribute->value.getType() != Field::Types::String)
        return {};

    Names names = storage_join->getKeyNames();
    names.push_back(attribute->value.safeGet<String>());
    return columns.getColumnNamesForSelectAccessCheck(names, context, storage->getStorageID());
}

/// A table is read in full when a default is computed, so a row policy of the user would not be applied.
void checkNoRowPolicyForTableInExpression(const String & database, const String & table, const ContextPtr & context)
{
    for (const auto & table_id : getTablesBehindName(database, table, context))
    {
        const auto row_policy_filter = context->getRowPolicyFilter(table_id.database_name, table_id.table_name, RowPolicyFilterType::SELECT_FILTER);
        if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
            throw Exception(ErrorCodes::ACCESS_DENIED,
                "Cannot read table {}.{} in the default expression of a column, because a row policy is applied on it or on the table that it points to",
                backQuoteIfNeed(database), backQuoteIfNeed(table));
    }
}

void checkNoRowPolicyForAnyTable(const ContextPtr & context)
{
    if (context->hasRestrictingRowPolicyFilter(RowPolicyFilterType::SELECT_FILTER))
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Cannot read a table that is not known in advance in the default expression of a column, because a row policy is applied to the user");
}

void checkAccessForTableInExpression(const String & database, const String & table, const ASTs * join_get_arguments, const ContextPtr & context)
{
    /// A name that has no database is resolved where the expression is computed, so it needs the right for every database.
    /// The server computes it in its default database, and a session analyzes it in the current one.
    if (database.empty())
    {
        context->checkAccess(AccessType::SELECT);
        checkNoRowPolicyForTableInExpression(context->getGlobalContext()->getCurrentDatabase(), table, context);
        checkNoRowPolicyForTableInExpression(context->getCurrentDatabase(), table, context);
        return;
    }

    const auto tables = getTablesBehindName(database, table, context);
    const auto columns = getColumnsOfTableInExpression(tables.back().database_name, tables.back().table_name, join_get_arguments, context);
    for (const auto & table_id : tables)
    {
        if (!columns.empty() && context->getAccess()->isGranted(AccessType::SELECT, table_id.database_name, table_id.table_name, columns))
            continue;
        /// The errors do not reveal the columns or the target of a table that the user cannot see.
        if (table_id == tables.front())
            context->checkAccess(AccessType::SELECT, database, table);
        else if (!context->getAccess()->isGranted(AccessType::SELECT, table_id.database_name, table_id.table_name))
            throw Exception(ErrorCodes::ACCESS_DENIED, "Not enough privileges to read the table that {} points to", tables.front().getNameForLogs());
    }

    checkNoRowPolicyForTableInExpression(database, table, context);
}

/// `hasColumnInTable` checks the privilege only when it is executed.
void checkAccessForHasColumnInTable(const ASTs & arguments, const ContextPtr & context)
{
    const auto * database = arguments[0]->as<ASTLiteral>();
    const auto * table = arguments[1]->as<ASTLiteral>();
    if (!database || !table || database->value.getType() != Field::Types::String || table->value.getType() != Field::Types::String
        || database->value.safeGet<String>().empty())
    {
        context->checkAccess(AccessType::SHOW_COLUMNS);
        return;
    }

    const StorageID table_id{database->value.safeGet<String>(), table->value.safeGet<String>()};
    context->checkAccess(AccessType::SHOW_COLUMNS, table_id);

    /// An `Alias` reports the columns of its target, so seeing them takes the privilege on the target.
    for (const auto & target_id : getTablesBehindName(table_id.database_name, table_id.table_name, context))
        if (!context->getAccess()->isGranted(AccessType::SHOW_COLUMNS, target_id.database_name, target_id.table_name))
            throw Exception(ErrorCodes::ACCESS_DENIED, "Not enough privileges to check metadata exposed by {}", table_id.getNameForLogs());
}

bool hasIdentifiers(const ASTPtr & ast)
{
    return dynamic_cast<const ASTIdentifier *>(ast.get()) || std::ranges::any_of(ast->children, hasIdentifiers);
}

/// Whether an expression can take a name from itself: from an alias or from an argument of a lambda function.
bool hasNameInExpression(const ASTPtr & ast, const String & name)
{
    const auto * identifier = dynamic_cast<const ASTIdentifier *>(ast.get());
    return (identifier && identifier->name_parts.size() == 1 && identifier->name() == name) || ast->tryGetAlias() == name
        || std::ranges::any_of(ast->children, [&](const ASTPtr & child) { return hasNameInExpression(child, name); });
}

/// The expression of a default, or the body of a lambda function in it, and the columns of the table that it belongs to.
struct DefaultExpressionScope
{
    const ASTPtr & expression;
    const ASTExpressionList & columns;
    const DefaultExpressionScope * outer = nullptr;
    /// The arguments of the lambda function that has this body.
    ASTPtr lambda_arguments = nullptr;
    /// The function defined in SQL that has this body, if it was passed by its name.
    String sql_function_name = {};
};

/// The node with an alias. An alias inside of a lambda function is not seen outside of it.
const IAST * findAlias(const IAST & ast, const String & name)
{
    if (ast.tryGetAlias() == name)
        return &ast;
    if (const auto * function = ast.as<ASTFunction>(); function && function->name == "lambda")
        return nullptr;
    for (const auto & child : ast.children)
        if (const auto * found = findAlias(*child, name))
            return found;
    return nullptr;
}

const IAST * findAlias(const DefaultExpressionScope & scope, const String & name)
{
    for (const auto * current = &scope; current; current = current->outer)
        if (const auto * found = findAlias(*current->expression, name))
            return found;
    return nullptr;
}

bool isLambdaArgument(const DefaultExpressionScope & scope, const String & name)
{
    for (const auto * current = &scope; current; current = current->outer)
        if (current->lambda_arguments && hasNameInExpression(current->lambda_arguments, name))
            return true;
    return false;
}

/// The type of a column or a subcolumn of the table itself. `IN` reads it in preference to a table of this name.
DataTypePtr tryGetTypeOfColumn(const ASTExpressionList & columns_of_table, const String & name)
{
    ColumnsDescription columns;
    for (const auto & child : columns_of_table.children)
        if (const auto * column = child->as<ASTColumnDeclaration>(); column && column->getType() && !columns.has(column->name))
            columns.add(ColumnDescription(column->name, getStoredDataType(column->getType())));
    const auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name);
    return column ? column->type : nullptr;
}

/// The second argument of `assignCentroid` holds the centroids when it is an array, otherwise it names a dictionary.
bool isArrayOfCentroids(const ASTPtr & argument, const DefaultExpressionScope & scope, const ContextPtr & context)
{
    if (!hasIdentifiers(argument))
        return isArray(evaluateConstantExpression(argument, context).second);

    /// An alias and an argument of a lambda function hide a column.
    const auto * identifier = dynamic_cast<const ASTIdentifier *>(argument.get());
    if (!identifier || findAlias(scope, identifier->name()) || findAlias(scope, identifier->name_parts[0])
        || isLambdaArgument(scope, identifier->name_parts[0]))
        return false;
    const auto type = tryGetTypeOfColumn(scope.columns, identifier->name());
    return type && isArray(type);
}

/// The position of the argument that names a dictionary, for a function that reads one.
std::optional<size_t> getPositionOfDictionaryName(
    const String & function_name, const ASTs & arguments, const DefaultExpressionScope & scope, const ContextPtr & context)
{
    if (functionIsDictGet(function_name) || function_name == "predictXGBoost" || function_name.starts_with("naiveBayesClassifier"))
        return 0;
    if (function_name == "assignCentroid" && (arguments.size() != 2 || !isArrayOfCentroids(arguments[1], scope, context)))
        return 1;
    return {};
}

/// `dictGet(db.dict, ...)` and `joinGet(db.table, ...)` name the object by an identifier only if nothing else has this name.
bool isIdentifierOfObject(const ASTIdentifier & identifier, const DefaultExpressionScope & scope)
{
    const auto & parts = identifier.name_parts;
    if (parts.size() != 2)
        return false;
    for (const auto * current = &scope; current; current = current->outer)
        if (hasNameInExpression(current->expression, parts[0]))
            return false;

    const String prefix = parts[0] + ".";
    return std::ranges::none_of(scope.columns.children, [&](const ASTPtr & child)
    {
        const auto * column = child->as<ASTColumnDeclaration>();
        return column && (column->name == parts[0] || column->name == parts[1] || column->name.starts_with(prefix));
    });
}

/// Only a string literal with a database names the same object wherever the expression is computed.
void checkAccessForNameInExpression(
    AccessType access_type, const ASTs & arguments, size_t position, bool allow_identifier, const DefaultExpressionScope & scope, const ContextPtr & context)
{
    if (position >= arguments.size())
        return;

    Field name_field;
    if (const auto * literal = arguments[position]->as<ASTLiteral>())
        name_field = literal->value;
    else if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(arguments[position].get());
        allow_identifier && identifier && isIdentifierOfObject(*identifier, scope))
        name_field = identifier->name();
    else
    {
        /// The server can compute any name later, for example with `currentDatabase`, so the rights for every object are needed.
        context->checkAccess(access_type);
        if (access_type == AccessType::SELECT)
            checkNoRowPolicyForAnyTable(context);
        return;
    }

    /// A value of another type or an empty string names no object.
    if (name_field.getType() != Field::Types::String || name_field.safeGet<String>().empty())
        return;

    const auto & name = name_field.safeGet<String>();
    const auto qualified_name = QualifiedTableName::tryParseFromString(name);
    const bool has_database = qualified_name && !qualified_name->database.empty();

    if (access_type == AccessType::dictGet)
    {
        /// A dictionary from the configuration has no database, and its name is the same for every database.
        const auto & loader = context->getExternalDictionariesLoader();
        const auto dictionary = loader.resolveDictionary(name, context);
        if (has_database || (!dictionary.key.empty() && dictionary.id.database_name.empty()))
            (void)loader.resolveDictionaryCheckingAccess(name, context);
        else
            context->checkAccess(access_type);
    }
    else
        checkAccessForTableInExpression(has_database ? qualified_name->database : String{}, has_database ? qualified_name->table : name, &arguments, context);
}

/// Apart from a privilege, the creator of a function checks only that the settings of the session allow the function.
FunctionOverloadResolverPtr tryGetFunctionResolver(const String & name, const ContextPtr & context)
{
    try
    {
        return FunctionFactory::instance().tryGet(name, context);
    }
    catch (const Exception & e)
    {
        if (e.code() == ErrorCodes::ACCESS_DENIED)
            throw;
        return nullptr;
    }
}

/// A function created later under this name would be computed without the user. It can read any object by its name
/// and call any function, so the rights for all of that are needed.
void checkAccessForUnknownFunction(const String & name, const ContextPtr & context)
{
    try
    {
        context->checkAccess(AccessType::dictGet);
        context->checkAccess(AccessType::SELECT);
        context->checkAccess(AccessType::SHOW_COLUMNS);
        checkNoRowPolicyForAnyTable(context);

        for (const auto & existing_name : FunctionFactory::instance().getAllRegisteredNames())
        {
            try
            {
                if (const auto resolver = tryGetFunctionResolver(existing_name, context))
                    resolver->checkAccessOnBuild();
            }
            catch (const Exception & e)
            {
                if (e.code() == ErrorCodes::ACCESS_DENIED)
                    throw;
            }
        }
    }
    catch (Exception & e)
    {
        e.addMessage("While checking the rights for function {}, which does not exist and can be created later", backQuoteIfNeed(name));
        throw;
    }
}

/// `getMacro` requires the right to read a macro that is not public. A name that is not a literal can be any macro.
void checkAccessForMacro(const IFunctionOverloadResolver & resolver, const ASTs & arguments)
{
    ColumnsWithTypeAndName columns;
    const DataTypePtr type = make_intrusive<DataTypeString>();
    const auto * literal = arguments.empty() ? nullptr : arguments[0]->as<ASTLiteral>();
    if (literal && literal->value.getType() == Field::Types::String)
        columns.emplace_back(type->createColumnConst(1, literal->value), type, String{});
    resolver.checkArgumentsAccessOnBuild(columns);
}

/// Whether a function is a lambda function called by its alias, as `f` in `arrayMap((x -> x + 1) AS f, a), f(b)`.
/// The alias hides any other function of this name.
bool isAliasOfLambda(const DefaultExpressionScope & scope, const String & name)
{
    const auto * node = findAlias(scope, name);
    const auto * function = node ? node->as<ASTFunction>() : nullptr;
    return function && function->name == "lambda";
}

void checkAccessForExpression(const ASTPtr & ast, const DefaultExpressionScope & scope, const ContextPtr & context);

/// `arrayMap(f, a)` and `f | g` call a function by its name, without an `ASTFunction` for the call.
void checkAccessForFunctionPassedByName(const String & name, const DefaultExpressionScope & scope, const ContextPtr & context)
{
    if (isAliasOfLambda(scope, name))
        return;

    /// A name that is not a function can be a value, as `n` in `arrayPartialSort(n, a)`, or a placeholder, as `_1`.
    const bool is_placeholder = name.starts_with('_') && std::all_of(name.begin() + 1, name.end(), isNumericASCII);
    if (!FunctionFactory::instance().has(name) && !UserDefinedSQLFunctionFactory::instance().has(name)
        && (is_placeholder || findAlias(scope, name) || isLambdaArgument(scope, name) || tryGetTypeOfColumn(scope.columns, name)))
        return;

    /// The arguments are not known. Their number is enough for every function that is checked by its arguments.
    const ASTPtr argument = make_intrusive<ASTIdentifier>("_");
    checkAccessForExpression(makeASTFunction(name, argument, argument, argument), scope, context);

    /// The definition of a function in SQL is put instead of the call only when the default is computed.
    const auto sql_function = UserDefinedSQLFunctionFactory::instance().tryGet(name);
    const auto * create_function = sql_function ? sql_function->as<ASTCreateSQLFunctionQuery>() : nullptr;
    if (!create_function)
        return;

    for (const auto * current = &scope; current; current = current->outer)
        if (current->sql_function_name == name)
            return;

    ASTPtr definition = create_function->function_core->clone();
    UserDefinedSQLFunctionVisitor::visit(definition, context);
    checkAccessForExpression(definition, {definition, scope.columns, &scope, nullptr, name}, context);
}

/// Checks the rights by the names of the functions and of the objects that they read, without an analysis of the expression.
void checkAccessForExpression(const ASTPtr & ast, const DefaultExpressionScope & scope, const ContextPtr & context)
{
    checkStackSize();

    if (ast->as<ASTSubquery>() || ast->as<ASTSelectQuery>() || ast->as<ASTSelectWithUnionQuery>())
        throw Exception(ErrorCodes::THERE_IS_NO_DEFAULT_VALUE, "Select query is not allowed in columns DEFAULT expression");

    const auto check_argument_that_is_function = [&](const ASTPtr & argument)
    {
        if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(argument.get()); identifier && identifier->name_parts.size() == 1)
            checkAccessForFunctionPassedByName(identifier->name(), scope, context);
    };

    const auto * function = ast->as<ASTFunction>();
    if (function && function->name == "lambda" && function->arguments && function->arguments->children.size() == 2)
    {
        const auto & body = function->arguments->children[1];
        checkAccessForExpression(body, {body, scope.columns, &scope, function->arguments->children[0]}, context);
        return;
    }

    /// The `f | g` operator is not a function. Its arguments are checked as the rest of the expression.
    if (function && isFunctionComposition(*function))
    {
        std::ranges::for_each(function->arguments->children, check_argument_that_is_function);
    }
    else if (function && !isAliasOfLambda(scope, function->name))
    {
        const auto & function_factory = FunctionFactory::instance();
        if (function_factory.has(function->name))
        {
            const auto resolver = tryGetFunctionResolver(function->name, context);
            if (resolver)
                resolver->checkAccessOnBuild();

            const String function_name = function_factory.getCanonicalNameIfAny(function_factory.getAliasToOrName(function->name));
            const ASTs no_arguments;
            const ASTs & arguments = function->arguments ? function->arguments->children : no_arguments;

            if (resolver && resolver->isHigherOrderFunction() && arguments.size() > 1)
                check_argument_that_is_function(arguments[0]);

            if (const auto position = getPositionOfDictionaryName(function_name, arguments, scope, context))
                checkAccessForNameInExpression(AccessType::dictGet, arguments, *position, functionIsDictGet(function_name), scope, context);
            else if (functionIsJoinGet(function_name))
                checkAccessForNameInExpression(AccessType::SELECT, arguments, 0, true, scope, context);
            else if (function_name == "hasColumnInTable" && arguments.size() == 3)
                checkAccessForHasColumnInTable(arguments, context);
            else if (function_name == "getMacro" && resolver)
                checkAccessForMacro(*resolver, arguments);
            else if (functionIsInOrGlobalInOperator(function_name) && arguments.size() > 1)
            {
                /// `x IN table`. The name of the table can be an `ASTTableIdentifier`, which `as` does not match.
                if (const auto * identifier = dynamic_cast<const ASTIdentifier *>(arguments[1].get()))
                {
                    /// A name with one part gets the current database when the table is created, so it is not a column.
                    const auto & parts = identifier->name_parts;
                    if (parts.size() < 2 || !tryGetTypeOfColumn(scope.columns, identifier->name()))
                        checkAccessForTableInExpression(parts.size() == 2 ? parts[0] : String{}, parts.back(), nullptr, context);
                }
            }
        }
        else if (!AggregateFunctionFactory::instance().isAggregateFunctionName(function->name)
            && !WindowFunctionFactory::instance().isWindowFunctionName(function->name)
            && !UserDefinedExecutableFunctionFactory::has(function->name, context)
            && !UserDefinedSQLFunctionFactory::instance().has(function->name))
        {
            checkAccessForUnknownFunction(function->name, context);
        }
    }

    for (const auto & child : ast->children)
        checkAccessForExpression(child, scope, context);
}

void checkAccessForDefaultsOfColumns(const ASTExpressionList & columns, const ColumnsDescription * existing_columns, const ContextPtr & context)
{
    for (const auto & child : columns.children)
    {
        const auto * column = child->as<ASTColumnDeclaration>();
        if (!column || !column->getDefaultExpression())
            continue;

        /// A default that the existing table already has is not created by the restore.
        const auto * existing_column = existing_columns ? existing_columns->tryGet(column->name) : nullptr;
        if (existing_column && existing_column->default_desc.expression
            && existing_column->default_desc.expression->getTreeHash(/*ignore_aliases=*/ false) == column->getDefaultExpression()->getTreeHash(/*ignore_aliases=*/ false))
            continue;

        try
        {
            /// The table is created with the functions defined in SQL replaced by their definitions.
            ASTPtr default_expression = column->getDefaultExpression()->clone();
            if (!UserDefinedSQLFunctionFactory::instance().empty())
                UserDefinedSQLFunctionVisitor::visit(default_expression, context);
            checkAccessForExpression(default_expression, {default_expression, columns}, context);
        }
        catch (Exception & e)
        {
            e.addMessage("While checking the default expression of column {}", backQuoteIfNeed(column->name));
            throw;
        }
    }
}

}

void InterpreterCreateQuery::checkAccessForColumnDefaults(
    const ASTCreateQuery & create, const ContextPtr & context_, const ColumnsDescription * existing_columns)
{
    if (create.columns_list && create.columns_list->columns)
        checkAccessForDefaultsOfColumns(*create.columns_list->columns, existing_columns, context_);

    /// The inner tables of a `TimeSeries` table are created from these declarations.
    if (!create.targets)
        return;

    for (const auto & target : create.targets->targets)
    {
        const auto * inner_columns = target.inner_columns ? target.inner_columns->as<ASTColumns>() : nullptr;
        if (inner_columns && inner_columns->columns)
            checkAccessForDefaultsOfColumns(*inner_columns->columns, nullptr, context_);
    }
}

std::optional<String> InterpreterCreateQuery::getNamedCollectionOfDictionarySource(const ASTCreateQuery & create)
{
    if (!create.dictionary || !create.dictionary->source || !create.dictionary->source->elements)
        return {};

    for (const auto & child : create.dictionary->source->elements->children)
    {
        const auto * pair = child->as<ASTPair>();
        if (!pair || Poco::toLower(pair->first) != "name")
            continue;

        String name;
        if (const auto * identifier = pair->second->as<ASTIdentifier>())
            name = identifier->name();
        else if (const auto * literal = pair->second->as<ASTLiteral>(); literal && literal->value.getType() == Field::Types::String)
            name = literal->value.safeGet<String>();
        else
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The name of a named collection in a dictionary source must be a string");
        return name;
    }
    return {};
}

AccessRightsElements InterpreterCreateQuery::getFileAccessOfDictionary(const ASTCreateQuery & create, bool source_replaced_to_null)
{
    AccessRightsElements access;
    if (!create.dictionary)
        return access;
    const auto file = toStringSource(AccessTypeObjects::Source::FILE);
    if (!source_replaced_to_null && create.dictionary->source)
    {
        const String source = Poco::toLower(create.dictionary->source->name);
        if (source == "file" || source == "yamlregexptree")
            access.emplace_back(AccessType::READ, file);
    }
    if (create.dictionary->layout)
    {
        const String layout = Poco::toLower(create.dictionary->layout->layout_type);
        if (layout == "ssd_cache" || layout == "complex_key_ssd_cache")
            access.emplace_back(AccessType::WRITE, file);
    }
    return access;
}

/// `CREATE TABLE t AS s3(...)` creates the same permanent table as `CREATE TABLE t ENGINE = S3(...)`, so it needs the
/// same `TABLE ENGINE ON S3` grant. Only unfiltered `READ ON S3` and `WRITE ON S3` imply that grant, because writes
/// to a table are not checked against the source grants: a key renamed by `s3_create_new_file_on_insert`, or an
/// insert by another user, could go outside a filter such as `WRITE ON S3('<regex>')`. Without this grant,
/// a filtered grant, which passes the check of the function's URI, would be enough to create the table.
/// Engines without a source, such as `Merge`, are not affected by source grants, so they keep their behavior.
/// A function with a source but no engine, such as `filesystem`, needs unfiltered `READ` and `WRITE` on its source instead.
std::optional<AccessRightsElement> InterpreterCreateQuery::getRequiredAccessOfTableFunction(
    const ASTPtr & table_function_ast, const ContextPtr & query_context, bool is_replayed_definition, LoadingStrictnessLevel mode)
{
    /// The arguments are parsed, because `url` takes the engine of the scheme, e.g. `S3` for `url('s3://...')`. A copy is
    /// parsed, because parsing may change the arguments, e.g. `mysql` takes out its `SETTINGS`, which the structure
    /// inference of the table still needs.
    const ASTPtr parsed_ast = table_function_ast->clone();
    /// A stored definition is evaluated as it is built; a fresh one as the query, which checks it.
    const auto table_function = TableFunctionFactory::instance().get(
        parsed_ast, query_context, is_replayed_definition, /* creates_table = */ is_replayed_definition, mode);
    /// A definition that cannot be a table is refused the same way whatever the grants of the user.
    throwIfTableFunctionCannotBeUsedToCreateTable(parsed_ast, *table_function, query_context);
    String engine_name = table_function->getEngineNameForAccessCheck();
    const auto & storages = StorageFactory::instance().getAllStorages();
    if (auto it = storages.find(engine_name); it != storages.end())
    {
        if (it->second.features.source_access_type)
            return AccessRightsElement(AccessType::TABLE_ENGINE, engine_name);
        return {};
    }
    if (const auto source = table_function->getSourceAccessObject())
        return AccessRightsElement(AccessType::READ | AccessType::WRITE, toStringSource(*source));
    return {};
}

namespace
{

/// An `Alias` reports the metadata of its target, so copying the masked parts of that metadata requires
/// on the target the same privilege that `checkAccessToCopyMaskedDefinition` requires on the `Alias`.
void checkAccessToCopyMaskedDefinitionOfAliasTarget(
    const ContextPtr & query_context, const StorageAlias & alias, const StorageID & alias_id)
{
    AccessType required_access = AccessType::SELECT;
    if (query_context->getAccessControl().doesInheritTableSecretsRequireGrant())
    {
        if (canDisplaySecrets(query_context))
            return;
        required_access = AccessType::INHERIT_TABLE_SECRETS;
    }

    if (!alias.isTargetTableGranted(query_context, required_access, /* column_name = */ {}))
        throw Exception(
            ErrorCodes::ACCESS_DENIED,
            "Not enough privileges to copy credentials exposed by {}: it requires the grant {} on its target",
            alias_id.getNameForLogs(), toString(required_access));
}

}

void InterpreterCreateQuery::checkAccessToCopyMaskedDefinition(
    const ContextPtr & query_context, const String & database, const String & table,
    const std::vector<StoragePtr> & storages_read_through_source)
{
    if (query_context->getAccessControl().doesInheritTableSecretsRequireGrant())
    {
        /// A user who can see the secrets is allowed to use them too.
        if (!canDisplaySecrets(query_context))
            query_context->checkAccess(AccessType::INHERIT_TABLE_SECRETS, database, table);
        return;
    }

    query_context->checkAccess(AccessType::SELECT, database, table);

    auto check_no_row_policy = [&](const String & policy_database, const String & policy_table)
    {
        auto row_policy_filter = query_context->getRowPolicyFilter(policy_database, policy_table, RowPolicyFilterType::SELECT_FILTER);
        if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "Cannot copy the credentials in the definition of {}.{} because a row policy applies to it. "
                "The new table would read the rows that the policy hides",
                backQuoteIfNeed(database), backQuoteIfNeed(table));
    };

    check_no_row_policy(database, table);
    for (const auto & storage : storages_read_through_source)
    {
        /// By name only: the planner's walk over the underlying storages would execute a table function proxy.
        const auto resolved = resolveStorageProxyLoading(storage);
        const auto storage_id = resolved->getStorageID();
        check_no_row_policy(storage_id.getDatabaseName(), storage_id.getTableName());
        if (const auto * alias = resolved->as<StorageAlias>())
            for (const auto & [target_database, target_table] : alias->getTargetChain())
                check_no_row_policy(target_database, target_table);
    }
}

void InterpreterCreateQuery::materializeBlockColumnSettings(ASTCreateQuery & create) const
{
    /// Lightweight updates identify rows by (`_block_number`, `_block_offset`) and require all parts of the table to be
    /// written with these columns. If the server configuration enables them, write them to the definition of a new table:
    /// only then it is known that the table had them from the start, whatever happens to the configuration later.
    ///
    /// It is done here, on the initiator and before the query is sent to the other hosts (`ON CLUSTER`) or replicas
    /// (a `Replicated` database), so all of them get the definition of the initiator and not one from their own configuration.
    /// A table restored from a backup or recovered from stored metadata is not a new table.
    const auto context = getContext();
    if (context->isDDLOrOnClusterInternal() || isSecondaryDDLReplay(context) || context->isRecoveryFromStoredMetadata() || is_restore_from_backup)
        return;

    /// A system log replaces its table if the stored definition differs from the one it has built.
    if (is_system_log_table)
        return;

    if (!create.storage || !create.storage->engine || !endsWith(create.storage->engine->name, "MergeTree"))
        return;

    /// The old syntax of the engine has no SETTINGS clause. Indices and projections exist only in the new syntax.
    const auto & engine = *create.storage->engine;
    const bool has_engine_arguments = engine.arguments && !engine.arguments->children.empty();
    const bool has_indices_or_projections = create.columns_list
        && ((create.columns_list->indices && !create.columns_list->indices->children.empty())
            || (create.columns_list->projections && !create.columns_list->projections->children.empty()));
    if (has_engine_arguments && !create.storage->isExtendedStorageDefinition() && !has_indices_or_projections)
        return;

    const bool replicated = startsWith(engine.name, "Replicated");
    const auto & server_settings = replicated ? context->getReplicatedMergeTreeSettings() : context->getMergeTreeSettings();

    auto add_if_enabled_and_absent = [&](std::string_view name, bool enabled)
    {
        if (!enabled)
            return;

        if (create.storage->settings)
        {
            for (const auto & change : create.storage->settings->changes)
                if (MergeTreeSettings::resolveName(change.name) == name)
                    return;
        }
        else
        {
            auto settings_ast = make_intrusive<ASTSetQuery>();
            settings_ast->is_standalone = false;
            create.storage->set(create.storage->settings, settings_ast);
        }

        create.storage->settings->changes.push_back(SettingChange{name, Field(UInt64(1))});
    };

    add_if_enabled_and_absent("enable_block_number_column", server_settings[MergeTreeSetting::enable_block_number_column]);
    add_if_enabled_and_absent("enable_block_offset_column", server_settings[MergeTreeSetting::enable_block_offset_column]);
}

InterpreterCreateQuery::TableProperties InterpreterCreateQuery::getTablePropertiesAndNormalizeCreateQuery(
    ASTCreateQuery & create, LoadingStrictnessLevel mode)
{
    /// CLONE AS only makes sense with a source table: the partition-attach step performed after table
    /// creation needs real partitions to copy. Reject CLONE AS SELECT / CLONE AS table_function for a
    /// fresh CREATE and for a user-supplied full ATTACH definition (an ATTACH that carries an explicit
    /// schema, so `attach_short_syntax` is false and it goes through the create-like path). Short ATTACH
    /// (`ATTACH TABLE t;`) and SECONDARY_CREATE (`DatabaseReplicated` internal queries) stay
    /// permissive so previously-validated metadata that persisted these forms still loads. Server startup
    /// does not reach this function (tables are loaded via `createTableFromAST`), so it is unaffected.
    if (isFreshDefinition(mode) && create.is_clone_as && create.as_table.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "CLONE AS requires a source table name, not a SELECT query or table function");

    /// Set the table engine if it was not specified explicitly.
    setEngine(create);

    /// The inner tables of a view are bound by name, but `RESTORE` rebuilds them from the view's definition,
    /// so a user-supplied one would store inner definitions that nothing validated. After `setEngine`, which
    /// marks a `TimeSeries` table inherited by `AS`.
    if (mode == LoadingStrictnessLevel::ATTACH_FULL_DEFINITION && hasInnerTables(create))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "ATTACH with a full definition is not supported for {} with inner tables. Use 'ATTACH TABLE {};' to attach "
            "the stored definition, or CREATE it with TO pointing to the existing table",
            create.is_materialized_view ? "a materialized view" : "a TimeSeries table",
            backQuoteIfNeed(create.getTable()));

    /// We have to check access rights again (in case engine was changed).
    if (create.storage && create.storage->engine)
    {
        throwIfEngineIsUnknownAndNotGranted(
            create.storage->engine->name, /*is_database_engine=*/ false, /*required_before=*/ {}, getContext());
        if (create.isTemporary() && create.storage->engine->name != "Memory")
            getContext()->checkAccess(AccessType::CREATE_ARBITRARY_TEMPORARY_TABLE);
        getContext()->checkAccess(AccessType::TABLE_ENGINE, create.storage->engine->name);
    }

    /// A table function inherited by `CREATE TABLE copy AS src` from `src`.
    if (create.as_table_function)
        if (auto access = getRequiredAccessOfTableFunction(
                create.as_table_function->ptr(),
                getAttachContext(create, getContext()),
                isReplayedTableDefinition(mode, create, getContext()),
                mode))
            getContext()->checkAccess(*access);

    /// Before the structure is inferred below, because parsing a table function can replace its arguments with their values.
    if (create.as_table_function && !isReplayedTableDefinition(mode, create, getContext()))
        checkTableFunctionArgumentsAreDeterministic(create.as_table_function->as<ASTFunction &>(), getContext());

    /// If this is a TimeSeries table then we need to normalize list of columns (add missing columns and reorder), and also set inner table engines.
    if (create.is_time_series_table && (isFreshDefinition(mode) || !expectsExistingState(mode)))
        normalizeTimeSeriesDefinition(create, getContext(), mode, is_restore_from_backup);

    TableProperties properties;
    TableLockHolder as_storage_lock;

    /// Whether the table definition is fresh user input, as opposed to metadata read back from disk.
    /// A full-definition `ATTACH TABLE t (...) ENGINE = ...` (with or without `FROM '/path/'`) is CREATE-like
    /// user input that also runs under `LoadingStrictnessLevel::ATTACH`, so it counts as fresh too. Definitions
    /// read back from metadata stored on this server (short `ATTACH TABLE t`, `ATTACH DATABASE`, server restart)
    /// are marked with `attach_short_syntax` or use `FORCE_ATTACH`/`FORCE_RESTORE`. `SECONDARY_CREATE` covers
    /// DDL replay in `Replicated` databases (already validated on the initiator). A `RESTORE` creates new state
    /// from a definition in the backup, so it is validated like a `CREATE`.
    /// A definition replayed on a secondary replica of a `Replicated` database, or reconstructed from metadata stored
    /// in Keeper (`SYSTEM DROP DATABASE REPLICA ... FROM ZKPATH ... WITH TABLES`), can arrive as a plain `CREATE`,
    /// so `mode` alone cannot tell it apart, and `isReplayedTableDefinition` checks the context too.
    const bool is_fresh_definition = !isReplayedTableDefinition(mode, create, getContext());
    /// A stored, replayed or restored definition may predate the check of defaults that always fail.
    const bool reject_always_failing_defaults = is_fresh_definition && !is_restore_from_backup
        && !getContext()->getSettingsRef()[Setting::allow_default_expressions_that_always_fail];

    /// Only a fresh definition, so that a stored table with a text index keeps loading.
    auto check_text_index_allowed = [&](const IndexDescription & index_desc)
    {
        if (isFreshDefinition(mode) && index_desc.type == TEXT_INDEX_NAME && !getContext()->getSettingsRef()[Setting::enable_full_text_index])
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The text index feature is disabled. Enable the setting 'enable_full_text_index' to use it");
    };

    if (create.columns_list)
    {
        if (create.as_table_function && (create.columns_list->indices || create.columns_list->constraints))
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Indexes and constraints are not supported for table functions");

        /// Dictionaries have dictionary_attributes_list instead of columns_list
        chassert(!create.is_dictionary);

        if (create.columns_list->columns)
        {
            /// An ordinary view and an external-target (`TO`) materialized view never evaluate their own
            /// column defaults over an insert block (a `TO` MV forwards inserts to the target using the
            /// target metadata), so a default over a virtual column, or one that always fails, is inert there and must not be rejected.
            const bool defaults_are_computed = !(create.is_ordinary_view || create.is_materialized_view_with_external_target());
            properties.columns = getColumnsDescription(
                *create.columns_list,
                getContext(),
                mode,
                is_restore_from_backup,
                /*check_defaults_over_virtual_columns=*/defaults_are_computed,
                reject_always_failing_defaults && defaults_are_computed);
        }
        else if (create.columns_list->codec_declarations)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Codec declarations require a list of columns");

        if (create.columns_list->indices)
        {
            auto index_context = getAttachContext(create, getContext());
            for (const auto & index : create.columns_list->indices->children)
            {
                constexpr bool is_implicitly_created = false;
                constexpr bool escape_index_filenames = true; /// We don't care about this value because it won't be used
                IndexDescription index_desc = IndexDescription::getIndexFromAST(
                    index->clone(), properties.columns, is_implicitly_created, escape_index_filenames, index_context,
                    /* validate_expressions = */ is_fresh_definition);
                if (properties.indices.has(index_desc.name))
                    throw Exception(ErrorCodes::ILLEGAL_INDEX, "Duplicated index name {} is not allowed. Please use a different index name", backQuoteIfNeed(index_desc.name));

                check_text_index_allowed(index_desc);

                properties.indices.push_back(index_desc);
            }
        }

        if (create.columns_list->projections)
            for (const auto & projection_ast : create.columns_list->projections->children)
            {
                auto projection = ProjectionDescription::getProjectionFromAST(
                    projection_ast, properties.columns, nullptr, getContext(), mode);
                properties.projections.add(std::move(projection));
            }

        /// Do not let a `CHECK` constraint that can never be evaluated (it contains a subquery) into the metadata.
        /// Validate the raw AST before `getConstraintsDescription`: its `TreeRewriter` expands UDFs and executes
        /// scalar subqueries. Only fresh definitions are checked, so an already existing table keeps loading even
        /// if its metadata has one.
        if (is_fresh_definition && create.columns_list->constraints)
            ConstraintsDescription::validateNoSubqueries(create.columns_list->constraints->children, getContext());

        properties.constraints = getConstraintsDescription(
            create.columns_list->constraints, properties.columns, getContext(), /* validate_expressions = */ is_fresh_definition);
    }
    else if (!create.as_table.empty())
    {
        String as_database_name = getContext()->resolveDatabase(create.as_database);
        getContext()->checkAccess(AccessType::SHOW_COLUMNS, as_database_name, create.as_table);
        /// A lazily loaded source reports only its columns, so the indices, projections, constraints
        /// and comment copied below would silently come out empty.
        StoragePtr as_storage = resolveStorageProxyLoading(
            DatabaseCatalog::instance().getTable({as_database_name, create.as_table}, getContext()));

        /// An `Alias` reports its target's metadata, so copying that metadata requires the privilege on the
        /// target that describing the target requires.
        if (const auto * alias = as_storage->as<StorageAlias>();
            alias && !alias->isTargetTableGranted(getContext(), AccessType::SHOW_COLUMNS, {}))
            throw Exception(ErrorCodes::ACCESS_DENIED, "Not enough privileges to describe metadata exposed by {}",
                            StorageID{as_database_name, create.as_table}.getNameForLogs());

        /// as_storage->getColumns() and setEngine(...) must be called under structure lock of other_table for CREATE ... AS other_table.
        as_storage_lock = as_storage->lockForShare(getContext()->getCurrentQueryId(), getContext()->getSettingsRef()[Setting::lock_acquire_timeout]);
        auto as_storage_metadata = as_storage->getInMemoryMetadataPtr(getContext(), false);
        properties.columns = as_storage_metadata->getColumns();
        properties.columns_copied_from_as_table = true;

        /// `SHOW COLUMNS` masks credentials, but the copy can evaluate them, so copying them needs the access `setEngine` needs.
        auto check_access_to_copied_definition = [&](const IAST & definition)
        {
            if (!definition.hasSecretParts())
                return;
            checkAccessToCopyMaskedDefinition(getContext(), as_database_name, create.as_table, {as_storage});
            if (const auto * alias = as_storage->as<StorageAlias>())
                checkAccessToCopyMaskedDefinitionOfAliasTarget(getContext(), *alias, StorageID{as_database_name, create.as_table});
        };

        if (!create.comment && !as_storage_metadata->comment.empty())
            create.set(create.comment, make_intrusive<ASTLiteral>(as_storage_metadata->comment));

        /// Secondary indices and projections make sense only for MergeTree family of storage engines.
        /// We should not copy them for other storages.
        if (create.storage && endsWith(create.storage->engine->name, "MergeTree"))
        {
            /// Copy secondary indexes but only the ones which were not implicitly created. These will be re-generated later again and need
            /// not be copied.
            /// The copied indices become fresh metadata of the new table, so they are validated like on a
            /// plain `CREATE`: an index grandfathered in the source table (e.g. over an `ALIAS` column that
            /// hides an `IN` over a table) must not be copied into it.
            const auto & indices = as_storage_metadata->getSecondaryIndices();
            for (const auto & index : indices)
            {
                if (index.isImplicitlyCreated())
                    continue;

                check_text_index_allowed(index);
                if (is_fresh_definition)
                    properties.indices.push_back(IndexDescription::getIndexFromAST(
                        index.definition_ast, properties.columns, /* is_implicitly_created = */ false, index.escape_filenames,
                        getContext(), /* validate_expressions = */ true));
                else
                    properties.indices.push_back(index);
            }

            /// Copy projections. Like the indices above, the copied projections become fresh metadata of the new table, so they
            /// are analysed like on a plain `CREATE`, e.g. the aggregates in them are checked against the settings of the query.
            if (is_fresh_definition)
            {
                const auto & projections = as_storage_metadata->getProjections();
                for (const auto & projection : projections)
                    properties.projections.add(ProjectionDescription::getProjectionFromAST(
                        projection.definition_ast, properties.columns, nullptr, getContext(), mode));
                for (const auto & definition_ast : projections.getUnavailableDefinitions())
                    properties.projections.addUnavailable(definition_ast->clone());
            }
            else
                properties.projections = as_storage_metadata->getProjections().clone();

            /// CREATE TABLE AS should copy PRIMARY KEY, ORDER BY, and similar clauses.
            /// Note: only supports the source table engine is using the new syntax.
            if (const auto * merge_tree_data = castStorage<MergeTreeData>(as_storage, DeferredTable::Load).get())
            {
                if (merge_tree_data->format_version >= MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
                {
                    if (!create.storage->primary_key && as_storage_metadata->isPrimaryKeyDefined() && as_storage_metadata->hasPrimaryKey())
                    {
                        check_access_to_copied_definition(*as_storage_metadata->getPrimaryKeyAST());
                        create.storage->set(create.storage->primary_key, as_storage_metadata->getPrimaryKeyAST()->clone());
                    }

                    if (!create.storage->partition_by && as_storage_metadata->isPartitionKeyDefined() && as_storage_metadata->hasPartitionKey())
                    {
                        check_access_to_copied_definition(*as_storage_metadata->getPartitionKeyAST());
                        create.storage->set(create.storage->partition_by, as_storage_metadata->getPartitionKeyAST()->clone());
                    }

                    if (!create.storage->order_by && as_storage_metadata->isSortingKeyDefined() && as_storage_metadata->hasSortingKey())
                    {
                        check_access_to_copied_definition(*as_storage_metadata->getSortingKeyAST());
                        create.storage->set(create.storage->order_by, as_storage_metadata->getSortingKeyAST()->clone());
                    }

                    if (!create.storage->sample_by && as_storage_metadata->isSamplingKeyDefined() && as_storage_metadata->hasSamplingKey())
                    {
                        check_access_to_copied_definition(*as_storage_metadata->getSamplingKeyAST());
                        create.storage->set(create.storage->sample_by, as_storage_metadata->getSamplingKeyAST()->clone());
                    }
                }
            }
        }
        else
        {
            /// Only MergeTree support TTL
            properties.columns.resetColumnTTLs();
        }

        /// An engine that refuses column codecs gets the columns without the copied codecs. An encrypting one is kept, so it
        /// is refused rather than the column stored in plaintext.
        if (create.storage && create.storage->engine && StorageFactory::instance().refusesColumnCodecs(create.storage->engine->name))
        {
            /// `Default` in a copied codec stands for a default codec of the table that stores the data, which an `Alias` or
            /// a materialized view forwards to. A source that does not compress the data itself, e.g. `Merge` or
            /// `Distributed`, does not tell which codec that is, so it may be an encrypting one, nor whether the data is sparse.
            StoragePtr source_storage = as_storage;
            std::unordered_set<const IStorage *> visited_storages;
            while (source_storage && visited_storages.insert(source_storage.get()).second)
            {
                if (const auto alias = castStorage<StorageAlias>(source_storage, DeferredTable::Load))
                    source_storage = alias->tryGetTargetTable();
                else if (const auto view = castStorage<StorageMaterializedView>(source_storage, DeferredTable::Load))
                    source_storage = view->tryGetTargetTable();
                else
                    break;
            }
            std::vector<CompressionCodecPtr> source_default_codecs{nullptr};
            bool source_may_be_sparse = false;
            if (const auto * merge_tree_data = source_storage ? castStorage<MergeTreeData>(source_storage, DeferredTable::Load).get() : nullptr)
            {
                const auto source_metadata = merge_tree_data->getInMemoryMetadataPtr(getContext(), false);
                source_default_codecs = merge_tree_data->getPossibleCompressionCodecsForParts(source_metadata);
                source_may_be_sparse = (*merge_tree_data->getSettings())[MergeTreeSetting::ratio_of_defaults_for_sparse_serialization] < 1.0f;
            }
#if USE_SSL
            else if (!source_storage || !StorageFactory::instance().appliesColumnCodecs(source_storage->getName()))
            {
                source_default_codecs = {CompressionCodecFactory::instance().get("AES_128_GCM_SIV")};
                source_may_be_sparse = true;
            }
#endif

            for (const auto & column : as_storage_metadata->getColumns())
            {
                /// A `Quantized` codec also lives in the serialization of the type, see `attachQuantizeSerializationIfNeeded`,
                /// and an `ALIAS` or `MATERIALIZED` column without a codec inherits it from its expression.
                const bool has_quantized_serialization = hasQuantizedCodec(*column.type);
                const bool encrypts = std::ranges::any_of(
                    source_default_codecs, [&](const CompressionCodecPtr & codec) { return hasEncryptingCodec(column, codec, source_may_be_sparse); });
                if ((column.codec || !column.subcolumn_codecs.empty() || has_quantized_serialization) && !encrypts)
                    properties.columns.modify(column.name, [&](ColumnDescription & copied)
                    {
                        copied.codec.reset();
                        copied.subcolumn_codecs.clear();
                        if (has_quantized_serialization)
                            copied.type = DataTypeFactory::instance().get(copied.type->getName());
                    });
            }
        }

        properties.constraints = as_storage_metadata->getConstraints();

        /// The copied constraints become fresh metadata of the new table, so they are validated
        /// like on a plain `CREATE`: a grandfathered `CHECK` constraint with a subquery in the source
        /// table (created before the validation existed) must not be copied into it. The companion
        /// row-count check runs below, for every branch, via `checkExpressionsPreserveRowCount`.
        if (is_fresh_definition)
            ConstraintsDescription::validateNoSubqueries(properties.constraints.getConstraints(), getContext());

        for (const auto & copied :
             {formatColumns(properties.columns),
              formatIndices(properties.indices),
              formatProjections(properties.projections),
              formatConstraints(properties.constraints)})
            check_access_to_copied_definition(*copied);

        /// After the access checks: the validation evaluates the defaults, and an exception can show their values.
        /// The copied columns are a new declaration of them, so they are checked as if they were written in the query.
        if (isFreshDefinition(mode))
        {
            auto copied_columns = make_intrusive<ASTColumns>();
            copied_columns->set(copied_columns->columns, formatColumns(properties.columns));
            if (auto codec_declarations = formatCodecDeclarations(properties.columns); !codec_declarations->children.empty())
                copied_columns->set(copied_columns->codec_declarations, codec_declarations);
            /// The copy keeps the columns of the source as they are, so they are neither made `Nullable` nor flattened here.
            auto validation_context = Context::createCopy(getContext());
            validation_context->setSetting("data_type_default_nullable", false);
            validation_context->setSetting("flatten_nested", false);
            getColumnsDescription(
                *copied_columns,
                validation_context,
                mode,
                is_restore_from_backup,
                /*check_defaults_over_virtual_columns=*/true,
                reject_always_failing_defaults);
        }

        if (create.is_clone_as)
        {
            if (!endsWith(as_storage->getName(), "MergeTree"))
                throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Only support CLONE AS from tables of the MergeTree family");

            if (create.storage)
            {
                if (!endsWith(create.storage->engine->name, "MergeTree"))
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Only support CLONE AS with tables of the MergeTree family");

                /// Ensure that as_storage and the new storage has the same primary key, sorting key and partition key
                auto query_to_string = [](const IAST * ast) { return ast ? ast->formatWithSecretsOneLine() : ""; };

                const String as_storage_sorting_key_str = query_to_string(as_storage_metadata->getSortingKeyAST().get());
                const String as_storage_primary_key_str = query_to_string(as_storage_metadata->getPrimaryKeyAST().get());
                const String as_storage_partition_key_str = query_to_string(as_storage_metadata->getPartitionKeyAST().get());

                const String storage_sorting_key_str = query_to_string(create.storage->order_by);
                const String storage_primary_key_str = query_to_string(create.storage->primary_key);
                const String storage_partition_key_str = query_to_string(create.storage->partition_by);

                if (as_storage_sorting_key_str != storage_sorting_key_str)
                {
                    /// It is possible that the storage only has primary key and an empty sorting key, and as_storage has both primary key and sorting key with the same value.
                    if (as_storage_sorting_key_str != as_storage_primary_key_str || as_storage_sorting_key_str != storage_primary_key_str)
                    {
                        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tables have different ordering");
                    }
                }
                if (as_storage_partition_key_str != storage_partition_key_str)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tables have different partition key");

                if (as_storage_primary_key_str != storage_primary_key_str)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Tables have different primary key");
            }
        }
    }
    else if (create.select)
    {
        if (create.isParameterizedView())
            return properties;

        if (create.aliases_list)
        {
            auto & aliases_children = create.aliases_list->children;
            const auto * select_with_union_query = create.select->as<ASTSelectWithUnionQuery>();

            if (!select_with_union_query)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected ASTSelectWithUnionQuery");

            std::function<void(const ASTPtr &)> apply_aliases = [&](const ASTPtr & node)
            {
                /// Must check ASTSelectIntersectExceptQuery before ASTSelectQuery
                if (const auto * intersect_except = node->as<ASTSelectIntersectExceptQuery>())
                {
                    for (const auto & child : intersect_except->getListOfSelects())
                        apply_aliases(child);
                }
                else if (const auto * select_query = node->as<ASTSelectQuery>())
                {
                    auto select_expression_list = select_query->select();
                    if (!select_expression_list)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "No select expressions in SELECT query");

                    auto & select_expressions = select_expression_list->children;

                    /// Check for asterisks and COLUMNS matchers — we cannot set aliases on them at AST level.
                    for (const auto & expr : select_expressions)
                    {
                        if (expr->as<ASTAsterisk>() || expr->as<ASTQualifiedAsterisk>()
                            || expr->as<ASTColumnsRegexpMatcher>() || expr->as<ASTColumnsListMatcher>()
                            || expr->as<ASTQualifiedColumnsRegexpMatcher>() || expr->as<ASTQualifiedColumnsListMatcher>())
                            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Cannot use column aliases with asterisk (*) or COLUMNS matcher in SELECT list of a view definition. "
                                "Please list the columns explicitly");
                    }

                    if (select_expressions.size() != aliases_children.size())
                    {
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Number of aliases does not match number of expressions in SELECT list");
                    }

                    for (size_t i = 0; i < select_expressions.size(); ++i)
                    {
                        auto & expr = select_expressions[i];
                        const auto & alias_ast = aliases_children[i]->as<ASTIdentifier &>();
                        expr->setAlias(alias_ast.name());
                    }
                }
                else if (const auto * nested_union = node->as<ASTSelectWithUnionQuery>())
                {
                    for (const auto & child : nested_union->list_of_selects->children)
                        apply_aliases(child);
                }
                else
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected AST node inside ASTSelectWithUnionQuery: {}", node->getID());
            };

            const auto & selects = select_with_union_query->list_of_selects->children;
            for (const auto & select : selects)
                apply_aliases(select);
        }

        /// For refreshable materialized views, use the MV's database as context for the view's SELECT analysis.
        /// This ensures unqualified table/view references resolve in the MV's database, not the session's database.
        ContextPtr select_context = getContext();
        if (create.is_materialized_view && create.refresh_strategy)
        {
            auto mv_context = Context::createCopy(getContext());
            mv_context->setCurrentDatabase(create.getDatabase());
            select_context = mv_context;
        }
        /// The query of a view is a stored definition; `CREATE TABLE ... AS SELECT` is not.
        if (create.isView())
        {
            auto view_context = Context::createCopy(select_context);
            view_context->setAllowCompoundTableIdentifierQualification(false);
            select_context = view_context;
        }

        SharedHeader as_select_sample = InterpreterSelectQueryAnalyzer::getSampleBlock(create.select->clone(),
            select_context,
            SelectQueryOptions{}.analyze().checkSubqueryTableAccess());

        auto columns_from_select = as_select_sample->getNamesAndTypesList();
        if (!expectsExistingState(mode))
        {
            /// A fresh `...State(...)` result type already spells its state version out, but an
            /// inferred type can also come from an unversioned source (a `CREATE TABLE ... AS SELECT`
            /// over an old table), so the version is pinned into the inferred types the same way it
            /// is pinned into explicitly declared ones (see `getColumnType`) for it to reach the
            /// stored metadata. On ATTACH the types are re-inferred rather than read from legacy
            /// metadata, so they keep denoting the default version, as before.
            for (auto & column : columns_from_select)
                pinCurrentStateVersionToAggregateFunctions(column.type);
        }
        properties.columns = ColumnsDescription(std::move(columns_from_select));
        properties.columns_inferred_from_select_query = true;
    }
    else if (create.as_table_function)
    {
        /// Table function without columns list.
        auto table_function_ast = create.as_table_function->ptr();
        auto table_function = TableFunctionFactory::instance().get(
            table_function_ast, getContext(), isReplayedTableDefinition(mode, create, getContext()), /* creates_table = */ true, mode);
        throwIfTableFunctionCannotBeUsedToCreateTable(table_function_ast, *table_function, getContext());

        /// Classify the table function before inferring the structure from it: the inference opens and
        /// reads the source, which would turn a deterministic rejection into a file or access error.
        /// The same check runs in `doCreateTable` for a definition with an explicit column list.
        if (!create.isTemporary()
            && isOnlyReplicatedEngineAllowed(mode, DatabaseCatalog::instance().tryGetDatabase(create.getDatabase()), getContext())
            && table_function->hasUnreplicatedTableDataOnDisk())
            throwUnreplicatedTableDataNotAllowed();

        properties.columns = table_function->getActualTableStructureWithAccess(getContext(), /*is_insert_query*/ true);
    }
    else if (create.is_dictionary)
    {
        /// The dictionary reads its attribute types with `getStoredDataType`, so reject the legacy spellings here, like `getColumnType`.
        /// The recovery of a `Replicated` database replays stored definitions as `CREATE` queries, keep them loading.
        if (mode == LoadingStrictnessLevel::CREATE && !getContext()->isRecoveryFromStoredMetadata() && create.dictionary_attributes_list)
            for (const auto & attribute : create.dictionary_attributes_list->children)
                (void)DataTypeFactory::instance().get(attribute->as<ASTDictionaryAttributeDeclaration &>().type);

        if (!create.dictionary || !create.dictionary->source)
            return {};

        /// Evaluate expressions (like currentDatabase() or tcpPort()) in dictionary source definition.
        NormalizeAndEvaluateConstantsVisitor::Data visitor_data{getContext()};
        NormalizeAndEvaluateConstantsVisitor visitor(visitor_data);
        visitor.visit(create.dictionary->source->ptr());

        return {};
    }
    else if (create.isView())
        throw Exception(
            ErrorCodes::INCORRECT_QUERY, "SELECT query is not specified for {}", create.is_materialized_view ? "MaterializedView" : "View");
    else if (!create.storage || !create.storage->engine)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected application state. CREATE query is missing either its storage or engine.");
    /// We can have queries like "CREATE TABLE <table> ENGINE=<engine>" if <engine>
    /// supports schema inference (will determine table structure in it's constructor).
    else if (!StorageFactory::instance().getStorageFeatures(create.storage->engine->name).supports_schema_inference)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Incorrect CREATE query: required list of column descriptions or AS section or SELECT.");

    /// Even if query has list of columns, canonicalize it (unfold Nested columns).
    if (!create.columns_list)
        create.set(create.columns_list, make_intrusive<ASTColumns>());

    /// A constraint expression is evaluated per block and read by block row, so an `arrayJoin` inside it
    /// checks a row against another row's value, or reads past the end of a shorter column. And a second
    /// declaration of a name is reachable only once the first one has been dropped. Screened for
    /// every definition the user supplies now - an explicit column list, a full-definition `ATTACH`, and
    /// the `AS src` / `CLONE AS src` copy of the constraints of another table, which may have been stored
    /// by a version without these checks. A replay of stored metadata is not screened, so such a table
    /// still attaches.
    if (isFreshDefinition(mode))
    {
        properties.constraints.checkExpressionsPreserveRowCount();
        properties.constraints.checkNamesAreUnique();

        for (const auto & index : properties.indices)
            checkTextIndexPreAndPostProcessorPermissions(index, getContext());
    }

    /// An internal CREATE repeats a stored or already checked definition, e.g. the target a refreshable view re-creates.
    if (!internal && !isReplayedTableDefinition(mode, create, getContext()))
    {
        for (const auto & [name, _] : properties.columns.getColumnTTLs())
            if (!properties.columns.hasPhysical(name))
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot set TTL for {} column {}: it is not stored",
                    toString(properties.columns.get(name).default_desc.kind), backQuote(name));

        /// The inner tables of a `TimeSeries` table are created from these declarations by internal CREATEs.
        if (create.targets)
        {
            for (const auto & target : create.targets->targets)
            {
                const auto * inner_columns = target.inner_columns ? target.inner_columns->as<ASTColumns>() : nullptr;
                if (!inner_columns || !inner_columns->columns)
                    continue;
                for (const auto & child : inner_columns->columns->children)
                {
                    const auto & column = child->as<ASTColumnDeclaration &>();
                    if (column.getTTL()
                        && (column.default_specifier == ColumnDefaultSpecifier::Alias || column.default_specifier == ColumnDefaultSpecifier::Ephemeral))
                        throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Cannot set TTL for {} column {}: it is not stored",
                            toString(column.default_specifier), backQuote(column.name));
                }
            }
        }
    }

    ASTPtr new_columns = formatColumns(properties.columns);
    ASTPtr new_codec_declarations = formatCodecDeclarations(properties.columns);
    ASTPtr new_indices = formatIndices(properties.indices);
    ASTPtr new_constraints = formatConstraints(properties.constraints);
    ASTPtr new_projections = formatProjections(properties.projections);

    create.columns_list->setOrReplace(create.columns_list->columns, new_columns);
    create.columns_list->setOrReplace(create.columns_list->codec_declarations, new_codec_declarations);
    create.columns_list->setOrReplace(create.columns_list->indices, new_indices);
    create.columns_list->setOrReplace(create.columns_list->constraints, new_constraints);
    create.columns_list->setOrReplace(create.columns_list->projections, new_projections);

    validateTableStructure(create, properties, mode);

    if (mode == LoadingStrictnessLevel::CREATE)
        materializeBlockColumnSettings(create);

    chassert(as_database_saved.empty() && as_table_saved.empty());
    std::swap(create.as_database, as_database_saved);
    std::swap(create.as_table, as_table_saved);
    if (!as_table_saved.empty())
        create.is_create_empty = false;

    /// `CLONE AS` and restoring from a backup attach existing data parts, which are physically laid out
    /// in the original order. Flipping the stored `ORDER BY` to `DESC` for them would make the metadata
    /// disagree with the data on disk, so the rewrite is skipped for these.
    /// Internal queries are skipped too, because they create hidden inner tables from definitions which
    /// the outer query has already rewritten. This includes an internal `TimeSeries` table, e.g. the one
    /// behind `CREATE MATERIALIZED VIEW ... ENGINE = TimeSeries`: the default engines of its own inner tables
    /// are added only above by `normalizeTimeSeriesDefinition` and are not persisted in the definition of the
    /// view, so a restore from a backup would regenerate them with the original keys and attach parts sorted
    /// by the reversed keys. Such inner tables keep the original keys.
    /// Definitions re-derived from stored metadata (e.g. `SYSTEM DROP DATABASE REPLICA ... FROM ZKPATH ... WITH TABLES`
    /// or the recovery of a lost replica of a `Replicated` database) are skipped as well: they describe tables
    /// which already exist elsewhere and must match the metadata stored in Keeper.
    if (!internal && !create.is_clone_as && !is_restore_from_backup
        && !getContext()->isRecoveryFromStoredMetadata()
        && mode == LoadingStrictnessLevel::CREATE
        && getContext()->getSettingsRef()[Setting::force_primary_key_reverse_order])
    {
        applyForceReverseOrder(create);
    }

    return properties;
}

void InterpreterCreateQuery::validateTableStructure(const ASTCreateQuery & create,
                                                    const InterpreterCreateQuery::TableProperties & properties,
                                                    LoadingStrictnessLevel mode) const
{
    /// Check for duplicates
    std::set<String> all_columns;
    for (const auto & column : properties.columns)
    {
        if (!all_columns.emplace(column.name).second)
            throw Exception(ErrorCodes::DUPLICATE_COLUMN, "Column {} already exists", backQuoteIfNeed(column.name));
    }

    const auto & settings = getContext()->getSettingsRef();

    /// A view stores no data of its own, so the gates on types chosen for storage do not apply to it;
    /// a materialized view's inner table is created by its own statement and validated there.
    /// `RESTORE` and replica replays load types that were accepted when the table was created.
    if (isFreshDefinition(mode) && !create.isView())
    {
        DataTypeValidationSettings validation_settings(settings);
        /// A replay can arrive as a plain `CREATE` (see `isReplayedTableDefinition`) and may come from an older version.
        validation_settings.validate_type_name_depth = !isReplayedTableDefinition(mode, create, getContext());
        /// `ATTACH` and a DDL worker pin version 0 on unversioned state type names.
        if (create.attach || getContext()->isDDLOrOnClusterInternal())
            validation_settings.allow_suspicious_aggregate_function_version_0 = true;
        for (const auto & name_and_type_pair : properties.columns.getAllPhysical())
        {
            validateDataType(name_and_type_pair.type, validation_settings);
            validateAggregateFunctionTypes(name_and_type_pair.type, settings);
        }

        /// `ALIAS` and `EPHEMERAL` columns are persisted by their type name too.
        DataTypeValidationSettings version_0_settings;
        version_0_settings.allow_suspicious_aggregate_function_version_0 = validation_settings.allow_suspicious_aggregate_function_version_0;
        version_0_settings.validate_nested_types = validation_settings.validate_nested_types;
        version_0_settings.validate_type_name_depth = validation_settings.validate_type_name_depth;
        for (const auto & name_and_type_pair : properties.columns.getAliases())
            validateDataType(name_and_type_pair.type, version_0_settings);
        for (const auto & name_and_type_pair : properties.columns.getEphemeral())
            validateDataType(name_and_type_pair.type, version_0_settings);
    }
}

SharedHeader InterpreterCreateQuery::getMaterializedViewSampleBlock(const ASTCreateQuery & create) const
{
    /// We should treat SELECT as an initial query in order to properly analyze it.
    auto context = Context::createCopy(getContext());
    context->setQueryKindInitial();
    context->setAllowCompoundTableIdentifierQualification(false);

    /// For refreshable materialized views, use the MV's database as context.
    /// This ensures unqualified references resolve in the MV's database, not session's database.
    if (create.refresh_strategy)
        context->setCurrentDatabaseUnchecked(create.getDatabase());

    return InterpreterSelectQueryAnalyzer::getSampleBlock(create.select->clone(),
        context,
        SelectQueryOptions{}.analyze().createView().checkSubqueryTableAccess());
}

void InterpreterCreateQuery::checkAccessForTablesOfMaterializedView(const ASTCreateQuery & create) const
{
    try
    {
        (void)getMaterializedViewSampleBlock(create);
    }
    catch (Exception & e)
    {
        if (e.code() == ErrorCodes::ACCESS_DENIED)
            throw;

        /// The query cannot be analyzed, for example a table or a named collection is missing. Then the rights are checked
        /// for every table that it names. A table function checks its rights when the view runs.
        const auto dependencies = getDependenciesFromCreateQuery(
            getContext()->getGlobalContext(), {create.getDatabase(), create.getTable()}, query_ptr, getContext()->getCurrentDatabase(),
            /*can_throw=*/ false, /*validate_current_database=*/ false);
        for (const auto & table : dependencies.dependencies)
            getContext()->checkAccess(AccessType::SELECT, table.database, table.table);
        if (dependencies.mv_from_dependency)
            getContext()->checkAccess(AccessType::SELECT, *dependencies.mv_from_dependency);
    }
}

void InterpreterCreateQuery::validateMaterializedViewColumnsAndEngine(const ASTCreateQuery & create, const TableProperties & properties)
{
    /// This is not strict validation, just catches common errors that would make the view not work.
    /// It's possible to circumvent these checks by ALTERing the view or target table after creation;
    /// we should probably do some of these checks on ALTER as well.

    NamesAndTypesList all_output_columns;
    bool check_columns = false;
    if (create.hasTargetTableID(ViewTarget::To))
    {
        StoragePtr to_table;
        try
        {
            to_table = DatabaseCatalog::instance().getTable(
                create.getTargetTableID(ViewTarget::To), getContext());
        }
        catch (...)
        {
            if (!getContext()->getSettingsRef()[Setting::allow_materialized_view_with_bad_select])
                throw;
        }

        if (to_table)
        {
            auto to_table_metadata = to_table->getInMemoryMetadataPtr(getContext(), false);
            all_output_columns = to_table_metadata->getSampleBlockInsertable().getNamesAndTypesList();
            check_columns = true;
        }
    }
    else if (!properties.columns_inferred_from_select_query)
    {
        all_output_columns = properties.columns.getInsertable();
        check_columns = true;
    }

    SharedHeader input_block;

    if (check_columns)
    {
        try
        {
            input_block = getMaterializedViewSampleBlock(create);
        }
        catch (Exception & e)
        {
            if (e.code() == ErrorCodes::ACCESS_DENIED)
                throw;

            if (!getContext()->getSettingsRef()[Setting::allow_materialized_view_with_bad_select])
                throw;
            check_columns = false;
        }
    }

    /// The analysis above checks the rights for the tables that the query reads; inferring the columns analyzed the query too.
    if (!check_columns && !properties.columns_inferred_from_select_query)
        checkAccessForTablesOfMaterializedView(create);

    if (check_columns)
    {
        std::unordered_map<std::string_view, DataTypePtr> output_types;
        for (const NameAndTypePair & nt : all_output_columns)
            output_types[nt.name] = nt.type;

        ColumnsWithTypeAndName input_columns;
        ColumnsWithTypeAndName output_columns;
        for (const auto & input_column : *input_block)
        {
            auto it = output_types.find(input_column.name);
            if (it != output_types.end())
            {
                input_columns.push_back(input_column.cloneEmpty());
                output_columns.push_back(ColumnWithTypeAndName(it->second->createColumn(), it->second, input_column.name));
            }
            else if (create.refresh_strategy || !getContext()->getSettingsRef()[Setting::allow_materialized_view_with_bad_select])
            {
                throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "SELECT query outputs column with name '{}', which is not found in the target table. Use 'AS' to assign alias that matches a column name", input_column.name);
            }
        }

        if (input_columns.empty())
            throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "None of the columns produced by the SELECT query are present in the target table. Use 'AS' to assign aliases that match column names");

        ActionsDAG::makeConvertingActions(
            input_columns,
            output_columns,
            ActionsDAG::MatchColumnsMode::Position,
            getContext()
        );
    }
}

namespace
{
    void setDefaultTableEngine(ASTStorage & storage, DefaultTableEngine engine)
    {
        if (engine == DefaultTableEngine::None)
            throw Exception(ErrorCodes::ENGINE_REQUIRED, "Table engine is not specified in CREATE query");

        auto engine_ast = make_intrusive<ASTFunction>();
        engine_ast->name = SettingFieldDefaultTableEngine(engine).toString();
        engine_ast->setNoEmptyArgs(true);
        storage.set(storage.engine, engine_ast);
    }

    /// Merge the storage settings of the source table (in `CREATE TABLE x AS y`) into the settings
    /// explicitly specified for the new table. The explicitly specified settings take precedence;
    /// the rest are inherited from the source table.
    void mergeStorageSettings(ASTStorage & storage, const ASTSetQuery * source_settings)
    {
        if (!source_settings || source_settings->changes.empty())
            return;

        if (!storage.settings)
        {
            storage.set(storage.settings, source_settings->clone());
            return;
        }

        /// A later occurrence of a repeated source setting replaces the earlier one, as it does in the source table.
        /// It moves to the end, so it also stays after an alias of the same setting, which is applied in order too.
        /// An explicit setting wins over an inherited one also when either is spelled as an alias.
        std::unordered_set<String> explicit_names;
        for (const auto & change : storage.settings->changes)
            explicit_names.emplace(MergeTreeSettings::resolveName(change.name));
        auto & changes = storage.settings->changes;
        for (const auto & change : source_settings->changes)
        {
            if (explicit_names.contains(String(MergeTreeSettings::resolveName(change.name))))
                continue;
            std::erase_if(changes, [&](const SettingChange & existing) { return existing.name == change.name; });
            changes.push_back(change);
        }
    }

    /// Inherit the storage definition of the source table (in `CREATE TABLE x AS y <storage_clauses>` without
    /// an explicit ENGINE) into the partial storage definition of the new table. The engine and every storage
    /// clause (PARTITION BY, PRIMARY KEY, ORDER BY, SAMPLE BY, TTL, UNIQUE KEY) that was not explicitly
    /// specified for the new table is taken from the source; explicitly specified clauses (and individual
    /// SETTINGS) take precedence. This preserves the full inheritance of plain `CREATE TABLE x AS y` (engine,
    /// keys, TTL, ...) while still allowing individual clauses and settings to be overridden, and it also
    /// works when the source is a materialized view whose inherited engine lives in its inner storage.
    void inheritStorageFromSource(ASTStorage & storage, const ASTStorage & source)
    {
        /// We only reach this for `CREATE TABLE x AS y <storage_clauses>` without an explicit ENGINE.
        chassert(!storage.engine);
        if (source.engine)
            storage.set(storage.engine, source.engine->clone());

        if (!storage.partition_by && source.partition_by)
            storage.set(storage.partition_by, source.partition_by->clone());
        if (!storage.primary_key && source.primary_key)
            storage.set(storage.primary_key, source.primary_key->clone());
        if (!storage.order_by && source.order_by)
            storage.set(storage.order_by, source.order_by->clone());
        if (!storage.sample_by && source.sample_by)
            storage.set(storage.sample_by, source.sample_by->clone());
        if (!storage.ttl_table && source.ttl_table)
            storage.set(storage.ttl_table, source.ttl_table->clone());
        if (!storage.unique_key && source.unique_key)
            storage.set(storage.unique_key, source.unique_key->clone());

        mergeStorageSettings(storage, source.settings);
    }

    void setNullTableEngine(ASTStorage & storage)
    {
        storage.forEachPointerToChild([](IAST ** ptr, boost::intrusive_ptr<IAST> *)
        {
            *ptr = nullptr;
        });
        /// children keeps the old nodes, and hasSecretParts reads them
        storage.children.clear();

        auto engine_ast = make_intrusive<ASTFunction>();
        engine_ast->name = "Null";
        engine_ast->setNoEmptyArgs(true);
        storage.set(storage.engine, engine_ast);
    }

    /// For external tables with the `restore_replace_external_engines_to_null` setting we replace external
    /// engines with the `Null` table engine. This must run after the engine has been resolved, whether it
    /// was specified explicitly or inherited from the source table of `CREATE TABLE x AS y` (both the partial
    /// storage clause and the plain `AS` forms inherit the source engine, so both must be replaced).
    bool isExternalEngineReplacedWithNull(const ASTStorage & storage, bool enabled)
    {
        return enabled && storage.engine
            && StorageFactory::instance().getStorageFeatures(storage.engine->name).source_access_type.has_value();
    }

    void replaceExternalEngineWithNullIfNeeded(ASTStorage & storage, bool enabled)
    {
        if (isExternalEngineReplacedWithNull(storage, enabled))
            setNullTableEngine(storage);
    }

    void setNullDictionarySourceIfExternal(ASTCreateQuery & create_query, const ContextPtr & context)
    {
        /// Nothing to replace: a definition without a source is rejected later by `getDictionaryConfigurationFromAST`.
        if (!create_query.dictionary || !create_query.dictionary->source)
            return;

        ASTDictionary & dict = *create_query.dictionary;
        if (Poco::toLower(dict.source->name) == "clickhouse")
        {
            /// `getDictionaryConfigurationFromAST` rejects functions, so evaluate constants such as `currentDatabase()` first.
            NormalizeAndEvaluateConstantsVisitor::Data visitor_data{context};
            NormalizeAndEvaluateConstantsVisitor visitor(visitor_data);
            visitor.visit(dict.source->ptr());

            auto config = getDictionaryConfigurationFromAST(create_query, Context::getGlobalContextInstance());
            auto info = getInfoIfClickHouseDictionarySource(config, Context::getGlobalContextInstance());
            if (info && info->is_local)
                return;
        }
        auto source_ast = make_intrusive<ASTFunctionWithKeyValueArguments>();
        source_ast->name = "null";
        source_ast->elements = make_intrusive<ASTExpressionList>();
        source_ast->children.push_back(source_ast->elements);
        dict.set(dict.source, source_ast);
        /// The SQL security of a dictionary belongs to its `ClickHouse` source, which is gone.
        create_query.reset(create_query.sql_security);
    }

    /// The SQL security of a dictionary says who runs the queries of its `ClickHouse` source when the source is
    /// this server and names no credentials: then there is no user to authenticate as. It is like a refreshable
    /// materialized view: the data is loaded in the background and is shared by everyone who reads the dictionary.
    /// Refuses the clause where it cannot be applied, and writes the default one (the creator is the definer)
    /// if `access_control_improvements.dictionaries_without_credentials_use_sql_security` is enabled.
    /// A dictionary without the clause reads such a source as the `default` user with an empty password.
    void prepareSQLSecurityOfDictionary(
        ASTCreateQuery & create, const ContextPtr & context, const String & database_name, LoadingStrictnessLevel mode)
    {
        /// A replayed definition was checked where it was created, and it keeps what was written there.
        if (!isFreshDefinition(mode))
            return;

        const bool without_credentials = isClickHouseDictionarySourceWithoutCredentials(create);

        if (!create.sql_security)
        {
            /// Without a user there is nobody to be the definer (a query of the server itself, or a host of
            /// an `ON CLUSTER` query that does not run as the initiator's user).
            if (!without_credentials || !context->getUserID()
                || !context->getAccessControl().doDictionariesWithoutCredentialsUseSQLSecurity())
                return;

            /// A source that is another server, or that takes credentials from its named collection,
            /// authenticates there as before.
            if (!getClickHouseDictionarySourceEndpoint(create, context, database_name).readsFromThisServerWithoutCredentials())
                return;

            create.set(create.sql_security, make_intrusive<ASTSQLSecurity>());
        }
        /// Not on `RESTORE`: the definition was checked where it was created, and the address of its source may not
        /// resolve yet. The source refuses the clause that it cannot apply when it is created.
        else if (mode != LoadingStrictnessLevel::RESTORE)
        {
            static constexpr auto what_it_does = "it sets the user who runs the queries of the source on this server";

            if (!without_credentials)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "SQL SECURITY can be specified only for a dictionary with the ClickHouse source without `user` and `password`: {}",
                    what_it_does);

            const auto endpoint = getClickHouseDictionarySourceEndpoint(create, context, database_name);
            if (endpoint.has_credentials)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "SQL SECURITY cannot be specified for a dictionary whose ClickHouse source takes `user` or `password` "
                    "from a named collection: {}", what_it_does);
            if (!endpoint.is_local)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "SQL SECURITY cannot be specified for a dictionary whose ClickHouse source is another server: {}",
                    what_it_does);
        }

        auto & sql_security = create.sql_security->as<ASTSQLSecurity &>();
        if (!sql_security.type)
        {
            sql_security.type = SQLSecurityType::DEFINER;
            if (!sql_security.definer)
                sql_security.is_definer_current_user = true;
        }

        if (sql_security.type == SQLSecurityType::INVOKER)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "SQL SECURITY INVOKER can't be specified for a dictionary: its data is loaded once for all users");

        /// `processSQLSecurityOption` would turn it into `SQL SECURITY INVOKER`.
        if (sql_security.is_definer_current_user && context->getUserName().empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot resolve DEFINER = CURRENT_USER of a dictionary without a current user");
    }

    ASTs * getEngineArgsFromCreateQuery(ASTCreateQuery & create_query)
    {
        ASTStorage * storage_def = create_query.storage;
        if (!storage_def)
            return nullptr;

        if (!storage_def->engine)
            return nullptr;

        const ASTFunction & engine_def = *storage_def->engine;
        if (!engine_def.arguments)
            return nullptr;

        return &engine_def.arguments->children;
    }

    bool hasColumnsWithDynamicStructure(const ColumnsDescription & columns)
    {
        return std::any_of(columns.begin(), columns.end(),
            [](const auto & column)
            {
               return column.type->hasDynamicStructure();
            });
    }

}

String InterpreterCreateQuery::getDatabaseDefaultTableEngineName(const ASTCreateQuery & create, ContextPtr local_context)
{
    if (!create.as_table.empty() || create.is_materialized_view)
        return {};
    if (create.storage && create.storage->engine)
        return {};

    auto database = DatabaseCatalog::instance().tryGetDatabase(local_context->resolveDatabase(create.getDatabase()));
    if (!database)
        return {};
    return database->getDefaultTableEngineName(create.getTable());
}

void InterpreterCreateQuery::setEngine(ASTCreateQuery & create) const
{
    if (create.as_table_function)
    {
        if (getContext()->getSettingsRef()[Setting::restore_replace_external_table_functions_to_null])
        {
            const auto & factory = TableFunctionFactory::instance();

            auto properties = factory.tryGetProperties(create.as_table_function->as<ASTFunction>()->name);
            if (properties && properties->allow_readonly)
                return;
            if (!create.storage)
            {
                auto storage_ast = make_intrusive<ASTStorage>();
                create.set(create.storage, storage_ast);
            }
            else
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Storage should not be created yet, it's a bug.");
            create.reset(create.as_table_function);
            setNullTableEngine(*create.storage);
        }
        return;
    }

    if (create.is_dictionary && getContext()->getSettingsRef()[Setting::restore_replace_external_dictionary_source_to_null])
        setNullDictionarySourceIfExternal(create, getContext());

    if (create.is_dictionary || create.is_ordinary_view)
        return;

    if (create.isTemporary())
    {
        /// Some part of storage definition is specified, but ENGINE is not: just set the one from default_temporary_table_engine setting.

        if (!create.cluster.empty())
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Temporary tables cannot be created with ON CLUSTER clause");

        if (!create.storage)
        {
            auto storage_ast = make_intrusive<ASTStorage>();
            create.set(create.storage, storage_ast);
        }

        if (!create.storage->engine)
            setDefaultTableEngine(*create.storage, getContext()->getSettingsRef()[Setting::default_temporary_table_engine].value);

        StorageFactory::instance().checkTemporaryTableEngine(create.storage->engine->name, getContext());
        return;
    }

    if (create.is_materialized_view)
    {
        /// A materialized view with an external target doesn't need a table engine.
        if (create.is_materialized_view_with_external_target())
            return;

        if (auto * to_engine = create.getTargetInnerEngine(ViewTarget::To))
        {
            /// This materialized view already has a storage definition.
            if (!to_engine->engine)
            {
                /// Some part of storage definition (such as PARTITION BY) is specified, but ENGINE is not: just set default one.
                setDefaultTableEngine(*to_engine, getContext()->getSettingsRef()[Setting::default_table_engine].value);
            }
            return;
        }
    }

    if (auto engine_name = getDatabaseDefaultTableEngineName(create, getContext()); !engine_name.empty())
    {
        if (!create.storage)
            create.set(create.storage, make_intrusive<ASTStorage>());

        auto engine_ast = make_intrusive<ASTFunction>();
        engine_ast->name = std::move(engine_name);
        engine_ast->setNoEmptyArgs(true);
        create.storage->set(create.storage->engine, engine_ast);
        return;
    }

    /// We'll try to extract a storage definition from clause `AS`:
    ///     CREATE TABLE table_name AS other_table_name [storage_clauses]
    /// It is needed both when no storage clause is specified at all and when storage clauses such as
    /// PARTITION BY, ORDER BY or SETTINGS are specified without an explicit ENGINE: in the latter case
    /// the engine and the settings are inherited from `other_table_name`.
    boost::intrusive_ptr<ASTStorage> storage_def;
    if (!create.as_table.empty() && (!create.storage || !create.storage->engine))
    {
        /// NOTE Getting the structure from the table specified in the AS is done not atomically with the creation of the table.

        String as_database_name = getContext()->resolveDatabase(create.as_database);
        String as_table_name = create.as_table;

        /// check SHOW COLUMNS first, else the error tells a user who cannot see the table that it
        /// holds credentials
        getContext()->checkAccess(AccessType::SHOW_COLUMNS, as_database_name, as_table_name);

        ASTPtr as_create_ptr = DatabaseCatalog::instance().getDatabase(as_database_name)->getCreateTableQuery(as_table_name, getContext());

        const auto & as_create = as_create_ptr->as<ASTCreateQuery &>();

        const String qualified_name = backQuoteIfNeed(as_database_name) + "." + backQuoteIfNeed(as_table_name);

        /// SHOW CREATE TABLE masks credentials, so a copy of them gives the source data to a user who
        /// cannot read all of it. SHOW COLUMNS already shows the rest
        auto check_access_to_inherited_definition = [&](const IAST & definition)
        {
            if (definition.hasSecretParts())
                checkAccessToCopyMaskedDefinition(getContext(), as_database_name, as_table_name);
        };

        if (as_create.is_ordinary_view)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Cannot CREATE a table AS {}, it is a View", qualified_name);

        if (as_create.is_materialized_view_with_external_target())
        {
            throw Exception(
                ErrorCodes::INCORRECT_QUERY,
                "Cannot CREATE a table AS {}, it is a Materialized View without storage. Use \"AS {}\" instead",
                qualified_name,
                as_create.getTargetTableID(ViewTarget::To).getFullTableName());
        }

        if (as_create.is_dictionary)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Cannot CREATE a table AS {}, it is a Dictionary", qualified_name);

        if (as_create.is_materialized_view)
        {
            storage_def = as_create.getTargetInnerEngine(ViewTarget::To);
        }
        else if (as_create.as_table_function)
        {
            /// The source table is backed by a table function. Forward the table function only when no storage
            /// clauses were specified for the new table; otherwise keep the explicit storage definition.
            if (!create.storage)
            {
                check_access_to_inherited_definition(*as_create.as_table_function);
                create.set(create.as_table_function, as_create.as_table_function->ptr());
                return;
            }
        }
        else if (as_create.is_time_series_table)
        {
            /// Only the engine is inherited here: the settings and the inner tables are copied (and their secrets checked) by normalizeTimeSeriesDefinition.
            storage_def = make_intrusive<ASTStorage>();
            storage_def->set(storage_def->engine, as_create.storage->engine->clone());
            create.is_time_series_table = true;
        }
        else if (as_create.storage)
        {
            storage_def = boost::static_pointer_cast<ASTStorage>(as_create.storage->ptr());
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot set engine, it's a bug.");
        }

        if (storage_def)
        {
            /// check what the server stores: settings in this query replace the source settings, and
            /// Null can replace an external engine
            auto inherited = boost::static_pointer_cast<ASTStorage>(storage_def->clone());
            if (create.storage)
            {
                /// inheritStorageFromSource keeps the clauses this query gives, so drop them here too
                if (create.storage->partition_by)
                    inherited->reset(inherited->partition_by);
                if (create.storage->primary_key)
                    inherited->reset(inherited->primary_key);
                if (create.storage->order_by)
                    inherited->reset(inherited->order_by);
                if (create.storage->sample_by)
                    inherited->reset(inherited->sample_by);
                if (create.storage->ttl_table)
                    inherited->reset(inherited->ttl_table);
                if (create.storage->unique_key)
                    inherited->reset(inherited->unique_key);
                if (inherited->settings && create.storage->settings)
                    for (const auto & change : create.storage->settings->changes)
                        inherited->settings->changes.removeSetting(change.name);
            }
            replaceExternalEngineWithNullIfNeeded(
                *inherited, getContext()->getSettingsRef()[Setting::restore_replace_external_engines_to_null]);

            check_access_to_inherited_definition(*inherited);
        }
    }

    if (create.storage)
    {
        /// This table already has a (possibly partial) storage definition.
        if (!create.storage->engine)
        {
            if (storage_def && storage_def->engine)
            {
                /// `CREATE TABLE x AS y [storage_clauses]` without an explicit ENGINE: inherit the engine of `y`
                /// together with every storage clause (keys, TTL, ...) that was not explicitly specified, and
                /// merge its settings under the explicitly specified ones (the latter take precedence).
                inheritStorageFromSource(*create.storage, *storage_def);
            }
            else
            {
                /// Some part of storage definition (such as PARTITION BY) is specified, but ENGINE is not: just set default one.
                setDefaultTableEngine(*create.storage, getContext()->getSettingsRef()[Setting::default_table_engine].value);
            }
        }

        /// For external tables with the restore_replace_external_engines_to_null setting we replace external
        /// engines with the Null table engine, whether the engine was specified explicitly or inherited.
        replaceExternalEngineWithNullIfNeeded(
            *create.storage, getContext()->getSettingsRef()[Setting::restore_replace_external_engines_to_null]);
        return;
    }

    if (!storage_def)
    {
        /// Set ENGINE by default.
        storage_def = make_intrusive<ASTStorage>();
        setDefaultTableEngine(*storage_def, getContext()->getSettingsRef()[Setting::default_table_engine].value);
    }

    /// Use the found table engine to modify the create query.
    if (create.is_materialized_view)
        create.setTargetInnerEngine(ViewTarget::To, storage_def);
    else
    {
        /// A plain `CREATE TABLE x AS y` without any storage clause reaches here with the engine inherited from
        /// the source table. The external-engine replacement must run for it too, consistently with the partial
        /// storage clause path above; otherwise `CREATE TABLE x AS url_src` would keep the external engine while
        /// `CREATE TABLE x AS url_src ORDER BY ...` becomes Null.
        replaceExternalEngineWithNullIfNeeded(
            *storage_def, getContext()->getSettingsRef()[Setting::restore_replace_external_engines_to_null]);
        create.set(create.storage, storage_def);
    }
}

void InterpreterCreateQuery::rewriteTableFunctionToTableEngine(ASTCreateQuery & create, TableProperties & properties, LoadingStrictnessLevel mode) const
{
    /// Only the server that receives a new definition rewrites it; `ON CLUSTER` hosts and replays store it as given.
    if (!create.as_table_function || create.storage || mode != LoadingStrictnessLevel::CREATE
        || isReplayedTableDefinition(mode, create, getContext()) || internal || getContext()->isDDLOrOnClusterInternal()
        || create.isTemporary() || create.is_clone_as
        || !getContext()->getServerSettings()[ServerSetting::create_table_as_table_function_with_engine])
        return;

    /// A copy is parsed, because parsing may change the arguments.
    auto table_function = TableFunctionFactory::instance().get(
        create.as_table_function->clone(), getContext(), /*is_replayed_definition=*/ false, /*creates_table=*/ true);

    ASTPtr storage = table_function->getTableEngineDefinition();
    if (!storage)
        return;

    /// The engine refuses a column `TTL` and subcolumn codecs, which columns copied `AS` another table may have.
    if (properties.columns_copied_from_as_table)
    {
        properties.columns.clearColumnTTLs();
        properties.columns.clearSubcolumnCodecs();
        create.columns_list->setOrReplace(create.columns_list->columns, formatColumns(properties.columns));
        create.columns_list->setOrReplace(create.columns_list->codec_declarations, formatCodecDeclarations(properties.columns));
    }

    create.reset(create.as_table_function);
    create.set(create.storage, storage);
    create.is_create_empty = false;

    getContext()->checkAccess(AccessType::TABLE_ENGINE, create.storage->engine->name);
}

void InterpreterCreateQuery::assertOrSetUUID(ASTCreateQuery & create, const DatabasePtr & database) const
{
    const auto * kind = create.is_dictionary ? "Dictionary" : "Table";
    const auto * kind_upper = create.is_dictionary ? "DICTIONARY" : "TABLE";
    bool is_replicated_database_internal = database->getEngineName() == "Replicated" && getContext()->getClientInfo().is_replicated_database_internal;
    bool from_path = create.has_attach_from_path;
    bool is_on_cluster = getContext()->isDDLOrOnClusterInternal();

    if (database->getEngineName() == "Replicated" && create.uuid != UUIDHelpers::Nil && !is_replicated_database_internal && !internal && !is_on_cluster && !create.attach)
    {
        if (getContext()->getSettingsRef()[Setting::database_replicated_allow_explicit_uuid] == 0)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "It's not allowed to explicitly specify UUIDs for tables in Replicated databases, "
                                                       "see database_replicated_allow_explicit_uuid");
        }
        if (getContext()->getSettingsRef()[Setting::database_replicated_allow_explicit_uuid] == 1)
        {
            LOG_WARNING(
                &Poco::Logger::get("InterpreterCreateQuery"),
                "It's not recommended to explicitly specify UUIDs for tables in Replicated databases");
        }
        else if (getContext()->getSettingsRef()[Setting::database_replicated_allow_explicit_uuid] == 2)
        {
            UUID old_uuid = create.uuid;
            create.uuid = UUIDHelpers::Nil;
            generateRandomUUIDs(create);
            LOG_WARNING(
                &Poco::Logger::get("InterpreterCreateQuery"),
                "Replaced a user-provided UUID ({}) with a random one ({}) "
                "to make sure it's unique",
                old_uuid,
                create.uuid);
        }
    }

    if (is_replicated_database_internal && !internal)
    {
        if (create.uuid == UUIDHelpers::Nil)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Table UUID is not specified in DDL log");
    }

    if (database->getUUID() != UUIDHelpers::Nil)
    {
        if (create.attach && !from_path && create.uuid == UUIDHelpers::Nil)
        {
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                            "Incorrect ATTACH {} query for Atomic database engine. "
                            "Use one of the following queries instead:\n"
                            "1. ATTACH {} {};\n"
                            "2. CREATE {} {} <table definition>;\n"
                            "3. ATTACH {} {} FROM '/path/to/data/' <table definition>;\n"
                            "4. ATTACH {} {} UUID '<uuid>' <table definition>;",
                            kind_upper,
                            kind_upper, create.table->formatForErrorMessage(),
                            kind_upper, create.table->formatForErrorMessage(),
                            kind_upper, create.table->formatForErrorMessage(),
                            kind_upper, create.table->formatForErrorMessage());
        }

        generateRandomUUIDs(create);
    }
    else
    {
        bool has_uuid = (create.uuid != UUIDHelpers::Nil) || create.hasInnerUUIDs();
        if (has_uuid && !is_on_cluster && !internal)
        {
            /// We don't show the following error message either
            /// 1) if it's a secondary query (an initiator of a CREATE TABLE ON CLUSTER query
            /// doesn't know the exact database engines on replicas and generates an UUID, and then the replicas are free to ignore that UUID); or
            /// 2) if it's an internal query (for example RESTORE uses internal queries to create tables and it generates an UUID
            /// before creating a table to be possibly ignored if the database engine doesn't need it).
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                            "{} UUID specified, but engine of database {} is not Atomic", kind, create.getDatabase());
        }

        /// The database doesn't support UUID so we'll ignore it. The UUID could be set here because of either
        /// a) the initiator of `ON CLUSTER` query generated it to ensure the same UUIDs are used on different hosts; or
        /// b) `RESTORE from backup` query generated it to ensure the same UUIDs are used on different hosts.
        resetUUIDs(create);
    }
}


namespace
{

void addTableDependencies(const ASTCreateQuery & create, const ASTPtr & query_ptr, const ContextPtr & context)
{
    QualifiedTableName qualified_name{create.getDatabase(), create.getTable()};

    auto ref_dependencies = getDependenciesFromCreateQuery(context->getGlobalContext(), qualified_name, query_ptr, context->getCurrentDatabase());
    auto loading_dependencies = getLoadingDependenciesFromCreateQuery(context->getGlobalContext(), qualified_name, query_ptr);
    DatabaseCatalog::instance().addDependencies(qualified_name, ref_dependencies.dependencies, loading_dependencies, ref_dependencies.mv_from_dependency ? TableNamesSet{ref_dependencies.mv_from_dependency->getQualifiedName()} : TableNamesSet{});
}

void checkTableCanBeAddedWithNoCyclicDependencies(const ASTCreateQuery & create, const ASTPtr & query_ptr, const ContextPtr & context)
{
    QualifiedTableName qualified_name{create.getDatabase(), create.getTable()};
    auto ref_dependencies = getDependenciesFromCreateQuery(
        context->getGlobalContext(), qualified_name, query_ptr, context->getCurrentDatabase(), /*can_throw*/true,
        /*validate_current_database*/true, context->getSettingsRef()[Setting::max_expanded_ast_elements]);
    auto loading_dependencies = getLoadingDependenciesFromCreateQuery(context->getGlobalContext(), qualified_name, query_ptr, /*can_throw*/true);
    DatabaseCatalog::instance().checkTableCanBeAddedWithNoCyclicDependencies(qualified_name, ref_dependencies.dependencies, loading_dependencies);
}

bool isReplicated(const ASTStorage & storage)
{
    if (!storage.engine)
        return false;
    const auto & storage_name = storage.engine->name;
    return storage_name.starts_with("Replicated") || storage_name.starts_with("Shared");
}

/// Blocks dictionary creation in case `enable_xgboost` is disabled, or when ClickHouse wasn't built
/// with XGBoost support
void checkXGBoostLayoutIsAllowed(const ASTCreateQuery & create, [[maybe_unused]] const ContextPtr & context)
{
    if (!(create.is_dictionary && create.dictionary && create.dictionary->layout
          && Poco::toLower(create.dictionary->layout->layout_type) == "xgboost"))
        return;

#if USE_XGBOOST
    if (!context->getSettingsRef()[Setting::enable_xgboost])
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "The XGBOOST dictionary layout is experimental. Set `enable_xgboost = 1` to enable it");
#else
    throw Exception(
        ErrorCodes::SUPPORT_IS_DISABLED,
        "The XGBOOST dictionary layout is unavailable, because ClickHouse was built without XGBoost support");
#endif
}

/// The drop privilege matching the kind of an existing table.
AccessType getDropAccessType(const IStorage & table)
{
    if (table.isView())
        return AccessType::DROP_VIEW;
    if (table.isDictionary())
        return AccessType::DROP_DICTIONARY;
    return AccessType::DROP_TABLE;
}

/// `CREATE OR REPLACE VIEW` refuses to replace a table and its data, as `DROP VIEW` does.
/// A dictionary keeps no data of its own and may still be replaced by a view.
bool canBeReplacedByView(const IStorage & table)
{
    return table.isView() || table.isDictionary();
}

void checkCanBeReplacedByView(const IStorage & table)
{
    if (!canBeReplacedByView(table))
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Table {} is not a View", table.getStorageID().getNameForLogs());
}

/// A stub ATTACH has no definition of its own, the table is attached from its stored metadata.
bool isStubAttach(const ASTCreateQuery & create)
{
    return create.attach && (!create.storage || !create.storage->engine) && !create.columns_list;
}

/// The query-scoped snapshot cache keeps every table the query has read alive until the query ends.
void releaseQueryStorageSnapshots(const ContextPtr & context)
{
    if (!context->hasQueryContext())
        return;
    if (auto metadata_cache = context->getQueryMetadataCache())
    {
        auto [snapshot_cache, snapshot_cache_lock] = metadata_cache->getStorageSnapshotCache();
        snapshot_cache->clear();
    }
}

}

LoadingStrictnessLevel InterpreterCreateQuery::getTableLoadingStrictnessLevel(const ASTCreateQuery & create) const
{
    const auto & txn = getContext()->getZooKeeperMetadataTransaction();
    const bool is_secondary_query = txn && !txn->isInitialQuery();
    /// A replay on a secondary replica or from stored metadata is not user input.
    const bool full_definition = create.attach && !create.attach_short_syntax && !isStubAttach(create) && !is_secondary_query
        && !is_restore_from_backup && !getContext()->isRecoveryFromStoredMetadata();
    /// A replica that recovers re-creates the tables from the database's stored metadata, like a secondary replica.
    const bool is_replay = is_secondary_query || getContext()->isRecoveryFromStoredMetadata();
    return getLoadingStrictnessLevel(
        create.attach, /*force_attach*/ false, /*has_force_restore_data_flag*/ false, is_replay, full_definition, is_restore_from_backup);
}

BlockIO InterpreterCreateQuery::createTable(ASTCreateQuery & create)
{
    auto component_guard = Coordination::setCurrentComponent("InterpreterCreateQuery::createTable");
    /// Temporary tables are created out of databases.
    if (create.isTemporary() && create.attach)
        throw Exception(ErrorCodes::SYNTAX_ERROR, "ATTACH of TEMPORARY tables are not supported");

    if (create.isTemporary() && create.database)
        throw Exception(ErrorCodes::BAD_DATABASE_FOR_TEMPORARY_TABLE,
                        "Temporary objects (tables/views) cannot be inside a database. "
                        "You should not specify a database for a temporary objects.");

    if (create.isTemporary() && !create.cluster.empty())
        throw Exception(ErrorCodes::INCORRECT_QUERY,
            "Temporary objects (tables/views) cannot be created ON CLUSTER. "
            "You should not specify a cluster for a temporary objects.");

    /// The initiator normalizes the query, which drops the source, and the hosts would create an empty table.
    if (create.is_clone_as && !create.cluster.empty())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "CREATE CLONE AS is not supported with ON CLUSTER. Consider using separate CREATE and INSERT queries.");

    /// A `Replicated` database runs the query without the user, so an error there would show the value of a private macro.
    if (!create.cluster.empty())
    {
        String cluster_name = create.cluster;
        getClusterExpandingMacros(cluster_name, getContext());
    }

    String current_database = getContext()->getCurrentDatabase();
    auto database_name = create.database ? create.getDatabase() : current_database;

    bool is_secondary_query = getContext()->getZooKeeperMetadataTransaction() && !getContext()->getZooKeeperMetadataTransaction()->isInitialQuery();
    auto mode = getTableLoadingStrictnessLevel(create);

    /// A replayed definition stays loadable with the setting off.
    if (isFreshDefinition(mode))
        checkXGBoostLayoutIsAllowed(create, getContext());

    if (!isStubAttach(create) && !create.sql_security && create.supportSQLSecurity() && (create.refresh_strategy || !getContext()->getServerSettings()[ServerSetting::ignore_empty_sql_security_in_create_view_query]))
        create.set(create.sql_security, make_intrusive<ASTSQLSecurity>());

    /// The initiator of an `ON CLUSTER` query does it too, before the query is sent to the hosts: they run it
    /// without the user, so they could neither check the clause nor tell who the definer is.
    if (create.is_dictionary)
        prepareSQLSecurityOfDictionary(create, getContext(), database_name, mode);

    /// A `Null` table that replaces an external engine runs nothing as a definer.
    if (create.sql_security && !create.supportSQLSecurity() && create.storage
        && isExternalEngineReplacedWithNull(*create.storage, getContext()->getSettingsRef()[Setting::restore_replace_external_engines_to_null]))
        create.reset(create.sql_security);

    if (create.sql_security)
    {
        auto & sql_security = create.sql_security->as<ASTSQLSecurity &>();
        /// Before the query is sent to the replicas of a `Replicated` database, and before `processSQLSecurityOption`
        /// checks the grants of `NONE` and stores an ephemeral definer. A clause can't be combined with `AS`, so the
        /// engine is already known.
        if (StreamingSQLSecurity::parsesBackgroundDataAsDefiner(create))
            StreamingSQLSecurity::throwIfEmptySecurityType(sql_security, create.storage->engine->name);
        processSQLSecurityOption(getContext(), sql_security, create.is_materialized_view, mode);
        sql_security_processed = true;
    }

    DDLGuardPtr ddl_guard;

    // If this is a stub ATTACH query, read the query definition from the database
    if (isStubAttach(create))
    {
        /// First, reject any user-supplied storage clauses or top-level fields that the
        /// short-ATTACH path below would silently drop by overwriting `create` with the
        /// stored table metadata. `InterpreterSetQuery::applySettingsFromQuery` (called from
        /// `executeQueryImpl` before this interpreter) has already hoisted session settings
        /// out of `create.storage->settings`, so anything still here is either engine-specific
        /// (`ORDER BY`, `PARTITION BY`, `PRIMARY KEY`, `SAMPLE BY`, `TTL`, `UNIQUE KEY`, MergeTree
        /// `SETTINGS`) or a top-level `ASTCreateQuery` field (`COMMENT`, `REFRESH`, `SQL SECURITY`,
        /// `TO target`, `EMPTY`, `CLONE`, `AS SELECT`, `UUID`, etc.).
        bool has_dropped_clauses = false;

        if (create.storage)
        {
            const auto & storage = *create.storage;
            has_dropped_clauses
                = storage.partition_by != nullptr
                || storage.primary_key != nullptr
                || storage.order_by != nullptr
                || storage.sample_by != nullptr
                || storage.ttl_table != nullptr
                || storage.unique_key != nullptr
                || storage.settings != nullptr;
        }

        has_dropped_clauses = has_dropped_clauses
            || create.comment != nullptr
            || create.refresh_strategy != nullptr
            || create.sql_security != nullptr
            || create.select != nullptr
            || create.targets != nullptr
            || create.as_table_function != nullptr
            || create.aliases_list != nullptr
            || create.is_create_empty
            || create.is_clone_as
            || !create.as_database.empty()
            || !create.as_table.empty()
            || create.has_attach_from_path
            || create.has_uuid_clause
            || create.has_inner_uuid_clause;

        if (has_dropped_clauses)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "ATTACH applies the table definition from stored metadata and can't be changed in the query itself. "
                "Use 'ATTACH TABLE {0};' to re-attach with stored metadata, or 'ALTER TABLE {0} MODIFY SETTING ...' "
                "(or 'MODIFY ORDER BY ...') after ATTACH to change settings.",
                backQuoteIfNeed(create.getTable()));
        }

        // In case of an ON CLUSTER query, the database may not be present on the initiator node
        auto database = DatabaseCatalog::instance().tryGetDatabase(database_name);
        if (database && database->shouldReplicateQuery(getContext(), query_ptr))
        {
            auto guard = DatabaseCatalog::instance().getDDLGuard(database_name, create.getTable(), database.get());
            create.setDatabase(database_name);
            guard->releaseTableLock();
            return database->tryEnqueueReplicatedDDL(query_ptr, getContext(), QueryFlags{ .internal = internal, .distributed_backup_restore = is_restore_from_backup }, std::move(guard));
        }

        if (!create.cluster.empty())
            return executeQueryOnCluster(create);

        if (!database)
            throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuoteIfNeed(database_name));

        /// For short syntax of ATTACH query we have to lock table name here, before reading metadata
        /// and hold it until table is attached
        if (likely(need_ddl_guard))
            ddl_guard = DatabaseCatalog::instance().getDDLGuard(database_name, create.getTable(), database.get());

        bool if_not_exists = create.if_not_exists;

        // Table SQL definition is available even if the table is detached (even permanently)
        auto query = database->getCreateTableQuery(create.getTable(), getContext());
        FunctionNameNormalizer::visit(query.get());
        auto create_query = query->as<ASTCreateQuery &>();

        if (create.isView() && !create_query.isView())
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Cannot ATTACH VIEW {}.{}, it is not a View",
                backQuoteIfNeed(database_name), backQuoteIfNeed(create.getTable()));

        /// Set replicated or not replicated MergeTree engine in metadata and query
        if (create.attach_as_replicated.has_value())
        {
            if (database->isTableExist(create.getTable(), getContext()))
                throw Exception(
                    ErrorCodes::TABLE_ALREADY_EXISTS,
                    "Table {}.{} already exists",
                    backQuoteIfNeed(create.getDatabase()),
                    backQuoteIfNeed(create.getTable()));
            convertMergeTreeTableIfPossible(create_query, database, create.attach_as_replicated.value());
        }

        if (!create.is_dictionary && create_query.is_dictionary)
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Cannot ATTACH TABLE {}.{}, it is a Dictionary",
                backQuoteIfNeed(database_name), backQuoteIfNeed(create.getTable()));

        if (create.is_dictionary && !create_query.is_dictionary)
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Cannot ATTACH DICTIONARY {}.{}, it is a Table",
                backQuoteIfNeed(database_name), backQuoteIfNeed(create.getTable()));

        create = create_query; // Copy the saved create query, but use ATTACH instead of CREATE

        create.attach = true;
        create.attach_short_syntax = true;
        create.if_not_exists = if_not_exists;
        getContext()->addReplayNamedCollectionRights(getNamedCollectionsOfDefinition(create).getRights());

        /// Compatibility setting which should be enabled by default on attach
        /// Otherwise server will be unable to start for some old-format of IPv6/IPv4 types
        getContext()->setSetting("cast_ipv4_ipv6_default_on_conversion_error", 1);
    }

    /// Both a definition supplied to this interpreter directly (RESTORE re-parses one from a backup)
    /// and one the branch above re-parsed from stored metadata arrive un-normalized: parsing fills
    /// only `list_of_modes`, and the analyzer rejects `union_mode == UNION_DEFAULT`.
    normalizeSetOperations(query_ptr, getContext());

    /// TODO throw exception if !create.attach_short_syntax && !create.attach_from_path && !internal
    if (!create.attach_short_syntax && create.attach_as_replicated.has_value())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Attaching table as [not] replicated is supported only for short attach queries");

    if (create.has_attach_from_path)
    {
        chassert(!ddl_guard);

        fs::path user_files = pathFromString(getContext()->getUserFilesPath()).lexically_normal();
        fs::path root_path = pathFromString(getContext()->getPath()).lexically_normal();
        fs::path attach_from_path = pathFromString(create.attach_from_path);
        const bool check_user_files = getContext()->getApplicationType() != Context::ApplicationType::LOCAL;

        if (!getContext()->isDDLOrOnClusterInternal())
        {
            fs::path data_path = attach_from_path.lexically_normal();
            if (data_path.is_relative())
                data_path = (user_files / data_path).lexically_normal();
            if (check_user_files && !fileOrSymlinkPathStartsWith(pathToGenericString(data_path), pathToGenericString(user_files)))
                throw Exception(ErrorCodes::PATH_ACCESS_DENIED,
                                "Data directory {} must be inside {} to attach it", pathToGenericString(data_path), pathToGenericString(user_files));

            /// Data path must be relative to root_path
            create.attach_from_path = pathToGenericString(fs::relative(data_path, root_path) / "");
        }
        else
        {
            fs::path data_path = (root_path / attach_from_path).lexically_normal();
            if (check_user_files && !fileOrSymlinkPathStartsWith(pathToGenericString(data_path), pathToGenericString(user_files)))
                throw Exception(ErrorCodes::PATH_ACCESS_DENIED,
                                "Data directory {} must be inside {} to attach it", pathToGenericString(data_path), pathToGenericString(user_files));
        }
    }
    else if (create.attach && !create.attach_short_syntax && !getContext()->isDDLOrOnClusterInternal())
    {
        auto log = getLogger("InterpreterCreateQuery");
        LOG_WARNING(log, "ATTACH TABLE query with full table definition is not recommended: "
                         "use either ATTACH TABLE {}; to attach existing table "
                         "or CREATE TABLE {} <table definition>; to create new table "
                         "or ATTACH TABLE {} FROM '/path/to/data/' <table definition>; to create new table and attach data.",
                         create.getTable(), create.getTable(), create.getTable());
    }

    if (!create.isTemporary() && !create.database)
        create.setDatabase(current_database);

    if (create.targets)
        create.targets->setCurrentDatabase(current_database);

    if (create.select && create.isView())
    {
        /// Query-construction settings (`select` / `filter` / `order` / `sort` / `limit` / `offset` /
        /// `page`) shape a result and are materialized by wrapping the query as a derived table during
        /// direct execution. A stored view definition cannot support them equivalently: its columns are
        /// inferred (below, before any wrapping) so `select` would change the result schema versus the
        /// stored metadata; the per-`UNION`-arm pass is not applied; and a refreshable materialized view
        /// refreshes through `InterpreterInsertQuery`, not `executeQuery`. Reject them in a view
        /// definition rather than shaping inconsistently — put them on the query that reads the view.
        ///
        /// Only a fresh definition (including `RESTORE`) is rejected. Replays (short `ATTACH`, metadata load on startup,
        /// Replicated database DDL, ON CLUSTER) must keep loading definitions that
        /// were stored before this rule existed: `limit` and `offset` are pre-existing setting names,
        /// so `SETTINGS limit = 10` can legitimately occur in old view metadata.
        if (isFreshDefinition(mode) && hasConstructionSettings(*create.select))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Query-construction settings (`select`/`filter`/`order`/`sort`/`limit`/`offset`/`page`) "
                "are not supported in a {} definition. Specify them on the query that reads the view instead.",
                create.is_materialized_view ? "MATERIALIZED VIEW" : "VIEW");

        // Expand CTE before filling default database
        /// A definition replayed from metadata was bounded when it was created. A full `ATTACH ... AS SELECT`
        /// and a `RESTORE` are user input, so they are bounded as well, and so is a fresh `CREATE`
        /// executed on a follower replica of a `Replicated` database: it carries the settings of the initial
        /// query, and no earlier pass on this replica has expanded it.
        const bool is_fresh_secondary_create = mode == LoadingStrictnessLevel::SECONDARY_CREATE && is_secondary_query
            && !is_restore_from_backup && !getContext()->isRecoveryFromStoredMetadata();
        ApplyWithSubqueryVisitor::visit(
            *create.select,
            isFreshDefinition(mode) || is_fresh_secondary_create
                ? getContext()->getSettingsRef()[Setting::max_expanded_ast_elements].value
                : 0);
        AddDefaultDatabaseVisitor visitor(getContext(), current_database);
        visitor.visit(*create.select);
    }

    if (create.refresh_strategy)
    {
        AddDefaultDatabaseVisitor visitor(getContext(), current_database);
        if (!isFreshDefinition(mode))
            visitor.allowTemporaryTableRefreshDependencies();
        visitor.visit(*create.refresh_strategy);
    }

    if (create.columns_list)
    {
        AddDefaultDatabaseVisitor visitor(getContext(), current_database);
        visitor.visit(*create.columns_list);
    }

    // substitute possible UDFs with their definitions
    if (!UserDefinedSQLFunctionFactory::instance().empty())
        UserDefinedSQLFunctionVisitor::visit(query_ptr, getContext());

    /// Set and retrieve list of columns, indices and constraints. Set table engine if needed. Rewrite query in canonical way.
    TableProperties properties = getTablePropertiesAndNormalizeCreateQuery(create, mode);
    rewriteTableFunctionToTableEngine(create, properties, mode);

    /// Only here is an engine inherited through `AS` known. A table of a streaming engine defined by a user, with `CREATE`
    /// or with a full `ATTACH`, and without the clause, gets `default_streaming_table_sql_security` only with
    /// `apply_default_sql_security_to_streaming_tables`, because a server of version 26.11 or older can't load a table
    /// with the clause. Otherwise it is stored without the clause and parses the data it consumes without a user.
    /// The clause is added before the query is sent to the other hosts of `ON CLUSTER` or of a `Replicated` database.
    /// A stored table without the clause, created before it existed, is loaded as is and keeps parsing without a user. So do
    /// a definition without a user, which only a server of an older version sends, and a restored one.
    /// Parsing without a user needs no grant: only literals are accepted where the format would evaluate an expression.
    if (isFreshDefinition(mode) && StreamingSQLSecurity::parsesBackgroundDataAsDefiner(create) && !create.sql_security
        && mode != LoadingStrictnessLevel::RESTORE && !getContext()->getUserName().empty()
        && getContext()->getServerSettings()[ServerSetting::apply_default_sql_security_to_streaming_tables])
    {
        /// `NONE` stores no clause, so that a server of an older version can load the table.
        const SQLSecurityType default_security = getContext()->getSettingsRef()[Setting::default_streaming_table_sql_security];
        if (default_security != SQLSecurityType::NONE)
        {
            auto sql_security = make_intrusive<ASTSQLSecurity>();
            sql_security->type = default_security;
            sql_security->is_definer_current_user = default_security == SQLSecurityType::DEFINER;
            processSQLSecurityOption(getContext(), *sql_security, /*is_materialized_view=*/ false, mode);
            create.set(create.sql_security, sql_security);
        }
    }

    /// Only here is an engine inherited through `AS` known, and nothing is enqueued or created yet.
    /// A replay of a stored definition was checked when it was created.
    /// Before `checkDictionaryEngineAccess`, which replaces the argument of `Dictionary` with its value.
    if (!isReplayedTableDefinition(mode, create, getContext()))
        StorageFactory::instance().checkEngineArgumentsAreDeterministic(create, getContext());
    if (isFreshDefinition(mode))
    {
        checkEngineSettingsAccess(create);
        checkDictionaryEngineAccess(create);
    }

    /// The definition persisted below must not depend on the session setting, because reloads and
    /// replicas re-derive the key type from the stored text. This must happen after normalization:
    /// `CREATE TABLE ... AS` materializes copied columns and key expressions only there. A replayed
    /// definition (short attach, metadata load, backup restore) already records its spelling.
    if (!create.is_clone_as && !create.attach_short_syntax && !is_restore_from_backup
        && getContext()->getSettingsRef()[Setting::use_legacy_to_time]
        && replaceLegacyToTime(*query_ptr))
    {
        /// `properties` was derived before the rewrite, and the live table below is built from it while
        /// the metadata written to disk comes from the rewritten query. `CREATE TABLE ... AS src` copies
        /// the source column expressions verbatim, so a `DEFAULT`, `MATERIALIZED`, `ALIAS` or column
        /// `TTL` mentioning `toTime` would keep the source spelling in memory while the metadata records
        /// `toTimeWithFixedDate`, and the same insert would produce different values before and after a
        /// reload. The expressions are rewritten in place: re-deriving the whole `ColumnsDescription`
        /// is not idempotent for the `AS SELECT` / `AS src` branches — `getColumnsDescription` would
        /// flatten `Nested` columns that those branches deliberately keep intact.
        for (const auto & column : properties.columns)
        {
            if (column.default_desc.expression)
                replaceLegacyToTime(*column.default_desc.expression);
            if (column.ttl)
                replaceLegacyToTime(*column.ttl);
        }

        /// Constraints need the same treatment: `MergeTree` reparses them from the rewritten AST, but most
        /// engines take `properties.constraints` verbatim, so a `CHECK` or `ASSUME` mentioning `toTime`
        /// would be enforced with the session spelling in memory and with `toTimeWithFixedDate` after a
        /// reload, accepting and rejecting the same row on the two sides of a restart.
        if (create.columns_list)
            properties.constraints
                = getConstraintsDescription(create.columns_list->constraints, properties.columns, getContext());
    }

    DatabasePtr database;
    bool need_add_to_database = !create.isTemporary();
    // In case of an ON CLUSTER query, the database may not be present on the initiator node
    if (need_add_to_database)
        database = DatabaseCatalog::instance().tryGetDatabase(database_name);

    if (create.refresh_strategy && !create.refresh_strategy->isAppend() && isFreshDefinition(mode))
    {
        if (database && database->getEngineName() != "Atomic" && database->getEngineName() != "Replicated")
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Refreshable materialized views (except with APPEND) only support Atomic and Replicated database engines, but database {} has engine {}", create.getDatabase(), database->getEngineName());

        std::string message;
        if (!supportsAtomicRename(&message))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Can't create refreshable materialized view because exchanging files is not supported by the OS ({})", message);
    }

    /// Check type compatible for materialized dest table and select columns.
    /// Not on `RESTORE`: the check depends on other tables, which a partial or out-of-order restore may not have yet.
    if (create.select && create.is_materialized_view && isFreshDefinition(mode) && mode != LoadingStrictnessLevel::RESTORE)
    {
        // An MV with a flattened nested column in an inner table can never be filled
        if (mode == LoadingStrictnessLevel::CREATE && create.is_materialized_view_with_inner_table())
            getContext()->setSetting("flatten_nested", false);
        validateMaterializedViewColumnsAndEngine(create, properties);
    }
    else if (create.select && create.is_materialized_view && is_restore_from_backup && !is_secondary_query)
    {
        /// A restore does not validate the view, but checks the rights for the tables that its query reads, as `CREATE` does.
        checkAccessForTablesOfMaterializedView(create);
    }

    bool is_storage_replicated = false;
    if (create.storage && isReplicated(*create.storage))
        is_storage_replicated = true;

    if (create.targets)
    {
        for (const auto & inner_table_engine : create.targets->getInnerEngines())
        {
            if (isReplicated(*inner_table_engine))
                is_storage_replicated = true;
        }
    }

    bool allow_heavy_populate = getContext()->getSettingsRef()[Setting::database_replicated_allow_heavy_create] && create.is_populate;
    if (!allow_heavy_populate && database && database->getEngineName() == "Replicated" && (create.select || create.is_populate))
    {
        const bool allow_create_select_for_replicated
            = (create.isView() && !create.is_populate) || create.is_create_empty || !is_storage_replicated;
        if (!allow_create_select_for_replicated)
        {
            /// POPULATE can be enabled with setting, provide hint in error message
            if (create.is_populate)
                throw Exception(
                    ErrorCodes::SUPPORT_IS_DISABLED,
                    "CREATE with POPULATE is not supported with Replicated databases. Consider using separate CREATE and INSERT "
                    "queries. "
                    "Alternatively, you can enable 'database_replicated_allow_heavy_create' setting to allow this operation, use with "
                    "caution");

            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "CREATE AS SELECT is not supported with Replicated databases. Consider using separate CREATE and INSERT queries.");
        }
    }

    if (create.is_clone_as)
    {
        if (database && database->getEngineName() == "Replicated")
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "CREATE CLONE AS is not supported with Replicated databases. Consider using separate CREATE and INSERT queries.");
    }

    if (database && database->shouldReplicateQuery(getContext(), query_ptr))
    {
        chassert(!ddl_guard);
        /// Release before the guard: this replica runs the entry in this thread, and a synchronous drop waits for every snapshot.
        releaseQueryStorageSnapshots(getContext());
        auto guard = DatabaseCatalog::instance().getDDLGuard(create.getDatabase(), create.getTable(), database.get());
        assertOrSetUUID(create, database);
        guard->releaseTableLock();
        return database->tryEnqueueReplicatedDDL(
            query_ptr,
            getContext(),
            QueryFlags{
                .internal = internal,
                .distributed_backup_restore = is_restore_from_backup,
                .run_as_submitting_user = DiskFromAST::usesCustomDisk(query_ptr, getContext())},
            std::move(guard));
    }

    if (!create.cluster.empty())
    {
        chassert(!ddl_guard);
        return executeQueryOnCluster(create);
    }

    if (need_add_to_database && !database)
        throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database {} does not exist", backQuoteIfNeed(database_name));

    if (create.isTemporary() && create.replace_table)
    {
        chassert(!ddl_guard);
        return doCreateOrReplaceTemporaryTable(create, properties, mode);
    }

    if (create.replace_table
        || (create.replace_view && (database->getEngineName() == "Atomic" || database->getEngineName() == "Replicated")))
    {
        chassert(!ddl_guard);
        return doCreateOrReplaceTable(create, properties, mode);
    }

    /// A plain `CREATE TABLE ... AS SELECT` (no REPLACE) on an Atomic database is executed by creating a
    /// temporary table, running the populating INSERT SELECT into it, and only then atomically publishing it
    /// under the final name with a RENAME. If the SELECT is denied (or fails for any other reason), the
    /// temporary table is dropped, so a denied query leaves no empty orphan table behind (issue #26746: a
    /// retry used to report `TABLE_ALREADY_EXISTS` instead of the access error). This reuses the same
    /// create-temporary-then-publish machinery as CREATE OR REPLACE (doCreateOrReplaceTable). On non-Atomic
    /// databases (getUUID() == Nil, e.g. Ordinary) we keep the previous behavior: the table is created first
    /// and an orphan is left if the INSERT SELECT fails. Materialized views are excluded (they can own
    /// an inner table and carry source-view dependencies, so they keep the previous behavior for now).
    ///
    /// As a consequence, the final table name is only registered by the publishing RENAME, so the populating
    /// `SELECT` runs while the destination does not yet exist. A `SELECT` that references the destination
    /// itself -- directly (`CREATE TABLE dst ... AS SELECT * FROM dst`) or indirectly (e.g. via
    /// `system.tables`) -- therefore no longer observes it as an already-created empty table the way the
    /// previous create-then-populate order did. This narrow, intentional visibility change (the table becomes
    /// visible only once fully populated) is covered by
    /// `04547_create_as_select_destination_not_visible_during_populate`.
    if (create.isCreateQueryWithImmediateInsertSelect()
        && !create.is_materialized_view
        && database && database->getUUID() != UUIDHelpers::Nil)
    {
        chassert(!ddl_guard);
        return doCreateOrReplaceTable(create, properties, mode);
    }

    /// An atomically populated materialized view also needs the DDL guard of its *source table's name*
    /// held across the cut (see fillMaterializedViewAtomically): the subscription registered there is
    /// keyed by name, so a concurrent RENAME or EXCHANGE of the source between resolving it and
    /// registering the subscription would wire the view to whatever table owns the name afterwards while
    /// the backfill reads the table that owned it before - or leave the subscription on a name nobody
    /// owns. The source guard also has to be held from *before* doCreateTable publishes the view: a
    /// RENAME of the source landing between the publication and the guard acquisition would make
    /// getValidatedAtomicPopulateSource fail the CREATE on the vanished name (rolling the view back)
    /// even though the source is still there under its new name. Queries that take several
    /// DDL guards (RENAME, EXCHANGE) acquire them in ascending (database, table) order, so to avoid
    /// deadlocks both guards are taken here, before the publication, in that canonical order
    /// (doCreateTable then sees the view's guard already held and does not re-acquire it).
    DDLGuardPtr source_ddl_guard;
    bool populate_atomically = shouldPopulateMaterializedViewAtomically(create);
    if (populate_atomically && likely(need_ddl_guard))
    {
        if (auto populate_source_name = tryGetAtomicPopulateSourceName(create))
        {
            /// Validating the view's SELECT above took a storage snapshot of the source table and, under
            /// `enable_shared_storage_snapshot_in_query`, cached it in the query-scoped snapshot cache,
            /// where it would hold a reference to the source storage until this query ends. Blocking on
            /// the source-name DDL guard below while holding that reference deadlocks with a concurrent
            /// synchronous `DROP` of the source (`DROP TABLE ... SYNC`, or any `DROP` when
            /// `database_atomic_wait_for_drop_and_detach_synchronously` is set, as in the test harness):
            /// the `DROP` holds the guard this thread wants, and after detaching the table it waits for
            /// every reference to the storage to be released before returning. The validation snapshot is
            /// of no further use - the population pins its own snapshot under the source's exclusive lock
            /// (see fillMaterializedViewAtomically) - so drop it before taking the guard.
            if (auto metadata_cache = getContext()->getQueryMetadataCache())
            {
                if (auto source = DatabaseCatalog::instance().tryGetTable(
                        StorageID{populate_source_name->database, populate_source_name->table}, getContext()))
                {
                    auto [snapshot_cache, snapshot_cache_lock] = metadata_cache->getStorageSnapshotCache();
                    snapshot_cache->erase(source.get());
                }
            }

            /// Covers the window between validating the view's SELECT (which resolved the source) and
            /// acquiring the source-name guard below: a DROP of the source landing here must fail the
            /// CREATE and roll the view back, not leave a half-created view behind
            /// (see 04824_atomic_populate_materialized_view_source_dropped_before_guard).
            FailPointInjection::pauseFailPoint(FailPoints::atomic_populate_pause_before_source_guard);

            UniqueTableName view_name{create.getDatabase(), create.getTable()};
            UniqueTableName source_name{populate_source_name->database, populate_source_name->table};

            auto lock_view_name = [&]
            {
                chassert(!ddl_guard);
                ddl_guard = DatabaseCatalog::instance().getDDLGuard(view_name.database_name, view_name.table_name, nullptr);
            };
            auto lock_source_name = [&]
            {
                source_ddl_guard = DatabaseCatalog::instance().getDDLGuard(source_name.database_name, source_name.table_name, nullptr);
            };

            if (source_name < view_name)
            {
                lock_source_name();
                lock_view_name();
            }
            else if (view_name < source_name)
            {
                lock_view_name();
                lock_source_name();
            }
            else
            {
                /// The view cannot select from itself - the name it is being created under owns no table
                /// yet - so equal names mean the source does not exist and the population will fail with
                /// its natural error. Locking the same name twice would self-deadlock, so the view's own
                /// guard, which doCreateTable takes below, covers both roles of the name.
            }
        }
    }

    /// Actually creates table
    bool created = doCreateTable(create, properties, ddl_guard, mode);

    if (!created)   /// Table already exists
    {
        ddl_guard.reset();
        return {};
    }

    /// A materialized view with POPULATE subscribes to new inserts of its source table and, at the same
    /// time, must be filled with the data that already exists in the source. Doing these two steps
    /// independently is racy: a row inserted concurrently can be routed to the view and also appear in the
    /// population snapshot (duplicated), or be routed nowhere and miss the snapshot (lost). To make it
    /// atomic we register the subscription and pin a snapshot of the source together under a brief
    /// exclusive lock, then populate from the pinned snapshot. See fillMaterializedViewAtomically.
    ///
    /// The view's own DDL guard is still held here and is passed down: `fillMaterializedViewAtomically`
    /// releases it once the view is subscribed to the source. Without it, a concurrent `DROP` or `RENAME` of
    /// the just-published view could run while we wait for the source's exclusive lock, and the subscription
    /// registered afterwards would name a view that no longer exists there - which stops
    /// `DatabaseCatalog::getReadyDependentViews` from returning any view of that source.
    if (populate_atomically)
    {
        /// Covers the window between the view's publication above and the cut: the source's guard is
        /// already held here, so a concurrent RENAME or EXCHANGE of the source must wait until the view
        /// is subscribed (see 04813_atomic_populate_materialized_view_rename_after_publication).
        FailPointInjection::pauseFailPoint(FailPoints::atomic_populate_pause_after_view_publication);

        if (auto result = fillMaterializedViewAtomically(create, ddl_guard, source_ddl_guard))
            return std::move(*result);
    }

    ddl_guard.reset();
    source_ddl_guard.reset();

    /// If table has dependencies - add them to the graph
    addTableDependencies(create, query_ptr, getContext());
    return fillTableIfNeeded(create);
}

namespace
{

/// Enforces `max_temporary_tables` before a temporary table named `table_name` is added to the session.
void checkTemporaryTablesLimit(const ContextPtr & context, const String & table_name)
{
    const UInt64 max_temporary_tables = context->getSettingsRef()[Setting::max_temporary_tables];
    if (!max_temporary_tables)
        return;

    const Tables tables = context->getSessionContext()->getExternalTables();

    /// Replacing an existing temporary table does not change the number of tables.
    if (tables.contains(table_name))
        return;

    if (tables.size() >= max_temporary_tables)
        throw Exception(ErrorCodes::TOO_MANY_TABLES,
            "Too many temporary tables in the session: {}, the maximum is {} (the `max_temporary_tables` setting)",
            tables.size(), max_temporary_tables);
}

void checkForUnsupportedColumns(
    IStorage & storage, const ASTCreateQuery & create, LoadingStrictnessLevel mode, ContextPtr context, bool is_temporary)
{
    auto metadata_snapshot = storage.getInMemoryMetadataPtr(context, false);

    /// Re-check inferred column types only for a fresh definition of a persisted table: the pre-construction
    /// check does not see inferred columns, and replays, temporary tables and views/dictionaries are not
    /// subject to this check on load.
    if (isFreshDefinition(mode) && !is_temporary && !storage.isView() && !storage.isDictionary())
        checkAllTypesAreAllowedInTable(metadata_snapshot->getColumns().getAll());

    if (!isReplayedTableDefinition(mode, create, context) && hasColumnsWithDynamicStructure(metadata_snapshot->getColumns())
        && !storage.supportsColumnsWithDynamicStructure())
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
            "Cannot create table with column of type Dynamic or JSON, "
            "because storage {} doesn't support columns with dynamic structure",
            storage.getName());
    }

    if (!isReplayedTableDefinition(mode, create, context))
    {
        DataTypeValidationSettings type_name_depth_settings;
        type_name_depth_settings.validate_type_name_depth = true;
        for (const auto & column : metadata_snapshot->getColumns().getAll())
        {
            /// Not for an alias, which stores no columns, nor for a data lake: its columns describe existing data,
            /// which dropping the refused storage can delete.
            if (!create.isView() && !storage.isDataLake() && storage.getName() != "Alias")
                validateDataType(column.type, type_name_depth_settings);
            if (hasQuantizedCodec(*column.type) && !storage.supportsQuantizedCodec())
                throw Exception(ErrorCodes::ILLEGAL_COLUMN, "Engine {} doesn't support the Quantized codec of column {}",
                    storage.getName(), backQuote(column.name));
        }
    }
}

void validateVirtualColumns(IStorage & storage, const ASTCreateQuery & create, LoadingStrictnessLevel mode, ContextPtr context)
{
    const auto metadata = storage.getInMemoryMetadataPtr(context, false);
    /// A stored definition is not checked, so existing tables keep loading.
    /// NOLINT(storage-cast): the storage `StorageFactory` has just built, never a proxy.
    const bool reject_reserved_names = dynamic_cast<const MergeTreeData *>(&storage)
        && !context->getSettingsRef()[Setting::allow_reserved_column_names] && !isReplayedTableDefinition(mode, create, context);
    validateColumnsAgainstVirtuals(metadata->columns, metadata->virtuals, reject_reserved_names, storage.getName());
}

void validateStorage(IStorage & storage, const ASTCreateQuery & create, LoadingStrictnessLevel mode, ContextPtr context, bool is_temporary)
try
{
    validateVirtualColumns(storage, create, mode, context);
    checkForUnsupportedColumns(storage, create, mode, context, is_temporary);
}
catch (...)
{
    /// Only a new table owns its data: an attached or restored one and a table from a table function
    /// may reference existing external data, which `drop` would delete (e.g. an Iceberg table).
    if (mode == LoadingStrictnessLevel::CREATE && !create.as_table_function)
    {
        try
        {
            storage.drop();
        }
        catch (...)
        {
            tryLogCurrentException("validateStorage");
        }
    }
    throw;
}

}

bool InterpreterCreateQuery::doCreateTable(ASTCreateQuery & create,
                                           const InterpreterCreateQuery::TableProperties & properties,
                                           DDLGuardPtr & ddl_guard, LoadingStrictnessLevel mode)
{
    if (create.isTemporary())
    {
        if (create.if_not_exists && getContext()->tryResolveStorageID({"", create.getTable()}, Context::ResolveExternal))
            return false;

        checkTemporaryTablesLimit(getContext(), create.getTable());

        DatabasePtr database = DatabaseCatalog::instance().getDatabase(DatabaseCatalog::TEMPORARY_DATABASE);

        String temporary_table_name = create.getTable();
        auto creator = [&](const StorageID & table_id)
        {
            auto res = StorageFactory::instance().get(create,
                database->getTableDataPath(table_id.getTableName()),
                getContext(),
                getContext()->getGlobalContext(),
                properties.columns,
                properties.constraints,
                mode,
                is_restore_from_backup);
            validateStorage(*res, create, mode, getContext(), /*is_temporary=*/true);
            return res;
        };
        auto temporary_table = TemporaryTableHolder(getContext(), creator, query_ptr);

        getContext()->getSessionContext()->addExternalTable(temporary_table_name, std::move(temporary_table));
        return true;
    }

    if (!ddl_guard && likely(need_ddl_guard))
        ddl_guard = DatabaseCatalog::instance().getDDLGuard(create.getDatabase(), create.getTable(), nullptr);

    String data_path;
    DatabasePtr database;

    database = DatabaseCatalog::instance().getDatabase(create.getDatabase());
    bool has_explicit_uuid = create.uuid != UUIDHelpers::Nil || create.hasInnerUUIDs();
    assertOrSetUUID(create, database);

    String storage_name = create.is_dictionary ? "Dictionary" : "Table";
    auto storage_already_exists_error_code = create.is_dictionary ? ErrorCodes::DICTIONARY_ALREADY_EXISTS : ErrorCodes::TABLE_ALREADY_EXISTS;

    /// Table can be created before or it can be created concurrently in another thread, while we were waiting in DDLGuard.
    if (database->isTableExist(create.getTable(), getContext()))
    {
        /// TODO Check structure of table
        if (create.if_not_exists)
            return false;
        if (create.replace_view)
        {
            checkCanBeReplacedByView(*database->getTable(create.getTable(), getContext()));

            /// when executing CREATE OR REPLACE VIEW, drop current existing view
            auto drop_ast = make_intrusive<ASTDropQuery>();
            drop_ast->setDatabase(create.getDatabase());
            drop_ast->setTable(create.getTable());
            drop_ast->no_ddl_lock = true;

            auto drop_context = Context::createCopy(context);
            /// Don't check dependencies during DROP of the view, because we will recreate
            /// it with the same name and all dependencies will remain valid.
            drop_context->setSetting("check_table_dependencies", false);
            drop_context->setDDLOrOnClusterInternal(true);
            InterpreterDropQuery interpreter(drop_ast, drop_context);
            interpreter.execute();
        }
        else
        {
            if (database->getTable(create.getTable(), getContext())->isDictionary())
                throw Exception(
                    ErrorCodes::DICTIONARY_ALREADY_EXISTS,
                    "Dictionary {}.{} already exists",
                    backQuoteIfNeed(create.getDatabase()),
                    backQuoteIfNeed(create.getTable()));
            throw Exception(
                ErrorCodes::TABLE_ALREADY_EXISTS,
                "Table {}.{} already exists",
                backQuoteIfNeed(create.getDatabase()),
                backQuoteIfNeed(create.getTable()));
        }
    }
    else if (!create.attach || (!create.attach_short_syntax && !database->canReattachTableWithFullDefinition()))
    {
        /// Checking that table may exists in detached/detached permanently state
        try
        {
            database->checkMetadataFilenameAvailability(create.getTable());
        }
        catch (const Exception & e)
        {
            /// Only a taken name makes `IF NOT EXISTS` a no-op; other errors (e.g. an invalid name) propagate.
            if (create.if_not_exists && e.code() == ErrorCodes::TABLE_ALREADY_EXISTS)
                return false;
            throw;
        }

        /// A fresh definition also gets its table name length checked.
        /// We are not checking this for secondary creates to avoid backward compatibility issues.
        if (isFreshDefinition(mode))
            database->checkTableNameLength(create.getTable());
    }
    else if (isFreshDefinition(mode))
    {
        /// A full-definition ATTACH into a database that reattaches it without the checks above.
        database->checkTableNameLength(create.getTable());
    }

    data_path = database->getTableDataPath(create);
    // When creating a table, when checking if the data path exists, it should use the local disk to check, not the database disk. Because the database disk stores metadata files only.
    auto full_data_path = pathFromString(getContext()->getPath()) / pathFromString(data_path);

    if (!create.attach && !data_path.empty() && fs::exists(full_data_path))
    {
        if (getContext()->getZooKeeperMetadataTransaction() &&
            !getContext()->getZooKeeperMetadataTransaction()->isInitialQuery() &&
            !DatabaseCatalog::instance().hasUUIDMapping(create.uuid) &&
            Context::getGlobalContextInstance()->isServerCompletelyStarted() &&
            (Context::getGlobalContextInstance()->getConfigRefSlow().getBool("allow_moving_table_directory_to_trash", false) || holdsNoTableData(full_data_path)))
        {
            /// This is a secondary query from a Replicated database. It cannot be retried with another UUID, we must execute it as is.
            /// We don't have a table with this UUID (and all metadata is loaded),
            /// so the existing directory probably contains some leftovers from previous unsuccessful attempts to create the table

            fs::path trash_path = pathFromString(getContext()->getPath()) / "trash" / pathFromString(data_path) / getHexUIntLowercase(thread_local_rng());
            LOG_WARNING(getLogger("InterpreterCreateQuery"), "Directory for {} data {} already exists. Will move it to {}",
                        Poco::toLower(storage_name), String(data_path), trash_path);
            fs::create_directories(trash_path.parent_path());
            renameNoReplace(pathToGenericString(full_data_path), pathToGenericString(trash_path));
        }
        else
        {
            throw Exception(storage_already_exists_error_code,
                "Directory for {} data {} already exists", Poco::toLower(storage_name), String(data_path));
        }
    }

    bool from_path = create.has_attach_from_path;
    String actual_data_path = data_path;
    if (from_path)
    {
        if (data_path.empty())
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                            "ATTACH ... FROM ... query is not supported for {} database engine", database->getEngineName());
        /// We will try to create Storage instance with provided data path
        data_path = create.attach_from_path;
        create.has_attach_from_path = false;
        create.attach_from_path.clear();
    }

    if (create.attach)
    {
        /// If table was detached it's not possible to attach it back while some threads are using
        /// old instance of the storage. For example, AsynchronousMetrics may cause ATTACH to fail,
        /// so we allow waiting here. If database_atomic_wait_for_drop_and_detach_synchronously is disabled
        /// and old storage instance still exists it will throw exception.
        if (getContext()->getSettingsRef()[Setting::database_atomic_wait_for_drop_and_detach_synchronously])
        {
            QueryStatusPtr query_status = getContext()->getProcessListElementSafe();
            database->waitDetachedTableNotInUse(create.uuid, [&]()
            {
                if (query_status)
                    query_status->throwIfKilled();
            });
        }
        else
            database->checkDetachedTableNotInUse(create.uuid);
    }

    /// We should lock UUID on CREATE query (because for ATTACH it must be already locked previously).
    /// But ATTACH without create.attach_short_syntax flag works like CREATE actually, that's why we check it.
    bool need_lock_uuid = !create.attach_short_syntax;
    TemporaryLockForUUIDDirectory uuid_lock;
    if (need_lock_uuid)
        uuid_lock = TemporaryLockForUUIDDirectory{create.uuid};
    else if (create.uuid != UUIDHelpers::Nil && !DatabaseCatalog::instance().hasUUIDMapping(create.uuid))
    {
        /// FIXME MaterializedPostgreSQL works with UUIDs incorrectly and breaks invariants
        if (database->getEngineName() != "MaterializedPostgreSQL")
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find UUID mapping for {}, it's a bug", create.uuid);
    }

    /// Before actually creating the table, check if it will lead to cyclic dependencies.
    checkTableCanBeAddedWithNoCyclicDependencies(create, query_ptr, getContext());

    /// Initial queries in Replicated database at this point have is_ddl_or_on_cluster_internal = true,
    /// so we need to check whether the query is initial through getZooKeeperMetadataTransaction()->isInitialQuery()
    bool is_initial_query = !getContext()->isDDLOrOnClusterInternal() ||
                            (getContext()->getZooKeeperMetadataTransaction() && getContext()->getZooKeeperMetadataTransaction()->isInitialQuery());
    bool is_predefined_database = DatabaseCatalog::isPredefinedDatabase(create.getDatabase());
    if (!internal && is_initial_query && !is_predefined_database)
        throwIfTooManyEntities(create);

    /// Check the per-database `max_tables` limit before constructing the storage: the storage
    /// constructor can already create data on disk, as well as the hidden inner tables of a view,
    /// and all of that would be left behind if the table were rejected later.
    if (const auto * database_on_disk = dynamic_cast<const DatabaseOnDisk *>(database.get()))
        database_on_disk->checkTablesLimit(getNumberOfTablesToCreate(create, mode));

    bool only_replicated_engine_allowed = isOnlyReplicatedEngineAllowed(mode, database, getContext());

    StoragePtr res;
    /// NOTE: CREATE query may be rewritten by Storage creator or table function
    if (create.as_table_function)
    {
        if (create.sql_security)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "SQL SECURITY is not supported for tables created from a table function");

        auto table_function_ast = create.as_table_function->ptr();
        auto table_function_context = getAttachContext(create, getContext());
        auto table_function = TableFunctionFactory::instance().get(
            table_function_ast, table_function_context, isReplayedTableDefinition(mode, create, getContext()), /* creates_table = */ true, mode);
        table_function->setReplaysNewDefinition(isReplayedNewTableDefinition(create, getContext()));

        /// Already checked in `getTablePropertiesAndNormalizeCreateQuery` when the structure was inferred
        /// from the function; a definition with an explicit column list skips that inference and is
        /// checked here.
        throwIfTableFunctionCannotBeUsedToCreateTable(table_function_ast, *table_function, getContext());

        if (const String engine = table_function->getEngineNameForAccessCheck(); !engine.empty())
        {
            const auto & storage_factory = StorageFactory::instance();
            storage_factory.checkColumnCodecsAreApplied(engine, properties.columns, mode, create, getContext());
            /// The structure given to the function is checked too, also when an explicit column list takes its place.
            /// A static structure is parsed from the arguments, without reading the source.
            if (table_function->hasStaticStructure() && storage_factory.refusesColumnCodecs(engine)
                && !isReplayedTableDefinition(mode, create, getContext()))
                storage_factory.checkColumnCodecsAreApplied(
                    engine, table_function->getActualTableStructure(getContext(), /*is_insert_query=*/ true), mode, create,
                    getContext());
        }

        /// Classify the table function before executing it: with a static structure it returns the final storage
        /// directly, which may not have enough information to decide (e.g. `url` with a relative URL resolved
        /// against `url_base`), see `ITableFunction::hasUnreplicatedTableDataOnDisk`.
        if (only_replicated_engine_allowed && table_function->hasUnreplicatedTableDataOnDisk())
            throwUnreplicatedTableDataNotAllowed();

        /// In case of CREATE AS table_function() query we should use global context
        /// in storage creation because there will be no query context on server startup
        /// and because storage lifetime is bigger than query context lifetime.
        res = table_function->execute(table_function_ast, table_function_context, create.getTable(), properties.columns, /*use_global_context=*/true, /*is_insert_query=*/true);
        res->renameInMemory({create.getDatabase(), create.getTable(), create.uuid});

        /// A table engine picks the comment up from the arguments the storage factory passes to it,
        /// while a table function does not receive it at all, so apply it here: otherwise the comment
        /// would be stored in the metadata but missing from `system.tables`.
        if (create.comment)
            res->setInMemoryMetadataComment(create.comment->as<ASTLiteral &>().value.safeGet<String>());

        /// The table is permanent, so it must hold its named collection (if any) the same way a table
        /// engine does: `DROP NAMED COLLECTION` is blocked while the table exists.
        if (const auto collection_name = table_function->getUsedNamedCollectionName(); !collection_name.empty())
            NamedCollectionFactory::instance().addDependency(collection_name, res->getStorageID());
    }
    else
    {
        /// A table engine can carry a table function target of its own: `ENGINE = Remote(..., f(...))`
        /// stores `f` in `remote_table_function_ptr` and resolves it later, so the same veto that the
        /// `AS <table function>` path applies must hold here. Definitions loaded back from metadata
        /// that was already validated when the table was created are not re-checked, so a table that
        /// predates this check still attaches instead of disappearing on server startup.
        if (create.storage && create.storage->engine && !isLoadingFromExistingMetadata(mode) && !create.attach_short_syntax)
            throwIfNestedTableFunctionDependsOnCurrentUserGrants(create.storage->engine->ptr(), getContext());

        /// Some databases create the table in an external catalog. Otherwise the storage factory creates it.
        if (mode == LoadingStrictnessLevel::CREATE)
        {
            try
            {
                res = database->maybeCreateTableInExternalCatalog(getContext(), create, properties.columns);
            }
            catch (const Exception & e)
            {
                /// A query on another server can create the table in the catalog after the existence check above.
                if (e.code() == ErrorCodes::TABLE_ALREADY_EXISTS && create.if_not_exists)
                    return false;
                throw;
            }
        }

        if (!res)
        {
            res = StorageFactory::instance().get(create,
                data_path,
                getContext(),
                getContext()->getGlobalContext(),
                properties.columns,
                properties.constraints,
                mode,
                is_restore_from_backup);

            /// If schema was inferred while storage creation, add columns description to create query.
            auto & create_query = query_ptr->as<ASTCreateQuery &>();
            addColumnsDescriptionToCreateQueryIfNecessary(create_query, res);
            /// Add any inferred engine args if needed. For example, data format for engines File/S3/URL/etc
            if (auto * engine_args = getEngineArgsFromCreateQuery(create_query))
                res->addInferredEngineArgsToCreateQuery(*engine_args, getContext());
        }
    }

    validateStorage(*res, create, mode, getContext(), create.isTemporary());
    if (auto parent_table = getContext()->getParentTable())
        res->parent_table_uuid = *parent_table;

    if (only_replicated_engine_allowed && res->hasUnreplicatedTableDataOnDisk())
        throwUnreplicatedTableDataNotAllowed();

    if (from_path && !res->storesDataOnDisk())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "ATTACH ... FROM ... query is not supported for {} table engine, "
                        "because such tables do not store any data on disk. Use CREATE instead.", res->getName());

    /// `res` is the storage this query just built, and for a table function it is a proxy that
    /// resolving would run during CREATE.
    auto * replicated_storage = castStorage<StorageReplicatedMergeTree>(res, DeferredTable::Skip).get();
    if (replicated_storage)
    {
        const auto probability = getContext()->getSettingsRef()[Setting::create_replicated_merge_tree_fault_injection_probability];
        std::bernoulli_distribution fault(static_cast<double>(probability));
        if (fault(thread_local_rng))
        {
            /// We emulate the case when the exception was thrown in StorageReplicatedMergeTree constructor
            if (!create.attach)
                replicated_storage->dropIfEmpty();

            throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Fault injected (during table creation)");
        }
    }

    /// rename() requires the exclusive lock, and createTable() makes the table visible to other queries.
    TableExclusiveLockHolder attach_from_lock;
    if (from_path)
        attach_from_lock
            = res->lockExclusively(getContext()->getCurrentQueryId(), getContext()->getSettingsRef()[Setting::lock_acquire_timeout]);

    /// A table created with the UUID of a dropped table gets its data path and part names,
    /// so the caches keyed by them must not serve the dropped table's data.
    if (has_explicit_uuid && !create.attach_short_syntax && !internal && !getContext()->isDDLOrOnClusterInternal())
        getContext()->clearCaches();

    database->createTable(getContext(), create.getTable(), res, query_ptr);

    /// Move table data to the proper place. Wo do not move data earlier to avoid situations
    /// when data directory moved, but table has not been created due to some error.
    if (from_path)
    {
        FailPointInjection::pauseFailPoint(FailPoints::attach_from_path_pause_before_relocation);
        res->rename(actual_data_path, {create.getDatabase(), create.getTable(), create.uuid});
    }
    /// Released before startup(), which is not part of the rename contract.
    attach_from_lock.release();

    /// We must call "startup" and "shutdown" while holding DDLGuard.
    /// Because otherwise method "shutdown" (from InterpreterDropQuery) can be called before startup
    /// (in case when table was created and instantly dropped before started up)
    ///
    /// Method "startup" may create background tasks and method "shutdown" will wait for them.
    /// But if "shutdown" is called before "startup", it will exit early, because there are no background tasks to wait.
    /// Then background task is created by "startup" method. And when destructor of a table object is called, background task is still active,
    /// and the task will use references to freed data.

    /// Also note that "startup" method is exception-safe. If exception is thrown from "startup",
    /// we can safely destroy the object without a call to "shutdown", because there is guarantee
    /// that no background threads/similar resources remain after exception from "startup".

    /// A `DataLakeCatalog` database does not keep the table: the queries get it from the catalog, and the database starts
    /// the tables with background jobs itself (see `DatabaseDataLake::tryGetTableImpl`). Starting this storage would run
    /// its background jobs, such as the compaction of an Iceberg table, until it is destroyed without `shutdown`.
    if (!database->isDatalakeCatalog())
        res->startup();
    return true;
}


void InterpreterCreateQuery::throwIfTooManyEntities(ASTCreateQuery & create) const
{
    auto check_and_throw = [&](UInt64 num_limit, CurrentMetrics::Metric metric, String setting_name, String entity_name)
    {
        UInt64 attached_count = CurrentMetrics::get(metric);
        if (num_limit > 0 && attached_count >= num_limit)
            throw Exception(
                ErrorCodes::TOO_MANY_TABLES,
                "Too many {}. "
                "The limit (server configuration parameter `{}`) is set to {}, the current number is {}",
                entity_name,
                setting_name,
                num_limit,
                attached_count);
    };

    String engine_name = create.storage && create.storage->engine ? create.storage->engine->name : "";
    bool is_replicated = engine_name.starts_with("Replicated") && engine_name.ends_with("MergeTree");

    auto global_context = getContext()->getGlobalContext();
    if (create.is_dictionary)
        check_and_throw(
            global_context->getMaxDictionaryNumToThrow(),
            CurrentMetrics::AttachedDictionary,
            "max_dictionary_num_to_throw",
            "dictionaries");
    else if (create.isView())
        check_and_throw(global_context->getMaxViewNumToThrow(), CurrentMetrics::AttachedView, "max_view_num_to_throw", "views");
    else if (is_replicated)
        check_and_throw(
            global_context->getMaxReplicatedTableNumToThrow(),
            CurrentMetrics::AttachedReplicatedTable,
            "max_replicated_table_num_to_throw",
            "replicated tables");
    else
        check_and_throw(global_context->getMaxTableNumToThrow(), CurrentMetrics::AttachedTable, "max_table_num_to_throw", "tables");
}


BlockIO InterpreterCreateQuery::doCreateOrReplaceTable(ASTCreateQuery & create,
                                                       const InterpreterCreateQuery::TableProperties & properties, LoadingStrictnessLevel mode)
{
    /// This function creates the table under a temporary name, populates it, and then atomically publishes it
    /// under the final name. It serves both REPLACE / CREATE OR REPLACE (publish via EXCHANGE / rename) and a
    /// plain `CREATE TABLE ... AS SELECT` (no REPLACE; publish via a plain RENAME that fails if the target
    /// exists). The plain-create case is routed here (only for Atomic databases) so a denied or failing
    /// populating INSERT SELECT leaves no empty orphan table behind (issue #26746).
    const bool is_plain_create = !create.replace_table && !create.create_or_replace && !create.replace_view;

    /// Replicated database requires separate contexts for each DDL query
    ContextPtr current_context = getContext();
    if (auto txn = current_context->getZooKeeperMetadataTransaction())
        txn->setIsCreateOrReplaceQuery();
    ContextMutablePtr create_context = Context::createCopy(current_context);
    create_context->setQueryContext(std::const_pointer_cast<Context>(current_context));
    /// `createCopy` does not copy the parent table.
    if (auto parent_table = current_context->getParentTable())
        create_context->setParentTable(*parent_table);

    /// Before actually creating/replacing the table, check if it will lead to cyclic dependencies.
    /// For a plain create this check runs later, after the existence fast path below: a
    /// `CREATE TABLE IF NOT EXISTS` over an existing table must be a no-op even when the (new, unused)
    /// definition would fail create-only validation, mirroring the check order of `doCreateTable`.
    if (!is_plain_create)
        checkTableCanBeAddedWithNoCyclicDependencies(create, query_ptr, create_context);

    auto make_drop_context = [&](bool bypass_size_guard) -> ContextMutablePtr
    {
        ContextMutablePtr drop_context = Context::createCopy(current_context);
        drop_context->setQueryContext(std::const_pointer_cast<Context>(current_context));
        drop_context->setDDLOrOnClusterInternal(true);
        drop_context->setQueryExecutionStartedCallback({});
        /// Bypass = "the size guard was already enforced upstream; do not re-check or consume `force_drop_table` twice".
        if (bypass_size_guard)
        {
            drop_context->setSetting("max_table_size_to_drop", Field(UInt64{0}));
            drop_context->setSetting("max_partition_size_to_drop", Field(UInt64{0}));
        }
        return drop_context;
    };

    /// The temporary table is an implementation detail: renaming it to the final name and dropping it on
    /// failure are internal operations that must not require the user to hold RENAME/DROP privileges on it.
    /// A plain `CREATE TABLE ... AS SELECT` only requires CREATE + INSERT (+ SELECT on the sources, still
    /// checked by the populating INSERT SELECT below, which runs as the user), so those internal steps run
    /// with a full-access context derived from the global context. Settings and any
    /// Replicated-database ZooKeeper transaction are propagated so the operations behave and replicate
    /// correctly. This is used only for the plain-create case; REPLACE keeps running as the user, whose
    /// query context its publishing rename has to reach (see the rename below).
    ///
    /// `bypass_size_guard` additionally zeroes `max_table_size_to_drop` / `max_partition_size_to_drop`. The
    /// size guard is meaningful only for user-visible tables; a populated-then-abandoned temporary table can
    /// exceed it, and its cleanup DROP must always succeed or the temporary table would be stranded. Pass it
    /// for the cleanup DROPs; the publishing RENAME does not consult these settings, so it does not need it
    /// (this mirrors the `bypass_size_guard` argument of `make_drop_context` used by REPLACE).
    auto make_internal_context = [&](bool bypass_size_guard) -> ContextMutablePtr
    {
        ContextMutablePtr internal_context = Context::createCopy(current_context->getGlobalContext());
        internal_context->makeQueryContext();
        internal_context->setSettings(current_context->getSettingsRef());
        /// The settings copied above can make the internal DROPs below wait; the element is the only way out.
        internal_context->setProcessListElement(current_context->getProcessListElementSafe());
        internal_context->setDDLOrOnClusterInternal(true);
        if (bypass_size_guard)
        {
            internal_context->setSetting("max_table_size_to_drop", Field(UInt64{0}));
            internal_context->setSetting("max_partition_size_to_drop", Field(UInt64{0}));
        }
        if (auto txn = current_context->getZooKeeperMetadataTransaction())
        {
            internal_context->setQueryKindReplicatedDatabaseInternal();
            internal_context->setQueryContext(std::const_pointer_cast<Context>(current_context));
            internal_context->initZooKeeperMetadataTransaction(txn, /*attach_existing=*/true);
        }
        return internal_context;
    };

    auto ast_drop = make_intrusive<ASTDropQuery>();
    String table_to_replace_name = create.getTable();

    {
        auto database = DatabaseCatalog::instance().getDatabase(create.getDatabase());
        if (database->getUUID() == UUIDHelpers::Nil)
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                            "{} query is supported only for Atomic databases",
                            is_plain_create
                ? "CREATE ... AS SELECT via a temporary table"
                : (create.create_or_replace
                    ? (create.is_materialized_view ? "CREATE OR REPLACE MATERIALIZED VIEW"
                        : (create.isView() ? "CREATE OR REPLACE VIEW" : "CREATE OR REPLACE TABLE"))
                    : "REPLACE TABLE"));

        /// For a plain create the final name must not already exist (as an active table, as a dictionary, or
        /// reserved by a detached table). Check it up front, before the create-only validations below (table
        /// name length, cyclic dependencies) and before authorizing or running the populating SELECT, so that
        /// (a) an `IF NOT EXISTS` create on a taken name is a no-op that does not run (and does not require
        /// access to) the SELECT and does not fail validations that only matter when a table is actually
        /// created (mirroring `doCreateTable`, where the existence check precedes them), and (b) a plain
        /// create over a taken name fails fast, with the same error `doCreateTable` reports, before the
        /// (potentially expensive) populate. This mirrors the full existence handling of `doCreateTable`
        /// (`isTableExist` plus the detached-name `checkMetadataFilenameAvailability` branch), not just the
        /// active-table probe. This check is not under the table DDL guard, so it can race with a concurrent
        /// create; the final RENAME below re-establishes correctness (it fails if the target appeared
        /// meanwhile, which for `IF NOT EXISTS` is a no-op).
        if (is_plain_create)
        {
            if (database->isTableExist(table_to_replace_name, current_context))
            {
                if (create.if_not_exists)
                    return {};
                /// Preserve the established error contract: a name already used by a dictionary reports
                /// `DICTIONARY_ALREADY_EXISTS`, not `TABLE_ALREADY_EXISTS` (mirrors `doCreateTable` and
                /// `02973_dictionary_table_exception_fix`).
                if (database->getTable(table_to_replace_name, current_context)->isDictionary())
                    throw Exception(ErrorCodes::DICTIONARY_ALREADY_EXISTS, "Dictionary {}.{} already exists",
                        backQuoteIfNeed(create.getDatabase()), backQuoteIfNeed(table_to_replace_name));
                throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Table {}.{} already exists",
                    backQuoteIfNeed(create.getDatabase()), backQuoteIfNeed(table_to_replace_name));
            }
            else if (!create.attach)
            {
                /// The final name may still be reserved by a table in a detached / detached-permanently state:
                /// its metadata file is present even though `isTableExist` is false. Mirror `doCreateTable` so
                /// that `IF NOT EXISTS` is a no-op and a plain create fails with the metadata-name availability
                /// error -- both before the populate. Otherwise a no-op could run the SELECT, raise a source
                /// `ACCESS_DENIED`, or trigger scalar-subquery side effects, and a plain create could surface a
                /// source-query failure instead of the existing detached-name error, before the RENAME finally
                /// discovers the collision.
                try
                {
                    database->checkMetadataFilenameAvailability(table_to_replace_name);
                }
                catch (const Exception & e)
                {
                    /// Only a taken name makes `IF NOT EXISTS` a no-op; other errors (e.g. an invalid name) propagate.
                    if (create.if_not_exists && e.code() == ErrorCodes::TABLE_ALREADY_EXISTS)
                        return {};
                    throw;
                }
            }
        }

        /// Fail before the replacement is created and populated. The name has no `DDLGuard` here,
        /// so `pre_swap_check` below checks again before the swap.
        if (create.replace_view)
            if (auto table = database->tryGetTable(table_to_replace_name, current_context))
                checkCanBeReplacedByView(*table);

        if (isFreshDefinition(mode))
            database->checkTableNameLength(table_to_replace_name);
    }

    if (is_plain_create)
        checkTableCanBeAddedWithNoCyclicDependencies(create, query_ptr, create_context);

    /// A non-APPEND refreshable materialized view exclusively owns its target table. The replacement is
    /// built while the view being replaced still owns it, so reject only when a different view owns it.
    /// Gate this like the constructor-side guard, which only applies to non-APPEND refreshable views.
    if (create.is_materialized_view && create.refresh_strategy && !create.refresh_strategy->isAppend())
    {
        auto target_table_id = create.getTargetTableID(ViewTarget::To);
        if (!target_table_id.empty())
        {
            if (target_table_id.database_name.empty())
                target_table_id.database_name = create.getDatabase();
            if (auto task = getContext()->getRefreshSet().tryGetTaskForInnerTable(target_table_id))
            {
                auto owner_view_id = task->getInfo().view_id;
                if (owner_view_id != StorageID{create.getDatabase(), table_to_replace_name})
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Table {} is already a target of another refreshable materialized view: {}",
                        target_table_id.getFullTableName(), owner_view_id.getFullTableName());
            }
        }
    }

    {
        const String name_hash = TemporaryReplaceTableName::calculateHash(create.getDatabase(), create.getTable());
        const String random_suffix = [&]()
        {
            if (auto txn = current_context->getZooKeeperMetadataTransaction())
            {
                /// Avoid different table name on database replicas
                UInt64 hashed_zk_path = sipHash64(txn->getTaskZooKeeperPath());
                return getHexUIntLowercase(hashed_zk_path);
            }
            if (!current_context->getCurrentQueryId().empty())
            {
                const UInt32 hashed_query_id = static_cast<UInt32>(sipHash64(current_context->getCurrentQueryId()));
                return getRandomASCIIString(/*length=*/8) + getHexUIntLowercase(hashed_query_id);
            }
            return getRandomASCIIString(/*length=*/16);
        }();

        const String tmp_replace_table_name = TemporaryReplaceTableName{.name_hash = name_hash, .random_suffix = random_suffix}.toString();
        create.setTable(tmp_replace_table_name);

        ast_drop->setTable(create.getTable());
        ast_drop->is_dictionary = create.is_dictionary;
        ast_drop->setDatabase(create.getDatabase());
        ast_drop->kind = ASTDropQuery::Drop;
        /// Every DROP issued through this AST addresses the internal temporary name, which no grant can
        /// cover: on the failure path it is the temporary table this call created, and after a successful
        /// EXCHANGE it is the replaced table, whose drop `pre_swap_check` below already authorized against
        /// its own user-visible name and kind. Authorizing the random name could only produce a spurious
        /// `ACCESS_DENIED`, so skip the check.
        ast_drop->no_access_check = true;
    }

    /// The populating INSERT SELECT runs against the internal temporary table, so its (random) name is
    /// recorded in this query's access info and would surface in `system.query_log` `tables`. The temporary
    /// table is an implementation detail whose random name is meaningless to the user and would make the log
    /// non-deterministic, so scrub it. This must run on every exit after the populate may have touched the
    /// temporary table -- the successful publish, the `IF NOT EXISTS` lost-race no-op, and any failure or
    /// rethrow -- because `executeQuery.cpp` copies the access info into the log for failed queries too, so a
    /// denied or failing `CREATE ... AS SELECT` would otherwise leak the internal name. The final table name is
    /// added to the log independently, from the query's target (see `IInterpreter::extendQueryLogElem`).
    auto scrub_temp_table_from_query_log = [&]()
    {
        if (create.isCreateQueryWithImmediateInsertSelect() && getContext()->hasQueryContext())
            getContext()->getQueryContext()->removeQueryAccessInfoTable(
                StorageID{create.getDatabase(), create.getTable()}.getFullTableName());
    };

    bool created = false;
    bool renamed = false;
    try
    {
        /// Create temporary table (random name will be generated)
        DDLGuardPtr ddl_guard;
        InterpreterCreateQuery create_interpreter(query_ptr, create_context);
        create_interpreter.setInternal(internal);
        [[maybe_unused]] bool done = create_interpreter.doCreateTable(create, properties, ddl_guard, mode);
        ddl_guard.reset();
        chassert(done);
        created = true;

        /// If table has dependencies - add them to the graph
        addTableDependencies(create, query_ptr, getContext());

        /// The populate below runs against the internal temporary table, so `InterpreterInsertQuery` would
        /// authorize `INSERT` on the random `_tmp_replace_*` name rather than the final name -- a privilege
        /// no grant can express (issue #90919) and one the user does not need. Authorize `INSERT` on the
        /// final name up front instead -- as the user, over the columns that will be inserted -- and then
        /// skip the redundant target-`INSERT` check on the temporary name inside the populate. The source
        /// `SELECT` access is still checked by the populate as the user. This is the same contract as
        /// populating the final table directly: both a plain `CREATE TABLE ... AS SELECT` (which on a
        /// non-Atomic database still inserts into the final name) and a plain
        /// `CREATE MATERIALIZED VIEW ... POPULATE` require `INSERT` on the final name, so a table-scoped
        /// `CREATE TABLE` + `INSERT ON db.dst` grant is sufficient here too.
        if (create.isCreateQueryWithImmediateInsertSelect())
        {
            auto temp_table = DatabaseCatalog::instance().getTable(
                StorageID{create.getDatabase(), create.getTable(), create.uuid}, current_context);
            auto temp_metadata = temp_table->getInMemoryMetadataPtr(current_context, false);
            const Names insert_columns = temp_metadata->getSampleBlockNonMaterialized().getNames();
            current_context->checkAccess(
                AccessType::INSERT, StorageID{create.getDatabase(), table_to_replace_name}, insert_columns);
        }

        /// Try fill temporary table. Note: POPULATE here uses the legacy, non-atomic population - the
        /// atomic path is only wired into the plain CREATE flow, not the create-or-replace flow (which
        /// populates a temporary table and then atomically swaps it in via EXCHANGE/RENAME).
        BlockIO fill_io = fillTableIfNeeded(create, /*published_table_name=*/table_to_replace_name);
        /// For queries like 'CREATE OR REPLACE TABLE ... AS SELECT * INSERT' might take a long time,
        /// passing this callback allows tcp sessions to send progress, stats and logs.
        /// It prevents getting socket timeout as well.
        bool with_interactive_cancel = create.isCreateQueryWithImmediateInsertSelect();
        if (fill_io.pipeline.initialized())
        {
            /// The read progress, the read limits and the read quota are accounted through the process-list element.
            fill_io.pipeline.setProcessListElement(getContext()->getProcessListElement());
            getContext()->onQueryExecutionStarted();
        }
        executeTrivialBlockIO(fill_io, getContext(), with_interactive_cancel);
        /// No table is read past this point. Release before the rename: a synchronous drop of the old table waits for every snapshot.
        releaseQueryStorageSnapshots(current_context);

        /// Replace target table with created one
        ASTRenameQuery::Element elem
        {
            ASTRenameQuery::Table
            {
                create.getDatabase().empty() ? nullptr : make_intrusive<ASTIdentifier>(create.getDatabase()),
                make_intrusive<ASTIdentifier>(create.getTable())
            },
            ASTRenameQuery::Table
            {
                create.getDatabase().empty() ? nullptr : make_intrusive<ASTIdentifier>(create.getDatabase()),
                make_intrusive<ASTIdentifier>(table_to_replace_name)
            }
        };

        auto ast_rename = make_intrusive<ASTRenameQuery>(ASTRenameQuery::Elements{std::move(elem)});
        ast_rename->dictionary = create.is_dictionary;
        if (is_plain_create)
        {
            /// Plain CREATE ... AS SELECT: the target must not exist. A plain RENAME asserts this and fails
            /// with TABLE_ALREADY_EXISTS if a concurrent query created the target while we were populating the
            /// temporary table (handled below for IF NOT EXISTS).
            ast_rename->exchange = false;
            ast_rename->rename_if_cannot_exchange = false;
        }
        else if (create.create_or_replace || create.replace_view)
        {
            /// CREATE OR REPLACE TABLE/VIEW
            /// Will execute ordinary RENAME instead of EXCHANGE if the target table does not exist
            ast_rename->rename_if_cannot_exchange = true;
            ast_rename->exchange = false;
        }
        else
        {
            /// REPLACE TABLE/VIEW
            /// Will execute EXCHANGE query and fail if the target table does not exist
            ast_rename->exchange = true;
        }

        FailPointInjection::pauseFailPoint(FailPoints::create_or_replace_before_rename);

        /// The size check runs once inside the rename's `DDLGuard`s via `setPreSwapCheck`.
        /// If it throws, no rename happens and the catch block below drops the temp. For a plain create the
        /// rename publishes an internal temporary table under the final name, so it runs with a full-access
        /// context (the user is not required to hold RENAME/DROP on the temporary table); REPLACE keeps
        /// running as the user, because the rename has to invalidate this query's storage cache for the
        /// swapped names, and that cache lives on the user's query context (see the `dropStorageCacheEntry`
        /// calls in `InterpreterRenameQuery::executeToTables` and issue #108726).
        ///
        /// The access check of the rename itself is skipped either way: it authorizes `SELECT` and
        /// `DROP TABLE` on the name it renames from -- the random `_tmp_replace_*` name here, which no grant
        /// can cover (issue #90919) -- and `CREATE TABLE` and `INSERT` on the name it renames to, which for a
        /// replaced view or dictionary are not even the grants of its kind. The privileges that matter are
        /// checked against user-visible names instead: `CREATE`/`DROP` on the final name up front (see
        /// `getRequiredAccess`) and `DROP` of the replaced table's own kind in `pre_swap_check` below, which
        /// still runs as the user.
        ContextPtr rename_context = is_plain_create ? ContextPtr{make_internal_context(/*bypass_size_guard=*/false)} : current_context;
        InterpreterRenameQuery interpreter_rename{ast_rename, rename_context};
        interpreter_rename.setSkipAccessCheck(true);
        interpreter_rename.setPreSwapCheck(
            [&current_context, &create](const StorageID & to_drop_id)
            {
                /// Look the name up in the database, not through the query's storage cache, so this checks
                /// the object the `EXCHANGE` swaps out even if the cache holds an older one for the name.
                auto database = DatabaseCatalog::instance().tryGetDatabase(to_drop_id.getDatabaseName());
                if (auto to_drop = database ? database->tryGetTable(to_drop_id.getTableName(), current_context) : nullptr)
                {
                    if (create.replace_view)
                        checkCanBeReplacedByView(*to_drop);
                    /// The replaced table is dropped after the swap, under an internal temporary name that
                    /// grants cannot cover, so check the drop privilege for its kind here, on its real name.
                    current_context->checkAccess(getDropAccessType(*to_drop), to_drop_id);
                    to_drop->checkTableSizeBelowDropLimit(current_context);
                }
            });
        try
        {
            interpreter_rename.execute();
        }
        catch (const Exception & e)
        {
            /// A concurrent query created the target while we were populating the temporary table. For a plain
            /// `CREATE TABLE IF NOT EXISTS ... AS SELECT` this is a no-op: drop the temporary table and return
            /// without error. For a plain create without IF NOT EXISTS (and for REPLACE) the error propagates.
            if (is_plain_create && create.if_not_exists && e.code() == ErrorCodes::TABLE_ALREADY_EXISTS)
            {
                InterpreterDropQuery(ast_drop, make_internal_context(/*bypass_size_guard=*/true)).execute();
                scrub_temp_table_from_query_log();
                create.setTable(table_to_replace_name);
                return {};
            }
            throw;
        }
        renamed = true;

        if (!is_plain_create && !interpreter_rename.renamedInsteadOfExchange())
        {
            /// After the exchange the temporary name holds the replaced table, which may be of a different
            /// kind than the new one (e.g. a dictionary replaced by a view), so the drop must match its kind.
            if (auto replaced = DatabaseCatalog::instance().tryGetTable(StorageID{create.getDatabase(), create.getTable()}, current_context))
                ast_drop->is_dictionary = replaced->isDictionary();
            /// `pre_swap_check` also gated the size; bypass to avoid double-consuming
            /// the `force_drop_table` flag inside `Context::checkCanBeDropped`.
            auto drop_context = make_drop_context(/*bypass_size_guard=*/true);
            InterpreterDropQuery(ast_drop, drop_context).execute();
        }

        /// The replacement view's refresher was created paused so it could not touch the target
        /// before the rename. Resume it now, unless stop_refreshable_materialized_views_on_startup
        /// keeps refreshable views stopped, in which case it stays stopped like a plain CREATE.
        if (!current_context->getGlobalContext()->getSettingsRef()[Setting::stop_refreshable_materialized_views_on_startup])
            for (const auto & task : current_context->getRefreshSet().findTasks({create.getDatabase(), table_to_replace_name}))
                task->start();

        scrub_temp_table_from_query_log();

        create.setTable(table_to_replace_name);

        return {};
    }
    catch (...)
    {
        /// Drop the temp table we just created if it was not renamed to the target name.
        /// Bypassing the size guard is safe here: the temp name is unique to this call, and the cleanup must
        /// succeed even after the temporary table has grown past `max_table_size_to_drop`, or a late failure
        /// would strand it. The user is not required to hold DROP on the internal temporary table either --
        /// its cleanup must not turn a denied source SELECT into an ACCESS_DENIED on the temporary name --
        /// which is what `ast_drop->no_access_check` above is for.
        if (created && !renamed)
        {
            auto drop_context = is_plain_create ? make_internal_context(/*bypass_size_guard=*/true) : make_drop_context(/*bypass_size_guard=*/true);
            try
            {
                InterpreterDropQuery(ast_drop, drop_context).execute();
            }
            catch (...)
            {
                tryLogCurrentException("InterpreterCreateQuery", "Cannot DROP temporary table");
            }
        }
        /// The temporary name is still set on `create` here (it is reset to the final name only on the success
        /// and lost-race-no-op paths), so scrub it before the error propagates and gets logged.
        scrub_temp_table_from_query_log();
        throw;
    }
}

BlockIO InterpreterCreateQuery::doCreateOrReplaceTemporaryTable(ASTCreateQuery & create,
                                                                const InterpreterCreateQuery::TableProperties & properties, LoadingStrictnessLevel mode)
{
    /// Bare `REPLACE` requires the target to exist, so it never adds a table.
    if (create.create_or_replace)
        checkTemporaryTablesLimit(getContext(), create.getTable());

    DatabasePtr database = DatabaseCatalog::instance().getDatabase(DatabaseCatalog::TEMPORARY_DATABASE);

    String temporary_table_name = create.getTable();

    auto creator = [&](const StorageID & table_id)
    {
        auto res = StorageFactory::instance().get(create,
            database->getTableDataPath(table_id.getTableName()),
            getContext(),
            getContext()->getGlobalContext(),
            properties.columns,
            properties.constraints,
            mode,
            is_restore_from_backup);
        validateStorage(*res, create, mode, getContext(), /*is_temporary=*/true);
        return res;
    };

    auto temporary_table = TemporaryTableHolder(getContext(), creator, query_ptr);
    /// Bare `REPLACE` requires the target to exist (`updateExternalTable` throws `UNKNOWN_TABLE`);
    /// `CREATE OR REPLACE` accepts either state. Both calls are thread-safe.
    auto session_context = getContext()->getSessionContext();
    if (create.create_or_replace)
        session_context->addOrUpdateExternalTable(temporary_table_name, std::move(temporary_table));
    else
        session_context->updateExternalTable(temporary_table_name, std::move(temporary_table));
    /// Note, until BlockIO will be "executed" - the table is empty, so it is not atomic, but this is OK, since concurrent access from the same session to a temporary table is not possible
    return fillTableIfNeeded(create);
}

namespace
{
/// The population's own `SETTINGS` are reapplied on top of its context under the names they were written with.
constexpr std::array<std::string_view, 3> settings_sending_population_to_other_servers
{
    "allow_experimental_parallel_reading_from_replicas",
    "enable_parallel_replicas",
    "parallel_distributed_insert_select",
};
}

BlockIO InterpreterCreateQuery::fillTableIfNeeded(const ASTCreateQuery & create, const String & published_table_name)
{
    /// A non-empty `published_table_name` means `create.getTable()` is the internal temporary name of
    /// `doCreateOrReplaceTable` and the table will be published under `published_table_name`. The fills
    /// below then write into a name no grant can cover (issue #90919), so their target-side access is
    /// authorized against the user-visible name the table will be published under instead.
    const bool target_is_temporary = !published_table_name.empty();

    /// The data comes from the backup. A definition there may still say `AS SELECT`, `POPULATE` or `CLONE AS`.
    if (is_restore_from_backup)
        return {};

    /// If the query is a CREATE SELECT, insert the data into the table.
    if (create.isCreateQueryWithImmediateInsertSelect())
    {
        auto insert = make_intrusive<ASTInsertQuery>();
        insert->table_id = {create.getDatabase(), create.getTable(), create.uuid};
        insert->select = create.select->clone();

        ContextMutablePtr insert_context = getContext();
        /// Every replica of a `Replicated` database executes this entry and fills its own copy of the table, so the population
        /// must neither read through parallel replicas nor be sent to other servers as a distributed `INSERT`.
        if (getContext()->getZooKeeperMetadataTransaction())
        {
            auto local_context = Context::createCopy(getContext());
            local_context->setSetting("parallel_distributed_insert_select", Field{0});
            local_context->setSetting("enable_parallel_replicas", Field{0});
            removeSettingsFromQuery(insert->select, settings_sending_population_to_other_servers);
            if (create.is_materialized_view)
                local_context->setAllowCompoundTableIdentifierQualification(false);
            insert_context = local_context;
        }
        else if (create.is_materialized_view)
        {
            /// The `POPULATE` query is the stored definition of the view.
            insert_context = Context::createCopy(getContext());
            insert_context->setAllowCompoundTableIdentifierQualification(false);
        }

        InterpreterInsertQuery interpreter(
            insert,
            insert_context,
            insert_context->getSettingsRef()[Setting::insert_allow_materialized_columns],
            /* no_squash */ false,
            /* no_destination */ false,
            /* async_isnert */ false);
        /// The caller authorized `INSERT` on `published_table_name` before the populate.
        interpreter.setSkipTargetInsertAccessCheck(target_is_temporary);
        return interpreter.execute();
    }

    /// If the query is a CREATE TABLE .. CLONE AS ..., attach all partitions of the source table to the newly created table.
    if (create.is_clone_as && !as_table_saved.empty() && !create.is_create_empty && !create.is_ordinary_view
        && (!create.is_materialized_view || create.is_populate))
    {
        String as_database_name = getContext()->resolveDatabase(as_database_saved);

        auto partition = make_intrusive<ASTPartition>();
        partition->all = true;

        auto command = make_intrusive<ASTAlterCommand>();
        command->replace = false;
        command->type = ASTAlterCommand::REPLACE_PARTITION;
        command->partition = command->children.emplace_back(std::move(partition)).get();
        command->from_database = as_database_name;
        command->from_table = as_table_saved;
        command->to_database = create.getDatabase();
        command->to_table = create.getTable();

        auto command_list = make_intrusive<ASTExpressionList>();
        command_list->children.push_back(command);

        auto query = make_intrusive<ASTAlterQuery>();
        query->setDatabase(create.getDatabase());
        query->setTable(create.getTable());
        query->uuid = create.uuid;
        auto * alter = query->as<ASTAlterQuery>();

        alter->alter_object = ASTAlterQuery::AlterObjectType::TABLE;
        alter->set(alter->command_list, command_list);

        /// The result of this internal ALTER is not visible to the user,
        /// so disable verbose output to avoid creating a pulling pipeline
        /// that executeTrivialBlockIO cannot handle.
        auto alter_context = Context::createCopy(getContext());
        alter_context->setSetting("alter_partition_verbose_result", Field(false));
        InterpreterAlterQuery interpreter_alter{query, alter_context};
        if (target_is_temporary)
        {
            /// The attach addresses the internal temporary table, so `InterpreterAlterQuery` would authorize
            /// `ALTER DELETE` and `INSERT` on its random `_tmp_replace_*` name -- a privilege no grant can
            /// express (issue #90919) and one the user does not need. Authorize the very same access against
            /// the name the table will be published under instead, as the user, and skip the interpreter's
            /// own check on the temporary name. A `CREATE TABLE ... CLONE AS` that populates the final table
            /// directly requires exactly these grants, so the contract is the same either way.
            getContext()->checkAccess(InterpreterAlterQuery::getRequiredAccessForCommand(
                *command, create.getDatabase(), published_table_name, InterpreterAlterQuery::RowExistsColumnKind::Regular, getContext()));
            interpreter_alter.setSkipAccessCheck(true);
        }
        return interpreter_alter.execute();
    }

    return {};
}

bool InterpreterCreateQuery::shouldPopulateMaterializedViewAtomically(const ASTCreateQuery & create) const
{
    /// `CREATE OR REPLACE` / `REPLACE` go through doCreateOrReplaceTable, which populates a temporary table
    /// and then atomically swaps it in via EXCHANGE/RENAME. Coordinating the exclusive-lock cut with that
    /// swap (and with the old view's still-live subscription) is not handled here, so those queries keep
    /// the legacy non-atomic population; only the plain CREATE flow is atomic.
    bool applies = create.isCreateQueryWithImmediateInsertSelect()
        && create.is_materialized_view && !create.is_clone_as && !internal
        && !create.replace_table && !create.replace_view
        && getContext()->getSettingsRef()[Setting::materialized_views_populate_atomically];

    if (!applies)
        return false;

    /// A CREATE executed as an entry of a `Replicated` database's DDL log (`POPULATE` is allowed there
    /// with `database_replicated_allow_heavy_create`) cannot honor the atomic path's "a failed CREATE
    /// leaves nothing behind" contract: by the time the population fails, the entry's metadata transaction
    /// has already been committed by the creation of the view - `DatabaseReplicated::dropTable` would try
    /// to add a `ZooKeeper` operation to an already executed transaction (a logical error) - and even a
    /// successful unilateral drop would diverge this replica from the replicas where the same entry
    /// succeeded. Rather than advertising rollback-and-retry semantics that cannot be provided, fall back
    /// to the legacy non-atomic population, the pre-existing behavior of `POPULATE` under this override.
    if (getContext()->getZooKeeperMetadataTransaction())
    {
        LOG_INFO(getLogger("InterpreterCreateQuery"),
            "Populating materialized view {}.{} non-atomically because it is created by an entry of a "
            "replicated database DDL log, where a failed atomic population could not be rolled back. "
            "Rows inserted into the source during the population may be missed or duplicated.",
            backQuoteIfNeed(create.getDatabase()), backQuoteIfNeed(create.getTable()));
        return false;
    }

#if CLICKHOUSE_CLOUD
    /// In a Shared database the view is committed to the catalog only after the population, so no replica can
    /// subscribe to it in time and the local cut cannot deliver rows exactly once.
    if (SharedDatabaseCatalog::isInitialQuery(getContext()))
    {
        LOG_INFO(getLogger("InterpreterCreateQuery"),
            "Populating materialized view {}.{} non-atomically because it is created in a Shared database, "
            "where the population cannot be cut consistently across replicas. "
            "Rows inserted into the source during the population may be missed.",
            backQuoteIfNeed(create.getDatabase()), backQuoteIfNeed(create.getTable()));
        return false;
    }
#endif

    return true;
}

std::optional<QualifiedTableName> InterpreterCreateQuery::tryGetAtomicPopulateSourceName(const ASTCreateQuery & create) const
{
    auto context = getContext();
    QualifiedTableName qualified_name{create.getDatabase(), create.getTable()};
    auto ref_dependencies = getDependenciesFromCreateQuery(context->getGlobalContext(), qualified_name, query_ptr, context->getCurrentDatabase());

    /// The view is fed by inserts into a single source table (its `FROM` table); that table is what we must
    /// subscribe to and snapshot atomically. If the view has no such single source (e.g. it selects from a
    /// subquery, a table function, or a join without a clear driving table), there is nothing to race
    /// against, so atomic population does not apply.
    if (!ref_dependencies.mv_from_dependency)
        return std::nullopt;

    return ref_dependencies.mv_from_dependency->getQualifiedName();
}

StoragePtr InterpreterCreateQuery::getValidatedAtomicPopulateSource(const ASTCreateQuery & create)
{
    auto context = getContext();

    QualifiedTableName qualified_name{create.getDatabase(), create.getTable()};
    auto ref_dependencies = getDependenciesFromCreateQuery(context->getGlobalContext(), qualified_name, query_ptr, context->getCurrentDatabase());

    if (!ref_dependencies.mv_from_dependency)
        return nullptr;

    /// The caller holds the DDL guard of the source's name, so from here until the guard is released the
    /// name cannot be renamed, exchanged or dropped. But the per-query storage cache may already hold a
    /// mapping for the name that was resolved *before* the guard was acquired - validating the view's
    /// SELECT resolves the source - and a RENAME or EXCHANGE may have changed the owner of the name in
    /// between. Drop the cache entry so the resolution below sees the current owner; it re-fills the
    /// cache, so every later read of this query (in particular the population's SELECT) resolves the name
    /// to the same table that is locked, subscribed and snapshotted here.
    if (context->hasQueryContext())
        context->getQueryContext()->dropStorageCacheEntry(*ref_dependencies.mv_from_dependency);

    auto source = resolveStorageProxyLoading(
        DatabaseCatalog::instance().tryGetTable(*ref_dependencies.mv_from_dependency, context));

    /// The view's SELECT was validated against the source before the view was published, so the source
    /// existed then; not finding it now means it was dropped, renamed or exchanged away in the window
    /// between that validation and the acquisition of the source-name DDL guard the caller holds. The
    /// view is already published, so falling back to the legacy population is not an option: its
    /// INSERT ... SELECT would fail on the vanished name *outside* the rollback scope of
    /// `fillMaterializedViewAtomically`, leaving the just-created view behind (and subscribed to a name
    /// nobody owns), so a retry would get TABLE_ALREADY_EXISTS. Throw instead - we are inside the
    /// rollback scope, so the view is dropped and the failed CREATE leaves nothing behind.
    if (!source)
        throw Exception(ErrorCodes::UNKNOWN_TABLE,
            "Table {} does not exist. It was dropped, renamed or exchanged concurrently with"
            " CREATE MATERIALIZED VIEW ... POPULATE reading from it",
            ref_dependencies.mv_from_dependency->getNameForLogs());

    /// Some sources (views, `Distributed`, `Merge`, `Buffer`, `Log` family, ...) cannot provide a pinned
    /// point-in-time snapshot, or are not in an `Atomic` database so the snapshot cannot be addressed by
    /// UUID. We cannot populate atomically from them, so fall back to the legacy non-atomic population
    /// (the previous behavior) instead of failing - this keeps existing `POPULATE` queries working. The
    /// fallback is best-effort, so record in the log that rows inserted during the population may be
    /// missed or duplicated.
    if (!source->supportsPinnedSnapshot() || source->getStorageID().uuid == UUIDHelpers::Nil)
    {
        LOG_INFO(getLogger("InterpreterCreateQuery"),
            "Populating materialized view {} non-atomically because its source table {} (engine {}) does not "
            "support reading a pinned point-in-time snapshot. Rows inserted into the source during the "
            "population may be missed or duplicated in the view.",
            qualified_name.getFullName(), source->getStorageID().getNameForLogs(), source->getName());
        return nullptr;
    }

    return source;
}

namespace
{

/// Settings that would take the population read off the pinned local snapshot, see
/// `fillMaterializedViewAtomically`. They are forced on the population context, but query-local `SETTINGS`
/// are reapplied on top of the context later - by the analyzer in `QueryTreeBuilder::buildSelectExpression`
/// and by the old interpreter in `InterpreterSelectQuery::initSettings` - so a view defined as
/// `... POPULATE AS SELECT ... SETTINGS enable_parallel_replicas = 1` would otherwise re-enable remote
/// reads for the population. Both the setting name and its alias have to be listed, because a `SETTINGS`
/// clause keeps the name as it was written and resolves the alias only when the change is applied.
///
/// `removeSettingsFromQuery` drops both the `name = value` and the `name = DEFAULT` forms - the latter
/// matters just as much, because `InterpreterSetQuery::resetSettingsToDefaultValue` restores the built-in
/// default, and for two of these settings that default is the dangerous value
/// (`parallel_distributed_insert_select = 2`, `enable_shared_storage_snapshot_in_query = true`). It also
/// detaches a `SETTINGS` clause that ends up empty, so the population query never formats to a bare
/// `SETTINGS` keyword, which would throw on re-parse.
constexpr std::array<std::string_view, 5> settings_incompatible_with_pinned_snapshot
{
    "allow_experimental_parallel_reading_from_replicas",
    "enable_parallel_replicas",
    "parallel_distributed_insert_select",
    "enable_shared_storage_snapshot_in_query",
    "make_distributed_plan",
};

}

std::optional<BlockIO> InterpreterCreateQuery::fillMaterializedViewAtomically(const ASTCreateQuery & create, DDLGuardPtr & ddl_guard, DDLGuardPtr & source_ddl_guard)
{
    try
    {
        return fillMaterializedViewAtomicallyImpl(create, ddl_guard, source_ddl_guard);
    }
    catch (...)
    {
        /// The rollback `DROP` below takes the DDL guard of this very view, so the guard we still hold (when
        /// the failure happened before the cut) has to be released first, otherwise the drop deadlocks on it.
        /// The source's guard has to go too: holding it while acquiring the view's guard inside the drop
        /// could invert the canonical (database, table) acquisition order and deadlock against a concurrent
        /// RENAME or EXCHANGE, and the rollback does not need the source name to be stable.
        ddl_guard.reset();
        source_ddl_guard.reset();

        /// doCreateTable has already created and started the view, but the atomic cut failed - most
        /// realistically `lockExclusively` timed out on a busy source, before `addDependencies` subscribed
        /// the view to it. Letting the exception escape as-is would leave behind a view that exists but is
        /// not registered as a dependent of the source, so future inserts would silently never populate it.
        /// Drop the just-created view instead, so the failed CREATE leaves behind nothing of what it
        /// created and can simply be retried (the same no-orphan contract as the temporary-table path of
        /// CREATE TABLE ... AS SELECT). The contract covers the objects this CREATE created: the view, its
        /// subscription and - for the plain ENGINE form, where the view owns its data - the populated rows,
        /// which the DROP removes with the view. For the `TO target` form the target table is a pre-existing
        /// table that is not ours to roll back: rows the failed population already appended to it stay
        /// there, exactly as after a failed `INSERT ... SELECT` into that table (ClickHouse inserts are not
        /// transactional across blocks), so retrying the CREATE backfills them again. That caveat is
        /// documented, and a test pins it down.
        /// A failure after the subscription is rolled back the same way - the DROP also removes the
        /// registered dependencies. That covers both building the population pipeline and running it: the
        /// population executes eagerly inside the `try` (see fillMaterializedViewAtomicallyImpl), so a
        /// runtime failure of the view's SELECT or of the target write - or a KILL of the CREATE - lands
        /// here too, after `executeTrivialBlockIO` has already torn the failed pipeline down and released
        /// its table locks. The drop runs under the global context, like the internal drop of a view's
        /// inner table: the user needed only CREATE to get here.
        ///
        /// The drop is asynchronous. Everything the rollback needs - unsubscribing the view from the source,
        /// removing it from the catalog and renaming away its metadata, so that the name is free again for a
        /// retry - happens synchronously inside `DatabaseAtomic::dropTable`; only the removal of the (empty)
        /// data is deferred to the background drop task, exactly as for a plain `DROP TABLE`. Waiting for
        /// that here would buy nothing.
        ///
        /// In a `Replicated` database the view would not be ours to drop - the entry's metadata transaction
        /// is already committed and a unilateral drop would diverge this replica - which is why
        /// `shouldPopulateMaterializedViewAtomically` never takes the atomic path for a CREATE executed as
        /// an entry of a replicated database DDL log.
        chassert(!getContext()->getZooKeeperMetadataTransaction());

        try
        {
            InterpreterDropQuery::executeDropQuery(
                ASTDropQuery::Kind::Drop,
                getContext(),
                StorageID{create.getDatabase(), create.getTable(), create.uuid},
                /* sync */ false,
                /* ignore_sync_setting */ true);
        }
        catch (...)
        {
            tryLogCurrentException(
                getLogger("InterpreterCreateQuery"),
                fmt::format(
                    "Cannot drop materialized view {}.{} while rolling back its failed atomic population; "
                    "the view exists but may not be subscribed to its source table",
                    backQuoteIfNeed(create.getDatabase()), backQuoteIfNeed(create.getTable())));
        }
        throw;
    }
}

std::optional<BlockIO> InterpreterCreateQuery::fillMaterializedViewAtomicallyImpl(const ASTCreateQuery & create, DDLGuardPtr & ddl_guard, DDLGuardPtr & source_ddl_guard)
{
    auto source = getValidatedAtomicPopulateSource(create);
    if (!source)
        return {};

    auto context = getContext();
    QualifiedTableName qualified_name{create.getDatabase(), create.getTable()};
    auto ref_dependencies = getDependenciesFromCreateQuery(context->getGlobalContext(), qualified_name, query_ptr, context->getCurrentDatabase());
    auto loading_dependencies = getLoadingDependenciesFromCreateQuery(context->getGlobalContext(), qualified_name, query_ptr);
    auto source_uuid = source->getStorageID().uuid;

    /// Subscribe the view to new inserts and capture a snapshot of the existing source data together, under
    /// a brief exclusive lock on the source. An INSERT into the source holds a shared lock on it from before
    /// it decides which views to push to until after its part is committed. So the exclusive lock drains all
    /// in-flight inserts (their data is now in the snapshot and they did not see the view yet) and blocks new
    /// ones (which, once we release, will see the view and will not be in the snapshot). Every concurrently
    /// inserted row therefore lands on exactly one side of the cut.
    ///
    /// The snapshot is captured via `getStorageSnapshot`, which does not take the table's shared lock, so it
    /// does not conflict with the exclusive lock we hold here. The population pipeline is built and executed
    /// afterwards, without holding the lock, and reads the pinned snapshot.
    ///
    /// We must disable `enable_shared_storage_snapshot_in_query`: with it on, an earlier `getStorageSnapshot`
    /// of the source (taken while validating the view's SELECT, before we acquire the lock) is cached on the
    /// query and would be returned here, defeating the point of capturing under the lock. With it off the
    /// capture below is fresh - taken under the lock, after in-flight inserts have drained. The population
    /// read still uses the pinned snapshot (it takes priority over both the cache and a fresh capture).
    auto populate_context = Context::createCopy(context);
    populate_context->setSetting("enable_shared_storage_snapshot_in_query", false);

    /// The pinned snapshot lives only in this server's contexts (`populate_context` and its query context,
    /// pinned below). The population must therefore read the source locally, from that pinned snapshot. If
    /// the internal `INSERT ... SELECT` is instead dispatched to remote replicas (parallel replicas) or
    /// through a distributed write, those remote executions do not carry the pin: they read a fresh
    /// snapshot of the source - which breaks the exactly-once cut, because rows inserted concurrently with
    /// the population are then read remotely and also delivered to the view live - and they would re-send
    /// `INSERT INTO` the just-created view on other replicas. Force the local pinned-snapshot path by
    /// disabling `parallel_distributed_insert_select`, parallel-replica reading and the distributed plan (whose
    /// tasks run as separate queries without the pin) for this insert.
    populate_context->setSetting("parallel_distributed_insert_select", Field{0});
    populate_context->setSetting("enable_parallel_replicas", Field{0});
    populate_context->setSetting("make_distributed_plan", false);
    /// The population runs the stored definition of the view.
    populate_context->setAllowCompoundTableIdentifierQualification(false);

    StorageSnapshotPtr snapshot;
    {
        /// Models the window in which the view is already published but not yet subscribed to its source -
        /// in production it is the wait for the exclusive lock right below. A test uses it to run DDL on the
        /// view concurrently and check that the view's DDL guard, still held here, serializes it after the
        /// subscription.
        FailPointInjection::pauseFailPoint(FailPoints::atomic_populate_pause_before_subscription);

        auto source_lock = source->lockExclusively(context->getCurrentQueryId(), context->getSettingsRef()[Setting::lock_acquire_timeout]);

        /// Models a failure of the cut before the view is subscribed to the source (the realistic cause is
        /// a `lockExclusively` timeout right above, which a test cannot trigger deterministically). The
        /// rollback in `fillMaterializedViewAtomically` must drop the just-created view.
        fiu_do_on(FailPoints::atomic_populate_fail_before_subscription,
        {
            throw Exception(ErrorCodes::FAULT_INJECTED,
                "Failpoint atomic_populate_fail_before_subscription is triggered");
        });

        DatabaseCatalog::instance().addDependencies(
            qualified_name,
            ref_dependencies.dependencies,
            loading_dependencies,
            TableNamesSet{ref_dependencies.mv_from_dependency->getQualifiedName()});

        auto source_metadata = source->getInMemoryMetadataPtr(populate_context, false);
        snapshot = source->getStorageSnapshot(source_metadata, populate_context);
    }

    /// The cut is done: the view is published, subscribed to the source and the snapshot is pinned. Release
    /// the view's DDL guard, which the caller kept for us across the exclusive-lock wait above, so that a
    /// concurrent `DROP` or `RENAME` of the view could not squeeze in between publishing it and subscribing
    /// it - that would have left a subscription naming a view that is no longer there, and
    /// `DatabaseCatalog::getReadyDependentViews` treats a single missing dependent as "no views are ready",
    /// silently stopping the population of *every* view of that source. The population below can take
    /// arbitrarily long, and it does not need the guard: it is an ordinary `INSERT` into the view, so a
    /// concurrent `DROP` of the view during the population is handled exactly as for any other insert.
    ///
    /// The source's DDL guard is released for the same reason: it kept the owner of the source's name
    /// stable from resolving the source (in `getValidatedAtomicPopulateSource`) until the name-keyed
    /// subscription right above, so the subscription is guaranteed to be registered on the table that was
    /// locked and snapshotted. From now on a `RENAME` of the source carries the subscription along with
    /// the name change, like for any other materialized view, so the population does not need the guard.
    ddl_guard.reset();
    source_ddl_guard.reset();

    /// Pin the snapshot so the population's SELECT reads exactly the captured data. The population's
    /// SELECT is analyzed and executed under contexts derived from the shared query context
    /// (`getQueryContext()`), so the pin must live there: a pin stored only on `populate_context` (a
    /// copy) is not seen by those reads, which would then take a fresh snapshot of the source and read
    /// rows inserted concurrently with the population - rows that are also delivered to the view live,
    /// duplicating them. Set it on `populate_context` too (harmless) for any read that uses it directly.
    populate_context->setPinnedStorageSnapshot(source_uuid, snapshot);
    if (populate_context->hasQueryContext())
        populate_context->getQueryContext()->setPinnedStorageSnapshot(source_uuid, snapshot);

    /// Models a slow start of the population. The view is already subscribed, so a test inserts into the
    /// source here and checks that the row reaches the view once - live, not again through the population
    /// (see 05315_atomic_populate_materialized_view_trivial_count).
    FailPointInjection::pauseFailPoint(FailPoints::atomic_populate_pause_before_population);

    auto insert = make_intrusive<ASTInsertQuery>();
    insert->table_id = {create.getDatabase(), create.getTable(), create.uuid};
    insert->select = create.select->clone();

    /// The settings above are forced on `populate_context`, but query-local `SETTINGS` of the view's SELECT
    /// are applied on top of the context afterwards and could re-enable remote reads, which do not carry the
    /// pin. Scrub them from the population query - it is a copy, so the view's stored definition (used for
    /// the live pushes, which are not bound to a pinned snapshot) keeps them.
    removeSettingsFromQuery(insert->select, settings_incompatible_with_pinned_snapshot);

    auto populate_io = InterpreterInsertQuery(
                           insert,
                           populate_context,
                           populate_context->getSettingsRef()[Setting::insert_allow_materialized_columns],
                           /* no_squash */ false,
                           /* no_destination */ false,
                           /* async_insert */ false)
                           .execute();

    /// Run the population right here, eagerly, like `doCreateOrReplaceTable` runs its populating insert.
    /// `InterpreterInsertQuery::execute` only builds the pipeline; returning the lazy `BlockIO` to the
    /// caller would let the outer `executeQuery` drive it after the rollback scope of
    /// `fillMaterializedViewAtomically` has already exited, so a runtime failure of the population (the
    /// view's SELECT or the target write) would escape the rollback and leave the failed CREATE with the
    /// view published and subscribed - breaking the no-orphan contract. Executing here, an execution-time
    /// exception (including a KILL of the CREATE) first tears the pipeline down - `executeTrivialBlockIO`
    /// calls `onException`, releasing the pipeline's table locks, so the rollback's DROP cannot contend
    /// with them - and then unwinds into the rollback, which drops the just-created view.
    ///
    /// The interactive-cancel callback keeps TCP sessions sending progress and able to cancel the
    /// (potentially long) population, and prevents socket timeouts, exactly as for `CREATE ... AS SELECT`.
    /// The process-list element makes `KILL QUERY` cancel the population: on the lazy path the outer
    /// `executeQuery` attached it to the returned pipeline, so it has to be attached by hand here.
    populate_io.pipeline.setProcessListElement(getContext()->getProcessListElement());
    getContext()->onQueryExecutionStarted();
    executeTrivialBlockIO(populate_io, getContext(), /*with_interactive_cancel=*/true);
    return BlockIO{};
}

void InterpreterCreateQuery::prepareOnClusterQuery(ASTCreateQuery & create, ContextPtr local_context, const String & cluster_name)
{
    if (create.attach)
        return;

    /// For CREATE query generate UUID on initiator, so it will be the same on all hosts.
    /// It will be ignored if database does not support UUIDs.
    generateRandomUUIDs(create);

    /// The initiator normalizes the query with its own default database, which differs between the replicas
    /// of a cross-replication cluster.
    String expanded_cluster_name = cluster_name;
    if (create.table && getClusterExpandingMacros(expanded_cluster_name, local_context)->maybeCrossReplication())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                        "CREATE of a table, view or dictionary ON CLUSTER is not supported for a cross-replication cluster. "
                        "Run the CREATE query on each host instead");
}

BlockIO InterpreterCreateQuery::executeQueryOnCluster(ASTCreateQuery & create)
{
    prepareOnClusterQuery(create, getContext(), create.cluster);
    DDLQueryOnClusterParams params;
    params.access_to_check = getRequiredAccess();
    params.additional_access_check = [captured_query_ptr = query_ptr](const String &, bool throw_if_unresolved)
    {
        /// `throw_if_unresolved` means the hosts do not run the query as this user.
        if (!throw_if_unresolved)
            return;

        const auto & captured_create = captured_query_ptr->as<const ASTCreateQuery &>();
        if (!captured_create.columns_list || !captured_create.columns_list->indices)
            return;

        for (const auto & index : captured_create.columns_list->indices->children)
            if (const auto * declaration = index->as<ASTIndexDeclaration>())
                rejectTextIndexTransformWithoutInitiatorUser(*declaration);
    };
    return executeDDLQueryOnCluster(query_ptr, getContext(), params);
}

BlockIO InterpreterCreateQuery::execute()
{
    FunctionNameNormalizer::visit(query_ptr.get());
    auto & create = query_ptr->as<ASTCreateQuery &>();

    create.if_not_exists |= getContext()->getSettingsRef()[Setting::create_if_not_exists];

    bool is_create_database = create.database && !create.table;

    /// In Cloud, a user query can attach a detached table, but cannot create a table from a definition.
    /// Checked here because ON CLUSTER can send the query to other hosts before `createTable` runs.
    if (!is_create_database && create.attach && !isStubAttach(create)
        && !internal && !getContext()->isDDLOrOnClusterInternal()
        && getContext()->getSettingsRef()[Setting::cloud_mode])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "ATTACH TABLE with a full table definition is not supported. "
            "Use ATTACH TABLE {} to reattach an existing detached table.",
            create.getTable());

    /// `getRequiredAccess` must authorize the named collection that is stored and sent to other hosts, so the constant
    /// expressions of the source of a dictionary are evaluated once, here: one can return a new value at each evaluation
    /// (`randConstant()`). The later evaluation in `getTablePropertiesAndNormalizeCreateQuery` does not change literals.
    if (create.is_dictionary && create.dictionary && create.dictionary->source)
    {
        NormalizeAndEvaluateConstantsVisitor::Data visitor_data{getContext()};
        NormalizeAndEvaluateConstantsVisitor(visitor_data).visit(create.dictionary->source->ptr());
    }

    if (!create.cluster.empty() && !maybeRemoveOnCluster(query_ptr, getContext()))
    {
        if (create.attach_as_replicated.has_value())
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "ATTACH AS [NOT] REPLICATED is not supported for ON CLUSTER queries");

        if (is_create_database)
        {
            /// Authorize here: this is the last point that still runs as the real user, and worker legs
            /// run with no user by default. The hosts get the authorized chain in the query and read only it.
            if (create.storage && create.storage->engine
                && create.storage->engine->name == "Backup" && create.storage->engine->arguments)
                DatabaseBackup::pinBackupChain(*create.storage, DatabaseBackup::parseAndAuthorizeLocator(*create.storage, getContext()));

            if (create.storage && create.storage->engine)
                checkDatabaseEngineArgumentsAreDeterministic(*create.storage->engine, getContext());

            return executeQueryOnCluster(create);
        }
    }

    getContext()->checkAccess(getRequiredAccess());

    ASTQueryWithOutput::resetOutputASTIfExist(create);

    /// CREATE|ATTACH DATABASE
    if (is_create_database)
        return createDatabase(create);
    return createTable(create);
}


AccessRightsElements InterpreterCreateQuery::getRequiredAccess() const
{
    /// Internal queries (initiated by the server itself) always have access to everything.
    if (internal)
        return {};

    AccessRightsElements required_access;
    const auto & create = query_ptr->as<const ASTCreateQuery &>();

    if (!create.table)
    {
        required_access.emplace_back(AccessType::CREATE_DATABASE, create.getDatabase());
    }
    else if (create.is_dictionary)
    {
        required_access.emplace_back(AccessType::CREATE_DICTIONARY, create.getDatabase(), create.getTable());
    }
    else if (create.isView() && create.attach && !create.select && !create.isTemporary())
    {
        /// The short form attaches the stored definition of any kind, so it needs what `ATTACH TABLE` needs.
        required_access.emplace_back(AccessType::CREATE_TABLE, create.getDatabase(), create.getTable());
    }
    else if (create.isView())
    {
        if (create.replace_view)
            required_access.emplace_back(AccessType::DROP_VIEW | AccessType::CREATE_VIEW, create.getDatabase(), create.getTable());
        else if (create.isTemporary())
            required_access.emplace_back(AccessType::CREATE_TEMPORARY_VIEW);
        else
            required_access.emplace_back(AccessType::CREATE_VIEW, create.getDatabase(), create.getTable());
        /// After `processSQLSecurityOption` checked them, the definer can be a generated one.
        if (!sql_security_processed)
            required_access.append_range(getSQLSecurityAccess(create, getContext()));
    }
    else
    {
        if (create.isTemporary())
        {
            /// Currently default table engine for temporary tables is Memory. default_table_engine does not affect temporary tables.
            if (create.storage && create.storage->engine && create.storage->engine->name != "Memory")
                required_access.emplace_back(AccessType::CREATE_ARBITRARY_TEMPORARY_TABLE);
            else
                required_access.emplace_back(AccessType::CREATE_TEMPORARY_TABLE);
        }
        else
        {
            if (create.replace_table)
                required_access.emplace_back(AccessType::DROP_TABLE, create.getDatabase(), create.getTable());
            required_access.emplace_back(AccessType::CREATE_TABLE, create.getDatabase(), create.getTable());
        }
    }

    /// Replicated and ON CLUSTER replays run with full access, so the drop privilege for the replaced
    /// table's kind must be required here, on its real name, while the query still runs as the user.
    /// A view never replaces a table, so that query drops nothing and needs no drop privilege for it.
    if ((create.replace_table || create.create_or_replace || create.replace_view) && !create.isTemporary())
    {
        String database_name = getContext()->resolveDatabase(create.getDatabase());
        if (auto database = DatabaseCatalog::instance().tryGetDatabase(database_name))
            if (auto table = database->tryGetTable(create.getTable(), getContext());
                table && (!create.replace_view || canBeReplacedByView(*table)))
                required_access.emplace_back(getDropAccessType(*table), database_name, create.getTable());
    }

    if (create.targets)
    {
        for (const auto & target : create.targets->targets)
        {
            const auto & target_id = target.table_id;
            if (target_id)
            {
                /// A target can be written with a `UUID` clause, and a table with a UUID is looked up by the UUID alone.
                /// The UUID of a temporary table is not a secret (it is in the name of the table), and every privilege
                /// on the database of temporary tables is granted to everyone, so a temporary table of another session
                /// must not become a target: the view would read from it and write to it.
                DatabaseCatalog::assertNotTemporaryDatabase(target_id.database_name);
                required_access.emplace_back(AccessType::SELECT | AccessType::INSERT, target_id.database_name, target_id.table_name);
            }
        }
    }

    if (create.storage && create.storage->engine)
    {
        auto required_before = required_access;
        /// `CREATE DATABASE ... ON CLUSTER` checks `CLUSTER` before these.
        if (!create.cluster.empty() && !create.table)
            required_before.emplace_back(AccessType::CLUSTER);
        throwIfEngineIsUnknownAndNotGranted(
            create.storage->engine->name, /*is_database_engine=*/ !create.table, required_before, getContext());
        required_access.emplace_back(AccessType::TABLE_ENGINE, create.storage->engine->name);
    }

    /// Required here, not where the table is built: `ON CLUSTER` and `Replicated` databases build it with full access.
    if (create.as_table_function)
    {
        const auto mode = getTableLoadingStrictnessLevel(create);
        if (auto access = getRequiredAccessOfTableFunction(
                create.as_table_function->ptr(), getAttachContext(create, getContext()),
                isReplayedTableDefinition(mode, create, getContext()), mode))
            required_access.push_back(std::move(*access));
    }

    /// `ATTACH TABLE ... FROM '<path>'` reads a directory in `user_files` as the table data and then moves it to the
    /// data path of the new table. Reading it needs `READ` on the FILE source like the `file` function does, and
    /// taking it away from `user_files` needs `WRITE`, like renaming files after processing does. Without this,
    /// `CREATE TABLE` on a table of their own would let a user read or consume any data staged in `user_files`.
    if (create.has_attach_from_path)
        required_access.emplace_back(AccessType::READ | AccessType::WRITE, toStringSource(AccessTypeObjects::Source::FILE));

    /// Settings that send the table's data elsewhere, e.g. the move destination of a queue, need the grants of that place.
    required_access.append_range(StorageFactory::instance().getExportAccess(create));
    required_access.append_range(StorageFactory::instance().getCreateAccess(create));

    /// Required here, not where the collections are read: `ON CLUSTER`, `Replicated` databases and the loading of a dictionary
    /// read them with full access.
    /// A dictionary is loaded with the global context, so the grant on the collection of its source is required here. The
    /// rest of the definition is built with this context, which checks its collections.
    if (auto collection_name = getNamedCollectionOfDictionarySource(create); collection_name && !collection_name->empty())
        required_access.emplace_back(AccessType::NAMED_COLLECTION, *collection_name);
    /// So are the grants on the files that it reads and writes.
    required_access.append_range(getFileAccessOfDictionary(create));
    if (!create.cluster.empty() && DiskFromAST::usesCustomDisk(query_ptr, getContext()))
        required_access.emplace_back(AccessType::READ | AccessType::WRITE);

    return required_access;
}

void InterpreterCreateQuery::checkEngineSettingsAccess(const ASTCreateQuery & create) const
{
    /// Internal queries (initiated by the server itself) always have access to everything.
    if (internal)
        return;

    getContext()->checkAccess(StorageFactory::instance().getExportAccess(create));
    getContext()->checkAccess(StorageFactory::instance().getCreateAccess(create));
}

void InterpreterCreateQuery::checkDictionaryEngineAccess(ASTCreateQuery & create) const
{
    /// Internal queries (initiated by the server itself) always have access to everything. A replay of `ON CLUSTER` or of a
    /// `Replicated` database was checked before it was enqueued, while it still ran as the user, and runs without the user.
    if (internal || getContext()->isDDLOrOnClusterInternal())
        return;

    /// An unqualified dictionary name is resolved against the current database of the query that creates the storage
    /// and loads the dictionary, so check the dictionary that this query resolves to.
    const String & server_default_database = getContext()->getGlobalContext()->getCurrentDatabase();
    String execution_database;
    if (!create.cluster.empty())
    {
        /// A replay of `ON CLUSTER` runs in the default database of the server.
        execution_database = server_default_database;
    }
    else
    {
        String database_name = getContext()->resolveDatabase(create.getDatabase());
        auto database = DatabaseCatalog::instance().tryGetDatabase(database_name);
        /// A replay in a `Replicated` database runs in that database.
        execution_database = database && database->shouldReplicateQuery(getContext(), query_ptr) ? database_name : getContext()->getCurrentDatabase();
    }

    auto check = [&](ASTs & arguments, const String & current_database)
    {
        /// A wrong number of arguments is reported when the storage is created.
        if (arguments.size() != 1)
            return;

        /// Keep the name that is checked in the query, so that a replica executing it does not evaluate the argument
        /// to another dictionary.
        arguments[0] = evaluateConstantExpressionOrIdentifierAsLiteral(arguments[0], getContext());
        auto dictionary_name = checkAndGetLiteralArgument<String>(arguments[0], "dictionary_name");
        const auto & external_loader = getContext()->getExternalDictionariesLoader();
        StorageDictionary::checkDictionaryAccess(external_loader.resolveDictionary(dictionary_name, current_database, getContext()).id, getContext());
    };

    auto check_engine = [&](ASTStorage & storage)
    {
        if (storage.engine && storage.engine->name == "Dictionary" && storage.engine->arguments)
            check(storage.engine->arguments->children, execution_database);
    };

    if (create.storage)
        check_engine(*create.storage);
    if (create.targets)
    {
        for (ASTStorage * inner_engine : create.targets->getInnerEngines())
            check_engine(*inner_engine);
    }

    /// `CREATE TABLE ... AS dictionary(...)` creates the storage with the global context, see `doCreateTable`.
    if (create.as_table_function)
    {
        auto & function = create.as_table_function->as<ASTFunction &>();
        if (function.name == "dictionary" && function.arguments)
            check(function.arguments->children, server_default_database);
    }
}

void InterpreterCreateQuery::extendQueryLogElemImpl(QueryLogElement & elem, const ASTPtr &, ContextPtr) const
{
    if (!as_table_saved.empty())
    {
        String database = backQuoteIfNeed(as_database_saved.empty() ? getContext()->getCurrentDatabase() : as_database_saved);
        elem.query_databases.insert(database);
        elem.query_tables.insert(database + "." + backQuoteIfNeed(as_table_saved));
    }
}

void InterpreterCreateQuery::addColumnsDescriptionToCreateQueryIfNecessary(ASTCreateQuery & create, const StoragePtr & storage)
{
    if (create.is_dictionary
        || storage->getName() == "Alias"
        || (create.columns_list && create.columns_list->columns && !create.columns_list->columns->children.empty()))
        return;

    if (storage->isMergeTree() && storage->supportsReplication())
    {
        /// A replica took these columns from ZooKeeper, which compares them (codecs included) with the local ones on every load.
        auto metadata = storage->getInMemoryMetadataPtr(getContext(), false);
        if (!create.columns_list)
            create.set(create.columns_list, make_intrusive<ASTColumns>());
        create.columns_list->setOrReplace(create.columns_list->columns, formatColumns(metadata->columns));
        auto codec_declarations = formatCodecDeclarations(metadata->columns);
        if (!codec_declarations->children.empty())
            create.columns_list->setOrReplace(create.columns_list->codec_declarations, codec_declarations);
        return;
    }

    auto ast_storage = make_intrusive<ASTStorage>();
    unsigned max_parser_depth_v = static_cast<unsigned>(getContext()->getSettingsRef()[Setting::max_parser_depth]);
    unsigned max_parser_backtracks_v = static_cast<unsigned>(getContext()->getSettingsRef()[Setting::max_parser_backtracks]);
    auto query_from_storage = DB::getCreateQueryFromStorage(storage, ast_storage, false, max_parser_depth_v, max_parser_backtracks_v, true, getContext());
    auto & create_query_from_storage = query_from_storage->as<ASTCreateQuery &>();

    if (!create.columns_list)
    {
        ASTPtr columns_list = make_intrusive<ASTColumns>(*create_query_from_storage.columns_list);
        create.set(create.columns_list, columns_list);
    }
    else
    {
        ASTPtr columns = make_intrusive<ASTExpressionList>(*create_query_from_storage.columns_list->columns);
        create.columns_list->set(create.columns_list->columns, columns);
    }
}

AccessRightsElements InterpreterCreateQuery::getSQLSecurityAccess(const ASTCreateQuery & create, const ContextPtr & context_, bool created_without_user)
{
    AccessRightsElements required_access;

    /// The same defaults as `execute` and `processSQLSecurityOption` apply where the view is created.
    const auto * sql_security = create.sql_security ? &create.sql_security->as<const ASTSQLSecurity &>() : nullptr;
    if (!sql_security
        && (!create.supportSQLSecurity()
            || (!create.refresh_strategy && context_->getServerSettings()[ServerSetting::ignore_empty_sql_security_in_create_view_query])))
        return required_access;

    std::optional<SQLSecurityType> type = sql_security ? sql_security->type : std::nullopt;
    bool definer_is_current_user = sql_security && sql_security->is_definer_current_user;
    String definer = sql_security && sql_security->definer ? sql_security->definer->toString() : "";

    const auto & settings = context_->getSettingsRef();
    if (!type)
    {
        type = create.is_materialized_view ? settings[Setting::default_materialized_view_sql_security]
                                           : settings[Setting::default_normal_view_sql_security];
        if (*type == SQLSecurityType::DEFINER)
        {
            const String & default_definer = settings[Setting::default_view_definer];
            definer_is_current_user = default_definer == "CURRENT_USER";
            definer = definer_is_current_user ? "" : default_definer;
        }
    }

    /// Without a user, `processSQLSecurityOption` resolves `CURRENT_USER` to `NONE` for a materialized view.
    if (*type == SQLSecurityType::NONE || (created_without_user && definer_is_current_user && create.is_materialized_view))
        required_access.emplace_back(AccessType::ALLOW_SQL_SECURITY_NONE);
    if (!definer.empty() && !definer_is_current_user && definer != context_->getUserName())
        required_access.emplace_back(AccessType::SET_DEFINER, definer);
    return required_access;
}

void InterpreterCreateQuery::processSQLSecurityOption(ContextMutablePtr context_, ASTSQLSecurity & sql_security, bool is_materialized_view, LoadingStrictnessLevel mode)
{
    /// If no SQL security is specified, apply default from default_*_view_sql_security setting.
    if (!sql_security.type)
    {
        SQLSecurityType default_security = {};

        if (is_materialized_view)
            default_security = context_->getSettingsRef()[Setting::default_materialized_view_sql_security];
        else
            default_security = context_->getSettingsRef()[Setting::default_normal_view_sql_security];

        if (default_security == SQLSecurityType::DEFINER)
        {
            String default_definer = context_->getSettingsRef()[Setting::default_view_definer];
            if (default_definer == "CURRENT_USER")
                sql_security.is_definer_current_user = true;
            else
                sql_security.definer = make_intrusive<ASTUserNameWithHost>(default_definer);
        }

        sql_security.type = default_security;
    }

    /// Resolves `DEFINER = CURRENT_USER`. Can change the SQL security type if we try to resolve the user during the attachment.
    const auto current_user_name = context_->getUserName();
    if (sql_security.is_definer_current_user)
    {
        if (current_user_name.empty())
            /// This can happen only when attaching a view for the first time after migration and with `CURRENT_USER` default.
            if (is_materialized_view)
                sql_security.type = SQLSecurityType::NONE;
            else
                sql_security.type = SQLSecurityType::INVOKER;
        else if (sql_security.definer)
            sql_security.definer->replace(current_user_name);
        else
            sql_security.definer = make_intrusive<ASTUserNameWithHost>(current_user_name);
    }

    /// Checks the permissions for the specified definer user.
    if (sql_security.definer)
    {
        auto definer_name = sql_security.definer->toString();
        if (definer_name != current_user_name)
            context_->checkAccess(AccessType::SET_DEFINER, definer_name);

        /// Not on `RESTORE`: users are restored after the tables, so the definer may not exist yet.
        if (isFreshDefinition(mode) && mode != LoadingStrictnessLevel::RESTORE)
        {
            auto & access_control = context_->getAccessControl();
            const auto user = access_control.read<User>(definer_name);
            if (access_control.isEphemeral(access_control.getID<User>(definer_name)))
            {
                definer_name = user->getName() + ":definer";
                sql_security.definer = make_intrusive<ASTUserNameWithHost>(definer_name);
                auto new_user = typeid_cast<std::shared_ptr<User>>(user->clone());
                new_user->setName(definer_name);
                new_user->authentication_methods.clear();
                new_user->authentication_methods.emplace_back(AuthenticationType::NO_AUTHENTICATION);
                access_control.insertOrReplace(new_user);
            }
        }
    }

    if (sql_security.type == SQLSecurityType::NONE)
        context_->checkAccess(AccessType::ALLOW_SQL_SECURITY_NONE);
}

void InterpreterCreateQuery::convertMergeTreeTableIfPossible(ASTCreateQuery & create, DatabasePtr database, bool to_replicated)
{
    /// Check engine can be changed
    if (database->getEngineName() != "Atomic" && database->getEngineName() != "Ordinary")
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Table engine conversion to replicated is supported only for Atomic and Ordinary databases");

    if (!create.storage || !create.storage->engine || !create.storage->engine->name.contains("MergeTree"))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Table engine conversion is supported only for MergeTree family engines");

    String engine_name = create.storage->engine->name;
    if (engine_name.starts_with("Replicated"))
    {
        if (to_replicated)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Can not attach table as replicated, table is already replicated");
    }
    else if (!to_replicated)
       throw Exception(ErrorCodes::INCORRECT_QUERY, "Can not attach table as not replicated, table is already not replicated");

    /// A short `ATTACH` carries no engine of its own, so `getRequiredAccess` requires no `TABLE ENGINE` grant for it, and
    /// `getTablePropertiesAndNormalizeCreateQuery` checks the grant for the converted engine only after the side effects
    /// below, which cannot be rolled back. So the converted engine is checked here, before them, as a `CREATE` with that
    /// engine would be checked. A converted engine that is not registered is refused first: a grant such as
    /// `TABLE ENGINE ON *` would cover it, and the rewritten definition could not be attached.
    const String converted_engine_name = DatabaseOrdinary::getConvertedMergeTreeEngineName(engine_name, to_replicated);
    if (!StorageFactory::instance().getAllStorages().contains(converted_engine_name))
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Table engine conversion is not supported for {}: there is no table engine {}", engine_name, converted_engine_name);
    getContext()->checkAccess(AccessType::TABLE_ENGINE, converted_engine_name);

    /// `table_readonly` is not supported for `ReplicatedMergeTree` and the conversion keeps the
    /// settings of the table it converts, so it would produce a table in that unsupported state.
    /// The startup `convert_to_replicated` flag only logs and leaves such a table alone, because
    /// throwing there would take the whole database load down; here the conversion is a query of
    /// its own, so it is refused outright, before any of the side effects below.
    if (to_replicated && DatabaseOrdinary::isTableReadonlyAsReplicated(create, getContext()))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot attach table {} as replicated: it would have `table_readonly = 1` (from its definition or the server's "
            "`merge_tree` / `replicated_merge_tree` defaults), which is not supported for "
            "ReplicatedMergeTree. Turn it off with `ALTER TABLE ... MODIFY SETTING table_readonly = 0` first.",
            backQuoteIfNeed(create.getTable()));

    /// The same for `leader_election`: `StorageReplicatedMergeTree` refuses to attach with it, so
    /// converting would leave a persisted definition that cannot be attached any more. A table whose
    /// own effective value enables it is refused as well, see `DatabaseOrdinary::hasLeaderElectionAsNotReplicated`.
    if (to_replicated
        && (DatabaseOrdinary::hasLeaderElectionAsReplicated(create, getContext())
            || DatabaseOrdinary::hasLeaderElectionAsNotReplicated(create, getContext())))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot attach table {} as replicated: it has or would have `leader_election = 1` (from its definition or the "
            "server's `merge_tree` / `replicated_merge_tree` defaults), which is not supported for ReplicatedMergeTree.",
            backQuoteIfNeed(create.getTable()));

    /// The other direction: the converted table would take `leader_election` from the server's `merge_tree`
    /// defaults, which a table is not allowed to do (see `MergeTreeSettingsImpl::loadFromQuery`), so the
    /// rewritten definition could not be attached.
    if (!to_replicated && DatabaseOrdinary::hasLeaderElectionAsNotReplicated(create, getContext()))
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "Cannot attach table {} as not replicated: it would have `leader_election = 1` from the server's `merge_tree` "
            "defaults, which a table has to state in its own definition.",
            backQuoteIfNeed(create.getTable()));

    const bool ordinary_database = database->getEngineName() == "Ordinary";
    const bool temporary_uuid = to_replicated && ordinary_database;
    if (temporary_uuid)
    {
        create.uuid = UUIDHelpers::generateV4();
        create.has_uuid = true;
    }
    /// Must precede every side effect below: neither the transaction metadata removal nor the
    /// metadata rewrite can be rolled back. The other direction takes no Keeper path at all.
    std::optional<TableZnodeInfo> znode_info;
    if (to_replicated)
    {
        znode_info = DatabaseOrdinary::checkReplicaPathIsSafe(create, getContext(), /*stores_path_literally=*/ordinary_database);
        if (getContext()->hasZooKeeper() || getContext()->hasAuxiliaryZooKeeper(znode_info->zookeeper_name))
            StorageReplicatedMergeTree::throwIfReplicaIsActive(
                getContext()->getDefaultOrAuxiliaryZooKeeper(znode_info->zookeeper_name),
                znode_info->path + "/replicas/" + znode_info->replica_name);
    }

    /// Ensure the old detached table instance is destroyed before we remove
    /// transaction metadata files. Otherwise the old table's parts still hold
    /// in-memory version metadata referencing those files, and the debug
    /// assertion in removeIfNeeded() → assertHasValidVersionMetadata() will
    /// fail when the old storage is destroyed later. An `Ordinary` table may carry
    /// such files too, after `RENAME TABLE` from an `Atomic` database; it has no UUID,
    /// so its guard is keyed by table name.
    const bool wait_for_detached = getContext()->getSettingsRef()[Setting::database_atomic_wait_for_drop_and_detach_synchronously];
    QueryStatusPtr query_status = getContext()->getProcessListElementSafe();
    auto throw_if_cancelled = [&]()
    {
        if (query_status)
            query_status->throwIfKilled();
    };
    if (ordinary_database)
    {
        auto & ordinary = typeid_cast<DatabaseOrdinary &>(*database);
        if (wait_for_detached)
            ordinary.waitDetachedTableByNameNotInUse(create.getTable(), throw_if_cancelled);
        else
            ordinary.checkDetachedTableByNameNotInUse(create.getTable());
    }
    else if (wait_for_detached)
        database->waitDetachedTableNotInUse(create.uuid, throw_if_cancelled);
    else
        database->checkDetachedTableNotInUse(create.uuid);

    /// When converting to replicated, remove all transaction metadata files
    if (to_replicated && !engine_name.starts_with("Replicated"))
    {
        String table_data_path = database->getTableDataPath(create);
        clearTransactionMetadata(table_data_path, getContext());
    }

    /// Set new engine
    DatabaseOrdinary::setMergeTreeEngine(create, getContext(), to_replicated, temporary_uuid ? &*znode_info : nullptr);
    chassert(create.storage->engine->name == converted_engine_name);
    if (temporary_uuid)
    {
        create.uuid = UUIDHelpers::Nil;
        create.has_uuid = false;
    }
    /// Save new metadata
    auto db_disk = database->getDisk();
    String table_metadata_path = database->getObjectMetadataPath(create.getTable());
    String table_metadata_tmp_path = table_metadata_path + ".tmp";
    String statement = DB::getObjectDefinitionFromCreateQuery(create.clone());
    writeMetadataFile(
        db_disk,
        /*file_path=*/table_metadata_tmp_path,
        /*content=*/statement,
        /*fsync_metadata=*/getContext()->getSettingsRef()[Setting::fsync_metadata]);
    db_disk->replaceFile(table_metadata_tmp_path, table_metadata_path);
}

void InterpreterCreateQuery::clearTransactionMetadata(const String & table_data_path, ContextPtr local_context)
{
    LOG_INFO(getLogger("InterpreterCreateQuery"), "Clearing transaction metadata for table, relative path: {} when ATTACH AS REPLICATED.", table_data_path);

    /// Use disk API to remove transaction metadata files from all disks
    auto disks = local_context->getDisksMap();
    size_t total_removed = 0;

    for (const auto & [disk_name, disk] : disks)
    {
        try
        {
            /// Skip if the table data path doesn't exist on this disk
            if (!disk->existsDirectory(table_data_path))
                continue;

            /// Iterate through all parts in the table data directory
            for (auto it = disk->iterateDirectory(table_data_path); it->isValid(); it->next())
            {
                String part_name = it->name();
                String part_path = pathToGenericString(fs::path(table_data_path) / part_name);

                /// Check if it's a directory (part directory)
                if (!disk->existsDirectory(part_path))
                    continue;

                /// Remove the committed metadata file (`txn_version.txt`) and any leftover
                /// temporary file (`txn_version.txt.tmp`). A `.tmp` file can legitimately linger
                /// on a part (for example, hardlinked onto a mutated part from its source during
                /// a merge/mutation race on object storage). If it is left behind here, the part
                /// is later misread as a rolled-back transaction (see
                /// `VersionMetadataOnDisk::loadMetadata`) and wrongly discarded as `Outdated`,
                /// which resurrects pre-mutation data after `ATTACH AS REPLICATED`.
                /// Remove the temporary file first so the cleanup is fail-closed: if removing the
                /// main file then throws, the part is left with a valid `txn_version.txt` (still a
                /// committed part) rather than the dangerous tmp-only state described above.
                for (const auto * file_name : {VersionMetadata::TMP_TXN_VERSION_METADATA_FILE_NAME,
                                               VersionMetadata::TXN_VERSION_METADATA_FILE_NAME})
                {
                    String txn_file = pathToGenericString(fs::path(part_path) / file_name);
                    if (disk->existsFile(txn_file))
                    {
                        disk->removeFile(txn_file);
                        total_removed++;
                    }
                }
            }
        }
        catch (...)
        {
            throw Exception(ErrorCodes::CANNOT_RESTORE_TABLE,
                           "Cannot ATTACH AS REPLICATED: failed to clear transaction metadata on disk {}, due to {}",
                           disk_name, getCurrentExceptionMessage(false));
        }
    }

    LOG_INFO(getLogger("InterpreterCreateQuery"), "Removed {} transaction metadata files for table, relative path: {}.", total_removed, table_data_path);
}

void registerInterpreterCreateQuery(InterpreterFactory & factory);
void registerInterpreterCreateQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterCreateQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterCreateQuery", create_fn);
}

}
