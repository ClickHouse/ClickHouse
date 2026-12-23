#include <memory>

#include <filesystem>

#include <Access/AccessControl.h>
#include <Access/ContextAccess.h>
#include <Access/EnabledRowPolicies.h>
#include <Access/User.h>

#include <Core/Settings.h>
#include <Interpreters/InterpreterAlterQuery.h>
#include <Parsers/ASTPartition.h>
#include <Parsers/ASTSetQuery.h>
#include <Common/Exception.h>
#include <Common/Macros.h>
#include <Common/PoolId.h>
#include <Common/SipHash.h>
#include <Common/StringUtils.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/atomicRename.h>
#include <Common/escapeForFileName.h>
#include <Common/filesystemHelpers.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <Common/typeid_cast.h>
#include <Common/thread_local_rng.h>

#include <Core/Defines.h>
#include <Core/SettingsEnums.h>
#include <Core/ServerSettings.h>

#include <IO/WriteBufferFromFile.h>
#include <IO/WriteHelpers.h>

#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunctionWithKeyValueArguments.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTIndexDeclaration.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>

#include <Storages/IndicesDescription.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageDictionary.h>
#include <Storages/StorageFactory.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/WindowView/StorageWindowView.h>

#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExternalDictionariesLoader.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/executeQuery.h>
#include <Interpreters/formatWithPossiblyHidingSecrets.h>
#include <Interpreters/DDLTask.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/InterpreterSelectWithUnionQuery.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/InterpreterRenameQuery.h>
#include <Interpreters/AddDefaultDatabaseVisitor.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Interpreters/TemporaryReplaceTableName.h>

#include <Access/Common/AccessRightsElement.h>

#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/dataTypeToAST.h>
#include <DataTypes/NestedUtils.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/hasNullable.h>

#include <Databases/DatabaseFactory.h>
#include <Databases/DatabaseReplicatedSettings.h>
#include <Databases/DatabaseReplicated.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/DatabaseOrdinary.h>
#include <Databases/TablesLoader.h>
#include <Databases/DDLDependencyVisitor.h>
#include <Databases/NormalizeAndEvaluateConstantsVisitor.h>

#include <Dictionaries/getDictionaryConfigurationFromAST.h>

#include <Compression/CompressionFactory.h>

#include <Interpreters/InterpreterDropQuery.h>
#include <Interpreters/QueryLog.h>
#include <Interpreters/addTypeConversionToAST.h>
#include <Interpreters/FunctionNameNormalizer.h>
#include <Interpreters/ApplyWithSubqueryVisitor.h>

#include <TableFunctions/TableFunctionFactory.h>

#include <Functions/UserDefined/UserDefinedSQLFunctionFactory.h>
#include <Functions/UserDefined/UserDefinedSQLFunctionVisitor.h>
#include <Interpreters/ReplaceQueryParameterVisitor.h>
#include <Parsers/QueryParameterVisitor.h>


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
    extern const SettingsBool allow_experimental_analyzer;
    extern const SettingsBool allow_experimental_codecs;
    extern const SettingsBool allow_experimental_database_materialized_postgresql;
    extern const SettingsBool enable_full_text_index;
    extern const SettingsBool allow_statistics;
    extern const SettingsBool allow_materialized_view_with_bad_select;
    extern const SettingsBool allow_suspicious_codecs;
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
    extern const SettingsSQLSecurityType default_normal_view_sql_security;
    extern const SettingsDefaultTableEngine default_table_engine;
    extern const SettingsDefaultTableEngine default_temporary_table_engine;
    extern const SettingsString default_view_definer;
    extern const SettingsUInt64 distributed_ddl_entry_format_version;
    extern const SettingsBool flatten_nested;
    extern const SettingsBool fsync_metadata;
    extern const SettingsBool insert_allow_materialized_columns;
    extern const SettingsSeconds lock_acquire_timeout;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsBool restore_replace_external_engines_to_null;
    extern const SettingsBool restore_replace_external_table_functions_to_null;
    extern const SettingsBool restore_replace_external_dictionary_source_to_null;
}

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool enable_block_number_column;
    extern const MergeTreeSettingsBool enable_block_offset_column;
}

namespace ServerSetting
{
    extern const ServerSettingsBool distributed_ddl_use_initial_user_and_roles;
    extern const ServerSettingsBool ignore_empty_sql_security_in_create_view_query;
    extern const ServerSettingsUInt64 max_database_num_to_throw;
    extern const ServerSettingsUInt64 max_dictionary_num_to_throw;
    extern const ServerSettingsUInt64 max_table_num_to_throw;
    extern const ServerSettingsUInt64 max_replicated_table_num_to_throw;
    extern const ServerSettingsUInt64 max_view_num_to_throw;
}

namespace DatabaseReplicatedSetting
{
    extern const DatabaseReplicatedSettingsString collection_name;
}

namespace ErrorCodes
{
    extern const int TABLE_ALREADY_EXISTS;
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
}

namespace fs = std::filesystem;

namespace
{

/// Returns the named collections that the query gives to a `Replicated` database (`SETTINGS collection_name = '...'`).
/// The setting can be written more than once, in which case the last value is used, so every value is returned.
/// The collection of the server configuration is the choice of the administrator, so it is not returned.
Strings getNamedCollectionsOfReplicatedDatabase(const ASTCreateQuery & create, const ContextPtr & context)
{
    Strings collection_names;
    if (!create.storage || !create.storage->engine || create.storage->engine->name != "Replicated" || !create.storage->settings)
        return collection_names;

    for (const auto & change : create.storage->settings->changes)
    {
        /// A value of another type is refused by the setting.
        if (change.name != "collection_name" || change.value.getType() != Field::Types::String)
            continue;

        const auto & collection_name = change.value.safeGet<String>();
        if (!collection_name.empty()
            && collection_name != context->getDatabaseReplicatedSettings()[DatabaseReplicatedSetting::collection_name].value)
            collection_names.push_back(collection_name);
    }
    return collection_names;
}

/// Returns the named collection that the source of a dictionary refers to with the key `name`, if any.
/// The constant expressions of the source must be already evaluated.
std::optional<String> getNamedCollectionOfDictionarySource(const ASTCreateQuery & create)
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

        /// The source reads the name from the dictionary configuration, which expands `${...}` with other values of the
        /// definition (`${dictionary.comment}`), so the authorized name would not be the one used.
        if (name.contains("${"))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The name of a named collection in a dictionary source cannot contain `${{`: {}", name);
        return name;
    }
    return {};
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

    auto db_num_limit = getContext()->getGlobalContext()->getServerSettings()[ServerSetting::max_database_num_to_throw].value;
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
            if (db_count > 0 && DatabaseCatalog::instance().isDatabaseExist(std::string(system_database)))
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
    default_db_disk->createDirectories(DatabaseCatalog::getMetadataDirPath());
    auto metadata_file_path = DatabaseCatalog::getMetadataFilePath(database_name);
    auto metadata_tmp_file_path = DatabaseCatalog::getMetadataTmpFilePath(database_name);

    fs::path metadata_path;
    if (!create.storage && create.attach)
    {
        if (!default_db_disk->existsFile(metadata_file_path))
            throw Exception(ErrorCodes::UNKNOWN_DATABASE_ENGINE, "Database engine must be specified for ATTACH DATABASE query");
        /// Short syntax: try read database definition from file
        auto ast = DatabaseOnDisk::parseQueryFromMetadata(nullptr, getContext(), default_db_disk, metadata_file_path);
        create = ast->as<ASTCreateQuery &>();
        if (create.table || !create.storage)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Metadata file {} contains incorrect CREATE DATABASE query", metadata_file_path.string());
        create.attach = true;
        create.attach_short_syntax = true;
        create.setDatabase(database_name);
    }
    else if (!create.storage || !create.storage->engine)
    {
        /// For new-style databases engine is explicitly specified in .sql
        /// When attaching old-style database during server startup, we must always use Ordinary engine
        if (create.attach)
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

        if (!create.attach && default_db_disk->existsDirectory(metadata_path) && !default_db_disk->isDirectoryEmpty(metadata_path))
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

    if (create.storage->engine->name == "MaterializedPostgreSQL"
        && !getContext()->getSettingsRef()[Setting::allow_experimental_database_materialized_postgresql] && !internal && !create.attach)
    {
        throw Exception(ErrorCodes::UNKNOWN_DATABASE_ENGINE,
                        "MaterializedPostgreSQL is an experimental database engine. "
                        "Enable allow_experimental_database_materialized_postgresql to use it");
    }

    bool need_write_metadata = !create.attach || !default_db_disk->existsFile(metadata_file_path);
    bool need_lock_uuid = internal || need_write_metadata;
    auto mode = getLoadingStrictnessLevel(create.attach, force_attach, has_force_restore_data_flag, /*secondary*/ false);

    /// Lock uuid, so we will known it's already in use.
    /// We do it when attaching databases on server startup (internal) and on CREATE query (!create.attach);
    TemporaryLockForUUIDDirectory uuid_lock;
    if (need_lock_uuid)
        uuid_lock = TemporaryLockForUUIDDirectory{create.uuid};
    else if (create.uuid != UUIDHelpers::Nil && !DatabaseCatalog::instance().hasUUIDMapping(create.uuid))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot find UUID mapping for {}, it's a bug", create.uuid);

    DatabasePtr database = DatabaseFactory::instance().get(
        create, metadata_path / "", getContext(), mode, is_metadata_replay);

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
        default_db_disk->removeFileIfExists(metadata_tmp_file_path);

        /// Exclusive flag guarantees, that database is not created right now in another thread.
        writeMetadataFile(
            default_db_disk,
            /*file_path=*/metadata_tmp_file_path,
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
            default_db_disk->moveFile(metadata_tmp_file_path, metadata_file_path);
            renamed = true;
        }

        if (!load_database_without_tables)
        {
            /// We use global context here, because storages lifetime is bigger than query context lifetime
            TablesLoader loader{getContext()->getGlobalContext(), {{database_name, database}}, mode};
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
            assert(default_db_disk->existsFile(metadata_file_path));
            default_db_disk->removeFileIfExists(metadata_file_path);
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
    const ASTColumnDeclaration & col_decl, const LoadingStrictnessLevel mode, const bool make_columns_nullable)
{
    auto col_type = col_decl.getType();
    if (!col_type)
    {
        /// we're creating dummy DataTypeUInt8 in order to prevent the NullPointerException in ExpressionActions
        return std::make_shared<DataTypeUInt8>();
    }

    DataTypePtr column_type = DataTypeFactory::instance().get(col_type);

    if (LoadingStrictnessLevel::ATTACH <= mode)
        setVersionToAggregateFunctions(column_type, true);

    if (col_decl.null_modifier)
    {
        if (column_type->isNullable())
            throw Exception(ErrorCodes::ILLEGAL_SYNTAX_FOR_DATA_TYPE, "Can't use [NOT] NULL modifier with Nullable type");
        if (*col_decl.null_modifier)
            column_type = makeNullable(column_type);
    }
    else if (make_columns_nullable)
    {
        column_type = makeNullable(column_type);
    }
    else if (auto default_expr = col_decl.getDefaultExpression();
        !hasNullable(column_type) && col_decl.default_specifier == ColumnDefaultSpecifier::Default && default_expr
        && default_expr->as<ASTLiteral>() && default_expr->as<ASTLiteral>()->value.isNull())
    {
        if (column_type->lowCardinality())
        {
            const auto * low_cardinality_type = typeid_cast<const DataTypeLowCardinality *>(column_type.get());
            assert(low_cardinality_type);
            column_type = std::make_shared<DataTypeLowCardinality>(makeNullable(low_cardinality_type->getDictionaryType()));
        }
        else
            column_type = makeNullable(column_type);
    }
    return column_type;
}

ColumnsDescription InterpreterCreateQuery::getColumnsDescription(
    const ASTExpressionList & columns_ast, ContextPtr context_, LoadingStrictnessLevel mode, bool is_restore_from_backup)
{
    /// First, deduce implicit types.

    /** all default_expressions as a single expression list,
     *  mixed with conversion-columns for each explicitly specified type */

    DefaultExpressionsInfo default_expr_info{make_intrusive<ASTExpressionList>()};
    NamesAndTypesList column_names_and_types;
    bool make_columns_nullable = mode <= LoadingStrictnessLevel::SECONDARY_CREATE && !is_restore_from_backup
        && context_->getSettingsRef()[Setting::data_type_default_nullable];

    for (const auto & ast : columns_ast.children)
    {
        const auto & col_decl = ast->as<ASTColumnDeclaration &>();

        if (col_decl.getCollation() && !context_->getSettingsRef()[Setting::compatibility_ignore_collation_in_create_table])
        {
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED, "Cannot support collation, please set compatibility_ignore_collation_in_create_table=true");
        }


        column_names_and_types.emplace_back(col_decl.name, getColumnType(col_decl, mode, make_columns_nullable));

        /// add column to postprocessing if there is a default_expression specified
        getDefaultExpressionInfoInto(col_decl, column_names_and_types.back().type, default_expr_info);
    }

    Block defaults_sample_block;
    /// Set missing types and wrap default_expression's in a conversion-function if necessary.
    /// We try to avoid that validation while restoring from a backup because it might be slow or troublesome
    /// (for example, a default expression can contain dictGet() and that dictionary can access remote servers or
    /// require different users to authenticate).
    if (!default_expr_info.expr_list->children.empty()
        && (default_expr_info.has_columns_with_default_without_type || (mode <= LoadingStrictnessLevel::CREATE)))
    {
        defaults_sample_block = validateColumnsDefaultsAndGetSampleBlock(default_expr_info.expr_list, column_names_and_types, context_);
    }

    bool skip_checks = LoadingStrictnessLevel::SECONDARY_CREATE <= mode;
    bool sanity_check_compression_codecs = !skip_checks && !context_->getSettingsRef()[Setting::allow_suspicious_codecs];
    bool allow_experimental_codecs = skip_checks || context_->getSettingsRef()[Setting::allow_experimental_codecs];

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
                if ((col_decl.null_modifier && *col_decl.null_modifier) || make_columns_nullable)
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
            column.codec = CompressionCodecFactory::instance().validateCodecAndGetPreprocessedAST(
                codec, column.type, sanity_check_compression_codecs, allow_experimental_codecs);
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

    if (mode <= LoadingStrictnessLevel::SECONDARY_CREATE && !is_restore_from_backup && context_->getSettingsRef()[Setting::flatten_nested])
        res.flattenNested();

    if (res.getAllPhysical().empty())
        throw Exception(ErrorCodes::EMPTY_LIST_OF_COLUMNS_PASSED, "Cannot CREATE table without physical columns");

    if (mode <= LoadingStrictnessLevel::CREATE && !is_restore_from_backup && res.getInsertable().empty())
        throw Exception(ErrorCodes::EMPTY_LIST_OF_COLUMNS_PASSED, "Cannot CREATE table without insertable columns");

    return res;
}


ConstraintsDescription InterpreterCreateQuery::getConstraintsDescription(
    const ASTExpressionList * constraints, const ColumnsDescription & columns, ContextPtr local_context)
{
    ASTs constraints_data;
    const auto column_names_and_types = columns.getAllPhysical();
    if (constraints)
        for (const auto & constraint : constraints->children)
        {
            auto clone = constraint->clone();
            TreeRewriter(local_context).analyze(clone, column_names_and_types);
            constraints_data.push_back(constraint->clone());
        }
    return ConstraintsDescription{constraints_data};
}

namespace
{

/// A table function that cannot be persisted because of whose access rights it would be executed with (see
/// `ITableFunction::dependsOnCurrentUserGrants`) cannot be persisted at any nesting depth: the outermost one is refused
/// through `canBeUsedToCreateTable`, but the same function nested in an argument of another table function, e.g.
/// `remote(..., viewExplain(...))`, would be persisted along with it. The same carrier exists in a table engine definition:
/// the `Remote` and `RemoteSecure` engines store a table function target, so the veto is applied to the engine arguments
/// as well.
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
    const auto txn = context->getZooKeeperMetadataTransaction();
    const bool is_secondary_replay = txn && !txn->isInitialQuery();
    if (context->isDDLOrOnClusterInternal() || is_secondary_replay || context->isRecoveryFromStoredMetadata() || is_restore_from_backup)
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

namespace
{

void checkAccessToCopyMaskedDefinition(
    const ContextPtr & context, const String & database, const String & table, const IAST & definition)
{
    if (!definition.hasSecretParts())
        return;

    const bool require_grant = context->getAccessControl().doesInheritTableSecretsRequireGrant();
    if (require_grant && canDisplaySecrets(context))
        return;

    const auto required_access = require_grant ? AccessType::INHERIT_TABLE_SECRETS : AccessType::SELECT;
    context->checkAccess(required_access, database, table);

    auto storage = resolveStorageProxyLoading(DatabaseCatalog::instance().getTable({database, table}, context));
    auto check_policy = [&](const StorageID & id)
    {
        auto filter = context->getRowPolicyFilter(id.getDatabaseName(), id.getTableName(), RowPolicyFilterType::SELECT_FILTER);
        if (filter && !filter->isAlwaysTrue())
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "Cannot copy the credentials in the definition of {}.{} because a row policy applies to it. "
                "The new table would read the rows that the policy hides",
                backQuoteIfNeed(database), backQuoteIfNeed(table));
    };

    if (!require_grant)
        check_policy(StorageID{database, table});

    if (const auto * alias = storage->as<StorageAlias>())
    {
        auto target = alias->getTargetTable();
        const auto target_id = target->getStorageID();
        if (!context->getAccess()->isGranted(required_access, target_id.getDatabaseName(), target_id.getTableName()))
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "Not enough privileges to copy credentials exposed by {}: it requires the grant {} on its target",
                StorageID{database, table}.getNameForLogs(), toString(required_access));
        if (!require_grant)
            check_policy(target_id);
        storage = resolveStorageProxyLoading(target);
    }

    if (!require_grant)
    {
        check_policy(storage->getStorageID());
        if (const auto * time_series = storage->as<StorageTimeSeries>())
            for (auto kind : {ViewTarget::Data, ViewTarget::Tags, ViewTarget::Metrics})
                check_policy(time_series->getTargetTableId(kind));
    }
}

}

InterpreterCreateQuery::TableProperties InterpreterCreateQuery::getTablePropertiesAndNormalizeCreateQuery(
    ASTCreateQuery & create, LoadingStrictnessLevel mode)
{
    /// Set the table engine if it was not specified explicitly.
    setEngine(create);

    /// We have to check access rights again (in case engine was changed).
    if (create.storage && create.storage->engine)
        getContext()->checkAccess(AccessType::TABLE_ENGINE, create.storage->engine->name);

    /// If this is a TimeSeries table then we need to normalize list of columns (add missing columns and reorder), and also set inner table engines.
    if (create.is_time_series_table && (mode < LoadingStrictnessLevel::ATTACH))
        StorageTimeSeries::normalizeTableDefinition(create, getContext());

    TableProperties properties;
    TableLockHolder as_storage_lock;

    if (create.columns_list)
    {
        if (create.as_table_function && (create.columns_list->indices || create.columns_list->constraints))
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Indexes and constraints are not supported for table functions");

        /// Dictionaries have dictionary_attributes_list instead of columns_list
        assert(!create.is_dictionary);

        if (create.columns_list->columns)
        {
            properties.columns = getColumnsDescription(*create.columns_list->columns, getContext(), mode, is_restore_from_backup);
        }

        if (create.columns_list->indices)
        {
            for (const auto & index : create.columns_list->indices->children)
            {
                constexpr bool is_implicitly_created = false;
                constexpr bool escape_index_filenames = true; /// We don't care about this value because it won't be used
                IndexDescription index_desc = IndexDescription::getIndexFromAST(
                    index->clone(), properties.columns, is_implicitly_created, escape_index_filenames, getContext());
                if (properties.indices.has(index_desc.name))
                    throw Exception(ErrorCodes::ILLEGAL_INDEX, "Duplicated index name {} is not allowed. Please use a different index name", backQuoteIfNeed(index_desc.name));

                const auto & settings = getContext()->getSettingsRef();
                if (index_desc.type == TEXT_INDEX_NAME && !settings[Setting::enable_full_text_index])
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The text index feature is disabled. Enable the setting 'enable_full_text_index' to use it");

                properties.indices.push_back(index_desc);
            }
        }

        if (create.columns_list->projections)
            for (const auto & projection_ast : create.columns_list->projections->children)
            {
                auto projection = ProjectionDescription::getProjectionFromAST(projection_ast, properties.columns, getContext());
                properties.projections.add(std::move(projection));
            }

        properties.constraints = getConstraintsDescription(create.columns_list->constraints, properties.columns, getContext());
    }
    else if (!create.as_table.empty())
    {
        String as_database_name = getContext()->resolveDatabase(create.as_database);
        getContext()->checkAccess(AccessType::SHOW_COLUMNS, as_database_name, create.as_table);
        /// A lazily loaded source reports only its columns, so the indices, projections, constraints
        /// and comment copied below would silently come out empty.
        StoragePtr as_storage = resolveStorageProxyLoading(
            DatabaseCatalog::instance().getTable({as_database_name, create.as_table}, getContext()));

        if (const auto * alias = as_storage->as<StorageAlias>())
            alias->getTargetTable(StorageAlias::TargetAccess{getContext(), AccessType::SHOW_COLUMNS});

        /// as_storage->getColumns() and setEngine(...) must be called under structure lock of other_table for CREATE ... AS other_table.
        as_storage_lock = as_storage->lockForShare(getContext()->getCurrentQueryId(), getContext()->getSettingsRef()[Setting::lock_acquire_timeout]);
        auto as_storage_metadata = as_storage->getInMemoryMetadataPtr();
        properties.columns = as_storage_metadata->getColumns();

        auto check_copied = [&](const IAST & definition)
        {
            checkAccessToCopyMaskedDefinition(getContext(), as_database_name, create.as_table, definition);
        };

        if (!create.comment && !as_storage_metadata->comment.empty())
            create.set(create.comment, make_intrusive<ASTLiteral>(as_storage_metadata->comment));

        /// Secondary indices and projections make sense only for MergeTree family of storage engines.
        /// We should not copy them for other storages.
        if (create.storage && endsWith(create.storage->engine->name, "MergeTree"))
        {
            /// Copy secondary indexes but only the ones which were not implicitly created. These will be re-generated later again and need
            /// not be copied.
            const auto & indices = as_storage_metadata->getSecondaryIndices();
            for (const auto & index : indices)
                if (!index.isImplicitlyCreated())
                    properties.indices.push_back(index);

            /// Copy projections.
            properties.projections = as_storage_metadata->getProjections().clone();

            /// CREATE TABLE AS should copy PRIMARY KEY, ORDER BY, and similar clauses.
            /// Note: only supports the source table engine is using the new syntax.
            if (const auto * merge_tree_data = castStorage<MergeTreeData>(as_storage, DeferredTable::Load).get())
            {
                if (merge_tree_data->format_version >= MERGE_TREE_DATA_MIN_FORMAT_VERSION_WITH_CUSTOM_PARTITIONING)
                {
                    if (!create.storage->primary_key && as_storage_metadata->isPrimaryKeyDefined() && as_storage_metadata->hasPrimaryKey())
                    {
                        check_copied(*as_storage_metadata->getPrimaryKeyAST());
                        create.storage->set(create.storage->primary_key, as_storage_metadata->getPrimaryKeyAST()->clone());
                    }

                    if (!create.storage->partition_by && as_storage_metadata->isPartitionKeyDefined() && as_storage_metadata->hasPartitionKey())
                    {
                        check_copied(*as_storage_metadata->getPartitionKeyAST());
                        create.storage->set(create.storage->partition_by, as_storage_metadata->getPartitionKeyAST()->clone());
                    }

                    if (!create.storage->order_by && as_storage_metadata->isSortingKeyDefined() && as_storage_metadata->hasSortingKey())
                    {
                        check_copied(*as_storage_metadata->getSortingKeyAST());
                        create.storage->set(create.storage->order_by, as_storage_metadata->getSortingKeyAST()->clone());
                    }

                    if (!create.storage->sample_by && as_storage_metadata->isSamplingKeyDefined() && as_storage_metadata->hasSamplingKey())
                    {
                        check_copied(*as_storage_metadata->getSamplingKeyAST());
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

        properties.constraints = as_storage_metadata->getConstraints();

        for (const auto & copied :
             {formatColumns(properties.columns), formatIndices(properties.indices),
              formatProjections(properties.projections), formatConstraints(properties.constraints)})
            check_copied(*copied);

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

            const auto & selects = select_with_union_query->list_of_selects->children;

            for (const auto & select : selects)
            {
                const auto * select_query = select->as<ASTSelectQuery>();

                if (!select_query)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Expected ASTSelectQuery inside ASTSelectWithUnionQuery");

                auto select_expression_list = select_query->select();

                if (!select_expression_list)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "No select expressions in SELECT query");

                auto & select_expressions = select_expression_list->children;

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
        }

        /// For refreshable materialized views, use the MV's database as context for the view's SELECT analysis.
        /// This ensures unqualified table/view references resolve in the MV's database, not the session's database.
        ContextPtr select_context = getContext();
        bool is_refreshable_mv = create.is_materialized_view && create.refresh_strategy;
        if (is_refreshable_mv)
        {
            auto mv_context = Context::createCopy(getContext());
            mv_context->setCurrentDatabase(create.getDatabase());
            select_context = mv_context;
        }

        SharedHeader as_select_sample;

        if (getContext()->getSettingsRef()[Setting::allow_experimental_analyzer])
        {
            as_select_sample = InterpreterSelectQueryAnalyzer::getSampleBlock(create.select->clone(),
                select_context,
                SelectQueryOptions{}.analyze().checkSubqueryTableAccess());
        }
        else
        {
            /// For refreshable materialized views, allow parameterized views in the query.
            /// This prevents the old analyzer from trying to execute table functions during analysis.
            as_select_sample = InterpreterSelectWithUnionQuery::getSampleBlock(create.select->clone(),
                select_context,
                false /* is_subquery */,
                is_refreshable_mv /* is_create_parameterized_view */);
        }

        properties.columns = ColumnsDescription(as_select_sample->getNamesAndTypesList());
        properties.columns_inferred_from_select_query = true;
    }
    else if (create.as_table_function)
    {
        /// Table function without columns list.
        auto table_function_ast = create.as_table_function->ptr();
        auto table_function = TableFunctionFactory::instance().get(table_function_ast, getContext());
        properties.columns = table_function->getActualTableStructureWithAccess(getContext(), /*is_insert_query*/ true);
    }
    else if (create.is_dictionary)
    {
        if (!create.dictionary || !create.dictionary->source)
            return {};

        /// Evaluate expressions (like currentDatabase() or tcpPort()) in dictionary source definition.
        NormalizeAndEvaluateConstantsVisitor::Data visitor_data{getContext()};
        NormalizeAndEvaluateConstantsVisitor visitor(visitor_data);
        visitor.visit(create.dictionary->source->ptr());

        return {};
    }
    else if (!create.storage || !create.storage->engine)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected application state. CREATE query is missing either its storage or engine.");
    /// We can have queries like "CREATE TABLE <table> ENGINE=<engine>" if <engine>
    /// supports schema inference (will determine table structure in it's constructor).
    else if (!StorageFactory::instance().getStorageFeatures(create.storage->engine->name).supports_schema_inference)
        throw Exception(ErrorCodes::INCORRECT_QUERY, "Incorrect CREATE query: required list of column descriptions or AS section or SELECT.");

    /// Even if query has list of columns, canonicalize it (unfold Nested columns).
    if (!create.columns_list)
        create.set(create.columns_list, make_intrusive<ASTColumns>());

    /// Authorize the text index transforms of every definition the user supplies now. A replay of stored
    /// metadata is not checked, so such a table still attaches.
    if (isFreshTableDefinition(mode, create.attach_short_syntax))
    {
        for (const auto & index : properties.indices)
            checkTextIndexPreAndPostProcessorPermissions(index, getContext());
    }

    ASTPtr new_columns = formatColumns(properties.columns);
    ASTPtr new_indices = formatIndices(properties.indices);
    ASTPtr new_constraints = formatConstraints(properties.constraints);
    ASTPtr new_projections = formatProjections(properties.projections);

    create.columns_list->setOrReplace(create.columns_list->columns, new_columns);
    create.columns_list->setOrReplace(create.columns_list->indices, new_indices);
    create.columns_list->setOrReplace(create.columns_list->constraints, new_constraints);
    create.columns_list->setOrReplace(create.columns_list->projections, new_projections);

    validateTableStructure(create, properties);

    if (mode == LoadingStrictnessLevel::CREATE)
        materializeBlockColumnSettings(create);

    assert(as_database_saved.empty() && as_table_saved.empty());
    std::swap(create.as_database, as_database_saved);
    std::swap(create.as_table, as_table_saved);
    if (!as_table_saved.empty())
        create.is_create_empty = false;

    return properties;
}

void InterpreterCreateQuery::validateTableStructure(const ASTCreateQuery & create,
                                                    const InterpreterCreateQuery::TableProperties & properties) const
{
    /// Check for duplicates
    std::set<String> all_columns;
    for (const auto & column : properties.columns)
    {
        if (!all_columns.emplace(column.name).second)
            throw Exception(ErrorCodes::DUPLICATE_COLUMN, "Column {} already exists", backQuoteIfNeed(column.name));
    }

    const auto & settings = getContext()->getSettingsRef();

    /// If it's not attach and not materialized view to existing table,
    /// we need to validate data types (check for experimental or suspicious types).
    if (!create.attach && !create.is_materialized_view)
    {
        DataTypeValidationSettings validation_settings(settings);
        for (const auto & name_and_type_pair : properties.columns.getAllPhysical())
            validateDataType(name_and_type_pair.type, validation_settings);
    }
}

SharedHeader InterpreterCreateQuery::getMaterializedViewSampleBlock(const ASTCreateQuery & create) const
{
    /// We should treat SELECT as an initial query in order to properly analyze it.
    auto context = Context::createCopy(getContext());
    context->setQueryKindInitial();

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

void InterpreterCreateQuery::validateMaterializedViewColumnsAndEngine(const ASTCreateQuery & create, const TableProperties & properties, const DatabasePtr & database)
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
            all_output_columns = to_table->getInMemoryMetadataPtr()->getSampleBlockInsertable().getNamesAndTypesList();
            check_columns = true;
        }
    }
    else if (!properties.columns_inferred_from_select_query)
    {
        all_output_columns = properties.columns.getInsertable();
        check_columns = true;
    }

    if (create.refresh_strategy && !create.refresh_strategy->append)
    {
        if (database && database->getEngineName() != "Atomic" && database->getEngineName() != "Replicated")
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                "Refreshable materialized views (except with APPEND) only support Atomic and Replicated database engines, but database {} has engine {}", create.getDatabase(), database->getEngineName());

        std::string message;
        if (!supportsAtomicRename(&message))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "Can't create refreshable materialized view because exchanging files is not supported by the OS ({})", message);
    }

    SharedHeader input_block;

    if (check_columns)
    {
        try
        {
            if (getContext()->getSettingsRef()[Setting::allow_experimental_analyzer])
                input_block = getMaterializedViewSampleBlock(create);
            else
            {
                /// For refreshable materialized views with old analyzer, use MV's database context.
                ContextPtr select_context = getContext();
                bool is_refreshable_mv = create.refresh_strategy != nullptr;
                if (is_refreshable_mv)
                {
                    auto mv_context = Context::createCopy(getContext());
                    mv_context->setCurrentDatabaseUnchecked(create.getDatabase());
                    select_context = mv_context;
                }

                /// For refreshable materialized views, allow parameterized views in the query.
                /// This prevents the old analyzer from trying to execute table functions during analysis.
                auto options = SelectQueryOptions().analyze();
                if (is_refreshable_mv)
                    options = options.createParameterizedView();

                input_block = InterpreterSelectWithUnionQuery(create.select->clone(),
                    select_context,
                    options).getSampleBlock();
            }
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
    void checkTemporaryTableEngineName(const String & name)
    {
        if (name.starts_with("Replicated") || name.starts_with("Shared") || name == "KeeperMap")
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Temporary tables cannot be created with Replicated, Shared or KeeperMap table engines");
    }

    void setDefaultTableEngine(ASTStorage & storage, DefaultTableEngine engine)
    {
        if (engine == DefaultTableEngine::None)
            throw Exception(ErrorCodes::ENGINE_REQUIRED, "Table engine is not specified in CREATE query");

        auto engine_ast = make_intrusive<ASTFunction>();
        engine_ast->name = SettingFieldDefaultTableEngine(engine).toString();
        engine_ast->setNoEmptyArgs(true);
        storage.set(storage.engine, engine_ast);
    }

    void setNullTableEngine(ASTStorage & storage)
    {
        storage.forEachPointerToChild([](IAST ** ptr, boost::intrusive_ptr<IAST> *)
        {
            *ptr = nullptr;
        });
        /// `children` keeps the old nodes, and `hasSecretParts` reads them
        storage.children.clear();

        auto engine_ast = make_intrusive<ASTFunction>();
        engine_ast->name = "Null";
        engine_ast->setNoEmptyArgs(true);
        storage.set(storage.engine, engine_ast);
    }

    void setNullDictionarySourceIfExternal(ASTCreateQuery & create_query)
    {
        ASTDictionary & dict = *create_query.dictionary;
        if (Poco::toLower(dict.source->name) == "clickhouse")
        {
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

void InterpreterCreateQuery::setEngine(ASTCreateQuery & create) const
{
    /// The release normalizer copies missing `TimeSeries` inner engines even when the outer engine is explicit.
    if (create.is_time_series_table && !create.as_table.empty())
    {
        const auto database = getContext()->resolveDatabase(create.as_database);
        getContext()->checkAccess(AccessType::SHOW_COLUMNS, database, create.as_table);
        auto source_query = DatabaseCatalog::instance().getDatabase(database)->getCreateTableQuery(create.as_table, getContext());
        const auto & source = source_query->as<ASTCreateQuery &>();
        if (source.targets)
            for (const auto & target : source.targets->targets)
                if (target.inner_engine && !create.getTargetInnerEngine(target.kind))
                    checkAccessToCopyMaskedDefinition(getContext(), database, create.as_table, *target.inner_engine);
    }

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
            create.as_table_function = nullptr;
            setNullTableEngine(*create.storage);
        }
        return;
    }

    if (create.is_dictionary && getContext()->getSettingsRef()[Setting::restore_replace_external_dictionary_source_to_null])
        setNullDictionarySourceIfExternal(create);

    if (create.is_dictionary || create.is_ordinary_view || create.is_window_view)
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

        checkTemporaryTableEngineName(create.storage->engine->name);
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

    if (create.storage)
    {
        /// This table already has a storage definition.
        if (!create.storage->engine)
        {
            /// Some part of storage definition (such as PARTITION BY) is specified, but ENGINE is not: just set default one.
            setDefaultTableEngine(*create.storage, getContext()->getSettingsRef()[Setting::default_table_engine].value);
        }
        /// For external tables with restore_replace_external_engine_to_null setting we replace external engines to
        /// Null table engine.
        else if (getContext()->getSettingsRef()[Setting::restore_replace_external_engines_to_null])
        {
            if (StorageFactory::instance().getStorageFeatures(create.storage->engine->name).source_access_type)
            {
                setNullTableEngine(*create.storage);
            }
        }
        return;
    }

    /// We'll try to extract a storage definition from clause `AS`:
    ///     CREATE TABLE table_name AS other_table_name
    boost::intrusive_ptr<ASTStorage> storage_def;
    if (!create.as_table.empty())
    {
        /// NOTE Getting the structure from the table specified in the AS is done not atomically with the creation of the table.

        String as_database_name = getContext()->resolveDatabase(create.as_database);
        String as_table_name = create.as_table;

        /// Check SHOW COLUMNS first, or the error could reveal that an inaccessible table holds credentials.
        getContext()->checkAccess(AccessType::SHOW_COLUMNS, as_database_name, as_table_name);

        ASTPtr as_create_ptr = DatabaseCatalog::instance().getDatabase(as_database_name)->getCreateTableQuery(as_table_name, getContext());

        const auto & as_create = as_create_ptr->as<ASTCreateQuery &>();

        const String qualified_name = backQuoteIfNeed(as_database_name) + "." + backQuoteIfNeed(as_table_name);

        /// `SHOW CREATE TABLE` masks credentials that the inherited definition can use.
        auto check_access_to_inherited_definition = [&](const IAST & definition)
        {
            checkAccessToCopyMaskedDefinition(getContext(), as_database_name, as_table_name, definition);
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

        if (as_create.is_window_view)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Cannot CREATE a table AS {}, it is a Window View", qualified_name);

        if (as_create.is_dictionary)
            throw Exception(ErrorCodes::INCORRECT_QUERY, "Cannot CREATE a table AS {}, it is a Dictionary", qualified_name);

        if (as_create.is_materialized_view)
        {
            storage_def = as_create.getTargetInnerEngine(ViewTarget::To);
        }
        else if (as_create.as_table_function)
        {
            check_access_to_inherited_definition(*as_create.as_table_function);
            create.set(create.as_table_function, as_create.as_table_function->ptr());
            return;
        }
        else if (as_create.storage)
        {
            storage_def = boost::static_pointer_cast<ASTStorage>(as_create.storage->ptr());
            create.is_time_series_table = as_create.is_time_series_table;

            if (as_create.is_time_series_table && as_create.targets)
                for (const auto & target : as_create.targets->targets)
                    if (target.inner_engine && !create.getTargetInnerEngine(target.kind))
                        check_access_to_inherited_definition(*target.inner_engine);
        }
        else
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot set engine, it's a bug.");
        }

        if (storage_def)
            check_access_to_inherited_definition(*storage_def);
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
        create.set(create.storage, storage_def);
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
            create.generateRandomUUIDs();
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

        create.generateRandomUUIDs();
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
        create.resetUUIDs();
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
    auto ref_dependencies = getDependenciesFromCreateQuery(context->getGlobalContext(), qualified_name, query_ptr, context->getCurrentDatabase(), /*can_throw*/true);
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

/// The drop privilege matching the kind of an existing table.
AccessType getDropAccessType(const IStorage & table)
{
    if (table.isView())
        return AccessType::DROP_VIEW;
    if (table.isDictionary())
        return AccessType::DROP_DICTIONARY;
    return AccessType::DROP_TABLE;
}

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
            "Temporary objects (tables/views) cannot be created ON CLUSTER."
            "You should not specify a cluster for a temporary objects.");

    String current_database = getContext()->getCurrentDatabase();
    auto database_name = create.database ? create.getDatabase() : current_database;

    bool is_secondary_query = getContext()->getZooKeeperMetadataTransaction() && !getContext()->getZooKeeperMetadataTransaction()->isInitialQuery();
    auto mode = getLoadingStrictnessLevel(create.attach, /*force_attach*/ false, /*has_force_restore_data_flag*/ false, is_secondary_query || is_restore_from_backup);

    if (!create.sql_security && create.supportSQLSecurity() && (create.refresh_strategy || !getContext()->getServerSettings()[ServerSetting::ignore_empty_sql_security_in_create_view_query]))
        create.set(create.sql_security, make_intrusive<ASTSQLSecurity>());

    if (create.sql_security)
        processSQLSecurityOption(getContext(), create.sql_security->as<ASTSQLSecurity &>(), create.is_materialized_view, mode);

    DDLGuardPtr ddl_guard;

    // If this is a stub ATTACH query, read the query definition from the database
    if (create.attach && (!create.storage || !create.storage->engine) && !create.columns_list)
    {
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

        /// Compatibility setting which should be enabled by default on attach
        /// Otherwise server will be unable to start for some old-format of IPv6/IPv4 types
        getContext()->setSetting("cast_ipv4_ipv6_default_on_conversion_error", 1);
    }

    /// TODO throw exception if !create.attach_short_syntax && !create.attach_from_path && !internal
    if (!create.attach_short_syntax && create.attach_as_replicated.has_value())
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "Attaching table as [not] replicated is supported only for short attach queries");

    if (create.has_attach_from_path)
    {
        chassert(!ddl_guard);

        fs::path user_files = fs::path(getContext()->getUserFilesPath()).lexically_normal();
        fs::path root_path = fs::path(getContext()->getPath()).lexically_normal();

        if (!getContext()->isDDLOrOnClusterInternal())
        {
            fs::path data_path = fs::path(create.attach_from_path).lexically_normal();
            if (data_path.is_relative())
                data_path = (user_files / data_path).lexically_normal();
            if (!fileOrSymlinkPathStartsWith(data_path.string(), user_files.string()))
                throw Exception(ErrorCodes::PATH_ACCESS_DENIED,
                                "Data directory {} must be inside {} to attach it", String(data_path), String(user_files));

            /// Data path must be relative to root_path
            create.attach_from_path = fs::relative(data_path, root_path) / "";
        }
        else
        {
            fs::path data_path = (root_path / create.attach_from_path).lexically_normal();
            if (!fileOrSymlinkPathStartsWith(data_path.string(), user_files.string()))
                throw Exception(ErrorCodes::PATH_ACCESS_DENIED,
                                "Data directory {} must be inside {} to attach it", String(data_path), String(user_files));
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
        // Expand CTE before filling default database
        ApplyWithSubqueryVisitor::visit(*create.select);
        AddDefaultDatabaseVisitor visitor(getContext(), current_database);
        visitor.visit(*create.select);
    }

    if (create.refresh_strategy)
    {
        AddDefaultDatabaseVisitor visitor(getContext(), current_database);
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

    /// Only here is an engine inherited through `AS` known, and nothing is enqueued or created yet.
    /// A replay of a stored definition was checked when it was created.
    if (isFreshTableDefinition(mode, create.attach_short_syntax))
    {
        checkExportAccess(create);
        checkDictionaryEngineAccess(create);
    }

    DatabasePtr database;
    bool need_add_to_database = !create.isTemporary();
    // In case of an ON CLUSTER query, the database may not be present on the initiator node
    if (need_add_to_database)
        database = DatabaseCatalog::instance().tryGetDatabase(database_name);

    /// Check type compatible for materialized dest table and select columns.
    /// A full-definition `ATTACH` by a user is validated like `CREATE`, unlike a replayed one: a follower replica
    /// gets `ATTACH` (not `SECONDARY_CREATE`), and the initiator has already validated it before enqueueing.
    const bool is_user_full_attach = !internal && mode == LoadingStrictnessLevel::ATTACH && !create.attach_short_syntax
        && !is_secondary_query && !is_restore_from_backup && !getContext()->isRecoveryFromStoredMetadata();
    if (create.select && create.is_materialized_view && (mode <= LoadingStrictnessLevel::CREATE || is_user_full_attach))
    {
        // An MV with a flattened nested column in an inner table can never be filled
        if (mode <= LoadingStrictnessLevel::CREATE && create.is_materialized_view_with_inner_table())
            getContext()->setSetting("flatten_nested", false);
        validateMaterializedViewColumnsAndEngine(create, properties, database);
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
        auto guard = DatabaseCatalog::instance().getDDLGuard(create.getDatabase(), create.getTable(), database.get());
        assertOrSetUUID(create, database);
        guard->releaseTableLock();
        return database->tryEnqueueReplicatedDDL(query_ptr, getContext(), QueryFlags{ .internal = internal, .distributed_backup_restore = is_restore_from_backup }, std::move(guard));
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

    /// Actually creates table
    bool created = doCreateTable(create, properties, ddl_guard, mode);
    ddl_guard.reset();

    if (!created)   /// Table already exists
        return {};

    /// If table has dependencies - add them to the graph
    addTableDependencies(create, query_ptr, getContext());
    return fillTableIfNeeded(create);
}

namespace
{

void checkForUnsupportedColumns(IStorage & storage, LoadingStrictnessLevel mode)
{
    if (mode <= LoadingStrictnessLevel::CREATE && hasColumnsWithDynamicStructure(storage.getInMemoryMetadataPtr()->getColumns()) && !storage.supportsColumnsWithDynamicStructure())
    {
        throw Exception(ErrorCodes::ILLEGAL_COLUMN,
            "Cannot create table with column of type Dynamic or JSON, "
            "because storage {} doesn't support columns with dynamic structure",
            storage.getName());
    }
}

void validateVirtualColumns(IStorage & storage)
{
    auto virtual_columns = storage.getVirtualsPtr();
    for (const auto & storage_column : storage.getInMemoryMetadataPtr()->getColumns())
    {
        if (virtual_columns->tryGet(storage_column.name, VirtualsKind::Persistent))
        {
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Cannot create table with column '{}' for {} engines because it is reserved for persistent virtual column",
                storage_column.name, storage.getName());
        }

        /// An EPHEMERAL user column has no physical storage and no read-time expression,
        /// so it cannot properly shadow a virtual column of the same name.
        /// This leads to a type mismatch: the Block header uses the user column's type
        /// while the data comes from the virtual column (which may have a different type).
        if (storage_column.default_desc.kind == ColumnDefaultKind::Ephemeral
            && virtual_columns->tryGet(storage_column.name, VirtualsKind::Ephemeral))
        {
            throw Exception(ErrorCodes::ILLEGAL_COLUMN,
                "Cannot create table with ephemeral column '{}' for {} engines "
                "because it conflicts with a virtual column of the same name",
                storage_column.name, storage.getName());
        }
    }
}

void validateStorage(IStorage & storage, LoadingStrictnessLevel mode)
try
{
    validateVirtualColumns(storage);
    checkForUnsupportedColumns(storage, mode);
}
catch (...)
{
    if (mode <= LoadingStrictnessLevel::CREATE)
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
            validateStorage(*res, mode);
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
            /// when executing CREATE OR REPLACE VIEW, drop current existing view
            auto drop_ast = make_intrusive<ASTDropQuery>();
            drop_ast->setDatabase(create.getDatabase());
            drop_ast->setTable(create.getTable());
            drop_ast->no_ddl_lock = true;

            auto drop_context = Context::createCopy(context);
            /// Don't check dependencies during DROP of the view, because we will recreate
            /// it with the same name and all dependencies will remain valid.
            drop_context->setSetting("check_table_dependencies", false);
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
    else if (!create.attach)
    {
        /// Checking that table may exists in detached/detached permanently state
        try
        {
            database->checkMetadataFilenameAvailability(create.getTable());
        }
        catch (const Exception &)
        {
            if (create.if_not_exists)
                return false;
            throw;
        }

        /// If this is an initial create, we also need to check the table name's length.
        /// We are not checking this for secondary creates to avoid backward compatibility issues.
        if (mode <= LoadingStrictnessLevel::CREATE)
            database->checkTableNameLength(create.getTable());
    }

    data_path = database->getTableDataPath(create);
    // When creating a table, when checking if the data path exists, it should use the local disk to check, not the database disk. Because the database disk stores metadata files only.
    auto full_data_path = fs::path{getContext()->getPath()} / data_path;

    if (!create.attach && !data_path.empty() && fs::exists(full_data_path))
    {
        if (getContext()->getZooKeeperMetadataTransaction() &&
            !getContext()->getZooKeeperMetadataTransaction()->isInitialQuery() &&
            !DatabaseCatalog::instance().hasUUIDMapping(create.uuid) &&
            Context::getGlobalContextInstance()->isServerCompletelyStarted() &&
            Context::getGlobalContextInstance()->getConfigRef().getBool("allow_moving_table_directory_to_trash", false))
        {
            /// This is a secondary query from a Replicated database. It cannot be retried with another UUID, we must execute it as is.
            /// We don't have a table with this UUID (and all metadata is loaded),
            /// so the existing directory probably contains some leftovers from previous unsuccessful attempts to create the table

            fs::path trash_path = fs::path{getContext()->getPath()} / "trash" / data_path / getHexUIntLowercase(thread_local_rng());
            LOG_WARNING(getLogger("InterpreterCreateQuery"), "Directory for {} data {} already exists. Will move it to {}",
                        Poco::toLower(storage_name), String(data_path), trash_path);
            fs::create_directories(trash_path.parent_path());
            renameNoReplace(full_data_path, trash_path);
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
            database->waitDetachedTableNotInUse(create.uuid);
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

    StoragePtr res;
    /// NOTE: CREATE query may be rewritten by Storage creator or table function
    if (create.as_table_function)
    {
        auto table_function_ast = create.as_table_function->ptr();
        auto table_function = TableFunctionFactory::instance().get(table_function_ast, getContext());

        if (!table_function->canBeUsedToCreateTable())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' cannot be used to create a table", table_function->getName());
        throwIfNestedTableFunctionDependsOnCurrentUserGrants(table_function_ast, getContext());

        /// In case of CREATE AS table_function() query we should use global context
        /// in storage creation because there will be no query context on server startup
        /// and because storage lifetime is bigger than query context lifetime.
        res = table_function->execute(table_function_ast, getContext(), create.getTable(), properties.columns, /*use_global_context=*/true, /*is_insert_query=*/true);
        res->renameInMemory({create.getDatabase(), create.getTable(), create.uuid});
    }
    else
    {
        /// A table engine can carry a table function target of its own: `ENGINE = Remote(..., f(...))` stores `f` and
        /// resolves it later, so the same veto that the `AS <table function>` path applies must hold here. Definitions
        /// loaded back from metadata are not checked again, so a table that predates this check still attaches.
        if (create.storage && create.storage->engine && !isLoadingFromExistingMetadata(mode) && !create.attach_short_syntax)
            throwIfNestedTableFunctionDependsOnCurrentUserGrants(create.storage->engine->ptr(), getContext());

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

    validateStorage(*res, mode);
    if (auto parent_table = getContext()->getParentTable())
        res->parent_table_uuid = *parent_table;

    if (!create.attach && getContext()->getSettingsRef()[Setting::database_replicated_allow_only_replicated_engine])
    {
        bool is_replicated_storage = castStorage<StorageReplicatedMergeTree>(res, DeferredTable::Skip) != nullptr;
        if (!is_replicated_storage && res->storesDataOnDisk() && database && database->getEngineName() == "Replicated")
            throw Exception(ErrorCodes::UNKNOWN_STORAGE,
                            "Only tables with a Replicated engine "
                            "or tables which do not store data on disk are allowed in a Replicated database");
    }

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
        std::bernoulli_distribution fault(probability);
        if (fault(thread_local_rng))
        {
            /// We emulate the case when the exception was thrown in StorageReplicatedMergeTree constructor
            if (!create.attach)
                replicated_storage->dropIfEmpty();

            throw Coordination::Exception(Coordination::Error::ZCONNECTIONLOSS, "Fault injected (during table creation)");
        }
    }

    database->createTable(getContext(), create.getTable(), res, query_ptr);

    /// Move table data to the proper place. Wo do not move data earlier to avoid situations
    /// when data directory moved, but table has not been created due to some error.
    if (from_path)
        res->rename(actual_data_path, {create.getDatabase(), create.getTable(), create.uuid});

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

    res->startup();
    return true;
}


void InterpreterCreateQuery::throwIfTooManyEntities(ASTCreateQuery & create) const
{
    auto check_and_throw = [&](auto setting, CurrentMetrics::Metric metric, String setting_name, String entity_name)
        {
            UInt64 num_limit = getContext()->getGlobalContext()->getServerSettings()[setting];
            UInt64 attached_count = CurrentMetrics::get(metric);
            if (num_limit > 0 && attached_count >= num_limit)
                throw Exception(ErrorCodes::TOO_MANY_TABLES,
                                "Too many {}. "
                                "The limit (server configuration parameter `{}`) is set to {}, the current number is {}",
                                entity_name, setting_name, num_limit, attached_count);
        };

    String engine_name = create.storage && create.storage->engine ? create.storage->engine->name : "";
    bool is_replicated = engine_name.starts_with("Replicated") && engine_name.ends_with("MergeTree");

    if (create.is_dictionary)
        check_and_throw(ServerSetting::max_dictionary_num_to_throw, CurrentMetrics::AttachedDictionary, "max_dictionary_num_to_throw", "dictionaries");
    else if (create.isView())
        check_and_throw(ServerSetting::max_view_num_to_throw, CurrentMetrics::AttachedView, "max_view_num_to_throw", "views");
    else if (is_replicated)
        check_and_throw(ServerSetting::max_replicated_table_num_to_throw, CurrentMetrics::AttachedReplicatedTable, "max_replicated_table_num_to_throw", "replicated tables");
    else
        check_and_throw(ServerSetting::max_table_num_to_throw, CurrentMetrics::AttachedTable, "max_table_num_to_throw", "tables");
}


BlockIO InterpreterCreateQuery::doCreateOrReplaceTable(ASTCreateQuery & create,
                                                       const InterpreterCreateQuery::TableProperties & properties, LoadingStrictnessLevel mode)
{
    /// Replicated database requires separate contexts for each DDL query
    ContextPtr current_context = getContext();
    if (auto txn = current_context->getZooKeeperMetadataTransaction())
        txn->setIsCreateOrReplaceQuery();
    ContextMutablePtr create_context = Context::createCopy(current_context);
    create_context->setQueryContext(std::const_pointer_cast<Context>(current_context));
    if (auto parent_table = current_context->getParentTable())
        create_context->setParentTable(*parent_table);

    /// Before actually creating/replacing the table, check if it will lead to cyclic dependencies.
    checkTableCanBeAddedWithNoCyclicDependencies(create, query_ptr, create_context);

    auto make_drop_context = [&]() -> ContextMutablePtr
    {
        ContextMutablePtr drop_context = Context::createCopy(current_context);
        drop_context->setQueryContext(std::const_pointer_cast<Context>(current_context));
        return drop_context;
    };

    auto ast_drop = make_intrusive<ASTDropQuery>();
    String table_to_replace_name = create.getTable();

    {
        auto database = DatabaseCatalog::instance().getDatabase(create.getDatabase());
        if (database->getUUID() == UUIDHelpers::Nil)
            throw Exception(ErrorCodes::INCORRECT_QUERY,
                            "{} query is supported only for Atomic databases",
                            create.create_or_replace ? "CREATE OR REPLACE TABLE" : "REPLACE TABLE");

        if (mode <= LoadingStrictnessLevel::CREATE)
            database->checkTableNameLength(table_to_replace_name);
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
    }

    bool created = false;
    bool renamed = false;
    try
    {
        /// Create temporary table (random name will be generated)
        DDLGuardPtr ddl_guard;
        [[maybe_unused]] bool done = InterpreterCreateQuery(query_ptr, create_context).doCreateTable(create, properties, ddl_guard, mode);
        ddl_guard.reset();
        assert(done);
        created = true;

        /// If table has dependencies - add them to the graph
        addTableDependencies(create, query_ptr, getContext());

        /// Try fill temporary table
        BlockIO fill_io = fillTableIfNeeded(create);
        /// For queries like 'CREATE OR REPLACE TABLE ... AS SELECT * INSERT' might take a long time,
        /// passing this callback allows tcp sessions to send progress, stats and logs.
        /// It prevents getting socket timeout as well.
        bool with_interactive_cancel = create.isCreateQueryWithImmediateInsertSelect();
        executeTrivialBlockIO(fill_io, getContext(), with_interactive_cancel);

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
        if (create.create_or_replace || create.replace_view)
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

        /// The replaced table is dropped after the swap, under an internal temporary name that grants
        /// cannot cover, so check the drop privilege for its kind here, on its real name. Master runs
        /// this inside the rename's `DDLGuard`s via `setPreSwapCheck`, which this branch does not have.
        const StorageID table_to_replace_id{create.getDatabase(), table_to_replace_name};
        if (auto to_drop = DatabaseCatalog::instance().tryGetTable(table_to_replace_id, current_context))
        {
            AccessType drop_access = AccessType::DROP_TABLE;
            if (to_drop->isView())
                drop_access = AccessType::DROP_VIEW;
            else if (to_drop->isDictionary())
                drop_access = AccessType::DROP_DICTIONARY;
            current_context->checkAccess(drop_access, table_to_replace_id);
        }

        InterpreterRenameQuery interpreter_rename{ast_rename, current_context};
        interpreter_rename.execute();
        renamed = true;

        if (!interpreter_rename.renamedInsteadOfExchange())
        {
            /// After the exchange the temporary name holds the replaced table, which may be of a different
            /// kind than the new one (e.g. a dictionary replaced by a view), so the drop must match its kind.
            if (auto replaced = DatabaseCatalog::instance().tryGetTable(StorageID{create.getDatabase(), create.getTable()}, current_context))
                ast_drop->is_dictionary = replaced->isDictionary();

            /// The check before the rename already authorized this drop against the replaced table's
            /// real name. The temporary name cannot be covered by grants, so skip the check on it.
            ast_drop->no_access_check = true;

            /// Target table was replaced with new one, drop old table
            auto drop_context = make_drop_context();
            InterpreterDropQuery(ast_drop, drop_context).execute();
        }

        create.setTable(table_to_replace_name);

        return {};
    }
    catch (...)
    {
        /// Drop temporary table if it was successfully created, but was not renamed to target name
        if (created && !renamed)
        {
            auto drop_context = make_drop_context();
            try
            {
                InterpreterDropQuery(ast_drop, drop_context).execute();
            }
            catch (...)
            {
                tryLogCurrentException("InterpreterCreateQuery", "Cannot DROP temporary table");
            }
        }
        throw;
    }
}

BlockIO InterpreterCreateQuery::doCreateOrReplaceTemporaryTable(ASTCreateQuery & create,
                                                                const InterpreterCreateQuery::TableProperties & properties, LoadingStrictnessLevel mode)
{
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
        validateStorage(*res, mode);
        return res;
    };

    auto temporary_table = TemporaryTableHolder(getContext(), creator, query_ptr);
    /// addOrUpdateExternalTable will replace existing temporary table with the same name.
    /// It is thread-safe because of internal locking in Context class.
    getContext()->getSessionContext()->addOrUpdateExternalTable(temporary_table_name, std::move(temporary_table));
    /// Note, until BlockIO will be "executed" - the table is empty, so it is not atomic, but this is OK, since concurrent access from the same session to a temporary table is not possible
    return fillTableIfNeeded(create);
}

BlockIO InterpreterCreateQuery::fillTableIfNeeded(const ASTCreateQuery & create)
{
    /// If the query is a CREATE SELECT, insert the data into the table.
    if (create.isCreateQueryWithImmediateInsertSelect())
    {
        auto insert = make_intrusive<ASTInsertQuery>();
        insert->table_id = {create.getDatabase(), create.getTable(), create.uuid};
        if (create.is_window_view)
        {
            auto table = DatabaseCatalog::instance().getTable(insert->table_id, getContext());
            insert->select = typeid_cast<StorageWindowView *>(table.get())->getSourceTableSelectQuery();
        }
        else
            insert->select = create.select->clone();

        return InterpreterInsertQuery(
                   insert,
                   getContext(),
                   getContext()->getSettingsRef()[Setting::insert_allow_materialized_columns],
                   /* no_squash */ false,
                   /* no_destination */ false,
                   /* async_isnert */ false)
            .execute();
    }

    /// If the query is a CREATE TABLE .. CLONE AS ..., attach all partitions of the source table to the newly created table.
    if (create.is_clone_as && !as_table_saved.empty() && !create.is_create_empty && !create.is_ordinary_view
        && (!(create.is_materialized_view || create.is_window_view) || create.is_populate))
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
        query->database = create.database;
        query->table = create.table;
        query->uuid = create.uuid;
        auto * alter = query->as<ASTAlterQuery>();

        alter->alter_object = ASTAlterQuery::AlterObjectType::TABLE;
        alter->set(alter->command_list, command_list);

        /// The result of this internal ALTER is not visible to the user,
        /// so disable verbose output to avoid creating a pulling pipeline
        /// that executeTrivialBlockIO cannot handle.
        auto alter_context = Context::createCopy(getContext());
        alter_context->setSetting("alter_partition_verbose_result", Field(false));
        return InterpreterAlterQuery(query, alter_context).execute();
    }

    return {};
}

void InterpreterCreateQuery::prepareOnClusterQuery(ASTCreateQuery & create, ContextPtr local_context, const String & cluster_name)
{
    if (create.attach)
        return;

    /// For CREATE query generate UUID on initiator, so it will be the same on all hosts.
    /// It will be ignored if database does not support UUIDs.
    create.generateRandomUUIDs();

    /// For cross-replication cluster we cannot use UUID in replica path.
    String cluster_name_expanded = local_context->getMacros()->expand(cluster_name);
    ClusterPtr cluster = local_context->getCluster(cluster_name_expanded);

    if (cluster->maybeCrossReplication())
    {
        auto on_cluster_version = local_context->getSettingsRef()[Setting::distributed_ddl_entry_format_version].value;
        if (DDLLogEntry::NORMALIZE_CREATE_ON_INITIATOR_VERSION <= on_cluster_version)
            throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Value {} of setting distributed_ddl_entry_format_version "
                                                         "is incompatible with cross-replication", on_cluster_version);

        /// Check that {uuid} macro is not used in zookeeper_path for ReplicatedMergeTree.
        /// Otherwise replicas will generate different paths.
        if (!create.storage)
            return;
        if (!create.storage->engine)
            return;
        if (!startsWith(create.storage->engine->name, "Replicated"))
            return;

        bool has_explicit_zk_path_arg = create.storage->engine->arguments &&
                                        create.storage->engine->arguments->children.size() >= 2 &&
                                        create.storage->engine->arguments->children[0]->as<ASTLiteral>() &&
                                        create.storage->engine->arguments->children[0]->as<ASTLiteral>()->value.getType() == Field::Types::String;

        if (has_explicit_zk_path_arg)
        {
            String zk_path = create.storage->engine->arguments->children[0]->as<ASTLiteral>()->value.safeGet<String>();
            Macros::MacroExpansionInfo info;
            info.table_id.uuid = create.uuid;
            info.ignore_unknown = true;
            local_context->getMacros()->expand(zk_path, info);
            if (!info.expanded_uuid)
                return;
        }

        throw Exception(ErrorCodes::INCORRECT_QUERY,
                        "Seems like cluster is configured for cross-replication, "
                        "but zookeeper_path for ReplicatedMergeTree is not specified or contains {{uuid}} macro. "
                        "It's not supported for cross replication, because tables must have different UUIDs. "
                        "Please specify unique zookeeper_path explicitly.");
    }
}

BlockIO InterpreterCreateQuery::executeQueryOnCluster(ASTCreateQuery & create)
{
    prepareOnClusterQuery(create, getContext(), create.cluster);
    DDLQueryOnClusterParams params;
    params.access_to_check = getRequiredAccess();
    params.additional_access_check = [captured_query_ptr = query_ptr](bool throw_if_unresolved)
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

        auto on_cluster_version = getContext()->getSettingsRef()[Setting::distributed_ddl_entry_format_version];
        if (is_create_database || on_cluster_version < DDLLogEntry::NORMALIZE_CREATE_ON_INITIATOR_VERSION)
        {
            if (!is_create_database)
                checkDictionaryEngineAccess(create);

            /// This branch returns before setEngine, and the worker processes AS src without the user's access.
            if (!create.as_table.empty())
            {
                create.as_database = getContext()->resolveDatabase(create.as_database);

                auto preflight_context = Context::createCopy(getContext());
                if (on_cluster_version == DDLLogEntry::OLDEST_VERSION)
                {
                    preflight_context->setSetting("restore_replace_external_engines_to_null", false);
                    preflight_context->setSetting("restore_replace_external_table_functions_to_null", false);
                }

                ASTPtr inherited_query = query_ptr->clone();
                auto & inherited = inherited_query->as<ASTCreateQuery &>();
                InterpreterCreateQuery(inherited_query, preflight_context).setEngine(inherited);

                if (!inherited.columns_list)
                {
                    getContext()->checkAccess(AccessType::SHOW_COLUMNS, create.as_database, create.as_table);
                    auto source = resolveStorageProxyLoading(
                        DatabaseCatalog::instance().getTable({create.as_database, create.as_table}, getContext()));
                    if (const auto * alias = source->as<StorageAlias>())
                        alias->getTargetTable(StorageAlias::TargetAccess{getContext(), AccessType::SHOW_COLUMNS});
                    auto metadata = source->getInMemoryMetadataPtr();
                    auto check_copied = [&](const ASTPtr & definition)
                    {
                        if (definition)
                            checkAccessToCopyMaskedDefinition(getContext(), create.as_database, create.as_table, *definition);
                    };
                    check_copied(formatColumns(metadata->getColumns()));
                    check_copied(formatConstraints(metadata->getConstraints()));
                    if (inherited.storage && inherited.storage->engine && endsWith(inherited.storage->engine->name, "MergeTree"))
                    {
                        check_copied(formatIndices(metadata->getSecondaryIndices()));
                        check_copied(formatProjections(metadata->getProjections()));
                        if (!inherited.storage->primary_key && metadata->isPrimaryKeyDefined() && metadata->hasPrimaryKey())
                            check_copied(metadata->getPrimaryKeyAST());
                        if (!inherited.storage->partition_by && metadata->isPartitionKeyDefined() && metadata->hasPartitionKey())
                            check_copied(metadata->getPartitionKeyAST());
                        if (!inherited.storage->order_by && metadata->isSortingKeyDefined() && metadata->hasSortingKey())
                            check_copied(metadata->getSortingKeyAST());
                        if (!inherited.storage->sample_by && metadata->isSamplingKeyDefined() && metadata->hasSamplingKey())
                            check_copied(metadata->getSamplingKeyAST());
                    }
                }

                if (inherited.storage && inherited.storage->engine)
                    getContext()->checkAccess(AccessType::TABLE_ENGINE, inherited.storage->engine->name);

                /// setEngine copies only the outer engine of a `TimeSeries` source, and the worker copies
                /// its inner engines while normalizing, so add the ones this query does not give itself
                if (inherited.is_time_series_table)
                {
                    auto as_create_ptr = DatabaseCatalog::instance().getDatabase(inherited.as_database)->getCreateTableQuery(inherited.as_table, getContext());
                    const auto & as_create = as_create_ptr->as<ASTCreateQuery &>();
                    if (as_create.targets)
                        for (const auto & target : as_create.targets->targets)
                            if (target.inner_engine && !inherited.getTargetInnerEngine(target.kind))
                                inherited.setTargetInnerEngine(target.kind, target.inner_engine->clone());
                }

                /// the worker inherits the move destination of the source too, and runs with no user
                checkExportAccess(inherited);
                checkDictionaryEngineAccess(inherited);

                /// A worker copies the source's indices with no user, so declare their transforms here.
                if (inherited.storage && inherited.storage->engine && endsWith(inherited.storage->engine->name, "MergeTree"))
                {
                    /// Before resolving it: an error below would otherwise disclose a source the user
                    /// cannot see.
                    getContext()->checkAccess(AccessType::SHOW_COLUMNS, create.as_database, create.as_table);
                    StoragePtr as_storage = resolveStorageProxyLoading(
                        DatabaseCatalog::instance().getTable({create.as_database, create.as_table}, getContext()));
                    /// The query dispatches `AS src`, so each host materializes its own source, which
                    /// may define the transform differently from the one authorized here.
                    const bool workers_use_initiator_user
                        = getContext()->getServerSettings()[ServerSetting::distributed_ddl_use_initial_user_and_roles]
                        && on_cluster_version >= DDLLogEntry::INITIATOR_USER_VERSION;

                    auto as_storage_metadata = as_storage->getInMemoryMetadataPtr();
                    for (const auto & index : as_storage_metadata->getSecondaryIndices())
                    {
                        if (index.isImplicitlyCreated())
                            continue;
                        if (!workers_use_initiator_user)
                            rejectTextIndexTransformWithoutInitiatorUser(index);
                        checkTextIndexPreAndPostProcessorPermissions(index, getContext());
                    }
                }
            }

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

        /// A `Replicated` database reads the credentials of its cluster from the collection without an access check.
        /// So the privilege to use the collection, which table engines and table functions require, is required here.
        for (const auto & collection_name : getNamedCollectionsOfReplicatedDatabase(create, getContext()))
            required_access.emplace_back(AccessType::NAMED_COLLECTION, collection_name);
    }
    else if (create.is_dictionary)
    {
        required_access.emplace_back(AccessType::CREATE_DICTIONARY, create.getDatabase(), create.getTable());

        /// The dictionary is loaded with the global context, which has access to every named collection.
        /// So the privilege to use the collection of its source, required by table engines and table functions, is required here.
        if (auto collection_name = getNamedCollectionOfDictionarySource(create))
            required_access.emplace_back(AccessType::NAMED_COLLECTION, *collection_name);
        /// So are the grants on the files that it reads and writes.
        required_access.append_range(getFileAccessOfDictionary(create));
    }
    else if (create.isView())
    {
        if (create.replace_view)
            required_access.emplace_back(AccessType::DROP_VIEW | AccessType::CREATE_VIEW, create.getDatabase(), create.getTable());
        else if (create.isTemporary())
            required_access.emplace_back(AccessType::CREATE_TEMPORARY_VIEW);
        else
            required_access.emplace_back(AccessType::CREATE_VIEW, create.getDatabase(), create.getTable());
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
    if ((create.replace_table || create.create_or_replace || create.replace_view) && !create.isTemporary())
    {
        String database_name = getContext()->resolveDatabase(create.getDatabase());
        if (auto database = DatabaseCatalog::instance().tryGetDatabase(database_name))
            if (auto table = database->tryGetTable(create.getTable(), getContext()))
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
        required_access.emplace_back(AccessType::TABLE_ENGINE, create.storage->engine->name);

    /// Settings that send the table's data elsewhere, e.g. the move destination of a queue, need the grants of that place.
    required_access.append_range(StorageFactory::instance().getExportAccess(create));

    /// `ATTACH TABLE ... FROM '<path>'` reads a directory in `user_files` as the table data and then moves it to the
    /// data path of the new table. Reading it needs `READ` on the FILE source like the `file` function does, and
    /// taking it away from `user_files` needs `WRITE`, like renaming files after processing does. Without this,
    /// `CREATE TABLE` on a table of their own would let a user read or consume any data staged in `user_files`.
    if (create.has_attach_from_path)
        required_access.emplace_back(AccessType::READ | AccessType::WRITE, toStringSource(AccessTypeObjects::Source::FILE));

    return required_access;
}

void InterpreterCreateQuery::checkExportAccess(const ASTCreateQuery & create) const
{
    /// Internal queries (initiated by the server itself) always have access to everything.
    if (internal)
        return;

    getContext()->checkAccess(StorageFactory::instance().getExportAccess(create));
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
    if (create.is_dictionary || (create.columns_list && create.columns_list->columns && !create.columns_list->columns->children.empty()))
        return;

    auto ast_storage = make_intrusive<ASTStorage>();
    unsigned max_parser_depth_v = static_cast<unsigned>(getContext()->getSettingsRef()[Setting::max_parser_depth]);
    unsigned max_parser_backtracks_v = static_cast<unsigned>(getContext()->getSettingsRef()[Setting::max_parser_backtracks]);
    auto query_from_storage = DB::getCreateQueryFromStorage(storage, ast_storage, false, max_parser_depth_v, max_parser_backtracks_v, true);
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

void InterpreterCreateQuery::processSQLSecurityOption(ContextMutablePtr context_, ASTSQLSecurity & sql_security, bool is_materialized_view, LoadingStrictnessLevel mode)
{
    /// If no SQL security is specified, apply default from default_*_view_sql_security setting.
    if (!sql_security.type)
    {
        SQLSecurityType default_security;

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

        if (mode <= LoadingStrictnessLevel::CREATE)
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
    if (database->getEngineName() != "Atomic")
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "Table engine conversion to replicated is supported only for Atomic databases");

    if (!create.storage || !create.storage->engine || create.storage->engine->name.find("MergeTree") == std::string::npos)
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

    /// Must precede every side effect below: neither the transaction metadata removal nor the
    /// metadata rewrite can be rolled back. The other direction takes no Keeper path at all.
    if (to_replicated)
        DatabaseOrdinary::checkReplicaPathIsSafe(create, getContext());

    /// Ensure the old detached table instance is destroyed before we remove
    /// transaction metadata files. Otherwise the old table's parts still hold
    /// in-memory version metadata referencing those files, and the debug
    /// assertion in removeIfNeeded() → assertHasValidVersionMetadata() will
    /// fail when the old storage is destroyed later.
    if (create.uuid != UUIDHelpers::Nil)
    {
        if (getContext()->getSettingsRef()[Setting::database_atomic_wait_for_drop_and_detach_synchronously])
            database->waitDetachedTableNotInUse(create.uuid);
        else
            database->checkDetachedTableNotInUse(create.uuid);
    }

    /// When converting to replicated, remove all transaction metadata files
    if (to_replicated && !engine_name.starts_with("Replicated"))
    {
        String table_data_path = database->getTableDataPath(create);
        clearTransactionMetadata(table_data_path, getContext());
    }

    /// Set new engine
    DatabaseOrdinary::setMergeTreeEngine(create, getContext(), to_replicated);
    chassert(create.storage->engine->name == converted_engine_name);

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
                String part_path = fs::path(table_data_path) / part_name;

                /// Check if it's a directory (part directory)
                if (!disk->existsDirectory(part_path))
                    continue;

                /// Try to remove txn_version.txt file
                String txn_file = fs::path(part_path) / IMergeTreeDataPart::TXN_VERSION_METADATA_FILE_NAME;
                if (disk->existsFile(txn_file))
                {
                    disk->removeFile(txn_file);
                    total_removed++;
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

void registerInterpreterCreateQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterCreateQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterCreateQuery", create_fn);
}

}
