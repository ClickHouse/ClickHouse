#include <Databases/DatabasesCommon.h>
#include <Storages/StorageTableProxy.h>
#include <Databases/DatabaseOnDisk.h>

#include <Backups/BackupEntriesCollector.h>
#include <Backups/RestorerFromBackup.h>
#include <Core/Settings.h>
#include <Common/ProfileEvents.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeCustomSimpleAggregateFunction.h>
#include <Interpreters/Context.h>
#include <Interpreters/parseColumnsListForTableFunction.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/TreeRewriter.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTDictionaryAttributeDeclaration.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ParserCreateQuery.h>
#include <Parsers/parseQuery.h>
#include <Storages/IStorage.h>
#include <Storages/AlterCommands.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/KeyDescription.h>
#include <Storages/TTLDescription.h>
#include <Storages/TimeSeries/normalizeTimeSeriesDefinitionImpl.h>
#include <Storages/Utils.h>
#include <IO/ReadSettings.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <Common/CurrentMetrics.h>
#include <Common/FailPoint.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/escapeForFileName.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>
#include <Common/Stopwatch.h>
#include <Common/threadPoolCallbackRunner.h>
#include <Common/typeid_cast.h>
#include <IO/SharedThreadPools.h>
#include <IO/ReadHelpers.h>
#include <base/sleep.h>

#if CLICKHOUSE_CLOUD
#include <Interpreters/SharedDatabaseCatalog.h>
#endif


namespace ProfileEvents
{
    extern const Event DatabaseTablesEnumerated;
}

namespace DB
{

namespace Setting
{
extern const SettingsBool fsync_metadata;
extern const SettingsUInt64 max_parser_backtracks;
extern const SettingsUInt64 max_parser_depth;
extern const SettingsUInt64 max_query_size;
}
namespace ErrorCodes
{
    extern const int TABLE_ALREADY_EXISTS;
    extern const int UNKNOWN_TABLE;
    extern const int UNKNOWN_DATABASE;
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_GET_CREATE_TABLE_QUERY;
    extern const int BAD_ARGUMENTS;
    extern const int QUERY_IS_TOO_LARGE;
    extern const int THERE_IS_NO_QUERY;
    extern const int EMPTY_LIST_OF_COLUMNS_PASSED;
    extern const int FAULT_INJECTED;
}
namespace FailPoints
{
    extern const char database_catalog_throw_on_table_shutdown[];
    extern const char database_catalog_throw_on_table_prepare_shutdown[];
    extern const char database_catalog_shutdown_sleep_per_table[];
}
namespace
{
void validateCreateQuery(const ASTCreateQuery & query, const VirtualColumnsDescription & virtuals, ContextPtr context)
{
    /// First validate that the query can be parsed
    const auto serialized_query = query.formatWithSecretsOneLine();
    ParserCreateQuery parser;
    ASTPtr new_query_raw = parseQuery(
        parser,
        serialized_query.data(),
        serialized_query.data() + serialized_query.size(),
        "after altering table ",
        0,
        context->getSettingsRef()[Setting::max_parser_depth],
        context->getSettingsRef()[Setting::max_parser_backtracks]);
    const auto & new_query = new_query_raw->as<const ASTCreateQuery &>();
    /// If there are no columns, then there is nothing much we can do
    if (!new_query.columns_list || !new_query.columns_list->columns)
        return;

    const auto & columns = *new_query.columns_list;
    /// Do some basic sanity checks. We cannot do the same strict checks as on create, because context might not have the same settings if it is not called directly from an alter query.
    /// SECONDARY_CREATE should check most of the important things.
    const auto columns_desc
        = InterpreterCreateQuery::getColumnsDescription(columns, context, LoadingStrictnessLevel::SECONDARY_CREATE, /* is_restore_from_backup = */ false);

    if (columns_desc.getInsertable().empty())
        throw Exception(ErrorCodes::EMPTY_LIST_OF_COLUMNS_PASSED, "Cannot CREATE table without insertable columns");

    /// The whole resulting metadata is analysed again, not only what the query defines, so the aggregates in it are not checked
    /// against the codec settings of the query (`IAggregateFunction::checkAllowedBySettings`). What the query defines is checked
    /// by `AlterCommands::validate`.
    auto stored_context = createContextForStoredDefinition(context);

    /// Default expressions are only validated in level CREATE, so let's check them now
    DefaultExpressionsInfo default_expr_info;
    default_expr_info.expr_list = make_intrusive<ASTExpressionList>();

    for (const auto & ast : columns.columns->children)
    {
        const auto & col_decl = ast->as<ASTColumnDeclaration &>();
        /// There might be some special columns for which `columns_desc.get` would throw, e.g. Nested column when flatten_nested is enabled.
        /// At the time of writing I am not aware of anything else, but my knowledge is limited and new types might be added, so let's be safe.
        if (!col_decl.getDefaultExpression())
            continue;

        /// If no column description for the name, let's skip the validation of default expressions, but let's log the fact that something went wrong
        if (const auto * maybe_column_desc = columns_desc.tryGet(col_decl.name); maybe_column_desc)
            getDefaultExpressionInfoInto(col_decl, maybe_column_desc->type, default_expr_info);
        else
            LOG_WARNING(getLogger("validateCreateQuery"), "Couldn't get column description for column {}", col_decl.name);
    }

    /// Validates the whole resulting metadata (also for ordinary ALTERs), so do not enforce the
    /// virtual-column rule here: a legacy table may already have such a default and an unrelated ALTER
    /// must not fail on it. New/modified defaults are checked by AlterCommands::validate.
    if (default_expr_info.expr_list)
        validateColumnsDefaultsAndGetSampleBlock(default_expr_info.expr_list, columns_desc.getAll(), stored_context);

    constexpr bool escape_index_filenames = true; /// We don't care, we are only doing validation and discarding the result
    bool is_implicitly_created = false; /// Same
    if (columns.indices)
    {
        for (const auto & child : columns.indices->children)
            /// Validation of the whole resulting metadata, including for ordinary `ALTER`s, so the
            /// fresh-definition-only checks are not enforced here - the same reasoning as for defaults above.
            IndexDescription::getIndexFromAST(
                child, columns_desc, is_implicitly_created, escape_index_filenames, stored_context, /* validate_expressions = */ false);
    }
    if (columns.constraints)
    {
        /// Re-resolve the existing constraints against the resulting columns, so that e.g. dropping a column
        /// referenced by a constraint is rejected. Grandfathered constraints with a subquery are skipped.
        InterpreterCreateQuery::getConstraintsDescription(columns.constraints, columns_desc, stored_context, /* validate_expressions = */ true);
    }
    if (columns.projections)
    {
        for (const auto & child : columns.projections->children)
            ProjectionDescription::getProjectionFromAST(child, columns_desc, nullptr, stored_context);
    }
    if (!new_query.storage)
        return;
    const auto & storage = *new_query.storage;

    std::optional<KeyDescription> primary_key;
    /// First get the key description from order by, so if there is no primary key we will use that
    if (storage.order_by)
        primary_key = KeyDescription::getKeyFromAST(storage.order_by->ptr(), columns_desc, virtuals, stored_context);
    if (storage.primary_key)
        primary_key = KeyDescription::getKeyFromAST(storage.primary_key->ptr(), columns_desc, virtuals, stored_context);
    if (storage.partition_by)
        KeyDescription::getKeyFromAST(storage.partition_by->ptr(), columns_desc, virtuals, stored_context);
    if (storage.sample_by)
        KeyDescription::getKeyFromAST(storage.sample_by->ptr(), columns_desc, virtuals, stored_context);
    if (storage.ttl_table && primary_key.has_value())
        TTLTableDescription::getTTLForTableFromAST(storage.ttl_table->ptr(), columns_desc, stored_context, *primary_key, TTLValidationMode::Attach);
}
}

void checkMetadataDoesNotExceedMaxQuerySize(const StorageID & table_id, const StorageInMemoryMetadata & metadata, ContextPtr context)
{
    /// Temporary tables have no on-disk metadata, so the max_query_size check does not apply.
    if (table_id.database_name == DatabaseCatalog::TEMPORARY_DATABASE)
        return;

    size_t max_query_size = context->getSettingsRef()[Setting::max_query_size];
    if (!max_query_size)
        return;

    auto ast = DatabaseCatalog::instance().getDatabase(table_id.database_name)->getCreateTableQuery(table_id.table_name, context);
    applyMetadataChangesToCreateQuery(ast, metadata, context);
    auto statement = getObjectDefinitionFromCreateQuery(ast);

    if (statement.size() > max_query_size)
        throw Exception(
            ErrorCodes::QUERY_IS_TOO_LARGE,
            "The resulting metadata of table {} ({} bytes) would exceed max_query_size ({}), "
            "which would make the table unloadable. Reduce the number of columns or increase max_query_size.",
            table_id.getNameForLogs(),
            statement.size(),
            max_query_size);
}

void applyMetadataChangesToCreateQuery(const ASTPtr & query, const StorageInMemoryMetadata & metadata, ContextPtr context, const bool validate_new_create_query)
{
    auto & ast_create_query = query->as<ASTCreateQuery &>();

    bool has_structure = ast_create_query.columns_list && ast_create_query.columns_list->columns;

    if (ast_create_query.as_table_function && !has_structure)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Cannot alter table {} because it was created AS table function"
                                                     " and doesn't have structure in metadata", backQuote(ast_create_query.getTable()));

    if (!has_structure && !ast_create_query.is_dictionary && !ast_create_query.isParameterizedView())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot alter table {} metadata doesn't have structure",
                        backQuote(ast_create_query.getTable()));

    if (!ast_create_query.is_dictionary && !ast_create_query.isParameterizedView())
    {
        ASTPtr new_columns = InterpreterCreateQuery::formatColumns(metadata.columns);
        ASTPtr new_codec_declarations = InterpreterCreateQuery::formatCodecDeclarations(metadata.columns);
        ASTPtr new_indices = InterpreterCreateQuery::formatIndices(metadata.secondary_indices);
        ASTPtr new_constraints = InterpreterCreateQuery::formatConstraints(metadata.constraints);
        ASTPtr new_projections = InterpreterCreateQuery::formatProjections(metadata.projections);

        ast_create_query.columns_list->replace(ast_create_query.columns_list->columns, new_columns);
        ast_create_query.columns_list->setOrReplace(ast_create_query.columns_list->codec_declarations, new_codec_declarations);
        ast_create_query.columns_list->setOrReplace(ast_create_query.columns_list->indices, new_indices);
        ast_create_query.columns_list->setOrReplace(ast_create_query.columns_list->constraints, new_constraints);
        ast_create_query.columns_list->setOrReplace(ast_create_query.columns_list->projections, new_projections);
    }

    if (metadata.select.select_query)
    {
        query->replace(ast_create_query.select, metadata.select.select_query);
    }

    if (metadata.refresh)
    {
        query->replace(ast_create_query.refresh_strategy, metadata.refresh);
    }

    if (metadata.sql_security_type)
    {
        auto new_sql_security = make_intrusive<ASTSQLSecurity>();
        new_sql_security->type = metadata.sql_security_type;

        if (metadata.definer)
            new_sql_security->definer = make_intrusive<ASTUserNameWithHost>(*metadata.definer);

        ast_create_query.set(ast_create_query.sql_security, new_sql_security);
    }

    /// MaterializedView, Dictionary are types of CREATE query without storage.
    if (ast_create_query.storage)
    {
        ASTStorage & storage_ast = *ast_create_query.storage;

        bool is_extended_storage_def
            = storage_ast.partition_by || storage_ast.primary_key || storage_ast.order_by || storage_ast.unique_key || storage_ast.sample_by || storage_ast.settings;

        if (is_extended_storage_def)
        {
            if (metadata.sorting_key.definition_ast)
                storage_ast.set(storage_ast.order_by, metadata.sorting_key.definition_ast);

            if (metadata.primary_key.definition_ast)
                storage_ast.set(storage_ast.primary_key, metadata.primary_key.definition_ast);

            /// A partition key cannot change in `MergeTree`, but in a data lake (`Iceberg`) its source column can be renamed.
            if (metadata.partition_key.definition_ast)
                storage_ast.set(storage_ast.partition_by, metadata.partition_key.definition_ast);

            if (metadata.sampling_key.definition_ast)
                storage_ast.set(storage_ast.sample_by, metadata.sampling_key.definition_ast);
            else if (storage_ast.sample_by != nullptr) /// SAMPLE BY was removed
                storage_ast.reset(storage_ast.sample_by);

            if (metadata.unique_key.definition_ast)
                storage_ast.set(storage_ast.unique_key, metadata.unique_key.definition_ast);
            else if (storage_ast.unique_key != nullptr) /// UNIQUE KEY was removed
                storage_ast.reset(storage_ast.unique_key);

            if (metadata.table_ttl.definition_ast)
                storage_ast.set(storage_ast.ttl_table, metadata.table_ttl.definition_ast);
            else if (storage_ast.ttl_table != nullptr) /// TTL was removed
                storage_ast.reset(storage_ast.ttl_table);

            if (metadata.hasSettingsChanges())
            {
                auto settings_changes_ast = metadata.getSettingsChanges();
                if (settings_changes_ast->as<ASTSetQuery &>().changes.empty())
                    storage_ast.reset(storage_ast.settings);
                else
                    storage_ast.set(storage_ast.settings, settings_changes_ast);
            }
        }
        else if (metadata.hasSettingsChanges())
        {
            auto settings_changes_ast = metadata.getSettingsChanges();
            auto & settings_changes = settings_changes_ast->as<ASTSetQuery &>().changes;
            if (!settings_changes.empty())
                storage_ast.set(storage_ast.settings, settings_changes_ast);
        }
    }

    if (metadata.comment.empty())
        ast_create_query.reset(ast_create_query.comment);
    else
        ast_create_query.set(ast_create_query.comment, make_intrusive<ASTLiteral>(metadata.comment));

    if (validate_new_create_query)
        validateCreateQuery(ast_create_query, metadata.virtuals, context);

    /// These declarations are known not to be analyzable on this server, and `validateCreateQuery` analyzes every
    /// projection it finds, so they can only be put back once it has run.
    for (const auto & definition_ast : metadata.projections.getUnavailableDefinitions())
        ast_create_query.columns_list->projections->children.push_back(definition_ast->clone());
}

void rewriteStoredDataTypes(ASTCreateQuery & create)
{
    if (create.columns_list && create.columns_list->columns)
    {
        for (const auto & column : create.columns_list->columns->children)
        {
            auto * declaration = column->as<ASTColumnDeclaration>();
            if (!declaration || !declaration->getType())
                continue;
            const ASTPtr type = declaration->getType();

            /// A stored `T NULL` is read as a stored `Nullable(T)`, see `InterpreterCreateQuery::getColumnType`.
            if (declaration->null_modifier && *declaration->null_modifier)
            {
                ASTPtr nullable = getStoredDataTypeAST(makeASTDataType("Nullable", type));
                if (const auto * top = nullable->as<ASTDataType>(); top && top->name != "Nullable")
                {
                    declaration->setType(std::move(nullable));
                    declaration->null_modifier.reset();
                    continue;
                }
            }

            if (ASTPtr stored = getStoredDataTypeAST(type); stored != type)
                declaration->setType(std::move(stored));
        }
    }

    if (create.dictionary_attributes_list)
    {
        for (const auto & attribute : create.dictionary_attributes_list->children)
        {
            auto * declaration = attribute->as<ASTDictionaryAttributeDeclaration>();
            if (!declaration || !declaration->type)
                continue;
            ASTPtr stored = getStoredDataTypeAST(declaration->type);
            if (stored == declaration->type)
                continue;
            declaration->replace(declaration->type, std::move(stored));
        }
    }

    if (create.is_time_series_table)
        rewriteTimeSeriesStoredTypes(create);
}


ASTPtr getCreateQueryFromStorage(const StoragePtr & storage, const ASTPtr & ast_storage, bool only_ordinary,
    uint32_t max_parser_depth, uint32_t max_parser_backtracks, bool throw_on_error, ContextPtr context)
{
    auto table_id = storage->getStorageID();
    auto metadata_ptr = storage->getInMemoryMetadataPtr(context, false);
    if (metadata_ptr == nullptr)
    {
        if (throw_on_error)
            throw Exception(ErrorCodes::CANNOT_GET_CREATE_TABLE_QUERY, "Cannot get metadata of {}.{}",
                            backQuote(table_id.database_name), backQuote(table_id.table_name));
        return nullptr;
    }

    auto create_table_query = make_intrusive<ASTCreateQuery>();
    create_table_query->attach = false;
    create_table_query->setTable(table_id.table_name);
    create_table_query->setDatabase(table_id.database_name);
    create_table_query->set(create_table_query->storage, ast_storage);

    /// setup create table query columns info.
    {
        auto ast_columns_list = make_intrusive<ASTColumns>();
        auto ast_expression_list = make_intrusive<ASTExpressionList>();
        NamesAndTypesList columns;
        if (only_ordinary)
            columns = metadata_ptr->columns.getOrdinary();
        else
            columns = metadata_ptr->columns.getAll();
        for (const auto & column_name_and_type: columns)
        {
            const auto ast_column_declaration = make_intrusive<ASTColumnDeclaration>();
            ast_column_declaration->name = column_name_and_type.name;
            /// parser typename
            {
                ASTPtr ast_type;
                auto type_name = column_name_and_type.type->getName();
                const auto * string_end = type_name.c_str() + type_name.length();
                Expected expected;
                expected.max_parsed_pos = string_end;
                Tokens tokens(type_name.c_str(), string_end);
                IParser::Pos pos(tokens, max_parser_depth, max_parser_backtracks);
                ParserDataType parser;
                if (!parser.parse(pos, ast_type, expected))
                {
                    if (throw_on_error)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot parse metadata of {}.{}",
                                        backQuote(table_id.database_name), backQuote(table_id.table_name));
                    return nullptr;
                }
                ast_column_declaration->setType(std::move(ast_type));

                if (auto column_default = metadata_ptr->columns.getDefault(column_name_and_type.name))
                {
                    ast_column_declaration->default_specifier = toColumnDefaultSpecifier(column_default->kind);
                    ast_column_declaration->setDefaultExpression(column_default->expression->clone());
                }
            }
            ast_expression_list->children.emplace_back(ast_column_declaration);
        }

        ast_columns_list->set(ast_columns_list->columns, ast_expression_list);
        create_table_query->set(create_table_query->columns_list, ast_columns_list);
    }
    return create_table_query;
}

ASTPtr parseDatabaseEngineDefinition(std::string_view definition)
{
    ParserStorage parser{ParserStorage::DATABASE_ENGINE};
    return parseQueryFromText(parser, definition);
}


void cleanupObjectDefinitionFromTemporaryFlags(ASTCreateQuery & query)
{
    query.as_database.clear();
    query.as_table.clear();
    query.if_not_exists = false;
    query.is_populate = false;
    query.is_create_empty = false;
    query.replace_view = false;
    query.replace_table = false;
    query.create_or_replace = false;

    /// For views it is necessary to save the SELECT query itself, for the rest - on the contrary
    if (!query.isView())
        query.reset(query.select);

    query.reset(query.format_ast);
    query.reset(query.out_file);
}

String readMetadataFile(std::shared_ptr<IDisk> disk, const String & file_path)
{
    /// A concurrent `ALTER` can replace the file after its size was taken and before it is opened.
    auto read_settings = getReadSettingsForMetadata();
    read_settings.remote_fs_settings.ignore_object_size = true;
    auto read_buf = disk->readFile(file_path, read_settings);
    String content;
    readStringUntilEOF(content, *read_buf);

    return content;
}

void writeMetadataFile(std::shared_ptr<IDisk> disk, const String & file_path, std::string_view content, bool fsync_metadata)
{
    auto out = disk->writeFile(file_path, content.size(), WriteMode::Rewrite, getWriteSettingsForMetadata());
    writeString(content, *out);

    out->next();
    if (fsync_metadata)
        out->sync();
    out->finalize();
    out.reset();
}

void DatabaseWithAltersOnDiskBase::alterDatabaseComment(const AlterCommand & command, ContextPtr query_context [[maybe_unused]])
{
    if (!command.comment)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unable to obtain database comment from query");

    auto component_guard = Coordination::setCurrentComponent("DatabaseWithAltersOnDiskBase::alterDatabaseComment");

    const String & new_comment = command.comment.value();

#if CLICKHOUSE_CLOUD
    if (SharedDatabaseCatalog::initialized() && SharedDatabaseCatalog::isDatabaseEngineSupported(getEngineName()))
    {
        if (!SharedDatabaseCatalog::isInitialQuery(query_context))
        {
            std::lock_guard lock{mutex};
            comment = new_comment;
            return;
        }

        /// Build the create query with the new comment, but leave the in-memory value
        /// untouched, so concurrent readers never observe an uncommitted comment.
        ASTPtr create_query;
        {
            std::lock_guard lock{mutex};
            const String old_comment = comment;
            comment = new_comment;
            try
            {
                create_query = getCreateDatabaseQueryImpl();
                if (!create_query)
                    throw Exception(ErrorCodes::THERE_IS_NO_QUERY, "Unable to show the create query of database {}", backQuoteIfNeed(database_name));
            }
            catch (...)
            {
                comment = old_comment;
                throw;
            }
            comment = old_comment;
        }

        auto version_to_wait = SharedDatabaseCatalog::instance().alterDatabase(getUUID(), create_query);
        query_context->setVersionToWaitSharedCatalog(version_to_wait);

        std::lock_guard lock{mutex};
        comment = new_comment;
        return;
    }
#endif

    std::lock_guard lock{mutex};
    const String old_comment = comment;
    comment = new_comment;
    try
    {
        const ASTPtr create_query = getCreateDatabaseQueryImpl();
        if (!create_query)
            throw Exception(ErrorCodes::THERE_IS_NO_QUERY, "Unable to show the create query of database {}", backQuoteIfNeed(database_name));
        DatabaseCatalog::instance().updateMetadataFile(database_name, create_query);
    }
    catch (...)
    {
        comment = old_comment;
        throw;
    }
}

DatabaseWithOwnTablesBase::DatabaseWithOwnTablesBase(const String & name_, const String & logger, ContextPtr context_)
    : DatabaseWithAltersOnDiskBase(name_)
    , WithContext(context_->getGlobalContext())
    , log(getLogger(logger))
{
}

void DatabaseWithOwnTablesBase::setDeferredPopulation(std::function<void(IDatabase &)> populate)
{
    std::lock_guard lock(populate_mutex);
    deferred_populate = std::move(populate);
    deferred_shadowing_candidates.clear();

    if (deferred_populate)
    {
        std::lock_guard tables_lock(mutex);
        for (const auto & [table_name, _] : tables)
            deferred_shadowing_candidates.insert(table_name);
    }

    has_deferred_population.store(deferred_populate != nullptr, std::memory_order_release);
}

bool DatabaseWithOwnTablesBase::mayShadowDeferredTable(const String & table_name) const
{
    if (!has_deferred_population.load(std::memory_order_acquire))
        return false;
    if (deferred_populate_failed.load(std::memory_order_acquire))
        return true;
    return deferred_shadowing_candidates.contains(table_name);
}

void DatabaseWithOwnTablesBase::ensurePopulated() const TSA_NO_THREAD_SAFETY_ANALYSIS
{
    if (!has_deferred_population.load(std::memory_order_acquire))
        return;

    std::unique_lock lock(populate_mutex);

    if (populating && populating_thread == std::this_thread::get_id())
        return;

    populated.wait(lock, [this]() TSA_NO_THREAD_SAFETY_ANALYSIS { return !populating; });

    if (deferred_populate_error)
        std::rethrow_exception(deferred_populate_error);

    if (!deferred_populate)
        return;

    auto populate = std::move(deferred_populate);
    deferred_populate = nullptr;
    populating = true;
    populating_thread = std::this_thread::get_id();
    lock.unlock();

    auto finish = [this](const std::exception_ptr & error)
    {
        {
            std::lock_guard finish_lock(populate_mutex);
            populating = false;
            populating_thread = {};
            deferred_populate_error = error;
            if (error)
                deferred_populate_failed.store(true, std::memory_order_release);
            else
                has_deferred_population.store(false, std::memory_order_release);
        }
        populated.notify_all();
    };

    try
    {
        /// The tables live as long as the database, not the query that first needs them.
        ServerOwnedMemoryScope not_charged_to_the_query;
        populate(const_cast<DatabaseWithOwnTablesBase &>(*this));
    }
    catch (...)
    {
        finish(std::current_exception());
        throw;
    }
    finish(nullptr);
}

Tables DatabaseWithOwnTablesBase::getAttachedTables() const
{
    std::lock_guard lock(mutex);
    return tables;
}

bool DatabaseWithOwnTablesBase::isTableExist(const String & table_name, ContextPtr) const
{
    if (!mayShadowDeferredTable(table_name))
    {
        std::lock_guard lock(mutex);
        if (tables.contains(table_name))
            return true;
    }

    ensurePopulated();
    std::lock_guard lock(mutex);
    return tables.contains(table_name);
}

StoragePtr DatabaseWithOwnTablesBase::replaceLoadedLazyTableUnlocked(Tables::iterator it) const
{
    const auto * proxy = dynamic_cast<const StorageTableProxy *>(it->second.get());
    if (!proxy)
        return it->second;
    StoragePtr loaded = proxy->getLoadedTable();
    if (!loaded)
        return it->second;

    /// The proxy is not counted like the loaded storage, e.g. `AttachedReplicatedTable` is only counted
    /// for `StorageReplicatedMergeTree`. Computed in advance, because nothing may throw once the UUID
    /// mapping has been replaced, or the two maps would disagree from then on.
    std::vector<CurrentMetrics::Metric> proxy_counters;
    std::vector<CurrentMetrics::Metric> loaded_counters;
    if (!loaded->isSystemStorage() && !DatabaseCatalog::isPredefinedDatabase(database_name))
    {
        proxy_counters = getAttachedCountersForStorage(it->second);
        loaded_counters = getAttachedCountersForStorage(loaded);
    }

    /// Replace the proxy only if nobody holds it, so that no query can be using the proxy and its own
    /// table locks while other queries use the loaded storage and its locks. Under the mutexes of the
    /// database and of the UUID mapping, nobody can obtain the proxy anew. Otherwise, keep the proxy for
    /// now and try again on the next lookup.
    ///
    /// The UUID mapping has to be updated as well: `DatabaseCatalog::getTableImpl` answers a `StorageID`
    /// that already carries a UUID straight from it, without asking the database.
    const auto uuid = it->second->getStorageID().uuid;
    if (uuid != UUIDHelpers::Nil)
    {
        if (!DatabaseCatalog::instance().replaceUnusedTableInUUIDMapping(uuid, it->second, loaded))
            return it->second;
    }
    else if (it->second.use_count() != 1)
        return it->second;

    it->second = loaded;
    for (auto metric : proxy_counters)
        CurrentMetrics::sub(metric);
    for (auto metric : loaded_counters)
        CurrentMetrics::add(metric);

    LOG_TRACE(log, "Replaced the proxy of lazily loaded table {} with the loaded {}",
              loaded->getStorageID().getNameForLogs(), loaded->getName());

    return loaded;
}

StoragePtr DatabaseWithOwnTablesBase::tryGetTable(const String & table_name, ContextPtr) const
{
    waitTableStarted(table_name);
    return tryGetTableNoWait(table_name);
}

DatabaseTablesIteratorWithFailedTables::DatabaseTablesIteratorWithFailedTables(
    DatabaseTablesIteratorPtr listed_, std::vector<std::pair<String, String>> failed_, const String & database_name_)
    : IDatabaseTablesIterator(database_name_), listed(std::move(listed_)), failed(std::move(failed_))
{
    skipListedFailedTables();
}

void DatabaseTablesIteratorWithFailedTables::next()
{
    if (listed->isValid())
    {
        if (!failed.empty())
            listed_names.insert(listed->name());
        listed->next();
    }
    else
        ++failed_pos;
    skipListedFailedTables();
}

void DatabaseTablesIteratorWithFailedTables::skipListedFailedTables()
{
    if (listed->isValid())
        return;
    while (failed_pos < failed.size() && listed_names.contains(failed[failed_pos].first))
        ++failed_pos;
}

bool DatabaseTablesIteratorWithFailedTables::isValid() const
{
    return listed->isValid() || failed_pos < failed.size();
}

const String & DatabaseTablesIteratorWithFailedTables::name() const
{
    return listed->isValid() ? listed->name() : failed[failed_pos].first;
}

const StoragePtr & DatabaseTablesIteratorWithFailedTables::table() const
{
    return listed->isValid() ? listed->table() : no_table;
}

UUID DatabaseTablesIteratorWithFailedTables::uuid() const
{
    return listed->isValid() ? listed->uuid() : UUIDHelpers::Nil;
}

String DatabaseTablesIteratorWithFailedTables::loadingError() const
{
    return listed->isValid() ? listed->loadingError() : failed[failed_pos].second;
}

DatabaseTablesIteratorPtr DatabaseWithOwnTablesBase::getTablesIterator(ContextPtr, const FilterByNameFunction & filter_by_table_name, bool /* skip_not_loaded */) const
{
    ensurePopulated();
    std::lock_guard lock(mutex);

    if (!filter_by_table_name)
    {
        for (auto it = tables.begin(); it != tables.end(); ++it)
            replaceLoadedLazyTableUnlocked(it);
        ProfileEvents::increment(ProfileEvents::DatabaseTablesEnumerated, tables.size());
        return std::make_unique<DatabaseTablesSnapshotIterator>(tables, database_name);
    }

    Tables filtered_tables;
    for (auto it = tables.begin(); it != tables.end(); ++it)
        if (filter_by_table_name(it->first))
            filtered_tables.emplace(it->first, replaceLoadedLazyTableUnlocked(it));

    ProfileEvents::increment(ProfileEvents::DatabaseTablesEnumerated, filtered_tables.size());
    return std::make_unique<DatabaseTablesSnapshotIterator>(std::move(filtered_tables), database_name);
}

DatabaseDetachedTablesSnapshotIteratorPtr DatabaseWithOwnTablesBase::getDetachedTablesIterator(
    ContextPtr, const FilterByNameFunction & filter_by_table_name, bool /* skip_not_loaded */) const
{
    ensurePopulated();
    std::lock_guard lock(mutex);
    if (!filter_by_table_name)
        return std::make_unique<DatabaseDetachedTablesSnapshotIterator>(snapshot_detached_tables);

    SnapshotDetachedTables filtered_detached_tables;
    for (const auto & [detached_table_name, snapshot] : snapshot_detached_tables)
        if (filter_by_table_name(detached_table_name))
        {
            filtered_detached_tables.emplace(detached_table_name, snapshot);
        }


    return std::make_unique<DatabaseDetachedTablesSnapshotIterator>(std::move(filtered_detached_tables));
}

bool DatabaseWithOwnTablesBase::empty() const
{
    {
        std::lock_guard lock(mutex);
        if (!tables.empty())
            return false;
    }

    ensurePopulated();
    std::lock_guard lock(mutex);
    return tables.empty();
}

StoragePtr DatabaseWithOwnTablesBase::detachTable(ContextPtr /* context_ */, const String & table_name)
{
    ensurePopulated();
    std::lock_guard lock(mutex);
    return detachTableUnlocked(table_name);
}

StoragePtr DatabaseWithOwnTablesBase::detachTableUnlocked(const String & table_name)
{
    auto it = tables.find(table_name);
    if (it == tables.end())
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table {}.{} doesn't exist",
                        backQuote(database_name), backQuote(table_name));

    auto table_storage = it->second;

    snapshot_detached_tables.emplace(
        table_name,
        SnapshotDetachedTable{
            .database = it->second->getStorageID().getDatabaseName(),
            .table = table_name,
            .uuid = it->second->getStorageID().uuid,
            .metadata_path = getObjectMetadataPath(table_name),
            .is_permanently = false});

    tables.erase(it);
    table_storage->is_detached = true;

    if (!table_storage->isSystemStorage() && !DatabaseCatalog::isPredefinedDatabase(database_name))
    {
        LOG_TEST(log, "Counting detached table {} to database {}", table_name, database_name);
        for (auto metric : getAttachedCountersForStorage(table_storage))
            CurrentMetrics::sub(metric);
    }

    auto table_id = table_storage->getStorageID();
    if (table_id.hasUUID())
    {
        chassert(database_name == DatabaseCatalog::TEMPORARY_DATABASE || getUUID() != UUIDHelpers::Nil);
        DatabaseCatalog::instance().removeUUIDMapping(table_id.uuid);
    }

    return table_storage;
}

void DatabaseWithOwnTablesBase::attachTable(ContextPtr /* context_ */, const String & table_name, const StoragePtr & table, const String &)
{
    std::lock_guard lock(mutex);
    attachTableUnlocked(table_name, table);
}

void DatabaseWithOwnTablesBase::attachTableUnlocked(const String & table_name, const StoragePtr & table)
{
    auto table_id = table->getStorageID();
    if (table_id.database_name != database_name)
        throw Exception(ErrorCodes::UNKNOWN_DATABASE, "Database was renamed to `{}`, cannot create table in `{}`",
                        database_name, table_id.database_name);

    if (table_id.hasUUID())
    {
        chassert(database_name == DatabaseCatalog::TEMPORARY_DATABASE || getUUID() != UUIDHelpers::Nil);
        DatabaseCatalog::instance().addUUIDMapping(table_id.uuid, shared_from_this(), table);
    }

    if (!tables.emplace(table_name, table).second)
    {
        if (table_id.hasUUID())
            DatabaseCatalog::instance().removeUUIDMapping(table_id.uuid);
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS, "Table {} already exists.", table_id.getFullTableName());
    }

    snapshot_detached_tables.erase(table_name);

    /// It is important to reset is_detached here since in case of RENAME in
    /// non-Atomic database the is_detached is set to true before RENAME.
    table->is_detached = false;

    if (!table->isSystemStorage() && !DatabaseCatalog::isPredefinedDatabase(database_name))
    {
        LOG_TEST(log, "Counting attached table {} to database {}", table_name, database_name);
        for (auto metric : getAttachedCountersForStorage(table))
            CurrentMetrics::add(metric);
    }
}

void DatabaseWithOwnTablesBase::shutdown()
{
    /// You can not hold a lock during shutdown.
    /// Because inside `shutdown` function tables can work with database, and mutex is not recursive.

    Tables tables_snapshot;
    {
        std::lock_guard lock(mutex);
        tables_snapshot = tables;
    }

    /// A failing table shutdown must still release the references the catalog holds (the UUID ->
    /// storage mappings): otherwise the storage stays alive until DatabaseCatalog is destroyed at
    /// process exit, after loggers and static pools are gone, which aborts. Record the first error
    /// and rethrow it once all cleanup has run.
    std::exception_ptr first_error;

    /// Prepare runs sequentially and twice. Sequentially, because tables flush into each other here
    /// (a Buffer flushes to its destination in flushAndPrepareForShutdown) and doing it in parallel
    /// could write into a table already in shutdown-prepared read-only mode and drop rows. Twice,
    /// because a destination prepared before its source (Buffer -> Buffer, name order) keeps the rows
    /// in memory, and StorageBuffer has no shutdown()/destructor flush — the second pass re-flushes
    /// them, as the old flushAndShutdown() did, before the parallel drain drops them.
    for (size_t pass = 0; pass < 2; ++pass)
        for (const auto & kv : tables_snapshot)
        {
            auto table_id = kv.second->getStorageID();
            try
            {
                fiu_do_on(FailPoints::database_catalog_throw_on_table_prepare_shutdown,
                {
                    if (!DatabaseCatalog::isPredefinedDatabase(table_id.database_name))
                        throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault while preparing to shut down table {}", table_id.getNameForLogs());
                });
                kv.second->flushAndPrepareForShutdown();
            }
            catch (...)
            {
                if (!first_error)
                    first_error = std::current_exception();
                tryLogCurrentException(log, fmt::format("Failed to prepare to shut down table {}", table_id.getNameForLogs()));
            }
        }

    /// Shutdown phase runs in parallel. IStorage::shutdown is the expensive, table-independent work
    /// (ZooKeeper sessions, interserver endpoints, background pools) and is documented safe to call
    /// concurrently. Prepare (including the re-flush) already ran above, so call shutdown() directly
    /// rather than flushAndShutdown(): the flush is done, and re-running it here in parallel could
    /// race dependent tables.
    if (!tables_snapshot.empty())
    {
        Stopwatch watch;
        const auto db_name = getDatabaseName();
        /// Tables carrying a UUID require the database to have one too (memory-backed databases
        /// like system / information_schema have neither).
        if (tables_snapshot.begin()->second->getStorageID().hasUUID())
            chassert(db_name == DatabaseCatalog::TEMPORARY_DATABASE || getUUID() != UUIDHelpers::Nil);

        /// Errors from the parallel tasks are collected here. Held in a shared_ptr so a task that
        /// somehow outlives this frame cannot dangle a reference into it.
        struct ErrorRecorder
        {
            std::mutex mutex;
            std::exception_ptr error;
            void record(std::exception_ptr e)
            {
                std::lock_guard lock(mutex);
                if (!error)
                    error = std::move(e);
            }
        };
        auto recorder = std::make_shared<ErrorRecorder>();

        /// Lazy-init for non-server binaries (client/keeper) that reach this via a Database destructor.
        auto & shared_pool = getDatabaseCatalogShutdownTablesThreadPool();
        shared_pool.initializeWithDefaultSettingsIfNotInitialized();
        ThreadPoolCallbackRunnerLocal<void> runner(shared_pool.get(), ThreadName::SHUTDOWN_TABLES);
        /// Reserve so enqueueAndKeepTrack can't fail while tracking an already-scheduled task,
        /// which would make the inline fallback run a duplicate.
        runner.reserve(tables_snapshot.size());

        for (const auto & kv : tables_snapshot)
        {
            /// Capture only owned state (shared_ptr / logger), never `this` or the stack frame.
            auto run_task = [log_ptr = log, table = kv.second, recorder]
            {
                std::optional<StorageID> table_id;
                try
                {
                    table_id = table->getStorageID();
                }
                catch (...)
                {
                    recorder->record(std::current_exception());
                    tryLogCurrentException(log_ptr, "Failed to read storage ID during shutdown");
                    return;
                }

                try
                {
                    fiu_do_on(FailPoints::database_catalog_shutdown_sleep_per_table,
                    {
                        /// Skip predefined databases so a test enabling this failpoint only slows
                        /// the user database under test.
                        if (!DatabaseCatalog::isPredefinedDatabase(table_id->database_name))
                            sleepForSeconds(1);
                    });

                    fiu_do_on(FailPoints::database_catalog_throw_on_table_shutdown,
                    {
                        if (!DatabaseCatalog::isPredefinedDatabase(table_id->database_name))
                            throw Exception(ErrorCodes::FAULT_INJECTED, "Injecting fault while shutting down table {}", table_id->getNameForLogs());
                    });
                    table->shutdown();
                }
                catch (...)
                {
                    recorder->record(std::current_exception());
                    tryLogCurrentException(log_ptr, fmt::format("Failed to shut down table {}", table_id->getNameForLogs()));
                }

                /// Release the catalog's reference even if shutdown() threw.
                if (table_id->hasUUID())
                {
                    try
                    {
                        DatabaseCatalog::instance().removeUUIDMapping(table_id->uuid);
                    }
                    catch (...)
                    {
                        recorder->record(std::current_exception());
                        tryLogCurrentException(log_ptr, fmt::format("Failed to remove UUID mapping for table {}", table_id->getNameForLogs()));
                    }
                }
            };

            try
            {
                runner.enqueueAndKeepTrack(run_task);
            }
            catch (...)
            {
                /// Scheduling failed (fault injector, pool exhausted). Run inline so this table is
                /// still shut down and its reference released. Reserve above guarantees this only
                /// happens when the task was never scheduled, so there is no duplicate.
                tryLogCurrentException(log, "Failed to schedule shutdown task, running inline");
                run_task();
            }
        }
        runner.waitForAllToFinish();

        {
            std::lock_guard lock(recorder->mutex);
            if (!first_error)
                first_error = recorder->error;
        }

        LOG_INFO(log, "Shut down {} tables in {} in {} ms",
            tables_snapshot.size(), backQuoteIfNeed(db_name), watch.elapsedMilliseconds());
    }

    {
        std::lock_guard lock(mutex);
        tables.clear();
        snapshot_detached_tables.clear();
    }

    if (first_error)
        std::rethrow_exception(first_error);
}

DatabaseWithOwnTablesBase::~DatabaseWithOwnTablesBase()
{
    try
    {
        DatabaseWithOwnTablesBase::shutdown();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

StoragePtr DatabaseWithOwnTablesBase::getTableUnlocked(const String & table_name) const
{
    auto it = tables.find(table_name);
    if (it != tables.end())
        return replaceLoadedLazyTableUnlocked(it);
    throw Exception(ErrorCodes::UNKNOWN_TABLE, "Table {}.{} doesn't exist",
                    backQuote(database_name), backQuote(table_name));
}

std::vector<std::pair<ASTPtr, StoragePtr>> DatabaseWithOwnTablesBase::getTablesForBackup(const FilterByNameFunction & filter, const ContextPtr & local_context) const
{
    std::vector<std::pair<ASTPtr, StoragePtr>> res;

    for (auto it = getTablesIterator(local_context, filter, /*skip_not_loaded=*/false); it->isValid(); it->next())
    {
        auto storage = it->table();
        if (!storage)
            continue; /// Probably the table has been just dropped.

        auto create_table_query = tryGetCreateTableQuery(it->name(), local_context);
        if (!create_table_query)
        {
            LOG_WARNING(log, "Couldn't get a create query for table {}.{}",
                        backQuoteIfNeed(getDatabaseName()), backQuoteIfNeed(it->name()));
            continue;
        }

        auto * create = create_table_query->as<ASTCreateQuery>();
        if (create->getTable() != it->name())
        {
            /// Probably the database has been just renamed. Use the older name for backup to keep the backup consistent.
            LOG_WARNING(log, "Got a create query with unexpected name {} for table {}.{}",
                        backQuoteIfNeed(create->getTable()), backQuoteIfNeed(getDatabaseName()), backQuoteIfNeed(it->name()));
            create_table_query = create_table_query->clone();
            create = create_table_query->as<ASTCreateQuery>();
            create->setTable(it->name());
        }

        storage->applyMetadataChangesToCreateQueryForBackup(create_table_query);
        res.emplace_back(create_table_query, storage);
    }

    return res;
}

void DatabaseWithOwnTablesBase::createTableRestoredFromBackup(const ASTPtr & create_table_query, ContextMutablePtr local_context, std::shared_ptr<IRestoreCoordination>, UInt64)
{
    /// Creates a table by executing a "CREATE TABLE" query.
    InterpreterCreateQuery interpreter{create_table_query, local_context};
    interpreter.setInternal(true);
    interpreter.setIsRestoreFromBackup(true);
    interpreter.execute();
}

StoragePtr DatabaseWithOwnTablesBase::tryGetTableNoWait(const String & table_name) const
{
    if (!mayShadowDeferredTable(table_name))
    {
        std::lock_guard lock(mutex);
        auto it = tables.find(table_name);
        if (it != tables.end())
            return replaceLoadedLazyTableUnlocked(it);
    }

    ensurePopulated();
    std::lock_guard lock(mutex);
    auto it = tables.find(table_name);
    if (it != tables.end())
        return replaceLoadedLazyTableUnlocked(it);
    return {};
}

}
