#include <Databases/PostgreSQL/DatabasePostgreSQL.h>

#include <Parsers/ASTIdentifier.h>

#if USE_LIBPQXX

#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/StoragePostgreSQL.h>
#include <Storages/PostgreSQL/PostgreSQLSettings.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <DataTypes/dataTypeToAST.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTDataType.h>
#include <Common/escapeForFileName.h>
#include <Common/parseRemoteDescription.h>
#include <Common/RemoteHostFilter.h>
#include <IO/WriteHelpers.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Access/SettingsConstraintsAndProfileIDs.h>
#include <Databases/PostgreSQL/fetchPostgreSQLTableStructure.h>
#include <Common/quoteString.h>
#include <Common/logger_useful.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Core/Settings.h>
#include <Core/BackgroundSchedulePool.h>
#include <filesystem>

#include <Disks/IDisk.h>
namespace fs = std::filesystem;

namespace ProfileEvents
{
    extern const Event DatabaseTablesEnumerated;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool fsync_metadata;
    extern const SettingsUInt64 glob_expansion_max_elements;
}

namespace PostgreSQLSetting
{
    extern const PostgreSQLSettingsUInt64 postgresql_connection_pool_size;
    extern const PostgreSQLSettingsUInt64 postgresql_connection_pool_wait_timeout;
    extern const PostgreSQLSettingsUInt64 postgresql_connection_pool_retries;
    extern const PostgreSQLSettingsBool postgresql_connection_pool_auto_close_connection;
    extern const PostgreSQLSettingsUInt64 postgresql_connection_attempt_timeout;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
    extern const int UNKNOWN_TABLE;
    extern const int TABLE_IS_DROPPED;
    extern const int TABLE_ALREADY_EXISTS;
    extern const int POSTGRESQL_CONNECTION_FAILURE;
    extern const int UNKNOWN_SETTING;
}

namespace
{
    /// Demote only a connection failure to the (unreachable) remote, so that anything else is not
    /// hidden. Must be called from within a catch block: it rethrows the active exception to classify it.
    /// A failed connect arrives rewrapped by `PoolWithFailover::get` as `POSTGRESQL_CONNECTION_FAILURE`,
    /// a connection dropped mid-query as a raw `pqxx::broken_connection`.
    LogsLevel toleratedConnectionFailureLogLevel()
    {
        try
        {
            throw;
        }
        catch (const pqxx::broken_connection &)
        {
            return LogsLevel::warning;
        }
        catch (const Exception & e)
        {
            return e.code() == ErrorCodes::POSTGRESQL_CONNECTION_FAILURE ? LogsLevel::warning : LogsLevel::error;
        }
        /// Ok to not report anything here: the exception stays active and the caller logs it at the
        /// level returned from here.
        catch (...)
        {
            return LogsLevel::error;
        }
    }
}

static const auto suffix = ".removed";
static const auto cleaner_reschedule_ms = 60000;
static const auto reschedule_error_multiplier = 10;

DatabasePostgreSQL::DatabasePostgreSQL(
    ContextPtr context_,
    const String & metadata_path_,
    const ASTStorage * database_engine_define_,
    const String & dbname_,
    const StoragePostgreSQL::Configuration & configuration_,
    postgres::PoolWithFailoverPtr pool_,
    bool cache_tables_,
    UUID uuid)
    : DatabaseWithAltersOnDiskBase(dbname_)
    , WithContext(context_->getGlobalContext())
    , metadata_path(metadata_path_)
    , database_engine_define(database_engine_define_->formatWithSecretsOneLine<SecretString>())
    , configuration(configuration_)
    , pool(std::move(pool_))
    , cache_tables(cache_tables_)
    , log(getLogger("DatabasePostgreSQL(" + dbname_ + ")"))
    , db_uuid(uuid)
{
    persistent = !context_->getClientInfo().is_shared_catalog_internal;
    if (persistent)
    {
        auto db_disk = getDisk();
        db_disk->createDirectories(metadata_path);
    }

    cleaner_task = getContext()->getSchedulePool()->createTask(StorageID::createEmpty(), "PostgreSQLCleanerTask", [this]{ removeOutdatedTables(); });
    cleaner_task->deactivate();
}


String DatabasePostgreSQL::getTableNameForLogs(const String & table_name) const
{
    if (configuration.schema.empty())
        return fmt::format("{}.{}", configuration.database, table_name);
    return fmt::format("{}.{}.{}", configuration.database, configuration.schema, table_name);
}


String DatabasePostgreSQL::formatTableName(const String & table_name, bool quoted) const
{
    if (configuration.schema.empty())
        return quoted ? doubleQuoteStringPostgreSQL(table_name) : table_name;
    return quoted ? fmt::format("{}.{}", doubleQuoteStringPostgreSQL(configuration.schema), doubleQuoteStringPostgreSQL(table_name))
                  : fmt::format("{}.{}", configuration.schema, table_name);
}


bool DatabasePostgreSQL::empty() const
{
    std::lock_guard lock(mutex);

    auto connection_holder = pool->get();
    auto tables_list = fetchPostgreSQLTablesList(connection_holder->get(), configuration.schema);

    for (const auto & table_name : tables_list)
        if (!detached_or_dropped.contains(table_name))
            return false;

    return true;
}


DatabaseTablesIteratorPtr DatabasePostgreSQL::getTablesIterator(ContextPtr local_context, const FilterByNameFunction & filter_by_table_name, bool /* skip_not_loaded */) const
{
    std::lock_guard lock(mutex);
    Tables tables;

    /// Do not allow to throw here, because this might be, for example, a query to system.tables.
    /// It must not fail on case of some postgres error.
    try
    {
        auto connection_holder = pool->get();
        auto table_names = fetchPostgreSQLTablesList(connection_holder->get(), configuration.schema);

        /// Apply the filter before `fetchTable`: it queries the remote structure of one table, so
        /// a query that names the tables it wants must not pay for the whole schema.
        for (const auto & table_name : table_names)
        {
            if (detached_or_dropped.contains(table_name) || (filter_by_table_name && !filter_by_table_name(table_name)))
                continue;

            /// A table whose structure cannot be fetched is skipped, but a connection failure stops the
            /// enumeration, so an unreachable server does not cost one connection attempt per table.
            try
            {
                tables[table_name] = fetchTable(table_name, local_context, true);
            }
            catch (...)
            {
                if (toleratedConnectionFailureLogLevel() == LogsLevel::warning)
                    throw;
                tryLogCurrentException(
                    __PRETTY_FUNCTION__, fmt::format("Cannot fetch structure of table {}", getTableNameForLogs(table_name)));
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__, "", toleratedConnectionFailureLogLevel());
    }

    ProfileEvents::increment(ProfileEvents::DatabaseTablesEnumerated, tables.size());
    return std::make_unique<DatabaseTablesSnapshotIterator>(tables, database_name);
}

/// Note: DatabasePostgreSQL does not own the underlying data -- it lives on the remote Postgres server.
/// dropTable() is implemented as detachTablePermanently() for this engine, so a "dropped" table
/// here is really just a locally-detached, remotely-recoverable table (same semantics as an
/// explicit DETACH TABLE PERMANENTLY). It is therefore correct for such tables to show up here
/// with is_permanently = 1, tracked via detached_or_dropped.
DatabaseDetachedTablesSnapshotIteratorPtr DatabasePostgreSQL::getDetachedTablesIterator(
    ContextPtr /* context */, const FilterByNameFunction & filter_by_table_name, bool /* skip_not_loaded */) const
{
    auto component_guard = Coordination::setCurrentComponent("DatabasePostgreSQL::getDetachedTablesIterator");
    SnapshotDetachedTables snapshot;
    std::lock_guard lock(mutex);
    for (const auto & table_name : detached_or_dropped)
    {
        if (filter_by_table_name && !filter_by_table_name(table_name))
            continue;
        SnapshotDetachedTable snapshot_table;
        snapshot_table.database = database_name;
        snapshot_table.table = table_name;
        auto db_disk = getDisk();
        fs::path table_marked_removed_path = fs::path(getMetadataPath()) / (escapeForFileName(table_name) + suffix);
        snapshot_table.is_permanently = db_disk->existsFile(table_marked_removed_path);
        snapshot.emplace(table_name, std::move(snapshot_table));
    }
    return std::make_unique<DatabaseDetachedTablesSnapshotIterator>(std::move(snapshot));
}


bool DatabasePostgreSQL::checkPostgresTable(const String & table_name) const
{
    if (table_name.contains('\'') || table_name.contains('\\'))
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "PostgreSQL table name cannot contain single quote or backslash characters, passed {}", table_name);
    }

    auto connection_holder = pool->get();
    pqxx::nontransaction tx(connection_holder->get());

    try
    {
        /// Casting table_name::regclass throws pqxx::indefined_table exception if table_name is incorrect.
        pqxx::result result = tx.exec(fmt::format(
                    "SELECT {}::regclass, tablename "
                    "FROM pg_catalog.pg_tables "
                    "WHERE schemaname != 'pg_catalog' AND {} "
                    "AND tablename = {}",
                    quoteStringPostgreSQL(formatTableName(table_name)),
                    (configuration.schema.empty() ? "schemaname != 'information_schema'" : "schemaname = " + quoteStringPostgreSQL(configuration.schema)),
                    quoteStringPostgreSQL(formatTableName(table_name))));
    }
    catch (pqxx::undefined_table const &)
    {
        return false;
    }
    catch (Exception & e)
    {
        e.addMessage("while checking postgresql table existence");
        throw;
    }

    return true;
}


bool DatabasePostgreSQL::isTableExist(const String & table_name, ContextPtr /* context */) const
{
    std::lock_guard lock(mutex);

    if (detached_or_dropped.contains(table_name))
        return false;

    return checkPostgresTable(table_name);
}


StoragePtr DatabasePostgreSQL::tryGetTable(const String & table_name, ContextPtr local_context) const
{
    std::lock_guard lock(mutex);

    if (!detached_or_dropped.contains(table_name))
        return fetchTable(table_name, local_context, false);

    return StoragePtr{};
}


StoragePtr DatabasePostgreSQL::fetchTable(const String & table_name, ContextPtr context_, bool table_checked) const
{
    if (!cache_tables || !cached_tables.contains(table_name))
    {
        if (!table_checked && !checkPostgresTable(table_name))
            return StoragePtr{};

        auto connection_holder = pool->get();
        auto columns_info = fetchPostgreSQLTableStructure(connection_holder->get(), table_name, configuration.schema).physical_columns;

        if (!columns_info)
            return StoragePtr{};

        auto storage = std::make_shared<StoragePostgreSQL>(
                StorageID(database_name, table_name), pool, TableNameOrQuery(TableNameOrQuery::Type::TABLE, table_name),
                ColumnsDescription{columns_info->columns}, ConstraintsDescription{}, String{},
                context_, configuration.schema, configuration.on_conflict);

        if (cache_tables)
        {
            LOG_TEST(log, "Cached table `{}`", table_name);
            cached_tables[table_name] = storage;
        }

        return storage;
    }

    if (table_checked || checkPostgresTable(table_name))
    {
        return cached_tables[table_name];
    }

    /// Table does not exist anymore
    cached_tables.erase(table_name);
    return StoragePtr{};
}


void DatabasePostgreSQL::attachTable(ContextPtr local_context, const String & table_name, const StoragePtr & /* storage */, const String &)
{
    auto db_disk = getDisk();
    std::lock_guard lock{mutex};

    if (!checkPostgresTable(table_name))
        throw Exception(ErrorCodes::UNKNOWN_TABLE,
                        "Cannot attach PostgreSQL table {} because it does not exist in PostgreSQL (database: {})",
                        getTableNameForLogs(table_name), database_name);

    if (!detached_or_dropped.contains(table_name))
        throw Exception(ErrorCodes::TABLE_ALREADY_EXISTS,
                        "Cannot attach PostgreSQL table {} because it already exists (database: {})",
                        getTableNameForLogs(table_name), database_name);

    /// Everything that can throw runs before the erase from `detached_or_dropped`, which is what
    /// makes the table visible, so a failed `ATTACH TABLE` stays retryable.
    if (persistent)
    {
        fs::path table_marked_as_removed = fs::path(getMetadataPath()) / (escapeForFileName(table_name) + suffix);

        /// fsync the parent directory so the `unlink` survives a power loss. Only when a
        /// marker exists: a plain (non-permanent) `DETACH` writes none, so the `unlink` is a
        /// no-op there and there is nothing to make durable.
        SyncGuardPtr dir_sync_guard;
        if (local_context->getSettingsRef()[Setting::fsync_metadata] && db_disk->existsFile(table_marked_as_removed))
            dir_sync_guard = db_disk->getDirectorySyncGuard(getMetadataPath());

        db_disk->removeFileIfExists(table_marked_as_removed);
    }

    /// The table is served as `fetchTable` builds it, with the connection pool of the database, which its tables share, not
    /// as the storage built from the definition of the query, which has a pool of its own and is not kept: the next
    /// `fetchTable` builds the table and caches it, also if a stale entry is left.
    if (cache_tables)
        cached_tables.erase(table_name);

    detached_or_dropped.erase(table_name);
}


StoragePtr DatabasePostgreSQL::detachTable(ContextPtr /* context_ */, const String & table_name)
{
    std::lock_guard lock{mutex};

    if (detached_or_dropped.contains(table_name))
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Cannot detach table {}. It is already dropped/detached", getTableNameForLogs(table_name));

    if (!checkPostgresTable(table_name))
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Cannot detach table {}, because it does not exist", getTableNameForLogs(table_name));

    if (cache_tables)
        cached_tables.erase(table_name);

    detached_or_dropped.emplace(table_name);

    /// not used anywhere (for postgres database)
    return StoragePtr{};
}


void DatabasePostgreSQL::createTable(ContextPtr local_context, const String & table_name, const StoragePtr & storage, const ASTPtr & create_query)
{
    const auto & create = create_query->as<ASTCreateQuery>();

    if (!create->attach) // STYLE_CHECK_ALLOW_ATTACH_FLAG
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "PostgreSQL database engine does not support create table");

    attachTable(local_context, table_name, storage, {});
}


void DatabasePostgreSQL::detachTablePermanently(ContextPtr local_context, const String & table_name)
{
    if (!persistent)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DETACH TABLE PERMANENTLY is not supported for non-persistent PostgreSQL database");

    auto db_disk = getDisk();
    std::lock_guard lock{mutex};

    if (!checkPostgresTable(table_name))
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Cannot detach table {} because it does not exist", getTableNameForLogs(table_name));

    if (detached_or_dropped.contains(table_name))
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} is already dropped/detached", getTableNameForLogs(table_name));

    fs::path mark_table_removed = fs::path(getMetadataPath()) / (escapeForFileName(table_name) + suffix);

    /// Insert before writing the marker and roll back on failure: inserting allocates, so doing it
    /// afterwards could throw with the marker already durable and not retryable.
    detached_or_dropped.emplace(table_name);

    try
    {
        /// fsync the parent directory so the marker survives a power loss, else the table silently
        /// re-appears on restart. The marker is an empty file, so only its directory entry matters.
        SyncGuardPtr dir_sync_guard;
        if (local_context->getSettingsRef()[Setting::fsync_metadata])
            dir_sync_guard = db_disk->getDirectorySyncGuard(getMetadataPath());

        db_disk->createFile(mark_table_removed);
    }
    catch (...)
    {
        detached_or_dropped.erase(table_name);
        throw;
    }

    if (cache_tables)
        cached_tables.erase(table_name);
}

void DatabasePostgreSQL::dropTable(ContextPtr local_context, const String & table_name, bool /* sync */)
{
    if (!persistent)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "DROP TABLE is not supported for non-persistent MySQL database");

    auto db_disk = getDisk();
    std::lock_guard lock{mutex};

    if (!checkPostgresTable(table_name))
        throw Exception(ErrorCodes::UNKNOWN_TABLE, "Cannot drop table {} because it does not exist", getTableNameForLogs(table_name));

    if (detached_or_dropped.contains(table_name))
        throw Exception(ErrorCodes::TABLE_IS_DROPPED, "Table {} is already dropped/detached", getTableNameForLogs(table_name));

    fs::path mark_table_removed = fs::path(getMetadataPath()) / (escapeForFileName(table_name) + suffix);

    /// Insert before writing the marker and roll back on failure: inserting allocates, so doing it
    /// afterwards could throw with the marker already durable and not retryable.
    detached_or_dropped.emplace(table_name);

    try
    {
        /// fsync the parent directory so the marker survives a power loss, else the table silently
        /// re-appears on restart. The marker is an empty file, so only its directory entry matters.
        SyncGuardPtr dir_sync_guard;
        if (local_context->getSettingsRef()[Setting::fsync_metadata])
            dir_sync_guard = db_disk->getDirectorySyncGuard(getMetadataPath());

        db_disk->createFile(mark_table_removed);
    }
    catch (...)
    {
        detached_or_dropped.erase(table_name);
        throw;
    }

    if (cache_tables)
        cached_tables.erase(table_name);
}


void DatabasePostgreSQL::drop(ContextPtr)
{
    if (!persistent)
        return;

    auto db_disk = getDisk();
    db_disk->removeRecursive(getMetadataPath());
}


void DatabasePostgreSQL::loadStoredObjects(ContextMutablePtr /* context */, LoadingStrictnessLevel /*mode*/)
{
    if (persistent)
    {
        auto db_disk = getDisk();
        std::lock_guard lock{mutex};
        /// Check for previously dropped tables
        for (const auto it = db_disk->iterateDirectory(getMetadataPath()); it->isValid(); it->next())
        {
            auto path = fs::path(it->path());
            if (path.filename().empty())
                path = path.parent_path();

            if (db_disk->existsFile(path) && endsWith(path.filename(), suffix))
            {
                const auto & file_name = path.filename().string();
                const auto & table_name = unescapeForFileName(file_name.substr(0, file_name.size() - strlen(suffix)));
                detached_or_dropped.emplace(table_name);
            }
        }
    }

    cleaner_task->activateAndSchedule();
}


void DatabasePostgreSQL::removeOutdatedTables()
{
    auto component_guard = Coordination::setCurrentComponent("DatabasePostgreSQL::removeOutdatedTables");
    std::lock_guard lock{mutex};

    std::set<std::string> actual_tables;
    try
    {
        auto connection_holder = pool->get();
        actual_tables = fetchPostgreSQLTablesList(connection_holder->get(), configuration.schema);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__, "", toleratedConnectionFailureLogLevel());

        /** Avoid repeated interrupting other normal routines (they acquire locks!)
          * for the case of unavailable connection, since it is possible to be
          * unsuccessful again, and the unsuccessful conn is very time-consuming:
          * connection period is exclusive and timeout is at least 2 seconds for
          * PostgreSQL.
          */
        cleaner_task->scheduleAfter(reschedule_error_multiplier * cleaner_reschedule_ms);
        return;
    }

    if (cache_tables)
    {
        /// (Tables are cached only after being accessed at least once)
        for (auto iter = cached_tables.begin(); iter != cached_tables.end();)
        {
            if (!actual_tables.contains(iter->first))
                iter = cached_tables.erase(iter);
            else
                ++iter;
        }
    }

    /// Reconcile detached_or_dropped with the live remote schema:
    /// - If a table was only ordinarily DETACH'd (no .removed marker), and the remote table
    ///   has disappeared, the entry is pruned (nothing left to ATTACH).
    /// - If a table was permanently detached (DETACH TABLE PERMANENTLY or DROP TABLE → .removed exists),
    ///   the marker and entry are preserved even if the remote table disappears. This ensures that
    ///   if a same-name table is later recreated remotely, it stays hidden in ClickHouse until
    ///   explicit ATTACH TABLE — matching the documented behavior.
    auto db_disk = getDisk();
    for (auto iter = detached_or_dropped.begin(); iter != detached_or_dropped.end();)
    {
        if (!actual_tables.contains(*iter))
        {
            const auto & table_name = *iter;
            fs::path table_marked_as_removed = fs::path(getMetadataPath()) / (escapeForFileName(table_name) + suffix);
            bool is_permanent = persistent && db_disk->existsFile(table_marked_as_removed);

            /// Only prune non-permanent detach entries when the remote table disappears.
            /// Permanent detach markers (.removed) are preserved so a recreated remote table
            /// stays hidden until explicit ATTACH TABLE.
            if (!is_permanent)
            {
                if (persistent)
                    db_disk->removeFileIfExists(table_marked_as_removed);
                iter = detached_or_dropped.erase(iter);
            }
            else
            {
                /// Permanent detach: preserve the marker and keep the table in detached_or_dropped
                ++iter;
            }
        }
        else
            ++iter;
    }

    cleaner_task->scheduleAfter(cleaner_reschedule_ms);
}


void DatabasePostgreSQL::shutdown()
{
    cleaner_task->deactivate();
}

ASTPtr DatabasePostgreSQL::getCreateDatabaseQueryImpl() const
{
    const auto & create_query = make_intrusive<ASTCreateQuery>();
    create_query->setDatabase(database_name);
    create_query->set(create_query->storage, parseDatabaseEngineDefinition(database_engine_define));
    create_query->uuid = db_uuid;

    if (!comment.empty())
        create_query->set(create_query->comment, make_intrusive<ASTLiteral>(comment));

    return create_query;
}


ASTPtr DatabasePostgreSQL::getCreateTableQueryImpl(const String & table_name, ContextPtr local_context, bool throw_on_error) const
{
    StoragePtr storage;
    {
        std::lock_guard lock{mutex};
        storage = fetchTable(table_name, local_context, false);
    }
    if (!storage)
    {
        if (throw_on_error)
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "PostgreSQL table {} does not exist", getTableNameForLogs(table_name));

        return nullptr;
    }

    auto create_table_query = make_intrusive<ASTCreateQuery>();
    auto table_storage_define = parseDatabaseEngineDefinition(database_engine_define);
    table_storage_define->as<ASTStorage>()->engine->setKind(ASTFunction::Kind::TABLE_ENGINE);
    create_table_query->set(create_table_query->storage, table_storage_define);

    auto columns_declare_list = make_intrusive<ASTColumns>();
    auto columns_expression_list = make_intrusive<ASTExpressionList>();

    columns_declare_list->set(columns_declare_list->columns, columns_expression_list);
    create_table_query->set(create_table_query->columns_list, columns_declare_list);

    /// init create query.
    auto table_id = storage->getStorageID();
    create_table_query->setTable(table_id.table_name);
    create_table_query->setDatabase(table_id.database_name);

    auto metadata_snapshot = storage->getInMemoryMetadataPtr(local_context, false);
    for (const auto & column_type_and_name : metadata_snapshot->getColumns().getOrdinary())
    {
        const auto column_declaration = make_intrusive<ASTColumnDeclaration>();
        column_declaration->name = column_type_and_name.name;
        column_declaration->setType(dataTypeToAST(column_type_and_name.type));
        columns_expression_list->children.emplace_back(column_declaration);
    }

    ASTStorage * ast_storage = table_storage_define->as<ASTStorage>();
    auto storage_engine_arguments = ast_storage->engine->arguments;

    if (storage_engine_arguments->children.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected number of arguments: {}", storage_engine_arguments->children.size());

    /// Check for named collection.
    if (typeid_cast<ASTIdentifier *>(storage_engine_arguments->children[0].get()))
    {
        storage_engine_arguments->children.push_back(makeASTOperator("equals", make_intrusive<ASTIdentifier>("table"), make_intrusive<ASTLiteral>(table_id.table_name)));
    }
    else
    {
        auto & arguments = storage_engine_arguments->children;

        /// The trailing `key = value` arguments (the TLS/SSL parameters) are accepted by the table
        /// engine as well, so keep them in the synthesized definition; otherwise re-running it would
        /// silently fall back to the libpq TLS defaults.
        size_t num_positional_arguments = arguments.size();
        while (num_positional_arguments > 0)
        {
            const auto * function = arguments[num_positional_arguments - 1]->as<ASTFunction>();
            if (!function || function->name != "equals" || !function->arguments || function->arguments->children.size() != 2
                || !function->arguments->children[0]->as<ASTIdentifier>())
                break;
            --num_positional_arguments;
        }

        /// Keep the fifth positional argument (the remote `schema`): once the table name is inserted
        /// below it lands in the table engine's own `schema` position, and dropping it would silently
        /// repoint the emitted definition at the default PostgreSQL schema. Remove the remaining
        /// positional arguments (`use_table_cache`, including the deprecated form where it is the
        /// numeric fifth argument), which the table engine does not take.
        /// Whether the fifth argument is a schema is decided by the already-parsed configuration and
        /// not by the shape of the stored AST: the database engine folds every positional argument
        /// with `evaluateConstantExpressionOrIdentifierAsLiteral`, so the schema may be stored as an
        /// arbitrary constant expression rather than a string literal. The folded value is emitted
        /// instead of the original node for the same reason.
        size_t num_positional_to_keep = 4;
        if (num_positional_arguments > 4 && !configuration.schema.empty())
        {
            arguments[4] = make_intrusive<ASTLiteral>(configuration.schema);
            num_positional_to_keep = 5;
        }
        if (num_positional_arguments > num_positional_to_keep)
            arguments.erase(arguments.begin() + num_positional_to_keep, arguments.begin() + num_positional_arguments);

        /// Add table_name to engine arguments.
        if (num_positional_arguments >= 2)
            arguments.insert(arguments.begin() + 2, make_intrusive<ASTLiteral>(table_id.table_name));
    }

    return create_table_query;
}


namespace
{

/// Checks the `SETTINGS` clause of a definition that a user gives against the constraints of the user: its values, which are
/// settings of the engine, not query settings that `applySettingsFromQuery` checks, as a `SET` would check them, and the value
/// that a setting reset with `name = DEFAULT` gets, the default of the engine instead of the value of the session, unless the
/// named collection sets it. If `named_collection` is known without its keys, `get_named_collection_with_keys` returns it with them:
/// it is called only if the default of the engine violates the constraints, so that the answer depends on the keys.
void checkSettingsOfDefinition(
    const ASTStorage & engine_define,
    const NamedCollection * named_collection,
    const ContextPtr & context,
    const std::function<NamedCollectionPtr()> & get_named_collection_with_keys = {})
{
    const auto * settings = engine_define.settings;
    if (!settings)
        return;

    const auto & query_settings = context->getSettingsRef();

    /// A name that is neither a setting of the engine nor a query setting is no setting at all, as `checkStorageSettingNames`
    /// decides for a table. `InterpreterSetQuery::applySettingsFromQuery` has moved the query settings out of the clause, and
    /// an unknown name in `changes` is rejected when they are applied, but `name = DEFAULT` and `param_x = ...` are not applied.
    const auto check_name = [&](std::string_view name)
    {
        if (!PostgreSQLSettings::hasBuiltin(name) && !query_settings.has(name))
            throw Exception(ErrorCodes::UNKNOWN_SETTING, "Unknown setting '{}': for database engine PostgreSQL", name);
    };
    for (const auto & name : settings->default_settings)
        check_name(name);
    for (const auto & parameter : settings->query_parameters)
        check_name(QUERY_PARAMETER_NAME_PREFIX + parameter.first);

    const auto constraints = context->getSettingsConstraintsAndCurrentProfiles();
    query_settings.checkShorthandChanges(settings->changes);
    /// The overload for constant changes, because the other one removes a change equal to the current setting, which the
    /// definition keeps.
    constraints->constraints.check(query_settings, std::as_const(settings->changes), SettingSource::QUERY);

    const PostgreSQLSettings engine_defaults;
    for (const auto & name : settings->default_settings)
    {
        if (!PostgreSQLSettings::hasBuiltin(name) || (named_collection && named_collection->has(name)))
            continue;

        const SettingChange change{name, engine_defaults.get(name)};
        if (named_collection && get_named_collection_with_keys)
        {
            SettingsChanges allowed_changes{change};
            constraints->constraints.clampRejectingInvalidChanges(query_settings, allowed_changes, SettingSource::QUERY);
            const bool is_allowed = allowed_changes.size() == 1 && allowed_changes.front().value == change.value;
            if (!is_allowed)
            {
                const auto named_collection_with_keys = get_named_collection_with_keys();
                if (named_collection_with_keys && named_collection_with_keys->has(name))
                    continue;
            }
        }
        constraints->constraints.check(query_settings, change, SettingSource::QUERY);
    }
}

/// Replaces a computed key of an override of the named collection, such as `if(currentUser() = '...', 'schema', 'host')`, with the
/// key that it is checked as, in a definition that a user gives. Otherwise the stored or dispatched definition would have the
/// expression, which could become another key with another context: on the workers of `ON CLUSTER`, at the startup of the
/// server, or on a short `ATTACH DATABASE` by another user.
void replaceComputedOverrideKeys(ASTs & engine_args, const ContextPtr & context)
{
    if (engine_args.empty() || !engine_args[0]->as<ASTIdentifier>())
        return;
    for (size_t i = 1; i < engine_args.size(); ++i)
    {
        auto * function = engine_args[i]->as<ASTFunction>();
        if (!function || function->name != "equals" || !function->arguments || function->arguments->children.size() != 2)
            continue;
        auto & key = function->arguments->children[0];
        if (!key->as<ASTIdentifier>() && !key->as<ASTLiteral>())
            key = evaluateConstantExpressionOrIdentifierAsLiteral(key, context);
    }
}

/// The checks of a definition that need the user, before `CREATE DATABASE ... ON CLUSTER` is dispatched: the access to the named
/// collection, the override of its keys by the engine arguments and by the `SETTINGS` clause (`NOT OVERRIDABLE`,
/// `SHOW NAMED COLLECTIONS SECRETS`), and the constraints. A definition without a `SETTINGS` clause is checked too, as the
/// creator checks it.
void checkDefinition(
    ASTStorage & engine_define,
    const ContextPtr & context,
    const GetNamedCollectionFn & get_named_collection,
    const GetNamedCollectionFn & get_named_collection_with_keys)
{
    if (!engine_define.engine || !engine_define.engine->arguments)
        return;
    auto & engine_args = engine_define.engine->arguments->children;
    replaceComputedOverrideKeys(engine_args, context);

    const auto named_collection = tryGetNamedCollectionWithOverrides(
        engine_args, context, mysqlPostgreSQLSecretArguments(3), /*throw_unknown_collection=*/ true, /*complex_args=*/ nullptr,
        /*dependent_table_id=*/ nullptr, engine_define.settings, /*is_replayed_definition=*/ false, get_named_collection);

    std::function<NamedCollectionPtr()> get_with_keys;
    if (named_collection && get_named_collection_with_keys)
        get_with_keys = [&] { return get_named_collection_with_keys(*getNamedCollectionName(engine_args)); };
    checkSettingsOfDefinition(engine_define, named_collection.get(), context, get_with_keys);
}

}

void registerDatabasePostgreSQL(DatabaseFactory & factory);
void registerDatabasePostgreSQL(DatabaseFactory & factory)
{
    auto create_fn = [](const DatabaseFactory::Arguments & args)
    {
        auto * engine_define = args.create_query.storage;
        const ASTFunction * engine = engine_define->engine;

        if (!engine->arguments)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Engine `PostgreSQL` must have arguments");

        ASTs & engine_args = engine->arguments->children;
        const String & engine_name = engine_define->engine->name;

        auto use_table_cache = false;
        StoragePostgreSQL::Configuration configuration;

        /// Precedence, as for the table engine: the SETTINGS clause, the named collection, the session; a new database stores
        /// the values from the session that differ from the server's.
        PostgreSQLSettings postgresql_settings;

        /// The server's own replay of stored metadata, see the check of the hosts below.
        const bool is_internal_metadata_replay = args.is_metadata_replay && expectsExistingState(args.mode);
        /// A definition the user gives is held to the user's constraints, not one the server stored itself.
        const bool is_stored_definition = is_internal_metadata_replay || isLoadingFromExistingMetadata(args.mode)
            || args.create_query.attach_short_syntax;

        if (!is_stored_definition)
            replaceComputedOverrideKeys(engine_args, args.context);

        /// The SETTINGS clause overrides the collection like its key-value arguments do, so it is checked the same way, when
        /// the definition is given: a stored definition was checked when it was written, and a key that the collection marks
        /// `NOT OVERRIDABLE` later must not make the database fail to load, also at the startup of the server.
        auto named_collection = tryGetNamedCollectionWithOverrides(
            engine_args, args.context, mysqlPostgreSQLSecretArguments(3), /*throw_unknown_collection=*/ true, /*complex_args=*/ nullptr,
            /*dependent_table_id=*/ nullptr, is_stored_definition ? nullptr : engine_define->settings);
        if (named_collection)
        {
            configuration = StoragePostgreSQL::processNamedCollectionResult(
                *named_collection, &postgresql_settings, args.context,
                globCaller(fmt::format("Database engine '{}'", engine_name)), /*require_table=*/ false);
            use_table_cache = named_collection->getOrDefault<bool>("use_table_cache", false);
        }
        else
        {
            /// The TLS/SSL parameters are trailing `key = value` arguments; the copy keeps them in
            /// the stored `CREATE DATABASE` query, where they are masked when it is formatted.
            ASTs positional_arguments = engine_args;
            configuration.ssl = StoragePostgreSQL::extractSSLParamsFromArguments(positional_arguments, args.context);

            if (positional_arguments.size() < 4 || positional_arguments.size() > 6)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "PostgreSQL Database require `host:port`, `database_name`, `username`, `password`"
                                "[, `schema` = "", `use_table_cache` = 0] "
                                "(optionally followed by sslmode = '...', sslrootcert_pem = '...', "
                                "sslcert_pem = '...', sslkey_pem = '...')");

            for (auto & positional_argument : positional_arguments)
                positional_argument = evaluateConstantExpressionOrIdentifierAsLiteral(positional_argument, args.context);

            const auto & host_port = safeGetLiteralValue<String>(positional_arguments[0], engine_name);
            size_t max_addresses = args.context->getSettingsRef()[Setting::glob_expansion_max_elements];

            configuration.addresses = parseRemoteDescriptionForExternalDatabase(
                host_port, max_addresses, 5432, globCaller(fmt::format("Database engine '{}'", engine_name)));
            configuration.database = safeGetLiteralValue<String>(positional_arguments[1], engine_name);
            configuration.username = safeGetLiteralValue<String>(positional_arguments[2], engine_name);
            configuration.password = safeGetLiteralValue<String>(positional_arguments[3], engine_name);

            bool is_deprecated_syntax = false;
            if (positional_arguments.size() >= 5)
            {
                auto arg_value = positional_arguments[4]->as<ASTLiteral>()->value;
                if (arg_value.getType() == Field::Types::Which::String)
                {
                    configuration.schema = safeGetLiteralValue<String>(positional_arguments[4], engine_name);
                }
                else
                {
                    use_table_cache = safeGetLiteralValue<UInt8>(positional_arguments[4], engine_name);
                    LOG_WARNING(getLogger("DatabaseFactory"), "A deprecated syntax of PostgreSQL database engine is used");
                    is_deprecated_syntax = true;
                }
            }

            if (!is_deprecated_syntax && positional_arguments.size() >= 6)
                use_table_cache = safeGetLiteralValue<UInt8>(positional_arguments[5], engine_name);
        }

        /// Enforce the server's outbound-host policy, exactly like the table engine and the table
        /// function do in `StoragePostgreSQL::getConfiguration`: a user must not be able to reach a
        /// host through the database engine that `remote_url_allow_hosts` forbids elsewhere.
        /// Skip it only for the server's own replay of stored metadata (the same distinction
        /// `DatabaseDataLake` uses): startup rebuilds every database from persisted metadata with
        /// an ATTACH query and `loadMetadata` aborts on the first exception, so enforcing the policy
        /// there would turn one database created before the whitelist was tightened into a server
        /// that cannot boot. The loader flag, not `internal`, is the discriminator: wrappers such as
        /// `PARALLEL WITH` run user statements as internal ones, and a user-issued `ATTACH DATABASE`
        /// is not a replay and stays fail-closed, otherwise it would be a direct bypass of the policy.
        if (!is_internal_metadata_replay)
        {
            for (const auto & address : configuration.addresses)
                args.context->getRemoteHostFilter().checkHostAndPort(address.first, toString(address.second));
        }

        if (!is_stored_definition)
            checkSettingsOfDefinition(*engine_define, named_collection.get(), args.context);
        postgresql_settings.loadFromQuery(*engine_define);

        /// Only a definition that is written now stores the values: not one read from the metadata file, not on `RESTORE`,
        /// which rejects a database whose definition differs from the one in the backup, and not a full `ATTACH DATABASE` of a
        /// detached database, whose metadata file `InterpreterCreateQuery::createDatabase` keeps instead of writing the
        /// definition, so the values would be shown but not stored.
        const bool keeps_metadata_file = expectsExistingState(args.mode)
            && args.context->getDatabaseDisk()->existsFile(DatabaseCatalog::getMetadataFilePath(args.database_name));
        const bool is_new_definition = !is_stored_definition && !args.is_restore_from_backup && !keeps_metadata_file;
        postgresql_settings.loadFromQueryContext(*args.context, engine_define->settings, is_new_definition ? engine_define : nullptr);

        if (!postgresql_settings[PostgreSQLSetting::postgresql_connection_pool_size])
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "postgresql_connection_pool_size cannot be zero.");

        auto pool = std::make_shared<postgres::PoolWithFailover>(
            configuration,
            postgresql_settings[PostgreSQLSetting::postgresql_connection_pool_size],
            postgresql_settings[PostgreSQLSetting::postgresql_connection_pool_wait_timeout],
            postgresql_settings[PostgreSQLSetting::postgresql_connection_pool_retries],
            postgresql_settings[PostgreSQLSetting::postgresql_connection_pool_auto_close_connection],
            postgresql_settings[PostgreSQLSetting::postgresql_connection_attempt_timeout]);

        return std::make_shared<DatabasePostgreSQL>(
            args.context,
            args.metadata_path,
            engine_define,
            args.database_name,
            configuration,
            pool,
            use_table_cache,
            args.uuid);
    };
    factory.registerDatabase("PostgreSQL", create_fn, mysqlPostgreSQLSecretArguments(3), {
        .supports_arguments = true,
        .supports_settings = true,
        .is_external = true,
        .source_access_type = AccessTypeObjects::Source::POSTGRES,
        .named_collection_argument = true,
        .has_builtin_setting_fn = PostgreSQLSettings::hasBuiltin,
        .check_definition_fn = checkDefinition,
    }, Documentation{
        .description = R"DOCS_MD(
Allows to connect to databases on a remote [PostgreSQL](https://www.postgresql.org) server. Supports read and write operations (`SELECT` and `INSERT` queries) to exchange data between ClickHouse and PostgreSQL.

Gives the real-time access to table list and table structure from remote PostgreSQL with the help of `SHOW TABLES` and `DESCRIBE TABLE` queries.

Supports table structure modifications (`ALTER TABLE ... ADD|DROP COLUMN`). If `use_table_cache` parameter (see the Engine Parameters below) is set to `1`, the table structure is cached and not checked for being modified, but can be updated with `DETACH` and `ATTACH` queries.

## Creating a database {#creating-a-database}

```sql
CREATE DATABASE test_database
ENGINE = PostgreSQL('host:port', 'database', 'user', 'password'[, `schema`, `use_table_cache`]);
```

**Engine Parameters**

- `host:port` — PostgreSQL server address.
- `database` — Remote database name.
- `user` — PostgreSQL user.
- `password` — User password.
- `schema` — PostgreSQL schema.
- `use_table_cache` —  Defines if the database table structure is cached or not. Optional. Default value: `0`.

TLS/SSL parameters are forwarded to `libpq` and can be supplied through a [named collection](/concepts/features/configuration/server-config/named-collections) or as trailing key-value arguments: `sslmode` (`disable`, `allow`, `prefer`, `require`, `verify-ca` or `verify-full`), and the certificates and the key in one of two forms. `sslrootcert` (CA certificate), `sslcert` (client certificate) and `sslkey` (client private key) are paths to server-local files, accepted only from a named collection defined in the server configuration file. `sslrootcert_pem`, `sslcert_pem` and `sslkey_pem` accept the literal contents of the corresponding file instead, can be specified from SQL (for example, `ENGINE = PostgreSQL('host:port', 'database', 'user', 'password', sslmode = 'verify-full', sslrootcert_pem = '...')`), and are masked in logs and `SHOW` queries like a password. When unset, `libpq` defaults apply (`sslmode=prefer`). Unless both a client certificate (`sslcert` or `sslcert_pem`) and a client key (`sslkey` or `sslkey_pem`) are configured, ClickHouse sends `sslcertmode=disable`, so `libpq` does not authenticate with the service account's ambient default certificate or key (`~/.postgresql/postgresql.{crt,key}`).

## Settings {#settings}

The connection pool of the database, which its tables share, can be configured with a `SETTINGS` clause, using the settings of the [`PostgreSQL` table engine](/reference/engines/table-engines/integrations/postgresql#settings): `postgresql_connection_pool_size`, `postgresql_connection_pool_wait_timeout`, `postgresql_connection_pool_retries`, `postgresql_connection_pool_auto_close_connection` and `postgresql_connection_attempt_timeout`.

```sql
CREATE DATABASE test_database
ENGINE = PostgreSQL('host:port', 'database', 'user', 'password')
SETTINGS postgresql_connection_pool_size = 32;
```

The `SETTINGS` clause takes precedence over a named collection, unless the collection marks the setting `NOT OVERRIDABLE`. A setting set by neither defaults to the corresponding query-level `postgresql_*` setting; a new database (not one restored from a backup) stores the values it takes this way that differ from the server's in its `SETTINGS`, so it keeps them after a restart. A stored value keeps applying if the named collection later marks the key `NOT OVERRIDABLE`. A setting reset with `name = DEFAULT` is not taken from the query-level setting.

<a id="data_types-support"></a>
## Data types support {#data-types-support}

| PostgreSQL       | ClickHouse                                                   |
|------------------|--------------------------------------------------------------|
| DATE             | [Date](/reference/data-types/date)               |
| TIMESTAMP        | [DateTime](/reference/data-types/datetime)       |
| REAL             | [Float32](/reference/data-types/float)           |
| DOUBLE           | [Float64](/reference/data-types/float)           |
| DECIMAL, NUMERIC | [Decimal](/reference/data-types/decimal) (see note below) |
| SMALLINT         | [Int16](/reference/data-types/int-uint)          |
| INTEGER          | [Int32](/reference/data-types/int-uint)          |
| BIGINT           | [Int64](/reference/data-types/int-uint)          |
| SERIAL           | [UInt32](/reference/data-types/int-uint)         |
| BIGSERIAL        | [UInt64](/reference/data-types/int-uint)         |
| TEXT, CHAR       | [String](/reference/data-types/string)           |
| INTEGER          | Nullable([Int32](/reference/data-types/int-uint))|
| ARRAY            | [Array](/reference/data-types/array)             |

<Note>
PostgreSQL `numeric(p, 0)` with a precision `p` greater than 76 (the maximum supported by `Decimal256`) — for example `numeric(78, 0)`, commonly used to store 256-bit integers — is mapped to [`Int256`](/reference/data-types/int-uint) instead of `Decimal`. Values that do not fit into the `Int256` range are rejected with an error.
</Note>

## Examples of use {#examples-of-use}

Database in ClickHouse, exchanging data with the PostgreSQL server:

```sql
CREATE DATABASE test_database
ENGINE = PostgreSQL('postgres1:5432', 'test_database', 'postgres', 'mysecretpassword', 'schema_name',1);
```

```sql
SHOW DATABASES;
```

```text
┌─name──────────┐
│ default       │
│ test_database │
│ system        │
└───────────────┘
```

```sql
SHOW TABLES FROM test_database;
```

```text
┌─name───────┐
│ test_table │
└────────────┘
```

Reading data from the PostgreSQL table:

```sql
SELECT * FROM test_database.test_table;
```

```text
┌─id─┬─value─┐
│  1 │     2 │
└────┴───────┘
```

Writing data to the PostgreSQL table:

```sql
INSERT INTO test_database.test_table VALUES (3,4);
SELECT * FROM test_database.test_table;
```

```text
┌─int_id─┬─value─┐
│      1 │     2 │
│      3 │     4 │
└────────┴───────┘
```

Consider the table structure was modified in PostgreSQL:

```sql
postgre> ALTER TABLE test_table ADD COLUMN data Text
```

As the `use_table_cache` parameter was set to `1` when the database was created, the table structure in ClickHouse was cached and therefore not modified:

```sql
DESCRIBE TABLE test_database.test_table;
```
```text
┌─name───┬─type──────────────┐
│ id     │ Nullable(Integer) │
│ value  │ Nullable(Integer) │
└────────┴───────────────────┘
```

After detaching the table and attaching it again, the structure was updated:

```sql
DETACH TABLE test_database.test_table;
ATTACH TABLE test_database.test_table;
DESCRIBE TABLE test_database.test_table;
```
```text
┌─name───┬─type──────────────┐
│ id     │ Nullable(Integer) │
│ value  │ Nullable(Integer) │
│ data   │ Nullable(String)  │
└────────┴───────────────────┘
```

## Related content {#related-content}

- Blog: [ClickHouse and PostgreSQL - a match made in data heaven - part 1](https://clickhouse.com/blog/migrating-data-between-clickhouse-postgres)
- Blog: [ClickHouse and PostgreSQL - a Match Made in Data Heaven - part 2](https://clickhouse.com/blog/migrating-data-between-clickhouse-postgres-part-2)
)DOCS_MD",
        .syntax = "ENGINE = PostgreSQL('host:port', 'database', 'user', 'password'[, schema, use_table_cache])",
        .related = {"MaterializedPostgreSQL", "MySQL"}});
}
}

#endif
