#include <Databases/MySQL/DatabaseMaterializedMySQL.h>

#if USE_MYSQL

#include <Common/AsyncLoader.h>
#include <Common/PoolId.h>
#include <Common/RemoteHostFilter.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>
#include <Common/parseAddress.h>
#include <Common/parseRemoteDescription.h>
#include <Core/Settings.h>
#include <Databases/DatabaseFactory.h>
#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <Access/EnabledRowPolicies.h>
#include <Interpreters/Context.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTTableOverrides.h>
#include <Storages/MySQL/MaterializedMySQLSettings.h>
#include <Storages/MySQL/MySQLSettings.h>
#include <Storages/MySQL/StorageMaterializedMySQL.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/StorageMySQL.h>
#include <Storages/checkAndGetLiteralArgument.h>

#include <Poco/String.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_BACKUP_TABLE;
    extern const int CANNOT_GET_CREATE_TABLE_QUERY;
    extern const int NOT_IMPLEMENTED;
    extern const int QUERY_NOT_ALLOWED;
}

namespace MaterializedMySQLSetting
{
    extern const MaterializedMySQLSettingsString materialized_mysql_tables_list;
    extern const MaterializedMySQLSettingsString materialized_mysql_exclude_tables_list;
}

namespace
{

/// The prefix of the tables into which the tables of MySQL are read before they take their places:
/// such tables are not shown to the queries.
constexpr std::string_view temporary_table_prefix = ".tmp_mysql_snapshot.";

}

DatabaseMaterializedMySQL::DatabaseMaterializedMySQL(
    ContextPtr context_,
    const String & database_name_,
    const String & metadata_path_,
    UUID uuid_,
    const MySQLReplication::ConnectionParameters & connection_parameters_,
    std::unique_ptr<MaterializedMySQLSettings> settings_,
    ASTPtr table_overrides_)
    : DatabaseAtomic(database_name_, metadata_path_, uuid_, "DatabaseMaterializedMySQL (" + database_name_ + ")", context_)
    , connection_parameters(connection_parameters_)
    , settings(std::move(settings_))
    , table_overrides(std::move(table_overrides_))
{
}

DatabaseMaterializedMySQL::~DatabaseMaterializedMySQL() = default;

std::shared_ptr<MySQLReplicationHandler> DatabaseMaterializedMySQL::getHandler() const
{
    std::lock_guard lock(handler_mutex);
    return handler;
}

std::shared_ptr<MySQLReplicationHandler> DatabaseMaterializedMySQL::getStartedHandler() const
{
    /// After the server has started, the replication is started in the background: a query about it waits for that.
    waitDatabaseStarted();

    auto current_handler = getHandler();
    if (!current_handler)
        throw Exception(ErrorCodes::QUERY_NOT_ALLOWED, "The replication of the database {} is not started", getDatabaseName());
    return current_handler;
}

LoadTaskPtr DatabaseMaterializedMySQL::startupDatabaseAsync(AsyncLoader & async_loader, LoadJobSet startup_after, LoadingStrictnessLevel mode)
{
    auto base = DatabaseAtomic::startupDatabaseAsync(async_loader, std::move(startup_after), mode);
    auto job = makeLoadJob(
        base->goals(),
        TablesLoaderBackgroundStartupPoolId,
        fmt::format("startup MaterializedMySQL database {}", getDatabaseName()),
        [this] (AsyncLoader &, const LoadJobPtr &)
        {
            std::lock_guard lock(handler_mutex);
            if (replication_stopped || handler)
                return;
            handler = std::make_shared<MySQLReplicationHandler>(*this, connection_parameters, *settings, table_overrides, getContext());
            handler->startup();
        });

    std::lock_guard lock(handler_mutex);
    startup_replication_task = makeLoadTask(async_loader, {job});
    return startup_replication_task;
}

void DatabaseMaterializedMySQL::waitDatabaseStarted() const
{
    LoadTaskPtr task;
    {
        std::lock_guard lock(handler_mutex);
        task = startup_replication_task;
    }
    if (task)
        waitLoad(currentPoolOr(TablesLoaderForegroundPoolId), task);
}

void DatabaseMaterializedMySQL::stopLoading()
{
    LoadTaskPtr task;
    {
        std::lock_guard lock(handler_mutex);
        task.swap(startup_replication_task);
    }
    task.reset();
    DatabaseAtomic::stopLoading();
}

bool DatabaseMaterializedMySQL::isHiddenTable(const String & table_name, const ContextPtr & local_context)
{
    /// The code of the database itself asks with the global context (whether a table which is being created exists).
    return table_name.starts_with(temporary_table_prefix) && !local_context->isInternalQuery() && !local_context->isGlobalContext();
}

bool DatabaseMaterializedMySQL::isTableExist(const String & name, ContextPtr local_context) const
{
    return !isHiddenTable(name, local_context) && DatabaseAtomic::isTableExist(name, local_context);
}

StoragePtr DatabaseMaterializedMySQL::tryGetTable(const String & name, ContextPtr local_context) const
{
    auto table = DatabaseAtomic::tryGetTable(name, local_context);
    return getTableForRead(name, table, local_context);
}

DatabaseTablesIteratorPtr DatabaseMaterializedMySQL::getTablesIterator(
    ContextPtr local_context, const FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const
{
    auto filter = [filter_by_table_name, local_context](const String & name)
    {
        return !isHiddenTable(name, local_context) && (!filter_by_table_name || filter_by_table_name(name));
    };
    return DatabaseAtomic::getTablesIterator(local_context, filter, skip_not_loaded);
}

StoragePtr DatabaseMaterializedMySQL::getTableForRead(const String & table_name, const StoragePtr & table, ContextPtr local_context) const
{
    /// The replication, the merges, the backups and so on work with the tables themselves.
    if (!table || local_context->isInternalQuery())
        return table;

    if (isHiddenTable(table_name, local_context))
        return nullptr;

    return std::make_shared<StorageMaterializedMySQL>(table);
}

ASTPtr DatabaseMaterializedMySQL::getCreateTableQueryImpl(const String & table_name, ContextPtr local_context, bool throw_on_error) const
{
    if (isHiddenTable(table_name, local_context))
    {
        if (throw_on_error)
            throw Exception(ErrorCodes::CANNOT_GET_CREATE_TABLE_QUERY, "Table {} doesn't exist", backQuote(table_name));
        return nullptr;
    }
    return DatabaseAtomic::getCreateTableQueryImpl(table_name, local_context, throw_on_error);
}

void DatabaseMaterializedMySQL::createTable(ContextPtr local_context, const String & table_name, const StoragePtr & table, const ASTPtr & query)
{
    if (!local_context->isInternalQuery())
        throw Exception(ErrorCodes::QUERY_NOT_ALLOWED,
            "The tables of the database {} are the tables of the database {} of MySQL: a table appears when it is created there",
            getDatabaseName(), connection_parameters.database);

    checkTableIsNotDetachedPermanently(table_name);
    DatabaseAtomic::createTable(local_context, table_name, table, query);
}

void DatabaseMaterializedMySQL::checkTableIsNotDetachedPermanently(const String & table_name) const
{
    /// The thread of the replication creates and renames the tables, and it could decide to do it before a query
    /// has detached the table permanently. This method is called under the lock of the name of the table, which
    /// the query holds as well: if the query was first, the table does not appear again.
    auto current_handler = getHandler();
    if (current_handler && current_handler->isTableRemoved(table_name))
        throw Exception(ErrorCodes::ABORTED,
            "The table {}.{} is detached permanently: it is not replicated anymore",
            backQuote(getDatabaseName()), backQuote(table_name));
}

void DatabaseMaterializedMySQL::dropTable(ContextPtr local_context, const String & table_name, bool sync)
{
    bool allowed = local_context->isInternalQuery();
    if (!allowed)
    {
        /// When the database is dropped, the replication is stopped first, and then the tables are dropped.
        std::lock_guard lock(handler_mutex);
        allowed = replication_stopped;
    }

    if (!allowed)
        throw Exception(ErrorCodes::QUERY_NOT_ALLOWED,
            "The table {}.{} is a replica of a table of MySQL: it is dropped when the table of MySQL is. "
            "To stop the replication of the table and to remove it, run `DETACH TABLE {}.{} PERMANENTLY`",
            backQuote(getDatabaseName()), backQuote(table_name), backQuote(getDatabaseName()), backQuote(table_name));

    DatabaseAtomic::dropTable(local_context, table_name, sync);
}

StoragePtr DatabaseMaterializedMySQL::detachTable(ContextPtr local_context, const String & table_name)
{
    if (!local_context->isInternalQuery())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "A table of the database {} cannot be detached for a while. "
            "To stop the replication of the table and to remove it, run `DETACH TABLE {}.{} PERMANENTLY`",
            getDatabaseName(), backQuote(getDatabaseName()), backQuote(table_name));

    return DatabaseAtomic::detachTable(local_context, table_name);
}

void DatabaseMaterializedMySQL::detachTablePermanently(ContextPtr local_context, const String & table_name)
{
    auto current_handler = getStartedHandler();

    /// The list is saved first: if the server stops in the middle, the table is removed when the replication starts.
    {
        std::lock_guard lock(settings_mutex);

        NameSet exclude = parseMaterializedMySQLTablesList((*settings)[MaterializedMySQLSetting::materialized_mysql_exclude_tables_list]);
        exclude.insert(table_name);

        SettingsChanges changes;
        changes.emplace_back("materialized_mysql_exclude_tables_list", formatMaterializedMySQLTablesList(exclude));
        DatabaseOnDisk::modifySettingsMetadata(changes, local_context);
        settings->applyChange(changes.front());
    }

    /// This query holds the lock of the name of the table. The thread of the replication can be waiting for that lock
    /// right now, to change the table as MySQL tells, so nothing here waits for the thread: it is told that the table
    /// is not replicated anymore, and the table is dropped by this query.
    current_handler->removeTable(table_name);
    current_handler->dropRemovedTable(table_name);
}

void DatabaseMaterializedMySQL::renameTable(
    ContextPtr local_context, const String & table_name, IDatabase & to_database, const String & to_table_name, bool exchange, bool dictionary)
{
    if (!local_context->isInternalQuery())
        throw Exception(ErrorCodes::QUERY_NOT_ALLOWED,
            "The table {}.{} is a replica of a table of MySQL: it is renamed when the table of MySQL is",
            backQuote(getDatabaseName()), backQuote(table_name));

    if (&to_database == this)
        checkTableIsNotDetachedPermanently(to_table_name);
    DatabaseAtomic::renameTable(local_context, table_name, to_database, to_table_name, exchange, dictionary);
}

std::vector<std::pair<ASTPtr, StoragePtr>>
DatabaseMaterializedMySQL::getTablesForBackup(const FilterByNameFunction & filter, const ContextPtr & local_context) const
{
    /// The tables which are taken are the ones which exist in ClickHouse at the moment. A table which is being read
    /// from MySQL does not exist yet or has the data of the time before it was started to be read again, a table
    /// whose replication has stopped has the data of the time when it has stopped, and a table which cannot be
    /// replicated does not exist: a backup with them, or without them, would look like a backup of the database of
    /// MySQL while it is not one.
    const auto info = getReplicationInfo();
    if (!info.tables_are_known)
        throw Exception(ErrorCodes::CANNOT_BACKUP_TABLE,
            "Cannot back up the database {}: its replication has not started yet, so it is not known "
            "whether its tables have what the tables of MySQL have. Repeat the backup later",
            backQuote(getDatabaseName()));

    for (const auto & table : info.tables)
    {
        if (filter && !filter(table.name))
            continue;

        if (table.status == "snapshot")
            throw Exception(ErrorCodes::CANNOT_BACKUP_TABLE,
                "Cannot back up the table {}.{}: it is being read from MySQL, so it does not exist yet or does not have "
                "what the table of MySQL has. Repeat the backup when it is read (see `system.materialized_mysql_tables`)",
                backQuote(getDatabaseName()), backQuote(table.name));

        if (table.status == "broken")
            throw Exception(ErrorCodes::CANNOT_BACKUP_TABLE,
                "Cannot back up the table {}.{}: its replication has stopped, so it does not have what the table of MySQL "
                "has (the reason is in the `system.materialized_mysql_tables` table). `SYSTEM RESTART REPLICA {}.{}` reads "
                "the table from MySQL again; to back up the database without the table, add `EXCEPT TABLES {}.{}` to the query",
                backQuote(getDatabaseName()), backQuote(table.name),
                backQuote(getDatabaseName()), backQuote(table.name), backQuote(getDatabaseName()), backQuote(table.name));

        /// A table which cannot be replicated has no table in ClickHouse: the backup would be without it as if MySQL
        /// did not have it.
        if (table.status == "skipped")
            throw Exception(ErrorCodes::CANNOT_BACKUP_TABLE,
                "Cannot back up the table {}.{}: it is not replicated, so there is no table in ClickHouse with what the "
                "table of MySQL has (the reason is in the `system.materialized_mysql_tables` table). To back up the "
                "database without the table, add `EXCEPT TABLES {}.{}` to the query",
                backQuote(getDatabaseName()), backQuote(table.name), backQuote(getDatabaseName()), backQuote(table.name));
    }

    /// The tables which are being filled are not tables of the database.
    auto filter_without_temporary_tables = [&](const String & name)
    {
        return !name.starts_with(temporary_table_prefix) && (!filter || filter(name));
    };
    return DatabaseAtomic::getTablesForBackup(filter_without_temporary_tables, local_context);
}

void DatabaseMaterializedMySQL::createTableRestoredFromBackup(
    const ASTPtr &, ContextMutablePtr, std::shared_ptr<IRestoreCoordination>, UInt64)
{
    throw Exception(ErrorCodes::NOT_IMPLEMENTED,
        "A table cannot be restored into the database {}: its tables are replicas of the tables of MySQL and are filled "
        "by the replication. Restore the table into a database with another engine: "
        "`RESTORE TABLE {}.table AS other_database.table FROM ...`",
        getDatabaseName(), backQuote(getDatabaseName()));
}

void DatabaseMaterializedMySQL::applySettingsChanges(const SettingsChanges & settings_changes, ContextPtr query_context)
{
    static const NameSet changeable_settings
    {
        "materialized_mysql_tables_list",
        "materialized_mysql_exclude_tables_list",
        "materialized_mysql_max_rows_in_buffer",
        "materialized_mysql_max_bytes_in_buffer",
        "materialized_mysql_flush_interval_ms",
    };

    /// Everything is checked before anything is changed.
    for (const auto & change : settings_changes)
    {
        if (!settings->has(change.name))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Database engine {} does not support setting `{}`", getEngineName(), change.name);

        if (!changeable_settings.contains(change.name))
            throw Exception(ErrorCodes::QUERY_NOT_ALLOWED,
                "The setting `{}` cannot be changed for a database which exists: it is used when the database is created", change.name);
    }

    /// The settings are changed for the replication which is started.
    waitDatabaseStarted();

    std::unique_lock lock(settings_mutex);

    MaterializedMySQLSettings new_settings(*settings);
    for (const auto & change : settings_changes)
        new_settings.applyChange(change);

    const String & old_include = (*settings)[MaterializedMySQLSetting::materialized_mysql_tables_list];
    const String & old_exclude = (*settings)[MaterializedMySQLSetting::materialized_mysql_exclude_tables_list];
    const String & new_include = new_settings[MaterializedMySQLSetting::materialized_mysql_tables_list];
    const String & new_exclude = new_settings[MaterializedMySQLSetting::materialized_mysql_exclude_tables_list];
    const bool lists_are_changed = old_include != new_include || old_exclude != new_exclude;
    /// The thread of the replication is told about the lists also when they are set to what they are.
    const bool lists_are_set = std::ranges::any_of(settings_changes, [](const auto & change)
    {
        return change.name == "materialized_mysql_tables_list" || change.name == "materialized_mysql_exclude_tables_list";
    });

    /// The lists are parsed here, so that a wrong one is rejected before it is saved.
    parseMaterializedMySQLTablesList(new_include);
    parseMaterializedMySQLTablesList(new_exclude);

    auto current_handler = getHandler();
    if (lists_are_changed && !current_handler)
        throw Exception(ErrorCodes::QUERY_NOT_ALLOWED, "The replication of the database {} is not started", getDatabaseName());

    /// The list is saved first: the tables which do not correspond to it are removed when the replication starts.
    DatabaseOnDisk::modifySettingsMetadata(settings_changes, query_context);
    for (const auto & change : settings_changes)
        settings->applyChange(change);
    lock.unlock();

    if (current_handler)
    {
        current_handler->applySettings(new_settings);
        /// The query does not wait until the tables correspond to the lists: it holds the lock of the database,
        /// and the thread of the replication can be busy for long. `SYSTEM SYNC DATABASE REPLICA` waits for that.
        if (lists_are_set)
            current_handler->reloadTablesLists();
    }
}

std::pair<NameSet, NameSet> DatabaseMaterializedMySQL::getTablesLists() const
{
    std::lock_guard lock(settings_mutex);
    return {
        parseMaterializedMySQLTablesList((*settings)[MaterializedMySQLSetting::materialized_mysql_tables_list]),
        parseMaterializedMySQLTablesList((*settings)[MaterializedMySQLSetting::materialized_mysql_exclude_tables_list])};
}

void DatabaseMaterializedMySQL::stopReplication()
{
    std::shared_ptr<MySQLReplicationHandler> current_handler;
    {
        std::lock_guard lock(handler_mutex);
        replication_stopped = true;
        current_handler = handler;
    }

    if (current_handler)
        current_handler->shutdown();
}

void DatabaseMaterializedMySQL::shutdown()
{
    stopReplication();
    DatabaseAtomic::shutdown();
}

void DatabaseMaterializedMySQL::drop(ContextPtr local_context)
{
    stopReplication();

    auto current_handler = getHandler();
    if (!current_handler)
        current_handler = std::make_shared<MySQLReplicationHandler>(*this, connection_parameters, *settings, table_overrides, getContext());
    current_handler->removeState();

    DatabaseAtomic::drop(local_context);
}

void DatabaseMaterializedMySQL::waitUntilSynchronized(UInt64 timeout_ms, ContextPtr query_context)
{
    auto current_handler = getStartedHandler();
    /// The names of the tables which the user is not allowed to see are not told to it.
    const auto access = query_context->getAccess();
    const String database_name = getDatabaseName();
    const bool all_tables_are_visible = access->isGranted(AccessType::SHOW_TABLES, database_name);
    auto is_table_visible = [&](const String & table)
    {
        return all_tables_are_visible || access->isGranted(AccessType::SHOW_TABLES, database_name, table);
    };

    /// The text of the last error can have the values of the rows, not only the names of the tables.
    Names tables;
    for (const auto & table : getReplicationInfo().tables)
        tables.push_back(table.name);
    const bool last_error_is_visible = all_tables_are_visible && replicationMessagesAreVisible(*access, database_name, tables);

    current_handler->waitUntilSynchronized(timeout_ms, is_table_visible, last_error_is_visible);
}

bool DatabaseMaterializedMySQL::replicationMessagesAreVisible(const ContextAccessWrapper & access, const String & database, const Names & table_names)
{
    if (!access.isGranted(AccessType::SELECT) && !access.isGranted(AccessType::SELECT, database))
        return false;

    /// A row policy hides some rows of a table from the user, and a message can have the values of such rows.
    /// The policies for the whole database are found for any name of a table (the empty name is not a table).
    auto has_row_policy = [&](const String & table)
    {
        RowPolicyFilterPtr filter;
        try
        {
            filter = access.getRowPolicyFilter(database, table, RowPolicyFilterType::SELECT_FILTER);
        }
        catch (const Exception & e)
        {
            /// The table has row policies, but none of them are for the user, and `throw_on_unmatched_row_policies`
            /// is enabled: the user is not allowed to read any row of the table.
            if (e.code() == ErrorCodes::ACCESS_DENIED)
                return true;
            throw;
        }
        return filter && !filter->isAlwaysTrue();
    };

    if (has_row_policy(RowPolicyName::ANY_TABLE_MARK))
        return false;
    for (const auto & table : table_names)
        if (has_row_policy(table))
            return false;
    return true;
}

void DatabaseMaterializedMySQL::restartTable(const String & table_name)
{
    auto current_handler = getStartedHandler();
    current_handler->restartTable(table_name);
}

MaterializedMySQLDatabaseInfo DatabaseMaterializedMySQL::getReplicationInfo() const
{
    if (auto current_handler = getHandler())
        return current_handler->getInfo();

    MaterializedMySQLDatabaseInfo info;
    info.status = "Stopped";
    info.mysql_host = connection_parameters.host;
    info.mysql_port = connection_parameters.port;
    info.mysql_database = connection_parameters.database;
    return info;
}

void registerDatabaseMaterializedMySQL(DatabaseFactory & factory);
void registerDatabaseMaterializedMySQL(DatabaseFactory & factory)
{
    auto create_fn = [](const DatabaseFactory::Arguments & args)
    {
        auto * engine_define = args.create_query.storage;
        const ASTFunction * engine = engine_define->engine;
        const String & engine_name = engine_define->engine->name;

        if (!engine->arguments)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Engine `{}` must have arguments", engine_name);

        ASTs & arguments = engine->arguments->children;
        StorageMySQL::Configuration configuration;

        if (auto named_collection = tryGetNamedCollectionWithOverrides(arguments, args.context, mysqlPostgreSQLSecretArguments(3)))
        {
            /// The settings of the connection pool of the `MySQL` engine are not used: there is no pool.
            MySQLSettings unused_settings;
            configuration = StorageMySQL::processNamedCollectionResult(
                *named_collection, unused_settings, args.context,
                globCaller(fmt::format("Database engine '{}'", engine_name)), /*require_table_or_query=*/ false);

            /// The evaluated overrides are stored in the `CREATE DATABASE` query, as the positional arguments below, so that
            /// e.g. `database = currentDatabase()` is not evaluated again in another session when the database is attached.
            for (size_t i = 1; i < arguments.size(); ++i)
            {
                auto * function = arguments[i]->as<ASTFunction>();
                if (!function || function->name != "equals" || !function->arguments || function->arguments->children.size() != 2)
                    continue;
                auto & function_arguments = function->arguments->children;
                const String key = checkAndGetLiteralArgument<String>(
                    evaluateConstantExpressionOrIdentifierAsLiteral(function_arguments[0], args.context), "key");
                if (key == "database" || key == "db")
                    function_arguments[1] = evaluateConstantExpressionForDatabaseName(function_arguments[1], args.context);
                else
                    function_arguments[1] = evaluateConstantExpressionOrIdentifierAsLiteral(function_arguments[1], args.context);
            }
        }
        else
        {
            /// The TLS credentials are trailing `key = value` arguments; the copy keeps them in the stored
            /// `CREATE DATABASE` query, where they are masked when it is formatted.
            ASTs positional_arguments = arguments;
            configuration.ssl_params = StorageMySQL::extractSSLParamsFromArguments(positional_arguments, args.context);

            if (positional_arguments.size() != 4)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The database engine {} requires the arguments: 'host:port', 'database', 'user', 'password' "
                    "(optionally followed by ssl_ca_pem = '...', ssl_cert_pem = '...', ssl_key_pem = '...', ssl_key_passphrase = '...')",
                    engine_name);

            /// The evaluated arguments are stored in the `CREATE DATABASE` query, so that the database is attached with the same
            /// arguments, e.g. `currentDatabase()` is not evaluated again in another session (the replication state is kept).
            /// The TLS arguments follow the positional ones and stay as they are.
            for (size_t i = 0; i < positional_arguments.size(); ++i)
            {
                positional_arguments[i] = evaluateConstantExpressionOrIdentifierAsLiteral(positional_arguments[i], args.context);
                arguments[i] = positional_arguments[i];
            }

            const auto & [host, port] = parseAddress(safeGetLiteralValue<String>(positional_arguments[0], engine_name), 3306);
            configuration.host = host;
            configuration.port = port;
            configuration.addresses = {std::make_pair(host, port)};
            configuration.database = safeGetLiteralValue<String>(positional_arguments[1], engine_name);
            configuration.username = safeGetLiteralValue<String>(positional_arguments[2], engine_name);
            configuration.password = safeGetLiteralValue<String>(positional_arguments[3], engine_name);
        }

        /// The server's own replay of the stored definition must keep loading it: see the `MySQL` database engine.
        const bool is_internal_metadata_replay = args.is_metadata_replay && expectsExistingState(args.mode);

        /// The binary log is read from one server.
        if (configuration.host.empty())
        {
            if (configuration.addresses.size() == 1)
            {
                configuration.host = configuration.addresses.front().first;
                configuration.port = configuration.addresses.front().second;
            }
            else if (!is_internal_metadata_replay)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "The database engine {} requires one address of a MySQL server, but {} addresses are specified",
                    engine_name, configuration.addresses.size());
            }
        }

        if (!is_internal_metadata_replay)
        {
            for (const auto & address : configuration.addresses)
                args.context->getRemoteHostFilter().checkHostAndPort(address.first, toString(address.second));
        }

        auto materialized_settings = std::make_unique<MaterializedMySQLSettings>();
        if (engine_define->settings)
            materialized_settings->loadFromQuery(*engine_define);

        /// The lists are checked here, so that the database is not created with a wrong one.
        parseMaterializedMySQLTablesList((*materialized_settings)[MaterializedMySQLSetting::materialized_mysql_tables_list]);
        parseMaterializedMySQLTablesList((*materialized_settings)[MaterializedMySQLSetting::materialized_mysql_exclude_tables_list]);

        MySQLReplication::ConnectionParameters connection_parameters;
        connection_parameters.host = configuration.host;
        connection_parameters.port = configuration.port;
        connection_parameters.user = configuration.username;
        connection_parameters.password = configuration.password;
        connection_parameters.database = configuration.database;
        connection_parameters.ssl_params = configuration.ssl_params;

        ASTPtr table_overrides;
        if (args.create_query.table_overrides)
        {
            table_overrides = args.create_query.table_overrides->clone();

            /// A column of an override is found by its name as MySQL compares the names of the columns: without the case.
            for (const auto & child : table_overrides->children)
            {
                const auto * table_override = child->as<ASTTableOverride>();
                if (!table_override || !table_override->columns || !table_override->columns->columns)
                    continue;

                Strings names;
                for (const auto & column : table_override->columns->columns->children)
                {
                    const auto * declaration = column->as<ASTColumnDeclaration>();
                    if (!declaration)
                        continue;

                    for (const auto & name : names)
                        if (equalsCaseInsensitive(name, declaration->name))
                            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "The table override of the table {} has the columns {} and {}: the names of the columns "
                                "of MySQL are not case-sensitive, so it is one name",
                                table_override->table_name, name, declaration->name);
                    names.push_back(declaration->name);
                }
            }
        }

        return std::make_shared<DatabaseMaterializedMySQL>(
            args.context, args.database_name, args.metadata_path, args.uuid,
            connection_parameters, std::move(materialized_settings), std::move(table_overrides));
    };

    const DatabaseFactory::EngineFeatures features
    {
        .supports_arguments = true,
        .supports_settings = true,
        .supports_table_overrides = true,
        .is_external = true,
        .source_access_type = AccessTypeObjects::Source::MYSQL,
        .has_builtin_setting_fn = MaterializedMySQLSettings::hasBuiltin,
    };

    factory.registerDatabase("MaterializedMySQL", create_fn, mysqlPostgreSQLSecretArguments(3), features, Documentation{
        .description = R"DOCS_MD(
# MaterializedMySQL

<ExperimentalBadge/>
<CloudNotSupportedBadge/>

<Note>
ClickHouse Cloud users are recommended to use [ClickPipes](/integrations/clickpipes/home) for MySQL replication to ClickHouse. This natively supports high-performance Change Data Capture (CDC) for MySQL.
</Note>

Creates a ClickHouse database which is a replica of a MySQL database: it has the tables of the MySQL database with their data, and it follows the changes of the data and of the structure of the tables.

ClickHouse connects to MySQL as a replica. First it reads the tables of the database in a transaction with a consistent snapshot, then it reads the binary log of MySQL from the position of the snapshot and applies the changes. The replication is asynchronous: the changes appear in ClickHouse with a delay, which is normally about a second.

<Note>
This database engine is experimental. To use it, set `enable_database_materialized_mysql` to 1 in your configuration files or by using the `SET` command:
```sql
SET enable_database_materialized_mysql = 1
```
</Note>

## Creating a database {#creating-a-database}

```sql
CREATE DATABASE [IF NOT EXISTS] db_name [ON CLUSTER cluster]
ENGINE = MaterializedMySQL('host:port', 'database', 'user', 'password') [SETTINGS ...]
[TABLE OVERRIDE table1 (...), TABLE OVERRIDE table2 (...)]
```

**Engine Parameters**

- `host:port` — MySQL server endpoint.
- `database` — MySQL database name.
- `user` — MySQL user.
- `password` — User password.

The connection parameters can also be specified with a [named collection](/concepts/features/configuration/server-config/named-collections).

`MaterializeMySQL` is accepted as another name of the engine.

## Example of use {#example-of-use}

In MySQL:

```sql
mysql> CREATE DATABASE db;
mysql> CREATE TABLE db.test (a INT PRIMARY KEY, b INT);
mysql> INSERT INTO db.test VALUES (1, 11), (2, 22);
mysql> DELETE FROM db.test WHERE a = 1;
mysql> ALTER TABLE db.test ADD COLUMN c VARCHAR(16);
mysql> UPDATE db.test SET c = 'Wow!', b = 222;
```

In ClickHouse:

```sql
CREATE DATABASE mysql ENGINE = MaterializedMySQL('localhost:3306', 'db', 'user', '***');

SELECT * FROM mysql.test;
```

```text
┌─a─┬───b─┬─c────┐
│ 2 │ 222 │ Wow! │
└───┴─────┴──────┘
```

## Requirements {#requirements}

MySQL 5.7 and newer (including 8.0, 8.4 and 9.x) and MariaDB 10.4 and newer are supported.

1. The binary log has to be enabled and has to have the changes of the rows in full: `log_bin = ON`, `binlog_format = ROW`, `binlog_row_image = FULL` (these are the default values in MySQL 8.0 and newer). `binlog_row_value_options` must not contain `PARTIAL_JSON`. The settings of the checksums, of the version of the row events and of the compression of the transactions in the binary log can be any.

2. The user needs the privileges `REPLICATION SLAVE` and `REPLICATION CLIENT` (`BINLOG MONITOR` in MariaDB) on `*.*` and `SELECT` on the database:

    ```sql
    CREATE USER 'clickhouse'@'%' IDENTIFIED BY '***';
    GRANT REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'clickhouse'@'%';
    GRANT SELECT ON db.* TO 'clickhouse'@'%';
    ```

    The privileges `RELOAD` and `SUPER` are not needed, and `FLUSH TABLES WITH READ LOCK` is never executed, so the engine works with the managed MySQL services.

3. It is recommended to enable the global transaction identifiers in MySQL (`gtid_mode = ON`, `enforce_gtid_consistency = ON`). Then the tables are read without any locks in MySQL, and the replication can go on from another MySQL server which has the same transactions (after a failover, for example). Without GTIDs, the position of the replication is a position in the binary log files of one server, and in MySQL (but not in MariaDB and not in Percona Server, which tell the position of a snapshot) the tables are locked for writes with `LOCK TABLES ... READ` for the moment in which the snapshot is taken, which needs the `LOCK TABLES` privilege on the database.

4. Every table needs a primary key, or a unique key whose columns are all `NOT NULL`. A table without one is not replicated. Neither is a table which has a column named `_version` or `_is_deleted` (the engine adds columns with these names to every table), or whose name begins with `.tmp_mysql_snapshot.`, or whose key has an `ENUM` or `SET` column whose values cannot be told apart by their strings: an `ENUM` or `SET` type with an empty string or a repeated string among its values, or a `SET` type with a comma in one of its values (two different values of such a column are the same string). If a table has several such keys, the rows are identified by the primary key, or else by a unique key; a key with such an `ENUM` or `SET` column is passed over if the table has another key.

5. The binary log files have to be kept by MySQL for longer than ClickHouse can be unavailable (`binlog_expire_logs_seconds`).

## Tables {#tables}

A table of MySQL is kept in a [`ReplacingMergeTree`](/reference/engines/table-engines/mergetree-family/replacingmergetree) table with the same columns, whose sorting key is the primary key of the MySQL table, and with two more columns:

- `_version` — `UInt64`, a number which grows with every change.
- `_is_deleted` — `UInt8`, `1` for a row which is deleted in MySQL.

An `INSERT` and an `UPDATE` in MySQL write the new state of the row to the table; a `DELETE` writes the row with `_is_deleted = 1`. If an `UPDATE` changes the primary key, the row with the old key is written as deleted.

A `SELECT` from a table of the database reads it with [`FINAL`](/reference/statements/select/from#final-modifier) automatically, so the result is what the table has in MySQL: the last version of every row and no deleted rows. If a query refers to the `_version` column, `FINAL` is not applied: this is the way to see the history of the changes which are not merged yet, with the deleted rows (`SELECT *, _version, _is_deleted FROM table`).

The old versions of the rows are removed by the merges. The deleted rows stay in the table until they are removed by `OPTIMIZE TABLE ... FINAL CLEANUP` or by the automatic merges of this kind: see the setting [`allow_experimental_replacing_merge_with_cleanup`](/reference/settings/merge-tree-settings#allow_experimental_replacing_merge_with_cleanup) of `MergeTree` tables, which can be specified in a table override.

A table which has a foreign key with an action that changes its rows (`ON DELETE CASCADE`, `ON DELETE SET NULL`, `ON UPDATE CASCADE`, `ON UPDATE SET NULL`, `SET DEFAULT`) is not replicated, unless the server writes these changes to the binary log. In MySQL before 9 and in MariaDB the storage engine makes them when a row of the other table is deleted or updated, and they are not in the binary log, so the table in ClickHouse would not have them. MySQL 9 writes them (when its `innodb_native_foreign_keys` is off), and such tables are replicated from it. A table with foreign keys without such actions is replicated from any server. The reason is in the `system.materialized_mysql_tables` table; when the foreign key is dropped or changed, the table is replicated.

The tables cannot be written to and cannot be created, dropped, truncated or renamed in ClickHouse, and their partitions cannot be moved to other tables: they follow the tables of MySQL. The data skipping indexes, the projections, the statistics, the TTL, the settings and the comments of a table can be changed with `ALTER TABLE`, and its partitions can be moved between the disks.

What is changed in this way is kept when the table is read from MySQL again (after `SYSTEM RESTART REPLICA`, or when a change of the table in MySQL cannot be repeated in ClickHouse): the table which is read gets the indexes, the projections, the statistics, the TTL, the settings and the comments of the table which it replaces. If they do not fit the table as it is in MySQL now (an index of a column which is dropped, for one), the table is not read, and its replication is stopped with this reason until they are changed with `ALTER TABLE`. A table which takes the name of another table in MySQL (`RENAME TABLE`, which the tools for online schema changes do) is another table: it has what the table override of the name gives, and not what was changed in the table which had the name before.

## Data types {#data-types}

| MySQL | ClickHouse |
|---|---|
| `TINYINT`, `SMALLINT`, `MEDIUMINT`, `INT`, `BIGINT` | `Int8`, `Int16`, `Int32`, `Int32`, `Int64` |
| The same with `UNSIGNED` | `UInt8`, `UInt16`, `UInt32`, `UInt32`, `UInt64` |
| `FLOAT`, `DOUBLE` | `Float32`, `Float64` |
| `DECIMAL(P, S)` | `Decimal(P, S)` |
| `DATE` | `Date32` |
| `DATETIME(N)` | `DateTime64(N, 'UTC')` |
| `TIMESTAMP`, `TIMESTAMP(N)` | `DateTime`, `DateTime64(N)` |
| `TIME`, `TIME(N)` | `Time`, `Time64(N)` |
| `YEAR` | `UInt16` |
| `CHAR`, `VARCHAR`, `TEXT` and its variants | `String` |
| `BINARY(N)` | `FixedString(N)` |
| `VARBINARY`, `BLOB` and its variants | `String` |
| `BIT(N)` | `UInt64` |
| `ENUM` | `LowCardinality(String)` |
| `SET` | `String` (the values separated by commas) |
| `JSON` | `String` (the text of the document, formatted as MySQL formats it) |
| `GEOMETRY` and the other spatial types | `String` (the internal format of MySQL: SRID and WKB) |
| `VECTOR` | `Array(Float32)` |

A column which can be `NULL` in MySQL is [`Nullable`](/reference/data-types/nullable). `VECTOR` is the exception: an array cannot be `Nullable` in ClickHouse, so `NULL` of a `VECTOR` column is an empty array. A vector of MySQL and of MariaDB has at least one element, so an empty array is `NULL` and nothing else: `empty(v)` in ClickHouse is `v IS NULL` in MySQL.

- The strings are converted from the character set of the column to UTF-8. The value is taken from MySQL in the bytes of its character set and is converted by ClickHouse, so it is the same whether it has come from the binary log or was read from the table. For the single-byte character sets (`latin1`, `cp1251` and so on) and for `ucs2`, `utf16`, `utf16le` and `utf32` the result is what MySQL gives to a client which reads in `utf8mb4`. The multi-byte character sets (`gbk`, `gb2312`, `gb18030`, `big5`, `sjis`, `cp932`, `ujis`, `eucjpms`, `euckr`) are converted by the tables of the ICU library, which differ from the tables of MySQL for some characters outside of the standards (the areas of the vendors and of the users): for them ClickHouse can have another character than MySQL shows. A character which Unicode does not have is a question mark, as MySQL shows it; a table which has such a value in its key is not replicated, because two different values of the key would be the same value.
- A value of `DATETIME` is a date and a time of day without a time zone. It is kept as it is: the `UTC` time zone of the type means that the text of the value is the same as in MySQL whatever the time zone of the ClickHouse server is. A value of `TIMESTAMP` is a point in time and is shown in the time zone of the ClickHouse server or session.
- The dates out of the range of the ClickHouse types (from `1900-01-01` to `2299-12-31`) are saturated to the bounds of the range; the "zero" dates of MySQL (`0000-00-00`) become `1900-01-01`. MySQL can also keep the dates which the calendar does not have, and ClickHouse cannot: a zero month or a zero day (`2024-00-00`) is the first month or the first day, and a day which the month does not have (`2024-02-31`, which MySQL keeps with `ALLOW_INVALID_DATES` in `sql_mode`) is counted from the first day of its month, as MySQL itself counts the days of such a date (`TO_DAYS`), so it is `2024-03-02`. The columns of the primary key are an exception: a row is identified by them, and two rows whose dates become the same date could not be told apart, so a table which has such a date in its key is not replicated.
- An invalid value of `ENUM` (which MySQL keeps as an empty string) is an empty string.
- The values of `FLOAT(M, D)` and `DOUBLE(M, D)` have `D` digits after the point, as MySQL shows them.
- The types `UUID`, `INET4` and `INET6` of MariaDB are not supported: a table with such columns is not replicated.
- A generated column is an ordinary column with the values which MySQL has calculated. The newer versions of MariaDB do not write the values of the generated columns of the updated rows to the binary log: a table with generated columns is replicated from them while its rows are only inserted and deleted, and its replication stops when a row is updated.

The type of a column in ClickHouse can be changed with a table override, if the values can be converted to it.

## Changes of the structure of the tables {#ddl}

The statements which change the structure of the tables in MySQL are applied to the tables in ClickHouse:

- `CREATE TABLE` (including `CREATE TABLE ... LIKE` and `CREATE TABLE ... SELECT`), `DROP TABLE`, `RENAME TABLE`, `TRUNCATE TABLE`;
- `ALTER TABLE ... ADD COLUMN`, `DROP COLUMN`, `MODIFY COLUMN`, `CHANGE COLUMN`, `RENAME COLUMN`, `RENAME TO`, with any number of such clauses in a statement.

The statements which do not change the columns and the rows of the tables (about the secondary indexes, the options of the tables, the views, the triggers, the users and so on) are ignored. When a foreign key is added to a table, the table is read from MySQL again if the server does not write the changes of the actions of the foreign keys to the binary log: a table with such an action is not replicated (see above).

The table is read from MySQL again, automatically, if a statement changes it in a way which cannot be repeated on the table in ClickHouse:

- the primary key is changed, or a column of it is changed;
- the type of a column is changed to a type which is not a wider type of the same kind, for example to a shorter string, to another character set or to an `ENUM` without some of the values (MySQL converts the values of the column by its own rules);
- a column is added with a default value which is an expression, or a generated column is added or redefined;
- a column is added with a default value which MySQL converts to the type of the column (a `CHAR` with spaces at the end, a `SET` whose values are not in the order of the type, a number with more digits than the type has, a date which is not written in full), with `AUTO_INCREMENT`, or as a `TIMESTAMP` without `NULL` and without `DEFAULT` (what it is depends on `explicit_defaults_for_timestamp` of the session, which only the newer versions of MySQL write to the binary log);
- a column is dropped and added again, or columns are renamed to the names of each other, by one statement;
- the rows are changed without events in the binary log: `ALTER TABLE ... DROP PARTITION`, `TRUNCATE PARTITION`, `EXCHANGE PARTITION` (both tables of it), `IMPORT TABLESPACE`, and `ALTER IGNORE TABLE` of MariaDB, which deletes the rows that do not fit a new unique key;
- a table which is not replicated is renamed to a table which is.

If a statement which changes a table cannot be interpreted, or the changes of a table in the binary log do not correspond to its structure, the replication of this table stops, while the other tables go on. The table keeps the data which it has. The reason is in the `system.materialized_mysql_tables` table and in the log of the server. To read the table from MySQL again and to continue its replication, run:

```sql
SYSTEM RESTART REPLICA db.table
```

## Transactions {#transactions}

The changes of a transaction of MySQL are taken when the transaction is committed, in the order of the commits; the changes of a transaction which is rolled back are not applied. The changes are not atomic in ClickHouse: several transactions are written to the tables together, and a transaction which is larger than `materialized_mysql_max_bytes_in_buffer` is written to the tables in parts before it is read to its end, so a transaction can be visible in ClickHouse in part for a short time.

The XA transactions are supported: the changes are applied when the transaction is committed. An XA transaction is kept in memory as a whole until it is committed or rolled back.

The statements which change the data and are written to the binary log as statements (when a session has changed its `binlog_format`) cannot be replicated: the binary log does not have the rows which they have changed, and it does not tell which tables they have changed either. A statement names some tables, but the triggers of these tables and the stored functions which the statement calls change other tables. MySQL tells which databases a statement has used. If this database is among them, the replication of all the tables of the database stops, as for any change which cannot be applied, and `SYSTEM RESTART REPLICA` reads a table again; if it is not, the statement has not changed the tables here. MariaDB does not tell which databases a statement has used, so every such statement on a MariaDB server stops the tables. The statements are counted in the `ignored_statements` column of the `system.materialized_mysql_databases` table.

## Settings {#settings}

### `materialized_mysql_tables_list` {#materialized-mysql-tables-list}

A comma-separated list of the tables of the MySQL database which are replicated. If it is empty (the default), all the tables are replicated, including the tables which are created in MySQL later.

### `materialized_mysql_exclude_tables_list` {#materialized-mysql-exclude-tables-list}

A comma-separated list of the tables of the MySQL database which are not replicated.

The names of both lists are compared as the MySQL server compares the names of the tables: without the case of the letters if the server is configured so (`lower_case_table_names`).

Both lists can be changed for an existing database. The tables which are not in the lists anymore are removed, and the tables which are added are read from MySQL. The query returns when the lists are saved; `SYSTEM SYNC DATABASE REPLICA` waits until the tables correspond to them:

```sql
ALTER DATABASE mysql MODIFY SETTING materialized_mysql_tables_list = 'table1,table2';
```

`DETACH TABLE mysql.table PERMANENTLY` stops the replication of a table, removes it and adds it to `materialized_mysql_exclude_tables_list`.

### `materialized_mysql_max_rows_in_buffer` {#materialized-mysql-max-rows-in-buffer}

The number of the rows from the binary log which are collected in memory for all the tables of the database before they are written to the tables. Default value: `1048576`.

### `materialized_mysql_max_bytes_in_buffer` {#materialized-mysql-max-bytes-in-buffer}

The size of the rows from the binary log which are collected in memory before they are written to the tables. Default value: `268435456`.

### `materialized_mysql_flush_interval_ms` {#materialized-mysql-flush-interval-ms}

The time for which the rows from the binary log are collected in memory before they are written to the tables. Default value: `1000`.

These three settings can be changed for an existing database with `ALTER DATABASE ... MODIFY SETTING`.

### `materialized_mysql_server_id` {#materialized-mysql-server-id}

The identifier of a server (`server_id`) under which ClickHouse connects to MySQL as a replica. It has to differ from the identifiers of MySQL and of all its other replicas. By default it is derived from the UUID of the database and of the ClickHouse server, so it is stable and differs for every database of every server.

A database which is created `ON CLUSTER` is replicated from MySQL by every server of the cluster on its own, and every server has its own identifier by default. A value of this setting is the same on all the servers of such a query: do not set it for a database which is created `ON CLUSTER`, because a MariaDB server closes the connection of a replica when another one connects with the same identifier (MySQL tells the replicas apart by their UUIDs, which ClickHouse always derives in the same way as the default identifier).

### `materialized_mysql_connect_timeout` {#materialized-mysql-connect-timeout}

The timeout of a connection to MySQL, in seconds. Default value: `10`.

### `materialized_mysql_read_write_timeout` {#materialized-mysql-read-write-timeout}

The timeout of the reads and of the writes of the connections to MySQL which run queries, in seconds. Default value: `300`.

### `materialized_mysql_backoff_min_ms`, `materialized_mysql_backoff_max_ms` {#materialized-mysql-backoff}

The pause before ClickHouse connects to MySQL again after an error: it starts from the first value and is doubled after every failed attempt up to the second value. Default values: `200` and `10000`.

### `materialized_mysql_enable_compression` {#materialized-mysql-enable-compression}

Use the compression of the MySQL protocol in the connections to MySQL. Default value: `0`.

## Table overrides {#table-overrides}

A table override changes how a table is kept in ClickHouse. It can specify:

- the types of some columns which are not of the key of the MySQL table, and `ALIAS` columns in addition to the columns of the table;
- data skipping indexes, projections and constraints;
- `PARTITION BY`, `ORDER BY`, `PRIMARY KEY`, `SAMPLE BY`, `TTL` and `SETTINGS`.

```sql
CREATE DATABASE mysql ENGINE = MaterializedMySQL('localhost:3306', 'db', 'user', '***')
TABLE OVERRIDE events (
    COLUMNS (
        payload JSON,
        INDEX user_index user_id TYPE bloom_filter
    )
    PARTITION BY toYYYYMM(created)
);
```

The name of the table of an override is compared with the names of the tables as the MySQL server compares them: without the case if `lower_case_table_names` of the server is not zero. An override is for a name: when a table is renamed in MySQL and its new name has another override than its old name (or one of them has none), the table is read from MySQL again, with the override of its new name. The names of the columns in `COLUMNS` are compared with the names of the columns of the MySQL table without the case, as MySQL does it, and the column has its name as it is in MySQL; an override cannot have two columns whose names differ only in the case. The expressions of an override (`ORDER BY`, `PARTITION BY`, `TTL`, the expressions of the indexes and of the `ALIAS` columns) are expressions of ClickHouse: the names of the columns in them are as the MySQL table has them, with the case.

`ORDER BY` of an override must have all the columns of the key of the MySQL table among its elements (it can have other columns and expressions too): a table keeps one row for a value of its sorting key, so without the key different rows of MySQL would be one row. A table whose override does not have them, or changes a column of the key, is not replicated. If `ORDER BY` or `PARTITION BY` of an override depends on the columns which are not in the primary key of the MySQL table, an `UPDATE` which changes such a column writes the old row as deleted, as for a change of the primary key.

`TTL` (of an override, or set later with `ALTER TABLE ... MODIFY TTL`) is a rule of ClickHouse about how long the rows are kept here. A `TTL` which deletes rows makes the table have less rows than the table of MySQL has: this is what such a rule is for (to keep only the recent rows in ClickHouse), and it is the only case in which a table which is replicated does not have a row which MySQL has.

## Connection and failures {#failures}

If the connection to MySQL is lost, or MySQL is restarted, or anything else goes wrong, ClickHouse connects again and continues from the position which it has saved, with growing pauses between the attempts. The tables can be queried all the time: they have the data as of the last change which was applied.

The position is saved after the changes are written to the tables. After a failure of ClickHouse some changes are read and applied again, which does not change the result.

If MySQL has removed the binary log files which are needed to continue, the replication cannot go on: the database has to be dropped and created again.

If the binary log has an event of a type which this version of ClickHouse does not know, and the server does not mark the event as one which a reader may skip, the replication stops with an error instead of skipping what could be a change of the tables: the events of the newer versions of the servers need a newer version of ClickHouse. The rows events which MariaDB divides into parts (`binlog_row_event_fragment_threshold`) are supported.

TLS is used if the MySQL server offers it. The certificates and the key can be specified with the `ssl_ca_pem`, `ssl_cert_pem`, `ssl_key_pem` and `ssl_key_passphrase` arguments after the password, or in a named collection.

## Monitoring {#monitoring}

- The `system.materialized_mysql_databases` table shows the status of the replication of every database: the position, the time of the last change which is applied, the counters and the last error. The tables whose replication has stopped are in the `broken_tables` column: they do not have the changes up to the position, and `last_synchronized_time` does not change while there are such tables. The tables which cannot be replicated are not among them.
- The `system.materialized_mysql_tables` table shows the status of every table, and how many rows are read while a table is read from MySQL as a whole.
- `SYSTEM SYNC DATABASE REPLICA db` waits until everything which is committed in MySQL at the moment of the query is in the tables. It throws an exception if the replication of some tables has stopped: these tables do not have what MySQL has. The tables which cannot be replicated (the `skipped` status in `system.materialized_mysql_tables`, e.g. a table without a primary key) are not waited for, as the tables which are excluded by the settings: they have no table in ClickHouse, the status and the reason are in `system.materialized_mysql_tables`. To make sure that every table of MySQL is replicated, check that no table of the database has this status.

## Backup and restore {#backup-and-restore}

The tables of a `MaterializedMySQL` database can be backed up as `ReplacingMergeTree` tables. A backup is refused while a table which it has to include is being read from MySQL or while the replication of such a table has stopped (and right after the start of the server, until the state of the replication is read): the backup would not have what MySQL has. `BACKUP DATABASE mysql EXCEPT TABLES mysql.table` backs up the database without a table. A table cannot be restored into a `MaterializedMySQL` database, which is filled by the replication; restore it into another database:

```sql
RESTORE TABLE mysql.table AS other_database.table FROM Disk('backups', 'backup.zip');
```
)DOCS_MD",
        .syntax = "ENGINE = MaterializedMySQL('host:port', 'database', 'user', 'password')",
        .related = {"MySQL", "MaterializedPostgreSQL"}});

    /// The name which the engine had at first.
    factory.registerDatabase("MaterializeMySQL", create_fn, mysqlPostgreSQLSecretArguments(3), features, Documentation{
        .description = "An alias of the [`MaterializedMySQL`](/reference/engines/database-engines/materialized-mysql) database engine.",
        .syntax = "ENGINE = MaterializeMySQL('host:port', 'database', 'user', 'password')",
        .related = {"MaterializedMySQL"}});
}

}

#endif
