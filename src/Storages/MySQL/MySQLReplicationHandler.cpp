#include <Storages/MySQL/MySQLReplicationHandler.h>

#if USE_MYSQL

#include <Common/DequeWithMemoryTracking.h>
#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Columns/ColumnsNumber.h>
#include <Common/CurrentThread.h>
#include <Common/DateLUT.h>
#include <Common/FieldVisitorToString.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadPool.h>
#include <Common/ThreadStatus.h>
#include <Common/assert_cast.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/dataTypeToAST.h>
#include <Databases/DatabasesCommon.h>
#include <Databases/IDatabase.h>
#include <Disks/IDisk.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Databases/MySQL/DatabaseMaterializedMySQL.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/InterpreterDropQuery.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/InterpreterRenameQuery.h>
#include <Interpreters/applyTableOverride.h>
#include <Interpreters/executeQuery.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTDataType.h>
#include <Parsers/ASTDropQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTRenameQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTTableOverrides.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/IStorage.h>
#include <Storages/MySQL/MaterializedMySQLSettings.h>
#include <Storages/StorageInMemoryMetadata.h>

#include <mysqlxx/Exception.h>
#include <mysqlxx/Row.h>

#include <Poco/String.h>

#include <fmt/ranges.h>

#include <filesystem>

namespace fs = std::filesystem;


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int CANNOT_CLOSE_FILE;
    extern const int CANNOT_CREATE_DIRECTORY;
    extern const int CANNOT_CREATE_FILE;
    extern const int CANNOT_FSYNC;
    extern const int CANNOT_MREMAP;
    extern const int CANNOT_OPEN_FILE;
    extern const int CANNOT_SCHEDULE_TASK;
    extern const int CANNOT_TRUNCATE_FILE;
    extern const int CANNOT_WRITE_TO_FILE_DESCRIPTOR;
    extern const int KEEPER_EXCEPTION;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int NOT_ENOUGH_SPACE;
    extern const int QUERY_WAS_CANCELLED;
    extern const int CANNOT_CONVERT_TYPE;
    extern const int CANNOT_CREATE_CHARSET_CONVERTER;
    extern const int CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN;
    extern const int CANNOT_PARSE_BOOL;
    extern const int CANNOT_PARSE_DATE;
    extern const int CANNOT_PARSE_DATETIME;
    extern const int CANNOT_PARSE_ESCAPE_SEQUENCE;
    extern const int CANNOT_PARSE_INPUT_ASSERTION_FAILED;
    extern const int CANNOT_PARSE_IPV4;
    extern const int CANNOT_PARSE_IPV6;
    extern const int CANNOT_PARSE_NUMBER;
    extern const int CANNOT_PARSE_TEXT;
    extern const int CANNOT_PARSE_UUID;
    extern const int DECIMAL_OVERFLOW;
    extern const int ILLEGAL_TYPE_OF_ARGUMENT;
    extern const int INCORRECT_DATA;
    extern const int MYSQL_REPLICATION_ERROR;
    extern const int TOO_LARGE_STRING_SIZE;
    extern const int TYPE_MISMATCH;
    extern const int VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE;
    extern const int VIOLATED_CONSTRAINT;
    extern const int NOT_IMPLEMENTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TIMEOUT_EXCEEDED;
}

namespace MaterializedMySQLSetting
{
    extern const MaterializedMySQLSettingsString materialized_mysql_tables_list;
    extern const MaterializedMySQLSettingsString materialized_mysql_exclude_tables_list;
    extern const MaterializedMySQLSettingsUInt64 materialized_mysql_max_rows_in_buffer;
    extern const MaterializedMySQLSettingsUInt64 materialized_mysql_max_bytes_in_buffer;
    extern const MaterializedMySQLSettingsUInt64 materialized_mysql_flush_interval_ms;
    extern const MaterializedMySQLSettingsUInt64 materialized_mysql_connect_timeout;
    extern const MaterializedMySQLSettingsUInt64 materialized_mysql_read_write_timeout;
    extern const MaterializedMySQLSettingsUInt64 materialized_mysql_backoff_min_ms;
    extern const MaterializedMySQLSettingsUInt64 materialized_mysql_backoff_max_ms;
    extern const MaterializedMySQLSettingsBool materialized_mysql_enable_compression;
}

using namespace MySQLReplication;

namespace
{

/// The versions of the rows are given out from a range which is saved before it is used.
constexpr UInt64 version_reservation = 1 << 20;

/// Whether the error of writing the rows to a table is in the rows themselves: their values cannot be converted to
/// the types of the table (they can be changed by the overrides of the tables), or they do not fit its constraints.
/// The same rows give the same error each time, so the replication of the table is stopped, and the other tables
/// are replicated further. Other errors (a limit of memory, too many parts, a disk) are retried.
bool isErrorOfRows(const Exception & e)
{
    const int codes[] =
    {
        ErrorCodes::CANNOT_CONVERT_TYPE,
        ErrorCodes::CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN,
        ErrorCodes::CANNOT_PARSE_BOOL,
        ErrorCodes::CANNOT_PARSE_DATE,
        ErrorCodes::CANNOT_PARSE_DATETIME,
        ErrorCodes::CANNOT_PARSE_ESCAPE_SEQUENCE,
        ErrorCodes::CANNOT_PARSE_INPUT_ASSERTION_FAILED,
        ErrorCodes::CANNOT_PARSE_IPV4,
        ErrorCodes::CANNOT_PARSE_IPV6,
        ErrorCodes::CANNOT_PARSE_NUMBER,
        ErrorCodes::CANNOT_PARSE_TEXT,
        ErrorCodes::CANNOT_PARSE_UUID,
        ErrorCodes::DECIMAL_OVERFLOW,
        ErrorCodes::ILLEGAL_TYPE_OF_ARGUMENT,
        ErrorCodes::INCORRECT_DATA,
        ErrorCodes::TOO_LARGE_STRING_SIZE,
        ErrorCodes::TYPE_MISMATCH,
        ErrorCodes::VALUE_IS_OUT_OF_RANGE_OF_DATA_TYPE,
        ErrorCodes::VIOLATED_CONSTRAINT,
    };
    return std::ranges::find(codes, e.code()) != std::end(codes);
}

/// The size of a block which is written to a table when it is read from MySQL.
constexpr size_t snapshot_block_rows = 65536;
constexpr size_t snapshot_block_bytes = 64 << 20;

/// How many times the snapshot is taken again for the tables which were changed while they were read.
constexpr size_t max_snapshot_rounds = 5;

/// The position is saved at least this often even if nothing is written to the tables.
constexpr auto idle_save_interval = std::chrono::seconds(10);

const char * state_file_name = "replication_state.json";

}

MySQLReplicationHandler::MySQLReplicationHandler(
    IDatabase & database_,
    const ConnectionParameters & connection_parameters_,
    const MaterializedMySQLSettings & settings_,
    ASTPtr table_overrides_,
    ContextPtr context_)
    : WithContext(context_->getGlobalContext())
    , database(database_)
    , connection_parameters(connection_parameters_)
    , settings(std::make_unique<MaterializedMySQLSettings>(settings_))
    , table_overrides(std::move(table_overrides_))
    , log(getLogger("MySQLReplicationHandler(" + database_.getDatabaseName() + ")"))
{
    connection_parameters.connect_timeout = (*settings)[MaterializedMySQLSetting::materialized_mysql_connect_timeout];
    connection_parameters.read_write_timeout = (*settings)[MaterializedMySQLSetting::materialized_mysql_read_write_timeout];
    connection_parameters.enable_compression = (*settings)[MaterializedMySQLSetting::materialized_mysql_enable_compression];

    include_tables = parseMaterializedMySQLTablesList((*settings)[MaterializedMySQLSetting::materialized_mysql_tables_list]);
    exclude_tables = parseMaterializedMySQLTablesList((*settings)[MaterializedMySQLSetting::materialized_mysql_exclude_tables_list]);

    max_rows_in_buffer = (*settings)[MaterializedMySQLSetting::materialized_mysql_max_rows_in_buffer];
    max_bytes_in_buffer = (*settings)[MaterializedMySQLSetting::materialized_mysql_max_bytes_in_buffer];
    flush_interval_ms = (*settings)[MaterializedMySQLSetting::materialized_mysql_flush_interval_ms];

    info.status = "Starting";
    info.mysql_host = connection_parameters.host;
    info.mysql_port = connection_parameters.port;
    info.mysql_database = connection_parameters.database;
}

MySQLReplicationHandler::~MySQLReplicationHandler()
{
    shutdown();
}

void MySQLReplicationHandler::startup()
{
    if (thread)
        return;
    stop_requested = false;
    thread = std::make_unique<ThreadFromGlobalPool>([this] { run(); });
}

void MySQLReplicationHandler::shutdown()
{
    stop_requested = true;
    {
        std::lock_guard lock(wakeup_mutex);
        wakeup_condition.notify_all();
    }

    if (thread && thread->joinable())
        thread->join();
    thread.reset();

    /// The queries which wait for the thread must not wait forever.
    DequeWithMemoryTracking<Command> pending;
    {
        std::lock_guard lock(commands_mutex);
        pending.swap(commands);
    }
    for (auto & command : pending)
        command.promise.set_exception(std::make_exception_ptr(
            Exception(ErrorCodes::ABORTED, "The replication of the database {} is stopped", getDatabaseName())));

    {
        std::lock_guard lock(info_mutex);
        info_condition.notify_all();
    }
}

void MySQLReplicationHandler::throwIfStopped() const
{
    if (stop_requested)
        throw Exception(ErrorCodes::ABORTED, "The replication of the database {} is stopped", getDatabaseName());
}

bool MySQLReplicationHandler::sleepInterruptibly(UInt64 milliseconds)
{
    /// A request of a query does not end the wait: the requests are taken when the replication works,
    /// and a wait which they could end would not be a wait while there is one.
    std::unique_lock lock(wakeup_mutex);
    wakeup_condition.wait_for(lock, std::chrono::milliseconds(milliseconds), [this] { return stop_requested.load(); });
    return !stop_requested;
}

void MySQLReplicationHandler::setStatus(const String & status)
{
    std::lock_guard lock(info_mutex);
    info.status = status;
}

void MySQLReplicationHandler::setError(const String & message)
{
    std::lock_guard lock(info_mutex);
    info.status = "Failed";
    info.last_error = message;
    info.last_error_time = time(nullptr);
    info_condition.notify_all();
}

void MySQLReplicationHandler::updateInfo()
{
    std::lock_guard lock(info_mutex);

    info.tables_are_known = true;
    info.mysql_version = server_info.version;
    info.use_gtid = state.use_gtid;
    info.position = state.position.toString(state.use_gtid);
    info.events_read = events_read;
    info.bytes_read = bytes_read;
    info.transactions = transactions;
    info.ignored_statements = ignored_statements;

    info.tables.clear();
    info.rows_written = 0;
    for (const auto & [name, table] : state.tables)
    {
        MaterializedMySQLTableInfo table_info;
        table_info.name = name;
        table_info.status = TableState::statusToString(table.status);
        table_info.message = table.message;
        if (auto it = rows_written.find(name); it != rows_written.end())
            table_info.rows_written = it->second;
        if (auto it = rows_read.find(name); it != rows_read.end())
            table_info.rows_read = it->second;
        info.rows_written += table_info.rows_written;
        info.tables.push_back(std::move(table_info));
    }

    info_condition.notify_all();
}

MaterializedMySQLDatabaseInfo MySQLReplicationHandler::getInfo() const
{
    std::lock_guard lock(info_mutex);
    return info;
}

void MySQLReplicationHandler::run()
{
    auto thread_group = ThreadGroup::createWithoutQueryContext(getContext());
    /// A wait for MySQL ends when the replication is asked to stop.
    thread_group->setQueryCancellationPredicates([this] { return stop_requested.load(); }, [this] { throwIfStopped(); });
    ThreadGroupSwitcher switcher(thread_group, ThreadName::MYSQL_REPLICATION);

    const UInt64 backoff_min = std::max<UInt64>(1, (*settings)[MaterializedMySQLSetting::materialized_mysql_backoff_min_ms]);
    const UInt64 backoff_max = std::max<UInt64>(backoff_min, (*settings)[MaterializedMySQLSetting::materialized_mysql_backoff_max_ms]);
    UInt64 backoff = backoff_min;

    while (!stop_requested)
    {
        try
        {
            runAttempt();
            backoff = backoff_min;
        }
        catch (...)
        {
            if (stop_requested)
                break;

            setError(getCurrentExceptionMessage(false));
            tryLogCurrentException(log, "The replication from MySQL has failed and will be started again");

            if (!sleepInterruptibly(backoff))
                break;
            backoff = std::min(backoff * 2, backoff_max);
        }
    }

    setStatus("Stopped");
}

void MySQLReplicationHandler::runAttempt()
{
    /// Whatever was read and was not saved is read again.
    buffers.clear();
    buffered_rows = 0;
    buffered_bytes = 0;
    table_maps.clear();
    savepoints.clear();
    prepared_transactions.clear();
    current_gtid.reset();
    current_xid.clear();
    in_transaction = false;
    restart_stream = false;
    parser = EventParser();
    partial_rows_data.clear();
    partial_rows_received = 0;

    setStatus("Connecting");

    /// The state is read before MySQL is asked anything: which tables are replicated, are being read and are stopped
    /// is known (to the system tables and to the backups) while MySQL cannot be reached as well.
    const bool has_state = loadState();
    if (has_state)
        updateInfo();

    if (has_state && state.mysql_database != connection_parameters.database)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The saved state of the replication is of the MySQL database {}, but the database {} is replicated from the MySQL database {} now "
            "(e.g. the named collection is changed). The position and the tables of one database are not valid for another one. "
            "The database has to be created again",
            backQuoteIfNeed(state.mysql_database), backQuoteIfNeed(getDatabaseName()), backQuoteIfNeed(connection_parameters.database));

    {
        Connection connection(connection_parameters);
        server_info = connection.getServerInfo();
        connection.checkPrerequisites(server_info);

        if (!has_state)
            initializeState(connection);

        if (state.use_gtid && !server_info.gtid_mode)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "The position of the replication is a set of GTIDs, but the MySQL server {}:{} does not have GTIDs enabled anymore. "
                "The database has to be created again", connection_parameters.host, connection_parameters.port);

        /// A set of GTIDs is valid for any server of the same replication topology, but not for an unrelated server
        /// (e.g. the host in the named collection is changed to another server): its binary log would be applied
        /// on top of the data which was read from the first one. Every server of the topology has executed all the
        /// transactions which were read from any of them, unless it lags behind: then the replication is started
        /// again later, when it catches up.
        if (state.use_gtid)
        {
            GTIDSet missing = state.position.gtid_set;
            missing.subtract(connection.getExecutedGTIDs());
            if (!missing.empty())
                throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                    "The position of the replication has the transactions {} which the MySQL server {}:{} has not executed. "
                    "Either the server lags behind the server from which the position was read (then the replication continues "
                    "when it catches up), or it is not of the same replication topology (then the database has to be created again)",
                    missing.toString(), connection_parameters.host, connection_parameters.port);
        }
    }

    if (!state.use_gtid && state.server_identity != server_info.identity)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The position of the replication is a position in the binary log of the MySQL server {}, but the server {}:{} is {}. "
            "A position in a binary log is not valid for another server: enable GTIDs in MySQL to be able to switch the servers. "
            "The database has to be created again",
            state.server_identity, connection_parameters.host, connection_parameters.port, server_info.identity);

    next_version = state.next_version;
    finished_position = state.position;
    last_flush_time = std::chrono::steady_clock::now();
    last_save_time = last_flush_time;

    dropTemporaryTables();
    recoverUnfinishedRename();

    /// The lists of the tables could be changed while the replication did not work: they are taken from the settings
    /// of the database at every start.
    processRemovedTables();
    const UInt64 lists_version = requested_lists_version.load();
    {
        const bool lists_are_applied = applyTablesLists();

        /// A table whose replication was stopped by a query is dropped by that query. If the query did not get that far,
        /// the table is still here: it is not replicated, and it must not be left with the data which gets old.
        Names left;
        for (auto iterator = database.getTablesIterator(createQueryContext()); iterator->isValid(); iterator->next())
            if (!state.tables.contains(iterator->name()) && !isTableWanted(iterator->name()))
                left.push_back(iterator->name());
        for (const auto & name : left)
            dropNestedTable(name);
        if (lists_are_applied)
            saveState();
    }

    updateInfo();

    processCommands();
    snapshotPendingTables();
    markListsApplied(lists_version);

    {
        std::lock_guard lock(info_mutex);
        synchronized_position = state.position;
        synchronized_server_identity = state.server_identity;
        has_synchronized_position = true;
        has_pending_snapshots = hasPendingSnapshots();
        /// The tables are read, the binary log is read from now on.
        info.status = "Replicating";
        if (!hasBrokenTables())
            info.last_synchronized_time = time(nullptr);
        info_condition.notify_all();
    }

    streamEvents();
}

String MySQLReplicationHandler::getDatabaseName() const
{
    return database.getDatabaseName();
}

String MySQLReplicationHandler::getStateDirectory() const
{
    return fs::path("materialized_mysql") / toString(database.getUUID()) / "";
}

bool MySQLReplicationHandler::loadState()
{
    auto disk = getContext()->getDatabaseDisk();
    const String path = getStateDirectory() + state_file_name;
    if (!disk->existsFile(path))
        return false;

    state = ReplicationState::fromJSON(readMetadataFile(disk, path));
    state_is_changed = false;
    return true;
}

void MySQLReplicationHandler::saveState()
{
    auto disk = getContext()->getDatabaseDisk();
    const String directory = getStateDirectory();
    const String path = directory + state_file_name;
    const String temporary_path = path + ".tmp";

    disk->createDirectories(directory);
    /// A file which is left from a failure is written over.
    writeMetadataFile(disk, temporary_path, state.toJSON(), /*fsync_metadata=*/ true);
    disk->replaceFile(temporary_path, path);

    state_is_changed = false;
    last_save_time = std::chrono::steady_clock::now();
}

void MySQLReplicationHandler::removeState()
{
    auto disk = getContext()->getDatabaseDisk();
    const String directory = getStateDirectory();
    if (disk->existsDirectory(directory))
        disk->removeRecursive(directory);
}

void MySQLReplicationHandler::initializeState(Connection & connection)
{
    /// The tables without the state mean that the state is lost: what is in the tables is not known.
    if (auto iterator = database.getTablesIterator(createQueryContext()); iterator->isValid())
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The database {} has tables (such as {}), but what is saved about its replication from MySQL is lost. "
            "It is not known what the tables have, so the replication cannot go on. The database has to be dropped and created again",
            getDatabaseName(), iterator->name());

    state = ReplicationState();
    state.use_gtid = server_info.gtid_mode;
    state.server_identity = server_info.identity;
    state.mysql_database = connection_parameters.database;
    state.database_charset = connection.getDatabaseCharset();

    /// The binary log is read from the position which is taken before the tables are read. The tables are read later,
    /// each at a position which is not earlier, and the changes up to that position are skipped for the table.
    state.position = connection.getPosition(server_info);

    for (const auto & table : connection.getTables())
    {
        const String name = normalizeTableName(table);
        if (!isTableWanted(name))
            continue;
        TableState table_state;
        table_state.status = TableState::Status::Snapshot;
        state.tables.emplace(name, std::move(table_state));
    }

    /// A table of the list which does not exist yet appears when it is created in MySQL.
    LOG_INFO(log, "Starting the replication of the database {} of MySQL {} ({}) from the position {}: {} tables",
        connection_parameters.database, server_info.version, state.use_gtid ? "with GTIDs" : "without GTIDs",
        state.position.toString(state.use_gtid), state.tables.size());

    saveState();
}

ContextMutablePtr MySQLReplicationHandler::createQueryContext() const
{
    auto query_context = Context::createCopy(getContext());
    query_context->makeQueryContext();
    query_context->setInternalQuery(true);
    /// A random identifier: the queries are registered in the list of the processes.
    query_context->setCurrentQueryId({});
    /// The settings of the internal queries must not depend on the default profile of the server.
    query_context->setSetting("enable_time_time64_type", true);
    query_context->setSetting("allow_suspicious_low_cardinality_types", true);
    query_context->setSetting("allow_nullable_key", true);
    query_context->setSetting("alter_sync", UInt64(2));
    query_context->setSetting("mutations_sync", UInt64(2));
    query_context->setSetting("insert_deduplicate", false);
    /// What a table has got from a query of a user (see `copyLocalChanges`) was allowed by the settings of that query:
    /// it is made again in the table which replaces it whatever the default profile allows.
    query_context->setSetting("allow_statistics", true);
    query_context->setSetting("enable_full_text_index", true);
    query_context->setSetting("allow_suspicious_ttl_expressions", true);
    return query_context;
}

StoragePtr MySQLReplicationHandler::tryGetNestedTable(const String & table) const
{
    return database.tryGetTable(table, createQueryContext());
}

void MySQLReplicationHandler::executeInternalQuery(const String & query, bool log_query) const
{
    if (log_query)
        LOG_DEBUG(log, "Executing: {}", query);
    auto query_context = createQueryContext();
    auto io = executeQuery(query, query_context, QueryFlags{.internal = true}).second;
    io.executeWithCallbacks([&]
    {
        if (io.pipeline.initialized())
        {
            CompletedPipelineExecutor executor(io.pipeline);
            executor.execute();
        }
    });
}

const ASTTableOverride * MySQLReplicationHandler::tryGetTableOverride(const String & table) const
{
    if (!table_overrides)
        return nullptr;

    const auto * list = table_overrides->as<ASTTableOverrideList>();
    if (!list)
        return nullptr;

    /// `table` is a name as `normalizeTableName` gives it, and the name of an override is as it is written in the query:
    /// they are compared as the server compares the names of its tables (`lower_case_table_names`).
    const ASTTableOverride * res = nullptr;
    for (const auto & child : list->children)
    {
        const auto * table_override = child->as<ASTTableOverride>();
        if (!table_override || normalizeTableName(table_override->table_name) != table)
            continue;

        if (res)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "The table overrides {} and {} are for one table: the names of the tables of this MySQL server are not case-sensitive",
                res->table_name, table_override->table_name);
        res = table_override;
    }
    return res;
}

DataTypePtr MySQLReplicationHandler::getColumnType(const String & table, const ColumnDefinition & column) const
{
    /// A type which is given in the definition of the database wins: the values are converted to it.
    if (const auto * table_override = tryGetTableOverride(table); table_override && table_override->columns && table_override->columns->columns)
    {
        for (const auto & child : table_override->columns->columns->children)
        {
            /// The names of the columns of MySQL are not case-sensitive.
            const auto * declaration = child->as<ASTColumnDeclaration>();
            if (declaration && equalsCaseInsensitive(declaration->name, column.name) && declaration->getType())
                return DataTypeFactory::instance().get(declaration->getType());
        }
    }

    return getClickHouseType(column.type, column.nullable);
}

bool MySQLReplicationHandler::isErrorOfResources(const Exception & e)
{
    if (dynamic_cast<const ErrnoException *>(&e))
        return true;

    const int codes[] =
    {
        ErrorCodes::ABORTED,
        ErrorCodes::CANNOT_ALLOCATE_MEMORY,
        ErrorCodes::CANNOT_CLOSE_FILE,
        ErrorCodes::CANNOT_CREATE_DIRECTORY,
        ErrorCodes::CANNOT_CREATE_FILE,
        ErrorCodes::CANNOT_FSYNC,
        ErrorCodes::CANNOT_MREMAP,
        ErrorCodes::CANNOT_OPEN_FILE,
        ErrorCodes::CANNOT_SCHEDULE_TASK,
        ErrorCodes::CANNOT_TRUNCATE_FILE,
        ErrorCodes::CANNOT_WRITE_TO_FILE_DESCRIPTOR,
        ErrorCodes::KEEPER_EXCEPTION,
        ErrorCodes::MEMORY_LIMIT_EXCEEDED,
        ErrorCodes::NOT_ENOUGH_SPACE,
        ErrorCodes::QUERY_WAS_CANCELLED,
        ErrorCodes::TIMEOUT_EXCEEDED,
    };
    return std::ranges::find(codes, e.code()) != std::end(codes);
}

void MySQLReplicationHandler::createNestedTable(const String & nested_name, const String & table, const TableSchema & schema)
{
    auto create = make_intrusive<ASTCreateQuery>();
    create->setDatabase(getDatabaseName());
    create->setTable(nested_name);

    auto columns_list = make_intrusive<ASTExpressionList>();
    for (const auto & column : schema.columns)
    {
        auto declaration = make_intrusive<ASTColumnDeclaration>();
        declaration->name = column.name;
        declaration->setType(dataTypeToAST(getClickHouseType(column.type, column.nullable)));
        columns_list->children.push_back(declaration);
    }

    auto columns = make_intrusive<ASTColumns>();
    columns->set(columns->columns, columns_list);
    create->set(create->columns_list, columns);

    auto order_by = make_intrusive<ASTFunction>();
    order_by->name = "tuple";
    order_by->arguments = make_intrusive<ASTExpressionList>();
    order_by->children.push_back(order_by->arguments);
    for (const auto & key_column : schema.key_columns)
        order_by->arguments->children.push_back(make_intrusive<ASTIdentifier>(key_column));

    auto storage = make_intrusive<ASTStorage>();
    storage->set(storage->engine, makeASTFunction("ReplacingMergeTree",
        make_intrusive<ASTIdentifier>(version_column_name), make_intrusive<ASTIdentifier>(is_deleted_column_name)));
    storage->set(storage->order_by, order_by);
    create->set(create->storage, storage);

    if (const auto * original_override = tryGetTableOverride(table))
    {
        /// The names of the columns of MySQL are not case-sensitive: a column of the override is for the column of MySQL
        /// which has its name in any case, and in the copy of the override it gets the name as the table of MySQL has it,
        /// which is the name of the column in ClickHouse.
        const ASTPtr override_ast = original_override->clone();
        auto * table_override = override_ast->as<ASTTableOverride>();

        if (table_override->columns && table_override->columns->columns)
        {
            for (const auto & child : table_override->columns->columns->children)
            {
                auto * declaration = child->as<ASTColumnDeclaration>();
                if (declaration && (declaration->name == version_column_name || declaration->name == is_deleted_column_name))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "The columns {} and {} cannot be overridden", version_column_name, is_deleted_column_name);

                /// A row is identified by the values of the key. With another type different values of MySQL
                /// could be one value (a `DATETIME(6)` as a `DateTime`), and their rows would be one row.
                if (declaration && schema.isKeyColumn(declaration->name))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "The table override of the table {} changes the column {} of the key of the table of MySQL ({}): "
                        "different values of the key could become the same value, and the rows of MySQL with them would be "
                        "one row in ClickHouse. The columns of the key cannot be overridden",
                        table, declaration->name, fmt::join(schema.key_columns, ", "));

                if (declaration)
                    if (const auto * column = schema.tryGetColumn(declaration->name))
                        declaration->name = column->name;
            }
        }
        applyTableOverrideToCreateQuery(*table_override, create.get());

        /// `ReplacingMergeTree` keeps one row for a value of the sorting key, and a row of the table is a row of MySQL
        /// only while the sorting key has the key of the table of MySQL in it.
        if (table_override->storage && table_override->storage->order_by)
        {
            NameSet sorting_columns;
            auto add_column = [&](const IAST & element)
            {
                if (const auto * identifier = element.as<ASTIdentifier>())
                    sorting_columns.insert(identifier->name());
            };

            const IAST & sorting_key = *create->storage->order_by;
            const auto * function = sorting_key.as<ASTFunction>();
            if (function && function->name == "tuple" && function->arguments)
            {
                for (const auto & element : function->arguments->children)
                    add_column(*element);
            }
            else
            {
                add_column(sorting_key);
            }

            for (const auto & key_column : schema.key_columns)
                if (!sorting_columns.contains(key_column))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "`ORDER BY` of the table override of the table {} does not have the column {} of the key of the table "
                        "of MySQL ({}): the rows of MySQL with different values of the key would be one row in ClickHouse. "
                        "`ORDER BY` of an override must have all the columns of the key among its elements",
                        table, key_column, fmt::join(schema.key_columns, ", "));
        }
    }

    /// The technical columns are not shown by `SELECT *`.
    auto add_technical_column = [&](const char * name, const char * type, UInt64 default_value)
    {
        auto declaration = make_intrusive<ASTColumnDeclaration>();
        declaration->name = name;
        declaration->setType(makeASTDataType(type));
        declaration->default_specifier = ColumnDefaultSpecifier::Materialized;
        declaration->setDefaultExpression(make_intrusive<ASTLiteral>(default_value));
        create->columns_list->columns->children.push_back(declaration);
    };
    add_technical_column(is_deleted_column_name, "UInt8", 0);
    add_technical_column(version_column_name, "UInt64", 1);

    LOG_DEBUG(log, "Creating the table: {}", create->formatForLogging());

    auto query_context = createQueryContext();
    InterpreterCreateQuery interpreter(create, query_context);
    interpreter.setInternal(true);
    interpreter.execute();
}

namespace
{

/// The commands of `ALTER TABLE` which make the parts of the definition of a table that a query of ClickHouse can change
/// such as they are in `changed`, in a table which has them as they are in `original`.
Strings getCommandsOfLocalChanges(const StorageInMemoryMetadata & changed, const StorageInMemoryMetadata & original)
{
    Strings commands;
    auto format = [](const ASTPtr & ast) { return ast ? ast->formatWithSecretsOneLine() : String(); };

    /// The settings are the first: the other parts can need them (a projection of a table of this engine does).
    auto get_settings = [](const StorageInMemoryMetadata & metadata)
    {
        MapWithMemoryTracking<String, Field> res;
        if (const ASTPtr settings = metadata.getSettingsChanges())
            for (const auto & change : settings->as<const ASTSetQuery &>().changes)
                res[change.name] = change.value;
        return res;
    };
    const auto changed_settings = get_settings(changed);
    const auto original_settings = get_settings(original);
    for (const auto & [name, value] : changed_settings)
    {
        auto it = original_settings.find(name);
        if (it == original_settings.end() || it->second != value)
            commands.push_back(fmt::format("MODIFY SETTING {} = {}", backQuoteIfNeed(name), applyVisitor(FieldVisitorToString(), value)));
    }
    for (const auto & [name, _] : original_settings)
        if (!changed_settings.contains(name))
            commands.push_back("RESET SETTING " + backQuoteIfNeed(name));

    /// The indexes and the projections: a name and a definition which begins with the name.
    using Definitions = VectorWithMemoryTracking<std::pair<String, String>>;
    auto add_commands = [&](const Definitions & changed_definitions, const Definitions & original_definitions, const char * kind)
    {
        auto find = [](const Definitions & definitions, const String & name) -> const String *
        {
            for (const auto & [definition_name, definition] : definitions)
                if (definition_name == name)
                    return &definition;
            return nullptr;
        };

        for (const auto & [name, definition] : original_definitions)
        {
            const String * changed_definition = find(changed_definitions, name);
            if (!changed_definition || *changed_definition != definition)
                commands.push_back(fmt::format("DROP {} IF EXISTS {}", kind, backQuote(name)));
        }
        for (const auto & [name, definition] : changed_definitions)
        {
            const String * original_definition = find(original_definitions, name);
            if (!original_definition || *original_definition != definition)
                commands.push_back(fmt::format("ADD {} IF NOT EXISTS {}", kind, definition));
        }
    };

    /// The indexes which the engine of the table makes by itself are not a part of the definition.
    auto get_indexes = [&](const StorageInMemoryMetadata & metadata)
    {
        Definitions res;
        for (const auto & index : metadata.secondary_indices)
            if (!index.isImplicitlyCreated())
                res.emplace_back(index.name, format(index.definition_ast));
        return res;
    };
    add_commands(get_indexes(changed), get_indexes(original), "INDEX");

    auto get_projections = [&](const StorageInMemoryMetadata & metadata)
    {
        Definitions res;
        for (const auto & projection : metadata.projections)
            res.emplace_back(projection.name, format(projection.definition_ast));
        return res;
    };
    add_commands(get_projections(changed), get_projections(original), "PROJECTION");

    if (const String ttl = format(changed.table_ttl.definition_ast); ttl != format(original.table_ttl.definition_ast))
        commands.push_back(ttl.empty() ? "REMOVE TTL" : "MODIFY TTL " + ttl);

    if (changed.comment != original.comment)
        commands.push_back("MODIFY COMMENT " + quoteString(changed.comment));

    /// The comments and the statistics of the columns which both tables have.
    auto get_statistics = [&](const ColumnDescription & column)
    {
        Strings types;
        for (const auto & [_, description] : column.statistics.types_to_desc)
            if (!description.is_implicit)
                types.push_back(description.ast ? format(description.ast) : description.getTypeName());
        return types;
    };
    for (const auto & column : original.columns)
    {
        if (!changed.columns.has(column.name))
            continue;
        const auto & changed_column = changed.columns.get(column.name);

        if (changed_column.comment != column.comment)
            commands.push_back(fmt::format("COMMENT COLUMN IF EXISTS {} {}", backQuote(column.name), quoteString(changed_column.comment)));

        const Strings changed_statistics = get_statistics(changed_column);
        const Strings original_statistics = get_statistics(column);
        if (changed_statistics != original_statistics)
        {
            if (!original_statistics.empty())
                commands.push_back(fmt::format("DROP STATISTICS IF EXISTS {}", backQuote(column.name)));
            if (!changed_statistics.empty())
                commands.push_back(fmt::format("ADD STATISTICS IF NOT EXISTS {} TYPE {}",
                    backQuote(column.name), fmt::join(changed_statistics, ", ")));
        }
    }

    return commands;
}

/// The definition of a table as it is now: the object is replaced by every `ALTER`.
StorageMetadataPtr getCurrentMetadata(const StoragePtr & table)
{
    if (!table)
        return nullptr;
    const auto handle = table->getInMemoryMetadataPtr(nullptr, /*bypass_metadata_cache=*/ false);
    StorageMetadataPtr res = handle;
    return res;
}

}

void MySQLReplicationHandler::copyLocalChanges(
    const StorageInMemoryMetadata & changed, const StorageInMemoryMetadata & original, const String & target) const
{
    const Strings alter_commands = getCommandsOfLocalChanges(changed, original);
    if (alter_commands.empty())
        return;

    /// The definitions are of the queries of the users and can have what must not be in the log as it is written
    /// (a key in an expression of a projection, for one): the queries are logged as all the queries are, without it.
    LOG_DEBUG(log, "Making {} changes in the definition of the table {}, as they were made by `ALTER TABLE` "
        "in the table which it replaces", alter_commands.size(), target);
    for (const auto & command : alter_commands)
        executeInternalQuery(
            fmt::format("ALTER TABLE {}.{} {}", backQuote(getDatabaseName()), backQuote(target), command), /*log_query=*/ false);
}

void MySQLReplicationHandler::dropNestedTable(const String & nested_name)
{
    if (!tryGetNestedTable(nested_name))
        return;
    executeInternalQuery(fmt::format("DROP TABLE IF EXISTS {}.{} SYNC", backQuote(getDatabaseName()), backQuote(nested_name)));
}

void MySQLReplicationHandler::dropRemovedTable(const String & table) const
{
    /// The lock of the name of the table is held by the query which calls this method.
    LOG_DEBUG(log, "Dropping the table {} which is not replicated anymore", table);
    dropTableUnderLockOfName(table);
}

void MySQLReplicationHandler::dropTableUnderLockOfName(const String & nested_name) const
{
    auto drop_query = make_intrusive<ASTDropQuery>();
    drop_query->setDatabase(getDatabaseName());
    drop_query->setTable(nested_name);
    drop_query->kind = ASTDropQuery::Kind::Drop;
    drop_query->if_exists = true;
    drop_query->sync = true;
    drop_query->no_ddl_lock = true;

    /// The interpreter does not own the context.
    auto query_context = createQueryContext();
    InterpreterDropQuery(drop_query, query_context).execute();
}

void MySQLReplicationHandler::renameNestedTable(const String & from, const String & to)
{
    executeInternalQuery(fmt::format("RENAME TABLE {}.{} TO {}.{}",
        backQuote(getDatabaseName()), backQuote(from), backQuote(getDatabaseName()), backQuote(to)));
}

bool MySQLReplicationHandler::publishNestedTable(const String & from, const String & to)
{
    /// `EXCHANGE TABLES` if the table exists and `RENAME TABLE` if it does not: which one, is decided under the locks
    /// of the names of the tables.
    ASTRenameQuery::Element element
    {
        ASTRenameQuery::Table{make_intrusive<ASTIdentifier>(getDatabaseName()), make_intrusive<ASTIdentifier>(from)},
        ASTRenameQuery::Table{make_intrusive<ASTIdentifier>(getDatabaseName()), make_intrusive<ASTIdentifier>(to)}
    };
    auto rename_query = make_intrusive<ASTRenameQuery>(ASTRenameQuery::Elements{std::move(element)});
    rename_query->exchange = false;
    rename_query->rename_if_cannot_exchange = true;

    LOG_DEBUG(log, "Putting the table {} in the place of the table {}", from, to);
    /// The interpreter does not own the context.
    auto query_context = createQueryContext();
    InterpreterRenameQuery interpreter(rename_query, query_context);
    interpreter.execute();
    return !interpreter.renamedInsteadOfExchange();
}

void MySQLReplicationHandler::dropTemporaryTables()
{
    Names names;
    for (auto iterator = database.getTablesIterator(createQueryContext()); iterator->isValid(); iterator->next())
        if (iterator->name().starts_with(temporary_table_prefix))
            names.push_back(iterator->name());

    for (const auto & name : names)
        dropNestedTable(name);
}

void MySQLReplicationHandler::insertIntoNestedTable(const String & nested_name, Block block)
{
    auto nested = tryGetNestedTable(nested_name);
    if (!nested)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The table {}.{} does not exist, while it has to receive the rows of the table {} of MySQL",
            getDatabaseName(), nested_name, nested_name);

    auto insert_context = createQueryContext();

    auto insert = make_intrusive<ASTInsertQuery>();
    insert->table_id = nested->getStorageID();
    auto insert_columns = make_intrusive<ASTExpressionList>();
    for (const auto & column : block)
        insert_columns->children.push_back(make_intrusive<ASTIdentifier>(column.name));
    insert->columns = insert_columns;

    InterpreterInsertQuery interpreter(
        insert, insert_context, /*allow_materialized_=*/ true, /*no_squash_=*/ false, /*no_destination=*/ false, /*async_insert_=*/ false);
    auto io = interpreter.execute();

    /// The types of the columns of the table can differ from the types which the values of MySQL have by default:
    /// they can be chosen in the definition of the database.
    const auto & target_header = io.pipeline.getHeader();
    auto converting_actions = ActionsDAG::makeConvertingActions(
        block.getColumnsWithTypeAndName(), target_header.getColumnsWithTypeAndName(), ActionsDAG::MatchColumnsMode::Name, insert_context);
    ExpressionActions(std::move(converting_actions)).execute(block);

    const size_t rows = block.rows();
    auto source = std::make_shared<SourceFromSingleChunk>(std::make_shared<const Block>(block.cloneEmpty()), Chunk(block.getColumns(), rows));
    io.pipeline.complete(Pipe(std::move(source)));

    CompletedPipelineExecutor executor(io.pipeline);
    executor.execute();
}

String MySQLReplicationHandler::normalizeTableName(const String & name) const
{
    return server_info.lower_case_table_names ? Poco::toLower(name) : name;
}

bool MySQLReplicationHandler::isTableWanted(const String & table) const
{
    /// `table` is a name as `normalizeTableName` gives it. The names of the lists are as they are written in the settings:
    /// they are compared as the server compares the names of the tables.
    auto contains = [&](const NameSet & list)
    {
        if (list.contains(table))
            return true;
        return server_info.lower_case_table_names
            && std::ranges::any_of(list, [&](const String & name) { return normalizeTableName(name) == table; });
    };

    /// A table which a query has detached permanently is in the list of the excluded tables of the settings already.
    if (contains(exclude_tables) || isTableRemoved(table))
        return false;
    return include_tables.empty() || contains(include_tables);
}

bool MySQLReplicationHandler::hasBrokenTables() const
{
    return std::ranges::any_of(state.tables, [](const auto & table) { return table.second.status == TableState::Status::Broken; });
}

MySQLReplicationHandler::TableBuffer & MySQLReplicationHandler::getBuffer(const String & table)
{
    auto it = buffers.find(table);
    if (it != buffers.end() && !it->second.columns.empty())
        return it->second;

    auto & buffer = buffers[table];
    const auto & schema = state.tables.at(table).schema;

    ColumnsWithTypeAndName header_columns;
    for (const auto & column : schema.columns)
        header_columns.emplace_back(getClickHouseType(column.type, column.nullable), column.name);
    header_columns.emplace_back(make_intrusive<DataTypeUInt8>(), is_deleted_column_name);
    header_columns.emplace_back(make_intrusive<DataTypeUInt64>(), version_column_name);
    buffer.header = Block(std::move(header_columns));
    buffer.columns = buffer.header.cloneEmptyColumns();

    /// A change of a column which the place of the row in the table depends on makes another row,
    /// so the old one has to be marked as deleted.
    NameSet identity_names(schema.key_columns.begin(), schema.key_columns.end());
    if (auto nested = tryGetNestedTable(table))
    {
        auto metadata = nested->getInMemoryMetadataPtr(getContext(), false);
        for (const auto & name : metadata->getColumnsRequiredForSortingKey())
            identity_names.insert(name);
        for (const auto & name : metadata->getColumnsRequiredForPartitionKey())
            identity_names.insert(name);
    }

    buffer.identity_columns.clear();
    for (size_t i = 0; i < schema.columns.size(); ++i)
        if (identity_names.contains(schema.columns[i].name))
            buffer.identity_columns.push_back(i);

    return buffer;
}

void MySQLReplicationHandler::resetBuffer(const String & table)
{
    auto it = buffers.find(table);
    if (it == buffers.end())
        return;

    it->second.columns.clear();
    it->second.decoder.reset();
    it->second.transaction_rows = 0;
    it->second.transaction_is_partially_written = false;
    updateBufferedSizes();
}

void MySQLReplicationHandler::recoverUnfinishedRename()
{
    if (state.tables_of_unfinished_rename.empty())
        return;

    /// The server has stopped while a `RENAME TABLE` statement was being applied: some tables of ClickHouse are renamed
    /// and some are not, and the saved state is of the time before the statement. Which table of ClickHouse is which
    /// is not known anymore, so the tables with the names of the statement are dropped. The ones which MySQL has
    /// under these names now are found as new tables and are read; the statement, which is read from the binary log
    /// again, does not touch what is read after it.
    LOG_WARNING(log, "A statement which renames the tables {} was not applied to its end: these tables are read from MySQL again",
        fmt::join(state.tables_of_unfinished_rename, ", "));

    for (const auto & table : state.tables_of_unfinished_rename)
    {
        dropNestedTable(table);
        forgetTable(table);
    }

    state.tables_of_unfinished_rename.clear();
    saveState();
}

void MySQLReplicationHandler::updateBufferedSizes()
{
    buffered_rows = 0;
    buffered_bytes = 0;
    for (const auto & [_, buffer] : buffers)
    {
        buffered_rows += buffer.rows();
        buffered_bytes += buffer.bytes();
    }
}

String MySQLReplicationHandler::getUnsupportedReason(const String & table, const TableSchema & schema) const
{
    /// MySQL allows almost any name of a table, also this one.
    if (table.starts_with(temporary_table_prefix))
        return fmt::format(
            "the name of the table begins with `{}`: the tables with such names are the ones into which the engine reads "
            "the tables of MySQL before they take their places", temporary_table_prefix);

    for (const auto & column : schema.columns)
        if (equalsCaseInsensitive(column.name, version_column_name) || equalsCaseInsensitive(column.name, is_deleted_column_name))
            return fmt::format(
                "the table has the column {}: a column with this name is added to every table by the engine", column.name);

    /// The key is the best one which the table has: if its values cannot identify the rows here, no key of the table can.
    return schema.getReasonKeyCannotIdentifyRows(schema.key_columns);
}

void MySQLReplicationHandler::markTableBroken(const String & table, const String & message)
{
    auto it = state.tables.find(table);
    if (it == state.tables.end())
        return;

    LOG_ERROR(log, "The replication of the table {} is stopped: {}. The other tables are not affected. "
        "To read the table from MySQL again, run `SYSTEM RESTART REPLICA {}.{}`",
        table, message, backQuote(getDatabaseName()), backQuote(table));

    it->second.status = TableState::Status::Broken;
    it->second.message = message;
    resetBuffer(table);
    state_is_changed = true;
}

void MySQLReplicationHandler::markTableSkipped(const String & table, const String & message)
{
    LOG_WARNING(log, "The table {} is not replicated: {}", table, message);

    auto & table_state = state.tables[table];
    table_state.status = TableState::Status::Skipped;
    table_state.message = message;
    table_state.schema = TableSchema();
    table_state.snapshot_begin.reset();
    table_state.snapshot_end.reset();
    resetBuffer(table);
    state_is_changed = true;
}

void MySQLReplicationHandler::scheduleSnapshot(const String & table, const String & reason)
{
    LOG_INFO(log, "The table {} will be read from MySQL: {}", table, reason);

    auto & table_state = state.tables[table];
    table_state.status = TableState::Status::Snapshot;
    table_state.message = reason;
    resetBuffer(table);
    state_is_changed = true;
}

void MySQLReplicationHandler::forgetTable(const String & table)
{
    /// Nothing is kept about a table which is not there anymore: the names of the tables come and go
    /// (the tools for online schema changes make a table with a new name for every change), and what is kept
    /// by a name would grow for all the time while the replication works.
    buffers.erase(table);
    rows_written.erase(table);
    rows_read.erase(table);
    updateBufferedSizes();

    state.tables.erase(table);
    state_is_changed = true;
}

bool MySQLReplicationHandler::hasPendingSnapshots() const
{
    return std::ranges::any_of(state.tables, [](const auto & table) { return table.second.status == TableState::Status::Snapshot; });
}

void MySQLReplicationHandler::snapshotPendingTables()
{
    auto get_pending = [&]
    {
        Names pending;
        for (const auto & [name, table] : state.tables)
            if (table.status == TableState::Status::Snapshot)
                pending.push_back(name);
        return pending;
    };

    Names pending = get_pending();
    if (pending.empty())
    {
        /// The mark could be left by an attempt which has failed, with the tables which are not to be read anymore.
        std::lock_guard lock(info_mutex);
        if (has_pending_snapshots)
        {
            has_pending_snapshots = false;
            info_condition.notify_all();
        }
        return;
    }

    {
        std::lock_guard lock(info_mutex);
        info.status = "Snapshot";
        has_pending_snapshots = true;
    }

    /// The rows which are collected are of the positions before this one.
    flush();

    for (size_t round = 0; !pending.empty(); ++round)
    {
        if (round == max_snapshot_rounds)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "Cannot read the tables {} from MySQL: their structure is changed again and again while they are read",
                fmt::join(pending, ", "));

        throwIfStopped();
        Connection connection(connection_parameters);
        snapshotTables(connection, pending);
        pending = get_pending();
    }

    saveState();
    updateInfo();

    {
        std::lock_guard lock(info_mutex);
        has_pending_snapshots = false;
        /// The tables are read, and the binary log is read again (at the start, the status is set when the reading starts).
        info.status = "Replicating";
        info_condition.notify_all();
    }

    /// The server may have closed the connection which reads the binary log while it was not read.
    restart_stream = true;
}

void MySQLReplicationHandler::snapshotTables(Connection & connection, const Names & tables)
{
    const String mysql_database = backQuoteMySQL(connection_parameters.database);

    connection.execute("SET SESSION TRANSACTION ISOLATION LEVEL REPEATABLE READ");

    /// The tables are read in a transaction with a snapshot, and the position of the binary log which corresponds
    /// to the snapshot has to be known. There are three ways.
    Position begin;
    Position end;
    MapWithMemoryTracking<String, FetchedTableSchema> schemas;

    if (state.use_gtid)
    {
        /// With GTIDs nothing is locked. The set of the transactions which are executed is read before the snapshot is taken
        /// and after it: the snapshot has all the transactions of the first set and may have the ones which are only
        /// in the second set. The changes of the latter are applied again, which does no harm.
        begin = connection.getPosition(server_info);
        connection.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT");
        schemas = connection.getTableSchemas(tables, server_info);
        end = connection.getPosition(server_info);
    }
    else
    {
        connection.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT");
        if (auto snapshot_position = connection.tryGetSnapshotPosition())
        {
            /// MariaDB and Percona Server tell the position of the snapshot.
            begin = *snapshot_position;
            schemas = connection.getTableSchemas(tables, server_info);
            end = connection.getPosition(server_info);
        }
        else
        {
            /// Otherwise the writes to the tables are blocked for the moment in which the snapshot is taken
            /// and the position is read. This is the only case in which something is locked in MySQL.
            connection.execute("ROLLBACK");

            Connection lock_connection(connection_parameters);
            /// Not to wait for a long transaction forever, with the other writers waiting behind.
            lock_connection.execute("SET SESSION lock_wait_timeout = 30");

            /// A table can be dropped or created while the tables are being locked. A table which exists and
            /// is not locked could be written to between the snapshot and the position, and a table which is taken
            /// for a dropped one could have been created before the position: the statement which has created it
            /// would not be read. So the tables are listed again under the locks, and if a table which is not
            /// locked is there, everything is repeated.
            static constexpr size_t max_attempts = 10;
            static constexpr int error_no_such_table = 1146;

            for (size_t attempt = 1;; ++attempt)
            {
                throwIfStopped();

                Names existing;
                for (const auto & [name, _] : lock_connection.getTableSchemas(tables, server_info))
                    existing.push_back(name);

                if (!existing.empty())
                {
                    String lock_query = "LOCK TABLES ";
                    for (size_t i = 0; i < existing.size(); ++i)
                    {
                        if (i)
                            lock_query += ", ";
                        lock_query += mysql_database + "." + backQuoteMySQL(existing[i]) + " READ";
                    }

                    try
                    {
                        lock_connection.execute(lock_query);
                    }
                    catch (const mysqlxx::BadQuery & e)
                    {
                        /// A table was dropped after the tables were listed.
                        if (e.errnum() == error_no_such_table && attempt < max_attempts)
                            continue;

                        /// The reason is in the message of MySQL; what can be done about it is not.
                        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                            "Cannot lock the tables of the database {} of MySQL for writes: {}. "
                            "Without GTIDs, MySQL tells which position of the binary log a snapshot corresponds to "
                            "only while the tables are not written to. Grant the `LOCK TABLES` privilege on the database "
                            "to the user {}, or enable GTIDs in MySQL (`gtid_mode = ON`): then nothing is locked",
                            connection_parameters.database, e.displayText(), connection_parameters.user);
                    }
                }

                connection.execute("START TRANSACTION WITH CONSISTENT SNAPSHOT");
                begin = lock_connection.getPosition(server_info);
                end = begin;
                schemas = connection.getTableSchemas(tables, server_info);

                if (!existing.empty())
                    lock_connection.execute("UNLOCK TABLES");

                const bool all_tables_were_locked = std::ranges::all_of(schemas, [&](const auto & schema)
                {
                    return std::ranges::find(existing, schema.first) != existing.end();
                });
                if (all_tables_were_locked)
                    break;

                connection.execute("ROLLBACK");
                if (attempt >= max_attempts)
                    throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                        "Cannot lock the tables of the database {} of MySQL to read them: "
                        "the tables are created while the other ones are being locked, {} times in a row",
                        connection_parameters.database, max_attempts);
            }
        }
    }

    for (const auto & original_name : tables)
    {
        throwIfStopped();

        /// A query has detached the table permanently while the other tables were being read.
        if (isTableRemoved(original_name))
        {
            forgetTable(original_name);
            continue;
        }

        /// The names are compared as MySQL has them.
        auto it = schemas.find(original_name);
        if (it == schemas.end())
        {
            for (auto candidate = schemas.begin(); candidate != schemas.end(); ++candidate)
            {
                if (normalizeTableName(candidate->first) == original_name)
                {
                    it = candidate;
                    break;
                }
            }
        }

        const String & table = original_name;

        if (it == schemas.end())
        {
            /// The table is not in MySQL (anymore): if it is created, the statement will be in the binary log.
            LOG_INFO(log, "The table {} does not exist in MySQL", table);
            dropNestedTable(table);
            forgetTable(table);
            continue;
        }

        const String mysql_table = it->first;
        const auto & fetched = it->second;

        if (!fetched.error.empty())
        {
            dropNestedTable(table);
            markTableSkipped(table, fetched.error);
            continue;
        }

        if (const String reason = getUnsupportedReason(table, fetched.schema); !reason.empty())
        {
            dropNestedTable(table);
            markTableSkipped(table, reason);
            continue;
        }

        const TableSchema & schema = fetched.schema;
        const String temporary_name = temporary_table_prefix + table;

        dropNestedTable(temporary_name);

        /// The table which is replaced, if the table is read again, and its definition as it is now. The reference
        /// is released before the table is dropped: a synchronous drop waits until nothing else holds the table.
        StoragePtr replaced_table = tryGetNestedTable(table);
        const StorageMetadataPtr replaced_metadata = getCurrentMetadata(replaced_table);

        try
        {
            createNestedTable(temporary_name, table, schema);
        }
        catch (const Exception & e)
        {
            /// The memory or a disk: the replica, if there is one, stays, and the table is read again when it is retried.
            if (isErrorOfResources(e))
            {
                dropNestedTable(temporary_name);
                throw;
            }

            /// A name of a column which ClickHouse does not allow, for one: the other tables are not affected.
            replaced_table.reset();
            dropNestedTable(temporary_name);
            dropNestedTable(table);
            markTableSkipped(table, fmt::format("the table cannot be created in ClickHouse: {}", e.message()));
            continue;
        }

        if (replaced_metadata && state.tables.contains(table))
        {
            /// What `ALTER TABLE` of ClickHouse has changed in the table is kept. It is done before the rows are read,
            /// so that the parts of the new table have the indexes and the projections.
            try
            {
                const StorageMetadataPtr new_metadata = getCurrentMetadata(tryGetNestedTable(temporary_name));
                copyLocalChanges(*replaced_metadata, *new_metadata, temporary_name);
            }
            catch (const Exception & e)
            {
                /// An index of a column which the table of MySQL does not have anymore, for one. The table stays
                /// as it is, with its indexes: they are not dropped without a word.
                dropNestedTable(temporary_name);
                markTableBroken(table, fmt::format(
                    "the table cannot be read from MySQL again with the indexes, the projections, the statistics, the TTL, "
                    "the settings and the comments which it has got in ClickHouse: {}. Change them with `ALTER TABLE`, "
                    "so that they fit the table as it is in MySQL now, and read the table again", e.message()));
                continue;
            }
        }

        try
        {
            dumpTable(connection, mysql_table, schema, temporary_name);
        }
        catch (const Exception & e)
        {
            /// The rows cannot be written to the table, and reading it again gives the same rows.
            if (isErrorOfRows(e))
            {
                dropNestedTable(temporary_name);
                markTableBroken(table, fmt::format("the rows of the table which are read from MySQL cannot be written to it: {}", e.message()));
                continue;
            }

            /// A type or a character set which cannot be converted.
            if (e.code() != ErrorCodes::NOT_IMPLEMENTED && e.code() != ErrorCodes::SUPPORT_IS_DISABLED
                && e.code() != ErrorCodes::CANNOT_CREATE_CHARSET_CONVERTER)
                throw;

            replaced_table.reset();
            dropNestedTable(temporary_name);
            dropNestedTable(table);
            markTableSkipped(table, e.message());
            continue;
        }

        /// A change of the structure while the table was read makes what was read useless:
        /// the snapshot does not protect from it.
        auto schemas_after = connection.getTableSchemas({mysql_table}, server_info);
        auto after = schemas_after.find(mysql_table);
        if (after == schemas_after.end() || after->second.schema != schema)
        {
            LOG_INFO(log, "The structure of the table {} was changed while the table was read from MySQL, it will be read again", table);
            dropNestedTable(temporary_name);
            continue;
        }

        /// The table is put in its place: instead of the table which is there, if there is one. A query could
        /// detach the table permanently while it was being read. The query and the rename hold the lock of the name
        /// of the table, and the database refuses the rename if the query was first: the table must not appear
        /// again after the query has returned.
        bool is_replaced = false;
        try
        {
            is_replaced = publishNestedTable(temporary_name, table);
        }
        catch (...)
        {
            if (!isTableRemoved(table))
                throw;

            /// The table is not to be read again: the rest is done when the request of the query is taken.
            LOG_INFO(log, "The table {} was detached permanently while it was being read from MySQL", table);
            dropNestedTable(temporary_name);
            forgetTable(table);
            continue;
        }

        /// A query could change the replaced table (`ALTER TABLE ... ADD INDEX`, for one) while the table was read.
        /// The replaced table has the temporary name now. A query which had found it before the exchange and comes
        /// to it after is refused by `StorageMaterializedMySQL::checkAlterIsPossible`: the query holds the lock
        /// of the name under which it has found the table, and the exchange has held it too. A query which waits
        /// for a mutation of the table does it without that lock, and then takes the lock of the name which the table
        /// has at that moment. So the last look at the replaced table and its drop are under the lock of the temporary
        /// name: such a query has changed the table before it, or it fails because the table is dropped.
        StorageMetadataPtr final_metadata;
        if (is_replaced)
        {
            auto lock_of_name = DatabaseCatalog::instance().getDDLGuard(getDatabaseName(), temporary_name, nullptr);
            final_metadata = getCurrentMetadata(replaced_table);
            replaced_table.reset();
            dropTableUnderLockOfName(temporary_name);
        }

        /// What was changed in the replaced table since its definition was copied is made in the new one.
        String error_of_local_changes;
        if (final_metadata && replaced_metadata && final_metadata != replaced_metadata)
        {
            try
            {
                copyLocalChanges(*final_metadata, *replaced_metadata, table);
            }
            catch (const Exception & e)
            {
                error_of_local_changes = e.message();
            }
        }

        auto & table_state = state.tables[table];
        table_state.status = TableState::Status::Replicating;
        table_state.message.clear();
        table_state.schema = schema;
        table_state.snapshot_begin = begin;
        table_state.snapshot_end = end;
        resetBuffer(table);

        if (!error_of_local_changes.empty())
            markTableBroken(table, fmt::format(
                "the table was changed with `ALTER TABLE` in ClickHouse while it was read from MySQL again, and the change "
                "cannot be made in the table which was read: {}", error_of_local_changes));

        saveState();
        updateInfo();

        LOG_INFO(log, "The table {} is read from MySQL at the position {}", table, begin.toString(state.use_gtid));
    }

    connection.execute("COMMIT");
}

void MySQLReplicationHandler::dumpTable(Connection & connection, const String & table, const TableSchema & schema, const String & nested_name)
{
    VectorWithMemoryTracking<ValueConverter> converters;
    converters.reserve(schema.columns.size());

    ColumnsWithTypeAndName header_columns;
    String select_list;
    for (const auto & column : schema.columns)
    {
        auto & converter = converters.emplace_back(column);
        converter.setKeyColumn(schema.isKeyColumn(column.name));
        header_columns.emplace_back(converter.getType(), column.name);
        if (!select_list.empty())
            select_list += ", ";
        select_list += converter.getSelectExpression();
    }
    header_columns.emplace_back(make_intrusive<DataTypeUInt8>(), is_deleted_column_name);
    header_columns.emplace_back(make_intrusive<DataTypeUInt64>(), version_column_name);
    const Block header(std::move(header_columns));

    /// All the rows which are read have one version: the changes from the binary log have larger ones.
    const UInt64 version = next_version;
    ++next_version;
    if (next_version > state.next_version)
    {
        state.next_version = next_version + version_reservation;
        saveState();
    }

    const size_t data_columns = converters.size();
    MutableColumns columns = header.cloneEmptyColumns();
    size_t bytes = 0;
    size_t total_rows = 0;

    /// How far the reading of a large table has got is seen in the system table.
    Stopwatch info_watch;
    rows_read[table] = 0;

    auto write_block = [&]
    {
        const size_t rows = columns[0]->size();
        assert_cast<ColumnUInt8 &>(*columns[data_columns]).getData().resize_fill(rows, 0);
        assert_cast<ColumnUInt64 &>(*columns[data_columns + 1]).getData().resize_fill(rows, version);

        insertIntoNestedTable(nested_name, header.cloneWithColumns(std::move(columns)));
        columns = header.cloneEmptyColumns();
        bytes = 0;
        total_rows += rows;

        rows_read[table] = total_rows;
        if (info_watch.elapsedSeconds() >= 1)
        {
            updateInfo();
            info_watch.restart();
        }
    };

    const String query = fmt::format("SELECT {} FROM {}.{}", select_list, backQuoteMySQL(connection_parameters.database), backQuoteMySQL(table));
    LOG_DEBUG(log, "Reading the table {} from MySQL: {}", table, query);

    connection.query(query, [&](const mysqlxx::Row & row)
    {
        if (row.size() != data_columns)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "MySQL has returned {} columns of the table {} instead of {}", row.size(), table, data_columns);

        for (size_t i = 0; i < data_columns; ++i)
        {
            auto value = row[i];
            if (value.isNull())
            {
                converters[i].insertNull(*columns[i]);
            }
            else
            {
                converters[i].insertFromText(*columns[i], std::string_view(value.data(), value.size()));
                bytes += value.size();
            }
        }

        if (columns[0]->size() >= snapshot_block_rows || bytes >= snapshot_block_bytes)
        {
            throwIfStopped();
            write_block();
        }
    });

    if (!columns[0]->empty())
        write_block();

    LOG_DEBUG(log, "Read {} rows of the table {} from MySQL", total_rows, table);
}

String MySQLReplicationHandler::getTimeOfStatementInSession(UInt32 statement_time, const String & session_time_zone) const
{
    /// A fixed offset from UTC, `+03:00`: it is applied here.
    if (session_time_zone.size() >= 5 && (session_time_zone[0] == '+' || session_time_zone[0] == '-'))
    {
        const size_t colon = session_time_zone.find(':');
        UInt32 hours = 0;
        UInt32 minutes = 0;
        if (colon != String::npos && tryParse(hours, session_time_zone.data() + 1, colon - 1)
            && tryParse(minutes, session_time_zone.data() + colon + 1, session_time_zone.size() - colon - 1))
        {
            const Int64 offset = (static_cast<Int64>(hours) * 3600 + minutes * 60) * (session_time_zone[0] == '-' ? -1 : 1);
            WriteBufferFromOwnString out;
            writeDateTimeText(static_cast<time_t>(static_cast<Int64>(statement_time) + offset), out, DateLUT::instance("UTC"));
            return out.str();
        }
    }

    /// A named time zone, or the time zone of the system of the server (also when the event does not tell
    /// the time zone of the session): the server knows what its clock shows at that moment.
    Connection connection(connection_parameters);
    connection.execute("SET time_zone = " + quoteMySQLString(session_time_zone.empty() ? "SYSTEM" : session_time_zone));
    auto value = connection.queryValue(fmt::format("SELECT DATE_FORMAT(FROM_UNIXTIME({}), '%Y-%m-%d %H:%i:%s')", statement_time));
    if (!value)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "MySQL has not told the time {} in the time zone {}", statement_time, session_time_zone);
    return *value;
}

void MySQLReplicationHandler::alterNestedTable(
    const String & table, const TableSchema & old_schema, const TableSchema & new_schema,
    const VectorWithMemoryTracking<std::pair<String, String>> & renamed_columns, const VectorWithMemoryTracking<AlterAction> & actions, UInt32 statement_time, const String & session_time_zone, UInt32 statement_microseconds)
{
    auto nested = tryGetNestedTable(table);
    if (!nested)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "The table {}.{} does not exist", getDatabaseName(), table);

    const String quoted_table = backQuote(getDatabaseName()) + "." + backQuote(table);

    /// What the table has by now. The statement could have been applied before a failure, in whole or in part:
    /// every step is done only if it is not done yet.
    auto get_columns = [&]
    {
        /// The table can be detached permanently between the steps: it is detached at once, and it is
        /// removed from the replication when the commands are processed.
        auto current_table = tryGetNestedTable(table);
        if (!current_table)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR, "The table {}.{} does not exist", getDatabaseName(), table);
        auto metadata = current_table->getInMemoryMetadataPtr(getContext(), false);
        return metadata->getColumns();
    };

    for (const auto & [old_name, new_name] : renamed_columns)
    {
        auto columns = get_columns();
        if (columns.has(old_name) && !columns.has(new_name))
            executeInternalQuery(fmt::format("ALTER TABLE {} RENAME COLUMN {} TO {}", quoted_table, backQuote(old_name), backQuote(new_name)));
    }

    auto get_new_name = [&](const String & old_name)
    {
        for (const auto & [from, to] : renamed_columns)
            if (from == old_name)
                return to;
        return old_name;
    };

    for (const auto & old_column : old_schema.columns)
    {
        const String name = get_new_name(old_column.name);
        if (!new_schema.tryGetColumn(name) && get_columns().has(name))
            executeInternalQuery(fmt::format("ALTER TABLE {} DROP COLUMN {}", quoted_table, backQuote(name)));
    }

    for (size_t i = 0; i < new_schema.columns.size(); ++i)
    {
        const auto & column = new_schema.columns[i];
        const DataTypePtr type = getColumnType(table, column);
        auto columns = get_columns();

        if (!columns.has(column.name))
        {
            /// The rows which the table has get the default value of the new column, as they do in MySQL.
            String default_clause;
            for (const auto & action : actions)
            {
                if (action.kind != AlterAction::Kind::AddColumn || !equalsCaseInsensitive(action.column.name, column.name))
                    continue;

                String default_text;
                bool has_default = false;
                switch (action.column_default.kind)
                {
                    case ColumnDefaultValue::Kind::Literal:
                        default_text = action.column_default.value;
                        has_default = true;
                        break;
                    case ColumnDefaultValue::Kind::CurrentTimestamp:
                    {
                        /// A `TIMESTAMP` is a point in time, whose text is in UTC here, as when the tables are read.
                        /// The other types have what the clock of the session of the statement showed.
                        if (column.type.kind == ColumnDataType::Kind::Timestamp)
                        {
                            WriteBufferFromOwnString out;
                            writeDateTimeText(statement_time, out, DateLUT::instance("UTC"));
                            default_text = out.str();
                        }
                        else
                        {
                            default_text = getTimeOfStatementInSession(statement_time, session_time_zone);
                        }

                        /// The fraction of the second, as many digits of it as the column has.
                        if (column.type.scale > 0)
                            default_text += fmt::format(".{:06}", statement_microseconds);
                        has_default = true;
                        break;
                    }
                    case ColumnDefaultValue::Kind::None:
                        /// The implicit default values which differ from the default values of the types of ClickHouse.
                        if (!column.nullable && column.type.kind == ColumnDataType::Kind::Enum && !column.type.values.empty())
                        {
                            default_text = column.type.values.front();
                            has_default = true;
                        }
                        else if (!column.nullable && column.type.kind == ColumnDataType::Kind::Date)
                        {
                            default_text = "0000-00-00";
                            has_default = true;
                        }
                        else if (!column.nullable
                            && (column.type.kind == ColumnDataType::Kind::DateTime || column.type.kind == ColumnDataType::Kind::Timestamp))
                        {
                            default_text = "0000-00-00 00:00:00";
                            has_default = true;
                        }
                        else if (!column.nullable && column.type.kind == ColumnDataType::Kind::Binary)
                        {
                            /// An empty string which is padded with zero bytes.
                            default_text = String(column.type.length, '\0');
                            has_default = true;
                        }
                        break;
                    case ColumnDefaultValue::Kind::Null:
                    case ColumnDefaultValue::Kind::Expression:
                        break;
                }

                if (has_default && column.type.kind == ColumnDataType::Kind::Bit)
                {
                    /// A value of `BIT` is read from MySQL as bytes, but its default value is written as a number.
                    default_clause = " DEFAULT " + toString(parse<UInt64>(default_text));
                }
                else if (has_default)
                {
                    /// The same conversion as for the values which are read from MySQL as text.
                    ValueConverter converter(column);
                    auto default_column = converter.getType()->createColumn();
                    converter.insertFromText(*default_column, default_text, /*strings_are_bytes_of_column=*/ false);
                    default_clause = " DEFAULT " + applyVisitor(FieldVisitorToString(), (*default_column)[0]);
                }
            }

            const String position = i == 0 ? " FIRST" : " AFTER " + backQuote(new_schema.columns[i - 1].name);
            executeInternalQuery(fmt::format("ALTER TABLE {} ADD COLUMN {} {}{}{}",
                quoted_table, backQuote(column.name), type->getName(), default_clause, position));
            continue;
        }

        const auto existing_type = columns.get(column.name).type;
        if (existing_type->equals(*type))
            continue;

        /// A column which has become not nullable in MySQL becomes not nullable here as well: the change is applied
        /// only if MySQL has not converted the values (in the strict mode a statement fails if there are nulls),
        /// otherwise the table is read from MySQL again. ClickHouse requires a default value for such a change
        /// (there are no nulls to replace with it): the default value of the type, which is removed afterwards.
        if (existing_type->isNullable() && removeNullable(existing_type)->equals(*type) && !columns.get(column.name).default_desc.expression)
        {
            executeInternalQuery(fmt::format("ALTER TABLE {} MODIFY COLUMN {} {} DEFAULT defaultValueOfTypeName({})",
                quoted_table, backQuote(column.name), type->getName(), quoteString(type->getName())));
            executeInternalQuery(fmt::format("ALTER TABLE {} MODIFY COLUMN {} REMOVE DEFAULT", quoted_table, backQuote(column.name)));
            continue;
        }

        executeInternalQuery(fmt::format("ALTER TABLE {} MODIFY COLUMN {} {}", quoted_table, backQuote(column.name), type->getName()));
    }

    /// The columns are in the order in which they are in MySQL: this is what `SELECT *` shows.
    for (size_t i = 0; i < new_schema.columns.size(); ++i)
    {
        const String & name = new_schema.columns[i].name;
        const String expected_previous = i == 0 ? String() : new_schema.columns[i - 1].name;

        String actual_previous;
        DataTypePtr actual_type;
        for (const auto & existing : get_columns())
        {
            if (existing.name == name)
            {
                actual_type = existing.type;
                break;
            }
            actual_previous = existing.name;
        }

        /// The type is the one which the column has: only the place of the column changes.
        if (actual_type && actual_previous != expected_previous)
            executeInternalQuery(fmt::format("ALTER TABLE {} MODIFY COLUMN {} {} {}", quoted_table, backQuote(name), actual_type->getName(),
                i == 0 ? String("FIRST") : "AFTER " + backQuote(expected_previous)));
    }
}

void MySQLReplicationHandler::waitUntilSynchronized(
    UInt64 timeout_ms, const std::function<bool(const String &)> & is_table_visible, bool last_error_is_visible)
{
    /// What is committed in MySQL by now.
    Position target;
    bool use_gtid = false;
    bool target_has_gtid_mode = false;
    String target_server_identity;
    {
        Connection connection(connection_parameters);
        auto current_server_info = connection.getServerInfo();
        target = connection.getPosition(current_server_info);
        target_has_gtid_mode = current_server_info.gtid_mode;
        target_server_identity = current_server_info.identity;
    }

    std::unique_lock lock(info_mutex);
    use_gtid = info.use_gtid;

    /// The position of MySQL is compared with the position of the replication only if they are positions in the same
    /// sequence: the replication itself fails on such a server (`runAttempt`), but the position which it has reached
    /// before is still here, and an empty set of GTIDs of a server without them is contained in any set.
    bool is_incomparable = false;
    auto check_comparable = [&]
    {
        if (use_gtid)
            is_incomparable = !target_has_gtid_mode;
        else
            is_incomparable = synchronized_server_identity != target_server_identity;
        return !is_incomparable;
    };

    auto is_reached = [&]
    {
        /// The tables which are detached by queries are not forgotten yet, or the lists of the tables are changed
        /// and the tables do not correspond to them yet.
        if (!has_synchronized_position || has_pending_snapshots || has_removed_tables || applied_lists_version < requested_lists_version)
            return false;
        if (!check_comparable())
            return true;
        if (use_gtid)
            return synchronized_position.gtid_set.contains(target.gtid_set);
        return !synchronized_position.file.empty()
            && compareFilePositions(synchronized_position.file, synchronized_position.offset, target.file, target.offset) >= 0;
    };

    const bool reached = info_condition.wait_for(lock, std::chrono::milliseconds(timeout_ms), [&]
    {
        use_gtid = info.use_gtid;
        return stop_requested.load() || is_reached();
    });

    if (stop_requested)
        throw Exception(ErrorCodes::ABORTED, "The replication of the database {} is stopped", getDatabaseName());

    if (is_incomparable)
    {
        if (use_gtid)
            throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
                "The position of the replication of the database {} is a set of GTIDs, but the MySQL server {}:{} does not have GTIDs enabled",
                getDatabaseName(), connection_parameters.host, connection_parameters.port);
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The position of the replication of the database {} is a position in the binary log of the MySQL server {}, "
            "but the server {}:{} is {}: the positions in their binary logs cannot be compared",
            getDatabaseName(), synchronized_server_identity, connection_parameters.host, connection_parameters.port, target_server_identity);
    }

    if (!reached)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED,
            "The database {} has not caught up with MySQL in {} ms: the status of the replication is {}, the position is {}, "
            "the position of MySQL is {}{}",
            getDatabaseName(), timeout_ms, info.status, synchronized_position.toString(use_gtid), target.toString(use_gtid),
            info.last_error.empty() || !last_error_is_visible ? "" : ", the last error: " + info.last_error);

    /// The binary log is read up to the position, but the tables whose replication has stopped do not have the changes.
    /// The tables which cannot be replicated (`Skipped`) have no table in ClickHouse, as the excluded tables: they are not waited for,
    /// and their status and the reason are in `system.materialized_mysql_tables`.
    Names broken;
    bool has_hidden_tables = false;
    for (const auto & table : info.tables)
    {
        if (table.status != TableState::statusToString(TableState::Status::Broken))
            continue;
        if (is_table_visible(table.name))
            broken.push_back(backQuote(table.name));
        else
            has_hidden_tables = true;
    }

    if (!broken.empty() || has_hidden_tables)
        throw Exception(ErrorCodes::MYSQL_REPLICATION_ERROR,
            "The database {} has read the binary log of MySQL up to its current position, but the replication of some of its tables "
            "has stopped, and they do not have what MySQL has{}{}{}. The reasons are in the `system.materialized_mysql_tables` table. "
            "`SYSTEM RESTART REPLICA {}.table` reads a table from MySQL again, `DETACH TABLE {}.table PERMANENTLY` excludes it",
            getDatabaseName(), broken.empty() ? "" : ": ", fmt::join(broken, ", "),
            has_hidden_tables ? (broken.empty() ? " (the tables which you are not allowed to see)" : ", and the tables which you are not allowed to see") : "",
            backQuote(getDatabaseName()), backQuote(getDatabaseName()));
}

void MySQLReplicationHandler::applySettings(const MaterializedMySQLSettings & new_settings)
{
    max_rows_in_buffer = new_settings[MaterializedMySQLSetting::materialized_mysql_max_rows_in_buffer];
    max_bytes_in_buffer = new_settings[MaterializedMySQLSetting::materialized_mysql_max_bytes_in_buffer];
    flush_interval_ms = new_settings[MaterializedMySQLSetting::materialized_mysql_flush_interval_ms];
}

void MySQLReplicationHandler::restartTable(const String & table)
{
    Command command;
    command.kind = Command::Kind::RestartTable;
    command.table = table;
    executeCommand(std::move(command));
}

bool MySQLReplicationHandler::isTableRemoved(const String & table) const
{
    if (!has_removed_tables)
        return false;
    std::lock_guard lock(removed_tables_mutex);
    return removed_tables.contains(table);
}

void MySQLReplicationHandler::removeTable(const String & table)
{
    std::lock_guard lock(removed_tables_mutex);
    removed_tables.insert(table);
    has_removed_tables = true;
}

bool MySQLReplicationHandler::processRemovedTables()
{
    if (!has_removed_tables)
        return false;

    Names tables;
    {
        std::lock_guard lock(removed_tables_mutex);
        tables.assign(removed_tables.begin(), removed_tables.end());
        removed_tables.clear();
        /// The mark stays until the tables are forgotten: `waitUntilSynchronized` waits for that.
    }

    /// The rows which are collected for these tables are not needed: the tables are dropped by the queries already.
    Names normalized;
    for (const auto & name : tables)
    {
        normalized.push_back(normalizeTableName(name));
        exclude_tables.insert(normalized.back());
        resetBuffer(normalized.back());
    }

    /// What is collected for the other tables is of the time before the request.
    flush();

    for (const auto & table : normalized)
    {
        /// The query has dropped the table. It is here only if this thread has put it back since then
        /// (it could be reading the table from MySQL at that moment).
        dropNestedTable(table);
        forgetTable(table);
        LOG_INFO(log, "The table {} is not replicated anymore: it is detached by a query", table);
    }

    saveState();
    updateInfo();

    {
        std::lock_guard lock(removed_tables_mutex);
        has_removed_tables = !removed_tables.empty();
    }
    {
        std::lock_guard lock(info_mutex);
        info_condition.notify_all();
    }
    return true;
}

void MySQLReplicationHandler::reloadTablesLists()
{
    ++requested_lists_version;
}

void MySQLReplicationHandler::markListsApplied(UInt64 version)
{
    std::lock_guard lock(info_mutex);
    if (applied_lists_version < version)
        applied_lists_version = version;
    info_condition.notify_all();
}

bool MySQLReplicationHandler::applyTablesLists()
{
    /// The lists as they are now, not as they were when a request was made: a table could be detached by a query
    /// since then, and it stays excluded.
    std::tie(include_tables, exclude_tables) = assert_cast<const DatabaseMaterializedMySQL &>(database).getTablesLists();

    bool changed = false;

    Names unwanted;
    for (const auto & [name, _] : state.tables)
        if (!isTableWanted(name))
            unwanted.push_back(name);
    for (const auto & name : unwanted)
    {
        dropNestedTable(name);
        forgetTable(name);
        changed = true;
    }

    /// The tables of MySQL which are wanted and are not known. A table which was created while the replication
    /// did not work is among them: the statement which has created it is skipped when it is read from the binary
    /// log, as any event of a table which is before the position at which the table was read.
    Connection connection(connection_parameters);
    for (const auto & mysql_table : connection.getTables())
    {
        const String name = normalizeTableName(mysql_table);
        if (isTableWanted(name) && !state.tables.contains(name))
        {
            scheduleSnapshot(name, "the table is added to the replication");
            changed = true;
        }
    }

    return changed;
}

void MySQLReplicationHandler::executeCommand(Command command)
{
    std::future<void> future = command.promise.get_future();
    UInt64 id = 0;
    {
        std::lock_guard lock(commands_mutex);
        ++last_command_id;
        id = last_command_id;
        command.id = id;
        commands.push_back(std::move(command));
    }

    /// The thread of the replication takes the request between the transactions which it reads.
    while (future.wait_for(std::chrono::milliseconds(100)) != std::future_status::ready)
    {
        const bool is_cancelled = CurrentThread::isInitialized() && CurrentThread::get().isQueryCanceled();
        if (!is_cancelled && !stop_requested)
            continue;

        /// A request which the thread has not taken is withdrawn; a request which it works on is finished by it.
        {
            std::lock_guard lock(commands_mutex);
            std::erase_if(commands, [&](const Command & queued) { return queued.id == id; });
        }

        if (is_cancelled)
            CurrentThread::get().throwIfQueryCanceled();
        throw Exception(ErrorCodes::ABORTED, "The replication of the database {} is stopped", getDatabaseName());
    }

    future.get();
}

void MySQLReplicationHandler::processCommands()
{
    processRemovedTables();

    /// The lists of the tables were changed by a query.
    if (applied_lists_version.load() < requested_lists_version.load())
    {
        /// The version is taken before the lists are: the lists are not older than it.
        const UInt64 version = requested_lists_version.load();

        /// What is collected is of the time before the change.
        flush();
        applyTablesLists();
        saveState();
        updateInfo();
        snapshotPendingTables();
        markListsApplied(version);
    }

    while (true)
    {
        Command command;
        {
            std::lock_guard lock(commands_mutex);
            if (commands.empty())
                return;
            command = std::move(commands.front());
            commands.pop_front();
        }

        try
        {
            /// What is collected is of the time before the request.
            flush();

            const String table = normalizeTableName(command.table);
            switch (command.kind)
            {
                case Command::Kind::RestartTable:
                {
                    if (!isTableWanted(table))
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "The table {} is not among the tables which the database {} replicates: see the settings "
                            "`materialized_mysql_tables_list` and `materialized_mysql_exclude_tables_list`", table, getDatabaseName());

                    scheduleSnapshot(table, "it is requested by a query");
                    saveState();
                    snapshotPendingTables();

                    auto it = state.tables.find(table);
                    if (it == state.tables.end() && !isTableWanted(table))
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "The table {} was detached permanently while it was being read from MySQL", table);
                    if (it == state.tables.end())
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "The table {} does not exist in the database {} of MySQL", table, connection_parameters.database);
                    if (it->second.status != TableState::Status::Replicating)
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "The table {} cannot be replicated: the reason is in the `system.materialized_mysql_tables` table", table);
                    break;
                }
            }

            command.promise.set_value();
        }
        catch (...)
        {
            command.promise.set_exception(std::current_exception());
            /// A wrong request is not a reason to start the replication over; a failure of the replication is.
            if (getCurrentExceptionCode() != ErrorCodes::BAD_ARGUMENTS)
                throw;
        }
    }
}

MySQLReplicationHandler::Position MySQLReplicationHandler::getPositionToSave() const
{
    Position position = finished_position;

    /// The events of a prepared XA transaction are needed until it is committed or rolled back.
    /// With GTIDs the transaction is not in the set, so the server sends it again. Otherwise the binary log is read
    /// from the place where the earliest such transaction begins.
    if (!state.use_gtid)
    {
        for (const auto & [xid, transaction] : prepared_transactions)
        {
            if (compareFilePositions(transaction.file, transaction.offset, position.file, position.offset) < 0)
            {
                position.file = transaction.file;
                position.offset = transaction.offset;
            }
        }
    }

    return position;
}

void MySQLReplicationHandler::flush()
{
    const bool has_rows = buffered_rows > 0;

    if (has_rows)
    {
        /// The versions which the rows have must be known as used before the rows are in the tables.
        if (next_version > state.next_version)
        {
            state.next_version = next_version + version_reservation;
            saveState();
        }

        for (auto & [table, buffer] : buffers)
        {
            const size_t rows = buffer.rows();
            if (!rows)
                continue;

            Block block = buffer.header.cloneWithColumns(std::move(buffer.columns));
            buffer.columns = buffer.header.cloneEmptyColumns();

            /// A part of a transaction which is not finished is written: it is too large to wait for its end.
            if (buffer.transaction_rows)
            {
                buffer.transaction_is_partially_written = true;
                buffer.transaction_rows = 0;
            }

            /// A query can detach the table permanently at any moment, also in the middle of a transaction which is
            /// written in parts: the query tells about it and drops the table itself, and the table is forgotten here
            /// between the transactions. Until then its rows are not needed, and they are not written.
            if (isTableRemoved(table))
                continue;

            try
            {
                insertIntoNestedTable(table, std::move(block));
            }
            catch (...)
            {
                /// The table was dropped by such a query after the check.
                if (isTableRemoved(table))
                {
                    LOG_INFO(log, "The rows of the table {} are not written: the table is detached permanently", table);
                    continue;
                }

                /// The same rows are read from the binary log again after a restart of the replication, and they give
                /// the same error: only this table is stopped, the other tables go on.
                const auto * exception = current_exception_cast<const Exception *>();
                if (!exception || !isErrorOfRows(*exception))
                    throw;
                markTableBroken(table, fmt::format("the rows from the binary log cannot be written to the table: {}", exception->message()));
                continue;
            }
            rows_written[table] += rows;
        }

        buffered_rows = 0;
        buffered_bytes = 0;
        savepoints.clear();
    }

    const Position position = getPositionToSave();
    const bool position_is_changed = position != state.position;
    state.position = position;

    /// What is saved is after `finished_position`, while the position can be before it (see `getPositionToSave`).
    /// While the events before the applied position are read again, it stays as it is.
    const bool is_before_applied_position = state.applied_position
        && compareFilePositions(finished_position.file, finished_position.offset, state.applied_position->file, state.applied_position->offset) < 0;
    if (!is_before_applied_position)
    {
        if (!state.use_gtid && compareFilePositions(position.file, position.offset, finished_position.file, finished_position.offset) < 0)
        {
            state.applied_position = finished_position;
            state.prepared_xids.clear();
            for (const auto & [xid, transaction] : prepared_transactions)
                state.prepared_xids.push_back(xid);
        }
        else
        {
            state.applied_position.reset();
            state.prepared_xids.clear();
        }
    }

    /// The stream of the changes is past the place where a table was read from MySQL.
    for (auto & [name, table] : state.tables)
    {
        if (!table.snapshot_end)
            continue;

        const bool passed = state.use_gtid
            ? position.gtid_set.contains(table.snapshot_end->gtid_set)
            : compareFilePositions(position.file, position.offset, table.snapshot_end->file, table.snapshot_end->offset) >= 0;
        if (passed)
        {
            table.snapshot_begin.reset();
            table.snapshot_end.reset();
            state_is_changed = true;
        }
    }

    const auto now = std::chrono::steady_clock::now();
    if (has_rows || state_is_changed || (position_is_changed && now - last_save_time >= idle_save_interval))
        saveState();

    last_flush_time = now;

    {
        std::lock_guard lock(info_mutex);
        synchronized_position = finished_position;
        has_synchronized_position = true;
        /// A table which a statement of this position has made to be read again is read after the rows are written:
        /// the position is not told without it.
        has_pending_snapshots = hasPendingSnapshots();
        /// The transactions which are prepared are seen, they are just not finished.
        for (const auto & [xid, transaction] : prepared_transactions)
            if (transaction.gtid)
                synchronized_position.gtid_set.add(*transaction.gtid);
        info.last_event_time = last_event_time;
        /// Not everything which was read is in the tables while the replication of a table is stopped.
        if (!hasBrokenTables())
            info.last_synchronized_time = time(nullptr);
    }
    updateInfo();
}

void MySQLReplicationHandler::flushLargeTransaction()
{
    if (buffered_rows < max_rows_in_buffer && buffered_bytes < max_bytes_in_buffer)
        return;

    /// The rows of an XA transaction are put aside when it is prepared and are written when it is committed:
    /// nothing of it is written before that, however large it is. Such a transaction is kept in memory as a whole.
    if (in_transaction && !current_xid.empty())
        return;

    flush();
}

void MySQLReplicationHandler::flushIfNeeded()
{
    const auto now = std::chrono::steady_clock::now();
    const auto interval = std::chrono::milliseconds(flush_interval_ms.load());

    if (buffered_rows >= max_rows_in_buffer || buffered_bytes >= max_bytes_in_buffer)
    {
        flushLargeTransaction();
    }
    else if (!in_transaction && now - last_flush_time >= interval)
    {
        /// Also when there is nothing to write: the position moves forward.
        flush();
    }
}

}

#endif
