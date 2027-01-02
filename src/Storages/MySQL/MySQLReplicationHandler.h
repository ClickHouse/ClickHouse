#pragma once

#include "config.h"

#if USE_MYSQL

#include <atomic>
#include <condition_variable>
#include <functional>
#include <future>
#include <mutex>
#include <optional>

#include <Common/DequeWithMemoryTracking.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/ThreadPool_fwd.h>
#include <Common/Logger.h>
#include <Core/Block.h>
#include <Core/Names.h>
#include <Core/MySQL/MySQLBinlogEvents.h>
#include <Databases/MySQL/MySQLDDLParser.h>
#include <Databases/MySQL/MySQLRowDecoder.h>
#include <Interpreters/Context_fwd.h>
#include <Parsers/IAST_fwd.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/MySQL/MySQLReplicationConnection.h>
#include <Storages/MySQL/MySQLReplicationState.h>

namespace DB
{

class IDatabase;
class Exception;
class ASTTableOverride;
struct MaterializedMySQLSettings;
struct StorageInMemoryMetadata;

/// What the system tables show about a table of a database with the `MaterializedMySQL` engine.
struct MaterializedMySQLTableInfo
{
    String name;
    String status;
    String message;
    UInt64 rows_read = 0;
    UInt64 rows_written = 0;
};

/// What the system tables show about a database with the `MaterializedMySQL` engine.
struct MaterializedMySQLDatabaseInfo
{
    String status;
    String mysql_host;
    UInt16 mysql_port = 0;
    String mysql_database;
    String mysql_version;
    bool use_gtid = false;
    /// The position up to which the changes are in the tables.
    String position;
    /// The time (of the MySQL server) of the last change which is in the tables.
    time_t last_event_time = 0;
    /// The last time when everything which was read from the binary log was in the tables.
    time_t last_synchronized_time = 0;
    /// `tables` is what the replication has: false until its state is read at the start.
    bool tables_are_known = false;
    UInt64 events_read = 0;
    UInt64 bytes_read = 0;
    UInt64 rows_written = 0;
    UInt64 transactions = 0;
    UInt64 ignored_statements = 0;
    String last_error;
    time_t last_error_time = 0;
    VectorWithMemoryTracking<MaterializedMySQLTableInfo> tables;
};

/** Replicates a database of MySQL into the tables of a database of ClickHouse.
  *
  * It works in one thread, which
  * - connects to MySQL and checks that it is configured in a way which allows the replication;
  * - reads the tables of the database from MySQL in one transaction with a snapshot ("the snapshot"),
  *   remembering the position of the binary log at that moment;
  * - reads the binary log from that position and applies the changes to the tables;
  * - starts over from what is saved if anything goes wrong: the connection is lost, a table cannot be written to
  *   and so on. The pauses between the attempts grow up to a limit.
  *
  * A table in ClickHouse is a `ReplacingMergeTree` with the key of the table in MySQL as the sorting key
  * and with two more columns: a version, which grows with every change, and a flag of a deleted row.
  * An insert and an update write the new state of the row; a delete writes the row with the flag.
  * The database shows these tables through `StorageMaterializedMySQL`, which reads them with `FINAL`.
  *
  * The changes are collected in memory and are written to the tables in batches, and then the position is saved.
  * So after a failure some changes are applied again, which is fine: the same change with a larger version
  * gives the same row.
  *
  * The structure of the tables is tracked by the statements in the binary log (see `MySQLDDLParser`).
  * If a change cannot be applied to a table, the replication of this table stops, and the other tables go on.
  * If a statement changes a table in a way which cannot be repeated on the table in ClickHouse (the key is changed,
  * the rows are changed without events, and so on), the table is read from MySQL again, by the same procedure
  * as at the beginning.
  */
class MySQLReplicationHandler : WithContext
{
public:
    MySQLReplicationHandler(
        IDatabase & database_,
        const MySQLReplication::ConnectionParameters & connection_parameters_,
        const MaterializedMySQLSettings & settings_,
        ASTPtr table_overrides_,
        ContextPtr context_);

    ~MySQLReplicationHandler();

    void startup();
    void shutdown();

    /// Waits until everything which is committed in MySQL by now is in the tables.
    /// `is_table_visible` tells whether the user of the query is allowed to see a table: the names of the other tables
    /// are not put into the messages of the exceptions. `last_error_is_visible` tells whether the text of the last error
    /// of the replication (which can have such names and the values of the rows) can be put there.
    void waitUntilSynchronized(UInt64 timeout_ms, const std::function<bool(const String &)> & is_table_visible, bool last_error_is_visible);

    /// Stops the replication of a table. It does not wait for the thread of the replication, which finds it out
    /// between the transactions: the query which calls it (`DETACH TABLE ... PERMANENTLY`) holds the lock of the name
    /// of the table, and the thread can be waiting for that lock at the moment, to change the table as MySQL tells.
    void removeTable(const String & table);
    /// Drops the table of ClickHouse after `removeTable`: the query which holds the lock of the name of the table does it,
    /// the thread of the replication cannot.
    void dropRemovedTable(const String & table) const;
    /// Reads a table from MySQL (again) and replicates it from that moment.
    void restartTable(const String & table);
    /// The lists of the tables are changed in the settings of the database: the tables which are not wanted anymore
    /// are to be removed, the ones which are wanted now are to be read from MySQL. It does not wait for that
    /// (`waitUntilSynchronized` does).
    void reloadTablesLists();

    void applySettings(const MaterializedMySQLSettings & new_settings);

    MaterializedMySQLDatabaseInfo getInfo() const;

    /// Whether a query has detached the table permanently and the thread of the replication has not seen it yet.
    /// The database asks it under the lock of the name of the table, which the detaching query holds as well.
    bool isTableRemoved(const String & table) const;

    /// Removes what is saved about the replication. For a database which is dropped.
    void removeState();

    static constexpr auto version_column_name = "_version";
    static constexpr auto is_deleted_column_name = "_is_deleted";
    /// A table is read from MySQL into a table with this prefix, which then takes the place of the table.
    static constexpr auto temporary_table_prefix = ".tmp_mysql_snapshot.";

private:
    using Position = MySQLReplication::Position;
    using TableState = MySQLReplication::TableState;
    using TableSchema = MySQLReplication::TableSchema;

    /// The rows of a table which are read from the binary log and are not written to the table yet.
    struct TableBuffer
    {
        /// The columns of the table of MySQL in the types of `getClickHouseType`, the flag of a deleted row and the version.
        Block header;
        MutableColumns columns;
        /// The positions in the table of MySQL of the columns which the sorting key and the partitioning key
        /// of the table in ClickHouse are calculated from: a row with another value of them is another row.
        VectorWithMemoryTracking<size_t> identity_columns;

        std::optional<MySQLReplication::RowDecoder> decoder;

        /// The rows at the end of the buffer which belong to the transaction which is not finished yet.
        size_t transaction_rows = 0;
        /// Some rows of that transaction are written to the table already.
        bool transaction_is_partially_written = false;

        [[nodiscard]] size_t rows() const { return columns.empty() ? 0 : columns.front()->size(); }
        /// The size of the rows in memory.
        [[nodiscard]] size_t bytes() const
        {
            size_t res = 0;
            for (const auto & column : columns)
                res += column->byteSize();
            return res;
        }
    };

    /// The rows of an XA transaction which is prepared and is neither committed nor rolled back yet.
    struct PreparedTransaction
    {
        MapWithMemoryTracking<String, MutableColumns> rows;
        std::optional<MySQLReplication::GTID> gtid;
        /// Where the events of the transaction begin in the binary log.
        String file;
        UInt64 offset = 0;
    };

    /// A request from a query to the thread of the replication.
    struct Command
    {
        enum class Kind : UInt8
        {
            RestartTable,
        };

        Kind kind = Kind::RestartTable;
        UInt64 id = 0;
        String table;
        std::promise<void> promise;
    };

    /// Waits until the thread of the replication has done what is asked.
    void executeCommand(Command command);

    /// The lists of the tables of the settings of the database. A query which changes them does not wait for the thread
    /// of the replication: it holds the lock of the database, which a query to `system.databases` takes as well,
    /// and the thread can be busy for long (or without a connection to MySQL). The query only tells that the lists
    /// are another version; the thread takes the lists when it can and tells which version the tables correspond to,
    /// and `waitUntilSynchronized` waits for that.
    std::atomic<UInt64> requested_lists_version = 0;
    std::atomic<UInt64> applied_lists_version = 0;
    void markListsApplied(UInt64 version);

    /// --- The thread.
    void run();
    void runAttempt();
    /// Returns false if the thread is asked to stop.
    bool sleepInterruptibly(UInt64 milliseconds);
    void throwIfStopped() const;
    void setStatus(const String & status);
    void setError(const String & message);
    void updateInfo();

    /// --- The saved state.
    String getStateDirectory() const;
    bool loadState();
    void saveState();
    void initializeState(MySQLReplication::Connection & connection);

    /// --- The tables in ClickHouse.
    String getDatabaseName() const;
    ContextMutablePtr createQueryContext() const;
    StoragePtr tryGetNestedTable(const String & table) const;
    void executeInternalQuery(const String & query, bool log_query = true) const;
    const ASTTableOverride * tryGetTableOverride(const String & table) const;
    DataTypePtr getColumnType(const String & table, const MySQLReplication::ColumnDefinition & column) const;
    void createNestedTable(const String & nested_name, const String & table, const TableSchema & schema);
    /// Whether an error of creating a table is of the resources of the server (the memory, a disk, a timeout) and not of
    /// the definition of the table: it is retried, and the table is not skipped.
    static bool isErrorOfResources(const Exception & e);
    /// The indexes, the projections, the statistics, the TTL, the settings and the comments of a table can be changed
    /// with `ALTER TABLE` in ClickHouse (see `StorageMaterializedMySQL`). A table which is read from MySQL again is
    /// another table, which is made from the structure of the table of MySQL: it gets these parts of the definition
    /// from the table which it replaces. This method makes them in the table `target` such as they are in `changed`,
    /// where they differ from `original`.
    void copyLocalChanges(const StorageInMemoryMetadata & changed, const StorageInMemoryMetadata & original, const String & target) const;
    void dropNestedTable(const String & nested_name);
    /// Drops a table when the lock of its name is held by the caller.
    void dropTableUnderLockOfName(const String & nested_name) const;
    void renameNestedTable(const String & from, const String & to);
    /// Puts a table which is read from MySQL in its place. Returns whether there was a table in that place:
    /// then it is under the name `from` now.
    bool publishNestedTable(const String & from, const String & to);
    void alterNestedTable(
        const String & table, const TableSchema & old_schema, const TableSchema & new_schema,
        const VectorWithMemoryTracking<std::pair<String, String>> & renamed_columns, const VectorWithMemoryTracking<MySQLReplication::AlterAction> & actions,
        UInt32 statement_time, const String & session_time_zone, UInt32 statement_microseconds);
    /// The time of a statement as the clock of its session showed it: what `CURRENT_TIMESTAMP` is for a `DATETIME`.
    String getTimeOfStatementInSession(UInt32 statement_time, const String & session_time_zone) const;
    void insertIntoNestedTable(const String & nested_name, Block block);
    void dropTemporaryTables();
    /// Takes the lists of the tables from the settings of the database: forgets the tables which are not wanted
    /// and schedules the reading of the tables of MySQL which are wanted and are not known.
    /// Returns whether something was changed.
    bool applyTablesLists();

    /// --- The tables of MySQL.
    String normalizeTableName(const String & name) const;
    bool isTableWanted(const String & table) const;
    bool hasBrokenTables() const;
    /// Why a table with this name and this structure cannot be kept in ClickHouse, or an empty string if it can:
    /// its name or a name of its column is one which the engine uses itself.
    String getUnsupportedReason(const String & table, const MySQLReplication::TableSchema & schema) const;
    TableBuffer & getBuffer(const String & table);
    void resetBuffer(const String & table);
    /// Drops the tables of a `RENAME TABLE` statement which was being applied when the server stopped.
    void recoverUnfinishedRename();
    /// A part of a rows event of MariaDB: the rows event is processed when its last part comes.
    void processPartialRows(const MySQLReplication::PartialRowsEvent & event);
    /// Counts the rows and the bytes of all the buffers again: after some rows are removed from the buffers
    /// (a rollback, a table which is stopped), so that the limits of the buffers are compared with what is there.
    void updateBufferedSizes();
    void markTableBroken(const String & table, const String & message);
    void markTableSkipped(const String & table, const String & message);
    void scheduleSnapshot(const String & table, const String & reason);
    void forgetTable(const String & table);

    /// --- The snapshot.
    void snapshotPendingTables();
    /// Reads the tables from MySQL. A table whose structure is changed while it is read stays in the `Snapshot` status.
    void snapshotTables(MySQLReplication::Connection & connection, const Names & tables);
    void dumpTable(MySQLReplication::Connection & connection, const String & table, const TableSchema & schema, const String & nested_name);

    /// --- The stream of the events.
    void streamEvents();
    void processEvent(const MySQLReplication::Event & event);
    void processRotate(const MySQLReplication::RotateEvent & event);
    void processGTID(const MySQLReplication::GTIDEvent & event);
    void processQuery(const MySQLReplication::QueryEvent & event, const MySQLReplication::EventHeader & header);
    void processTableMap(MySQLReplication::TableMapEvent event);
    void processRows(const MySQLReplication::RowsEvent & event);
    void processXAPrepare(const MySQLReplication::XAPrepareEvent & event);
    void processTransactionPayload(const MySQLReplication::TransactionPayloadEvent & event);
    void processStatement(const MySQLReplication::Statement & statement, const MySQLReplication::QueryEvent & event, UInt32 statement_time);

    /// The beginning of a group of events which make one transaction or one statement.
    void beginGroup();
    void beginTransaction();
    void commitTransaction();
    void rollbackTransaction();
    void rollbackToSavepoint(const String & savepoint);
    /// The end of a group of events with one GTID: the position moves past it.
    void finishGroup(bool keep_gtid_pending = false);
    void commitPreparedTransaction(const String & xid);
    void rollbackPreparedTransaction(const String & xid);

    /// Whether the change of the table which is being processed is in the data which was read from MySQL already.
    bool isCoveredBySnapshot(const TableState & table) const;
    /// Whether the current event is read again after a restart and is in the tables already: it is before
    /// `ReplicationState::applied_position` and is not of a transaction of `ReplicationState::prepared_xids`.
    bool isAlreadyApplied() const;
    /// Whether it is not known if it is.
    bool isInSnapshotWindow(const TableState & table) const;

    /// `like_table_of_ours` is the table of `CREATE TABLE ... LIKE` if it is in the replicated database.
    void applyCreateTable(
        const MySQLReplication::Statement & statement, const String & table, const std::optional<String> & like_table_of_ours);
    void applyAlterTable(
        const MySQLReplication::Statement & statement, const String & table, const String & query, UInt32 statement_time,
        const String & session_time_zone, std::optional<UInt32> statement_microseconds, bool strict_mode,
        std::optional<bool> explicit_defaults_for_timestamp);
    void applyDropTable(const String & table);
    /// The database is dropped in MySQL, or replaced by `CREATE OR REPLACE DATABASE` of MariaDB: `how` tells which.
    void dropAllTables(std::string_view how);
    /// It is not known which tables of the database a statement has changed, and how: they are marked as broken,
    /// except the ones which were read from MySQL after the statement.
    void stopAllTables(const String & reason);
    void applyRenameTable(const String & from, bool from_is_tracked, const String & to, bool to_is_ours);
    void applyTruncateTable(const String & table);

    /// Writes the collected rows to the tables and saves the position.
    void flush();
    /// Writes what is collected if it is more than the limits, when it is allowed in the middle of a transaction.
    void flushLargeTransaction();
    void flushIfNeeded();
    Position getPositionToSave() const;
    void processCommands();
    /// Whether some tables are waiting to be read from MySQL.
    bool hasPendingSnapshots() const;
    /// Forgets the tables whose replication is stopped by queries. Returns whether there were such tables.
    bool processRemovedTables();

    IDatabase & database;
    MySQLReplication::ConnectionParameters connection_parameters;
    std::unique_ptr<MaterializedMySQLSettings> settings;
    ASTPtr table_overrides;
    LoggerPtr log;

    /// The limits of what is collected in memory: they can be changed while the replication works.
    std::atomic<UInt64> max_rows_in_buffer = 0;
    std::atomic<UInt64> max_bytes_in_buffer = 0;
    std::atomic<UInt64> flush_interval_ms = 0;

    std::unique_ptr<ThreadFromGlobalPool> thread;
    std::atomic<bool> stop_requested = false;
    std::mutex wakeup_mutex;
    std::condition_variable wakeup_condition;

    /// Everything below is used by the thread of the replication only, unless it is said otherwise.

    /// Which tables are replicated: the ones of the first list if it is not empty, except the ones of the second list.
    NameSet include_tables;
    NameSet exclude_tables;

    MySQLReplication::ServerInfo server_info;
    MySQLReplication::ReplicationState state;
    bool state_is_changed = false;

    UnorderedMapWithMemoryTracking<String, TableBuffer> buffers;
    /// The numbers of the rows which were written to the tables from the binary log.
    UnorderedMapWithMemoryTracking<String, UInt64> rows_written;
    /// The numbers of the rows of the tables which were read from MySQL with a query.
    UnorderedMapWithMemoryTracking<String, UInt64> rows_read;
    size_t buffered_rows = 0;
    size_t buffered_bytes = 0;

    /// The parts of a rows event which have come (MariaDB divides a large rows event into parts).
    StringWithMemoryTracking partial_rows_data;
    UInt32 partial_rows_total = 0;
    UInt32 partial_rows_received = 0;
    UInt64 partial_rows_size = 0;
    std::chrono::steady_clock::time_point last_flush_time;
    std::chrono::steady_clock::time_point last_save_time;

    /// The next version of a row.
    UInt64 next_version = 1;

    MySQLReplication::EventParser parser;
    /// Where the event which is being processed begins and ends in the binary log.
    String stream_file;
    UInt64 stream_offset = 0;
    UInt64 event_begin_offset = 0;

    /// The position after the last group of events which is finished, and the set of the transactions before it.
    Position finished_position;

    /// The group of events which is being processed.
    std::optional<MySQLReplication::GTID> current_gtid;
    bool group_is_started = false;
    String group_begin_file;
    UInt64 group_begin_offset = 0;
    bool in_transaction = false;
    /// The identifier of the XA transaction if the group is a part of one.
    String current_xid;
    UInt32 last_event_time = 0;

    /// The tables of the events with rows by the identifiers which the table map events give them. An empty name
    /// means that the rows of the table are not needed.
    UnorderedMapWithMemoryTracking<UInt64, String> table_maps;

    /// The numbers of the rows of the tables in the current transaction at the moments of the savepoints.
    MapWithMemoryTracking<String, MapWithMemoryTracking<String, size_t>> savepoints;

    MapWithMemoryTracking<String, PreparedTransaction> prepared_transactions;

    /// The stream has to be started again from the saved position, without it being an error.
    bool restart_stream = false;

    /// The values of the columns which identify a row, before and after an update.
    String identity_before;
    String identity_after;

    std::mutex commands_mutex;
    DequeWithMemoryTracking<Command> commands;
    UInt64 last_command_id = 0;

    /// The tables whose replication is stopped by queries and which the thread has not forgotten yet.
    mutable std::mutex removed_tables_mutex;
    NameSet removed_tables;
    std::atomic<bool> has_removed_tables = false;

    /// For the queries which wait for the replication.
    mutable std::mutex info_mutex;
    std::condition_variable info_condition;
    MaterializedMySQLDatabaseInfo info;
    /// The position up to which the changes are in the tables, for `waitUntilSynchronized`, and whether some tables
    /// have to be read from MySQL (again): such a table does not have what the position tells about. They are
    /// published together, under one lock: a query which waits must not see the position without the tables.
    Position synchronized_position;
    /// The server whose binary log `synchronized_position` is a position in, if it is not a set of GTIDs.
    String synchronized_server_identity;
    bool has_synchronized_position = false;
    bool has_pending_snapshots = false;
    UInt64 events_read = 0;
    UInt64 bytes_read = 0;
    UInt64 transactions = 0;
    UInt64 ignored_statements = 0;
};

}

#endif
