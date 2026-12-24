#pragma once

#include "config.h"

#if USE_MYSQL

#include <functional>
#include <memory>
#include <optional>

#include <Common/MapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>
#include <Core/Names.h>
#include <Databases/MySQL/MySQLRowDecoder.h>
#include <Databases/MySQL/MySQLTableSchema.h>
#include <Storages/MySQL/MySQLReplicationState.h>
#include <mysqlxx/SSLParams.h>

namespace mysqlxx
{
class Connection;
class Row;
}

namespace DB::MySQLReplication
{

struct ConnectionParameters
{
    String host;
    UInt16 port = 3306;
    String user;
    String password;
    /// The database of MySQL which is replicated.
    String database;
    mysqlxx::SSLParams ssl_params;

    UInt64 connect_timeout = 10;
    UInt64 read_write_timeout = 300;
    bool enable_compression = false;
};

/// What is known about the server after a connection is made.
struct ServerInfo
{
    bool is_mariadb = false;
    String version;
    /// The version as one number: 80046 is 8.0.46 and 100434 is 10.4.34.
    UInt32 version_number = 0;
    /// What identifies the server among the other servers of a replication topology.
    String identity;
    /// The server identifies the transactions globally: the position in its binary log is a set of GTIDs.
    bool gtid_mode = false;
    /// The names of the tables are in lower case in the binary log, whatever they are in the statements.
    bool lower_case_table_names = false;
    ChecksumAlgorithm binlog_checksum = ChecksumAlgorithm::None;
    /// The server writes a floating point number which is a whole number as `1.0` in the text of a `JSON` value
    /// (the newer versions of MySQL), not as `1`.
    bool json_whole_doubles_with_fraction = false;
    CollationCharsets collations;
    /// The server writes to the binary log the rows which the actions of the foreign keys change (`ON DELETE CASCADE`
    /// and so on). The storage engine makes these changes in the servers which have the foreign keys in it, and they are
    /// not in the binary log; MySQL 9 has the foreign keys in the SQL layer (`innodb_native_foreign_keys = OFF`).
    bool foreign_key_actions_are_logged = false;
    /// The global variables of the server which matter for the replication, by their names in lower case.
    MapWithMemoryTracking<String, String> variables;
};

/// The structure of a table as the server tells it.
struct FetchedTableSchema
{
    TableSchema schema;
    /// Not empty if the table cannot be replicated: the reason.
    String error;
};

/** A connection to MySQL for the needs of the replication: the queries about the state of the server
  * and the structure of the tables, the reading of the tables, and the reading of the binary log.
  *
  * All the waits of the connection end with an error when the thread is asked to stop
  * (see `mysqlxx::Connection::setInterruptible`).
  */
class Connection
{
public:
    using Row = VectorWithMemoryTracking<std::optional<String>>;
    using Rows = VectorWithMemoryTracking<Row>;

    /// `read_write_timeout` overrides the one of the parameters if it is not zero.
    explicit Connection(const ConnectionParameters & parameters_, UInt64 read_write_timeout = 0);
    ~Connection();

    [[nodiscard]] const ConnectionParameters & getParameters() const { return parameters; }

    void execute(const String & query);
    Rows query(const String & query);
    /// Reads the result of a query row by row: for the results which do not fit in memory.
    void query(const String & query, const std::function<void(const mysqlxx::Row &)> & on_row);

    /// The first value of the first row, if the result is not empty and the value is not NULL.
    std::optional<String> queryValue(const String & query);

    ServerInfo getServerInfo();

    /// Throws `ILLEGAL_MYSQL_VARIABLE` if the server is not configured in a way which allows the replication,
    /// with the list of everything that has to be changed.
    void checkPrerequisites(const ServerInfo & info);

    /// The current position of the binary log of the server.
    Position getPosition(const ServerInfo & info);

    /// The transactions which the server has executed (`@@GLOBAL.gtid_executed`). Only for a server with GTIDs.
    GTIDSet getExecutedGTIDs();

    /// The position of the binary log which corresponds to the snapshot of the current transaction,
    /// if the server tells it (MariaDB and Percona Server do).
    std::optional<Position> tryGetSnapshotPosition();

    /// The names of the tables (not of the views) of the database.
    Names getTables();

    /// The structure of the tables of the database (of all of them if the list is empty).
    /// The tables which do not exist are not in the result.
    /// `case_insensitive_names`: the server compares the names of the tables without the case (`lower_case_table_names`).
    MapWithMemoryTracking<String, FetchedTableSchema> getTableSchemas(const Names & tables, const ServerInfo & info);

    /// The default character set of the database.
    String getDatabaseCharset();

    /// Makes the server send the events of the binary log from the position. `replica_uuid` identifies this replica:
    /// the server ends the previous session of the replica with the same UUID.
    void startBinlogDump(const ServerInfo & info, const Position & position, bool use_gtid, UInt32 server_id, const String & replica_uuid,
        UInt64 heartbeat_interval_ms);

    /// Returns the next event of the binary log, which is valid until the next call. Waits for it for as long as the
    /// timeout of the reads of the connection. Returns an empty string if the server has ended the stream.
    std::string_view readBinlogEvent();

private:
    ConnectionParameters parameters;
    std::unique_ptr<mysqlxx::Connection> connection;
};

/// Quotes a string as a literal of MySQL (in a session without the `NO_BACKSLASH_ESCAPES` mode,
/// which is how the connections are made: their `sql_mode` is empty).
String quoteMySQLString(std::string_view value);

}

#endif
