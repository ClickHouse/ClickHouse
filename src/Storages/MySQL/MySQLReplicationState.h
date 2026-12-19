#pragma once

#include <optional>

#include <Common/MapWithMemoryTracking.h>
#include <base/types.h>
#include <Core/MySQL/MySQLGTIDSet.h>
#include <Core/Names.h>
#include <Databases/MySQL/MySQLTableSchema.h>

namespace DB::MySQLReplication
{

/** A position in the stream of the changes of a MySQL server.
  *
  * If the server identifies the transactions globally (`gtid_mode = ON` in MySQL), the position is the set
  * of the transactions which are applied: it does not depend on the server from which the binary log is read,
  * and the transactions can be committed in any order.
  * Otherwise the position is a name of a file of the binary log of the server and an offset in it.
  */
struct Position
{
    GTIDSet gtid_set;
    String file;
    UInt64 offset = 0;

    bool operator==(const Position &) const = default;

    [[nodiscard]] String toString(bool use_gtid) const;
};

/// Compares two positions in the files of the binary log of one server: the files are numbered.
/// Returns a negative number, zero or a positive number. Throws if the names are not of the same sequence of files.
int compareFilePositions(const String & left_file, UInt64 left_offset, const String & right_file, UInt64 right_offset);

struct TableState
{
    enum class Status : UInt8
    {
        /// The table has to be read from MySQL (again): it is not replicated until then.
        Snapshot,
        Replicating,
        /// The replication of the table has stopped: the events from the binary log could not be applied.
        /// The table keeps the data which it had.
        Broken,
        /// The table cannot be replicated at all, such as a table without a primary key.
        Skipped,
    };

    Status status = Status::Snapshot;
    /// Why the table is broken or skipped, or why it is read again.
    String message;

    TableSchema schema;

    /// The table was read from MySQL at some point between these two positions. The changes before the first
    /// position are in the data which was read for sure, the changes after the second one are not for sure.
    /// The changes of the rows between them are applied (it is safe to apply a change twice),
    /// while a change of the structure between them cannot be interpreted and the table is read again.
    /// They are not set when the stream of the changes is past the second position.
    std::optional<Position> snapshot_begin;
    std::optional<Position> snapshot_end;

    static const char * statusToString(Status status);
};

/** What a database with the `MaterializedMySQL` engine remembers between the restarts of the server
  * about the replication: how far the changes are applied and what the tables look like in MySQL at that position.
  *
  * It is saved after the data is written to the tables, so after a failure some changes can be read again.
  * This is fine: a change which is applied twice gives the same data, as long as the second time it gets
  * a larger version. For that the versions are given out from a range which is saved before it is used.
  */
struct ReplicationState
{
    static constexpr UInt32 format_version = 1;

    /// Whether the position is a set of GTIDs. It is chosen once, when the replication starts.
    bool use_gtid = false;
    /// What identifies the server whose binary log files the position refers to. Not used with GTIDs.
    String server_identity;
    /// The database in MySQL which is replicated. The position and the tables are of this database: if the definition of the
    /// database in ClickHouse names another one (e.g. a named collection is changed), the saved state is not valid for it.
    String mysql_database;

    Position position;

    /// Without GTIDs, the binary log is read from the beginning of the earliest XA transaction which is prepared and is
    /// not committed yet: its events are needed until then. The structures of the tables and their rows are saved as they
    /// are after what was read, which is `applied_position`, later than `position`. The events between the two positions
    /// are read again, and only the ones of the transactions `prepared_xids` (which were prepared at that moment) are applied:
    /// the statements which change the structures of the tables, and the other rows, are in the tables already.
    std::optional<Position> applied_position;
    Names prepared_xids;

    /// All the versions of the rows which were written to the tables are less than this.
    UInt64 next_version = 1;

    /// The default character set of the database in MySQL: a table which is created without one gets it.
    String database_charset;

    MapWithMemoryTracking<String, TableState> tables;

    /// The tables of a `RENAME TABLE` statement which is being applied: the names which it takes away and gives.
    /// The statement renames the tables of ClickHouse one after another, while the position is still before it.
    /// If the state is loaded with these names, the server has stopped in the middle: the tables with these names
    /// are neither what they were before the statement nor what they are after it, and they are read from MySQL again.
    Names tables_of_unfinished_rename;

    [[nodiscard]] String toJSON() const;
    static ReplicationState fromJSON(const String & json);
};

}
