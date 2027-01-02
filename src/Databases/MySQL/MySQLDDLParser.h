#pragma once

#include <string_view>

#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>
#include <Databases/MySQL/MySQLTableSchema.h>

namespace DB::MySQLReplication
{

/** Interpretation of the statements which MySQL writes to the binary log as text.
  *
  * With the row-based format of the binary log the changes of the data are written as images of the rows,
  * but the changes of the structure of the tables (and the boundaries of the transactions) are still statements,
  * exactly as the user has written them. To follow the structure of the tables these statements have to be understood.
  *
  * The dialect of MySQL is large, it differs between the versions and between MySQL and MariaDB, and most of it
  * does not matter here: only the names and the types of the columns, their order and the key of the table do.
  * So this is not a parser of the grammar of MySQL. It recognizes the structure of the few statements which
  * change what matters and skips everything else inside them token by token: the default values, the comments,
  * the options of the storage engine, the definitions of the secondary indexes, the partitioning and so on.
  * A statement of any other kind is reported as `Ignored`.
  *
  * What is recognized is checked strictly: a statement which changes a table and is not understood is an error
  * (`MYSQL_SYNTAX_ERROR`), so that the caller stops the replication of that table instead of guessing.
  */

struct TableName
{
    /// Empty if the statement does not name the database: the table is in the default database of the session.
    String database;
    String table;
};

/// The default value of a column in its definition. It matters when a column is added to a table which has rows:
/// MySQL gives the default value to the existing rows, and there are no events about it in the binary log.
struct ColumnDefaultValue
{
    enum class Kind : UInt8
    {
        /// No `DEFAULT` clause: `NULL` for a nullable column, the implicit default of the type otherwise.
        None,
        Null,
        /// A constant: `value` is its text (for a string, without the quotes).
        Literal,
        /// The time of the statement.
        CurrentTimestamp,
        /// Something which only MySQL can calculate: an expression, or the expression of a generated column.
        Expression,
    };

    Kind kind = Kind::None;
    String value;
    /// `Literal`: the constant is written as a string (`'1'` and not `1`).
    bool is_string = false;
    /// `AUTO_INCREMENT`: the rows which a table has get the numbers from MySQL when such a column is added.
    bool is_auto_increment = false;
};

struct AlterAction
{
    enum class Kind : UInt8
    {
        AddColumn,
        DropColumn,
        /// `MODIFY`: a new definition of a column. `CHANGE` is the same with a new name.
        ModifyColumn,
        RenameColumn,
        RenameTable,
        /// The character set which new columns get by default.
        SetDefaultCharset,
        /// `CONVERT TO CHARACTER SET`: also changes the character set of every character column.
        ConvertCharset,
        /// The primary key or a unique key is added or dropped: the key which identifies the rows may change.
        ChangeKey,
        /// The rows of the table are changed without events in the binary log (the operations with partitions
        /// and tablespaces).
        ChangeData,
    };

    enum class Position : UInt8
    {
        /// At the end for a new column, the same place for an existing one.
        Default,
        First,
        After,
    };

    Kind kind = Kind::AddColumn;

    /// The column which the action is about: under its current name.
    String column_name;
    /// `AddColumn`, `ModifyColumn`: the new definition (with the new name).
    ColumnDefinition column;
    ColumnDefaultValue column_default;
    /// The definition has the `NULL` attribute: without it (and without `NOT NULL`) a column is nullable,
    /// except a `TIMESTAMP` column of a session with `explicit_defaults_for_timestamp = OFF`.
    bool column_has_null_attribute = false;
    Position position = Position::Default;
    String after_column;
    /// `IF EXISTS` and `IF NOT EXISTS` of MariaDB.
    bool if_exists = false;

    /// `RenameColumn`
    String new_column_name;
    /// `RenameTable`
    TableName new_table;
    /// `SetDefaultCharset`, `ConvertCharset`
    String charset;
    /// `ChangeKey`: the name of the key which is dropped (`PRIMARY` for the primary key), empty if a key is added.
    String dropped_key;
    /// `ChangeKey`, `ChangeData`: what the statement does, for the messages.
    String description;
};

struct Statement
{
    enum class Kind : UInt8
    {
        /// The statement does not change the tables in a way which matters.
        Ignored,

        Begin,
        Commit,
        Rollback,
        Savepoint,
        RollbackToSavepoint,
        ReleaseSavepoint,
        XAStart,
        XAEnd,
        XAPrepare,
        XACommit,
        XARollback,

        CreateTable,
        AlterTable,
        DropTable,
        RenameTable,
        TruncateTable,

        CreateDatabase,
        DropDatabase,
        AlterDatabase,

        /// A statement which changes the rows (`INSERT`, `UPDATE` and so on; a `SELECT` which calls a stored function).
        /// It is in the binary log if the format of the binary log of its session was not `ROW`. The tables which
        /// it has changed are not known from it: the triggers and the stored functions change tables which
        /// the statement does not name.
        ChangeData,

        /// A statement which changes a table or a database, but it is not understood which one: `parse_error` has the reason.
        UnknownChange,
    };

    Kind kind = Kind::Ignored;

    /// Not empty if the statement is one which changes a table (`table` is set, or the kind is `UnknownChange`),
    /// but it is not understood: the reason.
    String parse_error;

    /// The name of the savepoint.
    String savepoint;
    /// The identifier of the XA transaction in the same form as in `XAPrepareEvent::xid`.
    String xid;
    bool xa_one_phase = false;

    /// `CreateTable`, `AlterTable`, `TruncateTable`: the table.
    TableName table;
    bool temporary = false;
    bool if_not_exists = false;
    bool or_replace = false;

    /// `CreateTable`: the definition, if the statement has the list of the columns.
    VectorWithMemoryTracking<ColumnDefinition> columns;
    /// The keys whose values identify the rows: the primary key, if there is one, and then the unique keys over
    /// non-nullable columns, in the order of the statement.
    VectorWithMemoryTracking<KeyCandidate> keys;
    /// The first of them.
    Strings key_columns;
    String key_name;
    /// The character set of the table, if it is specified.
    String charset;
    /// `CREATE TABLE ... LIKE`
    std::optional<TableName> like_table;
    /// The table is created from a query (`CREATE TABLE ... SELECT`): `columns` may be not the whole structure.
    bool as_select = false;
    /// `CreateTable`: there is a `TIMESTAMP` column without `NULL` and without `NOT NULL`, and it is not known whether
    /// it is nullable: it depends on `explicit_defaults_for_timestamp` of the session, which the statement did not come with.
    bool has_timestamp_with_unknown_nullability = false;

    /// `AlterTable`
    VectorWithMemoryTracking<AlterAction> actions;

    /// `DropTable`
    VectorWithMemoryTracking<TableName> tables;
    bool if_exists = false;

    /// `AlterTable`: `ALTER IGNORE TABLE` (MariaDB, MySQL before 5.7). The server does not refuse the change because
    /// of the rows which do not fit it: the rows which repeat a value of a new unique key are deleted, and no events
    /// tell about it.
    bool ignores_errors = false;

    /// `CreateTable`, `AlterTable`: the statement defines a foreign key. The actions of a foreign key
    /// (`ON DELETE CASCADE` and so on) change the rows of the table when the rows of another table are changed.
    bool has_foreign_key = false;

    /// `RenameTable`: the pairs of the old and the new names, in the order of the statement.
    VectorWithMemoryTracking<std::pair<TableName, TableName>> renames;

    /// `CreateDatabase`, `DropDatabase`, `AlterDatabase`. `charset` is the default character set of the database,
    /// if the statement has it; `if_not_exists` is set for `CREATE DATABASE IF NOT EXISTS`.
    String database;
};

/// The bits of `sql_mode` which change how a statement is read and what it does to the values of a table
/// (the numbers are the ones which the binary log has: `STRICT_TRANS_TABLES` alone is 0x200000 there).
constexpr UInt64 sql_mode_real_as_float = 0x1;
constexpr UInt64 sql_mode_ansi_quotes = 0x4;
/// MariaDB: the identifiers can be in square brackets, `[name]`.
constexpr UInt64 sql_mode_mssql = 0x400;
constexpr UInt64 sql_mode_no_backslash_escapes = 0x100000;
/// `STRICT_TRANS_TABLES` and `STRICT_ALL_TABLES`.
constexpr UInt64 sql_mode_strict = 0x200000 | 0x400000;

/// The server which has executed a statement: the syntax differs in a few places.
struct StatementSource
{
    bool is_mariadb = false;
    /// The version as one number: 80046 is 8.0.46 and 100434 is 10.4.34. Zero if it is not known.
    UInt32 version = 0;
    /// `explicit_defaults_for_timestamp` of the session of the statement, if the binary log has it (MySQL 8.0 writes
    /// it for the statements which define `TIMESTAMP` columns). Without it a `TIMESTAMP` column without `NULL`
    /// is not nullable.
    std::optional<bool> explicit_defaults_for_timestamp = std::nullopt;
};

/// `sql_mode` is the mode of the session which has executed the statement: it is in the event of the binary log.
Statement parseStatement(std::string_view query, UInt64 sql_mode = 0, const StatementSource & source = {});

/// Parses the type of a column as MySQL shows it in `information_schema.COLUMNS.COLUMN_TYPE`
/// (and in any form which is allowed in a definition of a column).
ColumnDataType parseColumnDataType(std::string_view text);

/// The result of the application of the actions of an `ALTER TABLE` statement to the structure of a table.
struct AlterResult
{
    /// The columns which were renamed, in the order of the renames: the old name and the new name.
    VectorWithMemoryTracking<std::pair<String, String>> renamed_columns;
    /// Not empty if the table has to be read from MySQL again: the reason.
    String resync_reason;
    /// The new name of the table, if it was renamed.
    std::optional<TableName> new_table;
};

/// Throws `MYSQL_SYNTAX_ERROR` if the actions cannot be applied to this structure
/// (which means that the structure is not what the table had in MySQL when the statement was executed).
AlterResult applyAlterActions(TableSchema & schema, const VectorWithMemoryTracking<AlterAction> & actions);

/// The structure of a table which is created by a `CREATE TABLE` statement with a list of columns.
/// `database_charset` is the default character set of the database.
TableSchema createTableSchema(const Statement & statement, const String & database_charset);

/// The character set of a collation: `utf8mb4_0900_ai_ci` -> `utf8mb4`. It is empty for a collation of MariaDB without
/// a character set in its name, as `uca1400_ai_ci`: the character set is the one of the context.
String getCharsetOfCollation(std::string_view collation);

}
