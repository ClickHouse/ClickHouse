#pragma once

#include "config.h"

#if USE_SQLITE
#include <Core/Types.h>
#include <Interpreters/Context_fwd.h>
#include <sqlite3.h>

#include <string_view>


namespace DB
{

using SQLitePtr = std::shared_ptr<sqlite3>;

/// Quote an SQLite identifier with strict backquotes. Embedded backquotes are doubled, while every other byte stays literal.
String quoteSQLiteIdentifier(std::string_view identifier);

/// How `openSQLiteDB` opens the database file.
enum class SQLiteOpenMode : uint8_t
{
    /// `SQLITE_OPEN_READONLY`: for connections that only read data or metadata (scans, schema fetches, table
    /// discovery). A read must not modify the file as a side effect: a read-write connection would roll back a hot
    /// journal left by a crashed writer and delete it, while a read-only one fails with `SQLITE_READONLY_ROLLBACK`
    /// instead. A missing file is never created.
    ReadOnly,
    /// `SQLITE_OPEN_READWRITE`: for connections that write. A missing file is not created, so that a still-missing
    /// file surfaces an error instead of silently fabricating an empty database.
    ReadWrite,
    /// `SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE`: a missing database file is created (as `sqlite3_open` does).
    ReadWriteCreate,
};

/// `sqlite3_open_v2` under the mutex shared by every SQLite open: the first open initializes SQLite, and its
/// `sqlite3MutexInit` writes global state without a lock, so two concurrent first opens are a data race.
int openSQLiteHandle(const String & path, int flags, sqlite3 ** db);

/// Restricts what an open SQLite connection can do. The database file is not trusted (it is a user file, or the input
/// of the `SQLite` format), so its schema (views, triggers, generated columns, `CHECK` constraints) and the SQL that
/// runs on the connection must not be able to touch anything but the database itself: no `ATTACH`, `VACUUM INTO` or
/// extension loading, no `PRAGMA` statements, no temporary tables, and no schema functions with side effects. Views
/// and generated columns that use ordinary SQLite functions keep working.
///
/// `open_flags` are the flags the connection was opened with. A connection opened with `SQLITE_OPEN_READONLY` may only
/// read. Any other connection may additionally insert rows, create tables and run transactions, which is everything
/// ClickHouse itself does on a write connection; `UPDATE` and `DELETE` (for example from a trigger of the file) are
/// refused.
///
/// Must be called after `sqlite3_deserialize`, which attaches the deserialized database internally.
void hardenSQLiteConnection(sqlite3 * db, int open_flags);

SQLitePtr openSQLiteDB(const String & database_path, ContextPtr context, bool throw_on_error, SQLiteOpenMode mode);

}

#endif
