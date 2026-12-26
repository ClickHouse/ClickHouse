#include <Databases/SQLite/SQLiteUtils.h>

#if USE_SQLITE
#include <Disks/IDisk.h>
#include <Disks/IVolume.h>
#include <filesystem>
#include <Interpreters/Context.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/filesystemHelpers.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>

namespace fs = std::filesystem;

namespace DB
{

namespace ErrorCodes
{
    extern const int PATH_ACCESS_DENIED;
    extern const int SQLITE_ENGINE_ERROR;
}

static std::mutex init_sqlite_db_mutex;

int openSQLiteHandle(const String & path, int flags, sqlite3 ** db)
{
    std::lock_guard lock(init_sqlite_db_mutex);
    return sqlite3_open_v2(path.c_str(), db, flags, nullptr);
}

namespace
{

/// The table-valued forms of these pragmas (`pragma_table_xinfo`, ...) only read the schema. SQLite reports their
/// use to the authorizer as `SQLITE_PRAGMA` with the name of the pragma, when the statement runs. ClickHouse uses
/// `pragma_table_xinfo` and `pragma_table_list` to get the structure of a table. Note that `trusted_schema` being off
/// already refuses them inside a view or a trigger of the database file.
/// `page_count` only reads the size of the database: `sqlite3_serialize` runs `PRAGMA "main".page_count` internally,
/// and the `SQLite` output format uses it to write a database built in memory.
bool isSchemaIntrospectionPragma(const char * name)
{
    if (!name)
        return false;
    static constexpr const char * allowed[]
        = {"table_info", "table_xinfo", "table_list", "index_list", "index_info", "index_xinfo", "foreign_key_list", "page_count"};
    for (const char * allowed_name : allowed)
        if (sqlite3_stricmp(name, allowed_name) == 0)
            return true;
    return false;
}

/// The arguments are described in https://www.sqlite.org/c3ref/c_alter_table.html.
int authorizeSQLiteAction(bool allow_write, int action, const char * arg1, const char * arg2, const char * trigger_or_view)
{
    switch (action)
    {
        case SQLITE_SELECT:
        case SQLITE_READ:
        case SQLITE_RECURSIVE:
            return SQLITE_OK;
        case SQLITE_FUNCTION:
            /// Extension loading is also disabled and omitted at compile time.
            return arg2 && sqlite3_stricmp(arg2, "load_extension") == 0 ? SQLITE_DENY : SQLITE_OK;
        case SQLITE_PRAGMA:
            return isSchemaIntrospectionPragma(arg1) ? SQLITE_OK : SQLITE_DENY;
        /// What ClickHouse does on a write connection: `BEGIN IMMEDIATE`, `COMMIT` and `ROLLBACK`, `INSERT`, and
        /// `CREATE TABLE` in the `SQLite` output format. `CREATE TABLE` inserts the definition into `sqlite_master`
        /// and then updates it.
        case SQLITE_TRANSACTION:
        case SQLITE_INSERT:
        case SQLITE_CREATE_TABLE:
            return allow_write ? SQLITE_OK : SQLITE_DENY;
        case SQLITE_UPDATE:
            return allow_write && !trigger_or_view && arg1
                    && (sqlite3_stricmp(arg1, "sqlite_master") == 0 || sqlite3_stricmp(arg1, "sqlite_schema") == 0)
                ? SQLITE_OK
                : SQLITE_DENY;
        default:
            /// `ATTACH` (also the one `VACUUM` runs internally), `DETACH`, `DELETE`, `SAVEPOINT`, every other `CREATE`,
            /// `DROP` and `ALTER`, `ANALYZE`, `REINDEX`, temporary tables and virtual tables.
            return SQLITE_DENY;
    }
}

int authorizeSQLiteRead(void *, int action, const char * arg1, const char * arg2, const char *, const char * trigger_or_view)
{
    return authorizeSQLiteAction(/* allow_write */ false, action, arg1, arg2, trigger_or_view);
}

int authorizeSQLiteWrite(void *, int action, const char * arg1, const char * arg2, const char *, const char * trigger_or_view)
{
    return authorizeSQLiteAction(/* allow_write */ true, action, arg1, arg2, trigger_or_view);
}

void setSQLiteConfig(sqlite3 * db, int option, int value)
{
    int result = -1;
    int status = sqlite3_db_config(db, option, value, &result);
    if (status != SQLITE_OK || result != value)
        throw Exception(
            ErrorCodes::SQLITE_ENGINE_ERROR, "Cannot set the SQLite option {} to {}. Status: {}. Result: {}", option, value, status, result);
}

void executeSQLitePragma(sqlite3 * db, const char * query)
{
    char * err_message = nullptr;
    int status = sqlite3_exec(db, query, nullptr, nullptr, &err_message);
    if (status != SQLITE_OK)
    {
        String message(err_message ? err_message : sqlite3_errmsg(db));
        sqlite3_free(err_message);
        throw Exception(ErrorCodes::SQLITE_ENGINE_ERROR, "Cannot execute SQLite query: {}. Status: {}. Message: {}", query, status, message);
    }
}

}

void hardenSQLiteConnection(sqlite3 * db, int open_flags)
{
    /// Functions with side effects are not allowed in the schema of the database file. ClickHouse registers no
    /// application-defined SQL functions, so this only affects built-in functions that SQLite does not mark innocuous.
    setSQLiteConfig(db, SQLITE_DBCONFIG_TRUSTED_SCHEMA, 0);
    /// No direct writes to `sqlite_master` or to the shadow tables of virtual tables, no `PRAGMA writable_schema`.
    setSQLiteConfig(db, SQLITE_DBCONFIG_DEFENSIVE, 1);
    setSQLiteConfig(db, SQLITE_DBCONFIG_ENABLE_LOAD_EXTENSION, 0);
    /// The authorizer refuses `ATTACH` anyway, these are a second line of defense.
    setSQLiteConfig(db, SQLITE_DBCONFIG_ENABLE_ATTACH_CREATE, 0);
    setSQLiteConfig(db, SQLITE_DBCONFIG_ENABLE_ATTACH_WRITE, 0);

    sqlite3_limit(db, SQLITE_LIMIT_ATTACHED, 0);
    /// The maximum size of a string, a blob and a row keeps its default (1e9): `SQLITE_LIMIT_LENGTH` bounds a whole row
    /// too, so a lower value would refuse rows of valid files. The length of the SQL and the depth of expressions keep
    /// their defaults as well: ClickHouse sends filters to SQLite, and they can be long.
    sqlite3_limit(db, SQLITE_LIMIT_TRIGGER_DEPTH, 16);
    sqlite3_limit(db, SQLITE_LIMIT_WORKER_THREADS, 0);

    /// Check the cells of every page when it is read. Without this, a cell pointer of a corrupt file that points past the
    /// end of its page can be read as a row with wrong values instead of failing.
    executeSQLitePragma(db, "PRAGMA cell_size_check = ON");
    /// Memory-mapped I/O is disabled at compile time as well: a file that another process truncates would be a `SIGBUS`.
    executeSQLitePragma(db, "PRAGMA mmap_size = 0");

    /// Last, because it refuses the `PRAGMA` statements above.
    const bool read_only = (open_flags & SQLITE_OPEN_READONLY) != 0;
    int status = sqlite3_set_authorizer(db, read_only ? &authorizeSQLiteRead : &authorizeSQLiteWrite, nullptr);
    if (status != SQLITE_OK)
        throw Exception(ErrorCodes::SQLITE_ENGINE_ERROR, "Cannot set the SQLite authorizer. Status: {}", status);
}

String quoteSQLiteIdentifier(std::string_view identifier)
{
    return backQuoteSQLite(identifier);
}

static void processSQLiteError(const String & message, bool throw_on_error)
{
    if (throw_on_error)
        throw Exception::createDeprecated(message, ErrorCodes::PATH_ACCESS_DENIED);
    LOG_ERROR(getLogger("SQLiteEngine"), fmt::runtime(message));
}

static String validateSQLiteDatabasePath(const String & path, ContextPtr context, bool need_check, bool throw_on_error)
{
    const String user_files_path = context->getUserFilesPath();

    String absolute_path;

    if (fs::path(path).is_relative())
        absolute_path = fs::absolute(fs::path(user_files_path) / path).lexically_normal();
    else
        absolute_path = fs::absolute(path).lexically_normal();

    /// `Context::isUserFilesPath` applies the boundary check that corresponds to the
    /// configuration: the resolved-path check when `user_files_policy` is configured, and the
    /// legacy lexical check on a plain `user_files_path`, where an admin-managed symlink inside
    /// the directory is an established way to expose an external location. Both forms reject a
    /// sibling root that merely shares a textual prefix (e.g. allowed
    /// `/var/lib/clickhouse/user_files` vs input `/var/lib/clickhouse/user_files_evil/db.sqlite`).
    if (need_check && !context->isUserFilesPath(absolute_path))
    {
        processSQLiteError(fmt::format("SQLite database file path '{}' must be inside 'user_files' directory", path), throw_on_error);
        return "";
    }

    return absolute_path;
}

SQLitePtr openSQLiteDB(const String & path, ContextPtr context, bool throw_on_error, SQLiteOpenMode mode)
{
    // If run in Local mode, no need for path checking.
    bool need_check = context->getApplicationType() != Context::ApplicationType::LOCAL;

    /// `sqlite3_open` works only on the local filesystem. With `user_files_policy`
    /// configured on a non-local disk (for example `s3_plain`), the configured
    /// user-files root resolves to a local metadata directory, not the disk's
    /// actual backing store. Reject up front instead of silently creating or
    /// reading an unrelated local file, mirroring the explicit guards added in
    /// `InputFormatErrorsLogger`, `EmbeddedRocksDB`, and the `file` dictionary
    /// source.
    if (auto user_files_volume = context->getUserFilesVolume())
    {
        for (const auto & disk : user_files_volume->getDisks())
        {
            if (!isPlainLocalDisk(*disk))
            {
                processSQLiteError(fmt::format("SQLite is not supported "
                                               "with non-plain-local `user_files_policy` disks (disk `{}` is not a plain local filesystem disk)",
                                               disk->getName()),
                                   throw_on_error);
                return nullptr;
            }
        }
    }

    auto database_path = validateSQLiteDatabasePath(path, context, need_check, throw_on_error);

    /// For attach database there is no throw mode.
    if (database_path.empty())
        return nullptr;

    const bool allow_create = mode == SQLiteOpenMode::ReadWriteCreate;
    if (allow_create && !fs::exists(database_path))
        LOG_DEBUG(getLogger("SQLite"), "SQLite database path {} does not exist, will create an empty SQLite database", database_path);

    /// Do not implicitly create a new empty database unless the mode is `ReadWriteCreate`. This is used when reopening a
    /// persisted table whose file was unavailable at load time: fabricating an empty database would hide the
    /// still-missing file and, worse, mark the deferred generated-column reclassification as complete against a
    /// database that does not contain the table yet.
    int open_flags = 0;
    switch (mode)
    {
        case SQLiteOpenMode::ReadOnly:
            open_flags = SQLITE_OPEN_READONLY;
            break;
        case SQLiteOpenMode::ReadWrite:
            open_flags = SQLITE_OPEN_READWRITE;
            break;
        case SQLiteOpenMode::ReadWriteCreate:
            open_flags = SQLITE_OPEN_READWRITE | SQLITE_OPEN_CREATE;
            break;
    }

    sqlite3 * tmp_sqlite_db = nullptr;
    int status = openSQLiteHandle(database_path, open_flags, &tmp_sqlite_db);

    if (status != SQLITE_OK)
    {
        /// `sqlite3_open_v2` allocates the connection handle even when it fails to open the database file
        /// (the only exception being an out-of-memory condition, in which case the handle is left null).
        /// The handle must be closed to avoid a memory leak, see https://www.sqlite.org/c3ref/open.html.
        /// `sqlite3_close` is a harmless no-op when passed a null pointer.
        sqlite3_close(tmp_sqlite_db);
        /// Name the file only in a record logged outside of a query: an exception or a query's log record can reach
        /// a client before its access to the database is checked.
        String file = !throw_on_error && CurrentThread::getQueryId().empty() ? " " + quoteString(database_path) : "";
        processSQLiteError(fmt::format("Cannot access sqlite database{}. Error status: {}. Message: {}",
                                       file, status, sqlite3_errstr(status)), throw_on_error);
        return nullptr;
    }

    /// Keep SQLite's default DQS behavior for stored schema SQL and user-provided `query` text. ClickHouse-generated
    /// identifiers use strict backquotes, so an unresolved generated projection still fails closed.
    auto result = std::shared_ptr<sqlite3>(tmp_sqlite_db, sqlite3_close);
    hardenSQLiteConnection(result.get(), open_flags);
    return result;
}

}

#endif
