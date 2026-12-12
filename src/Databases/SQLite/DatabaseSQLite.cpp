#include <Databases/SQLite/DatabaseSQLite.h>

#if USE_SQLITE

#include <Storages/AlterCommands.h>
#include <Common/logger_useful.h>
#include <Common/ProfileEvents.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <Databases/DatabaseFactory.h>
#include <Databases/SQLite/fetchSQLiteTableStructure.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Parsers/ASTFunction.h>
#include <Processors/Formats/Impl/SQLiteCommon.h>
#include <Storages/StorageSQLite.h>
#include <Databases/SQLite/SQLiteUtils.h>


namespace ProfileEvents
{
    extern const Event DatabaseTablesEnumerated;
}

namespace DB
{
namespace Setting
{
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
}

namespace ErrorCodes
{
    extern const int SQLITE_ENGINE_ERROR;
    extern const int UNKNOWN_TABLE;
    extern const int BAD_ARGUMENTS;
}

DatabaseSQLite::DatabaseSQLite(
        ContextPtr context_,
        const String & database_name_,
        const ASTStorage * database_engine_define_,
        bool is_attach_,
        const String & database_path_)
    : DatabaseWithAltersOnDiskBase(database_name_)
    , WithContext(context_->getGlobalContext())
    , database_engine_define(database_engine_define_->clone())
    , database_path(database_path_)
    , log(getLogger("DatabaseSQLite"))
{
    /// Only a genuine `CREATE DATABASE ... ENGINE = SQLite(...)` may create a missing database file. On
    /// `ATTACH` (including replaying the stored definition on server startup) a missing file must stay
    /// missing, so that table lookups surface `Cannot access sqlite database` instead of silently operating
    /// on a fabricated empty database. The connection opened here is not kept: see `openConnection`.
    openSQLiteDB(database_path_, context_, /* throw_on_error */ !is_attach_,
                 is_attach_ ? SQLiteOpenMode::ReadOnly : SQLiteOpenMode::ReadWriteCreate);
}


DatabaseSQLite::SQLitePtr DatabaseSQLite::openConnection() const
{
    /// Table discovery, existence checks and schema fetches must describe the database file that is at the
    /// path now, not the one that was there when the database was created or attached. A long-lived
    /// connection would keep the file it was opened on: after the file has been replaced at the same path
    /// (`mv new.sqlite data.sqlite`), it still sees the old, unlinked file, so `SHOW TABLES` would keep
    /// listing the old tables, a table of the replacement would be reported as missing, and a table would be
    /// read with the old schema. `StorageSQLite` opens its scans and writes afresh for the same reason.
    ///
    /// The connection never creates the file: a missing file surfaces an error here instead of reading a
    /// fabricated empty database, both when the file was unavailable on `ATTACH` and when it went missing
    /// later.
    ///
    /// These connections only read metadata (the tables' data is read and written by `StorageSQLite` through its
    /// own connections), so they are read-only and never modify the file, e.g. by rolling back a hot journal.
    return openSQLiteDB(database_path, getContext(), /* throw_on_error */ true, SQLiteOpenMode::ReadOnly);
}


bool DatabaseSQLite::empty() const
{
    /// Refuse when the database file is unavailable: an unreadable file must not be reported as an
    /// empty database. This does not make a database attached over a missing file impossible to remove,
    /// because `shouldBeEmptyOnDetach` is `false` for this engine (like for the other external database
    /// engines), so `DROP DATABASE` and `DETACH DATABASE` never probe emptiness here.
    std::lock_guard lock(mutex);
    return fetchTablesList(openConnection().get()).empty();
}


DatabaseTablesIteratorPtr DatabaseSQLite::getTablesIterator(ContextPtr local_context, const IDatabase::FilterByNameFunction & filter_by_table_name, bool) const
{
    std::lock_guard lock(mutex);

    Tables tables;

    /// Do not allow to throw here, because this might be, for example, a query to system.tables:
    /// enumeration of one broken SQLite database (e.g. its file is missing after a fail-closed
    /// `ATTACH`) must not fail queries that enumerate tables of all databases. Direct table access
    /// (`fetchTable`, `checkSQLiteTable`) still fails closed. The same is done for other external
    /// database engines, see `DatabasePostgreSQL::getTablesIterator`.
    try
    {
        auto sqlite_db = openConnection();
        auto table_names = fetchTablesList(sqlite_db.get());
        /// Apply the filter before `fetchTable`: it reads the structure of one table, so a query
        /// that names the tables it wants must not pay for the whole database.
        for (const auto & table_name : table_names)
            if (!filter_by_table_name || filter_by_table_name(table_name))
                tables[table_name] = fetchTable(sqlite_db, table_name, local_context, true);
    }
    catch (...)
    {
        /// Log below the `warning` level: with `send_logs_level = 'warning'` (set e.g. by the test
        /// harness for every query) an `error`-level record would be forwarded to every client whose
        /// unrelated query enumerates tables, and the error is reported properly on direct access anyway.
        tryLogCurrentException(log, "", LogsLevel::information);
    }

    ProfileEvents::increment(ProfileEvents::DatabaseTablesEnumerated, tables.size());
    return std::make_unique<DatabaseTablesSnapshotIterator>(tables, database_name);
}


NameSet DatabaseSQLite::fetchTablesList(sqlite3 * sqlite_db)
{
    std::unordered_set<String> tables;
    /// Escape the `_` in the `sqlite_` prefix so that `LIKE` treats it as a literal underscore
    /// rather than a single-character wildcard. Otherwise a genuine user table such as `sqliteX`
    /// would be excluded together with the internal `sqlite_*` tables and stay hidden from
    /// `SHOW TABLES`, `DatabaseSQLite::empty` and table discovery.
    static const String query = "SELECT name FROM sqlite_master "
                                "WHERE type = 'table' AND name NOT LIKE 'sqlite\\_%' ESCAPE '\\'";

    /// Preparing and stepping need a shared lock on the database; retry instead of failing while a
    /// concurrent writer holds an exclusive lock, like the scan paths do.
    auto statement = SQLiteFormatImpl::prepareSQLiteStatementRetryOnBusy(sqlite_db, query);

    while (true)
    {
        int status = SQLiteFormatImpl::stepSQLiteStatementRetryOnBusy(statement.get());
        if (status == SQLITE_DONE)
            break;

        if (status != SQLITE_ROW)
            throw Exception(ErrorCodes::SQLITE_ENGINE_ERROR,
                            "Cannot fetch sqlite database tables. Error status: {}. Message: {}",
                            status, sqlite3_errmsg(sqlite_db));

        const auto * name_data = reinterpret_cast<const char *>(sqlite3_column_text(statement.get(), 0));
        int name_size = sqlite3_column_bytes(statement.get(), 0);
        tables.insert(String(name_data ? name_data : "", static_cast<size_t>(name_size)));
    }

    return tables;
}


bool DatabaseSQLite::checkSQLiteTable(sqlite3 * sqlite_db, const String & table_name)
{
    /// The table name is passed as a bound parameter instead of being re-serialized into the SQL text:
    /// SQLite string literals have no escape sequences (only an embedded quote is doubled), so any
    /// backslash-style textual escaping would make the existence check miss a valid table whose name
    /// contains e.g. a newline or a tab.
    static const String query = "SELECT 1 FROM sqlite_master WHERE type = 'table' AND name = ?";

    /// Preparing and stepping need a shared lock on the database; retry instead of failing while a
    /// concurrent writer holds an exclusive lock, like the scan paths do.
    auto statement = SQLiteFormatImpl::prepareSQLiteStatementRetryOnBusy(sqlite_db, query);
    sqlite3_stmt * compiled_stmt = statement.get();

    int status = sqlite3_bind_text64(compiled_stmt, 1, table_name.data(), table_name.size(), SQLITE_STATIC, SQLITE_UTF8);
    if (status != SQLITE_OK)
        throw Exception(ErrorCodes::SQLITE_ENGINE_ERROR,
                        "Cannot check sqlite table. Error status: {}. Message: {}",
                        status, sqlite3_errmsg(sqlite_db));

    status = SQLiteFormatImpl::stepSQLiteStatementRetryOnBusy(compiled_stmt);
    if (status == SQLITE_ROW)
        return true;
    if (status == SQLITE_DONE)
        return false;

    throw Exception(ErrorCodes::SQLITE_ENGINE_ERROR,
                    "Cannot check sqlite table. Error status: {}. Message: {}",
                    status, sqlite3_errmsg(sqlite_db));
}


bool DatabaseSQLite::isTableExist(const String & table_name, ContextPtr) const
{
    std::lock_guard lock(mutex);
    return checkSQLiteTable(openConnection().get(), table_name);
}


StoragePtr DatabaseSQLite::tryGetTable(const String & table_name, ContextPtr local_context) const
{
    std::lock_guard lock(mutex);
    return fetchTable(openConnection(), table_name, local_context, false);
}


StoragePtr DatabaseSQLite::fetchTable(const SQLitePtr & sqlite_db, const String & table_name, ContextPtr local_context, bool table_checked) const
{
    if (!table_checked && !checkSQLiteTable(sqlite_db.get(), table_name))
        return StoragePtr{};

    auto columns = fetchSQLiteTableStructure(sqlite_db.get(), table_name);

    if (!columns)
        return StoragePtr{};

    auto storage = std::make_shared<StorageSQLite>(
        StorageID(database_name, table_name),
        sqlite_db,
        database_path,
        TableNameOrQuery(TableNameOrQuery::Type::TABLE, table_name),
        std::move(*columns),
        ConstraintsDescription{},
        /* comment = */ "",
        local_context,
        /* generated_columns_reclassification_pending_ = */ false);

    return storage;
}


ASTPtr DatabaseSQLite::getCreateDatabaseQueryImpl() const
{
    auto create_query = make_intrusive<ASTCreateQuery>();
    create_query->setDatabase(database_name);
    create_query->set(create_query->storage, database_engine_define);

    if (!comment.empty())
        create_query->set(create_query->comment, make_intrusive<ASTLiteral>(comment));

    return create_query;
}

ASTPtr DatabaseSQLite::getCreateTableQueryImpl(const String & table_name, ContextPtr local_context, bool throw_on_error) const
{
    StoragePtr storage;
    {
        std::lock_guard lock(mutex);
        storage = fetchTable(openConnection(), table_name, local_context, false);
    }
    if (!storage)
    {
        if (throw_on_error)
            throw Exception(ErrorCodes::UNKNOWN_TABLE, "SQLite table {}.{} does not exist",
                            getDatabaseName(), table_name);
        return nullptr;
    }
    auto table_storage_define = database_engine_define->clone();
    ASTStorage * ast_storage = table_storage_define->as<ASTStorage>();
    ast_storage->engine->setKind(ASTFunction::Kind::TABLE_ENGINE);
    auto storage_engine_arguments = ast_storage->engine->arguments;
    auto table_id = storage->getStorageID();
    /// Add table_name to engine arguments
    storage_engine_arguments->children.insert(storage_engine_arguments->children.begin() + 1, make_intrusive<ASTLiteral>(table_id.table_name));

    const Settings & settings = getContext()->getSettingsRef();

    auto create_table_query = DB::getCreateQueryFromStorage(
        storage,
        table_storage_define,
        true,
        static_cast<uint32_t>(settings[Setting::max_parser_depth]),
        static_cast<uint32_t>(settings[Setting::max_parser_backtracks]),
        throw_on_error,
        getContext());

    return create_table_query;
}

void registerDatabaseSQLite(DatabaseFactory & factory);
void registerDatabaseSQLite(DatabaseFactory & factory)
{
    auto create_fn = [](const DatabaseFactory::Arguments & args)
    {
        auto * engine_define = args.create_query.storage;
        const ASTFunction * engine = engine_define->engine;

        if (!engine->arguments || engine->arguments->children.size() != 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "SQLite database requires 1 argument: database path");

        const auto & arguments = engine->arguments->children;

        String database_path = safeGetLiteralValue<String>(arguments[0], "SQLite");

        return std::make_shared<DatabaseSQLite>(args.context, args.database_name, engine_define, args.create_query.attach, database_path); // STYLE_CHECK_ALLOW_ATTACH_FLAG
    };
    factory.registerDatabase("SQLite", create_fn, SecretArgumentsSpec{}, {
        .supports_arguments = true,
        .is_external = true,
        .source_access_type = AccessTypeObjects::Source::SQLITE,
    }, Documentation{
        .description = R"DOCS_MD(
Allows to connect to [SQLite](https://www.sqlite.org/index.html) database and perform `INSERT` and `SELECT` queries to exchange data between ClickHouse and SQLite.

## Creating a database {#creating-a-database}

```sql
    CREATE DATABASE sqlite_database
    ENGINE = SQLite('db_path')
```

**Engine Parameters**

- `db_path` — Path to a file with SQLite database.

<a id="data_types-support"></a>
## Data types support {#data-types-support}

The table below shows the default type mapping when ClickHouse automatically infers schema from SQLite:

| SQLite declared type | ClickHouse |
|----------------------|------------|
| Type name contains `INT` | [`Int64`](/reference/data-types/int-uint) |
| `REAL`, `FLOAT`, `DOUBLE` | [`Float64`](/reference/data-types/float) |
| Other types, including `TEXT` and `BLOB` | [`String`](/reference/data-types/string) |

When you explicitly define a table with specific ClickHouse types using the [SQLite table engine](/reference/engines/table-engines/integrations/sqlite), the following ClickHouse types can be parsed from SQLite TEXT columns:

- [Date](/reference/data-types/date), [Date32](/reference/data-types/date32)
- [DateTime](/reference/data-types/datetime), [DateTime64](/reference/data-types/datetime64)
- [UUID](/reference/data-types/uuid)
- [Enum8, Enum16](/reference/data-types/enum)
- [Decimal32, Decimal64, Decimal128, Decimal256](/reference/data-types/decimal)
- [FixedString](/reference/data-types/fixedstring)
- All integer types ([UInt8, UInt16, UInt32, UInt64, UInt128, UInt256, Int8, Int16, Int32, Int64, Int128, Int256](/reference/data-types/int-uint))
- [Float32, Float64](/reference/data-types/float)

SQLite has dynamic typing: in an ordinary (non-`STRICT`) table, a column can hold a value of any storage class, whatever its declared type. A value read into an integer column must be an integer: a `REAL` value with a fractional part or outside the `Int64` range, a `TEXT` value that is not an integer literal, or a `BLOB` value fails the read. To read such values, declare the column as `String` (or `Float64` for `REAL` values) in a table with the [SQLite](/reference/engines/table-engines/integrations/sqlite) engine, or cast it to text in a query passed to SQLite. Other conversions into a ClickHouse type that differs from the declared SQLite type follow the SQLite and ClickHouse conversion rules: for example, an `INTEGER` value that does not fit into a narrower integer type wraps around.

## Specifics and recommendations {#specifics-and-recommendations}

SQLite stores the entire database (definitions, tables, indices, and the data itself) as a single cross-platform file on a host machine. During writing SQLite locks the entire database file, therefore write operations are performed sequentially. Read operations can be multi-tasked.
SQLite does not require service management (such as startup scripts) or access control based on `GRANT` and passwords. Access control is handled by means of file-system permissions given to the database file itself.

## Usage example {#usage-example}

Database in ClickHouse, connected to the SQLite:

```sql
CREATE DATABASE sqlite_db ENGINE = SQLite('sqlite.db');
SHOW TABLES FROM sqlite_db;
```

```text
┌──name───┐
│ table1  │
│ table2  │
└─────────┘
```

Shows the tables:

```sql
SELECT * FROM sqlite_db.table1;
```

```text
┌─col1──┬─col2─┐
│ line1 │    1 │
│ line2 │    2 │
│ line3 │    3 │
└───────┴──────┘
```
Inserting data into SQLite table from ClickHouse table:

```sql
CREATE TABLE clickhouse_table(`col1` String,`col2` Int16) ENGINE = MergeTree() ORDER BY col2;
INSERT INTO clickhouse_table VALUES ('text',10);
INSERT INTO sqlite_db.table1 SELECT * FROM clickhouse_table;
SELECT * FROM sqlite_db.table1;
```

```text
┌─col1──┬─col2─┐
│ line1 │    1 │
│ line2 │    2 │
│ line3 │    3 │
│ text  │   10 │
└───────┴──────┘
```
)DOCS_MD",
        .syntax = "ENGINE = SQLite('path_to_database_file')",
        .related = {"MySQL", "PostgreSQL"}});
}
}

#endif
