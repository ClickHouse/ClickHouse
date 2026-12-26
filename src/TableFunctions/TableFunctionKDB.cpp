#include <Common/Exception.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/KDB/KDBSettings.h>
#include <Storages/KDB/StorageKDB.h>
#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <TableFunctions/registerTableFunctions.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_kdb;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

class TableFunctionKDB : public ITableFunction
{
public:
    static constexpr auto name = "kdb";
    std::string getName() const override { return name; }

    /// A table that does not exist yet gets the columns of the query that fills it: `INSERT INTO FUNCTION kdb(...) SELECT ...`.
    /// Whether the table exists is found out when the function is executed, after the access is checked.
    bool needStructureHint() const override { return true; }
    void setStructureHint(const ColumnsDescription & structure_hint_) override { structure_hint = structure_hint_; }

    /// A table that is created with `CREATE TABLE ... AS kdb(...)` is over the files of this server, like a `KDB` table.
    /// See `StorageKDB::hasUnreplicatedTableDataOnDisk`.
    bool hasUnreplicatedTableDataOnDisk() const override { return true; }

private:
    StoragePtr executeImpl(
        const ASTPtr & ast_function, ContextPtr context,
        const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const override;

    const char * getStorageEngineName() const override { return "KDB"; }

    /// A table that is created with `CREATE TABLE ... AS kdb(...)` is a `KDB` table, and its storage is made on the first
    /// query to it. So a new definition is checked here as a `CREATE TABLE` query with the engine checks it:
    /// a table is not created over the files that the server must not use, or with the columns that it cannot have.
    void checkNewTableDefinition(const ColumnsDescription & columns, const ContextPtr & context) const override;

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;
    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    std::optional<StorageKDB::Configuration> configuration;
    ColumnsDescription structure_hint;
};

StoragePtr TableFunctionKDB::executeImpl(
    const ASTPtr & /*ast_function*/, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const
{
    ColumnsDescription columns = isTableDefinition(cached_columns) ? cached_columns : getActualTableStructure(context, is_insert_query);

    auto result = std::make_shared<StorageKDB>(
        StorageID(getDatabaseName(), table_name),
        *configuration,
        columns,
        ConstraintsDescription{},
        String{},
        partition_by,
        nullptr,
        context);

    result->startup();
    return result;
}

void TableFunctionKDB::checkNewTableDefinition(const ColumnsDescription & columns, const ContextPtr & context) const
{
    configuration->policy.check(configuration->path);

    /// The checks are the ones of a table of the engine, so they are done by a table that is made for them only:
    /// its name is not used.
    std::make_shared<StorageKDB>(
        StorageID(getDatabaseName(), getName()),
        *configuration,
        columns,
        ConstraintsDescription{},
        String{},
        partition_by,
        nullptr,
        context)->checkDefinitionOfNewTable(context);
}

ColumnsDescription TableFunctionKDB::getActualTableStructure(ContextPtr context, bool /*is_insert_query*/) const
{
    /// `PARTITION BY` of an `INSERT` tells the kind of the partitions where their names do not.
    StorageKDB::Configuration configuration_of_query = *configuration;
    configuration_of_query.requested_partition_kind = StorageKDB::parsePartitionBy(partition_by);

    /// The columns of a table that exists are the ones that its files have.
    if (!structure_hint.empty() && !StorageKDB::locateTable(configuration_of_query, context).exists)
        return structure_hint;
    return StorageKDB::getTableStructureFromData(configuration_of_query, context, structure_hint);
}

void TableFunctionKDB::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    /// A table that was created from the table function is loaded back without the setting, like a table of the engine.
    if (!arguments_from_stored_definition && !context->getSettingsRef()[Setting::enable_kdb])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The `kdb` table function is experimental. Set the setting `enable_kdb` to enable it");

    const auto & func_args = ast_function->as<ASTFunction &>();
    if (!func_args.arguments)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function `kdb` must have arguments");

    /// A copy: the query is left as it is, because it may be formatted and executed again (an asynchronous insert does that).
    ASTs args = func_args.arguments->children;

    KDBSettings settings;
    for (auto it = args.begin(); it != args.end(); ++it)
    {
        if (const auto * settings_ast = (*it)->as<ASTSetQuery>())
        {
            settings.loadFromQuery(*settings_ast);
            args.erase(it);
            break;
        }
    }

    configuration.emplace(StorageKDB::getConfiguration(args, settings, context));
}

}


void registerTableFunctionKDB(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionKDB>({.description = R"DOCS_MD(
Reads the tables that kdb+ and KDB-X keep on disk: splayed tables, the tables of partitioned and segmented databases, and tables that are serialized into one file. Writes splayed tables and the tables of partitioned and segmented databases; a table in one file can only be read.

ClickHouse reads and writes the files itself: neither kdb+ nor its libraries are needed.

<Info>
This is an experimental feature that may change in backwards-incompatible ways in future releases.
Enable the `kdb` table function and the `KDB` table engine with the setting [enable_kdb](/reference/settings/session-settings/enable#enable_kdb):

`SET enable_kdb = 1`.
</Info>

## Syntax {#syntax}

```sql
kdb(path[, table] [, SETTINGS name=value, ...])
```

## Arguments {#arguments}

| Argument | Description                                                                                                                                                                                                                                                         |
|----------|---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------|
| `path`   | The path to a table or to a database (see [Tables on disk](/reference/engines/table-engines/integrations/kdb#tables-on-disk)). On a server it has to be inside of [user_files_path](/reference/settings/server-settings/settings/user#user_files_path), and a path that is not absolute is a path in that directory. `clickhouse-local` uses any path. |
| `table`  | The name of a table of the database at `path`. Optional.                                                                                                                                                                                                              |

The [settings of the `KDB` table engine](/reference/engines/table-engines/integrations/kdb#settings), which tell how to compress the files that an `INSERT` creates and how large the lists with repeated objects can be, can be specified in a trailing `SETTINGS` clause.

## Returned value {#returned-value}

A table object with the columns that are found in the files of the kdb+ table. See the [`KDB` table engine](/reference/engines/table-engines/integrations/kdb#data-types) for the types of the columns, for the nulls, and for what can and what cannot be read and written.

## Reading {#reading}

Only the files of the columns that a query needs are read, and only the partitions that the conditions on the column of the partitions allow. If a column has the attribute `s#` or `p#` of kdb+, only the rows that the conditions on the column can hold for are read: see [Sorted tables](/reference/engines/table-engines/integrations/kdb#sorted-tables). The table function does not know the key of a table: declare it with `ORDER BY` in a `KDB` table. `count()` over the whole table, without conditions, reads no column: the file of the first column of the table tells the number of the rows.

The partitions of a database can be in an object storage with the interface of S3, as kdb+ keeps them: the file `par.txt` in the directory of the database lists the URL of the segment (`s3://bucket/path`). Such partitions are only read. See [Segments in an object storage](/reference/engines/table-engines/integrations/kdb#segments-in-object-storage).

A column that is stored as one serialized object is an exception: such a file does not tell where its rows are, so it is loaded as a whole, and it takes the memory of its size and of its items. The table function loads it for every query, to find the type of the column, also when the query does not read the column. A `KDB` table with a list of columns loads it for the queries that read the column, whatever rows `PREWHERE` leaves, and for every query if it is the first column of the table: see [Reading](/reference/engines/table-engines/integrations/kdb#reading).

## Inserting {#inserting}

`INSERT INTO FUNCTION kdb(...) SELECT ...` appends rows to a table. If the table does not exist, it is created with the columns of the `SELECT` query. To create a table of a partitioned database, write `PARTITION BY` with the name of the column of the partitions (`date`, `month`, `year` or `int`) after the function.

If the table exists, the columns of the query go to the columns of the table by position, and the values are converted to the types of the columns of the table, as in any `INSERT ... SELECT` query. An integer that does not fit into the type of a column wraps around in such a conversion, so insert the values of the types of the table.

## Creating a table {#creating-a-table}

`CREATE TABLE t AS kdb(...)` creates a table over the kdb+ table, like a table with the [`KDB` table engine](/reference/engines/table-engines/integrations/kdb) and the same arguments: with the columns that are found in the files, or with the columns that the query lists. The query is checked as a `CREATE TABLE` query with the engine is (see [Creating a table](/reference/engines/table-engines/integrations/kdb#creating-a-table)): it is refused if the path is not one that the server can use, if the kdb+ table exists and does not have a column that the query lists, or if the table does not exist and an `INSERT` could not create it with these columns. `PARTITION BY` and `ORDER BY` can be specified only for a table with the engine.

## Examples {#examples}

Reading a splayed table and a table of a partitioned database:

```sql
SET enable_kdb = 1;

SELECT * FROM kdb('db/instruments');

SELECT date, sym, max(price) FROM kdb('db', 'trade') WHERE date = '2024-01-02' GROUP BY date, sym;
```

Looking at the columns of a table:

```sql
DESCRIBE kdb('db', 'trade');
```

Writing the result of a query as a table of a partitioned database, with compressed files:

```sql
INSERT INTO FUNCTION kdb('db', 'trade', SETTINGS compression_method = 'zstd') PARTITION BY date
SELECT toDate32(time) AS date, time, sym, price, size FROM trades_in_clickhouse;
```

With `clickhouse-local`, to convert a kdb+ table to a Parquet file:

```bash
clickhouse-local --enable_kdb 1 --query "SELECT * FROM kdb('/data/db', 'trade') INTO OUTFILE 'trade.parquet'"
```

## See also {#see-also}

- [The `KDB` table engine](/reference/engines/table-engines/integrations/kdb)
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{});
}

}
