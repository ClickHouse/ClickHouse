#include <Common/Exception.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/MSSQL/MSSQLSettings.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/StorageMSSQL.h>
#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <TableFunctions/registerTableFunctions.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_mssql;
}

namespace MSSQLSetting
{
    extern const MSSQLSettingsBool keep_identity;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_QUERY;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

class TableFunctionMSSQL : public ITableFunction
{
public:
    static constexpr auto name = "mssql";
    std::string getName() const override { return name; }

    /// The third argument may be `query('...')`, a query that is sent to SQL Server as it is.
    /// Such an argument must not be analyzed as an ordinary expression.
    VectorWithMemoryTracking<size_t> skipAnalysisForArguments(const QueryTreeNodePtr &, ContextPtr) const override { return {2}; }

    ASTPtr getTableEngineDefinition(bool columns_inferred_from_this_call) const override;

private:
    StoragePtr executeImpl(
        const ASTPtr & ast_function, ContextPtr context,
        const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const override;

    const char * getStorageEngineName() const override { return "MSSQL"; }

    /// A table that is created from the table function depends on the named collection of its arguments.
    String getUsedNamedCollectionName() const override { return configuration ? configuration->named_collection_name : String{}; }

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;
    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    MSSQL::ConnectionPoolPtr pool;
    std::optional<StorageMSSQL::Configuration> configuration;
    bool keep_identity = false;

    ASTs definition_arguments; /// The arguments as written, without SETTINGS.
    ASTPtr settings_query;
};

StoragePtr TableFunctionMSSQL::executeImpl(
    const ASTPtr & /*ast_function*/, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const
{
    /// `INSERT INTO FUNCTION` is refused before the storage is created, so that the query is not sent to SQL Server
    /// only to learn its structure. It is the only caller that sets `is_insert_query` and passes no columns:
    /// `CREATE TABLE ... AS mssql(...)` sets it as well, with the columns of the table, and such a table is read.
    /// An insert into it is refused by the storage.
    if (is_insert_query && cached_columns.empty() && configuration->table_or_query.isQuery())
        throw Exception(ErrorCodes::INCORRECT_QUERY,
            "Cannot INSERT into the `mssql` table function: it represents the result of a query passed to SQL Server, which is read-only");

    auto result = std::make_shared<StorageMSSQL>(
        StorageID(getDatabaseName(), table_name),
        pool,
        configuration->table_or_query,
        configuration->schema,
        keep_identity,
        cached_columns,
        ConstraintsDescription{},
        String{},
        context);

    result->startup();
    return result;
}

ColumnsDescription TableFunctionMSSQL::getActualTableStructure(ContextPtr context, bool /*is_insert_query*/) const
{
    return StorageMSSQL::getTableStructureFromData(pool, configuration->table_or_query, configuration->schema, context);
}

ASTPtr TableFunctionMSSQL::getTableEngineDefinition(bool columns_inferred_from_this_call) const
{
    if (!columns_inferred_from_this_call || !areWrittenAsValues(definition_arguments, /* query_argument= */ 2))
        return nullptr;

    return makeTableEngineDefinition("MSSQL", definition_arguments, settings_query);
}

void TableFunctionMSSQL::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    /// A table that was created from the table function is loaded back without the setting, like a table of the engine.
    if (!arguments_from_stored_definition && !context->getSettingsRef()[Setting::enable_mssql])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The `mssql` table function is experimental. Set the setting `enable_mssql` to enable it");

    const auto & func_args = ast_function->as<ASTFunction &>();
    if (!func_args.arguments)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function `mssql` must have arguments");

    /// A copy: the query is left as it is, because it may be formatted and executed again (an asynchronous insert does that).
    ASTs args = func_args.arguments->children;

    ASTPtr settings_ast;
    for (auto it = args.begin(); it != args.end(); ++it)
    {
        if ((*it)->as<ASTSetQuery>())
        {
            settings_ast = *it;
            args.erase(it);
            break;
        }
    }

    /// The settings in the trailing `SETTINGS` clause take precedence over those of a named collection.
    MSSQLSettings settings;
    configuration.emplace(StorageMSSQL::getConfiguration(
        args, context, settings, /* table_id= */ nullptr, settings_ast ? settings_ast->as<ASTSetQuery>() : nullptr));
    definition_arguments = args;
    settings_query = settings_ast;

    if (settings_ast)
        settings.loadFromQuery(settings_ast->as<ASTSetQuery &>());

    keep_identity = settings[MSSQLSetting::keep_identity];
    pool = StorageMSSQL::createConnectionPool(*configuration, settings);
}

}


void registerTableFunctionMSSQL(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionMSSQL>({.description = R"DOCS_MD(
Allows `SELECT` and `INSERT` queries on data that is stored in Microsoft SQL Server or Azure SQL.

ClickHouse connects to SQL Server itself, with its own implementation of the Tabular Data Stream protocol: neither an ODBC driver nor `clickhouse-odbc-bridge` is needed.

<Info>
This is an experimental feature that may change in backwards-incompatible ways in future releases.
Enable the `mssql` table function and the `MSSQL` table engine with the setting [enable_mssql](/reference/settings/session-settings/enable#enable_mssql):

`SET enable_mssql = 1`.
</Info>

## Syntax {#syntax}

```sql
mssql({host:port, database, table, user, password[, schema] | named_collection[, option=value [,..]]} [, SETTINGS name=value, ...])
```

## Arguments {#arguments}

| Argument    | Description                                                                                                         |
|-------------|---------------------------------------------------------------------------------------------------------------------|
| `host:port` | The address of SQL Server. The default port is 1433.                                                                |
| `database`  | The name of the database.                                                                                           |
| `table`     | The name of the table, or a query in Transact-SQL to send to SQL Server as it is, wrapped into the `query` function (see [Passing a query instead of a table name](/reference/engines/table-engines/integrations/mssql#passing-a-query)). |
| `user`      | The name of a login of SQL Server.                                                                                  |
| `password`  | The password of the login.                                                                                          |
| `schema`    | The schema of the table. Optional.                                                                                  |

The arguments can also be passed with a [named collection](/concepts/features/configuration/server-config/named-collections), where `host` and `port` are separate keys. This is recommended for production.

The [settings of the `MSSQL` table engine](/reference/engines/table-engines/integrations/mssql#settings) can be specified in a trailing `SETTINGS` clause or as keys of the named collection. The certificate of the server is verified by default: a server with a self-signed certificate needs `SETTINGS trust_server_certificate = 1`.

## Returned value {#returned-value}

A table object with the columns of the table in SQL Server, or of the result of the query.

<Note>
In an `INSERT` query, write `TABLE FUNCTION` before `mssql(...)` to distinguish the table function from a table name followed by a list of columns.
</Note>

## Implementation details {#implementation-details}

See the [`MSSQL` table engine](/reference/engines/table-engines/integrations/mssql#implementation-details) for the data types, for the conditions that are executed by SQL Server, for what a query can be, for how the data is inserted, and for the limitations.

## Examples {#examples}

Reading a table:

```sql
SELECT * FROM mssql('mssql.example.com:1433', 'sales', 'orders', 'reader', '...') WHERE id > 100;
```

Having SQL Server compute an aggregation:

```sql
SELECT *
FROM mssql('mssql.example.com:1433', 'sales', query('SELECT customer_id, SUM(amount) AS total FROM dbo.orders GROUP BY customer_id'), 'reader', '...');
```

Copying data from ClickHouse to SQL Server:

```sql
INSERT INTO TABLE FUNCTION mssql('mssql.example.com:1433', 'sales', 'orders_archive', 'writer', '...')
SELECT id, customer, amount, created FROM local_orders;
```

A server with a self-signed certificate, and a longer timeout:

```sql
SELECT count() FROM mssql('localhost:1433', 'sales', 'orders', 'sa', '...', SETTINGS trust_server_certificate = 1, read_write_timeout = 600);
```

## Related {#related}

- [The `MSSQL` table engine](/reference/engines/table-engines/integrations/mssql)
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, mysqlPostgreSQLSecretArguments(4), {.named_collection_argument = 0});
}

}
