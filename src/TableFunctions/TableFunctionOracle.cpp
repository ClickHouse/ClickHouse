#include <Common/Exception.h>
#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/Oracle/OracleSettings.h>
#include <Storages/StorageOracle.h>
#include <TableFunctions/ITableFunction.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <TableFunctions/registerTableFunctions.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_oracle;
}

namespace OracleSetting
{
    extern const OracleSettingsUInt64 fetch_size;
    extern const OracleSettingsUInt64 insert_batch_size;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_QUERY;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

class TableFunctionOracle : public ITableFunction
{
public:
    static constexpr auto name = "oracle";
    std::string getName() const override { return name; }

    /// The 3rd argument may be a query passed to Oracle as is - `query('SELECT ...')`.
    /// Such an argument must not be analyzed as an ordinary expression.
    VectorWithMemoryTracking<size_t> skipAnalysisForArguments(const QueryTreeNodePtr &, ContextPtr) const override { return {2}; }

    ASTPtr getTableEngineDefinition(bool columns_inferred_from_this_call) const override;

private:
    StoragePtr executeImpl(
        const ASTPtr & ast_function, ContextPtr context,
        const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const override;

    const char * getStorageEngineName() const override { return "Oracle"; }

    ColumnsDescription getActualTableStructure(ContextPtr context, bool is_insert_query) const override;
    /// A table that is created from the table function depends on the named collection of its arguments.
    String getUsedNamedCollectionName() const override { return configuration ? configuration->named_collection_name : String{}; }

    void parseArguments(const ASTPtr & ast_function, ContextPtr context) override;

    Oracle::ConnectionPoolPtr connection_pool;
    std::optional<StorageOracle::Configuration> configuration;
    UInt64 fetch_size = 0;
    UInt64 insert_batch_size = 0;

    ASTs definition_arguments; /// The arguments as written, without SETTINGS.
    ASTPtr settings_query;
};

StoragePtr TableFunctionOracle::executeImpl(
    const ASTPtr & /*ast_function*/, ContextPtr context, const std::string & table_name, ColumnsDescription cached_columns, bool is_insert_query) const
{
    /// `INSERT INTO FUNCTION` with a query is refused before the storage is created, so that Oracle is not asked for
    /// the columns of the query only to refuse the insert. It is the only caller that sets `is_insert_query` and passes
    /// no columns: `CREATE TABLE ... AS oracle(...)` sets it as well, with the columns of the table, and such a table
    /// is read. An insert into it is refused by the storage.
    if (is_insert_query && cached_columns.empty() && configuration->table_or_query.isQuery())
        throw Exception(ErrorCodes::INCORRECT_QUERY,
            "Cannot INSERT into the `oracle` table function: it represents the result of a query passed to Oracle, which is read-only");

    auto result = std::make_shared<StorageOracle>(
        StorageID(getDatabaseName(), table_name),
        connection_pool,
        configuration->table_or_query,
        configuration->schema,
        fetch_size,
        insert_batch_size,
        cached_columns,
        ConstraintsDescription{},
        String{},
        context);

    result->startup();
    return result;
}

ColumnsDescription TableFunctionOracle::getActualTableStructure(ContextPtr context, bool /*is_insert_query*/) const
{
    return StorageOracle::getTableStructureFromData(connection_pool, configuration->table_or_query, configuration->schema, context);
}

ASTPtr TableFunctionOracle::getTableEngineDefinition(bool columns_inferred_from_this_call) const
{
    if (!columns_inferred_from_this_call || !areWrittenAsValues(definition_arguments, /* query_argument= */ 2))
        return nullptr;

    return makeTableEngineDefinition("Oracle", definition_arguments, settings_query);
}

void TableFunctionOracle::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    /// The setting is for using the table function in a query. The definition of a table that was created
    /// from the table function keeps it, and such a table is loaded without the setting.
    if (!arguments_from_stored_definition && !context->getSettingsRef()[Setting::enable_oracle])
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "The `oracle` table function is experimental. Set the setting `enable_oracle` to enable it");

    const auto & func_args = ast_function->as<ASTFunction &>();
    if (!func_args.arguments)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function 'oracle' must have arguments.");

    /// The settings of the connection may follow the arguments as a `SETTINGS` clause, like on the table engine.
    /// They are taken out of a copy of the list of the arguments: the query itself is kept as it is, because it becomes
    /// the definition of a table that is created from the table function, and the settings must be there
    /// when the table is loaded again.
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

    OracleSettings oracle_settings;
    configuration.emplace(StorageOracle::getConfiguration(
        args, context, oracle_settings, /*table_id=*/ nullptr, settings_ast ? settings_ast->as<ASTSetQuery>() : nullptr));
    definition_arguments = args;
    settings_query = settings_ast;

    /// Applied after `getConfiguration`, so that the `SETTINGS` clause has precedence over the named collection.
    if (settings_ast)
        oracle_settings.loadFromQuery(settings_ast->as<ASTSetQuery &>());

    fetch_size = oracle_settings[OracleSetting::fetch_size];
    insert_batch_size = oracle_settings[OracleSetting::insert_batch_size];
    connection_pool = StorageOracle::createPool(*configuration, oracle_settings, context);
}

}


void registerTableFunctionOracle(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionOracle>({.description = R"DOCS_MD(
Allows `SELECT` and `INSERT` queries on data stored in an Oracle Database.

ClickHouse connects to the database with its own implementation of the Oracle Net protocol. Neither the Oracle client libraries, nor ODBC or JDBC drivers and bridges are needed.

<Info>
This is an experimental feature that may change in backwards-incompatible ways in future releases.
Enable the `oracle` table function and the `Oracle` table engine with the setting [enable_oracle](/reference/settings/session-settings/enable#enable_oracle):

`SET enable_oracle = 1`.
</Info>

## Syntax {#syntax}

```sql
oracle({host:port, service_name, table, user, password[, schema] | named_collection[, option=value [,..]]}[, SETTINGS name = value, ...])
```

## Arguments {#arguments}

- `host:port` — The address of the listener of the Oracle Database. The default port is 1521.
- `service_name` — The service name of the database (for example, the name of a pluggable database).
- `table` — The name of the table, or a query passed to Oracle as is, wrapped into the `query` function: `query('SELECT ...')`.
- `user` — The user.
- `password` — The password of the user.
- `schema` — The schema of the table, if it is not the schema of the user. Optional.

The names of the table and the schema are read as Oracle reads them in a query: a name is not case sensitive and means the name in upper case (`employees` is the table `EMPLOYEES`), unless it is enclosed in double quotes (`"Employees"`). The names of the columns are case sensitive in ClickHouse: a column that Oracle shows as `ID` is `ID`, not `id`.

Arguments can also be passed using [named collections](/concepts/features/configuration/server-config/named-collections). The settings of the [Oracle table engine](/reference/engines/table-engines/integrations/oracle#settings) (timeouts, TLS, the sizes of batches) can be specified in the `SETTINGS` clause after the arguments.

## Returned value {#returned_value}

A table object with the same columns as the table in Oracle, or as the result of the passed query.

The mapping of the data types, the conditions that are executed by Oracle, and the limitations are described in the documentation of the [Oracle table engine](/reference/engines/table-engines/integrations/oracle).

## Examples {#examples}

```sql title="Query"
SELECT * FROM oracle('oracle-host:1521', 'FREEPDB1', 'employees', 'clickhouse', 'password') WHERE ID = 1;
```

```text title="Response"
┌─ID─┬─NAME──┬─SALARY─┬───────────────HIRED─┐
│  1 │ Alice │ 5000.5 │ 2020-01-15 00:00:00 │
└────┴───────┴────────┴─────────────────────┘
```

A query executed by Oracle:

```sql title="Query"
SELECT * FROM oracle('oracle-host:1521', 'FREEPDB1',
    query('SELECT department_id, COUNT(*) AS employees FROM employees GROUP BY department_id'), 'clickhouse', 'password');
```

Inserting:

```sql title="Query"
INSERT INTO FUNCTION oracle('oracle-host:1521', 'FREEPDB1', 'employees', 'clickhouse', 'password')
VALUES (2, 'Bob', 4200, '2021-06-01 00:00:00');
```

With TLS:

```sql title="Query"
SELECT * FROM oracle('oracle-host:2484', 'FREEPDB1', 'employees', 'clickhouse', 'password', SETTINGS secure = 1);
```

## Related {#related}

- [The Oracle table engine](/reference/engines/table-engines/integrations/oracle)
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, mysqlPostgreSQLSecretArguments(4), {.named_collection_argument = 0});
}

}
