#include <TableFunctions/TableFunctionTimeSeriesFindMetricFamilies.h>

#include <Access/Common/AccessFlags.h>
#include <Core/QualifiedTableName.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <TableFunctions/TableFunctionFactory.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace
{

String getStringConstArgument(const ASTPtr & arg, const ContextPtr & context, const String & arg_name)
{
    return checkAndGetLiteralArgument<String>(evaluateConstantExpressionAsLiteral(arg, context), arg_name);
}

}

void TableFunctionTimeSeriesFindMetricFamilies::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    const auto & args_func = ast_function->as<ASTFunction &>();

    if (!args_func.arguments)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function '{}' must have arguments.", name);

    auto & args = args_func.arguments->children;

    /// The positional arguments `table` or `database, table` go first, the optional argument `metric_family = value` follows them.
    ASTs positional_args;
    ASTPtr metric_family_arg;
    for (const auto & arg : args)
    {
        if (const auto * equals = arg->as<ASTFunction>();
            equals && (equals->name == "equals") && equals->arguments && equals->arguments->children.size() == 2
            && equals->arguments->children[0]->as<ASTIdentifier>())
        {
            auto arg_name = equals->arguments->children[0]->as<ASTIdentifier>()->name();
            if (arg_name != "metric_family")
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' has no named argument '{}'", name, arg_name);
            if (metric_family_arg)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' has the argument '{}' given more than once",
                                name, arg_name);
            metric_family_arg = equals->arguments->children[1];
            continue;
        }
        if (metric_family_arg)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' has the positional argument {} after a named argument",
                            name, arg->formatForErrorMessage());
        positional_args.push_back(arg);
    }

    if ((positional_args.size() != 1) && (positional_args.size() != 2))
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                        "Table function '{}' requires the positional arguments to be 'table' or 'database, table', "
                        "got {} positional arguments",
                        name, positional_args.size());

    auto database_arg = (positional_args.size() == 2) ? positional_args[0] : ASTPtr{};
    auto table_arg = positional_args.back();

    StorageID time_series_storage_id = StorageID::createEmpty();

    /// The table is an identifier `[mydb.]mytable` or a string '[mydb.]mytable'.
    if (const auto * id = table_arg->as<ASTIdentifier>())
    {
        if (auto table_id = id->createTable())
            time_series_storage_id = table_id->getTableId();
    }

    if (time_series_storage_id.empty())
    {
        auto table_name = getStringConstArgument(table_arg, context, "table");
        if (database_arg)
        {
            /// The database is given separately, so the table is a plain name and is not split at a dot.
            time_series_storage_id.table_name = table_name;
        }
        else
        {
            auto qualified_name = QualifiedTableName::tryParseFromString(table_name).value_or(QualifiedTableName{.database = {}, .table = table_name});
            time_series_storage_id.database_name = qualified_name.database;
            time_series_storage_id.table_name = qualified_name.table;
        }
    }

    if (database_arg)
    {
        if (!time_series_storage_id.database_name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Table function '{}' has the database given both by the argument 'database' and in the argument 'table' ({})",
                            name, table_arg->formatForErrorMessage());
        time_series_storage_id.database_name = getStringConstArgument(database_arg, context, "database");
    }

    const bool reads_current_database = time_series_storage_id.database_name.empty();
    time_series_storage_id = context->resolveStorageID(time_series_storage_id);
    qualified_arguments.reset();
    if (reads_current_database)
        qualified_arguments = qualifyTableArguments(time_series_storage_id, positional_args.size(), database_arg != nullptr);
    /// Finding the target table reads the definition of the TimeSeries table, as `DESCRIBE TABLE` of it does. Checked before the table
    /// is looked up, so that an error tells nothing about a table without the grant.
    context->checkAccess(AccessType::SHOW_COLUMNS, time_series_storage_id);
    /// Throws if it's not a TimeSeries table.
    storagePtrToTimeSeries(DatabaseCatalog::instance().getTable(time_series_storage_id, context));

    std::optional<String> metric_family;
    if (metric_family_arg)
        metric_family = getStringConstArgument(metric_family_arg, context, "metric_family");

    config = {};
    config.time_series_storage_id = std::move(time_series_storage_id);
    config.metric_family = std::move(metric_family);
}

VectorWithMemoryTracking<size_t> TableFunctionTimeSeriesFindMetricFamilies::skipAnalysisForArguments(
    const QueryTreeNodePtr & query_node_table_function, ContextPtr) const
{
    /// The name in `name = value` is the name of an argument, not a column or an alias.
    VectorWithMemoryTracking<size_t> result;
    appendNamedArgumentIndexes(query_node_table_function, result);
    return result;
}

ColumnsDescription TableFunctionTimeSeriesFindMetricFamilies::getActualTableStructure(ContextPtr /* context */, bool /* is_insert_query */) const
{
    return StorageTimeSeriesFindMetricFamilies::getColumnsDescription();
}

StoragePtr TableFunctionTimeSeriesFindMetricFamilies::executeImpl(
    const ASTPtr & /* ast_function */,
    ContextPtr /* context */,
    const String & table_name,
    ColumnsDescription /* cached_columns */,
    bool /* is_insert_query */) const
{
    auto res = std::make_shared<StorageTimeSeriesFindMetricFamilies>(StorageID(getDatabaseName(), table_name), config);
    res->startup();
    return res;
}


void registerTableFunctionTimeSeriesFindMetricFamilies(TableFunctionFactory & factory);
void registerTableFunctionTimeSeriesFindMetricFamilies(TableFunctionFactory & factory)
{
    factory.registerFunction<TableFunctionTimeSeriesFindMetricFamilies>(
        {.description = R"DOCS_MD(
Returns the information about one metric family or about all the metric families stored in the [metric families](/reference/engines/table-engines/integrations/time-series#metric-families-table) table
used by a table whose table engine is the [TimeSeries](/reference/engines/table-engines/integrations/time-series) engine.

Unlike [timeSeriesMetricFamilies](/reference/functions/table-functions/timeSeriesMetricFamilies), which returns the metric families table as it is stored,
this function returns the same columns for any `TimeSeries` table and returns no duplicate rows.

## Syntax {#syntax}

```sql
timeSeriesFindMetricFamilies(table[, metric_family = ...])
timeSeriesFindMetricFamilies(database, table[, metric_family = ...])
```

## Arguments {#arguments}

- `database` - The name of the database where a TimeSeries table is located. Optional, the current database by default.
- `table` - The name of a TimeSeries table: a string `'time_series_table'` or `'db_name.time_series_table'`, or an identifier `db_name.time_series_table`.
  The name is not split at a dot when `database` is specified.
- `metric_family` - The name of the metric family to return, e.g. `'http_requests'`. The name is compared exactly.
  It's the name of a metric family and not the name of a time series: a histogram `http_request_duration_seconds` is found
  by this name and not by the name of its time series `http_request_duration_seconds_bucket`.
  Optional, all the metric families are returned when it's omitted.

The positional arguments are `table` or `database, table`. The argument `metric_family` is given by name only (`name = value`)
after the positional ones, e.g. `timeSeriesFindMetricFamilies(mytable, metric_family = 'http_requests')`.
The value of an argument given by name must be a constant expression, and it can't use the aliases defined in the query
(for example in its `WITH` clause).

## Returned value {#returned-value}

The function returns the following columns of type `String`:

- `metric_family` - The name of a metric family.
- `type` - The type of the metric family, e.g. `counter`, `gauge`, `histogram`.
- `unit` - The unit of the metric family.
- `help` - The description of the metric family.

A value which is `NULL` in the metric families table is returned as an empty string.
Each combination of the values of these four columns is returned once, in no particular order.
A metric family can still have more than one row if it was written with different types, units or descriptions.

## Examples {#examples}

```sql
SELECT * FROM timeSeriesFindMetricFamilies(mytable, metric_family = 'http_requests')
```

```sql
SELECT * FROM timeSeriesFindMetricFamilies('mydb', 'mytable') ORDER BY ALL
```
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{});
}

}
