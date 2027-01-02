#include <TableFunctions/TableFunctionPrometheusQuery.h>

#include <Access/Common/AccessFlags.h>
#include <Common/MapWithMemoryTracking.h>
#include <Core/ConstantValue.h>
#include <Core/QualifiedTableName.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/convertColumnToType.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/Converter.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/checkTimeSeriesVersion.h>
#include <Storages/TimeSeries/resolvePrometheusQueryTarget.h>
#include <Storages/TimeSeries/getPromQLResultTimestampType.h>
#include <Storages/TimeSeries/parseTimeSeriesTypes.h>
#include <Storages/TimeSeries/splitTimeSeriesType.h>
#include <TableFunctions/TableFunctionFactory.h>

#include <algorithm>
#include <array>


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

/// Read a required String literal argument as a value, without materializing a `Field`.
String getStringConstArgument(const ASTPtr & arg, const ContextPtr & context, std::string_view arg_name)
{
    const auto value = evaluateConstantExpressionAsColumn(arg, context);
    /// `Nullable` and `LowCardinality` wrappers are accepted, a NULL value is rejected.
    if (!isStringOrFixedString(removeLowCardinalityAndNullable(value.getType())))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument '{}' must be a literal with type String, got {}", arg_name, value.getType()->getName());
    if (value.isNull())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument '{}' must be a literal with type String, got NULL", arg_name);
    return String(value.getDataAt());
}

}

void TableFunctionPrometheusQuery::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    const auto & args_func = ast_function->as<ASTFunction &>();

    if (!args_func.arguments)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function '{}' must have arguments.", name);

    auto & args = args_func.arguments->children;

    /// The arguments after `query` are given by name (`name = value`).
    static constexpr std::array<std::string_view, 5> named_argument_names = {"time", "start_time", "end_time", "step", "lookback_delta"};

    /// The positional arguments go first, the named arguments follow them.
    ASTs positional_args;
    MapWithMemoryTracking<String, ASTPtr> named_args;
    for (const auto & arg : args)
    {
        if (const auto * equals = arg->as<ASTFunction>();
            equals && (equals->name == "equals") && equals->arguments && equals->arguments->children.size() == 2
            && equals->arguments->children[0]->as<ASTIdentifier>())
        {
            auto arg_name = equals->arguments->children[0]->as<ASTIdentifier>()->name();
            if (std::ranges::find(named_argument_names, std::string_view{arg_name}) == named_argument_names.end())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' has no named argument '{}'", name, arg_name);
            if (!named_args.emplace(arg_name, equals->arguments->children[1]).second)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' has the argument '{}' given more than once",
                                name, arg_name);
            continue;
        }
        if (!named_args.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' has the positional argument {} after a named argument",
                            name, arg->formatForErrorMessage());
        positional_args.push_back(arg);
    }

    /// The syntax before 27.1, to be removed in 27.2: the times are positional. A call in the current syntax always has a named time.
    const bool is_previous_syntax = named_args.empty() && (positional_args.size() >= 3) && (positional_args.size() <= 6);
    if (is_previous_syntax)
    {
        const size_t num_other_args = (positional_args.size() <= 4) ? (positional_args.size() - 1) : (positional_args.size() - 3);
        if (num_other_args == positional_args.size() - 1)
        {
            named_args.emplace("time", positional_args[num_other_args]);
        }
        else
        {
            named_args.emplace("start_time", positional_args[num_other_args]);
            named_args.emplace("end_time", positional_args[num_other_args + 1]);
            named_args.emplace("step", positional_args[num_other_args + 2]);
        }
        positional_args.resize(num_other_args);
    }

    /// The positional arguments are `table, query` or `database, table, query`.
    if ((positional_args.size() != 2) && (positional_args.size() != 3))
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                        "Table function '{}' requires the positional arguments to be 'table, query' or 'database, table, query', "
                        "got {} positional arguments. The arguments 'time', 'start_time', 'end_time' and 'step' are given by name, "
                        "for example time = now()",
                        name, positional_args.size());

    auto database_arg = (positional_args.size() == 3) ? positional_args[0] : ASTPtr{};
    auto table_arg = positional_args[positional_args.size() - 2];
    auto query_arg = positional_args.back();

    /// Returns the value of an argument given by name, or nullptr if the argument isn't given.
    auto find_named_arg = [&](const String & arg_name) -> ASTPtr
    {
        auto it = named_args.find(arg_name);
        return (it != named_args.end()) ? it->second : nullptr;
    };

    /// Read before the table is looked up: a wrong type of this argument is the first sign of a wrong order of the arguments.
    const auto query_value = evaluateConstantExpressionAsColumn(query_arg, context);
    if (!isStringOrFixedString(removeLowCardinalityAndNullable(query_value.getType())) || query_value.isNull())
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Table function '{}' requires the argument 'query' to be a literal with type String, got {}. "
                        "The arguments after 'query' are given by name, for example time = now()",
                        name, query_value.isNull() ? "NULL" : query_value.getType()->getName());
    String query_string{query_value.getDataAt()};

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

    time_series_storage_id = context->resolveStorageID(time_series_storage_id);
    /// The configuration is read from the definition of the TimeSeries table, as `DESCRIBE TABLE` of it does. Checked before the table
    /// is looked up, so that an error tells nothing about a table without the grant: neither whether it exists nor its version.
    context->checkAccess(AccessType::SHOW_COLUMNS, time_series_storage_id);

    auto time_series_storage = DatabaseCatalog::instance().getTable(time_series_storage_id, context);
    auto distributed_target = resolvePrometheusQueryTarget(*time_series_storage, context);
    /// The shard-local tables' versions are checked by the selector on each shard.
    if (!distributed_target)
        checkTimeSeriesVersionSupportedByPromQL(*storagePtrToTimeSeries(time_series_storage));
    auto time_series_metadata = time_series_storage->getInMemoryMetadataPtr(context, /* bypass_metadata_cache = */ false);
    UInt64 time_series_version = outerSamplesVersion(*time_series_storage, *time_series_metadata);
    auto table_timestamp_type = splitTimeSeriesType(
        time_series_metadata->columns.get(TimeSeriesColumnNames::getOuterSamples(time_series_version)).type).first;

    UInt32 time_scale = getPromQLResultTimestampScale(table_timestamp_type);

    PrometheusQueryTree promql_query{query_string, time_scale};

    config = {};
    auto & evaluation_settings = config.evaluation_settings;
    DataTypes time_parameter_types;  /// The types of the timestamp parameters: they can specify the time zone of the results.

    auto time_arg = find_named_arg("time");
    auto start_time_arg = find_named_arg("start_time");
    auto end_time_arg = find_named_arg("end_time");
    auto step_arg = find_named_arg("step");

    /// The query is evaluated over a range if the range is given, otherwise at the evaluation time.
    if (start_time_arg || end_time_arg || step_arg)
    {
        if (time_arg)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Table function '{}' accepts either the argument 'time' or the arguments 'start_time', 'end_time' and 'step', "
                            "got both",
                            name);
        if (!start_time_arg || !end_time_arg || !step_arg)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Table function '{}' requires all the arguments 'start_time', 'end_time' and 'step' for a range query",
                            name);

        const auto start_time_value = evaluateConstantExpressionAsColumn(start_time_arg, context);
        const auto end_time_value = evaluateConstantExpressionAsColumn(end_time_arg, context);
        const auto step_value = evaluateConstantExpressionAsColumn(step_arg, context);

        evaluation_settings.mode = PrometheusQueryEvaluationMode::QUERY_RANGE;
        evaluation_settings.start_time = parseTimeSeriesTimestamp(resolveActiveAlternative(start_time_value), time_scale);
        evaluation_settings.end_time = parseTimeSeriesTimestamp(resolveActiveAlternative(end_time_value), time_scale);
        evaluation_settings.step = parseTimeSeriesDuration(resolveActiveAlternative(step_value), time_scale);
        time_parameter_types = {start_time_value.getType(), end_time_value.getType()};
    }
    else if (time_arg)
    {
        const auto time_value = evaluateConstantExpressionAsColumn(time_arg, context);

        evaluation_settings.mode = PrometheusQueryEvaluationMode::QUERY;
        evaluation_settings.start_time = parseTimeSeriesTimestamp(resolveActiveAlternative(time_value), time_scale);
        evaluation_settings.end_time = evaluation_settings.start_time;
        evaluation_settings.step = 0;
        time_parameter_types = {time_value.getType()};
    }
    else
    {
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                        "Table function '{}' requires either the argument 'time' or the arguments 'start_time', 'end_time' and 'step', "
                        "for example time = now()",
                        name);
    }

    if (auto lookback_delta_arg = find_named_arg("lookback_delta"))
    {
        const auto lookback_delta_value = evaluateConstantExpressionAsColumn(lookback_delta_arg, context);
        const auto lookback_delta = parseTimeSeriesDuration(resolveActiveAlternative(lookback_delta_value), time_scale);
        if (lookback_delta <= 0)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' requires the argument 'lookback_delta' to be positive, got {}",
                            name, lookback_delta_arg->formatForErrorMessage());
        evaluation_settings.lookback_delta = lookback_delta;
    }

    config.promql_query = std::make_shared<PrometheusQueryTree>(std::move(promql_query));
    evaluation_settings.time_series_storage_id = std::move(time_series_storage_id);
    evaluation_settings.distributed = std::move(distributed_target);
    evaluation_settings.time_series_version = time_series_version;
    evaluation_settings.time_zone = getPromQLResultTimeZone(table_timestamp_type, time_parameter_types);
    evaluation_settings.table_timestamp_type = std::move(table_timestamp_type);
    evaluation_settings.time_scale = time_scale;
}


VectorWithMemoryTracking<size_t> TableFunctionPrometheusQuery::skipAnalysisForArguments(
    const QueryTreeNodePtr & query_node_table_function, ContextPtr /* context */) const
{
    /// The name in `name = value` is the name of an argument, not a column or an alias.
    VectorWithMemoryTracking<size_t> result;
    appendNamedArgumentIndexes(query_node_table_function, result);
    return result;
}


ColumnsDescription
TableFunctionPrometheusQuery::getActualTableStructure(ContextPtr /* context */, bool /* is_insert_query */) const
{
    PrometheusQueryToSQL::Converter converter{config.promql_query, config.evaluation_settings};
    return converter.getResultColumns();
}


StoragePtr TableFunctionPrometheusQuery::executeImpl(
    const ASTPtr & /* ast_function */,
    ContextPtr context,
    const String & table_name,
    ColumnsDescription /* cached_columns */,
    bool is_insert_query) const
{
    auto columns = getActualTableStructure(context, is_insert_query);
    auto res = std::make_shared<StoragePrometheusQuery>(StorageID(getDatabaseName(), table_name), columns, config);
    res->startup();
    return res;
}


void registerTableFunctionPrometheusQuery(TableFunctionFactory & factory);
void registerTableFunctionPrometheusQuery(TableFunctionFactory & factory)
{
    /// The function reads the target tables of a TimeSeries table by their names, with the `SELECT` grants of the user,
    /// so `readonly = 1` allows it, as it allows `merge`.
    const TableFunctionProperties read_only_properties{.allow_readonly = true};

    factory.registerFunction<TableFunctionPrometheusQuery>(
        {.description = R"DOCS_MD(
Evaluates a prometheus query using data from a TimeSeries table, or from a Distributed table over per-shard TimeSeries tables (samples are selected on every shard and the query is evaluated on the initiator), either at one evaluation time or over a range of evaluation times.

`prometheusQueryRange` is an alias of this function.

## Syntax {#syntax}

```sql
prometheusQuery(table, query, time = ...[, lookback_delta = ...])
prometheusQuery(table, query, start_time = ..., end_time = ..., step = ...[, lookback_delta = ...])
prometheusQuery(database, table, query, ...)
```

## Arguments {#arguments}

- `database` - The name of the database where the table is located. Optional, the current database by default.
- `table` - The name of a TimeSeries table, or of a Distributed table over per-shard TimeSeries tables: a string `'time_series_table'` or `'db_name.time_series_table'`, or an identifier `db_name.time_series_table`.
  The name is not split at a dot when `database` is specified.
- `query` - A query written in [PromQL syntax](https://prometheus.io/docs/prometheus/latest/querying/basics/).
- `time` - The evaluation timestamp, with millisecond or finer precision. To evaluate a query at the current time, use `time = now()`.
- `start_time` - The start time of the evaluation range, with millisecond or finer precision.
- `end_time` - The end time of the evaluation range, with millisecond or finer precision.
- `step` - The step used to iterate the evaluation time from `start_time` to `end_time` (inclusively).
- `lookback_delta` - The lookback period: an instant selector returns the last sample of a time series within this period before the evaluation time.
  Optional, 5 minutes by default. It works like the parameter `lookback_delta` of the Prometheus HTTP API.

Either `time` or all three of `start_time`, `end_time` and `step` must be specified.
With `time` the function evaluates the query at one evaluation time, like the endpoint `/api/v1/query` of the Prometheus HTTP API.
With `start_time`, `end_time` and `step` it evaluates the query over a range of evaluation times, like the endpoint `/api/v1/query_range`.
The setting [promql_max_points_per_series](/reference/settings/session-settings/promql#promql_max_points_per_series) limits the resolution of such a query:
the query is rejected if `(end_time - start_time) / step` is greater than the value of the setting.

The positional arguments are `table, query` or `database, table, query`. The other arguments are given by name only (`name = value`)
after the positional ones, in any order, e.g. `prometheusQuery(mytable, 'up', time = now() - INTERVAL 1 HOUR, lookback_delta = INTERVAL 1 MINUTE)`.
The value of an argument given by name must be a constant expression, and it can't use the aliases defined in the query
(for example in its `WITH` clause). `lookback_delta` must be positive.

Since version 27.1 the times are given by name. The positional syntax of the earlier versions,
`prometheusQuery([database, ]table, query, time)` and `prometheusQueryRange([database, ]table, query, start_time, end_time, step)`,
is still accepted. It is deprecated and is planned to be removed in version 27.2.

## Returned value {#returned-value}

The function returns different columns depending on the result type of the query passed to parameter `query`.
Over a range of evaluation times the query must have the result type vector or scalar, and the function returns a matrix:

| Result Type | Result Columns | Example |
|-------------|----------------|---------|
| vector      | tags Map(String, String), timestamp DateTime64(S, TZ), value Float64[, histogram] | prometheusQuery(mytable, 'up', time = now()) |
| matrix      | tags Map(String, String), samples Array(Tuple(DateTime64(S, TZ), Float64))[, histograms] | prometheusQuery(mytable, 'up[1m]', time = now()) |
| scalar      | timestamp DateTime64(S, TZ), value Float64 | prometheusQuery(mytable, '1h30m', time = now()) |
| string      | timestamp DateTime64(S, TZ), value String | prometheusQuery(mytable, '"abc"', time = now()) |

The values are always `Float64` regardless of the type of the values in the TimeSeries table. Over a table storing native histograms (version 12 or later) a vector also has the column `histogram` of type `Nullable(Tuple(is_float Bool, ..., custom_values Array(Float64)))`, the elements of the table's `histograms` column without `timestamp`, and its `value` is `Nullable(Float64)`: the sample of a row is either a float in `value` or a histogram in `histogram`, the other column is `NULL`. A matrix also has the column `histograms` of the type of the table's `histograms` column with the timestamps of the result. The function evaluates the float samples only, so `histogram` is `NULL` and `histograms` is empty. The scale `S` of the timestamps is the scale
of the timestamps in the table, but not less than 3 (milliseconds). The time zone `TZ` is the time zone of `time`
(or of `start_time` and `end_time`, if they have the same time zone) if it has type `DateTime` or `DateTime64` with a time zone,
otherwise it is the time zone of the timestamps in the table.

The `samples` column is named `time_series` if the `TimeSeries` table has [version](/reference/engines/table-engines/integrations/time-series#schema-versioning) 2 or earlier.

## Supported PromQL Features {#supported-promql-features}

### Selectors {#selectors}

Instant selectors, range selectors, label matchers (`=`, `!=`, `=~`, `!~`), offset modifiers, `@` timestamp modifiers, and subqueries.

### Functions {#functions}

| Category | Functions |
|----------|-----------|
| Range | `rate`, `irate`, `delta`, `idelta`, `increase`, `last_over_time`, `first_over_time`, `sum_over_time`, `avg_over_time`, `count_over_time`, `max_over_time`, `min_over_time`, `ts_of_max_over_time`, `ts_of_min_over_time`, `ts_of_last_over_time`, `ts_of_first_over_time`, `deriv`, `changes`, `resets`, `present_over_time`, `absent_over_time`, `quantile_over_time`, `stddev_over_time`, `stdvar_over_time`, `mad_over_time`, `predict_linear`, `double_exponential_smoothing`, `integral` |
| Math | `abs`, `sgn`, `floor`, `ceil`, `sqrt`, `exp`, `ln`, `log2`, `log10`, `rad`, `deg`, `round`, `clamp`, `clamp_min`, `clamp_max`, `min_of`, `max_of` |
| Trig | `sin`, `cos`, `tan`, `asin`, `acos`, `atan`, `sinh`, `cosh`, `tanh`, `asinh`, `acosh`, `atanh` |
| DateTime | `day_of_week`, `day_of_month`, `days_in_month`, `day_of_year`, `minute`, `hour`, `month`, `year` |
| Label | `label_replace`, `label_join` |
| Type | `scalar`, `vector` |
| Histogram | `histogram_quantile` |
| Sort | `sort`, `sort_desc`, `sort_by_label`, `sort_by_label_desc` |
| Other | `time`, `step`, `range`, `start`, `end`, `pi`, `absent`, `timestamp` |

**Note**: `histogram_quantile` uses linear interpolation on classic histogram buckets (identified by the `le` label). Native histograms are not supported: PromQL queries evaluate the float samples of the selected time series only and ignore their native histogram samples. The `phi` (quantile level) argument must be a constant scalar. Expressions that vary per step, such as `histogram_quantile(time() / 1000, ...)`, are rejected with a `NOT_IMPLEMENTED` exception.

**Note**: In a range query, or inside a subquery, `quantile_over_time`, `double_exponential_smoothing` and `integral` do not accept a calculated scalar argument (the quantile level, the smoothing factor, the trend factor or the strategy, for example `time() / 1000` as the quantile level) together with a fixed `@` modifier on the range vector, even if its value is the same at every step. Only a literal can be used there. Such a query is rejected with a `NOT_IMPLEMENTED` exception.

**Note**: `integral(v, strategy)` returns the area under each series over the range, in units of the value multiplied by seconds. The strategy is optional and selects the height of an interval between two samples: `0` is the value of the left sample, `1` is the value of the right sample, and `2` is the average of the two values. Without a strategy, or with any other value, `2` is used; Prometheus also returns a warning for another value, ClickHouse does not.

**Note**: `min_of(a, b)` and `max_of(a, b)` return the smaller or larger of two scalar values. Both arguments must be scalars.

**Note**: `sort`, `sort_desc`, `sort_by_label` and `sort_by_label_desc` have no effect over a range of evaluation times: the result is always ordered by labels, as in Prometheus.
At one evaluation time the sort functions order the result only when they are the outermost function of the query. Anywhere else a sort function has no effect, while Prometheus keeps the order of a nested sort function, as in `abs(sort_desc(x))`.
- `sort` and `sort_desc` order the result by sample value, with `NaN` last. Series with equal values are ordered by their labels.
- `sort_by_label` and `sort_by_label_desc` order the result by the values of the specified labels, compared in natural order (`host2` before `host10`). A series without a specified label is ordered as if the label were empty. Series with equal values of these labels are ordered by all their labels.

This order differs from Prometheus in three cases: numbers that differ only in leading zeros (`7` and `007`) are equal, numbers of any length are compared as numbers (Prometheus compares a number above the `Int64` range as text), and a series without a specified label is always before the series that have it (in Prometheus its position depends on the order of the input).

**Note**: `step`, `range`, `start`, `end`, `min_of`, `max_of`, `ts_of_min_over_time`, `ts_of_max_over_time`, `ts_of_last_over_time`, `ts_of_first_over_time`, `mad_over_time`, `integral`, `sort_by_label` and `sort_by_label_desc` are experimental functions in Prometheus (enabled there with `--enable-feature=promql-experimental-functions`); ClickHouse evaluates them without requiring that flag.

### Operators {#operators}

Arithmetic (`+`, `-`, `*`, `/`, `%`, `^`, `atan2`) and comparison (`==`, `!=`, `<`, `>`, `<=`, `>=` with optional `bool`) binary operators, with `on()`/`ignoring()` and `group_left()`/`group_right()` modifiers.

Logical set operators `and`, `or`, and `unless`, with `on()`/`ignoring()` modifiers.

Unary operators `+` and `-`.

### Aggregation Operators {#aggregation-operators}

`sum`, `avg`, `min`, `max`, `count`, `count_values`, `stddev`, `stdvar`, `group`, `quantile`, `topk`, `bottomk`, `limitk` — with optional `by()` or `without()` modifiers.

## Examples {#examples}

The query evaluated at the current time:

```sql
SELECT * FROM prometheusQuery(mytable, 'rate(http_requests{job="prometheus"}[10m])[1h:10m]', time = now())
```

At the specified time and with a lookback period of one minute:

```sql
SELECT * FROM prometheusQuery(mytable, 'http_requests{job="prometheus"}', time = now() - INTERVAL 1 HOUR, lookback_delta = INTERVAL 1 MINUTE)
```

Over a range of evaluation times:

```sql
SELECT * FROM prometheusQuery(mytable, 'rate(http_requests{job="prometheus"}[10m])', start_time = now() - INTERVAL 10 MINUTES, end_time = now(), step = INTERVAL 1 MINUTE)
```
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{}, read_only_properties);
    factory.registerAlias("prometheusQueryRange", "prometheusQuery");
}

}
