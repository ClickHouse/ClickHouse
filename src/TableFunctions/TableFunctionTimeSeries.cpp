#include <TableFunctions/TableFunctionTimeSeries.h>

#include <Access/Common/AccessFlags.h>
#include <Common/quoteString.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Storages/StorageAlias.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/resolvePrometheusQueryTarget.h>
#include <Storages/checkAndGetLiteralArgument.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <TableFunctions/TableFunctionPrometheusQuery.h>
#include <TableFunctions/TableFunctionTimeSeriesFindMetricFamilies.h>
#include <TableFunctions/TableFunctionTimeSeriesSelector.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}


template <ViewTarget::Kind target_kind>
void TableFunctionTimeSeriesTarget<target_kind>::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    const auto & args_func = ast_function->as<ASTFunction &>();

    if (!args_func.arguments)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function '{}' must have arguments.", name);

    auto & args = args_func.arguments->children;

    if ((args.size() != 1) && (args.size() != 2))
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                        "Table function '{}' requires one or two arguments: {}([database, ] time_series_table)", name, name);

    if (args.size() == 1)
    {
        /// timeSeriesMetricFamilies( [my_db.]my_time_series_table )
        if (const auto * id = args[0]->as<ASTIdentifier>())
        {
            if (auto table_id = id->createTable())
                time_series_storage_id = table_id->getTableId();
        }
    }

    if (time_series_storage_id.empty())
    {
        for (auto & arg : args)
            arg = evaluateConstantExpressionOrIdentifierAsLiteral(arg, context);

        if (args.size() == 1)
        {
            /// timeSeriesMetricFamilies( '[my_db.]my_time_series_table' )
            auto table_name = checkAndGetLiteralArgument<String>(args[0], "table_name");
            auto qualified_name = QualifiedTableName::tryParseFromString(table_name).value_or(QualifiedTableName{.database = {}, .table = table_name});
            time_series_storage_id.database_name = qualified_name.database;
            time_series_storage_id.table_name = qualified_name.table;
        }
        else
        {
            /// timeSeriesMetricFamilies( 'mydb', 'my_time_series_table' )
            time_series_storage_id.database_name = checkAndGetLiteralArgument<String>(args[0], "database_name");
            time_series_storage_id.table_name = checkAndGetLiteralArgument<String>(args[1], "table_name");
        }
    }

    if (time_series_storage_id.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Couldn't get a table name from the arguments of the {} table function", name);

    time_series_storage_id = context->resolveStorageID(time_series_storage_id);
    /// Finding the target table reads the definition of the TimeSeries table, as `DESCRIBE TABLE` of it does.
    checkSourceTableAccess(context, time_series_storage_id, AccessType::SHOW_COLUMNS);
    target_table_type_name = getTargetTable(context)->getName();
}


template <ViewTarget::Kind target_kind>
StoragePtr TableFunctionTimeSeriesTarget<target_kind>::getTargetTable(const ContextPtr & context) const
{
    auto time_series_storage = storagePtrToTimeSeries(DatabaseCatalog::instance().getTable(time_series_storage_id, context));
    return time_series_storage->getTargetTable(target_kind, context);
}

template <ViewTarget::Kind target_kind>
StoragePtr TableFunctionTimeSeriesTarget<target_kind>::getTargetTableWithAccess(const ContextPtr & context, AccessType access_type) const
{
    context->checkAccess(access_type, time_series_storage_id);
    /// The planner applies the filters of the returned target, not those of the TimeSeries table, so a read refuses them.
    if (access_type == AccessType::SELECT)
        checkTimeSeriesSelectorSource(time_series_storage_id, context);
    auto time_series_storage = storagePtrToTimeSeries(DatabaseCatalog::instance().getTable(time_series_storage_id, context));
    auto target_table = time_series_storage->getTargetTable(target_kind, context);
    /// An inner target belongs to the TimeSeries table, like the inner table of a materialized view. An external target
    /// is a table of its own and needs the grant too, and an `Alias` one also on the table it points to.
    if (!time_series_storage->isInnerTable(target_kind))
    {
        context->checkAccess(access_type, target_table->getStorageID());
        StorageAlias::checkTargetGrantedIfAlias(target_table, context, access_type, target_table->getStorageID());
    }
    return target_table;
}


template <ViewTarget::Kind target_kind>
std::optional<String> TableFunctionTimeSeriesTarget<target_kind>::getParallelReplicasReadID() const
{
    return fmt::format("{}({}.{})", name, backQuoteIfNeed(time_series_storage_id.getDatabaseName()), backQuoteIfNeed(time_series_storage_id.getTableName()));
}

template <ViewTarget::Kind target_kind>
StoragePtr TableFunctionTimeSeriesTarget<target_kind>::executeImpl(
        const ASTPtr & /* ast_function */,
        ContextPtr context,
        const String & /* table_name */,
        ColumnsDescription /* cached_columns */,
        bool is_insert_query) const
{
    return getTargetTableWithAccess(context, is_insert_query ? AccessType::INSERT : AccessType::SELECT);
}

template <ViewTarget::Kind target_kind>
ColumnsDescription TableFunctionTimeSeriesTarget<target_kind>::getActualTableStructure(ContextPtr context, bool /* is_insert_query */) const
{
    /// DESCRIBE passes `is_insert_query` as true, so the structure needs what DESCRIBE of a table needs.
    auto metadata_snapshot = getTargetTableWithAccess(context, AccessType::SHOW_COLUMNS)->getInMemoryMetadataPtr(context, false);
    return metadata_snapshot->columns;
}

template <ViewTarget::Kind target_kind>
const char * TableFunctionTimeSeriesTarget<target_kind>::getStorageEngineName() const
{
    return target_table_type_name.c_str();
}


void registerTableFunctionTimeSeries(TableFunctionFactory & factory);
void registerTableFunctionTimeSeries(TableFunctionFactory & factory)
{
    /// The PromQL functions read the target tables of a TimeSeries table by their names, with the `SELECT` grants of the user,
    /// so `readonly = 1` allows them, as it allows `merge`. Not the target functions: they return a target table itself.
    const TableFunctionProperties read_only_properties{.allow_readonly = true};

    factory.registerFunction<TableFunctionTimeSeriesTarget<ViewTarget::Samples>>(
        {.description = R"DOCS_MD(
`timeSeriesSamples(db_name.time_series_table)` - Returns the [samples](/reference/engines/table-engines/integrations/time-series#samples-table) table
used by table `db_name.time_series_table` whose table engine is [TimeSeries](/reference/engines/table-engines/integrations/time-series), for example:

```sql
CREATE TABLE db_name.time_series_table ENGINE=TimeSeries SAMPLES INNER UUID '01234567-89ab-cdef-0123-456789abcdef'
```

The following queries are equivalent:

```sql
SELECT * FROM timeSeriesSamples(db_name.time_series_table);
SELECT * FROM timeSeriesSamples('db_name.time_series_table');
SELECT * FROM timeSeriesSamples('db_name', 'time_series_table');
```

<Note>
The function `timeSeriesSamples` has an alias `timeSeriesData` which is kept for backwards compatibility.
</Note>
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{});

    factory.registerAlias("timeSeriesData", "timeSeriesSamples");

    factory.registerFunction<TableFunctionTimeSeriesTarget<ViewTarget::Tags>>(
        {.description = R"DOCS_MD(
`timeSeriesTags(db_name.time_series_table)` - Returns the [tags](/reference/engines/table-engines/integrations/time-series#tags-table) table
used by table `db_name.time_series_table` whose table engine is the [TimeSeries](/reference/engines/table-engines/integrations/time-series) engine, for example:

```sql
CREATE TABLE db_name.time_series_table ENGINE=TimeSeries TAGS INNER UUID '01234567-89ab-cdef-0123-456789abcdef'
```

The following queries are equivalent:

```sql
SELECT * FROM timeSeriesTags(db_name.time_series_table);
SELECT * FROM timeSeriesTags('db_name.time_series_table');
SELECT * FROM timeSeriesTags('db_name', 'time_series_table');
```
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{});

    factory.registerFunction<TableFunctionTimeSeriesTarget<ViewTarget::TimeRanges>>(
        {.description = R"DOCS_MD(
`timeSeriesTimeRanges(db_name.time_series_table)` - Returns the [time ranges](/reference/engines/table-engines/integrations/time-series#time-ranges-table) table
used by table `db_name.time_series_table` whose table engine is the [TimeSeries](/reference/engines/table-engines/integrations/time-series) engine, for example:

```sql
CREATE TABLE db_name.time_series_table ENGINE=TimeSeries TIME RANGES INNER UUID '01234567-89ab-cdef-0123-456789abcdef'
```

The following queries are equivalent:

```sql
SELECT * FROM timeSeriesTimeRanges(db_name.time_series_table);
SELECT * FROM timeSeriesTimeRanges('db_name.time_series_table');
SELECT * FROM timeSeriesTimeRanges('db_name', 'time_series_table');
```

<Note>
The _time ranges_ table exists if the `store_time_ranges` setting is enabled.
Tables of [version](/reference/engines/table-engines/integrations/time-series#schema-versioning) 7 or earlier keep the columns `min_time` and `max_time`
in the [tags](/reference/engines/table-engines/integrations/time-series#tags-table) table.
</Note>
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{});

    factory.registerFunction<TableFunctionTimeSeriesTarget<ViewTarget::MetricFamilies>>(
        {.description = R"DOCS_MD(
`timeSeriesMetricFamilies(db_name.time_series_table)` - Returns the [metric families](/reference/engines/table-engines/integrations/time-series#metric-families-table) table
used by table `db_name.time_series_table` whose table engine is the [TimeSeries](/reference/engines/table-engines/integrations/time-series) engine, for example:

```sql
CREATE TABLE db_name.time_series_table ENGINE=TimeSeries METRIC FAMILIES INNER UUID '01234567-89ab-cdef-0123-456789abcdef'
```

The following queries are equivalent:

```sql
SELECT * FROM timeSeriesMetricFamilies(db_name.time_series_table);
SELECT * FROM timeSeriesMetricFamilies('db_name.time_series_table');
SELECT * FROM timeSeriesMetricFamilies('db_name', 'time_series_table');
```

<Note>
The function `timeSeriesMetricFamilies` has an alias `timeSeriesMetrics` which is kept for backwards compatibility.
</Note>
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{});

    factory.registerAlias("timeSeriesMetrics", "timeSeriesMetricFamilies");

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
timeSeriesFindMetricFamilies([database = ..., ]table = ...[, metric_family = ...])
```

## Arguments {#arguments}

- `database` - The name of the database where a TimeSeries table is located. Optional, the current database by default.
- `table` - The name of a TimeSeries table: a string `'time_series_table'` or `'db_name.time_series_table'`, or an identifier `db_name.time_series_table`.
  The name is not split at a dot when `database` is specified.
- `metric_family` - The name of the metric family to return, e.g. `'http_requests'`. The name is compared exactly.
  It's the name of a metric family and not the name of a time series: a histogram `http_request_duration_seconds` is found
  by this name and not by the name of its time series `http_request_duration_seconds_bucket`.
  Optional, all the metric families are returned when it's omitted.

The positional arguments are `table` or `database, table`. The arguments `database` and `table` can also be given by name (`name = value`)
after the positional ones, in any order; the argument `metric_family` is given by name only,
e.g. `timeSeriesFindMetricFamilies(mytable, metric_family = 'http_requests')`
or `timeSeriesFindMetricFamilies(database = 'mydb', table = 'mytable')`.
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

    factory.registerFunction<TableFunctionTimeSeriesSelector>(
        {.description = R"DOCS_MD(
This function is used internally by ClickHouse to evaluate PromQL queries and is not part of the public interface.
It should not be used directly and may change or be removed at any time.

Reads time series from a TimeSeries table filtered by a selector and with timestamps in a specified interval.
It can also read the tags of these time series, and the names and the values of their tags.
This function is similar to [range selectors](https://prometheus.io/docs/prometheus/latest/querying/basics/#range-vector-selectors) but it's used to implement [instant selectors](https://prometheus.io/docs/prometheus/latest/querying/basics/#instant-vector-selectors) too.

## Syntax {#syntax}

```sql
timeSeriesSelector(table, selector[, min_time = ...][, max_time = ...][, return_columns = ...][, store_tags_in_context = ...][, tag_name = ...])
timeSeriesSelector(database, table, selector[, min_time = ...][, max_time = ...][, return_columns = ...][, store_tags_in_context = ...][, tag_name = ...])
timeSeriesSelector([database = ..., ]table = ..., selector = ...[, min_time = ...][, max_time = ...][, return_columns = ...][, store_tags_in_context = ...][, tag_name = ...])
```

## Arguments {#arguments}

- `database` - The name of the database where a TimeSeries table is located. Optional, the current database by default.
- `table` - The name of a TimeSeries table: a string `'time_series_table'` or `'db_name.time_series_table'`, or an identifier `db_name.time_series_table`.
  The name is not split at a dot when `database` is specified.
- `selector` - An instant selector written in [PromQL syntax](https://prometheus.io/docs/prometheus/latest/querying/basics/#instant-vector-selectors), without `@` or `offset` modifiers,
  or an array of such selectors, e.g. `['up', 'http_requests{job="prometheus"}']`. With an array the function reads the time series
  matching at least one of the selectors, each time series once; an empty array matches no time series.
- `min_time` - Start timestamp, inclusive. Optional, the time range is unlimited from the start when it's omitted.
- `max_time` - End timestamp, inclusive. Optional, the time range is unlimited to the end when it's omitted.
- `return_columns` - The returned columns: `'id_samples'`, `'id_histograms'`, `'id_samples_histograms'`, `'id_timestamp_value'`, `'id_tags'`, `'tag_name'`
  or `'tag_value'`, see below. Optional, `'id_tags'` by default.
- `store_tags_in_context` - Whether the tags of the time series are registered for the function `timeSeriesIdToTags`. Optional, `false` by default.
  It can't be `true` with `return_columns = 'tag_name'` or `'tag_value'`.
- `tag_name` - The name of the tag whose values are returned with `return_columns = 'tag_value'`. Required with it, and not allowed with other `return_columns`.

`min_time` and `max_time` can have fractions of a second even if the timestamps in the table are whole seconds:
the function selects the samples with `min_time <= timestamp <= max_time` exactly, without rounding the bounds to the type of the timestamps.

The positional arguments are `table, selector` or `database, table, selector`. Every argument can be given by name (`name = value`)
after the positional ones, in any order; the arguments `min_time`, `max_time`, `return_columns`, `store_tags_in_context` and `tag_name` are given by name only,
e.g. `timeSeriesSelector(mytable, 'up{instance="worker"}', min_time = now() - INTERVAL 5 MINUTE, max_time = now(), return_columns = 'id_samples')`
or `timeSeriesSelector(database = 'mydb', table = 'mytable', selector = 'up{instance="worker"}')`.
The value of an argument given by name must be a constant expression, and it can't use the aliases defined in the query
(for example in its `WITH` clause).

## Returned value {#returned-value}

The function returns the columns chosen by the argument `return_columns`: a value of the argument lists the returned columns.
The values starting with `id` return the column `id` with the identifiers of the time series matching the specified selector
(or at least one of the specified selectors), and the columns with the samples or the tags of these time series:

- `'id_samples'` - the column `samples` with the float samples of a time series as an array of tuples `(timestamp, value)` sorted by timestamp.
  The samples of a time series can be returned in multiple rows, for example one row per time bucket of the samples table.
  Use the aggregate function `timeSeriesGroupArray` to merge the rows of a time series.
- `'id_histograms'` - the column `histograms` with the native histogram samples of a time series, for a table of version 12 or later,
  which stores them: an array of the tuples of the `histograms` column of the samples table
  (see the [TimeSeries engine](/reference/engines/table-engines/integrations/time-series#samples-table)), sorted by timestamp and cut to
  the time range, in rows like `samples`. Use the same aggregate function `timeSeriesGroupArray` to merge the rows of a time series.
- `'id_samples_histograms'` - both columns `samples` and `histograms` of the same rows, for a table of version 12 or later. A row has
  an empty `histograms` array when the series has no histogram samples in its bucket in the time range, and an empty `samples` array
  when it has no float samples there.
- `'id_timestamp_value'` - the columns `timestamp` and `value` with one float sample per row. It is the layout of the tables
  before version 11; a table of version 11 or later should be read with `'id_samples'`, see the note about the conversion below.
  PromQL over a `Distributed` table requests `'id_timestamp_value_checked'` for the same columns.
  Servers that predate the source table row policy check reject this value.
- `'id_tags'` - the column `tags` of type `Map(String, String)` with the tags of a time series (including `__name__`) sorted by name,
  instead of the samples. The function returns one row per time series and reads no samples, so it filters the time series
  by the time ranges stored for them and can return a time series without samples in the specified interval:
  a table of version 13 or later stores the time buckets with samples of a time series, a table of an earlier version stores
  the time range of all its samples (this range grows when the table merges its data, so more time series can be returned after a merge),
  and a table storing no time ranges returns every time series matching the selector.
  The tags don't depend on the server, so the result can be joined by `id` with the result of the function returning samples.
- `'tag_name'` - the column `tag_name` of type `String` with the names of the tags of the time series (including `__name__`).
  Each name is returned once, in one row. The function reads the names only, without the values of the tags.
  The time series are filtered the same way as for `'id_tags'`.
- `'tag_value'` - the column `tag_value` of type `String` with the values which the time series have for the tag specified
  by the argument `tag_name` (`'__name__'` gives the names of the metrics). Each value is returned once, in one row,
  and the time series without the tag are skipped. The time series are filtered the same way as for `'id_tags'`.

With `store_tags_in_context = true`, the tags of the time series are registered for `timeSeriesIdToTags`; with the default `false`, they
are not. The returned rows don't depend on it. With `return_columns = 'id_tags'`, the tags are registered only if the query reads
the column `id`.

For a table storing native histograms, `'id_tags'` returns the time series with samples of either kind.

A row with samples is returned when it has samples in the time range. For a time range shorter than a time bucket (see the settings
`samples_bucket_step_seconds` and `recent_samples_bucket_step_seconds` of the
[TimeSeries engine](/reference/engines/table-engines/integrations/time-series#settings)), it must also have samples of a returned kind
there; for a longer time range, `'id_samples'` or `'id_histograms'` can return a row with an empty array, for example a row with only
histogram samples for `'id_samples'`. The columns named by `return_columns` are read whichever of them the query requests, so the rows
returned don't depend on the requested columns.

A `TimeSeries` table of version 11 or later stores buckets of samples as arrays, the tables of earlier versions store one sample per row.
The samples are converted when the requested columns differ from the layout of the table, which costs some time; the PromQL functions
request the columns matching the layout of the table.

There is no specific order for returned data.

## Examples {#examples}

```sql
SELECT id, timeSeriesGroupArray(samples) AS samples
FROM timeSeriesSelector(mytable, 'http_requests{job="prometheus"}', min_time = now() - INTERVAL 10 MINUTES, max_time = now(), return_columns = 'id_samples')
GROUP BY id
```

```sql
SELECT id, timestamp, value
FROM timeSeriesSelector(mytable, 'http_requests{job="prometheus"}', min_time = now() - INTERVAL 10 MINUTES, max_time = now(), return_columns = 'id_timestamp_value')
```

The float samples and the native histogram samples of each time series of a table storing histograms:

```sql
SELECT id, timeSeriesGroupArray(samples) AS samples, timeSeriesGroupArray(histograms) AS histograms
FROM timeSeriesSelector(mytable, 'http_request_duration_seconds{job="prometheus"}', min_time = now() - INTERVAL 10 MINUTES, max_time = now(), return_columns = 'id_samples_histograms')
GROUP BY id
```

```sql
SELECT id, tags
FROM timeSeriesSelector(mytable, 'http_requests{job="prometheus"}', min_time = now() - INTERVAL 10 MINUTES, max_time = now(), return_columns = 'id_tags')
```

The time series matching at least one of several selectors:

```sql
SELECT id, tags
FROM timeSeriesSelector(mytable, ['http_requests{job="prometheus"}', 'up'], min_time = now() - INTERVAL 10 MINUTES, max_time = now())
```

The names of the tags of the time series of a metric, and the values of one of the tags:

```sql
SELECT tag_name
FROM timeSeriesSelector(mytable, 'http_requests', return_columns = 'tag_name')
ORDER BY tag_name
```

```sql
SELECT tag_value
FROM timeSeriesSelector(mytable, 'http_requests', return_columns = 'tag_value', tag_name = 'job')
ORDER BY tag_value
```

All the arguments given by name:

```sql
SELECT id, samples
FROM timeSeriesSelector(database = 'mydb', table = 'mytable', selector = 'up{instance="worker"}', min_time = now() - INTERVAL 5 MINUTE, max_time = now(), return_columns = 'id_samples')
```
)DOCS_MD", .category = FunctionDocumentation::Category::Internal}, SecretArgumentsSpec{}, read_only_properties);

    factory.registerFunction<TableFunctionPrometheusQuery</* range = */ false>>(
        {.description = R"DOCS_MD(
Evaluates a prometheus query using data from a TimeSeries table, or from a Distributed table over per-shard TimeSeries tables (samples are then selected on every shard and the query is evaluated on the initiator).

## Syntax {#syntax}

```sql
prometheusQuery('db_name', 'time_series_table', 'promql_query', evaluation_time)
prometheusQuery(db_name.time_series_table, 'promql_query', evaluation_time)
prometheusQuery('time_series_table', 'promql_query', evaluation_time)
```

## Arguments {#arguments}

- `db_name` - The name of the database where the table is located.
- `time_series_table` - The name of a TimeSeries table, or of a Distributed table over per-shard TimeSeries tables.
- `promql_query` - A query written in [PromQL syntax](https://prometheus.io/docs/prometheus/latest/querying/basics/).
- `evaluation_time` - The evaluation timestamp, with millisecond or finer precision. To evaluate a query at the current time, use `now()` as `evaluation_time`.

## Returned value {#returned-value}

The function returns different columns depending on the result type of the query passed to parameter `promql_query`:

| Result Type | Result Columns | Example |
|-------------|----------------|---------|
| vector      | tags Map(String, String), timestamp DateTime64(S, TZ), value Float64[, histogram] | prometheusQuery(mytable, 'up') |
| matrix      | tags Map(String, String), samples Array(Tuple(DateTime64(S, TZ), Float64))[, histograms] | prometheusQuery(mytable, 'up[1m]') |
| scalar      | timestamp DateTime64(S, TZ), value Float64 | prometheusQuery(mytable, '1h30m') |
| string      | timestamp DateTime64(S, TZ), value String | prometheusQuery(mytable, '"abc"') |

The values are always `Float64` regardless of the type of the values in the TimeSeries table. Over a table storing native histograms (version 12 or later) a vector also has the column `histogram` of type `Nullable(Tuple(is_float Bool, ..., custom_values Array(Float64)))`, the elements of the table's `histograms` column without `timestamp`, and its `value` is `Nullable(Float64)`: the sample of a row is either a float in `value` or a histogram in `histogram`, the other column is `NULL`. A matrix also has the column `histograms` of the type of the table's `histograms` column with the timestamps of the result. The functions evaluate the float samples only, so `histogram` is `NULL` and `histograms` is empty. The scale `S` of the timestamps is the scale
of the timestamps in the table, but not less than 3 (milliseconds). The time zone `TZ` is the time zone of `evaluation_time` if it has
type `DateTime` or `DateTime64` with a time zone, otherwise it is the time zone of the timestamps in the table.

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

**Note**: The sort functions order the result only when they are the outermost function of the query. Anywhere else a sort function has no effect, while Prometheus keeps the order of a nested sort function, as in `abs(sort_desc(x))`.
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

## Example {#example}

```sql
SELECT * FROM prometheusQuery(mytable, 'rate(http_requests{job="prometheus"}[10m])[1h:10m]', now())
```
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{}, read_only_properties);
    factory.registerFunction<TableFunctionPrometheusQuery</* range = */ true>>(
        {.description = R"DOCS_MD(
Evaluates a prometheus query over a range of evaluation times, using data from a TimeSeries table or from a Distributed table over per-shard TimeSeries tables.

## Syntax {#syntax}

```sql
prometheusQueryRange('db_name', 'time_series_table', 'promql_query', start_time, end_time, step)
prometheusQueryRange(db_name.time_series_table, 'promql_query', start_time, end_time, step)
prometheusQueryRange('time_series_table', 'promql_query', start_time, end_time, step)
```

## Arguments {#arguments}

- `db_name` - The name of the database where the table is located.
- `time_series_table` - The name of a TimeSeries table, or of a Distributed table over per-shard TimeSeries tables.
- `promql_query` - A query written in [PromQL syntax](https://prometheus.io/docs/prometheus/latest/querying/basics/).
- `start_time` - The start time of the evaluation range, with millisecond or finer precision.
- `end_time` - The end time of the evaluation range, with millisecond or finer precision.
- `step` - The step used to iterate the evaluation time from `start_time` to `end_time` (inclusively).

## Returned value {#returned-value}

The function returns different columns depending on the result type of the query passed to parameter `promql_query`:

| Result Type | Result Columns | Example |
|-------------|----------------|---------|
| vector      | tags Map(String, String), timestamp DateTime64(S, TZ), value Float64[, histogram] | prometheusQuery(mytable, 'up') |
| matrix      | tags Map(String, String), samples Array(Tuple(DateTime64(S, TZ), Float64))[, histograms] | prometheusQuery(mytable, 'up[1m]') |
| scalar      | timestamp DateTime64(S, TZ), value Float64 | prometheusQuery(mytable, '1h30m') |
| string      | timestamp DateTime64(S, TZ), value String | prometheusQuery(mytable, '"abc"') |

The values are always `Float64` regardless of the type of the values in the TimeSeries table. Over a table storing native histograms (version 12 or later) a vector also has the column `histogram` of type `Nullable(Tuple(is_float Bool, ..., custom_values Array(Float64)))`, the elements of the table's `histograms` column without `timestamp`, and its `value` is `Nullable(Float64)`: the sample of a row is either a float in `value` or a histogram in `histogram`, the other column is `NULL`. A matrix also has the column `histograms` of the type of the table's `histograms` column with the timestamps of the result. The functions evaluate the float samples only, so `histogram` is `NULL` and `histograms` is empty. The scale `S` of the timestamps is the scale
of the timestamps in the table, but not less than 3 (milliseconds). The time zone `TZ` is the time zone of `start_time` and `end_time`
if they have type `DateTime` or `DateTime64` with the same time zone, otherwise it is the time zone of the timestamps in the table.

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
| Other | `time`, `step`, `range`, `pi`, `absent`, `timestamp` |

**Note**: `histogram_quantile` uses linear interpolation on classic histogram buckets (identified by the `le` label). Native histograms are not supported: PromQL queries evaluate the float samples of the selected time series only and ignore their native histogram samples. The `phi` (quantile level) argument must be a constant scalar. Expressions that vary per step, such as `histogram_quantile(time() / 1000, ...)`, are rejected with a `NOT_IMPLEMENTED` exception.

**Note**: In a range query, or inside a subquery, `quantile_over_time`, `double_exponential_smoothing` and `integral` do not accept a calculated scalar argument (the quantile level, the smoothing factor, the trend factor or the strategy, for example `time() / 1000` as the quantile level) together with a fixed `@` modifier on the range vector, even if its value is the same at every step. Only a literal can be used there. Such a query is rejected with a `NOT_IMPLEMENTED` exception.

**Note**: `integral(v, strategy)` returns the area under each series over the range, in units of the value multiplied by seconds. The strategy is optional and selects the height of an interval between two samples: `0` is the value of the left sample, `1` is the value of the right sample, and `2` is the average of the two values. Without a strategy, or with any other value, `2` is used; Prometheus also returns a warning for another value, ClickHouse does not.

**Note**: `min_of(a, b)` and `max_of(a, b)` return the smaller or larger of two scalar values. Both arguments must be scalars.

**Note**: `sort`, `sort_desc`, `sort_by_label` and `sort_by_label_desc` have no effect in a range query: the result is always ordered by labels, as in Prometheus.

**Note**: `step`, `range`, `min_of`, `max_of`, `ts_of_min_over_time`, `ts_of_max_over_time`, `ts_of_last_over_time`, `ts_of_first_over_time`, `mad_over_time`, `integral`, `sort_by_label` and `sort_by_label_desc` are experimental functions in Prometheus (enabled there with `--enable-feature=promql-experimental-functions`); ClickHouse evaluates them without requiring that flag.

### Operators {#operators}

Arithmetic (`+`, `-`, `*`, `/`, `%`, `^`, `atan2`) and comparison (`==`, `!=`, `<`, `>`, `<=`, `>=` with optional `bool`) binary operators, with `on()`/`ignoring()` and `group_left()`/`group_right()` modifiers.

Logical set operators `and`, `or`, and `unless`, with `on()`/`ignoring()` modifiers.

Unary operators `+` and `-`.

### Aggregation Operators {#aggregation-operators}

`sum`, `avg`, `min`, `max`, `count`, `count_values`, `stddev`, `stdvar`, `group`, `quantile`, `topk`, `bottomk`, `limitk` — with optional `by()` or `without()` modifiers.

## Example {#example}

```sql
SELECT * FROM prometheusQueryRange(mytable, 'rate(http_requests{job="prometheus"}[10m])[1h:10m]', now() - INTERVAL 10 MINUTES, now(), INTERVAL 1 MINUTE)
```
)DOCS_MD", .category = FunctionDocumentation::Category::TableFunction}, SecretArgumentsSpec{}, read_only_properties);
}

}
