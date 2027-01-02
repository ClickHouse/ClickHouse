#include <TableFunctions/TableFunctionTimeSeriesSelector.h>

#include <Access/Common/AccessFlags.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/quoteString.h>
#include <Core/ConstantValue.h>
#include <Core/QualifiedTableName.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/convertColumnToType.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>
#include <Storages/TimeSeries/checkTimeSeriesVersion.h>
#include <Storages/TimeSeries/parseTimeSeriesTypes.h>
#include <Storages/TimeSeries/splitTimeSeriesType.h>
#include <TableFunctions/TableFunctionFactory.h>
#include <base/EnumReflection.h>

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

bool getBoolConstArgument(const ASTPtr & arg, const ContextPtr & context, std::string_view arg_name)
{
    const auto value = evaluateConstantExpressionAsColumn(arg, context);
    if (!isBool(removeLowCardinalityAndNullable(value.getType())) || value.isNull())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument '{}' must be a literal with type Bool, got {}",
                        arg_name, value.isNull() ? "NULL" : value.getType()->getName());
    return value.getBool();
}

/// Reads the argument `selector`: a string with a selector or an array of such strings.
VectorWithMemoryTracking<PrometheusQueryTree> getSelectorsArgument(const ASTPtr & arg, const ContextPtr & context)
{
    const auto value = evaluateConstantExpressionAsColumn(arg, context);
    const auto type = removeLowCardinalityAndNullable(value.getType());

    VectorWithMemoryTracking<PrometheusQueryTree> selectors;
    if (isStringOrFixedString(type) && !value.isNull())
    {
        selectors.emplace_back(value.getDataAt());
        return selectors;
    }

    /// An empty array `[]` has the type `Array(Nothing)`.
    const auto * array_type = typeid_cast<const DataTypeArray *>(type.get());
    const auto * array_column = typeid_cast<const ColumnArray *>(&value.getColumn()->getDataColumn());
    const auto element_type = array_type ? removeLowCardinalityAndNullable(array_type->getNestedType()) : DataTypePtr{};
    if (!array_column || !element_type || !(isStringOrFixedString(element_type) || isNothing(element_type)))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument 'selector' must be a literal with type String or Array(String), got {}",
                        value.isNull() ? "NULL" : value.getType()->getName());

    /// The column has one row, so its nested column holds exactly the elements of the array.
    const auto & elements = array_column->getData();
    selectors.reserve(elements.size());
    for (size_t i = 0; i != elements.size(); ++i)
    {
        if (elements.isNullAt(i))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument 'selector' must be a literal with type String or Array(String), got NULL in the array");
        selectors.emplace_back(elements.getDataAt(i));
    }
    return selectors;
}

/// The time range has at least millisecond precision, so fractional arguments `min_time` and `max_time` are not truncated
/// to whole seconds when the timestamps in the table have a coarser scale.
constexpr UInt32 MIN_TIME_SCALE = 3;

/// Returns the scale of `min_time` and `max_time` (see `Configuration::time_scale`); an absent bound has no type.
UInt32 getTimeScale(UInt32 table_timestamp_scale, const DataTypePtr & min_time_type, const DataTypePtr & max_time_type)
{
    UInt32 time_scale = std::max(table_timestamp_scale, MIN_TIME_SCALE);
    for (const auto & type : {min_time_type, max_time_type})
        if (type)
            time_scale = std::max(time_scale, tryGetDecimalScale(*removeNullable(type)).value_or(0));
    return time_scale;
}

/// Parses the value of the argument `return_columns` of the table function (see `StorageTimeSeriesSelector::ReturnColumns`).
StorageTimeSeriesSelector::ReturnColumns parseReturnColumns(std::string_view str, std::string_view function_name)
{
    for (auto return_columns : magic_enum::enum_values<StorageTimeSeriesSelector::ReturnColumns>())
    {
        if (str == toString(return_columns))
            return return_columns;
    }

    /// The previous names of these values, to be removed in 27.2.
    using ReturnColumns = StorageTimeSeriesSelector::ReturnColumns;
    static constexpr std::array<std::pair<std::string_view, ReturnColumns>, 5> previous_names = {{
        {"samples", ReturnColumns::IDSamples},
        {"histograms", ReturnColumns::IDHistograms},
        {"samples_and_histograms", ReturnColumns::IDSamplesHistograms},
        {"timestamp_and_value", ReturnColumns::IDTimestampValue},
        {"tags", ReturnColumns::IDTags},
    }};
    for (const auto & [previous_name, return_columns] : previous_names)
    {
        if (str == previous_name)
            return return_columns;
    }

    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Table function '{}' requires the argument 'return_columns' to be 'id_samples', 'id_histograms', 'id_samples_histograms', "
        "'id_timestamp_value', 'id_tags', 'tag_name' or 'tag_value', got {}",
        function_name, quoteString(str));
}

}

void TableFunctionTimeSeriesSelector::parseArguments(const ASTPtr & ast_function, ContextPtr context)
{
    const auto & args_func = ast_function->as<ASTFunction &>();

    if (!args_func.arguments)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Table function '{}' must have arguments.", name);

    auto & args = args_func.arguments->children;

    using ReturnColumns = StorageTimeSeriesSelector::ReturnColumns;

    /// The optional arguments are given by name (`name = value`).
    static constexpr std::array<std::string_view, 6> named_argument_names
        = {"min_time", "max_time", "return_columns", "store_tags_in_context", "omit_metric_name", "tag_name"};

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

    /// The syntax of 26.11 and 26.12, to be removed in 27.2: `min_time`, `max_time` and `return_columns` are positional and required.
    const bool is_previous_syntax = named_args.empty() && ((positional_args.size() == 5) || (positional_args.size() == 6));
    if (is_previous_syntax)
    {
        const size_t num_other_args = positional_args.size() - 3;
        named_args.emplace("min_time", positional_args[num_other_args]);
        named_args.emplace("max_time", positional_args[num_other_args + 1]);
        named_args.emplace("return_columns", positional_args[num_other_args + 2]);
        positional_args.resize(num_other_args);
    }

    /// The positional arguments are `table, selector` or `database, table, selector`.
    if ((positional_args.size() != 2) && (positional_args.size() != 3))
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                        "Table function '{}' requires the positional arguments to be 'table, selector' or 'database, table, selector', "
                        "got {} positional arguments",
                        name, positional_args.size());

    auto database_arg = (positional_args.size() == 3) ? positional_args[0] : ASTPtr{};
    auto table_arg = positional_args[positional_args.size() - 2];
    auto selector_arg = positional_args.back();

    /// Returns the value of an argument given by name, or nullptr if the argument isn't given.
    auto find_named_arg = [&](const String & arg_name) -> ASTPtr
    {
        auto it = named_args.find(arg_name);
        return (it != named_args.end()) ? it->second : nullptr;
    };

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

    auto time_series_storage = storagePtrToTimeSeries(DatabaseCatalog::instance().getTable(time_series_storage_id, context));
    checkTimeSeriesVersionSupportedByPromQL(*time_series_storage);
    auto time_series_metadata = time_series_storage->getInMemoryMetadataPtr(context, /* bypass_metadata_cache = */ false);
    auto [table_timestamp_type, table_value_type] = splitTimeSeriesType(
        time_series_metadata->columns.get(TimeSeriesColumnNames::getOuterSamples(time_series_storage->getVersion())).type);
    auto tags_target = time_series_storage->getTargetTable(ViewTarget::Tags, context);
    auto tags_target_metadata = tags_target->getInMemoryMetadataPtr(context, /* bypass_metadata_cache = */ false);
    DataTypePtr table_id_type = tags_target_metadata->columns.get(TimeSeriesColumnNames::ID).type;

    auto selectors = getSelectorsArgument(selector_arg, context);

    std::optional<ConstantValue> min_time_value;
    std::optional<ConstantValue> max_time_value;
    if (auto min_time_arg = find_named_arg("min_time"))
        min_time_value = evaluateConstantExpressionAsColumn(min_time_arg, context);
    if (auto max_time_arg = find_named_arg("max_time"))
        max_time_value = evaluateConstantExpressionAsColumn(max_time_arg, context);

    UInt32 table_timestamp_scale = tryGetDecimalScale(*table_timestamp_type).value_or(0);
    UInt32 parameters_scale = getTimeScale(table_timestamp_scale,
        min_time_value ? min_time_value->getType() : DataTypePtr(), max_time_value ? max_time_value->getType() : DataTypePtr());
    auto min_time = min_time_value
        ? std::optional<DateTime64>(parseTimeSeriesTimestamp(resolveActiveAlternative(*min_time_value), parameters_scale))
        : std::nullopt;
    auto max_time = max_time_value
        ? std::optional<DateTime64>(parseTimeSeriesTimestamp(resolveActiveAlternative(*max_time_value), parameters_scale))
        : std::nullopt;

    /// The argument `return_columns` names the returned columns (see `ReturnColumns`), 'id_tags' by default.
    ReturnColumns return_columns = ReturnColumns::IDTags;
    String return_columns_str{toString(return_columns)};
    if (auto return_columns_arg = find_named_arg("return_columns"))
    {
        return_columns_str = getStringConstArgument(return_columns_arg, context, "return_columns");
        return_columns = parseReturnColumns(return_columns_str, name);
    }

    /// The argument `store_tags_in_context` tells whether the tags of the time series are registered for `timeSeriesIdToTags`,
    /// false by default. The previous syntax always registers them.
    bool store_tags_in_context = is_previous_syntax;
    if (auto store_tags_arg = find_named_arg("store_tags_in_context"))
        store_tags_in_context = getBoolConstArgument(store_tags_arg, context, "store_tags_in_context");

    if (store_tags_in_context && ((return_columns == ReturnColumns::TagName) || (return_columns == ReturnColumns::TagValue)))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table function '{}' with the argument 'return_columns' = {} returns no identifiers of time series, "
            "so it can't be used with the argument 'store_tags_in_context' = true",
            name, quoteString(return_columns_str));

    bool omit_metric_name = false;
    if (auto omit_metric_name_arg = find_named_arg("omit_metric_name"))
        omit_metric_name = getBoolConstArgument(omit_metric_name_arg, context, "omit_metric_name");

    if (omit_metric_name && !store_tags_in_context)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table function '{}' accepts the argument 'omit_metric_name' = true only with the argument 'store_tags_in_context' = true",
            name);

    /// The argument `tag_name` names the tag whose values 'tag_value' returns.
    String tag_name;
    auto tag_name_arg = find_named_arg("tag_name");
    if (tag_name_arg)
        tag_name = getStringConstArgument(tag_name_arg, context, "tag_name");

    if (return_columns == ReturnColumns::TagValue)
    {
        if (tag_name.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Table function '{}' with the argument 'return_columns' = 'tag_value' requires the argument 'tag_name' "
                "with a non-empty name of a tag",
                name);
    }
    else if (tag_name_arg)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table function '{}' accepts the argument 'tag_name' only with the argument 'return_columns' = 'tag_value', got {}",
            name, quoteString(return_columns_str));
    }

    config = {};
    config.time_series_storage_id = std::move(time_series_storage_id);
    config.table_id_type = std::move(table_id_type);
    config.table_timestamp_type = std::move(table_timestamp_type);
    config.table_value_type = std::move(table_value_type);
    config.table_samples_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(DataTypes{config.table_timestamp_type, config.table_value_type}));
    if (time_series_storage->getStorageSettings()->hasHistogramsInSamples())
        config.table_histograms_type = TimeSeriesHistogramsColumns::makeHistogramsArrayType(config.table_timestamp_type);
    else if ((return_columns == ReturnColumns::IDHistograms)
             || (return_columns == ReturnColumns::IDSamplesHistograms))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table function '{}' with the argument 'return_columns' = {} requires a TimeSeries table storing native histogram samples "
            "(`version` at least {}), but the table {} has version {}",
            name, quoteString(return_columns_str), TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS,
            config.time_series_storage_id.getNameForLogs(), time_series_storage->getVersion());
    config.return_columns = return_columns;
    config.tag_name = std::move(tag_name);
    config.selectors = std::move(selectors);
    config.time_scale = parameters_scale;
    config.min_time = min_time;
    config.max_time = max_time;
    config.store_tags_in_context = store_tags_in_context;
    config.omit_metric_name = omit_metric_name;
}

VectorWithMemoryTracking<size_t> TableFunctionTimeSeriesSelector::skipAnalysisForArguments(const QueryTreeNodePtr & query_node_table_function, ContextPtr) const
{
    /// The name in `name = value` is the name of an argument, not a column or an alias.
    VectorWithMemoryTracking<size_t> result;
    appendNamedArgumentIndexes(query_node_table_function, result);
    return result;
}

ColumnsDescription TableFunctionTimeSeriesSelector::getActualTableStructure(ContextPtr /* context */, bool /* is_insert_query */) const
{
    using ReturnColumns = StorageTimeSeriesSelector::ReturnColumns;
    switch (config.return_columns)
    {
        /// The column `samples`: an array of float samples per row.
        case ReturnColumns::IDSamples:
            return ColumnsDescription({
                {TimeSeriesColumnNames::ID, config.table_id_type},
                {TimeSeriesColumnNames::Samples, config.table_samples_type}
            });

        /// The column `histograms`: an array of histogram samples per row.
        case ReturnColumns::IDHistograms:
            return ColumnsDescription({
                {TimeSeriesColumnNames::ID, config.table_id_type},
                {TimeSeriesColumnNames::Histograms, config.table_histograms_type}
            });

        /// Both arrays of the same series within the same bucket: an empty array for a kind without samples there.
        case ReturnColumns::IDSamplesHistograms:
            return ColumnsDescription({
                {TimeSeriesColumnNames::ID, config.table_id_type},
                {TimeSeriesColumnNames::Samples, config.table_samples_type},
                {TimeSeriesColumnNames::Histograms, config.table_histograms_type}
            });

        /// The columns `timestamp` and `value`: one float sample per row.
        case ReturnColumns::IDTimestampValue:
            return ColumnsDescription({
                {TimeSeriesColumnNames::ID, config.table_id_type},
                {TimeSeriesColumnNames::Timestamp, config.table_timestamp_type},
                {TimeSeriesColumnNames::Value, config.table_value_type}
            });

        /// The column `tags`: the tags of a time series as a map sorted by name, like the `tags` column of a `TimeSeries` table, one row per time series.
        case ReturnColumns::IDTags:
            return ColumnsDescription({
                {TimeSeriesColumnNames::ID, config.table_id_type},
                {TimeSeriesColumnNames::Tags, make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>())}
            });

        /// The column `tag_name`: the names of the tags of the time series, one row per name.
        case ReturnColumns::TagName:
            return ColumnsDescription({{TimeSeriesColumnNames::TagName, make_intrusive<DataTypeString>()}});

        /// The column `tag_value`: the values of one tag of the time series, one row per value.
        case ReturnColumns::TagValue:
            return ColumnsDescription({{TimeSeriesColumnNames::TagValue, make_intrusive<DataTypeString>()}});
    }
    UNREACHABLE();
}

StoragePtr TableFunctionTimeSeriesSelector::executeImpl(
        const ASTPtr & /* ast_function */,
        ContextPtr context,
        const String & table_name,
        ColumnsDescription /* cached_columns */,
        bool is_insert_query) const
{
    auto columns = getActualTableStructure(context, is_insert_query);
    auto res = std::make_shared<StorageTimeSeriesSelector>(StorageID(getDatabaseName(), table_name), columns, config);
    res->startup();
    return res;
}


void registerTableFunctionTimeSeriesSelector(TableFunctionFactory & factory);
void registerTableFunctionTimeSeriesSelector(TableFunctionFactory & factory)
{
    /// The function reads the target tables of a TimeSeries table by their names, with the `SELECT` grants of the user,
    /// so `readonly = 1` allows it, as it allows `merge`.
    const TableFunctionProperties read_only_properties{.allow_readonly = true};

    factory.registerFunction<TableFunctionTimeSeriesSelector>(
        {.description = R"DOCS_MD(
This function is used internally by ClickHouse to evaluate PromQL queries and is not part of the public interface.
It should not be used directly and may change or be removed at any time.

Reads time series from a TimeSeries table filtered by a selector and with timestamps in a specified interval.
It can also read the tags of these time series, and the names and the values of their tags.
This function is similar to [range selectors](https://prometheus.io/docs/prometheus/latest/querying/basics/#range-vector-selectors) but it's used to implement [instant selectors](https://prometheus.io/docs/prometheus/latest/querying/basics/#instant-vector-selectors) too.

## Syntax {#syntax}

```sql
timeSeriesSelector(table, selector[, min_time = ...][, max_time = ...][, return_columns = ...][, store_tags_in_context = ...][, omit_metric_name = ...][, tag_name = ...])
timeSeriesSelector(database, table, selector[, min_time = ...][, max_time = ...][, return_columns = ...][, store_tags_in_context = ...][, omit_metric_name = ...][, tag_name = ...])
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
- `omit_metric_name` - Whether the tags are registered without the metric name `__name__`. Then only the internal function
  `timeSeriesIdToGroupWithoutMetricName` finds them, and `timeSeriesIdToTags` doesn't. Optional, `false` by default.
  It can be `true` only with `store_tags_in_context = true`. Available since version 27.1.
- `tag_name` - The name of the tag whose values are returned with `return_columns = 'tag_value'`. Required with it, and not allowed with other `return_columns`.

`min_time` and `max_time` can have fractions of a second even if the timestamps in the table are whole seconds:
the function selects the samples with `min_time <= timestamp <= max_time` exactly, without rounding the bounds to the type of the timestamps.

The positional arguments are `table, selector` or `database, table, selector`. The other arguments are given by name only (`name = value`)
after the positional ones, in any order,
e.g. `timeSeriesSelector(mytable, 'up{instance="worker"}', min_time = now() - INTERVAL 5 MINUTE, max_time = now(), return_columns = 'id_samples')`.
The value of an argument given by name must be a constant expression, and it can't use the aliases defined in the query
(for example in its `WITH` clause).

The positional syntax of versions 26.11 and 26.12, `timeSeriesSelector([database, ]table, selector, min_time, max_time, return_columns)`,
is still accepted, as are the previous names of the values of `return_columns`: `'samples'`, `'histograms'`, `'samples_and_histograms'`
and `'timestamp_and_value'`. Both are deprecated and are planned to be removed in version 27.2.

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

The table given with its database:

```sql
SELECT id, samples
FROM timeSeriesSelector('mydb', 'mytable', 'up{instance="worker"}', min_time = now() - INTERVAL 5 MINUTE, max_time = now(), return_columns = 'id_samples')
```
)DOCS_MD", .category = FunctionDocumentation::Category::Internal}, SecretArgumentsSpec{}, read_only_properties);
}

}
