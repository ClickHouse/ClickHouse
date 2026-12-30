#include <Storages/StorageTimeSeriesSelector.h>

#include <Access/Common/AccessFlags.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <Core/DecimalFunctions.h>
#include <Core/Joins.h>
#include <Core/Settings.h>
#include <Core/TimeSeries/TimeSeriesTimestampLimits.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Core/ConstantValue.h>
#include <Interpreters/convertColumnToType.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSelectQuery.h>
#include <Parsers/ASTSelectWithUnionQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Parsers/ASTSubquery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Storages/TimeSeries/parseTimeSeriesTypes.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Parsers/makeASTForLogicalFunction.h>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <Storages/TimeSeries/TimeSeriesID.h>
#include <Storages/TimeSeries/TimeSeriesIDRange.h>
#include <Storages/TimeSeries/TimeSeriesSettings.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>
#include <Storages/TimeSeries/tryGetLiteralAlternatives.h>
#include <Storages/TimeSeries/checkTimeSeriesVersion.h>
#include <Storages/TimeSeries/getTimeSeriesBucket.h>
#include <Storages/TimeSeries/splitTimeSeriesType.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>

#include <fmt/format.h>

#include <base/EnumReflection.h>
#include <base/insertAtEnd.h>

#include <algorithm>
#include <array>
#include <limits>
#include <vector>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace TimeSeriesSetting
{
    extern const TimeSeriesSettingsBool filter_by_min_time_and_max_time;
    extern const TimeSeriesSettingsASTFunction id_generator;
    extern const TimeSeriesSettingsUInt64 recent_samples_bucket_step_seconds;
    extern const TimeSeriesSettingsUInt64 recent_samples_ttl_seconds;
    extern const TimeSeriesSettingsUInt64 samples_bucket_step_seconds;
    extern const TimeSeriesSettingsUInt64 tags_bucket_step_seconds;
    extern const TimeSeriesSettingsMap tags_to_columns;
}

namespace Setting
{
    extern const SettingsBool time_series_prefer_recent_samples_table;
}

namespace
{

/// Read a required String literal argument as a value, without materializing a `Field`.
String getStringConstArgument(const ASTPtr & arg, const ContextPtr & context, std::string_view arg_name)
{
    const auto value = evaluateConstantExpressionAsColumn(arg, context);
    /// Accept `Nullable`/`LowCardinality` wrappers: the previous `Field`-based code read the value
    /// via `operator[]`, which flattens wrappers, so a non-NULL `Nullable(String)`/
    /// `LowCardinality(String)` constant passed the String check. Preserve that, and still reject a
    /// NULL value as before.
    if (!isStringOrFixedString(removeLowCardinalityAndNullable(value.getType())))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument '{}' must be a literal with type String, got {}", arg_name, value.getType()->getName());
    if (value.isNull())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument '{}' must be a literal with type String, got NULL", arg_name);
    return String(value.getDataAt());
}

/// Reads an argument with type Array(String), or also String if `allow_single_string`.
Strings getStringsConstArgument(const ASTPtr & arg, const ContextPtr & context, std::string_view arg_name, bool allow_single_string)
{
    const std::string_view expected_type = allow_single_string ? "String or Array(String)" : "Array(String)";
    const auto value = evaluateConstantExpressionAsColumn(arg, context);
    const auto type = removeLowCardinalityAndNullable(value.getType());

    Strings strings;
    if (allow_single_string && isStringOrFixedString(type) && !value.isNull())
    {
        strings.emplace_back(value.getDataAt());
        return strings;
    }

    /// An empty array `[]` has the type `Array(Nothing)`.
    const auto * array_type = typeid_cast<const DataTypeArray *>(type.get());
    const auto * array_column = typeid_cast<const ColumnArray *>(&value.getColumn()->getDataColumn());
    const auto element_type = array_type ? removeLowCardinalityAndNullable(array_type->getNestedType()) : DataTypePtr{};
    if (!array_column || !element_type || !(isStringOrFixedString(element_type) || isNothing(element_type)))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument '{}' must be a literal with type {}, got {}",
                        arg_name, expected_type, value.isNull() ? "NULL" : value.getType()->getName());

    /// The column has one row, so its nested column holds exactly the elements of the array.
    const auto & elements = array_column->getData();
    strings.reserve(elements.size());
    for (size_t i = 0; i != elements.size(); ++i)
    {
        if (elements.isNullAt(i))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument '{}' must be a literal with type {}, got NULL in the array", arg_name, expected_type);
        strings.emplace_back(elements.getDataAt(i));
    }
    return strings;
}

/// Reads the argument `selector`: a string with a selector or an array of such strings.
VectorWithMemoryTracking<PrometheusQueryTree> getSelectorsArgument(const ASTPtr & arg, const ContextPtr & context)
{
    const Strings strings = getStringsConstArgument(arg, context, "selector", /* allow_single_string = */ true);
    return VectorWithMemoryTracking<PrometheusQueryTree>(strings.begin(), strings.end());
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

/// Converts a timestamp from `timestamp_scale` to `target_scale` (which is not greater) rounding it up or down.
/// The bounds of a time range are rounded towards the inside of the range, so the converted range contains the same samples.
DateTime64 convertToScale(DateTime64 timestamp, UInt32 timestamp_scale, UInt32 target_scale, bool round_up)
{
    chassert(timestamp_scale >= target_scale);
    if (timestamp_scale == target_scale)
        return timestamp;

    const Int64 divisor = DecimalUtils::scaleMultiplier<Int64>(timestamp_scale - target_scale);
    Int64 quotient = timestamp.value / divisor;
    const Int64 remainder = timestamp.value % divisor;
    if (round_up && (remainder > 0))
        ++quotient;
    else if (!round_up && (remainder < 0))
        --quotient;
    return DateTime64{quotient};
}

/// Parses the value of the argument `return_columns` of the table function (see `StorageTimeSeriesSelector::ReturnColumns`).
StorageTimeSeriesSelector::ReturnColumns parseReturnColumns(std::string_view str, std::string_view function_name)
{
    for (auto return_columns : magic_enum::enum_values<StorageTimeSeriesSelector::ReturnColumns>())
    {
        if (str == toString(return_columns))
            return return_columns;
    }
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Table function '{}' requires the argument 'return_columns' to be 'id_samples', 'id_histograms', 'id_samples_histograms', "
        "'id_timestamp_value', 'id_tags', 'tag_name' or 'tag_value', got {}",
        function_name, quoteString(str));
}

/// Whether a sample with the specified timestamp is kept in the recent samples table. A safety margin covers the asynchrony of
/// the TTL and its whole-second precision. Compares in seconds to avoid an overflow for big scales.
bool isWithinRecentSamplesTTL(UInt64 recent_samples_ttl_seconds, Int64 now_seconds, DateTime64 timestamp, UInt32 timestamp_scale)
{
    static constexpr Int64 safety_margin_seconds = 60;
    const Int64 timestamp_seconds = convertToScale(timestamp, timestamp_scale, /* target_scale = */ 0, /* round_up = */ false).value;
    return timestamp_seconds >= now_seconds - static_cast<Int64>(recent_samples_ttl_seconds) + safety_margin_seconds;
}

/// Whether the samples table is needed; otherwise only the tags table is read.
bool needsSamplesTable(StorageTimeSeriesSelector::ReturnColumns return_columns)
{
    using ReturnColumns = StorageTimeSeriesSelector::ReturnColumns;
    switch (return_columns)
    {
        case ReturnColumns::IDSamples:
        case ReturnColumns::IDHistograms:
        case ReturnColumns::IDSamplesHistograms:
        case ReturnColumns::IDTimestampValue:
            return true;
        case ReturnColumns::IDTags:
        case ReturnColumns::TagName:
        case ReturnColumns::TagValue:
            return false;
    }
    UNREACHABLE();
}

/// Formats a bound of a time range for the log: an absent bound is unlimited.
String toStringForLog(const std::optional<DateTime64> & bound)
{
    return bound ? fmt::format("{}", Field{*bound}) : "unlimited";
}

/// Formats the selectors for the log: 'up', 'http_requests{job="prometheus"}'
String toStringForLog(const VectorWithMemoryTracking<PrometheusQueryTree> & selectors)
{
    String res;
    for (const auto & selector : selectors)
    {
        if (!res.empty())
            res += ", ";
        res += quoteString(selector.toString());
    }
    return res;
}

/// Returns the matchers of an instant selector.
const PrometheusQueryTree::MatcherList & getMatchers(const PrometheusQueryTree & selector)
{
    return typeid_cast<const PrometheusQueryTree::InstantSelector &>(*selector.getRoot()).matchers;
}

/// Sets the settings the queries reading the tags table rely on: the time ranges table is joined by a merge join
/// over tables read in the order of `id` (see addTimeRangesTableJoin).
void applySettingsForSelectFromTagsTable(Context & context)
{
    /// A hash join would put the whole time ranges table of the metric into a hash table first,
    /// and reading out of order would sort both tables before the first row of the result.
    context.setSetting("join_algorithm", String{"full_sorting_merge"});
    context.setSetting("optimize_read_in_order", true);
    /// The legacy setting turns `LEFT ANY JOIN` into `RIGHT_ANY`, which the merge join cannot run.
    context.setSetting("any_join_distinct_right_table_keys", false);
}
/// A closed time range with the type of the timestamps in the table, see `makeTableTimeRange`.
/// An absent bound is unlimited: the range contains all timestamps if both bounds are absent,
/// and no timestamps if `min_time > max_time`.
struct TableTimeRange
{
    std::optional<DateTime64> min_time;
    std::optional<DateTime64> max_time;

    /// Every timestamp of the table is in the range.
    [[nodiscard]] bool containsAllTimestamps() const { return !min_time && !max_time; }

    /// No timestamp of the table is in the range.
    [[nodiscard]] bool containsNoTimestamps() const { return min_time && max_time && (*min_time > *max_time); }

    static const TableTimeRange ALL_TIMESTAMPS;
    static const TableTimeRange NO_TIMESTAMPS;
};

constexpr TableTimeRange TableTimeRange::ALL_TIMESTAMPS{};
constexpr TableTimeRange TableTimeRange::NO_TIMESTAMPS{DateTime64{1}, DateTime64{0}};

/// Converts a closed time range with the scale `time_scale` to the type of the timestamps in the table: the bounds are rounded
/// inwards and clipped to the range of the type, which keeps the same samples inside.
/// The result contains no timestamps if no timestamp of the table is in the requested range.
TableTimeRange makeTableTimeRange(
    const DataTypePtr & table_timestamp_type, const std::optional<DateTime64> & min_time, const std::optional<DateTime64> & max_time, UInt32 time_scale)
{
    const UInt32 table_timestamp_scale = tryGetDecimalScale(*table_timestamp_type).value_or(0);
    const DateTime64 min_representable_time = timeSeriesMinRepresentableTime(table_timestamp_type);
    const DateTime64 max_representable_time = timeSeriesMaxRepresentableTime(table_timestamp_type);

    TableTimeRange range;
    if (min_time)
    {
        const DateTime64 table_min_time = convertToScale(*min_time, time_scale, table_timestamp_scale, /* round_up = */ true);
        if (table_min_time > max_representable_time)
            return TableTimeRange::NO_TIMESTAMPS;
        range.min_time = std::max(table_min_time, min_representable_time);
    }
    if (max_time)
    {
        const DateTime64 table_max_time = convertToScale(*max_time, time_scale, table_timestamp_scale, /* round_up = */ false);
        if (table_max_time < min_representable_time)
            return TableTimeRange::NO_TIMESTAMPS;
        range.max_time = std::min(table_max_time, max_representable_time);
    }
    return range;
}

/// Returns the time range to filter the identifiers of time series by the stored time ranges of the series (`min_time`, `max_time`):
/// `table_time_range` if the table stores them in the "time ranges" table (`time_ranges_table_id` is set), or in the "tags" table
/// (tables of earlier versions) with the `filter_by_min_time_and_max_time` setting enabled, or if the "tags" table stores a row
/// per time bucket (then the identifiers are filtered by the `bucket` column). Otherwise the range with all timestamps:
/// the identifiers aren't filtered by time, only the samples are filtered by their timestamps.
/// A `table_time_range` without timestamps is returned as is: no series can have samples in it, whatever the table stores.
TableTimeRange getTimeRangeToFilterIDs(
    const TableTimeRange & table_time_range, const StorageID & time_ranges_table_id, const TimeSeriesSettings & settings)
{
    if (table_time_range.containsNoTimestamps() || time_ranges_table_id || settings.hasBucketedTags())
        return table_time_range;

    if (settings.hasMinTimeAndMaxTimeInTagsTable() && settings[TimeSeriesSetting::filter_by_min_time_and_max_time])
        return table_time_range;

    return TableTimeRange::ALL_TIMESTAMPS;
}

/// Returns the step in seconds of the buckets of the "tags" table,
/// zero for a table storing one row per time series (see `TimeSeriesSettings::hasBucketedTags`).
UInt64 getTagsBucketStepSeconds(const TimeSeriesSettings & settings)
{
    return settings.hasBucketedTags() ? settings[TimeSeriesSetting::tags_bucket_step_seconds].value : 0;
}

}

StorageTimeSeriesSelector::Configuration StorageTimeSeriesSelector::getConfiguration(ASTs & args, const ContextPtr & context)
{
    std::string_view function_name = "timeSeriesSelector";

    /// Every argument can be given by name (`name = value`): `database`, `table`, `selector`, and the optional `min_time`,
    /// `max_time`, `return_columns`, `store_tags_in_context`, `tag_name`, `stored_tags_scope`, `remove_tags`. The positional arguments
    /// get the names of their positions, so the values of the arguments are read by name only.
    static constexpr std::array<std::string_view, 10> argument_names
        = {"database", "table", "selector", "min_time", "max_time", "return_columns", "store_tags_in_context", "tag_name",
           "stored_tags_scope", "remove_tags"};

    MapWithMemoryTracking<String, ASTPtr> named_args;
    auto add_named_arg = [&](const String & name, const ASTPtr & value)
    {
        if (std::ranges::find(argument_names, std::string_view{name}) == argument_names.end())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' has no argument '{}'", function_name, name);
        if (!named_args.emplace(name, value).second)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' has the argument '{}' given more than once",
                            function_name, name);
    };

    /// The positional arguments go first, the named arguments follow them.
    ASTs positional_args;
    for (const auto & arg : args)
    {
        if (const auto * equals = arg->as<ASTFunction>();
            equals && (equals->name == "equals") && equals->arguments && equals->arguments->children.size() == 2
            && equals->arguments->children[0]->as<ASTIdentifier>())
        {
            add_named_arg(equals->arguments->children[0]->as<ASTIdentifier>()->name(), equals->arguments->children[1]);
            continue;
        }
        if (!named_args.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Table function '{}' has the positional argument {} after a named argument",
                            function_name, arg->formatForErrorMessage());
        positional_args.push_back(arg);
    }

    /// The positional arguments are `table, selector` or `database, table, selector`.
    switch (positional_args.size())
    {
        case 0:
            break;
        case 2:
            add_named_arg("table", positional_args[0]);
            add_named_arg("selector", positional_args[1]);
            break;
        case 3:
            add_named_arg("database", positional_args[0]);
            add_named_arg("table", positional_args[1]);
            add_named_arg("selector", positional_args[2]);
            break;
        default:
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Table function '{}' requires the positional arguments to be 'table, selector' or 'database, table, selector', "
                            "got {} positional arguments",
                            function_name, positional_args.size());
    }

    /// Returns the value of an argument, or nullptr if an optional argument isn't given.
    auto find_named_arg = [&](const String & name, bool required = false) -> ASTPtr
    {
        auto it = named_args.find(name);
        if (it != named_args.end())
            return it->second;
        if (required)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                            "Table function '{}' requires the argument '{}'", function_name, name);
        return nullptr;
    };

    auto table_arg = find_named_arg("table", /* required = */ true);
    auto selector_arg = find_named_arg("selector", /* required = */ true);
    auto database_arg = find_named_arg("database");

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
                            function_name, table_arg->formatForErrorMessage());
        time_series_storage_id.database_name = getStringConstArgument(database_arg, context, "database");
    }

    time_series_storage_id = context->resolveStorageID(time_series_storage_id);
    /// The configuration is read from the definition of the TimeSeries table, as `DESCRIBE TABLE` of it does. Checked before the table
    /// is looked up, so that an error tells nothing about a table without the grant: neither whether it exists nor its version.
    context->checkAccess(AccessType::SHOW_COLUMNS, time_series_storage_id);

    auto time_series_storage = storagePtrToTimeSeries(DatabaseCatalog::instance().getTable(time_series_storage_id, context));
    checkTimeSeriesVersionSupportedByPromQL(*time_series_storage);
    auto time_series_metadata = time_series_storage->getInMemoryMetadataPtr(context, false);
    auto [table_timestamp_type, table_value_type] = splitTimeSeriesType(
        time_series_metadata->columns.get(TimeSeriesColumnNames::getOuterSamples(time_series_storage->getVersion())).type);
    auto tags_target = time_series_storage->getTargetTable(ViewTarget::Tags, context);
    auto tags_target_metadata = tags_target->getInMemoryMetadataPtr(context, false);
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
        return_columns = parseReturnColumns(return_columns_str, function_name);
    }

    /// The argument `store_tags_in_context` tells whether the tags of the time series are registered for `timeSeriesIdToTags`,
    /// false by default.
    bool store_tags_in_context = false;
    if (auto store_tags_arg = find_named_arg("store_tags_in_context"))
    {
        const auto store_tags_value = evaluateConstantExpressionAsColumn(store_tags_arg, context);
        if (!isBool(removeLowCardinalityAndNullable(store_tags_value.getType())) || store_tags_value.isNull())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument 'store_tags_in_context' must be a literal with type Bool, got {}",
                            store_tags_value.isNull() ? "NULL" : store_tags_value.getType()->getName());
        store_tags_in_context = store_tags_value.getBool();
    }

    if (store_tags_in_context && ((return_columns == ReturnColumns::TagName) || (return_columns == ReturnColumns::TagValue)))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table function '{}' with the argument 'return_columns' = {} returns no identifiers of time series, "
            "so it can't be used with the argument 'store_tags_in_context' = true",
            function_name, quoteString(return_columns_str));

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
                function_name);
    }
    else if (tag_name_arg)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table function '{}' accepts the argument 'tag_name' only with the argument 'return_columns' = 'tag_value', got {}",
            function_name, quoteString(return_columns_str));
    }

    std::optional<Configuration::StoredTags> stored_tags;
    auto scope_arg = find_named_arg("stored_tags_scope");
    auto remove_tags_arg = find_named_arg("remove_tags");
    if (scope_arg || remove_tags_arg)
    {
        if (!scope_arg || !remove_tags_arg)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Table function '{}' requires the arguments 'stored_tags_scope' and 'remove_tags' to be given together", function_name);
        if (!store_tags_in_context || !needsSamplesTable(return_columns))
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Table function '{}' with the argument 'remove_tags' requires 'store_tags_in_context' = true and "
                            "a value of 'return_columns' with samples, got {}", function_name, quoteString(return_columns_str));

        const auto scope_value = evaluateConstantExpressionAsColumn(scope_arg, context);
        if (!WhichDataType(scope_value.getType()).isNativeUInt())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Argument 'stored_tags_scope' must be a literal with type UInt64, got {}",
                            scope_value.getType()->getName());

        stored_tags.emplace();
        stored_tags->scope = scope_value.getUInt();
        stored_tags->removed_tags = getStringsConstArgument(remove_tags_arg, context, "remove_tags", /* allow_single_string = */ false);
    }

    Configuration config;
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
            function_name, quoteString(return_columns_str), TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS,
            config.time_series_storage_id.getNameForLogs(), time_series_storage->getVersion());
    config.return_columns = return_columns;
    config.tag_name = std::move(tag_name);
    config.selectors = std::move(selectors);
    config.time_scale = parameters_scale;
    config.min_time = min_time;
    config.max_time = max_time;
    config.store_tags_in_context = store_tags_in_context;
    config.stored_tags = std::move(stored_tags);
    return config;
}

std::string_view toString(StorageTimeSeriesSelector::ReturnColumns return_columns)
{
    using ReturnColumns = StorageTimeSeriesSelector::ReturnColumns;
    switch (return_columns)
    {
        case ReturnColumns::IDSamples: return "id_samples";
        case ReturnColumns::IDHistograms: return "id_histograms";
        case ReturnColumns::IDSamplesHistograms: return "id_samples_histograms";
        case ReturnColumns::IDTimestampValue: return "id_timestamp_value";
        case ReturnColumns::IDTags: return "id_tags";
        case ReturnColumns::TagName: return "tag_name";
        case ReturnColumns::TagValue: return "tag_value";
    }
    UNREACHABLE();
}

StorageTimeSeriesSelector::StorageTimeSeriesSelector(
    const StorageID & table_id_, const ColumnsDescription & columns_, const Configuration & config_)
    : StorageWithCommonVirtualColumns{table_id_}
    , config(config_)
    , log(getLogger("StorageTimeSeriesSelector"))
{
    for (const auto & selector : config.selectors)
    {
        const auto * node = selector.getRoot();
        if (!node || (node->node_type != PrometheusQueryTree::NodeType::InstantSelector))
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} is not an instant selector", quoteString(selector.toString()));
    }

    if (config.min_time && config.max_time && *config.min_time > *config.max_time)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Max time {} is less than min time {}",
                        Field{*config.max_time}, Field{*config.min_time});

    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageTimeSeriesSelector::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}


namespace
{
    /// Makes an AST for the expression referencing a tag value.
    ASTPtr tagNameToAST(const String & tag_name, const std::unordered_map<String, String> & column_name_by_tag_name)
    {
        if (tag_name == TimeSeriesTagNames::MetricName)
            return make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::MetricName);

        auto it = column_name_by_tag_name.find(tag_name);
        if (it != column_name_by_tag_name.end())
            return make_intrusive<ASTIdentifier>(it->second);

        /// arrayElement() can be used to extract a value from a Map too.
        return makeASTFunction("arrayElement", make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Tags), make_intrusive<ASTLiteral>(tag_name));
    }


    ASTPtr matcherToAST(const PrometheusQueryTree::Matcher & matcher, const std::unordered_map<String, String> & column_name_by_tag_name)
    {
        std::string_view function_name;
        bool is_regexp = false;
        bool add_not = false;

        auto matcher_type = matcher.matcher_type;
        switch (matcher_type)
        {
            case PrometheusQueryTree::MatcherType::EQ:  function_name = "equals"; break;
            case PrometheusQueryTree::MatcherType::NE:  function_name = "notEquals"; break;
            /// A regular expression of a PromQL matcher must match only whole values, as in Prometheus,
            /// which is what `fullMatch` does.
            case PrometheusQueryTree::MatcherType::RE:  function_name = "fullMatch"; is_regexp = true; break;
            case PrometheusQueryTree::MatcherType::NRE: function_name = "fullMatch"; is_regexp = true; add_not = true; break;
        }

        String value = matcher.label_value;
        if (is_regexp)
        {
            /// `IN` matches exactly what the whole-value regex matches, and the primary key can filter by it.
            if (auto terms = tryGetLiteralAlternatives(value))
            {
                /// A single term is an equality, which the text index on tags can serve too.
                if (terms->size() == 1)
                    return makeASTFunction(add_not ? "notEquals" : "equals",
                        tagNameToAST(matcher.label_name, column_name_by_tag_name), make_intrusive<ASTLiteral>(std::move(terms->front())));

                ASTs literals;
                for (auto & term : *terms)
                    literals.push_back(make_intrusive<ASTLiteral>(std::move(term)));
                return makeASTFunction(add_not ? "notIn" : "in",
                    tagNameToAST(matcher.label_name, column_name_by_tag_name), makeASTFunction("tuple", std::move(literals)));
            }
        }
        ASTPtr res = makeASTFunction(function_name, tagNameToAST(matcher.label_name, column_name_by_tag_name), make_intrusive<ASTLiteral>(value));
        if (add_not)
            res = makeASTFunction("not", res);
        return res;
    }

    /// Makes the conditions selecting the time series matching all the matchers.
    ASTs makeMatchersConditions(
        const PrometheusQueryTree::MatcherList & matchers, const std::unordered_map<String, String> & column_name_by_tag_name)
    {
        if (matchers.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Instant selector without matchers is not allowed");

        ASTs conditions;
        for (const auto & matcher : matchers)
            conditions.push_back(matcherToAST(matcher, column_name_by_tag_name));
        return conditions;
    }

    /// Makes the conditions selecting the time series matching at least one of the selectors: the conditions of the matchers
    /// of a single selector, or `(<matchers of a selector>) OR (<matchers of another selector>) OR ...`
    ASTs makeSelectorsConditions(
        const VectorWithMemoryTracking<PrometheusQueryTree> & selectors, const std::unordered_map<String, String> & column_name_by_tag_name)
    {
        chassert(!selectors.empty());
        if (selectors.size() == 1)
            return makeMatchersConditions(getMatchers(selectors.front()), column_name_by_tag_name);

        ASTs alternatives;
        for (const auto & selector : selectors)
            alternatives.push_back(makeASTForLogicalAnd(makeMatchersConditions(getMatchers(selector), column_name_by_tag_name)));
        return {makeASTForLogicalOr(std::move(alternatives))};
    }

    /// Makes the ranges of the identifiers of the metrics selected by the selectors (see tryGetTimeSeriesIDRanges):
    /// the ranges of all the selectors together, or nullopt if some selector has no ranges.
    std::optional<TimeSeriesIDRanges> tryGetIDRangesOfSelectors(
        const VectorWithMemoryTracking<PrometheusQueryTree> & selectors, const ASTPtr & id_generator, const DataTypePtr & id_type)
    {
        TimeSeriesIDRanges ranges;
        for (const auto & selector : selectors)
        {
            auto ranges_of_selector = tryGetTimeSeriesIDRanges(getMatchers(selector), id_generator, id_type);
            if (!ranges_of_selector)
                return {};

            for (auto & range : *ranges_of_selector)
            {
                const bool is_new = std::ranges::none_of(
                    ranges, [&](const TimeSeriesIDRange & other) { return other.metric_name == range.metric_name; });
                if (is_new)
                    ranges.push_back(std::move(range));
            }
        }
        return ranges;
    }

    /// Makes the conditions checking that the stored time range [min_time, max_time] of a time series
    /// intersects the requested one: `max_time >= <requested min_time> AND min_time <= <requested max_time>`.
    /// The conditions hold for the rows of an unmerged aggregating table too: a time series has a sample in the
    /// requested range only if the row written with that sample intersects the range.
    ASTs makeTimeRangeConditions(
        const TableTimeRange & time_range_to_filter_ids,
        const DataTypePtr & table_timestamp_type)
    {
        ASTs conditions;

        if (time_range_to_filter_ids.min_time)
        {
            conditions.push_back(makeASTFunction(
                "greaterOrEquals",
                make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::MaxTime),
                timeSeriesTimestampToAST(*time_range_to_filter_ids.min_time, table_timestamp_type)));
        }

        if (time_range_to_filter_ids.max_time)
        {
            conditions.push_back(makeASTFunction(
                "lessOrEquals",
                make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::MinTime),
                timeSeriesTimestampToAST(*time_range_to_filter_ids.max_time, table_timestamp_type)));
        }

        return conditions;
    }

    /// Returns a step of time buckets at the scale of the timestamp type of the table.
    Int64 scaleBucketStep(UInt64 bucket_step_seconds, const DataTypePtr & table_timestamp_type)
    {
        return static_cast<Int64>(bucket_step_seconds)
            * DecimalUtils::scaleMultiplier<Int64>(tryGetDecimalScale(*table_timestamp_type).value_or(0));
    }

    /// Makes the conditions selecting the rows of a table with time buckets of `bucket_step_seconds` whose buckets intersect `time_range`:
    /// `bucket >= <the bucket of min_time> AND bucket <= <the bucket of max_time>`.
    /// With `end_inclusive_buckets` (see `TimeSeriesSettings::hasEndInclusiveBuckets`) the column `bucket` is the end of the bucket
    /// `(bucket - step, bucket]`, otherwise it's the start of the bucket `[bucket, bucket + step)`.
    /// The bounds of `time_range` must have the scale of `table_timestamp_type`.
    ASTs makeBucketConditions(
        const TableTimeRange & time_range,
        UInt64 bucket_step_seconds,
        bool end_inclusive_buckets,
        const DataTypePtr & table_timestamp_type)
    {
        chassert(bucket_step_seconds);
        const Decimal64 bucket_step{scaleBucketStep(bucket_step_seconds, table_timestamp_type)};

        /// The bucket of a bound of the time range.
        auto get_bucket = [&, min_representable_time = timeSeriesMinRepresentableTime(table_timestamp_type),
                           max_representable_time = timeSeriesMaxRepresentableTime(table_timestamp_type)](DateTime64 time) -> DateTime64
        {
            return getTimeSeriesBucket(time, bucket_step, end_inclusive_buckets, min_representable_time, max_representable_time);
        };

        ASTs conditions;

        /// bucket >= <min_bucket>
        if (time_range.min_time)
        {
            conditions.push_back(makeASTFunction(
                "greaterOrEquals",
                make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Bucket),
                timeSeriesTimestampToAST(get_bucket(*time_range.min_time), table_timestamp_type)));
        }

        /// bucket <= <max_bucket>
        if (time_range.max_time)
        {
            conditions.push_back(makeASTFunction(
                "lessOrEquals",
                make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Bucket),
                timeSeriesTimestampToAST(get_bucket(*time_range.max_time), table_timestamp_type)));
        }

        return conditions;
    }

    /// Wraps a select query into ASTSelectWithUnionQuery.
    ASTPtr wrapIntoSelectWithUnionQuery(ASTPtr select_query)
    {
        auto select_with_union_query = make_intrusive<ASTSelectWithUnionQuery>();
        select_with_union_query->union_mode = SelectUnionMode::UNION_DEFAULT;
        auto list_of_selects = make_intrusive<ASTExpressionList>();
        list_of_selects->children.push_back(std::move(select_query));
        select_with_union_query->children.push_back(std::move(list_of_selects));
        select_with_union_query->list_of_selects = select_with_union_query->children.back();
        return select_with_union_query;
    }

    /// Makes the FROM clause of a select query reading a table (`table` is an ASTTableIdentifier) or a subquery (`table` is an ASTSubquery).
    ASTPtr makeTablesInSelectQuery(ASTPtr table)
    {
        auto table_exp = make_intrusive<ASTTableExpression>();
        if (table->as<ASTSubquery>())
            table_exp->subquery = table;
        else
            table_exp->database_and_table_name = table;
        table_exp->children.push_back(std::move(table));

        auto element = make_intrusive<ASTTablesInSelectQueryElement>();
        element->table_expression = table_exp;
        element->children.push_back(element->table_expression);

        auto tables = make_intrusive<ASTTablesInSelectQuery>();
        tables->children.push_back(element);
        return tables;
    }

    /// Returns the expression generating the identifiers of the table, resolved the same way as in `TimeSeriesSink`:
    /// the `id_generator` setting, then the DEFAULT of the `id` column of the tags table, then the default generator.
    ASTPtr getIDGenerator(const TimeSeriesSettings & time_series_settings, const ColumnsDescription & tags_table_columns, const DataTypePtr & table_id_type)
    {
        ASTPtr id_generator = time_series_settings[TimeSeriesSetting::id_generator].value;
        if (!id_generator)
        {
            if (const auto * tags_id_column = tags_table_columns.tryGet(TimeSeriesColumnNames::ID))
                id_generator = tags_id_column->default_desc.expression;
        }
        if (!id_generator)
            id_generator = TimeSeriesID::tryGetDefaultExpression(table_id_type);
        return id_generator;
    }

    /// Adds to a query selecting from the tags table the filter of the time series by their time ranges stored in the time ranges table:
    ///
    ///     SELECT ... FROM tags_table
    ///     LEFT JOIN (SELECT id, 1 AS matched FROM time_ranges_table
    ///                WHERE max_time >= <min_time> AND min_time <= <max_time> [AND <id is in one of metric_id_ranges>]) AS time_ranges_subquery USING (id)
    ///     WHERE <conditions of the query> AND (time_ranges_subquery.matched = 1 [OR <id is outside all of metric_id_ranges>])
    ///
    /// The join is a merge join over both tables read in the order of `id` (see applySettingsForSelectFromTagsTable):
    /// no set is built, the reading stops as soon as the query has enough rows, and the expressions of the SELECT list see only
    /// the time series passing the filter (`timeSeriesStoreTags` registers the tags of the time series it's applied to).
    /// With `metric_id_ranges` the time ranges table is read by its primary key over the ranges of the selected metrics, and the time series
    /// with identifiers outside the ranges (written with another id generator) are kept without filtering by time.
    void addTimeRangesTableJoin(
        ASTSelectQuery & select_query,
        const StorageID & time_ranges_table_id,
        ASTs time_range_conditions,
        const std::optional<TimeSeriesIDRanges> & metric_id_ranges)
    {
        const char * subquery_alias = "time_ranges_subquery";
        const char * matched_column = "matched";
        ASTPtr id = make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID);

        /// SELECT id, 1 AS matched FROM time_ranges_table WHERE <time_range_conditions> [AND <id is in one of metric_id_ranges>]
        auto subquery_select = make_intrusive<ASTSelectQuery>();
        {
            auto select_list_exp = make_intrusive<ASTExpressionList>();
            select_list_exp->children.push_back(id->clone());
            select_list_exp->children.push_back(make_intrusive<ASTLiteral>(UInt64{1}));
            select_list_exp->children.back()->setAlias(matched_column);
            subquery_select->setExpression(ASTSelectQuery::Expression::SELECT, select_list_exp);
            subquery_select->setExpression(ASTSelectQuery::Expression::TABLES, makeTablesInSelectQuery(make_intrusive<ASTTableIdentifier>(time_ranges_table_id)));
            /// The comparisons with the bounds of the ranges are for the primary key only. A range covers every value
            /// of the second component of `id`, so the filter by the first component keeps the same rows.
            if (metric_id_ranges)
            {
                time_range_conditions.push_back(makeASTFunction("indexHint", makeIDInRangesCondition(id, *metric_id_ranges)));
                time_range_conditions.push_back(makeASTFunction("not", makeIDOutOfRangesCondition(id, *metric_id_ranges)));
            }
            subquery_select->setExpression(ASTSelectQuery::Expression::WHERE, makeASTForLogicalAnd(std::move(time_range_conditions)));
        }

        /// LEFT ANY JOIN (<subquery>) AS time_ranges_subquery USING (id)
        /// The time ranges table has a row for an identifier in each part written before the parts are merged,
        /// so with ALL a time series would be repeated once per such part.
        {
            auto table_join = make_intrusive<ASTTableJoin>();
            table_join->kind = JoinKind::Left;
            table_join->strictness = JoinStrictness::Any;
            table_join->using_expression_list = make_intrusive<ASTExpressionList>();
            table_join->using_expression_list->children.push_back(id->clone());
            table_join->children.push_back(table_join->using_expression_list);

            auto table_exp = make_intrusive<ASTTableExpression>();
            table_exp->subquery = make_intrusive<ASTSubquery>(wrapIntoSelectWithUnionQuery(std::move(subquery_select)));
            table_exp->subquery->setAlias(subquery_alias);
            table_exp->children.push_back(table_exp->subquery);

            auto element = make_intrusive<ASTTablesInSelectQueryElement>();
            element->table_expression = table_exp;
            element->table_join = table_join;
            element->children.push_back(element->table_expression);
            element->children.push_back(element->table_join);

            select_query.tables()->children.push_back(std::move(element));
        }

        /// WHERE ... AND (time_ranges_subquery.matched = 1 [OR <id is outside all of metric_id_ranges>])
        {
            ASTPtr condition = makeASTFunction(
                "equals", make_intrusive<ASTIdentifier>(std::vector<String>{subquery_alias, matched_column}), make_intrusive<ASTLiteral>(UInt64{1}));
            if (metric_id_ranges)
                condition = makeASTForLogicalOr({std::move(condition), makeIDOutOfRangesCondition(id, *metric_id_ranges)});
            if (select_query.where())
                condition = makeASTForLogicalAnd({select_query.where(), std::move(condition)});
            select_query.setExpression(ASTSelectQuery::Expression::WHERE, std::move(condition));
        }
    }

    /// Applies the time range filter to a query selecting identifiers from the tags table:
    /// if the time ranges are stored in the time ranges table, that table is joined (see addTimeRangesTableJoin);
    /// if the tags table stores them itself (tables of earlier versions), the conditions are already in the WHERE clause
    /// of the query (see makeWhereFilterForTagsTable), so the query is left as is.
    void applyTimeRangeFilterToSelectIDsQuery(
        ASTSelectQuery & select_query,
        const TableTimeRange & time_range_to_filter_ids,
        const StorageID & time_ranges_table_id,
        const std::optional<TimeSeriesIDRanges> & metric_id_ranges,
        const DataTypePtr & table_timestamp_type)
    {
        if (!time_ranges_table_id || time_range_to_filter_ids.containsAllTimestamps())
            return;

        addTimeRangesTableJoin(select_query, time_ranges_table_id, makeTimeRangeConditions(time_range_to_filter_ids, table_timestamp_type), metric_id_ranges);
    }

    /// Makes the WHERE clause of a query selecting identifiers from the tags table: `conditions` select the time series
    /// by their tags (see makeSelectorsConditions).
    /// The conditions on the time range are added only if the tags table stores it itself: as the columns `min_time` and `max_time`
    /// (tables of earlier versions), or as a row per time bucket (then `tags_bucket_step_seconds` is the step of the buckets, otherwise zero).
    /// Otherwise the time range filter is applied by applyTimeRangeFilterToSelectIDsQuery.
    /// The bounds of `time_range_to_filter_ids` must have the scale of `table_timestamp_type`.
    ASTPtr makeWhereFilterForTagsTable(
        ASTs conditions,
        const TableTimeRange & time_range_to_filter_ids,
        UInt64 tags_bucket_step_seconds,
        bool end_inclusive_buckets,
        const StorageID & time_ranges_table_id,
        const DataTypePtr & table_timestamp_type)
    {
        ASTs asts = std::move(conditions);

        if (tags_bucket_step_seconds)
            insertAtEnd(asts, makeBucketConditions(time_range_to_filter_ids, tags_bucket_step_seconds, end_inclusive_buckets, table_timestamp_type));
        else if (!time_ranges_table_id)
            insertAtEnd(asts, makeTimeRangeConditions(time_range_to_filter_ids, table_timestamp_type));

        return makeASTForLogicalAnd(std::move(asts));
    }

    /// Makes the arguments of `timeSeriesStoreTags` and `timeSeriesTagsToMap` holding the tags of a time series:
    /// tags, '__name__', metric_name, <tag_name>, <tag_column>, ...
    ASTs makeTagsArguments(const std::unordered_map<String, String> & column_name_by_tag_name)
    {
        ASTs args;
        args.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Tags));
        args.push_back(make_intrusive<ASTLiteral>(TimeSeriesTagNames::MetricName));
        args.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::MetricName));

        for (const auto & [tag_name, column_name] : column_name_by_tag_name)
        {
            args.push_back(make_intrusive<ASTLiteral>(tag_name));
            args.push_back(make_intrusive<ASTIdentifier>(column_name));
        }
        return args;
    }

    /// Returns `id` and registers the tags: timeSeriesStoreTags(id, tags, '__name__', metric_name, ...), or with `stored_tags`
    /// tupleElement(timeSeriesStoreTags((<scope>, id), mapFilter((k, v) -> NOT has(<removed_tags>, k), tags), <tag_name>, <tag_column>, ...), 2)
    ASTPtr makeStoreTagsFunction(
        const std::unordered_map<String, String> & column_name_by_tag_name,
        const std::optional<StorageTimeSeriesSelector::Configuration::StoredTags> & stored_tags)
    {
        ASTs args = makeTagsArguments(column_name_by_tag_name);
        if (!stored_tags)
        {
            args.insert(args.begin(), make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
            return makeASTFunction("timeSeriesStoreTags", std::move(args));
        }

        ASTPtr is_stored = makeASTFunction(
            "not",
            makeASTFunction(
                "has",
                make_intrusive<ASTLiteral>(Array{stored_tags->removed_tags.begin(), stored_tags->removed_tags.end()}),
                make_intrusive<ASTIdentifier>("k")));

        ASTs stored_args;
        stored_args.push_back(timeSeriesScopedIDToAST(stored_tags->scope));
        stored_args.push_back(makeASTFunction(
            "mapFilter",
            makeASTFunction(
                "lambda",
                makeASTFunction("tuple", make_intrusive<ASTIdentifier>("k"), make_intrusive<ASTIdentifier>("v")),
                std::move(is_stored)),
            std::move(args.at(0))));

        for (size_t i = 1; i < args.size(); i += 2)
        {
            const auto & tag_name = args[i]->as<const ASTLiteral &>().value.safeGet<String>();
            if (!std::ranges::contains(stored_tags->removed_tags, tag_name))
            {
                stored_args.push_back(std::move(args[i]));
                stored_args.push_back(std::move(args[i + 1]));
            }
        }

        return makeASTFunction(
            "tupleElement", makeASTFunction("timeSeriesStoreTags", std::move(stored_args)), make_intrusive<ASTLiteral>(UInt64{2}));
    }

    /// Makes the expression returning the names of the tags of a row of the tags table:
    ///
    /// arrayConcat(if(metric_name != '', ['__name__'], []), if(<tag_column> != '', ['<tag_name>'], []), ..., tags.keys)
    ///
    /// Only the keys of the map and the sizes of the strings are read, so a tag stored in the map with an empty value
    /// is returned too. A tags table without subcolumns gets `mapKeys(tags)`. A name can be returned more than once.
    ASTPtr makeTagNamesExpression(const std::unordered_map<String, String> & column_name_by_tag_name, bool tags_table_supports_subcolumns)
    {
        auto make_name_if_not_empty = [](const String & tag_name, const String & column_name)
        {
            return makeASTFunction(
                "if",
                makeASTFunction("notEquals", make_intrusive<ASTIdentifier>(column_name), make_intrusive<ASTLiteral>(String{})),
                make_intrusive<ASTLiteral>(Array{tag_name}),
                make_intrusive<ASTLiteral>(Array{}));
        };

        ASTs args;
        args.push_back(make_name_if_not_empty(TimeSeriesTagNames::MetricName, TimeSeriesColumnNames::MetricName));
        for (const auto & [tag_name, column_name] : column_name_by_tag_name)
            args.push_back(make_name_if_not_empty(tag_name, column_name));
        if (tags_table_supports_subcolumns)
            args.push_back(make_intrusive<ASTIdentifier>(String{TimeSeriesColumnNames::Tags} + ".keys"));
        else
            args.push_back(makeASTFunction("mapKeys", make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Tags)));
        return makeASTFunction("arrayConcat", std::move(args));
    }

    /// Makes the query selecting the time series matching at least one of `selectors` and the time range from the tags table:
    ///
    /// SELECT [DISTINCT] [id] [, tags, metric_name, <tag_column>, ...] [, <name of a tag> AS tag_name] [, <value of the tag> AS tag_value]
    /// FROM tags_table
    /// WHERE <filter>
    /// [LIMIT 1 BY id]
    /// [SETTINGS <settings_changes>]
    ///
    /// `select_id` returns `id`, and with `store_tags_in_context` also registers the tags (see makeStoreTagsFunction).
    /// At most one of the next three can be set, and the last two return no `id`:
    /// `select_all_tags` returns the columns holding the tags (see makeTagsArguments).
    /// `select_tag_names` returns the names of the tags, one row per name (see makeTagNamesExpression).
    /// `select_tag_values` returns the non-empty values of the tag `tag_name`.
    /// The last two use the aliases `tag_name` and `tag_value`, so a tags table with a column of such a name isn't supported.
    /// `distinct` returns each time series once (the tags table can have several rows of it), or each name or value once.
    ASTPtr makeSelectQueryFromTagsTable(
        const StorageID & tags_table_id,
        bool select_id,
        bool store_tags_in_context,
        const std::optional<StorageTimeSeriesSelector::Configuration::StoredTags> & stored_tags,
        bool select_all_tags,
        bool select_tag_names,
        bool select_tag_values,
        const String & tag_name,
        bool distinct,
        const VectorWithMemoryTracking<PrometheusQueryTree> & selectors,
        const TableTimeRange & time_range_to_filter_ids,
        const std::unordered_map<String, String> & column_name_by_tag_name,
        bool tags_table_supports_subcolumns,
        UInt64 tags_bucket_step_seconds,
        bool end_inclusive_buckets,
        const StorageID & time_ranges_table_id,
        const std::optional<TimeSeriesIDRanges> & metric_id_ranges,
        const DataTypePtr & table_timestamp_type,
        const SettingsChanges & settings_changes)
    {
        chassert(static_cast<int>(select_all_tags) + static_cast<int>(select_tag_names) + static_cast<int>(select_tag_values) <= 1);
        chassert(!select_id || (!select_tag_names && !select_tag_values));

        auto select_query = make_intrusive<ASTSelectQuery>();

        {
            auto select_list_exp = make_intrusive<ASTExpressionList>();
            auto & select_list = select_list_exp->children;

            if (select_id)
            {
                if (store_tags_in_context)
                    select_list.push_back(makeStoreTagsFunction(column_name_by_tag_name, stored_tags));
                else
                    select_list.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
            }

            if (select_all_tags)
            {
                select_list.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Tags));
                select_list.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::MetricName));
                for (const auto & [_, column_name] : column_name_by_tag_name)
                    select_list.push_back(make_intrusive<ASTIdentifier>(column_name));
            }

            if (select_tag_names)
            {
                /// arrayJoin([groupUniqArrayArray](<names of the tags of a row>)) AS tag_name
                /// `groupUniqArrayArray` keeps each name once without making a row per name first, as `DISTINCT` would need.
                auto tag_names = makeTagNamesExpression(column_name_by_tag_name, tags_table_supports_subcolumns);
                if (distinct)
                    tag_names = makeASTFunction("groupUniqArrayArray", std::move(tag_names));
                select_list.push_back(makeASTFunction("arrayJoin", std::move(tag_names)));
                select_list.back()->setAlias(TimeSeriesColumnNames::TagName);
            }

            if (select_tag_values)
            {
                select_list.push_back(tagNameToAST(tag_name, column_name_by_tag_name));
                select_list.back()->setAlias(TimeSeriesColumnNames::TagValue);
            }

            select_query->setExpression(ASTSelectQuery::Expression::SELECT, select_list_exp);
        }

        /// FROM tags_table_id
        auto tables = make_intrusive<ASTTablesInSelectQuery>();

        {
            auto table = make_intrusive<ASTTablesInSelectQueryElement>();
            auto table_exp = make_intrusive<ASTTableExpression>();
            table_exp->database_and_table_name = make_intrusive<ASTTableIdentifier>(tags_table_id);
            table_exp->children.emplace_back(table_exp->database_and_table_name);

            table->table_expression = table_exp;
            tables->children.push_back(table);

            select_query->setExpression(ASTSelectQuery::Expression::TABLES, tables);
        }

        /// WHERE <filter>
        {
            auto conditions = makeSelectorsConditions(selectors, column_name_by_tag_name);
            if (select_tag_values)
                conditions.push_back(makeASTFunction("notEmpty", tagNameToAST(tag_name, column_name_by_tag_name)));

            auto where_filter = makeWhereFilterForTagsTable(
                std::move(conditions), time_range_to_filter_ids, tags_bucket_step_seconds,
                end_inclusive_buckets, time_ranges_table_id, table_timestamp_type);
            select_query->setExpression(ASTSelectQuery::Expression::WHERE, std::move(where_filter));
        }

        /// If there is a time ranges table: LEFT JOIN it and keep the time series with a matching time range (see addTimeRangesTableJoin).
        applyTimeRangeFilterToSelectIDsQuery(*select_query, time_range_to_filter_ids, time_ranges_table_id, metric_id_ranges, table_timestamp_type);

        if (distinct && select_id)
        {
            /// LIMIT 1 BY id
            auto limit_by_list = make_intrusive<ASTExpressionList>();
            limit_by_list->children.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
            select_query->setExpression(ASTSelectQuery::Expression::LIMIT_BY_LENGTH, make_intrusive<ASTLiteral>(UInt64{1}));
            select_query->setExpression(ASTSelectQuery::Expression::LIMIT_BY, std::move(limit_by_list));
        }
        else if (distinct && !select_tag_names)
        {
            select_query->distinct = true;
        }

        if (!settings_changes.empty())
        {
            auto settings = make_intrusive<ASTSetQuery>();
            settings->is_standalone = false;
            settings->changes = settings_changes;
            select_query->setExpression(ASTSelectQuery::Expression::SETTINGS, std::move(settings));
        }

        return wrapIntoSelectWithUnionQuery(std::move(select_query));
    }

    /// Makes the conditions selecting the rows of a samples table with buckets of samples which can contain samples
    /// with timestamps in `time_range`: the conditions on `bucket` for the primary key index (see makeBucketConditions),
    /// and `max_time >= <min_time> AND min_time <= <max_time>` to skip the rows whose samples are all outside of the range.
    /// The bounds of `time_range` must have the scale of `table_timestamp_type`.
    ASTs makeBucketedSamplesTimeRangeConditions(
        const TableTimeRange & time_range,
        UInt64 samples_bucket_step_seconds,
        bool end_inclusive_buckets,
        const DataTypePtr & table_timestamp_type)
    {
        ASTs conditions = makeBucketConditions(time_range, samples_bucket_step_seconds, end_inclusive_buckets, table_timestamp_type);

        /// max_time >= <min_time> AND min_time <= <max_time>
        insertAtEnd(conditions, makeTimeRangeConditions(time_range, table_timestamp_type));

        return conditions;
    }

    /// A column of the samples table the selector reads in its inner query and returns (see `readImpl`), with the type this storage
    /// declares for it: for a table with buckets of samples the array of one kind of samples (`samples`, `histograms`) cut to the time
    /// range, for a table storing one sample per row `timestamp` and `value`.
    struct SamplesColumnToRead
    {
        String name;
        DataTypePtr type;
    };

    /// The columns of the samples table holding the kinds of samples named by `config.return_columns`.
    std::vector<SamplesColumnToRead> getSamplesColumnsToRead(
        const StorageTimeSeriesSelector::Configuration & config, bool has_bucketed_samples)
    {
        using ReturnColumns = StorageTimeSeriesSelector::ReturnColumns;

        /// A table storing one sample per row stores no histogram samples: `getConfiguration` rejects the kinds returning them.
        if (!has_bucketed_samples)
        {
            return {{TimeSeriesColumnNames::Timestamp, config.table_timestamp_type},
                    {TimeSeriesColumnNames::Value, config.table_value_type}};
        }

        const SamplesColumnToRead samples{TimeSeriesColumnNames::Samples, config.table_samples_type};
        const SamplesColumnToRead histograms{TimeSeriesColumnNames::Histograms, config.table_histograms_type};
        switch (config.return_columns)
        {
            /// 'id_timestamp_value' unfolds the arrays of float samples (see convertToReturnColumns).
            case ReturnColumns::IDSamples:
            case ReturnColumns::IDTimestampValue:
                return {samples};
            case ReturnColumns::IDHistograms:
                return {histograms};
            case ReturnColumns::IDSamplesHistograms:
                return {samples, histograms};
            /// 'id_tags', 'tag_name' and 'tag_value' read no samples (see readImpl).
            case ReturnColumns::IDTags:
            case ReturnColumns::TagName:
            case ReturnColumns::TagValue:
                return {};
        }
        UNREACHABLE();
    }

    /// The bounds of `time_range_to_filter_samples` must have the scale of `table_timestamp_type`.
    /// `samples_bucket_step_seconds` is the step of the buckets of the table being read, zero for a table storing one sample per row.
    ASTPtr makeWhereFilterForSamplesTable(
        ASTPtr select_query_from_tags_table,
        const TableTimeRange & time_range_to_filter_samples,
        UInt64 samples_bucket_step_seconds,
        bool end_inclusive_buckets,
        ASTPtr whole_metric_id_range_condition,
        const DataTypePtr & table_timestamp_type)
    {
        ASTs conditions;

        /// Emit the time range conditions BEFORE the `id IN <set>` condition: on the default schema
        /// (ORDER BY (id, bucket), or ORDER BY (id, timestamp) in tables of earlier versions) primary-key pruning
        /// already returns mostly granules of matched series, so the `id IN <set>` check passes almost all read rows,
        /// while the time range is the selective condition (e.g. a few rows per granule for a short lookback).
        /// The PREWHERE optimizer keeps this order whenever its selectivity estimation is inconclusive,
        /// and running the cheap comparisons before the hash-set probe of `in` significantly
        /// reduces the scan CPU of short-window selectors.

        if (samples_bucket_step_seconds)
        {
            /// bucket >= <min_bucket> AND bucket <= <max_bucket> AND max_time >= <min_time> AND min_time <= <max_time>
            insertAtEnd(conditions, makeBucketedSamplesTimeRangeConditions(
                time_range_to_filter_samples, samples_bucket_step_seconds, end_inclusive_buckets, table_timestamp_type));
        }
        else
        {
            /// timestamp >= min_time
            if (time_range_to_filter_samples.min_time)
            {
                conditions.push_back(makeASTFunction(
                    "greaterOrEquals",
                    make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Timestamp),
                    timeSeriesTimestampToAST(*time_range_to_filter_samples.min_time, table_timestamp_type)));
            }

            /// timestamp <= max_time
            if (time_range_to_filter_samples.max_time)
            {
                conditions.push_back(makeASTFunction(
                    "lessOrEquals",
                    make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Timestamp),
                    timeSeriesTimestampToAST(*time_range_to_filter_samples.max_time, table_timestamp_type)));
            }
        }

        /// id IN (SELECT id FROM (select_id_query))
        /// Wrap the SELECT in ASTSubquery so it formats with surrounding parentheses.
        auto select_as_subquery = make_intrusive<ASTSubquery>(std::move(select_query_from_tags_table));
        conditions.push_back(makeASTFunction("in", make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID), std::move(select_as_subquery)));

        /// For a whole-metric selector over a table storing one sample per row with a metric-clustered id layout one more condition is
        /// added: indexHint(<raw id column> >= tuple(hash(metric_name), min) AND <raw id column>
        /// <= tuple(hash(metric_name), max)). `indexHint` keeps it out of the row-level filter, so
        /// its only purpose is to give the primary-key index analysis a continuous key range
        /// instead of the large set (see readImpl).
        if (whole_metric_id_range_condition)
            conditions.push_back(std::move(whole_metric_id_range_condition));

        return makeASTForLogicalAnd(std::move(conditions));
    }

    /// Makes `NOT (id NOT IN <select_query_from_tags_table> OR max_time < <min_time> OR min_time > <max_time>)`.
    /// PREWHERE is split into read steps by AND only, so this condition is one step.
    ASTPtr makePrewhereFilterForSamplesTable(
        ASTPtr select_query_from_tags_table,
        const TableTimeRange & time_range_to_filter_samples,
        const DataTypePtr & table_timestamp_type)
    {
        ASTs rejects;

        auto select_as_subquery = make_intrusive<ASTSubquery>(std::move(select_query_from_tags_table));
        rejects.push_back(makeASTFunction("notIn", make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID), std::move(select_as_subquery)));

        if (time_range_to_filter_samples.min_time)
        {
            rejects.push_back(makeASTFunction(
                "less",
                make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::MaxTime),
                timeSeriesTimestampToAST(*time_range_to_filter_samples.min_time, table_timestamp_type)));
        }

        if (time_range_to_filter_samples.max_time)
        {
            rejects.push_back(makeASTFunction(
                "greater",
                make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::MinTime),
                timeSeriesTimestampToAST(*time_range_to_filter_samples.max_time, table_timestamp_type)));
        }

        return makeASTFunction("not", makeASTForLogicalOr(std::move(rejects)));
    }

    /// Makes the query reading the samples of the selected time series from the samples table: `id` and the `select_columns`
    /// (see SamplesColumnToRead). For a table with buckets of samples:
    ///
    /// SELECT id, timeSeriesSliceSortedArray(samples, <min_time>, <max_time>) AS samples
    ///        [, timeSeriesSliceSortedArray(histograms, <min_time>, <max_time>) AS histograms]
    /// FROM samples_table_id
    /// WHERE (bucket >= <min_bucket>) AND (bucket <= <max_bucket>) AND (max_time >= <min_time>) AND (min_time <= <max_time>)
    ///       AND (id IN <select_query_from_tags_table>)
    ///
    /// with the arrays of the `select_columns` (`samples`, `histograms` or both), each cut to [min_time, max_time].
    ///
    /// With `filter_in_prewhere` it has PREWHERE (see makePrewhereFilterForSamplesTable), and WHERE is only an indexHint() on `bucket`.
    ///
    /// For a table of an earlier version storing one sample per row (`samples_bucket_step_seconds` is zero):
    ///
    /// SELECT id, timestamp, value
    /// FROM samples_table_id
    /// WHERE (timestamp >= <min_time>) AND (timestamp <= <max_time>) AND (id IN <select_query_from_tags_table>)
    ///
    /// The bounds of `time_range_to_filter_samples` have the scale of `table_timestamp_type`.
    ASTPtr makeSelectQueryFromSamplesTable(const StorageID & samples_table_id,
                                           const std::vector<SamplesColumnToRead> & select_columns,
                                           ASTPtr select_query_from_tags_table,
                                           const TableTimeRange & time_range_to_filter_samples,
                                           UInt64 samples_bucket_step_seconds,
                                           bool end_inclusive_buckets,
                                           ASTPtr whole_metric_id_range_condition,
                                           const DataTypePtr & table_timestamp_type,
                                           bool filter_in_prewhere)
    {
        chassert(!filter_in_prewhere || (samples_bucket_step_seconds && !whole_metric_id_range_condition));
        auto select_query = make_intrusive<ASTSelectQuery>();

        /// The columns are read as is, without casts to the data types declared by this storage. A cast aliased
        /// in the SELECT list (e.g. `toUInt64(id) AS id` or `toDateTime64(timestamp, 3) AS timestamp`) would shadow
        /// the raw column, and the WHERE conditions below would wrap the primary key columns, degrading the index
        /// analysis and the ordering of the PREWHERE conditions.
        /// The casts to the declared types are applied by an outer SELECT instead (see convertToReturnColumns).
        {
            auto select_list_exp = make_intrusive<ASTExpressionList>();
            auto & select_list = select_list_exp->children;

            select_list.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));

            chassert(!select_columns.empty());
            for (const auto & column : select_columns)
            {
                if (isArray(column.type))
                {
                    /// timeSeriesSliceSortedArray(<array>, <min_time>, <max_time>) AS <array>
                    /// A row contains the samples of one series within one bucket sorted by timestamp,
                    /// the function cuts out the samples with timestamps in [min_time, max_time].
                    auto sliced = makeASTFunction(
                        "timeSeriesSliceSortedArray",
                        make_intrusive<ASTIdentifier>(column.name),
                        timeSeriesTimestampToAST(time_range_to_filter_samples.min_time.value_or(timeSeriesMinRepresentableTime(table_timestamp_type)), table_timestamp_type),
                        timeSeriesTimestampToAST(time_range_to_filter_samples.max_time.value_or(timeSeriesMaxRepresentableTime(table_timestamp_type)), table_timestamp_type));
                    sliced->setAlias(column.name);
                    select_list.push_back(std::move(sliced));
                }
                else
                {
                    select_list.push_back(make_intrusive<ASTIdentifier>(column.name));
                }
            }

            select_query->setExpression(ASTSelectQuery::Expression::SELECT, select_list_exp);
        }

        /// FROM samples_table_id
        auto tables = make_intrusive<ASTTablesInSelectQuery>();

        {
            auto table = make_intrusive<ASTTablesInSelectQueryElement>();
            auto table_exp = make_intrusive<ASTTableExpression>();
            table_exp->database_and_table_name = make_intrusive<ASTTableIdentifier>(samples_table_id);
            table_exp->children.emplace_back(table_exp->database_and_table_name);

            table->table_expression = table_exp;
            tables->children.push_back(table);

            select_query->setExpression(ASTSelectQuery::Expression::TABLES, tables);
        }

        /// WHERE <time range conditions> AND (id IN <select_query_from_tags_table>)
        ///
        /// where <select_query_from_tags_table> is roughly `SELECT id FROM tags_table WHERE <matchers>`
        /// with the time ranges table joined to filter the time series by time (see makeSelectQueryFromTagsTable).
        if (filter_in_prewhere)
        {
            select_query->setExpression(ASTSelectQuery::Expression::PREWHERE, makePrewhereFilterForSamplesTable(
                select_query_from_tags_table, time_range_to_filter_samples, table_timestamp_type));

            /// All the samples of a row are in its bucket, so the conditions on `bucket` filter out no more rows: only the index needs them.
            select_query->setExpression(ASTSelectQuery::Expression::WHERE, makeASTFunction("indexHint", makeASTForLogicalAnd(makeBucketConditions(
                time_range_to_filter_samples, samples_bucket_step_seconds, end_inclusive_buckets, table_timestamp_type))));
        }
        else
        {
            auto where_filter = makeWhereFilterForSamplesTable(
                select_query_from_tags_table, time_range_to_filter_samples, samples_bucket_step_seconds, end_inclusive_buckets,
                std::move(whole_metric_id_range_condition), table_timestamp_type);
            select_query->setExpression(ASTSelectQuery::Expression::WHERE, std::move(where_filter));
        }

        return wrapIntoSelectWithUnionQuery(std::move(select_query));
    }

    /// Wraps the query reading the tags table (for 'id_tags', 'tag_name' and 'tag_value') or the samples table into the final SELECT,
    /// which returns the columns named by `config.return_columns` with the data types declared by this storage:
    ///
    /// SELECT [_CAST(id, '<id type>') AS id,] <columns>
    /// FROM (select_query)
    /// [WHERE <conditions skipping empty values>]
    ///
    /// The inner query reads the columns with the physical types of the table (e.g. the timestamps can have another timezone),
    /// which keeps its WHERE conditions on the bare primary key columns. The internal `_CAST` returns exactly the specified type
    /// and is free when the type already matches.
    ///
    /// For 'tag_name' and 'tag_value' `select_query` returns the column with that name already, with each name or value once
    /// (see makeSelectQueryFromTagsTable); here it gets the type `String`.
    ///
    /// The bounds of `time_range_to_filter_samples` have the scale of `config.table_timestamp_type`, `samples_bucket_step_seconds`
    /// is the step of the buckets of the table being read, zero for a table storing one sample per row.
    ASTPtr convertToReturnColumns(ASTPtr select_query,
                                  const StorageTimeSeriesSelector::Configuration & config,
                                  const std::unordered_map<String, String> & column_name_by_tag_name,
                                  const std::vector<SamplesColumnToRead> & columns_read,
                                  const TableTimeRange & time_range_to_filter_samples,
                                  UInt64 samples_bucket_step_seconds)
    {
        using ReturnColumns = StorageTimeSeriesSelector::ReturnColumns;

        auto make_cast = [](ASTPtr expression, const DataTypePtr & type)
        {
            return makeASTFunction("_CAST", std::move(expression), make_intrusive<ASTLiteral>(type->getName()));
        };

        auto select_list_exp = make_intrusive<ASTExpressionList>();
        auto & select_list = select_list_exp->children;
        ASTs where_conditions;

        /// 'tag_name' and 'tag_value' return no `id`.
        if ((config.return_columns != ReturnColumns::TagName) && (config.return_columns != ReturnColumns::TagValue))
        {
            ASTPtr id = make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID);

            /// timeSeriesStoreTags(id, tags, '__name__', metric_name, ...)
            /// The function returns `id` and registers the tags of the time series, once per time series.
            /// `tags` here is the map made below, or the column of the tags table with the setting `prefer_column_name_to_alias`,
            /// so the metric name and the tag columns are passed too.
            if ((config.return_columns == ReturnColumns::IDTags) && config.store_tags_in_context)
            {
                ASTs store_tags_args = makeTagsArguments(column_name_by_tag_name);
                store_tags_args.insert(store_tags_args.begin(), std::move(id));
                id = makeASTFunction("timeSeriesStoreTags", std::move(store_tags_args));
            }

            /// _CAST(<id>, '<id type>') AS id
            /// The same type of `id` for every value of `return_columns` lets join the results of the table function by `id`.
            /// The cast is the last: timeSeriesStoreTags returns its argument without LowCardinality.
            select_list.push_back(make_cast(std::move(id), config.table_id_type));
            select_list.back()->setAlias(TimeSeriesColumnNames::ID);
        }

        if (config.return_columns == ReturnColumns::IDTags)
        {
            /// timeSeriesTagsToMap(tags, '__name__', metric_name, ...) AS tags
            /// The map is sorted by tag name, so it's the same for the same time series on any server.
            select_list.push_back(makeASTFunction("timeSeriesTagsToMap", makeTagsArguments(column_name_by_tag_name)));
            select_list.back()->setAlias(TimeSeriesColumnNames::Tags);
        }
        else if (config.return_columns == ReturnColumns::TagName)
        {
            /// _CAST(tag_name, 'String') AS tag_name
            select_list.push_back(make_cast(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::TagName), make_intrusive<DataTypeString>()));
            select_list.back()->setAlias(TimeSeriesColumnNames::TagName);
        }
        else if (config.return_columns == ReturnColumns::TagValue)
        {
            /// ifNull(_CAST(tag_value, 'Nullable(String)'), '') AS tag_value
            /// The column can be Nullable or LowCardinality. The cast goes first: `ifNull` on a LowCardinality column
            /// would make a new dictionary for every block.
            auto tag_value = make_cast(
                make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::TagValue), makeNullable(make_intrusive<DataTypeString>()));
            select_list.push_back(makeASTFunction("ifNull", std::move(tag_value), make_intrusive<ASTLiteral>(String{})));
            select_list.back()->setAlias(TimeSeriesColumnNames::TagValue);
        }
        else
        {
            chassert(!columns_read.empty());
            const bool table_has_bucketed_samples = isArray(columns_read.front().type);
            const bool return_arrays = (config.return_columns != ReturnColumns::IDTimestampValue);

            if (table_has_bucketed_samples == return_arrays)
            {
                for (const auto & column : columns_read)
                {
                    /// _CAST(<column>, '<type>') AS <column>
                    /// The cast of `histograms` keeps the names of the tuple elements, which the consumers use (e.g. `h.count_int`).
                    select_list.push_back(make_cast(make_intrusive<ASTIdentifier>(column.name), column.type));
                    select_list.back()->setAlias(column.name);
                }
            }
            else if (table_has_bucketed_samples)
            {
                /// tupleElement(arrayJoin(_CAST(samples, '<type>')) AS __sample, 1) AS timestamp, tupleElement(__sample, 2) AS value
                /// The alias makes the second element read the same unfolded sample instead of unfolding the array again.
                const String sample_alias = "__sample";
                auto sample = makeASTFunction(
                    "arrayJoin", make_cast(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Samples), config.table_samples_type));
                sample->setAlias(sample_alias);

                select_list.push_back(makeASTFunction("tupleElement", std::move(sample), make_intrusive<ASTLiteral>(UInt64{1})));
                select_list.back()->setAlias(TimeSeriesColumnNames::Timestamp);
                select_list.push_back(makeASTFunction("tupleElement", make_intrusive<ASTIdentifier>(sample_alias), make_intrusive<ASTLiteral>(UInt64{2})));
                select_list.back()->setAlias(TimeSeriesColumnNames::Value);
            }
            else
            {
                /// _CAST([(timestamp, value)], '<type>') AS samples
                /// The cast also drops the names of the tuple elements, which `tuple` gives with the setting
                /// `enable_named_columns_in_function_tuple`.
                auto samples = makeASTFunction("array", makeASTFunction("tuple",
                    make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Timestamp), make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Value)));
                select_list.push_back(make_cast(std::move(samples), config.table_samples_type));
                select_list.back()->setAlias(TimeSeriesColumnNames::Samples);
            }

            /// WHERE notEmpty(samples) OR notEmpty(histograms): the conditions of the inner query select the rows of a table with buckets of
            /// samples by `min_time` and `max_time`, so a row can match them without having samples in the requested range; a row with
            /// samples of a read kind in the range is kept. A table storing one sample per row needs no such filter.
            /// A row matching `min_time` and `max_time` has no samples in the range only if the range lies strictly between them,
            /// so only a range shorter than a bucket needs the filter. They cover the samples of every kind, so with one kind read a
            /// longer range can still return a row with an empty array: its samples in the range are all of another kind.
            const auto & range = time_range_to_filter_samples;
            const bool filter_empty_slices = samples_bucket_step_seconds && range.min_time && range.max_time
                && static_cast<Int128>(range.max_time->value) - range.min_time->value < scaleBucketStep(samples_bucket_step_seconds, config.table_timestamp_type);
            if (filter_empty_slices)
            {
                for (const auto & column : columns_read)
                {
                    chassert(isArray(column.type));
                    where_conditions.push_back(makeASTFunction("notEmpty", make_intrusive<ASTIdentifier>(column.name)));
                }
            }
        }

        auto outer_select_query = make_intrusive<ASTSelectQuery>();
        outer_select_query->setExpression(ASTSelectQuery::Expression::SELECT, select_list_exp);

        /// FROM (select_query)
        outer_select_query->setExpression(ASTSelectQuery::Expression::TABLES,
            makeTablesInSelectQuery(make_intrusive<ASTSubquery>(std::move(select_query))));

        if (!where_conditions.empty())
            outer_select_query->setExpression(ASTSelectQuery::Expression::WHERE, makeASTForLogicalOr(std::move(where_conditions)));

        return wrapIntoSelectWithUnionQuery(std::move(outer_select_query));
    }

    /// Makes a mapping from a tag name to a column name.
    std::unordered_map<String, String> makeColumnNameByTagNameMap(const TimeSeriesSettings & storage_settings)
    {
        std::unordered_map<String, String> res;
        const Map & tags_to_columns = storage_settings[TimeSeriesSetting::tags_to_columns];
        for (const auto & tag_name_and_column_name : tags_to_columns)
        {
            const auto & tuple = tag_name_and_column_name.safeGet<Tuple>();
            const auto & tag_name = tuple.at(0).safeGet<String>();
            const auto & column_name = tuple.at(1).safeGet<String>();
            res[tag_name] = column_name;
        }
        return res;
    }

    /// Checks whether the selector can carry a primary-key range on the samples table's `id` column covering the whole metric,
    /// and makes the range condition if it can:
    /// `indexHint(tuple(hash(metric_name), min_S) <= id AND id <= tuple(hash(metric_name), max_S))`.
    /// Used for the tables storing one sample per row (see `TimeSeriesSettings::hasBucketedSamples`); a table with buckets of samples
    /// reads the samples table with the id set only, see readImpl.
    ///
    /// When the selector's matchers select ALL (time-eligible) series of the metric - the dominant shape of dashboard and
    /// recording-rule queries - the large `id IN <set>` condition adds nothing to primary-key index analysis over the range
    /// of the metric (see TimeSeriesIDRange), while costing a generic exclusion search over the set (hundreds of milliseconds per part
    /// per query for tens of thousands of series, single-threaded). The range conditions returned here select the same granules
    /// through the cheap continuous-range path.
    ///
    /// The decision is advisory with respect to correctness: the returned range is a SUPERSET of the resolved id set
    /// (verified over the existing series by the probe below and guaranteed for future inserts by the id generator),
    /// and the `id IN <set>` condition is kept in the WHERE for exact row-level filtering. Any rows a hash collision could add
    /// to the range are still rejected row-by-row.
    ///
    /// Returns nullptr (= emit today's SQL) unless ALL of the following hold:
    /// 1. The matchers select exactly one metric (`metric_id_ranges` has one range).
    /// 2. The samples table physically stores `id` with exactly the type the range is made for.
    /// 3. A probe query on the tags table (and the time ranges table if any) finds NO time-eligible series of the metric that either
    ///    fails the matchers other than the one on `__name__` (the selector does not select the whole metric) or has an id outside
    ///    the range (rows written before an `ALTER ... MODIFY SETTING id_generator`).
    ASTPtr tryMakeWholeMetricIDRangeConditions(
        const std::optional<TimeSeriesIDRanges> & metric_id_ranges,
        const PrometheusQueryTree::MatcherList & matchers,
        const std::unordered_map<String, String> & column_name_by_tag_name,
        const StorageID & samples_table_id,
        const ColumnsDescription & samples_table_columns,
        const StorageID & tags_table_id,
        UInt64 tags_bucket_step_seconds,
        bool end_inclusive_buckets,
        const StorageID & time_ranges_table_id,
        const TableTimeRange & time_range_to_filter_ids,
        const DataTypePtr & table_id_type,
        const DataTypePtr & table_timestamp_type,
        const ContextPtr & context,
        const LoggerPtr & log)
    {
        /// 1. One metric: the range conditions and the probe below are made for the series of one metric.
        if (!metric_id_ranges || (metric_id_ranges->size() != 1))
            return {};
        const TimeSeriesIDRange & metric_id_range = metric_id_ranges->front();

        /// 2. The samples table stores `id` physically with exactly this type: the range conditions
        /// compare the raw column (bypassing the identity-cast alias of the SELECT list).
        auto samples_table_id_column = samples_table_columns.tryGetPhysical(TimeSeriesColumnNames::ID);
        if (!samples_table_id_column || (samples_table_id_column->type->getName() != table_id_type->getName()))
            return {};

        /// 3. The probe: find one time-eligible series of the metric that contradicts the range emission,
        /// i.e. fails the remaining matchers or does not hash into the range.
        ///
        ///     SELECT 1 FROM (
        ///         SELECT id FROM tags_table [LEFT JOIN <time ranges> USING (id)]
        ///         WHERE <__name__ matcher> AND <time range filter>
        ///           AND (NOT (<other matchers>) OR tupleElement(id, 1) != <first_component>))
        ///     LIMIT 1
        ///
        /// The time range filter is the same as in the tags subquery (see applyTimeRangeFilterToSelectIDsQuery); it keeps the series
        /// with ids outside the range, so they are found whatever their time ranges are. The merge join streams the tables,
        /// so the reading stops at the first row found.
        ///
        /// One such series means the id set is not the whole metric's primary-key range: fall back.
        /// No such series means every series the tags subquery can select lies in the range. The probe result cannot be raced
        /// into incorrectness: series inserted after the probe get their ids from the current (canonical) generator, so they stay
        /// inside the range, and the `id IN <set>` condition keeps doing the exact row-level filtering either way.
        {
            PrometheusQueryTree::MatcherList name_matcher_only;
            ASTs other_matcher_conditions;
            for (const auto & matcher : matchers)
            {
                /// The range exists, so there is exactly one matcher selecting the metric by name: an equality or a regex of one literal.
                if ((matcher.label_name == TimeSeriesTagNames::MetricName)
                    && ((matcher.matcher_type == PrometheusQueryTree::MatcherType::EQ) || (matcher.matcher_type == PrometheusQueryTree::MatcherType::RE)))
                    name_matcher_only.push_back(matcher);
                else
                    other_matcher_conditions.push_back(matcherToAST(matcher, column_name_by_tag_name));
            }

            ASTPtr counterexample = makeIDOutOfRangeCondition(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID), metric_id_range);
            if (!other_matcher_conditions.empty())
            {
                counterexample = makeASTForLogicalOr(
                    {makeASTFunction("not", makeASTForLogicalAnd(std::move(other_matcher_conditions))), std::move(counterexample)});
            }

            ASTPtr probe_where = makeASTForLogicalAnd(
                {makeWhereFilterForTagsTable(
                     makeMatchersConditions(name_matcher_only, column_name_by_tag_name), time_range_to_filter_ids, tags_bucket_step_seconds,
                     end_inclusive_buckets, time_ranges_table_id, table_timestamp_type),
                 std::move(counterexample)});

            /// SELECT id FROM tags_table WHERE <probe_where>
            auto probe_select_ids = make_intrusive<ASTSelectQuery>();
            {
                auto select_list_exp = make_intrusive<ASTExpressionList>();
                select_list_exp->children.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
                probe_select_ids->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_list_exp));
                probe_select_ids->setExpression(ASTSelectQuery::Expression::TABLES, makeTablesInSelectQuery(make_intrusive<ASTTableIdentifier>(tags_table_id)));
                probe_select_ids->setExpression(ASTSelectQuery::Expression::WHERE, std::move(probe_where));
            }
            applyTimeRangeFilterToSelectIDsQuery(*probe_select_ids, time_range_to_filter_ids, time_ranges_table_id, metric_id_ranges, table_timestamp_type);

            /// SELECT 1 FROM (<probe_select_ids>) LIMIT 1
            auto probe_select = make_intrusive<ASTSelectQuery>();
            {
                auto select_list_exp = make_intrusive<ASTExpressionList>();
                select_list_exp->children.push_back(make_intrusive<ASTLiteral>(UInt64{1}));
                probe_select->setExpression(ASTSelectQuery::Expression::SELECT, std::move(select_list_exp));
                probe_select->setExpression(
                    ASTSelectQuery::Expression::TABLES,
                    makeTablesInSelectQuery(make_intrusive<ASTSubquery>(wrapIntoSelectWithUnionQuery(std::move(probe_select_ids)))));
                probe_select->setExpression(ASTSelectQuery::Expression::LIMIT_LENGTH, make_intrusive<ASTLiteral>(UInt64{1}));
            }

            ASTPtr probe_query = wrapIntoSelectWithUnionQuery(std::move(probe_select));

            LOG_DEBUG(log, "Probing whether selector matches the whole metric {}: {}", quoteString(metric_id_range.metric_name), probe_query->formatForLogging());

            try
            {
                InterpreterSelectQueryAnalyzer interpreter(probe_query, context, SelectQueryOptions{});
                auto io = interpreter.execute();
                PullingPipelineExecutor executor(io.pipeline);
                Block block;
                while (executor.pull(block))
                {
                    if (block.rows() > 0)
                        return {};
                }
            }
            catch (...)
            {
                /// The probe only chooses between two emissions with identical results; an error
                /// here must not fail a query that works without this optimization (and an error
                /// the main query would also hit, e.g. a missing access right on the tags table,
                /// still surfaces when the main query runs the tags subquery).
                LOG_DEBUG(log, "Keeping the id set condition for index analysis: the whole-metric probe failed with {}", getCurrentExceptionMessage(false));
                return {};
            }
        }

        /// The range conditions on the raw `id` column of the samples table, qualified so that they resolve to the table column
        /// and not to the same-named alias of the SELECT list. Wrapped in `indexHint` so the range reaches index analysis but is not
        /// evaluated per row: the `id IN <set>` condition the caller keeps is the exact filter, and on this path every id of that set
        /// is inside the range (that is what the probe establishes).
        ASTPtr qualified_id = make_intrusive<ASTIdentifier>(std::vector<String>{samples_table_id.database_name, samples_table_id.table_name, TimeSeriesColumnNames::ID});
        return makeASTFunction("indexHint", makeIDInRangeCondition(qualified_id, metric_id_range));
    }
}


void StorageTimeSeriesSelector::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & /* storage_snapshot */,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /* processed_stage */,
    size_t /* max_block_size */,
    size_t /* num_streams */)
{
    auto time_series_storage = storagePtrToTimeSeries(DatabaseCatalog::instance().getTable(config.time_series_storage_id, context));
    checkTimeSeriesVersionSupportedByPromQL(*time_series_storage);
    auto time_series_settings = time_series_storage->getStorageSettings();

    if (config.selectors.empty())
    {
        /// No selectors match no time series. Nothing is read - an uninitialized query plan reads from an empty source.
        LOG_DEBUG(log, "No selectors are specified: returning nothing");
        return;
    }

    /// 'id_tags', 'tag_name' and 'tag_value' return the tags of the time series, so only the tags table is read;
    /// otherwise the tags table gives the identifiers of the time series to read their samples.
    const bool needs_samples_table = needsSamplesTable(config.return_columns);

    /// Prefer the recent samples table when the whole range fits in its TTL window: it's a much smaller copy of the recent samples.
    auto samples_table_kind = ViewTarget::Samples;

    /// The step of the buckets of the table being read (the samples table and the recent samples table have their own steps),
    /// zero for a table storing one sample per row (see `TimeSeriesSettings::hasBucketedSamples`).
    UInt64 samples_bucket_step_seconds = 0;
    if (time_series_settings->hasBucketedSamples())
        samples_bucket_step_seconds = (*time_series_settings)[TimeSeriesSetting::samples_bucket_step_seconds];
    const auto recent_samples_ttl_seconds = (*time_series_settings)[TimeSeriesSetting::recent_samples_ttl_seconds].value;
    if (needs_samples_table && recent_samples_ttl_seconds && context->getSettingsRef()[Setting::time_series_prefer_recent_samples_table])
    {
        /// If the start of the range is within the TTL, the whole range is: the recent samples table keeps everything after that.
        if (isWithinRecentSamplesTTL(recent_samples_ttl_seconds, std::time(nullptr),
                                     config.min_time.value_or(timeSeriesMinRepresentableTime(config.table_timestamp_type)), config.time_scale)
            && time_series_storage->tryGetTargetTable(ViewTarget::RecentSamples, context))
        {
            samples_table_kind = ViewTarget::RecentSamples;
            if (time_series_settings->hasBucketedSamples())
                samples_bucket_step_seconds = (*time_series_settings)[TimeSeriesSetting::recent_samples_bucket_step_seconds];
            LOG_DEBUG(log, "Selector {} time range [{}, {}] fits in the recent samples TTL window: reading from the recent samples table",
                      toStringForLog(config.selectors), toStringForLog(config.min_time), toStringForLog(config.max_time));
        }
    }

    auto samples_table_id = time_series_storage->getTargetTableID(samples_table_kind, context);
    auto tags_table_id = time_series_storage->getTargetTableID(ViewTarget::Tags, context);

    /// Not `column_names`: the row filter checks the read arrays, and the rows must not depend on the requested columns, which the
    /// analyzer prunes, e.g. to the first column of a subquery for `SELECT count() FROM (SELECT id, samples FROM timeSeriesSelector(...))`.
    const auto columns_to_read = getSamplesColumnsToRead(config, samples_bucket_step_seconds != 0);

    auto column_name_by_tag_name = makeColumnNameByTagNameMap(*time_series_settings);

    /// The samples are compared with the bounds at the scale of the table, so the index of the samples table is used as is.
    const auto table_time_range = makeTableTimeRange(config.table_timestamp_type, config.min_time, config.max_time, config.time_scale);
    if (table_time_range.containsNoTimestamps())
    {
        /// No timestamp of the table is in the time range. Nothing is read - an uninitialized query plan reads from an empty source.
        LOG_DEBUG(log, "Selector {} time range [{}, {}] contains no timestamp of the table: returning no samples",
                  toStringForLog(config.selectors), toStringForLog(config.min_time), toStringForLog(config.max_time));
        return;
    }
    const TableTimeRange time_range_to_filter_samples = table_time_range;

    const StorageID time_ranges_table_id = time_series_storage->hasTarget(ViewTarget::TimeRanges)
        ? time_series_storage->getTargetTableID(ViewTarget::TimeRanges, context)
        : StorageID::createEmpty();
    const TableTimeRange time_range_to_filter_ids = getTimeRangeToFilterIDs(table_time_range, time_ranges_table_id, *time_series_settings);

    auto samples_table = time_series_storage->getTargetTable(samples_table_kind, context);
    auto samples_table_metadata = samples_table->getInMemoryMetadataPtr(context, false);
    auto tags_table_metadata = time_series_storage->getTargetTable(ViewTarget::Tags, context)->getInMemoryMetadataPtr(context, false);

    auto modified_context = Context::createCopy(context);
    /// The generated query names resolved tables: they are read as written.
    modified_context->setAllowCompoundTableIdentifierQualification(false);
    ContextPtr interpreter_context = modified_context;
    applySettingsForSelectFromTagsTable(*modified_context);

    /// The thresholds for a concurrent read are lowered for the samples; a query reading only the tags keeps the defaults.
    if (needs_samples_table)
    {
        if (!context->getSettingsRef().isChanged("merge_tree_min_bytes_for_concurrent_read"))
            modified_context->setSetting("merge_tree_min_bytes_for_concurrent_read", UInt64{4 * 1024 * 1024});

        if (!context->getSettingsRef().isChanged("merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem"))
            modified_context->setSetting("merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem", UInt64{4 * 1024 * 1024});

        /// A row of a table with buckets of samples contains many samples, so the threshold in rows for a concurrent read
        /// is disabled: otherwise the default threshold in rows (163840) would dominate the threshold in bytes.
        if (samples_bucket_step_seconds && !context->getSettingsRef().isChanged("merge_tree_min_rows_for_concurrent_read"))
            modified_context->setSetting("merge_tree_min_rows_for_concurrent_read", UInt64{0});
    }

    const auto metric_id_ranges = tryGetIDRangesOfSelectors(
        config.selectors, getIDGenerator(*time_series_settings, tags_table_metadata->getColumns(), config.table_id_type), config.table_id_type);

    const UInt64 tags_bucket_step_seconds = getTagsBucketStepSeconds(*time_series_settings);
    const bool end_inclusive_buckets = time_series_settings->hasEndInclusiveBuckets();

    /// The columns read from the tags table: `id` to read the samples of the time series or to return it with their tags,
    /// the columns holding the tags for 'id_tags', the names of the tags for 'tag_name', the values of one tag for 'tag_value'.
    const bool select_id = needs_samples_table || (config.return_columns == ReturnColumns::IDTags);
    const bool select_all_tags = (config.return_columns == ReturnColumns::IDTags);
    const bool select_tag_names = (config.return_columns == ReturnColumns::TagName);
    const bool select_tag_values = (config.return_columns == ReturnColumns::TagValue);
    /// Whether the query reading the tags table removes the repeated rows: 'id_tags' returns one row per time series,
    /// 'tag_name' and 'tag_value' return each name or value once.
    const bool distinct_from_tags_table = !needs_samples_table;
    const bool tags_table_supports_subcolumns = time_series_storage->getTargetTable(ViewTarget::Tags, context)->supportsSubcolumns();

    /// Reads the tags table in small tasks, with up to `max_threads` streams, unless the time ranges table is joined
    /// (see applyTimeRangeFilterToSelectIDsQuery). It helps the queries doing much work per row: the matchers and
    /// `timeSeriesStoreTags` when the samples are read, and the arrays of names for 'tag_name'.
    SettingsChanges tags_table_settings;
    const bool joins_time_ranges_table = time_ranges_table_id && !time_range_to_filter_ids.containsAllTimestamps();
    if ((needs_samples_table || select_tag_names) && !joins_time_ranges_table
        && !context->getSettingsRef().isChanged("merge_tree_min_read_task_size"))
        tags_table_settings.emplace_back("merge_tree_min_read_task_size", Field{UInt64{1}});

    /// For 'id_tags' the tags are made and registered by the final SELECT, after the rows of a time series are reduced to one
    /// (see convertToReturnColumns).
    ASTPtr select_query = makeSelectQueryFromTagsTable(
        tags_table_id, select_id, /* store_tags_in_context = */ needs_samples_table && config.store_tags_in_context, config.stored_tags,
        select_all_tags, select_tag_names, select_tag_values, config.tag_name, distinct_from_tags_table,
        config.selectors, time_range_to_filter_ids, column_name_by_tag_name, tags_table_supports_subcolumns,
        tags_bucket_step_seconds, end_inclusive_buckets, time_ranges_table_id, metric_id_ranges, config.table_timestamp_type,
        tags_table_settings);

    if (needs_samples_table)
    {
        /// A table storing one sample per row (see `TimeSeriesSettings::hasBucketedSamples`) can read the samples table by a primary-key
        /// range of the whole metric instead of the id set, if a probe of the tags table shows that the selector matches the whole metric
        /// (see tryMakeWholeMetricIDRangeConditions). A table with buckets of samples reads the samples table with the id set only:
        /// the set is used by the primary-key index analysis too, which is cheap with the few rows of such a table, and the set selects
        /// the granules of the selected series only, while the probe would cost a query per selector.
        /// The probe is made for one selector, so several selectors read the samples table with the id set too.
        ASTPtr whole_metric_id_range_condition;
        if (!time_series_settings->hasBucketedSamples() && (config.selectors.size() == 1))
        {
            whole_metric_id_range_condition = tryMakeWholeMetricIDRangeConditions(
                metric_id_ranges,
                getMatchers(config.selectors.front()),
                column_name_by_tag_name,
                samples_table_id,
                samples_table_metadata->getColumns(),
                tags_table_id,
                tags_bucket_step_seconds,
                end_inclusive_buckets,
                time_ranges_table_id,
                time_range_to_filter_ids,
                config.table_id_type,
                config.table_timestamp_type,
                interpreter_context,
                log);
        }

        if (whole_metric_id_range_condition)
        {
            /// The `id IN <tags subquery>` condition stays in the WHERE for exact row-level filtering,
            /// but its set is excluded from the primary-key index analysis: `KeyCondition` would run an expensive
            /// exclusion search with the whole set, while the range conditions select the same granules cheaply.
            modified_context->setSetting("use_index_for_in_with_subqueries_max_values", UInt64{1});
            LOG_DEBUG(log, "Selector {} matches the whole metric: adding a primary-key range on id and excluding the id set from index analysis",
                      toStringForLog(config.selectors));
        }

        /// The recent samples table has many small parts, where a read step per condition costs more than it saves.
        const bool filter_in_prewhere = (samples_table_kind == ViewTarget::RecentSamples) && samples_bucket_step_seconds
            && (time_range_to_filter_samples.min_time || time_range_to_filter_samples.max_time)
            && !context->getSettingsRef().isChanged("optimize_move_to_prewhere") && samples_table->supportsPrewhere();

        select_query = makeSelectQueryFromSamplesTable(
            samples_table_id,
            columns_to_read,
            std::move(select_query),
            time_range_to_filter_samples,
            samples_bucket_step_seconds,
            end_inclusive_buckets,
            std::move(whole_metric_id_range_condition),
            config.table_timestamp_type,
            filter_in_prewhere);
    }

    select_query = convertToReturnColumns(
        std::move(select_query), config, column_name_by_tag_name, columns_to_read, time_range_to_filter_samples, samples_bucket_step_seconds);

    LOG_DEBUG(log, "Building SQL for selector: {}", toStringForLog(config.selectors));
    LOG_DEBUG(log, "Will execute query:\n{}", select_query->formatForLogging());

    auto options = SelectQueryOptions(QueryProcessingStage::Complete, 0, false, query_info.settings_limit_offset_done);

    InterpreterSelectQueryAnalyzer interpreter(select_query, interpreter_context, options, column_names);
    interpreter.addStorageLimits(*query_info.storage_limits);
    query_plan = std::move(interpreter).extractQueryPlan();
}

}
