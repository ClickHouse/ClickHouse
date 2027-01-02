#include <Storages/StorageTimeSeriesSelector.h>

#include <Access/Common/AccessFlags.h>
#include <Common/Exception.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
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
#include <Parsers/ExpressionListParsers.h>
#include <Storages/TimeSeries/parseTimeSeriesTypes.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Parsers/makeASTForLogicalFunction.h>
#include <Parsers/parseQuery.h>
#include <unordered_set>
#include <Processors/Executors/PullingPipelineExecutor.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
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
    extern const SettingsMap additional_table_filters;
    extern const SettingsUInt64 max_parser_backtracks;
    extern const SettingsUInt64 max_parser_depth;
    extern const SettingsUInt64 max_query_size;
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

/// Parses the value of the argument `return_columns` of the table function, the names of the returned columns:
/// 'samples', 'histograms', 'samples_and_histograms', 'timestamp_and_value' or 'tags'.
StorageTimeSeriesSelector::Configuration::ReturnColumns parseReturnColumns(std::string_view str, std::string_view function_name)
{
    if (str == "samples")
        return StorageTimeSeriesSelector::Configuration::ReturnColumns::Samples;
    if (str == "histograms")
        return StorageTimeSeriesSelector::Configuration::ReturnColumns::Histograms;
    if (str == "samples_and_histograms")
        return StorageTimeSeriesSelector::Configuration::ReturnColumns::SamplesAndHistograms;
    if (str == "timestamp_and_value")
        return StorageTimeSeriesSelector::Configuration::ReturnColumns::TimestampAndValue;
    if (str == "tags")
        return StorageTimeSeriesSelector::Configuration::ReturnColumns::Tags;
    throw Exception(ErrorCodes::BAD_ARGUMENTS,
        "Table function '{}' requires the argument 'return_columns' to be 'samples', 'histograms', 'samples_and_histograms', "
        "'timestamp_and_value' or 'tags', got {}",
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

/// Formats a bound of a time range for the log: an absent bound is unlimited.
String timeBoundForLog(const std::optional<DateTime64> & bound)
{
    return bound ? fmt::format("{}", Field{*bound}) : "unlimited";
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
    /// `max_time`, `return_columns`, `store_tags_in_context`. The positional arguments get the names of their positions,
    /// so the values of the arguments are read by name only.
    static constexpr std::array<std::string_view, 7> argument_names
        = {"database", "table", "selector", "min_time", "max_time", "return_columns", "store_tags_in_context"};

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

    PrometheusQueryTree selector{getStringConstArgument(selector_arg, context, "selector")};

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

    /// The argument `return_columns` names the returned columns (see `Configuration::ReturnColumns`), 'tags' by default.
    using ReturnColumns = Configuration::ReturnColumns;
    ReturnColumns return_columns = ReturnColumns::Tags;
    String return_columns_str = "tags";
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

    Configuration config;
    config.time_series_storage_id = std::move(time_series_storage_id);
    config.table_id_type = std::move(table_id_type);
    config.table_timestamp_type = std::move(table_timestamp_type);
    config.table_value_type = std::move(table_value_type);
    config.table_samples_type = make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(DataTypes{config.table_timestamp_type, config.table_value_type}));
    if (time_series_storage->getStorageSettings()->hasHistogramsInSamples())
        config.table_histograms_type = TimeSeriesHistogramsColumns::makeHistogramsArrayType(config.table_timestamp_type);
    else if ((return_columns == Configuration::ReturnColumns::Histograms)
             || (return_columns == Configuration::ReturnColumns::SamplesAndHistograms))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "Table function '{}' with the argument 'return_columns' = {} requires a TimeSeries table storing native histogram samples "
            "(`version` at least {}), but the table {} has version {}",
            function_name, quoteString(return_columns_str), TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS,
            config.time_series_storage_id.getNameForLogs(), time_series_storage->getVersion());
    config.return_columns = return_columns;
    config.selector = std::move(selector);
    config.time_scale = parameters_scale;
    config.min_time = min_time;
    config.max_time = max_time;
    config.store_tags_in_context = store_tags_in_context;
    return config;
}

StorageTimeSeriesSelector::StorageTimeSeriesSelector(
    const StorageID & table_id_, const ColumnsDescription & columns_, const Configuration & config_)
    : StorageWithCommonVirtualColumns{table_id_}
    , config(config_)
    , log(getLogger("StorageTimeSeriesSelector"))
{
    const auto * node = config.selector.getRoot();
    if (!node || (node->node_type != PrometheusQueryTree::NodeType::InstantSelector))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{} is not an instant selector", quoteString(config.selector.toString()));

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
    /// The join is a merge join over both tables read in the order of `id` (see StorageTimeSeriesSelector::applySettingsForSelectIDsQuery):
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

    /// Makes the WHERE clause of a query selecting identifiers from the tags table.
    /// The conditions on the time range are added only if the tags table stores it itself: as the columns `min_time` and `max_time`
    /// (tables of earlier versions), or as a row per time bucket (then `tags_bucket_step_seconds` is the step of the buckets, otherwise zero).
    /// Otherwise the time range filter is applied by applyTimeRangeFilterToSelectIDsQuery.
    /// The bounds of `time_range_to_filter_ids` must have the scale of `table_timestamp_type`.
    ASTPtr makeWhereFilterForTagsTable(
        const PrometheusQueryTree::MatcherList & matchers,
        const TableTimeRange & time_range_to_filter_ids,
        const std::unordered_map<String, String> & column_name_by_tag_name,
        UInt64 tags_bucket_step_seconds,
        bool end_inclusive_buckets,
        const StorageID & time_ranges_table_id,
        const DataTypePtr & table_timestamp_type)
    {
        ASTs asts;
        for (const auto & matcher : matchers)
            asts.push_back(matcherToAST(matcher, column_name_by_tag_name));

        if (asts.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Instant selector without matchers is not allowed");

        if (tags_bucket_step_seconds)
            insertAtEnd(asts, makeBucketConditions(time_range_to_filter_ids, tags_bucket_step_seconds, end_inclusive_buckets, table_timestamp_type));
        else if (!time_ranges_table_id)
            insertAtEnd(asts, makeTimeRangeConditions(time_range_to_filter_ids, table_timestamp_type));

        return makeASTForLogicalAnd(std::move(asts));
    }

    /// Whether the filter uses no columns of the source table but `metric_name` and `tags`, which the tags table has too.
    bool usesOnlyTagsTableColumns(const IAST & ast)
    {
        if (ast.as<ASTSubquery>() || ast.as<ASTSelectWithUnionQuery>())
            return false;
        if (const auto * identifier = ast.as<ASTIdentifier>())
            return identifier->name() == TimeSeriesColumnNames::MetricName || identifier->name() == TimeSeriesColumnNames::Tags;
        for (const auto & child : ast.children)
            if (!usesOnlyTagsTableColumns(*child))
                return false;
        return true;
    }

    /// Whether the condition reads any column of the samples table, so it can decide per bucket.
    /// Lambda parameters are not free references.
    bool referencesSamplesColumns(const IAST & ast)
    {
        static const std::unordered_set<String> samples_columns = {
            TimeSeriesColumnNames::ID, TimeSeriesColumnNames::Samples, TimeSeriesColumnNames::Histograms,
            TimeSeriesColumnNames::Bucket, TimeSeriesColumnNames::MinTime, TimeSeriesColumnNames::MaxTime};
        auto check = [&](auto && self, const IAST & node, const std::unordered_set<String> & bound) -> bool
        {
            if (const auto * identifier = node.as<ASTIdentifier>())
            {
                if (bound.contains(identifier->name()))
                    return false;
                return samples_columns.contains(identifier->name())
                    || (identifier->compound() && samples_columns.contains(identifier->name_parts.front()));
            }
            if (const auto * lambda_function = node.as<ASTFunction>(); lambda_function && lambda_function->name == "lambda" && lambda_function->arguments && lambda_function->arguments->children.size() == 2)
            {
                std::unordered_set<String> nested = bound;
                auto collect_parameters = [&](auto && self_collect, const IAST & parameter_list) -> void
                {
                    if (const auto * identifier = parameter_list.as<ASTIdentifier>())
                        nested.insert(identifier->name());
                    for (const auto & child : parameter_list.children)
                        self_collect(self_collect, *child);
                };
                collect_parameters(collect_parameters, *lambda_function->arguments->children[0]);
                return self(self, *lambda_function->arguments->children[1], nested);
            }
            for (const auto & child : node.children)
                if (self(self, *child, bound))
                    return true;
            return false;
        };
        return check(check, ast, {});
    }

    /// Whether the condition reads only columns available when the samples table is joined with the tags table.
    /// Lambda parameters are not free references.
    bool usesOnlySamplesOrTagsColumns(const IAST & ast, const std::unordered_set<String> & tag_column_names)
    {
        static const std::unordered_set<String> samples_columns = {
            TimeSeriesColumnNames::ID, TimeSeriesColumnNames::Samples, TimeSeriesColumnNames::Histograms,
            TimeSeriesColumnNames::Bucket, TimeSeriesColumnNames::MinTime, TimeSeriesColumnNames::MaxTime};
        auto check = [&](auto && self, const IAST & node, const std::unordered_set<String> & bound) -> bool
        {
            if (const auto * identifier = node.as<ASTIdentifier>())
            {
                if (bound.contains(identifier->name()))
                    return true;
                const String & name = identifier->name();
                return samples_columns.contains(name) || name == TimeSeriesColumnNames::MetricName || name == TimeSeriesColumnNames::Tags
                    || tag_column_names.contains(name)
                    || (identifier->compound() && (samples_columns.contains(identifier->name_parts.front())
                        || identifier->name_parts.front() == TimeSeriesColumnNames::Tags || tag_column_names.contains(identifier->name_parts.front())));
            }
            if (const auto * lambda_function = node.as<ASTFunction>(); lambda_function && lambda_function->name == "lambda" && lambda_function->arguments && lambda_function->arguments->children.size() == 2)
            {
                std::unordered_set<String> nested = bound;
                auto collect_parameters = [&](auto && self_collect, const IAST & parameter_list) -> void
                {
                    if (const auto * identifier = parameter_list.as<ASTIdentifier>())
                        nested.insert(identifier->name());
                    for (const auto & child : parameter_list.children)
                        self_collect(self_collect, *child);
                };
                collect_parameters(collect_parameters, *lambda_function->arguments->children[0]);
                return self(self, *lambda_function->arguments->children[1], nested);
            }
            for (const auto & child : node.children)
                if (!self(self, *child, bound))
                    return false;
            return true;
        };
        return check(check, ast, {});
    }

    /// Whether the condition reads `tags` or `metric_name`, so the per-bucket query must join the tags table.
    /// Lambda parameters are not free references.
    bool referencesTagsColumns(const IAST & ast)
    {
        auto check = [&](auto && self, const IAST & node, const std::unordered_set<String> & bound) -> bool
        {
            if (const auto * identifier = node.as<ASTIdentifier>())
                return !bound.contains(identifier->name())
                    && (identifier->name() == TimeSeriesColumnNames::Tags || identifier->name() == TimeSeriesColumnNames::MetricName);
            if (const auto * lambda_function = node.as<ASTFunction>(); lambda_function && lambda_function->name == "lambda" && lambda_function->arguments && lambda_function->arguments->children.size() == 2)
            {
                std::unordered_set<String> nested = bound;
                auto collect_parameters = [&](auto && self_collect, const IAST & parameter_list) -> void
                {
                    if (const auto * identifier = parameter_list.as<ASTIdentifier>())
                        nested.insert(identifier->name());
                    for (const auto & child : parameter_list.children)
                        self_collect(self_collect, *child);
                };
                collect_parameters(collect_parameters, *lambda_function->arguments->children[0]);
                return self(self, *lambda_function->arguments->children[1], nested);
            }
            for (const auto & child : node.children)
                if (self(self, *child, bound))
                    return true;
            return false;
        };
        return check(check, ast, {});
    }

    /// Replaces the identifiers `tags` with `outer_tags`.
    void replaceTagsIdentifiers(ASTPtr & ast, const ASTPtr & outer_tags)
    {
        if (const auto * identifier = ast->as<ASTIdentifier>(); identifier && identifier->name() == TimeSeriesColumnNames::Tags)
        {
            ast = outer_tags->clone();
            return;
        }
        for (auto & child : ast->children)
            replaceTagsIdentifiers(child, outer_tags);
    }

    /// Makes `<outer_tags> IN (SELECT tags FROM <source table>)`. The read of the source table applies its row policy and
    /// its `additional_table_filters` entries like any `SELECT` from it does.
    ASTPtr makeInSourceTableCondition(const StorageID & source_table_id, ASTPtr outer_tags)
    {
        auto select_query = make_intrusive<ASTSelectQuery>();

        auto select_list_exp = make_intrusive<ASTExpressionList>();
        select_list_exp->children.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Tags));
        select_query->setExpression(ASTSelectQuery::Expression::SELECT, select_list_exp);

        auto table_exp = make_intrusive<ASTTableExpression>();
        table_exp->database_and_table_name = make_intrusive<ASTTableIdentifier>(source_table_id);
        table_exp->children.emplace_back(table_exp->database_and_table_name);
        auto table = make_intrusive<ASTTablesInSelectQueryElement>();
        table->table_expression = table_exp;
        auto tables = make_intrusive<ASTTablesInSelectQuery>();
        tables->children.push_back(table);
        select_query->setExpression(ASTSelectQuery::Expression::TABLES, tables);

        auto subquery = make_intrusive<ASTSubquery>(wrapIntoSelectWithUnionQuery(select_query));
        return makeASTFunction("in", std::move(outer_tags), std::move(subquery));
    }

    /// Makes `SELECT id, bucket FROM <samples_table> [JOIN <tags_table>] WHERE <conditions>`: the buckets
    /// satisfying per-bucket source-table filters, evaluated on the raw bucket before any slicing.
    ASTPtr makePerBucketSourceQuery(
        const StorageID & samples_table_id,
        const StorageID & tags_table_id,
        const std::unordered_map<String, String> & column_name_by_tag_name,
        ASTs conditions)
    {
        auto select_query = make_intrusive<ASTSelectQuery>();
        auto select_list_exp = make_intrusive<ASTExpressionList>();
        select_list_exp->children.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
        select_list_exp->children.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Bucket));
        select_query->setExpression(ASTSelectQuery::Expression::SELECT, select_list_exp);
        select_query->setExpression(ASTSelectQuery::Expression::TABLES, makeTablesInSelectQuery(make_intrusive<ASTTableIdentifier>(samples_table_id)));

        const bool needs_tags = std::any_of(conditions.begin(), conditions.end(), [](const ASTPtr & condition) { return referencesTagsColumns(*condition); });
        if (needs_tags)
        {
            /// One row per series, so each bucket joins at most one tags row.
            auto tags_select = make_intrusive<ASTSelectQuery>();
            auto tags_list = make_intrusive<ASTExpressionList>();
            tags_list->children.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
            tags_list->children.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Tags));
            tags_list->children.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::MetricName));
            for (const auto & [tag_name, column_name] : column_name_by_tag_name)
                tags_list->children.push_back(make_intrusive<ASTIdentifier>(column_name));
            tags_select->setExpression(ASTSelectQuery::Expression::SELECT, tags_list);
            tags_select->setExpression(ASTSelectQuery::Expression::TABLES, makeTablesInSelectQuery(make_intrusive<ASTTableIdentifier>(tags_table_id)));
            auto limit_by_list = make_intrusive<ASTExpressionList>();
            limit_by_list->children.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
            tags_select->setExpression(ASTSelectQuery::Expression::LIMIT_BY_LENGTH, make_intrusive<ASTLiteral>(UInt64{1}));
            tags_select->setExpression(ASTSelectQuery::Expression::LIMIT_BY, std::move(limit_by_list));

            auto table_join = make_intrusive<ASTTableJoin>();
            table_join->kind = JoinKind::Inner;
            table_join->strictness = JoinStrictness::Any;
            table_join->using_expression_list = make_intrusive<ASTExpressionList>();
            table_join->using_expression_list->children.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
            table_join->children.push_back(table_join->using_expression_list);

            auto table_exp = make_intrusive<ASTTableExpression>();
            table_exp->subquery = make_intrusive<ASTSubquery>(wrapIntoSelectWithUnionQuery(std::move(tags_select)));
            table_exp->subquery->setAlias("source_tags");
            table_exp->children.push_back(table_exp->subquery);

            auto element = make_intrusive<ASTTablesInSelectQueryElement>();
            element->table_expression = table_exp;
            element->table_join = table_join;
            element->children.push_back(element->table_expression);
            element->children.push_back(element->table_join);
            select_query->tables()->children.push_back(std::move(element));

            ASTs outer_tags_args;
            outer_tags_args.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Tags));
            outer_tags_args.push_back(make_intrusive<ASTLiteral>(TimeSeriesTagNames::MetricName));
            outer_tags_args.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::MetricName));
            for (const auto & [tag_name, column_name] : column_name_by_tag_name)
            {
                outer_tags_args.push_back(make_intrusive<ASTLiteral>(tag_name));
                outer_tags_args.push_back(make_intrusive<ASTIdentifier>(column_name));
            }
            auto outer_tags = makeASTFunction("timeSeriesTagsToMap", std::move(outer_tags_args));
            for (auto & condition : conditions)
                replaceTagsIdentifiers(condition, outer_tags);
        }

        select_query->setExpression(ASTSelectQuery::Expression::WHERE, makeASTForLogicalAnd(std::move(conditions)));
        return wrapIntoSelectWithUnionQuery(std::move(select_query));
    }

    /// Makes `SELECT id FROM (<per-bucket query>)`: the ids with a bucket satisfying a per-bucket source-table filter.
    ASTPtr makeSelectIDsFromPerBucketQuery(const ASTPtr & per_bucket_query)
    {
        auto select_query = make_intrusive<ASTSelectQuery>();
        auto select_list_exp = make_intrusive<ASTExpressionList>();
        select_list_exp->children.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
        select_query->setExpression(ASTSelectQuery::Expression::SELECT, select_list_exp);

        auto table_exp = make_intrusive<ASTTableExpression>();
        table_exp->subquery = make_intrusive<ASTSubquery>(per_bucket_query->clone());
        table_exp->children.push_back(table_exp->subquery);

        auto element = make_intrusive<ASTTablesInSelectQueryElement>();
        element->table_expression = table_exp;
        element->children.push_back(element->table_expression);

        auto tables = make_intrusive<ASTTablesInSelectQuery>();
        tables->children.push_back(std::move(element));
        select_query->setExpression(ASTSelectQuery::Expression::TABLES, std::move(tables));

        return wrapIntoSelectWithUnionQuery(std::move(select_query));
    }

    /// Makes `id IN (SELECT id FROM (<per-bucket query>))`.
    ASTPtr makePerBucketExistenceCondition(const ASTPtr & per_bucket_query)
    {
        return makeASTFunction(
            "in", make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID),
            make_intrusive<ASTSubquery>(makeSelectIDsFromPerBucketQuery(per_bucket_query)));
    }

    /// Splits a condition into its top-level `and` conjuncts, so a compound row policy is classified per conjunct
    /// instead of as one condition that fits no group.
    void flattenAndConditions(ASTs & out, ASTPtr condition)
    {
        if (auto * function = condition->as<ASTFunction>(); function && function->name == "and" && function->arguments)
        {
            for (auto & child : function->arguments->children)
                flattenAndConditions(out, std::move(child));
            return;
        }
        out.push_back(std::move(condition));
    }

    /// The source table's row policy and its `additional_table_filters` entries, split by where they can be applied:
    /// `tags` to the tags table read, `per_bucket` per bucket against the samples table (joining the tags table
    /// when the filter mixes tags and samples), and the rest as an existence check on the source table's `tags`
    /// (see `makeInSourceTableCondition`). The selector reads the source table's target tables directly, so
    /// without these the series hidden from the user stay readable through it.
    struct SourceTableFilters
    {
        ASTPtr tags; /// Applied to the tags table read.
        ASTPtr per_bucket; /// Inner `SELECT id, bucket` of buckets satisfying the per-bucket filters.
    };

    SourceTableFilters makeSourceTableFilter(
        const StorageID & source_table_id,
        const StorageTimeSeries & source_storage,
        const std::unordered_map<String, String> & column_name_by_tag_name,
        const StorageID & samples_table_id,
        const StorageID & tags_table_id,
        const ContextPtr & context)
    {
        ASTs conditions;

        auto row_policy_filter = getRowPolicyFilterForStorage(source_storage, context);
        if (row_policy_filter && !row_policy_filter->isAlwaysTrue())
        {
            if (context->hasQueryContext())
            {
                for (const auto & row_policy : row_policy_filter->policies)
                    context->getQueryContext()->addUsedRowPolicy(row_policy->getFullName().toString());
            }
            conditions.push_back(row_policy_filter->expression->clone());
        }

        /// Mirrors the planner's parseAdditionalFilterConditionForTable, which matches the entry by the table being read
        /// (the selector function here), so the source table's entries are matched separately.
        auto parse_filter = [&context](const String & filter)
        {
            ParserExpression parser;
            const auto & settings = context->getSettingsRef();
            return parseQuery(
                parser,
                filter.data(),
                filter.data() + filter.size(),
                "additional filter",
                settings[Setting::max_query_size],
                settings[Setting::max_parser_depth],
                settings[Setting::max_parser_backtracks]);
        };

        const Map & additional_table_filters = context->getSettingsRef()[Setting::additional_table_filters];
        for (const auto & additional_filter : additional_table_filters)
        {
            const auto & tuple = additional_filter.safeGet<Tuple>();
            const auto & table = tuple.at(0).safeGet<String>();
            const auto & filter = tuple.at(1).safeGet<String>();
            if ((table == source_table_id.getTableName() && context->getCurrentDatabase() == source_table_id.getDatabaseName())
                || table == source_table_id.getDatabaseName() + '.' + source_table_id.getTableName())
                conditions.push_back(parse_filter(filter));
        }

        if (conditions.empty())
            return {};

        ASTs flat_conditions;
        for (auto & condition : conditions)
            flattenAndConditions(flat_conditions, std::move(condition));
        conditions = std::move(flat_conditions);

        /// A table before MIN_WITH_BUCKETED_SAMPLES stores one sample per row in `timestamp`/`value` and has no `samples`
        /// column in the samples table, so a filter over it decides by the id alone (see `makeInSourceTableCondition`).
        const bool has_bucketed_samples = source_storage.getStorageSettings()->hasBucketedSamples();

        ASTs tags_only;
        ASTs per_bucket_conditions;
        ASTs other;
        std::unordered_set<String> tag_column_names;
        for (const auto & [tag_name, column_name] : column_name_by_tag_name)
            tag_column_names.insert(column_name);
        for (auto & condition : conditions)
        {
            if (usesOnlyTagsTableColumns(*condition))
                tags_only.push_back(std::move(condition));
            else if (has_bucketed_samples && referencesSamplesColumns(*condition)
                && usesOnlySamplesOrTagsColumns(*condition, tag_column_names))
                per_bucket_conditions.push_back(std::move(condition));
            else
                other.push_back(std::move(condition));
        }

        SourceTableFilters result;
        if (!tags_only.empty() || !other.empty())
        {
            ASTs outer_tags_args;
            outer_tags_args.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Tags));
            outer_tags_args.push_back(make_intrusive<ASTLiteral>(TimeSeriesTagNames::MetricName));
            outer_tags_args.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::MetricName));
            for (const auto & [tag_name, column_name] : column_name_by_tag_name)
            {
                outer_tags_args.push_back(make_intrusive<ASTLiteral>(tag_name));
                outer_tags_args.push_back(make_intrusive<ASTIdentifier>(column_name));
            }
            auto outer_tags = makeASTFunction("timeSeriesTagsToMap", std::move(outer_tags_args));

            if (!tags_only.empty())
            {
                auto filter = makeASTForLogicalAnd(std::move(tags_only));
                replaceTagsIdentifiers(filter, outer_tags);
                result.tags = std::move(filter);
            }
            if (!other.empty())
            {
                /// A filter over columns of neither the tags nor the samples table (`type`, ...) decides by the id
                /// alone: it is the same for every bucket of a series.
                auto in_condition = makeInSourceTableCondition(source_table_id, outer_tags->clone());
                result.tags = result.tags ? makeASTForLogicalAnd({std::move(result.tags), std::move(in_condition)}) : std::move(in_condition);
            }
        }
        if (!per_bucket_conditions.empty())
            result.per_bucket = makePerBucketSourceQuery(samples_table_id, tags_table_id, column_name_by_tag_name, std::move(per_bucket_conditions));
        return result;
    }

    /// Makes `SELECT id FROM null('id <type>')`: a query returning no ids, with the result type of `makeSelectQueryFromTagsTable`.
    ASTPtr makeSelectNoIDsQuery(const DataTypePtr & table_id_type)
    {
        auto select_query = make_intrusive<ASTSelectQuery>();

        auto select_list_exp = make_intrusive<ASTExpressionList>();
        select_list_exp->children.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
        select_query->setExpression(ASTSelectQuery::Expression::SELECT, select_list_exp);

        auto table_exp = make_intrusive<ASTTableExpression>();
        table_exp->table_function = makeASTFunction("null", make_intrusive<ASTLiteral>(fmt::format("{} {}", TimeSeriesColumnNames::ID, table_id_type->getName())));
        table_exp->children.emplace_back(table_exp->table_function);
        auto table = make_intrusive<ASTTablesInSelectQueryElement>();
        table->table_expression = table_exp;
        auto tables = make_intrusive<ASTTablesInSelectQuery>();
        tables->children.push_back(table);
        select_query->setExpression(ASTSelectQuery::Expression::TABLES, tables);

        return wrapIntoSelectWithUnionQuery(select_query);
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

    /// Makes the query selecting the time series matching `matchers` and the time range from the tags table:
    ///
    /// SELECT id [, tags, metric_name, <tag_column>, ...]
    /// FROM tags_table
    /// WHERE <filter>
    /// [LIMIT 1 BY id]
    ///
    /// With `store_tags_in_context` the query selects `timeSeriesStoreTags(id, tags, '__name__', metric_name, ...)`
    /// instead of `id`: the function returns `id` and registers the tags of the time series for `timeSeriesIdToTags`.
    /// With `return_tags` the query also returns the columns holding the tags of a time series (see makeTagsArguments),
    /// and one row per time series: the tags table can have several rows of a time series (a row per time bucket,
    /// or the rows which aren't merged yet), and `LIMIT 1 BY id` keeps one of them. The tags are made from these columns
    /// after that (see convertToReturnColumns), so they're made once per time series.
    ASTPtr makeSelectQueryFromTagsTable(
        const StorageID & tags_table_id,
        const PrometheusQueryTree::MatcherList & matchers,
        const TableTimeRange & time_range_to_filter_ids,
        const std::unordered_map<String, String> & column_name_by_tag_name,
        UInt64 tags_bucket_step_seconds,
        bool end_inclusive_buckets,
        const StorageID & time_ranges_table_id,
        const std::optional<TimeSeriesIDRanges> & metric_id_ranges,
        const DataTypePtr & table_timestamp_type,
        bool store_tags_in_context,
        bool return_tags,
        const ASTPtr & source_table_filter = nullptr)
    {
        auto select_query = make_intrusive<ASTSelectQuery>();

        {
            auto select_list_exp = make_intrusive<ASTExpressionList>();
            auto & select_list = select_list_exp->children;

            if (store_tags_in_context)
            {
                ASTs store_tags_args = makeTagsArguments(column_name_by_tag_name);
                store_tags_args.insert(store_tags_args.begin(), make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
                select_list.push_back(makeASTFunction("timeSeriesStoreTags", std::move(store_tags_args)));
            }
            else
            {
                select_list.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
            }

            if (return_tags)
            {
                select_list.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Tags));
                select_list.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::MetricName));
                for (const auto & [tag_name, column_name] : column_name_by_tag_name)
                    select_list.push_back(make_intrusive<ASTIdentifier>(column_name));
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

        /// WHERE <filter> [AND <source table filter>]
        {
            auto where_filter = makeWhereFilterForTagsTable(
                matchers, time_range_to_filter_ids, column_name_by_tag_name, tags_bucket_step_seconds, end_inclusive_buckets,
                time_ranges_table_id, table_timestamp_type);
            if (source_table_filter)
                where_filter = makeASTForLogicalAnd({std::move(where_filter), source_table_filter});
            select_query->setExpression(ASTSelectQuery::Expression::WHERE, std::move(where_filter));
        }

        /// If there is a time ranges table: LEFT JOIN it and keep the time series with a matching time range (see addTimeRangesTableJoin).
        applyTimeRangeFilterToSelectIDsQuery(*select_query, time_range_to_filter_ids, time_ranges_table_id, metric_id_ranges, table_timestamp_type);

        /// LIMIT 1 BY id
        if (return_tags)
        {
            auto limit_by_list = make_intrusive<ASTExpressionList>();
            limit_by_list->children.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
            select_query->setExpression(ASTSelectQuery::Expression::LIMIT_BY_LENGTH, make_intrusive<ASTLiteral>(UInt64{1}));
            select_query->setExpression(ASTSelectQuery::Expression::LIMIT_BY, std::move(limit_by_list));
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
        using ReturnColumns = StorageTimeSeriesSelector::Configuration::ReturnColumns;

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
            /// 'timestamp_and_value' unfolds the arrays of float samples (see convertToReturnColumns).
            case ReturnColumns::Samples:
            case ReturnColumns::TimestampAndValue:
                return {samples};
            case ReturnColumns::Histograms:
                return {histograms};
            case ReturnColumns::SamplesAndHistograms:
                return {samples, histograms};
            /// 'tags' reads no samples (see readImpl).
            case ReturnColumns::Tags:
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
                                           const ASTPtr & samples_filter = nullptr)
    {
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
        {
            auto where_filter = makeWhereFilterForSamplesTable(
                select_query_from_tags_table, time_range_to_filter_samples, samples_bucket_step_seconds, end_inclusive_buckets,
                std::move(whole_metric_id_range_condition), table_timestamp_type);
            if (samples_filter)
                where_filter = makeASTForLogicalAnd({std::move(where_filter), samples_filter});
            select_query->setExpression(ASTSelectQuery::Expression::WHERE, std::move(where_filter));
        }

        return wrapIntoSelectWithUnionQuery(std::move(select_query));
    }

    /// Wraps the query reading the tags table (for 'tags') or the samples table into the final SELECT, which returns the columns
    /// named by `config.return_columns` with the data types declared by this storage:
    ///
    /// SELECT _CAST(id, '<id type>') AS id, <columns>
    /// FROM (select_query)
    /// [WHERE notEmpty(samples) [OR notEmpty(histograms)]]
    ///
    /// The inner query reads the columns with the physical types of the table (e.g. the timestamps can have another timezone),
    /// which keeps its WHERE conditions on the bare primary key columns. The internal `_CAST` returns exactly the specified type
    /// and is free when the type already matches.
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
        using ReturnColumns = StorageTimeSeriesSelector::Configuration::ReturnColumns;

        auto make_cast = [](ASTPtr expression, const DataTypePtr & type)
        {
            return makeASTFunction("_CAST", std::move(expression), make_intrusive<ASTLiteral>(type->getName()));
        };

        auto select_list_exp = make_intrusive<ASTExpressionList>();
        auto & select_list = select_list_exp->children;
        ASTs where_conditions;

        ASTPtr id = make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID);

        /// timeSeriesStoreTags(id, tags, '__name__', metric_name, ...)
        /// The function returns `id` and registers the tags of the time series, once per time series.
        /// `tags` here is the map made below, or the column of the tags table with the setting `prefer_column_name_to_alias`,
        /// so the metric name and the tag columns are passed too.
        if ((config.return_columns == ReturnColumns::Tags) && config.store_tags_in_context)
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

        if (config.return_columns == ReturnColumns::Tags)
        {
            /// timeSeriesTagsToMap(tags, '__name__', metric_name, ...) AS tags
            /// The map is sorted by tag name, so it's the same for the same time series on any server.
            select_list.push_back(makeASTFunction("timeSeriesTagsToMap", makeTagsArguments(column_name_by_tag_name)));
            select_list.back()->setAlias(TimeSeriesColumnNames::Tags);
        }
        else
        {
            chassert(!columns_read.empty());
            const bool table_has_bucketed_samples = isArray(columns_read.front().type);
            const bool return_arrays = (config.return_columns != ReturnColumns::TimestampAndValue);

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
                     name_matcher_only, time_range_to_filter_ids, column_name_by_tag_name, tags_bucket_step_seconds, end_inclusive_buckets,
                     time_ranges_table_id, table_timestamp_type),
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


void StorageTimeSeriesSelector::applySettingsForSelectIDsQuery(Context & context)
{
    /// The time ranges table is joined by a merge join over both tables read in the order of `id` (see addTimeRangesTableJoin):
    /// a hash join would put the whole time ranges table of the metric into a hash table first,
    /// and reading out of order would sort both tables before the first row of the result.
    context.setSetting("join_algorithm", String{"full_sorting_merge"});
    context.setSetting("optimize_read_in_order", true);
    /// The legacy setting turns `LEFT ANY JOIN` into `RIGHT_ANY`, which the merge join cannot run.
    context.setSetting("any_join_distinct_right_table_keys", false);
}


ASTPtr StorageTimeSeriesSelector::makeSelectIDsQuery(
    const StorageTimeSeries & time_series_storage,
    const StorageID & tags_table_id,
    const TimeSeriesSettings & time_series_settings,
    const DataTypePtr & table_timestamp_type,
    const DataTypePtr & table_id_type,
    const PrometheusQueryTree::MatcherList & matchers,
    const std::optional<DateTime64> & min_time,
    const std::optional<DateTime64> & max_time,
    UInt32 time_scale,
    const ContextPtr & context)
{
    /// The query reads the target tables directly.
    context->checkAccess(AccessType::SELECT, time_series_storage.getStorageID());

    /// If the time range contains no timestamp of the table, no series can have samples in it: the tags table isn't read.
    const StorageID time_ranges_table_id = time_series_storage.hasTarget(ViewTarget::TimeRanges)
        ? time_series_storage.getTargetTableID(ViewTarget::TimeRanges, context)
        : StorageID::createEmpty();
    const auto time_range_to_filter_ids = getTimeRangeToFilterIDs(
        makeTableTimeRange(table_timestamp_type, min_time, max_time, time_scale), time_ranges_table_id, time_series_settings);
    ASTPtr select_query;
    if (time_range_to_filter_ids.containsNoTimestamps())
    {
        select_query = makeSelectNoIDsQuery(table_id_type);
    }
    else
    {
        auto tags_table_metadata = time_series_storage.getTargetTable(ViewTarget::Tags, context)->getInMemoryMetadataPtr(context, false);
        const auto metric_id_ranges = tryGetTimeSeriesIDRanges(
            matchers, getIDGenerator(time_series_settings, tags_table_metadata->getColumns(), table_id_type), table_id_type);
        const auto column_name_by_tag_name = makeColumnNameByTagNameMap(time_series_settings);
        auto source_filters = makeSourceTableFilter(
            time_series_storage.getStorageID(), time_series_storage, column_name_by_tag_name,
            time_series_storage.getTargetTableID(ViewTarget::Samples, context), tags_table_id, context);
        if (source_filters.per_bucket)
        {
            /// Keep only the ids with a bucket satisfying the per-bucket source-table filter.
            auto existence = makePerBucketExistenceCondition(source_filters.per_bucket);
            source_filters.tags = source_filters.tags
                ? makeASTForLogicalAnd({std::move(source_filters.tags), std::move(existence)})
                : std::move(existence);
        }
        select_query = makeSelectQueryFromTagsTable(
            tags_table_id, matchers, time_range_to_filter_ids, column_name_by_tag_name,
            getTagsBucketStepSeconds(time_series_settings), time_series_settings.hasEndInclusiveBuckets(), time_ranges_table_id,
            metric_id_ranges, table_timestamp_type, /* store_tags_in_context = */ true, /* return_tags = */ false,
            source_filters.tags);
    }

    /// Alias the returned expression (`timeSeriesStoreTags(...)`, which returns `id`) so callers can reference the column by a fixed name.
    const auto & select_with_union = typeid_cast<const ASTSelectWithUnionQuery &>(*select_query);
    auto & select = typeid_cast<ASTSelectQuery &>(*select_with_union.list_of_selects->children.at(0));
    select.select()->children.at(0)->setAlias("series_id");

    return select_query;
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
    /// Checked on every read: the configuration needs only SHOW COLUMNS, and a table created AS this function is read later by other users.
    context->checkAccess(AccessType::SELECT, config.time_series_storage_id);
    auto time_series_storage = storagePtrToTimeSeries(DatabaseCatalog::instance().getTable(config.time_series_storage_id, context));
    checkTimeSeriesVersionSupportedByPromQL(*time_series_storage);
    auto time_series_settings = time_series_storage->getStorageSettings();

    const auto & matchers = typeid_cast<const PrometheusQueryTree::InstantSelector &>(*config.selector.getRoot()).matchers;

    /// 'tags' returns the tags of the time series, so only the tags table is read; otherwise the tags table gives
    /// the identifiers of the time series to read their samples.
    const bool return_tags = (config.return_columns == Configuration::ReturnColumns::Tags);

    /// Per-bucket source-table filters are evaluated against the samples table's bucketing, so they
    /// disable the recent samples table, whose buckets differ.
    auto column_name_by_tag_name = makeColumnNameByTagNameMap(*time_series_settings);
    auto source_filters = makeSourceTableFilter(
        config.time_series_storage_id, *time_series_storage, column_name_by_tag_name,
        time_series_storage->getTargetTableID(ViewTarget::Samples, context),
        time_series_storage->getTargetTableID(ViewTarget::Tags, context), context);

    /// Prefer the recent samples table when the whole range fits in its TTL window: it's a much smaller copy of the recent samples.
    auto samples_table_kind = ViewTarget::Samples;

    /// The step of the buckets of the table being read (the samples table and the recent samples table have their own steps),
    /// zero for a table storing one sample per row (see `TimeSeriesSettings::hasBucketedSamples`).
    UInt64 samples_bucket_step_seconds = 0;
    if (time_series_settings->hasBucketedSamples())
        samples_bucket_step_seconds = (*time_series_settings)[TimeSeriesSetting::samples_bucket_step_seconds];
    const auto recent_samples_ttl_seconds = (*time_series_settings)[TimeSeriesSetting::recent_samples_ttl_seconds].value;
    if (!return_tags && !source_filters.per_bucket && recent_samples_ttl_seconds && context->getSettingsRef()[Setting::time_series_prefer_recent_samples_table])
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
                      quoteString(config.selector.toString()), timeBoundForLog(config.min_time), timeBoundForLog(config.max_time));
        }
    }

    auto samples_table_id = time_series_storage->getTargetTableID(samples_table_kind, context);
    auto tags_table_id = time_series_storage->getTargetTableID(ViewTarget::Tags, context);

    /// Not `column_names`: the row filter checks the read arrays, and the rows must not depend on the requested columns, which the
    /// analyzer prunes, e.g. to the first column of a subquery for `SELECT count() FROM (SELECT id, samples FROM timeSeriesSelector(...))`.
    const auto columns_to_read = getSamplesColumnsToRead(config, samples_bucket_step_seconds != 0);

    /// The samples are compared with the bounds at the scale of the table, so the index of the samples table is used as is.
    const auto table_time_range = makeTableTimeRange(config.table_timestamp_type, config.min_time, config.max_time, config.time_scale);
    if (table_time_range.containsNoTimestamps())
    {
        /// No timestamp of the table is in the time range. Nothing is read - an uninitialized query plan reads from an empty source.
        LOG_DEBUG(log, "Selector {} time range [{}, {}] contains no timestamp of the table: returning no samples",
                  quoteString(config.selector.toString()), timeBoundForLog(config.min_time), timeBoundForLog(config.max_time));
        return;
    }
    const TableTimeRange time_range_to_filter_samples = table_time_range;

    const StorageID time_ranges_table_id = time_series_storage->hasTarget(ViewTarget::TimeRanges)
        ? time_series_storage->getTargetTableID(ViewTarget::TimeRanges, context)
        : StorageID::createEmpty();
    const TableTimeRange time_range_to_filter_ids = getTimeRangeToFilterIDs(table_time_range, time_ranges_table_id, *time_series_settings);

    auto samples_table_metadata = time_series_storage->getTargetTable(samples_table_kind, context)->getInMemoryMetadataPtr(context, false);
    auto tags_table_metadata = time_series_storage->getTargetTable(ViewTarget::Tags, context)->getInMemoryMetadataPtr(context, false);

    auto modified_context = Context::createCopy(context);
    /// The generated query names resolved tables: they are read as written.
    modified_context->setAllowCompoundTableIdentifierQualification(false);
    ContextPtr interpreter_context = modified_context;
    applySettingsForSelectIDsQuery(*modified_context);

    if (!context->getSettingsRef().isChanged("merge_tree_min_bytes_for_concurrent_read"))
        modified_context->setSetting("merge_tree_min_bytes_for_concurrent_read", UInt64{4 * 1024 * 1024});

    if (!context->getSettingsRef().isChanged("merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem"))
        modified_context->setSetting("merge_tree_min_bytes_for_concurrent_read_for_remote_filesystem", UInt64{4 * 1024 * 1024});

    /// A row of a table with buckets of samples contains many samples, so the threshold in rows for a concurrent read
    /// is disabled: otherwise the default threshold in rows (163840) would dominate the threshold in bytes.
    if (samples_bucket_step_seconds && !context->getSettingsRef().isChanged("merge_tree_min_rows_for_concurrent_read"))
        modified_context->setSetting("merge_tree_min_rows_for_concurrent_read", UInt64{0});

    const auto metric_id_ranges = tryGetTimeSeriesIDRanges(
        matchers, getIDGenerator(*time_series_settings, tags_table_metadata->getColumns(), config.table_id_type), config.table_id_type);

    const UInt64 tags_bucket_step_seconds = getTagsBucketStepSeconds(*time_series_settings);
    const bool end_inclusive_buckets = time_series_settings->hasEndInclusiveBuckets();

    if (return_tags && source_filters.per_bucket)
    {
        /// The tags-only read has no samples read to apply the per-bucket filter to: keep only the ids with a
        /// bucket satisfying it (like the series ID query of the Prometheus HTTP endpoints does).
        auto existence = makePerBucketExistenceCondition(source_filters.per_bucket);
        source_filters.tags = source_filters.tags
            ? makeASTForLogicalAnd({std::move(source_filters.tags), std::move(existence)})
            : std::move(existence);
    }

    /// For 'tags' the tags are made and registered by the final SELECT, after the rows of a time series are reduced to one
    /// (see convertToReturnColumns).
    ASTPtr select_query = makeSelectQueryFromTagsTable(
        tags_table_id, matchers, time_range_to_filter_ids, column_name_by_tag_name, tags_bucket_step_seconds, end_inclusive_buckets,
        time_ranges_table_id, metric_id_ranges, config.table_timestamp_type,
        /* store_tags_in_context = */ !return_tags && config.store_tags_in_context, /* return_tags = */ return_tags,
        source_filters.tags);

    /// Lets the tags table be read with up to `max_threads` streams unless the time ranges table is joined. The matchers are
    /// calculated in these streams, and `timeSeriesStoreTags` too when the samples are read with `store_tags_in_context`.
    if (!context->getSettingsRef().isChanged("merge_tree_min_read_task_size"))
    {
        const auto & tags_select_with_union = typeid_cast<const ASTSelectWithUnionQuery &>(*select_query);
        auto & tags_select = typeid_cast<ASTSelectQuery &>(*tags_select_with_union.list_of_selects->children.at(0));
        if (tags_select.tables()->children.size() == 1)
        {
            auto settings = make_intrusive<ASTSetQuery>();
            settings->is_standalone = false;
            settings->changes.emplace_back("merge_tree_min_read_task_size", Field{UInt64{1}});
            tags_select.setExpression(ASTSelectQuery::Expression::SETTINGS, std::move(settings));
        }
    }

    if (!return_tags)
    {
        /// A table storing one sample per row (see `TimeSeriesSettings::hasBucketedSamples`) can read the samples table by a primary-key
        /// range of the whole metric instead of the id set, if a probe of the tags table shows that the selector matches the whole metric
        /// (see tryMakeWholeMetricIDRangeConditions). A table with buckets of samples reads the samples table with the id set only:
        /// the set is used by the primary-key index analysis too, which is cheap with the few rows of such a table, and the set selects
        /// the granules of the selected series only, while the probe would cost a query per selector.
        ASTPtr whole_metric_id_range_condition;
        if (!time_series_settings->hasBucketedSamples())
        {
            whole_metric_id_range_condition = tryMakeWholeMetricIDRangeConditions(
                metric_id_ranges,
                matchers,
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
                      quoteString(config.selector.toString()));
        }

        ASTPtr samples_filter;
        if (source_filters.per_bucket)
        {
            /// Keep only the buckets satisfying the per-bucket source-table filters, evaluated on the raw bucket.
            ASTs tuple_args;
            tuple_args.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID));
            tuple_args.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Bucket));
            samples_filter = makeASTFunction(
                "in", makeASTFunction("tuple", std::move(tuple_args)),
                make_intrusive<ASTSubquery>(source_filters.per_bucket->clone()));
        }

        select_query = makeSelectQueryFromSamplesTable(
            samples_table_id,
            columns_to_read,
            std::move(select_query),
            time_range_to_filter_samples,
            samples_bucket_step_seconds,
            end_inclusive_buckets,
            std::move(whole_metric_id_range_condition),
            config.table_timestamp_type,
            samples_filter);
    }

    select_query = convertToReturnColumns(
        std::move(select_query), config, column_name_by_tag_name, columns_to_read, time_range_to_filter_samples, samples_bucket_step_seconds);

    LOG_DEBUG(log, "Building SQL for selector: {}", config.selector.toString());
    LOG_DEBUG(log, "Will execute query:\n{}", select_query->formatForLogging());

    auto options = SelectQueryOptions(QueryProcessingStage::Complete, 0, false, query_info.settings_limit_offset_done);

    InterpreterSelectQueryAnalyzer interpreter(select_query, interpreter_context, options, column_names);
    interpreter.addStorageLimits(*query_info.storage_limits);
    query_plan = std::move(interpreter).extractQueryPlan();
}

}
