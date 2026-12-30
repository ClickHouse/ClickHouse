#include <Storages/StoragePrometheusQuery.h>

#include <Access/Common/AccessFlags.h>
#include <Common/logger_useful.h>
#include <Columns/IColumn.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesDecimal.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/Context.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Core/ConstantValue.h>
#include <Interpreters/convertColumnToType.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTIdentifier.h>
#include <Storages/TimeSeries/parseTimeSeriesTypes.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/Converter.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/checkTimeSeriesVersion.h>
#include <Storages/TimeSeries/getPromQLResultTimestampType.h>
#include <Storages/TimeSeries/resolvePrometheusQueryTarget.h>
#include <Storages/TimeSeries/splitTimeSeriesType.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
}

namespace Setting
{
    extern const SettingsBool enable_materialized_cte;
    extern const SettingsBool promql_push_down_label_matchers;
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

}

StoragePrometheusQuery::Configuration StoragePrometheusQuery::getConfiguration(ASTs & args, const ContextPtr & context, bool over_range)
{
    std::string_view function_name = over_range ? "prometheusQueryRange" : "prometheusQuery";
    size_t min_num_args = 3 + over_range * 2;
    size_t max_num_args = 4 + over_range * 2;

    if ((args.size() < min_num_args) || (args.size() > max_num_args))
    {
        std::string_view expected_args = over_range ? "[database, ] time_series_table, promql_query, start_time, end_time, step"
                                                    : "[database, ] time_series_table, promql_query, evaluation_time";
        throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                        "Table function '{}' requires {}..{} arguments: {}([database, ] time_series_table, promql_query, {})",
                        function_name, min_num_args, max_num_args, function_name, expected_args);
    }

    size_t argument_index = 0;

    StorageID time_series_storage_id = StorageID::createEmpty();

    if (args.size() == min_num_args)
    {
        /// prometheusQuery( [my_db.]my_time_series_table, ... )
        if (const auto * id = args[argument_index]->as<ASTIdentifier>())
        {
            if (auto table_id = id->createTable())
            {
                time_series_storage_id = table_id->getTableId();
                ++argument_index;
            }
        }
    }

    if (time_series_storage_id.empty())
    {
        if (args.size() == min_num_args)
        {
            /// prometheusQuery( '[my_db.]my_time_series_table', ... )
            auto table_name = getStringConstArgument(args[argument_index], context, "table_name");
            ++argument_index;
            auto qualified_name = QualifiedTableName::tryParseFromString(table_name).value_or(QualifiedTableName{.database = {}, .table = table_name});
            time_series_storage_id.database_name = qualified_name.database;
            time_series_storage_id.table_name = qualified_name.table;
        }
        else
        {
            /// prometheusQuery( 'mydb', 'my_time_series_table', ... )
            time_series_storage_id.database_name = getStringConstArgument(args[argument_index], context, "database_name");
            ++argument_index;
            time_series_storage_id.table_name = getStringConstArgument(args[argument_index], context, "table_name");
            ++argument_index;
        }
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

    /// A Distributed table declares the same outer samples column as its shard-local TimeSeries tables.
    auto time_series_metadata = time_series_storage->getInMemoryMetadataPtr(context, false);
    UInt64 time_series_version = outerSamplesVersion(*time_series_storage, *time_series_metadata);
    auto table_timestamp_type = splitTimeSeriesType(
        time_series_metadata->columns.get(TimeSeriesColumnNames::getOuterSamples(time_series_version)).type).first;

    UInt32 time_scale = getPromQLResultTimestampScale(table_timestamp_type);

    PrometheusQueryTree promql_query{getStringConstArgument(args[argument_index], context, "promql_query"), time_scale};
    ++argument_index;

    PrometheusQueryEvaluationMode mode = {};
    DateTime64 start_time;
    DateTime64 end_time;
    Decimal64 step;
    DataTypes time_parameter_types;  /// The types of the timestamp parameters: they can specify the time zone of the results.

    if (over_range)
    {
        const auto start_time_value = evaluateConstantExpressionAsColumn(args[argument_index], context);
        ++argument_index;
        const auto end_time_value = evaluateConstantExpressionAsColumn(args[argument_index], context);
        ++argument_index;
        const auto step_value = evaluateConstantExpressionAsColumn(args[argument_index], context);
        ++argument_index;

        mode = PrometheusQueryEvaluationMode::QUERY_RANGE;
        start_time = parseTimeSeriesTimestamp(resolveActiveAlternative(start_time_value), time_scale);
        end_time = parseTimeSeriesTimestamp(resolveActiveAlternative(end_time_value), time_scale);
        step = parseTimeSeriesDuration(resolveActiveAlternative(step_value), time_scale);
        time_parameter_types = {start_time_value.getType(), end_time_value.getType()};
    }
    else
    {
        const auto time_value = evaluateConstantExpressionAsColumn(args[argument_index], context);
        ++argument_index;

        mode = PrometheusQueryEvaluationMode::QUERY;
        start_time = parseTimeSeriesTimestamp(resolveActiveAlternative(time_value), time_scale);
        end_time = start_time;
        step = 0;
        time_parameter_types = {time_value.getType()};
    }

    chassert(argument_index == args.size());

    Configuration config;
    config.promql_query = std::make_shared<PrometheusQueryTree>(std::move(promql_query));
    auto & evaluation_settings = config.evaluation_settings;
    evaluation_settings.time_series_storage_id = std::move(time_series_storage_id);
    evaluation_settings.distributed = std::move(distributed_target);
    evaluation_settings.time_series_version = time_series_version;
    evaluation_settings.time_zone = getPromQLResultTimeZone(table_timestamp_type, time_parameter_types);
    evaluation_settings.table_timestamp_type = std::move(table_timestamp_type);
    evaluation_settings.time_scale = time_scale;
    evaluation_settings.mode = mode;
    evaluation_settings.start_time = start_time;
    evaluation_settings.end_time = end_time;
    evaluation_settings.step = step;
    return config;
}

StoragePrometheusQuery::StoragePrometheusQuery(
    const StorageID & table_id_,
    const ColumnsDescription & columns_,
    const Configuration & config_)
    : StorageWithCommonVirtualColumns{table_id_}
    , config(config_)
    , log(getLogger("StoragePrometheusQuery"))
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StoragePrometheusQuery::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}

void StoragePrometheusQuery::applySettingsForPrometheusQuery(Context & context)
{
    if (!context.getSettingsRef()[Setting::enable_materialized_cte].changed)
        context.setSetting("enable_materialized_cte", true);

    context.setSetting("empty_result_for_aggregation_by_empty_set", false);

    /// The generated subqueries share per-query state, such as the group numbers of `timeSeriesTagsToGroup`,
    /// so a cached result of one of them is wrong in another query.
    context.setSetting("query_cache_for_subqueries", false);

    /// The column `histogram` of an instant vector over a table storing native histograms has a `Nullable(Tuple)` type (see
    /// getResultColumns), which `CAST` rejects without the setting.
    context.setSetting("enable_nullable_tuple_type", true);
}


void StoragePrometheusQuery::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & /* storage_snapshot */,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /* processed_stage */,
    size_t /* max_block_size */,
    size_t /* num_streams */)
{
    auto time_series_storage = DatabaseCatalog::instance().getTable(config.evaluation_settings.time_series_storage_id, context);
    auto evaluation_settings = config.evaluation_settings;
    /// Resolved again: a table created AS this function is read later, and by another user.
    evaluation_settings.distributed = resolvePrometheusQueryTarget(*time_series_storage, context);
    if (evaluation_settings.distributed)
        checkPrometheusQueryDistributedRead(time_series_storage->getStorageID(), context);
    else
        checkTimeSeriesVersionSupportedByPromQL(*storagePtrToTimeSeries(time_series_storage));

    LOG_DEBUG(log, "Building SQL to evaluate promql: {}", *config.promql_query);
    evaluation_settings.push_down_label_matchers = context->getSettingsRef()[Setting::promql_push_down_label_matchers];
    PrometheusQueryToSQL::Converter converter{config.promql_query, evaluation_settings};
    ASTPtr select_query = converter.getSQL();

    LOG_DEBUG(log, "Will execute query:\n{}", select_query->formatForLogging());
    auto options = SelectQueryOptions(QueryProcessingStage::Complete, 0, false, query_info.settings_limit_offset_done);

    /// Isolate the settings required by generated PromQL from the outer query.
    auto query_context = Context::createCopy(context);
    applySettingsForPrometheusQuery(*query_context);
    /// The shards get the query text, as a serialized plan would resolve the shard-local table here.
    if (evaluation_settings.distributed)
        query_context->setSetting("serialize_query_plan", false);

    InterpreterSelectQueryAnalyzer interpreter(select_query, query_context, options, column_names);
    interpreter.addStorageLimits(*query_info.storage_limits);
    query_plan = std::move(interpreter).extractQueryPlan();
}

}
