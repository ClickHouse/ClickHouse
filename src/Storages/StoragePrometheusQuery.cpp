#include <Storages/StoragePrometheusQuery.h>

#include <Access/Common/AccessFlags.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>
#include <Columns/IColumn.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesDecimal.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/Context.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Core/ConstantValue.h>
#include <Interpreters/convertColumnToType.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Parsers/ASTIdentifier.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/TimeSeriesRollupSteps.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/Converter.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRangeGetter.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/buildMissingRangesQuery.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/buildRollupScalarActions.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/tryExtractRollup.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesRollupCacheLookup.h>
#include <Storages/TimeSeries/checkTimeSeriesVersion.h>
#include <Storages/TimeSeries/getPromQLResultTimestampType.h>
#include <Storages/TimeSeries/parseTimeSeriesTypes.h>
#include <Storages/TimeSeries/splitTimeSeriesType.h>


namespace ProfileEvents
{
    extern const Event TimeSeriesRollupCacheScalarQueries;
}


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
    extern const SettingsUInt64 preferred_block_size_bytes;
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

    auto time_series_storage = storagePtrToTimeSeries(DatabaseCatalog::instance().getTable(time_series_storage_id, context));
    checkTimeSeriesVersionSupportedByPromQL(*time_series_storage);
    UInt64 time_series_version = time_series_storage->getVersion();
    auto time_series_metadata = time_series_storage->getInMemoryMetadataPtr(context, false);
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
    auto virtuals = createVirtuals();
    const auto & evaluation = config.evaluation_settings;
    const auto * root = config.promql_query->getRoot();
    if (evaluation.time_series_version >= TimeSeriesVersion::MIN_WITH_BUCKETED_TAGS
        && evaluation.mode == PrometheusQueryEvaluationMode::QUERY_RANGE && evaluation.step && root
        && PrometheusQueryToSQL::tryMatchRollup(*root, *evaluation.step))
    {
        virtuals.addEphemeral(
            TimeSeriesColumnNames::RollupGrid,
            make_intrusive<DataTypeArray>(make_intrusive<DataTypeNullable>(make_intrusive<DataTypeFloat64>())),
            "Rollup values at evaluation steps, with NULL for missing points", VirtualsMaterializationPlace::Reader);
    }
    storage_metadata.setVirtuals(std::move(virtuals));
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

    /// The column `histogram` of an instant vector over a table storing native histograms has a `Nullable(Tuple)` type (see
    /// getResultColumns), which `CAST` rejects without the setting.
    context.setSetting("enable_nullable_tuple_type", true);
}


void StoragePrometheusQuery::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr context,
    QueryProcessingStage::Enum /* processed_stage */,
    size_t max_block_size,
    size_t /* num_streams */)
{
    auto time_series_storage = storagePtrToTimeSeries(DatabaseCatalog::instance().getTable(config.evaluation_settings.time_series_storage_id, context));
    checkTimeSeriesVersionSupportedByPromQL(*time_series_storage);

    LOG_DEBUG(log, "Building SQL to evaluate promql: {}", *config.promql_query);
    auto evaluation_settings = config.evaluation_settings;
    evaluation_settings.push_down_label_matchers = context->getSettingsRef()[Setting::promql_push_down_label_matchers];
    auto query_context = Context::createCopy(context);
    applySettingsForPrometheusQuery(*query_context);

    auto build_read_plan = [&](const ASTPtr & select_query, const Names & columns)
    {
        LOG_DEBUG(log, "Will execute query:\n{}", select_query->formatForLogging());
        auto options = SelectQueryOptions(QueryProcessingStage::Complete, 0, false, query_info.settings_limit_offset_done);
        InterpreterSelectQueryAnalyzer interpreter(select_query, query_context, options, columns);
        interpreter.addStorageLimits(*query_info.storage_limits);
        query_plan = std::move(interpreter).extractQueryPlan();
    };

    const auto storage_settings = time_series_storage->getStorageSettings();
    const auto cutoff = TimeSeriesRollupCache::getCutoff(*storage_settings, context, evaluation_settings.time_scale);
    const bool needs_grid = std::ranges::contains(column_names, TimeSeriesColumnNames::RollupGrid);
    const bool mixed_grid = needs_grid && std::ranges::any_of(column_names, [](const String & name)
    {
        return name != TimeSeriesColumnNames::RollupGrid && name != TimeSeriesColumnNames::Tags;
    });
    auto try_build_rollup_plan = [&]
    {
        if (!cutoff || mixed_grid || query_info.mayStopReadingEarly())
            return false;
        const auto expression = PrometheusQueryToSQL::tryExtractRollup(*config.promql_query, evaluation_settings);
        if (!expression || !time_series_storage->canUseRollupCache(query_context))
            return false;

        const auto range = PrometheusQueryToSQL::NodeEvaluationRangeGetter::calculateQueryRange(*config.promql_query, evaluation_settings);
        const auto grid = expression->rollup.getGrid(range, *cutoff, /*is_subquery=*/ false);
        if (!grid)
            return false;

        const auto tree = expression->getQueryTree(config.promql_query);
        const TimeSeriesRollupCache::Query query{
            .tree = *tree,
            .evaluation = evaluation_settings,
            .window = expression->rollup.selector->range.value,
            .grid = *grid,
            .drop_metric_name = expression->shouldDropMetricName(),
            .allow_read_ahead = expression->rollup.canReadAhead(),
        };
        auto plan = time_series_storage->getRollupCache()->lookup(query, *storage_settings, query_context);
        if (!plan)
            return false;

        const bool full_hit = plan->isFullHit();
        if (!full_hit)
        {
            /// Allow short tails to use parallel reads below the usual 4 MiB threshold.
            if (plan->isTailRefresh() && !query_context->getSettingsRef().isChanged("merge_tree_min_bytes_for_concurrent_read"))
                query_context->setSetting("merge_tree_min_bytes_for_concurrent_read", UInt64{1024 * 1024});
            build_read_plan(
                PrometheusQueryToSQL::buildMissingRangesQuery(tree, std::move(evaluation_settings), plan->missing, query.drop_metric_name),
                {TimeSeriesColumnNames::Tags, TimeSeriesColumnNames::Samples});
        }

        auto result_header = std::make_shared<const Block>(storage_snapshot->getSampleBlockForColumns(column_names));
        auto read = std::make_shared<TimeSeriesRollupRead>(std::move(plan->lookup));
        /// Bound the expanded result, even when the cache contains just a few samples per series.
        read->max_block_rows = std::max<size_t>(1, max_block_size);
        const size_t preferred_bytes = context->getSettingsRef()[Setting::preferred_block_size_bytes];
        if (preferred_bytes)
        {
            const size_t point_size = sizeof(Float64) + (needs_grid ? sizeof(UInt8) : sizeof(DateTime64));
            const size_t rows = preferred_bytes / point_size / read->lookup.points_per_series;
            read->max_block_rows = std::min(read->max_block_rows, std::max<size_t>(1, rows));
        }
        if (!expression->operations.empty())
        {
            read->scalar_actions = PrometheusQueryToSQL::buildRollupScalarActions(expression->operations, query_context);
            ProfileEvents::increment(ProfileEvents::TimeSeriesRollupCacheScalarQueries);
        }

        if (full_hit)
            query_plan.addStep(std::make_unique<ReadFromTimeSeriesRollupCacheStep>(std::move(result_header), std::move(read)));
        else
            query_plan.addStep(std::make_unique<MergeTimeSeriesRollupsStep>(
                query_plan.getCurrentHeader(), std::move(result_header), std::move(read), SortingStep::Settings(query_context->getSettingsRef())));
        return true;
    };
    if (try_build_rollup_plan())
        return;

    /// A bypassed lookup or a mixed projection still needs the regular query and its access checks.
    auto select_query = PrometheusQueryToSQL::Converter{config.promql_query, evaluation_settings}.getSQL(
        {.rollup_subquery_cutoff = cutoff, .requested_columns = column_names});
    build_read_plan(select_query, column_names);
}

}
