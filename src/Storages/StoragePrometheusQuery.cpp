#include <Storages/StoragePrometheusQuery.h>

#include <Common/logger_useful.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQueryAnalyzer.h>
#include <Interpreters/Context.h>
#include <Interpreters/SelectQueryOptions.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageTimeSeries.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/Converter.h>
#include <Storages/TimeSeries/checkTimeSeriesVersion.h>
#include <Storages/TimeSeries/resolvePrometheusQueryTarget.h>


namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_materialized_cte;
    extern const SettingsUInt64 promql_max_points_per_series;
    extern const SettingsBool promql_push_down_label_matchers;
}

namespace
{

/// Sets the settings the SQL generated from a PromQL query relies on in the context the query is executed with.
void applySettingsForPrometheusQuery(Context & context)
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

    /// These settings are taken from the query reading the table: a table created `AS prometheusQuery(...)`
    /// is read by other queries than the one which created it.
    const auto & settings = context->getSettingsRef();
    evaluation_settings.max_points_per_series = settings[Setting::promql_max_points_per_series];
    evaluation_settings.push_down_label_matchers = settings[Setting::promql_push_down_label_matchers];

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
