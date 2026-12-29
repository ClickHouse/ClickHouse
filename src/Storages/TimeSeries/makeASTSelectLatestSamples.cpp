#include <Storages/TimeSeries/makeASTSelectLatestSamples.h>

#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/TimeSeries/PrometheusStaleMarker.h>
#include <Parsers/ASTFunction.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTLiteral.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLSubquery.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SelectQueryBuilder.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>
#include <Storages/TimeSeries/TimeSeriesTagNames.h>
#include <Storages/TimeSeries/timeSeriesTypesToAST.h>
#include <base/defines.h>


namespace DB
{

namespace
{
    constexpr const char * GROUP_COLUMN = "group";
    constexpr const char * LAST_SAMPLE_COLUMN = "last_sample";
    constexpr const char * LAST_VALUE_COLUMN = "last_value";
    constexpr const char * LAST_TIMESTAMP_COLUMN = "last_timestamp";

    /// SELECT timeSeriesIdToGroup(id) AS group, samples
    /// FROM timeSeriesSelector(<database>, <time_series_table>, [<selector>, ...], min_time = <min_time>, max_time = <max_time>,
    ///                         return_columns = 'id_samples', store_tags_in_context = true)
    ///
    /// The samples are read as arrays, the way a table storing buckets of samples keeps them.
    ASTPtr makeASTSelectSamplesOfSelectors(
        const StorageID & time_series_storage_id,
        const Strings & selectors,
        const ASTPtr & min_time,
        const ASTPtr & max_time)
    {
        PrometheusQueryToSQL::SelectQueryBuilder builder;
        builder.select_list.push_back(makeASTFunction("timeSeriesIdToGroup", make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::ID)));
        builder.select_list.back()->setAlias(GROUP_COLUMN);
        builder.select_list.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Samples));

        /// The table function returns the time series matching at least one of the selectors, each time series once.
        Array selectors_array;
        selectors_array.reserve(selectors.size());
        for (const auto & selector : selectors)
            selectors_array.emplace_back(selector);

        /// The query reads the tags of the time series with `timeSeriesIdToGroup`, so the selector registers them
        /// (`store_tags_in_context = true`).
        builder.from_table_function = makeASTFunction(
            "timeSeriesSelector",
            make_intrusive<ASTLiteral>(time_series_storage_id.getDatabaseName()),
            make_intrusive<ASTLiteral>(time_series_storage_id.getTableName()),
            make_intrusive<ASTLiteral>(std::move(selectors_array)),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("min_time"), min_time->clone()),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("max_time"), max_time->clone()),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("return_columns"), make_intrusive<ASTLiteral>(String{"id_samples"})),
            makeASTFunction("equals", make_intrusive<ASTIdentifier>("store_tags_in_context"), make_intrusive<ASTLiteral>(Field{true})));

        return builder.getSelectQuery();
    }
}


ASTPtr makeASTSelectLatestSamples(
    const StorageID & time_series_storage_id,
    const Strings & selectors,
    DateTime64 time,
    Decimal64 lookback_delta,
    UInt32 time_scale)
{
    chassert(!selectors.empty());

    auto time_type = make_intrusive<DataTypeDateTime64>(time_scale);

    /// The range is (time - lookback_delta, time]. The table function converts the bounds to the scale of the table itself,
    /// rounding them towards the inside of the range.
    auto min_time_ast = timeSeriesTimestampToAST(DateTime64(time.value - lookback_delta.value + 1), time_type);
    auto max_time_ast = timeSeriesTimestampToAST(time, time_type);

    PrometheusQueryToSQL::SelectQueryBuilder builder;
    builder.with.emplace_back(
        0,
        makeASTSelectSamplesOfSelectors(time_series_storage_id, selectors, min_time_ast, max_time_ast),
        PrometheusQueryToSQL::SQLSubqueryType::TABLE);
    builder.from_table = builder.with.back().name;

    /// timeSeriesGroupToTags(group) AS tags
    builder.select_list.push_back(makeASTFunction("timeSeriesGroupToTags", make_intrusive<ASTIdentifier>(GROUP_COLUMN)));
    builder.select_list.back()->setAlias(TimeSeriesColumnNames::Tags);

    /// The latest sample of a series is found on a grid of the single point `time`. If several samples have the same
    /// timestamp, a real value beats a NaN, then the greatest wins (the rule of the instant query).
    /// timeSeriesLastSampleToGrid(<time>, <time>, 0, <lookback_delta>)(samples)[1] AS last_sample
    auto last_sample = makeASTFunction(
        "arrayElement",
        addParametersToAggregateFunction(
            makeASTFunction("timeSeriesLastSampleToGrid", make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Samples)),
            timeSeriesTimestampToAST(time, time_type),
            timeSeriesTimestampToAST(time, time_type),
            timeSeriesDurationToAST(Decimal64{0}, time_type),
            timeSeriesDurationToAST(lookback_delta, time_type)),
        make_intrusive<ASTLiteral>(UInt64{1}));
    last_sample->setAlias(LAST_SAMPLE_COLUMN);

    /// (<last_sample> AS last_sample).value AS last_value
    builder.select_list.push_back(makeASTFunction("tupleElement", std::move(last_sample), make_intrusive<ASTLiteral>(String{"value"})));
    builder.select_list.back()->setAlias(LAST_VALUE_COLUMN);

    /// toDateTime64(last_sample.timestamp, 3) AS last_timestamp
    builder.select_list.push_back(makeASTFunction(
        "toDateTime64",
        makeASTFunction("tupleElement", make_intrusive<ASTIdentifier>(LAST_SAMPLE_COLUMN), make_intrusive<ASTLiteral>(String{"timestamp"})),
        make_intrusive<ASTLiteral>(UInt64{3})));
    builder.select_list.back()->setAlias(LAST_TIMESTAMP_COLUMN);

    /// The same tags can come from different identifiers (e.g. after a change of `id_generator`), they are one series.
    builder.group_by.push_back(make_intrusive<ASTIdentifier>(GROUP_COLUMN));

    /// Skips the series whose latest sample is a stale marker (and the ones without samples, whose value is NULL).
    builder.having = makeASTFunction(
        "notEquals",
        makeASTFunction("reinterpretAsUInt64", makeASTFunction("toFloat64", make_intrusive<ASTIdentifier>(LAST_VALUE_COLUMN))),
        make_intrusive<ASTLiteral>(PROMETHEUS_STALE_MARKER_BITS));

    /// ORDER BY tags['__name__'], tags
    builder.order_by.push_back(makeASTFunction(
        "arrayElement",
        make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Tags),
        make_intrusive<ASTLiteral>(String{TimeSeriesTagNames::MetricName})));
    builder.order_by.push_back(make_intrusive<ASTIdentifier>(TimeSeriesColumnNames::Tags));
    builder.order_direction = 1;

    return builder.getSelectQuery();
}

}
