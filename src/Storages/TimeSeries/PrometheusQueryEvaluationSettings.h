#pragma once

#include <DataTypes/IDataType.h>
#include <Parsers/StorageID.h>
#include <Parsers/Prometheus/PrometheusQueryTree.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>


namespace DB
{

enum class PrometheusQueryEvaluationMode
{
    /// Evaluates a query at a specified evaluation time set by `start_time` and `end_time` (they must be equal).
    /// Corresponds to endpoint /api/v1/query
    QUERY,

    /// Evaluates a query over a range of time at a specified evaluation time set by `start_time` and `end_time` (they must be equal).
    /// Corresponds to endpoint /api/v1/query_range
    QUERY_RANGE,
};


struct PrometheusQueryEvaluationSettings
{
    StorageID time_series_storage_id = StorageID::createEmpty();
    UInt64 time_series_version = TimeSeriesVersion::LATEST;

    /// Data type of the timestamp column in the TimeSeries table.
    DataTypePtr table_timestamp_type;

    PrometheusQueryEvaluationMode mode = PrometheusQueryEvaluationMode::QUERY;

    /// Scale of all timestamps and durations in these settings (`start_time`, `end_time`, `step`, `lookback_delta`,
    /// `default_subquery_step`) and of the parsed PromQL query.
    /// Should be assigned by calling function getPromQLResultTimestampScale
    /// because it is also the scale of the timestamps in the query result.
    UInt32 time_scale = 3;

    /// Time zone of the timestamps in the results of the query.
    /// Empty means the server's time zone.
    String time_zone;

    using TimestampType = DateTime64;
    using DurationType = Decimal64;

    /// Specifies that a prometheus query should be evaluated starting with `start_time` and ending with `end_time`
    /// with a specified `step`. The step must be positive over a range, and it's not used at one evaluation time.
    /// The scale of these fields is `time_scale`.
    TimestampType start_time{};
    TimestampType end_time{};
    DurationType step{};

    /// The lookback period: the window used by instant selectors.
    /// For example, query "http_requests_total @ 1770810669" is in fact evaluated as
    /// "last_over_time(http_requests_total[<lookback_delta>] @ 1770810669)"
    /// If not set then it's 5 minutes by default.
    std::optional<DurationType> lookback_delta;

    /// The default subquery step is used for subqueries specified without explicit step,
    /// for example "http_requests_total[10m:]"
    /// (If a step is given in the subquery, as in "http_requests_total[10m:1m]", then the given step is used.)
    /// If not set then it's 15 seconds by default.
    std::optional<DurationType> default_subquery_step;

    /// A range query is rejected if (end_time - start_time) / step is greater than this value; 0 means no limit.
    UInt64 max_points_per_series = 0;
    /// Copy label matchers across binary operators, see the setting `promql_push_down_label_matchers`.
    bool push_down_label_matchers = true;

    /// Read the tags of each selector once and keep them in a materialized CTE, see canMaterializeTags in StoragePrometheusQuery.cpp.
    /// If false, they are read twice: to filter the samples by `id` and to join the tags.
    bool materialize_tags = false;
};

}
