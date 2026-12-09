#pragma once

#include <DataTypes/IDataType.h>
#include <Interpreters/StorageID.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRangeGetter.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLSubquery.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Storages/TimeSeries/resolvePrometheusQueryTarget.h>

namespace DB
{
class ColumnsDescription;
}

namespace DB::PrometheusQueryToSQL
{

/// Contains information which is used to convert a prometheus query to SQL.
struct ConverterContext
{
    const std::shared_ptr<const PrometheusQueryTree> promql_tree;

    const StorageID time_series_storage_id;

    /// Set when the target is a Distributed table over per-shard TimeSeries tables, see PrometheusQueryEvaluationSettings.
    const std::optional<PrometheusQueryDistributedTarget> distributed;

    UInt64 time_series_version = TimeSeriesVersion::LATEST;

    /// Data type of the column `timestamp` returned by the query built by the converter.
    /// All timestamps and durations in the converter (see TimestampType and DurationType) use `result_timestamp_scale`.
    DataTypePtr result_timestamp_type;
    UInt32 result_timestamp_scale;

    const ResultType result_type;
    const NodeEvaluationRangeGetter node_range_getter;
    SQLSubqueries subqueries;

    /// Data types of the result columns `value`, `histogram` and `histograms`, see getResultColumns.
    /// Null if the result doesn't have the column.
    const DataTypePtr result_value_type;
    const DataTypePtr result_histogram_type;
    const DataTypePtr result_histograms_type;

    ConverterContext(std::shared_ptr<const PrometheusQueryTree> promql_tree_,
                     const PrometheusQueryEvaluationSettings & settings_,
                     const ColumnsDescription & result_columns_description);
};

}
