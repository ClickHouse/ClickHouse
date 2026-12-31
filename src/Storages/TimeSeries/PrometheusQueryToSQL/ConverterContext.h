#pragma once

#include <Common/UnorderedSetWithMemoryTracking.h>
#include <DataTypes/IDataType.h>
#include <Parsers/StorageID.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/NodeEvaluationRangeGetter.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/SQLSubquery.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>

namespace DB
{
class ColumnsDescription;
}

namespace DB::PrometheusQueryToSQL
{

class SubtreeReuse;

/// Contains information which is used to convert a prometheus query to SQL.
struct ConverterContext
{
    const std::shared_ptr<const PrometheusQueryTree> promql_tree;

    const StorageID time_series_storage_id;
    UInt64 time_series_version = TimeSeriesVersion::LATEST;

    /// See PrometheusQueryEvaluationSettings::materialize_tags. Always false for a table storing one sample per row: its selector can
    /// replace the filter by `id` with a range of the primary key.
    const bool materialize_tags;

    /// Data type of the column `timestamp` returned by the query built by the converter.
    /// All timestamps and durations in the converter (see TimestampType and DurationType) use `result_timestamp_scale`.
    DataTypePtr result_timestamp_type;
    UInt32 result_timestamp_scale;

    const ResultType result_type;
    const NodeEvaluationRangeGetter node_range_getter;
    SQLSubqueries subqueries;

    /// Subtrees that occur more than once and are converted once, set by Converter::getSQL().
    SubtreeReuse * subtree_reuse = nullptr;

    /// Nodes whose result still has the metric name because their parent removes it, see dropMetricNameUnlessParentRemovesIt().
    UnorderedSetWithMemoryTracking<const Node *> metric_name_left_to_parent;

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
