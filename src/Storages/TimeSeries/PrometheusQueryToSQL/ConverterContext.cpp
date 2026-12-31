#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterContext.h>

#include <Common/Exception.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/TimeSeries/PrometheusQueryEvaluationSettings.h>
#include <Storages/TimeSeries/getPromQLResultTimestampType.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/ConverterDefs.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/findMetricsWithUsedName.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getResultType.h>


namespace DB::ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


namespace DB::PrometheusQueryToSQL
{

namespace
{
DataTypePtr tryGetColumnType(const ColumnsDescription & columns_description, const String & column)
{
    const auto * column_description = columns_description.tryGet(column);
    return column_description ? column_description->type : nullptr;
}
}

ConverterContext::ConverterContext(std::shared_ptr<const PrometheusQueryTree> promql_tree_,
                                   const PrometheusQueryEvaluationSettings & settings_,
                                   const ColumnsDescription & result_columns_description)
    : promql_tree(promql_tree_)
    , time_series_storage_id(settings_.time_series_storage_id)
    , time_series_version(settings_.time_series_version)
    , result_timestamp_type(getPromQLResultTimestampType(settings_.time_scale, settings_.time_zone))
    , result_timestamp_scale(settings_.time_scale)
    , result_type(getResultType(*promql_tree_, settings_))
    , node_range_getter(promql_tree_, settings_)
    , metrics_with_used_name(findMetricsWithUsedName(*promql_tree_))
    , result_value_type(tryGetColumnType(result_columns_description, ColumnNames::Value))
    , result_histogram_type(tryGetColumnType(result_columns_description, ColumnNames::Histogram))
    , result_histograms_type(tryGetColumnType(result_columns_description, ColumnNames::Histograms))
{
    /// The result scale is the scale of the table but not less than 3, see getPromQLResultTimestampScale().
    const UInt32 min_result_timestamp_scale = getPromQLResultTimestampScale(settings_.table_timestamp_type);
    if (result_timestamp_scale < min_result_timestamp_scale)
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The timestamps in the result of the query have scale {} which is less than the minimum scale {}",
                        result_timestamp_scale, min_result_timestamp_scale);
    }
}

}
