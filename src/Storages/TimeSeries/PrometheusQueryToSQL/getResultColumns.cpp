#include <Storages/TimeSeries/PrometheusQueryToSQL/getResultColumns.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/TimeSeries/TimeSeriesHistogramsColumns.h>
#include <Parsers/Prometheus/TimeSeriesVersion.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/TimeSeries/PrometheusQueryEvaluationSettings.h>
#include <Storages/TimeSeries/PrometheusQueryToSQL/getResultType.h>
#include <Storages/TimeSeries/getPromQLResultTimestampType.h>


namespace DB::PrometheusQueryToSQL
{

ColumnsDescription getResultColumns(const PrometheusQueryTree & promql_tree, const PrometheusQueryEvaluationSettings & settings)
{
    auto result_type = getResultType(promql_tree, settings);
    auto timestamp_type = getPromQLResultTimestampType(settings.time_scale, settings.time_zone);
    auto value_type = std::make_shared<DataTypeFloat64>();

    /// A vector over a table storing native histograms has the column `histograms` too: the histogram samples of the series, of the
    /// type of the table's `histograms` column with the result's timestamp type. The columns follow the table version, not the query.
    const bool with_histograms = (settings.time_series_version >= TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS);
    const auto add_histograms_column = [&](ColumnsDescription & columns)
    {
        if (with_histograms)
            columns.add(ColumnDescription{ColumnNames::Histograms, TimeSeriesHistogramsColumns::makeHistogramsArrayType(timestamp_type)});
    };

    ColumnsDescription columns;

    switch (result_type)
    {
        case ResultType::SCALAR:
        {
            columns.add(ColumnDescription{ColumnNames::Timestamp, timestamp_type});
            columns.add(ColumnDescription{ColumnNames::Value, value_type});
            return columns;
        }

        case ResultType::STRING:
        {
            columns.add(ColumnDescription{ColumnNames::Timestamp, timestamp_type});
            columns.add(ColumnDescription{ColumnNames::Value, std::make_shared<DataTypeString>()});
            return columns;
        }

        case ResultType::INSTANT_VECTOR:
        {
            columns.add(
                ColumnDescription{
                    ColumnNames::Tags,
                    std::make_shared<DataTypeArray>(std::make_shared<DataTypeTuple>(
                        DataTypes{std::make_shared<DataTypeString>(), std::make_shared<DataTypeString>()}))});
            columns.add(ColumnDescription{ColumnNames::Timestamp, timestamp_type});
            columns.add(ColumnDescription{ColumnNames::Value, value_type});
            add_histograms_column(columns);
            return columns;
        }

        case ResultType::RANGE_VECTOR:
        {
            columns.add(
                ColumnDescription{
                    ColumnNames::Tags,
                    std::make_shared<DataTypeArray>(std::make_shared<DataTypeTuple>(
                        DataTypes{std::make_shared<DataTypeString>(), std::make_shared<DataTypeString>()}))});
            columns.add(
                ColumnDescription{
                    ColumnNames::getOuterSamples(settings.time_series_version),
                    std::make_shared<DataTypeArray>(std::make_shared<DataTypeTuple>(DataTypes{timestamp_type, value_type}))});
            add_histograms_column(columns);
            return columns;
        }
    }

    UNREACHABLE();
}

}
