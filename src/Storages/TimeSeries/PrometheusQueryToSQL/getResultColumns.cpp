#include <Storages/TimeSeries/PrometheusQueryToSQL/getResultColumns.h>

#include <Core/Block.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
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
    auto value_type = make_intrusive<DataTypeFloat64>();

    /// A vector over a table storing native histograms has a column with the histogram samples too: `histogram` with the sample of a row
    /// of an instant vector, `histograms` with the samples of a series of a range vector, as the table's `histograms` column stores them.
    /// The columns follow the table version, not the query.
    const bool with_histograms = (settings.time_series_version >= TimeSeriesVersion::MIN_WITH_NATIVE_HISTOGRAMS);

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
            columns.add(ColumnDescription{ColumnNames::Value, make_intrusive<DataTypeString>()});
            return columns;
        }

        case ResultType::INSTANT_VECTOR:
        {
            columns.add(
                ColumnDescription{
                    ColumnNames::Tags,
                    make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>())});
            columns.add(ColumnDescription{ColumnNames::Timestamp, timestamp_type});
            if (with_histograms)
            {
                /// The sample of a row is either a float or a histogram, the other of the two columns is NULL.
                columns.add(ColumnDescription{ColumnNames::Value, make_intrusive<DataTypeNullable>(value_type)});
                columns.add(
                    ColumnDescription{
                        ColumnNames::Histogram, make_intrusive<DataTypeNullable>(TimeSeriesHistogramsColumns::getPayloadTupleType())});
            }
            else
            {
                columns.add(ColumnDescription{ColumnNames::Value, value_type});
            }
            return columns;
        }

        case ResultType::RANGE_VECTOR:
        {
            columns.add(
                ColumnDescription{
                    ColumnNames::Tags,
                    make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>())});
            columns.add(
                ColumnDescription{
                    ColumnNames::getOuterSamples(settings.time_series_version),
                    make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(DataTypes{timestamp_type, value_type}))});
            if (with_histograms)
                columns.add(ColumnDescription{ColumnNames::Histograms, TimeSeriesHistogramsColumns::makeHistogramsArrayType(timestamp_type)});
            return columns;
        }
    }

    UNREACHABLE();
}


ResultType getResultTypeByColumns(const Block & result_header)
{
    /// Only vectors have tags. A range vector has no column with a timestamp: its timestamps are in an array of samples,
    /// and the name of that column depends on the table version.
    if (result_header.has(ColumnNames::Tags))
        return result_header.has(ColumnNames::Timestamp) ? ResultType::INSTANT_VECTOR : ResultType::RANGE_VECTOR;

    /// A string and a scalar differ in the type of the value.
    if (isString(result_header.getByName(ColumnNames::Value).type))
        return ResultType::STRING;

    return ResultType::SCALAR;
}

}
