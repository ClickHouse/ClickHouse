#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/AsynchronousMetricLog.h>
#include <Parsers/ExpressionElementParsers.h>
#include <Parsers/parseQuery.h>
#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Common/DateLUTImpl.h>


namespace DB
{

ColumnsDescription AsynchronousMetricLogElement::getColumnsDescription()
{
    ParserCodec codec_parser;
    return ColumnsDescription
    {
        {
            "hostname",
            make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()),
            "Hostname of the server executing the query."
        },
        {
            "clickhouse_version",
            make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()),
            "Version of the ClickHouse server that produced the row."
        },
        {
            "system_processor",
            make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()),
            "CPU architecture of the ClickHouse server that produced the row."
        },
        {
            "event_date",
            make_intrusive<DataTypeDate>(),
            parseQuery(codec_parser, "(Delta(2), Default)", 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS),
            "Event date."
        },
        {
            "event_time",
            make_intrusive<DataTypeDateTime>(),
            parseQuery(codec_parser, "(Delta(4), Default)", 0, DBMS_DEFAULT_MAX_PARSER_DEPTH, DBMS_DEFAULT_MAX_PARSER_BACKTRACKS),
            "Event time."
        },
        {
            "metric",
            make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()),
            "Metric name."
        },
        {
            "key",
            make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()),
            "The key of a key-value metric, e.g. the CPU core number or the block device name. Empty for scalar metrics."
        },
        {
            "value",
            make_intrusive<DataTypeFloat64>(),
            "Metric value."
        }
    };
}

void AsynchronousMetricLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t column_idx = 0;

    columns[column_idx]->insert(getFQDNOrHostName());
    ++column_idx;
    columns[column_idx]->insert(VERSION_STRING);
    ++column_idx;
    columns[column_idx]->insert(SYSTEM_PROCESSOR);
    ++column_idx;
    columns[column_idx]->insert(event_date);
    ++column_idx;
    columns[column_idx]->insert(event_time);
    ++column_idx;
    columns[column_idx]->insert(metric_name);
    ++column_idx;
    columns[column_idx]->insert(key);
    ++column_idx;
    columns[column_idx]->insert(value);
    ++column_idx;
}

void AsynchronousMetricLog::addValues(const AsynchronousMetricValues & values)
{
    AsynchronousMetricLogElement element;

    element.event_time = time(nullptr);
    element.event_date = static_cast<UInt16>(DateLUT::instance().toDayNum(element.event_time));

    /// We will round the values to make them compress better in the table.
    /// Note: as an alternative we can also use fixed point Decimal data type,
    /// but we need to store up to UINT64_MAX sometimes.
    static constexpr double precision = 1000.0;

    auto round_value = [](double value) { return round(value * precision) / precision; };

    for (const auto & [name, value] : values)
    {
        element.metric_name = name;

        if (value.isMap())
        {
            /// A key-value metric is logged as one row per key.
            for (const auto & [key, key_value] : value.key_values)
            {
                element.key = key;
                element.value = round_value(key_value);

                add([&](AsynchronousMetricLogElement & log_element) { log_element = element; });
            }
        }
        else
        {
            element.key.clear();
            element.value = round_value(value.value);

            add([&](AsynchronousMetricLogElement & log_element) { log_element = element; });
        }
    }
}

}
