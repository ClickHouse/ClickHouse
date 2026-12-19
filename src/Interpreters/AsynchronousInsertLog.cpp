#include <Interpreters/AsynchronousInsertLog.h>

#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Common/DateLUTImpl.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeEnum.h>


namespace DB
{

ColumnsDescription AsynchronousInsertLogElement::getColumnsDescription()
{
    auto type_status = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"Ok",           static_cast<Int8>(Status::Ok)},
            {"ParsingError", static_cast<Int8>(Status::ParsingError)},
            {"FlushError",   static_cast<Int8>(Status::FlushError)},
        });

    auto type_data_kind = make_intrusive<DataTypeEnum8>(
        DataTypeEnum8::Values
        {
            {"Parsed",       static_cast<Int8>(DataKind::Parsed)},
            {"Preprocessed", static_cast<Int8>(DataKind::Preprocessed)},
        });

    return ColumnsDescription{
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Hostname of the server executing the query."},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", make_intrusive<DataTypeDate>(), "The date when the async insert happened."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "The date and time when the async insert finished execution."},
        {"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "The date and time when the async insert finished execution with microseconds precision."},

        {"query", make_intrusive<DataTypeString>(), "Query string."},
        {"database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "The name of the database the table is in."},
        {"table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Table name."},
        {"format", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Format name."},
        {"query_id", make_intrusive<DataTypeString>(), "ID of the initial query."},
        {"bytes", make_intrusive<DataTypeUInt64>(), "Number of inserted bytes."},
        {"rows", make_intrusive<DataTypeUInt64>(), "Number of inserted rows."},
        {"exception", make_intrusive<DataTypeString>(), "Exception message."},
        {"status", type_status, "Status of the insert. Values: 'Ok' = 0 — Successful insert, 'ParsingError' = 1 — Exception when parsing the data, 'FlushError' = 2 — Exception when flushing the data."},
        {"data_kind", type_data_kind, "The status of the data. Value: 'Parsed' and 'Preprocessed'."},

        {"flush_time", make_intrusive<DataTypeDateTime>(), "The date and time when the flush happened."},
        {"flush_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "The date and time when the flush happened with microseconds precision."},
        {"flush_query_id", make_intrusive<DataTypeString>(), "ID of the flush query."},
        {"timeout_milliseconds", make_intrusive<DataTypeUInt64>(), "The adaptive timeout calculated for this entry."},
    };
}

void AsynchronousInsertLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;

    columns[i]->insert(getFQDNOrHostName());
    ++i;
    columns[i]->insert(VERSION_STRING);
    ++i;
    columns[i]->insert(SYSTEM_PROCESSOR);
    ++i;
    auto event_date = DateLUT::instance().toDayNum(event_time).toUnderType();
    columns[i]->insert(event_date);
    ++i;
    columns[i]->insert(event_time);
    ++i;
    columns[i]->insert(event_time_microseconds);
    ++i;

    columns[i]->insert(query_for_logging);
    ++i;
    columns[i]->insert(database);
    ++i;
    columns[i]->insert(table);
    ++i;
    columns[i]->insert(format);
    ++i;
    columns[i]->insert(query_id);
    ++i;
    columns[i]->insert(bytes);
    ++i;
    columns[i]->insert(rows);
    ++i;
    columns[i]->insert(exception);
    ++i;
    columns[i]->insert(status);
    ++i;
    columns[i]->insert(data_kind);
    ++i;

    columns[i]->insert(flush_time);
    ++i;
    columns[i]->insert(flush_time_microseconds);
    ++i;
    columns[i]->insert(flush_query_id);
    ++i;
    columns[i]->insert(timeout_milliseconds);
    ++i;
}

}
