#include <Interpreters/LineageLog.h>

#include <Columns/IColumn.h>
#include <Common/DateLUT.h>
#include <Common/DateLUTImpl.h>
#include <Common/config_version.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <base/getFQDNOrHostName.h>

namespace DB
{

ColumnsDescription LineageLogElement::getColumnsDescription()
{
    auto string = make_intrusive<DataTypeString>();
    auto datasets = make_intrusive<DataTypeArray>(
        make_intrusive<DataTypeTuple>(DataTypes{string, string}, Strings{"database", "table"}));
    auto type = make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values{
        {"COMPLETE", static_cast<Int8>(EventType::Complete)},
        {"FAIL", static_cast<Int8>(EventType::Fail)}});

    return ColumnsDescription
    {
        {"hostname", make_intrusive<DataTypeLowCardinality>(string), "Server that executed the query."},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(string), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(string), "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", make_intrusive<DataTypeDate>(), "Date of the event."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Time when the query finished."},
        {"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Time when the query finished with microsecond precision."},
        {"event_type", type, "Terminal state of the write, COMPLETE or FAIL."},
        {"run_id", make_intrusive<DataTypeUUID>(), "Unique identifier of this execution."},
        {"query_id", string, "Query identifier in system.query_log."},
        {"normalized_query_hash", make_intrusive<DataTypeUInt64>(), "Hash of the normalized query."},
        {"inputs", datasets, "Distinct source tables as pairs of database and table names."},
        {"outputs", datasets, "Destination tables as pairs of database and table names."},
        {"exception_code", make_intrusive<DataTypeInt32>(), "Exception code, or zero on success."},
        {"exception", string, "Exception message, or an empty string on success."},
    };
}

void LineageLogElement::appendToBlock(MutableColumns & columns) const
{
    auto seconds = std::chrono::system_clock::to_time_t(event_time);
    auto microseconds = std::chrono::duration_cast<std::chrono::microseconds>(event_time.time_since_epoch()).count();
    size_t i = 0;
    columns[i++]->insert(getFQDNOrHostName());
    columns[i++]->insert(VERSION_STRING);
    columns[i++]->insert(SYSTEM_PROCESSOR);
    columns[i++]->insert(DateLUT::instance().toDayNum(seconds).toUnderType());
    columns[i++]->insert(seconds);
    columns[i++]->insert(Decimal64(microseconds));
    columns[i++]->insert(static_cast<Int8>(event_type));
    columns[i++]->insert(run_id);
    columns[i++]->insert(query_id);
    columns[i++]->insert(normalized_query_hash);
    columns[i++]->insert(inputs);
    columns[i++]->insert(outputs);
    columns[i++]->insert(exception_code);
    columns[i++]->insert(exception);
}

}
