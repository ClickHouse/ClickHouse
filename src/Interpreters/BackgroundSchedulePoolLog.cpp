#include <Interpreters/BackgroundSchedulePoolLog.h>

#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Common/DateLUTImpl.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>


namespace DB
{

ColumnsDescription BackgroundSchedulePoolLogElement::getColumnsDescription()
{
    auto low_cardinality_string = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());

    return ColumnsDescription
    {
        {"hostname", low_cardinality_string, "Hostname of the server executing the query."},
        {"clickhouse_version", low_cardinality_string, "Version of the ClickHouse server that produced the row."},
        {"system_processor", low_cardinality_string, "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", make_intrusive<DataTypeDate>(), "Event date."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Event time."},
        {"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Event time with microseconds precision."},

        {"query_id", make_intrusive<DataTypeString>(), "Identifier of the query associated with the background task."},
        {"database", low_cardinality_string, "Name of the database."},
        {"table", low_cardinality_string, "Name of the table."},
        {"table_uuid", make_intrusive<DataTypeUUID>(), "UUID of the table the background task belongs to."},
        {"log_name", low_cardinality_string, "Name of the background task."},

        {"duration_ms", make_intrusive<DataTypeUInt64>(), "Duration of the task execution in milliseconds."},

        {"error", make_intrusive<DataTypeUInt16>(), "The error code of the occurred exception."},
        {"exception", make_intrusive<DataTypeString>(), "Text message of the occurred error."},
    };
}

NamesAndAliases BackgroundSchedulePoolLogElement::getNamesAndAliases()
{
    return {};
}

void BackgroundSchedulePoolLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;

    columns[i++]->insert(getFQDNOrHostName());
    columns[i++]->insert(VERSION_STRING);
    columns[i++]->insert(SYSTEM_PROCESSOR);
    columns[i++]->insert(DateLUT::instance().toDayNum(event_time).toUnderType());
    columns[i++]->insert(event_time);
    columns[i++]->insert(event_time_microseconds);

    columns[i++]->insert(query_id);
    columns[i++]->insert(database_name);
    columns[i++]->insert(table_name);
    columns[i++]->insert(table_uuid);
    columns[i++]->insert(log_name);

    columns[i++]->insert(duration_ms);

    columns[i++]->insert(error);
    columns[i++]->insert(exception);
}

}
