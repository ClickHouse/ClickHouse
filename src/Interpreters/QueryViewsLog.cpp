#include <Interpreters/QueryViewsLog.h>

#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/IColumn.h>
#include <Common/DateLUTImpl.h>
#include <Core/Block.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ProfileEventsExt.h>
#include <Common/DateLUT.h>
#include <base/types.h>

namespace DB
{
ColumnsDescription QueryViewsLogElement::getColumnsDescription()
{
    auto view_status_datatype = make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values{
        {"QueryStart", static_cast<Int8>(QUERY_START)},
        {"QueryFinish", static_cast<Int8>(QUERY_FINISH)},
        {"ExceptionBeforeStart", static_cast<Int8>(EXCEPTION_BEFORE_START)},
        {"ExceptionWhileProcessing", static_cast<Int8>(EXCEPTION_WHILE_PROCESSING)}});

    auto view_type_datatype = make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values{
        {"Default", static_cast<Int8>(ViewType::DEFAULT)},
        {"Materialized", static_cast<Int8>(ViewType::MATERIALIZED)},
        {"Live", static_cast<Int8>(ViewType::LIVE)},
        {"Window", static_cast<Int8>(ViewType::WINDOW)}});

    auto low_cardinality_string = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());

    return ColumnsDescription
    {
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Hostname of the server executing the query."},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", make_intrusive<DataTypeDate>(), "The date when the last event of the view happened."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "The date and time when the view finished execution."},
        {"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "The date and time when the view finished execution with microseconds precision."},
        {"view_duration_ms", make_intrusive<DataTypeUInt64>(), "Duration of view execution (sum of its stages) in milliseconds."},

        {"initial_query_id", make_intrusive<DataTypeString>(), "ID of the initial query in the same query chain."},
        {"view_name", make_intrusive<DataTypeString>(), "Name of the view."},
        {"view_uuid", make_intrusive<DataTypeUUID>(), "UUID of the view."},
        {"view_type", std::move(view_type_datatype), "Type of the view. Values: 'Default' = 1 — Default views. Should not appear in this log, 'Materialized' = 2 — Materialized views, 'Live' = 3 — Live views."},
        {"view_query", make_intrusive<DataTypeString>(), "The query executed by the view."},
        {"view_target", make_intrusive<DataTypeString>(), "The name of the view target table."},

        {"read_rows", make_intrusive<DataTypeUInt64>(), "Number of read rows."},
        {"read_bytes", make_intrusive<DataTypeUInt64>(), "Number of read bytes."},
        {"written_rows", make_intrusive<DataTypeUInt64>(), "Number of written rows."},
        {"written_bytes", make_intrusive<DataTypeUInt64>(), "Number of written bytes."},
        {"peak_memory_usage", make_intrusive<DataTypeInt64>(), "The maximum difference between the amount of allocated and freed memory in context of this view."},
        {"ProfileEvents", make_intrusive<DataTypeMap>(low_cardinality_string, make_intrusive<DataTypeUInt64>()), "ProfileEvents that measure different metrics. The description of them could be found in the table system.events."},
        {"Settings", make_intrusive<DataTypeMap>(low_cardinality_string, low_cardinality_string), "Settings that were changed for the insert into the view's target table. To log them, set the log_query_settings parameter to 1."},

        {"status", std::move(view_status_datatype), "Status of the view. Values: "
            "'QueryStart' = 1 — Successful start the view execution. Should not appear, "
            "'QueryFinish' = 2 — Successful end of the view execution, "
            "'ExceptionBeforeStart' = 3 — Exception before the start of the view execution., "
            "'ExceptionWhileProcessing' = 4 — Exception during the view execution."},
        {"exception_code", make_intrusive<DataTypeInt32>(), "Code of an exception."},
        {"exception", make_intrusive<DataTypeString>(), "Exception message."},
        {"stack_trace", make_intrusive<DataTypeString>(), "Stack trace. An empty string, if the query was completed successfully."}
    };
}

NamesAndAliases QueryViewsLogElement::getNamesAndAliases()
{
    return {
        {"ProfileEvents.Names", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>())}, "mapKeys(ProfileEvents)"},
        {"ProfileEvents.Values", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt64>())}, "mapValues(ProfileEvents)"},
        {"Settings.Names", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()))}, "mapKeys(Settings)"},
        {"Settings.Values", {make_intrusive<DataTypeArray>(make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()))}, "mapValues(Settings)"}};
}

void QueryViewsLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;

    columns[i]->insert(getFQDNOrHostName());
    ++i;
    columns[i]->insert(VERSION_STRING);
    ++i;
    columns[i]->insert(SYSTEM_PROCESSOR);
    ++i;
    columns[i]->insert(DateLUT::instance().toDayNum(event_time).toUnderType()); // event_date
    ++i;
    columns[i]->insert(event_time);
    ++i;
    columns[i]->insert(event_time_microseconds);
    ++i;
    columns[i]->insert(view_duration_ms);
    ++i;

    columns[i]->insertData(initial_query_id.data(), initial_query_id.size());
    ++i;
    columns[i]->insertData(view_name.data(), view_name.size());
    ++i;
    columns[i]->insert(view_uuid);
    ++i;
    columns[i]->insert(view_type);
    ++i;
    columns[i]->insertData(view_query.data(), view_query.size());
    ++i;
    columns[i]->insertData(view_target.data(), view_target.size());
    ++i;

    columns[i]->insert(read_rows);
    ++i;
    columns[i]->insert(read_bytes);
    ++i;
    columns[i]->insert(written_rows);
    ++i;
    columns[i]->insert(written_bytes);
    ++i;
    columns[i]->insert(peak_memory_usage);
    ++i;

    if (profile_counters)
    {
        ProfileEvents::dumpToMapColumn(*profile_counters, *columns[i]);
        ++i;
    }
    else
    {
        columns[i]->insertDefault();
        ++i;
    }

    if (view_settings)
        Settings::insertPackedStringIntoMapColumn(*view_settings, *columns[i]);
    else
        typeid_cast<ColumnMap &>(*columns[i]).insertDefault();
    ++i;

    columns[i]->insert(status);
    ++i;
    columns[i]->insert(exception_code);
    ++i;
    columns[i]->insertData(exception.data(), exception.size());
    ++i;
    columns[i]->insertData(stack_trace.data(), stack_trace.size());
    ++i;
}

}
