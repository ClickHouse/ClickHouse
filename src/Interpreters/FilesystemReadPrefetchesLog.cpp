#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/FilesystemReadPrefetchesLog.h>
#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Common/DateLUTImpl.h>


namespace DB
{

ColumnsDescription FilesystemReadPrefetchesLogElement::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>())},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", make_intrusive<DataTypeDate>()},
        {"event_time", make_intrusive<DataTypeDateTime>()},
        {"query_id", make_intrusive<DataTypeString>()},
        {"path", make_intrusive<DataTypeString>()},
        {"offset", make_intrusive<DataTypeUInt64>()},
        {"size", make_intrusive<DataTypeInt64>()},
        {"prefetch_submit_time", make_intrusive<DataTypeDateTime64>(6)},
        {"priority", make_intrusive<DataTypeInt64>()},
        {"prefetch_execution_start_time", make_intrusive<DataTypeDateTime64>(6)},
        {"prefetch_execution_end_time", make_intrusive<DataTypeDateTime64>(6)},
        {"prefetch_execution_time_us", make_intrusive<DataTypeUInt64>()},
        {"state", make_intrusive<DataTypeString>()}, /// Was this prefetch used or we downloaded it in vain?
        {"thread_id", make_intrusive<DataTypeUInt64>()},
        {"reader_id", make_intrusive<DataTypeString>()},
    };
}

void FilesystemReadPrefetchesLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;

    columns[i]->insert(getFQDNOrHostName());
    ++i;
    columns[i]->insert(VERSION_STRING);
    ++i;
    columns[i]->insert(SYSTEM_PROCESSOR);
    ++i;
    columns[i]->insert(DateLUT::instance().toDayNum(event_time).toUnderType());
    ++i;
    columns[i]->insert(event_time);
    ++i;
    columns[i]->insert(query_id);
    ++i;
    columns[i]->insert(path);
    ++i;
    columns[i]->insert(offset);
    ++i;
    columns[i]->insert(size);
    ++i;
    columns[i]->insert(Decimal64(std::chrono::duration_cast<std::chrono::microseconds>(prefetch_submit_time.time_since_epoch()).count()));
    ++i;
    columns[i]->insert(priority.value);
    ++i;
    if (execution_watch)
    {
        columns[i]->insert(Decimal64(execution_watch->getStart() / 1000));
        ++i;
        columns[i]->insert(Decimal64(execution_watch->getEnd() / 1000));
        ++i;
        columns[i]->insert(execution_watch->elapsedMicroseconds());
        ++i;
    }
    else
    {
        columns[i]->insertDefault();
        ++i;
        columns[i]->insertDefault();
        ++i;
        columns[i]->insertDefault();
        ++i;
    }
    columns[i]->insert(magic_enum::enum_name(state));
    ++i;
    columns[i]->insert(thread_id);
    ++i;
    columns[i]->insert(reader_id);
    ++i;
}

}
