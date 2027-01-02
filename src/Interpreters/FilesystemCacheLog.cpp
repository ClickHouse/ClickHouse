#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Common/DateLUTImpl.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeMap.h>
#include <Interpreters/ProfileEventsExt.h>
#include <Interpreters/FilesystemCacheLog.h>
#include <Storages/ColumnsDescription.h>


namespace DB
{

static String typeToString(FilesystemCacheLogElement::CacheType type)
{
    return String(magic_enum::enum_name(type));
}

ColumnsDescription FilesystemCacheLogElement::getColumnsDescription()
{
    DataTypes types{
        make_intrusive<DataTypeNumber<UInt64>>(),
        make_intrusive<DataTypeNumber<UInt64>>(),
    };

    auto low_cardinality_string = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());

    return ColumnsDescription
    {
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Hostname"},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", make_intrusive<DataTypeDate>(), "Event date"},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Event time"},
        {"query_id", make_intrusive<DataTypeString>(), "Id of the query"},
        {"source_file_path", make_intrusive<DataTypeString>(), "File segment path on filesystem"},
        {"file_segment_range", make_intrusive<DataTypeTuple>(types), "File segment range"},
        {"total_requested_range", make_intrusive<DataTypeTuple>(types), "Full read range"},
        {"key", make_intrusive<DataTypeString>(), "File segment key"},
        {"offset", make_intrusive<DataTypeUInt64>(), "File segment offset"},
        {"size", make_intrusive<DataTypeUInt64>(), "Logical size of the file segment in bytes. A read or write can cover only part of the segment."},
        {"read_type", make_intrusive<DataTypeString>(), "Cache operation: `READ_FROM_CACHE`, `READ_FROM_FS_AND_DOWNLOADED_TO_CACHE`, `READ_FROM_FS_BYPASSING_CACHE` or `WRITE_THROUGH_CACHE`"},
        {"read_from_cache_attempted", make_intrusive<DataTypeUInt8>(), "Whether reading from cache was attempted"},
        {"read_buffer_id", make_intrusive<DataTypeString>(), "Internal implementation read buffer id"},
        {"user_id", make_intrusive<DataTypeString>(), "User id of the user which created the file segment"},
    };
}

void FilesystemCacheLogElement::appendToBlock(MutableColumns & columns) const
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

    columns[i]->insert(source_file_path);
    ++i;
    columns[i]->insert(Tuple{file_segment_range.first, file_segment_range.second});
    ++i;
    columns[i]->insert(Tuple{requested_range.first, requested_range.second});
    ++i;
    columns[i]->insert(file_segment_key);
    ++i;
    columns[i]->insert(file_segment_offset);
    ++i;
    columns[i]->insert(file_segment_size);
    ++i;
    columns[i]->insert(typeToString(cache_type));
    ++i;
    columns[i]->insert(read_from_cache_attempted);
    ++i;
    columns[i]->insert(read_buffer_id);
    ++i;
    columns[i]->insert(user_id);
    ++i;
}

}
