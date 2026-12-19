#include <Interpreters/BackupLog.h>

#include <base/getFQDNOrHostName.h>
#include <Common/config_version.h>
#include <Common/DateLUTImpl.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>

namespace DB
{

void BackupLogElement::fromInfo(BackupLogElement & element, const BackupOperationInfo & info)
{
    element.event_time = std::chrono::system_clock::now();
    element.event_time_usec = timeInMicroseconds(element.event_time);
    element.id = info.id;
    element.name_ = info.name;
    element.base_backup_name = info.base_backup_name;
    element.query_id = info.query_id;
    element.status = info.status;
    element.error_message = info.error_message;
    element.start_time_us = info.start_time_us;
    element.end_time_us = info.end_time_us;
    element.num_files = info.num_files;
    element.total_size = info.total_size;
    element.num_entries = info.num_entries;
    element.uncompressed_size = info.uncompressed_size;
    element.compressed_size = info.compressed_size;
    element.num_read_files = info.num_read_files;
    element.num_read_bytes = info.num_read_bytes;
    element.settings = info.settings;
    element.engine_settings = info.engine_settings;
}

ColumnsDescription BackupLogElement::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"hostname", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Hostname of the server executing the query."},
        {"clickhouse_version", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "Version of the ClickHouse server that produced the row."},
        {"system_processor", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "CPU architecture of the ClickHouse server that produced the row."},
        {"event_date", make_intrusive<DataTypeDate>(), "Date of the entry."},
        {"event_time", make_intrusive<DataTypeDateTime>(), "Time of the entry."},
        {"event_time_microseconds", make_intrusive<DataTypeDateTime64>(6), "Time of the entry with microseconds precision."},
        {"id", make_intrusive<DataTypeString>(), "Identifier of the backup or restore operation."},
        {"name", make_intrusive<DataTypeString>(), "Name of the backup storage (the contents of the FROM or TO clause)."},
        {"base_backup_name", make_intrusive<DataTypeString>(), "The name of base backup in case incremental one."},
        {"query_id", make_intrusive<DataTypeString>(), "The ID of a query associated with a backup operation."},
        {"status", make_intrusive<DataTypeEnum8>(getBackupStatusEnumValues()), "Operation status."},
        {"error", make_intrusive<DataTypeString>(), "Error message of the failed operation (empty string for successful operations)."},
        {"start_time", make_intrusive<DataTypeDateTime64>(6), "Start time of the operation."},
        {"end_time", make_intrusive<DataTypeDateTime64>(6), "End time of the operation."},
        {"num_files", make_intrusive<DataTypeUInt64>(), "Number of files stored in the backup."},
        {"total_size", make_intrusive<DataTypeUInt64>(), "Total size of files stored in the backup."},
        {"num_entries", make_intrusive<DataTypeUInt64>(), "Number of entries in the backup, i.e. the number of files inside the folder if the backup is stored as a folder, or the number of files inside the archive if the backup is stored as an archive. It is not the same as `num_files` if it's an incremental backup or if it contains empty files or duplicates. The following is always true: `num_entries ≤ num_files`."},
        {"uncompressed_size", make_intrusive<DataTypeUInt64>(), "Uncompressed size of the backup."},
        {"compressed_size", make_intrusive<DataTypeUInt64>(), "Compressed size of the backup. If the backup is not stored as an archive it equals to uncompressed_size."},
        {"files_read", make_intrusive<DataTypeUInt64>(), "Number of files read during the restore operation."},
        {"bytes_read", make_intrusive<DataTypeUInt64>(), "Total size of files read during the restore operation."},
        {"settings", make_intrusive<DataTypeMap>(make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), make_intrusive<DataTypeString>()), "Backup/restore-specific settings effectively used for this operation (from the `SETTINGS` clause, including defaults). Sensitive settings are not exposed."},
        {"engine_settings", make_intrusive<DataTypeMap>(make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), make_intrusive<DataTypeString>()), "Settings effectively used by the backup engine's reader/writer (e.g. S3 `allow_native_copy`). Empty when the operation involves more than one engine that a flat map cannot represent: incremental backups and restores, lightweight snapshot restores, and non-internal `ON CLUSTER` operations."},
    };
}

void BackupLogElement::appendToBlock(MutableColumns & columns) const
{
    size_t i = 0;
    columns[i]->insert(getFQDNOrHostName());
    ++i;
    columns[i]->insert(VERSION_STRING);
    ++i;
    columns[i]->insert(SYSTEM_PROCESSOR);
    ++i;
    columns[i]->insert(DateLUT::instance().toDayNum(std::chrono::system_clock::to_time_t(event_time)).toUnderType());
    ++i;
    columns[i]->insert(std::chrono::system_clock::to_time_t(event_time));
    ++i;
    columns[i]->insert(event_time_usec);
    ++i;
    columns[i]->insert(id);
    ++i;
    columns[i]->insert(name_);
    ++i;
    columns[i]->insert(base_backup_name);
    ++i;
    columns[i]->insert(query_id);
    ++i;
    columns[i]->insert(static_cast<Int8>(status));
    ++i;
    columns[i]->insert(error_message);
    ++i;
    columns[i]->insert(static_cast<Decimal64>(start_time_us));
    ++i;
    columns[i]->insert(static_cast<Decimal64>(end_time_us));
    ++i;
    columns[i]->insert(num_files);
    ++i;
    columns[i]->insert(total_size);
    ++i;
    columns[i]->insert(num_entries);
    ++i;
    columns[i]->insert(uncompressed_size);
    ++i;
    columns[i]->insert(compressed_size);
    ++i;
    columns[i]->insert(num_read_files);
    ++i;
    columns[i]->insert(num_read_bytes);
    ++i;

    auto to_map_field = [](const std::map<String, String> & map)
    {
        Map map_field;
        map_field.reserve(map.size());
        for (const auto & [key, value] : map)
            map_field.push_back(Tuple{key, value});
        return map_field;
    };
    columns[i]->insert(to_map_field(settings));
    ++i;
    columns[i]->insert(to_map_field(engine_settings));
    ++i;
}

}
