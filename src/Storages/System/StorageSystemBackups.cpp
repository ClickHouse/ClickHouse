#include <Storages/System/StorageSystemBackups.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Backups/BackupsWorker.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypeMap.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Core/Field.h>
#include <Columns/ColumnsNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProfileEventsExt.h>
#include <Columns/ColumnsDateTime.h>


namespace DB
{

ColumnsDescription StorageSystemBackups::getColumnsDescription()
{
    auto low_cardinality_string = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());

    return ColumnsDescription
    {
        {"id", make_intrusive<DataTypeString>(), "Operation ID, can be either passed via SETTINGS id=... or be randomly generated UUID."},
        {"name", make_intrusive<DataTypeString>(), "Operation name, a string like `Disk('backups', 'my_backup')`"},
        {"base_backup_name", make_intrusive<DataTypeString>(), "Base Backup Operation name, a string like `Disk('backups', 'my_base_backup')`"},
        {"query_id", make_intrusive<DataTypeString>(), "Query ID of a query that started backup."},
        {"status", make_intrusive<DataTypeEnum8>(getBackupStatusEnumValues()), "Status of backup or restore operation."},
        {"error", make_intrusive<DataTypeString>(), "The error message if any."},
        {"start_time", make_intrusive<DataTypeDateTime64>(6), "The time when operation started."},
        {"end_time", make_intrusive<DataTypeDateTime64>(6), "The time when operation finished."},
        {"num_files", make_intrusive<DataTypeUInt64>(), "The number of files stored in the backup."},
        {"total_size", make_intrusive<DataTypeUInt64>(), "The total size of files stored in the backup."},
        {"num_entries", make_intrusive<DataTypeUInt64>(), "The number of entries in the backup, i.e. the number of files inside the folder if the backup is stored as a folder."},
        {"uncompressed_size", make_intrusive<DataTypeUInt64>(), "The uncompressed size of the backup."},
        {"compressed_size", make_intrusive<DataTypeUInt64>(), "The compressed size of the backup."},
        {"files_read", make_intrusive<DataTypeUInt64>(), "Returns the number of files read during RESTORE from this backup."},
        {"bytes_read", make_intrusive<DataTypeUInt64>(), "Returns the total size of files read during RESTORE from this backup."},
        {"ProfileEvents", make_intrusive<DataTypeMap>(low_cardinality_string, make_intrusive<DataTypeUInt64>()), "All the profile events captured during this operation."},
        {"settings", make_intrusive<DataTypeMap>(low_cardinality_string, make_intrusive<DataTypeString>()), "Backup/restore-specific settings effectively used for this operation (from the `SETTINGS` clause, including defaults). Sensitive settings are not exposed."},
        {"engine_settings", make_intrusive<DataTypeMap>(low_cardinality_string, make_intrusive<DataTypeString>()), "Settings effectively used by the backup engine's reader/writer (e.g. S3 `allow_native_copy`). Empty when the operation involves more than one engine that a flat map cannot represent: incremental backups and restores, lightweight snapshot restores, and non-internal `ON CLUSTER` operations."},
    };
}


void StorageSystemBackups::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    size_t column_index = 0;
    auto & column_id = assert_cast<ColumnString &>(*res_columns[column_index]);
    ++column_index;
    auto & column_name = assert_cast<ColumnString &>(*res_columns[column_index]);
    ++column_index;
    auto & column_base_backup_name = assert_cast<ColumnString &>(*res_columns[column_index]);
    ++column_index;
    auto & column_query_id = assert_cast<ColumnString &>(*res_columns[column_index]);
    ++column_index;
    auto & column_status = assert_cast<ColumnInt8 &>(*res_columns[column_index]);
    ++column_index;
    auto & column_error = assert_cast<ColumnString &>(*res_columns[column_index]);
    ++column_index;
    auto & column_start_time = assert_cast<ColumnDateTime64 &>(*res_columns[column_index]);
    ++column_index;
    auto & column_end_time = assert_cast<ColumnDateTime64 &>(*res_columns[column_index]);
    ++column_index;
    auto & column_num_files = assert_cast<ColumnUInt64 &>(*res_columns[column_index]);
    ++column_index;
    auto & column_total_size = assert_cast<ColumnUInt64 &>(*res_columns[column_index]);
    ++column_index;
    auto & column_num_entries = assert_cast<ColumnUInt64 &>(*res_columns[column_index]);
    ++column_index;
    auto & column_uncompressed_size = assert_cast<ColumnUInt64 &>(*res_columns[column_index]);
    ++column_index;
    auto & column_compressed_size = assert_cast<ColumnUInt64 &>(*res_columns[column_index]);
    ++column_index;
    auto & column_num_read_files = assert_cast<ColumnUInt64 &>(*res_columns[column_index]);
    ++column_index;
    auto & column_num_read_bytes = assert_cast<ColumnUInt64 &>(*res_columns[column_index]);
    ++column_index;
    auto & column_profile_events = assert_cast<ColumnMap &>(*res_columns[column_index]);
    ++column_index;
    auto & column_settings = assert_cast<ColumnMap &>(*res_columns[column_index]);
    ++column_index;
    auto & column_engine_settings = assert_cast<ColumnMap &>(*res_columns[column_index]);
    ++column_index;

    auto add_string_map = [](ColumnMap & column_map, const std::map<String, String> & map)
    {
        Map map_field;
        map_field.reserve(map.size());
        for (const auto & [key, value] : map)
            map_field.push_back(Tuple{key, value});
        column_map.insert(map_field);
    };

    auto add_row = [&](const BackupOperationInfo & info)
    {
        column_id.insertData(info.id.data(), info.id.size());
        column_name.insertData(info.name.data(), info.name.size());
        column_base_backup_name.insertData(info.base_backup_name.data(), info.base_backup_name.size());
        column_query_id.insertData(info.query_id.data(), info.query_id.size());
        column_status.insertValue(static_cast<Int8>(info.status));
        column_error.insertData(info.error_message.data(), info.error_message.size());
        column_start_time.insertValue(static_cast<Decimal64>(info.start_time_us));
        column_end_time.insertValue(static_cast<Decimal64>(info.end_time_us));
        column_num_files.insertValue(info.num_files);
        column_total_size.insertValue(info.total_size);
        column_num_entries.insertValue(info.num_entries);
        column_uncompressed_size.insertValue(info.uncompressed_size);
        column_compressed_size.insertValue(info.compressed_size);
        column_num_read_files.insertValue(info.num_read_files);
        column_num_read_bytes.insertValue(info.num_read_bytes);
        if (info.profile_counters)
            ProfileEvents::dumpToMapColumn(*info.profile_counters, &column_profile_events, true);
        else
            column_profile_events.insertDefault();
        add_string_map(column_settings, info.settings);
        add_string_map(column_engine_settings, info.engine_settings);
    };

    for (const auto & entry : context->getBackupsWorker().getAllInfos())
        add_row(entry);
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemBackups) }
