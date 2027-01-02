#include <Columns/ColumnString.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/StorageProxy.h>
#include <Storages/System/StorageSystemIcebergMetadataLogEntries.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/getIcebergTableCandidates.h>

/// Iceberg specs mention that the timestamps are stored in ms: https://iceberg.apache.org/spec/#table-metadata-fields
static constexpr auto TIME_SCALE = 3;

namespace DB
{

namespace Setting
{
extern const SettingsSeconds lock_acquire_timeout;
extern const SettingsBool use_iceberg_metadata_files_cache;
extern const SettingsBool database_datalake_require_metadata_access;
}

namespace ErrorCodes
{
extern const int ASYNC_LOAD_WAIT_FAILED;
}

ColumnsDescription StorageSystemIcebergMetadataLogEntries::getColumnsDescription()
{
    return ColumnsDescription{
        {"database", make_intrusive<DataTypeString>(), "Database name."},
        {"table", make_intrusive<DataTypeString>(), "Table name."},
        {"timestamp", make_intrusive<DataTypeDateTime64>(TIME_SCALE), "Date & time when this metadata file was made current."},
        {"file", make_intrusive<DataTypeString>(), "Path of the metadata file."},
        {"latest_snapshot_id",
         make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
         "Id of the latest snapshot at the time of this metadata file."},
        {"latest_schema_id", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt32>()), "Schema id of the latest snapshot."},
        {"latest_sequence_number",
         make_intrusive<DataTypeNullable>(make_intrusive<DataTypeInt64>()),
         "Sequence number of the latest snapshot."}};
}

void StorageSystemIcebergMetadataLogEntries::fillData(
    MutableColumns & res_columns,
    ContextPtr context,
    const ActionsDAG::Node * predicate,
    std::vector<UInt8>) const
{
#if USE_AVRO
    ContextMutablePtr context_copy = Context::createCopy(context);
    Settings settings_copy = context_copy->getSettingsCopy();
    settings_copy[Setting::use_iceberg_metadata_files_cache] = false;
    context_copy->setSettings(settings_copy);

    auto log = getLogger("SystemIcebergMetadataLogEntries");

    auto add_metadata_log_entries = [&](const String & database_name, const String & table_name, StoragePtr & storage)
    {
        TableLockHolder lock
            = storage->tryLockForShare(context_copy->getCurrentQueryId(), context_copy->getSettingsRef()[Setting::lock_acquire_timeout]);
        if (!lock)
            /// Table was dropped while acquiring the lock, skipping table
            return;

        auto object_storage = castStorage<StorageObjectStorage>(storage, DeferredTable::Skip);

        if (!object_storage || !object_storage->isIcebergStorage())
        {
            LOG_DEBUG(log, "Skipping {}.{} (engine {}): not a loaded Iceberg table", database_name, table_name, storage->getName());
            return;
        }

        if (auto iceberg_metadata = std::dynamic_pointer_cast<IcebergMetadata>(object_storage->getExternalMetadata(context_copy));
            iceberg_metadata)
        {
            IcebergMetadata::IcebergMetadataLogEntries iceberg_metadata_log_entries = iceberg_metadata->getMetadataLogEntries(context_copy);

            for (const auto & iceberg_metadata_log_entry : iceberg_metadata_log_entries)
            {
                size_t column_index = 0;
                res_columns[column_index]->insert(database_name);
                ++column_index;
                res_columns[column_index]->insert(table_name);
                ++column_index;
                res_columns[column_index]->insert(iceberg_metadata_log_entry.timestamp);
                ++column_index;
                res_columns[column_index]->insert(iceberg_metadata_log_entry.file);
                ++column_index;

                if (iceberg_metadata_log_entry.latest_snapshot_id)
                {
                    res_columns[column_index]->insert(*iceberg_metadata_log_entry.latest_snapshot_id);
                    ++column_index;
                }
                else
                {
                    res_columns[column_index]->insertDefault();
                    ++column_index;
                }

                if (iceberg_metadata_log_entry.latest_schema_id)
                {
                    res_columns[column_index]->insert(*iceberg_metadata_log_entry.latest_schema_id);
                    ++column_index;
                }
                else
                {
                    res_columns[column_index]->insertDefault();
                    ++column_index;
                }

                if (iceberg_metadata_log_entry.latest_sequence_number)
                {
                    res_columns[column_index]->insert(*iceberg_metadata_log_entry.latest_sequence_number);
                    ++column_index;
                }
                else
                {
                    res_columns[column_index]->insertDefault();
                    ++column_index;
                }
            }
        }
    };

    const auto filtered_block = getIcebergTableCandidates(predicate, context_copy);
    const auto & databases = assert_cast<const ColumnString &>(*filtered_block.getByName("database").column);
    const auto & tables = assert_cast<const ColumnString &>(*filtered_block.getByName("table").column);

    const bool rethrow_table_exception = settings_copy[Setting::database_datalake_require_metadata_access];

    for (size_t i = 0; i < databases.size(); ++i)
    {
        const String database_name{databases.getDataAt(i)};
        const String table_name{tables.getDataAt(i)};

        DatabasePtr database = DatabaseCatalog::instance().tryGetDatabase(database_name);
        if (!database)
            continue;

        StoragePtr storage;

        try
        {
            storage = database->tryGetTable(table_name, context_copy);
            if (!storage)
            {
                LOG_DEBUG(log, "Skipping {}.{}: table unavailable", database_name, table_name);
                continue;
            }
        }
        catch (...)
        {
            /// A table that failed to load or start up.
            if (getCurrentExceptionCode() == ErrorCodes::ASYNC_LOAD_WAIT_FAILED)
                continue;

            if (rethrow_table_exception)
                throw;

            tryLogCurrentException(log, fmt::format("Ignoring broken table {}.{}", database_name, table_name));
            continue;
        }

        add_metadata_log_entries(database_name, table_name, storage);
    }
#else
    UNUSED(res_columns, context, predicate);
#endif
}

Block StorageSystemIcebergMetadataLogEntries::getFilterSampleBlock() const
{
#if USE_AVRO
    return {
        {{}, make_intrusive<DataTypeString>(), "database"},
        {{}, make_intrusive<DataTypeString>(), "table"},
    };
#else
    return {};
#endif
}
}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemIcebergMetadataLogEntries) }
