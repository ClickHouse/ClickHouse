#include <mutex>
#include <Columns/ColumnString.h>
#include <Core/Field.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Processors/LimitTransform.h>
#include <Processors/Port.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromSystemNumbersStep.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeConfiguration.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/Constant.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadata.h>
#include <Storages/ObjectStorage/DataLakes/Iceberg/SnapshotSummary.h>
#include <Storages/ObjectStorage/StorageObjectStorage.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageProxy.h>
#include <Storages/System/StorageSystemIcebergHistory.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/getIcebergTableCandidates.h>

#if USE_AVRO
#include <base/EnumReflection.h>
#endif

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

ColumnsDescription StorageSystemIcebergHistory::getColumnsDescription()
{
    auto operation_column_description = make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values{
        {"UNKNOWN", static_cast<Int8>(-1)},
#if USE_AVRO
        {"APPEND", static_cast<Int8>(Iceberg::SnapshotSummaryOperation::APPEND)},
        {"OVERWRITE", static_cast<Int8>(Iceberg::SnapshotSummaryOperation::OVERWRITE)},
        {"REPLACE", static_cast<Int8>(Iceberg::SnapshotSummaryOperation::REPLACE)},
        {"DELETE", static_cast<Int8>(Iceberg::SnapshotSummaryOperation::DELETE)},
#endif
    });

    return ColumnsDescription{
        {"database", make_intrusive<DataTypeString>(), "Database name."},
        {"table", make_intrusive<DataTypeString>(), "Table name."},
        {"made_current_at",
         make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime64>(TIME_SCALE)),
         "Date & time when this snapshot was made current snapshot"},
        {"snapshot_id", make_intrusive<DataTypeUInt64>(), "Snapshot id which is used to identify a snapshot."},
        {"parent_id", make_intrusive<DataTypeUInt64>(), "Parent id of this snapshot."},
        {"is_current_ancestor",
         make_intrusive<DataTypeUInt8>(),
         "Flag that indicates if this snapshot is an ancestor of the current snapshot."},
        {"operation",
         std::move(operation_column_description),
         "Snapshot operation (APPEND, OVERWRITE, DELETE, REPLACE and UNKNOWN). The UNKNOWN status means either that we were unable to read "
         "the summary or that it is empty (it's optional for v1). The correct 'operation' field is required"},
        {"summary",
         make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeString>()),
         "Snapshot summary fields"}};
}

void StorageSystemIcebergHistory::fillData(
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

    auto log = getLogger("SystemIcebergHistory");

    auto try_add_history_record = [&](const String & database_name, const String & table_name, StoragePtr & storage)
    {
        IcebergMetadata::IcebergHistory iceberg_history_items;

        /// Unfortunately this try/catch is unavoidable. Iceberg tables can be broken in arbitrary way, it's impossible
        /// to handle properly all possible errors which we can get when attempting to read metadata of iceberg table
        try
        {
            TableLockHolder lock = storage->tryLockForShare(
                context_copy->getCurrentQueryId(), context_copy->getSettingsRef()[Setting::lock_acquire_timeout]);
            if (!lock)
                // Table was dropped while acquiring the lock, skipping table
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
                iceberg_history_items = iceberg_metadata->getHistory(context_copy);
            }
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Ignoring broken table {}.{}", database_name, table_name));
            return;
        }

        /// Not under the catch: a failed insert must fail the query instead of leaving the columns with different sizes.
        for (auto & iceberg_history_item : iceberg_history_items)
        {
            size_t column_index = 0;
            res_columns[column_index]->insert(database_name);
            ++column_index;
            res_columns[column_index]->insert(table_name);
            ++column_index;
            res_columns[column_index]->insert(iceberg_history_item.made_current_at);
            ++column_index;
            res_columns[column_index]->insert(iceberg_history_item.snapshot_id);
            ++column_index;
            res_columns[column_index]->insert(iceberg_history_item.parent_id);
            ++column_index;
            res_columns[column_index]->insert(iceberg_history_item.is_current_ancestor);
            ++column_index;

            if (!iceberg_history_item.snapshot_summary)
            {
                res_columns[column_index]->insert(Int8(-1));
                ++column_index;
                res_columns[column_index]->insertDefault();
                ++column_index;
            }
            else
            {
                const auto & snapshot_summary = iceberg_history_item.snapshot_summary;
                res_columns[column_index]->insert(snapshot_summary->getOperation());
                ++column_index;
                res_columns[column_index]->insert(snapshot_summary->toMap());
                ++column_index;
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

        try_add_history_record(database_name, table_name, storage);
    }
#else
    UNUSED(res_columns, context, predicate);
#endif
}
Block StorageSystemIcebergHistory::getFilterSampleBlock() const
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
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemIcebergHistory) }
