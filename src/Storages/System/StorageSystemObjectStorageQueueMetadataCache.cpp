#include <Storages/System/StorageSystemObjectStorageQueueMetadataCache.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#include <Access/ContextAccess.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeMap.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProfileEventsExt.h>
#include <Storages/ObjectStorageQueue/ObjectStorageQueueMetadata.h>
#include <Storages/StreamingStorageRegistry.h>
#include <Storages/ObjectStorageQueue/StorageObjectStorageQueue.h>
#include <Disks/IDisk.h>


namespace DB
{

template <ObjectStorageType type>
ColumnsDescription StorageSystemObjectStorageQueueMetadataCache<type>::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"zookeeper_path", make_intrusive<DataTypeString>(), "Path in zookeeper to metadata"},
        {"file_path", make_intrusive<DataTypeString>(), "File path of a file which is being processed"},
        {"file_name", make_intrusive<DataTypeString>(), "File name of a file which is being processed"},
        {"rows_processed", make_intrusive<DataTypeUInt64>(), "Currently processed number of rows"},
        {"status", make_intrusive<DataTypeString>(), "Status of processing: Processed, Processing, Failed, "
            "or None for a file which the cache knows but has no state for, e.g. a file whose processing was reset. "
            "A non-null `processing_observed_in_keeper_time` means that the `Processing` status was not set by the processor "
            "which holds the file, but read from keeper"},
        {"processing_start_time", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()), "Time at which processing of the file started"},
        {"processing_end_time", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()), "Time at which processing of the file ended"},
        {"exception", make_intrusive<DataTypeString>(), "Exception which happened during processing. "
            "Always the one of the last attempt of this server, never the one which keeper stores for the file"},
        {"processing_observed_in_keeper_time", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()),
            "Time at which a processor of this server failed to take the file and read the `Processing` status from keeper "
            "instead of setting it itself. Usually the file is held by another server, but it can also be held by a processor "
            "of this server which had just taken it. In either case `rows_processed`, `processing_start_time`, "
            "`processing_end_time` and `exception` describe the last attempt of this server to process the file, "
            "not the processing which holds it now"},
    };
}

template <ObjectStorageType type>
StorageSystemObjectStorageQueueMetadataCache<type>::StorageSystemObjectStorageQueueMetadataCache(const StorageID & table_id_)
    : IStorageSystemOneBlock(table_id_, getColumnsDescription())
{
}

template <ObjectStorageType type>
void StorageSystemObjectStorageQueueMetadataCache<type>::fillData(MutableColumns & res_columns, ContextPtr, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    for (const auto & [zookeeper_path, metadata] : ObjectStorageQueueMetadataFactory::instance().getAll())
    {
        if (type != metadata->getType())
            continue;

        auto cache = metadata->getFileStatusesCache().dump();
        for (const auto & [_, file_status] : cache)
        {
            size_t i = 0;
            res_columns[i]->insert(zookeeper_path);
            ++i;
            const auto file_path = file_status->path;
            res_columns[i]->insert(file_path);
            ++i;
            res_columns[i]->insert(std::filesystem::path(file_path).filename().string());
            ++i;

            res_columns[i]->insert(file_status->processed_rows.load());
            ++i;
            res_columns[i]->insert(magic_enum::enum_name(file_status->state.load()));
            ++i;

            if (file_status->processing_start_time)
            {
                res_columns[i]->insert(file_status->processing_start_time.load());
                ++i;
            }
            else
            {
                res_columns[i]->insertDefault();
                ++i;
            }
            if (file_status->processing_end_time)
            {
                res_columns[i]->insert(file_status->processing_end_time.load());
                ++i;
            }
            else
            {
                res_columns[i]->insertDefault();
                ++i;
            }

            res_columns[i]->insert(file_status->getException());
            ++i;

            if (file_status->processing_observed_in_keeper_time)
            {
                res_columns[i]->insert(file_status->processing_observed_in_keeper_time.load());
                ++i;
            }
            else
            {
                res_columns[i]->insertDefault();
                ++i;
            }
        }
    }
}

template class StorageSystemObjectStorageQueueMetadataCache<ObjectStorageType::S3>;
template class StorageSystemObjectStorageQueueMetadataCache<ObjectStorageType::Azure>;

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemObjectStorageQueueMetadataCache<ObjectStorageType::Azure>) }
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemObjectStorageQueueMetadataCache<ObjectStorageType::S3>) }
