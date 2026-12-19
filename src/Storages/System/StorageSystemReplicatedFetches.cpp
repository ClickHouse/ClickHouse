#include <Columns/IColumn.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Storages/System/StorageSystemReplicatedFetches.h>
#include <Storages/MergeTree/ReplicatedFetchList.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Access/ContextAccess.h>

namespace DB
{

ColumnsDescription StorageSystemReplicatedFetches::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database", make_intrusive<DataTypeString>(), "Name of the database."},
        {"table", make_intrusive<DataTypeString>(), "Name of the table."},
        {"elapsed", make_intrusive<DataTypeFloat64>(), "The time elapsed (in seconds) since showing currently running background fetches started."},
        {"progress", make_intrusive<DataTypeFloat64>(), "The percentage of completed work from 0 to 1."},
        {"result_part_name", make_intrusive<DataTypeString>(),
            "The name of the part that will be formed as the result of showing currently running background fetches."},
        {"result_part_path", make_intrusive<DataTypeString>(),
            "Absolute path to the part that will be formed as the result of showing currently running background fetches."},
        {"partition_id", make_intrusive<DataTypeString>(), "ID of the partition."},
        {"total_size_bytes_compressed", make_intrusive<DataTypeUInt64>(), "The total size (in bytes) of the compressed data in the result part."},
        {"bytes_read_compressed", make_intrusive<DataTypeUInt64>(), "The number of compressed bytes read from the result part."},
        {"source_replica_path", make_intrusive<DataTypeString>(), "Absolute path to the source replica."},
        {"source_replica_hostname", make_intrusive<DataTypeString>(), "Hostname of the source replica."},
        {"source_replica_port", make_intrusive<DataTypeUInt16>(), "Port number of the source replica."},
        {"interserver_scheme", make_intrusive<DataTypeString>(), "Name of the interserver scheme."},
        {"URI", make_intrusive<DataTypeString>(), "Uniform resource identifier."},
        {"to_detached", make_intrusive<DataTypeUInt8>(),
            "The flag indicates whether the currently running background fetch is being performed using the TO DETACHED expression."},
        {"thread_id", make_intrusive<DataTypeUInt64>(), "Thread identifier."},
    };
}

void StorageSystemReplicatedFetches::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto access = context->getAccess();
    const bool check_access_for_tables = !access->isGranted(AccessType::SHOW_TABLES);

    for (const auto & fetch : context->getReplicatedFetchList().get())
    {
        if (check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, fetch.database, fetch.table))
            continue;

        size_t i = 0;
        res_columns[i]->insert(fetch.database);
        ++i;
        res_columns[i]->insert(fetch.table);
        ++i;
        res_columns[i]->insert(fetch.elapsed);
        ++i;
        res_columns[i]->insert(fetch.progress);
        ++i;
        res_columns[i]->insert(fetch.result_part_name);
        ++i;
        res_columns[i]->insert(fetch.result_part_path);
        ++i;
        res_columns[i]->insert(fetch.partition_id);
        ++i;
        res_columns[i]->insert(fetch.total_size_bytes_compressed);
        ++i;
        res_columns[i]->insert(fetch.bytes_read_compressed);
        ++i;
        res_columns[i]->insert(fetch.source_replica_path);
        ++i;
        res_columns[i]->insert(fetch.source_replica_hostname);
        ++i;
        res_columns[i]->insert(fetch.source_replica_port);
        ++i;
        res_columns[i]->insert(fetch.interserver_scheme);
        ++i;
        res_columns[i]->insert(fetch.uri);
        ++i;
        res_columns[i]->insert(fetch.to_detached);
        ++i;
        res_columns[i]->insert(fetch.thread_id);
        ++i;
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemReplicatedFetches) }
