#include <Interpreters/Context.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/DataTypeString.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/System/StorageSystemMerges.h>
#include <Access/ContextAccess.h>
#include <Interpreters/DatabaseCatalog.h>


namespace DB
{

namespace
{

/// The values of the `state` column.
enum class MergeState : int8_t
{
    Running = 0,
    WaitingForPoolSlot = 1,
};

}

ColumnsDescription StorageSystemMerges::getColumnsDescription()
{
    auto state_type = make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values
    {
        {"Running", static_cast<Int8>(MergeState::Running)},
        {"WaitingForPoolSlot", static_cast<Int8>(MergeState::WaitingForPoolSlot)},
    });

    return ColumnsDescription
    {
        {"database", make_intrusive<DataTypeString>(), "The name of the database the table is in."},
        {"table", make_intrusive<DataTypeString>(), "Table name."},
        {"elapsed", make_intrusive<DataTypeFloat64>(), "The time elapsed (in seconds) since the merge started. For a merge that has not started yet, because it waits for a free slot of the background pool, it is the time elapsed since the merge was assigned."},
        {"progress", make_intrusive<DataTypeFloat64>(), "The percentage of completed work from 0 to 1."},
        {"num_parts", make_intrusive<DataTypeUInt64>(), "The number of parts to be merged."},
        {"source_part_names", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The list of source parts names."},
        {"result_part_name", make_intrusive<DataTypeString>(), "The name of the part that will be formed as the result of merging."},
        {"source_part_paths", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The list of paths for each source part."},
        {"result_part_path", make_intrusive<DataTypeString>(), "The path of the part that will be formed as the result of merging."},
        {"partition_id", make_intrusive<DataTypeString>(), "The identifier of the partition where the merge is happening."},
        {"partition", make_intrusive<DataTypeString>(), "The name of the partition"},
        {"is_mutation", make_intrusive<DataTypeUInt8>(), "1 if this process is a part mutation."},
        {"total_size_bytes_compressed", make_intrusive<DataTypeUInt64>(), "The total size of the compressed data in the merged chunks."},
        {"total_size_bytes_uncompressed", make_intrusive<DataTypeUInt64>(), "The total size of compressed data in the merged chunks."},
        {"total_size_marks", make_intrusive<DataTypeUInt64>(), "The total number of marks in the merged parts."},
        {"bytes_read_uncompressed", make_intrusive<DataTypeUInt64>(), "Number of bytes read, uncompressed."},
        {"rows_read", make_intrusive<DataTypeUInt64>(), "Number of rows read."},
        {"bytes_written_uncompressed", make_intrusive<DataTypeUInt64>(), "Number of bytes written, uncompressed."},
        {"rows_written", make_intrusive<DataTypeUInt64>(), "Number of rows written."},
        {"columns_written", make_intrusive<DataTypeUInt64>(), "Number of columns written (for Vertical merge algorithm)."},
        {"memory_usage", make_intrusive<DataTypeUInt64>(), "Memory consumption of the merge process."},
        {"thread_id", make_intrusive<DataTypeUInt64>(), "The ID of the thread that executes the merge. Zero if the merge waits for a free slot of the background pool."},
        {"merge_type", make_intrusive<DataTypeString>(), "The type of current merge. Empty if it's a mutation."},
        {"merge_algorithm", make_intrusive<DataTypeString>(), "The algorithm used in current merge. Empty if it's a mutation."},
        {"current_projection", make_intrusive<DataTypeString>(), "The name of the projection currently being merged or rebuilt. Empty if not in the projection merge stage."},
        {"current_projection_progress", make_intrusive<DataTypeFloat64>(), "The progress of the current projection merge from 0 to 1."},
        {"current_projection_parts_merging", make_intrusive<DataTypeUInt64>(), "The number of projection parts currently being merged."},
        {"current_projection_parts_remaining", make_intrusive<DataTypeUInt64>(), "The number of projection parts remaining to be merged for the current projection."},
        {"projections_completed", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The list of projections that have been merged or rebuilt so far."},
        {"projections_remaining", make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "The list of projections that still need to be merged or rebuilt."},
        {"state", std::move(state_type), "The state of the merge. `Running`: a thread is executing the merge. "
            "`WaitingForPoolSlot`: the merge is not being executed at the moment, because it waits for a free slot of the background pool. "
            "The pool accepts more merges and mutations than it has threads (see the server settings `background_pool_size` and `background_merges_mutations_concurrency_ratio`) "
            "and executes them in steps, so a merge or mutation waits in the queue of the pool for a free thread after it is assigned and between its steps. "
            "A merge of an `OPTIMIZE` query, which is executed by the query itself, is in this state while the query waits until the pool is able to accept one more merge. "
            "A merge or mutation of a replicated table is listed from the moment the replica has taken its entry of the replication queue for execution, if the replica has all the source parts. "
            "When the replica starts to execute the entry, it may still decide to fetch the result from another replica instead, and the merge is not listed any more then."},
    };
}


void StorageSystemMerges::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto access = context->getAccess();
    const bool check_access_for_tables = !access->isGranted(AccessType::SHOW_TABLES);
    /// The grants on the database for temporary tables are given to everyone, see `Context::getExternalTablesByGlobalName`.
    const auto own_temporary_tables = context->getExternalTablesByGlobalName();

    for (const auto & merge : context->getMergeList().get())
    {
        if (check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, merge.database, merge.table))
            continue;

        if (merge.database == DatabaseCatalog::TEMPORARY_DATABASE && !own_temporary_tables.contains(merge.table))
            continue;

        size_t i = 0;
        res_columns[i]->insert(merge.database);
        ++i;
        res_columns[i]->insert(merge.table);
        ++i;
        res_columns[i]->insert(merge.elapsed);
        ++i;
        res_columns[i]->insert(merge.progress);
        ++i;
        res_columns[i]->insert(merge.num_parts);
        ++i;
        res_columns[i]->insert(merge.source_part_names);
        ++i;
        res_columns[i]->insert(merge.result_part_name);
        ++i;
        res_columns[i]->insert(merge.source_part_paths);
        ++i;
        res_columns[i]->insert(merge.result_part_path);
        ++i;
        res_columns[i]->insert(merge.partition_id);
        ++i;
        res_columns[i]->insert(merge.partition);
        ++i;
        res_columns[i]->insert(merge.is_mutation);
        ++i;
        res_columns[i]->insert(merge.total_size_bytes_compressed);
        ++i;
        res_columns[i]->insert(merge.total_size_bytes_uncompressed);
        ++i;
        res_columns[i]->insert(merge.total_size_marks);
        ++i;
        res_columns[i]->insert(merge.bytes_read_uncompressed);
        ++i;
        res_columns[i]->insert(merge.rows_read);
        ++i;
        res_columns[i]->insert(merge.bytes_written_uncompressed);
        ++i;
        res_columns[i]->insert(merge.rows_written);
        ++i;
        res_columns[i]->insert(merge.columns_written);
        ++i;
        res_columns[i]->insert(merge.memory_usage);
        ++i;
        res_columns[i]->insert(merge.thread_id);
        ++i;
        if (!merge.is_mutation)
        {
            res_columns[i]->insert(merge.merge_type);
            ++i;
            res_columns[i]->insert(merge.merge_algorithm);
            ++i;
        }
        else
        {
            res_columns[i]->insertDefault();
            ++i;
            res_columns[i]->insertDefault();
            ++i;
        }
        res_columns[i]->insert(merge.current_projection);
        ++i;
        res_columns[i]->insert(merge.current_projection_progress);
        ++i;
        res_columns[i]->insert(merge.current_projection_parts_merging);
        ++i;
        res_columns[i]->insert(merge.current_projection_parts_remaining);
        ++i;
        res_columns[i]->insert(merge.projections_completed);
        ++i;
        res_columns[i]->insert(merge.projections_remaining);
        ++i;
        res_columns[i]->insert(static_cast<Int8>(merge.is_waiting_for_pool_slot ? MergeState::WaitingForPoolSlot : MergeState::Running));
        ++i;
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemMerges) }
