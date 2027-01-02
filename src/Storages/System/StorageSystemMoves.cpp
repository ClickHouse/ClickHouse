#include <Interpreters/Context.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Core/ColumnsWithTypeAndName.h>
#include <DataTypes/DataTypeString.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/MergeTree/MovesList.h>
#include <Storages/System/StorageSystemMoves.h>
#include <Access/ContextAccess.h>
#include <Interpreters/DatabaseCatalog.h>


namespace DB
{

ColumnsDescription StorageSystemMoves::getColumnsDescription()
{
    return ColumnsDescription
    {
        {"database", make_intrusive<DataTypeString>(), "Name of the database."},
        {"table", make_intrusive<DataTypeString>(), "Name of the table containing moving data part."},
        {"elapsed", make_intrusive<DataTypeFloat64>(), "Time elapsed (in seconds) since data part movement started."},
        {"target_disk_name", make_intrusive<DataTypeString>(), "Name of disk to which the data part is moving."},
        {"target_disk_path", make_intrusive<DataTypeString>(), "Path to the mount point of the disk in the file system."},
        {"part_name", make_intrusive<DataTypeString>(), "Name of the data part being moved."},
        {"part_size", make_intrusive<DataTypeUInt64>(), "Data part size."},
        {"thread_id", make_intrusive<DataTypeUInt64>(), "Identifier of a thread performing the movement."},
    };
}


void StorageSystemMoves::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto access = context->getAccess();
    const bool check_access_for_tables = !access->isGranted(AccessType::SHOW_TABLES);
    /// The grants on the database for temporary tables are given to everyone, see `Context::getExternalTablesByGlobalName`.
    const auto own_temporary_tables = context->getExternalTablesByGlobalName();

    for (const auto & move : context->getMovesList().get())
    {
        if (check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, move.database, move.table))
            continue;

        if (move.database == DatabaseCatalog::TEMPORARY_DATABASE && !own_temporary_tables.contains(move.table))
            continue;

        size_t i = 0;
        res_columns[i]->insert(move.database);
        ++i;
        res_columns[i]->insert(move.table);
        ++i;
        res_columns[i]->insert(move.elapsed);
        ++i;
        res_columns[i]->insert(move.target_disk_name);
        ++i;
        res_columns[i]->insert(move.target_disk_path);
        ++i;
        res_columns[i]->insert(move.part_name);
        ++i;
        res_columns[i]->insert(move.part_size);
        ++i;
        res_columns[i]->insert(move.thread_id);
        ++i;
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemMoves) }
