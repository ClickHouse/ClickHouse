#include <Access/ContextAccess.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Columns/ColumnString.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Storages/System/extractTablesFilter.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Context.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/System/StorageSystemPartMovesBetweenShards.h>
#include <Storages/VirtualColumnUtils.h>
#include <Common/typeid_cast.h>


namespace DB
{


ColumnsDescription StorageSystemPartMovesBetweenShards::getColumnsDescription()
{
    return ColumnsDescription
    {
        /// Table properties.
        { "database",                make_intrusive<DataTypeString>(), "The name of the database where move is performed."},
        { "table",                   make_intrusive<DataTypeString>(), "The name of the table where move is performed."},

        /// Constant element properties.
        { "task_name",               make_intrusive<DataTypeString>(), "The name of the moving task."},
        { "task_uuid",               make_intrusive<DataTypeUUID>(), "The identifier of the moving task."},
        { "create_time",             make_intrusive<DataTypeDateTime>(), "The time when the task was created."},
        { "part_name",               make_intrusive<DataTypeString>(), "The name of the part which is in a process of moving."},
        { "part_uuid",               make_intrusive<DataTypeUUID>(), "The UUID of the part which is in a process of moving."},
        { "to_shard",                make_intrusive<DataTypeString>(), "The name of the destination shard."},
        { "dst_part_name",           make_intrusive<DataTypeString>(), "The result part name."},

        /// Processing status of item.
        { "update_time",             make_intrusive<DataTypeDateTime>(), "The last time update was performed."},
        { "state",                   make_intrusive<DataTypeString>(), "The current state of the move."},
        { "rollback",                make_intrusive<DataTypeUInt8>(), "The flag which indicated whether the operation was rolled back."},
        { "num_tries",               make_intrusive<DataTypeUInt32>(), "The number of tries to complete the operation."},
        { "last_exception",          make_intrusive<DataTypeString>(), "The last exception name if any."},
    };
}


Block StorageSystemPartMovesBetweenShards::getFilterSampleBlock() const
{
    return {
        { {}, make_intrusive<DataTypeString>(), "database" },
        { {}, make_intrusive<DataTypeString>(), "table" },
    };
}

void StorageSystemPartMovesBetweenShards::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8>) const
{
    const auto access = context->getAccess();
    const bool check_access_for_databases = !access->isGranted(AccessType::SHOW_TABLES);

    std::map<String, std::map<String, StoragePtr>> replicated_tables;
    /// Conditions on `database` and `table` act like an index: they keep the enumeration below
    /// from resolving every table of every database just to throw the rows away afterwards.
    const auto database_name_filter = extractNameFilter(predicate, "database", context);
    const auto table_name_filter = extractNameFilter(predicate, "table", context);

    for (const auto & db : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        if (database_name_filter && !database_name_filter(db.first))
            continue;

        /// Check if database can contain replicated tables
        if (db.second->isExternal())
            continue;

        const bool check_access_for_tables = check_access_for_databases && !access->isGranted(AccessType::SHOW_TABLES, db.first);

        auto iterator = db.second->getTablesIterator(context, table_name_filter, /* skip_not_loaded */ false);
        for (; iterator->isValid(); iterator->next())
        {
            auto table = castStorage<StorageReplicatedMergeTree>(iterator->table(), DeferredTable::Skip);
            if (!table)
                continue;
            if (check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, db.first, iterator->name()))
                continue;
            replicated_tables[db.first][iterator->name()] = table;
        }
    }


    MutableColumnPtr col_database_mut = ColumnString::create();
    MutableColumnPtr col_table_mut = ColumnString::create();

    for (auto & db : replicated_tables)
    {
        for (auto & table : db.second)
        {
            col_database_mut->insert(db.first);
            col_table_mut->insert(table.first);
        }
    }

    ColumnPtr col_database_to_filter = std::move(col_database_mut);
    ColumnPtr col_table_to_filter = std::move(col_table_mut);

    /// Determine what tables are needed by the conditions in the query.
    {
        Block filtered_block
        {
            { col_database_to_filter, make_intrusive<DataTypeString>(), "database" },
            { col_table_to_filter, make_intrusive<DataTypeString>(), "table" },
        };

        VirtualColumnUtils::filterBlockWithPredicate(predicate, filtered_block, context);

        if (!filtered_block.rows())
            return;

        col_database_to_filter = filtered_block.getByName("database").column;
        col_table_to_filter = filtered_block.getByName("table").column;
    }

    for (size_t i = 0, tables_size = col_database_to_filter->size(); i < tables_size; ++i)
    {
        String database = (*col_database_to_filter)[i].safeGet<String>();
        String table = (*col_table_to_filter)[i].safeGet<String>();

        /// NOLINT(storage-cast): `replicated_tables` is filled with already resolved storages.
        auto moves = dynamic_cast<StorageReplicatedMergeTree &>(*replicated_tables[database][table]).getPartMovesBetweenShardsEntries();

        for (auto & entry : moves)
        {
            size_t col_num = 0;

            /// Table properties.
            res_columns[col_num]->insert(database);
            ++col_num;
            res_columns[col_num]->insert(table);
            ++col_num;

            /// Constant element properties.
            res_columns[col_num]->insert(entry.znode_name);
            ++col_num;
            res_columns[col_num]->insert(entry.task_uuid);
            ++col_num;
            res_columns[col_num]->insert(entry.create_time);
            ++col_num;
            res_columns[col_num]->insert(entry.part_name);
            ++col_num;
            res_columns[col_num]->insert(entry.part_uuid);
            ++col_num;
            res_columns[col_num]->insert(entry.to_shard);
            ++col_num;
            res_columns[col_num]->insert(entry.dst_part_name);
            ++col_num;

            /// Processing status of item.
            res_columns[col_num]->insert(entry.update_time);
            ++col_num;
            res_columns[col_num]->insert(entry.state.toString());
            ++col_num;
            res_columns[col_num]->insert(entry.rollback);
            ++col_num;
            res_columns[col_num]->insert(entry.num_tries);
            ++col_num;
            res_columns[col_num]->insert(entry.last_exception_msg);
            ++col_num;
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemPartMovesBetweenShards) }
