#include <Columns/ColumnString.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Columns/ColumnArray.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeArray.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Context.h>
#include <Storages/System/StorageSystemReplicationQueue.h>
#include <Storages/StorageProxy.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/VirtualColumnUtils.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Access/ContextAccess.h>
#include <Common/typeid_cast.h>
#include <Databases/IDatabase.h>
#include <Storages/System/extractTablesFilter.h>


namespace DB
{


ColumnsDescription StorageSystemReplicationQueue::getColumnsDescription()
{
    return ColumnsDescription
    {
        /// Table properties.
        { "database",                make_intrusive<DataTypeString>(), "Name of the database."},
        { "table",                   make_intrusive<DataTypeString>(), "Name of the table."},
        { "replica_name",            make_intrusive<DataTypeString>(),
            "Replica name in ClickHouse Keeper. Different replicas of the same table have different names."},
        /// Constant element properties.
        { "position",                make_intrusive<DataTypeUInt32>(), "Position of the task in the queue."},
        { "node_name",               make_intrusive<DataTypeString>(), "Node name in ClickHouse Keeper."},
        { "type",                    make_intrusive<DataTypeString>(),
            "Type of the task in the queue, one of: "
            "• GET_PART — Get the part from another replica, "
            "• ATTACH_PART — Attach the part, possibly from our own replica (if found in the detached folder). "
            "You may think of it as a GET_PART with some optimizations as they're nearly identical, "
            "• MERGE_PARTS — Merge the parts, "
            "• DROP_RANGE — Delete the parts in the specified partition in the specified number range. "
            "• CLEAR_COLUMN — NOTE: Deprecated. Drop specific column from specified partition. "
            "• CLEAR_INDEX — NOTE: Deprecated. Drop specific index from specified partition. "
            "• REPLACE_RANGE — Drop a certain range of parts and replace them with new ones. "
            "• MUTATE_PART — Apply one or several mutations to the part. "
            "• ALTER_METADATA — Apply alter modification according to global /metadata and /columns paths."
        },
        { "create_time",             make_intrusive<DataTypeDateTime>(), "Date and time when the task was submitted for execution."},
        { "required_quorum",         make_intrusive<DataTypeUInt32>(), "The number of replicas waiting for the task to complete with confirmation of completion. This column is only relevant for the GET_PARTS task."},
        { "source_replica",          make_intrusive<DataTypeString>(), "Name of the source replica."},
        { "new_part_name",           make_intrusive<DataTypeString>(), "Name of the new part."},
        { "parts_to_merge",          make_intrusive<DataTypeArray>(make_intrusive<DataTypeString>()), "Names of parts to merge or update."},
        { "is_detach",               make_intrusive<DataTypeUInt8>(), "The flag indicates whether the DETACH_PARTS task is in the queue."},
        /// Processing status of item.
        { "is_currently_executing",  make_intrusive<DataTypeUInt8>(), "The flag indicates whether a specific task is being performed right now."},
        { "num_tries",               make_intrusive<DataTypeUInt32>(), "The number of failed attempts to complete the task."},
        { "last_exception",          make_intrusive<DataTypeString>(),
            "Text message about the last error that occurred (if any). "
            "Empty without the `SELECT` privilege on the table, or when a row policy or masking policy restricts the table for the user, "
            "because the message can contain the table's values."
        },
        { "last_exception_time",     make_intrusive<DataTypeDateTime>(), "Date and time when the last error occurred."},
        { "last_attempt_time",       make_intrusive<DataTypeDateTime>(), "Date and time when the task was last attempted."},
        { "num_postponed",           make_intrusive<DataTypeUInt32>(), "The number of times the action was postponed."},
        { "postpone_reason",         make_intrusive<DataTypeString>(), "The reason why the task was postponed."},
        { "last_postpone_time",      make_intrusive<DataTypeDateTime>(), "Date and time when the task was last postponed."},
        { "merge_type",              make_intrusive<DataTypeString>(), "Type of the current merge. Empty if it's a mutation."},
    };
}


Block StorageSystemReplicationQueue::getFilterSampleBlock() const
{
    return {
        { {}, make_intrusive<DataTypeString>(), "database" },
        { {}, make_intrusive<DataTypeString>(), "table" },
    };
}

void StorageSystemReplicationQueue::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8>) const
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

    StorageReplicatedMergeTree::LogEntriesData queue;
    String replica_name;

    for (size_t i = 0, tables_size = col_database_to_filter->size(); i < tables_size; ++i)
    {
        String database = (*col_database_to_filter)[i].safeGet<String>();
        String table = (*col_table_to_filter)[i].safeGet<String>();

        /// NOLINT(storage-cast): `replicated_tables` is filled with already resolved storages.
        auto & replicated_table = dynamic_cast<StorageReplicatedMergeTree &>(*replicated_tables[database][table]);
        replicated_table.getQueue(queue, replica_name);

        /// The message of an exception can quote values of the table's rows.
        /// Reads apply masking policies by the table's current name, so both names are checked.
        const bool can_read_exception = !queue.empty() && access->isGranted(AccessType::SELECT, database, table)
            && !isReadRestrictedByRowPolicies(replicated_table, StorageID(database, table), context)
            && !MergeTreeData::hasEnabledMaskingPolicies(StorageID(database, table), context)
            && !replicated_table.hasEnabledMaskingPolicies(context);

        for (size_t j = 0, queue_size = queue.size(); j < queue_size; ++j)
        {
            const auto & entry = queue[j];

            Array parts_to_merge;
            parts_to_merge.reserve(entry.source_parts.size());
            for (const auto & part_name : entry.source_parts)
                parts_to_merge.push_back(part_name);

            size_t col_num = 0;
            res_columns[col_num]->insert(database);
            ++col_num;
            res_columns[col_num]->insert(table);
            ++col_num;
            res_columns[col_num]->insert(replica_name);
            ++col_num;
            res_columns[col_num]->insert(j);
            ++col_num;
            res_columns[col_num]->insert(entry.znode_name);
            ++col_num;
            res_columns[col_num]->insert(entry.typeToString());
            ++col_num;
            res_columns[col_num]->insert(entry.create_time);
            ++col_num;
            res_columns[col_num]->insert(entry.quorum);
            ++col_num;
            res_columns[col_num]->insert(entry.source_replica);
            ++col_num;
            res_columns[col_num]->insert(entry.new_part_name);
            ++col_num;
            res_columns[col_num]->insert(parts_to_merge);
            ++col_num;
            res_columns[col_num]->insert(entry.detach);
            ++col_num;
            res_columns[col_num]->insert(entry.currently_executing);
            ++col_num;
            res_columns[col_num]->insert(entry.num_tries);
            ++col_num;
            res_columns[col_num]->insert(can_read_exception && entry.exception ? getExceptionMessage(entry.exception, true) : "");
            ++col_num;
            res_columns[col_num]->insert(entry.last_exception_time_ms / 1000ull);
            ++col_num;
            res_columns[col_num]->insert(UInt64(entry.last_attempt_time));
            ++col_num;
            res_columns[col_num]->insert(entry.num_postponed);
            ++col_num;
            res_columns[col_num]->insert(entry.postpone_reason);
            ++col_num;
            res_columns[col_num]->insert(UInt64(entry.last_postpone_time));
            ++col_num;

            if (entry.type == ReplicatedMergeTreeLogEntryData::Type::MERGE_PARTS)
            {
                res_columns[col_num]->insert(toString(entry.merge_type));
                ++col_num;
            }
            else
            {
                res_columns[col_num]->insertDefault();
                ++col_num;
            }
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemReplicationQueue) }
