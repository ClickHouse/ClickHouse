#include <Columns/ColumnString.h>
#include <Storages/System/SystemTableSourceRegistry.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Storages/System/StorageSystemDistributionQueue.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageDistributed.h>
#include <Storages/VirtualColumnUtils.h>
#include <Access/ContextAccess.h>
#include <Common/typeid_cast.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Databases/IDatabase.h>
#include <Storages/System/extractTablesFilter.h>

namespace DB
{


ColumnsDescription StorageSystemDistributionQueue::getColumnsDescription()
{
    return ColumnsDescription
    {
        { "database",              make_intrusive<DataTypeString>(), "Name of the database."},
        { "table",                 make_intrusive<DataTypeString>(), "Name of the table."},
        { "data_path",             make_intrusive<DataTypeString>(), "Path to the folder with local files."},
        { "is_blocked",            make_intrusive<DataTypeUInt8>(), "Flag indicates whether sending local files to the server is blocked."},
        { "error_count",           make_intrusive<DataTypeUInt64>(), "Number of errors."},
        { "data_files",            make_intrusive<DataTypeUInt64>(), "Number of local files in a folder."},
        { "data_compressed_bytes", make_intrusive<DataTypeUInt64>(), "Size of compressed data in local files, in bytes."},
        { "broken_data_files",            make_intrusive<DataTypeUInt64>(), "Number of files that has been marked as broken (due to an error)."},
        { "broken_data_compressed_bytes", make_intrusive<DataTypeUInt64>(), "Size of compressed data in broken files, in bytes."},
        { "last_exception",        make_intrusive<DataTypeString>(), "Text message about the last error that occurred (if any)."},
        { "last_exception_time",        make_intrusive<DataTypeDateTime>(), "Time when last exception occurred."},
    };
}

Block StorageSystemDistributionQueue::getFilterSampleBlock() const
{
    return {
        { {}, make_intrusive<DataTypeString>(), "database" },
        { {}, make_intrusive<DataTypeString>(), "table" },
    };
}

void StorageSystemDistributionQueue::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node * predicate, std::vector<UInt8>) const
{
    const auto access = context->getAccess();
    const bool check_access_for_databases = !access->isGranted(AccessType::SHOW_TABLES);

    std::map<String, std::map<String, StoragePtr>> tables;
    /// Conditions on `database` and `table` act like an index: they keep the enumeration below
    /// from resolving every table of every database just to throw the rows away afterwards.
    const auto database_name_filter = extractNameFilter(predicate, "database", context);
    const auto table_name_filter = extractNameFilter(predicate, "table", context);

    for (const auto & db : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        if (database_name_filter && !database_name_filter(db.first))
            continue;

        /// Check if database can contain distributed tables
        if (db.second->isExternal())
            continue;

        const bool check_access_for_tables = check_access_for_databases && !access->isGranted(AccessType::SHOW_TABLES, db.first);

        auto iterator = db.second->getTablesIterator(context, table_name_filter, /* skip_not_loaded */ false);
        for (; iterator->isValid(); iterator->next())
        {
            StoragePtr table = iterator->table();
            if (!table)
                continue;

            if (!dynamic_cast<const StorageDistributed *>(table.get()))
                continue;
            if (check_access_for_tables && !access->isGranted(AccessType::SHOW_TABLES, db.first, iterator->name()))
                continue;
            tables[db.first][iterator->name()] = table;
        }
    }


    MutableColumnPtr col_database_mut = ColumnString::create();
    MutableColumnPtr col_table_mut = ColumnString::create();

    for (auto & db : tables)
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

        auto & distributed_table = dynamic_cast<StorageDistributed &>(*tables[database][table]);

        for (const auto & status : distributed_table.getDirectoryQueueStatuses())
        {
            size_t col_num = 0;
            res_columns[col_num]->insert(database);
            ++col_num;
            res_columns[col_num]->insert(table);
            ++col_num;
            res_columns[col_num]->insert(status.path);
            ++col_num;
            res_columns[col_num]->insert(status.is_blocked);
            ++col_num;
            res_columns[col_num]->insert(status.error_count);
            ++col_num;
            res_columns[col_num]->insert(status.files_count);
            ++col_num;
            res_columns[col_num]->insert(status.bytes_count);
            ++col_num;
            res_columns[col_num]->insert(status.broken_files_count);
            ++col_num;
            res_columns[col_num]->insert(status.broken_bytes_count);
            ++col_num;

            if (status.last_exception)
            {
                res_columns[col_num]->insert(getExceptionMessage(status.last_exception, false));
                ++col_num;
            }
            else
            {
                res_columns[col_num]->insertDefault();
                ++col_num;
            }
            res_columns[col_num]->insert(static_cast<UInt32>(std::chrono::system_clock::to_time_t(status.last_exception_time)));
            ++col_num;
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemDistributionQueue) }
