#include <Storages/System/StorageSystemFileLogFiles.h>
#include <Storages/System/SystemTableSourceRegistry.h>

#if USE_FILELOG

#include <Access/ContextAccess.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Databases/IDatabase.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/FileLog/StorageFileLog.h>
#include <Storages/getEffectiveRowPolicyFilter.h>
#include <Storages/StorageProxy.h>

#include <sys/stat.h>


namespace DB
{

ColumnsDescription StorageSystemFileLogFiles::getColumnsDescription()
{
    return ColumnsDescription{
        {"database", make_intrusive<DataTypeString>(), "Database of the table with the FileLog engine."},
        {"table", make_intrusive<DataTypeString>(), "Name of the table with the FileLog engine."},
        {"file_name", make_intrusive<DataTypeString>(), "Name of the file in the directory of the table, the same as the `_filename` virtual column."},
        {"path", make_intrusive<DataTypeString>(), "Absolute path of the file."},
        {"inode", make_intrusive<DataTypeUInt64>(), "Inode of the file. The table tracks files by inode, so a renamed file keeps its row."},
        {"current_offset", make_intrusive<DataTypeUInt64>(),
         "Number of bytes of the file already read, or 0 if the file became smaller and is read again from its start. The next read starts at this offset."},
        {"file_size", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeUInt64>()),
         "Current size of the file. `file_size - current_offset` is the number of bytes not read yet. "
         "`NULL` if `path` no longer refers to `inode`, because the file was renamed or removed and the table has not processed it yet."},
        {"num_records_read", make_intrusive<DataTypeUInt64>(), "Number of records read from the file since the table was loaded. A record that is read again (for example, after `SYSTEM RESET FILELOG`) is counted again."},
        {"last_poll_time", make_intrusive<DataTypeDateTime>(),
         "Time when the table last started reading the file, including reads that returned nothing or failed."},
        {"last_exception", make_intrusive<DataTypeString>(),
         "Text of the most recent exception of a background read round (to materialized views) that included the file or failed while the file had unread bytes, "
         "or of the most recent failed attempt to open the file. It is kept after the file is consumed again. "
         "Empty unless the user has the `SELECT` privilege on the table and on `system.errors`, and when a row policy restricts either of them for the user, "
         "because the message can contain values of the records and of other tables that the materialized views read."},
        {"last_exception_time", make_intrusive<DataTypeDateTime>(), "Time of `last_exception`."},
        {"state",
         make_intrusive<DataTypeEnum8>(DataTypeEnum8::Values{
             {"consuming", 0},
             {"stuck", 1},
         }),
         "`stuck` if the file cannot be opened, or if a background read round failed while it included the file or the file had unread bytes and no later round that included the file succeeded; `consuming` otherwise."},
    };
}

void StorageSystemFileLogFiles::fillData(MutableColumns & res_columns, ContextPtr context, const ActionsDAG::Node *, std::vector<UInt8>) const
{
    const auto access = context->getAccess();
    const bool show_tables_granted = access->isGranted(AccessType::SHOW_TABLES);
    /// The message of an exception can quote values of the records and of any table that the materialized views read.
    /// `system.errors` shows the messages of all tables.
    const StorageID errors_id(DatabaseCatalog::SYSTEM_DATABASE, "errors");
    const auto errors_table = DatabaseCatalog::instance().tryGetTable(errors_id, context);
    const bool can_read_errors = errors_table && access->isGranted(AccessType::SELECT, errors_id.database_name, errors_id.table_name)
        && !isReadRestrictedByRowPolicies(*errors_table, errors_id, context);

    for (const auto & db : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        if (db.second->isExternal())
            continue;

        for (auto it = db.second->getTablesIterator(context, {}, /* skip_not_loaded */ true); it->isValid(); it->next())
        {
            const auto file_log = castStorage<StorageFileLog>(it->table(), DeferredTable::Skip);
            if (!file_log)
                continue;
            if (!show_tables_granted && !access->isGranted(AccessType::SHOW_TABLES, it->databaseName(), it->name()))
                continue;

            const bool can_read_exception = can_read_errors && access->isGranted(AccessType::SELECT, it->databaseName(), it->name())
                && !isReadRestrictedByRowPolicies(*file_log, StorageID(it->databaseName(), it->name()), context);

            for (const auto & [inode, statistics] : file_log->getFileStatistics())
            {
                const String path = file_log->getFullDataPath(statistics.file_name);

                struct stat file_stat{};
                const bool file_found = ::stat(path.c_str(), &file_stat) == 0 && file_stat.st_ino == inode;
                const auto file_size = static_cast<UInt64>(file_stat.st_size);

                size_t i = 0;
                res_columns[i]->insert(it->databaseName());
                ++i;
                res_columns[i]->insert(it->name());
                ++i;
                res_columns[i]->insert(statistics.file_name);
                ++i;
                res_columns[i]->insert(path);
                ++i;
                res_columns[i]->insert(inode);
                ++i;
                res_columns[i]->insert(file_found ? StorageFileLog::getReadOffset(statistics.offset, file_size) : statistics.offset);
                ++i;
                if (file_found)
                    res_columns[i]->insert(file_size);
                else
                    res_columns[i]->insertDefault();
                ++i;
                res_columns[i]->insert(statistics.num_records_read);
                ++i;
                res_columns[i]->insert(statistics.last_poll_time);
                ++i;
                if (can_read_exception && statistics.last_exception)
                    res_columns[i]->insert(*statistics.last_exception);
                else
                    res_columns[i]->insertDefault();
                ++i;
                res_columns[i]->insert(statistics.last_exception_time);
                ++i;
                res_columns[i]->insert(static_cast<Int8>(statistics.stuck || statistics.open_failed ? 1 : 0));
            }
        }
    }
}

}

/// Register the source file of this system table for `system.documentation`.
namespace DB { REGISTER_SYSTEM_TABLE_SOURCE(StorageSystemFileLogFiles) }

#endif
