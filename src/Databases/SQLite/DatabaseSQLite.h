#pragma once

#include "config.h"

#if USE_SQLITE
#include <Core/Names.h>
#include <Databases/DatabasesCommon.h>

#include <sqlite3.h>


namespace DB
{
struct AlterCommand;
class ASTStorage;

class DatabaseSQLite final : public DatabaseWithAltersOnDiskBase, WithContext
{
public:
    using SQLitePtr = std::shared_ptr<sqlite3>;

    DatabaseSQLite(ContextPtr context_, const String & database_name_, const ASTStorage * database_engine_define_,
                   bool is_attach_, const String & database_path_);

    String getEngineName() const override { return "SQLite"; }

    bool supportsDetachingTables() const override { return false; }

    bool shouldBeEmptyOnDetach() const override { return false; }

    bool isTableExist(const String & name, ContextPtr context) const override;

    StoragePtr tryGetTable(const String & name, ContextPtr context) const override;

    DatabaseTablesIteratorPtr getTablesIterator(ContextPtr context, const FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const override;

    bool empty() const override;

    void shutdown() override {}

protected:
    ASTPtr getCreateDatabaseQueryImpl() const override TSA_REQUIRES(mutex);
    ASTPtr getCreateTableQueryImpl(const String & table_name, ContextPtr context, bool throw_on_error) const override;

private:
    ASTPtr database_engine_define;

    String database_path;

    LoggerPtr log;

    /// Every metadata operation runs on a connection opened for that operation; see the comment in the
    /// definition. The connection never creates a missing database file.
    SQLitePtr openConnection() const;

    static bool checkSQLiteTable(sqlite3 * sqlite_db, const String & table_name);

    static NameSet fetchTablesList(sqlite3 * sqlite_db);

    StoragePtr fetchTable(const SQLitePtr & sqlite_db, const String & table_name, ContextPtr context, bool table_checked) const TSA_REQUIRES(mutex);

};

}

#endif
