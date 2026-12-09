#pragma once

#include "config.h"

#if USE_MYSQL

#include <Databases/DatabaseAtomic.h>
#include <Storages/MySQL/MySQLReplicationConnection.h>
#include <Storages/MySQL/MySQLReplicationHandler.h>


namespace DB
{

class ContextAccessWrapper;
struct MaterializedMySQLSettings;
class StorageMaterializedMySQL;

/** A database which is a replica of a database of MySQL.
  *
  * The tables of the database are `ReplacingMergeTree` tables, which are created, changed and filled
  * by `MySQLReplicationHandler` from what it reads from MySQL. The queries see them through `StorageMaterializedMySQL`,
  * which shows the data as it is in MySQL. Whether a query gets a table itself or its view is decided by the context:
  * the internal queries (of the replication, of the merges and so on) work with the tables themselves.
  *
  * The tables cannot be created, dropped or renamed by the queries: they follow the tables of MySQL.
  * `DETACH TABLE ... PERMANENTLY` stops the replication of a table, `SYSTEM RESTART REPLICA` reads a table
  * from MySQL again, and the lists of the tables in the settings of the database can be changed.
  */
class DatabaseMaterializedMySQL final : public DatabaseAtomic
{
public:
    DatabaseMaterializedMySQL(
        ContextPtr context_,
        const String & database_name_,
        const String & metadata_path_,
        UUID uuid_,
        const MySQLReplication::ConnectionParameters & connection_parameters_,
        std::unique_ptr<MaterializedMySQLSettings> settings_,
        ASTPtr table_overrides_);

    ~DatabaseMaterializedMySQL() override;

    String getEngineName() const override { return "MaterializedMySQL"; }

    LoadTaskPtr startupDatabaseAsync(AsyncLoader & async_loader, LoadJobSet startup_after, LoadingStrictnessLevel mode) override;
    void waitDatabaseStarted() const override;
    void stopLoading() override;

    /// The tables into which the tables of MySQL are being read are tables only for the engine itself, for the code
    /// of the database (and for a query which drops the database). For the queries of the users they do not exist,
    /// whatever way a query asks about a table: they are not found by the name, are not listed, and have no definition.
    static bool isHiddenTable(const String & table_name, const ContextPtr & local_context);

    bool isTableExist(const String & name, ContextPtr local_context) const override;
    StoragePtr tryGetTable(const String & name, ContextPtr local_context) const override;
    DatabaseTablesIteratorPtr getTablesIterator(
        ContextPtr local_context, const FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const override;
    /// The iterator of the tables gives the `ReplacingMergeTree` tables: this is what the system tables, the metrics
    /// and the backups need. The ones which read the data through the iterator call this method.
    StoragePtr getTableForRead(const String & table_name, const StoragePtr & table, ContextPtr local_context) const override;

    void createTable(ContextPtr local_context, const String & table_name, const StoragePtr & table, const ASTPtr & query) override;
    void dropTable(ContextPtr local_context, const String & table_name, bool sync) override;
    StoragePtr detachTable(ContextPtr local_context, const String & table_name) override;
    void detachTablePermanently(ContextPtr local_context, const String & table_name) override;
    void renameTable(
        ContextPtr local_context, const String & table_name, IDatabase & to_database, const String & to_table_name,
        bool exchange, bool dictionary) override;

    /// A backup has the tables as they are in ClickHouse. It is refused if it would not have what MySQL has
    /// without telling it: while a table is being read from MySQL or its replication has stopped.
    std::vector<std::pair<ASTPtr, StoragePtr>> getTablesForBackup(const FilterByNameFunction & filter, const ContextPtr & local_context) const override;
    void createTableRestoredFromBackup(
        const ASTPtr & create_table_query, ContextMutablePtr local_context,
        std::shared_ptr<IRestoreCoordination> restore_coordination, UInt64 timeout_ms) override;

    bool hasReplicationThread() const override { return true; }
    void stopReplication() override;
    void applySettingsChanges(const SettingsChanges & settings_changes, ContextPtr query_context) override;

    void shutdown() override;
    void drop(ContextPtr local_context) override;

    /// `SYSTEM SYNC DATABASE REPLICA`: waits until everything which is committed in MySQL by now is in the tables.
    void waitUntilSynchronized(UInt64 timeout_ms, ContextPtr query_context);
    /// `SYSTEM RESTART REPLICA`: reads a table from MySQL again.
    void restartTable(const String & table_name);

    MaterializedMySQLDatabaseInfo getReplicationInfo() const;

    /// Whether the user is allowed to see the messages of the replication of the database (`last_error`, the reasons why
    /// the tables are broken or skipped): they can have the statements from the binary log with the values of the rows,
    /// so they are shown only to the users who can read every row of every table of the database: who have `SELECT`
    /// on the database and no row policy on it or on any of its tables (`table_names`).
    static bool replicationMessagesAreVisible(const ContextAccessWrapper & access, const String & database, const Names & table_names);

    /// The lists of the tables which are replicated and which are not, as the settings have them now.
    std::pair<NameSet, NameSet> getTablesLists() const;

protected:
    ASTPtr getCreateTableQueryImpl(const String & table_name, ContextPtr local_context, bool throw_on_error) const override;

private:
    MySQLReplication::ConnectionParameters connection_parameters;
    /// The settings are changed by `ALTER DATABASE ... MODIFY SETTING` and by `DETACH TABLE ... PERMANENTLY`, which hold
    /// different locks: the mutex is for a change of the settings together with the metadata of the database on disk.
    mutable std::mutex settings_mutex;
    std::unique_ptr<MaterializedMySQLSettings> settings;
    ASTPtr table_overrides;

    /// It is made when the database is started and lives until the database is destroyed.
    std::shared_ptr<MySQLReplicationHandler> getHandler() const;
    /// For the queries about the replication: waits until the database is started, and throws if the replication is not.
    std::shared_ptr<MySQLReplicationHandler> getStartedHandler() const;

    void checkTableIsNotDetachedPermanently(const String & table_name) const;

    mutable std::mutex handler_mutex;
    std::shared_ptr<MySQLReplicationHandler> handler TSA_GUARDED_BY(handler_mutex);
    bool replication_stopped TSA_GUARDED_BY(handler_mutex) = false;

    LoadTaskPtr startup_replication_task TSA_GUARDED_BY(handler_mutex);
};

}

#endif
