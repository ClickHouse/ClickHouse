#pragma once

#include "config.h"

#if USE_LIBPQXX

#include <Storages/PostgreSQL/PostgreSQLReplicationHandler.h>

#include <Databases/DatabasesCommon.h>
#include <Core/BackgroundSchedulePoolTaskHolder.h>
#include <Parsers/ASTCreateQuery.h>
#include <Databases/IDatabase.h>
#include <Databases/DatabaseOnDisk.h>
#include <Databases/DatabaseAtomic.h>

#include <atomic>


namespace DB
{

struct MaterializedPostgreSQLSettings;
class PostgreSQLConnection;
using PostgreSQLConnectionPtr = std::shared_ptr<PostgreSQLConnection>;


class DatabaseMaterializedPostgreSQL : public DatabaseAtomic
{

public:
    DatabaseMaterializedPostgreSQL(
        ContextPtr context_,
        const String & metadata_path_,
        UUID uuid_,
        bool is_attach_,
        const String & database_name_,
        const String & postgres_database_name,
        const postgres::ConnectionInfo & connection_info,
        std::unique_ptr<MaterializedPostgreSQLSettings> settings_);

    String getEngineName() const override { return "MaterializedPostgreSQL"; }
    /// Tables are created only by the replication thread, so refreshable materialized views are not supported.
    bool supportsAtomicTableReplacement() const override { return false; }

    String getMetadataPath() const override { return metadata_path; }

    LoadTaskPtr startupDatabaseAsync(AsyncLoader & async_loader, LoadJobSet startup_after, LoadingStrictnessLevel mode) override;
    void waitDatabaseStarted() const override;
    void stopLoading() override;

    DatabaseTablesIteratorPtr
    getTablesIterator(ContextPtr context, const DatabaseOnDisk::FilterByNameFunction & filter_by_table_name, bool skip_not_loaded) const override;

    /// The iterator above exposes the nested ReplacingMergeTree tables; reading them requires the
    /// `StorageMaterializedPostgreSQL` wrapper. See `IDatabase::getTableForRead`.
    StoragePtr getTableForRead(const String & table_name, const StoragePtr & table, ContextPtr local_context) const override;

    /// Fail closed for BACKUP DATABASE / BACKUP TABLE if a configured table has no nested ReplacingMergeTree yet,
    /// instead of silently omitting it from the backup (the base implementation only enumerates nested tables).
    std::vector<std::pair<ASTPtr, StoragePtr>>
    getTablesForBackup(const FilterByNameFunction & filter, const ContextPtr & local_context) const override;

    StoragePtr tryGetTable(const String & name, ContextPtr context) const override;

    void createTable(ContextPtr context, const String & table_name, const StoragePtr & table, const ASTPtr & query) override;

    void attachTable(ContextPtr context, const String & table_name, const StoragePtr & table, const String & relative_table_path) override;

    void detachTablePermanently(ContextPtr context, const String & table_name) override;

    void checkTableCanBeDetachedPermanently(ContextPtr context, const String & table_name) override;

    StoragePtr detachTable(ContextPtr context, const String & table_name) override;

    void dropTable(ContextPtr local_context, const String & name, bool sync) override;

    /// A DROP must also drop the nested table and update the replication state, which needs the storage.
    ASTPtr tryGetCreateQueryOfTableFailedToLoad(const String & /*name*/) const override { return nullptr; }

    void drop(ContextPtr local_context) override;

    bool hasReplicationThread() const override { return true; }

    void stopReplication() override;

    void assertCanBeDetached(bool cleanup) override;

    void applySettingsChanges(const SettingsChanges & settings_changes, ContextPtr query_context) override;

    /// The tables refer to their nested tables by name, see `StorageMaterializedPostgreSQL::getNested`.
    void exchangeDatabase(ContextPtr query_context, IDatabase & other_database) override;

    void shutdown() override;

    String getPostgreSQLDatabaseName() const { return remote_database_name; }

protected:
    ASTPtr getCreateTableQueryImpl(const String & table_name, ContextPtr local_context, bool throw_on_error) const override;

private:
    void tryStartSynchronization();
    void startSynchronization();

    ASTPtr createAlterSettingsQuery(const SettingsChanges & new_settings);

    String getFormattedTablesList(const String & except = {}) const TSA_REQUIRES(tables_mutex);

    /// Throws if the replication has not started yet (see `synchronization_started`).
    void checkSynchronizationStarted(const String & table_name) const;

    /// Throws if `table_name` is not replicated, or if detaching it permanently would leave no replicated tables.
    void checkCanDetachTablePermanently(const String & table_name) const TSA_REQUIRES(tables_mutex);

    /// Adds the change of `materialized_postgresql_unmaterialized_tables_list` to persist `unmaterialized_published_tables`
    /// (except `except`) together with `materialized_postgresql_tables_list`, if there is anything to persist or to clear.
    void addUnmaterializedTablesListChange(SettingsChanges & changes, const String & except) const TSA_REQUIRES(tables_mutex);

    bool is_attach;
    String remote_database_name;
    postgres::ConnectionInfo connection_info;
    std::unique_ptr<MaterializedPostgreSQLSettings> settings;

    std::shared_ptr<PostgreSQLReplicationHandler> replication_handler;

    mutable std::mutex tables_mutex;

    /// Wrappers over the nested `ReplacingMergeTree` tables. `tables_mutex` is the only mutex that
    /// guards this map. Readers - `tryGetTable`, `getTableForRead`, `getTablesForBackup` -
    /// dereference the stored `StorageMaterializedPostgreSQL` pointers while holding it, so every
    /// writer must hold it as well. Guarding the writes with `handler_mutex` instead used to let
    /// `DROP DATABASE` destroy a wrapper while another thread was walking the map, which the
    /// sanitizers reported as a heap use-after-free. `ServerAsynchronousMetrics` enumerates the
    /// tables of every database once per second, so the window was hit routinely.
    /// When both mutexes are needed, `handler_mutex` is taken first.
    std::map<std::string, StoragePtr> materialized_tables TSA_GUARDED_BY(tables_mutex);

    /// Distinguishes the two states in which `materialized_tables` is empty. After `stopReplication`
    /// (server shutdown or `DROP DATABASE`) user-facing access legitimately falls back to the nested
    /// `ReplacingMergeTree` tables. But the map is also empty right after `CREATE` / `ATTACH DATABASE`
    /// and after a server restart, until `startSynchronization` publishes the wrappers; in that
    /// startup window user-facing reads must wrap the nested tables on the fly instead of exposing
    /// them directly (see `tryGetTable` and `getTableForRead`).
    bool replication_stopped TSA_GUARDED_BY(tables_mutex) = false;

    /// Tables that passed `checkTableCanBeDetachedPermanently`, and are being detached permanently. They do not count
    /// as remaining replicated tables, so that concurrent detaches of the last two tables cannot both pass the check.
    /// An entry is removed by `detachTablePermanently`. If the detach fails before reaching it, the entry stays until
    /// the next detach of this table, and only makes the check stricter.
    std::set<String> tables_detaching_permanently TSA_GUARDED_BY(tables_mutex);

    /// The tables of a whole-schema database that are in the publication but are not replicated, because they
    /// do not have nested tables (for example, their initial snapshot has failed). They are not in
    /// `materialized_tables`, but `getTablesForBackup` must not silently omit them.
    std::set<String> unmaterialized_published_tables TSA_GUARDED_BY(tables_mutex);

    mutable std::mutex handler_mutex;

    /// Serializes the changes of the set of replicated tables by `ATTACH TABLE` and `DETACH TABLE ... PERMANENTLY`:
    /// the calculation of the new `materialized_postgresql_tables_list`, its persistence, and the update of
    /// `materialized_tables`. Different tables have independent DDL guards, so two concurrent queries could otherwise
    /// both read the old list, and the one that persists its list last would silently revert the other one.
    /// It is taken before `handler_mutex` and `tables_mutex`.
    std::mutex membership_mutex;

    BackgroundSchedulePoolTaskHolder startup_task;
    std::atomic<bool> shutdown_called = false;

    /// Set once `startSynchronization` has started the replication handler. Until then, `startSynchronization` holds
    /// `handler_mutex` while it drops and creates nested tables, which takes their DDL guards. A query that holds the
    /// DDL guard of a table (`ATTACH TABLE`, `DETACH TABLE ... PERMANENTLY`) must not wait for `handler_mutex` then,
    /// otherwise the two would wait for each other. See `checkSynchronizationStarted`.
    std::atomic<bool> synchronization_started = false;

    LoadTaskPtr startup_postgresql_database_task TSA_GUARDED_BY(mutex);
};

}

#endif
