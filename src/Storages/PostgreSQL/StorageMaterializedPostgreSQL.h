#pragma once

#include "config.h"

#if USE_LIBPQXX
#include <Storages/PostgreSQL/PostgreSQLReplicationHandler.h>

#include <Parsers/IAST_fwd.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTColumnDeclaration.h>
#include <Interpreters/evaluateConstantExpression.h>
#include <Interpreters/InterpreterCreateQuery.h>
#include <Interpreters/ExpressionAnalyzer.h>
#include <base/defines.h>
#include <memory>
#include <mutex>


namespace DB
{
struct MaterializedPostgreSQLSettings;

/** TODO list:
 * - Actually I think we can support ddl even though logical replication does not fully support it.
 *   But some basic ddl like adding/dropping columns, changing column type, column names -- is manageable.
 */

/** Case of single MaterializedPostgreSQL table engine.
 *
 * A user creates a table with engine MaterializedPostgreSQL. Order by expression must be specified (needed for
 * nested ReplacingMergeTree table). This storage owns its own replication handler, which loads table data
 * from PostgreSQL into nested ReplacingMergeTree table. If table is not created, but attached, replication handler
 * will not start loading-from-snapshot procedure, instead it will continue from last committed lsn.
 *
 * Main point: Both tables exist on disk; database engine interacts only with the main table and main table takes
 * total ownershot over nested table. Nested table has name `main_table_uuid` + NESTED_SUFFIX.
 *
**/


/** Case of MaterializedPostgreSQL database engine.
 *
 * MaterializedPostgreSQL table exists only in memory and acts as a wrapper for nested table, i.e. only provides an
 * interface to work with nested table. Both tables share the same StorageID.
 *
 * Main table is never created or dropped via database method. The only way database engine interacts with
 * MaterializedPostgreSQL table - in tryGetTable() method, a MaterializedPostgreSQL table is returned in order to wrap
 * and redirect read requests. Set of such wrapper-tables is cached inside database engine. All other methods in
 * regard to materializePostgreSQL table are handled by replication handler.
 *
 * All database methods, apart from tryGetTable(), are devoted only to nested table.
 * NOTE: It makes sense to allow rename method for MaterializedPostgreSQL table via database method.
 *
 * Also main table has the same InMemoryMetadata as its nested table, so if metadata of nested table changes - main table also has
 * to update its metadata, because all read requests are passed to MaterializedPostgreSQL table and then it redirects read
 * into nested table.
 *
 * When there is a need to update table structure, there will be created a new MaterializedPostgreSQL table with its own nested table,
 * it will have updated table schema and all data will be loaded from scratch in the background, while previous table with outadted table
 * structure will still serve read requests. When data is loaded, nested tables will be swapped, metadata of materialized table will be
 * updated according to nested table.
 *
**/

class StorageMaterializedPostgreSQL final : public IStorage, WithContext
{
public:
    static constexpr auto NESTED_TABLE_SUFFIX = "_nested";
    static constexpr auto TMP_SUFFIX = "_tmp";

    StorageMaterializedPostgreSQL(const StorageID & table_id_, ContextPtr context_,
                                const String & postgres_database_name, const String & postgres_table_name);

    StorageMaterializedPostgreSQL(StoragePtr nested_storage_, ContextPtr context_,
                                const String & postgres_database_name, const String & postgres_table_name);

    StorageMaterializedPostgreSQL(
        const StorageID & table_id_,
        LoadingStrictnessLevel mode,
        const String & remote_database_name,
        const String & remote_table_name,
        const postgres::ConnectionInfo & connection_info,
        const StorageInMemoryMetadata & storage_metadata,
        ContextPtr context_,
        std::unique_ptr<MaterializedPostgreSQLSettings> replication_settings);

    ~StorageMaterializedPostgreSQL() override;

    String getName() const override { return "MaterializedPostgreSQL"; }
    bool hasUnreplicatedTableDataOnDisk() const override { return true; }

    void startup() override;
    void shutdown(bool is_drop) override;

    /// In a coordinated MaterializedPostgreSQL database, dynamically adding/removing a table mutates the
    /// shared publication (see `DatabaseMaterializedPostgreSQL::attachTable` / `detachTablePermanently`).
    /// Refuse DETACH here, before `InterpreterDropQuery` calls `flushAndShutdown` on the table, so a
    /// rejected DETACH stays a true no-op and does not stop replication of the nested table.
    void checkTableCanBeDetached() const override;
    void checkTableCanBeDetachedPermanently() const override;

    /// The database of a coordinated single-table engine cannot be renamed: the wrapper keeps the ID of its nested
    /// table, and the coordination identity can expand `{database}`.
    void checkTableCanBeRenamedByDatabaseRename(const String & new_database_name) const override;
    /// A coordinated single-table engine cannot be moved to another database with `RENAME TABLE` or `EXCHANGE TABLES`:
    /// its nested table would stay in the original database.
    void checkTableCanBeRenamed(const StorageID & new_name) const override;
    /// `TRUNCATE ALL TABLES` must not truncate the nested table of a coordinated single-table engine.
    void checkDatabaseTablesCanBeTruncated(const std::vector<StorageID> & tables_to_truncate) const override;

    /// Re-arms the replication of a coordinated single-table engine after its drop was refused by the teardown.
    void recoverAfterRefusedCoordinatedTeardown();

    /// Same reasoning for DROP TABLE (and TRUNCATE) of an individual table: dropping the local nested
    /// `ReplicatedReplacingMergeTree` on one replica does not update the shared publication or the
    /// configured tables list, so the other replicas keep consuming a publication that still contains
    /// the table. Refuse here, before `InterpreterDropQuery` calls `flushAndShutdown`.
    void checkTableCanBeDropped(ContextPtr query_context) const override;

    /// A standalone table stops its replication here and keeps the nested table writable until `shutdown`.
    void stopBackgroundWrites() override;
    bool hasBackgroundWrites() const override { return !is_materialized_postgresql_database; }

    /// Pins the ID of the nested table to its UUID for `dropInnerTableIfAny` and returns it (empty if there is none).
    StorageID pinNestedTableIdForDrop();

    /// Used only for single MaterializedPostgreSQL storage.
    void dropInnerTableIfAny(bool sync, ContextPtr local_context) override;

    /// Forward the size guard onto the nested table that `dropInnerTableIfAny` will
    /// actually drop, so `CREATE OR REPLACE` cannot delete an over-limit nested table
    /// that plain `DROP TABLE` would refuse.
    void checkTableSizeBelowDropLimit(ContextPtr query_context) const override;

    bool needRewriteQueryWithFinal(const Names & column_names) const override;

    /// `_sign` and `_version` decide which rows `read` returns: reading `_sign` keeps the deleted rows,
    /// and reading `_version` turns off `FINAL`. A query that needs no column must count its rows by another column.
    NameSet getUnreadableColumns(const ContextPtr & query_context) const override;

    /// The read is delegated to the nested `ReplacingMergeTree` (see `read`), which receives the very same
    /// `SelectQueryInfo`, so the wrapper must advertise the capabilities and the statistics of the nested
    /// table instead of the `IStorage` defaults. Otherwise a query over the wrapper - directly or through
    /// `Merge` - silently loses `PREWHERE`, the optimization to subcolumns and the size estimates.
    bool supportsPrewhere() const override;
    bool canMoveConditionsToPrewhere() const override;
    bool supportedPrewhereColumnsIncludeSubcolumns() const override;
    bool supportsSubcolumns() const override;
    bool supportsOptimizationToSubcolumns() const override;
    bool supportsSubcolumnOptimizationWithFinal() const override;
    bool hasBucketedMapSerialization() const override;

    ColumnSizeByName getColumnSizes() const override;
    ColumnSizeByName getColumnSizes(const Names & columns, bool calculate_subcolumn_sizes) const override;

    std::optional<UInt64> totalRows(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytes(ContextPtr query_context) const override;

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context_,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    /// Back up / restore the data of the underlying nested ReplacingMergeTree table.
    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;

    /// `backupData` delegates to the nested ReplacingMergeTree, which supports per-partition backups, so mirror
    /// its capability here. Otherwise `BackupEntriesCollector` would reject `BACKUP TABLE ... PARTITIONS` before
    /// the delegation can run, because `IStorage::supportsBackupPartition` defaults to `false`.
    bool supportsBackupPartition() const override;

    /// This method is called only from MateriaizePostgreSQL database engine, because it needs to maintain
    /// an invariant: a table exists only if its nested table exists and holds the snapshot. This atomic variable
    /// is set to _true_ once the nested table holds the snapshot, and is reset by `resetNested` while the nested
    /// table is recreated or truncated to reload the snapshot.
    bool hasNested() { return has_nested.load(); }

    void createNestedIfNeeded(const NestedTableEngineSpec & engine_spec, PostgreSQLTableStructurePtr table_structure, const ASTTableOverride * table_override);

    ASTPtr getCreateNestedTableQuery(const NestedTableEngineSpec & engine_spec, PostgreSQLTableStructurePtr table_structure, const ASTTableOverride * table_override);

    boost::intrusive_ptr<ASTExpressionList> getColumnsExpressionList(
        const NamesAndTypesList & columns, std::unordered_map<std::string, ASTPtr> defaults = {}) const;

    StoragePtr getNested() const;

    StoragePtr tryGetNested() const;

    /// Like `tryGetNested`, but returns nothing for a coordinated wrapper or a database wrapper whose local nested
    /// table does not hold the complete initial snapshot (not caught up yet, or being reloaded).
    StoragePtr tryGetAvailableNested() const;

    /// Throw `error_code` if this is a coordinated wrapper or a database wrapper whose local nested table does not
    /// hold the complete initial snapshot (not caught up yet, or being reloaded).
    void checkNestedAvailable(int error_code, const char * action) const;

    /// Create a temporary MaterializedPostgreSQL table with current_table_name + TMP_SUFFIX.
    /// An empty wrapper is returned - it does not have inMemory metadata, just acts as an empty wrapper over
    /// temporary nested, which will be created shortly after.
    StoragePtr createTemporary() const;

    ContextMutablePtr getNestedTableContext() const { return nested_context; }

    StorageID getNestedStorageID() const;

    void set(StoragePtr nested_storage);

    /// Mark the nested table as not available. Used to recover a nested table left shut down (permanently
    /// read-only) by a refused coordinated drop: the dead local copy is dropped and recreated, and `set`
    /// re-populates the wrapper from the fresh nested table. Also used to hide a nested table while it is
    /// truncated and the snapshot is reloaded into it.
    /// `has_nested` is cleared before `nested_reset_count` is incremented (see `read` for why this order matters).
    void resetNested()
    {
        has_nested.store(false);
        nested_reset_count.fetch_add(1);
    }

    /// Mark this wrapper as belonging to a coordinated (Keeper-managed) MaterializedPostgreSQL database,
    /// so that `checkTableCanBeDetached` / `checkTableCanBeDropped` refuse DETACH/DROP of individual tables.
    void setCoordinated(bool value) { is_coordinated = value; }

    /// A database-engine wrapper has no replication handler of its own. The database publishes this only
    /// after its shared handler has been built, so a permanent DETACH can refuse in the startup window
    /// before `InterpreterDropQuery` shuts the nested table down.
    void setDatabaseReplicationReady() { database_replication_ready = true; }

    static std::shared_ptr<Context> makeNestedTableContext(ContextPtr from_context);

    bool supportsFinal() const override { return true; }

    /// NOTE: `supportsTrivialCountOptimization` is deliberately not forwarded to the nested table. The nested
    /// `ReplacingMergeTree` still holds the deleted rows (`_sign = 0`) and the superseded versions of the
    /// updated rows, and `read` filters them out with `FINAL` and a `_sign = 1` filter, so counting the parts
    /// of the nested table would report more rows than a read returns.

private:
    static boost::intrusive_ptr<ASTColumnDeclaration> getMaterializedColumnsDeclaration(
            String name, const String & type, UInt64 default_value);

    static VirtualColumnsDescription createVirtuals();

    String getNestedTableName() const;

    /// A coordinated single-table engine, or a wrapper of a coordinated MaterializedPostgreSQL database. Their
    /// nested tables can exist before the local replica holds the complete snapshot, and can be truncated to reload
    /// it, so `has_nested` and `nested_reset_count` decide whether the nested table can be exposed.
    bool isCoordinatedWrapper() const { return is_standalone_coordinated || is_coordinated; }

    /// Whether `has_nested` decides if the nested table can be exposed to reads and backups: for coordinated
    /// wrappers, and for the wrappers of a `MaterializedPostgreSQL` database, which publishes a table only once its
    /// nested table holds the snapshot and resets the wrapper while the nested table is truncated and reloaded. The
    /// plain single-table engine does not track it: its nested table is readable as soon as it exists.
    bool tracksNestedAvailability() const { return isCoordinatedWrapper() || is_materialized_postgresql_database; }

    LoggerPtr log;

    /// Not nullptr only for single MaterializedPostgreSQL storage, because for MaterializedPostgreSQL
    /// database engine there is one replication handler for all tables.
    std::unique_ptr<PostgreSQLReplicationHandler> replication_handler;
    /// Server shutdown can stop the handler while a concurrent `DROP TABLE` resets it.
    std::mutex replication_handler_mutex;

    /// Distinguish between single MaterilizePostgreSQL table engine and MaterializedPostgreSQL database engine,
    /// because table with engine MaterilizePostgreSQL acts differently in each case.
    bool is_materialized_postgresql_database = false;

    /// Set for wrappers that belong to a coordinated (Keeper-managed) MaterializedPostgreSQL database.
    bool is_coordinated = false;

    /// Set for a single MaterializedPostgreSQL table engine that uses the Keeper-based coordination. Cached
    /// here because `replication_handler` is reset by DROP.
    bool is_standalone_coordinated = false;

    std::atomic<bool> database_replication_ready = false;

    /// Single-table engine only: the coordinated pre-data teardown has already run successfully for the
    /// in-flight DROP - normally in `shutdown(/* is_drop */ true)`, before the handler and the nested table
    /// were stopped - so `dropInnerTableIfAny` must not run it again.
    bool coordinated_teardown_done = false;

    /// Will be set to `true` only once - when nested table was loaded by replication thread.
    /// After that, it will never be changed. Needed for MaterializedPostgreSQL database engine
    /// because there is an invariant - table exists only if its nested table exists, but nested
    /// table is not loaded immediately. It is made atomic, because it is accessed only by database engine,
    /// and updated by replication handler (only once).
    std::atomic<bool> has_nested = false;

    /// Incremented by every `resetNested`. A `read` compares it before and after building its plan (and
    /// `backupData` before and after collecting the parts of the nested table), so a read or a backup that raced with
    /// a truncate-and-reload of the nested table fails instead of returning the emptied table.
    std::atomic<UInt64> nested_reset_count = 0;

    /// Nested table context is a copy of global context, but modified to answer isInternalQuery() == true.
    /// This is needed to let database engine know whether to access nested table or a wrapper over nested (materialized table).
    ContextMutablePtr nested_context;

    /// Save nested storageID to be able to fetch it. It is set once nested is created and will be
    /// updated only when nested is reloaded or renamed. A coordinated replica publishes the nested table
    /// again (`set`) after every replacement snapshot, while queries can be resolving it, hence the mutex.
    mutable std::mutex nested_table_id_mutex;
    std::optional<StorageID> nested_table_id TSA_GUARDED_BY(nested_table_id_mutex);

    /// Needed only for the case of single MaterializedPostgreSQL storage - in order to make
    /// delayed storage forwarding into replication handler.
    String remote_table_name;

    /// Needed only for the case of single MaterializedPostgreSQL storage, because in case of create
    /// query (not attach) initial setup will be done immediately and error message is thrown at once.
    /// It results in the fact: single MaterializedPostgreSQL storage is created only if its nested table is created.
    /// In case of attach - this setup will be done in a separate thread in the background. It will also
    /// be checked for nested table and attempted to load it if it does not exist for some reason.
    bool is_attach = true;
};

}

#endif
