#pragma once

#include <optional>
#include <Parsers/IAST_fwd.h>

#include <Common/QueryScope.h>

#include <Storages/StorageWithCommonVirtualColumns.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Storages/MaterializedView/RefreshTask.h>
#include <Parsers/ASTRefreshStrategy.h>

namespace DB
{

class IDatabase;
class CursorTreeNode;
using CursorTreeNodePtr = std::shared_ptr<CursorTreeNode>;
enum class DeferredTable : uint8_t;

class StorageMaterializedView final : public StorageWithCommonVirtualColumns, WithMutableContext
{
public:
    StorageMaterializedView(
        const StorageID & table_id_,
        ContextPtr local_context,
        const ASTCreateQuery & query,
        const ColumnsDescription & columns_,
        LoadingStrictnessLevel mode,
        const String & comment,
        bool is_restore_from_backup);

    std::string getName() const override { return "MaterializedView"; }
    bool isView() const override { return true; }
    bool isRemote() const override;
    bool readRequiresAnalyzedQuery() const override;

    bool hasInnerTable() const { return has_inner_table; }

    /// The name of the table that a refresh without `APPEND` fills and then exchanges with the target table.
    std::optional<StorageID> getRefreshScratchTableID() const;

    bool supportsSampling() const override { return getTargetTable()->supportsSampling(); }
    bool supportsPrewhere() const override { return getTargetTable()->supportsPrewhere(); }
    std::optional<NameSet> supportedPrewhereColumns() const override;
    bool supportedPrewhereColumnsIncludeSubcolumns() const override;
    /// Unlike `supportsPrewhere()`, this defaults to `supportsPrewhere()` rather than to something
    /// forwarding would match, so a target that supports PREWHERE but refuses the automatic
    /// WHERE -> PREWHERE move (`Distributed`, or a `Merge` over one) would have that refusal
    /// silently dropped by the view.
    bool canMoveConditionsToPrewhere() const override { return getTargetTable()->canMoveConditionsToPrewhere(); }
    bool supportsFinal() const override { return getTargetTable()->supportsFinal(); }
    bool supportsParallelInsert() const override { return getTargetTable()->supportsParallelInsert(); }
    bool isInsertOrderSensitive() const override { return getTargetTable()->isInsertOrderSensitive(); }
    bool supportsSubcolumns() const override { return getTargetTable()->supportsSubcolumns(); }
    bool supportsSubcolumnCodecs() const override { return has_inner_table && getTargetTable()->supportsSubcolumnCodecs(); }
    /// readImpl forwards the already-analyzed query tree straight to the target table, so the
    /// initiator must not rewrite functions to subcolumns when the target opts out (e.g. Distributed).
    bool supportsOptimizationToSubcolumns() const override { return getTargetTable()->supportsOptimizationToSubcolumns(); }
    bool supportsOptimizationToTupleElementSubcolumns() const override { return getTargetTable()->supportsOptimizationToTupleElementSubcolumns(); }
    bool hasBucketedMapSerialization() const override { return getTargetTable()->hasBucketedMapSerialization(); }
    bool supportsColumnsWithDynamicStructure() const override;
    bool supportsQuantizedCodec() const override;
    bool supportsTransactions() const override { return getTargetTable()->supportsTransactions(); }

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & /*metadata_snapshot*/, ContextPtr context, bool async_insert) override;

    void drop() override;
    void dropInnerTableIfAny(bool sync, ContextPtr local_context) override;

    /// Forward the size guard onto the inner target table that `dropInnerTableIfAny`
    /// will actually drop, so `CREATE OR REPLACE MATERIALIZED VIEW` cannot delete an
    /// over-limit inner table that plain `DROP TABLE mv` would refuse.
    void checkTableSizeBelowDropLimit(ContextPtr query_context) const override;

    void truncate(const ASTPtr &, const StorageMetadataPtr &, ContextPtr, TableExclusiveLockHolder &) override;

    bool optimize(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        const ASTPtr & partition,
        bool final,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        ContextPtr context) override;

    void alter(const AlterCommands & params, ContextPtr context, AlterLockHolder & table_lock_holder, DDLGuardPtr & ddl_guard) override;

    void checkMutationIsPossible(const MutationCommands & commands, const Settings & settings) const override;
    StoragePtr getStorageForMutations(const ContextPtr & context) const override;

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const override;

    /// `ON LOCAL GROUP` changes the refresh settings of a refreshable view.
    bool supportsLocalGroupSettings() const override;
    SettingsChanges prepareLocalGroupSettings(const SettingsChanges & current, const AlterCommands & commands, ContextPtr context) const override;
    void setLocalGroupSettings(SettingsChanges overrides, AlterLockHolder & alter_lock_holder, bool apply) override;

    Pipe alterPartition(const StorageMetadataPtr & metadata_snapshot, const PartitionCommands & commands, ContextPtr context) override;

    void checkAlterPartitionIsPossible(const PartitionCommands & commands, const StorageMetadataPtr & metadata_snapshot, const Settings & settings, ContextPtr local_context) const override;

    void mutate(const MutationCommands & commands, ContextPtr context) override;

    void renameInMemory(const StorageID & new_table_id) override;

    void startup() override;
    void flushAndPrepareForShutdown() override;
    bool hasBackgroundWrites() const override { return isRefreshable(); }
    void stopBackgroundWrites() override { flushAndPrepareForShutdown(); }
    void shutdown(bool is_drop) override;

    QueryProcessingStage::Enum
    getQueryProcessingStage(ContextPtr, QueryProcessingStage::Enum, const StorageSnapshotPtr &, SelectQueryInfo &) const override;

    bool canCreateOrDropOtherTables() const;

    /// The lookup in an external database (e.g. `Remote`) can fail with the address of its server. So for a target
    /// of which the definer can see no column, it is not done: `getTargetTable` throws, `tryGetTargetTable` returns null.
    /// The logs of this lookup are not sent to the client, because they have the address too.
    StoragePtr getTargetTable() const;
    StoragePtr tryGetTargetTable() const;
    /// For a question that does not read the view: a target of which the definer can see no column, or whose external database
    /// does not answer, is the same as a missing one.
    /// Without `local_context` it is the context of the current query, if any.
    StoragePtr tryGetVisibleTargetTable(ContextPtr local_context = nullptr) const;
    bool isTargetInExternalDatabase() const;

    void checkInsertIsAllowed(ContextPtr local_context) const override;

    void checkAccessToReadSources(const ContextPtr & local_context) const override;
    bool isAnyColumnVisible(const AccessRights & rights, const StorageID & id) const override;
    bool isAnyVirtualColumnVisible(const AccessRights & rights, const StorageID & id) const override;
    /// False if the target does not exist or is hidden.
    bool targetReadsFromOtherTables(const ContextPtr & local_context) const;

    /// Whether a restart can drop the rows that a refresh of this view wrote, so that the refresh
    /// schedule must not be restored either. `nullopt` if that cannot be told yet: the target involves
    /// a table that is not loaded (with `Skip`) or cannot be loaded yet, or a `Distributed` table whose
    /// cluster is not known, e.g. before cluster discovery has started.
    std::optional<bool> refreshTargetKeepsDataOnlyInMemory(DeferredTable deferred_table) const;
    StorageID getTargetTableId() const;

    /// Throws if `table_id` is the source of an incremental refreshable view: the view's cursor would be applied to another table.
    /// With `is_drop_database`, views from the same database are ignored, because they are dropped first.
    static void checkTableIsNotIncrementalRefreshSource(const StorageID & table_id, const ContextPtr & local_context, bool is_drop_database);

    /// Runs `checkTableIsNotIncrementalRefreshSource` for every attached and detached table of `database`.
    /// Detached tables are included, because `DROP DATABASE` and `RENAME DATABASE` free their names too.
    /// External databases are skipped.
    static void checkDatabaseHasNoIncrementalRefreshSources(
        const IDatabase & database, const String & database_name, const ContextPtr & local_context, bool is_drop_database);

    ActionLock getActionLock(StorageActionBlockType type) override;
    void onActionLockRemove(StorageActionBlockType action_type) override;

    StorageMetadataHandle getInMemoryMetadataPtr(ContextPtr context, bool bypass_metadata_cache) const override;

    void readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    Strings getDataPaths() const override;

    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override;
    void finalizeRestoreFromBackup() override;
    bool supportsBackupPartition() const override;

    /// Whether BACKUP and RESTORE process the data of the target table: only if it is inner and is not replaced on each refresh.
    bool isInnerTableDataInBackup() const { return has_inner_table && fixed_uuid; }

    static String generateInnerTableName(const StorageID & view_id);

    std::optional<UInt64> totalRows(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytes(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytesUncompressed(const Settings & settings) const override;

    std::optional<String> getCoordinationPath() const
    {
        if (!refresher.ptr)
            return std::nullopt;
        return refresher.ptr->getCoordinationPath();
    }

    bool isRefreshable() const { return refresher.ptr != nullptr; }
    bool isAppendRefreshStrategy() const { return isRefreshable() && fixed_uuid; }

private:
    mutable std::mutex target_table_id_mutex;
    /// Will be initialized in constructor
    StorageID target_table_id = StorageID::createEmpty();

    OwnedRefreshTask refresher;
    bool refresh_coordinated = false;

    bool has_inner_table = false;

    /// If false, inner table is replaced on each refresh. In that case, target_table_id doesn't
    /// have UUID, and we do inner table lookup by name instead.
    bool fixed_uuid = true;

    friend class RefreshTask;

    void checkStatementCanBeForwarded() const;

    /// The condition under which `read` checks the right on the target.
    bool isTargetAccessChecked(const ContextPtr & local_context) const;
    /// The user as whom `read` reads the target can see no column of it.
    bool isTargetHidden(const ContextPtr & local_context) const;
    /// The same for an insert, which can write other columns of the target than the ones a read of this view uses.
    bool isTargetHiddenFromInsert(const ContextPtr & local_context) const;

    /// The context that `read` uses for the target.
    ContextPtr getContextForTarget(const ContextPtr & local_context) const;
    /// The same, but `local_context` when the target does not read other tables.
    ContextPtr getContextForTargetSources(const IStorage & target, const ContextPtr & local_context) const;

    ContextMutablePtr createRefreshContext(const String & log_comment) const;
    /// Prepare to refresh a refreshable materialized view: create temporary table (if needed) and
    /// form the insert-select query.
    /// out_temp_table_id may be assigned before throwing an exception, in which case the caller
    /// must drop the temp table before rethrowing.
    std::tuple<boost::intrusive_ptr<ASTInsertQuery>, QueryScope>
    prepareRefresh(RefreshMode mode, ContextMutablePtr refresh_context, std::optional<StorageID> & out_temp_table_id,
        const CursorTreeNodePtr & stream_cursor) const;
    std::optional<StorageID> exchangeTargetTable(StorageID fresh_table, ContextPtr refresh_context) const;
    void dropTempTable(const StorageID & table, ContextMutablePtr refresh_context, String & out_exception);

    void updateTargetTableId(std::optional<String> database_name, std::optional<String> table_name);
};

}
