#pragma once

#include <Storages/IStorage.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Access/Common/AccessType.h>
#include <optional>

namespace DB
{

class StorageAlias final : public IStorage, WithContext
{
public:
    struct TargetAccess
    {
        ContextPtr context;
        AccessType access_type;
    };

    /// `bound_target_` is for an alias that is created for a single lookup (a table of an `Overlay` database):
    /// it is the target as the caller of that lookup has resolved it, and the alias does not look it up again.
    StorageAlias(
        const StorageID & table_id_,
        ContextPtr context_,
        const String & target_database_,
        const String & target_table_,
        StoragePtr bound_target_ = nullptr);

    std::string getName() const override { return "Alias"; }

    bool isMergeTree() const override;

    /// Answers for the target, as `isMergeTree` and `isRemote` do.
    bool producesMergeableState(const ContextPtr & query_context) const override;

    bool readsFromOtherTables() const override { return true; }
    /// The row policies of the target are found through this method, so a target that the caller is not allowed
    /// to resolve is not left out as if there were none: the lookup throws.
    std::vector<StoragePtr> getUnderlyingStorages() const override
    {
        if (auto target = tryGetTargetTableOrThrowIfDenied())
            return {target};
        return {};
    }

    /// An `Alias` has no data of its own, so a bulk `TRUNCATE ALL TABLES` must skip it.
    /// Only the bulk paths consult this; an explicit `TRUNCATE TABLE <alias>` still truncates the target.
    bool supportsTruncate() const override { return false; }

    /// The alias holds no metadata of its own, so the answer is the target's. Without this a
    /// unique-key table read through an alias would look unconstrained to the planner.
    bool hasUniqueKey() const override;

    /// Get the target storage this alias points to.
    ///
    /// The target is looked up on behalf of the caller: with the context of `access_check` or with `query_context`,
    /// and when the method has none to pass, with the context of the last such lookup of this alias by the query of
    /// the current thread, or with the query context of the thread. The server's own context is used only outside
    /// of a query. A database that creates its tables on demand (`URL`, `Filesystem`, `S3`,
    /// `HDFS`, a data lake catalog, ...) checks the grants on the data source against the context of the lookup,
    /// so the server's own context, which is allowed everything, must not stand in for the caller's.
    StoragePtr getTargetTable(std::optional<TargetAccess> access_check = std::nullopt) const;
    StoragePtr getTargetTable(const ContextPtr & query_context) const;
    /// Returns no target also when the caller is not allowed to resolve it.
    StoragePtr tryGetTargetTable(const ContextPtr & query_context = nullptr) const;
    /// Returns no target only if there is none.
    StoragePtr tryGetTargetTableOrThrowIfDenied(const ContextPtr & query_context = nullptr) const;

    /// An alias of the same target whose target is looked up once, now, with `lookup_context`, and is not looked up again:
    /// for a table that uses the alias on behalf of another identity than the caller of its methods (the target of a
    /// materialized view with `SQL SECURITY DEFINER` or `NONE`). Returns nullptr if there is no target, or if the context
    /// is not allowed to resolve it and `throw_if_denied` is not set.
    StoragePtr bindTarget(const ContextPtr & lookup_context, bool throw_if_denied) const;

    /// Returns whether the current user has the specified access to every table this alias resolves
    /// through, i.e. the whole chain when the target is itself an Alias. For callers that read metadata.
    /// An empty `column_name` represents table-level access.
    bool isTargetTableGranted(ContextPtr query_context, AccessType access_type, const String & column_name) const;

    /// Same, for the target named in this alias's own definition only. For callers that expose that
    /// definition and resolve nothing through it.
    bool isDeclaredTargetGranted(ContextPtr query_context, AccessType access_type, const String & column_name) const;

    /// Throws `ACCESS_DENIED` if `storage` is an `Alias` and `access_type` is not granted on every table it resolves through,
    /// since its metadata is its target's. Does nothing for any other storage.
    static void checkTargetGrantedIfAlias(
        const StoragePtr & storage, const ContextPtr & query_context, AccessType access_type, const StorageID & table_id);

    /// Returns the subset of `column_names` the current user has this access to on every table this
    /// alias resolves through. Resolves the chain once, whatever the grants look like.
    NameSet filterColumnsGrantedThroughChain(ContextPtr query_context, AccessType access_type, const Names & column_names) const;

    /// Returns the subset of `column_names` the current user can read with `SELECT` through every table this alias
    /// resolves through. Each name is decided separately at each table, as `read` decides it on each hop: a subcolumn is
    /// checked against its column unless that table has a grant or revoke on the exact subcolumn name (see
    /// `ColumnsDescription::getColumnNamesForSelectAccessCheck`). `columns` is the metadata of the chain's last table.
    NameSet filterColumnsSelectableThroughChain(
        ContextPtr query_context, const ColumnsDescription & columns, const Names & column_names) const;

    /// Returns the database and table names of every table this alias resolves through, in order, i.e. the whole
    /// chain when the target is itself an Alias. The chain stops at a cycle or at a target that does not exist.
    std::vector<std::pair<String, String>> getTargetChain() const;

    /// Read from target table
    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr local_context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    /// Write to target table
    SinkToStoragePtr write(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr local_context,
        bool async_insert) override;

    /// Distributed write to target table
    std::optional<QueryPipeline> distributedWrite(const ASTInsertQuery & query, ContextPtr local_context) override;

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr local_context) const override;

    /// Alter target table
    void alter(
        const AlterCommands & params,
        ContextPtr local_context,
        AlterLockHolder & table_lock_holder,
        DDLGuardPtr & ddl_guard) override;

    /// Truncate target table
    void truncate(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr local_context,
        TableExclusiveLockHolder & table_lock_holder) override;

    /// Optimize target table
    bool optimize(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        const ASTPtr & partition,
        bool final,
        bool deduplicate,
        const Names & deduplicate_by_columns,
        bool cleanup,
        ContextPtr local_context) override;

    /// Alter partition on target table
    Pipe alterPartition(
        const StorageMetadataPtr & metadata_snapshot,
        const PartitionCommands & commands,
        ContextPtr local_context) override;

    void checkAlterPartitionIsPossible(
        const PartitionCommands & commands,
        const StorageMetadataPtr & metadata_snapshot,
        const Settings & settings,
        ContextPtr local_context) const override;

    void checkMutationIsPossible(const MutationCommands & commands, const Settings & settings) const override { getTargetTable()->checkMutationIsPossible(commands, settings); }
    StoragePtr getStorageForMutations(const ContextPtr & local_context) const override { return getTargetTable(TargetAccess{local_context, AccessType::ALTER}); }

    /// `write` checks the grant on the target table. With asynchronous inserts, the sink is created in a background flush,
    /// so the check is repeated here, before the data is queued.
    void checkInsertIsAllowed(ContextPtr local_context) const override
    {
        getTargetTable(TargetAccess{local_context, AccessType::INSERT})->checkInsertIsAllowed(local_context);
    }

    /// Mutate target table
    void mutate(
        const MutationCommands & commands,
        ContextPtr local_context) override;

    /// Lightweight update on target table
    QueryPipeline updateLightweight(const MutationCommands & commands, ContextPtr local_context) override;

    void deleteByUniqueKey(const ASTPtr & query_ptr, ContextPtr local_context) override;

    CancellationCode killMutation(const String & mutation_id) override;
    void waitForMutation(const String & mutation_id, bool wait_for_another_mutation) override;
    void setMutationCSN(const String & mutation_id, UInt64 csn) override;

    void updateExternalDynamicMetadataIfExists(ContextPtr local_context) override;
    void checkTableCanBeDropped(ContextPtr /*query_context*/) const override {}

    StorageMetadataHandle getInMemoryMetadataPtr(ContextPtr query_context, bool bypass_metadata_cache) const override
    {
        auto target = tryGetTargetTable(query_context);
        if (!target)
            return std::make_shared<StorageInMemoryMetadata>();

        return target->getInMemoryMetadataPtr(query_context, bypass_metadata_cache);
    }

    StorageSnapshotPtr getStorageSnapshot(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const override;
    StorageSnapshotPtr getStorageSnapshotWithoutData(const StorageMetadataPtr & metadata_snapshot, ContextPtr query_context) const override;

    /// Capabilities that validate a user-requested operation resolve the target table and report UNKNOWN_TABLE for a
    /// broken Alias. Advisory capability probes used for optimization, routing, execution strategy, or system-table
    /// metadata fail closed (return false).
    bool supportsSampling() const override { return getTargetTable()->supportsSampling(); }
    bool supportsFinal() const override { return getTargetTable()->supportsFinal(); }
    bool needRewriteQueryWithFinal(const Names & column_names) const override { return getTargetTable()->needRewriteQueryWithFinal(column_names); }
    NameSet getUnreadableColumns(const ContextPtr & query_context) const override { return getTargetTable()->getUnreadableColumns(query_context); }
    bool supportsSubcolumns() const override { return getTargetTable()->supportsSubcolumns(); }
    bool supportsColumnsWithDynamicStructure() const override { return getTargetTable()->supportsColumnsWithDynamicStructure(); }
    bool supportsQuantizedCodec() const override { return getTargetTable()->supportsQuantizedCodec(); }
    bool supportsSubcolumnCodecs() const override { return getTargetTable()->supportsSubcolumnCodecs(); }
    bool supportsPrewhere() const override { return getTargetTable()->supportsPrewhere(); }
    std::optional<NameSet> supportedPrewhereColumns() const override { return getTargetTable()->supportedPrewhereColumns(); }
    bool supportedPrewhereColumnsIncludeSubcolumns() const override { return getTargetTable()->supportedPrewhereColumnsIncludeSubcolumns(); }
    bool canMoveConditionsToPrewhere() const override
    {
        auto target = tryGetTargetTable();
        return target && target->canMoveConditionsToPrewhere();
    }
    bool supportsOptimizationToSubcolumns() const override
    {
        auto target = tryGetTargetTable();
        return target && target->supportsOptimizationToSubcolumns();
    }
    bool supportsOptimizationToTupleElementSubcolumns() const override
    {
        auto target = tryGetTargetTable();
        return target && target->supportsOptimizationToTupleElementSubcolumns();
    }
    bool hasBucketedMapSerialization() const override
    {
        auto target = tryGetTargetTable();
        return target && target->hasBucketedMapSerialization();
    }
    bool supportsParallelInsert() const override
    {
        auto target = tryGetTargetTable();
        return target && target->supportsParallelInsert();
    }
    bool isInsertOrderSensitive() const override
    {
        auto target = tryGetTargetTable();
        return !target || target->isInsertOrderSensitive();
    }
    bool supportsDeduplication() const override
    {
        auto target = tryGetTargetTable();
        return target && target->supportsDeduplication();
    }
    bool supportsTransactions() const override { return getTargetTable()->supportsTransactions(); }
    bool noPushingToViewsOnInserts() const override { return getTargetTable()->noPushingToViewsOnInserts(); }
    bool hasEvenlyDistributedRead() const override { return getTargetTable()->hasEvenlyDistributedRead(); }
    bool prefersLargeBlocks() const override { return getTargetTable()->prefersLargeBlocks(); }
    bool areAsynchronousInsertsEnabled() const override { return getTargetTable()->areAsynchronousInsertsEnabled(); }
    bool isRemote() const override { return getTargetTable()->isRemote(); }
    bool readRequiresAnalyzedQuery() const override { return getTargetTable()->readRequiresAnalyzedQuery(); }
    bool isSharedStorage() const override { return getTargetTable()->isSharedStorage(); }
    bool supportsReplication() const override
    {
        auto target = tryGetTargetTable();
        return target && target->supportsReplication();
    }
    bool supportsLightweightDelete() const override { return getTargetTable()->supportsLightweightDelete(); }
    std::expected<void, PreformattedMessage> supportsLightweightUpdate() const override
    {
        return getTargetTable()->supportsLightweightUpdate();
    }
    bool supportsDelete() const override { return getTargetTable()->supportsDelete(); }
    bool hasProjection() const override { return getTargetTable()->hasProjection(); }
    bool supportsSparseSerialization() const override
    {
        auto target = tryGetTargetTable();
        return target && target->supportsSparseSerialization();
    }
    bool supportsTrivialCountOptimization(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const override;
    bool supportsPartitionBy() const override { return getTargetTable()->supportsPartitionBy(); }
    bool supportsTTL() const override { return getTargetTable()->supportsTTL(); }
    bool supportsStatistics() const override { return getTargetTable()->supportsStatistics(); }

    QueryProcessingStage::Enum getQueryProcessingStage(
        ContextPtr local_context,
        QueryProcessingStage::Enum to_stage,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info) const override;

    Strings getDataPaths() const override { auto target = tryGetTargetTable(); return target ? target->getDataPaths() : Strings{}; }
    std::optional<Strings> tryGetDataPaths() const override
    {
        auto target = tryGetTargetTable();
        if (!target)
            return std::nullopt;

        return target->getDataPaths();
    }

    /// Alias does not store data on disk
    bool storesDataOnDisk() const override { return false; }

    StoragePolicyPtr getStoragePolicy() const override { auto target = tryGetTargetTable(); return target ? target->getStoragePolicy() : StoragePolicyPtr{}; }
    std::optional<StoragePolicyPtr> tryGetStoragePolicy() const override
    {
        auto target = tryGetTargetTable();
        if (!target)
            return std::nullopt;

        return target->getStoragePolicy();
    }

    SerializationInfoByName getSerializationHints(const StorageInMemoryMetadata & metadata_snapshot) const override
    {
        auto target = tryGetTargetTable();
        return target ? target->getSerializationHints(metadata_snapshot) : IStorage::getSerializationHints(metadata_snapshot);
    }

    std::optional<SerializationInfoByName> tryGetSerializationHints(const StorageInMemoryMetadata & metadata_snapshot) const override
    {
        auto target = tryGetTargetTable();
        if (!target)
            return std::nullopt;

        return target->getSerializationHints(metadata_snapshot);
    }

    /// Whether the target is in an external database that owns its tables (`PostgreSQL`, `MySQL`, `Remote`, ...).
    /// Such a table is never an `Alias`, and looking it up may contact another server.
    bool isTargetInExternalDatabase() const;

    ActionLock getActionLock(StorageActionBlockType type) override
    {
        if (isTargetInExternalDatabase())
            return {};
        auto target = tryGetTargetTable();
        if (!target)
            return {};
        return target->getActionLock(type);
    }

    TableLockHolder lockForShare(const String & query_id, const std::chrono::milliseconds & acquire_timeout) const { return getTargetTable()->lockForShare(query_id, Poco::Timespan(acquire_timeout.count() * 1000)); }
    TableLockHolder tryLockForShare(const String & query_id, const std::chrono::milliseconds & acquire_timeout) const
    {
        auto target = tryGetTargetTable();
        if (!target)
            return nullptr;

        return target->tryLockForShare(query_id, Poco::Timespan(acquire_timeout.count() * 1000));
    }

    std::optional<UInt64> totalRows(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytes(ContextPtr query_context) const override;
    std::optional<UInt64> totalBytesUncompressed(const Settings & settings) const override { auto target = tryGetTargetTable(); return target ? target->totalBytesUncompressed(settings) : std::optional<UInt64>{}; }
    std::optional<UInt64> lifetimeRows() const override { auto target = tryGetTargetTable(); return target ? target->lifetimeRows() : std::optional<UInt64>{}; }
    std::optional<std::optional<UInt64>> tryLifetimeRows() const override
    {
        auto target = tryGetTargetTable();
        if (!target)
            return std::nullopt;

        return target->lifetimeRows();
    }

    std::optional<UInt64> lifetimeBytes() const override { auto target = tryGetTargetTable(); return target ? target->lifetimeBytes() : std::optional<UInt64>{}; }
    std::optional<std::optional<UInt64>> tryLifetimeBytes() const override
    {
        auto target = tryGetTargetTable();
        if (!target)
            return std::nullopt;

        return target->lifetimeBytes();
    }

    ColumnSizeByName getColumnSizes() const override { auto target = tryGetTargetTable(); return target ? target->getColumnSizes() : ColumnSizeByName{}; }
    ColumnSizeByName getColumnSizes(const Names & columns, bool calculate_subcolumn_sizes) const override { auto target = tryGetTargetTable(); return target ? target->getColumnSizes(columns, calculate_subcolumn_sizes) : ColumnSizeByName{}; }
    std::optional<ColumnSizeByName> tryGetColumnSizes(const ContextPtr & query_context) const override;

    IndexSizeByName getSecondaryIndexSizes() const override { auto target = tryGetTargetTable(); return target ? target->getSecondaryIndexSizes() : IndexSizeByName{}; }

    DataValidationTasksPtr getCheckTaskList(const CheckTaskFilter & filter, ContextPtr query_context) override;
    std::optional<CheckResult> checkDataNext(DataValidationTasksPtr & check_task_list) override;

    CancellationCode killPartMoveToShard(const UUID & task_uuid) override;

    /// These operations are not proxied (executed on alias itself)
    /// Drop alias, not the target table
    void drop() override {}

    /// Rename alias, not the target table
    void rename(const String & new_path_to_table_data, const StorageID & new_table_id) override;

private:
    /// The target, after checking the grants that `commands` need on it.
    StoragePtr getTargetTableForPartitionCommands(const PartitionCommands & commands, const ContextPtr & local_context) const;

    /// `alter` of this alias, forwarded to it by the aliases in `aliases`.
    void forwardAlter(const AlterCommands & params, ContextPtr local_context, DDLGuardPtr & ddl_guard, std::vector<StorageID> aliases);

protected:
    String target_database;
    String target_table;

private:
    /// The context a lookup of the target acts for, see `getTargetTable`.
    ContextPtr getLookupContext(const ContextPtr & caller_context) const;

    /// Looks the target up in the catalog. Returns no target only if there is none and `throw_if_not_found` is not set.
    StoragePtr lookupTarget(const ContextPtr & lookup_context, bool throw_if_not_found) const;

    /// See the constructor.
    const StoragePtr bound_target;
};

}
