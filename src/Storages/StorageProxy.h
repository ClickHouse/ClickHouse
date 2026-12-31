#pragma once

#include <Storages/IStorage.h>
#include <base/isSharedPtrUnique.h>
#include <Storages/SelectQueryInfo.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>


namespace DB
{

class StorageProxy : public IStorage
{
public:

    explicit StorageProxy(const StorageID & table_id_) : IStorage(table_id_) {}

    virtual StoragePtr getNested() const = 0;

    /// Whether anything other than this proxy holds the wrapped storage. A reference taken through
    /// `getNested` is invisible to a drop that only counts references to the proxy.
    virtual bool isNestedInUse() const { return false; }

    /// The wrapped storage if it already exists, or null. Never creates it, so an observer
    /// iterating every table cannot trigger a load.
    virtual StoragePtr tryGetNested() const { return nullptr; }

    /// Whether the proxy only defers the creation of the storage and adds no behaviour of its own,
    /// so that an operation may run on the wrapped storage directly.
    virtual bool isLazyStandIn() const { return false; }

    /// The answer of the nested storage once it exists, and the `IStorage` default until then.
    template <typename Ask>
    auto askIfNested(Ask && ask) const
    {
        auto nested = tryGetNested();
        return nested ? ask(*nested) : decltype(ask(*nested)){};
    }

    /// A snapshot of `nested` for a query that analyzed the proxy with `proxy_snapshot`. A data lake pins the table
    /// state selected for the query (e.g. by `iceberg_snapshot_id`) in the metadata during analysis, and two
    /// `SELECT`s of one query can pin different states, so the current metadata of `nested` would read another
    /// state. Other metadata of the proxy may be the stub from the `CREATE` query, so it is not used.
    /// This default is for a proxy that reports the metadata of `nested` as its own.
    virtual StorageSnapshotPtr getNestedSnapshot(const StoragePtr & nested, const StorageSnapshotPtr & proxy_snapshot, ContextPtr context) const
    {
        if (proxy_snapshot && proxy_snapshot->metadata && proxy_snapshot->metadata->datalake_table_state)
            return nested->getStorageSnapshot(proxy_snapshot->metadata, context);
        const auto nested_metadata = nested->getInMemoryMetadataPtr(context, false);
        return nested->getStorageSnapshot(nested_metadata, context);
    }

    /// The snapshot of `nested` to pass to a method that only cares about the data lake state pinned during analysis
    /// (e.g. `getMinMaxCountStatistics`): the one from `getNestedSnapshot` if a state is pinned, otherwise null,
    /// so that `nested` answers from its current state without building a snapshot.
    StorageSnapshotPtr getNestedSnapshotIfStatePinned(const StoragePtr & nested, const StorageSnapshotPtr & proxy_snapshot, ContextPtr context) const
    {
        if (proxy_snapshot && proxy_snapshot->metadata && proxy_snapshot->metadata->datalake_table_state)
            return getNestedSnapshot(nested, proxy_snapshot, context);
        return nullptr;
    }

    String getName() const override { return "Proxy"; }

    bool isRemote() const override { return getNested()->isRemote(); }
    bool readRequiresAnalyzedQuery() const override { return getNested()->readRequiresAnalyzedQuery(); }
    bool producesMergeableState(const ContextPtr & query_context) const override { return getNested()->producesMergeableState(query_context); }
    std::vector<StoragePtr> getUnderlyingStorages() const override { return getNested()->getUnderlyingStorages(); }
    bool isView() const override { return getNested()->isView(); }
    bool supportsTruncate() const override { return getNested()->supportsTruncate(); }
    bool supportsSampling() const override { return getNested()->supportsSampling(); }
    bool supportsFinal() const override { return getNested()->supportsFinal(); }
    bool supportsStreaming() const override { return getNested()->supportsStreaming(); }
    bool supportsPrewhere() const override { return getNested()->supportsPrewhere(); }
    bool canMoveConditionsToPrewhere() const override { return getNested()->canMoveConditionsToPrewhere(); }
    std::optional<NameSet> supportedPrewhereColumns() const override { return getNested()->supportedPrewhereColumns(); }
    std::optional<NameSet> supportedPrewhereColumnsForSnapshot(const StorageSnapshotPtr & storage_snapshot, ContextPtr context) const override
    {
        auto nested = getNested();
        return nested->supportedPrewhereColumnsForSnapshot(getNestedSnapshot(nested, storage_snapshot, context), context);
    }
    bool supportedPrewhereColumnsIncludeSubcolumns() const override { return getNested()->supportedPrewhereColumnsIncludeSubcolumns(); }
    bool supportsReplication() const override { return getNested()->supportsReplication(); }
    bool isSharedStorage() const override { return getNested()->isSharedStorage(); }
    bool supportsParallelInsert() const override { return getNested()->supportsParallelInsert(); }
    bool locksTableUntilSinkFinishes() const override { return getNested()->locksTableUntilSinkFinishes(); }
    bool isInsertOrderSensitive() const override { return getNested()->isInsertOrderSensitive(); }
    bool supportsDeduplication() const override { return getNested()->supportsDeduplication(); }
    bool noPushingToViewsOnInserts() const override { return getNested()->noPushingToViewsOnInserts(); }
    bool hasEvenlyDistributedRead() const override { return getNested()->hasEvenlyDistributedRead(); }
    bool supportsSubcolumns() const override { return getNested()->supportsSubcolumns(); }
    /// The IStorage default ties this to supportsSubcolumns(); forward it so a proxy around a
    /// storage that opts out of the rewrite (e.g. Distributed) does not re-advertise true.
    bool supportsOptimizationToSubcolumns() const override { return getNested()->supportsOptimizationToSubcolumns(); }
    bool supportsOptimizationToTupleElementSubcolumns() const override { return getNested()->supportsOptimizationToTupleElementSubcolumns(); }
    bool supportsOptimizationToMapKeysAndValuesSubcolumns() const override { return getNested()->supportsOptimizationToMapKeysAndValuesSubcolumns(); }
    bool supportsSubcolumnOptimizationWithFinal() const override { return getNested()->supportsSubcolumnOptimizationWithFinal(); }
    bool hasBucketedMapSerialization() const override { return getNested()->hasBucketedMapSerialization(); }
    bool supportsColumnsWithDynamicStructure() const override { return getNested()->supportsColumnsWithDynamicStructure(); }
    bool supportsQuantizedCodec() const override { return getNested()->supportsQuantizedCodec(); }
    /// `ReadFromMerge::getSelectedTables` prunes children by name based on this flag; a lazy
    /// `StorageTableProxy` around a delegating storage (`Distributed`, `Merge`, `Buffer`, `Alias`)
    /// answering false would let a `_table`/`_database` filter incorrectly prune the child.
    bool readsFromOtherTables() const override { return getNested()->readsFromOtherTables(); }
    size_t getMaxReadStreams(size_t num_streams, ContextPtr context) override { return getNested()->getMaxReadStreams(num_streams, context); }
    /// `AlterCommands::validate` checks these on the storage the ALTER is addressed to, which is
    /// the proxy itself for lazily loaded tables — forward them so support does not depend on the
    /// database's `lazy_load_tables` setting. Both are only queried while validating an ALTER,
    /// which materializes the nested table anyway.
    bool supportsTTL() const override { return getNested()->supportsTTL(); }
    bool supportsStatistics() const override { return getNested()->supportsStatistics(); }
    bool supportsSubcolumnCodecs() const override { return getNested()->supportsSubcolumnCodecs(); }
    /// The same holds for `DELETE`, `UPDATE` and `ALTER ... DELETE/UPDATE`: their interpreters probe
    /// these on the catalog object before handing the mutation to `mutate` or `updateLightweight`.
    bool supportsDelete() const override { return getNested()->supportsDelete(); }
    bool supportsLightweightDelete() const override { return getNested()->supportsLightweightDelete(); }
    std::expected<void, PreformattedMessage> supportsLightweightUpdate() const override { return getNested()->supportsLightweightUpdate(); }
    void checkMutationIsPossible(const MutationCommands & commands, const Settings & settings) const override
    {
        getNested()->checkMutationIsPossible(commands, settings);
    }
    StoragePtr getStorageForMutations(const ContextPtr & /*context*/) const override { return getNested(); }

    ColumnSizeByName getColumnSizes() const override { return getNested()->getColumnSizes(); }
    ColumnSizeByName getColumnSizes(const Names & columns, bool calculate_subcolumn_sizes) const override { return getNested()->getColumnSizes(columns, calculate_subcolumn_sizes); }
    IndexSizeByName getSecondaryIndexSizes() const override { return getNested()->getSecondaryIndexSizes(); }
    NameSet getUnreadableColumns(const ContextPtr & query_context) const override { return getNested()->getUnreadableColumns(query_context); }

    StorageSnapshotPtr getStorageSnapshot(const StorageMetadataPtr & base_metadata, ContextPtr query_context) const override
    {
        auto nested_metadata = getNested()->getInMemoryMetadataPtr(query_context, false);
        auto new_metadata = std::make_shared<StorageInMemoryMetadata>(base_metadata->withVirtuals(nested_metadata->virtuals));
        return std::make_shared<StorageSnapshot>(*this, std::move(new_metadata));
    }

    QueryProcessingStage::Enum getQueryProcessingStage(
        ContextPtr context,
        QueryProcessingStage::Enum to_stage,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & info) const override
    {
        auto nested = getNested();
        return nested->getQueryProcessingStage(context, to_stage, getNestedSnapshot(nested, storage_snapshot, context), info);
    }

    void read(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override
    {
        getNested()->read(query_plan, column_names, storage_snapshot, query_info, context, processed_stage, max_block_size, num_streams);
    }

    SinkToStoragePtr write(const ASTPtr & query, const StorageMetadataPtr & metadata_snapshot, ContextPtr context, bool async_insert) override
    {
        return getNested()->write(query, metadata_snapshot, context, async_insert);
    }

    StorageWriteSessionPtr beginWrite(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr context,
        bool async_insert) override
    {
        return getNested()->beginWrite(query, metadata_snapshot, context, async_insert);
    }

    void checkInsertIsAllowed(ContextPtr context) const override { getNested()->checkInsertIsAllowed(context); }

    void drop() override { getNested()->drop(); }
    /// A table function never yields a storage that owns inner tables, so a `DROP` must not resolve one for these.
    void dropInnerTableIfAny(bool sync, ContextPtr local_context) override
    {
        if (auto nested = tryGetNested())
            nested->dropInnerTableIfAny(sync, local_context);
    }
    std::vector<StorageID> getInnerStorageIDs() const override { return askIfNested([](const IStorage & nested) { return nested.getInnerStorageIDs(); }); }

    void truncate(
        const ASTPtr & query,
        const StorageMetadataPtr & metadata_snapshot,
        ContextPtr context,
        TableExclusiveLockHolder & lock) override
    {
        getNested()->truncate(query, metadata_snapshot, context, lock);
    }

    void rename(const String & new_path_to_table_data, const StorageID & new_table_id) override
    {
        getNested()->rename(new_path_to_table_data, new_table_id);
        IStorage::renameInMemory(new_table_id);
    }

    void renameInMemory(const StorageID & new_table_id) override
    {
        getNested()->renameInMemory(new_table_id);
        IStorage::renameInMemory(new_table_id);
    }

    void alter(const AlterCommands & params, ContextPtr context, AlterLockHolder & alter_lock_holder, DDLGuardPtr & ddl_guard) override
    {
        getNested()->alter(params, context, alter_lock_holder, ddl_guard);
        auto nested_metadata = getNested()->getInMemoryMetadataPtr(context, true);
        IStorage::setInMemoryMetadata(*nested_metadata);
    }

    void checkAlterIsPossible(const AlterCommands & commands, ContextPtr context) const override
    {
        getNested()->checkAlterIsPossible(commands, context);
    }

    Pipe alterPartition(
            const StorageMetadataPtr & metadata_snapshot,
            const PartitionCommands & commands,
            ContextPtr context) override
    {
        return getNested()->alterPartition(metadata_snapshot, commands, context);
    }

    void checkAlterPartitionIsPossible(const PartitionCommands & commands, const StorageMetadataPtr & metadata_snapshot, const Settings & settings, ContextPtr context) const override
    {
        getNested()->checkAlterPartitionIsPossible(commands, metadata_snapshot, settings, context);
    }

    bool optimize(
            const ASTPtr & query,
            const StorageMetadataPtr & metadata_snapshot,
            const ASTPtr & partition,
            bool final,
            bool deduplicate,
            const Names & deduplicate_by_columns,
            bool cleanup,
            ContextPtr context) override
    {
        return getNested()->optimize(query, metadata_snapshot, partition, final, deduplicate, deduplicate_by_columns, cleanup, context);
    }

    void mutate(const MutationCommands & commands, ContextPtr context) override { getNested()->mutate(commands, context); }
    void deleteByUniqueKey(const ASTPtr & query_ptr, ContextPtr context) override { getNested()->deleteByUniqueKey(query_ptr, context); }
    QueryPipeline updateLightweight(const MutationCommands & commands, ContextPtr context) override { return getNested()->updateLightweight(commands, context); }

    bool supportsTransactions() const override { return getNested()->supportsTransactions(); }
    bool supportsSparseSerialization() const override { return getNested()->supportsSparseSerialization(); }

    CancellationCode killMutation(const String & mutation_id) override { return getNested()->killMutation(mutation_id); }

    /// `IStorage::backupData` is a no-op, so without this the backup is empty but reports success.
    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override
    {
        getNested()->backupData(backup_entries_collector, data_path_in_backup, partitions);
    }

    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override
    {
        getNested()->restoreDataFromBackup(restorer, data_path_in_backup, partitions);
    }

    bool supportsBackupPartition() const override { return getNested()->supportsBackupPartition(); }
    void finalizeRestoreFromBackup() override { getNested()->finalizeRestoreFromBackup(); }

    /// The planner decides parallel replica eligibility from this, and the default of false
    /// silently disables them.
    bool isMergeTree() const override { return getNested()->isMergeTree(); }

    /// A data lake reloads its schema here, and the callers do it right before reading the metadata,
    /// so the answer has to come from the storage rather than from the stored definition.
    void updateExternalDynamicMetadataIfExists(ContextPtr context) override
    {
        getNested()->updateExternalDynamicMetadataIfExists(context);
    }

    /// The schema at a pinned data lake state is built by the data lake from that state, so the proxy
    /// cannot answer it from its own current metadata.
    StorageMetadataPtr getInMemoryMetadataForDataLakeTableState(const DataLakeTableStateSnapshot & state, ContextPtr context) const override
    {
        return getNested()->getInMemoryMetadataForDataLakeTableState(state, context);
    }

    /// The planner reads this to skip a join on a column that holds only defaults.
    /// The stats must describe the parts that the query reads, which are the parts of the query's snapshot, so the
    /// snapshot is passed as is, like to `read`. A nested `MergeTree` gets no stats from a snapshot without its data,
    /// rather than from a new snapshot whose parts the query does not read.
    std::optional<ColumnDefaultnessStats>
    getColumnDefaultnessStats(const String & column_name, const StorageSnapshotPtr & storage_snapshot, ContextPtr context) const override
    {
        return getNested()->getColumnDefaultnessStats(column_name, storage_snapshot, context);
    }

    /// `INSERT` picks its block size and its parallel path from these.
    /// `system.tables` reads these engine facts on every table, so they must not create the nested
    /// storage. A command that needs the real answer resolves the table first.
    bool isDataLake() const override { return askIfNested([](const IStorage & nested) { return nested.isDataLake(); }); }
    bool isMessageQueue() const override { return askIfNested([](const IStorage & nested) { return nested.isMessageQueue(); }); }
    bool isStreamingStorage() const override { return askIfNested([](const IStorage & nested) { return nested.isStreamingStorage(); }); }
    bool isObjectStorage() const override { return askIfNested([](const IStorage & nested) { return nested.isObjectStorage(); }); }
    bool isExternalDatabase() const override { return askIfNested([](const IStorage & nested) { return nested.isExternalDatabase(); }); }
    bool supportsPartitionBy() const override { return askIfNested([](const IStorage & nested) { return nested.supportsPartitionBy(); }); }
    bool prefersLargeBlocks() const override
    {
        auto nested = tryGetNested();
        return nested ? nested->prefersLargeBlocks() : true; /// The `IStorage` default.
    }

    /// `SYSTEM STOP`, `CANCEL` and `REFRESH` on a named table act on the storage.
    void cancelBackgroundActivity() override { getNested()->cancelBackgroundActivity(); }
    void refreshBackgroundActivity() override { getNested()->refreshBackgroundActivity(); }

    Pipe executeCommand(const String & command_name, const ASTPtr & args, ContextPtr context) override
    {
        return getNested()->executeCommand(command_name, args, context);
    }

    /// Gates the table-level `async_insert` setting, which is otherwise silently ignored.
    bool areAsynchronousInsertsEnabled() const override { return getNested()->areAsynchronousInsertsEnabled(); }

    /// The proxy's snapshot carries no engine-specific data, which the nested storage would
    /// misread, so build one from the nested storage instead.
    bool supportsTrivialCountOptimization(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const override
    {
        auto nested = getNested();
        return nested->supportsTrivialCountOptimization(getNestedSnapshot(nested, storage_snapshot, query_context), query_context);
    }

    void startup() override { getNested()->startup(); }
    void shutdown(bool is_drop) override { getNested()->shutdown(is_drop); }
    void flushAndPrepareForShutdown() override { getNested()->flushAndPrepareForShutdown(); }
    /// Only an existing nested storage can write in the background, so these must not create it.
    bool hasBackgroundWrites() const override
    {
        auto nested = tryGetNested();
        return nested && nested->hasBackgroundWrites();
    }

    void stopBackgroundWrites() override
    {
        if (auto nested = tryGetNested())
            nested->stopBackgroundWrites();
    }

    ActionLock getActionLock(StorageActionBlockType action_type) override { return getNested()->getActionLock(action_type); }

    DataValidationTasksPtr getCheckTaskList(const CheckTaskFilter & check_task_filter, ContextPtr context) override
    {
        return getNested()->getCheckTaskList(check_task_filter, context);
    }

    std::optional<CheckResult> checkDataNext(DataValidationTasksPtr & check_task_list) override
    {
        return getNested()->checkDataNext(check_task_list);
    }

    void checkTableCanBeDropped(ContextPtr query_context) const override { getNested()->checkTableCanBeDropped(query_context); }
    void checkTableSizeBelowDropLimit(ContextPtr query_context) const override { getNested()->checkTableSizeBelowDropLimit(query_context); }

    bool storesDataOnDisk() const override { return getNested()->storesDataOnDisk(); }
    bool hasUnreplicatedTableDataOnDisk() const override { return getNested()->hasUnreplicatedTableDataOnDisk(); }
    Strings getDataPaths() const override { return getNested()->getDataPaths(); }
    StoragePolicyPtr getStoragePolicy() const override { return getNested()->getStoragePolicy(); }
    std::optional<UInt64> totalRows(ContextPtr query_context) const override { return getNested()->totalRows(query_context); }
    /// Asked while planning a read of the table, which loads it anyway.
    std::optional<UInt64> totalRowsInSnapshot(const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const override
    {
        return getNested()->totalRowsInSnapshot(storage_snapshot, query_context);
    }
    std::optional<UInt64> totalRowsByPartitionPredicate(const ActionsDAG & filter, ContextPtr query_context) const override
    {
        return getNested()->totalRowsByPartitionPredicate(filter, query_context);
    }
    std::optional<UInt64> totalBytesUncompressed(const Settings & settings) const override
    {
        return getNested()->totalBytesUncompressed(settings);
    }
    /// Answering these from the proxy would give the default of a storage that has no data, rather
    /// than the answer of the table being asked about.
    bool hasProjection() const override { return getNested()->hasProjection(); }
    bool supportsPinnedSnapshot() const override { return getNested()->supportsPinnedSnapshot(); }
    SerializationInfoByName getSerializationHints(const StorageInMemoryMetadata & metadata_snapshot) const override
    {
        return getNested()->getSerializationHints(metadata_snapshot);
    }
    void checkTableCanBeRenamed(const StorageID & new_name) const override { getNested()->checkTableCanBeRenamed(new_name); }
    void applyMetadataChangesToCreateQueryForBackup(const ASTPtr & create_query) const override
    {
        getNested()->applyMetadataChangesToCreateQueryForBackup(create_query);
    }
    ConditionSelectivityEstimatorPtr getConditionSelectivityEstimator(
        const RangesInDataParts & parts, const Names & names, ContextPtr query_context) const override
    {
        return getNested()->getConditionSelectivityEstimator(parts, names, query_context);
    }
    void waitForMutation(const String & mutation_id, bool wait_for_another_mutation) override
    {
        getNested()->waitForMutation(mutation_id, wait_for_another_mutation);
    }
    void setMutationCSN(const String & mutation_id, UInt64 csn) override { getNested()->setMutationCSN(mutation_id, csn); }
    CancellationCode killPartMoveToShard(const UUID & task_uuid) override { return getNested()->killPartMoveToShard(task_uuid); }

    std::optional<UInt64> totalBytes(ContextPtr query_context) const override { return getNested()->totalBytes(query_context); }
    std::optional<MinMaxCountStatistics>
    getMinMaxCountStatistics(const MinMaxCountColumns & columns, const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const override
    {
        auto nested = getNested();
        return nested->getMinMaxCountStatistics(columns, getNestedSnapshotIfStatePinned(nested, storage_snapshot, query_context), query_context);
    }
    std::optional<UInt64> lifetimeRows() const override { return getNested()->lifetimeRows(); }
    std::optional<UInt64> lifetimeBytes() const override { return getNested()->lifetimeBytes(); }

};

/// The storage an operation should run on: the lazy stand-in is replaced by the storage it wraps
/// once that exists, while the other proxies add behaviour of their own and are kept.
inline StoragePtr resolveStorageProxy(const StoragePtr & storage)
{
    const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get());
    if (!proxy || !proxy->isLazyStandIn())
        return storage;
    auto nested = proxy->tryGetNested();
    return nested ? nested : storage;
}

/// Same, but creates the wrapped storage when it does not exist yet. For operations that name a
/// table explicitly, where loading it is the expected cost of the operation.
inline StoragePtr resolveStorageProxyLoading(const StoragePtr & storage)
{
    const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get());
    return proxy && proxy->isLazyStandIn() ? proxy->getNested() : storage;
}

/// Proxies stack: a lazily loaded `URL` table is a `StorageTableProxy` over a `StorageURLSchemeDispatch`
/// over the real storage. The bound only guards against a cycle.
constexpr size_t max_storage_proxy_depth = 16;

/// What a cast does with a table that is not loaded yet.
enum class DeferredTable : uint8_t
{
    /// Load it. For an operation that names the table, where loading is its expected cost.
    Load,
    /// Leave it unloaded, so the cast yields null and the caller skips it. For an observer that
    /// walks every table and must not turn a listing into a load.
    Skip,
};

/// The single way to cast a catalog pointer to a concrete engine type. A lazily loaded table is
/// reached through `StorageTableProxy`, so a direct cast fails even once the table is loaded.
template <typename T>
std::shared_ptr<T> castStorage(const StoragePtr & storage, DeferredTable deferred_table)
{
    /// The type test looks through every layer, whichever wrappers sit on top of the engine.
    StoragePtr resolved = storage;
    for (size_t depth = 0; depth < max_storage_proxy_depth && resolved; ++depth)
    {
        const auto * proxy = dynamic_cast<const StorageProxy *>(resolved.get());
        if (!proxy)
            break;
        auto nested = deferred_table == DeferredTable::Load ? proxy->getNested() : proxy->tryGetNested();
        if (!nested)
            break;
        resolved = nested;
    }
    return std::dynamic_pointer_cast<T>(resolved);
}

/// Whether a table is held only by the catalog, and so can be dropped. A proxy is unused only when
/// the storage it wraps is unused too.
inline bool isTableUnused(const StoragePtr & storage)
{
    if (!isSharedPtrUnique(storage))
        return false;
    const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get());
    return !proxy || !proxy->isNestedInUse();
}

/// False only while a proxy has not created the storage it wraps, which is where a lazily loaded
/// table sits before its first access.
inline bool isStorageLoaded(const StoragePtr & storage)
{
    if (const auto * proxy = dynamic_cast<const StorageProxy *>(storage.get()))
        return proxy->tryGetNested() != nullptr;
    return storage != nullptr;
}

/// The storage behind any number of proxies, or the storage itself when it is not one. A proxy forwards
/// many predicates but not its type, so code keyed on the concrete storage has to resolve it first.
/// Resolving costs nothing once the nested storage has been materialized, which reading it already did.
inline StoragePtr unwrapStorageProxy(const StoragePtr & storage)
{
    static constexpr size_t max_proxy_depth = 16;

    StoragePtr nested_storage = storage;
    for (size_t i = 0; i < max_proxy_depth && nested_storage; ++i)
    {
        const auto * proxy = dynamic_cast<const StorageProxy *>(nested_storage.get());
        if (!proxy)
            break;
        nested_storage = proxy->getNested();
    }
    return nested_storage;
}

}
