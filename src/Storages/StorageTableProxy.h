#pragma once

#include <atomic>
#include <functional>
#include <mutex>

#include <Storages/StorageProxy.h>
#include <Common/Exception.h>
#include <Common/Logger.h>
#include <Common/logger_useful.h>


namespace DB
{

/// Lazily creates underlying storage for tables in databases with `lazy_load_tables` setting.
/// Similar to `StorageTableFunctionProxy`, but for real on-disk tables.
class StorageTableProxy final : public StorageProxy
{
public:
    StorageTableProxy(const StorageID & table_id_, std::function<StoragePtr()> get_nested_, ColumnsDescription cached_columns)
        : StorageProxy(table_id_)
        , get_nested(std::move(get_nested_))
        , log(getLogger("StorageTableProxy (" + table_id_.getFullTableName() + ")"))
    {
        StorageInMemoryMetadata cached_metadata;
        cached_metadata.setColumns(std::move(cached_columns));
        setInMemoryMetadata(cached_metadata);
        const auto own_metadata = IStorage::getInMemoryMetadataPtr(nullptr, false);
        metadata_before_load = own_metadata;
    }

    std::string getName() const override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            return nested->getName();
        return "TableProxy";
    }

    /// Same forwarding as `getInMemoryMetadataPtr` below, for the same reason: the proxy's own
    /// metadata is seeded from the `CREATE TABLE` query and never carries a unique key.
    bool hasUniqueKey() const override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            return nested->hasUniqueKey();
        return IStorage::hasUniqueKey();
    }

    /// Forward the metadata query to the nested storage once it has been materialized.
    /// `IStorage::metadata` on the proxy itself is only seeded with the columns from the
    /// `CREATE TABLE` query and is updated lazily in `StorageProxy::alter` *after*
    /// `nested->alter` returns. With long-running alters (e.g. `RENAME COLUMN`
    /// while merges are stopped), the nested storage's in-memory metadata can be
    /// updated by `setProperties` while the proxy's cached copy still reflects the
    /// pre-alter schema. A concurrent `INSERT` would then resolve column names against
    /// the proxy's stale metadata but build the sink from the nested's current metadata,
    /// causing a `Block structure mismatch` `LOGICAL_ERROR` in `Chain::addSink`.
    /// Forwarding here keeps metadata observers in sync with the nested storage.
    StorageMetadataHandle getInMemoryMetadataPtr(ContextPtr context_, bool bypass_metadata_cache) const override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            return nested->getInMemoryMetadataPtr(context_, bypass_metadata_cache);
        return IStorage::getInMemoryMetadataPtr(context_, bypass_metadata_cache);
    }

    StoragePtr tryGetNested() const override
    {
        std::lock_guard lock{nested_mutex};
        return nested;
    }

    bool isLazyStandIn() const override { return true; }

    StoragePtr getNested() const override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            return nested;

        LOG_TRACE(log, "Loading lazy table on first access");

        auto nested_storage = get_nested();
        nested_storage->startup();
        {
            /// A concurrent `renameInMemory` either runs before this block, and `getStorageID` returns the new
            /// name, or after it, and finds the loaded table.
            std::lock_guard rename_lock{rename_mutex};
            nested_storage->renameInMemory(getStorageID());
            nested = nested_storage;
            is_loaded.store(true, std::memory_order_release);
        }
        get_nested = {};
        return nested;
    }

    /// The loaded storage, or nullptr if the table has not been loaded yet. Unlike `tryGetNested`,
    /// never waits for a load in progress: the database calls this with its own mutex held, see
    /// `DatabaseWithOwnTablesBase::replaceLoadedLazyTableUnlocked`.
    [[nodiscard]] StoragePtr getLoadedTable() const
    {
        if (!is_loaded.load(std::memory_order_acquire))
            return nullptr;
        /// Assigned once, before `is_loaded` is set, and never changed after that.
        return nested;
    }

    /// `SYSTEM START ...` addressed to the proxy has to wake up the background work of the loaded storage.
    void onActionLockRemove(StorageActionBlockType action_type) override
    {
        if (auto loaded = getLoadedTable())
            loaded->onActionLockRemove(action_type);
    }

    /// Only asked about a table that is about to be read or written inside a transaction, or written
    /// to on a read-only disk, so loading it costs nothing.
    [[nodiscard]] bool supportsTransactions() const override { return getNested()->supportsTransactions(); }
    [[nodiscard]] bool isStaticStorage() const override { return getNested()->isStaticStorage(); }

    /// `BACKUP` and `RESTORE` reach the proxy instead of the loaded storage when the table has not been loaded yet,
    /// or when it is still held by another query, so it is not replaced yet, see `replaceLoadedLazyTableUnlocked`.
    /// Not forwarding these makes `BACKUP` write the table definition with no data at all, and the restore of such
    /// a backup silently succeeds with an empty table. Forwarded here rather than in `StorageProxy`: there `getNested`
    /// of `StorageTableFunctionProxy` would run the table function.
    bool supportsBackupPartition() const override { return getNested()->supportsBackupPartition(); }

    /// Only the `Replicated*MergeTree` engines adjust the query, so a table of any other engine is not loaded for it:
    /// a backup with `structure_only` collects no data, so it must not load every selected table.
    void applyMetadataChangesToCreateQueryForBackup(const ASTPtr & create_query) const override;

    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override
    {
        getNested()->backupData(backup_entries_collector, data_path_in_backup, partitions);
    }

    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override
    {
        getNested()->restoreDataFromBackup(restorer, data_path_in_backup, partitions);
    }

    /// Called even when no data was restored, so a table that has not been loaded is not loaded for it.
    void finalizeRestoreFromBackup() override
    {
        if (auto storage = tryGetNested())
            storage->finalizeRestoreFromBackup();
    }

    bool storesDataOnDisk() const override { return true; }
    /// Report the restrictive answer instead of loading the nested table just to inspect its on-disk data.
    bool hasUnreplicatedTableDataOnDisk() const override { return true; }
    StoragePolicyPtr getStoragePolicy() const override { return nullptr; }
    bool isView() const override { return false; }

    /// Startup is deferred until first access via `getNested`.
    void startup() override { }

    /// Not under `nested_mutex`: these can wait for work, such as `QueryRunner` jobs, that needs this proxy.
    void shutdown(bool is_drop) override
    {
        if (auto nested_storage = tryGetNested())
            nested_storage->shutdown(is_drop);
    }

    void flushAndPrepareForShutdown() override
    {
        if (auto nested_storage = tryGetNested())
            nested_storage->flushAndPrepareForShutdown();
    }

    void drop() override
    {
        std::lock_guard lock{nested_mutex};

        if (nested)
        {
            nested->drop();
            return;
        }

        try
        {
            LOG_TRACE(log, "Loading table for drop without startup");

            if (!get_nested)
            {
                LOG_WARNING(log, "Cannot load table for drop, data cleanup will be handled by the database engine");
                return;
            }

            auto nested_storage = get_nested();
            nested_storage->drop();
            get_nested = {};
        }
        catch (...)
        {
            LOG_WARNING(log, "Failed to load table for drop: {}. "
                             "Data cleanup will be handled by the database engine.",
                        getCurrentExceptionMessage(false));
        }
    }

    /// A table that is not loaded yet is refreshed when its first snapshot is taken.
    void updateExternalDynamicMetadataIfExists(ContextPtr query_context) override
    {
        if (auto loaded = tryGetNested())
            loaded->updateExternalDynamicMetadataIfExists(query_context);
    }

    /// A query must read with the metadata and the data it was analyzed with, whatever is altered or inserted in between.
    StorageSnapshotPtr getStorageSnapshot(const StorageMetadataPtr & base_metadata, ContextPtr query_context) const override
    {
        auto storage = getNested();
        const auto snapshot = storage->getStorageSnapshot(resolveMetadata(*storage, base_metadata, query_context), query_context);
        return std::make_shared<StorageSnapshot>(*this, snapshot->metadata, snapshot->data);
    }

    StorageSnapshotPtr getStorageSnapshotWithoutData(const StorageMetadataPtr & base_metadata, ContextPtr query_context) const override
    {
        auto storage = getNested();
        const auto snapshot = storage->getStorageSnapshotWithoutData(resolveMetadata(*storage, base_metadata, query_context), query_context);
        return std::make_shared<StorageSnapshot>(*this, snapshot->metadata, snapshot->data);
    }

    QueryProcessingStage::Enum getQueryProcessingStage(
        ContextPtr context,
        QueryProcessingStage::Enum to_stage,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & info) const override
    {
        auto storage = getNested();
        return storage->getQueryProcessingStage(context, to_stage, getNestedSnapshot(*storage, storage_snapshot), info);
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
        auto storage = getNested();
        storage->read(query_plan, column_names, getNestedSnapshot(*storage, storage_snapshot), query_info, context,
                      processed_stage, max_block_size, num_streams);
    }

    SinkToStoragePtr write(
        const ASTPtr & query,
        const StorageMetadataPtr & /*metadata_snapshot*/,
        ContextPtr context,
        bool async_insert) override
    {
        auto storage = getNested();
        auto nested_metadata = storage->getInMemoryMetadataPtr(context, false);
        return storage->write(query, nested_metadata, context, async_insert);
    }

    StorageWriteSessionPtr beginWrite(
        const ASTPtr & query,
        const StorageMetadataPtr & /*metadata_snapshot*/,
        ContextPtr context,
        bool async_insert) override
    {
        /// The same metadata as in `write`.
        auto storage = getNested();
        auto nested_metadata = storage->getInMemoryMetadataPtr(context, false);
        return storage->beginWrite(query, nested_metadata, context, async_insert);
    }

    /// Not under `nested_mutex`: `DatabaseAtomic::renameTable` calls this while holding the database mutex,
    /// and `getNested` holds `nested_mutex` while loading the table, which may lock the database mutex.
    void renameInMemory(const StorageID & new_table_id) override
    {
        std::lock_guard lock{rename_mutex};
        IStorage::renameInMemory(new_table_id); // NOLINT(bugprone-parent-virtual-call)
        if (auto loaded = getLoadedTable())
            loaded->renameInMemory(new_table_id);
    }

    /// A table that is still a stand-in has nothing to answer with, and is deliberately not loaded to ask.
    void checkTableCanBeRenamedByDatabaseRename(const String & new_database_name) const override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            nested->checkTableCanBeRenamedByDatabaseRename(new_database_name);
    }

    void checkTableCanBeDropped(ContextPtr query_context) const override
    {
        getNested()->checkTableCanBeDropped(query_context);
    }

    void checkTableSizeBelowDropLimit(ContextPtr query_context) const override
    {
        getNested()->checkTableSizeBelowDropLimit(query_context);
    }

    std::optional<UInt64> totalRows(ContextPtr query_context) const override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            return nested->totalRows(query_context);
        return std::nullopt;
    }

    std::optional<MinMaxCountStatistics>
    getMinMaxCountStatistics(const MinMaxCountColumns & columns, const StorageSnapshotPtr &, ContextPtr query_context) const override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            return nested->getMinMaxCountStatistics(columns, nullptr, query_context);
        return std::nullopt;
    }

    std::optional<UInt64> totalBytes(ContextPtr query_context) const override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            return nested->totalBytes(query_context);
        return std::nullopt;
    }

    std::optional<UInt64> lifetimeRows() const override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            return nested->lifetimeRows();
        return std::nullopt;
    }

    std::optional<UInt64> lifetimeBytes() const override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            return nested->lifetimeBytes();
        return std::nullopt;
    }

private:
    /// The methods of a table expect a snapshot with that table as its `storage`.
    static StorageSnapshotPtr getNestedSnapshot(const IStorage & storage, const StorageSnapshotPtr & storage_snapshot)
    {
        return std::make_shared<StorageSnapshot>(storage, storage_snapshot->metadata, storage_snapshot->data);
    }

    /// `metadata_before_load` has only the columns of the `CREATE` query: no keys, no indexes.
    /// A data lake table has no table state until it is refreshed, and another query may have loaded it without a refresh yet.
    StorageMetadataPtr resolveMetadata(IStorage & storage, const StorageMetadataPtr & base_metadata, ContextPtr query_context) const
    {
        const bool is_never_refreshed = storage.isDataLake() && !base_metadata->datalake_table_state;
        if (base_metadata != metadata_before_load && !is_never_refreshed)
            return base_metadata;
        storage.updateExternalDynamicMetadataIfExists(query_context);
        const auto loaded_metadata = storage.getInMemoryMetadataPtr(query_context, false);
        return StorageMetadataPtr(loaded_metadata);
    }

    StorageMetadataPtr metadata_before_load; /// Reported by `getInMemoryMetadataPtr` until the table is loaded.
    mutable std::recursive_mutex nested_mutex; /// Guards both `get_nested` and `nested`.
    mutable std::function<StoragePtr()> get_nested; /// Factory that creates the real storage. Cleared after first use.
    mutable StoragePtr nested; /// The materialized real storage, set on first access.
    mutable std::atomic<bool> is_loaded{false}; /// Set once `nested` has been assigned, see `getLoadedTable`.
    /// Serializes `renameInMemory` with the rename of a freshly loaded table to the current name in `getNested`,
    /// so that the loaded table cannot miss a concurrent rename. Taken after `nested_mutex` or a database mutex.
    mutable std::mutex rename_mutex;
    LoggerPtr log;
};

}
