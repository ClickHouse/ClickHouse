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

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
}

/// Lazily creates underlying storage for tables in databases with `lazy_load_tables` setting.
/// Similar to `StorageTableFunctionProxy`, but for real on-disk tables.
class StorageTableProxy final : public StorageProxy
{
public:
    StorageTableProxy(
        const StorageID & table_id_,
        std::function<StoragePtr()> get_nested_,
        ColumnsDescription cached_columns,
        std::function<bool()> may_use_leader_election_)
        : StorageProxy(table_id_)
        , get_nested(std::move(get_nested_))
        , may_use_leader_election(std::move(may_use_leader_election_))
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
            /// name, or after it, and finds the table in `loaded_nested`.
            std::lock_guard rename_lock{rename_mutex};
            nested_storage->renameInMemory(getStorageID());
            setNested(std::move(nested_storage));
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

        StoragePtr nested_storage;
        /// Only *materializing* the nested storage is allowed to fail closed. A failure of the
        /// nested `drop()` itself must propagate: otherwise a failed drop is reported as success,
        /// and `dropSkipsDataDirectoryCleanup` then tells `DatabaseCatalog::dropTableFinally` to
        /// skip per-disk cleanup and finalize the catalog drop, leaving half-dropped / leaked
        /// shared-storage state.
        try
        {
            LOG_TRACE(log, "Loading table for drop without startup");

            if (!get_nested)
            {
                LOG_WARNING(log, "Cannot load table for drop, data ownership is unknown");
                drop_load_failed = true;
                return;
            }

            nested_storage = get_nested();
        }
        catch (...)
        {
            /// Swallowing the failure is safe only for a table that may be a `MergeTree` with
            /// `leader_election = 1`: its `drop()` never deletes anything but local metadata, so
            /// skipping it loses nothing. Any other engine may have external cleanup to do in its
            /// `drop()` — `StorageReplicatedMergeTree` removes its replica from Keeper — and
            /// finalizing the catalog drop without it would leak that state (a lazy
            /// `ReplicatedMergeTree` fails to materialize under a server-wide
            /// `merge_tree.leader_election = 1` default, for example). `DROP TABLE` does not get
            /// here with an unloaded proxy today, because `InterpreterDropQuery` materializes it
            /// through `checkTableCanBeDropped` first and fails there; this keeps any other caller
            /// of `drop()` from finalizing such a drop. Let the error propagate: the catalog
            /// retries the drop later instead of finalizing it.
            if (!may_use_leader_election())
                throw;

            LOG_WARNING(log, "Failed to load table for drop: {}. "
                             "Cleanup of disks with shared metadata will be skipped to avoid "
                             "destructive fallback on shared object storage.",
                        getCurrentExceptionMessage(false));
            /// We could not determine the underlying storage. Report the ownership as unknown
            /// (see `dropDataOwnershipUnknown`) instead of skipping cleanup entirely: the
            /// nested storage may be a `MergeTree` with `leader_election = 1` whose data lives
            /// on shared object storage and is owned by another node — but it may equally be a
            /// table on a node-local disk, and a blanket skip would leak its `store/<uuid>`
            /// directory permanently on a transient load failure. The catalog cleans node-local
            /// disks and skips only disks with shared metadata in this case.
            drop_load_failed = true;
            return;
        }

        /// Outside the catch: a real drop failure here propagates rather than being converted into
        /// a finalized catalog drop.
        nested_storage->drop();
        get_nested = {};
        /// Keep the dropped storage around so `dropSkipsDataDirectoryCleanup`
        /// can delegate to it: `DatabaseCatalog::dropTableFinally` queries it
        /// right after `drop()` returns to decide whether to skip per-disk
        /// cleanup. Without this, an unloaded `MergeTree` with
        /// `leader_election = 1` would fall back to the unsafe default.
        setNested(std::move(nested_storage));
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
        if (StoragePtr loaded = tryGetLoadedNested())
            loaded->renameInMemory(new_table_id);
    }

    void checkTableCanBeDropped(ContextPtr query_context) const override
    {
        getNested()->checkTableCanBeDropped(query_context);
    }

    void checkTableSizeBelowDropLimit(ContextPtr query_context) const override
    {
        getNested()->checkTableSizeBelowDropLimit(query_context);
    }

    /// The default `Atomic` database renames a table via `checkTableCanBeRenamed` + `renameInMemory` and
    /// never calls `rename`, so a no-op here would let a rename bypass the `leader_election` rejection in
    /// `StorageMergeTree::checkTableCanBeRenamed` for a lazily loaded table. The table is not materialized
    /// to ask, though: `DatabaseAtomic::renameTable` calls this while holding the database mutex, and
    /// loading a table can run arbitrary initialization - for example, the analysis of a subquery in a `TTL`
    /// that resolves another table of the same database, which needs that mutex again. A stand-in answers
    /// from its `CREATE` query instead: `StorageMergeTree` rejects every rename under `leader_election`, and
    /// `may_use_leader_election` tells whether this table is such a one. The other overrides of the hook
    /// are asked only once the table is loaded, as before. The loaded table is read with
    /// `tryGetLoadedNested`, not under `nested_mutex`: `getNested` holds `nested_mutex` while loading
    /// the table, and the load may lock the database mutex, so taking `nested_mutex` under the
    /// database mutex here would invert the lock order.
    void checkTableCanBeRenamed(const StorageID & new_name) const override
    {
        StoragePtr loaded = tryGetLoadedNested();
        if (loaded)
        {
            loaded->checkTableCanBeRenamed(new_name);
            return;
        }

        if (may_use_leader_election())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "RENAME TABLE is not supported under `leader_election` because the data path "
                "is shared between nodes and the lease path is fixed at startup. Followers "
                "would continue to track the old path. Drop and recreate the table instead.");
    }

    /// Same as `checkTableCanBeRenamed`, for `RENAME DATABASE`, which calls this for every table while
    /// holding the database mutex. Materializing the tables here would also make an otherwise-allowed
    /// rename depend on each unrelated table starting successfully.
    void checkTableCanBeRenamedByDatabaseRename(const String & new_database_name) const override
    {
        StoragePtr loaded = tryGetLoadedNested();
        if (loaded)
        {
            loaded->checkTableCanBeRenamedByDatabaseRename(new_database_name);
            return;
        }

        if (may_use_leader_election())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "RENAME DATABASE is not supported for a `leader_election` table because the data "
                "path is shared between nodes and the lease path is fixed at startup. Followers "
                "would continue to track the old path. Drop and recreate the table instead.");
    }

    bool dropSkipsDataDirectoryCleanup() const override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            return nested->dropSkipsDataDirectoryCleanup();
        /// When the nested storage could not be materialized during `drop()`, the ownership of
        /// the data is *unknown* (see `dropDataOwnershipUnknown` below), which is weaker than a
        /// full cleanup skip: skipping everything here would permanently leak `store/<uuid>` of
        /// an ordinary local table on a transient load failure.
        return false;
    }

    bool dropDataOwnershipUnknown() const override
    {
        std::lock_guard lock{nested_mutex};
        /// Set by `drop()` when it could not materialize the nested storage. The catalog then
        /// cleans node-local disks but skips disks with shared metadata, so a destructive
        /// `removeRecursive` never runs against a path that may be on shared object storage
        /// owned by a `leader_election = 1` peer (see `drop()` for details).
        return !nested && drop_load_failed;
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
    /// Requires `nested_mutex`.
    void setNested(StoragePtr nested_storage) const
    {
        nested = std::move(nested_storage);
        std::lock_guard lock{loaded_nested_mutex};
        loaded_nested = nested;
    }

    /// Returns the materialized storage without locking `nested_mutex`, so it can be called while
    /// holding a database mutex, which a concurrent load under `nested_mutex` may be waiting for.
    StoragePtr tryGetLoadedNested() const
    {
        std::lock_guard lock{loaded_nested_mutex};
        return loaded_nested;
    }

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
    mutable std::recursive_mutex nested_mutex; /// Guards `get_nested`, `nested`, and `drop_load_failed`.
    mutable std::function<StoragePtr()> get_nested; /// Factory that creates the real storage. Cleared after first use.
    mutable StoragePtr nested; /// The materialized real storage, set on first access.
    mutable std::atomic<bool> is_loaded{false}; /// Set once `nested` has been assigned, see `getLoadedTable`.
    /// A copy of `nested` for `tryGetLoadedNested`. `loaded_nested_mutex` is a leaf: nothing else
    /// is locked while it is held.
    mutable std::mutex loaded_nested_mutex;
    mutable StoragePtr loaded_nested;
    /// Serializes `renameInMemory` with the rename of a freshly loaded table to the current name in `getNested`,
    /// so the loaded table cannot miss a concurrent rename. Taken after `nested_mutex` or a database mutex.
    mutable std::mutex rename_mutex;
    bool drop_load_failed = false; /// `drop()` could not load the lazy table; force fail-closed cleanup decision.
    /// Storage-free answer to "could this table be a `StorageMergeTree` with `leader_election`
    /// on?", resolved from the `CREATE` query's engine and settings and the server-wide
    /// `merge_tree` defaults. Lets `RENAME DATABASE` skip materializing tables that cannot
    /// carry the `leader_election` guard, and limits the fail-closed branch of `drop()` to the
    /// tables whose data may be owned by another node. Never `nullptr`.
    std::function<bool()> may_use_leader_election;
    LoggerPtr log;
};

}
