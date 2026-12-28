#pragma once

#include <atomic>
#include <functional>
#include <mutex>

#include <Interpreters/ActionLocksManager.h>
#include <Parsers/ASTCreateQuery.h>
#include <Storages/ObjectStorage/DataLakes/DataLakeStorageSettings.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageProxy.h>
#include <base/isSharedPtrUnique.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <Common/Logger.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/logger_useful.h>


namespace DB
{

/// Lazily creates underlying storage for tables in databases with `lazy_load_tables` setting.
/// Similar to `StorageTableFunctionProxy`, but for real on-disk tables.
class StorageTableProxy final : public StorageProxy
{
public:
    /// Creates the real storage under the given (current) table id. The id is passed at materialization time,
    /// because the proxy may have been renamed (e.g. by `RENAME DATABASE`) since the metadata was read, and an
    /// engine may use its database and table name in the constructor (e.g. the default `kafka_client_id`).
    using GetNestedFunc = std::function<StoragePtr(const StorageID &)>;

    /// `storage_def` is the `ENGINE` clause of the `CREATE` query, kept only if the engine answers the database rename
    /// check from it, see `checkTableCanBeRenamedByDatabaseRename`.
    StorageTableProxy(
        const StorageID & table_id_,
        GetNestedFunc get_nested_,
        ColumnsDescription cached_columns,
        String engine_name_,
        const ASTStorage & storage_def)
        : StorageProxy(table_id_)
        , get_nested(std::move(get_nested_))
        , engine_name(std::move(engine_name_))
        , stores_data_on_disk(engineStoresDataOnDisk(engine_name))
        , supports_replication(engineSupportsReplication(engine_name))
        , check_database_rename_fn(engineCheckDatabaseRenameFn(engine_name))
        , storage_def_for_database_rename(check_database_rename_fn ? storage_def.clone() : nullptr)
        , log(getLogger("StorageTableProxy (" + table_id_.getFullTableName() + ")"))
    {
        StorageInMemoryMetadata cached_metadata;
        cached_metadata.setColumns(std::move(cached_columns));
        setInMemoryMetadata(cached_metadata);
        const auto own_metadata = IStorage::getInMemoryMetadataPtr(nullptr, false);
        metadata_before_load = own_metadata;
    }

    /// The proxy is an implementation detail, so report the engine from the `CREATE` query until
    /// the real storage can answer for itself. `DETACH` asks this with the database mutex held (to update the
    /// attached-table metrics), so it does not wait for a load in progress, like `storesDataOnDisk`.
    std::string getName() const override
    {
        auto storage = nestedIfResolved();
        return storage ? storage->getName() : engine_name;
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
        return nestedIfResolved();
    }

    bool isLazyStandIn() const override { return true; }

    bool isNestedInUse() const override
    {
        std::lock_guard lock{resolved_nested_mutex};
        return nested && !isSharedPtrUnique(nested);
    }

    StoragePtr getNested() const override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            return nested;

        LOG_TRACE(log, "Loading lazy table on first access");

        /// A storage built for a `DROP` that did not go through is started and used from here on.
        auto nested_storage = built_for_drop ? std::exchange(built_for_drop, nullptr) : get_nested(getStorageID());
        /// A `SYSTEM STOP` that came while the table was not loaded is applied before its background work starts.
        if (!pending_action_locks.empty())
            ActionLocksManager::takeLocksOfLoadedLazyTable(nested_storage, pending_action_locks);
        nested_storage->startup();
        {
            /// Renamed under the same lock as `renameInMemory` below, so that a concurrent `RENAME` either sees
            /// the new storage or is seen by it. `is_loaded` is published under it too: `renameInMemory` finds
            /// the storage with `getLoadedTable`, and would skip it if the flag were set after the lock is released.
            std::lock_guard resolved_lock{resolved_nested_mutex};
            nested_storage->renameInMemory(getStorageID());
            nested = nested_storage;
            is_loaded.store(true, std::memory_order_release);
        }
        get_nested = {};
        pending_action_locks.clear();
        return nested;
    }

    /// Answered from the engine while the storage does not exist, like `getName`.
    bool storesDataOnDisk() const override
    {
        auto storage = nestedIfResolved();
        return storage ? storage->storesDataOnDisk() : stores_data_on_disk;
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

    /// Only asked about a table that is about to be read or written inside a transaction, or written
    /// to on a read-only disk, so loading it costs nothing.
    [[nodiscard]] bool supportsTransactions() const override { return getNested()->supportsTransactions(); }
    [[nodiscard]] bool isStaticStorage() const override { return getNested()->isStaticStorage(); }

    /// Report the restrictive answer instead of loading the nested table just to inspect its on-disk data.
    bool hasUnreplicatedTableDataOnDisk() const override
    {
        std::lock_guard lock{nested_mutex};
        return nested ? nested->hasUnreplicatedTableDataOnDisk() : true;
    }

    bool isView() const override { return false; }

    void cancelBackgroundActivity() override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            nested->cancelBackgroundActivity();
    }

    /// Nothing runs in a table that was never started, so there is no lock to give. `ActionLocksManager` records
    /// a `SYSTEM STOP` on such a table with `addPendingActionLock` instead.
    ActionLock getActionLock(StorageActionBlockType action_type) override
    {
        std::lock_guard lock{nested_mutex};
        return nested ? nested->getActionLock(action_type) : ActionLock{};
    }

    /// Remembers that `action_type` is stopped for a table that is not loaded yet, so that loading it takes the lock
    /// (in `ActionLocksManager`) before the background work starts. A database-wide or global `SYSTEM STOP` does not
    /// load every table it stops. `owner` is the key the lock is to be held under in `ActionLocksManager`: the
    /// materialized view that forwards the lock to this table and was stopped, or nullptr for this table itself
    /// (also when it is stopped through an `Alias`: such a lock is held under the key of the target). Returns false if the table is already loaded: the lock is to be taken from it.
    bool addPendingActionLock(StorageActionBlockType action_type, const StoragePtr & owner)
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            return false;
        pending_action_locks.insert_or_assign(std::pair{action_type, static_cast<const IStorage *>(owner.get())}, owner);
        return true;
    }

    /// Undoes `addPendingActionLock` for `SYSTEM START`. Once the table is loaded, the lock is in `ActionLocksManager`.
    void removePendingActionLock(StorageActionBlockType action_type, const IStorage * owner)
    {
        std::lock_guard lock{nested_mutex};
        pending_action_locks.erase({action_type, owner});
    }

    /// The actions recorded by `addPendingActionLock` and not undone yet, under any key.
    /// Empty once the table is loaded: then the locks are in `ActionLocksManager`.
    VectorWithMemoryTracking<StorageActionBlockType> getPendingActionTypes() const
    {
        VectorWithMemoryTracking<StorageActionBlockType> result;
        std::lock_guard lock{nested_mutex};
        for (const auto & [key, _] : pending_action_locks)
            if (result.empty() || result.back() != key.first)
                result.push_back(key.first);
        return result;
    }

    /// Nothing was locked in a table that was never started, but a loaded one has to resume its background work.
    /// Does not wait for a load in progress, see `getLoadedTable`.
    void onActionLockRemove(StorageActionBlockType action_type) override
    {
        if (auto loaded = getLoadedTable())
            loaded->onActionLockRemove(action_type);
    }

    /// The answers that exist only once the storage does. An observer that walks every table gets
    /// the empty answer rather than loading one. These take only `resolved_nested_mutex` and do not wait
    /// for a load in progress: `RENAME` asks `getDataPaths` with the database mutex held (to create the symlink
    /// of the data directory), while loading the table holds `nested_mutex` and can take the database mutex.
    template <typename Ask>
    auto answerIfLoaded(Ask && ask) const
    {
        auto storage = nestedIfResolved();
        using Answer = decltype(ask(*storage));
        return storage ? ask(*storage) : Answer{};
    }

    /// `system.tables` reads these, so answering must not load the table. While the storage does not
    /// exist they are answered from the `CREATE` query, like `getName`, or reported as unknown.
    StoragePolicyPtr getStoragePolicy() const override
    {
        auto storage = nestedIfResolved();
        return storage ? storage->getStoragePolicy() : nullptr;
    }

    Strings getDataPaths() const override
    {
        return answerIfLoaded([](const IStorage & storage) { return storage.getDataPaths(); });
    }

    bool supportsReplication() const override
    {
        auto storage = nestedIfResolved();
        return storage ? storage->supportsReplication() : supports_replication;
    }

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

    /// `DROP` drops the inner tables a storage owns through this, before the storage itself.
    void dropInnerTableIfAny(bool sync, ContextPtr local_context) override
    {
        std::lock_guard lock{nested_mutex};
        if (auto storage = tryGetNestedForDrop())
            storage->dropInnerTableIfAny(sync, local_context);
    }

    void drop() override
    {
        std::lock_guard lock{nested_mutex};

        if (nested)
        {
            nested->drop();
            return;
        }

        /// A storage that cannot be built is dropped by the database engine alone, so that a broken table can be
        /// dropped. A storage that was built must clean up like a loaded one: an exception from its `drop`
        /// propagates, so `DatabaseOnDisk::dropTable` rolls back and `DatabaseCatalog::dropTableFinally` retries.
        auto storage = tryGetNestedForDrop();
        if (!storage)
        {
            LOG_WARNING(log, "Cannot load table for drop, data cleanup will be handled by the database engine");
            return;
        }

        storage->drop();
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

    /// The snapshot from `getStorageSnapshot` already has the metadata and the data of the loaded table:
    /// the methods of that table only expect a snapshot with it as its `storage`.
    StorageSnapshotPtr getNestedSnapshot(const StoragePtr & storage, const StorageSnapshotPtr & proxy_snapshot, ContextPtr context) const override
    {
        if (!proxy_snapshot)
            return StorageProxy::getNestedSnapshot(storage, proxy_snapshot, context);
        return std::make_shared<StorageSnapshot>(*storage, proxy_snapshot->metadata, proxy_snapshot->data);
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
        storage->read(query_plan, column_names, getNestedSnapshot(storage, storage_snapshot, context), query_info, context,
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

    /// `RENAME` calls this, `checkTableCanBeRenamed` and `storesDataOnDisk` with the database mutex held, while loading
    /// the table holds `nested_mutex` and can take the database mutex (a constraint with a scalar subquery looks up
    /// a table in the same database). So these take only `resolved_nested_mutex`.
    void renameInMemory(const StorageID & new_table_id) override
    {
        std::lock_guard lock{resolved_nested_mutex};
        IStorage::renameInMemory(new_table_id); // NOLINT(bugprone-parent-virtual-call)
        if (auto loaded = getLoadedTable())
            loaded->renameInMemory(new_table_id);
    }

    /// `DatabaseAtomic::renameTable` loads the table before taking the database mutex, so the storage exists here
    /// and its restrictions apply. Other callers do not hold the database mutex, and loading is the cost of the check.
    void checkTableCanBeRenamed(const StorageID & new_name) const override
    {
        auto storage = nestedIfResolved();
        if (!storage)
            storage = getNested();
        storage->checkTableCanBeRenamed(new_name);
    }

    /// A stand-in is not loaded to ask, since `DatabaseAtomic::renameDatabase` asks with the database mutex held, and
    /// loading may construct the storage with I/O (`S3Queue` reads Keeper) and start its background work, even for a
    /// rename that fails afterwards. An engine that may refuse the new name, such as `S3Queue` whose Keeper path expands
    /// the `{database}` macro, answers from the definition instead, as its storage would under the current name.
    void checkTableCanBeRenamedByDatabaseRename(const String & new_database_name) const override
    {
        if (auto storage = nestedIfResolved())
            storage->checkTableCanBeRenamedByDatabaseRename(new_database_name);
        else if (check_database_rename_fn)
            check_database_rename_fn(storage_def_for_database_rename->as<const ASTStorage &>(), getStorageID(), new_database_name);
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
        return answerIfLoaded([&](const IStorage & storage) { return storage.totalRows(query_context); });
    }

    std::optional<UInt64> totalRowsByPartitionPredicate(const ActionsDAG & filter, ContextPtr query_context) const override
    {
        return answerIfLoaded([&](const IStorage & storage) { return storage.totalRowsByPartitionPredicate(filter, query_context); });
    }

    std::optional<UInt64> totalBytesUncompressed(const Settings & settings) const override
    {
        return answerIfLoaded([&](const IStorage & storage) { return storage.totalBytesUncompressed(settings); });
    }

    /// `system.data_skipping_indices` and `system.columns` ask every table for these, so answering
    /// must not load one.
    IndexSizeByName getSecondaryIndexSizes() const override
    {
        return answerIfLoaded([](const IStorage & storage) { return storage.getSecondaryIndexSizes(); });
    }

    ColumnSizeByName getColumnSizes() const override
    {
        return answerIfLoaded([](const IStorage & storage) { return storage.getColumnSizes(); });
    }

    ColumnSizeByName getColumnSizes(const Names & columns, bool calculate_subcolumn_sizes) const override
    {
        return answerIfLoaded([&](const IStorage & storage) { return storage.getColumnSizes(columns, calculate_subcolumn_sizes); });
    }

    SerializationInfoByName getSerializationHints(const StorageInMemoryMetadata & metadata_snapshot) const override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            return nested->getSerializationHints(metadata_snapshot);
        return SerializationInfoByName{{}};
    }

    std::optional<MinMaxCountStatistics>
    getMinMaxCountStatistics(const MinMaxCountColumns & columns, const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const override
    {
        StoragePtr storage;
        {
            std::lock_guard lock{nested_mutex};
            storage = nested;
        }
        if (!storage)
            return std::nullopt;
        return storage->getMinMaxCountStatistics(columns, getNestedSnapshotIfStatePinned(storage, storage_snapshot, query_context), query_context);
    }

    std::optional<UInt64> totalBytes(ContextPtr query_context) const override
    {
        return answerIfLoaded([&](const IStorage & storage) { return storage.totalBytes(query_context); });
    }

    std::optional<UInt64> lifetimeRows() const override
    {
        return answerIfLoaded([](const IStorage & storage) { return storage.lifetimeRows(); });
    }

    std::optional<UInt64> lifetimeBytes() const override
    {
        return answerIfLoaded([](const IStorage & storage) { return storage.lifetimeBytes(); });
    }

private:
    static bool engineStoresDataOnDisk(const String & engine_name_)
    {
        const auto * features = StorageFactory::instance().tryGetStorageFeatures(engine_name_);
        return features && features->stores_data_on_disk;
    }

    /// The replicated MergeTree engines are registered with `supports_replication`. A data lake engine replicates
    /// as well, since its data is shared (`StorageObjectStorage::supportsReplication`), but it is not registered so,
    /// and is recognized by the settings it declares instead. This is what the storage says once it exists.
    static bool engineSupportsReplication(const String & engine_name_)
    {
        const auto * features = StorageFactory::instance().tryGetStorageFeatures(engine_name_);
        return features
            && (features->supports_replication || features->has_builtin_setting_fn == &DataLakeStorageSettings::hasBuiltin);
    }

    static StorageFactory::CheckDatabaseRenameFn * engineCheckDatabaseRenameFn(const String & engine_name_)
    {
        const auto * features = StorageFactory::instance().tryGetStorageFeatures(engine_name_);
        return features ? features->check_database_rename_fn : nullptr;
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

    /// The storage of a table that was never loaded, built without startup for `DROP` and kept so that
    /// `dropInnerTableIfAny` and `drop` work on the same one. Null when it cannot be built.
    StoragePtr tryGetNestedForDrop()
    {
        if (nested)
            return nested;

        if (!built_for_drop && get_nested)
        {
            try
            {
                LOG_TRACE(log, "Loading table for drop without startup");
                built_for_drop = get_nested(getStorageID());
                get_nested = {};
            }
            catch (...)
            {
                LOG_WARNING(log, "Failed to load table for drop: {}. Data cleanup will be handled by the database engine.",
                            getCurrentExceptionMessage(false));
            }
        }
        return built_for_drop;
    }

    /// The storage if it is already loaded, otherwise null. Does not wait for a load in progress.
    StoragePtr nestedIfResolved() const
    {
        std::lock_guard lock{resolved_nested_mutex};
        return nested;
    }

    StorageMetadataPtr metadata_before_load; /// Reported by `getInMemoryMetadataPtr` until the table is loaded.
    mutable std::recursive_mutex nested_mutex; /// Guards `get_nested`, `built_for_drop` and loading `nested`.
    /// Guards `nested` for the callers that hold the database mutex. `nested` is written while holding both mutexes.
    /// Nothing that may take `nested_mutex` or a database mutex is called while holding it.
    mutable std::mutex resolved_nested_mutex;
    mutable GetNestedFunc get_nested; /// Factory that creates the real storage. Cleared after first use.
    const String engine_name; /// Engine from the `CREATE` query, reported until the real storage exists.
    const bool stores_data_on_disk; /// What the engine keeps its data on, reported until the real storage exists.
    const bool supports_replication; /// Whether the engine replicates, reported until the real storage exists.
    /// See `checkTableCanBeRenamedByDatabaseRename`.
    StorageFactory::CheckDatabaseRenameFn * const check_database_rename_fn;
    const ASTPtr storage_def_for_database_rename;
    mutable StoragePtr nested; /// The materialized real storage, set on first access.
    mutable StoragePtr built_for_drop; /// Built without startup for `DROP`, see `tryGetNestedForDrop`.
    mutable std::atomic<bool> is_loaded{false}; /// Set once `nested` has been assigned, see `getLoadedTable`.
    /// The actions stopped by `SYSTEM STOP` before the table was loaded, with the key of the lock in `ActionLocksManager`,
    /// see `addPendingActionLock`. Guarded by `nested_mutex`.
    mutable ActionLocksManager::PendingActionLocks pending_action_locks;
    LoggerPtr log;
};

}
