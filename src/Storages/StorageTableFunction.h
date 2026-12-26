#pragma once
#include <Storages/IStorage.h>
#include <TableFunctions/ITableFunction.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/StorageProxy.h>
#include <base/isSharedPtrUnique.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Interpreters/getHeaderForProcessingStage.h>
#include <Interpreters/Context_fwd.h>
#include <Common/CurrentThread.h>
#include <base/scope_guard.h>
#include <Storages/SelectQueryInfo.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCOMPATIBLE_COLUMNS;
}

using GetNestedStorageFunc = std::function<StoragePtr()>;

/// Lazily creates underlying storage.
/// Adds ConversionTransform in case of structure mismatch.
class StorageTableFunctionProxy final : public StorageProxy
{
public:
    StorageTableFunctionProxy(const StorageID & table_id_, GetNestedStorageFunc get_nested_,
            ColumnsDescription cached_columns, bool add_conversion_ = true, bool has_unreplicated_table_data_on_disk_ = false)
    : StorageProxy(table_id_), get_nested(std::move(get_nested_)), add_conversion(add_conversion_)
    , has_unreplicated_table_data_on_disk(has_unreplicated_table_data_on_disk_)
    {
        StorageInMemoryMetadata cached_metadata;
        cached_metadata.setColumns(std::move(cached_columns));
        setInMemoryMetadata(cached_metadata);
    }

    /// Does not take `nested_mutex`, which `getNestedImpl` holds while the table function is executed:
    /// a query that looks at every table must not wait for a remote source that another query waits for.
    StoragePtr tryGetNested() const override
    {
        return nestedIfResolved();
    }

    bool isNestedInUse() const override
    {
        std::lock_guard lock{resolved_nested_mutex};
        return nested && !isSharedPtrUnique(nested);
    }

    StoragePtr getNestedImpl() const
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            return nested;

        auto nested_storage = get_nested();
        nested_storage->startup();
        {
            std::lock_guard resolved_lock{resolved_nested_mutex};
            nested_storage->renameInMemory(getStorageID());
            nested = nested_storage;
        }
        get_nested = {};
        return nested;
    }

    StoragePtr getNested() const override
    {
        StoragePtr nested_storage = getNestedImpl();
        chassert(!nested_storage->getStoragePolicy());
        chassert(!nested_storage->storesDataOnDisk());
        return nested_storage;
    }

    /// Table functions cannot have storage policy and cannot store data on disk.
    /// We may check if table is readonly or stores data on disk on DROP TABLE.
    /// Avoid loading nested table by returning nullptr/false for all table functions.
    StoragePolicyPtr getStoragePolicy() const override { return nullptr; }
    bool storesDataOnDisk() const override { return false; }
    /// Reported by the table function itself, so that the check does not execute it.
    bool hasUnreplicatedTableDataOnDisk() const override { return has_unreplicated_table_data_on_disk; }
    bool supportsReplication() const override { return false; }
    /// No table function yields a shared storage. Answered without resolving: `CREATE` asks this right after the
    /// proxy is built, and executing the table function there (e.g. inferring the structure from a remote source)
    /// would fail the query with an error of the source instead of a check that follows.
    bool isSharedStorage() const override { return false; }

    /// `RENAME` calls this with the database mutex held, and resolving a table function there can look up
    /// a table in the same database (`view` analyzes its query) and deadlock. No storage a table function
    /// yields restricts a rename, so an unresolved one has nothing to check.
    void checkTableCanBeRenamed(const StorageID & new_name) const override
    {
        if (auto storage = nestedIfResolved())
            storage->checkTableCanBeRenamed(new_name);
    }
    void checkTableCanBeRenamedByDatabaseRename(const String & new_database_name) const override
    {
        if (auto storage = nestedIfResolved())
            storage->checkTableCanBeRenamedByDatabaseRename(new_database_name);
    }

    /// A table defined from a table function keeps no data of its own, so `BACKUP` and `RESTORE` store and recreate only
    /// its definition. Forwarding these would run the table function, which fails while its source is missing.
    void applyMetadataChangesToCreateQueryForBackup(const ASTPtr & create_query) const override
    {
        IStorage::applyMetadataChangesToCreateQueryForBackup(create_query); // NOLINT(bugprone-parent-virtual-call)
    }
    void backupData(BackupEntriesCollector & backup_entries_collector, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override
    {
        IStorage::backupData(backup_entries_collector, data_path_in_backup, partitions); // NOLINT(bugprone-parent-virtual-call)
    }
    void restoreDataFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup, const std::optional<ASTs> & partitions) override
    {
        IStorage::restoreDataFromBackup(restorer, data_path_in_backup, partitions); // NOLINT(bugprone-parent-virtual-call)
    }
    bool supportsBackupPartition() const override { return false; }
    void finalizeRestoreFromBackup() override {}

    /// A table function that has not been resolved yet holds no data and has started no background
    /// activity, so size and lock queries have a correct answer that does not require resolving it.
    ActionLock getActionLock(StorageActionBlockType action_type) override
    {
        auto storage = nestedIfResolved();
        return storage ? storage->getActionLock(action_type) : ActionLock{};
    }

    Strings getDataPaths() const override
    {
        auto storage = nestedIfResolved();
        return storage ? storage->getDataPaths() : Strings{};
    }

    ColumnSizeByName getColumnSizes() const override
    {
        auto storage = nestedIfResolved();
        return storage ? storage->getColumnSizes() : ColumnSizeByName{};
    }

    ColumnSizeByName getColumnSizes(const Names & columns, bool calculate_subcolumn_sizes) const override
    {
        auto storage = nestedIfResolved();
        return storage ? storage->getColumnSizes(columns, calculate_subcolumn_sizes) : ColumnSizeByName{};
    }

    std::optional<ColumnSizeByName> tryGetColumnSizes(const ContextPtr & query_context) const override
    {
        auto storage = nestedIfResolved();
        return storage ? storage->tryGetColumnSizes(query_context) : ColumnSizeByName{};
    }

    std::optional<UInt64> totalRows(ContextPtr query_context) const override
    {
        auto storage = nestedIfResolved();
        return storage ? storage->totalRows(query_context) : std::nullopt;
    }

    std::optional<MinMaxCountStatistics>
    getMinMaxCountStatistics(const MinMaxCountColumns & columns, const StorageSnapshotPtr & storage_snapshot, ContextPtr query_context) const override
    {
        auto storage = nestedIfResolved();
        if (!storage)
            return std::nullopt;
        return storage->getMinMaxCountStatistics(columns, getNestedSnapshotIfStatePinned(storage, storage_snapshot, query_context), query_context);
    }

    std::optional<UInt64> totalBytes(ContextPtr query_context) const override
    {
        auto storage = nestedIfResolved();
        return storage ? storage->totalBytes(query_context) : std::nullopt;
    }

    std::optional<UInt64> lifetimeRows() const override
    {
        auto storage = nestedIfResolved();
        return storage ? storage->lifetimeRows() : std::nullopt;
    }

    std::optional<UInt64> lifetimeBytes() const override
    {
        auto storage = nestedIfResolved();
        return storage ? storage->lifetimeBytes() : std::nullopt;
    }

    void startup() override { }
    void shutdown(bool is_drop) override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            nested->shutdown(is_drop);
    }

    void flushAndPrepareForShutdown() override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            nested->flushAndPrepareForShutdown();
    }

    void updateExternalDynamicMetadataIfExists(ContextPtr context) override
    {
        auto storage = getNested();
        storage->updateExternalDynamicMetadataIfExists(context);

        /// Keep the cached schema contract of the proxy, but propagate generated-column classification that the
        /// nested storage could only discover later. Copying the complete nested structure would make external
        /// schema drift silently change the columns persisted by `CREATE TABLE ... AS table_function(...)`.
        auto proxy_metadata = getInMemoryMetadataPtr(context, false);
        const auto nested_metadata = storage->getInMemoryMetadataPtr(context, false);
        auto proxy_columns = proxy_metadata->getColumns();
        bool changed = false;

        for (const auto & nested_column : nested_metadata->getColumns())
        {
            if (nested_column.default_desc.kind != ColumnDefaultKind::Materialized)
                continue;

            const auto * proxy_column = proxy_columns.tryGet(nested_column.name);
            if (!proxy_column || !proxy_column->type->equals(*nested_column.type)
                || proxy_column->default_desc.kind != ColumnDefaultKind::Default)
                continue;

            auto copy_default = [&](ColumnDescription & column)
            {
                column.default_desc = nested_column.default_desc;
                changed = true;
            };
            proxy_columns.modify(nested_column.name, copy_default);
        }

        /// A data lake pins the table state selected for the query (e.g. by `iceberg_snapshot_id`) in its metadata here.
        /// Carry it in the metadata of the proxy, which the query is analyzed with, so that `read` passes it back to
        /// the nested storage: two `SELECT`s of one query can pin different states.
        const bool has_state = nested_metadata->datalake_table_state || proxy_metadata->datalake_table_state;

        if (changed || has_state)
        {
            StorageInMemoryMetadata updated_metadata = *proxy_metadata;
            if (changed)
                updated_metadata.setColumns(std::move(proxy_columns));
            updated_metadata.datalake_table_state = nested_metadata->datalake_table_state;
            setInMemoryMetadata(updated_metadata);
        }
    }

    /// The metadata of the proxy is the cached column contract rather than the metadata of `nested`,
    /// so only the data lake state pinned during analysis is taken from it. The schema of `nested` belongs
    /// to that state as well, and another `SELECT` of the query can change the current one before this
    /// one reads, so `nested` builds its metadata from the state.
    StorageSnapshotPtr getNestedSnapshot(const StoragePtr & storage, const StorageSnapshotPtr & proxy_snapshot, ContextPtr context) const override
    {
        if (proxy_snapshot && proxy_snapshot->metadata && proxy_snapshot->metadata->datalake_table_state)
            return storage->getStorageSnapshot(
                storage->getInMemoryMetadataForDataLakeTableState(*proxy_snapshot->metadata->datalake_table_state, context), context);
        const auto nested_metadata = storage->getInMemoryMetadataPtr(context, false);
        return storage->getStorageSnapshot(nested_metadata, context);
    }

    void drop() override
    {
        std::lock_guard lock{nested_mutex};
        if (nested)
            nested->drop();
    }

    /// File-like table functions rebuild the nested storage from the current external schema and
    /// ignore the columns cached at DDL time, while `read()` below hands PREWHERE to the nested
    /// storage and only converts types afterwards. `StorageProxy`'s forward is by name, so it
    /// cannot catch a column whose cached type drifted: drop those columns from the contract.
    std::optional<NameSet> supportedPrewhereColumns() const override
    {
        auto storage = getNested();
        auto query_context = CurrentThread::tryGetQueryContext();
        const auto actual_metadata = storage->getInMemoryMetadataPtr(query_context, false);
        const auto cached_metadata = getInMemoryMetadataPtr(query_context, false);
        return supportedPrewhereColumnsImpl(*storage, *actual_metadata, *cached_metadata);
    }

    /// The schema of a data lake belongs to the table state that the query pinned in `storage_snapshot`, and `read`
    /// below reads `nested` with the metadata built from that state. So the columns are compared with that metadata
    /// rather than with the current one, which another `SELECT` of the query may have moved to another state.
    std::optional<NameSet> supportedPrewhereColumnsForSnapshot(const StorageSnapshotPtr & storage_snapshot, ContextPtr context) const override
    {
        if (!storage_snapshot || !storage_snapshot->metadata)
            return supportedPrewhereColumns();

        auto storage = getNested();
        const auto nested_snapshot = getNestedSnapshot(storage, storage_snapshot, context);
        return supportedPrewhereColumnsImpl(*storage, *nested_snapshot->metadata, *storage_snapshot->metadata);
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
        auto nested_snapshot = getNestedSnapshot(storage, storage_snapshot, context);

        /// A row policy pushed down as `row_level_filter` is built against the cached column types of the proxy, but it
        /// is executed in the read of `nested`, before the conversion below. Build it against the types of `nested`
        /// for this read, and restore it afterwards: the header below and the caller expect the filter of the proxy.
        FilterDAGInfoPtr proxy_row_level_filter = query_info.row_level_filter;
        if (add_conversion && proxy_row_level_filter)
            if (auto nested_row_level_filter = castFilterInputsToSnapshotTypes(*proxy_row_level_filter, *nested_snapshot, context))
                query_info.row_level_filter = std::move(nested_row_level_filter);
        SCOPE_EXIT({ query_info.row_level_filter = proxy_row_level_filter; });

        storage->read(query_plan, column_names, nested_snapshot, query_info, context,
                                  processed_stage, max_block_size, num_streams);
        query_info.row_level_filter = proxy_row_level_filter;
        if (add_conversion)
        {
            auto from_header = query_plan.getCurrentHeader();
            auto to_header = getHeaderForProcessingStage(column_names, storage_snapshot,
                                                         query_info, context, processed_stage);

            auto convert_actions_dag = ActionsDAG::makeConvertingActions(
                    from_header->getColumnsWithTypeAndName(),
                    to_header->getColumnsWithTypeAndName(),
                    ActionsDAG::MatchColumnsMode::Name,
                    context);

            auto step = std::make_unique<ExpressionStep>(
                query_plan.getCurrentHeader(),
                std::move(convert_actions_dag));

            step->setStepDescription("Converting columns");
            query_plan.addStep(std::move(step));
        }
    }

    SinkToStoragePtr write(
            const ASTPtr & query,
            const StorageMetadataPtr & metadata_snapshot,
            ContextPtr context,
            bool async_insert) override
    {
        auto storage = getNested();
        auto cached_structure = metadata_snapshot->getSampleBlock();
        auto nested_metadata_snapshot = storage->getInMemoryMetadataPtr(context, false);
        auto actual_structure = nested_metadata_snapshot->getSampleBlock();
        if (!blocksHaveEqualStructure(actual_structure, cached_structure) && add_conversion)
        {
            throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS, "Source storage and table function have different structure");
        }
        return storage->write(query, metadata_snapshot, context, async_insert);
    }

    StorageWriteSessionPtr beginWrite(
            const ASTPtr & query,
            const StorageMetadataPtr & metadata_snapshot,
            ContextPtr context,
            bool async_insert) override
    {
        /// The same check as in `write`.
        auto storage = getNested();
        auto cached_structure = metadata_snapshot->getSampleBlock();
        auto nested_metadata_snapshot = storage->getInMemoryMetadataPtr(context, false);
        auto actual_structure = nested_metadata_snapshot->getSampleBlock();
        if (!blocksHaveEqualStructure(actual_structure, cached_structure) && add_conversion)
        {
            throw Exception(ErrorCodes::INCOMPATIBLE_COLUMNS, "Source storage and table function have different structure");
        }
        return storage->beginWrite(query, metadata_snapshot, context, async_insert);
    }

    /// `RENAME` calls this with the database mutex held, so it must not take `nested_mutex`,
    /// which `getNestedImpl` holds while the table function looks up tables.
    void renameInMemory(const StorageID & new_table_id) override
    {
        std::lock_guard lock{resolved_nested_mutex};
        IStorage::renameInMemory(new_table_id); // NOLINT(bugprone-parent-virtual-call)
        if (nested)
            nested->renameInMemory(new_table_id);
    }

    bool isView() const override { return false; }
    void checkTableCanBeDropped([[ maybe_unused ]] ContextPtr query_context) const override {}
    /// Table functions store no data on disk, so there is nothing for the size guard to
    /// reject. Override (instead of inheriting StorageProxy's forward) to avoid loading
    /// the nested table, matching `checkTableCanBeDropped` above.
    void checkTableSizeBelowDropLimit([[ maybe_unused ]] ContextPtr query_context) const override {}

private:
    /// The nested storage if the table function has already been resolved, otherwise null.
    /// Never forward while holding `nested_mutex`: a nested size query can read remote metadata,
    /// and every read and write of this table takes the same mutex. Do not wait for it either:
    /// it is held while the table function is executed.
    /// Takes only `resolved_nested_mutex`, not `nested_mutex`: callers may hold the database mutex
    /// (`RENAME` does), while `getNestedImpl` holds `nested_mutex` when the table function looks up
    /// a table in the same database (`view` analyzes its query), so taking it here inverts the lock order.
    StoragePtr nestedIfResolved() const
    {
        std::lock_guard lock{resolved_nested_mutex};
        return nested;
    }

    /// The columns of the PREWHERE contract of `storage` without those whose type in `cached_metadata`, which
    /// the query is analyzed with, differs from the type in `actual_metadata`, which `storage` is read with.
    static std::optional<NameSet> supportedPrewhereColumnsImpl(
        const IStorage & storage, const StorageInMemoryMetadata & actual_metadata, const StorageInMemoryMetadata & cached_metadata)
    {
        auto supported = storage.supportedPrewhereColumns();

        const auto & actual_columns = actual_metadata.getColumns();
        auto cached_columns = cached_metadata.getColumns().getAllPhysical();

        NameSet drifted;
        for (const auto & cached : cached_columns)
        {
            auto actual = actual_columns.tryGetPhysical(cached.name);
            if (!actual || !actual->type->equals(*cached.type))
                drifted.insert(cached.name);
        }

        if (drifted.empty())
            return supported;

        if (!supported)
        {
            NameSet result;
            for (const auto & cached : cached_columns)
                if (!drifted.contains(cached.name))
                    result.insert(cached.name);
            return result;
        }

        std::erase_if(*supported, [&](const auto & name) { return drifted.contains(name); });
        return supported;
    }

    /// Serializes resolving the table function and the operations on the nested storage.
    mutable std::recursive_mutex nested_mutex;
    /// `nested` is written holding both mutexes and read holding either.
    mutable std::mutex resolved_nested_mutex;
    mutable GetNestedStorageFunc get_nested;
    mutable StoragePtr nested;
    const bool add_conversion;
    const bool has_unreplicated_table_data_on_disk;
};

}
