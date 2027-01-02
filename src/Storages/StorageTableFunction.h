#pragma once
#include <Storages/IStorage.h>
#include <TableFunctions/ITableFunction.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/StorageProxy.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ExpressionStep.h>
#include <Interpreters/getHeaderForProcessingStage.h>
#include <Interpreters/Context_fwd.h>
#include <Common/CurrentThread.h>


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
            ColumnsDescription cached_columns, bool add_conversion_ = true, bool has_unreplicated_table_data_on_disk_ = false,
            bool is_object_storage_ = false, bool is_data_lake_ = false)
    : StorageProxy(table_id_), get_nested(std::move(get_nested_)), add_conversion(add_conversion_)
    , is_object_storage(is_object_storage_), is_data_lake(is_data_lake_)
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
        std::lock_guard lock{resolved_nested_mutex};
        return nested;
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
    /// Reported by the table function itself, so that classifying the table (e.g. whether an `INSERT` writes out
    /// to external storage, which `disable_insertion_and_mutation` allows) does not execute the table function.
    bool isObjectStorage() const override { return is_object_storage; }
    bool isDataLake() const override { return is_data_lake; }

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
    getMinMaxCountStatistics(const MinMaxCountColumns & columns, const StorageSnapshotPtr &, ContextPtr query_context) const override
    {
        auto storage = nestedIfResolved();
        return storage ? storage->getMinMaxCountStatistics(columns, nullptr, query_context) : std::nullopt;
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

        /// The cached metadata has no virtual columns: they are known only to the nested storage.
        /// `DESCRIBE` with `describe_include_virtual_columns` reads them from the metadata of this table.
        const auto & nested_virtuals = nested_metadata->virtuals;
        bool virtuals_changed = nested_virtuals.size() != proxy_metadata->virtuals.size();
        for (auto it = nested_virtuals.begin(); !virtuals_changed && it != nested_virtuals.end(); ++it)
            virtuals_changed = !proxy_metadata->virtuals.has(it->name);

        if (changed || virtuals_changed)
        {
            StorageInMemoryMetadata updated_metadata = *proxy_metadata;
            if (changed)
                updated_metadata.setColumns(std::move(proxy_columns));
            if (virtuals_changed)
                updated_metadata.setVirtuals(nested_virtuals);
            setInMemoryMetadata(updated_metadata);
        }
    }

    void drop() override
    {
        std::lock_guard lock{nested_mutex};
        /// A nested storage resolved after `checkTableCanBeDropped` (e.g. by a read that was executing the
        /// table function meanwhile) was not authorized to delete its data in the dropping session.
        bool authorized = false;
        {
            std::lock_guard resolved_lock{resolved_nested_mutex};
            authorized = nested_drop_authorized;
        }
        if (nested && authorized)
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
        auto supported = storage->supportedPrewhereColumns();

        auto actual_metadata = storage->getInMemoryMetadataPtr(query_context, false);
        auto cached_metadata = getInMemoryMetadataPtr(query_context, false);
        const auto & actual_columns = actual_metadata->getColumns();
        auto cached_columns = cached_metadata->getColumns().getAllPhysical();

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

    /// `IStorage` defaults to `false`, which would make `SELECT count()` parse the external data instead of
    /// counting rows from the metadata (e.g. Parquet footers) as the nested `File`, `URL` or object storage does.
    /// Asked only when planning a read of this table, which resolves the table function anyway.
    bool supportsTrivialCountOptimization(const StorageSnapshotPtr &, ContextPtr query_context) const override
    {
        auto storage = getNested();
        const auto nested_metadata = storage->getInMemoryMetadataPtr(query_context, false);
        auto nested_snapshot = storage->getStorageSnapshot(nested_metadata, query_context);
        return storage->supportsTrivialCountOptimization(nested_snapshot, query_context);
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
        const auto nested_metadata = storage->getInMemoryMetadataPtr(context, false);
        auto nested_snapshot = storage->getStorageSnapshot(nested_metadata, context);
        storage->read(query_plan, column_names, nested_snapshot, query_info, context,
                                  processed_stage, max_block_size, num_streams);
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
    /// Not resolving the table function keeps `DROP` working while its source is unavailable, and `drop` above
    /// does nothing with a nested storage that was not resolved at the time of this check. Once resolved, `drop`
    /// delegates to it (e.g. an Iceberg table deletes its files), so the nested storage must authorize that in the
    /// dropping session. A nested storage published after this check, by a query that was executing the table
    /// function meanwhile, was not authorized, so `drop` leaves it alone.
    void checkTableCanBeDropped(ContextPtr query_context) const override
    {
        {
            std::lock_guard lock{resolved_nested_mutex};
            nested_drop_authorized = false;
        }
        auto storage = nestedIfResolved();
        if (!storage)
            return;
        storage->checkTableCanBeDropped(query_context);
        std::lock_guard lock{resolved_nested_mutex};
        nested_drop_authorized = true;
    }
    /// Table functions store no data on disk, so there is nothing for the size guard to
    /// reject. Override (instead of inheriting StorageProxy's forward) to avoid loading
    /// the nested table, matching `checkTableCanBeDropped` above.
    void checkTableSizeBelowDropLimit([[ maybe_unused ]] ContextPtr query_context) const override {}

private:
    /// The nested storage if the table function has already been resolved, otherwise null.
    /// Never forward while holding `nested_mutex`: a nested size query can read remote metadata,
    /// and every read and write of this table takes the same mutex. Do not wait for it either:
    /// it is held while the table function is executed.
    StoragePtr nestedIfResolved() const
    {
        std::lock_guard lock{resolved_nested_mutex};
        return nested;
    }

    mutable std::recursive_mutex nested_mutex;
    /// `nested` is written holding both mutexes and read holding either.
    mutable std::mutex resolved_nested_mutex;
    mutable GetNestedStorageFunc get_nested;
    mutable StoragePtr nested;
    /// Whether the last `checkTableCanBeDropped` authorized `drop` of `nested`. Guarded by `resolved_nested_mutex`.
    mutable bool nested_drop_authorized = false;
    const bool add_conversion;
    const bool is_object_storage;
    const bool is_data_lake;
    const bool has_unreplicated_table_data_on_disk;
};

}
