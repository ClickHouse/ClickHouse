#pragma once

#include <Processors/QueryPlan/SourceStepWithFilter.h>

#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageWithCommonVirtualColumns.h>

namespace DB
{

class StorageDummy final : public StorageWithCommonVirtualColumns
{
public:
    StorageDummy(
        const StorageID & table_id_,
        const ColumnsDescription & columns_,
        const StorageSnapshotPtr & original_storage_snapshot_ = nullptr,
        bool supports_replication_ = false);

    std::string getName() const override { return "StorageDummy"; }

    static VirtualColumnsDescription createVirtuals(const StorageSnapshotPtr & original_storage_snapshot);

    bool supportsSampling() const override { return true; }
    bool supportsFinal() const override { return true; }
    bool supportsPrewhere() const override { return true; }

    std::optional<NameSet> supportedPrewhereColumns() const override
    {
        return original_storage_snapshot ? original_storage_snapshot->storage.supportedPrewhereColumns() : std::nullopt;
    }

    bool supportedPrewhereColumnsIncludeSubcolumns() const override
    {
        return original_storage_snapshot && original_storage_snapshot->storage.supportedPrewhereColumnsIncludeSubcolumns();
    }

    bool supportsSubcolumns() const override { return true; }
    bool supportsColumnsWithDynamicStructure() const override { return true; }
    bool canMoveConditionsToPrewhere() const override
    {
        return original_storage_snapshot ? original_storage_snapshot->storage.canMoveConditionsToPrewhere() : false;
    }

    bool hasEvenlyDistributedRead() const override
    {
        return original_storage_snapshot ? original_storage_snapshot->storage.hasEvenlyDistributedRead() : false;
    }

    QueryProcessingStage::Enum getQueryProcessingStage(
        ContextPtr local_context,
        QueryProcessingStage::Enum to_stage,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info) const override;

    void readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr local_context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;

    bool supportsReplication() const override { return supports_replication; }

    /// The `Distributed` table that this table replaced in the query for a shard, and whether it has partition moves.
    void setReplacedDistributedTable(const StorageID & table, bool has_partition_moves)
    {
        replaced_distributed_table = table;
        replaced_distributed_table_has_partition_moves = has_partition_moves;
    }
    [[nodiscard]] const std::optional<StorageID> & getReplacedDistributedTable() const { return replaced_distributed_table; }
    [[nodiscard]] bool replacedDistributedTableHasPartitionMoves() const { return replaced_distributed_table_has_partition_moves; }

private:
    std::optional<StorageID> replaced_distributed_table;
    bool replaced_distributed_table_has_partition_moves = false;

    /// The original storage snapshot which is replaced during planning. See collectFiltersForAnalysis for example.
    StorageSnapshotPtr original_storage_snapshot;
    const bool supports_replication;
};

class ReadFromDummy final : public SourceStepWithFilter
{
public:
    explicit ReadFromDummy(
        const Names & column_names_,
        const SelectQueryInfo & query_info_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        const StorageDummy & storage_);

    [[nodiscard]] const StorageDummy & getStorage() const
    {
        return storage;
    }

    [[nodiscard]] const Names & getColumnNames() const
    {
        return column_names;
    }

    [[nodiscard]] String getName() const override { return "ReadFromDummy"; }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    [[nodiscard]] QueryPlanStepPtr clone() const override
    {
        return std::make_unique<ReadFromDummy>(column_names, query_info, storage_snapshot, context, storage);
    }

private:
    const StorageDummy & storage;
    Names column_names;
};

}
