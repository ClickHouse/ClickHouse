#pragma once

#include <Storages/StorageWithCommonVirtualColumns.h>


namespace DB
{
/// Implements `grants` system table, which allows you to get information about grants.
class StorageSystemGrants final : public StorageWithCommonVirtualColumns
{
public:
    StorageSystemGrants(const StorageID & table_id_, ColumnsDescription columns_description);

    std::string getName() const override { return "SystemGrants"; }
    bool isSystemStorage() const override { return true; }
    static ColumnsDescription getColumnsDescription();

    void readImpl(
        QueryPlan & query_plan,
        const Names & column_names,
        const StorageSnapshotPtr & storage_snapshot,
        SelectQueryInfo & query_info,
        ContextPtr context,
        QueryProcessingStage::Enum processed_stage,
        size_t max_block_size,
        size_t num_streams) override;
};

}
