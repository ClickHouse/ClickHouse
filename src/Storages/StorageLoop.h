#pragma once
#include <Storages/IStorage.h>
#include <Parsers/IAST_fwd.h>


namespace DB
{

    class StorageLoop final : public IStorage
    {
    public:
        StorageLoop(
                const StorageID & table_id,
                StoragePtr inner_storage_,
                ASTPtr inner_table_function_ast_ = nullptr);

        std::string getName() const override { return "Loop"; }

        QueryProcessingStage::Enum
        getQueryProcessingStage(ContextPtr, QueryProcessingStage::Enum, const StorageSnapshotPtr &, SelectQueryInfo &) const override;

        void read(
                QueryPlan & query_plan,
                const Names & column_names,
                const StorageSnapshotPtr & storage_snapshot,
                SelectQueryInfo & query_info,
                ContextPtr context,
                QueryProcessingStage::Enum processed_stage,
                size_t max_block_size,
                size_t num_streams) override;

        bool readsFromOtherTables() const override { return true; }

        bool supportsTrivialCountOptimization(const StorageSnapshotPtr &, ContextPtr) const override { return false; }

        void checkAccessToReadSources(const ContextPtr & context) const override { inner_storage->checkAccessToReadSources(context); }

    private:
        StoragePtr inner_storage;
        ASTPtr inner_table_function_ast;
    };
}
