#include <Storages/StorageLoop.h>
#include <Storages/StorageFactory.h>
#include <Interpreters/Context.h>
#include <Planner/Utils.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromLoopStep.h>
#include <Common/CurrentThread.h>


namespace DB
{
    StorageLoop::StorageLoop(
            const StorageID & table_id_,
            StoragePtr inner_storage_,
            ASTPtr inner_table_function_ast_)
            : IStorage(table_id_)
            , inner_storage(std::move(inner_storage_))
            , inner_table_function_ast(std::move(inner_table_function_ast_))
    {
        auto metadata_snapshot = inner_storage->getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
        setInMemoryMetadata(*metadata_snapshot);
    }

    QueryProcessingStage::Enum StorageLoop::getQueryProcessingStage(
        ContextPtr, QueryProcessingStage::Enum, const StorageSnapshotPtr &, SelectQueryInfo &) const
    {
        /// `LoopSource` always materialises the inner select with
        /// `QueryProcessingStage::Complete`, so the chunks it emits are plain column
        /// data. Delegating to `inner_storage` here could advertise `WithMergeableState`
        /// (e.g. when the inner storage is `Distributed`) and make the outer planner add
        /// a `MergingAggregatedStep`, which then trips on the missing chunk info — see
        /// issue #104863.
        return QueryProcessingStage::FetchColumns;
    }

    bool StorageLoop::mayReadViewSource(const ContextPtr & query_context) const
    {
        if (!inner_storage)
            return false;

        auto view_source = query_context->getViewSource();
        if (view_source && view_source->getStorageID().getFullNameNotQuoted() == inner_storage->getStorageID().getFullNameNotQuoted())
            return true;

        /// The inner query is planned as a top-level query in the caller's context, so it applies the inner table's
        /// row policy and `additional_table_filters` entry, and the `additional_result_filter`.
        return inner_storage->mayReadViewSource(query_context)
            || hiddenFilterMayReadTable(*inner_storage, "", query_context)
            || astContainsSubquery(parseAdditionalResultFilter(query_context->getSettingsRef()));
    }

    void StorageLoop::read(
            QueryPlan & query_plan,
            const Names & column_names,
            const StorageSnapshotPtr & storage_snapshot,
            SelectQueryInfo & query_info,
            ContextPtr context,
            QueryProcessingStage::Enum processed_stage,
            size_t max_block_size,
            size_t num_streams)
    {
        query_info.optimize_trivial_count = false;

        query_plan.addStep(std::make_unique<ReadFromLoopStep>(
                column_names, query_info, storage_snapshot, context, processed_stage, inner_storage,
                inner_table_function_ast, max_block_size, num_streams
        ));
    }

    void registerStorageLoop(StorageFactory & factory);
    void registerStorageLoop(StorageFactory & factory)
    {
        factory.registerStorage("Loop", [](const StorageFactory::Arguments & args)
        {
            StoragePtr inner_storage;
            return std::make_shared<StorageLoop>(args.table_id, inner_storage);
        },
        SecretArgumentsSpec{},
        {.stores_no_table_data = true},
        Documentation{
            .description = "Reads from an inner table or table function repeatedly, returning its rows in an infinite loop. "
                "It is the backing engine for the `loop` table function and is mainly useful for testing and generating continuous streams of data.",
            .syntax = "SELECT * FROM loop(database, table)"});
    }
}
