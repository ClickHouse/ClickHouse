#include <Processors/QueryPlan/executeQueryPlanIntoTemporaryTable.h>

#include <Core/Settings.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/PreparedSets.h>
#include <Interpreters/Set.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/Sinks/EmptySink.h>
#include <Processors/Transforms/SquashingTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <QueryPipeline/SizeLimits.h>
#include <Storages/ColumnsDescription.h>
#include <Storages/ConstraintsDescription.h>

namespace DB
{

namespace Setting
{
    extern const SettingsUInt64 interactive_delay;
    extern const SettingsUInt64 max_bytes_to_transfer;
    extern const SettingsUInt64 max_rows_to_transfer;
    extern const SettingsUInt64 min_external_table_block_size_rows;
    extern const SettingsUInt64 min_external_table_block_size_bytes;
    extern const SettingsOverflowMode transfer_overflow_mode;
}

TemporaryTableHolder executeQueryPlanIntoTemporaryTable(
    QueryPlan & query_plan,
    const QueryPlanOptimizationSettings & optimization_settings,
    const NamesAndTypesList & columns,
    const ContextMutablePtr & mutable_context)
{
    auto external_storage_holder = TemporaryTableHolder(
        mutable_context,
        ColumnsDescription(columns),
        ConstraintsDescription{},
        nullptr /*query*/,
        true /*create_for_global_subquery*/);

    StoragePtr external_storage = external_storage_holder.getTable();

    BuildQueryPipelineSettings build_pipeline_settings(mutable_context);
    auto builder = query_plan.buildQueryPipeline(optimization_settings, build_pipeline_settings);

    size_t min_block_size_rows = mutable_context->getSettingsRef()[Setting::min_external_table_block_size_rows];
    size_t min_block_size_bytes = mutable_context->getSettingsRef()[Setting::min_external_table_block_size_bytes];
    auto squashing = std::make_shared<SimpleSquashingChunksTransform>(builder->getSharedHeader(), min_block_size_rows, min_block_size_bytes);

    builder->resize(1);
    builder->addTransform(std::move(squashing));

    /// Fill the temporary table for the `GLOBAL IN` / `GLOBAL JOIN` subquery and at the
    /// same time enforce `max_rows_to_transfer` / `max_bytes_to_transfer` — see Issue
    /// #103333. We reuse `CreatingSetsTransform` (the same transform the old analyzer
    /// uses inside `DelayedCreatingSetsStep`): with `set_and_key->set` left null it
    /// only writes the materialized rows into `external_table` and applies
    /// `network_transfer_limits` after `materializeBlock`, raising
    /// `SET_SIZE_LIMIT_EXCEEDED` with the `"IN/JOIN external table"` reason on
    /// `THROW` and stopping the input on `BREAK`. This keeps the analyzer
    /// behaviour in lockstep with the old analyzer.
    const auto & subquery_settings = mutable_context->getSettingsRef();
    SizeLimits network_transfer_limits(
        subquery_settings[Setting::max_rows_to_transfer],
        subquery_settings[Setting::max_bytes_to_transfer],
        subquery_settings[Setting::transfer_overflow_mode]);

    auto set_and_key = std::make_shared<SetAndKey>();
    set_and_key->external_table = external_storage;

    builder->addCreatingSetsTransform(
        std::make_shared<const Block>(Block{}),
        std::move(set_and_key),
        network_transfer_limits,
        /* prepared_sets_cache = */ nullptr,
        /* spill_settings = */ {});

    auto pipeline = QueryPipelineBuilder::getPipeline(std::move(*builder));

    pipeline.complete(std::make_shared<EmptySink>(pipeline.getSharedHeader()));
    CompletedPipelineExecutor executor(pipeline);
    if (mutable_context->hasQueryContext())
    {
        if (auto cancel_callback = mutable_context->getQueryContext()->getInteractiveCancelCallback())
            executor.setCancelCallback(std::move(cancel_callback), std::max(UInt64(100), mutable_context->getSettingsRef()[Setting::interactive_delay] / 1000));
    }
    executor.execute();

    return external_storage_holder;
}

}
