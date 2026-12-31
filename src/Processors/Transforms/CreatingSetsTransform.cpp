#include <Processors/Transforms/CreatingSetsTransform.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Processors/Sinks/SinkToStorage.h>
#include <Processors/Transforms/SetBuildState.h>

#include <Interpreters/Set.h>
#include <Interpreters/IJoin.h>
#include <Interpreters/Context.h>
#include <Storages/IStorage.h>

#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SET_SIZE_LIMIT_EXCEEDED;
}

CreatingSetsTransform::~CreatingSetsTransform()
{
    if (executor)
    {
        try
        {
            executor->cancel();
        }
        catch (...)
        {
            tryLogCurrentException(log, "Failed to cancel PushingPipelineExecutor");
        }
    }
}

CreatingSetsTransform::CreatingSetsTransform(
    SharedHeader in_header_,
    SharedHeader out_header_,
    SetAndKeyPtr set_and_key_,
    SizeLimits network_transfer_limits_,
    PreparedSetsCachePtr prepared_sets_cache_,
    SetSpillSettings spill_settings_,
    bool recoverable_build_)
    : IAccumulatingTransform(std::move(in_header_), std::move(out_header_))
    , set_and_key(std::move(set_and_key_))
    , build_state(std::make_unique<SetBuildState>(set_and_key, std::move(prepared_sets_cache_), recoverable_build_, std::move(spill_settings_)))
    , network_transfer_limits(std::move(network_transfer_limits_))
{
    set_spillables.add(set_and_key->spill_state);
}

IProcessor::Status CreatingSetsTransform::prepare()
{
    /// work() runs without the executor's graph lock, so it must not change port state; that happens here.
    /// The base class closes the input only on the path that still expects to generate output.
    if (finished_input)
        input.close();

    return IAccumulatingTransform::prepare();
}

void CreatingSetsTransform::work()
{
    try
    {
        if (!is_initialized)
            init();

        if (done_with_set && done_with_table)
            finishConsume();

        IAccumulatingTransform::work();
    }
    catch (...)
    {
        build_state->setException(std::current_exception());
        throw;
    }
}

void CreatingSetsTransform::startSubquery()
{
    build_state->start();

    if (set_and_key->external_table)
    {
        LOG_TRACE(log, "Filling temporary table.");
        /// TODO: make via port
        const auto metadata_snapshot = set_and_key->external_table->getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
        table_out = QueryPipeline(set_and_key->external_table->write({}, metadata_snapshot, nullptr, /*async_insert=*/false));
    }

    done_with_set = !build_state->buildsSet();
    done_with_table = !set_and_key->external_table;

    if ((done_with_set && !build_state->isSetFromCache()) && done_with_table)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Nothing to do with subquery");

    if (table_out.initialized())
    {
        executor = std::make_unique<PushingPipelineExecutor>(table_out);
        executor->start();
    }
}

void CreatingSetsTransform::init()
{
    is_initialized = true;
    startSubquery();
}

void CreatingSetsTransform::consume(Chunk chunk)
{
    build_state->read_rows += chunk.getNumRows();
    auto block = getInputPort().getHeader().cloneWithColumns(chunk.detachColumns());

    if (!done_with_set)
    {
        if (!set_and_key->set->insertFromBlock(block.getColumnsWithTypeAndName()))
            done_with_set = true;
    }

    if (!done_with_table)
    {
        block = materializeBlock(block);
        executor->push(block);

        rows_to_transfer += block.rows();
        bytes_to_transfer += block.bytes();

        if (!network_transfer_limits.check(rows_to_transfer, bytes_to_transfer, "IN/JOIN external table",
                ErrorCodes::SET_SIZE_LIMIT_EXCEEDED))
            done_with_table = true;
    }

    if (done_with_set && done_with_table)
        finishConsume();
}

Chunk CreatingSetsTransform::generate()
{
    if (build_state->buildsSet() && !build_state->completeSet([&] { set_and_key->set->finishInsert(); }))
        return {};

    if (table_out.initialized())
    {
        executor->finish();
        executor.reset();
        table_out.reset();
    }

    build_state->logResult();
    return {};
}

}
