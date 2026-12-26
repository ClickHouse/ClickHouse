#include <Storages/StorageInput.h>
#include <Storages/IStorage.h>

#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeString.h>
#include <Interpreters/Context.h>

#include <memory>
#include <Processors/ISource.h>
#include <Processors/Sources/ThrowingExceptionSource.h>
#include <Processors/QueryPlan/ISourceStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_USAGE_OF_INPUT;
}

StorageInput::StorageInput(const StorageID & table_id, const ColumnsDescription & columns_)
    : StorageWithCommonVirtualColumns(table_id)
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setVirtuals(createVirtuals());
    setInMemoryMetadata(storage_metadata);
}

VirtualColumnsDescription StorageInput::createVirtuals()
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    desc.addEphemeral("_database", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Plan);
    return desc;
}


class StorageInputSource final : public ISource, WithContext
{
public:
    StorageInputSource(ContextPtr context_, SharedHeader sample_block) : ISource(std::move(sample_block)), WithContext(context_) {}

    Chunk generate() override
    {
        auto block = getContext()->getInputBlocksReaderCallback()(getContext());
        if (block.empty())
            return {};

        UInt64 num_rows = block.rows();
        return Chunk(block.getColumns(), num_rows);
    }

    String getName() const override { return "Input"; }
};


Pipe StorageInput::createInputFromClient(ContextPtr query_context, SharedHeader header)
{
    return Pipe(std::make_shared<StorageInputSource>(std::move(query_context), std::move(header)));
}

void StorageInput::setPipe(Pipe pipe_)
{
    pipe = std::move(pipe_);
    pipe_factory = {};
    was_pipe_initialized = true;
}

void StorageInput::setPipeFactory(std::function<Pipe()> factory)
{
    pipe = {};
    pipe_factory = std::move(factory);
    was_pipe_initialized = true;
}

class ReadFromInput : public ISourceStep
{
public:
    [[nodiscard]] std::string getName() const override { return "ReadFromInput"; }
    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    ReadFromInput(
        SharedHeader sample_block,
        Pipe pipe_,
        StorageInput & storage_)
        : ISourceStep(std::move(sample_block))
        , pipe(std::move(pipe_))
        , storage(storage_)
    {
    }

private:
    Pipe pipe;
    StorageInput & storage;
};

void StorageInput::readImpl(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & /*query_info*/,
    ContextPtr context,
    QueryProcessingStage::Enum /*processed_stage*/,
    size_t /*max_block_size*/,
    size_t /*num_streams*/)
{
    storage_snapshot->check(column_names);
    auto sample_block = std::make_shared<const Block>(storage_snapshot->metadata->getSampleBlock());
    Pipe input_source_pipe;

    auto query_context = context->getQueryContext();
    /// It is TCP request if we have callbacks for input().
    if (query_context->getInputBlocksReaderCallback())
    {
        /// Send structure to the client.
        if (!is_input_initialized)
        {
            query_context->initializeInput(storage_snapshot->metadata->getColumns(), *sample_block);
            is_input_initialized = true;
        }
        input_source_pipe = createInputFromClient(query_context, sample_block);
    }

    auto reading = std::make_unique<ReadFromInput>(
        std::move(sample_block),
        std::move(input_source_pipe),
        *this);

    query_plan.addStep(std::move(reading));
}

void ReadFromInput::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    /// One-shot guard: applies to both the callback-backed path and the HTTP shared-pipe path below.
    if (storage.was_pipe_used)
        throw Exception(ErrorCodes::INVALID_USAGE_OF_INPUT,
            "Table function `input` can only be read once per query because it is a one-shot stream from the client. "
            "To reference the data multiple times, wrap `input` in a `MATERIALIZED` CTE "
            "and enable the `enable_materialized_cte` setting (without the setting `MATERIALIZED` is just a hint and the CTE is still inlined): "
            "`SETTINGS enable_materialized_cte = 1 WITH cte AS MATERIALIZED (SELECT ... FROM input(...)) ...`.");

    if (!pipe.empty())
    {
        pipeline.init(std::move(pipe));
        storage.was_pipe_used = true;
        return;
    }

    if (!storage.was_pipe_initialized)
        throw Exception(ErrorCodes::INVALID_USAGE_OF_INPUT, "Input stream is not initialized, input() must be used only in INSERT SELECT query");

    if (storage.pipe_factory)
    {
        auto factory = std::move(storage.pipe_factory);
        storage.pipe_factory = {};
        storage.was_pipe_used = true;
        pipeline.init(factory());
        return;
    }

    pipeline.init(std::move(storage.pipe));
    storage.was_pipe_used = true;
}

}
