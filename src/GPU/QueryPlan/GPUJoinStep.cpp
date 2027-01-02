#include <GPU/QueryPlan/GPUJoinStep.h>

#if USE_GPU

#include <GPU/GPUDevice.h>
#include <GPU/GPUHashJoin.h>
#include <GPU/QueryPlan/GPUChunk.h>

#include <Core/Block.h>
#include <IO/Operators.h>
#include <Interpreters/TableJoin.h>
#include <Processors/IAccumulatingTransform.h>
#include <Processors/IProcessor.h>
#include <Processors/Port.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/Exception.h>
#include <Common/JSONBuilder.h>

#include <utility>
#include <vector>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

using GPUJoinPtr = std::shared_ptr<IGPUJoin>;

class GPUJoinBuildTransform : public IAccumulatingTransform
{
public:
    explicit GPUJoinBuildTransform(GPUJoinPtr join_)
        : IAccumulatingTransform(gpuPortHeader(), gpuPortHeader())
        , join(std::move(join_))
    {
    }

    String getName() const override { return "GPUJoinBuild"; }

protected:
    void consume(Chunk chunk) override { join->addBlockToJoin(extractGPUChunk(chunk, getName())); }

    Chunk generate() override
    {
        join->onBuildPhaseFinish();
        return {};
    }

private:
    const GPUJoinPtr join;
};

class GPUJoinProbeTransform : public IProcessor
{
public:
    GPUJoinProbeTransform(GPUJoinPtr join_, std::vector<size_t> positions_)
        : IProcessor({gpuPortHeader(), gpuPortHeader()}, {gpuPortHeader()})
        , join(std::move(join_))
        , positions(std::move(positions_))
    {
    }

    String getName() const override { return "GPUJoinProbe"; }

    InputPort & leftInput() { return inputs.front(); }
    InputPort & builtInput() { return inputs.back(); }

    Status prepare() override
    {
        OutputPort & output = outputs.front();
        if (output.isFinished())
        {
            leftInput().close();
            builtInput().close();
            return Status::Finished;
        }

        if (!output.canPush())
        {
            leftInput().setNotNeeded();
            return Status::PortFull;
        }

        if (!builtInput().isFinished())
        {
            builtInput().setNeeded();
            if (builtInput().hasData())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Rows from the build of a join on the GPU, which has none to send");
            return Status::NeedData;
        }

        if (joined_chunk)
        {
            output.push(std::move(joined_chunk));
            return Status::PortFull;
        }

        if (leftInput().isFinished())
        {
            output.finish();
            return Status::Finished;
        }

        leftInput().setNeeded();
        if (!leftInput().hasData())
            return Status::NeedData;
        left_chunk = leftInput().pull();
        return Status::Ready;
    }

    void work() override
    {
        const GPUChunkPtr joined = join->joinBlock(extractGPUChunk(left_chunk, getName()));
        left_chunk.clear();
        if (!joined)
            return;

        auto result = std::make_shared<GPUChunk>(joined->sharedStream(), joined->rows());
        for (const size_t position : positions)
            result->addColumn(joined->column(position), joined);
        joined_chunk = toChunk(std::move(result));
    }

private:
    const GPUJoinPtr join;
    const std::vector<size_t> positions;

    Chunk left_chunk;
    Chunk joined_chunk;
};

}

GPUJoinStep::GPUJoinStep(
    SharedHeader left_header_, SharedHeader right_header_, std::shared_ptr<const TableJoin> table_join_, SharedHeader output_header_)
    : table_join(std::move(table_join_))
{
    output_header = std::move(output_header_);
    updateInputHeaders({std::move(left_header_), std::move(right_header_)});
}

QueryPipelineBuilderPtr GPUJoinStep::updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings & settings)
{
    if (pipelines.size() != 2)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A join on the GPU of {} inputs, expected two", pipelines.size());

    const Block & left_header = *input_headers[0];
    const Block & right_header = *input_headers[1];
    const GPUJoinPtr join = std::make_shared<GPU::GPUHashJoin>(
        table_join, left_header, right_header, GPU::GPUDevice::instance().nextStream());

    std::vector<size_t> positions;
    for (const auto & column : *output_header)
    {
        if (left_header.has(column.name))
            positions.push_back(positionsIn(left_header, {column.name}, getName()).front());
        else
            positions.push_back(left_header.columns() + positionsIn(right_header, {column.name}, getName()).front());
    }

    const size_t num_streams = pipelines[0]->getNumStreams();

    {
        QueryPipelineBuilder & right = *pipelines[1];
        QueryPipelineProcessorsCollector collector(right, this);
        right.resize(1);
        right.addTransform(std::make_shared<GPUJoinBuildTransform>(join));
        right.resize(num_streams);
        processors = collector.detachProcessors();
    }

    auto pipeline = std::make_unique<QueryPipelineBuilder>(
        QueryPipelineBuilder::unitePipelines(std::move(pipelines), settings.max_threads, /*collected_processors=*/nullptr));

    QueryPipelineProcessorsCollector collector(*pipeline, this);
    pipeline->transform([&](const OutputPortRawPtrs & ports)
    {
        if (ports.size() != 2 * num_streams)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "{} ports for a join on the GPU of {} streams", ports.size(), num_streams);

        Processors probes;
        for (size_t i = 0; i < num_streams; ++i)
        {
            auto probe = std::make_shared<GPUJoinProbeTransform>(join, positions);
            connect(*ports[i], probe->leftInput());
            connect(*ports[num_streams + i], probe->builtInput());
            probes.push_back(std::move(probe));
        }
        return probes;
    });
    processors.append_range(collector.detachProcessors());
    return pipeline;
}

void GPUJoinStep::describePipeline(FormatSettings & settings) const
{
    IQueryPlanStep::describePipeline(processors, settings);
}

void GPUJoinStep::describeActions(FormatSettings & settings) const
{
    settings.out << settings.detail_prefix << "Type: " << toString(table_join->kind()) << "\n";
    settings.out << settings.detail_prefix << "Strictness: " << toString(table_join->strictness()) << "\n";
    settings.out << settings.detail_prefix << "Clauses: " << TableJoin::formatClauses(table_join->getClauses(), /*short_format=*/true) << "\n";
}

void GPUJoinStep::describeActions(JSONBuilder::JSONMap & map) const
{
    map.add("Type", toString(table_join->kind()));
    map.add("Strictness", toString(table_join->strictness()));
    map.add("Clauses", TableJoin::formatClauses(table_join->getClauses(), /*short_format=*/true));
}

}

#endif
