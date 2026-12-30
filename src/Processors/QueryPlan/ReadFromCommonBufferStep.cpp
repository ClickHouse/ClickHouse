#include <Processors/QueryPlan/ReadFromCommonBufferStep.h>

#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/Sources/ReadFromCommonBufferSource.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

namespace DB
{

ReadFromCommonBufferStep::ReadFromCommonBufferStep(
    const SharedHeader & header_,
    UUID buffer_id_,
    size_t max_streams_)
    : ISourceStep(header_)
    , buffer_id(buffer_id_)
    , max_streams(max_streams_)
{}

void ReadFromCommonBufferStep::initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    auto chunk_buffer = settings.common_buffer_lookup->getOrCreate(buffer_id);

    Pipes pipes;
    pipes.reserve(max_streams);

    for (size_t i = 0; i < max_streams; ++i)
    {
        pipes.emplace_back(std::make_shared<ReadFromCommonBufferSource>(getOutputHeader(), chunk_buffer));
    }

    pipeline.init(Pipe::unitePipes(std::move(pipes)));
}

}
