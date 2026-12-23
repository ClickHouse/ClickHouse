#include <Processors/Streaming/calibrateStream.h>
#include <Processors/Streaming/Watermarks/CalibrateWatermarksProcessor.h>

#include <QueryPipeline/QueryPipelineBuilder.h>

namespace DB
{

void calibrateStream(QueryPipelineBuilder & pipeline, size_t num_output_streams)
{
    const size_t num_streams = pipeline.getNumStreams();
    if (num_streams == 1 && num_output_streams == 1)
        return;

    pipeline.addTransform(std::make_shared<CalibrateWatermarksProcessor>(pipeline.getSharedHeader(), num_streams, num_output_streams, Field{}, /*initial_idle=*/false, /*ended_input_is_idle_=*/true));
}

}
