#include <GPU/QueryPlan/GPUToHostStep.h>

#if USE_GPU

#include <GPU/GPUColumns.h>
#include <GPU/QueryPlan/GPUChunk.h>

#include <Core/Block.h>
#include <Processors/ISimpleTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/Exception.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// Copies the columns of each chunk to the host, on the stream of the chunk.
class GPUToHostTransform : public ISimpleTransform
{
public:
    GPUToHostTransform(SharedHeader output_header, std::vector<size_t> positions_)
        : ISimpleTransform(gpuPortHeader(), std::move(output_header), /*skip_empty_chunks=*/true)
        , positions(std::move(positions_))
    {
    }

    String getName() const override { return "GPUToHost"; }

protected:
    void transform(Chunk & chunk) override
    {
        GPUChunkPtr device_batch = extractGPUChunk(chunk, getName());
        chunk.clear();

        /// The rows a filter masked out are left out here, where they have to be dense, and only here.
        if (!device_batch->filterMask().keepsAll())
        {
            device_batch = device_batch->filtered();
            if (!device_batch)
                return;
        }

        std::vector<GPU::DeviceColumnView> from;
        for (const size_t position : positions)
            from.push_back(device_batch->column(position));

        const Block & header = getOutputPort().getHeader();
        MutableColumns columns;
        std::vector<IColumn *> to;
        for (size_t i = 0; i < header.columns(); ++i)
        {
            columns.push_back(header.getByPosition(i).type->createColumn());
            to.push_back(columns.back().get());
        }
        GPU::copyDeviceToHost(from, to, device_batch->stream());

        chunk = Chunk(std::move(columns), device_batch->rows());
    }

private:
    const std::vector<size_t> positions;
};

}

GPUToHostStep::GPUToHostStep(SharedHeader input_header_, SharedHeader output_header_)
    : ITransformingStep(std::move(input_header_), std::move(output_header_), gpuStepTraits(/*per_stream=*/true, /*preserves_number_of_rows=*/true))
{
    const Block & input = *input_headers.front();
    for (const auto & column : *output_header)
    {
        const auto * on_device = input.findByName(column.name);
        if (!on_device || !on_device->type->equals(*column.type))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Column {} sent back from the GPU, which is not on the device of type {}", column.name, column.type->getName());
    }
}

void GPUToHostStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    const std::vector<size_t> positions = positionsIn(*input_headers.front(), output_header->getNames(), getName());
    pipeline.addSimpleTransform([&](const SharedHeader &) { return std::make_shared<GPUToHostTransform>(output_header, positions); });
}

}

#endif
