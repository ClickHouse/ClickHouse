#include <GPU/QueryPlan/GPUCompactStep.h>

#if USE_GPU

#include <GPU/CudfGroupBy.cuh>
#include <GPU/QueryPlan/GPUChunk.h>

#include <Processors/ISimpleTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <memory>

namespace DB
{

namespace
{

/// Compacts the columns of each chunk to the rows of its mask, on the stream of the chunk, which waits for it to count them.
class GPUCompactTransform : public ISimpleTransform
{
public:
    GPUCompactTransform()
        : ISimpleTransform(gpuPortHeader(), gpuPortHeader(), /*skip_empty_chunks=*/true)
    {
    }

    String getName() const override { return "GPUCompact"; }

protected:
    void transform(Chunk & chunk) override
    {
        const GPUChunkPtr device = extractGPUChunk(chunk, getName());
        if (device->kept().keepsAll() || device->columns().empty())
        {
            chunk = toChunk(device);
            return;
        }

        std::vector<GPU::GPUElementType> types;
        for (const auto & column : device->columns())
            types.push_back(column.type());

        /// Holds the rows it keeps, or views the columns of the chunk where it keeps them all.
        auto kept = std::make_shared<GPU::CudfRowFilter>(types, device->stream());
        const size_t rows = kept->filter(device->columns(), device->kept());
        if (rows == 0)
        {
            chunk.clear();
            return;
        }

        auto compacted = std::make_shared<GPUChunk>(device->sharedStream(), rows);
        for (size_t i = 0; i < types.size(); ++i)
            compacted->addColumn(kept->value(i));
        compacted->hold(device);
        compacted->hold(std::move(kept));
        chunk = toChunk(std::move(compacted));
    }
};

}

GPUCompactStep::GPUCompactStep(SharedHeader input_header_)
    : ITransformingStep(input_header_, input_header_, gpuStepTraits(/*per_stream=*/true, /*preserves_number_of_rows=*/false))
{
}

void GPUCompactStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    pipeline.addSimpleTransform([](const SharedHeader &) { return std::make_shared<GPUCompactTransform>(); });
}

}

#endif
