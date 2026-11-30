#include <GPU/QueryPlan/GPUToHostStep.h>

#if USE_GPU

#include <GPU/CudfGroupBy.cuh>
#include <GPU/GPUColumns.h>
#include <GPU/QueryPlan/GPUChunk.h>

#include <Core/Block.h>
#include <Processors/ISimpleTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/Exception.h>

#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

ITransformingStep::Traits toHostTraits()
{
    return ITransformingStep::Traits{
        {
            .returns_single_stream = false,
            .preserves_number_of_streams = true,
            .preserves_sorting = true,
        },
        {
            .preserves_number_of_rows = true,
        }};
}

/// Leaves out of each chunk the rows its filter left out, and copies the rest to the host, on the stream of the chunk.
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
        const GPUChunkPtr device = gpuChunkOf(chunk, getName());
        chunk.clear();

        std::vector<GPU::DeviceColumnView> from;
        std::vector<GPU::GPUElementType> types;
        for (const size_t position : positions)
        {
            from.push_back(device->column(position));
            types.push_back(from.back().type());
        }

        size_t rows = device->rows();
        /// Views the rows it keeps until it is gone.
        std::optional<GPU::CudfRowFilter> kept;
        if (!device->kept().keepsAll())
        {
            kept.emplace(types, device->stream());
            rows = kept->filter(from, device->kept());
            if (rows == 0)
                return;
            std::vector<GPU::DeviceColumnView> kept_rows;
            for (size_t i = 0; i < from.size(); ++i)
                kept_rows.push_back(kept->value(i));
            from.swap(kept_rows);
        }

        const Block & header = getOutputPort().getHeader();
        MutableColumns columns;
        std::vector<IColumn *> to;
        for (size_t i = 0; i < header.columns(); ++i)
        {
            columns.push_back(header.getByPosition(i).type->createColumn());
            to.push_back(columns.back().get());
        }
        GPU::copyDeviceToHost(from, to, device->stream());

        chunk = Chunk(std::move(columns), rows);
    }

private:
    const std::vector<size_t> positions;
};

}

GPUToHostStep::GPUToHostStep(SharedHeader input_header_, SharedHeader output_header_)
    : ITransformingStep(std::move(input_header_), std::move(output_header_), toHostTraits())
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
