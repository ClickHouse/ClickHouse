#include <Common/VectorWithMemoryTracking.h>
#include <Processors/QueryPlan/SaveSubqueryResultToBufferStep.h>

#include <Processors/ChunkBuffer.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/Transforms/SaveSubqueryResultToBufferTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>

#include <cstddef>

namespace DB
{

namespace
{

constexpr ITransformingStep::Traits getTraits(bool is_exchange)
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = false,
            .preserves_number_of_streams = !is_exchange,
            .preserves_sorting = !is_exchange,
        },
        {
            .preserves_number_of_rows = true,
        }
    };
}

}

SaveSubqueryResultToBufferStep::SaveSubqueryResultToBufferStep(
    const SharedHeader & header_,
    ColumnIdentifiers columns_to_save_,
    UUID buffer_id_,
    size_t exchange_bucket_count_
) : ITransformingStep(header_, header_, getTraits(exchange_bucket_count_ != 0))
    , columns_to_save(std::move(columns_to_save_))
    , buffer_id(buffer_id_)
    , exchange_bucket_count(exchange_bucket_count_)
{}

std::unique_ptr<SaveSubqueryResultToBufferStep> SaveSubqueryResultToBufferStep::cloneForExchange(size_t bucket_count) const
{
    auto step = std::make_unique<SaveSubqueryResultToBufferStep>(input_headers.front(), columns_to_save, buffer_id, bucket_count);
    step->setStepDescription(*this);
    return step;
}

void SaveSubqueryResultToBufferStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings)
{
    const auto & input_header = getInputHeaders().front();

    VectorWithMemoryTracking<size_t> columns_to_save_indices;
    columns_to_save_indices.reserve(columns_to_save.size());
    for (const auto & column : columns_to_save)
    {
        auto index = input_header->getPositionByName(column);
        columns_to_save_indices.push_back(index);
    }

    /// No need to lock here, as this method is called during pipeline building,
    /// before the execution starts.
    auto chunk_buffer = settings.common_buffer_lookup->getOrCreate(buffer_id);
    chunk_buffer->setInputsNumber(pipeline.getNumStreams());

    /// We only add transforms for the main data streams, not for totals/extremes.
    /// The totals/extremes streams will pass through unchanged.
    /// This avoids the issue where addSimpleTransform would create more transforms
    /// than the number of main streams (because it also creates transforms for
    /// totals and extremes), causing an underflow in the unfinished_inputs counter.
    pipeline.addSimpleTransform(
        [&chunk_buffer, &columns_to_save_indices](const SharedHeader & in_header, Pipe::StreamType stream_type)
            -> std::shared_ptr<IProcessor>
        {
            if (stream_type != Pipe::StreamType::Main)
                return nullptr;
            return std::make_shared<SaveSubqueryResultToBufferTransform>(
                in_header,
                chunk_buffer,
                columns_to_save_indices
            );
        });
}

}
