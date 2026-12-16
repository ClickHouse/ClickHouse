#include <Processors/QueryPlan/StreamInQueryResultCacheStep.h>
#include <Processors/Transforms/StreamInQueryResultCacheTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Interpreters/Cache/QueryResultCache.h>

namespace DB
{

static ITransformingStep::Traits getTraits()
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = false,
            .preserves_number_of_streams = true,
            .preserves_sorting = true,
        },
        {
            .preserves_number_of_rows = true,
        }
    };
}

StreamInQueryResultCacheStep::StreamInQueryResultCacheStep(
    const SharedHeader & input_header_,
    std::shared_ptr<QueryResultCacheWriter> query_result_cache_writer_,
    std::shared_ptr<QueryResultCacheHerdTokenHolder> herd_token_holder_,
    bool finalize_when_subquery_finishes_)
    : ITransformingStep(input_header_, input_header_, getTraits())
    , query_result_cache_writer(query_result_cache_writer_)
    , herd_token_holder(std::move(herd_token_holder_))
    , finalize_when_subquery_finishes(finalize_when_subquery_finishes_)
{
}

QueryPlanStepPtr StreamInQueryResultCacheStep::clone() const
{
    auto cloned = std::make_unique<StreamInQueryResultCacheStep>(*this);
    cloned->query_result_cache_writer = std::make_shared<QueryResultCacheWriter>(*query_result_cache_writer);
    return cloned;
}

void StreamInQueryResultCacheStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    std::shared_ptr<StreamInQueryResultCacheSubqueryCompletion> subquery_completion;
    if (herd_token_holder)
        subquery_completion = std::make_shared<StreamInQueryResultCacheSubqueryCompletion>(herd_token_holder, finalize_when_subquery_finishes);

    pipeline.addSimpleTransform(
        [&](const SharedHeader & header, QueryPipelineBuilder::StreamType stream_type) -> ProcessorPtr
        {
            using ChunkType = QueryResultCacheWriter::ChunkType;
            using StreamType = QueryPipelineBuilder::StreamType;

            ChunkType chunk_type = ChunkType::Result;

            switch (stream_type)
            {
                case StreamType::Main:
                    chunk_type = ChunkType::Result;
                    break;
                case StreamType::Totals:
                    chunk_type = ChunkType::Totals;
                    break;
                case StreamType::Extremes:
                    chunk_type = ChunkType::Extremes;
                    break;
            }

            return std::make_shared<StreamInQueryResultCacheTransform>(*header, query_result_cache_writer, chunk_type, subquery_completion);
        });
}

}
