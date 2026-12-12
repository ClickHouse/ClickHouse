#include <Processors/QueryPlan/SubqueryResultFilesSteps.h>

#include <Processors/QueryPlan/QueryPlanFormat.h>
#include <Common/JSONBuilder.h>
#include <IO/Operators.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The files are written and read through a round-robin shuffle, which keeps neither the order of the
/// rows nor the number of streams.
constexpr ITransformingStep::Traits getTraits()
{
    return ITransformingStep::Traits
    {
        {
            .returns_single_stream = false,
            .preserves_number_of_streams = false,
            .preserves_sorting = false,
        },
        {
            .preserves_number_of_rows = true,
        }
    };
}

void describeResult(IQueryPlanStep::FormatSettings & settings, size_t result_id, size_t bucket_count)
{
    settings.out << settings.detail_prefix << "Result " << result_id << '\n';
    if (bucket_count)
        settings.out << settings.detail_prefix << "Buckets " << bucket_count << '\n';
}

void describeResult(JSONBuilder::JSONMap & map, size_t result_id, size_t bucket_count)
{
    map.add("Result", result_id);
    if (bucket_count)
        map.add("Buckets", bucket_count);
}

}

SaveSubqueryResultToFilesStep::SaveSubqueryResultToFilesStep(const SharedHeader & header_, size_t result_id_)
    : ITransformingStep(header_, header_, getTraits())
    , result_id(result_id_)
{
}

void SaveSubqueryResultToFilesStep::transformPipeline(QueryPipelineBuilder &, const BuildQueryPipelineSettings &)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Step {} must be replaced by an exchange before the pipeline is built", getName());
}

void SaveSubqueryResultToFilesStep::describeActions(FormatSettings & settings) const
{
    describeResult(settings, result_id, bucket_count);
}

void SaveSubqueryResultToFilesStep::describeActions(JSONBuilder::JSONMap & map) const
{
    describeResult(map, result_id, bucket_count);
}

ReadFromSubqueryResultFilesStep::ReadFromSubqueryResultFilesStep(const SharedHeader & header_, size_t result_id_)
    : ISourceStep(header_)
    , result_id(result_id_)
{
}

void ReadFromSubqueryResultFilesStep::initializePipeline(QueryPipelineBuilder &, const BuildQueryPipelineSettings &)
{
    throw Exception(ErrorCodes::LOGICAL_ERROR, "Step {} must be replaced by an exchange before the pipeline is built", getName());
}

void ReadFromSubqueryResultFilesStep::describeActions(FormatSettings & settings) const
{
    describeResult(settings, result_id, bucket_count);
}

void ReadFromSubqueryResultFilesStep::describeActions(JSONBuilder::JSONMap & map) const
{
    describeResult(map, result_id, bucket_count);
}

}
