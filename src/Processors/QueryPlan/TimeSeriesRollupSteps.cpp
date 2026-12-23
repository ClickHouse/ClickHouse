#include <Processors/QueryPlan/TimeSeriesRollupSteps.h>

#include <Processors/Merges/MergingSortedTransform.h>
#include <Processors/Sources/TimeSeriesRollupCacheSource.h>
#include <Processors/Transforms/MergeTimeSeriesRollupsTransform.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/TimeSeries/TimeSeriesColumnNames.h>

namespace DB
{

ReadFromTimeSeriesRollupCacheStep::ReadFromTimeSeriesRollupCacheStep(SharedHeader result_header, TimeSeriesRollupReadPtr read)
    : ReadFromPreparedSource(Pipe(std::make_shared<TimeSeriesRollupCacheSource>(std::move(result_header), std::move(read))))
{
}

MergeTimeSeriesRollupsStep::MergeTimeSeriesRollupsStep(
    SharedHeader input_header,
    SharedHeader result_header,
    TimeSeriesRollupReadPtr read_,
    SortingStep::Settings sort_settings_)
    : ITransformingStep(
          std::move(input_header),
          std::move(result_header),
          {{.returns_single_stream = true, .preserves_number_of_streams = false, .preserves_sorting = false},
           {.preserves_number_of_rows = false}})
    , read(std::move(read_))
    , sort_settings(std::move(sort_settings_))
{
}

void MergeTimeSeriesRollupsStep::transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &)
{
    /// An outer sort or aggregation can remove a subquery's `ORDER BY`. The merge requires one stream ordered by `tags`.
    SortDescription by_tags;
    by_tags.emplace_back(TimeSeriesColumnNames::Tags, 1, 1);
    SortingStep::fullSortStreams(pipeline, sort_settings, by_tags, 0);
    if (pipeline.getNumStreams() > 1)
    {
        pipeline.addTransform(std::make_shared<MergingSortedTransform>(
            pipeline.getSharedHeader(), pipeline.getNumStreams(), by_tags, sort_settings.max_block_size,
            /*max_block_size_bytes=*/ 0, /*max_dynamic_subcolumns=*/ std::nullopt, SortingQueueStrategy::Batch));
    }

    pipeline.addSimpleTransform([&](const SharedHeader & header)
    {
        return std::make_shared<MergeTimeSeriesRollupsTransform>(header, output_header, read);
    });
}

}
