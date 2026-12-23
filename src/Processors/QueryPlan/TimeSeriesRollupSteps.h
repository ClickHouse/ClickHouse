#pragma once

#include <Processors/Merges/Algorithms/TimeSeriesRollupMerger.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/QueryPlan/SortingStep.h>

namespace DB
{

class ReadFromTimeSeriesRollupCacheStep final : public ReadFromPreparedSource
{
public:
    ReadFromTimeSeriesRollupCacheStep(SharedHeader result_header, TimeSeriesRollupReadPtr read);

    String getName() const override { return "ReadFromTimeSeriesRollupCache"; }
};

/// Merge the results of missing PromQL ranges with cached series in tag order.
class MergeTimeSeriesRollupsStep final : public ITransformingStep
{
public:
    MergeTimeSeriesRollupsStep(
        SharedHeader input_header,
        SharedHeader result_header,
        TimeSeriesRollupReadPtr read_,
        SortingStep::Settings sort_settings_);

    [[nodiscard]] String getName() const override { return "MergeTimeSeriesRollups"; }
    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

private:
    void updateOutputHeader() override {}

    TimeSeriesRollupReadPtr read;
    SortingStep::Settings sort_settings;
};

}
