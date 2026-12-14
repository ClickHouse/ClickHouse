#pragma once

#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>

#include <Core/Streaming/PaneGrid.h>

namespace DB
{

class WindowAggregationStep final : public ITransformingStep
{
    void updateOutputHeader() override;
    [[nodiscard]] String getName() const override;
    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;
    void describeActions(FormatSettings & settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

public:
    WindowAggregationStep(SharedHeader input_header_, StreamingAggregationParams params_, PaneGrid grid_, String time_attribute_column_, size_t partitions_);

private:
    const StreamingAggregationParams params;
    const PaneGrid grid;
    const String time_attribute_column;
    const size_t partitions;
};

}
