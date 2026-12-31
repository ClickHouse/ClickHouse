#pragma once

#include <Processors/QueryPlan/ITransformingStep.h>
#include <Processors/Streaming/Aggregation/StreamingAggregationParams.h>

namespace DB
{

class GlobalAggregationStep final : public ITransformingStep
{
    void updateOutputHeader() override;
    [[nodiscard]] String getName() const override;
    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;
    void describeActions(FormatSettings & settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

public:
    GlobalAggregationStep(SharedHeader input_header_, StreamingAggregationParams params_, size_t partitions_);

private:
    const StreamingAggregationParams params;
    const size_t partitions;
};

}
