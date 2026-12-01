#pragma once

#include "config.h"

#if USE_GPU

#include <Processors/QueryPlan/ITransformingStep.h>

namespace DB
{

/// Leaves out of the columns on the device the rows that a `GPUFilterStep` below left out of its mask, for a step above that
/// takes only the rows that are kept, as `GPUToHostStep`. A `GPUAggregatingStep` takes the mask itself and needs none.
class GPUCompactStep : public ITransformingStep
{
public:
    explicit GPUCompactStep(SharedHeader input_header_);

    String getName() const override { return "GPUCompact"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

private:
    void updateOutputHeader() override { output_header = input_headers.front(); }
};

}

#endif
