#pragma once

#include "config.h"

#if USE_GPU

#include <Processors/QueryPlan/ITransformingStep.h>

namespace DB
{

/// Sends the rows on the device back to the host, where the steps of the plan on the CPU take them: of the columns of the
/// output by their names in the input, the top of the steps on the GPU. A `GPUFilterStep` below it has left out the rows
/// it does not keep.
class GPUToHostStep : public ITransformingStep
{
public:
    GPUToHostStep(SharedHeader input_header_, SharedHeader output_header_);

    String getName() const override { return "GPUToHost"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

private:
    /// The output is what the steps above take, which the input does not change.
    void updateOutputHeader() override { }
};

}

#endif
