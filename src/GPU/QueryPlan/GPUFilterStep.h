#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUExpressionCompiler.h>

#include <Processors/QueryPlan/ITransformingStep.h>

namespace DB
{

/// The rows on the device for which a predicate the device evaluates is true, as `FilterStep` on the CPU: of the columns of
/// its input, which the predicate reads by their names. The rows it leaves out stay in the columns, out of the mask of the
/// rows they keep, see `GPUChunk::kept`: `GPUAggregatingStep` takes the mask itself, and `GPUCompactStep` leaves them out
/// for the others.
class GPUFilterStep : public ITransformingStep
{
public:
    GPUFilterStep(SharedHeader input_header_, GPU::CompiledGPUExpression filter_, String description_);

    String getName() const override { return "GPUFilter"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void describeActions(FormatSettings & format_settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

private:
    void updateOutputHeader() override { output_header = input_headers.front(); }

    const GPU::CompiledGPUExpression filter;
    /// The predicate as the plan names it.
    const String description;
};

}

#endif
