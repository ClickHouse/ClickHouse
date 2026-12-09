#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUExpressionCompiler.h>

#include <Processors/QueryPlan/ITransformingStep.h>

namespace DB
{

/// Values the device computes for every row, as `ExpressionStep` on the CPU: the columns of its input, then the value of
/// each expression, over the columns of the input it reads by their names.
class GPUExpressionStep : public ITransformingStep
{
public:
    struct Expression
    {
        GPU::CompiledGPUExpression compiled;
        /// The column of the value.
        String name;
    };

    GPUExpressionStep(SharedHeader input_header_, std::vector<Expression> expressions_);

    String getName() const override { return "GPUExpression"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void describeActions(FormatSettings & format_settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

private:
    void updateOutputHeader() override;

    const std::vector<Expression> expressions;
};

}

#endif
