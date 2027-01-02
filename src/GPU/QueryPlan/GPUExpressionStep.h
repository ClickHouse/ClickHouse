#pragma once

#include "config.h"

#if USE_GPU

#include <GPU/GPUExpressionCompiler.h>

#include <Processors/QueryPlan/ITransformingStep.h>

#include <optional>
#include <vector>

namespace DB
{

/// The columns of its input it keeps, each by a name of its own, and values the device computes for every row, as
/// `ExpressionStep` on the CPU.
class GPUExpressionStep : public ITransformingStep
{
public:
    struct Column
    {
        String name;
        String input;
        std::optional<GPU::CompiledGPUExpression> compiled;
    };

    GPUExpressionStep(SharedHeader input_header_, std::vector<Column> columns_);

    std::optional<String> inputOf(const String & name) const;

    String getName() const override { return "GPUExpression"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void describeActions(FormatSettings & format_settings) const override;
    void describeActions(JSONBuilder::JSONMap & map) const override;

private:
    void updateOutputHeader() override;

    const std::vector<Column> columns;
};

}

#endif
