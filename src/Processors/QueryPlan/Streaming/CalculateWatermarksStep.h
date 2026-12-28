#pragma once

#include <Processors/QueryPlan/ITransformingStep.h>

#include <Interpreters/ActionsDAG.h>
#include <Interpreters/Context_fwd.h>

#include <Core/Field.h>

namespace DB
{

/// Appends the watermark column.
class CalculateWatermarksStep : public ITransformingStep
{
    void updateOutputHeader() override;

public:
    CalculateWatermarksStep(
        SharedHeader input_header_, String time_column_, ActionsDAG watermark_expression_, Field initial_watermark_, ContextPtr context_);

    [[nodiscard]] String getName() const override { return "CalculateWatermarks"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;
    [[nodiscard]] QueryPlanStepPtr clone() const override;

private:
    const String time_column;
    const ActionsDAG watermark_expression;
    const Field initial_watermark;
    const ContextPtr context;
};

}
