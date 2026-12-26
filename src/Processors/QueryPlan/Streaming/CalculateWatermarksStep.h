#pragma once

#include <Processors/QueryPlan/ITransformingStep.h>

#include <Interpreters/Context_fwd.h>

#include <Core/Field.h>
#include <Core/Streaming/Settings.h>

namespace DB
{

/// Appends the watermark column.
class CalculateWatermarksStep : public ITransformingStep
{
    void updateOutputHeader() override;

public:
    CalculateWatermarksStep(SharedHeader input_header_, TimeAttributeSettingsPtr time_attribute_settings_, Field initial_watermark_, ContextPtr context_);

    [[nodiscard]] String getName() const override { return "CalculateWatermarks"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;
    [[nodiscard]] QueryPlanStepPtr clone() const override;

private:
    const TimeAttributeSettingsPtr time_attribute_settings;
    const Field initial_watermark;
    const ContextPtr context;
};

}
