#pragma once

#include <Interpreters/Context_fwd.h>
#include <Processors/Chunk.h>
#include <Processors/QueryPlan/ITransformingStep.h>

namespace DB
{

class CommonSubplanStep : public ITransformingStep
{
public:
    /// `planned_for_buffer`: the planner put every reference to this subplan in a place that runs after the subplan
    /// has finished, so the result can be kept in a buffer and read by each reference. Otherwise each reference must
    /// get its own copy of the subplan.
    CommonSubplanStep(const SharedHeader & header_, bool planned_for_buffer_);

    CommonSubplanStep(const CommonSubplanStep &) = default;

    [[nodiscard]] String getName() const override { return "CommonSubplan"; }

    void transformPipeline(QueryPipelineBuilder &, const BuildQueryPipelineSettings &) override;

    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }

    [[nodiscard]] QueryPlanStepPtr clone() const override
    {
        return std::make_unique<CommonSubplanStep>(*this);
    }

    [[nodiscard]] bool isPlannedForBuffer() const { return planned_for_buffer; }

private:
    bool planned_for_buffer;
};

}
