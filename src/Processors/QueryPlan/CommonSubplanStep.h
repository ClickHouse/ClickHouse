#pragma once

#include <Interpreters/Context_fwd.h>
#include <Processors/Chunk.h>
#include <Processors/QueryPlan/ITransformingStep.h>

namespace DB
{

/// Where the result of a common subplan is kept, so that each reference can read it.
enum class CommonSubplanResult : uint8_t
{
    /// Nowhere: each reference gets its own copy of the subplan.
    Copies,
    /// In a `ChunkBuffer` in memory. A reference reads the buffer only if it runs after the subplan finished, so the
    /// planner puts the references only in such places: on the build side of a hash join that it does not reorder.
    MemoryBuffer,
    /// In temporary files in object storage. A distributed plan starts the readers after the writer has finished,
    /// so the references can be at any place.
    Files,
};

class CommonSubplanStep : public ITransformingStep
{
public:
    /// `planned_result`: the form of the result that the planner made the plan for.
    CommonSubplanStep(const SharedHeader & header_, CommonSubplanResult planned_result_);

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

    [[nodiscard]] CommonSubplanResult getPlannedResult() const { return planned_result; }

private:
    CommonSubplanResult planned_result;
};

}
