#pragma once

#include <Core/UUID.h>
#include <Processors/QueryPlan/ISourceStep.h>

namespace DB
{

/** Reads the rows that the `SaveSubqueryResultToBufferStep` with the same buffer id saves to a buffer.
  * The buffer itself is made when the pipeline is built.
  * Used to implement result buffering for common subplan.
  * A distributed plan replaces both steps with an exchange, so it makes no buffer.
  */
class ReadFromCommonBufferStep : public ISourceStep
{
public:
    ReadFromCommonBufferStep(
        const SharedHeader & header_,
        UUID buffer_id_,
        size_t max_streams_);

    [[nodiscard]] String getName() const override { return "ReadFromCommonBuffer"; }

    [[nodiscard]] QueryPlanStepPtr clone() const override { return std::make_unique<ReadFromCommonBufferStep>(*this); }

    void initializePipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    [[nodiscard]] const UUID & getBufferId() const { return buffer_id; }

private:
    UUID buffer_id;
    size_t max_streams;
};

}
