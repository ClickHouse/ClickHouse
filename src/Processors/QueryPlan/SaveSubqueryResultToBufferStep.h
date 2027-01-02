#pragma once

#include <Core/UUID.h>
#include <Interpreters/Context_fwd.h>
#include <vector>
#include <Processors/Chunk.h>
#include <Processors/QueryPlan/ITransformingStep.h>

namespace DB
{

class IStorage;
using StoragePtr = std::shared_ptr<IStorage>;

using ColumnIdentifier = std::string;
using ColumnIdentifiers = std::vector<ColumnIdentifier>; // STYLE_CHECK_ALLOW_STD_CONTAINERS -- a column name list, interchangeable with `Names`

/** Saves rows to a buffer that the `ReadFromCommonBufferStep` with the same buffer id reads later.
  * The buffer itself is made when the pipeline is built.
  * Used to implement result buffering for common subplan.
  * A distributed plan replaces both steps with an exchange, so it makes no buffer.
  */
class SaveSubqueryResultToBufferStep : public ITransformingStep
{
public:
    SaveSubqueryResultToBufferStep(
        const SharedHeader & header_,
        ColumnIdentifiers columns_to_save_,
        UUID buffer_id_);

    [[nodiscard]] String getName() const override { return "SaveSubqueryResultToBuffer"; }

    [[nodiscard]] QueryPlanStepPtr clone() const override { return std::make_unique<SaveSubqueryResultToBufferStep>(*this); }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }

    [[nodiscard]] const UUID & getBufferId() const { return buffer_id; }

private:
    ColumnIdentifiers columns_to_save;
    UUID buffer_id;
};

}
