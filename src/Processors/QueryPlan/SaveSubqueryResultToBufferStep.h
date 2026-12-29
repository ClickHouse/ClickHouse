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
        UUID buffer_id_,
        size_t exchange_bucket_count_ = 0);

    [[nodiscard]] String getName() const override { return "SaveSubqueryResultToBuffer"; }

    [[nodiscard]] QueryPlanStepPtr clone() const override { return std::make_unique<SaveSubqueryResultToBufferStep>(*this); }

    /// The same step for a distributed plan, where an exchange with `bucket_count` buckets carries the rows.
    /// An exchange does not keep the order of the rows.
    [[nodiscard]] std::unique_ptr<SaveSubqueryResultToBufferStep> cloneForExchange(size_t bucket_count) const;

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings) override;

    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }

    [[nodiscard]] const UUID & getBufferId() const { return buffer_id; }

    /// Zero if no exchange is chosen for the rows.
    [[nodiscard]] size_t getExchangeBucketCount() const { return exchange_bucket_count; }

private:
    ColumnIdentifiers columns_to_save;
    UUID buffer_id;
    size_t exchange_bucket_count;
};

}
