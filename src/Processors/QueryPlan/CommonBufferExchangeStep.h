#pragma once

#include <Core/UUID.h>
#include <Processors/QueryPlan/LogicalExchangeStep.h>

namespace DB
{

/// Takes the place of `SaveSubqueryResultToBufferStep` in a distributed plan: the result of a common subplan goes to an
/// exchange, not to a buffer in memory. Its consumers are the parent of this step and the `ReadFromCommonBufferStep`
/// with the same buffer id, and each of them reads the whole result.
class CommonBufferExchangeStep final : public LogicalExchangeStep
{
public:
    CommonBufferExchangeStep(SharedHeader input_header_, UUID buffer_id_, size_t source_bucket_count_, size_t result_bucket_count_)
        : LogicalExchangeStep(std::move(input_header_))
        , buffer_id(buffer_id_)
        , source_bucket_count(source_bucket_count_)
        , result_bucket_count(result_bucket_count_)
    {
    }

    [[nodiscard]] String getName() const override { return "CommonBufferExchange"; }

    [[nodiscard]] QueryPlanStepPtr clone() const override
    {
        return std::make_unique<CommonBufferExchangeStep>(input_headers.front(), buffer_id, source_bucket_count, result_bucket_count);
    }

    void transformPipeline(QueryPipelineBuilder & /*pipeline*/, const BuildQueryPipelineSettings &) override
    {
        /// Doesn't change the pipeline if executed directly
    }

    [[nodiscard]] const UUID & getBufferId() const { return buffer_id; }

    [[nodiscard]] size_t getSourceBucketCount() const override { return source_bucket_count; }

    [[nodiscard]] size_t getResultBucketCount() const override { return result_bucket_count; }

    [[nodiscard]] std::pair<QueryPlanStepPtr, QueryPlanStepPtr> createSinkAndSourcePair(const String & exchange_id, const Strings & source_shards) const override;

private:
    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }

    const UUID buffer_id;
    const size_t source_bucket_count;
    const size_t result_bucket_count;
};

}
