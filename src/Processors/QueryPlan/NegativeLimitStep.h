#pragma once
#include <Processors/QueryPlan/ITransformingStep.h>
#include <Core/SortDescription.h>

namespace DB
{

/// Executes Negative LIMIT. See NegativeLimitTransform.
class NegativeLimitStep : public ITransformingStep
{
public:
    NegativeLimitStep(
        const SharedHeader & input_header_,
        UInt64 limit_, UInt64 offset_,
        bool with_ties_ = false,
        PositionalSortDescription description_ = {}); /// For `WITH TIES`, by the positions of `input_header_`.

    /// The same for a description with names, which are found in `input_header_`.
    NegativeLimitStep(
        const SharedHeader & input_header_,
        UInt64 limit_, UInt64 offset_,
        bool with_ties_,
        const SortDescription & description_);

    [[nodiscard]] String getName() const override { return "NegativeLimit"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] UInt64 getLimit() const { return limit; }

    void markAsShardLimit() { is_shard_limit = true; }

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] bool hasCorrelatedExpressions() const override { return false; }

    /// `LIMIT -n` returns the *last* `n` rows, and `addPreliminaryLimitStep` can push it to the shard, so
    /// this step can be the replica-output boundary. It is a top-N taken from the tail, so like
    /// `LimitStep` its output is replicated: every replica ships its own last `n` rows.
    [[nodiscard]] bool supportsDataflowStatisticsCollection() const override { return true; }

private:
    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }

    void onInputHeaderChange(size_t /*idx*/, const Block & old_header, const Block & new_header) override
    {
        description = rebindSortDescription(description, old_header, new_header);
    }

    UInt64 limit;
    UInt64 offset;
    bool with_ties;
    PositionalSortDescription description;
    bool is_shard_limit = false;
};

}
