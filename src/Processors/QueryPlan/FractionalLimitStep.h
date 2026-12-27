#pragma once
#include <Core/SortDescription.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <base/types.h>

namespace DB
{

/// Executes Fractional LIMIT, See FractionalLimitTransform.
class FractionalLimitStep : public ITransformingStep
{
public:
    FractionalLimitStep(
        const SharedHeader & input_header_,
        Float64 limit_fraction_,
        Float64 offset_fraction_,
        UInt64 offset = 0,
        bool with_ties_ = false, /// Limit with ties.
        PositionalSortDescription description_ = {}); /// For `WITH TIES`, by the positions of `input_header_`.

    /// The same for a description with names, which are found in `input_header_`.
    FractionalLimitStep(
        const SharedHeader & input_header_,
        Float64 limit_fraction_,
        Float64 offset_fraction_,
        UInt64 offset_,
        bool with_ties_,
        const SortDescription & description_);

    [[nodiscard]] String getName() const override { return "FractionalLimit"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    [[nodiscard]] Float64 getLimitFraction() const { return limit_fraction; }

    [[nodiscard]] bool withTies() const { return with_ties; }

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] bool hasCorrelatedExpressions() const override { return false; }

    /// The fraction is resolved against the whole result, so `apply_prelimit` never pushes this to a
    /// shard and it runs on the initiator.
    [[nodiscard]] bool supportsDataflowStatisticsCollection() const override { return true; }

private:
    void updateOutputHeader() override { output_header = input_headers.front(); }

    void onInputHeaderChange(size_t /*idx*/, const Block & old_header, const Block & new_header) override
    {
        description = rebindSortDescription(description, old_header, new_header);
    }

    Float64 limit_fraction;
    Float64 offset_fraction;

    UInt64 offset;

    bool with_ties;
    PositionalSortDescription description;
};

}
