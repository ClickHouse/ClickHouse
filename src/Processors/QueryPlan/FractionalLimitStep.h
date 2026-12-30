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
        const SortDescription & description_ = {});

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
    void updateOutputHeader() override;

    Float64 limit_fraction;
    Float64 offset_fraction;

    UInt64 offset;

    bool with_ties;
    /// The columns `WITH TIES` compares rows by, as positions in the input header.
    PositionalSortDescription description;
};

}
