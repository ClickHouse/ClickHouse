#pragma once
#include <Processors/QueryPlan/ITransformingStep.h>

namespace DB
{

/// The steps between `DetachExtremesStep` and `AttachExtremesStep` do not process the extremes:
/// the extremes are taken out of the pipeline before them and put back after them unchanged.
/// Used for the steps of `additional_result_filter`, which, like `LIMIT`, does not apply to the extremes.
/// Since only the pipeline is affected, the plan between the steps is optimized as without the extremes.
class DetachExtremesStep : public ITransformingStep
{
public:
    explicit DetachExtremesStep(const SharedHeader & input_header_);

    [[nodiscard]] String getName() const override { return "DetachExtremes"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

private:
    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }
};

class AttachExtremesStep : public ITransformingStep
{
public:
    explicit AttachExtremesStep(const SharedHeader & input_header_);

    [[nodiscard]] String getName() const override { return "AttachExtremes"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

private:
    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }
};

/// Drops the totals and extremes of its input. Placed by correlated subquery decorrelation over a part of
/// the subquery that may produce totals (`WITH TOTALS`, a query result cache hit): the totals of a
/// subquery are not part of its value, and would otherwise be propagated by the decorrelation joins
/// as the totals of the outer query.
class DropTotalsAndExtremesStep : public ITransformingStep
{
public:
    explicit DropTotalsAndExtremesStep(const SharedHeader & input_header_);

    [[nodiscard]] String getName() const override { return "DropTotalsAndExtremes"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

private:
    void updateOutputHeader() override
    {
        output_header = input_headers.front();
    }
};

}
