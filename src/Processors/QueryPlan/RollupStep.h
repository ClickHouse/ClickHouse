#pragma once
#include <Core/Names.h>
#include <Processors/QueryPlan/AggregationDescription.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <QueryPipeline/SizeLimits.h>

namespace DB
{

/// WITH ROLLUP. See RollupTransform.
class RollupStep : public ITransformingStep
{
public:
    RollupStep(AggregationDescription description_, AggregationSettings aggregation_settings_);

    [[nodiscard]] String getName() const override { return "Rollup"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    /// The input has the keys and then the states of the aggregates.
    [[nodiscard]] const AggregationDescription & getDescription() const { return description; }

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    /// the key conditions that the filter push-down has copied below the step
    [[nodiscard]] NameSet & getConditionsCopiedBelow() { return conditions_copied_below; }

    void serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const override;
    void serialize(Serialization & ctx) const override;
    static QueryPlanStepPtr deserialize(Deserialization & ctx);
    [[nodiscard]] bool isSerializable() const override { return true; }

private:
    void updateOutputHeader() override;

    [[nodiscard]] SharedHeader makeOutputHeader() const;

    AggregationDescription description;
    AggregationSettings aggregation_settings;
    NameSet conditions_copied_below;
};

}
