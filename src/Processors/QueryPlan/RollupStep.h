#pragma once
#include <Processors/QueryPlan/AggregationDescription.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <QueryPipeline/SizeLimits.h>

namespace DB
{

/// WITH ROLLUP. See RollupTransform.
class RollupStep : public ITransformingStep
{
public:
    /// `input_keys_are_unique_` promises that each group key is in one row of the input. A step below that
    /// aggregates on several nodes breaks it: this step then merges the partial states of a key.
    RollupStep(AggregationDescription description_, AggregationSettings aggregation_settings_, bool input_keys_are_unique_ = false);

    [[nodiscard]] String getName() const override { return "Rollup"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    /// The input has the keys and then the states of the aggregates.
    [[nodiscard]] const AggregationDescription & getDescription() const { return description; }

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    void serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const override;
    void serialize(Serialization & ctx) const override;
    static QueryPlanStepPtr deserialize(Deserialization & ctx);
    [[nodiscard]] bool isSerializable() const override { return true; }

private:
    void updateOutputHeader() override;

    [[nodiscard]] SharedHeader makeOutputHeader() const;

    AggregationDescription description;
    AggregationSettings aggregation_settings;
    bool input_keys_are_unique;
};

}
