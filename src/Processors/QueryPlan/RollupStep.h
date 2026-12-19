#pragma once
#include <Core/Field.h>
#include <Interpreters/Aggregator.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <QueryPipeline/SizeLimits.h>

#include <unordered_map>

namespace DB
{

struct AggregatingTransformParams;
using AggregatingTransformParamsPtr = std::shared_ptr<AggregatingTransformParams>;

/// WITH ROLLUP. See RollupTransform.
class RollupStep : public ITransformingStep
{
public:
    RollupStep(
        const SharedHeader & input_header_,
        Aggregator::Params params_,
        bool final_,
        bool use_nulls_,
        std::unordered_map<String, Field> constant_key_values_ = {}, // STYLE_CHECK_ALLOW_STD_CONTAINERS
        size_t removed_constant_keys_ = 0,
        bool synthesize_constant_levels_ = false);

    [[nodiscard]] String getName() const override { return "Rollup"; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    [[nodiscard]] const Aggregator::Params & getParams() const { return params; }

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    void serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const override;
    void serialize(Serialization & ctx) const override;
    static QueryPlanStepPtr deserialize(Deserialization & ctx);
    [[nodiscard]] bool isSerializable() const override { return true; }

private:
    void updateOutputHeader() override;

    Aggregator::Params params;
    size_t keys_size;
    bool final;
    bool use_nulls;
    /// Removable constant GROUP BY keys (kept by the planner for ROLLUP/CUBE so the grouping
    /// levels survive) and their values, for the empty-input synthesis in the transform.
    std::unordered_map<String, Field> constant_key_values; // STYLE_CHECK_ALLOW_STD_CONTAINERS
    /// The number of GROUP BY keys the old analyzer removed as constants before this step: its
    /// modifier aggregates all the grouping sets of a constant key list without keys. Only the
    /// old analyzer sets it, and the plans it builds are not serialized.
    size_t removed_constant_keys = 0;
    /// Whether the empty-input synthesis enumerates the constant-only grouping levels
    /// (the analyzer keeps constant keys; the legacy analyzer drops them into keyless sets).
    bool synthesize_constant_levels = false;
};

}
