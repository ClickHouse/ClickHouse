#pragma once
#include <Processors/QueryPlan/AggregationDescription.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <QueryPipeline/SizeLimits.h>

namespace DB
{

class AggregatingStep;
struct AggregatingTransformParams;
using AggregatingTransformParamsPtr = std::shared_ptr<AggregatingTransformParams>;

/// This step finishes aggregation. See AggregatingSortedTransform.
class MergingAggregatedStep : public ITransformingStep
{
public:
    MergingAggregatedStep(
        AggregationDescription description_,
        AggregationSettings aggregation_settings_,
        bool memory_efficient_aggregation_,
        size_t memory_efficient_merge_threads_,
        bool should_produce_results_in_order_of_bucket_number_,
        size_t memory_bound_merging_max_block_bytes_,
        bool memory_bound_merging_of_aggregation_results_enabled_,
        AggregationHints hints_ = {});

    /// The step that merges the partial states of `aggregating_step` into its results. `input_header` has the columns of
    /// the output of the partial aggregation.
    static std::unique_ptr<MergingAggregatedStep> makeForPartialStates(
        const AggregatingStep & aggregating_step,
        SharedHeader input_header,
        bool memory_efficient_aggregation,
        bool should_produce_results_in_order_of_bucket_number,
        bool memory_bound_merging_of_aggregation_results_enabled);

    [[nodiscard]] String getName() const override { return "MergingAggregated"; }

    [[nodiscard]] const AggregationDescription & getDescription() const { return description; }
    [[nodiscard]] const AggregationSettings & getSettings() const { return aggregation_settings; }
    [[nodiscard]] const AggregationHints & getHints() const { return hints; }
    [[nodiscard]] Names getKeyNames() const { return description.getKeyNames(); }
    [[nodiscard]] AggregateDescriptions getAggregateDescriptions() const { return description.getAggregateDescriptions(); }
    /// The parameters of the `Aggregator`, for the execution of the step.
    [[nodiscard]] Aggregator::Params makeAggregatorParams() const { return DB::makeAggregatorParams(description, aggregation_settings, hints); }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    /// The columns of `group_by_sort_description` must be keys.
    void applyOrder(const SortDescription & group_by_sort_description);
    [[nodiscard]] SortDescription getSortDescription() const override;
    [[nodiscard]] SortDescription getGroupBySortDescription() const { return description.getNamedKeyOrder(key_order); }

    [[nodiscard]] bool memoryBoundMergingWillBeUsed() const;
    [[nodiscard]] bool isMemoryEfficient() const { return memory_efficient_aggregation; }

    [[nodiscard]] bool isGroupingSets() const { return !description.grouping_sets.empty(); }
    [[nodiscard]] bool isFinal() const { return description.final; }
    [[nodiscard]] bool shouldProduceResultsInBucketOrder() const { return should_produce_results_in_order_of_bucket_number; }
    [[nodiscard]] GroupingSetsParamsList getGroupingSetsParamsList() const { return description.getGroupingSetsParams(); }

    void serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const override;
    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }
    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;
    /// A copy that merges all input at once instead of bucket by bucket. The memory-efficient mode
    /// needs each input stream in ascending bucket order, which an input split by a shuffle does not keep.
    [[nodiscard]] QueryPlanStepPtr cloneWithoutMemoryEfficientAggregation() const;

private:
    [[nodiscard]] std::unique_ptr<MergingAggregatedStep> cloneImpl(bool memory_efficient_aggregation_) const;

    void updateOutputHeader() override;
    [[nodiscard]] SharedHeader makeOutputHeader() const;

    AggregationDescription description;
    AggregationSettings aggregation_settings;
    AggregationHints hints;

    /// The order of the keys in the input and in the output, for the memory-bound merging. `column_number` is an index in
    /// `description.keys`, that is also the position of the key in both, because this merging does not support grouping sets.
    PositionalSortDescription key_order;

    bool memory_efficient_aggregation;
    /// Zero means the value of the server that executes the step.
    size_t memory_efficient_merge_threads;
    size_t memory_bound_merging_max_block_bytes;

    /// These settings are used to determine if we should resize pipeline to 1 at the end.
    bool should_produce_results_in_order_of_bucket_number;
    bool memory_bound_merging_of_aggregation_results_enabled;
};

}
