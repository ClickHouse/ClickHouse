#pragma once
#include <Interpreters/Aggregator.h>
#include <Processors/QueryPlan/ITransformingStep.h>
#include <QueryPipeline/SizeLimits.h>

namespace DB
{

struct AggregatingTransformParams;
using AggregatingTransformParamsPtr = std::shared_ptr<AggregatingTransformParams>;

/// This step finishes aggregation. See AggregatingSortedTransform.
class MergingAggregatedStep : public ITransformingStep
{
public:
    MergingAggregatedStep(
        const SharedHeader & input_header_,
        Aggregator::Params params_,
        GroupingSetsParamsList grouping_sets_params_,
        bool final_,
        bool memory_efficient_aggregation_,
        size_t memory_efficient_merge_threads_,
        bool should_produce_results_in_order_of_bucket_number_,
        size_t max_block_size_,
        size_t memory_bound_merging_max_block_bytes_,
        bool memory_bound_merging_of_aggregation_results_enabled_);

    [[nodiscard]] String getName() const override { return "MergingAggregated"; }
    [[nodiscard]] const Aggregator::Params & getParams() const { return params; }

    void transformPipeline(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings &) override;

    void describeActions(JSONBuilder::JSONMap & map) const override;
    void describeActions(FormatSettings & settings) const override;

    void applyOrder(SortDescription input_sort_description);
    [[nodiscard]] const SortDescription & getSortDescription() const override;
    [[nodiscard]] const SortDescription & getGroupBySortDescription() const { return group_by_sort_description; }

    [[nodiscard]] bool memoryBoundMergingWillBeUsed() const;
    [[nodiscard]] bool isMemoryEfficient() const { return memory_efficient_aggregation; }

    [[nodiscard]] bool isGroupingSets() const { return !grouping_sets_params.empty(); }
    [[nodiscard]] bool isFinal() const { return final; }
    [[nodiscard]] bool shouldProduceResultsInBucketOrder() const { return should_produce_results_in_order_of_bucket_number; }
    [[nodiscard]] const auto & getGroupingSetsParamsList() const { return grouping_sets_params; }

    void serializeSettings(QueryPlanSerializationSettings & settings, UInt64 version) const override;
    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }
    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;
    /// A copy that merges all input at once instead of bucket by bucket. The memory-efficient mode
    /// needs each input stream in ascending bucket order, which an input split by a shuffle does not keep.
    [[nodiscard]] QueryPlanStepPtr cloneWithoutMemoryEfficientAggregation() const;

private:
    void transformPipelineImpl(QueryPipelineBuilder & pipeline, const BuildQueryPipelineSettings & settings);

    [[nodiscard]] std::unique_ptr<MergingAggregatedStep> cloneImpl(bool memory_efficient_aggregation_) const;

    void updateOutputHeader() override;

    Aggregator::Params params;
    GroupingSetsParamsList grouping_sets_params;
    bool final;
    const bool memory_efficient_aggregation;
    size_t max_threads;
    size_t memory_efficient_merge_threads;
    const size_t max_block_size;
    const size_t memory_bound_merging_max_block_bytes;
    SortDescription group_by_sort_description;

    /// These settings are used to determine if we should resize pipeline to 1 at the end.
    const bool should_produce_results_in_order_of_bucket_number;
    const bool memory_bound_merging_of_aggregation_results_enabled;
};

}
