#pragma once
#include <Processors/QueryPlan/IQueryPlanStep.h>
#include <Common/VectorWithMemoryTracking.h>

namespace DB
{

/// Unite several logical streams of data into single logical stream with specified structure.
class UnionStep : public IQueryPlanStep
{
public:
    /// `max_threads` is used to limit the number of threads for the result pipeline.
    /// `allow_narrowing` opts this step into the `max_streams_for_union_step` cap from
    /// `BuildQueryPipelineSettings`. Set it for a step that unites the branches a query asks for -
    /// SQL `UNION ALL` / `UNION DISTINCT`, and a `Merge` table expanded into the reads of its
    /// underlying tables (`ReadFromMerge::expandForParallelReplicas`), which is the same thing
    /// written differently. Other call sites (for example, `ClusterProxy` for distributed queries,
    /// `StorageBuffer`, `MergeTask`, projection optimizations) reuse `UnionStep` for plumbing and
    /// must not be narrowed, because shuffling streams via `ConcatProcessor` would break ordering
    /// invariants of downstream transforms such as `GroupingAggregatedTransform` for
    /// memory-efficient distributed aggregation.
    /// The flag is part of the plan, so it is serialized, and every node that executes a shipped
    /// fragment narrows the same unions the node that built it decided to narrow.
    explicit UnionStep(SharedHeaders input_headers_, size_t max_threads_ = 0, bool allow_narrowing_ = false);

    [[nodiscard]] String getName() const override { return "Union"; }

    QueryPipelineBuilderPtr updatePipeline(QueryPipelineBuilders pipelines, const BuildQueryPipelineSettings & settings) override;

    void describePipeline(FormatSettings & settings) const override;

    [[nodiscard]] size_t getMaxThreads() const { return max_threads; }
    [[nodiscard]] bool isNarrowingAllowed() const { return allow_narrowing; }
    void disableNarrowing()
    {
        allow_narrowing = false;
        resize_to_max_threads = false;
    }

    /// Always resize the output to `max_threads` streams. For a union that replaced a scatter above its
    /// exchange-receiver branches: no consumer relies on per-branch streams, and keeping them would
    /// multiply the parallel states of a downstream aggregation.
    void resizeToMaxThreads() { resize_to_max_threads = true; }

    /// Makes the union concatenate the streams of every input with a set flag. They are consecutive ranges of one data part
    /// read in order, and the sorting above then merges one stream of that input. See `useConcatForReadInOrderOfSinglePart`.
    void concatStreamsOfInputs(VectorWithMemoryTracking<bool> inputs, size_t max_bytes_to_prefetch, size_t max_bytes_per_stream)
    {
        inputs_to_concat = std::move(inputs);
        concat_max_bytes_to_prefetch = max_bytes_to_prefetch;
        concat_max_bytes_per_stream = max_bytes_per_stream;
    }

    void serialize(Serialization & ctx) const override;
    [[nodiscard]] bool isSerializable() const override { return true; }

    static QueryPlanStepPtr deserialize(Deserialization & ctx);

    [[nodiscard]] QueryPlanStepPtr clone() const override;

    [[nodiscard]] bool hasCorrelatedExpressions() const override { return false; }

private:
    void updateOutputHeader() override;

    size_t max_threads;
    bool allow_narrowing;
    bool resize_to_max_threads = false;

    /// See `concatStreamsOfInputs`. Not copied by `clone` and not serialized: without it the sorting above merges all the streams.
    VectorWithMemoryTracking<bool> inputs_to_concat;
    size_t concat_max_bytes_to_prefetch = 0;
    size_t concat_max_bytes_per_stream = 0;
};

}
