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
    void disableNarrowing() { allow_narrowing = false; }

    /// Mark the united pipeline as built by reads that deliberately created fewer streams than requested,
    /// as `ReadFromMergeTree` does for a small read. It is used when a single read is split into several
    /// branches of this union: the marker of each branch is lost in the union, and without it the
    /// downstream `AggregatingStep` would expand the pipeline to `max_threads`, unlike for the original read.
    void markReadStreamCountReduced() { read_stream_count_was_reduced = true; }

    /// Resize the united pipeline to at most `num_streams` streams. It is used when a single read is split into
    /// several branches of this union which together create more streams than the original read, so that the
    /// steps above, such as an aggregation with one partial state per stream, keep the width of the original read.
    void limitNumOutputStreams(size_t num_streams) { output_streams_limit = num_streams; }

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
    bool read_stream_count_was_reduced = false;
    /// See `limitNumOutputStreams`. Zero means no limit.
    size_t output_streams_limit = 0;

    /// See `concatStreamsOfInputs`. Not copied by `clone` and not serialized: without it the sorting above merges all the streams.
    VectorWithMemoryTracking<bool> inputs_to_concat;
    size_t concat_max_bytes_to_prefetch = 0;
    size_t concat_max_bytes_per_stream = 0;
};

}
