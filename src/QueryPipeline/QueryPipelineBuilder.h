#pragma once

#include <Core/Names.h>
#include <Processors/IProcessor_fwd.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/RemoteStreamBoundedness.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/TableLockHolder.h>
#include <Interpreters/Context_fwd.h>

namespace DB
{

class StepProfiler;
using StepProfilerPtr = std::shared_ptr<StepProfiler>;

class QueryPipelineProcessorsCollector;

struct AggregatingTransformParams;
using AggregatingTransformParamsPtr = std::shared_ptr<AggregatingTransformParams>;

class QueryPlan;

class IQueryPlanStep;

class SubqueryForSet;

struct SizeLimits;

struct ExpressionActionsSettings;

class IJoin;
class FillingRightJoinSideTransform;
using FillingRightJoinSideTransformRawPtrs = std::vector<FillingRightJoinSideTransform *>; // STYLE_CHECK_ALLOW_STD_CONTAINERS
using JoinPtr = std::shared_ptr<IJoin>;
class TableJoin;

class QueryPipelineBuilder;
using QueryPipelineBuilderPtr = std::unique_ptr<QueryPipelineBuilder>;

struct SetAndKey;
using SetAndKeyPtr = std::shared_ptr<SetAndKey>;
struct SetSpillSettings;

class PreparedSetsCache;
using PreparedSetsCachePtr = std::shared_ptr<PreparedSetsCache>;

struct MaterializedCTE;
using MaterializedCTEPtr = std::shared_ptr<MaterializedCTE>;

class QueryPipelineBuilder
{
public:
    QueryPipelineBuilder() = default;
    ~QueryPipelineBuilder() = default;
    QueryPipelineBuilder(QueryPipelineBuilder &&) = default;
    QueryPipelineBuilder(const QueryPipelineBuilder &) = delete;
    /// Not noexcept: the QueryPlanResourceHolder it owns appends on move-assignment, which can throw.
    QueryPipelineBuilder & operator= (QueryPipelineBuilder && rhs) = default; /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)
    QueryPipelineBuilder & operator= (const QueryPipelineBuilder & rhs) = delete;

    /// All pipes must have same header.
    void init(Pipe pipe);
    /// Clear and release all resources.
    void reset();

    bool initialized() { return !pipe.empty(); }
    bool isCompleted() { return pipe.isCompleted(); }

    using StreamType = Pipe::StreamType;

    /// Add transform with simple input and simple output for each port.
    void addSimpleTransform(const Pipe::ProcessorGetterSharedHeader & getter);
    void addSimpleTransform(const Pipe::ProcessorGetterSharedHeaderWithStreamKind & getter);
    /// Add transform with getNumStreams() input ports.
    void addTransform(ProcessorPtr transform);
    void addTransform(ProcessorPtr transform, InputPort * totals, InputPort * extremes);

    /// Note: this two methods do not care about resources inside the chain.
    /// You should attach them yourself.
    void addChains(VectorWithMemoryTracking<Chain> chains);
    void addChain(Chain chain);

    using Transformer = std::function<Processors(const OutputPortRawPtrs & ports)>;
    /// Transform pipeline in general way.
    void transform(const Transformer & transformer, bool check_ports = true);

    /// Connect all pending seal inputs of the gated reads in the probe pipeline (see
    /// SealGatedReadTransform) to the build completion seal of the given filling transforms
    /// (exactly one of them emits; many ports are collapsed with a resize, many gates are fed
    /// through one copy). The seal carries the completed runtime filter with the given key as
    /// an optional payload. Called for joins marked as gating their probe side; unmarked
    /// joins carry the pending inputs upward. No-op without pending seal inputs.
    static void wireSealGatedReading(
        QueryPipelineBuilder & probe,
        QueryPipelineBuilder & build,
        const FillingRightJoinSideTransformRawPtrs & filling_transforms,
        const String & runtime_filter_key,
        Processors * collected_processors);

    /// Feed the pending seal inputs from null sources: the gated reads then proceed without
    /// the runtime filter (fail-open). Used when the gates cannot or must not be wired, e.g.
    /// for a gated read which ended up on the build side of a join (wiring it would deadlock)
    /// or in a pipeline which does not support gating.
    static void terminatePendingSealInputs(QueryPipelineBuilder & builder, Processors * collected_processors);

    /// Add TotalsHavingTransform. Resize pipeline to single input. Adds totals port.
    void addTotalsHavingTransform(ProcessorPtr transform);
    /// Add transform which calculates extremes. This transform adds extremes port and doesn't change inputs number.
    void addExtremesTransform();
    /// Sink is a processor with single input port and no output ports. Creates sink for each output port.
    /// Pipeline will be completed after this transformation.
    void setSinks(const Pipe::ProcessorGetterSharedHeaderWithStreamKind & getter);

    /// Add totals which returns one chunk with single row with defaults.
    void addDefaultTotals();

    /// Forget about current totals and extremes. It is needed before aggregation, cause they will be calculated again.
    void dropTotalsAndExtremes();
    /// Forget about current extremes, keeping totals. Needed before a join, whose inputs' extremes
    /// say nothing about the join result; they are recalculated above the join if they are wanted.
    void dropExtremes();
    /// Take the extremes out of the pipeline, so that the following transforms do not process them,
    /// and put them back with `attachExtremes`, converted to the header the pipeline has then.
    void detachExtremes();
    void attachExtremes();

    void addMergingAggregatedMemoryEfficientTransform(
        AggregatingTransformParamsPtr params, size_t num_merging_processors, bool should_produce_results_in_order_of_bucket_number);

    /// Changes the number of output ports if needed. Adds ResizeTransform.
    void resize(size_t num_streams, bool strict = false, UInt64 min_outstreams_per_resize_after_split = 0);

    /// Concat some ports to have no more then size outputs.
    /// This method is needed for Merge table engine in case of reading from many tables.
    /// It prevents opening too many files at the same time.
    void narrow(size_t size);

    /// Unite several pipelines together. Result pipeline would have common_header structure.
    /// If collector is used, it will collect only newly-added processors, but not processors from pipelines.
    static QueryPipelineBuilder unitePipelines(
            VectorWithMemoryTracking<std::unique_ptr<QueryPipelineBuilder>> pipelines,
            size_t max_threads_limit = 0,
            Processors * collected_processors = nullptr);

    static QueryPipelineBuilderPtr mergePipelines(
        QueryPipelineBuilderPtr left,
        QueryPipelineBuilderPtr right,
        ProcessorPtr transform,
        Processors * collected_processors);

    /// Select one of two data pipelines based on a signal pipeline.
    /// All three pipelines are resized to single streams.
    /// Creates InputSelectorTransform internally.
    static QueryPipelineBuilderPtr selectPipeline(
        QueryPipelineBuilderPtr signal,
        QueryPipelineBuilderPtr true_pipeline,
        QueryPipelineBuilderPtr false_pipeline,
        Processors * collected_processors);

    /// Join two pipelines together using JoinPtr.
    /// If collector is used, it will collect only newly-added processors, but not processors from pipelines.
    /// Process right stream to fill JoinPtr and then process left pipeline using it
    static std::unique_ptr<QueryPipelineBuilder> joinPipelinesRightLeft(
        std::unique_ptr<QueryPipelineBuilder> left,
        std::unique_ptr<QueryPipelineBuilder> right,
        JoinPtr join,
        SharedHeader & output_header,
        size_t max_block_size,
        size_t min_block_size_rows,
        size_t min_block_size_bytes,
        size_t max_streams,
        IQueryPlanStep * join_step,
        bool keep_left_pipeline_layout,
        const std::optional<String> & seal_gate = std::nullopt,
        Processors * collected_processors = nullptr);

    /// Join the shards of two pipelines, each by its own join. The shards are groups of consecutive
    /// ports, the same in both pipelines: `shard_streams` has the number of ports of each, and if it is
    /// empty, every port is a shard. A shard is joined as a join which is not sharded is.
    /// With `wait_for_all_shards` the left side of every shard is read only after the right side of all
    /// the shards is built, as in a join which is not sharded: it is needed for the runtime filters of
    /// the join, which are complete only then.
    static std::unique_ptr<QueryPipelineBuilder> joinPipelinesByShards(
        std::unique_ptr<QueryPipelineBuilder> left,
        std::unique_ptr<QueryPipelineBuilder> right,
        JoinPtr join,
        SharedHeader & output_header,
        size_t max_block_size,
        size_t min_block_size_rows,
        size_t min_block_size_bytes,
        const VectorWithMemoryTracking<size_t> & shard_streams,
        bool wait_for_all_shards,
        IQueryPlanStep * join_step,
        Processors * collected_processors = nullptr);

    /// Join two independent pipelines, processing them simultaneously.
    static std::unique_ptr<QueryPipelineBuilder> joinPipelinesYShaped(
        std::unique_ptr<QueryPipelineBuilder> left,
        std::unique_ptr<QueryPipelineBuilder> right,
        JoinPtr table_join,
        SharedHeader & out_header,
        size_t max_block_size,
        IQueryPlanStep * join_step,
        Processors * collected_processors = nullptr);

    /// Join two independent pipelines with a two-input joining transform created by the caller.
    /// Each pipeline must have a single output stream (the transform may rely on its order).
    static std::unique_ptr<QueryPipelineBuilder> joinPipelinesPaired(
        std::unique_ptr<QueryPipelineBuilder> left,
        std::unique_ptr<QueryPipelineBuilder> right,
        ProcessorPtr joining,
        Processors * collected_processors);

    static std::unique_ptr<QueryPipelineBuilder> joinPipelinesYShapedByShards(
        std::unique_ptr<QueryPipelineBuilder> left,
        std::unique_ptr<QueryPipelineBuilder> right,
        JoinPtr table_join,
        SharedHeader & out_header,
        size_t max_block_size,
        IQueryPlanStep * join_step,
        Processors * collected_processors = nullptr);

    /// Join N pipelines sorted by their keys with one transform per stream, created by `create_transform`.
    /// With `by_shards` the streams of all pipelines are shards with the same borders, otherwise every
    /// pipeline is merged into one sorted stream.
    static std::unique_ptr<QueryPipelineBuilder> joinPipelinesMultiwayMerge(
        VectorWithMemoryTracking<std::unique_ptr<QueryPipelineBuilder>> pipelines,
        const VectorWithMemoryTracking<Names> & key_names,
        bool by_shards,
        std::function<ProcessorPtr(const SharedHeaders &)> create_transform,
        size_t max_block_size,
        IQueryPlanStep * join_step,
        Processors * collected_processors = nullptr);

    /// Add other pipeline and execute it before current one.
    /// Pipeline must have empty header, it should not generate any chunk.
    /// This is used for CreatingSets.
    void addPipelineBefore(QueryPipelineBuilder pipeline);

    void addCreatingSetsTransform(
        SharedHeader res_header,
        SetAndKeyPtr set_and_key,
        const SizeLimits & limits,
        PreparedSetsCachePtr prepared_sets_cache,
        SetSpillSettings spill_settings,
        bool recoverable_build = false);

    void addMaterializingCTETransform(
        SharedHeader res_header,
        MaterializedCTEPtr materialized_cte);

    size_t getNumStreams() const { return pipe.numOutputPorts(); }

    bool hasTotals() const { return pipe.getTotalsPort() != nullptr; }
    bool hasExtremes() const { return pipe.getExtremesPort() != nullptr; }

    const Block & getHeader() const { return pipe.getHeader(); }
    const SharedHeader & getSharedHeader() const { return pipe.getSharedHeader(); }

    const Processors & getProcessors() const { return pipe.getProcessors(); }

    /// Whether the stream of the pipeline may never end: a source on its data path does not end by itself
    /// (see `IProcessor::isUnboundedSource`). A later `LIMIT` does not end the stream either, because a step
    /// below it can return fewer rows than the limit while it keeps reading. Pipelines that only feed a
    /// dependency of the stream, such as the build side of a hash join or a set for `IN`, do not count.
    /// Streams read from other servers do not count either: whether they end is known only at run time, from
    /// the reports of `getRemoteStreams`.
    bool isUnbounded() const { return boundedness.unbounded; }

    /// The run-time reports of the streams on the data path that other servers send, one per stream, which
    /// tell whether each stream ends (see `RemoteStreamBoundedness`). Dependencies do not count, as in
    /// `isUnbounded`.
    const RemoteStreamsBoundedness & getRemoteStreams() const { return boundedness.remote_streams; }

    void setProcessListElement(QueryStatusPtr elem);
    void setProgressCallback(ProgressCallback callback);

    /// Carried only so that `getPipeline` can hand it to the pipeline, which owns it from then on.
    void setStepProfiler(StepProfilerPtr step_profiler_) { step_profiler = std::move(step_profiler_); }

    /// Recommend number of threads for pipeline execution.
    size_t getNumThreads() const
    {
        auto num_threads = pipe.maxParallelStreams();

        if (max_threads)
            num_threads = std::min(num_threads, max_threads);

        return std::max<size_t>(1, num_threads);
    }

    /// Set upper limit for the recommend number of threads
    void setMaxThreads(size_t max_threads_) { max_threads = max_threads_; }

    /// Update upper limit for the recommend number of threads
    void limitMaxThreads(size_t max_threads_)
    {
        if (max_threads == 0 || max_threads_ < max_threads)
            max_threads = max_threads_;
    }

    void setConcurrencyControl(bool concurrency_control_)
    {
        concurrency_control = concurrency_control_;
    }

    bool getConcurrencyControl() const
    {
        return concurrency_control;
    }

    /// Whether the read step deliberately reduced the number of streams below max_threads
    /// (e.g. ReadFromMergeTree chose fewer streams because the data is small).
    /// This is used by AggregatingStep to decide whether to cap post-aggregation resize.
    void setReadStreamCountWasReduced(bool value) { read_stream_count_was_reduced = value; }
    bool getReadStreamCountWasReduced() const { return read_stream_count_was_reduced; }

    void addResources(const QueryPlanResourceHolder & resources_) { resources.append(resources_); }
    /// Read access to what this pipeline keeps alive, e.g. to tell whether it reads a given table.
    const QueryPlanResourceHolder & getResources() const { return resources; }
    void setQueryIdHolder(std::shared_ptr<QueryIdHolder> query_id_holder) { resources.query_id_holders.emplace_back(std::move(query_id_holder)); }
    void addContext(ContextPtr context) { resources.interpreter_context.emplace_back(std::move(context)); }

    /// Convert query pipeline to pipe.
    static Pipe getPipe(QueryPipelineBuilder pipeline, QueryPlanResourceHolder & resources);
    static QueryPipeline getPipeline(QueryPipelineBuilder builder);

private:

    /// Destruction order: processors, header, locks, temporary storages, local contexts
    QueryPlanResourceHolder resources;
    Pipe pipe;

    /// Limit on the number of threads. Zero means no limit.
    /// Sometimes, more streams are created then the number of threads for more optimal execution.
    size_t max_threads = 0;

    bool concurrency_control = false;
    bool read_stream_count_was_reduced = false;

    /// Whether the stream of the pipeline ends. The two parts form one value, so that every function that
    /// unites pipelines combines both by the same rule.
    struct StreamBoundedness
    {
        /// See `isUnbounded`.
        bool unbounded = false;
        /// See `getRemoteStreams`.
        RemoteStreamsBoundedness remote_streams;

        /// The stream of `other` also feeds the output, so the output ends only when both streams end.
        void add(const StreamBoundedness & other)
        {
            unbounded = unbounded || other.unbounded;
            remote_streams.insert(remote_streams.end(), other.remote_streams.begin(), other.remote_streams.end());
        }
    };
    StreamBoundedness boundedness;

    QueryStatusPtr process_list_element;
    StepProfilerPtr step_profiler;
    ProgressCallback progress_callback = nullptr;

    void checkInitialized();
    void checkInitializedAndNotCompleted();

    void setCollectedProcessors(Processors * processors);

    /// Merges the streams, sorted by the keys, into one sorted stream.
    static void mergeToSingleSortedStream(
        QueryPipelineBuilder & pipeline, const Names & key_names, size_t max_block_size, Processors * collected_processors);

    friend class QueryPipelineProcessorsCollector;
};

/// This is a small class which collects newly added processors to QueryPipeline.
/// Pipeline must live longer than this class.
class QueryPipelineProcessorsCollector
{
public:
    explicit QueryPipelineProcessorsCollector(QueryPipelineBuilder & pipeline_, IQueryPlanStep * step_ = nullptr);
    ~QueryPipelineProcessorsCollector();

    Processors detachProcessors(size_t group = 0);

private:
    QueryPipelineBuilder & pipeline;
    IQueryPlanStep * step;
    Processors processors;
};

}
