#pragma once

#include <Core/Block_fwd.h>
#include <QueryPipeline/QueryPlanResourceHolder.h>
#include <QueryPipeline/SizeLimits.h>
#include <QueryPipeline/StreamLocalLimits.h>
#include <Interpreters/Context_fwd.h>
#include <Common/VectorWithMemoryTracking.h>

#include <functional>

#include <Processors/IProcessor_fwd.h>
#include <Processors/ProcessorsProfileLogInfo.h>
#include <memory>

namespace DB
{

class InputPort;
class OutputPort;

class QueryStatus;
class StepProfiler;
using StepProfilerPtr = std::shared_ptr<StepProfiler>;
using QueryStatusPtr = std::shared_ptr<QueryStatus>;

struct Progress;
using ProgressCallback = std::function<void(const Progress & progress)>;

struct StreamLocalLimits;
class EnabledQuota;

class Block;
class Pipe;
class Chain;
class IOutputFormat;
class SinkToStorage;
class ISource;
class ISink;
class ReadProgressCallback;

struct ColumnWithTypeAndName;
using ColumnsWithTypeAndName = VectorWithMemoryTracking<ColumnWithTypeAndName>;

class QueryResultCacheWriter;

class SourceFromChunks;

class QueryPipeline
{
public:
    QueryPipeline();
    QueryPipeline(QueryPipeline &&) noexcept;
    QueryPipeline(const QueryPipeline &) = delete;

    /// Not noexcept: move-assignment appends QueryPlanResourceHolder resources, which allocates
    /// through memory-tracking containers and can throw MEMORY_LIMIT_EXCEEDED.
    QueryPipeline & operator=(QueryPipeline &&); /// NOLINT(hicpp-noexcept-move,performance-noexcept-move-constructor)
    QueryPipeline & operator=(const QueryPipeline &) = delete;

    ~QueryPipeline();

    /// pulling or completed
    explicit QueryPipeline(Pipe pipe);
    /// pulling
    explicit QueryPipeline(std::shared_ptr<ISource> source);
    /// pushing
    explicit QueryPipeline(Chain chain);
    explicit QueryPipeline(std::shared_ptr<SinkToStorage> sink);
    explicit QueryPipeline(std::shared_ptr<IOutputFormat> format);

    /// completed
    QueryPipeline(
        QueryPlanResourceHolder resources_,
        std::shared_ptr<Processors> processors_);

    /// pushing
    QueryPipeline(
        QueryPlanResourceHolder resources_,
        std::shared_ptr<Processors> processors_,
        InputPort * input_);

    /// pulling
    QueryPipeline(
        QueryPlanResourceHolder resources_,
        std::shared_ptr<Processors> processors_,
        OutputPort * output_,
        OutputPort * totals_ = nullptr,
        OutputPort * extremes_ = nullptr);

    bool initialized() const { return processors && !processors->empty(); }
    /// When initialized, exactly one of the following is true.
    /// Use PullingPipelineExecutor or PullingAsyncPipelineExecutor.
    bool pulling() const { return output != nullptr; }
    /// Use PushingPipelineExecutor or PushingAsyncPipelineExecutor.
    bool pushing() const { return input != nullptr; }
    /// Use CompletedPipelineExecutor.
    bool completed() const { return initialized() && !pulling() && !pushing(); }

    /// Only for pushing.
    void complete(Pipe pipe);
    /// Only for pulling.
    void complete(std::shared_ptr<IOutputFormat> format);
    void complete(Chain chain);
    void complete(std::shared_ptr<SinkToStorage> sink);
    void complete(std::shared_ptr<ISink> sink);

    /// Only for pushing and pulling.
    Block getHeader() const;
    SharedHeader getSharedHeader() const;

    size_t getNumThreads() const { return num_threads; }
    void setNumThreads(size_t num_threads_) { num_threads = num_threads_; }

    bool getConcurrencyControl() const { return concurrency_control; }
    void setConcurrencyControl(bool concurrency_control_) { concurrency_control = concurrency_control_; }

    /// Whether the stream may never end: it has a local source that may never end (see
    /// `QueryPipelineBuilder::isUnbounded`), or it reads a stream from another server, which this server
    /// cannot judge. A server sends it to the initiator in `BlockInfo::from_unbounded_stream`.
    bool isUnbounded() const { return unbounded; }

    void setProcessListElement(QueryStatusPtr elem);
    QueryStatusPtr getProcessListElement() const { return process_list_element; }
    void setProgressCallback(const ProgressCallback & callback);
    void setLimitsAndQuota(const StreamLocalLimits & limits, std::shared_ptr<const EnabledQuota> quota_);
    bool tryGetResultRowsAndBytes(UInt64 & result_rows, UInt64 & result_bytes) const;

    void writeResultIntoQueryResultCache(std::shared_ptr<QueryResultCacheWriter> query_result_cache_writer);
    void finalizeWriteInQueryResultCache();
    void readFromQueryResultCache(
        std::unique_ptr<SourceFromChunks> source,
        std::unique_ptr<SourceFromChunks> source_totals,
        std::unique_ptr<SourceFromChunks> source_extremes);

    void setQuota(std::shared_ptr<const EnabledQuota> quota_);

    /// Normalized query hash, propagated to the quota accounting callbacks so that
    /// `NORMALIZED_QUERY_HASH` quotas bucket their resources per query pattern.
    void setNormalizedQueryHash(UInt64 normalized_query_hash_) { normalized_query_hash = normalized_query_hash_; }

    void addStorageHolder(StoragePtr storage);

    /// Existing resources are not released here, see move ctor for QueryPlanResourceHolder.
    void addResources(QueryPlanResourceHolder holder) { resources = std::move(holder); }
    const QueryPlanResourceHolder & getResources() const { return resources; }

    /// Skip updating profile events.
    /// For merges in mutations it may need special logic, it's done inside ProgressCallback.
    void disableProfileEventUpdate() { update_profile_events = false; }
    /// Do not account rows read by this pipeline in the query progress and read limits.
    void disableReadProgress() { report_read_progress = false; }

    /// Create progress callback from limits and quotas.
    std::unique_ptr<ReadProgressCallback> getReadProgressCallback() const;

    /// EXPLAIN ANALYZE: the executor of this pipeline records step timings into it.
    void setStepProfiler(StepProfilerPtr step_profiler_);
    StepProfilerPtr getStepProfiler() const { return step_profiler; }

    /// Only for completed. Make a pipe from all processors of the pipeline and `output_processor`,
    /// whose inputs are connected to the processors of the pipeline, and whose not connected outputs become the outputs of the pipe.
    /// The resources of the pipeline are moved to `resources_`.
    static Pipe toPipeWithOutputProcessor(QueryPipeline pipeline, ProcessorPtr output_processor, QueryPlanResourceHolder & resources_);

    /// Add processors and resources from other pipeline. Other pipeline should be completed.
    void addCompletedPipeline(QueryPipeline && other);
    void addCompletedPipeline(const QueryPipeline & other);

    const Processors & getProcessors() const { return *processors; }

    /// The profiles of the processors that the executor removed from the pipeline during execution, which
    /// `getProcessors` no longer returns.
    const RemovedProcessorProfiles & getRemovedProcessorProfiles() const { return *removed_processor_profiles; }

    /// The profiles of every processor that the pipeline ran: the remaining ones and the removed ones.
    VectorWithMemoryTracking<ProcessorsProfileLogInfo> getProcessorsProfileLogInfo() const;

    /// For pulling pipeline, convert structure to expected.
    /// Trash, need to remove later.
    void convertStructureTo(const ColumnsWithTypeAndName & columns, const ContextPtr & context);

    void reset();
    void cancel() noexcept;

private:
    QueryPlanResourceHolder resources;

    ProgressCallback progress_callback;
    std::shared_ptr<const EnabledQuota> quota;
    UInt64 normalized_query_hash = 0;
    bool update_profile_events = true;
    bool report_read_progress = true;
    StepProfilerPtr step_profiler;

    std::shared_ptr<Processors> processors;
    /// Shared with the executor, which adds the profile of every processor that it removes from `processors`.
    RemovedProcessorProfilesPtr removed_processor_profiles = std::make_shared<RemovedProcessorProfiles>();

    InputPort * input = nullptr;

    OutputPort * output = nullptr;
    OutputPort * totals = nullptr;
    OutputPort * extremes = nullptr;

    QueryStatusPtr process_list_element;

    IOutputFormat * output_format = nullptr;

    size_t num_threads = 0;
    bool concurrency_control = false;
    bool unbounded = false;

    friend class PushingPipelineExecutor;
    friend class PullingPipelineExecutor;
    friend class PushingAsyncPipelineExecutor;
    friend class PullingAsyncPipelineExecutor;
    friend class CompletedPipelineExecutor;
    friend class QueryPipelineBuilder;
};

}
