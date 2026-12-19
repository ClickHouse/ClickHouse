#pragma once
#include <atomic>
#include <functional>
#include <memory>

namespace DB
{

class QueryPipeline;
class Block;
class Chunk;
class LazyOutputFormat;
struct ProfileInfo;

/// Asynchronous pulling executor for QueryPipeline.
/// Always creates extra thread. If query is executed in single thread, use PullingPipelineExecutor.
/// Typical usage is:
///
/// PullingAsyncPipelineExecutor executor(query_pipeline);
/// while (executor.pull(chunk, timeout))
///     ... process chunk ...
class PullingAsyncPipelineExecutor
{
public:
    explicit PullingAsyncPipelineExecutor(QueryPipeline & pipeline_);
    ~PullingAsyncPipelineExecutor();

    /// Get structure of returned block or chunk.
    const Block & getHeader() const;

    /// Set a callback that is polled every interactive_timeout_ms during pull().
    /// When set, pull() uses the timeout internally and calls the callback on each iteration.
    /// Returning true stops the sources and lets the pipeline drain its partial result.
    void setCancelCallback(std::function<bool()> callback, uint64_t interactive_timeout_ms_);

    /// See `IExecutor::setExceptionCallback`. Must be called before the first `pull`.
    void setExceptionCallback(std::function<void()> callback);

    /// Methods return false if query is finished.
    /// If milliseconds > 0, returns empty object and `true` after timeout exceeded. Otherwise method is blocking.
    /// You can use any pull method.
    bool pull(Chunk & chunk, uint64_t milliseconds = 0);
    bool pull(Block & block, uint64_t milliseconds = 0);

    /// Stop execution of all processors. It is not necessary, but helps to stop execution before executor is destroyed.
    void cancel();

    /// Stop processors which only read data from source.
    void cancelReading();

    /// Whether reading was cancelled (see `cancelReading`), in which case the pulled result may be partial.
    bool isReadingCancelled() const { return reading_cancelled.load(std::memory_order_relaxed); }

    /// Get totals and extremes. Returns empty chunk if doesn't have any.
    Chunk getTotals();
    Chunk getExtremes();

    /// Get totals and extremes. Returns empty chunk if doesn't have any.
    Block getTotalsBlock();
    Block getExtremesBlock();

    /// Get query profile info.
    ProfileInfo & getProfileInfo();

    /// Internal executor data.
    struct Data;

private:
    using CancelFunc = std::function<void()>;

    void cancelWithExceptionHandling(CancelFunc && cancel_func);

    QueryPipeline & pipeline;
    std::shared_ptr<LazyOutputFormat> lazy_format;
    std::unique_ptr<Data> data;

    std::atomic_bool reading_cancelled = false;
    std::function<bool()> cancel_callback;
    uint64_t interactive_timeout_ms = 0;

    std::function<void()> exception_callback;
};

}
