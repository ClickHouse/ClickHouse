#pragma once

#include <Common/MemoryWorker.h>
#include <Common/ThreadPool.h>
#include <base/types.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>

namespace Poco
{
class Logger;
}

namespace DB
{

class ProcessList;
class MergeList;

/// Validate `memory_worker_cancel_queries_threshold_ratio`: must be in `[0.0, 1.0]` and not NaN.
void validateMemoryWorkerCancelQueriesThresholdRatio(double ratio);

/// Pure decision output computed on each `MemoryWorker` tick by `computeMemoryPressureDecision`.
/// Factored out so the threshold, hysteresis, adaptive cooldown, emergency bypass,
/// self-scaling small-query protection, and merge fallback rules are directly unit-testable.
struct MemoryPressureDecision
{
    bool should_act = false;
    bool emergency = false;
    bool allow_merge_fallback = false;
    Int64 effective_limit_bytes = 0;
    Int64 bytes_to_shed = 0;
    Int64 primary_min_query_memory_bytes = 0;
    Int64 fallback_min_query_memory_bytes = 0;
};

[[nodiscard]] MemoryPressureDecision computeMemoryPressureDecision(
    Int64 resident_bytes,
    Int64 hard_limit_bytes,
    Int64 physical_limit_bytes,
    double threshold_ratio,
    UInt64 memory_worker_period_ms,
    bool has_previous_action,
    UInt64 elapsed_since_last_action_ms);

/** Proactively cancels the highest-memory / lowest-priority running queries (and, as an emergency
  * fallback when no cancellable queries remain, the single largest active merge) when `MemoryWorker`
  * observes resident memory exceeding `memory_worker_cancel_queries_threshold_ratio` of the server's
  * effective memory limit.
  *
  * Runs on its own decoupled thread so `MemoryWorker`'s real-time (`nice = -20`) measurement loop
  * never blocks on `ProcessList` locks or executor cancellation.
  * Supports live hot-reload via `setThresholdRatio` without restarting the server.
  */
class MemoryPressureKiller
{
public:
    MemoryPressureKiller(
        MemoryWorker & memory_worker_,
        ProcessList & process_list_,
        MergeList & merge_list_,
        double initial_threshold_ratio);

    ~MemoryPressureKiller();

    MemoryPressureKiller(const MemoryPressureKiller &) = delete;
    MemoryPressureKiller & operator=(const MemoryPressureKiller &) = delete;

    /// Hot-reload the threshold ratio (`0.0` disables and stops the worker thread; `(0.0, 1.0]` enables).
    void setThresholdRatio(double ratio);

    [[nodiscard]] double getThresholdRatio() const noexcept
    {
        return threshold_ratio.load(std::memory_order_relaxed);
    }

    /// Live active threshold ratio of the server's `MemoryPressureKiller` for `system.server_settings`.
    [[nodiscard]] static double getActiveThresholdRatio() noexcept;

    /// Idempotently unregister from `MemoryWorker` and join the worker thread.
    /// Must be called during server shutdown before `ProcessList::killAllQueries` and context teardown.
    void stop();

private:
    void activateLocked();
    void deactivateLocked();
    void onMemoryWorkerTick(const MemoryWorker::PressureSnapshot & snapshot);
    void workerLoop();

    MemoryWorker & memory_worker;
    ProcessList & process_list;
    MergeList & merge_list;
    LoggerPtr log;

    std::atomic<double> threshold_ratio{0.0};

    /// Serializes `setThresholdRatio` and `stop`.
    std::mutex lifecycle_mutex;
    bool stopped = false;

    /// Synchronizes snapshot delivery from `MemoryWorker` to `workerLoop`.
    std::mutex state_mutex;
    std::condition_variable state_cv;
    bool worker_shutdown = false;
    bool has_pending_snapshot = false;
    MemoryWorker::PressureSnapshot pending_snapshot;

    ThreadFromGlobalPool worker_thread;
};

}
