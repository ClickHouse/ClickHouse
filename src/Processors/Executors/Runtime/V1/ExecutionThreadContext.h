#pragma once

#include <Processors/Executors/Runtime/V1/ExecutingGraph.h>
#include <Processors/QueryPlan/Profiling/Execution/WorkInterval.h>
#include <base/types.h>

#include <atomic>
#include <condition_variable>
#include <exception>
#include <utility>

namespace DB
{

class ISpillable;
class ReadProgressCallback;
class StepProfiler;
class QueryStatus;

namespace Runtime::V1
{

/// Context for each executing thread of PipelineExecutor.
class ExecutionThreadContext
{
private:
    /// This objects are used to wait for next available task.
    std::condition_variable condvar;
    std::mutex mutex;
    bool wake_flag = false;

    /// The node of the currently processing processor.
    ExecutingGraph::Node * node = nullptr;

    /// Exception from executing thread itself.
    std::exception_ptr exception;

    /// Callback for read progress.
    ReadProgressCallback * read_progress_callback = nullptr;
    QueryStatus * process_list_element = nullptr;

    /// EXPLAIN ANALYZE statistics.
    StepProfiler * step_profiler = nullptr;
    WorkIntervals work_intervals;

public:
#ifndef NDEBUG
    /// Time for different processing stages.
    UInt64 total_time_ns = 0;
    UInt64 execution_time_ns = 0;
    UInt64 processing_time_ns = 0;
    UInt64 wait_time_ns = 0;
#endif

    /// There is a performance optimization that schedules a task to the current thread, avoiding global task queue.
    /// Optimization decreases contention on global task queue but may cause starvation.
    /// See 01104_distributed_numbers_test.sql
    /// This constant tells us that we should skip the optimization
    /// if it was applied more than `max_scheduled_local_tasks` in a row.
    constexpr static size_t max_scheduled_local_tasks = 128;
    size_t num_scheduled_local_tasks = 0;

    const size_t thread_number;
    const bool profile_processors;
    const bool trace_processors;
    const bool collect_work_intervals;
    /// Whether each processor call updates the wall clock of its stage for the step profiler.
    const bool time_stages;
    /// Whether each processor call is timed, adding to `IProcessor::elapsed_ns`: for `processors_profile_log`,
    /// for the work intervals, or for the time of each processor in the stages of the step profiler.
    const bool time_processors;

    void wait(std::atomic_bool & finished);
    void wakeUp();

    /// Methods to access/change currently executing task.
    [[nodiscard]] bool hasTask() const { return node != nullptr; }
    void setTask(ExecutingGraph::Node * task) { node = task; }
    [[nodiscard]] ExecutingGraph::Node * getTask() const { return node; }
    ExecutingGraph::Node * popTask() { return std::exchange(node, nullptr); }
    bool executeTask(ISpillable * spill_target = nullptr);

    void setException(std::exception_ptr exception_);
    std::exception_ptr getException();

    /// Hands the recorded intervals to the profiler; called once, after the thread finished.
    void flushWorkIntervals();

    ExecutionThreadContext(size_t thread_number_, bool profile_processors_, bool trace_processors_, ReadProgressCallback * callback,
        StepProfiler * step_profiler_, QueryStatus * process_list_element_);
};

}

}
