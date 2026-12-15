#pragma once

#include <Processors/Executors/Runtime/V2/ExecutionOptions.h>
#include <Processors/QueryPlan/Profiling/Execution/StepWallClock.h>
#include <Processors/QueryPlan/Profiling/Execution/WorkInterval.h>
#include <Processors/IProcessor.h>

#include <Common/CacheLine.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/VectorWithMemoryTracking.h>

#include <exception>
#include <memory>

namespace DB
{

namespace Runtime::V2
{

/// Collects profiling data about the execution of processors.
class ProcessorsProfiler
{
    struct alignas(CH_CACHE_LINE_SIZE) ThreadState
    {
        WorkIntervals intervals;
        std::unique_ptr<OpenTelemetry::SpanHolder> span;
        StepWallClock * clock = nullptr;
        UInt64 task_started_ns = 0;
    };

public:
    ProcessorsProfiler(const ExecutionOptions & options_, size_t threads_);

    /// Pipeline
    void reportRemaining(const Processors & left, std::exception_ptr exception) noexcept;

    /// Processors
    void startTask(size_t thread, IProcessor & processor);
    void finishTask(size_t thread, IProcessor & processor);
    void recordInputWait(IProcessor & processor, bool was_waiting, bool is_waiting) const;
    void recordOutputWait(IProcessor & processor, bool was_waiting, bool is_waiting) const;
    void reportRemoved(const Processors & group);

private:
    const ExecutionOptions & options;
    const bool collect_work_intervals;
    VectorWithMemoryTracking<ThreadState> threads;
};

}

}
