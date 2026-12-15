#pragma once

#include <Processors/Executors/Runtime/V2/ExecutionOptions.h>
#include <Processors/Executors/Runtime/V2/Engine/Metrics.h>
#include <Processors/Executors/Runtime/V2/Engine/TaskSources/AsyncRequests.h>
#include <Processors/Executors/Runtime/V2/Engine/TaskSources/GlobalTasks.h>
#include <Processors/Executors/Runtime/V2/Engine/TaskSources/SpillRequests.h>
#include <Processors/Executors/Runtime/V2/Engine/Worker.h>
#include <Processors/Executors/Runtime/V2/Engine/WorkersCoordinator.h>
#include <Processors/Executors/Runtime/V2/Pipeline/ExecutingPipeline.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/ISlotControl.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/Wyrd/Facade/Atomic.h>
#include <Common/Wyrd/Facade/Mutex.h>
#include <Common/Wyrd/Facade/Thread.h>

#include <atomic>
#include <exception>
#include <optional>

namespace DB
{

namespace Runtime::V2
{

/// The result of an attempt to put one more worker to work.
enum class WakeOutcome : UInt8
{
    Skipped,
    Woken,
    Spawned,
    NoSlot,
    AllBusy,
};

/// The workers of one pipeline execution: starts and stops them and keeps the first failure.
class WorkerPool
{
    friend class Worker;
    friend class WorkersCoordinator;

    SlotAllocationPtr allocateCPU(bool concurrency_control, bool lazy_allocation);
    void initializeExecution();
    void runSlot(AcquiredSlotPtr slot, std::atomic_bool * yield_flag);
    void spawn(AcquiredSlotPtr slot);
    size_t grow(size_t threads_needed);
    void preempt(size_t worker_id);
    void resume(size_t worker_id);
    void fail(std::exception_ptr exception);
    WakeOutcome wakeWorker();

public:
    WorkerPool(
        ExecutingPipeline & pipeline_,
        ProcessorsProfiler & profiler_,
        ProcessorsSpiller & spiller_,
        const ExecutionOptions & options_,
        size_t max_threads_,
        bool concurrency_control);
    ~WorkerPool();

    void run();
    bool runUntil(std::atomic_bool * yield_flag);

    void stop();
    void join();
    void release();

    [[nodiscard]] std::exception_ptr getException() const;
    [[nodiscard]] Metrics getMetrics() const;

private:
    ExecutingPipeline & pipeline;
    const ExecutionOptions & options;
    const size_t max_threads;

    /// CPU slots
    size_t requested_threads;
    SlotAllocationPtr cpu_slots;
    AcquiredSlotPtr single_slot;

    /// Workers
    WorkersCoordinator coordinator;
    DequeWithMemoryTracking<Worker> workers;
    VectorWithMemoryTracking<std::optional<Wyrd::Thread>> threads;
    Wyrd::Mutex spawn_mutex;
    Wyrd::Atomic<size_t> workers_count = 0;

    /// Scheduling state
    GlobalTasks global_tasks;
    AsyncRequests async_requests;
    SpillRequests spill_requests;

    /// First failure
    Wyrd::Atomic<bool> failed = false;
    std::exception_ptr exception;
};

}

}
