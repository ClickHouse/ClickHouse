#pragma once

#include <Processors/Executors/Runtime/V2/Pipeline/ProcessorRunner.h>
#include <Processors/Executors/Runtime/V2/Engine/Metrics.h>
#include <Processors/Executors/Runtime/V2/Engine/PeriodicTimer.h>
#include <Processors/Executors/Runtime/V2/Engine/TaskSources/LocalTasks.h>
#include <Processors/Executors/Runtime/V2/Engine/WorkerSlot.h>
#include <Common/Wyrd/Facade/Atomic.h>

#include <array>
#include <atomic>
#include <span>

namespace DB
{

namespace Runtime::V2
{

class WorkerPool;

/// Executes processors one step at a time: looks for a processor that is ready and runs its step.
class Worker
{
    /// Search.
    bool shouldStop(WorkerSlot & slot, std::atomic_bool * yield_flag);
    ExecutingProcessor * pick(WorkerSlot & slot, std::atomic_bool * yield_flag);
    ExecutingProcessor * tryPick();
    ExecutingProcessor * takeLifo();
    ExecutingProcessor * takeFifo();
    ExecutingProcessor * pickFromBatch(std::span<ExecutingProcessor *> batch, bool source_not_empty);
    size_t trySteal(size_t rounds);
    [[nodiscard]] bool noWorkLeft() const;

    /// Population.
    void pushMany(std::span<ExecutingProcessor * const> many);
    void wakeWorker();
    void execute(ExecutingProcessor & executing);

public:
    Worker(WorkerPool & pool_, ProcessorsProfiler & profiler_, ProcessorsSpiller & spiller_, size_t worker_id_);

    void run(WorkerSlot & slot, std::atomic_bool * yield_flag);
    [[nodiscard]] const Metrics & getMetrics() const;

    UInt32 steal(std::span<ExecutingProcessor *> out);
    void handOver();
    void wake();

private:
    WorkerPool & pool;
    ProcessorsProfiler & profiler;
    ProcessorsSpiller & spiller;
    const size_t worker_id;

    ProcessorRunner runner;
    LocalTasks local_tasks;
    std::array<ExecutingProcessor *, LocalTasks::capacity> tmp_buffer{};
    Metrics metrics;

    Wyrd::Atomic<UInt32> park_futex = 0;
    bool spawn_is_pending = false;
    UInt32 pick_sequence = 0;
    PeriodicTimer poll_timer;
};

}

}
