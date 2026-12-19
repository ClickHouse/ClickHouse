#include <Processors/Executors/Runtime/V2/Engine/Worker.h>
#include <Processors/Executors/Runtime/V2/Engine/WorkerPool.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/Wyrd/Facade/Enabled.h>
#include <Common/Wyrd/Facade/Futex.h>
#include <Common/Wyrd/Facade/Random.h>
#include <Common/Wyrd/Facade/SpinWait.h>

#include <fmt/format.h>

#include <Interpreters/ProcessList.h>

#include <span>

namespace DB
{

namespace Runtime::V2
{

namespace
{

constexpr size_t steal_rounds = 4;
constexpr size_t max_take_from_global = LocalTasks::capacity / 2;
constexpr double shuffle_probability = 0.125;
constexpr double early_offload_probability = 0.125;
constexpr UInt64 poll_period_ns = 100'000;
constexpr UInt32 max_lifo_pick_sequence = 61;

void injectShuffle(std::span<ExecutingProcessor *> batch)
{
    if constexpr (Wyrd::enabled())
    {
        if (batch.size() < 2 || !Wyrd::randomEvent(shuffle_probability))
            return;

        for (size_t index = batch.size(); index > 1; --index)
            std::swap(batch[index - 1], batch[Wyrd::randomNumberBetween(0, index - 1)]);
    }
}

size_t injectEarlyOffload(size_t room)
{
    if constexpr (Wyrd::enabled())
    {
        if (room == 0 || !Wyrd::randomEvent(early_offload_probability))
            return room;

        return Wyrd::randomNumberBetween(0, room);
    }
    else
    {
        return room;
    }
}

}

Worker::Worker(WorkerPool & pool_, ProcessorsProfiler & profiler_, ProcessorsSpiller & spiller_, size_t worker_id_)
    : pool(pool_)
    , profiler(profiler_)
    , spiller(spiller_)
    , worker_id(worker_id_)
    , runner(pool.pipeline, profiler, spiller, pool.options, worker_id, pool.max_threads)
    , local_tasks(fmt::format("worker[{}].local_tasks", worker_id))
    , poll_timer(poll_period_ns)
{
    Wyrd::setName(park_futex, "worker[{}].park_futex", worker_id);
}

bool Worker::shouldStop(WorkerSlot & slot, std::atomic_bool * yield_flag)
{
    if (slot.shouldStop())
        return true;

    if (pool.coordinator.isStopped())
        return true;

    if (yield_flag && yield_flag->load())
        return true;

    if (pool.options.process_list_element && !pool.options.process_list_element->checkTimeLimitSoft())
    {
        pool.pipeline.cancel(IProcessor::CancelReason::CancelledByTimeout);
        pool.coordinator.stop();
        return true;
    }

    return false;
}

ExecutingProcessor * Worker::pick(WorkerSlot & slot, std::atomic_bool * yield_flag)
{
    while (!shouldStop(slot, yield_flag))
    {
        if (auto * picked = tryPick())
            return picked;

        /// Garbage collection
        if (const auto removed = pool.pipeline.removeFinished(); !removed.empty())
            profiler.reportRemoved(removed);

        /// Polling
        if (pool.async_requests.size() > 0 && pool.coordinator.startPolling())
        {
            size_t fired = 0;
            if (noWorkLeft())
            {
                metrics.polls += 1;
                CPULeaseParkGuard park_guard;
                fired = pool.async_requests.popFired(tmp_buffer);
            }

            pool.coordinator.stopPolling();

            if (fired == 0)
                continue;

            metrics.fired += fired;
            metrics.async_picks += 1;
            return pickFromBatch(std::span(tmp_buffer).first(fired), /*source_not_empty=*/ false);
        }

        /// Parking logic
        {
            UInt32 park_futex_before = park_futex.load();
            if (!pool.coordinator.startParking(worker_id))
                continue;

            if (noWorkLeft())
            {
                metrics.parks += 1;
                CPULeaseParkGuard park_guard;
                Wyrd::futexWaitFetch(park_futex, park_futex_before);
            }

            pool.coordinator.stopParking(worker_id);
        }
    }

    return nullptr;
}

ExecutingProcessor * Worker::tryPick()
{
    pick_sequence += 1;

    if (pool.async_requests.size() > 0 && poll_timer.checkAndRestart())
    {
        metrics.polls += 1;
        if (const size_t fired = pool.async_requests.tryPopFired(tmp_buffer))
        {
            metrics.fired += fired;
            metrics.async_picks += 1;
            return pickFromBatch(std::span(tmp_buffer).first(fired), /*source_not_empty=*/ false);
        }
    }

    if (pool.spill_requests.hasSpillable())
    {
        if (const size_t taken = pool.spill_requests.takeSpillable(tmp_buffer))
            return pickFromBatch(std::span(tmp_buffer).first(taken), pool.spill_requests.hasSpillable());
    }

    if (pick_sequence >= max_lifo_pick_sequence)
    {
        pick_sequence = 0;
        metrics.fifo_picks += 1;
        if (auto * picked = takeFifo())
            return picked;
    }
    else
    {
        metrics.lifo_picks += 1;
        if (auto * picked = takeLifo())
            return picked;
    }

    if (pool.coordinator.startStealing())
    {
        const size_t count = trySteal(steal_rounds);
        pool.coordinator.stopStealing();
        metrics.steal_picks += count > 0;
        metrics.steal_misses += count == 0;
        return count > 0 ? pickFromBatch(std::span(tmp_buffer).first(count), true) : nullptr;
    }

    return nullptr;
}

ExecutingProcessor * Worker::takeLifo()
{
    if (auto * picked = local_tasks.pop())
    {
        metrics.local_picks += 1;
        return picked;
    }

    if (const size_t count = pool.global_tasks.popMany(std::span(tmp_buffer).first(max_take_from_global), pool.coordinator.registeredWorkers()))
    {
        metrics.global_picks += 1;
        return pickFromBatch(std::span(tmp_buffer).first(count), pool.global_tasks.size() > 0);
    }

    return nullptr;
}

ExecutingProcessor * Worker::takeFifo()
{
    if (pool.global_tasks.popMany(std::span(tmp_buffer).first(1), pool.coordinator.registeredWorkers()) > 0)
    {
        metrics.global_picks += 1;
        return tmp_buffer.front();
    }

    if (local_tasks.steal(std::span(tmp_buffer).first(1)) > 0)
    {
        metrics.local_picks += 1;
        return tmp_buffer.front();
    }

    return nullptr;
}

ExecutingProcessor * Worker::pickFromBatch(std::span<ExecutingProcessor *> batch, bool source_not_empty)
{
    injectShuffle(batch);
    pushMany(batch.first(batch.size() - 1));
    if (batch.size() > 1 || source_not_empty)
        wakeWorker();
    return batch.back();
}

size_t Worker::trySteal(size_t rounds)
{
    const size_t workers = pool.workers.size();
    for (size_t round = 0; round < rounds; ++round)
    {
        const size_t start = Wyrd::randomNumber() % workers;
        for (size_t offset = 0; offset < workers; ++offset)
        {
            Worker & other = pool.workers[(start + offset) % workers];
            if (&other == this)
                continue;

            const UInt32 count = other.steal(tmp_buffer);
            if (count == 0)
                continue;

            metrics.stolen_records += count;
            return count;
        }
    }

    return 0;
}

bool Worker::noWorkLeft() const
{
    if (pool.spill_requests.hasSpillable())
        return false;

    if (pool.global_tasks.size() > 0)
        return false;

    for (const Worker & other : pool.workers)
        if (&other != this && other.local_tasks.size() > 0)
            return false;

    return true;
}

void Worker::pushMany(std::span<ExecutingProcessor * const> many)
{
    const size_t room = std::min<size_t>(many.size(), local_tasks.freeSlots());
    const size_t kept = injectEarlyOffload(room);
    metrics.offloads += many.size() - kept;
    pool.global_tasks.pushMany(many.first(many.size() - kept));
    local_tasks.pushMany(many.last(kept));
}

void Worker::wakeWorker()
{
    switch (pool.wakeWorker())
    {
        case WakeOutcome::Skipped:
            metrics.wake_skips += 1;
            spawn_is_pending = false;
            return;
        case WakeOutcome::Woken:
            metrics.wakes += 1;
            spawn_is_pending = false;
            return;
        case WakeOutcome::Spawned:
            metrics.spawns += 1;
            spawn_is_pending = false;
            return;
        case WakeOutcome::NoSlot:
            metrics.no_op_wakes += 1;
            spawn_is_pending = true;
            return;
        case WakeOutcome::AllBusy:
            metrics.no_op_wakes += 1;
            spawn_is_pending = false;
            return;
    }
}

void Worker::execute(ExecutingProcessor & executing)
{
    runner.run(executing);

    const auto & runnable = runner.getRunnable();
    pushMany(runnable);

    const auto & poll_requests = runner.getPollRequests();
    pool.async_requests.pushMany(poll_requests);

    const auto & finished_processors = runner.getFinishedProcessors();
    spiller.unregisterProcessors(finished_processors);
    pool.pipeline.recordAsFinished(finished_processors);

    if (runnable.size() > 1 || spawn_is_pending)
        wakeWorker();
}

void Worker::run(WorkerSlot & slot, std::atomic_bool * yield_flag)
{
    while (auto * picked = pick(slot, yield_flag))
        execute(*picked);

    handOver();
}

UInt32 Worker::steal(std::span<ExecutingProcessor *> out)
{
    return local_tasks.steal(out);
}

void Worker::handOver()
{
    size_t moved = 0;
    while (local_tasks.size() > 0)
    {
        if (const size_t count = local_tasks.steal(tmp_buffer))
        {
            pool.global_tasks.pushMany(std::span(tmp_buffer).first(count));
            moved += count;
        }
    }

    if (moved > 0)
        wakeWorker();
}

void Worker::wake()
{
    park_futex.fetch_add(1);
    Wyrd::futexWakeOne(park_futex);
}

const Metrics & Worker::getMetrics() const
{
    return metrics;
}

}

}
