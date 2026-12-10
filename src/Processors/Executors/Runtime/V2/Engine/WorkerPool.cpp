#include <Processors/Executors/Runtime/V2/Engine/WorkerPool.h>
#include <Common/ConcurrencyControl.h>
#include <Common/CurrentThread.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/Wyrd/Facade/Invariants.h>
#include <Common/setThreadName.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/allocateCPUSlots.h>

#include <algorithm>

namespace DB
{

namespace Runtime::V2
{

SlotAllocationPtr WorkerPool::allocateCPU(bool concurrency_control, bool lazy_allocation)
{
    if (!concurrency_control)
        return std::make_shared<GrantedAllocation>(max_threads);

    return allocateCPUSlots(
        max_threads,
        lazy_allocation,
        /*blocking=*/ true,
        CPUSlotPreemptionCallbacks
        {
            .on_preempt = [this](size_t slot_id) { preempt(slot_id); },
            .on_resume = [this](size_t slot_id) { resume(slot_id); },
        });
}

void WorkerPool::initializeExecution()
{
    auto roots = pipeline.sinks();
    for (auto * root : roots)
        root->status.store(ExecutingProcessor::Status::Prepare);
    global_tasks.pushMany(roots);
}

void WorkerPool::runSlot(AcquiredSlotPtr slot, std::atomic_bool * yield_flag)
{
    const size_t worker_id = slot->slot_id;
    ISlotLease * const outer_lease = getCurrentCPUSlot();

    coordinator.enter(worker_id);
    try
    {
        if (auto * lease = dynamic_cast<ISlotLease *>(slot.get()))
            setCurrentCPUSlot(lease);

        WorkerSlot worker_slot(slot, options.memory_reservation, options.memory_tracker);
        workers[worker_id].run(worker_slot, yield_flag);
    }
    catch (...)
    {
        fail(std::current_exception());
    }
    setCurrentCPUSlot(outer_lease);
    coordinator.leave(worker_id);
}

void WorkerPool::spawn(AcquiredSlotPtr slot)
{
    auto & thread = threads[slot->slot_id];
    if (thread)
    {
        thread->join();
        thread.reset();
    }

    workers_count.fetch_add(1);
    try
    {
        thread.emplace([this, my_slot = std::move(slot), thread_group = CurrentThread::getGroup()]
        {
            ThreadGroupSwitcher switcher(thread_group, ThreadName::QUERY_ASYNC_EXECUTOR);
            runSlot(my_slot, nullptr);
            workers_count.fetch_sub(1);
        });
    }
    catch (...)
    {
        workers_count.fetch_sub(1);
        throw;
    }
}

void WorkerPool::spawnPoller()
{
    if (poller_spawned.load())
        return;

    if (poller_spawned.exchange(true))
        return;

    poller_thread.emplace([this, thread_group = CurrentThread::getGroup()]
    {
        ThreadGroupSwitcher switcher(thread_group, ThreadName::QUERY_ASYNC_EXECUTOR);
        poller.run();
    });
}

size_t WorkerPool::grow(size_t threads_needed)
{
    if (max_threads == 1 || threads_needed == 0 || workers_count.load() >= max_threads)
        return 0;

    std::lock_guard lock(spawn_mutex);
    if (coordinator.isStopped())
        return 0;

    const size_t target = std::min(max_threads, workers_count.load() + threads_needed);
    if (requested_threads < target)
    {
        requested_threads = target;
        cpu_slots->setMax(requested_threads);
    }

    size_t spawned = 0;
    while (workers_count.load() < target)
    {
        auto slot = cpu_slots->tryAcquire();
        if (!slot)
            break;

        spawn(std::move(slot));
        ++spawned;
    }

    return spawned;
}

void WorkerPool::preempt(size_t worker_id)
{
    workers[worker_id].handOver();
    coordinator.leave(worker_id);
}

void WorkerPool::resume(size_t worker_id)
{
    coordinator.enter(worker_id);
}

void WorkerPool::fail(std::exception_ptr exception_)
{
    if (failed.exchange(true))
        return;

    exception = std::move(exception_);
    if (options.exception_callback)
        options.exception_callback();

    pipeline.cancel(IProcessor::CancelReason::Exception);
    coordinator.stop();
}

WakeOutcome WorkerPool::wakeWorker()
{
    if (coordinator.hasStealer())
        return WakeOutcome::Skipped;

    if (coordinator.hasSleepers())
        if (coordinator.wakeOne())
            return WakeOutcome::Woken;

    if (grow(1) > 0)
        return WakeOutcome::Spawned;

    return workers_count.load() < max_threads ? WakeOutcome::NoSlot : WakeOutcome::AllBusy;
}

WorkerPool::WorkerPool(
    ExecutingPipeline & pipeline_,
    ProcessorsProfiler & profiler_,
    ProcessorsSpiller & spiller_,
    const ExecutionOptions & options_,
    size_t max_threads_,
    bool concurrency_control)
    : pipeline(pipeline_)
    , options(options_)
    , max_threads(max_threads_)
    , coordinator(*this, max_threads)
    , global_tasks(pipeline.size())
    , poller(*this)
    , requested_threads(concurrency_control && ConcurrencyControl::instance().getLazyAllocation() ? 1 : max_threads)
    , cpu_slots(allocateCPU(concurrency_control, /*lazy_allocation=*/ requested_threads < max_threads))
    , threads(max_threads)
{
    Wyrd::setName(spawn_mutex, "pool.spawn_mutex");
    Wyrd::setName(workers_count, "pool.workers_count");
    Wyrd::setName(failed, "pool.failed");
    Wyrd::setName(poller_spawned, "pool.poller_spawned");

    for (size_t worker_id = 0; worker_id < max_threads; ++worker_id)
        workers.emplace_back(*this, profiler_, spiller_, worker_id);
}

WorkerPool::~WorkerPool()
{
    Wyrd::verify(std::ranges::none_of(threads, [](const auto & thread) { return thread.has_value(); }), "The pool is destroyed with worker threads still alive");
    Wyrd::verify(!poller_thread.has_value(), "The pool is destroyed with the poller's thread still alive");
}

void WorkerPool::run()
{
    auto slot = cpu_slots->acquire();
    workers_count.fetch_add(1);

    try
    {
        initializeExecution();
        if (const size_t initial_tasks = global_tasks.size(); initial_tasks > 1)
            grow(initial_tasks - 1);
    }
    catch (...)
    {
        fail(std::current_exception());
    }

    /// TODO: Find out how to normalize stacks in flamegraph.
    runSlot(std::move(slot), nullptr);
    workers_count.fetch_sub(1);
}

bool WorkerPool::runUntil(std::atomic_bool * yield_flag)
{
    if (max_threads != 1)
        Wyrd::abort("Step by step execution needs a pool of one thread, got {}", max_threads);

    if (!single_slot)
    {
        initializeExecution();
        single_slot = cpu_slots->acquire();
    }

    workers_count.fetch_add(1);
    runSlot(single_slot, yield_flag);
    workers_count.fetch_sub(1);

    return !coordinator.isStopped();
}

void WorkerPool::stop()
{
    coordinator.stop();
}

void WorkerPool::join()
{
    {
        std::lock_guard lock(spawn_mutex);
        cpu_slots->free();
    }

    for (auto & thread : threads)
    {
        if (!thread)
            continue;
        thread->join();
        thread.reset();
    }

    if (poller_thread)
    {
        poller_thread->join();
        poller_thread.reset();
    }
}

void WorkerPool::finish()
{
    single_slot.reset();
    cpu_slots.reset();
}

std::exception_ptr WorkerPool::getException() const
{
    return exception;
}

PoolMetrics WorkerPool::getMetrics() const
{
    PoolMetrics merged;
    for (const Worker & worker : workers)
        addCounters(merged, worker.getMetrics());
    addCounters(merged, poller.getMetrics());
    return merged;
}

}

}
