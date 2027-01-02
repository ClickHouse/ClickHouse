#pragma once

#include <Common/CurrentMetrics.h>
#include <Common/ISlotControl.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadPool.h>
#include <Common/UniqueLock.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/setThreadName.h>
#include <Interpreters/allocateCPUSlots.h>
#include <base/defines.h>
#include <base/scope_guard.h>

#include <boost/noncopyable.hpp>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <exception>
#include <mutex>

namespace DB
{

/// The CPU slot that the current thread runs on. It is created and destroyed on that thread:
/// a CPU lease charges the workload with the CPU time that the thread has spent in between.
/// While the thread waits for a read (e.g. from object storage), `CPULeaseParkGuard` gives the slot to other threads.
struct CPUSlotHolder : boost::noncopyable
{
    CPUSlotHolder(AcquiredSlotPtr slot_, bool preemptible)
        : slot(std::move(slot_))
        , previous_lease(getCurrentCPUSlot())
    {
        if (auto * lease = dynamic_cast<ISlotLease *>(slot.get()))
        {
            lease->startConsumption();
            setCurrentCPUSlot(lease);
            if (preemptible)
                renewable_lease = lease;
        }
    }

    ~CPUSlotHolder() { setCurrentCPUSlot(previous_lease); }

    /// Reports the CPU time spent to the workload scheduler, which can preempt the thread in return.
    /// Returns false if it did: the slot is lost, and the thread has to stop.
    bool renew()
    {
        if (!renewable_lease)
            return true;

        /// Once a millisecond at most, like `PipelineExecutor`: `ISlotLease::renew` makes a system call.
        const UInt64 now_ns = clock_gettime_ns();
        if (now_ns - last_renew_ns < 1'000'000)
            return true;
        last_renew_ns = now_ns;
        return renewable_lease->renew();
    }

    AcquiredSlotPtr slot;
    ISlotLease * previous_lease;
    ISlotLease * renewable_lease = nullptr;
    UInt64 last_renew_ns = 0;
};

/// Calls `process_item(item_index)` for the items [0, num_items), until one of the calls returns false or throws.
/// The items are taken in order by the calling thread and by up to `num_threads - 1` threads of a pool, named `thread_name`.
///
/// With `use_concurrency_control` every thread that takes items runs on a CPU slot (see `allocateCPUSlots`), but none waits for one:
/// - The calling thread always runs: it gets a slot at once and never renews it. Otherwise it could wait forever for
///   the slot that it holds itself as a thread of `PipelineExecutor` (`mergeTreeAnalyzeIndexes`), and `KILL QUERY`
///   does not interrupt such a wait. In return, the workload is not charged with its CPU time.
/// - A pool thread is started for each slot granted along the way, and stops once it is preempted.
template <typename ProcessItem>
void processInParallelOnCPUSlots(
    size_t num_items,
    size_t num_threads,
    bool use_concurrency_control,
    ThreadName thread_name,
    CurrentMetrics::Metric threads_metric,
    CurrentMetrics::Metric threads_active_metric,
    CurrentMetrics::Metric threads_scheduled_metric,
    const ProcessItem & process_item)
{
    if (num_threads <= 1)
    {
        for (size_t item_index = 0; item_index < num_items; ++item_index)
        {
            if (!process_item(item_index))
                return;
        }
        return;
    }

    SlotAllocationPtr cpu_slots = use_concurrency_control
        ? allocateCPUSlots(num_threads, /*lazy_allocation=*/ false, /*blocking=*/ false)
        : std::make_shared<GrantedAllocation>(num_threads);

    AcquiredSlotPtr calling_thread_slot = cpu_slots->acquire();
    /// The workload scheduler grants even free slots asynchronously and without a notification. Only its slots are leases.
    const bool wait_for_slots = dynamic_cast<ISlotLease *>(calling_thread_slot.get()) != nullptr;

    std::atomic<size_t> next_item_index = 0;
    std::atomic<bool> stopped = false;

    auto has_items = [&]
    {
        return next_item_index.load(std::memory_order_relaxed) < num_items && !stopped.load(std::memory_order_relaxed);
    };

    /// Returns false if no item is left or the processing is stopped.
    auto process_next_item = [&]
    {
        if (stopped.load(std::memory_order_relaxed))
            return false;

        const size_t item_index = next_item_index.fetch_add(1, std::memory_order_relaxed);
        if (item_index >= num_items)
            return false;

        try
        {
            if (!process_item(item_index))
                stopped.store(true, std::memory_order_relaxed);
        }
        catch (...)
        {
            stopped.store(true, std::memory_order_relaxed);
            throw;
        }
        return true;
    };

    /// The waiting thread is not joined: it may use the variables of this function only under `mutex`, while not `finished`.
    struct SlotWaiter
    {
        std::mutex mutex;
        std::condition_variable finished_cv;
        bool finished TSA_GUARDED_BY(mutex) = false;
    };
    auto waiter = makeServerOwned<SlotWaiter>();
    std::exception_ptr waiter_exception;
    const ThreadGroupPtr thread_group = getCurrentThreadGroup();
    const auto component_name = Coordination::getCurrentComponent();

    /// Declared after everything its jobs use: its destructor joins them.
    ThreadPool pool(threads_metric, threads_active_metric, threads_scheduled_metric, num_threads - 1);

    /// If the calling thread throws, stop the jobs before the pool joins them.
    SCOPE_EXIT({ stopped.store(true, std::memory_order_relaxed); });

    auto start_thread = [&](AcquiredSlotPtr granted_slot)
    {
        pool.scheduleOrThrowOnError(
            attachedJob(thread_name, [&process_next_item, slot = std::move(granted_slot), component_name] mutable
            {
                /// ThreadGroupSwitcher does not carry the Keeper component, so propagate it
                /// explicitly: a job may read from a Keeper-backed disk.
                auto local_component_guard = Coordination::setCurrentComponent(component_name);
                CPUSlotHolder slot_holder(std::move(slot), /*preemptible=*/ true);
                while (process_next_item() && slot_holder.renew())
                    ;
            }));
    };

    /// Starts a thread for each granted slot, but only while items are left: a thread that finds no item
    /// releases its slot, which is granted here again, and so on without an end.
    /// Needs `waiter->mutex`: only one of two concurrent `schedule` calls gets the exception of a job that stopped the pool.
    auto start_threads = [&]
    {
        while (has_items())
        {
            auto granted_slot = cpu_slots->tryAcquire();
            if (!granted_slot)
                break;
            start_thread(std::move(granted_slot));
        }
    };

    auto wait_for_slots_and_start_threads = [&, waiter]
    {
        /// An overloaded server has such a thread for every query, so it looks less often while no slot is granted.
        std::chrono::milliseconds pause{1};
        UniqueLock lock(waiter->mutex);
        while (!waiter->finished && has_items())
        {
            try
            {
                if (auto granted_slot = cpu_slots->tryAcquire())
                {
                    pause = std::chrono::milliseconds(1);
                    ThreadGroupSwitcher switcher(thread_group, thread_name);
                    start_thread(std::move(granted_slot));
                    start_threads();
                }
            }
            catch (...)
            {
                waiter_exception = std::current_exception();
                stopped.store(true, std::memory_order_relaxed);
                return;
            }
            waiter->finished_cv.wait_for(lock.getUnderlyingLock(), pause);
            pause = std::min(pause * 2, std::chrono::milliseconds(8));
        }
    };

    {
        /// Main thread cannot be preemptible, since we need at least one thread which will do the job and check for cancellation
        CPUSlotHolder slot_holder(std::move(calling_thread_slot), /*preemptible=*/ false);

        SCOPE_EXIT({
            {
                std::lock_guard lock(waiter->mutex);
                waiter->finished = true;
            }
            waiter->finished_cv.notify_one();
        });

        if (wait_for_slots)
        {
            /// The thread frees its job when it is not attached to the query.
            ServerOwnedMemoryScope server_owned;
            ThreadFromGlobalPool(NamedJob{thread_name, wait_for_slots_and_start_threads}).detach();
        }

        /// Slots are granted at any time, also after a pool thread has been preempted, so check for them before every item.
        do
        {
            std::lock_guard lock(waiter->mutex);
            start_threads();
        } while (process_next_item());
    }

    if (waiter_exception)
        std::rethrow_exception(waiter_exception);
    pool.wait();
}

}
