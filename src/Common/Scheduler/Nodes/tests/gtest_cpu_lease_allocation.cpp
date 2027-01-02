#include <gtest/gtest.h>

#include <Common/Scheduler/CPULeaseAllocation.h>
#include <Common/Scheduler/Nodes/TimeShared/RequestQueue.h>
#include <Common/Scheduler/Nodes/TimeShared/SemaphoreConstraint.h>
#include <Common/Scheduler/Nodes/TimeShared/TimeSharedScheduler.h>
#include <Common/CurrentMetrics.h>
#include <Common/setThreadName.h>
#include <Common/tests/gtest_fail_allocations.h>
#include <base/scope_guard.h>

#include <atomic>
#include <chrono>
#include <future>
#include <thread>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int RESOURCE_ACCESS_DENIED;
}

namespace CurrentMetrics
{
    extern const Metric ConcurrencyControlPreempted;
}

namespace
{

void burnCPU(ResourceCost cpu_ns)
{
    UInt64 start = clock_gettime_ns(CLOCK_THREAD_CPUTIME_ID);
    while (clock_gettime_ns(CLOCK_THREAD_CPUTIME_ID) - start < static_cast<UInt64>(cpu_ns))
    {
    }
}

/// Checks that the scheduler thread still processes events
bool schedulerIsAlive(TimeSharedScheduler & scheduler)
{
    auto processed = std::make_shared<std::promise<void>>();
    auto future = processed->get_future();
    scheduler.event_queue.enqueue([processed] { processed->set_value(); });
    return future.wait_for(std::chrono::seconds(30)) == std::future_status::ready;
}

/// Waits until `predicate` holds, or gives up after a while, so a broken invariant fails the test instead of hanging it
template <typename Predicate>
bool waitUntil(Predicate predicate)
{
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30);
    while (!predicate())
    {
        if (std::chrono::steady_clock::now() > deadline)
            return false;
        std::this_thread::yield();
    }
    return true;
}

}

/// Only worker threads compete for slots (like `CREATE RESOURCE cpu (WORKER THREAD)`), so the master request
/// is free and finishing it returns no slot. A single report that covers several quanta finishes only the master
/// request, and the master thread is preempted while its worker request is fully consumed and holds the only slot.
/// The next worker request needs that slot, so the query must give it back on preemption, or it waits for itself.
TEST(SchedulerCPULeaseAllocation, FullPreemptionReturnsConsumedSlots)
{
    TimeSharedScheduler scheduler;
    auto semaphore = std::make_shared<SemaphoreConstraint>(scheduler.event_queue, SchedulerNodeInfo{}, /*max_requests=*/ 1);
    auto queue = std::make_shared<RequestQueue>(scheduler.event_queue, SchedulerNodeInfo{});
    queue->basename = "queue";
    semaphore->attachChild(queue);
    scheduler.attachChild(semaphore);
    scheduler.start(ThreadName::TEST_SCHEDULER);

    constexpr ResourceCost quantum_ns = 10'000'000;
    CPULeaseSettings settings;
    settings.quantum_ns = quantum_ns;
    settings.report_ns = quantum_ns / 10;
    ResourceLink worker_link;
    worker_link.queue = queue.get();
    auto allocation = std::make_shared<CPULeaseAllocation>(/*max_threads=*/ 3, ResourceLink{}, worker_link, settings);

    // The free master request is granted immediately, the first worker request takes the only slot,
    // and the second one waits in the queue.
    while (semaphore->getInflights().first != 1 || queue->getQueueLengthAndCost().first != 1)
        std::this_thread::yield();

    auto master = std::async(std::launch::async, [&]
    {
        auto slot = allocation->acquire();
        auto * lease = dynamic_cast<ISlotLease *>(slot.get());
        lease->startConsumption();
        burnCPU(4 * quantum_ns); // One processor step that consumes more than all three requests
        return lease->renew();
    });

    bool resumed = master.wait_for(std::chrono::seconds(30)) == std::future_status::ready;
    if (!resumed)
        allocation->free(); // Wakes the master thread, so the test fails instead of hanging
    EXPECT_TRUE(resumed) << "the preempted master thread waits for a slot that its own query holds";
    EXPECT_EQ(master.get(), resumed);

    allocation->free();
    scheduler.stop();
}

/// Master and worker slots are requested from different queues, and the worker queue is purged (as if its workload got a child).
/// Granting the master slot in the scheduler thread fails to enqueue the next (worker) request.
/// The allocation must fail and the scheduler thread must keep running.
TEST(SchedulerCPULeaseAllocation, GrantFailsAllocationIfNextQueueIsPurged)
{
    TimeSharedScheduler scheduler;
    auto master_queue = std::make_shared<RequestQueue>(scheduler.event_queue, SchedulerNodeInfo{});
    master_queue->basename = "master";
    scheduler.attachChild(master_queue);
    RequestQueue worker_queue(scheduler.event_queue, SchedulerNodeInfo{});
    worker_queue.purgeQueue();
    scheduler.start(ThreadName::TEST_SCHEDULER);

    ResourceLink master_link;
    master_link.queue = master_queue.get();
    ResourceLink worker_link;
    worker_link.queue = &worker_queue;
    auto allocation = std::make_shared<CPULeaseAllocation>(/*max_threads=*/ 2, master_link, worker_link, CPULeaseSettings{});

    bool failed = false;
    for (auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(30); !failed && std::chrono::steady_clock::now() < deadline;)
    {
        try
        {
            EXPECT_EQ(allocation->tryAcquire(), nullptr);
            std::this_thread::yield();
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::RESOURCE_ACCESS_DENIED);
            failed = true;
        }
    }
    EXPECT_TRUE(failed);
    EXPECT_TRUE(schedulerIsAlive(scheduler));

    allocation->free();
    scheduler.stop();
}

/// Master and worker threads share one resource, which is the mode with parking. The worker parks and gives its
/// slot back, another query takes it, and the master runs out of its quantum and is preempted. The next grant
/// brings the query back to one allocated slot, held by the parked worker but unused. It must resume the master.
TEST(SchedulerCPULeaseAllocation, GrantResumesPreemptedThreadWhileOtherIsParked)
{
    TimeSharedScheduler scheduler;
    auto semaphore = std::make_shared<SemaphoreConstraint>(scheduler.event_queue, SchedulerNodeInfo{}, /*max_requests=*/ 2);
    auto queue = std::make_shared<RequestQueue>(scheduler.event_queue, SchedulerNodeInfo{});
    queue->basename = "queue";
    semaphore->attachChild(queue);
    scheduler.attachChild(semaphore);
    scheduler.start(ThreadName::TEST_SCHEDULER);

    constexpr ResourceCost quantum_ns = 10'000'000;
    CPULeaseSettings settings;
    settings.quantum_ns = quantum_ns;
    settings.report_ns = quantum_ns / 10;
    settings.parking_enabled = true;
    ResourceLink link;
    link.queue = queue.get();
    auto allocation = std::make_shared<CPULeaseAllocation>(/*max_threads=*/ 2, link, link, settings);

    // Both requests of the query are granted
    while (semaphore->getInflights().first != 2)
        std::this_thread::yield();
    auto master_slot = allocation->acquire();
    auto worker_slot = allocation->acquire();
    auto * master = dynamic_cast<ISlotLease *>(master_slot.get());
    auto * worker = dynamic_cast<ISlotLease *>(worker_slot.get());
    ASSERT_EQ(master->slot_id, 0u);
    ASSERT_EQ(worker->slot_id, 1u);

    // The worker parks and gives one slot back
    ASSERT_TRUE(worker->park());
    while (semaphore->getInflights().first != 1)
        std::this_thread::yield();

    // Another query takes the free slot and waits for one more, so the next request of the first query waits behind it
    auto other = std::make_shared<CPULeaseAllocation>(/*max_threads=*/ 2, link, link, settings);
    while (semaphore->getInflights().first != 2 || queue->getQueueLengthAndCost().first != 1)
        std::this_thread::yield();

    const auto preempted_before = CurrentMetrics::get(CurrentMetrics::ConcurrencyControlPreempted);
    std::atomic_bool other_freed = false;
    auto master_thread = std::async(std::launch::async, [&]
    {
        master->startConsumption();
        bool renewed = true;
        while (renewed && !other_freed)
        {
            burnCPU(settings.report_ns);
            renewed = master->renew(); // Blocks once the master is preempted
        }
        master_slot.reset(); // The last report reads the CPU clock of the thread that releases the lease
        return renewed;
    });

    // The master consumes its last quantum, waits for the next one and is preempted
    while (CurrentMetrics::get(CurrentMetrics::ConcurrencyControlPreempted) == preempted_before)
        std::this_thread::yield();

    // The other query frees the slots, so the waiting request is granted
    other_freed = true;
    other->free();

    bool resumed = master_thread.wait_for(std::chrono::seconds(30)) == std::future_status::ready;
    if (!resumed)
        allocation->free(); // Wakes the master thread, so the test fails instead of hanging
    EXPECT_TRUE(resumed) << "the preempted master thread is not resumed while the only allocated slot belongs to a parked thread";
    EXPECT_EQ(master_thread.get(), resumed);

    worker->unpark();
    worker_slot.reset();
    allocation->free();
    scheduler.stop();
}

/// Master and worker threads share one resource, which is the mode with parking. A parked thread uses no CPU, so
/// parking gives its slot back to the scheduler at once. No thread consumes CPU here, so nothing else frees the slot.
TEST(SchedulerCPULeaseAllocation, ParkGivesSlotBackToScheduler)
{
    TimeSharedScheduler scheduler;
    auto semaphore = std::make_shared<SemaphoreConstraint>(scheduler.event_queue, SchedulerNodeInfo{}, /*max_requests=*/ 2);
    auto queue = std::make_shared<RequestQueue>(scheduler.event_queue, SchedulerNodeInfo{});
    queue->basename = "queue";
    semaphore->attachChild(queue);
    scheduler.attachChild(semaphore);
    scheduler.start(ThreadName::TEST_SCHEDULER);

    CPULeaseSettings settings;
    settings.parking_enabled = true;
    ResourceLink link;
    link.queue = queue.get();
    auto allocation = std::make_shared<CPULeaseAllocation>(/*max_threads=*/ 2, link, link, settings);

    // Both requests of the query are granted
    while (semaphore->getInflights().first != 2)
        std::this_thread::yield();
    auto master_slot = allocation->acquire();
    auto worker_slot = allocation->acquire();
    auto * worker = dynamic_cast<ISlotLease *>(worker_slot.get());

    // Another query waits for a slot
    auto other = std::make_shared<CPULeaseAllocation>(/*max_threads=*/ 1, link, link, settings);
    while (queue->getQueueLengthAndCost().first != 1)
        std::this_thread::yield();

    ASSERT_TRUE(worker->park());
    EXPECT_TRUE(waitUntil([&] { return queue->getQueueLengthAndCost().first == 0 && semaphore->getInflights().first == 2; }))
        << "the slot of the parked thread is not given back to the scheduler";

    worker->unpark();
    master_slot.reset();
    worker_slot.reset();
    other->free();
    allocation->free();
    scheduler.stop();
}

/// Master and worker threads share one resource, which is the mode with parking. The worker parks and unparks many
/// times without consuming CPU: each park gives a slot back, each unpark asks for one again. The query must still give a
/// slot to another query after about one quantum of CPU, not after a quantum per park. Then a park cancels the pending
/// renewal, and the cancelled request must not count as CPU time granted to the query.
TEST(SchedulerCPULeaseAllocation, ParkingDoesNotExtendSlotLease)
{
    TimeSharedScheduler scheduler;
    auto semaphore = std::make_shared<SemaphoreConstraint>(scheduler.event_queue, SchedulerNodeInfo{}, /*max_requests=*/ 2);
    auto queue = std::make_shared<RequestQueue>(scheduler.event_queue, SchedulerNodeInfo{});
    queue->basename = "queue";
    semaphore->attachChild(queue);
    scheduler.attachChild(semaphore);
    scheduler.start(ThreadName::TEST_SCHEDULER);

    constexpr ResourceCost quantum_ns = 10'000'000;
    CPULeaseSettings settings;
    settings.quantum_ns = quantum_ns;
    settings.report_ns = quantum_ns / 10;
    settings.parking_enabled = true;
    ResourceLink link;
    link.queue = queue.get();
    auto allocation = std::make_shared<CPULeaseAllocation>(/*max_threads=*/ 2, link, link, settings);

    // Both requests of the query are granted
    while (semaphore->getInflights().first != 2)
        std::this_thread::yield();
    auto master_slot = allocation->acquire();
    auto worker_slot = allocation->acquire();
    auto * master = dynamic_cast<ISlotLease *>(master_slot.get());
    auto * worker = dynamic_cast<ISlotLease *>(worker_slot.get());

    const UInt64 requests_before = queue->dequeued_requests;
    const ResourceCost cost_before = queue->dequeued_cost;
    for (size_t i = 0; i < 20; ++i)
    {
        ASSERT_TRUE(worker->park());
        worker->unpark();
        ASSERT_TRUE(waitUntil([&] { return !allocation->isRequesting(); }));
    }
    // Nothing was consumed, so the unparks reuse the budget instead of asking for a quantum each
    EXPECT_EQ(queue->dequeued_requests - requests_before, 20u);
    EXPECT_LT(queue->dequeued_cost - cost_before, quantum_ns) << "each unpark asks for a new quantum";

    // Another query waits for a slot, while the master consumes CPU
    auto other = std::make_shared<CPULeaseAllocation>(/*max_threads=*/ 1, link, link, settings);
    ASSERT_TRUE(waitUntil([&] { return queue->getQueueLengthAndCost().first == 1; }));
    std::promise<ResourceCost> master_burned;
    std::atomic<bool> release_master = false;
    auto master_thread = std::async(std::launch::async, [&]
    {
        master->startConsumption();
        ResourceCost burned_ns = 0;
        while (other->isRequesting() && burned_ns < 15 * quantum_ns)
        {
            burnCPU(settings.report_ns);
            burned_ns += settings.report_ns;
            master->renew();
        }
        master_burned.set_value(burned_ns);
        release_master.wait(false);
        master_slot.reset(); // The last report reads the CPU clock of the thread that releases the lease
    });
    SCOPE_EXIT({
        release_master = true;
        release_master.notify_one();
    });
    auto burned = master_burned.get_future();
    bool finished = burned.wait_for(std::chrono::seconds(30)) == std::future_status::ready;
    if (!finished)
        allocation->free(); // Wakes the master thread, so the test fails instead of hanging
    ASSERT_TRUE(finished);
    EXPECT_LT(burned.get(), 5 * quantum_ns) << "the query keeps its slot for a quantum per park";

    // The renewal of the master waits behind the other query. A park cancels it, the unpark asks for the same CPU time.
    // The master still holds its lease: with every thread parked, the park would also give back the query's slot.
    const auto [queued, queued_cost] = queue->getQueueLengthAndCost();
    EXPECT_EQ(queued, 1u);
    ASSERT_TRUE(worker->park());
    worker->unpark();
    EXPECT_EQ(queue->getQueueLengthAndCost().second, queued_cost) << "the cancelled request is counted as granted CPU time";

    release_master = true;
    release_master.notify_one();
    master_thread.wait();
    worker_slot.reset();
    other->free();
    allocation->free();
    scheduler.stop();
}

/// The allocation is shut down while two of its threads are parked. Their unparks come after the shutdown:
/// they must not throw and must not ask the scheduler for slots again.
TEST(SchedulerCPULeaseAllocation, UnparkAfterShutdown)
{
    TimeSharedScheduler scheduler;
    auto semaphore = std::make_shared<SemaphoreConstraint>(scheduler.event_queue, SchedulerNodeInfo{}, /*max_requests=*/ 3);
    auto queue = std::make_shared<RequestQueue>(scheduler.event_queue, SchedulerNodeInfo{});
    queue->basename = "queue";
    semaphore->attachChild(queue);
    scheduler.attachChild(semaphore);
    scheduler.start(ThreadName::TEST_SCHEDULER);

    CPULeaseSettings settings;
    settings.parking_enabled = true;
    ResourceLink link;
    link.queue = queue.get();
    auto allocation = std::make_shared<CPULeaseAllocation>(/*max_threads=*/ 3, link, link, settings);

    // All three requests are granted
    while (semaphore->getInflights().first != 3)
        std::this_thread::yield();
    auto master_slot = allocation->acquire();
    auto worker1_slot = allocation->acquire();
    auto worker2_slot = allocation->acquire();
    auto * worker1 = dynamic_cast<ISlotLease *>(worker1_slot.get());
    auto * worker2 = dynamic_cast<ISlotLease *>(worker2_slot.get());

    // Both workers park, and each gives one slot back
    ASSERT_TRUE(worker1->park());
    ASSERT_TRUE(worker2->park());
    EXPECT_TRUE(waitUntil([&] { return semaphore->getInflights().first == 1; }));

    // Shutdown with both workers parked releases the last slot
    allocation->free();
    EXPECT_TRUE(waitUntil([&] { return semaphore->getInflights().first == 0; }));

    EXPECT_NO_THROW(worker1->unpark());
    EXPECT_NO_THROW(worker2->unpark());
    EXPECT_EQ(queue->getQueueLengthAndCost().first, 0u) << "unpark after shutdown enqueued a resource request";
    EXPECT_EQ(semaphore->getInflights().first, 0);

    master_slot.reset();
    worker1_slot.reset();
    worker2_slot.reset();
    scheduler.stop();
}

/// The query wants two slots and the only slot goes to another query, so its worker is preempted and times out
/// while the master is parked. The worker leaves its request pending. When that request is granted, no thread of
/// the query can use the slot, so the grant must be given back, or a third query waits for a slot nobody uses.
TEST(SchedulerCPULeaseAllocation, GrantAfterPreemptionTimeoutWhileOtherIsParkedIsGivenBack)
{
    TimeSharedScheduler scheduler;
    auto semaphore = std::make_shared<SemaphoreConstraint>(scheduler.event_queue, SchedulerNodeInfo{}, /*max_requests=*/ 1);
    auto queue = std::make_shared<RequestQueue>(scheduler.event_queue, SchedulerNodeInfo{});
    queue->basename = "queue";
    semaphore->attachChild(queue);
    scheduler.attachChild(semaphore);
    scheduler.start(ThreadName::TEST_SCHEDULER);

    constexpr ResourceCost quantum_ns = 10'000'000;
    CPULeaseSettings settings;
    settings.quantum_ns = quantum_ns;
    settings.report_ns = quantum_ns / 10;
    settings.preemption_timeout = std::chrono::milliseconds(50);
    settings.parking_enabled = true;
    ResourceLink link;
    link.queue = queue.get();
    auto allocation = std::make_shared<CPULeaseAllocation>(/*max_threads=*/ 2, link, link, settings);

    // The first request takes the only slot, the second one waits in the queue
    ASSERT_TRUE(waitUntil([&] { return semaphore->getInflights().first == 1 && queue->getQueueLengthAndCost().first == 1; }));
    auto master_slot = allocation->acquire();
    auto worker_slot = allocation->acquire();
    auto * master = dynamic_cast<ISlotLease *>(master_slot.get());
    auto * worker = dynamic_cast<ISlotLease *>(worker_slot.get());
    ASSERT_EQ(worker->slot_id, 1u);

    // The master parks while the worker runs, so the queued request is cancelled
    ASSERT_TRUE(master->park());
    ASSERT_TRUE(waitUntil([&] { return queue->getQueueLengthAndCost().first == 0; }));

    // Another query waits for the slot
    auto other = std::make_shared<CPULeaseAllocation>(/*max_threads=*/ 1, link, link, settings);
    ASSERT_TRUE(waitUntil([&] { return queue->getQueueLengthAndCost().first == 1; }));

    // The worker's consumption gives the slot to the other query, then the worker is preempted and times out
    auto worker_thread = std::async(std::launch::async, [&]
    {
        worker->startConsumption();
        while (true)
        {
            burnCPU(settings.report_ns);
            if (!worker->renew())
                return false;
        }
    });
    bool stopped = worker_thread.wait_for(std::chrono::seconds(30)) == std::future_status::ready;
    if (!stopped)
        allocation->free(); // Stops the worker thread, so the test fails instead of hanging
    ASSERT_TRUE(stopped) << "the worker thread was not preempted";
    ASSERT_FALSE(worker_thread.get());

    // A third query waits behind the pending request of the first one
    auto third = std::make_shared<CPULeaseAllocation>(/*max_threads=*/ 1, link, link, settings);
    ASSERT_TRUE(waitUntil([&] { return queue->getQueueLengthAndCost().first == 2; }));

    // The pending request is granted while the only thread of the query is parked
    other->free();
    EXPECT_TRUE(waitUntil([&] { return queue->getQueueLengthAndCost().first == 0 && semaphore->getInflights().first == 1; }))
        << "a grant that arrives while every thread is parked is not given back";

    master->unpark();
    master_slot.reset();
    worker_slot.reset();
    third->free();
    allocation->free();
    scheduler.stop();
}

/// Sanitizer runtimes replace `operator new` with one the memory tracker does not see, so these allocations cannot fail.
#if !defined(SANITIZER)

/// The last allocation of `acquire` is the control block of the returned `shared_ptr`. If it fails, the lease is
/// destroyed while `acquire` still holds the mutex that its destructor takes.
TEST(SchedulerCPULeaseAllocation, AcquireWhenLastAllocationFails)
{
    TimeSharedScheduler scheduler;
    auto semaphore = std::make_shared<SemaphoreConstraint>(scheduler.event_queue, SchedulerNodeInfo{}, /*max_requests=*/ 1);
    auto queue = std::make_shared<RequestQueue>(scheduler.event_queue, SchedulerNodeInfo{});
    queue->basename = "queue";
    semaphore->attachChild(queue);
    scheduler.attachChild(semaphore);
    scheduler.start(ThreadName::TEST_SCHEDULER);

    // Only worker threads compete for slots, so the master slot is free and `acquire` does not wait for the scheduler
    CPULeaseSettings settings;
    ResourceLink worker_link;
    worker_link.queue = queue.get();

    Int64 bytes = 0;
    {
        auto probe = std::make_shared<CPULeaseAllocation>(/*max_threads=*/ 2, ResourceLink{}, worker_link, settings);
        AcquiredSlotPtr slot;
        bytes = peakAllocatedBytes([&] { slot = probe->acquire(); });
        ASSERT_TRUE(slot);
        slot.reset();
        probe->free();
    }
    ASSERT_GT(bytes, 0);

    auto allocation = std::make_shared<CPULeaseAllocation>(/*max_threads=*/ 2, ResourceLink{}, worker_link, settings);
    AcquiredSlotPtr slot;
    int error_code = 0;
    abortIfStuck([&]
    {
        FailAllocationsBeyond armed(bytes - 1);
        try
        {
            slot = allocation->acquire();
        }
        catch (const Exception & e)
        {
            error_code = e.code();
        }
    });
    EXPECT_EQ(error_code, 0);
    EXPECT_TRUE(slot);

    slot.reset();
    allocation->free();
    scheduler.stop();
}

#endif
