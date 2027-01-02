#include <gtest/gtest.h>
#include <base/clickhouseGetEnv.h>

#include <Common/Scheduler/MemoryReservation.h>
#include <Common/Scheduler/Nodes/SpaceShared/SpaceSharedScheduler.h>
#include <Common/Scheduler/Nodes/SpaceShared/AllocationLimit.h>
#include <Common/Scheduler/Nodes/SpaceShared/AllocationQueue.h>
#include <Common/Scheduler/Nodes/SpaceShared/FairAllocation.h>
#include <Common/Scheduler/Nodes/SpaceShared/PrecedenceAllocation.h>
#include <Common/Scheduler/Nodes/tests/ResourceTest.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/MemoryTracker.h>

#include <barrier>
#include <chrono>
#include <cstdlib>
#include <functional>
#include <future>
#include <initializer_list>
#include <iostream>
#include <optional>
#include <stdexcept>
#include <thread>
#include <utility>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int MEMORY_RESERVATION_KILLED;
}

namespace CurrentMetrics
{
    extern const Metric MemoryReservationApproved;
    extern const Metric MemoryReservationDemand;
}

struct SpaceSharedTest : public ResourceTestBase
{
    SpaceSharedScheduler scheduler;

    SpaceSharedTest()
    {
        scheduler.start(ThreadName::TEST_SCHEDULER);
    }

    ~SpaceSharedTest()
    {
        scheduler.stop(true);
    }
};

struct SpaceSharedResourceHolder
{
    SpaceSharedTest & t;
    SchedulerNodePtr root_node;

    explicit SpaceSharedResourceHolder(SpaceSharedTest & t_)
        : t(t_)
    {}

    ~SpaceSharedResourceHolder()
    {
        unregisterResource();
    }

    AllocationLimit * addLimit(const String & path, ResourceCost max_allocated, ISpaceSharedNode * parent = nullptr)
    {
        auto node = std::make_shared<AllocationLimit>(t.scheduler.event_queue, SchedulerNodeInfo{}, max_allocated);
        if (path == "/")
        {
            root_node = node;
            return static_cast<AllocationLimit *>(root_node.get());
        }
        node->basename = path.substr(path.rfind('/') + 1);
        ISchedulerNode * attach_to = parent ? parent : root_node.get();
        attach_to->attachChild(node);
        return static_cast<AllocationLimit *>(attach_to->getChild(node->basename));
    }

    AllocationQueue * addQueue(const String & path, Int64 max_queued = std::numeric_limits<Int64>::max())
    {
        auto node = std::make_shared<AllocationQueue>(t.scheduler.event_queue, SchedulerNodeInfo{}, max_queued);
        node->basename = path.substr(path.rfind('/') + 1);
        root_node->attachChild(node);
        return static_cast<AllocationQueue *>(root_node->getChild(node->basename));
    }

    /// Attaches a `FairAllocation` under `parent` (which must already be part of the detached subtree).
    FairAllocation * addFair(const String & path, ISpaceSharedNode * parent, double weight = 1.0)
    {
        auto node = std::make_shared<FairAllocation>(t.scheduler.event_queue, SchedulerNodeInfo(weight));
        node->basename = path.substr(path.rfind('/') + 1);
        parent->attachChild(node);
        return static_cast<FairAllocation *>(parent->getChild(node->basename));
    }

    /// Attaches an `AllocationQueue` under an explicit `parent` with a given fairness `weight`.
    AllocationQueue * addQueueUnder(const String & path, ISpaceSharedNode * parent, double weight = 1.0,
        Int64 max_queued = std::numeric_limits<Int64>::max())
    {
        auto node = std::make_shared<AllocationQueue>(t.scheduler.event_queue, SchedulerNodeInfo(weight), max_queued);
        node->basename = path.substr(path.rfind('/') + 1);
        parent->attachChild(node);
        return static_cast<AllocationQueue *>(parent->getChild(node->basename));
    }

    /// Sets the soft limit on the scheduler thread and waits for it to take effect.
    void setSoftLimit(AllocationLimit * limit, ResourceCost soft_limit)
    {
        std::promise<void> p;
        auto f = p.get_future();
        t.scheduler.event_queue.enqueue([&] { limit->updateSoftLimit(soft_limit); p.set_value(); });
        f.get();
    }

    /// Blocks until the scheduler thread has drained all events enqueued so far (FIFO barrier).
    void sync()
    {
        execute([] {});
    }

    template <typename Func>
    void execute(Func func)
    {
        std::promise<void> p;
        auto f = p.get_future();
        t.scheduler.event_queue.enqueue([&]
        {
            func();
            p.set_value();
        });
        f.get();
    }

    void expectSpillState(std::initializer_list<ISpaceSharedNode *> nodes,
        ResourceCost reclaimable, ResourceCost reclaiming)
    {
        execute([&]
        {
            for (auto * node : nodes)
            {
                SCOPED_TRACE(node->getPath());
                EXPECT_EQ(node->reclaimable, reclaimable);
                EXPECT_EQ(node->reclaiming, reclaiming);
            }
        });
    }

    void registerResource()
    {
        std::promise<void> p;
        auto f = p.get_future();
        t.scheduler.event_queue.enqueue([this, &p]
        {
            t.scheduler.attachChild(root_node);
            p.set_value();
        });
        f.get();
    }

    void unregisterResource()
    {
        std::promise<void> p;
        auto f = p.get_future();
        t.scheduler.event_queue.enqueue([this, &p]
        {
            t.scheduler.removeChild(root_node.get());
            root_node.reset(); // Destroy subtree on scheduler thread to satisfy chassert in ~ISchedulerNode
            p.set_value();
        });
        f.get();
    }
};


/// Lock ordering: `AllocationQueue::mutex` -> `SpillableAllocation::mutex`.
struct SpillableAllocation : public ResourceAllocation
{
    SpillableAllocation(AllocationQueue * queue_, const String & name_, ResourceCost initial_size, Int32 eviction_score_ = 0)
        : ResourceAllocation(*queue_, name_, eviction_score_)
    {
        real_size = initial_size;
        if (initial_size > 0)
            increase_enqueued = true;
        queue.insertAllocation(*this, initial_size); // scheduler thread may call back after this
        if (initial_size > 0) // Block until admitted, like MemoryReservation with reserve_memory > 0
        {
            std::unique_lock lock(mutex);
            cv.wait(lock, [this] { return !increase_enqueued || fail_reason; });
            if (fail_reason)
                std::rethrow_exception(fail_reason);
        }
    }

    ~SpillableAllocation() override
    {
        {
            std::unique_lock lock(mutex);
            if (removed || fail_reason)
                return;
            real_size = 0;
        }
        queue.removeAllocation(*this);
        std::unique_lock lock(mutex);
        cv.wait(lock, [this] { return removed || fail_reason; });
    }

    /// Grows/shrinks the allocation to `new_size` and waits until the scheduler has applied it.
    void setSize(ResourceCost new_size)
    {
        ResourceCost inc = 0;
        ResourceCost dec = 0;
        {
            std::unique_lock lock(mutex);
            real_size = new_size;
            if (new_size > allocated_size)
            {
                inc = new_size - allocated_size;
                increase_enqueued = true;
            }
            else if (new_size < allocated_size)
            {
                dec = allocated_size - new_size;
                decrease_enqueued = true;
            }
        }
        if (inc > 0)
            queue.increaseAllocation(*this, inc, /*non_evicting=*/false);
        else if (dec > 0)
            queue.decreaseAllocation(*this, dec);
        waitSynced();
    }

    /// Reports the absolute reclaimable total to the scheduler (advisory, non-blocking).
    void reportReclaimable(ResourceCost total)
    {
        queue.setReclaimable(*this, total);
    }

    void finishSpill(ResourceCost settled_bytes, ResourceCost total)
    {
        queue.finishSpill(*this, settled_bytes, total);
    }

    void spillAndFinish(ResourceCost spilled_bytes, ResourceCost settled_bytes, ResourceCost reclaimable_total)
    {
        {
            std::unique_lock lock(mutex);
            real_size -= spilled_bytes;
            decrease_enqueued = true;
        }
        queue.decreaseAllocation(*this, spilled_bytes);
        queue.finishSpill(*this, settled_bytes, reclaimable_total);
    }

    void waitSynced()
    {
        std::unique_lock lock(mutex);
        cv.wait(lock, [this] { return fail_reason || (!increase_enqueued && !decrease_enqueued); });
        if (fail_reason)
            std::rethrow_exception(fail_reason);
    }

    ResourceCost takeSpillRequest()
    {
        std::unique_lock lock(mutex);
        return std::exchange(unclaimed_spill_bytes, 0);
    }

    void waitSpills(size_t n)
    {
        std::unique_lock lock(mutex);
        cv.wait(lock, [&] { return spills >= n; });
    }

    size_t spillCount()
    {
        std::unique_lock lock(mutex);
        return spills;
    }

    ResourceCost lastSpillAtLeast()
    {
        std::unique_lock lock(mutex);
        return last_spill_at_least;
    }

    ResourceCost size()
    {
        std::unique_lock lock(mutex);
        return allocated_size;
    }

private: // interaction with the scheduler thread
    void increaseApproved(const IncreaseRequest & increase) override
    {
        std::unique_lock lock(mutex);
        allocated_size += increase.size;
        increase_enqueued = false;
        cv.notify_all();
    }

    void decreaseApproved(const DecreaseRequest & decrease) override
    {
        std::unique_lock lock(mutex);
        allocated_size -= decrease.size;
        decrease_enqueued = false;
        if (decrease.removing_allocation)
            removed = true;
        cv.notify_all();
    }

    void allocationFailed(const std::exception_ptr & reason) override
    {
        std::unique_lock lock(mutex);
        fail_reason = reason;
        removed = true;
        allocated_size = 0;
        cv.notify_all();
    }

    void killAllocation(const std::exception_ptr & reason) override
    {
        std::unique_lock lock(mutex);
        kill_reason = reason;
        cv.notify_all();
    }

    void spillAllocation(ResourceCost additional_bytes) override
    {
        std::unique_lock lock(mutex);
        EXPECT_GT(additional_bytes, 0);
        ++spills;
        last_spill_at_least = additional_bytes;
        unclaimed_spill_bytes += additional_bytes;
        cv.notify_all();
    }

    std::mutex mutex;
    std::condition_variable cv;
    std::exception_ptr kill_reason;
    std::exception_ptr fail_reason;
    bool increase_enqueued = false;
    bool decrease_enqueued = false;
    bool removed = false;
    size_t spills = 0;
    ResourceCost last_spill_at_least = 0;
    ResourceCost unclaimed_spill_bytes = 0;
    ResourceCost allocated_size = 0;
    ResourceCost real_size = 0;
};


TEST(SchedulerSpaceShared, Smoke)
{
    SpaceSharedTest t;

    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 1000000000); // 1GB limit
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ResourceLink link;
    link.allocation_queue = queue;

    // Create a reservation with initial size
    {
        MemoryReservation reservation(link, "test_reservation", 1000, 1);
        // Reservation should be approved immediately since we're under the limit
        // Destructor will clean up
    }

    // Create multiple reservations
    {
        MemoryReservation res1(link, "res1", 1000, 1);
        MemoryReservation res2(link, "res2", 2000, 1);
        MemoryReservation res3(link, "res3", 3000, 1);
        // All should be approved
    }
}


TEST(SchedulerSpaceShared, ReservationWithMemoryTracker)
{
    SpaceSharedTest t;

    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 1000000000); // 1GB limit
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ResourceLink link;
    link.allocation_queue = queue;

    MemoryTracker tracker;

    // Test 1: Increasing memory usage progressively
    // Note: We don't call syncWithMemoryTracker after decreasing the tracker because
    // decreases are async and would compete with the destructor's final decrease.
    {
        MemoryReservation reservation(link, "test_increasing", 1000, 1);

        // Sync with memory tracker when tracker has 0 - uses reserved amount (1000)
        reservation.syncWithMemoryTracker(&tracker);

        // Simulate memory allocation that exceeds reserved amount
        tracker.adjustWithUntrackedMemory(5000); // Now tracker shows 5000
        EXPECT_EQ(tracker.get(), 5000);
        reservation.syncWithMemoryTracker(&tracker);

        // Simulate more memory allocation
        tracker.adjustWithUntrackedMemory(3000); // Now tracker shows 8000
        EXPECT_EQ(tracker.get(), 8000);
        reservation.syncWithMemoryTracker(&tracker);

        // Add even more to test progressive increase
        tracker.adjustWithUntrackedMemory(2000); // Now tracker shows 10000
        EXPECT_EQ(tracker.get(), 10000);
        reservation.syncWithMemoryTracker(&tracker);

        // Reset tracker before destruction - do NOT call sync after decreasing
        // The destructor handles the final decrease properly
        tracker.adjustWithUntrackedMemory(-10000);
        EXPECT_EQ(tracker.get(), 0);
    }

    // Test 2: Start above reserved and keep increasing
    {
        MemoryReservation reservation(link, "test_above_reserved", 2000, 1);

        // Start with allocation higher than reserved
        tracker.adjustWithUntrackedMemory(4000);
        EXPECT_EQ(tracker.get(), 4000);
        reservation.syncWithMemoryTracker(&tracker);

        // Increase further
        tracker.adjustWithUntrackedMemory(1000); // Now 5000
        EXPECT_EQ(tracker.get(), 5000);
        reservation.syncWithMemoryTracker(&tracker);

        // Increase again
        tracker.adjustWithUntrackedMemory(500); // Now 5500
        EXPECT_EQ(tracker.get(), 5500);
        reservation.syncWithMemoryTracker(&tracker);

        // Reset tracker - destructor handles the decrease
        tracker.adjustWithUntrackedMemory(-5500);
        EXPECT_EQ(tracker.get(), 0);
    }

    // Test 3: Multiple syncs with same value (idempotent)
    {
        MemoryReservation reservation(link, "test_idempotent", 1000, 1);

        tracker.adjustWithUntrackedMemory(3000);
        EXPECT_EQ(tracker.get(), 3000);

        // Multiple syncs with same value should be idempotent
        reservation.syncWithMemoryTracker(&tracker);
        reservation.syncWithMemoryTracker(&tracker);
        reservation.syncWithMemoryTracker(&tracker);

        // Increase and sync again
        tracker.adjustWithUntrackedMemory(1000); // Now 4000
        reservation.syncWithMemoryTracker(&tracker);
        reservation.syncWithMemoryTracker(&tracker);

        // Reset tracker - destructor handles the decrease
        tracker.adjustWithUntrackedMemory(-4000);
        EXPECT_EQ(tracker.get(), 0);
    }
}


/// The joins of a query hold the growth of their rounds on one reservation. The limit is 10000.
TEST(SchedulerSpaceShared, GrowthReservation)
{
    SpaceSharedTest t;

    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 10000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ResourceLink link;
    link.allocation_queue = queue;

    MemoryTracker tracker;
    {
        MemoryReservation reservation(link, "released", 1000, 1);
        ASSERT_TRUE(reservation.tryReserveGrowth(&tracker, 4000));
        ASSERT_TRUE(reservation.tryReserveGrowth(&tracker, 4000));
        tracker.adjustWithUntrackedMemory(2000);
        reservation.releaseGrowth(&tracker, 4000);
        /// The first round allocated half of its growth, so the query holds 2000 and 4000 of growth.
        EXPECT_FALSE(reservation.tryReserveGrowth(&tracker, 4001));
        ASSERT_TRUE(reservation.tryReserveGrowth(&tracker, 4000));
        reservation.releaseGrowth(&tracker, 8000);
        tracker.adjustWithUntrackedMemory(-2000);
    }
    {
        MemoryReservation reservation(link, "reserved", 8000, 1);
        tracker.adjustWithUntrackedMemory(2000);
        /// The first growth fits in the 8000 reserved, and the second needs 2000 above them.
        ASSERT_TRUE(reservation.tryReserveGrowth(&tracker, 4000));
        ASSERT_TRUE(reservation.tryReserveGrowth(&tracker, 4000));
        EXPECT_FALSE(reservation.tryReserveGrowth(&tracker, 1));
        reservation.releaseGrowth(&tracker, 4000);
        ASSERT_TRUE(reservation.tryReserveGrowth(&tracker, 4000));
        reservation.releaseGrowth(&tracker, 8000);
        tracker.adjustWithUntrackedMemory(-2000);
    }
    {
        MemoryReservation reservation(link, "synced", 1000, 1);
        MemoryReservation other(link, "other", 0, 1);
        MemoryTracker other_tracker;
        tracker.adjustWithUntrackedMemory(1000);
        ASSERT_TRUE(reservation.tryReserveGrowth(&tracker, 4000));
        /// Another join of the query stores a block, which may not be a part of the growth.
        tracker.adjustWithUntrackedMemory(3000);
        EXPECT_FALSE(reservation.tryReserveGrowth(&tracker, 4000));
        ASSERT_TRUE(reservation.tryReserveGrowth(&tracker, 2000));
        /// The sync gives none of the 10000 to the other query.
        reservation.syncWithMemoryTracker(&tracker);
        EXPECT_FALSE(other.tryReserveGrowth(&other_tracker, 1));
        reservation.releaseGrowth(&tracker, 6000);
        tracker.adjustWithUntrackedMemory(-4000);
    }
    for (size_t i = 0; i < 1000; ++i)
    {
        /// A growth waits for the memory that another query is giving back, and is refused only if that is not enough.
        MemoryReservation reservation(link, "waiting", 0, 1);
        MemoryReservation other(link, "releasing", 1000, 1);
        MemoryTracker other_tracker;
        other_tracker.adjustWithUntrackedMemory(9000);
        other.syncWithMemoryTracker(&other_tracker);
        other_tracker.adjustWithUntrackedMemory(-8000);
        other.syncWithMemoryTracker(&other_tracker);
        const ResourceCost bytes = i % 2 ? 9001 : 9000;
        ASSERT_EQ(reservation.tryReserveGrowth(&tracker, bytes), bytes == 9000);
        other_tracker.adjustWithUntrackedMemory(-1000);
    }
}


/// Regression test: an increase issued while a decrease is still in flight must be sized against
/// the post-decrease allocation. It used to be sized against the current allocation, so the
/// approved total ended short by exactly the in-flight decrease and the sync waited forever.
TEST(SchedulerSpaceShared, IncreaseWhileDecreaseIsInFlight)
{
    SpaceSharedTest t;

    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 1000000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ResourceLink link;
    link.allocation_queue = queue;

    /// Reads the aggregate on the scheduler thread, where it may be safely accessed.
    auto allocated_of = [&](ISpaceSharedNode * node) -> ResourceCost
    {
        std::promise<ResourceCost> p;
        auto f = p.get_future();
        t.scheduler.event_queue.enqueue([&] { p.set_value(node->allocated); });
        return f.get();
    };

    MemoryTracker tracker;
    {
        MemoryReservation res(link, "res", 100, 1);
        tracker.adjustWithUntrackedMemory(800);
        res.syncWithMemoryTracker(&tracker);
        EXPECT_EQ(allocated_of(queue), 800);

        // Hold the scheduler thread so that the following requests stay in flight.
        std::promise<void> unblock;
        t.scheduler.event_queue.enqueue([f = unblock.get_future().share()] { f.get(); });

        tracker.adjustWithUntrackedMemory(-500); // 300
        res.syncWithMemoryTracker(&tracker); // enqueues a decrease of 500 and returns without waiting

        ResourceCost demand = CurrentMetrics::get(CurrentMetrics::MemoryReservationDemand);
        tracker.adjustWithUntrackedMemory(700); // 1000
        std::thread grow([&] { res.syncWithMemoryTracker(&tracker); });
        // Make sure the increase is enqueued while the decrease is still in flight
        while (CurrentMetrics::get(CurrentMetrics::MemoryReservationDemand) == demand)
            std::this_thread::yield();

        unblock.set_value();
        grow.join(); // used to hang forever: 800 - 500 + (1000 - 800) < 1000

        // Both requests approved: the allocation converges to the actual usage
        while (allocated_of(queue) != 1000)
            std::this_thread::yield();

        tracker.adjustWithUntrackedMemory(-1000);
    }
    EXPECT_EQ(allocated_of(queue), 0);
}


/// The sync must not return while the usage is covered only by capacity that an in-flight decrease
/// is about to release: once the decrease is approved, that capacity may be granted to another
/// workload. It used to return without waiting whenever the usage was below the current allocation.
TEST(SchedulerSpaceShared, SyncWaitsForPostDecreaseCoverage)
{
    SpaceSharedTest t;

    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 1000000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ResourceLink link;
    link.allocation_queue = queue;

    MemoryTracker tracker;
    MemoryReservation res(link, "res", 100, 1);
    tracker.adjustWithUntrackedMemory(800);
    res.syncWithMemoryTracker(&tracker); // allocated == 800

    // Hold the scheduler thread so that the following requests stay in flight.
    std::promise<void> unblock;
    t.scheduler.event_queue.enqueue([f = unblock.get_future().share()] { f.get(); });

    tracker.adjustWithUntrackedMemory(-500); // 300
    res.syncWithMemoryTracker(&tracker); // enqueues a decrease of 500 and returns without waiting

    ResourceCost demand = CurrentMetrics::get(CurrentMetrics::MemoryReservationDemand);
    ResourceCost approved = CurrentMetrics::get(CurrentMetrics::MemoryReservationApproved);
    tracker.adjustWithUntrackedMemory(300); // 600: covered by the current 800, but not by 800 - 500
    std::thread grow([&]
    {
        res.syncWithMemoryTracker(&tracker);
        // The compensating increase (+300) must be approved by the time the sync returns;
        // the decrease (-500) may or may not be. No change at all means the sync did not wait.
        ResourceCost diff = CurrentMetrics::get(CurrentMetrics::MemoryReservationApproved) - approved;
        EXPECT_TRUE(diff == 300 || diff == -200) << diff;
    });
    // Make sure the increase is enqueued while the decrease is still in flight
    while (CurrentMetrics::get(CurrentMetrics::MemoryReservationDemand) == demand)
        std::this_thread::yield();

    unblock.set_value();
    grow.join();

    tracker.adjustWithUntrackedMemory(-600);
}


TEST(SchedulerSpaceShared, LimitEnforcement)
{
    SpaceSharedTest t;

    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 10000); // 10KB limit
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ResourceLink link;
    link.allocation_queue = queue;

    std::atomic<bool> res2_completed{false};

    // Barrier to ensure res1 is created before res2 tries to create its reservation
    std::barrier<> sync_barrier(2);

    // Second reservation will need to wait because first takes most of the limit
    std::thread t2([&]
    {
        // Wait for res1 to be created first
        sync_barrier.arrive_and_wait();
        MemoryReservation res2(link, "res2", 5000, 1);
        res2_completed = true;
    });

    {
        // Create first reservation taking most of the limit - inside scope
        MemoryReservation res1(link, "res1", 8000, 1);

        // Signal res1 is created, res2 can now try to create its reservation
        sync_barrier.arrive_and_wait();

        // res2 should be blocked since 8000 + 5000 > 10000
        // Give scheduler time to process res2's request and block it
        std::this_thread::yield();
        EXPECT_FALSE(res2_completed);

        // res1 will be destroyed here, allowing res2 to proceed
    }

    // Now res2 should complete
    t2.join();
    EXPECT_TRUE(res2_completed);
}


TEST(SchedulerSpaceShared, ConcurrentReservations)
{
    SpaceSharedTest t;

    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 1000000); // 1MB limit
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ResourceLink link;
    link.allocation_queue = queue;

    constexpr int num_threads = 10;
    constexpr int reservations_per_thread = 100;

    std::barrier<> start_barrier(num_threads + 1);
    std::atomic<int> completed{0};

    std::vector<std::thread> threads;
    for (int i = 0; i < num_threads; ++i)
    {
        threads.emplace_back([&, i]
        {
            start_barrier.arrive_and_wait();
            for (int j = 0; j < reservations_per_thread; ++j)
            {
                MemoryReservation res(link, fmt::format("res_{}_{}", i, j), 100, 1);
                // Small delay to increase interleaving
                std::this_thread::yield();
            }
            completed++;
        });
    }

    // Start all threads simultaneously
    start_barrier.arrive_and_wait();

    for (auto & thread : threads)
        thread.join();

    EXPECT_EQ(completed.load(), num_threads);
}


TEST(SchedulerSpaceShared, KillDuringPendingIncrease)
{
    SpaceSharedTest t;

    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 100000); // 100KB limit
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ResourceLink link;
    link.allocation_queue = queue;

    std::atomic<bool> exception_caught{false};

    // Barrier to sync: both reservations created
    std::barrier<> sync_barrier(2);

    // Victim thread - creates a reservation consuming >50% of the limit
    std::thread victim_thread([&]
    {
        MemoryTracker tracker;
        try
        {
            MemoryReservation res(link, "victim", 60000, 1); // 60KB = 60% of limit

            // Signal that victim reservation is created
            sync_barrier.arrive_and_wait();

            // Keep calling syncWithMemoryTracker until we get killed
            // The killer will increase and evict us, causing an exception
            while (true)
            {
                res.syncWithMemoryTracker(&tracker);
                std::this_thread::yield();
            }
        }
        catch (const DB::Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::MEMORY_RESERVATION_KILLED);
            exception_caught = true;
        }
    });

    // Killer thread - creates a small reservation, then increases to trigger eviction
    std::thread killer_thread([&]
    {
        MemoryTracker tracker;
        try
        {
            // Start with a small reservation (30KB = 30% of limit)
            MemoryReservation killer(link, "killer", 30000, 1);

            // Wait for victim to be ready
            sync_barrier.arrive_and_wait();

            // Increase tracker to 50KB, which will trigger an increase request
            // Total would be 60KB + 50KB = 110KB > 100KB limit, so victim gets evicted
            tracker.adjustWithUntrackedMemory(50000);
            killer.syncWithMemoryTracker(&tracker);

            // Reset tracker before destruction
            tracker.adjustWithUntrackedMemory(-50000);
        }
        catch (...) // Ok: not expected, but FAIL() handles it
        {
            // This should not happen - the killer is smaller than the victim,
            // so the eviction policy should kill the victim, not the killer
            FAIL() << "Killer should not be killed - it is smaller than the victim";
        }
    });

    victim_thread.join();
    killer_thread.join();

    // The victim must have been killed and caught an exception
    EXPECT_TRUE(exception_caught);

    // The key thing is that no assertion failure occurred during cleanup
    // (the original bug would cause allocated_size >= decrease.size assertion to fail)
}


/// Regression test for a deadlock where a self-killing allocation left
/// `AllocationLimit::allocation_to_kill` dangling, so the next over-limit allocation blocked forever
/// instead of being killed (observed as a 600s timeout in
/// `test_scheduler_memory::test_max_memory_limit`).
///
/// A reservation created with `reserved_size == 0` is not counted in the hierarchy until its first increase is
/// approved. That increase (driven by the memory tracker) hits the limit, so `AllocationLimit` selects the
/// reservation itself as the victim (an impossible grow: its own `fair_key` exceeds the limit). Its removal is an
/// uncounted removing decrease that reaches `AllocationLimit::approveDecrease`, and `setIncrease` also clears
/// `allocation_to_kill` once no increase request is left. Either path must leave the next over-limit allocation free
/// to be killed.
TEST(SchedulerSpaceShared, SelfKillDoesNotBlockNextAllocation)
{
    SpaceSharedTest t;

    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 10000); // 10KB limit
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ResourceLink link;
    link.allocation_queue = queue;

    // Drives a zero-size reservation over the limit; it self-kills on its first increase.
    auto run_over_limit = [&](const String & id)
    {
        MemoryTracker tracker;
        tracker.adjustWithUntrackedMemory(20000); // 20KB > 10KB limit
        MemoryReservation res(link, id, 0, 1); // reserved_size == 0: grows on syncWithMemoryTracker
        res.syncWithMemoryTracker(&tracker);
        tracker.adjustWithUntrackedMemory(-20000);
    };

    // First over-limit allocation self-kills. Before the fix this left `allocation_to_kill` dangling.
    EXPECT_THROW(run_over_limit("first"), DB::Exception);

    // The second over-limit allocation must also be killed, not block forever. Run it on a separate
    // thread guarded by a generous deadline so a regression surfaces as a clear failure instead of
    // hanging the whole test binary. The deadline is a deadlock detector only: with the fix the work
    // completes in microseconds, so even heavily-sanitized/slow builds never approach it.
    std::promise<void> done;
    auto done_future = done.get_future();
    std::thread second([&]
    {
        EXPECT_THROW(run_over_limit("second"), DB::Exception);
        done.set_value();
    });

    ASSERT_EQ(done_future.wait_for(std::chrono::seconds(60)), std::future_status::ready)
        << "Second over-limit allocation blocked forever: `allocation_to_kill` was not cleared "
           "after the first allocation self-killed.";
    second.join();
}


/// Test that multiple syncs with memory tracker work correctly
TEST(SchedulerSpaceShared, MultipleMemoryTrackerSyncs)
{
    SpaceSharedTest t;

    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 1000000); // 1MB limit
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ResourceLink link;
    link.allocation_queue = queue;

    MemoryTracker tracker;

    {
        MemoryReservation res(link, "test", 5000, 1); // Reserve 5KB minimum

        // Multiple syncs
        for (int i = 0; i < 10; ++i)
        {
            res.syncWithMemoryTracker(&tracker);
        }
    }
}


/// Test that the reported reclaimable amount is aggregated and propagated up the tree, kept clamped to
/// the allocation size, and removed when the allocation leaves.
TEST(SchedulerSpaceShared, ReclaimablePropagation)
{
    SpaceSharedTest t;

    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 1000000); // 1MB limit (root)
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ResourceLink link;
    link.allocation_queue = queue;

    // Flush the scheduler thread (so any pending activation is processed first) and read a node's
    // `reclaimable` aggregate on the scheduler thread, where it may be safely accessed.
    auto reclaimable_of = [&](ISpaceSharedNode * node) -> ResourceCost
    {
        std::promise<ResourceCost> p;
        auto f = p.get_future();
        t.scheduler.event_queue.enqueue([&] { p.set_value(node->reclaimable); });
        return f.get();
    };

    {
        MemoryReservation res(link, "res", 1000, 1); // admitted -> allocated == 1000

        // Nothing reclaimable initially.
        EXPECT_EQ(reclaimable_of(queue), 0);
        EXPECT_EQ(reclaimable_of(limit), 0);
        EXPECT_EQ(reclaimable_of(&t.scheduler), 0);

        // Report 600 reclaimable; it propagates to the queue, the limit and the root.
        queue->setReclaimable(res, 600);
        EXPECT_EQ(reclaimable_of(queue), 600);
        EXPECT_EQ(reclaimable_of(limit), 600);
        EXPECT_EQ(reclaimable_of(&t.scheduler), 600);

        // Lowering the report (delta -300) propagates too.
        queue->setReclaimable(res, 300);
        EXPECT_EQ(reclaimable_of(queue), 300);
        EXPECT_EQ(reclaimable_of(limit), 300);
        EXPECT_EQ(reclaimable_of(&t.scheduler), 300);

        // Reporting more than allocated is clamped to the allocation size (1000).
        queue->setReclaimable(res, 5000);
        EXPECT_EQ(reclaimable_of(queue), 1000);
        EXPECT_EQ(reclaimable_of(limit), 1000);
        EXPECT_EQ(reclaimable_of(&t.scheduler), 1000);

        // res is destroyed here -> its reclaimable must be removed from the aggregate.
    }

    EXPECT_EQ(reclaimable_of(queue), 0);
    EXPECT_EQ(reclaimable_of(limit), 0);
    EXPECT_EQ(reclaimable_of(&t.scheduler), 0);
}


/// Test rapid creation and destruction of reservations
TEST(SchedulerSpaceShared, RapidCreateDestroy)
{
    SpaceSharedTest t;

    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 1000000); // 1MB limit
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ResourceLink link;
    link.allocation_queue = queue;

    for (int i = 0; i < 1000; ++i)
    {
        MemoryReservation res(link, fmt::format("rapid_{}", i), 100, 1);
        // Immediate destruction
    }
}


/// A query over the soft limit but reporting nothing reclaimable is never asked to spill (fail-close).
/// Once it reports reclaimable memory, the scheduler asks it to reclaim `allocated - soft`.
TEST(SchedulerSpaceShared, SoftLimitFailCloseThenSpill)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 100000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();
    r.setSoftLimit(limit, 5000);

    SpillableAllocation a(queue, "a", 8000); // admitted; 8000 > soft 5000 but nothing reclaimable yet
    EXPECT_EQ(a.spillCount(), 0);

    a.reportReclaimable(6000);
    a.waitSpills(1);
    EXPECT_EQ(a.spillCount(), 1);
    EXPECT_EQ(a.lastSpillAtLeast(), 3000); // need = allocated(8000) - soft(5000)
}


TEST(SchedulerSpaceShared, SoftLimitSpillsByFairKey)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 100000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();
    r.setSoftLimit(limit, 10000);

    SpillableAllocation a(queue, "a", 3000);
    SpillableAllocation b(queue, "b", 6000);
    // Both report reclaimable while still under the soft limit (9000 <= 10000) — no spill yet.
    a.reportReclaimable(3000);
    b.reportReclaimable(6000);
    EXPECT_EQ(a.spillCount(), 0);
    EXPECT_EQ(b.spillCount(), 0);

    a.setSize(7000);
    r.sync();
    EXPECT_EQ(a.spillCount(), 1);
    EXPECT_EQ(a.lastSpillAtLeast(), 3000);
    EXPECT_EQ(b.spillCount(), 0);
    r.expectSpillState({queue, limit, &t.scheduler}, 6000, 3000);

    // Both are reclaimable, but the outstanding request makes `a`'s key smaller than `b`'s.
    a.reportReclaimable(7000);
    r.execute([&]
    {
        String details;
        EXPECT_EQ(queue->selectAllocationToSpill(1, details), &b);
        limit->updateSoftLimit(3000);
    });
    EXPECT_EQ(b.spillCount(), 1);
    EXPECT_EQ(b.lastSpillAtLeast(), 6000);
    EXPECT_EQ(a.spillCount(), 2);
    EXPECT_EQ(a.lastSpillAtLeast(), 1000);
    r.expectSpillState({queue, limit, &t.scheduler}, 3000, 10000);
}


TEST(SchedulerSpaceShared, SpillReordersGrowthAndEviction)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 100000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    SpillableAllocation a(queue, "a", 8000);
    SpillableAllocation b(queue, "b", 6000);
    a.reportReclaimable(8000);
    b.reportReclaimable(6000);

    r.execute([&]
    {
        String details;
        IncreaseRequest killer(a);
        auto expect_order = [&](ResourceAllocation & smaller, ResourceAllocation & larger)
        {
            ASSERT_NE(queue->increase, nullptr);
            EXPECT_EQ(&queue->increase->allocation, &smaller);
            EXPECT_EQ(t.scheduler.increase, queue->increase);
            EXPECT_EQ(queue->selectAllocationToKill(killer, 100000, details), &larger);
            EXPECT_EQ(queue->selectAllocationToSpill(1, details), &larger);
        };

        queue->increaseAllocation(a, 1000, /*non_evicting=*/false);
        queue->increaseAllocation(b, 4000, /*non_evicting=*/false);
        queue->processActivation();
        expect_order(a, b); // Pending growth makes `b` larger despite its smaller allocation.

        EXPECT_EQ(queue->requestSpill(b, 3000), 3000);
        expect_order(b, a);

        b.finishSpill(3000, 6000);
        queue->processActivation();
        expect_order(a, b);
    });
}


TEST(SchedulerSpaceShared, SpillReselectionDuringIncreaseApproval)
{
    for (bool use_precedence : {false, true})
    {
        SCOPED_TRACE(use_precedence);
        SpaceSharedTest t;
        SpaceSharedResourceHolder r(t);
        if (use_precedence)
            r.root_node = std::make_shared<PrecedenceAllocation>(t.scheduler.event_queue, SchedulerNodeInfo{});
        else
            r.root_node = std::make_shared<FairAllocation>(t.scheduler.event_queue, SchedulerNodeInfo{});
        auto * policy = static_cast<ISpaceSharedNode *>(r.root_node.get());
        auto * limit = r.addLimit("/limit", 900);
        auto * queue = r.addQueueUnder("/limit/queue", limit);
        r.registerResource();

        SpillableAllocation a(queue, "a", 100);
        SpillableAllocation b(queue, "b", 300);
        SpillableAllocation c(queue, "c", 200);
        r.setSoftLimit(limit, 600);

        r.execute([&]
        {
            c.reportReclaimable(200);
            queue->increaseAllocation(a, 100, /*non_evicting=*/false);
            queue->increaseAllocation(b, 100, /*non_evicting=*/false);
            queue->increaseAllocation(c, 250, /*non_evicting=*/false);
            queue->processActivation();
            ASSERT_NE(t.scheduler.increase, nullptr);
            ASSERT_EQ(&t.scheduler.increase->allocation, &a);

            // Approving `a` selects `b` next. Requesting a spill of 100 from `c` lowers its key
            // from 450 to 350, ahead of `b`'s 400. Its increase exceeds the hard limit (700 + 250 > 900), so the
            // policy's selected child becomes null before its approval returns.
            t.scheduler.approveIncrease();
            EXPECT_EQ(a.size(), 200);
            EXPECT_EQ(b.size(), 300);
            EXPECT_EQ(c.size(), 200);
            EXPECT_EQ(c.takeSpillRequest(), 100);
            ASSERT_NE(queue->increase, nullptr);
            EXPECT_EQ(&queue->increase->allocation, &c);
            for (auto * node : std::initializer_list<ISpaceSharedNode *>{limit, policy, &t.scheduler})
            {
                EXPECT_EQ(node->increase, nullptr);
                EXPECT_EQ(node->allocated, 700);
                EXPECT_EQ(node->reclaimable, 100);
                EXPECT_EQ(node->reclaiming, 100);
            }
        });
    }
}


/// Spill selection descends the tree skipping subtrees with nothing reclaimable: a larger but
/// unreclaimable allocation is passed over in favor of a smaller reclaimable one in a sibling workload.
TEST(SchedulerSpaceShared, SoftLimitDescendsFairSkippingUnreclaimable)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 100000);
    FairAllocation * fair = r.addFair("/fair", limit);
    AllocationQueue * q1 = r.addQueueUnder("/fair/q1", fair);
    AllocationQueue * q2 = r.addQueueUnder("/fair/q2", fair);
    r.registerResource();
    r.setSoftLimit(limit, 10000);

    SpillableAllocation a1(q1, "a1", 8000); // larger, but never reports anything reclaimable
    SpillableAllocation a2(q2, "a2", 3000); // smaller, reclaimable
    a2.reportReclaimable(3000);

    a2.waitSpills(1);
    EXPECT_EQ(a2.spillCount(), 1);
    EXPECT_EQ(a2.lastSpillAtLeast(), 1000); // need = 11000 - 10000
    EXPECT_EQ(a1.spillCount(), 0); // unreclaimable subtree skipped
}


TEST(SchedulerSpaceShared, SpillReSignalsUntilUnderSoftLimit)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 100000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();
    r.setSoftLimit(limit, 5000);

    SpillableAllocation a(queue, "a", 8000);
    a.reportReclaimable(8000);
    a.waitSpills(1);
    EXPECT_EQ(a.lastSpillAtLeast(), 3000); // need = allocated(8000) - soft(5000)

    a.setSize(6000);
    r.expectSpillState({queue, limit, &t.scheduler}, 3000, 3000);
    EXPECT_EQ(a.spillCount(), 1);
    a.finishSpill(3000, 6000); // Settles the request, not the 2000 bytes freed.
    a.waitSpills(2);
    EXPECT_EQ(a.lastSpillAtLeast(), 1000); // need = allocated(6000) - soft(5000)
    r.expectSpillState({queue, limit, &t.scheduler}, 5000, 1000);

    // Drop below the soft limit and reply: the episode ends. After the scheduler settles, no new signal.
    a.setSize(4000); // allocated 4000 <= soft 5000
    a.finishSpill(1000, 4000);
    r.sync();
    size_t settled = a.spillCount();
    r.sync();
    EXPECT_EQ(a.spillCount(), settled); // no further spill once under the soft limit
    EXPECT_EQ(settled, 2u);
    r.expectSpillState({queue, limit, &t.scheduler}, 4000, 0);
}


/// A non-removing shrink clamps the allocation's uncommitted capacity to the new `allocated`
/// and keeps the reclaimable aggregate consistent up the whole tree. Without the clamp a
/// spill-signaled allocation that decreases before re-reporting would keep `reclaimable > allocated` and
/// could be re-picked as a spill victim for memory it has already released.
TEST(SchedulerSpaceShared, ReclaimableClampedOnShrink)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 100000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    // Read a node's `reclaimable` on the scheduler thread, where it may be safely accessed.
    auto reclaimable_of = [&](ISpaceSharedNode * node) -> ResourceCost
    {
        std::promise<ResourceCost> p;
        auto fut = p.get_future();
        t.scheduler.event_queue.enqueue([&] { p.set_value(node->reclaimable); });
        return fut.get();
    };

    SpillableAllocation a(queue, "a", 8000);
    a.reportReclaimable(8000);
    EXPECT_EQ(reclaimable_of(queue), 8000);
    EXPECT_EQ(reclaimable_of(limit), 8000);
    EXPECT_EQ(reclaimable_of(&t.scheduler), 8000);

    // Shrink to 3000 without re-reporting: the stale reclaimable (8000) exceeds the new allocated (3000)
    // and is clamped down; every ancestor aggregate follows.
    a.setSize(3000);
    r.sync();
    EXPECT_EQ(reclaimable_of(queue), 3000);
    EXPECT_EQ(reclaimable_of(limit), 3000);
    EXPECT_EQ(reclaimable_of(&t.scheduler), 3000);
}


TEST(SchedulerSpaceShared, ReclaimableReportBeforeGrowth)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    auto * limit = r.addLimit("/", 1000);
    auto * queue = r.addQueue("/queue");
    r.registerResource();
    r.setSoftLimit(limit, 50);

    SpillableAllocation a(queue, "a", 0);
    a.reportReclaimable(100);
    r.expectSpillState({queue, limit, &t.scheduler}, 0, 0);

    // Approval must make the earlier report available without another report from the processor.
    a.setSize(100);
    r.expectSpillState({queue, limit, &t.scheduler}, 50, 50);
    a.setSize(0);
    r.expectSpillState({queue, limit, &t.scheduler}, 0, 50);
    a.setSize(100);
    r.expectSpillState({queue, limit, &t.scheduler}, 50, 50);
    EXPECT_EQ(a.spillCount(), 1);

    // A completion's new estimate must also survive clamping to the current allocation.
    a.setSize(0);
    a.finishSpill(50, 80);
    r.expectSpillState({queue, limit, &t.scheduler}, 0, 0);
    a.setSize(100);
    r.expectSpillState({queue, limit, &t.scheduler}, 30, 50);
    EXPECT_EQ(a.spillCount(), 2);
}

TEST(SchedulerSpaceShared, SpillReclaimableClampedOnShrinkWithOutstandingRequests)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    auto * limit = r.addLimit("/", 100000);
    auto * queue = r.addQueue("/queue");
    r.registerResource();

    SpillableAllocation a(queue, "a", 10000);
    a.reportReclaimable(8000);
    r.execute([&]
    {
        EXPECT_EQ(queue->requestSpill(a, 6000), 6000);
    });
    r.expectSpillState({queue, limit, &t.scheduler}, 2000, 6000);

    /// Shrinking must neither increase availability nor count bytes already requested for spilling.
    a.setSize(9000);
    r.expectSpillState({queue, limit, &t.scheduler}, 2000, 6000);
    a.setSize(7000);
    r.expectSpillState({queue, limit, &t.scheduler}, 1000, 6000);
    a.setSize(5000);
    r.expectSpillState({queue, limit, &t.scheduler}, 0, 6000);

    /// Reports below the outstanding amount leave availability at zero. Settlement uses its new
    /// absolute estimate, rather than restoring the settled amount to the previous availability.
    a.reportReclaimable(4000);
    r.expectSpillState({queue, limit, &t.scheduler}, 0, 6000);
    a.finishSpill(2000, 3000);
    r.expectSpillState({queue, limit, &t.scheduler}, 0, 4000);
    r.execute([&]
    {
        String details;
        EXPECT_EQ(queue->selectAllocationToSpill(1, details), nullptr);
        EXPECT_EQ(queue->requestSpill(a, 1000), 0);
    });

    a.finishSpill(1000, 4500);
    r.expectSpillState({queue, limit, &t.scheduler}, 1500, 3000);
    r.execute([&]
    {
        String details;
        EXPECT_EQ(queue->selectAllocationToSpill(1, details), &a);
        EXPECT_EQ(queue->requestSpill(a, 2000), 1500);
    });
    r.expectSpillState({queue, limit, &t.scheduler}, 0, 4500);

    /// The completion estimate is still clamped to the allocation's current size.
    a.finishSpill(4500, 10000);
    r.expectSpillState({queue, limit, &t.scheduler}, 5000, 0);
}


TEST(SchedulerSpaceShared, SpillReSelectsWhenVictimDeclines)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 100000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();
    r.setSoftLimit(limit, 10000);

    SpillableAllocation a(queue, "a", 8000);
    SpillableAllocation b(queue, "b", 6000);
    a.reportReclaimable(8000);
    b.reportReclaimable(6000);

    // Over the soft limit (14000 > 10000): the largest reclaimable allocation (`a`) is asked to spill first.
    a.waitSpills(1);
    EXPECT_EQ(a.spillCount(), 1);
    EXPECT_EQ(b.spillCount(), 0); // The outstanding credit covers the excess.

    // `a` declines: it replies with nothing reclaimable and does NOT decrease. Still over the soft limit,
    // with `b` reclaimable, the scheduler must now ask `b` to spill instead of stalling on `a`.
    a.finishSpill(4000, 0);
    b.waitSpills(1);
    EXPECT_EQ(b.spillCount(), 1);
    EXPECT_EQ(b.lastSpillAtLeast(), 4000); // need = allocated(14000) - soft(10000)
    EXPECT_EQ(a.spillCount(), 1); // `a` is not re-signaled — it has nothing reclaimable
}


TEST(SchedulerSpaceShared, SpillCreditsAllowParallelAndAdditionalRequests)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 100000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();
    r.setSoftLimit(limit, 10000);

    SpillableAllocation a(queue, "a", 8000); // will be the first victim
    SpillableAllocation b(queue, "b", 6000); // never reports reclaimable (unreclaimable)
    SpillableAllocation c(queue, "c", 7000);

    // Nothing reclaimable yet: over the soft limit (21000 > 10000) but fail-close, no signals.
    r.sync();
    EXPECT_EQ(a.spillCount() + b.spillCount() + c.spillCount(), 0u);

    a.reportReclaimable(8000);
    r.sync();
    EXPECT_EQ(a.spillCount(), 1);
    EXPECT_EQ(a.lastSpillAtLeast(), 8000);
    r.expectSpillState({queue, limit, &t.scheduler}, 0, 8000);

    c.reportReclaimable(7000);
    r.sync();
    EXPECT_EQ(c.spillCount(), 1);
    EXPECT_EQ(c.lastSpillAtLeast(), 3000);
    c.setSize(9000);
    r.sync();
    EXPECT_EQ(c.spillCount(), 2);
    EXPECT_EQ(c.lastSpillAtLeast(), 2000);
    r.expectSpillState({queue, limit, &t.scheduler}, 2000, 13000);

    b.setSize(3000);
    r.sync();
    EXPECT_EQ(c.spillCount(), 2u);
    EXPECT_EQ(a.spillCount(), 1u);
    r.expectSpillState({queue, limit, &t.scheduler}, 2000, 13000);

    a.setSize(3000);
    r.expectSpillState({queue, limit, &t.scheduler}, 2000, 13000);
    a.finishSpill(8000, 3000);
    r.expectSpillState({queue, limit, &t.scheduler}, 5000, 5000);
    EXPECT_EQ(c.spillCount(), 2u);
    EXPECT_EQ(a.spillCount(), 1u);
}


/// Pins the deferred re-evaluation: the victim issues its decrease and the reply in one go (the reply
/// reaches the scheduler while the decrease is still pending), so the re-evaluation must wait for the
/// decrease approval and use the updated `allocated` — not re-signal immediately with the stale excess.
TEST(SchedulerSpaceShared, SpillReplyDeferredToPendingDecrease)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 100000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();
    r.setSoftLimit(limit, 10000);

    SpillableAllocation a(queue, "a", 15000);
    a.reportReclaimable(15000);
    a.waitSpills(1);
    EXPECT_EQ(a.lastSpillAtLeast(), 5000); // need = allocated(15000) - soft(10000)

    r.execute([&]
    {
        a.spillAndFinish(/*spilled_bytes=*/ 3000, /*settled_bytes=*/ 5000, /*reclaimable_total=*/ 12000);
    });
    a.waitSynced();
    r.sync();
    EXPECT_EQ(a.spillCount(), 2);
    EXPECT_EQ(a.lastSpillAtLeast(), 2000); // re-evaluated AFTER the decrease, never with the stale excess

    // Finish the episode: spill the rest of the excess; once under the soft limit no further signal comes.
    r.execute([&]
    {
        a.spillAndFinish(/*spilled_bytes=*/ 2000, /*settled_bytes=*/ 2000, /*reclaimable_total=*/ 10000);
    });
    a.waitSynced();
    r.sync();
    size_t settled = a.spillCount();
    r.sync();
    EXPECT_EQ(a.spillCount(), settled);
    EXPECT_EQ(settled, 2u); // allocated(10000) <= soft(10000): episode over
}


/// Until the decrease is approved, `allocated` still includes the released memory.
TEST(SchedulerSpaceShared, NoSpillSignalWhileVictimDecreaseIsPending)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 100000);
    FairAllocation * fair = r.addFair("/fair", limit);
    AllocationQueue * q1 = r.addQueueUnder("/fair/q1", fair);
    AllocationQueue * q2 = r.addQueueUnder("/fair/q2", fair);
    r.registerResource();
    r.setSoftLimit(limit, 10000);

    SpillableAllocation a(q1, "a", 15000);
    SpillableAllocation x(q2, "x", 1000);
    a.reportReclaimable(15000);
    a.waitSpills(1);
    EXPECT_EQ(a.lastSpillAtLeast(), 6000); // need = allocated(16000) - soft(10000)

    // Park the scheduler so that the victim's reply and the sibling's report are both queued as events
    // ahead of the decrease approval (events are processed with priority over approvals).
    std::promise<void> entered;
    std::promise<void> release;
    t.scheduler.event_queue.enqueue([&] { entered.set_value(); release.get_future().get(); });
    entered.get_future().get();

    a.spillAndFinish(/*spilled_bytes=*/ 5000, /*settled_bytes=*/ 6000, /*reclaimable_total=*/ 10000);
    x.reportReclaimable(1000); // a separate activation, processed after the reply but before the approval

    release.set_value();

    // The next signal must be computed only after the victim's decrease is applied:
    // need = allocated(16000 - 5000) - soft(10000) = 1000, and the victim is still the extremum.
    // Evaluating in the window instead would signal with the stale excess of 6000.
    a.waitSynced();
    r.sync();
    EXPECT_EQ(a.spillCount(), 2);
    EXPECT_EQ(a.lastSpillAtLeast(), 1000);
    EXPECT_EQ(x.spillCount(), 0u);
}


TEST(SchedulerSpaceShared, NoReentrantSpillWhileSiblingDecreaseIsPending)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    auto * outer = r.addLimit("/", 1000);
    auto * fair = r.addFair("/fair", outer);
    auto * inner = r.addLimit("/fair/inner", 1000, fair);
    auto * qa = r.addQueueUnder("/fair/inner/qa", inner);
    auto * qb = r.addQueueUnder("/fair/qb", fair);
    r.registerResource();

    SpillableAllocation a(qa, "a", 100);
    SpillableAllocation b(qb, "b", 100);
    a.reportReclaimable(100);
    b.reportReclaimable(0);
    r.setSoftLimit(outer, 100);
    EXPECT_EQ(a.spillCount(), 1);
    EXPECT_EQ(a.lastSpillAtLeast(), 100);
    r.setSoftLimit(inner, 50);
    EXPECT_EQ(a.spillCount(), 1);

    r.execute([&]
    {
        a.spillAndFinish(20, 100, 80);
        b.spillAndFinish(80, 0, 0);
    });
    a.waitSynced();
    b.waitSynced();
    r.execute([&]
    {
        EXPECT_EQ(outer->allocated, 100);
    });
    EXPECT_EQ(a.spillCount(), 2);
    EXPECT_EQ(a.lastSpillAtLeast(), 30);
    EXPECT_EQ(b.spillCount(), 0);
    r.expectSpillState({qa, inner, fair, outer, &t.scheduler}, 50, 30);
    r.expectSpillState({qb}, 0, 0);
}


TEST(SchedulerSpaceShared, SpillRemovalSettlesOutstandingWithZeroReclaimable)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 100000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();
    r.setSoftLimit(limit, 5000);

    SpillableAllocation b(queue, "b", 7000);

    {
        SpillableAllocation a(queue, "a", 8000);
        a.reportReclaimable(8000);
        r.sync();
        EXPECT_EQ(a.spillCount(), 1);
        EXPECT_EQ(a.lastSpillAtLeast(), 8000);

        b.reportReclaimable(7000);
        r.sync();
        EXPECT_EQ(b.spillCount(), 1u);
        EXPECT_EQ(b.lastSpillAtLeast(), 2000);
        a.reportReclaimable(0);
        r.expectSpillState({queue, limit, &t.scheduler}, 5000, 10000);
        a.setSize(0);
        r.expectSpillState({queue, limit, &t.scheduler}, 5000, 10000);
    }

    r.expectSpillState({queue, limit, &t.scheduler}, 5000, 2000);
    EXPECT_EQ(b.spillCount(), 1u);
}


TEST(SchedulerSpaceShared, SpillNestedLimitsShareOutstandingCredits)
{
    for (bool outer_first : {false, true})
    {
        SCOPED_TRACE(outer_first);
        SpaceSharedTest t;
        SpaceSharedResourceHolder r(t);
        auto * outer = r.addLimit("/", 100000);
        auto * outer_fair = r.addFair("/fair", outer);
        auto * inner = r.addLimit("/fair/limit", 100000, outer_fair);
        auto * inner_fair = r.addFair("/fair/limit/fair", inner);
        auto * queue = r.addQueueUnder("/fair/limit/fair/queue", inner_fair);
        r.registerResource();

        SpillableAllocation a(queue, "a", 8000);
        a.reportReclaimable(8000);
        r.sync();

        r.execute([&]
        {
            auto expect_credit = [&](ResourceCost reclaiming)
            {
                for (auto * node : std::initializer_list<ISpaceSharedNode *>{queue, inner_fair, inner, outer_fair, outer, &t.scheduler})
                {
                    SCOPED_TRACE(node->getPath());
                    EXPECT_EQ(node->reclaimable, 8000 - reclaiming);
                    EXPECT_EQ(node->reclaiming, reclaiming);
                }
            };

            (outer_first ? outer : inner)->updateSoftLimit(6000);
            EXPECT_EQ(a.spillCount(), 1);
            EXPECT_EQ(a.lastSpillAtLeast(), 2000);
            expect_credit(2000);

            (outer_first ? inner : outer)->updateSoftLimit(5000);
            EXPECT_EQ(a.spillCount(), 2);
            EXPECT_EQ(a.lastSpillAtLeast(), 1000);
            expect_credit(3000);
        });

        a.setSize(6000);
        a.finishSpill(3000, 6000);
        r.expectSpillState({queue, inner_fair, inner, outer_fair, outer, &t.scheduler}, 5000, 1000);
        EXPECT_EQ(a.spillCount(), 3);
        EXPECT_EQ(a.lastSpillAtLeast(), 1000);
    }
}

TEST(SchedulerSpaceShared, SpillSkipsFullyCommittedSubtree)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    auto * limit = r.addLimit("/", 100000);
    auto * fair = r.addFair("/fair", limit);
    auto * nested = r.addFair("/fair/nested", fair);
    auto * q1 = r.addQueueUnder("/fair/nested/q1", nested);
    auto * q2 = r.addQueueUnder("/fair/q2", fair);
    r.registerResource();

    SpillableAllocation a(q1, "a", 8000);
    SpillableAllocation b(q2, "b", 5000);
    a.reportReclaimable(2000);
    b.reportReclaimable(5000);
    r.sync();
    r.setSoftLimit(limit, 10000);

    EXPECT_EQ(a.spillCount(), 1);
    EXPECT_EQ(a.lastSpillAtLeast(), 2000);
    EXPECT_EQ(b.spillCount(), 1);
    EXPECT_EQ(b.lastSpillAtLeast(), 1000);
    r.expectSpillState({q1, nested}, 0, 2000);
    r.expectSpillState({q2}, 4000, 1000);
    r.expectSpillState({fair, limit, &t.scheduler}, 4000, 3000);
    r.execute([&]
    {
        String details;
        EXPECT_FALSE(q1->isReclaimable());
        EXPECT_FALSE(nested->isReclaimable());
        EXPECT_EQ(limit->selectAllocationToSpill(1, details), &b);
    });

    a.setSize(0);
    r.expectSpillState({q1, nested}, 0, 2000);
    r.expectSpillState({fair, limit, &t.scheduler}, 4000, 3000);
    a.finishSpill(2000, 0);
    r.expectSpillState({q1, nested}, 0, 0);
    r.expectSpillState({fair, limit, &t.scheduler}, 4000, 1000);
    EXPECT_EQ(b.spillCount(), 1);
}

TEST(SchedulerSpaceShared, SpillUnchangedReclaimableCompletionAndRemoval)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    auto * limit = r.addLimit("/", 100000);
    auto * queue = r.addQueue("/queue");
    r.registerResource();

    SpillableAllocation b(queue, "b", 6000);
    b.reportReclaimable(6000);
    {
        SpillableAllocation a(queue, "a", 8000);
        a.reportReclaimable(8000);
        r.execute([&]
        {
            EXPECT_EQ(queue->requestSpill(a, 3000), 3000);
        });
        r.expectSpillState({queue, limit, &t.scheduler}, 11000, 3000);

        a.finishSpill(1000, 8000);
        r.expectSpillState({queue, limit, &t.scheduler}, 12000, 2000);
        r.execute([&]
        {
            a.finishSpill(500, 8000);
            a.finishSpill(1500, 8000);
        });
        r.expectSpillState({queue, limit, &t.scheduler}, 14000, 0);

        r.execute([&]
        {
            EXPECT_EQ(queue->requestSpill(a, 9000), 8000);
            EXPECT_EQ(queue->requestSpill(a, 1000), 0);
            EXPECT_EQ(a.spillCount(), 2);
            EXPECT_EQ(a.lastSpillAtLeast(), 8000);
        });
        r.expectSpillState({queue, limit, &t.scheduler}, 6000, 8000);
        a.finishSpill(8000, 8000);
        r.expectSpillState({queue, limit, &t.scheduler}, 14000, 0);
        r.execute([&]
        {
            EXPECT_EQ(queue->requestSpill(b, 2000), 2000);
        });
    }

    r.expectSpillState({queue, limit, &t.scheduler}, 4000, 2000);
    EXPECT_EQ(b.spillCount(), 1);
    b.finishSpill(2000, 6000);
    r.expectSpillState({queue, limit, &t.scheduler}, 6000, 0);
}

/// Concurrency stress for the reclaimable/spill machinery: many query threads churn allocation sizes and
/// reclaimable reports across sibling queues while the workload sits around a small soft limit, so spill
/// signals fire concurrently with increases, decreases, re-keying, clamping and removals; meanwhile the
/// soft limit itself is repeatedly moved. Run under ThreadSanitizer this exercises every cross-thread path
/// of the feature: `setReclaimable` vs approvals, `checkSoftLimit` from all of its trigger sites, and
/// `spillAllocation` callbacks racing allocation owners.
TEST(SchedulerSpaceShared, ConcurrentSpillChurn)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 1000000000); // huge hard limit: no kills, only spills
    FairAllocation * fair = r.addFair("/fair", limit);
    constexpr size_t num_queues = 4;
    std::vector<AllocationQueue *> queues;
    for (size_t i = 0; i < num_queues; ++i)
        queues.push_back(r.addQueueUnder(fmt::format("/fair/q{}", i), fair));
    r.registerResource();
    r.setSoftLimit(limit, 1000); // small soft limit: almost always exceeded while threads run

    constexpr size_t num_threads = 8;
    constexpr size_t iterations = 50;
    std::atomic<size_t> total_spills{0};
    std::barrier<> start_barrier(num_threads + 1);

    std::vector<std::thread> threads;
    for (size_t th = 0; th < num_threads; ++th)
    {
        threads.emplace_back([&, th]
        {
            start_barrier.arrive_and_wait();
            AllocationQueue * queue = queues[th % num_queues];
            for (size_t i = 0; i < iterations; ++i)
            {
                SpillableAllocation a(queue, fmt::format("a_{}_{}", th, i), 5000 + th * 100);
                a.reportReclaimable(3000);
                a.setSize(8000 + i);
                a.reportReclaimable(6000);
                // Reply together with a pending decrease (the deferred re-evaluation path), shrinking
                // below the last report to exercise the clamp as well.
                a.spillAndFinish(/*spilled_bytes=*/ 6000 + i, a.takeSpillRequest(), /*reclaimable_total=*/ 1500);
                a.reportReclaimable(0);
                a.finishSpill(a.takeSpillRequest(), 1500);
                total_spills += a.spillCount();
                // Allocation destroyed here: exercises removal while possibly spill-signaled
            }
        });
    }

    // Concurrently move the soft limit up and down (as `CREATE OR REPLACE WORKLOAD` would).
    std::thread toggler([&]
    {
        start_barrier.arrive_and_wait();
        for (size_t i = 0; i < iterations; ++i)
        {
            r.setSoftLimit(limit, 500 + (i % 7) * 1000);
            std::this_thread::yield();
        }
        r.setSoftLimit(limit, 1000);
    });

    for (auto & thread : threads)
        thread.join();
    toggler.join();

    // With the soft limit far below the working set, spill signals must have fired.
    EXPECT_GT(total_spills.load(), 0u);

    // After all allocations are gone, every aggregate must return to zero (nothing leaks in the sets
    // either: destructors would trip on still-linked intrusive hooks).
    std::promise<std::pair<ResourceCost, ResourceCost>> p;
    auto fut = p.get_future();
    t.scheduler.event_queue.enqueue([&] { p.set_value({t.scheduler.reclaimable, t.scheduler.allocated}); });
    auto [reclaimable, allocated] = fut.get();
    EXPECT_EQ(reclaimable, 0);
    EXPECT_EQ(allocated, 0);
    r.expectSpillState({limit, fair, &t.scheduler}, 0, 0);
    for (auto * queue : queues)
        r.expectSpillState({queue}, 0, 0);
}


/// Reads `SCHED_PERF_ITERS` (default 1000: functional coverage). Set it large for a manual perf run,
/// ideally against a non-sanitizer release build (`build_release/src/unit_tests_dbms
/// --gtest_filter='*ReclaimablePerf*'`).
static size_t perfIters()
{
    if (const char * env = clickhouseGetEnv("SCHED_PERF_ITERS"))
    {
        if (Int64 v = strtoll(env, nullptr, 10); v > 0)
            return static_cast<size_t>(v);
    }
    return 1000;
}

static void reportPerf(const String & name, size_t ops, double seconds)
{
    double ops_per_sec = seconds > 0 ? static_cast<double>(ops) / seconds : 0.0;
    double ns_per_op = ops > 0 ? seconds * 1e9 / static_cast<double>(ops) : 0.0;
    fmt::print(stderr, "[ perf     ] {:<34} {:>9.1f} ns/op   {:>14.0f} ops/sec\n", name, ns_per_op, ops_per_sec);
}

/// Builds `limit -> fair^depth -> queue`; returns {limit, leaf queue}. `depth` internal fair nodes let us
/// measure how scheduler cost scales with hierarchy depth (number of internal nodes on the root-leaf path).
static std::pair<AllocationLimit *, AllocationQueue *> buildChain(SpaceSharedResourceHolder & r, size_t depth)
{
    AllocationLimit * limit = r.addLimit("/", 1000000000);
    ISpaceSharedNode * parent = limit;
    String path;
    for (size_t i = 0; i < depth; ++i)
    {
        path += fmt::format("/f{}", i);
        parent = r.addFair(path, parent);
    }
    AllocationQueue * queue = r.addQueueUnder(path + "/q", parent);
    return {limit, queue};
}

/// Isolates the pure scheduler-thread cost of `selectAllocationToSpill` (the spill victim descent): runs
/// the loop entirely on the scheduler thread, so there is no cross-thread round-trip or event-queue cost.
static double measureDescent(SpaceSharedTest & t, AllocationLimit * limit, size_t n)
{
    std::promise<double> pr;
    auto fut = pr.get_future();
    t.scheduler.event_queue.enqueue([&, limit, n]
    {
        String details;
        ResourceAllocation * sink = nullptr;
        Stopwatch sw;
        for (size_t i = 0; i < n; ++i)
            sink = limit->selectAllocationToSpill(1, details);
        double seconds = sw.elapsedSeconds();
        // EXPECT (not ASSERT): an early return here would skip set_value and deadlock fut.get() below,
        // turning a red test into a hung job. The check also keeps the loop from being optimized away.
        EXPECT_NE(sink, nullptr); // the tree is populated
        pr.set_value(seconds);
    });
    return fut.get();
}

/// Spill victim selection (`selectAllocationToSpill`) cost as a function of hierarchy DEPTH.
/// Expected O(depth): one reclaimable allocation, so each internal node just takes its set extremum.
TEST(SchedulerSpaceShared, ReclaimablePerfDescentByDepth)
{
    const size_t iters = perfIters();
    for (size_t depth : {0uz, 2uz, 8uz, 32uz})
    {
        SpaceSharedTest t;
        SpaceSharedResourceHolder r(t);
        auto [limit, queue] = buildChain(r, depth);
        r.registerResource();

        std::list<SpillableAllocation> allocs;
        allocs.emplace_back(queue, "a", 10000);
        allocs.back().reportReclaimable(5000);
        r.sync(); // ensure the reclaimable set is populated before measuring

        double seconds = measureDescent(t, limit, iters);
        reportPerf(fmt::format("descent depth={}", depth), iters, seconds);
    }
}

/// Spill victim selection cost as a function of WIDTH (sibling queues under one fair node), each holding a
/// reclaimable allocation. The reclaimable-filtered set is ordered, so taking its extremum stays about
/// constant regardless of width — this test demonstrates that spill selection does not degrade with the
/// number of sibling workloads.
TEST(SchedulerSpaceShared, ReclaimablePerfDescentByWidth)
{
    const size_t iters = perfIters();
    for (size_t width : {1uz, 16uz, 256uz})
    {
        SpaceSharedTest t;
        SpaceSharedResourceHolder r(t);
        AllocationLimit * limit = r.addLimit("/", 1000000000);
        FairAllocation * fair = r.addFair("/fair", limit);
        std::vector<AllocationQueue *> queues;
        for (size_t i = 0; i < width; ++i)
            queues.push_back(r.addQueueUnder(fmt::format("/fair/q{}", i), fair));
        r.registerResource();

        std::list<SpillableAllocation> allocs;
        for (size_t i = 0; i < width; ++i)
        {
            allocs.emplace_back(queues[i], fmt::format("a{}", i), 10000);
            allocs.back().reportReclaimable(5000);
        }
        r.sync();

        double seconds = measureDescent(t, limit, iters);
        reportPerf(fmt::format("descent width={}", width), iters, seconds);
    }
}

/// Spill victim selection cost as a function of the number of reclaimable ALLOCATIONS in a single queue.
/// The queue keeps them in an ordered set, so selecting the largest stays about constant regardless of N.
TEST(SchedulerSpaceShared, ReclaimablePerfDescentByAllocations)
{
    const size_t iters = perfIters();
    for (size_t count : {1uz, 100uz, 1000uz})
    {
        SpaceSharedTest t;
        SpaceSharedResourceHolder r(t);
        auto [limit, queue] = buildChain(r, 0);
        r.registerResource();

        std::list<SpillableAllocation> allocs;
        for (size_t i = 0; i < count; ++i)
        {
            allocs.emplace_back(queue, fmt::format("a{}", i), 10000);
            allocs.back().reportReclaimable(5000);
        }
        r.sync();

        double seconds = measureDescent(t, limit, iters);
        reportPerf(fmt::format("descent allocs={}", count), iters, seconds);
    }
}

/// End-to-end synchronous increase/decrease churn on one reclaimable allocation, swept over hierarchy
/// depth. Each `setSize` is a full round-trip through the scheduler thread (request, approve, propagate,
/// re-key the reclaimable set at every level), so this reflects realistic throughput including cross-thread
/// wakeup latency, not just the algorithmic cost.
TEST(SchedulerSpaceShared, ReclaimablePerfChurnByDepth)
{
    const size_t iters = perfIters();
    for (size_t depth : {0uz, 2uz, 8uz})
    {
        SpaceSharedTest t;
        SpaceSharedResourceHolder r(t);
        auto [limit, queue] = buildChain(r, depth);
        r.registerResource();
        (void)limit;

        SpillableAllocation a(queue, "a", 10000);
        a.reportReclaimable(5000); // reclaimable, so each resize also re-keys the reclaimable set
        r.sync();

        Stopwatch sw;
        for (size_t i = 0; i < iters; ++i)
        {
            a.setSize(20000);
            a.setSize(10000);
        }
        reportPerf(fmt::format("churn depth={}", depth), 2 * iters, sw.elapsedSeconds());
    }
}


/// A minimal allocation for driving the scheduler deterministically: requests are issued without waiting
/// (so several can be queued while the scheduler thread is parked) and kill signals are recorded. Lock
/// ordering mirrors `MemoryReservation`: AllocationQueue::mutex -> ManualAllocation::mutex.
struct ManualAllocation : public ResourceAllocation
{
    ManualAllocation(AllocationQueue * queue_, const String & name_, ResourceCost initial_size, Int32 eviction_score_ = 0)
        : ResourceAllocation(*queue_, name_, eviction_score_)
    {
        if (initial_size > 0)
            increase_enqueued = true;
        queue.insertAllocation(*this, initial_size); // scheduler thread may call back after this
        if (initial_size > 0) // Block until admitted, like MemoryReservation with reserve_memory > 0
        {
            std::unique_lock lock(mutex);
            cv.wait(lock, [this] { return !increase_enqueued || fail_reason; });
            if (fail_reason)
                std::rethrow_exception(fail_reason);
        }
    }

    ~ManualAllocation() override
    {
        {
            std::unique_lock lock(mutex);
            if (removed || fail_reason)
                return;
        }
        queue.removeAllocation(*this);
        std::unique_lock lock(mutex);
        cv.wait(lock, [this] { return removed || fail_reason; });
    }

    /// Requests an increase without waiting for the approval.
    void increaseAsync(ResourceCost size, bool non_evicting = false)
    {
        {
            std::unique_lock lock(mutex);
            increase_enqueued = true;
        }
        queue.increaseAllocation(*this, size, non_evicting);
    }

    /// Requests a decrease without waiting for the approval.
    void decreaseAsync(ResourceCost size)
    {
        {
            std::unique_lock lock(mutex);
            decrease_enqueued = true;
        }
        queue.decreaseAllocation(*this, size);
    }

    /// Waits until all requests issued so far are approved.
    void waitSynced()
    {
        std::unique_lock lock(mutex);
        cv.wait(lock, [this] { return fail_reason || (!increase_enqueued && !decrease_enqueued); });
        if (fail_reason)
            std::rethrow_exception(fail_reason);
    }

    size_t killCount()
    {
        std::unique_lock lock(mutex);
        return kills;
    }

    size_t refuseCount()
    {
        std::unique_lock lock(mutex);
        return refusals;
    }

    ResourceCost size()
    {
        std::unique_lock lock(mutex);
        return allocated_size;
    }

    /// Whether any increase was ever approved. An allocation that fails its own grow (self-kills) before it is
    /// served never sees one, which distinguishes "served last" from "grew then evicted".
    bool everIncreased()
    {
        std::unique_lock lock(mutex);
        return increased_ever;
    }

private: // interaction with the scheduler thread
    void increaseApproved(const IncreaseRequest & increase) override
    {
        std::unique_lock lock(mutex);
        allocated_size += increase.size;
        increased_ever = true;
        increase_enqueued = false;
        cv.notify_all();
    }

    void increaseRefused() override
    {
        std::unique_lock lock(mutex);
        ++refusals;
        increase_enqueued = false;
        cv.notify_all();
    }

    void decreaseApproved(const DecreaseRequest & decrease) override
    {
        std::unique_lock lock(mutex);
        allocated_size -= decrease.size;
        decrease_enqueued = false;
        if (decrease.removing_allocation)
            removed = true;
        cv.notify_all();
    }

    void allocationFailed(const std::exception_ptr & reason) override
    {
        std::unique_lock lock(mutex);
        fail_reason = reason;
        removed = true;
        allocated_size = 0;
        cv.notify_all();
    }

    void killAllocation(const std::exception_ptr &) override
    {
        std::unique_lock lock(mutex);
        ++kills;
        cv.notify_all();
    }

    void spillAllocation(ResourceCost) override {} // never a spill victim: reports no reclaimable memory

    std::mutex mutex;
    std::condition_variable cv;
    std::exception_ptr fail_reason;
    bool increase_enqueued = false;
    bool decrease_enqueued = false;
    bool removed = false;
    bool increased_ever = false;
    size_t kills = 0;
    size_t refusals = 0;
    ResourceCost allocated_size = 0;
};


/// An eviction must not be issued while a decrease is pending under the limit: `allocated` still contains
/// memory that is about to be released, so the kill may be unnecessary. Here `b`'s decrease frees exactly
/// the room `a`'s increase needs; both requests reach the scheduler in one activation (the scheduler
/// thread is parked while they are issued), so the eviction decision runs while the decrease is pending.
/// Without the fix the largest allocation (`a`) is killed even though no eviction was needed at all.
TEST(SchedulerSpaceShared, NoKillWhileDecreaseIsPending)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 10000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ManualAllocation a(queue, "a", 7000);
    ManualAllocation b(queue, "b", 3000);
    // At the limit exactly (10000): any increase overflows and triggers the eviction decision.

    // Park the scheduler so both requests below are queued before either is processed: they arrive in
    // one activation, and the eviction decision for the increase runs while the decrease is pending.
    std::promise<void> entered;
    std::promise<void> release;
    t.scheduler.event_queue.enqueue([&] { entered.set_value(); release.get_future().get(); });
    entered.get_future().get();

    b.decreaseAsync(3000); // releases enough room for the increase below
    a.increaseAsync(2000); // 10000 + 2000 > 10000: over the limit until b's decrease is applied

    release.set_value();

    // The decrease is approved first (total 7000), after which the increase fits (9000 <= 10000):
    // nobody needs to be evicted. Without the fix, `a` (the largest) is killed by its own increase
    // even though its increase is then approved anyway once the decrease lands.
    a.waitSynced();
    b.waitSynced();
    ASSERT_EQ(a.killCount(), 0u);
    ASSERT_EQ(b.killCount(), 0u);
    EXPECT_EQ(a.size(), 9000);
    EXPECT_EQ(b.size(), 0);
}


/// The reservation with the highest `eviction_score` is evicted first; among equal scores, the largest one.
/// With equal scores `big` is the victim; with a higher score the smaller `small` is.
TEST(SchedulerSpaceShared, MemoryEvictionScoreEvictsHighestThenLargest)
{
    for (Int32 small_score : {0, 100})
    {
        SpaceSharedTest t;
        SpaceSharedResourceHolder r(t);
        r.addLimit("/", 30000);
        AllocationQueue * queue = r.addQueue("/queue");
        r.registerResource();

        auto big = std::make_unique<ManualAllocation>(queue, "big", 15000, /* eviction_score = */ 0);
        auto small = std::make_unique<ManualAllocation>(queue, "small", 5000, small_score);
        ManualAllocation killer(queue, "killer", 10000, /* eviction_score = */ 0);
        auto & victim = small_score > 0 ? small : big;
        auto & survivor = small_score > 0 ? big : small;

        killer.increaseAsync(1000); // 30000 + 1000 > 30000

        // Bounded wait for the eviction signal, so a regression fails cleanly instead of hanging.
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (victim->killCount() == 0 && std::chrono::steady_clock::now() < deadline)
            std::this_thread::yield();
        ASSERT_EQ(victim->killCount(), 1u) << "small_score = " << small_score;
        EXPECT_EQ(survivor->killCount(), 0u);
        EXPECT_EQ(killer.killCount(), 0u);

        // The victim releases its memory, as a killed query does, which makes room for the increase.
        victim.reset();
        killer.waitSynced();
        EXPECT_EQ(killer.size(), 11000);
    }
}


/// A zero-size allocation is not counted in the hierarchy until its first increase is approved, but it can still be
/// selected as the victim of another request. Its removal must reach the limit, which then selects the next victim.
/// Here `zero` has the highest score, so it is evicted for `requester`'s grow first and frees nothing; `holder` is next.
TEST(SchedulerSpaceShared, ZeroSizeVictimRemovalClearsAllocationToKill)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 100);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    auto holder = std::make_unique<ManualAllocation>(queue, "holder", 60);
    ManualAllocation requester(queue, "requester", 10);
    auto zero = std::make_unique<ManualAllocation>(queue, "zero", 0, /* eviction_score = */ 100);

    auto wait_until = [](auto condition)
    {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
        while (!condition() && std::chrono::steady_clock::now() < deadline)
            std::this_thread::yield();
    };

    requester.increaseAsync(35); // 70 + 35 > 100
    wait_until([&] { return zero->killCount() > 0; });
    ASSERT_EQ(zero->killCount(), 1u);
    zero.reset();

    wait_until([&] { return holder->killCount() > 0; });
    ASSERT_EQ(holder->killCount(), 1u) << "The limit must select the next victim after the zero-size victim is removed";
    holder.reset();

    requester.waitSynced();
    EXPECT_EQ(requester.size(), 45);
    EXPECT_EQ(requester.killCount(), 0u);
}


/// A running `reserve_memory = 0` requester with a high `eviction_score`, growing under the workload limit next
/// to a lower-score memory holder, must fail its own grow rather than evict the holder. A zero-size allocation
/// is in the queue's running set from the start, so the requester takes part in `ByKey` by score and, carrying the
/// highest score, is selected as the victim of its own increase.
TEST(SchedulerSpaceShared, MemoryEvictionScoreZeroReserveRequesterSelfKillsBeforeLowerScorePeer)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 100);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    // `peer` holds memory at the default (low) score.
    ManualAllocation peer(queue, "peer", 50, /* eviction_score = */ 0);

    // Park the scheduler so the insert of `requester` and its grow are processed in a single activation.
    std::promise<void> entered;
    std::promise<void> release;
    t.scheduler.event_queue.enqueue([&] { entered.set_value(); release.get_future().get(); });
    entered.get_future().get();

    // `requester` reserves nothing but carries the highest score. Its grow of 60 takes the total (50 + 60)
    // over the 100 limit without exceeding the limit on its own (60 <= 100), so it is a real eviction
    // decision, not an impossible grow handled by `AllocationLimit`.
    ManualAllocation requester(queue, "requester", 0, /* eviction_score = */ 100);
    requester.increaseAsync(60);

    release.set_value();

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (requester.killCount() == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    ASSERT_EQ(requester.killCount(), 1u)
        << "The high-score zero-reserve requester must self-kill instead of evicting a lower-score peer";
    EXPECT_EQ(peer.killCount(), 0u) << "The lower-score memory holder must survive";
}


/// Grow order follows the same `ByKey` order as eviction: under contention the allocation with the lower
/// `eviction_score` is served first, even when it has the larger `fair_key`. Here `lo` has the lower score but the
/// larger grow and `hi` the higher score but the smaller grow. `lo` is served first; `hi`'s grow then cannot fit
/// and, being last in the order, fails its own request without ever growing. Ordering grows by `fair_key` alone
/// would serve `hi` first instead.
TEST(SchedulerSpaceShared, MemoryEvictionScoreLowerScoreGrowsFirst)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 100);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    // Park the scheduler so both grows are processed in a single activation, letting the ordering — not the
    // arrival timing — decide which grow is served first.
    std::promise<void> entered;
    std::promise<void> release;
    t.scheduler.event_queue.enqueue([&] { entered.set_value(); release.get_future().get(); });
    entered.get_future().get();

    // Both start running at zero size, so their grows below are their first (`Initial`) increases.
    ManualAllocation lo(queue, "lo", 0, /* eviction_score = */ 0);
    ManualAllocation hi(queue, "hi", 0, /* eviction_score = */ 100);
    lo.increaseAsync(70); // lower score, larger fair_key
    hi.increaseAsync(60); // higher score, smaller fair_key; 70 + 60 > 100, so only one grow fits

    release.set_value();

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (hi.killCount() == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    lo.waitSynced();

    EXPECT_EQ(lo.size(), 70) << "The lower-score allocation must be served first even with the larger fair_key";
    EXPECT_EQ(hi.killCount(), 1u) << "The higher-score allocation must fail its own grow";
    EXPECT_FALSE(hi.everIncreased()) << "The higher-score allocation must never grow — it is served last";
}


/// Spilling under the soft limit follows the same order as eviction: the reclaimable allocation with the
/// highest `eviction_score` is asked to spill first, even when it is smaller. Ordering by size alone would
/// pick `big`.
TEST(SchedulerSpaceShared, MemoryEvictionScoreSpillsHighestFirst)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 100000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();
    r.setSoftLimit(limit, 10000);

    SpillableAllocation big(queue, "big", 6000, /* eviction_score = */ 0);
    SpillableAllocation small_hi(queue, "small_hi", 3000, /* eviction_score = */ 100);
    big.reportReclaimable(6000);
    small_hi.reportReclaimable(3000);
    EXPECT_EQ(big.spillCount(), 0);
    EXPECT_EQ(small_hi.spillCount(), 0);

    big.setSize(8000); // 11000 > 10000
    r.sync();
    EXPECT_EQ(small_hi.spillCount(), 1);
    EXPECT_EQ(small_hi.lastSpillAtLeast(), 1000);
    EXPECT_EQ(big.spillCount(), 0);
}


/// An eviction selected for one request stays in flight when another request becomes current. The new request
/// waits for that release, unless it cannot fit even then: here `b`'s grow alone exceeds the limit, so `b` must fail
/// at once instead of waiting for `victim`, which was selected for `a` and has not released yet.
TEST(SchedulerSpaceShared, ImpossibleGrowSelfKillsWhileEvictionForAnotherRequestIsInFlight)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 100);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    auto victim = std::make_unique<ManualAllocation>(queue, "victim", 40, /* eviction_score = */ 100);
    ManualAllocation a(queue, "a", 50, /* eviction_score = */ 0);
    auto b = std::make_unique<ManualAllocation>(queue, "b", 5, /* eviction_score = */ -10);

    a.increaseAsync(20); // 95 + 20 > 100: `victim` (the highest score) is selected and keeps its memory for now
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (victim->killCount() == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    ASSERT_EQ(victim->killCount(), 1u);

    b->increaseAsync(200); // `b` has the lowest score, so its grow becomes the current one; 205 > 100 can never fit
    deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (b->killCount() == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    EXPECT_EQ(b->killCount(), 1u) << "An impossible grow must not wait for an eviction selected for another request";
    EXPECT_EQ(victim->killCount(), 1u);
    EXPECT_EQ(a.killCount(), 0u);

    // `victim` releases first; the limit then waits for `b`'s release instead of evicting anything else.
    victim.reset();
    r.sync();
    EXPECT_EQ(b->killCount(), 1u);
    EXPECT_EQ(a.killCount(), 0u);

    b.reset();
    deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (a.size() != 70 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    EXPECT_EQ(a.size(), 70);
    EXPECT_EQ(a.killCount(), 0u);
}


/// A non-evicting grow is refused, never turned into a self-kill, also when it cannot fit at all and an eviction for
/// another request is in flight. The refusal leaves that eviction and the request it was selected for intact.
TEST(SchedulerSpaceShared, NonEvictingImpossibleGrowIsRefusedWhileEvictionIsInFlight)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 100);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    auto victim = std::make_unique<ManualAllocation>(queue, "victim", 40, /* eviction_score = */ 100);
    ManualAllocation a(queue, "a", 50, /* eviction_score = */ 0);
    ManualAllocation b(queue, "b", 5, /* eviction_score = */ -10);

    a.increaseAsync(20); // 95 + 20 > 100: `victim` is selected and keeps its memory for now
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (victim->killCount() == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    ASSERT_EQ(victim->killCount(), 1u);

    b.increaseAsync(200, /*non_evicting=*/true); // `b` has the lowest score, so its grow becomes the current one
    deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (b.refuseCount() == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    EXPECT_EQ(b.refuseCount(), 1u);
    EXPECT_EQ(b.killCount(), 0u) << "A non-evicting grow must not kill its own requester";
    EXPECT_EQ(victim->killCount(), 1u);
    EXPECT_EQ(a.killCount(), 0u);

    victim.reset();
    deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (a.size() != 70 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    EXPECT_EQ(a.size(), 70);
    EXPECT_EQ(a.killCount(), 0u);
    EXPECT_EQ(b.killCount(), 0u);
    EXPECT_EQ(b.size(), 5);
}


/// Two impossible grows while an eviction is in flight: each requester is killed exactly once. `c` waits for the
/// release of `b` (the first self-kill) and is killed after it; when `victim` leaves, the limit waits for `c`.
TEST(SchedulerSpaceShared, ImpossibleGrowsWhileEvictionIsInFlightAreKilledOnce)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 100);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    auto victim = std::make_unique<ManualAllocation>(queue, "victim", 40, /* eviction_score = */ 100);
    ManualAllocation a(queue, "a", 45, /* eviction_score = */ 0);
    auto b = std::make_unique<ManualAllocation>(queue, "b", 5, /* eviction_score = */ -10);
    auto c = std::make_unique<ManualAllocation>(queue, "c", 5, /* eviction_score = */ -20);

    auto wait_kill = [](ManualAllocation & allocation, std::chrono::seconds timeout)
    {
        const auto deadline = std::chrono::steady_clock::now() + timeout;
        while (allocation.killCount() == 0 && std::chrono::steady_clock::now() < deadline)
            std::this_thread::yield();
    };

    a.increaseAsync(20); // 95 + 20 > 100: `victim` is selected and keeps its memory for now
    wait_kill(*victim, std::chrono::seconds(60));
    ASSERT_EQ(victim->killCount(), 1u);

    b->increaseAsync(200);
    wait_kill(*b, std::chrono::seconds(10));
    ASSERT_EQ(b->killCount(), 1u);

    c->increaseAsync(200); // `c` has the lowest score, so its impossible grow is now current
    r.sync();
    EXPECT_EQ(c->killCount(), 0u) << "Only one self-kill is in flight at a time";

    b.reset();
    wait_kill(*c, std::chrono::seconds(10));
    EXPECT_EQ(c->killCount(), 1u);

    victim.reset();
    r.sync();
    EXPECT_EQ(c->killCount(), 1u);
    EXPECT_EQ(a.killCount(), 0u);

    c.reset();
    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (a.size() != 65 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    EXPECT_EQ(a.size(), 65);
    EXPECT_EQ(a.killCount(), 0u);
}


/// An impossible grow — the requester's own reservation exceeds the limit, so no eviction can make it fit —
/// must fail the requester's own request rather than evict a peer. `AllocationLimit` (the limit-enforcing
/// node) selects the requester before descending to a victim.
TEST(SchedulerSpaceShared, MemoryEvictionScoreImpossibleGrowSelfKills)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 10000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    // `peer` holds a little memory and has the highest score; `killer` holds more and asks for a grow that
    // alone exceeds the 10000 limit.
    ManualAllocation peer(queue, "peer", 1000, /* eviction_score = */ 100);
    ManualAllocation killer(queue, "killer", 8000, /* eviction_score = */ 0);

    killer.increaseAsync(3000); // 8000 + 3000 = 11000 > 10000: the requester alone exceeds the limit

    const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (killer.killCount() == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    ASSERT_EQ(killer.killCount(), 1u) << "A requester whose grow exceeds the limit must self-kill";
    EXPECT_EQ(peer.killCount(), 0u) << "A peer must not be evicted for a grow that can never fit";
}


/// After a decrease, the fair node must re-select its next increase: the freed room goes to the child that now uses the least.
TEST(SchedulerSpaceShared, DecreaseRefreshesFairAdmission)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 10000);
    FairAllocation * fair = r.addFair("/fair", limit);
    AllocationQueue * qa = r.addQueueUnder("/fair/qa", fair);
    AllocationQueue * qb = r.addQueueUnder("/fair/qb", fair);
    r.registerResource();

    std::optional<ManualAllocation> a1(std::in_place, qa, "a1", 4000);
    std::optional<ManualAllocation> b1(std::in_place, qb, "b1", 6000); // The limit is full

    auto wait_pending = [&](AllocationQueue * queue)
    {
        while (true)
        {
            bool pending = false;
            r.execute([&] { pending = queue->increase && queue->increase->kind == IncreaseRequest::Kind::Pending; });
            if (pending)
                return;
            std::this_thread::sleep_for(std::chrono::milliseconds(1));
        }
    };

    // Constructors block until admitted, so pending allocations are created in threads
    std::optional<ManualAllocation> a2;
    std::optional<ManualAllocation> b2;
    std::thread a2_thread([&] { a2.emplace(qa, "a2", 3000); });
    wait_pending(qa); // `qa` is the candidate: 4000 < 6000
    std::thread b2_thread([&] { b2.emplace(qb, "b2", 3000); });
    wait_pending(qb);

    b1->decreaseAsync(3000); // `qb` now uses less: 3000 < 4000
    b1->waitSynced();

    // Wait until one pending allocation takes the freed room
    ResourceCost qa_allocated = 0;
    ResourceCost qb_allocated = 0;
    while (true)
    {
        r.execute([&] { qa_allocated = qa->allocated; qb_allocated = qb->allocated; });
        if (qa_allocated + qb_allocated == 10000)
            break;
        std::this_thread::sleep_for(std::chrono::milliseconds(1));
    }
    EXPECT_EQ(qb_allocated, 6000); // `b2` is admitted
    EXPECT_EQ(qa_allocated, 4000); // `a2` still waits
    EXPECT_EQ(a1->killCount(), 0u);
    EXPECT_EQ(b1->killCount(), 0u);

    b1.reset(); // Frees room for the other pending allocation
    a2_thread.join();
    b2_thread.join();
}

/// A decrease that changes the fair candidate must not evict while another decrease is still pending below the limit.
TEST(SchedulerSpaceShared, NoKillOnFairReselectionWhileDecreaseIsPending)
{
    for (bool nested : {false, true})
    {
        SCOPED_TRACE(nested ? "nested" : "flat");
        SpaceSharedTest t;
        SpaceSharedResourceHolder r(t);
        AllocationLimit * limit = r.addLimit("/", 10000);
        FairAllocation * fair = r.addFair("/fair", limit);
        if (nested)
            fair = r.addFair("/fair/inner", fair);
        AllocationQueue * qa = r.addQueueUnder("/fair/qa", fair);
        AllocationQueue * qb = r.addQueueUnder("/fair/qb", fair);
        r.registerResource();

        ManualAllocation a(qa, "a", 6000);
        ManualAllocation b(qb, "b", 4000);

        // Park the scheduler so that all requests below arrive in one activation
        std::promise<void> entered;
        std::promise<void> release;
        t.scheduler.event_queue.enqueue([&] { entered.set_value(); release.get_future().get(); });
        entered.get_future().get();

        b.decreaseAsync(1000);
        b.increaseAsync(3500);
        a.decreaseAsync(4000);
        a.increaseAsync(1000); // `a` is the candidate: 7000 < 7500

        release.set_value();

        // `b`'s decrease makes `b` the candidate (6500 < 7000) while `a`'s decrease is still pending.
        // Both decreases free enough room for both increases (9500 <= 10000): nobody is evicted.
        a.waitSynced();
        b.waitSynced();
        EXPECT_EQ(a.killCount(), 0u);
        EXPECT_EQ(b.killCount(), 0u);
        EXPECT_EQ(a.size(), 3000);
        EXPECT_EQ(b.size(), 6500);
    }
}

/// Approving a decrease can change which increase is processed next. The update that publishes the new
/// increase must also carry the next queued decrease: while the approval descends, every ancestor has
/// already cleared its decrease, so without it the limit evaluates the new increase as if no release were
/// pending. Here approving `b`'s decrease makes `b`'s grow the next increase (its key drops below `a`'s);
/// that grow overflows the limit until `d`'s queued decrease is applied, after which every grow fits.
TEST(SchedulerSpaceShared, NoKillWhenDecreaseApprovalReselectsIncrease)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 10000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ManualAllocation a(queue, "a", 3500);
    ManualAllocation b(queue, "b", 3500);
    ManualAllocation d(queue, "d", 3000);

    // Park the scheduler so all requests below arrive in one activation.
    std::promise<void> entered;
    std::promise<void> release;
    t.scheduler.event_queue.enqueue([&] { entered.set_value(); release.get_future().get(); });
    entered.get_future().get();

    b.decreaseAsync(1500);
    d.decreaseAsync(3000);
    a.increaseAsync(1000); // key 4500: the next increase until `b`'s decrease is approved
    b.increaseAsync(2000); // key 5500, then 4000 after `b`'s decrease: 8500 + 2000 > 10000 until `d` releases

    release.set_value();

    // After both decreases (5500) both grows fit (8500 <= 10000): nobody needs to be evicted.
    a.waitSynced();
    b.waitSynced();
    d.waitSynced();
    ASSERT_EQ(a.killCount(), 0u);
    ASSERT_EQ(b.killCount(), 0u);
    ASSERT_EQ(d.killCount(), 0u);
    EXPECT_EQ(a.size(), 4500);
    EXPECT_EQ(b.size(), 4000);
    EXPECT_EQ(d.size(), 0);
}


/// A workload-settings callback can run before the activation of requests that query threads have already
/// queued. When it publishes a newly selected increase, it must also publish the queued decrease; otherwise
/// the limit evaluates the grow as if no release were pending. Here `b`'s queued decrease makes `a`'s grow fit.
static void testNoKillWhenSettingsUpdatePublishesIncrease(std::function<void(AllocationQueue &)> settings_update)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    r.addLimit("/", 10000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ManualAllocation a(queue, "a", 7000);
    ManualAllocation b(queue, "b", 3000);

    // Park the scheduler, queue the settings callback first, then the requests (their activation runs after it).
    std::promise<void> entered;
    std::promise<void> release;
    t.scheduler.event_queue.enqueue([&] { entered.set_value(); release.get_future().get(); });
    entered.get_future().get();
    t.scheduler.event_queue.enqueue([&] { settings_update(*queue); });

    b.decreaseAsync(3000);
    a.increaseAsync(2000); // 10000 + 2000 > 10000 until `b`'s decrease is applied

    release.set_value();

    a.waitSynced();
    b.waitSynced();
    ASSERT_EQ(a.killCount(), 0u);
    ASSERT_EQ(b.killCount(), 0u);
    EXPECT_EQ(a.size(), 9000);
    EXPECT_EQ(b.size(), 0);
}

TEST(SchedulerSpaceShared, NoKillWhenSettingsUpdatePublishesIncrease)
{
    testNoKillWhenSettingsUpdatePublishesIncrease([](AllocationQueue & queue) { queue.updateQueueLimit(100); });
    testNoKillWhenSettingsUpdatePublishesIncrease([](AllocationQueue & queue) { queue.updateMinMaxAllocated(10000); });
}


/// An inner limit unblocks `a`'s grow while the outer limit is inside the approval of `b`'s decrease, so the outer
/// limit has no decrease of its own. The update must carry `c`'s queued decrease, after which everything fits.
TEST(SchedulerSpaceShared, NoKillWhenInnerLimitUnblocksIncrease)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * outer = r.addLimit("/", 10000);
    FairAllocation * fair = r.addFair("/fair", outer);
    AllocationLimit * inner = r.addLimit("/fair/inner", 5000, fair);
    AllocationQueue * q = r.addQueueUnder("/fair/inner/q", inner);
    AllocationQueue * q2 = r.addQueueUnder("/fair/q2", fair);
    r.registerResource();

    ManualAllocation a(q, "a", 2500);
    ManualAllocation b(q, "b", 2000);
    ManualAllocation c(q2, "c", 5500); // `outer` is full: 4500 + 5500

    // Park the scheduler so all requests below arrive in one activation.
    std::promise<void> entered;
    std::promise<void> release;
    t.scheduler.event_queue.enqueue([&] { entered.set_value(); release.get_future().get(); });
    entered.get_future().get();

    b.decreaseAsync(500);  // gives `inner` exactly the room `a` needs, `outer` still lacks 1000
    a.increaseAsync(1000); // 4500 + 1000 > 5000 at `inner`
    c.decreaseAsync(1000); // after it: 8500 + 1000 <= 10000 at `outer`
    release.set_value();

    a.waitSynced();
    b.waitSynced();
    c.waitSynced();
    EXPECT_EQ(a.killCount(), 0u);
    EXPECT_EQ(b.killCount(), 0u);
    EXPECT_EQ(c.killCount(), 0u);
    EXPECT_EQ(a.size(), 3500);
    EXPECT_EQ(b.size(), 1500);
    EXPECT_EQ(c.size(), 4500);
}

/// The limit is lowered after `a`'s grow is published and before `b`'s queued decrease is. The settings update must
/// publish the decrease although the increase did not change.
TEST(SchedulerSpaceShared, NoKillWhenLimitIsLoweredBeforeQueuedDecreaseIsPublished)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 12000);
    AllocationQueue * queue = r.addQueue("/queue");
    r.registerResource();

    ManualAllocation a(queue, "a", 7000);
    ManualAllocation b(queue, "b", 3000);

    std::promise<void> entered;
    std::promise<void> release;
    t.scheduler.event_queue.enqueue([&] { entered.set_value(); release.get_future().get(); });
    entered.get_future().get();

    a.increaseAsync(2000); // the activation publishes it: 10000 + 2000 <= 12000
    std::promise<void> between_entered;
    std::promise<void> between_release;
    t.scheduler.event_queue.enqueue([&] { between_entered.set_value(); between_release.get_future().get(); });
    t.scheduler.event_queue.enqueue([&] { limit->updateLimit(10000); });
    release.set_value();

    between_entered.get_future().get();
    b.decreaseAsync(3000); // its activation is queued after the settings update
    between_release.set_value();

    a.waitSynced();
    b.waitSynced();
    EXPECT_EQ(a.killCount(), 0u);
    EXPECT_EQ(b.killCount(), 0u);
    EXPECT_EQ(a.size(), 9000);
    EXPECT_EQ(b.size(), 0);
}


/// Two limits may select the same victim: the inner one for a request inside it, the outer one for a request
/// outside. The victim is asked to be killed once.
TEST(SchedulerSpaceShared, VictimOfNestedLimitsIsKilledOnce)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * outer = r.addLimit("/", 100);
    FairAllocation * fair = r.addFair("/fair", outer);
    AllocationLimit * inner = r.addLimit("/fair/inner", 60, fair);
    AllocationQueue * inner_queue = r.addQueueUnder("/fair/inner/queue", inner);
    AllocationQueue * outer_queue = r.addQueueUnder("/fair/queue", fair);
    r.registerResource();

    auto victim = std::make_unique<ManualAllocation>(inner_queue, "victim", 50);
    ManualAllocation inside(inner_queue, "inside", 5);
    ManualAllocation outside(outer_queue, "outside", 40);

    auto wait_until = [](auto condition)
    {
        const auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
        while (!condition() && std::chrono::steady_clock::now() < deadline)
            std::this_thread::yield();
    };

    inside.increaseAsync(10); // 55 + 10 > 60: the inner limit selects `victim`, which keeps its memory for now
    wait_until([&] { return victim->killCount() > 0; });
    ASSERT_EQ(victim->killCount(), 1u);

    outside.increaseAsync(10); // 95 + 10 > 100: the outer limit descends into the larger inner workload, to `victim`
    r.sync();
    EXPECT_EQ(victim->killCount(), 1u) << "An allocation must be asked to be killed once";

    victim.reset();
    wait_until([&] { return inside.size() == 15 && outside.size() == 50; });
    EXPECT_EQ(inside.size(), 15);
    EXPECT_EQ(outside.size(), 50);
    EXPECT_EQ(inside.killCount(), 0u);
    EXPECT_EQ(outside.killCount(), 0u);
}


/// Dropping the workload of a victim frees its memory, so the blocked increase that selected it must be granted.
TEST(SchedulerSpaceShared, BlockedIncreaseIsGrantedWhenVictimWorkloadIsDetached)
{
    SpaceSharedTest t;
    SpaceSharedResourceHolder r(t);
    AllocationLimit * limit = r.addLimit("/", 100);
    FairAllocation * fair = r.addFair("/fair", limit);
    AllocationQueue * queue = r.addQueueUnder("/fair/queue", fair);
    AllocationQueue * other = r.addQueueUnder("/fair/other", fair);
    r.registerResource();

    ManualAllocation victim(other, "victim", 60);
    ManualAllocation requester(queue, "requester", 30);

    requester.increaseAsync(20); // 90 + 20 > 100: `victim` is selected and keeps its memory for now
    auto deadline = std::chrono::steady_clock::now() + std::chrono::seconds(60);
    while (victim.killCount() == 0 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    ASSERT_EQ(victim.killCount(), 1u);

    r.execute([&] { fair->removeChild(other); }); // destroys `other`, failing `victim`

    deadline = std::chrono::steady_clock::now() + std::chrono::seconds(10);
    while (requester.size() != 50 && std::chrono::steady_clock::now() < deadline)
        std::this_thread::yield();
    EXPECT_EQ(requester.size(), 50) << "The blocked increase must be re-evaluated after the victim's workload is detached";
    EXPECT_EQ(requester.killCount(), 0u);
}

TEST(SchedulerSpaceShared, ExceptionInSchedulerThreadTerminates)
{
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_DEATH(
    {
        SpaceSharedScheduler scheduler;
        scheduler.start(ThreadName::TEST_SCHEDULER);
        scheduler.event_queue.enqueue([] { throw std::runtime_error("Test exception in the scheduler thread"); });
        std::this_thread::sleep_for(std::chrono::seconds(60));
    }, "Test exception in the scheduler thread");
}

TEST(SchedulerSpaceShared, MemoryTrackerDoesNotThrowInSchedulerThread)
{
    SpaceSharedTest t;
    std::promise<bool> blocked;
    t.scheduler.event_queue.enqueue([&]
    {
        blocked.set_value(LockMemoryExceptionInThread::isBlocked(VariableContext::Global, /* fault_injection = */ true));
    });
    EXPECT_TRUE(blocked.get_future().get());
}


/// A self-deadlocked scheduler thread holds `AllocationQueue::mutex` forever, so nothing can be torn down after a timeout.
/// Hence the scenario runs in a child process that exits instead.
[[noreturn]] static void runScenarioInChild(const std::function<void()> & scenario)
{
    std::promise<void> done;
    auto done_future = done.get_future();
    std::thread([&] { scenario(); done.set_value(); }).detach();
    if (done_future.wait_for(std::chrono::seconds(60)) != std::future_status::ready)
    {
        std::cerr << "The scenario did not finish in 60 seconds: the scheduler thread is likely deadlocked\n";
        std::_Exit(1);
    }
    std::_Exit(testing::Test::HasFailure() ? 1 : 0);
}

static void expectScenarioFinishes(const std::function<void()> & scenario)
{
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";
    EXPECT_EXIT(runScenarioInChild(scenario), ::testing::ExitedWithCode(0), "");
}

/// The demand exceeds the limit, so the scheduler evicts `a` or `b`. Release the victim, as a killed query does, and wait
/// until the requests of the other one are approved.
static void releaseVictimAndSync(std::unique_ptr<ManualAllocation> & a, std::unique_ptr<ManualAllocation> & b)
{
    while (a->killCount() == 0 && b->killCount() == 0)
        std::this_thread::yield();
    bool a_killed = a->killCount() > 0;
    (a_killed ? a : b).reset();
    (a_killed ? b : a)->waitSynced();
}

/// Approving `b`'s decrease moves its increase ahead of `a`'s, and it does not fit, so `AllocationLimit` selects a victim in
/// the same queue. Publishing that increase under the queue lock would self-deadlock (#125116).
TEST(SchedulerSpaceSharedDeathTest, NoDeadlockOnDecreaseApproval)
{
    expectScenarioFinishes([]
    {
        SpaceSharedTest t;
        SpaceSharedResourceHolder r(t);
        r.addLimit("/", 10000);
        AllocationQueue * queue = r.addQueue("/queue");
        r.registerResource();
        auto a = std::make_unique<ManualAllocation>(queue, "a", 6000);
        auto b = std::make_unique<ManualAllocation>(queue, "b", 3000);

        // Park the scheduler so that the requests below arrive in one activation
        std::promise<void> entered;
        std::promise<void> release;
        t.scheduler.event_queue.enqueue([&] { entered.set_value(); release.get_future().get(); });
        entered.get_future().get();

        a->increaseAsync(1000); // 6000 + 1000: processed first, fits exactly
        b->increaseAsync(5000); // 3000 + 5000
        b->decreaseAsync(2000); // 1000 + 5000 after approval, ahead of `a`; 7000 + 5000 does not fit
        release.set_value();

        releaseVictimAndSync(a, b);
    });
}

/// Workload settings updates run on the scheduler thread. If one runs after `a` requested an increase but before the queue
/// activation published it, `update` publishes it; it does not fit, so `AllocationLimit` selects a victim in the same queue.
/// Publishing it under the queue lock would self-deadlock (#125116).
static void expectNoDeadlockOnStaleIncrease(const std::function<void(AllocationLimit &, AllocationQueue &)> & update)
{
    expectScenarioFinishes([&]
    {
        SpaceSharedTest t;
        SpaceSharedResourceHolder r(t);
        AllocationLimit * limit = r.addLimit("/", 10000);
        AllocationQueue * queue = r.addQueue("/queue");
        r.registerResource();
        auto a = std::make_unique<ManualAllocation>(queue, "a", 6000);
        auto b = std::make_unique<ManualAllocation>(queue, "b", 4000);

        std::promise<void> entered;
        std::promise<void> release;
        t.scheduler.event_queue.enqueue([&] { entered.set_value(); release.get_future().get(); });
        entered.get_future().get();

        t.scheduler.event_queue.enqueue([&] { update(*limit, *queue); }); // processed before the activation of the increase below
        a->increaseAsync(1000); // 10000 + 1000 does not fit
        release.set_value();

        releaseVictimAndSync(a, b);
    });
}

TEST(SchedulerSpaceSharedDeathTest, NoDeadlockOnLimitUpdate)
{
    // Any settings update of a workload with `max_memory` re-applies the limit, even an unchanged one
    expectNoDeadlockOnStaleIncrease([](AllocationLimit & limit, AllocationQueue &) { limit.updateLimit(10000); });
}

TEST(SchedulerSpaceSharedDeathTest, NoDeadlockOnQueueLimitUpdate)
{
    expectNoDeadlockOnStaleIncrease([](AllocationLimit &, AllocationQueue & queue) { queue.updateQueueLimit(100); });
}
