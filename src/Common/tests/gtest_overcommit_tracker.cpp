#include <gtest/gtest.h>
#include <array>
#include <atomic>
#include <chrono>
#include <future>
#include <limits>
#include <shared_mutex>
#include <thread>
#include <vector>

#include <Common/CurrentMemoryTracker.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/OvercommitTracker.h>
#include <Common/ThreadStatus.h>
#include <Interpreters/ProcessList.h>

using namespace std::chrono_literals;
using namespace DB;

template <typename BaseTracker>
struct OvercommitTrackerForTest : BaseTracker
{
    template <typename ...Ts>
    explicit OvercommitTrackerForTest(Ts && ...args)
        : BaseTracker(std::move(args)...)
    {
        limited.setHardLimit(LIMIT);
        limited.setOvercommitTracker(this);
        limited.adjustWithUntrackedMemory(LIMIT);
    }

    /// The usage is at the limit at first, so an allocation waits until as many bytes are freed.
    OvercommitResult allocate(MemoryTracker * query, Int64 size)
    {
        limited.adjustWithUntrackedMemory(size);
        auto result = BaseTracker::needToStopQuery(query, size, limited);
        if (result != OvercommitResult::MEMORY_FREED)
            limited.adjustWithUntrackedMemory(-size);
        return result;
    }

    size_t countWaiters()
    {
        std::shared_lock lock(BaseTracker::overcommit_m);
        return BaseTracker::waiters.size();
    }

    void waitForWaiters(size_t count)
    {
        for (size_t i = 0; i < 10'000; ++i)
        {
            if (countWaiters() >= count)
                return;
            std::this_thread::sleep_for(1ms);
        }
        ADD_FAILURE() << "the allocations do not wait";
    }

    /// `query` ends, and `next` is the one to pick if somebody still waits.
    void stop(MemoryTracker * query, MemoryTracker * next = nullptr)
    {
        setCandidate(next);
        BaseTracker::onQueryStop(query);
    }

    void free(Int64 size)
    {
        limited.adjustWithUntrackedMemory(-size);
    }

    void restoreUsage()
    {
        limited.adjustWithUntrackedMemory(LIMIT - limited.get());
    }

    void setCandidate(MemoryTracker * candidate)
    {
        tracker = candidate;
    }

    /// Ready once a query has been picked, which is the point from which a release can no longer be
    /// missed: the picking thread holds `overcommit_m` from here until it enters the wait.
    /// Arms for the next pick, so call it while no query waits.
    std::future<void> getSelectionFuture()
    {
        query_selected = {};
        selection_signalled = false;
        return query_selected.get_future();
    }

protected:
    void pickQueryToExcludeImpl() override
    {
        BaseTracker::picked_tracker = tracker;
        /// One-shot: `reset` lets a tracker be picked again, and a second `set_value` would throw.
        if (!selection_signalled.exchange(true))
            query_selected.set_value();
    }

    std::atomic<MemoryTracker *> tracker = nullptr;

private:
    static constexpr Int64 LIMIT = 10000;

    MemoryTracker limited{
        nullptr,
        std::is_same_v<BaseTracker, GlobalOvercommitTracker> ? VariableContext::Global : VariableContext::User,
        /*log_peak_memory_usage_in_destructor_=*/ false};
    std::promise<void> query_selected;
    std::atomic<bool> selection_signalled = false;
};

using UserOvercommitTrackerForTest = OvercommitTrackerForTest<UserOvercommitTracker>;
using GlobalOvercommitTrackerForTest = OvercommitTrackerForTest<GlobalOvercommitTracker>;

static constexpr UInt64 WAIT_TIME = 4'000'000;

/// For a wait that must not end by itself in a test that passes.
static constexpr UInt64 LONG_WAIT_TIME = 60'000'000;

template <typename T>
void free_not_continue_test(T & overcommit_tracker)
{
    static constexpr size_t THREADS = 5;
    std::vector<MemoryTracker> trackers(THREADS);
    for (auto & tracker : trackers)
        tracker.setOvercommitWaitingTime(WAIT_TIME);

    std::atomic<int> need_to_stop = 0;
    std::vector<std::thread> threads;
    threads.reserve(THREADS);

    MemoryTracker picked;
    picked.setOvercommitWaitingTime(WAIT_TIME);
    overcommit_tracker.setCandidate(&picked);

    for (size_t i = 0; i < THREADS; ++i)
    {
        threads.push_back(std::thread(
            [&, i]()
            {
                if (overcommit_tracker.allocate(&trackers[i], 100) != OvercommitResult::MEMORY_FREED)
                    ++need_to_stop;
            }
        ));
    }

    std::thread(
        [&]()
        {
            overcommit_tracker.waitForWaiters(THREADS);
            overcommit_tracker.free(50);
        }
    ).join();

    for (auto & thread : threads)
    {
        thread.join();
    }

    ASSERT_EQ(need_to_stop, THREADS);
}

TEST(OvercommitTracker, UserFreeNotContinue)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest user_overcommit_tracker(&process_list, &user_process_list);
    free_not_continue_test(user_overcommit_tracker);
}

TEST(OvercommitTracker, GlobalFreeNotContinue)
{
    ProcessList process_list;
    GlobalOvercommitTrackerForTest global_overcommit_tracker(&process_list);
    free_not_continue_test(global_overcommit_tracker);
}

template <typename T>
void free_continue_test(T & overcommit_tracker)
{
    static constexpr size_t THREADS = 5;
    std::vector<MemoryTracker> trackers(THREADS);
    for (auto & tracker : trackers)
        tracker.setOvercommitWaitingTime(WAIT_TIME);
    std::atomic<int> need_to_stop = 0;
    std::vector<std::thread> threads;
    threads.reserve(THREADS);

    MemoryTracker picked;
    picked.setOvercommitWaitingTime(WAIT_TIME);
    overcommit_tracker.setCandidate(&picked);

    for (size_t i = 0; i < THREADS; ++i)
    {
        threads.push_back(std::thread(
            [&, i]()
            {
                if (overcommit_tracker.allocate(&trackers[i], 100) != OvercommitResult::MEMORY_FREED)
                    ++need_to_stop;
            }
        ));
    }

    std::thread(
        [&]()
        {
            overcommit_tracker.waitForWaiters(THREADS);
            overcommit_tracker.free(5000);
        }
    ).join();

    for (auto & thread : threads)
    {
        thread.join();
    }

    ASSERT_EQ(need_to_stop, 0);
}

TEST(OvercommitTracker, UserFreeContinue)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest user_overcommit_tracker(&process_list, &user_process_list);
    free_continue_test(user_overcommit_tracker);
}

TEST(OvercommitTracker, GlobalFreeContinue)
{
    ProcessList process_list;
    GlobalOvercommitTrackerForTest global_overcommit_tracker(&process_list);
    free_continue_test(global_overcommit_tracker);
}

template <typename T>
void free_continue_and_alloc_test(T & overcommit_tracker)
{
    static constexpr size_t THREADS = 5;
    std::vector<MemoryTracker> trackers(THREADS);
    for (auto & tracker : trackers)
        tracker.setOvercommitWaitingTime(WAIT_TIME);
    std::atomic<int> need_to_stop = 0;
    std::vector<std::thread> threads;
    threads.reserve(THREADS);

    MemoryTracker picked;
    picked.setOvercommitWaitingTime(WAIT_TIME);
    overcommit_tracker.setCandidate(&picked);

    for (size_t i = 0; i < THREADS; ++i)
    {
        threads.push_back(std::thread(
            [&, i]()
            {
                if (overcommit_tracker.allocate(&trackers[i], 100) != OvercommitResult::MEMORY_FREED)
                    ++need_to_stop;
            }
        ));
    }

    bool stopped_next = false;
    std::thread(
        [&]()
        {
            MemoryTracker failed;
            failed.setOvercommitWaitingTime(WAIT_TIME);
            overcommit_tracker.waitForWaiters(THREADS);
            overcommit_tracker.free(500);
            stopped_next = overcommit_tracker.allocate(&failed, 100) != OvercommitResult::MEMORY_FREED;
        }
    ).join();

    for (auto & thread : threads)
    {
        thread.join();
    }

    ASSERT_EQ(need_to_stop, 0);
    ASSERT_EQ(stopped_next, true);
}

TEST(OvercommitTracker, UserFreeContinueAndAlloc)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest user_overcommit_tracker(&process_list, &user_process_list);
    free_continue_and_alloc_test(user_overcommit_tracker);
}

TEST(OvercommitTracker, GlobalFreeContinueAndAlloc)
{
    ProcessList process_list;
    GlobalOvercommitTrackerForTest global_overcommit_tracker(&process_list);
    free_continue_and_alloc_test(global_overcommit_tracker);
}

template <typename T>
void free_continue_and_alloc_2_test(T & overcommit_tracker)
{
    static constexpr size_t THREADS = 5;
    std::vector<MemoryTracker> trackers(THREADS);
    for (auto & tracker : trackers)
        tracker.setOvercommitWaitingTime(WAIT_TIME);
    std::atomic<int> need_to_stop = 0;
    std::vector<std::thread> threads;
    threads.reserve(THREADS);

    MemoryTracker picked;
    picked.setOvercommitWaitingTime(WAIT_TIME);
    overcommit_tracker.setCandidate(&picked);

    for (size_t i = 0; i < THREADS; ++i)
    {
        threads.push_back(std::thread(
            [&, i]()
            {
                if (overcommit_tracker.allocate(&trackers[i], 100) != OvercommitResult::MEMORY_FREED)
                    ++need_to_stop;
            }
        ));
    }

    bool stopped_next = false;
    std::promise<void> first_freed;
    threads.push_back(std::thread(
        [&]()
        {
            MemoryTracker failed;
            failed.setOvercommitWaitingTime(WAIT_TIME);
            overcommit_tracker.waitForWaiters(THREADS);
            overcommit_tracker.free(500);
            first_freed.set_value();
            stopped_next = overcommit_tracker.allocate(&failed, 100) != OvercommitResult::MEMORY_FREED;
        }
    ));

    threads.push_back(std::thread(
        [&]()
        {
            first_freed.get_future().wait();
            overcommit_tracker.waitForWaiters(1);
            overcommit_tracker.free(90);
        }
    ));

    for (auto & thread : threads)
    {
        thread.join();
    }

    ASSERT_EQ(need_to_stop, 0);
    ASSERT_EQ(stopped_next, true);
}

TEST(OvercommitTracker, UserFreeContinueAndAlloc2)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest user_overcommit_tracker(&process_list, &user_process_list);
    free_continue_and_alloc_2_test(user_overcommit_tracker);
}

TEST(OvercommitTracker, GlobalFreeContinueAndAlloc2)
{
    ProcessList process_list;
    GlobalOvercommitTrackerForTest global_overcommit_tracker(&process_list);
    free_continue_and_alloc_2_test(global_overcommit_tracker);
}

template <typename T>
void free_continue_and_alloc_3_test(T & overcommit_tracker)
{
    static constexpr size_t THREADS = 5;
    std::vector<MemoryTracker> trackers(THREADS);
    for (auto & tracker : trackers)
        tracker.setOvercommitWaitingTime(WAIT_TIME);
    std::atomic<int> need_to_stop = 0;
    std::vector<std::thread> threads;
    threads.reserve(THREADS);

    MemoryTracker picked;
    picked.setOvercommitWaitingTime(WAIT_TIME);
    overcommit_tracker.setCandidate(&picked);

    for (size_t i = 0; i < THREADS; ++i)
    {
        threads.push_back(std::thread(
            [&, i]()
            {
                if (overcommit_tracker.allocate(&trackers[i], 100) != OvercommitResult::MEMORY_FREED)
                    ++need_to_stop;
            }
        ));
    }

    bool stopped_next = false;
    std::promise<void> first_freed;
    threads.push_back(std::thread(
        [&]()
        {
            MemoryTracker failed;
            failed.setOvercommitWaitingTime(WAIT_TIME);
            overcommit_tracker.waitForWaiters(THREADS);
            overcommit_tracker.free(500);
            first_freed.set_value();
            stopped_next = overcommit_tracker.allocate(&failed, 100) != OvercommitResult::MEMORY_FREED;
        }
    ));

    threads.push_back(std::thread(
        [&]()
        {
            first_freed.get_future().wait();
            overcommit_tracker.waitForWaiters(1);
            overcommit_tracker.free(100);
        }
    ));

    for (auto & thread : threads)
    {
        thread.join();
    }

    ASSERT_EQ(need_to_stop, 0);
    ASSERT_EQ(stopped_next, false);
}

TEST(OvercommitTracker, UserFreeContinueAndAlloc3)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest user_overcommit_tracker(&process_list, &user_process_list);
    free_continue_and_alloc_3_test(user_overcommit_tracker);
}

TEST(OvercommitTracker, GlobalFreeContinueAndAlloc3)
{
    ProcessList process_list;
    GlobalOvercommitTrackerForTest global_overcommit_tracker(&process_list);
    free_continue_and_alloc_3_test(global_overcommit_tracker);
}

template <typename T>
void free_continue_2_test(T & overcommit_tracker)
{
    static constexpr size_t THREADS = 5;
    std::vector<MemoryTracker> trackers(THREADS);
    for (auto & tracker : trackers)
        tracker.setOvercommitWaitingTime(WAIT_TIME);
    std::atomic<int> need_to_stop = 0;
    std::vector<std::thread> threads;
    threads.reserve(THREADS);

    MemoryTracker picked;
    picked.setOvercommitWaitingTime(WAIT_TIME);
    overcommit_tracker.setCandidate(&picked);

    for (size_t i = 0; i < THREADS; ++i)
    {
        threads.push_back(std::thread(
            [&, i]()
            {
                if (overcommit_tracker.allocate(&trackers[i], 100) != OvercommitResult::MEMORY_FREED)
                    ++need_to_stop;
            }
        ));
    }

    std::thread(
        [&]()
        {
            overcommit_tracker.waitForWaiters(THREADS);
            overcommit_tracker.free(300);
        }
    ).join();

    for (auto & thread : threads)
    {
        thread.join();
    }

    ASSERT_EQ(need_to_stop, 2);
}

TEST(OvercommitTracker, UserFreeContinue2)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest user_overcommit_tracker(&process_list, &user_process_list);
    free_continue_2_test(user_overcommit_tracker);
}

TEST(OvercommitTracker, GlobalFreeContinue2)
{
    ProcessList process_list;
    GlobalOvercommitTrackerForTest global_overcommit_tracker(&process_list);
    free_continue_2_test(global_overcommit_tracker);
}

template <typename T>
void query_stop_not_continue_test(T & overcommit_tracker)
{
    std::atomic<int> need_to_stop = 0;

    MemoryTracker picked;
    picked.setOvercommitWaitingTime(WAIT_TIME);
    overcommit_tracker.setCandidate(&picked);

    MemoryTracker another;
    another.setOvercommitWaitingTime(WAIT_TIME);
    auto thread = std::thread(
        [&]()
        {
            if (overcommit_tracker.allocate(&another, 100) != OvercommitResult::MEMORY_FREED)
                ++need_to_stop;
        }
    );
    overcommit_tracker.waitForWaiters(1);
    overcommit_tracker.stop(&picked);
    thread.join();

    ASSERT_EQ(need_to_stop, 1);
}

TEST(OvercommitTracker, UserQueryStopNotContinue)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest user_overcommit_tracker(&process_list, &user_process_list);
    query_stop_not_continue_test(user_overcommit_tracker);
}

TEST(OvercommitTracker, GlobalQueryStopNotContinue)
{
    ProcessList process_list;
    GlobalOvercommitTrackerForTest global_overcommit_tracker(&process_list);
    query_stop_not_continue_test(global_overcommit_tracker);
}

/// The picked query frees `freed` and stops, but the waiting query needs 100. Another 50 are freed after that, when the next
/// query is picked if there is one.
template <typename T>
OvercommitResult free_and_query_stop(T & overcommit_tracker, Int64 freed, bool pick_next_query)
{
    MemoryTracker picked;
    MemoryTracker next_picked;
    MemoryTracker waiting;
    for (auto * tracker : {&picked, &next_picked, &waiting})
        tracker->setOvercommitWaitingTime(LONG_WAIT_TIME);

    overcommit_tracker.setCandidate(&picked);
    auto query_selected = overcommit_tracker.getSelectionFuture();
    auto wait_result = std::async(std::launch::async, [&] { return overcommit_tracker.allocate(&waiting, 100); });
    query_selected.wait();

    overcommit_tracker.free(freed);
    overcommit_tracker.stop(&picked, pick_next_query ? &next_picked : nullptr);
    if (pick_next_query)
    {
        overcommit_tracker.free(50);
        overcommit_tracker.stop(&next_picked);
    }

    auto result = wait_result.get();
    overcommit_tracker.restoreUsage();
    return result;
}

template <typename T>
void free_and_query_stop_test(T & overcommit_tracker)
{
    /// Rounds share the tracker: a release must not leak into the next round either.
    for (size_t round = 0; round < 100; ++round)
    {
        ASSERT_EQ(free_and_query_stop(overcommit_tracker, 100, false), OvercommitResult::MEMORY_FREED);
        ASSERT_EQ(free_and_query_stop(overcommit_tracker, 50, false), OvercommitResult::NOT_ENOUGH_FREED);
        ASSERT_EQ(free_and_query_stop(overcommit_tracker, 100, true), OvercommitResult::MEMORY_FREED);
        ASSERT_EQ(free_and_query_stop(overcommit_tracker, 50, true), OvercommitResult::MEMORY_FREED);
    }
}

TEST(OvercommitTracker, UserFreeAndQueryStop)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest user_overcommit_tracker(&process_list, &user_process_list);
    free_and_query_stop_test(user_overcommit_tracker);
}

TEST(OvercommitTracker, GlobalFreeAndQueryStop)
{
    ProcessList process_list;
    GlobalOvercommitTrackerForTest global_overcommit_tracker(&process_list);
    free_and_query_stop_test(global_overcommit_tracker);
}

TEST(OvercommitTracker, WaitingTimeKeepsItsSignAndMagnitude)
{
    MemoryTracker tracker;

    /// Zero is reserved for "overcommit waiting is off", and an in-range wait must survive untouched.
    tracker.setOvercommitWaitingTime(0);
    EXPECT_EQ(tracker.getOvercommitWaitingTime(), 0us);
    tracker.setOvercommitWaitingTime(500);
    EXPECT_EQ(tracker.getOvercommitWaitingTime(), 500us);
    tracker.setOvercommitWaitingTime(WAIT_TIME);
    EXPECT_EQ(tracker.getOvercommitWaitingTime(), std::chrono::microseconds(WAIT_TIME));

    /// Two years is representable, so it must not be shortened.
    static constexpr UInt64 two_years = 2ULL * 365 * 24 * 60 * 60 * 1'000'000;
    tracker.setOvercommitWaitingTime(two_years);
    EXPECT_EQ(tracker.getOvercommitWaitingTime(), std::chrono::microseconds(two_years));

    /// Above the signed range an unsigned argument would arrive negative, i.e. already expired.
    tracker.setOvercommitWaitingTime(std::numeric_limits<UInt64>::max());
    EXPECT_EQ(tracker.getOvercommitWaitingTime(), std::chrono::microseconds::max());
    tracker.setOvercommitWaitingTime(1ULL << 63);
    EXPECT_EQ(tracker.getOvercommitWaitingTime(), std::chrono::microseconds::max());
}

/// A wait this long cannot elapse during the test, so a query that stops waiting has lost the
/// requested duration rather than served it.
static void out_of_range_waiting_time_test(UInt64 waiting_time)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest overcommit_tracker(&process_list, &user_process_list);

    MemoryTracker picked;
    picked.setOvercommitWaitingTime(waiting_time);
    overcommit_tracker.setCandidate(&picked);

    MemoryTracker waiting;
    waiting.setOvercommitWaitingTime(waiting_time);
    auto query_selected = overcommit_tracker.getSelectionFuture();
    auto wait_result = std::async(std::launch::async, [&]
    {
        return overcommit_tracker.allocate(&waiting, 100);
    });

    query_selected.wait();
    EXPECT_EQ(wait_result.wait_for(100ms), std::future_status::timeout);

    overcommit_tracker.stop(&picked);
    EXPECT_EQ(wait_result.get(), OvercommitResult::NOT_ENOUGH_FREED);
}

TEST(OvercommitTracker, WaitHonoursDurationAboveNanosecondRange)
{
    /// The smallest count whose conversion to nanoseconds does not fit into a signed 64-bit count.
    out_of_range_waiting_time_test(9'223'372'036'854'776);
}

TEST(OvercommitTracker, WaitHonoursDurationAboveSignedRange)
{
    out_of_range_waiting_time_test(std::numeric_limits<UInt64>::max());
}

TEST(OvercommitTracker, MemoryFreedBeforeWait)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest overcommit_tracker(&process_list, &user_process_list);

    MemoryTracker picked;
    overcommit_tracker.setCandidate(&picked);
    MemoryTracker query;
    query.setOvercommitWaitingTime(WAIT_TIME);

    overcommit_tracker.free(100);
    EXPECT_EQ(overcommit_tracker.allocate(&query, 100), OvercommitResult::MEMORY_FREED);
}

/// An allocation that stops waiting must not end the waiting of the others, even if they ask for zero bytes.
TEST(OvercommitTracker, TimeoutKeepsOthersWaiting)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest overcommit_tracker(&process_list, &user_process_list);

    MemoryTracker picked;
    overcommit_tracker.setCandidate(&picked);
    MemoryTracker patient;
    patient.setOvercommitWaitingTime(LONG_WAIT_TIME);
    MemoryTracker impatient;
    impatient.setOvercommitWaitingTime(10'000);

    overcommit_tracker.free(-100);
    auto query_selected = overcommit_tracker.getSelectionFuture();
    auto wait_result = std::async(std::launch::async, [&] { return overcommit_tracker.allocate(&patient, 0); });
    EXPECT_EQ(query_selected.wait_for(10s), std::future_status::ready);

    EXPECT_EQ(overcommit_tracker.allocate(&impatient, 0), OvercommitResult::TIMEOUTED);
    overcommit_tracker.free(50);
    EXPECT_EQ(wait_result.wait_for(100ms), std::future_status::timeout);
    overcommit_tracker.free(50);
    EXPECT_EQ(wait_result.wait_for(10s), std::future_status::ready);

    overcommit_tracker.onQueryStop(&picked);
    EXPECT_EQ(wait_result.get(), OvercommitResult::MEMORY_FREED);
}

/// The picked query must stop even if its own allocation fits, as long as others wait for its memory.
TEST(OvercommitTracker, PickedQueryStopsWhileOthersWait)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest overcommit_tracker(&process_list, &user_process_list);

    MemoryTracker picked;
    picked.setOvercommitWaitingTime(LONG_WAIT_TIME);
    overcommit_tracker.setCandidate(&picked);
    MemoryTracker waiting;
    waiting.setOvercommitWaitingTime(LONG_WAIT_TIME);

    auto query_selected = overcommit_tracker.getSelectionFuture();
    auto wait_result = std::async(std::launch::async, [&] { return overcommit_tracker.allocate(&waiting, 100); });
    EXPECT_EQ(query_selected.wait_for(10s), std::future_status::ready);

    EXPECT_EQ(overcommit_tracker.allocate(&picked, 0), OvercommitResult::SELECTED);
    overcommit_tracker.free(100);
    EXPECT_EQ(wait_result.wait_for(10s), std::future_status::ready);

    overcommit_tracker.onQueryStop(&picked);
    EXPECT_EQ(wait_result.get(), OvercommitResult::MEMORY_FREED);
}

/// When the picked query has stopped and the memory is still not enough, the next one is picked, and the others keep waiting.
TEST(OvercommitTracker, QueriesStopOneByOne)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest overcommit_tracker(&process_list, &user_process_list);

    static constexpr size_t QUERIES = 4;
    MemoryTracker picked;
    std::array<MemoryTracker, QUERIES> trackers;
    std::vector<std::future<OvercommitResult>> results;
    overcommit_tracker.setCandidate(&picked);
    for (size_t i = 0; i < QUERIES; ++i)
    {
        trackers[i].setOvercommitWaitingTime(LONG_WAIT_TIME);
        results.push_back(std::async(std::launch::async, [&, i] { return overcommit_tracker.allocate(&trackers[i], 100); }));
        overcommit_tracker.waitForWaiters(i + 1);
    }

    /// The query picked next waits itself: one that is not the first, then the first.
    overcommit_tracker.stop(&picked, &trackers[2]);
    EXPECT_EQ(results[2].get(), OvercommitResult::SELECTED);
    overcommit_tracker.stop(&trackers[2], trackers.data());
    EXPECT_EQ(results[0].get(), OvercommitResult::SELECTED);

    for (size_t i : {1, 3})
        EXPECT_EQ(results[i].wait_for(50ms), std::future_status::timeout);
    overcommit_tracker.free(100);
    EXPECT_EQ(results[1].get(), OvercommitResult::MEMORY_FREED);

    /// There is no other query to pick.
    overcommit_tracker.stop(trackers.data());
    EXPECT_EQ(results[3].get(), OvercommitResult::NOT_ENOUGH_FREED);
}

/// The first waiter has to pick the next query, and it may leave before that.
TEST(OvercommitTracker, NextQueryIsPickedWhenWaitersTimeOut)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest overcommit_tracker(&process_list, &user_process_list);

    /// The picked query stops around the deadline of the first waiter, a bit later in every round.
    static constexpr auto DEADLINE = 20ms;
    for (Int64 round = 0; round < 40; ++round)
    {
        MemoryTracker picked;
        MemoryTracker impatient;
        impatient.setOvercommitWaitingTime(DEADLINE / 1us);
        MemoryTracker patient;
        patient.setOvercommitWaitingTime(LONG_WAIT_TIME);

        overcommit_tracker.setCandidate(&picked);
        auto query_selected = overcommit_tracker.getSelectionFuture();
        const auto start = std::chrono::steady_clock::now();
        auto impatient_result = std::async(std::launch::async, [&] { return overcommit_tracker.allocate(&impatient, 100); });
        query_selected.wait();
        auto patient_result = std::async(std::launch::async, [&] { return overcommit_tracker.allocate(&patient, 100); });
        while (overcommit_tracker.countWaiters() < 2 && impatient_result.wait_for(0s) != std::future_status::ready)
            std::this_thread::yield();

        std::this_thread::sleep_until(start + DEADLINE - 200us + round * 20us);
        overcommit_tracker.stop(&picked, &patient);
        EXPECT_EQ(patient_result.get(), OvercommitResult::SELECTED);
        EXPECT_EQ(impatient_result.get(), OvercommitResult::TIMEOUTED);
        overcommit_tracker.stop(&patient);
    }
}

namespace
{

constexpr Int64 MEBIBYTE = 1024 * 1024;

/// Memory freed while the user stays above the limit must not let the allocation through. Zero bytes only check the limit.
void free_above_limit_test(Int64 size)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest overcommit_tracker(&process_list, &user_process_list);

    MemoryTracker user(&total_memory_tracker, VariableContext::User, /*log_peak_memory_usage_in_destructor_=*/ false);
    MemoryTracker picked(&user, VariableContext::Process, /*log_peak_memory_usage_in_destructor_=*/ false);
    MemoryTracker waiting(&user, VariableContext::Process, /*log_peak_memory_usage_in_destructor_=*/ false);
    waiting.setOvercommitWaitingTime(LONG_WAIT_TIME);
    user.setHardLimit(100 * MEBIBYTE);
    user.setOvercommitTracker(&overcommit_tracker);
    overcommit_tracker.setCandidate(&picked);
    picked.adjustWithUntrackedMemory(150 * MEBIBYTE);

    auto query_selected = overcommit_tracker.getSelectionFuture();
    auto allocation = std::async(std::launch::async, [&]
    {
        ThreadStatus thread_status;
        MemoryTrackerSwitcher switcher(&waiting);
        if (!size)
        {
            CurrentMemoryTracker::check();
            return;
        }
        std::ignore = CurrentMemoryTracker::alloc(size);
        std::ignore = CurrentMemoryTracker::free(size);
    });
    EXPECT_EQ(query_selected.wait_for(10s), std::future_status::ready);

    picked.adjustWithUntrackedMemory(-45 * MEBIBYTE);
    EXPECT_EQ(allocation.wait_for(100ms), std::future_status::timeout);

    /// 10 MiB more would not fit yet, the second time less memory is freed than the allocation asks for.
    picked.adjustWithUntrackedMemory(-9 * MEBIBYTE);
    picked.adjustWithUntrackedMemory(-6 * MEBIBYTE);
    EXPECT_EQ(allocation.wait_for(10s), std::future_status::ready);

    picked.adjustWithUntrackedMemory(-90 * MEBIBYTE);
    overcommit_tracker.onQueryStop(&picked);
    EXPECT_NO_THROW(allocation.get());
}

}

/// A waiting allocation is not memory in use, so an allocation that cannot wait must not be refused because of it.
TEST(OvercommitTracker, WaitersDoNotRefuseAllocationsThatDoNotWait)
{
    ProcessList process_list;
    ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest overcommit_tracker(&process_list, &user_process_list);

    MemoryTracker user(&total_memory_tracker, VariableContext::User, /*log_peak_memory_usage_in_destructor_=*/ false);
    MemoryTracker picked(&user, VariableContext::Process, /*log_peak_memory_usage_in_destructor_=*/ false);
    MemoryTracker waiting(&user, VariableContext::Process, /*log_peak_memory_usage_in_destructor_=*/ false);
    MemoryTracker impatient(&user, VariableContext::Process, /*log_peak_memory_usage_in_destructor_=*/ false);
    waiting.setOvercommitWaitingTime(LONG_WAIT_TIME);
    user.setHardLimit(100 * MEBIBYTE);
    user.setOvercommitTracker(&overcommit_tracker);
    overcommit_tracker.setCandidate(&picked);
    picked.adjustWithUntrackedMemory(80 * MEBIBYTE);

    /// Returns whether the allocation is allowed.
    auto allocate = [](MemoryTracker & tracker, Int64 size)
    {
        return std::async(std::launch::async, [&tracker, size]
        {
            ThreadStatus thread_status;
            MemoryTrackerSwitcher switcher(&tracker);
            try
            {
                std::ignore = CurrentMemoryTracker::alloc(size);
            }
            catch (const Exception &)
            {
                return false;
            }
            std::ignore = CurrentMemoryTracker::free(size);
            return true;
        });
    };

    auto query_selected = overcommit_tracker.getSelectionFuture();
    auto wait_result = allocate(waiting, 50 * MEBIBYTE);
    EXPECT_EQ(query_selected.wait_for(10s), std::future_status::ready);

    EXPECT_EQ(user.getInUse(), 80 * MEBIBYTE);
    for (auto * tracker : {&user, &impatient})
    {
        EXPECT_TRUE(allocate(*tracker, 10 * MEBIBYTE).get());
        EXPECT_FALSE(allocate(*tracker, 30 * MEBIBYTE).get());
    }
    /// An allocation that could wait does not have to.
    EXPECT_TRUE(allocate(waiting, 10 * MEBIBYTE).get());
    /// The others wait for this query to stop.
    EXPECT_FALSE(allocate(picked, 10 * MEBIBYTE).get());

    /// As `ProcessList::insert` moves a new query under its user.
    MemoryTracker moved(&total_memory_tracker, VariableContext::Process, /*log_peak_memory_usage_in_destructor_=*/ false);
    moved.adjustWithUntrackedMemory(10 * MEBIBYTE);
    {
        OvercommitTrackerBlockerInThread blocker;
        EXPECT_NO_THROW(moved.reparent(&user));
    }
    moved.adjustWithUntrackedMemory(-10 * MEBIBYTE);

    EXPECT_EQ(wait_result.wait_for(100ms), std::future_status::timeout);
    picked.adjustWithUntrackedMemory(-80 * MEBIBYTE);
    EXPECT_TRUE(wait_result.get());
}

TEST(OvercommitTracker, FreeAboveLimitKeepsWaiting)
{
    free_above_limit_test(10 * MEBIBYTE);
}

TEST(OvercommitTracker, FreeAboveLimitKeepsWaitingForZeroBytes)
{
    free_above_limit_test(0);
}
