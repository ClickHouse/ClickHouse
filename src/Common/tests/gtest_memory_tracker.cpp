#include <gtest/gtest.h>

#include <cstdlib>
#include <functional>
#include <limits>
#include <future>
#include <memory>
#include <thread>

#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/MemoryTrackerUntrackedAllocationsBlockerInThread.h>
#include <Common/OvercommitTracker.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadStatus.h>
#include <Common/TraceSender.h>
#include <Common/tests/gtest_global_context.h>
#include <Interpreters/ProcessList.h>
#include <Interpreters/TraceCollector.h>
#include <base/scope_guard.h>

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace CurrentMetrics
{
    extern const Metric MergesMutationsMemoryTracking;
}

namespace ProfileEvents
{
    extern const Event MemoryCredits;
    extern const Event MemoryLargeAllocationTraced;
}

namespace
{

/// Library code running in the attached thread also charges the trackers, so the tests
/// use large allocations and compare with a tolerance instead of asserting exact equality.
constexpr Int64 MB = 1024 * 1024;
constexpr Int64 TOLERANCE = MB;
constexpr Int64 GLOBAL_TOLERANCE = 64 * 1024;
constexpr Int64 LIMIT = 50 * MB;
constexpr Int64 OVER_LIMIT = 60 * MB;

struct MemoryTrackerHierarchy
{
    MemoryTracker user{&total_memory_tracker, VariableContext::User, false};
    MemoryTracker process{&user, VariableContext::Process, false};
};

struct UserOvercommitTrackerForTest : UserOvercommitTracker
{
    using UserOvercommitTracker::UserOvercommitTracker;

    void setCandidate(MemoryTracker * candidate_)
    {
        candidate = candidate_;
    }

    std::future<void> getSelectionFuture()
    {
        return query_selected.get_future();
    }

protected:
    void pickQueryToExcludeImpl() override
    {
        picked_tracker = candidate;
        query_selected.set_value();
    }

private:
    MemoryTracker * candidate = nullptr;
    std::promise<void> query_selected;
};

void expectNear(Int64 value, Int64 expected)
{
    EXPECT_LE(std::abs(value - expected), TOLERANCE);
}

void expectUsage(const MemoryTrackerHierarchy & hierarchy, Int64 expected)
{
    expectNear(hierarchy.process.get(), expected);
    expectNear(hierarchy.user.get(), expected);
}

void expectPeaks(const MemoryTrackerHierarchy & hierarchy, Int64 expected)
{
    expectNear(hierarchy.process.getPeak(), expected);
    expectNear(hierarchy.user.getPeak(), expected);
}

/// Run `body` in a fresh thread whose thread-level memory tracker is attached to the
/// custom hierarchy, with untracked-memory batching disabled so that every
/// `CurrentMemoryTracker` call reaches the trackers immediately.
void runAttachedTo(MemoryTracker & parent, const std::function<void(MemoryTracker &)> & body)
{
    std::thread([&]
    {
        DB::ThreadStatus thread_status;
        thread_status.memory_tracker.setParent(&parent);
        thread_status.untracked_memory_limit = 0;

        body(thread_status.memory_tracker);
    }).join();
}

void runInThread(MemoryTrackerHierarchy & hierarchy, const std::function<void(MemoryTracker &)> & body)
{
    runAttachedTo(hierarchy.process, body);
}

void expectMemoryLimitExceeded(Int64 size)
{
    try
    {
        std::ignore = CurrentMemoryTracker::alloc(size);
        FAIL() << "Expected the memory tracker to reject the allocation of " << size;
    }
    catch (const DB::Exception & exception)
    {
        EXPECT_EQ(exception.code(), DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    }
}

TEST(MemoryTracker, ParentLimitFailureRollsBackHierarchy)
{
    MemoryTrackerHierarchy hierarchy;
    hierarchy.user.setHardLimit(LIMIT);

    runInThread(hierarchy, [&](MemoryTracker & thread_tracker)
    {
        const Int64 thread_before = thread_tracker.get();
        expectMemoryLimitExceeded(OVER_LIMIT);
        expectNear(thread_tracker.get(), thread_before);
    });

    expectUsage(hierarchy, 0);
}

TEST(MemoryTracker, GlobalLimitFailureRollsBackAmountAndRSS)
{
    const Int64 amount_before = total_memory_tracker.get();
    const Int64 rss_before = total_memory_tracker.getRSS();
    const Int64 hard_limit_before = total_memory_tracker.getHardLimit();
    SCOPE_EXIT(total_memory_tracker.setHardLimit(hard_limit_before));

    total_memory_tracker.setHardLimit(std::max(amount_before, rss_before) + LIMIT);
    expectMemoryLimitExceeded(OVER_LIMIT);

    EXPECT_LE(std::abs(total_memory_tracker.get() - amount_before), GLOBAL_TOLERANCE);
    EXPECT_LE(std::abs(total_memory_tracker.getRSS() - rss_before), GLOBAL_TOLERANCE);
}

TEST(MemoryTracker, ParentLimitFailureDoesNotUpdatePeaks)
{
    MemoryTrackerHierarchy hierarchy;
    hierarchy.user.setHardLimit(LIMIT);

    runInThread(hierarchy, [&](MemoryTracker &)
    {
        expectMemoryLimitExceeded(OVER_LIMIT);
    });

    expectUsage(hierarchy, 0);
    expectPeaks(hierarchy, 0);
}

TEST(MemoryTracker, ParentLimitFailureDoesNotUpdateMetrics)
{
    MemoryTrackerHierarchy hierarchy;
    const auto metric = CurrentMetrics::MergesMutationsMemoryTracking;
    const auto metric_before = CurrentMetrics::get(metric);
    hierarchy.process.setMetric(metric);
    hierarchy.user.setHardLimit(LIMIT);

    runInThread(hierarchy, [&](MemoryTracker &)
    {
        expectMemoryLimitExceeded(OVER_LIMIT);
        expectNear(CurrentMetrics::get(metric), metric_before);

        /// Prove the metric is actually wired up: a successful allocation must move it.
        std::ignore = CurrentMemoryTracker::alloc(32 * MB);
        expectNear(CurrentMetrics::get(metric), metric_before + 32 * MB);

        std::ignore = CurrentMemoryTracker::free(32 * MB);
        expectNear(CurrentMetrics::get(metric), metric_before);
    });
}

TEST(MemoryTracker, RepeatedParentLimitFailuresDoNotAccumulate)
{
    MemoryTrackerHierarchy hierarchy;
    hierarchy.user.setHardLimit(LIMIT);

    runInThread(hierarchy, [&](MemoryTracker &)
    {
        for (size_t attempt = 0; attempt < 100; ++attempt)
        {
            expectMemoryLimitExceeded(OVER_LIMIT);
            expectUsage(hierarchy, 0);
        }
    });
}

TEST(MemoryTracker, ParentLimitFailurePreservesExistingUsage)
{
    MemoryTrackerHierarchy hierarchy;

    runInThread(hierarchy, [&](MemoryTracker &)
    {
        std::ignore = CurrentMemoryTracker::alloc(40 * MB);
        expectUsage(hierarchy, 40 * MB);

        hierarchy.user.setHardLimit(LIMIT);
        expectMemoryLimitExceeded(OVER_LIMIT);
        expectUsage(hierarchy, 40 * MB);

        std::ignore = CurrentMemoryTracker::free(40 * MB);
        expectUsage(hierarchy, 0);
    });
}

TEST(MemoryTracker, ParentLimitFailureDoesNotReleaseOvercommitWaiters)
{
    MemoryTrackerHierarchy hierarchy;
    runInThread(hierarchy, [&](MemoryTracker &)
    {
        std::ignore = CurrentMemoryTracker::alloc(OVER_LIMIT);
    });
    hierarchy.user.setHardLimit(LIMIT);

    DB::ProcessList process_list;
    DB::ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerForTest overcommit_tracker(&process_list, &user_process_list);
    overcommit_tracker.setCandidate(&hierarchy.process);
    hierarchy.user.setOvercommitTracker(&overcommit_tracker);

    MemoryTracker waiting;
    waiting.setOvercommitWaitingTime(4'000'000);
    auto query_selected = overcommit_tracker.getSelectionFuture();
    auto wait_result = std::async(std::launch::async, [&]
    {
        return overcommit_tracker.needToStopQuery(&waiting, OVER_LIMIT);
    });

    query_selected.wait();
    runInThread(hierarchy, [&](MemoryTracker &)
    {
        expectMemoryLimitExceeded(OVER_LIMIT);
    });

    EXPECT_EQ(wait_result.wait_for(std::chrono::milliseconds(100)), std::future_status::timeout);
    runInThread(hierarchy, [&](MemoryTracker &)
    {
        std::ignore = CurrentMemoryTracker::free(OVER_LIMIT);
    });
    EXPECT_EQ(wait_result.get(), OvercommitResult::MEMORY_FREED);
    expectUsage(hierarchy, 0);
}

TEST(MemoryTracker, ProcessLimitFailureRollsBackDescendants)
{
    MemoryTrackerHierarchy hierarchy;
    hierarchy.process.setHardLimit(LIMIT);

    runInThread(hierarchy, [&](MemoryTracker & thread_tracker)
    {
        const Int64 thread_before = thread_tracker.get();
        expectMemoryLimitExceeded(OVER_LIMIT);
        expectNear(thread_tracker.get(), thread_before);
    });

    expectUsage(hierarchy, 0);
}

TEST(MemoryTracker, FaultInjectionFailureRollsBackHierarchy)
{
    MemoryTrackerHierarchy hierarchy;
    hierarchy.user.setFaultProbability(1.0);

    runInThread(hierarchy, [&](MemoryTracker &)
    {
        bool fault_triggered = false;
        for (size_t attempt = 0; attempt < 64 && !fault_triggered; ++attempt)
        {
            try
            {
                std::ignore = CurrentMemoryTracker::alloc(OVER_LIMIT);
                std::ignore = CurrentMemoryTracker::free(OVER_LIMIT);
            }
            catch (const DB::Exception & exception)
            {
                EXPECT_EQ(exception.code(), DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED);
                fault_triggered = true;
            }
        }
        EXPECT_TRUE(fault_triggered);
    });

    expectUsage(hierarchy, 0);
}

TEST(MemoryTracker, IgnoredLimitFailureKeepsAllocation)
{
    MemoryTrackerHierarchy hierarchy;
    hierarchy.user.setHardLimit(LIMIT);

    runInThread(hierarchy, [&](MemoryTracker &)
    {
        {
            /// In no-throw scopes (e.g. destructors) the limit must be ignored and the
            /// allocation must be accounted, not rolled back.
            LockMemoryExceptionInThread lock(VariableContext::Global);
            EXPECT_NO_THROW(std::ignore = CurrentMemoryTracker::alloc(OVER_LIMIT));
        }

        expectUsage(hierarchy, OVER_LIMIT);
        expectPeaks(hierarchy, OVER_LIMIT);

        std::ignore = CurrentMemoryTracker::free(OVER_LIMIT);
        expectUsage(hierarchy, 0);
    });
}

TEST(MemoryTracker, LimitEnforcementCanBeDisabled)
{
    MemoryTrackerHierarchy hierarchy;
    hierarchy.user.setHardLimit(LIMIT);

    runInThread(hierarchy, [&](MemoryTracker &)
    {
        EXPECT_NO_THROW(std::ignore = CurrentMemoryTracker::allocNoThrow(OVER_LIMIT));
        expectUsage(hierarchy, OVER_LIMIT);

        std::ignore = CurrentMemoryTracker::free(OVER_LIMIT);
        expectUsage(hierarchy, 0);
    });
}


/// min_allocation_size_to_log_stack_trace: a stack trace for one large charge to the global
/// tracker. These cases charge the tracker directly, so no real memory is ever allocated and
/// the sizes can be large enough that one unmatched add dwarfs the accounting noise.

constexpr Int64 TRACE_THRESHOLD = 64 * MB;
constexpr Int64 QUALIFYING_ALLOCATION = 128 * MB;
/// Mirrors max_large_allocations_traced in MemoryTracker.cpp.
constexpr ProfileEvents::Count TRACE_BUDGET = 10;

ProfileEvents::Count tracedLargeAllocations()
{
    return ProfileEvents::global_counters[ProfileEvents::MemoryLargeAllocationTraced];
}

/// Charges the *global* tracker with exactly `size`, which the threshold cases depend on. A
/// ThreadStatus (this thread has one or not depending on the other tests in the binary) batches
/// charges and flushes a whole batch as one add, so no remainder may be pending around a charge.
void chargeAndRelease(Int64 size, size_t times = 1)
{
    for (size_t i = 0; i < times; ++i)
    {
        DB::CurrentThread::flushUntrackedMemory();
        std::ignore = CurrentMemoryTracker::alloc(size);
        std::ignore = CurrentMemoryTracker::free(size);
    }

    DB::CurrentThread::flushUntrackedMemory();
}

/// A live collector is required twice over: the setter refuses a threshold without one, and its
/// thread is what runs the symbolize-and-log path, which the destructor drains before returning.
/// Constructing one in SetUp also refills the trace budget, so every case below starts from a full
/// one and can assert exact counts.
class MemoryTrackerLargeAllocationTrace : public ::testing::Test
{
protected:
    void SetUp() override
    {
        collector = std::make_unique<DB::TraceCollector>();
        MemoryTracker::setMinAllocationSizeToLogStackTrace(TRACE_THRESHOLD);
        ASSERT_EQ(MemoryTracker::getMinAllocationSizeToLogStackTrace(), static_cast<UInt64>(TRACE_THRESHOLD));
    }

    void TearDown() override
    {
        MemoryTracker::setMinAllocationSizeToLogStackTrace(0);
        collector.reset();
    }

private:
    std::unique_ptr<DB::TraceCollector> collector;
};

TEST_F(MemoryTrackerLargeAllocationTrace, FiresOnTheUnblockedPath)
{
    const auto before = tracedLargeAllocations();
    chargeAndRelease(QUALIFYING_ALLOCATION);

    EXPECT_EQ(tracedLargeAllocations(), before + 1);
}

TEST_F(MemoryTrackerLargeAllocationTrace, FiresOnTheBlockedGlobalPath)
{
    const auto before = tracedLargeAllocations();
    {
        /// This path updates the global amount and returns before commitAllocation, so it needs its
        /// own detection: unmodified master reports nothing at all for an allocation charged here.
        MemoryTrackerBlockerInThread blocker(VariableContext::Global);
        chargeAndRelease(QUALIFYING_ALLOCATION);
    }

    EXPECT_EQ(tracedLargeAllocations(), before + 1);
}

TEST_F(MemoryTrackerLargeAllocationTrace, SilentBelowTheThreshold)
{
    const auto before = tracedLargeAllocations();
    chargeAndRelease(TRACE_THRESHOLD - 1);

    EXPECT_EQ(tracedLargeAllocations(), before);
}

TEST_F(MemoryTrackerLargeAllocationTrace, FiresAtExactlyTheThreshold)
{
    const auto before = tracedLargeAllocations();
    chargeAndRelease(TRACE_THRESHOLD);

    /// The setting is documented as a minimum, so the comparison is inclusive: this is the case
    /// that distinguishes it from a strict one.
    EXPECT_EQ(tracedLargeAllocations(), before + 1);
}

TEST_F(MemoryTrackerLargeAllocationTrace, FiresAtExactlyTheThresholdOnTheBlockedGlobalPath)
{
    const auto before = tracedLargeAllocations();
    {
        MemoryTrackerBlockerInThread blocker(VariableContext::Global);
        chargeAndRelease(TRACE_THRESHOLD);
    }

    /// The second detect site carries its own copy of the comparison, so it needs its own case.
    EXPECT_EQ(tracedLargeAllocations(), before + 1);
}

TEST_F(MemoryTrackerLargeAllocationTrace, SilentBelowTheThresholdOnTheBlockedGlobalPath)
{
    const auto before = tracedLargeAllocations();
    {
        MemoryTrackerBlockerInThread blocker(VariableContext::Global);
        chargeAndRelease(TRACE_THRESHOLD - 1);
    }

    /// That copy needs its own negative too: the unblocked one leaves it unconstrained.
    EXPECT_EQ(tracedLargeAllocations(), before);
}

/// The two cases below turn the threshold off inside the fixture rather than relying on the default,
/// because the budget is what a spent one hides: nothing traces once it is gone, so a disabled-path
/// assertion is only alive while the fixture's collector has just refilled it.

TEST_F(MemoryTrackerLargeAllocationTrace, SilentWhenDisabled)
{
    MemoryTracker::setMinAllocationSizeToLogStackTrace(0);

    const auto before = tracedLargeAllocations();
    chargeAndRelease(QUALIFYING_ALLOCATION);

    EXPECT_EQ(tracedLargeAllocations(), before);
}

TEST_F(MemoryTrackerLargeAllocationTrace, SilentWhenDisabledOnTheBlockedGlobalPath)
{
    MemoryTracker::setMinAllocationSizeToLogStackTrace(0);

    const auto before = tracedLargeAllocations();
    {
        MemoryTrackerBlockerInThread blocker(VariableContext::Global);
        chargeAndRelease(QUALIFYING_ALLOCATION);
    }

    EXPECT_EQ(tracedLargeAllocations(), before);
}

TEST_F(MemoryTrackerLargeAllocationTrace, TracedUnderTheUntrackedAllocationsBlocker)
{
    const auto before = tracedLargeAllocations();
    {
        /// Pins that this diagnostic is deliberately not gated on this blocker, unlike the sibling
        /// MemoryAllocatedWithoutCheck telemetry: it is held across system-log enqueues and whole
        /// ZooKeeper thread loops, which are candidate origins for the allocation being hunted.
        MemoryTrackerUntrackedAllocationsBlockerInThread blocker;
        chargeAndRelease(QUALIFYING_ALLOCATION);
    }

    EXPECT_EQ(tracedLargeAllocations(), before + 1);
}

TEST_F(MemoryTrackerLargeAllocationTrace, StopsFiringOnceTheBudgetIsSpent)
{
    const size_t batch = TRACE_BUDGET + 10;

    const auto before = tracedLargeAllocations();
    chargeAndRelease(QUALIFYING_ALLOCATION, batch);
    const auto first = tracedLargeAllocations() - before;

    chargeAndRelease(QUALIFYING_ALLOCATION, batch);
    const auto second = tracedLargeAllocations() - before - first;

    /// A batch larger than the budget spends exactly the budget, and the next one is silent: without
    /// the bound each batch would trace `batch` times.
    EXPECT_EQ(first, TRACE_BUDGET);
    EXPECT_EQ(second, 0u);
}

TEST_F(MemoryTrackerLargeAllocationTrace, BudgetIsNotRaisedByReconfiguration)
{
    chargeAndRelease(QUALIFYING_ALLOCATION, TRACE_BUDGET + 1);
    const auto spent = tracedLargeAllocations();

    /// Re-applying the value is what a configuration reload does, and switching it off and on again
    /// is the obvious way to ask for more. Neither raises the bound: only a new collector does.
    MemoryTracker::setMinAllocationSizeToLogStackTrace(TRACE_THRESHOLD);
    chargeAndRelease(QUALIFYING_ALLOCATION);
    EXPECT_EQ(tracedLargeAllocations(), spent);

    MemoryTracker::setMinAllocationSizeToLogStackTrace(0);
    MemoryTracker::setMinAllocationSizeToLogStackTrace(TRACE_THRESHOLD);
    chargeAndRelease(QUALIFYING_ALLOCATION);
    EXPECT_EQ(tracedLargeAllocations(), spent);
}

TEST_F(MemoryTrackerLargeAllocationTrace, DoesNotDisturbAccounting)
{
    const Int64 before = total_memory_tracker.get();
    chargeAndRelease(QUALIFYING_ALLOCATION, TRACE_BUDGET + 10);

    /// The collector thread symbolizes under a Global blocker, and those allocations are charged
    /// here too, so this is a tolerance rather than an equality. A single leaked or double-counted
    /// add would be QUALIFYING_ALLOCATION, well above it.
    EXPECT_LT(std::abs(total_memory_tracker.get() - before), QUALIFYING_ALLOCATION / 2);
}

TEST(MemoryTrackerLargeAllocationTraceDefaults, IsInertByDefault)
{
    ASSERT_EQ(MemoryTracker::getMinAllocationSizeToLogStackTrace(), 0u);

    const auto before = tracedLargeAllocations();
    chargeAndRelease(QUALIFYING_ALLOCATION);

    EXPECT_EQ(tracedLargeAllocations(), before);
}

TEST(MemoryTrackerLargeAllocationTraceDefaults, RefusedWithoutTraceCollector)
{
    ASSERT_FALSE(DB::TraceSender::isCollecting());

    MemoryTracker::setMinAllocationSizeToLogStackTrace(TRACE_THRESHOLD);
    SCOPE_EXIT(MemoryTracker::setMinAllocationSizeToLogStackTrace(0));

    /// Without a collector the trace could only be captured and discarded, so the setter stores 0
    /// and system.server_settings reports that rather than the configured value.
    EXPECT_EQ(MemoryTracker::getMinAllocationSizeToLogStackTrace(), 0u);

    const auto before = tracedLargeAllocations();
    chargeAndRelease(QUALIFYING_ALLOCATION);

    EXPECT_EQ(tracedLargeAllocations(), before);
}

TEST(MemoryTracker, ReparentMovesWhatTheTrackerHolds)
{
    MemoryTrackerHierarchy hierarchy;
    MemoryTracker queued_data{&hierarchy.process, VariableContext::Process, false};
    runAttachedTo(queued_data, [](MemoryTracker &) { std::ignore = CurrentMemoryTracker::alloc(10 * MB); });
    expectUsage(hierarchy, 10 * MB);

    queued_data.reparent(&hierarchy.user);
    EXPECT_EQ(queued_data.getParent(), &hierarchy.user);
    expectNear(queued_data.get(), 10 * MB);
    expectNear(hierarchy.process.get(), 0);
    expectNear(hierarchy.user.get(), 10 * MB);

    runAttachedTo(queued_data, [](MemoryTracker &) { std::ignore = CurrentMemoryTracker::free(10 * MB); });
    expectNear(queued_data.get(), 0);
    expectNear(hierarchy.user.get(), 0);
}

TEST(MemoryTracker, ReparentChecksTheLimitOfTheNewParent)
{
    MemoryTrackerHierarchy hierarchy;
    MemoryTracker other_user{&total_memory_tracker, VariableContext::User, false};
    other_user.setHardLimit(5 * MB);
    runInThread(hierarchy, [](MemoryTracker &) { std::ignore = CurrentMemoryTracker::alloc(10 * MB); });

    try
    {
        hierarchy.process.reparent(&other_user);
        FAIL() << "Expected the move to exceed the limit of the new parent";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::MEMORY_LIMIT_EXCEEDED);
    }

    EXPECT_EQ(hierarchy.process.getParent(), &hierarchy.user);
    expectUsage(hierarchy, 10 * MB);
    expectNear(other_user.get(), 0);

    runInThread(hierarchy, [](MemoryTracker &) { std::ignore = CurrentMemoryTracker::free(10 * MB); });
}

TEST(MemoryTracker, QuerySettlesWhatItStillHoldsWhenItEnds)
{
    const Int64 total_before = total_memory_tracker.get();
    MemoryTracker user{&total_memory_tracker, VariableContext::User, false};
    auto query = std::make_unique<MemoryTracker>(&user, VariableContext::Process, false);
    runAttachedTo(*query, [](MemoryTracker &) { std::ignore = CurrentMemoryTracker::alloc(10 * MB); });
    expectNear(user.get(), 10 * MB);

    /// Still allocated, so the server total keeps it, but the user does not.
    query.reset();
    EXPECT_EQ(user.get(), 0);
    expectNear(total_memory_tracker.get() - total_before, 10 * MB);

    runAttachedTo(total_memory_tracker, [](MemoryTracker &) { std::ignore = CurrentMemoryTracker::free(10 * MB); });
}

TEST(MemoryTracker, FreeingWhatAnotherQueryHoldsDoesNotCreditTheUser)
{
    const Int64 total_before = total_memory_tracker.get();
    MemoryTracker user{&total_memory_tracker, VariableContext::User, false};
    auto holder = std::make_unique<MemoryTracker>(&user, VariableContext::Process, false);
    MemoryTracker releaser{&user, VariableContext::Process, false};
    runAttachedTo(*holder, [](MemoryTracker &) { std::ignore = CurrentMemoryTracker::alloc(10 * MB); });

    /// The releaser never held it, so neither it nor the user is credited; only the server total is.
    runAttachedTo(releaser, [](MemoryTracker &) { std::ignore = CurrentMemoryTracker::free(10 * MB); });
    EXPECT_EQ(releaser.get(), 0);
    expectNear(holder->get(), 10 * MB);
    expectNear(user.get(), 10 * MB);
    expectNear(total_memory_tracker.get() - total_before, 0);

    /// The holder ends and settles its share, so the user is back at zero and the total is untouched.
    holder.reset();
    EXPECT_EQ(user.get(), 0);
    expectNear(total_memory_tracker.get() - total_before, 0);
}

TEST(MemoryTracker, UserSettlesToZeroWhenItsLastQueryEnds)
{
    MemoryTracker user{&total_memory_tracker, VariableContext::User, false};
    auto query = std::make_unique<MemoryTracker>(&user, VariableContext::Process, false);
    auto other_query = std::make_unique<MemoryTracker>(&user, VariableContext::Process, false);

    /// Charged to the user without going through any query, so no query settles it when it ends.
    runAttachedTo(user, [](MemoryTracker &) { std::ignore = CurrentMemoryTracker::alloc(10 * MB); });
    expectNear(user.get(), 10 * MB);

    query.reset();
    expectNear(user.get(), 10 * MB);

    other_query.reset();
    EXPECT_EQ(user.get(), 0);

    /// Give back to the server total what the user was relieved of.
    runAttachedTo(total_memory_tracker, [](MemoryTracker &) { std::ignore = CurrentMemoryTracker::free(10 * MB); });
}

}

/// `MemoryCredits` must not wrap for large amounts of memory held for long intervals, and the sub-second parts of
/// many short intervals must add up instead of being truncated away.
TEST(MemoryTracker, MemoryCreditsConversionDoesNotOverflow)
{
    static constexpr UInt64 gibibyte = 1ULL << 30;
    static constexpr UInt64 hour_us = 3600ULL * 1'000'000;

    std::atomic<UInt64> remainder{0};

    /// 1 TiB held for an hour is far beyond 2^64 byte-microseconds.
    EXPECT_EQ(MemoryTracker::convertMemoryCreditsToByteSeconds(1024 * gibibyte, hour_us, remainder), 1024 * gibibyte * 3600);
    EXPECT_EQ(remainder.load(), 0u);

    /// 64 GiB held for a day.
    EXPECT_EQ(MemoryTracker::convertMemoryCreditsToByteSeconds(64 * gibibyte, 24 * hour_us, remainder), 64 * gibibyte * 3600 * 24);

    /// One byte held for a million intervals of one microsecond is exactly one byte-second.
    std::atomic<UInt64> small_remainder{0};
    UInt64 total = 0;
    for (size_t i = 0; i < 1'000'000; ++i)
        total += MemoryTracker::convertMemoryCreditsToByteSeconds(1, 1, small_remainder);
    EXPECT_EQ(total, 1u);

    /// The result saturates instead of wrapping for absurd values.
    std::atomic<UInt64> absurd_remainder{0};
    EXPECT_EQ(
        MemoryTracker::convertMemoryCreditsToByteSeconds(std::numeric_limits<UInt64>::max(), std::numeric_limits<UInt64>::max(), absurd_remainder),
        std::numeric_limits<UInt64>::max());
}

/// A caller that read the clock and was descheduled before updating the timestamp must neither move it backward
/// nor charge anything: the interval up to its reading has already been charged by the thread that advanced it.
TEST(MemoryTracker, MemoryCreditsTimestampIsMonotonic)
{
    static constexpr UInt64 second_us = 1'000'000;

    std::atomic<UInt64> last_update_us{0};

    /// The first update only seeds the timestamp.
    EXPECT_EQ(MemoryTracker::advanceMemoryCreditsTimestamp(last_update_us, 1 * second_us), 0u);

    /// Thread A reads 2 s and pauses; thread B reads 3 s and updates.
    EXPECT_EQ(MemoryTracker::advanceMemoryCreditsTimestamp(last_update_us, 3 * second_us), 2 * second_us);

    /// Thread A resumes with its stale reading.
    EXPECT_EQ(MemoryTracker::advanceMemoryCreditsTimestamp(last_update_us, 2 * second_us), 0u);
    EXPECT_EQ(last_update_us.load(), 3 * second_us);

    /// The next update charges only the interval from 3 s, so 3 s are charged in total, each exactly once.
    EXPECT_EQ(MemoryTracker::advanceMemoryCreditsTimestamp(last_update_us, 4 * second_us), second_us);
}

namespace
{

/// Calls `on_pick` while the allocation that has reached the overcommit tracker is still in flight,
/// and picks no query, so that the allocation fails afterwards.
struct UserOvercommitTrackerWithCallback : UserOvercommitTracker
{
    using UserOvercommitTracker::UserOvercommitTracker;

    std::function<void()> on_pick;

protected:
    void pickQueryToExcludeImpl() override
    {
        on_pick();
        picked_tracker = nullptr;
    }
};

}

/// The bytes of an allocation waiting in the overcommit tracker of a parent are already in the `amount` of the query tracker,
/// but they are not held yet, and the allocation may still fail: a snapshot of `MemoryCredits` taken meanwhile
/// (`system.processes`, the query metric log) must not integrate them.
TEST(MemoryTracker, MemoryCreditsExcludeAllocationPendingInParent)
{
    MemoryTrackerHierarchy hierarchy;
    hierarchy.user.setHardLimit(LIMIT);
    hierarchy.process.setOvercommitWaitingTime(1'000'000);

    DB::ProcessList process_list;
    DB::ProcessListForUser user_process_list(&process_list);
    UserOvercommitTrackerWithCallback overcommit_tracker(&process_list, &user_process_list);
    hierarchy.user.setOvercommitTracker(&overcommit_tracker);

    Int64 amount_while_pending = 0;
    Int64 held_while_pending = 0;
    overcommit_tracker.on_pick = [&]
    {
        amount_while_pending = hierarchy.process.get();
        held_while_pending = hierarchy.process.getMemoryCreditsHeldAmount();
    };

    runInThread(hierarchy, [&](MemoryTracker &)
    {
        std::ignore = CurrentMemoryTracker::alloc(10 * MB);
        expectNear(hierarchy.process.getMemoryCreditsHeldAmount(), hierarchy.process.get());

        expectMemoryLimitExceeded(OVER_LIMIT);

        /// The query tracker has already counted the pending allocation, but it is not held.
        expectNear(amount_while_pending, 10 * MB + OVER_LIMIT);
        expectNear(held_while_pending, 10 * MB);

        /// After the rollback both agree again.
        expectNear(hierarchy.process.get(), 10 * MB);
        expectNear(hierarchy.process.getMemoryCreditsHeldAmount(), hierarchy.process.get());

        std::ignore = CurrentMemoryTracker::free(10 * MB);
        expectNear(hierarchy.process.getMemoryCreditsHeldAmount(), 0);
    });
}

/// The tracker of a query may be destroyed on a thread of another query, e.g. when `ProcessList::getUserInfo` releases the last
/// copy of its thread group. Settling what the finished query still holds must not charge its `MemoryCredits` to the other query.
TEST(MemoryTracker, MemoryCreditsOfDestroyedTrackerAreNotChargedToAnotherQuery)
{
    /// Large, so that even a microsecond elapsed between the allocation and the destruction is worth many byte-seconds.
    static constexpr Int64 held = 1024 * MB;

    MemoryTracker user{&total_memory_tracker, VariableContext::User, false};
    auto finished_query = std::make_unique<MemoryTracker>(&user, VariableContext::Process, false);
    runAttachedTo(*finished_query, [](MemoryTracker &) { std::ignore = CurrentMemoryTracker::alloc(held); });
    expectNear(finished_query->getMemoryCreditsHeldAmount(), held);

    ProfileEvents::Counters other_query_counters(VariableContext::Process);
    MemoryTracker other_query{&user, VariableContext::Process, false};
    runAttachedTo(other_query, [&](MemoryTracker &)
    {
        DB::CurrentThread::get().performance_counters.setParent(&other_query_counters);
        finished_query.reset();
    });

    EXPECT_EQ(other_query_counters[ProfileEvents::MemoryCredits], 0u);

    /// Give back to the server total what the user was relieved of.
    runAttachedTo(total_memory_tracker, [](MemoryTracker &) { std::ignore = CurrentMemoryTracker::free(held); });
}

/// Let the clock move for at least `hold_ns`. This does not wait for another thread. It uses the same clock as
/// `MemoryCredits`, so that the interval measured by the tracker is at least `hold_ns` long.
static void holdMemoryFor(UInt64 hold_ns)
{
    const UInt64 start_ns = clock_gettime_ns(CLOCK_MONOTONIC_COARSE);
    while (clock_gettime_ns(CLOCK_MONOTONIC_COARSE) < start_ns + hold_ns)
        std::this_thread::yield();
}

/// `MemoryCredits` are charged to the counters of the owner of the tracker and not to the counters of the thread that
/// allocates or frees: `ThreadStatus::detachFromGroup` detaches the profile counters of a thread from the query before
/// the cleanup that frees memory still charged to the query tracker, and the counters of a thread may be attached
/// to another group altogether.
TEST(MemoryTracker, MemoryCreditsAreChargedToTheOwnerOfTheTracker)
{
    static constexpr Int64 held = 1024 * MB;
    /// The interval ended by the free lasts at least this long, so it is worth at least `held / 100` byte-seconds.
    static constexpr UInt64 hold_ns = 10'000'000;

    MemoryTrackerHierarchy hierarchy;
    ProfileEvents::Counters query_counters(VariableContext::Process);
    ProfileEvents::Counters other_counters(VariableContext::Process);
    hierarchy.process.setMemoryCreditsCounters(&query_counters);

    runInThread(hierarchy, [&](MemoryTracker &)
    {
        DB::CurrentThread::get().performance_counters.setParent(&other_counters);
        std::ignore = CurrentMemoryTracker::alloc(held);
        std::ignore = CurrentMemoryTracker::alloc(MB);
        holdMemoryFor(hold_ns);
        std::ignore = CurrentMemoryTracker::free(MB);
    });

    EXPECT_GE(query_counters[ProfileEvents::MemoryCredits], static_cast<UInt64>(held / 100));
    EXPECT_EQ(other_counters[ProfileEvents::MemoryCredits], 0u);

    /// The flush charges the interval since the last free to the same counters.
    const auto before_flush = query_counters[ProfileEvents::MemoryCredits];
    holdMemoryFor(hold_ns);
    hierarchy.process.flushMemoryCredits();
    EXPECT_GE(query_counters[ProfileEvents::MemoryCredits], before_flush + static_cast<UInt64>(held / 100));
    EXPECT_EQ(other_counters[ProfileEvents::MemoryCredits], 0u);

    runInThread(hierarchy, [](MemoryTracker &) { std::ignore = CurrentMemoryTracker::free(held); });
}

/// The counters of a group made by `ThreadGroup::createWithoutQueryMemoryTracker` (a dictionary load triggered by a
/// query) are nested in the counters of the query, but its memory is charged to the server alone. Its `MemoryCredits`
/// must stay in its own counters, on allocations and frees as well as on a flush: the query does not hold that memory.
TEST(MemoryTracker, MemoryCreditsOfGroupWithoutQueryMemoryTrackerAreNotChargedToQuery)
{
    static constexpr Int64 held = 1024 * MB;
    static constexpr UInt64 hold_ns = 10'000'000;

    std::thread([&]
    {
        DB::ThreadStatus thread_status;
        auto query_group = std::make_shared<DB::ThreadGroup>(getContext().context, 0);
        auto loader_group = DB::ThreadGroup::createWithoutQueryMemoryTracker(query_group);

        /// A pipeline thread of the load: its memory goes to the loader group, its counters are under the query.
        runAttachedTo(loader_group->memory_tracker, [&](MemoryTracker &)
        {
            DB::CurrentThread::get().performance_counters.setParent(&loader_group->performance_counters);
            std::ignore = CurrentMemoryTracker::alloc(held);
            std::ignore = CurrentMemoryTracker::alloc(MB);
            holdMemoryFor(hold_ns);
            std::ignore = CurrentMemoryTracker::free(MB);
        });

        EXPECT_EQ(query_group->memory_tracker.get(), 0);
        const auto after_free = loader_group->performance_counters[ProfileEvents::MemoryCredits];
        EXPECT_GE(after_free, static_cast<UInt64>(held / 100));
        EXPECT_EQ(query_group->performance_counters[ProfileEvents::MemoryCredits], 0u);

        holdMemoryFor(hold_ns);
        loader_group->memory_tracker.flushMemoryCredits();
        EXPECT_GE(loader_group->performance_counters[ProfileEvents::MemoryCredits], after_free + static_cast<UInt64>(held / 100));
        EXPECT_EQ(query_group->performance_counters[ProfileEvents::MemoryCredits], 0u);

        runAttachedTo(loader_group->memory_tracker, [](MemoryTracker &) { std::ignore = CurrentMemoryTracker::free(held); });
    }).join();
}
