#include <gtest/gtest.h>

#include <cstdlib>
#include <functional>
#include <future>
#include <memory>
#include <optional>
#include <string>
#include <thread>

#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/IMemoryReleasableCache.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/MemoryTracker.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/MemoryTrackerUntrackedAllocationsBlockerInThread.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/OvercommitTracker.h>
#include <Common/PageCache.h>
#include <Common/ProfileEvents.h>
#include <Common/ServerOwnedMemory.h>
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

/// Holds memory of the server and gives all of it back when asked, like the columns cache under a limit that leaves no room for it.
class ReleasableCacheForTest : public DB::IMemoryReleasableCache
{
public:
    ~ReleasableCacheForTest() override { clear(); }

    void fill(Int64 size_)
    {
        ServerOwnedMemoryScope scope;
        std::ignore = CurrentMemoryTracker::alloc(size_);
        size += size_;
    }

    bool autoResize(Int64 memory_usage, size_t memory_limit) override
    {
        const Int64 usage_after = memory_usage - size;
        clear();
        return usage_after <= static_cast<Int64>(memory_limit);
    }

    [[nodiscard]] size_t releasableSizeInBytes() const override { return size; }

private:
    void clear()
    {
        ServerOwnedMemoryScope scope;
        std::ignore = CurrentMemoryTracker::free(size);
        size = 0;
    }

    Int64 size = 0;
};

/// The server tracker with a limit, a page cache and another cache that it evicts before it refuses an allocation.
class MemoryTrackerReleasableCaches : public ::testing::Test
{
protected:
    static constexpr Int64 CACHE_SIZE = 32 * MB;
    static constexpr Int64 FREE_MEMORY = 10 * CACHE_SIZE;

    /// The caches are empty when `body` starts.
    void runWithCaches(size_t page_cache_min_size, const std::function<void()> & body)
    {
        const Int64 hard_limit_before = total_memory_tracker.getHardLimit();
        runInThread(hierarchy, [&](MemoryTracker &)
        {
            page_cache.emplace(
                /*history_window=*/ std::chrono::milliseconds(0), "LRU", /*size_ratio=*/ 0.5,
                page_cache_min_size, /*max_size_in_bytes=*/ 2 * CACHE_SIZE, /*free_memory_ratio=*/ 0.0, /*num_shards=*/ 1);
            /// The page cache starts at its minimum size and grows when the server has free memory.
            page_cache->autoResize(0, 2 * CACHE_SIZE);
            releasable_cache.emplace();

            total_memory_tracker.setPageCache(&*page_cache);
            DB::setMemoryReleasableCache(&*releasable_cache);
            total_memory_tracker.setHardLimit(total_memory_tracker.get() + FREE_MEMORY);
            SCOPE_EXIT({
                total_memory_tracker.setHardLimit(hard_limit_before);
                DB::setMemoryReleasableCache(nullptr);
                total_memory_tracker.resetPageCache();
                releasable_cache.reset();
                page_cache.reset();
            });

            body();
        });
    }

    void fillCaches()
    {
        const Int64 total_before = total_memory_tracker.get();

        DB::PageCacheFile file;
        file.path = "file";
        for (Int64 offset = 0; offset < CACHE_SIZE; offset += MB)
            page_cache->getOrSet(
                file, {static_cast<size_t>(offset), static_cast<size_t>(MB)},
                /*detached_if_missing=*/ false, /*inject_eviction=*/ false, [](const auto &) {});
        releasable_cache->fill(CACHE_SIZE);

        expectNear(page_cache->sizeInBytes(), CACHE_SIZE);
        expectNear(total_memory_tracker.get() - total_before, 2 * CACHE_SIZE);
    }

    MemoryTrackerHierarchy hierarchy;
    std::optional<DB::PageCache> page_cache;
    std::optional<ReleasableCacheForTest> releasable_cache;
};

TEST_F(MemoryTrackerReleasableCaches, CountAsFreeServerMemory)
{
    runWithCaches(/*page_cache_min_size=*/ 0, [&]
    {
        expectNear(getServerFreeMemory().value(), FREE_MEMORY);
        fillCaches();
        expectNear(getServerFreeMemory().value(), FREE_MEMORY);

        total_memory_tracker.setHardLimit(0);
        EXPECT_FALSE(getServerFreeMemory().has_value());
    });

    /// The page cache never shrinks below its minimum size.
    runWithCaches(/*page_cache_min_size=*/ 2 * CACHE_SIZE, [&]
    {
        fillCaches();
        expectNear(getServerFreeMemory().value(), FREE_MEMORY - CACHE_SIZE);
    });
}

TEST_F(MemoryTrackerReleasableCaches, CountAsAvailableForSpilling)
{
    runWithCaches(/*page_cache_min_size=*/ 0, [&]
    {
        expectNear(getAvailableMemoryForSpilling().value(), FREE_MEMORY);
        fillCaches();
        expectNear(getAvailableMemoryForSpilling().value(), FREE_MEMORY);

        /// The caches are not charged to the query, so they do not make room under its own limit.
        std::ignore = CurrentMemoryTracker::alloc(2 * CACHE_SIZE);
        hierarchy.process.setHardLimit(3 * CACHE_SIZE);
        expectNear(getAvailableMemoryForSpilling().value(), CACHE_SIZE);
        hierarchy.process.setHardLimit(0);
        std::ignore = CurrentMemoryTracker::free(2 * CACHE_SIZE);
    });

    runWithCaches(/*page_cache_min_size=*/ 2 * CACHE_SIZE, [&]
    {
        fillCaches();
        expectNear(getAvailableMemoryForSpilling().value(), FREE_MEMORY - CACHE_SIZE);
    });
}

TEST_F(MemoryTrackerReleasableCaches, BothAreEvictedForOneAllocation)
{
    runWithCaches(/*page_cache_min_size=*/ 0, [&]
    {
        fillCaches();
        total_memory_tracker.setHardLimit(std::max(total_memory_tracker.get(), total_memory_tracker.getRSS()));

        /// More than either cache holds.
        constexpr Int64 size = CACHE_SIZE + CACHE_SIZE / 2;
        EXPECT_NO_THROW(std::ignore = CurrentMemoryTracker::alloc(size));
        std::ignore = CurrentMemoryTracker::free(size);

        EXPECT_EQ(page_cache->sizeInBytes(), 0u);
        EXPECT_EQ(releasable_cache->releasableSizeInBytes(), 0u);
    });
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

/// With batching, an allocation whose limit check was suppressed is checked by the next allocation of the thread.
TEST(MemoryTracker, SuppressedLimitCheckIsMadeByNextAllocation)
{
    MemoryTrackerHierarchy hierarchy;
    hierarchy.process.setHardLimit(LIMIT);

    runInThread(hierarchy, [&](MemoryTracker &)
    {
        DB::CurrentThread::get().untracked_memory_limit = MB;
        {
            LockMemoryExceptionInThread lock(VariableContext::Global);
            std::ignore = CurrentMemoryTracker::alloc(OVER_LIMIT);
        }
        expectMemoryLimitExceeded(1);
        std::ignore = CurrentMemoryTracker::free(OVER_LIMIT);
    });
}

/// Frees charged to another tracker, flushed by `free` or by `~MemoryTrackerSwitcher`, do not settle the allocations the
/// query holds without a check.
TEST(MemoryTracker, FreeInSwitchedScopeKeepsUncheckedAllocations)
{
    MemoryTrackerHierarchy hierarchy;
    hierarchy.process.setHardLimit(MB);
    MemoryTracker other(&total_memory_tracker, VariableContext::User, /*log_peak_memory_usage_in_destructor_=*/ false);
    other.adjustWithUntrackedMemory(2 * MB);

    runInThread(hierarchy, [&](MemoryTracker &)
    {
        DB::CurrentThread::get().untracked_memory_limit = MB;
        {
            LockMemoryExceptionInThread lock(VariableContext::Global);
            std::ignore = CurrentMemoryTracker::alloc(MB + MB / 2);
        }
        {
            DB::MemoryTrackerSwitcher switcher(&other);
            std::ignore = CurrentMemoryTracker::free(MB + MB / 4);
            std::ignore = CurrentMemoryTracker::free(3 * MB / 4);
        }
        expectMemoryLimitExceeded(1);
        std::ignore = CurrentMemoryTracker::free(MB + MB / 2);
    });
}

/// An allocation that does not enforce the limit, e.g. by `SYSTEM ALLOCATE MEMORY`, does not make the next one check it.
TEST(MemoryTracker, UnenforcedAllocationIsNotCheckedByNextAllocation)
{
    MemoryTrackerHierarchy hierarchy;
    hierarchy.process.setHardLimit(LIMIT);

    runInThread(hierarchy, [&](MemoryTracker &)
    {
        DB::CurrentThread::get().untracked_memory_limit = MB;
        std::ignore = CurrentMemoryTracker::allocNoThrow(OVER_LIMIT);
        EXPECT_NO_THROW(std::ignore = CurrentMemoryTracker::alloc(1));
        std::ignore = CurrentMemoryTracker::free(OVER_LIMIT + 1);
    });
}

/// The checked allocations that an unenforced allocation, e.g. by `operator new`, flushes with its own are checked by the
/// next allocation.
TEST(MemoryTracker, CheckedAllocationsFlushedByUnenforcedAllocationAreCheckedByNextAllocation)
{
    MemoryTrackerHierarchy hierarchy;
    hierarchy.process.setHardLimit(MB);

    runInThread(hierarchy, [&](MemoryTracker &)
    {
        DB::CurrentThread::get().untracked_memory_limit = MB;
        /// Each checked allocation stays in the batch, and the unenforced one fills it, so the batch is flushed without a check.
        for (int round = 0; round < 2; ++round)
        {
            std::ignore = CurrentMemoryTracker::alloc(3 * MB / 4);
            std::ignore = CurrentMemoryTracker::allocNoThrow(MB / 2);
        }
        expectMemoryLimitExceeded(1);
        std::ignore = CurrentMemoryTracker::free(5 * MB / 2);
    });
}

/// The unchecked flushes of a thread do not follow it into the next group it attaches to.
TEST(MemoryTracker, UncheckedFlushesDoNotFollowThreadToAnotherGroup)
{
    std::thread([&]
    {
        DB::ThreadStatus thread_status;
        auto context = getContext().context;
        auto first = std::make_shared<DB::ThreadGroup>(context, 0);
        auto second = std::make_shared<DB::ThreadGroup>(context, 0);

        DB::CurrentThread::attachToGroup(first);
        thread_status.untracked_memory_limit = MB;
        {
            LockMemoryExceptionInThread lock(VariableContext::Global);
            std::ignore = CurrentMemoryTracker::alloc(8 * MB);
        }
        std::ignore = CurrentMemoryTracker::free(8 * MB);
        DB::CurrentThread::detachFromGroupIfNotDetached();

        /// The second group is over its limit, so any check of it fails, and the attach itself does not fill a batch.
        second->memory_tracker.adjustWithUntrackedMemory(MB);
        second->memory_tracker.setHardLimit(1);
        thread_status.untracked_memory_limit = 16 * MB;
        EXPECT_NO_THROW({
            DB::CurrentThread::attachToGroup(second);
            thread_status.untracked_memory_limit = MB;
            std::ignore = CurrentMemoryTracker::alloc(64);
        });
        std::ignore = CurrentMemoryTracker::free(64);
        DB::CurrentThread::detachFromGroupIfNotDetached();
        second->memory_tracker.adjustWithUntrackedMemory(-MB);
    }).join();
}

/// The unchecked flushes made at the detach of short tasks stay with their group, so a later task of the group checks them,
/// also on another thread.
TEST(MemoryTracker, UncheckedFlushesStayWithTheirGroup)
{
    DB::ThreadGroupPtr group;
    std::thread([&]
    {
        DB::ThreadStatus thread_status;
        group = std::make_shared<DB::ThreadGroup>(getContext().context, 0);

        for (int task = 0; task < 2; ++task)
        {
            DB::CurrentThread::attachToGroup(group);
            thread_status.untracked_memory_limit = MB;
            std::ignore = CurrentMemoryTracker::alloc(3 * MB / 4);
            DB::CurrentThread::detachFromGroupIfNotDetached();
        }
    }).join();

    std::thread([&]
    {
        DB::ThreadStatus thread_status;
        group->memory_tracker.setHardLimit(MB);
        thread_status.untracked_memory_limit = 16 * MB;
        DB::CurrentThread::attachToGroup(group);
        thread_status.untracked_memory_limit = MB;
        expectMemoryLimitExceeded(1);
        std::ignore = CurrentMemoryTracker::free(3 * MB / 2);
        DB::CurrentThread::detachFromGroupIfNotDetached();
        group.reset();
    }).join();
}

/// A nested group that charges its parent, e.g. of `EXPLAIN ANALYZE`, shares the unchecked flushes with it.
TEST(MemoryTracker, UncheckedFlushesOfNestedGroupStayWithParent)
{
    DB::ThreadGroupPtr parent;
    DB::ThreadGroupPtr nested;
    std::thread([&]
    {
        DB::ThreadStatus thread_status;
        parent = std::make_shared<DB::ThreadGroup>(getContext().context, 0);
        nested = DB::ThreadGroup::createForExplainAnalyze(parent);

        for (int task = 0; task < 2; ++task)
        {
            DB::CurrentThread::attachToGroup(nested);
            thread_status.untracked_memory_limit = MB;
            std::ignore = CurrentMemoryTracker::alloc(3 * MB / 4);
            DB::CurrentThread::detachFromGroupIfNotDetached();
        }
    }).join();

    std::thread([&]
    {
        DB::ThreadStatus thread_status;
        parent->memory_tracker.setHardLimit(MB);
        thread_status.untracked_memory_limit = 16 * MB;
        DB::CurrentThread::attachToGroup(parent);
        thread_status.untracked_memory_limit = MB;
        expectMemoryLimitExceeded(1);
        DB::CurrentThread::detachFromGroupIfNotDetached();

        parent->memory_tracker.setHardLimit(0);
        DB::CurrentThread::attachToGroup(nested);
        std::ignore = CurrentMemoryTracker::free(3 * MB / 2);
        DB::CurrentThread::detachFromGroupIfNotDetached();
        nested.reset();
        parent.reset();
    }).join();
}

/// The nested group keeps them as well, so a check of its parent does not settle its own limit.
TEST(MemoryTracker, UncheckedFlushesOfNestedGroupStayWithIt)
{
    std::thread([&]
    {
        DB::ThreadStatus thread_status;
        auto parent = std::make_shared<DB::ThreadGroup>(getContext().context, 0);
        auto nested = DB::ThreadGroup::createForExplainAnalyze(parent);

        for (int task = 0; task < 2; ++task)
        {
            DB::CurrentThread::attachToGroup(nested);
            thread_status.untracked_memory_limit = MB;
            std::ignore = CurrentMemoryTracker::alloc(3 * MB / 4);
            DB::CurrentThread::detachFromGroupIfNotDetached();
        }

        /// The parent has no limit, so the check made by this allocation passes.
        DB::CurrentThread::attachToGroup(parent);
        thread_status.untracked_memory_limit = MB;
        std::ignore = CurrentMemoryTracker::alloc(1);
        std::ignore = CurrentMemoryTracker::free(1);
        DB::CurrentThread::detachFromGroupIfNotDetached();

        nested->memory_tracker.setHardLimit(MB);
        thread_status.untracked_memory_limit = 16 * MB;
        DB::CurrentThread::attachToGroup(nested);
        thread_status.untracked_memory_limit = MB;
        expectMemoryLimitExceeded(1);
        nested->memory_tracker.setHardLimit(0);
        std::ignore = CurrentMemoryTracker::free(3 * MB / 2);
        DB::CurrentThread::detachFromGroupIfNotDetached();
    }).join();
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
