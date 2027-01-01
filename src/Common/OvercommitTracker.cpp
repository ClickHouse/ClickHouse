#include <Common/OvercommitTracker.h>

#include <Common/ProfileEvents.h>
#include <Common/CurrentMetrics.h>
#include <Common/MemoryTracker.h>
#include <Interpreters/ProcessList.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <chrono>
#include <limits>
#include <shared_mutex>
#include <utility>

namespace CurrentMetrics
{
    extern const Metric ThreadsInOvercommitTracker;
}

namespace ProfileEvents
{
    extern const Event MemoryOvercommitWaitTimeMicroseconds;
}

using namespace std::chrono_literals;

constexpr std::chrono::microseconds ZERO_MICROSEC = 0us;

/// `try_acquire_for` takes nanoseconds, which cannot represent a very long wait, so it is taken in slices.
constexpr std::chrono::microseconds MAX_WAIT_SLICE = std::chrono::hours(24);

OvercommitTracker::OvercommitTracker(DB::ProcessList * process_list_)
    : picked_tracker(nullptr)
    , process_list(process_list_)
    , cancellation_state(QueryCancellationState::NONE)
    , required_memory(0)
    , smallest_waiter(0)
{}

OvercommitTracker::~OvercommitTracker()
{
    /// Another thread may be finishing `tryContinueQueryExecutionAfterFree`.
    std::lock_guard lk(overcommit_m);
}

OvercommitResult OvercommitTracker::needToStopQuery(MemoryTracker * tracker, Int64 amount, const MemoryTracker & limited_tracker)
{
    DENY_ALLOCATIONS_IN_SCOPE;

    if (OvercommitTrackerBlockerInThread::isBlocked())
        return OvercommitResult::NONE;

    CurrentMetrics::Increment metric_increment(CurrentMetrics::ThreadsInOvercommitTracker);

    const auto max_wait_time = tracker->getOvercommitWaitingTime();
    if (max_wait_time == ZERO_MICROSEC)
        return OvercommitResult::DISABLED;

    const auto start_time = std::chrono::steady_clock::now();

    {
        /// Does not have to wait if it fits, as the memory of the waiting allocations is not in use. But they were first.
        std::shared_lock read_lock(overcommit_m);
        /// Read once, so that both conditions see the same usage.
        const Int64 excess = limited_tracker.getHardLimitExcess();
        const bool fits = excess <= required_memory;
        const bool earlier_waiter_may_fit = excess <= required_memory + amount - smallest_waiter;
        if (!waiters.empty() && picked_tracker != tracker && fits && !earlier_waiter_may_fit)
            return OvercommitResult::MEMORY_FREED;
    }

    // NOTE: Do not change the order of locks
    //
    // global mutex must be acquired before overcommit_m, because
    // method OvercommitTracker::onQueryStop(MemoryTracker *) is
    // always called with already acquired global mutex in
    // ProcessListEntry::~ProcessListEntry().
    DB::ProcessList::Lock global_lock(process_list->getMutex());
    std::unique_lock lk(overcommit_m);

    Waiter waiter(tracker, amount);
    addWaiter(waiter);
    SCOPE_EXIT(if (!waiter.result) removeWaiter(waiter));

    bool has_waited = false;
    while (true)
    {
        /// The memory may have been freed before `overcommit_m` was locked, and nothing would report it again.
        /// The query that others wait for must stop even if its own allocation fits.
        if (picked_tracker != tracker)
            admitWaiters(limited_tracker);
        if (!waiter.result)
            pickQueryToExclude();
        global_lock.unlock();
        if (waiter.result)
            return *waiter.result;

        // If no query was chosen we need to stop current query.
        // This may happen if no soft limit is set.
        if (picked_tracker == nullptr)
        {
            // Here state can not be RUNNING, because it requires
            // picked_tracker to be not null pointer.
            chassert(cancellation_state == QueryCancellationState::SELECTED);
            cancellation_state = QueryCancellationState::NONE;
            return has_waited ? OvercommitResult::NOT_ENOUGH_FREED : OvercommitResult::DISABLED;
        }
        if (picked_tracker == tracker)
        {
            // Query of the provided as an argument memory tracker was chosen.
            // It may happen even when current state is RUNNING, because
            // ThreadStatus::~ThreadStatus may call MemoryTracker::alloc.
            cancellation_state = QueryCancellationState::RUNNING;
            return OvercommitResult::SELECTED;
        }

        lk.unlock();
        has_waited = true;
        const auto wait_start_time = std::chrono::steady_clock::now();
        bool woken = false;
        while (!woken)
        {
            const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start_time);
            if (elapsed >= max_wait_time)
                break;
            woken = waiter.wakeup.try_acquire_for(std::min(max_wait_time - elapsed, MAX_WAIT_SLICE));
        }
        ProfileEvents::increment(
            ProfileEvents::MemoryOvercommitWaitTimeMicroseconds, (std::chrono::steady_clock::now() - wait_start_time) / 1us);

        /// Also with a result: the thread that set it may still use `waiter`.
        lk.lock();
        if (waiter.result)
            return *waiter.result;
        if (!woken)
            return OvercommitResult::TIMEOUTED;

        /// The picked query has stopped, and this thread has to pick the next one.
        lk.unlock();
        global_lock.lock();
        lk.lock();
        waiter.has_to_pick = false;
    }
}

bool OvercommitTracker::canAdmit(const MemoryTracker & limited_tracker) const
{
    return !waiters.empty() && !limited_tracker.isHardLimitExceeded(/*excluded=*/ required_memory - smallest_waiter);
}

void OvercommitTracker::admitWaiters(const MemoryTracker & limited_tracker)
{
    if (!canAdmit(limited_tracker))
        return;

    smallest_waiter = std::numeric_limits<Int64>::max();
    for (auto it = waiters.begin(); it != waiters.end();)
    {
        auto & waiter = *it;
        ++it;
        if (limited_tracker.isHardLimitExceeded(/*excluded=*/ required_memory - waiter.amount))
            smallest_waiter = std::min(smallest_waiter, waiter.amount);
        else
            finishWaiter(waiter, OvercommitResult::MEMORY_FREED);
    }
}

void OvercommitTracker::addWaiter(Waiter & waiter)
{
    smallest_waiter = waiters.empty() ? waiter.amount : std::min(smallest_waiter, waiter.amount);
    waiters.push_back(waiter);
    required_memory += waiter.amount;
}

void OvercommitTracker::finishWaiter(Waiter & waiter, OvercommitResult result)
{
    waiter.result = result;
    removeWaiter(waiter);
    waiter.wakeup.release();
}

void OvercommitTracker::removeWaiter(Waiter & waiter)
{
    waiters.erase(waiters.iterator_to(waiter));
    required_memory -= waiter.amount;
    resetIfNobodyWaits();
    requestPick();
}

void OvercommitTracker::pickQueryToExclude()
{
    if (cancellation_state != QueryCancellationState::NONE)
        return;

    pickQueryToExcludeImpl();
    cancellation_state = QueryCancellationState::SELECTED;

    /// It may be waiting itself.
    for (auto it = waiters.begin(); it != waiters.end();)
    {
        auto & waiter = *it;
        ++it;
        if (waiter.tracker == picked_tracker)
        {
            cancellation_state = QueryCancellationState::RUNNING;
            finishWaiter(waiter, OvercommitResult::SELECTED);
        }
    }
}

void OvercommitTracker::requestPick()
{
    if (cancellation_state != QueryCancellationState::NONE || waiters.empty())
        return;

    auto & waiter = waiters.front();
    if (!std::exchange(waiter.has_to_pick, true))
        waiter.wakeup.release();
}

void OvercommitTracker::tryContinueQueryExecutionAfterFree(const MemoryTracker & limited_tracker)
{
    DENY_ALLOCATIONS_IN_SCOPE;

    if (OvercommitTrackerBlockerInThread::isBlocked())
        return;

    {
        std::shared_lock read_lock(overcommit_m);
        if (!canAdmit(limited_tracker))
            return;
    }

    std::lock_guard lk(overcommit_m);
    admitWaiters(limited_tracker);
}

bool OvercommitTracker::fitsWithoutWaiters(const MemoryTracker * tracker, const MemoryTracker & limited_tracker, Int64 additional)
{
    DENY_ALLOCATIONS_IN_SCOPE;

    /// Also when `OvercommitTrackerBlockerInThread` is active: the mutex of the process list, which it protects, is not locked.
    std::shared_lock lk(overcommit_m);
    return !waiters.empty() && (!tracker || picked_tracker != tracker)
        && !limited_tracker.isHardLimitExceeded(/*excluded=*/ required_memory - additional);
}

void OvercommitTracker::onQueryStop(MemoryTracker * tracker)
{
    DENY_ALLOCATIONS_IN_SCOPE;

    {
        std::shared_lock read_lock(overcommit_m);
        if (picked_tracker != tracker)
            return;
    }

    std::lock_guard lk(overcommit_m);
    if (picked_tracker == tracker)
    {
        reset();
        /// Not here, because the mutex of the process list may be not locked.
        requestPick();
    }
}

UserOvercommitTracker::UserOvercommitTracker(DB::ProcessList * process_list_, DB::ProcessListForUser * user_process_list_)
    : OvercommitTracker(process_list_)
    , user_process_list(user_process_list_)
{}

void UserOvercommitTracker::pickQueryToExcludeImpl()
{
    MemoryTracker * query_tracker = nullptr;
    OvercommitRatio current_ratio{0, 0};
    // At this moment query list must be read only.
    // This is guaranteed by locking global_mutex in OvercommitTracker::needToStopQuery.
    auto & queries = user_process_list->queries;
    for (auto const & query : queries)
    {
        if (query.second->isKilled())
            continue;

        auto * memory_tracker = query.second->getMemoryTracker();
        if (!memory_tracker)
            continue;

        auto ratio = memory_tracker->getOvercommitRatio();
        if (ratio.soft_limit != 0 && current_ratio < ratio)
        {
            query_tracker = memory_tracker;
            current_ratio   = ratio;
        }
    }
    picked_tracker = query_tracker;
}

GlobalOvercommitTracker::GlobalOvercommitTracker(DB::ProcessList * process_list_)
    : OvercommitTracker(process_list_)
{
}

void GlobalOvercommitTracker::pickQueryToExcludeImpl()
{
    MemoryTracker * query_tracker = nullptr;
    OvercommitRatio current_ratio{0, 0};
    // At this moment query list must be read only.
    // This is guaranteed by locking global_mutex in OvercommitTracker::needToStopQuery.
    for (auto const & query : process_list->processes)
    {
        if (query->isKilled())
            continue;

        Int64 user_soft_limit = 0;
        if (auto const * user_process_list = query->getUserProcessList())
            user_soft_limit = user_process_list->user_memory_tracker.getSoftLimit();
        if (user_soft_limit == 0)
            continue;

        auto * memory_tracker = query->getMemoryTracker();
        if (!memory_tracker)
            continue;
        auto ratio = memory_tracker->getOvercommitRatio(user_soft_limit);
        if (current_ratio < ratio)
        {
            query_tracker = memory_tracker;
            current_ratio   = ratio;
        }
    }
    picked_tracker = query_tracker;
}

thread_local size_t OvercommitTrackerBlockerInThread::counter = 0;
