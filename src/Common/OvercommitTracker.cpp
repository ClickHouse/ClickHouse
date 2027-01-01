#include <Common/OvercommitTracker.h>

#include <Common/ProfileEvents.h>
#include <Common/CurrentMetrics.h>
#include <Common/MemoryTracker.h>
#include <Interpreters/ProcessList.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <chrono>
#include <shared_mutex>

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

/// `wait_for` adds its duration to `steady_clock::now` in nanoseconds, which cannot represent a
/// far-future deadline, so a wait longer than one slice is taken in slices and re-armed.
constexpr std::chrono::microseconds MAX_WAIT_SLICE = std::chrono::hours(24);

OvercommitTracker::OvercommitTracker(DB::ProcessList * process_list_)
    : picked_tracker(nullptr)
    , process_list(process_list_)
    , cancellation_state(QueryCancellationState::NONE)
    , required_memory(0)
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

    // NOTE: Do not change the order of locks
    //
    // global mutex must be acquired before overcommit_m, because
    // method OvercommitTracker::onQueryStop(MemoryTracker *) is
    // always called with already acquired global mutex in
    // ProcessListEntry::~ProcessListEntry().
    DB::ProcessList::Lock global_lock(process_list->getMutex());
    std::unique_lock lk(overcommit_m);

    Waiter waiter(amount);
    waiters.push_back(waiter);
    required_memory += amount;
    SCOPE_EXIT(if (!waiter.admitted) removeWaiter(waiter));

    /// The memory may have been freed before `overcommit_m` was locked, and nothing would report it again.
    /// The query that others wait for must stop even if its own allocation fits.
    const bool is_picked = cancellation_state != QueryCancellationState::NONE && picked_tracker == tracker;
    if (!is_picked)
        admitWaiters(limited_tracker, &waiter);
    if (waiter.admitted)
        return OvercommitResult::MEMORY_FREED;

    pickQueryToExclude();
    chassert(cancellation_state != QueryCancellationState::NONE);
    global_lock.unlock();

    // If no query was chosen we need to stop current query.
    // This may happen if no soft limit is set.
    if (picked_tracker == nullptr)
    {
        // Here state can not be RUNNING, because it requires
        // picked_tracker to be not null pointer.
        chassert(cancellation_state == QueryCancellationState::SELECTED);
        cancellation_state = QueryCancellationState::NONE;
        return OvercommitResult::DISABLED;
    }
    if (picked_tracker == tracker)
    {
        // Query of the provided as an argument memory tracker was chosen.
        // It may happen even when current state is RUNNING, because
        // ThreadStatus::~ThreadStatus may call MemoryTracker::alloc.
        cancellation_state = QueryCancellationState::RUNNING;
        return OvercommitResult::SELECTED;
    }

    const auto wait_start_time = std::chrono::steady_clock::now();
    auto finished = [this, &waiter]()
    {
        return waiter.admitted || cancellation_state == QueryCancellationState::NONE;
    };
    bool timeout = true;
    while (true)
    {
        const auto elapsed = std::chrono::duration_cast<std::chrono::microseconds>(std::chrono::steady_clock::now() - start_time);
        if (elapsed >= max_wait_time)
            break;
        if (cv.wait_for(lk, std::min(max_wait_time - elapsed, MAX_WAIT_SLICE), finished))
        {
            timeout = false;
            break;
        }
    }
    ProfileEvents::increment(
        ProfileEvents::MemoryOvercommitWaitTimeMicroseconds, (std::chrono::steady_clock::now() - wait_start_time) / 1us);

    if (waiter.admitted)
        return OvercommitResult::MEMORY_FREED;
    return timeout ? OvercommitResult::TIMEOUTED : OvercommitResult::NOT_ENOUGH_FREED;
}

void OvercommitTracker::admitWaiters(const MemoryTracker & limited_tracker, const Waiter * current)
{
    /// Not even zero bytes fit.
    if (limited_tracker.isHardLimitExceeded(/*excluded=*/ required_memory))
        return;

    bool need_notify = false;
    for (auto it = waiters.begin(); it != waiters.end();)
    {
        auto & waiter = *it;
        ++it;
        if (limited_tracker.isHardLimitExceeded(/*excluded=*/ required_memory - waiter.amount))
            continue;

        waiter.admitted = true;
        removeWaiter(waiter);
        need_notify |= &waiter != current;
    }

    if (need_notify)
        cv.notify_all();
}

void OvercommitTracker::removeWaiter(Waiter & waiter)
{
    waiters.erase(waiters.iterator_to(waiter));
    required_memory -= waiter.amount;
    resetIfNobodyWaits();
}

void OvercommitTracker::tryContinueQueryExecutionAfterFree(const MemoryTracker & limited_tracker)
{
    DENY_ALLOCATIONS_IN_SCOPE;

    if (OvercommitTrackerBlockerInThread::isBlocked())
        return;

    {
        std::shared_lock read_lock(overcommit_m);
        if (waiters.empty() || limited_tracker.isHardLimitExceeded(/*excluded=*/ required_memory))
            return;
    }

    std::lock_guard lk(overcommit_m);
    admitWaiters(limited_tracker);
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
        cv.notify_all();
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
