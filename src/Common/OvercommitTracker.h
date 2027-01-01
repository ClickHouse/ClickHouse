#pragma once

#include <base/types.h>
#include <Core/Types.h>
#include <boost/core/noncopyable.hpp>
#include <boost/intrusive/list.hpp>
#include <Poco/Logger.h>
#include <chrono>
#include <mutex>
#include <optional>
#include <semaphore>
#include <unordered_map>
#include <Common/SharedMutex.h>

// This struct is used for the comparison of query memory usage.
struct OvercommitRatio
{
    OvercommitRatio(Int64 committed_, Int64 soft_limit_)
        : committed(committed_)
        , soft_limit(soft_limit_)
    {}

    friend bool operator<(OvercommitRatio const & lhs, OvercommitRatio const & rhs) noexcept
    {
        Int128 lhs_committed = lhs.committed;
        Int128 lhs_soft_limit = lhs.soft_limit;
        Int128 rhs_committed = rhs.committed;
        Int128 rhs_soft_limit = rhs.soft_limit;
        // (a / b < c / d) <=> (a * d < c * b)
        return (lhs_committed * rhs_soft_limit) < (rhs_committed * lhs_soft_limit)
            || (lhs_soft_limit == 0 && rhs_soft_limit > 0)
            || (lhs_committed == 0 && rhs_committed == 0 && lhs_soft_limit > rhs_soft_limit);
    }

    // actual query memory usage
    Int64 committed;
    // guaranteed amount of memory query can use
    Int64 soft_limit;
};

class MemoryTracker;

namespace DB
{
    class ProcessList;
    struct ProcessListForUser;
}

enum class OvercommitResult : uint8_t
{
    NONE,
    DISABLED,
    MEMORY_FREED,
    SELECTED,
    TIMEOUTED,
    NOT_ENOUGH_FREED,
};

enum class QueryCancellationState : uint8_t
{
    NONE     = 0,  // Hard limit is not reached, there is no selected query to kill.
    SELECTED = 1,  // Hard limit is reached, query to stop was chosen but it still is not aware of cancellation.
    RUNNING  = 2,  // Hard limit is reached, selected query has started the process of cancellation.
};

// Usually it's hard to set some reasonable hard memory limit
// (especially, the default value). This class introduces new
// mechanism for the limiting of memory usage.
// Soft limit represents guaranteed amount of memory query/user
// may use. It's allowed to exceed this limit. But if hard limit
// is reached, query with the biggest overcommit ratio
// is killed to free memory.
struct OvercommitTracker : boost::noncopyable
{
    /// Waits until `amount` bytes of the query `tracker`, already charged to `limited_tracker`, fit into its hard limit.
    OvercommitResult needToStopQuery(MemoryTracker * tracker, Int64 amount, const MemoryTracker & limited_tracker);

    /// Call after the memory usage of `limited_tracker` has decreased.
    void tryContinueQueryExecutionAfterFree(const MemoryTracker & limited_tracker);

    /// For an allocation that does not wait: whether the usage of `limited_tracker` plus `additional` bytes fits into its
    /// hard limit when the waiting allocations are not counted. `tracker` is the query, or nullptr outside of a query.
    /// Returns false if nobody waits, or if the others wait for this query to stop.
    bool fitsWithoutWaiters(const MemoryTracker * tracker, const MemoryTracker & limited_tracker, Int64 additional = 0);

    void onQueryStop(MemoryTracker * tracker);

    virtual ~OvercommitTracker();

protected:
    explicit OvercommitTracker(DB::ProcessList * process_list_);

    virtual void pickQueryToExcludeImpl() = 0;

    // This mutex is used to disallow concurrent access
    // to picked_tracker and cancellation_state variables.
    DB::SharedMutex overcommit_m;

    // Specifies memory tracker of the chosen to stop query.
    // If soft limit is not set, all the queries which reach hard limit must stop.
    // This case is represented as picked tracker pointer is set to nullptr and
    // overcommit tracker is in SELECTED state.
    MemoryTracker * picked_tracker;

    // Global mutex stored in ProcessList is used to synchronize
    // insertion and deletion of queries.
    // OvercommitTracker::pickQueryToExcludeImpl() implementations
    // require this mutex to be locked, because they read list (or sublist)
    // of queries.
    DB::ProcessList * process_list;

    /// An allocation waiting for memory. Lives on the stack of its thread.
    struct Waiter : boost::intrusive::list_base_hook<>
    {
        Waiter(const MemoryTracker * tracker_, Int64 amount_) : tracker(tracker_), amount(amount_) {}

        /// The query.
        const MemoryTracker * const tracker;
        const Int64 amount;
        /// Set under `overcommit_m` when the allocation is removed from `waiters`, except by its own thread.
        std::optional<OvercommitResult> result;
        /// Set under `overcommit_m` until the thread has woken to pick a query.
        bool has_to_pick = false;
        /// Released when `result` or `has_to_pick` is set.
        std::counting_semaphore<> wakeup{0};
    };

    /// In the order of arrival. While no query is picked, the first one is woken to pick it.
    boost::intrusive::list<Waiter> waiters;

private:

    void pickQueryToExclude();

    /// Lets the first waiter pick a query if none is picked.
    void requestPick();

    void reset() noexcept
    {
        picked_tracker = nullptr;
        cancellation_state = QueryCancellationState::NONE;
    }

    /// Admits the waiters that fit into the limit. They are admitted one by one under `overcommit_m`, so two of them
    /// cannot take the same free memory.
    void admitWaiters(const MemoryTracker & limited_tracker);

    /// Whether at least one waiter may fit into the limit.
    bool canAdmit(const MemoryTracker & limited_tracker) const;

    void addWaiter(Waiter & waiter);
    void removeWaiter(Waiter & waiter);
    void finishWaiter(Waiter & waiter, OvercommitResult result);

    // If nobody waits for memory and selected query to stop doesn't know about it,
    // we can continue execution of the selected query.
    void resetIfNobodyWaits() noexcept
    {
        if (waiters.empty() && cancellation_state == QueryCancellationState::SELECTED)
            reset();
    }

    QueryCancellationState cancellation_state;

    /// The total size of `waiters`. The limited tracker counts them, but they are not memory in use.
    Int64 required_memory;

    /// No waiter is smaller. Can be too low after the smallest one has left.
    Int64 smallest_waiter;
};

struct UserOvercommitTracker : OvercommitTracker
{
    explicit UserOvercommitTracker(DB::ProcessList * process_list_, DB::ProcessListForUser * user_process_list_);

    ~UserOvercommitTracker() override = default;

protected:
    void pickQueryToExcludeImpl() override;

private:
    DB::ProcessListForUser * user_process_list;
};

struct GlobalOvercommitTracker : OvercommitTracker
{
    explicit GlobalOvercommitTracker(DB::ProcessList * process_list_);

    ~GlobalOvercommitTracker() override = default;

protected:
    void pickQueryToExcludeImpl() override;
};

// This class is used to disallow tracking during logging to avoid deadlocks.
struct OvercommitTrackerBlockerInThread
{
    OvercommitTrackerBlockerInThread() { ++counter; }
    ~OvercommitTrackerBlockerInThread() { --counter; }

    OvercommitTrackerBlockerInThread(OvercommitTrackerBlockerInThread const &) = delete;
    OvercommitTrackerBlockerInThread & operator=(OvercommitTrackerBlockerInThread const &) = delete;

    static bool isBlocked() { return counter > 0; }

private:
    static thread_local size_t counter;
};
