#pragma once

#include <Interpreters/QueryJoinSpillBudget.h>
#include <base/defines.h>

#include <algorithm>
#include <atomic>
#include <limits>
#include <memory>

namespace DB
{

/// Byte budget of the spill threshold (`max_bytes_before_external_join` or `max_bytes_ratio_before_external_join`) shared by
/// `SpillingHashJoin`, `HashJoin`, and `GraceHashJoin`.
class JoinSpillBudget
{
public:
    /// The limit of a join that cannot spill. It is zero, as in the settings, so that a threshold of `UINT64_MAX` still checks
    /// the workload limits. An unlimited budget counts nothing, and `tryAcquire` must not be called on it.
    static constexpr size_t unlimited = 0;

    explicit JoinSpillBudget(size_t limit_)
        : limit(limit_)
    {
    }

    bool isUnlimited() const { return limit == unlimited; }
    /// The limit of the join, lowered to its share of the spill budget of the query while the query is over that budget.
    size_t getLimit() const { return isUnlimited() ? std::numeric_limits<size_t>::max() : std::min(limit, getQueryShareLimit()); }
    /// The limit of the join alone, without its share of the spill budget of the query.
    size_t getOwnLimit() const { return isUnlimited() ? std::numeric_limits<size_t>::max() : limit; }
    size_t getUsed() const { return used.load(std::memory_order_acquire); }

    /// The largest `bytes` that `tryAcquire(bytes, planned)` accepts now. Other streams can take this room before the caller does.
    size_t remaining(size_t planned = 0) const
    {
        const size_t charged = getUsed() + planned;
        return charged < getLimit() ? getLimit() - charged - 1 : 0;
    }

    /// Acquires `bytes` if `used + bytes + bytes_to_keep_free < getLimit()`. `bytes_to_keep_free` is checked but not acquired, so
    /// that concurrent blocks do not each count the tables of the next round. A refused request never shows in `used`, so a concurrent
    /// `exhausted` does not see it.
    bool tryAcquire(size_t bytes, size_t bytes_to_keep_free = 0)
    {
        chassert(!isUnlimited());
        size_t current = used.load(std::memory_order_acquire);
        while (current + bytes + bytes_to_keep_free < getLimit())
            if (used.compare_exchange_weak(current, current + bytes, std::memory_order_acq_rel))
                return true;
        return false;
    }

    void acquireUnchecked(size_t bytes)
    {
        if (!isUnlimited())
            used.fetch_add(bytes, std::memory_order_acq_rel);
    }

    void release(size_t bytes)
    {
        if (isUnlimited())
            return;
        [[maybe_unused]] const size_t prev = used.fetch_sub(bytes, std::memory_order_release);
        chassert(prev >= bytes);
    }

    /// Replaces a charge of `charged` bytes with `retained`. It checks no limit and does not throw, so it can run on unwind.
    void settle(size_t charged, size_t retained)
    {
        if (retained > charged)
            acquireUnchecked(retained - charged);
        else
            release(charged - retained);
    }

    bool exhausted() const { return getUsed() >= getLimit(); }

    /// Set before other threads use the budget. Null if the query has no join spill budget.
    void setQueryShare(std::shared_ptr<JoinSpillBudgetShare> share) { query_share = std::move(share); }
    const std::shared_ptr<JoinSpillBudgetShare> & getQueryShare() const { return query_share; }

    /// Only the build is held to the share: a bucket that `GraceHashJoin` loads back can keep rows that no split divides
    /// (NULL keys, a frequent key), and then every load would double the bucket count again.
    void stopQueryShare() { query_share_active.store(false, std::memory_order_relaxed); }

private:
    size_t getQueryShareLimit() const
    {
        /// A join is counted in the budget of the query once it holds something.
        if (!query_share || !query_share_active.load(std::memory_order_relaxed) || getUsed() == 0)
            return std::numeric_limits<size_t>::max();
        const size_t share = query_share->getBytesWhenOverBudget();
        return share ? share : std::numeric_limits<size_t>::max();
    }

    const size_t limit;
    std::atomic<size_t> used{0};
    std::shared_ptr<JoinSpillBudgetShare> query_share;
    std::atomic<bool> query_share_active{true};
};

using JoinSpillBudgetPtr = std::shared_ptr<JoinSpillBudget>;
}
