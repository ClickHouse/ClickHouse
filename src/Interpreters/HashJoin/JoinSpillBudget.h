#pragma once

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
    size_t getLimit() const { return isUnlimited() ? std::numeric_limits<size_t>::max() : limit; }
    size_t getUsed() const { return used.load(std::memory_order_acquire); }

    /// Room above the limit for the largest row, which a spill cannot make smaller.
    size_t getRowAllowance() const { return row_allowance.load(std::memory_order_relaxed); }
    void raiseRowAllowance(size_t bytes)
    {
        size_t current = getRowAllowance();
        while (current < bytes && !row_allowance.compare_exchange_weak(current, bytes, std::memory_order_relaxed))
        {
        }
    }
    void resetRowAllowance() { row_allowance.store(0, std::memory_order_relaxed); }

    /// The limit with that room.
    size_t getCap() const { return getLimit() + std::min(getRowAllowance(), std::numeric_limits<size_t>::max() - getLimit()); }

    /// The largest `bytes` that `tryAcquire(bytes, planned)` accepts now. Other streams can take this room before the caller does.
    size_t remaining(size_t planned = 0) const
    {
        const size_t charged = getUsed() + planned;
        const size_t cap = getCap();
        return charged < cap ? cap - charged - 1 : 0;
    }

    /// Acquires `bytes` if `used + bytes + bytes_to_keep_free < getCap()`. `bytes_to_keep_free` is checked but not acquired, so
    /// that concurrent blocks do not each count the tables of the next round. A refused request never shows in `used`, so a concurrent
    /// `exhausted` does not see it.
    bool tryAcquire(size_t bytes, size_t bytes_to_keep_free = 0)
    {
        chassert(!isUnlimited());
        size_t current = used.load(std::memory_order_acquire);
        while (current + bytes + bytes_to_keep_free < getCap())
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

    bool exhausted() const { return getUsed() >= getCap(); }

private:
    const size_t limit;
    std::atomic<size_t> used{0};
    std::atomic<size_t> row_allowance{0};
};

using JoinSpillBudgetPtr = std::shared_ptr<JoinSpillBudget>;
}
