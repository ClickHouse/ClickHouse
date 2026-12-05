#pragma once

#include <base/arithmeticOverflow.h>
#include <base/defines.h>

#include <atomic>
#include <limits>
#include <memory>

namespace DB
{

/// Byte budget (`max_bytes_before_external_join`) shared by `SpillingHashJoin`, `HashJoin`, and `GraceHashJoin`.
class JoinSpillBudget
{
public:
    /// The limit of a join that cannot spill: no threshold, no temporary disk, or a join that `GraceHashJoin` cannot run.
    static constexpr size_t unlimited = std::numeric_limits<size_t>::max();

    explicit JoinSpillBudget(size_t limit_)
        : limit(limit_)
    {
    }

    size_t getLimit() const { return limit; }
    size_t getUsed() const { return used.load(std::memory_order_acquire); }

    /// Admits `bytes` if `used + bytes + also_fits < limit`. `also_fits` is checked without adding to `used` so concurrent
    /// arrivals do not count the upcoming round's hash tables more than once.
    bool tryAcquire(size_t bytes, size_t also_fits = 0)
    {
        if (add(bytes, also_fits) >= limit)
            return false;

        const size_t prev = used.fetch_add(bytes, std::memory_order_acq_rel);
        if (add(add(prev, bytes), also_fits) >= limit)
        {
            used.fetch_sub(bytes, std::memory_order_release);
            return false;
        }
        return true;
    }

    void acquireUnchecked(size_t bytes)
    {
        if (bytes == 0)
            return;
        used.fetch_add(bytes, std::memory_order_acq_rel);
    }

    void release(size_t bytes)
    {
        if (bytes == 0)
            return;
        [[maybe_unused]] const size_t prev = used.fetch_sub(bytes, std::memory_order_release);
        chassert(prev >= bytes);
    }

    bool exhausted() const { return getUsed() >= limit; }

    static size_t add(size_t a, size_t b)
    {
        size_t res = 0;
        return common::addOverflow(a, b, res) ? std::numeric_limits<size_t>::max() : res;
    }

    static size_t mul(size_t a, size_t b)
    {
        size_t res = 0;
        return common::mulOverflow(a, b, res) ? std::numeric_limits<size_t>::max() : res;
    }

private:
    const size_t limit;
    std::atomic<size_t> used{0};
};

using JoinSpillBudgetPtr = std::shared_ptr<JoinSpillBudget>;
}
