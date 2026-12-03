#pragma once

#include <base/arithmeticOverflow.h>

#include <algorithm>
#include <atomic>
#include <limits>

namespace DB
{

/// The admission rule of a hash join that may spill: an insert that would add `bytes` is admitted only if what the join
/// holds, what other inserts in progress reserved and `bytes` stay under the limit (`max_bytes_before_external_join`).
/// `tryReserve` adds to the reservations before it loads what the join holds, and an insert adds what it allocated to what
/// the join holds before it calls `release`. So a check sees every byte at least once.
class JoinSpillBudget
{
public:
    explicit JoinSpillBudget(size_t limit_) : limit(limit_) {}

    /// `also_fits` must fit together with `bytes`, but is not reserved: every insert that comes checks the same next table, and
    /// a reservation of it would make a concurrent check count it twice.
    template <typename LoadHeld>
    bool tryReserve(size_t bytes, size_t also_fits, LoadHeld && load_held)
    {
        if (add(bytes, also_fits) >= limit)
            return false;

        const size_t prev = reserved.fetch_add(bytes, std::memory_order_acq_rel);
        const size_t held = load_held();
        if (add(add(add(held, prev), bytes), also_fits) >= limit)
        {
            reserved.fetch_sub(bytes, std::memory_order_release);
            return false;
        }
        return true;
    }

    /// For an insert that goes ahead whatever the limit says. Returns the bytes reserved, to pass to `release`.
    size_t reserveUnchecked(size_t bytes)
    {
        bytes = std::min(bytes, limit);
        reserved.fetch_add(bytes, std::memory_order_acq_rel);
        return bytes;
    }

    /// Call after the bytes are added to what the join holds, or once they will not be added.
    void release(size_t bytes) { reserved.fetch_sub(bytes, std::memory_order_release); }

    size_t getReserved() const { return reserved.load(std::memory_order_acquire); }

    /// Whether what the join holds and the reservations reach the limit. It loads the reservations first, as `tryReserve` does.
    template <typename LoadHeld>
    bool exhausted(LoadHeld && load_held) const
    {
        const size_t reserved_now = getReserved();
        return add(load_held(), reserved_now) >= limit;
    }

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
    std::atomic<size_t> reserved{0};
};

}
