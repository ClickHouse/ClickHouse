#pragma once

#include <base/defines.h>
#include <base/types.h>

#include <bit>
#include <cstddef>

namespace DB
{

/// AMAC (asynchronous memory access chaining) overlaps cache misses by prefetching the next step of each lookup.
/// The size matches the cache misses one core can keep in flight. CPUs do not report that limit, so one constant serves every CPU.
constexpr size_t amac_ring_size = 32;
static_assert(amac_ring_size <= 64, "`amacRun` keeps active slots in a 64-bit mask");

enum class AmacStepResult : UInt8
{
    Advance,
    Done,
};

/// `start` fills a slot, or returns `false` if it handled the row synchronously.
/// `amacRun` copies `policy_arg`, so `Policy` must write outputs through pointers or references.
template <typename Policy>
void amacRun(Policy & policy_arg, size_t rows)
{
    /// A local copy keeps `Policy` fields in registers. Pointer stores in `start` or `step` could otherwise alias `policy_arg`.
    Policy policy = policy_arg;

    typename Policy::Ring ring{};
    size_t next = 0;
    UInt64 active = 0;

    auto refill = [&](size_t s, size_t & next_row) ALWAYS_INLINE -> bool
    {
        while (next_row < rows)
        {
            const size_t row = next_row;
            ++next_row;
            if (policy.start(ring, s, row))
                return true;
        }
        return false;
    };

    for (size_t s = 0; s < amac_ring_size && refill(s, next); ++s)
        active |= UInt64{1} << s;

    /// `refill` leaves a slot inactive only after exhausting the input, so every slot is active when each pass starts.
    while (next < rows)
    {
        for (size_t s = 0; s < amac_ring_size; ++s)
        {
            if (policy.step(ring, s) == AmacStepResult::Advance)
                continue;
            if (!refill(s, next))
                active &= ~(UInt64{1} << s);
        }
    }

    while (active)
    {
        for (UInt64 mask = active; mask; mask &= mask - 1)
        {
            const size_t s = std::countr_zero(mask);
            if (policy.step(ring, s) == AmacStepResult::Done)
                active &= ~(UInt64{1} << s);
        }
    }
}

}
