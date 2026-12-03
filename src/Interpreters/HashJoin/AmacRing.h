#pragma once

#include <base/defines.h>
#include <base/types.h>

#include <bit>

namespace DB
{

/// AMAC (asynchronous memory access chaining): each visit of an in-flight row takes one memory-dependent step and prefetches the next.
/// A core can keep only a limited number of cache misses outstanding, and the ring needs about that many rows: fewer leave memory
/// idle, and more add nothing. The CPU does not report that number, so one size serves every CPU.
constexpr size_t amac_ring_size = 32;
/// `amacRun` keeps the active slots in a 64-bit mask.
static_assert(amac_ring_size <= 64);

enum class AmacStepResult : UInt8
{
    Advance,
    Done,
};

/// `start` fills a slot, or returns `false` if it handled the row synchronously. `step` advances or completes an active slot.
/// `amacRun` copies the policy, so the policy writes results through pointers or references. The `Policy::Ring` starts value-initialized.
template <typename Policy>
void amacRun(Policy & policy_arg, size_t rows)
{
    /// The local copy keeps the fields in registers: behind `Policy &`, a store through a pointer in `start` or `step` could alias them.
    Policy policy = policy_arg;

    typename Policy::Ring ring{};
    size_t next = 0;
    UInt64 active = 0;

    auto refill = [&](size_t s, size_t & next_row) ALWAYS_INLINE -> bool
    {
        while (next_row < rows)
        {
            const size_t row = next_row++;
            if (policy.start(ring, s, row))
                return true;
        }
        return false;
    };

    for (size_t s = 0; s < amac_ring_size && refill(s, next); ++s)
        active |= UInt64{1} << s;

    /// A refill leaves a slot inactive only after it exhausts the input. While rows remain, every slot is active.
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
