#pragma once

#include <Common/Stopwatch.h>

#include <algorithm>

namespace DB
{

/**
 * The purpose of this helper class is to provide a good value for prefetch look ahead (how distant row we should prefetch on the given iteration)
 * based on the latency of a single iteration of the given cycle.
 *
 * Assumed usage pattern is the following:
 *
 * PrefetchingHelper prefetching; /// When object is created, it starts a watch to measure iteration latency.
 * size_t prefetch_look_ahead = prefetching.getInitialLookAheadValue(); /// Initially it provides you with some reasonable default value.
 *
 * for (size_t i = 0; i < end; ++i)
 * {
 *     if (i == prefetching.iterationsToMeasure()) /// When enough iterations passed, we are able to make a fairly accurate estimation of a single iteration latency.
 *         prefetch_look_ahead = prefetching.calcPrefetchLookAhead(); /// Based on this estimation we can choose a good value for prefetch_look_ahead.
 *
 *     ... main loop body ...
 * }
 *
 */
class PrefetchingHelper
{
public:
    size_t calcPrefetchLookAhead()
    {
        static constexpr auto assumed_load_latency_ns = 100;
        static constexpr auto just_coefficient = 4;
        static constexpr auto numerator = just_coefficient * assumed_load_latency_ns * iterations_to_measure;
        size_t elapsed_ns = watch.elapsedNanoseconds();
        if (unlikely(elapsed_ns == 0))
            return max_look_ahead_value;
        size_t look_ahead = (numerator + elapsed_ns - 1) / elapsed_ns;
        return std::clamp<size_t>(look_ahead, min_look_ahead_value, max_look_ahead_value);
    }

    static constexpr size_t getInitialLookAheadValue() { return min_look_ahead_value; }

    static constexpr size_t getMaxLookAheadValue() { return max_look_ahead_value; }

    static constexpr size_t iterationsToMeasure() { return iterations_to_measure; }

private:
    static constexpr size_t iterations_to_measure = 100;
    static constexpr size_t min_look_ahead_value = 4;
    static constexpr size_t max_look_ahead_value = 32;

    Stopwatch watch;
};

/// On aarch64 the address is kept in a register: otherwise clang folds a part of the index scaling into the prefetch
/// (`prfm pldl1keep, [x9, x8, lsl #3]`), and on Neoverse V1 that form is slower than no prefetch at all. With
/// `for_write`, the line is prefetched for a store.
template <bool for_write = false>
ALWAYS_INLINE inline void prefetchAddress(const void * address)
{
#if defined(__aarch64__)
    __asm__("" : "+r"(address));
#endif
    __builtin_prefetch(address, for_write);
}

/// Calls `visit(i, slot_of(i))` for every `i` in [0, count), where a slot is what the visit of `i` needs to find its
/// cell, such as a hash or a home cell. While `i` is visited, the slot of `i + distance` is computed and given to
/// `prefetch`, so the cache misses of `distance` visits overlap. Each slot is computed once and waits in a ring until
/// its visit. The last `distance` visits prefetch nothing, so they have a loop of their own.
template <size_t distance, typename SlotOf, typename Prefetch, typename Visit>
ALWAYS_INLINE inline void forEachWithPrefetch(size_t count, SlotOf && slot_of, Prefetch && prefetch, Visit && visit)
{
    size_t slots[distance];
    for (size_t i = 0; i < std::min(distance, count); ++i)
    {
        slots[i] = slot_of(i);
        prefetch(slots[i]);
    }

    size_t i = 0;
    for (; i + distance < count; ++i)
    {
        size_t & next = slots[i % distance];
        const size_t slot = next;
        next = slot_of(i + distance);
        prefetch(next);
        visit(i, slot);
    }
    for (; i < count; ++i)
        visit(i, slots[i % distance]);
}

/// `min_bytes_for_prefetch` marks where a hash table whose cells carry an aggregate-state pointer
/// stops fitting in caches. What decides how many lookups miss is the number of cells - one random
/// probe each - not how wide they are, so a table of key-only cells has to start prefetching at the
/// same number of cells, which for it means fewer bytes. Scale the threshold by the ratio of the
/// cell to its mapped counterpart; for a table that does carry the pointer the ratio is 1.
/// Both carriers of the threshold go through here: `Aggregator`'s own prefetch gates and the
/// self-prefetching `HashMethodSerialized`.
template <typename Data, bool has_mapped>
size_t minBytesForPrefetch(size_t min_bytes_for_prefetch)
{
    if constexpr (has_mapped)
        return min_bytes_for_prefetch;
    else
    {
        using Cell = typename Data::cell_type;
        /// The mapped counterpart of this cell is the same cell plus an aligned pointer to the aggregate state.
        static constexpr size_t alignment = alignof(void *);
        static constexpr size_t mapped_cell_size = ((sizeof(Cell) + sizeof(void *) + alignment - 1) / alignment) * alignment;

        return min_bytes_for_prefetch * sizeof(Cell) / mapped_cell_size;
    }
}

/// The size compared with `minBytesForPrefetch`. A two-level table allocates all its buckets up front, so until one
/// grows its buffer is a constant; count its keys instead, as the smallest table that holds them at load factor 1/2.
template <typename Table>
size_t bytesForPrefetch(const Table & table)
{
    const size_t buffer_bytes = table.getBufferSizeInBytes();
    if constexpr (requires { Table::NUM_BUCKETS; Table::Impl::initial_buffer_bytes; })
    {
        if (buffer_bytes == Table::NUM_BUCKETS * Table::Impl::initial_buffer_bytes)
            return std::min(buffer_bytes, 2 * table.size() * sizeof(typename Table::cell_type));
    }
    return buffer_bytes;
}

}
