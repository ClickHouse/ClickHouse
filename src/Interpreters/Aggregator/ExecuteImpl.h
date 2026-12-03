#pragma once

/// The per-method execution path of `Aggregator`: `executeImpl` for one aggregation method and the batch loops below it.
/// Their instantiations for every variant and every combination of the template flags dominate the build time of the
/// aggregator, so they are instantiated explicitly in many small translation units that compile in parallel:
/// - `Aggregator/Execute.cpp`: the entry points (`AGGREGATOR_INSTANTIATE_EXECUTE`) for all variants;
/// - `Aggregator/ExecuteBatch*.cpp`: the batch loops (`AGGREGATOR_INSTANTIATE_BATCH_*`) for one group of variants of
///   `Aggregator/VariantGroups.h` and one combination of `prefetch` and `top_k`.
/// Every other translation unit that includes this header declares the instantiations it does not make with
/// `AGGREGATOR_EXTERN_EXECUTE` and `AGGREGATOR_EXTERN_BATCH`, so that it does not instantiate them again.

#include <AggregateFunctions/IAggregateFunction.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveDistinctKeyCounter.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/Aggregator/VariantGroups.h>
#include <Common/ColumnsHashing/LookAheadKeys.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/HashTable/Prefetching.h>
#include <Common/ProfileEvents.h>


namespace ProfileEvents
{
    extern const Event AggregationTopKRowsSkipped;
    extern const Event AggregationTopKKeysEvicted;
    extern const Event AggregationTopKKeysPruned;
    extern const Event AggregationTopKHeapsFrozen;
}

namespace DB
{

/// Not inlined: it runs once per new key, and its exception handling inlined into a consume loop costs the loop
/// registers.
template <bool skip_compiled_aggregate_functions>
void NO_INLINE Aggregator::createAggregateStates(AggregateDataPtr & aggregate_data) const
{
    for (size_t j = 0; j < params.aggregates_size; ++j)
    {
        if constexpr (skip_compiled_aggregate_functions)
            if (is_aggregate_function_compiled[j])
                continue;

        try
        {
            /** An exception may occur if there is a shortage of memory.
              * In order that then everything is properly destroyed, we "roll back" some of the created states.
              * The code is not very convenient.
              */
            aggregate_functions[j]->create(aggregate_data + offsets_of_aggregate_states[j]);
        }
        catch (...)
        {
            for (size_t rollback_j = 0; rollback_j < j; ++rollback_j)
            {
                if constexpr (skip_compiled_aggregate_functions)
                    if (is_aggregate_function_compiled[j])
                        continue;

                aggregate_functions[rollback_j]->destroy(aggregate_data + offsets_of_aggregate_states[rollback_j]);
            }

            throw;
        }
    }
}

/// A learning block that can cross the adaptive freeze threshold runs in slices, so the
/// crossing is detected inside the block instead of after up to a whole block of overshoot.
/// A slice is never shorter than this many rows: the floor bounds the dispatches a table
/// hovering just below the threshold can spend per block, and in exchange the freeze can
/// overshoot the threshold by at most this many keys.
inline constexpr size_t adaptive_learning_slice_rows = 4'096;

template <typename HashTable, typename KeyHolder>
concept HasPrefetchMemberFunc = requires
{
    {std::declval<HashTable>().prefetch(std::declval<KeyHolder>())};
};

template <bool for_sub_range, typename Method>
void NO_INLINE Aggregator::executeImpl(
    Method & method,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
    LastElementCacheStats & consecutive_keys_cache_stats,
    bool no_more_keys,
    bool all_keys_are_const,
    AggregateDataPtr overflow_row,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    UInt64 total_records = consecutive_keys_cache_stats.hits + consecutive_keys_cache_stats.misses;
    double cache_hit_rate = total_records ? static_cast<double>(consecutive_keys_cache_stats.hits) / static_cast<double>(total_records) : 1.0;
    bool use_cache = !is_simple_count && cache_hit_rate >= static_cast<double>(params.min_hit_rate_to_use_consecutive_keys_optimization);

    using State = std::conditional_t<for_sub_range, ColumnsHashing::SubRangeState<typename Method::State>, typename Method::State>;
    using StateNoCache
        = std::conditional_t<for_sub_range, ColumnsHashing::SubRangeState<typename Method::StateNoCache>, typename Method::StateNoCache>;

    /// Const key columns hold one row, addressed as row 0 rather than through the block's range.
    const ColumnsHashing::RowRange rows
        = all_keys_are_const ? ColumnsHashing::RowRange{} : ColumnsHashing::RowRange{row_begin, row_end};

    if (use_cache)
    {
        State state(key_columns, key_sizes, aggregation_state_cache, rows);
        executeImpl(
            method, state, key_columns, aggregates_pool, row_begin, row_end, aggregate_instructions, no_more_keys, all_keys_are_const,
            overflow_row, distinct_key_counter);
        consecutive_keys_cache_stats.update(row_end - row_begin, state.getCacheMissesSinceLastReset());
    }
    else
    {
        StateNoCache state(key_columns, key_sizes, aggregation_state_cache, rows);
        executeImpl(
            method, state, key_columns, aggregates_pool, row_begin, row_end, aggregate_instructions, no_more_keys, all_keys_are_const,
            overflow_row, distinct_key_counter);
    }
}

template <typename Method, typename State>
void Aggregator::executeImpl(
    Method & method,
    State & state,
    const ColumnRawPtrs & key_columns,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    AggregateFunctionInstruction * aggregate_instructions,
    bool no_more_keys,
    bool all_keys_are_const,
    AggregateDataPtr overflow_row,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    /// The block may be aggregated in parts (e.g. the remainder after an adaptive aggregation split),
    /// the keys of the rows before `row_begin` are not needed. If all keys are const, only row 0 is used.
    if constexpr (requires { state.skipRowsBefore(row_begin); })
    {
        if (!all_keys_are_const)
            state.skipRowsBefore(row_begin);
    }

    if (params.top_k && !method.top_k_heap.frozen)
    {
        method.top_k_heap.initIfNeeded(
            key_columns, params.top_k->key_columns,
            params.keys.size(),
            params.top_k->k, params.top_k->directions,
            params.top_k->nulls_directions,
            params.top_k->observation_rows,
            params.top_k->shared_boundary ? &top_k_shared_boundary : nullptr,
            params.top_k->threshold_tracker);

        /// Before the freeze check, which must judge the heap against the latest shared boundary.
        method.top_k_heap.exchangeSharedBoundary();

        if (method.top_k_heap.shouldFreeze())
        {
            method.top_k_heap.freeze();
            ProfileEvents::increment(ProfileEvents::AggregationTopKHeapsFrozen);
        }
    }

    const bool top_k = params.top_k && !method.top_k_heap.frozen;

    /// Prefer `for_sub_range` false and `use_cache` true where the states are the same type: a two-level variant has no
    /// batch loops for a sub-range.
    static constexpr bool for_sub_range = !std::is_same_v<State, typename Method::State> && !std::is_same_v<State, typename Method::StateNoCache>;
    static constexpr bool use_cache = std::is_same_v<State, typename Method::State>
        || std::is_same_v<State, ColumnsHashing::SubRangeState<typename Method::State>>;

    auto execute = [&]<bool prefetch_v, bool top_k_v>(bool no_more_keys_arg, bool use_compiled_functions)
    {
        using Loops = BatchLoops<prefetch_v, top_k_v, Method, for_sub_range, use_cache>;
        static_assert(std::is_same_v<State, typename Loops::State>);
        Loops::run(
            *this, method, state, key_columns, aggregates_pool, row_begin, row_end,
            aggregate_instructions, no_more_keys_arg, all_keys_are_const,
            use_compiled_functions, overflow_row, distinct_key_counter);
    };

    auto dispatch = [&]<bool top_k_v>()
    {
        if (!no_more_keys)
        {
            /// Prefetching doesn't make sense for small hash tables, because they fit in caches entirely.
            /// It also doesn't make sense when building the key holder is expensive: the look-ahead
            /// below calls `getKeyHolder` a second time for every row whose key does not store its
            /// hash, so a method that materializes its key there (e.g. serializing all key columns)
            /// would pay its dominant per-row cost twice - far more than the cache miss the prefetch
            /// hides. See `has_cheap_key_holder`.
            /// See `minBytesForPrefetch` for why a method whose cells carry no mapped value gets a
            /// smaller threshold.
            const size_t min_bytes = minBytesForPrefetch<typename Method::Data, State::has_mapped>(min_bytes_for_prefetch);
            const bool prefetch = State::has_cheap_key_holder && params.enable_prefetch
                && (bytesForPrefetch(method.data) > min_bytes);

#if USE_EMBEDDED_COMPILER
            if (compiled_aggregate_functions_holder && !hasSparseArguments(aggregate_instructions))
            {
                if (prefetch)
                    execute.template operator()<true, top_k_v>(false, true);
                else
                    execute.template operator()<false, top_k_v>(false, true);
            }
            else
#endif
            {
                if (prefetch)
                    execute.template operator()<true, top_k_v>(false, false);
                else
                    execute.template operator()<false, top_k_v>(false, false);
            }
        }
        else
        {
            execute.template operator()<false, top_k_v>(true, false);
        }
    };

    if (top_k)
    {
        dispatch.template operator()<true>();
        /// Publish this block's tightenings now: this may be the thread's last block.
        method.top_k_heap.exchangeSharedBoundary();
    }
    else
        dispatch.template operator()<false>();
}

template <typename Method>
void NO_INLINE
Aggregator::trimHeapAndPruneHashTable(Method & method, std::vector<DestroyedState> * destroyed_states, size_t current_row) const
{
    using DataType = typename Method::Data;
    using KeyType = typename Method::Key;

    constexpr bool prunes = requires(DataType d, KeyType k) { d.erase(k); };

    if (!prunes || method.top_k_heap.is_prefix_mode)
    {
        ProfileEvents::increment(ProfileEvents::AggregationTopKKeysEvicted, method.top_k_heap.trimAndCompact());
        return;
    }

    if constexpr (prunes)
    {
        [[maybe_unused]] auto destroy_state = [&](AggregateDataPtr mapped)
        {
            if (!mapped)
                return;
            destroyed_states->push_back({.slot = mapped, .row = current_row});
            /// Arena allocations are not reclaimable; reuse the slot instead.
            method.top_k_heap.free_states.push_back(mapped);
            for (size_t j = 0; j < aggregate_functions.size(); ++j)
                aggregate_functions[j]->destroy(mapped + offsets_of_aggregate_states[j]);
        };

        auto erase_evicted = [&](size_t evicted)
        {
            if constexpr (requires { method.data.hasNullKeyData(); })
            {
                if (method.top_k_heap.heap_column->isNullAt(evicted))
                {
                    if (method.data.hasNullKeyData())
                    {
                        if constexpr (MapAggregationMethod<Method>)
                        {
                            if (destroyed_states)
                                destroy_state(method.data.getNullKeyData());
                            method.data.getNullKeyData() = nullptr;
                        }
                        method.data.hasNullKeyData() = false;
                    }
                    return;
                }
            }

            const auto & key = method.top_k_heap.hashTableKeyAt(evicted);

            if constexpr (MapAggregationMethod<Method>)
            {
                if (destroyed_states)
                {
                    auto it = method.data.find(key);
                    if (it != nullptr)
                        destroy_state(it->getMapped());
                }
            }

            method.data.erase(key);
        };

        const size_t evicted_count = method.top_k_heap.trimAndCompact(erase_evicted);
        ProfileEvents::increment(ProfileEvents::AggregationTopKKeysEvicted, evicted_count);
        ProfileEvents::increment(ProfileEvents::AggregationTopKKeysPruned, evicted_count);
    }
}

template <typename Method>
size_t NO_INLINE Aggregator::executeImplUntilAdaptiveFreezeImpl(
    Method & method,
    LastElementCacheStats & cache_stats,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    const size_t threshold = params.adaptive_aggregator_freeze_threshold;

    /// One slice at a time until the table stands at the threshold: the shortest slice
    /// that can get it there, floored so a table hovering just below cannot degrade the
    /// block into row-sized dispatches (the floor is also the overshoot bound). The
    /// per-slice `after_slice` keeps the consecutive-keys cache statistics exact:
    /// `executeImplBatch` and `executeImplBatchNoAggregates` reset the cache on entry, so
    /// the misses must be collected slice by slice, not once at the end.
    const auto run_slices = [&](auto & state, auto && after_slice) -> size_t
    {
        size_t pos = row_begin;
        while (pos < row_end)
        {
            const size_t table_size = method.data.size();
            if (table_size >= threshold)
                return pos;

            const size_t slice = std::min(row_end - pos, std::max(threshold - table_size, adaptive_learning_slice_rows));
            executeImpl(
                method,
                state,
                key_columns,
                aggregates_pool,
                pos,
                pos + slice,
                aggregate_instructions,
                /*no_more_keys=*/false,
                /*all_keys_are_const=*/false,
                /*overflow_row=*/nullptr,
                distinct_key_counter);
            after_slice(slice);
            pos += slice;
        }
        return row_end;
    };

    UInt64 total_records = cache_stats.hits + cache_stats.misses;
    double cache_hit_rate = total_records ? static_cast<double>(cache_stats.hits) / static_cast<double>(total_records) : 1.0;
    bool use_cache = !is_simple_count && cache_hit_rate >= static_cast<double>(params.min_hit_rate_to_use_consecutive_keys_optimization);

    /// The hashing state is constructed once and shared by all slices: for the serialized
    /// and fixed-key methods its constructor does whole-block work (batch key serialization
    /// or packing), which must not be repeated per slice.
    if (use_cache)
    {
        typename Method::State state(key_columns, key_sizes, aggregation_state_cache);
        return run_slices(state, [&](size_t rows) { cache_stats.update(rows, state.getCacheMissesSinceLastReset()); });
    }
    typename Method::StateNoCache state(key_columns, key_sizes, aggregation_state_cache);
    return run_slices(state, [](size_t) {});
}

/// The per-row steps of the `GROUP BY ... LIMIT` top-K heap in an aggregation loop: skip the rows that cannot reach
/// the result, and admit the new keys. With `enabled = false` every step compiles to nothing.
/// A skipped row does nothing but read the bitmap: no counter, which the compiler may keep in memory (an increment
/// through memory on every row). The skipped rows are the batch's rows that never reached `admit`.
template <bool enabled, typename Heap>
class TopKRowFilter
{
public:
    explicit TopKRowFilter(Heap & heap_) : heap(heap_) {}

    /// Before a loop that passes every row of `[begin, end)` to `skip`, and every row not skipped to `admit`.
    void startBatch(const ColumnRawPtrs & key_columns, size_t begin, size_t end)
    {
        if constexpr (enabled)
        {
            skip_bitmap = heap.startBatch(key_columns, begin, end);
            batch_rows = end - begin;
        }
    }

    [[nodiscard]] ALWAYS_INLINE bool skip(size_t row) const
    {
        if constexpr (enabled)
            return heap.shouldSkip(skip_bitmap, row);
        return false;
    }

    template <typename State, typename EmplaceResult>
    ALWAYS_INLINE void admit(State & state, size_t row, EmplaceResult & emplace_result)
    {
        if constexpr (enabled)
        {
            ++admitted_rows;
            if (!emplace_result.isInserted())
                return;
            if (state.isNullAt(row))
                heap.push(row);
            else
                heap.push(row, emplace_result.getKey());
        }
    }

    [[nodiscard]] bool needsTrim() const
    {
        if constexpr (enabled)
            return heap.needsTrim();
        return false;
    }

    void finish(size_t rows)
    {
        if constexpr (enabled)
        {
            const size_t skipped = batch_rows - admitted_rows;
            ProfileEvents::increment(ProfileEvents::AggregationTopKRowsSkipped, skipped);
            heap.recordRows(rows, skipped);
        }
    }

private:
    Heap & heap;
    const UInt8 * skip_bitmap = nullptr;
    size_t batch_rows = 0;
    size_t admitted_rows = 0;
};

/// Feeds the distinct key counter of an adaptive producer from an aggregation loop. The feed keeps its
/// values in memory, and its call is out of line, cold and takes only a row, so the loop keeps no register
/// for it. A register held for the feed would cost every row a reload from the stack, even when no keys
/// are counted.
template <typename Data, typename State>
struct DistinctKeyCounterFeed
{
    /// Null when the producer counts no keys.
    AdaptiveDistinctKeyCounter * counter;
    Data & data;
    State & state;
    Arena & pool;

    /// Adds the key of `row` by its hash in the table, which is the routing hash of the key's staged records
    /// (see `AdaptiveDistinctKeyCounter`). The caller guarantees that `counter` is set and that the table has
    /// just inserted the key of `row`. The NULL key of a single `Nullable` key counts without a hash: the
    /// table keeps it in a slot of its own, and the row holds an arbitrary value under the NULL, whose hash
    /// would count the NULL key again for every table that inserts it. A state that precomputes the
    /// hashes of its rows gives the hash without hashing the key again: after the emplace of a row,
    /// `getPrecomputedHash` returns its hash while `can_precompute_hashes` holds. Otherwise the key is
    /// taken from `state` again, and the state and `pool` stay as they were: a serialized key is written
    /// again, with the same bytes, into the scratch that the emplace result points to, or it is allocated in
    /// `pool` and rolled back. A `PackedStringRef` key stores its hash, so the table hashes it without
    /// reading the string.
    [[gnu::cold]] NO_INLINE void addRow(size_t row) const
    {
        if (state.isNullAt(row))
        {
            counter->addNullKey();
            return;
        }
        if constexpr (State::has_pre_computed_hashes)
        {
            if (state.can_precompute_hashes)
            {
                counter->add(state.getPrecomputedHash(data, row));
                return;
            }
        }
        auto key_holder = state.getKeyHolder(row, pool);
        counter->add(data.hash(keyHolderGetKey(key_holder)));
        keyHolderDiscardKey(key_holder);
    }
};

/// Register each key's presence, without building any aggregate state. This is the whole of the work for a
/// set method, and it is also the fast path a map method takes when it happens to have no aggregates - there
/// the cell's mapped value is set to a non-null dummy, so the existing "is this cell occupied" checks still
/// see it as set.
template <bool prefetch, bool top_k, typename Method, typename State>
void NO_INLINE Aggregator::executeImplBatchNoAggregates(
    Method & method,
    State & state,
    const ColumnRawPtrs & key_columns,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    bool all_keys_are_const,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    using KeyHolder = decltype(state.getKeyHolder(0, std::declval<Arena &>()));

    /// The misses since the last reset are reported for this range only. `executeImplUntilAdaptiveFreeze`
    /// runs one state over several ranges and must not count the misses of the earlier ones again.
    state.resetCache();

    /// During processing of row #i we will prefetch HashTable cell for row #(i + prefetch_look_ahead).
    PrefetchingHelper prefetching;
    size_t prefetch_look_ahead = PrefetchingHelper::getInitialLookAheadValue();

    /// This pointer is unused, but the logic will compare it for nullptr to check if the cell is set.
    [[maybe_unused]] AggregateDataPtr place = reinterpret_cast<AggregateDataPtr>(0x1);

    /// If all keys are const, the key columns hold 1 row.
    const size_t key_start = all_keys_are_const ? 0 : row_begin;
    const size_t key_end = all_keys_are_const ? 1 : row_end;

    TopKRowFilter<top_k, decltype(method.top_k_heap)> top_k_rows(method.top_k_heap);
    top_k_rows.startBatch(key_columns, key_start, key_end);
    const DistinctKeyCounterFeed<typename Method::Data, State> distinct_key_feed{
        distinct_key_counter, method.data, state, *aggregates_pool};

    static constexpr bool prefetch_cells = prefetch && HasPrefetchMemberFunc<decltype(method.data), KeyHolder>;
    ColumnsHashing::LookAheadKeysFor<prefetch_cells, KeyHolder> look_ahead_keys(key_start);

    for (size_t i = key_start; i < key_end; ++i)
    {
        if constexpr (prefetch_cells)
        {
            if (i == key_start + PrefetchingHelper::iterationsToMeasure())
                prefetch_look_ahead = prefetching.calcPrefetchLookAhead();

            look_ahead_keys.prefetch(state, method.data, i, prefetch_look_ahead, key_end, *aggregates_pool);
        }

        if (top_k_rows.skip(i))
            continue;

        auto emplace_result = look_ahead_keys.emplaceKey(state, method.data, i, *aggregates_pool);

        // For some methods we simply don't have a set counterpart, so a map method is used.
        // Thus we have to set a `mapped` even though nothing reads it. Only the row that creates the
        // cell has to: for a key that is already there the cell holds the same sentinel, and writing it
        // again is a store into a random place of the table on every row.
        if constexpr (State::has_mapped)
        {
            if (emplace_result.isInserted())
                emplace_result.setMapped(place);
        }

        if (distinct_key_feed.counter && emplace_result.isInserted()) [[unlikely]]
            distinct_key_feed.addRow(i);

        top_k_rows.admit(state, i, emplace_result);
        if (top_k_rows.needsTrim())
        {
            trimHeapAndPruneHashTable(method, nullptr, i);
            state.resetCache();
        }
    }

    top_k_rows.finish(key_end - key_start);
}

/// A set method has no aggregate states at all, so the batch never gets past registering the keys.
template <bool prefetch, bool top_k, typename Method, typename State>
requires SetAggregationState<State>
void NO_INLINE Aggregator::executeImplBatch(
    Method & method,
    State & state,
    const ColumnRawPtrs & key_columns,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    AggregateFunctionInstruction *,
    bool no_more_keys,
    bool all_keys_are_const,
    bool,
    AggregateDataPtr,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    chassert(params.aggregates_size == 0);

    if (no_more_keys)
        return;

    executeImplBatchNoAggregates<prefetch, top_k>(
        method, state, key_columns, aggregates_pool, row_begin, row_end, all_keys_are_const, distinct_key_counter);
}

/// `count()` alone keeps the count in the hash table cell, so the batch creates no aggregate states.
template <bool prefetch, bool top_k, typename Method, typename State>
void NO_INLINE Aggregator::executeImplBatchSimpleCount(
    Method & method,
    State & state,
    const ColumnRawPtrs & key_columns,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    bool no_more_keys,
    bool all_keys_are_const,
    AggregateDataPtr overflow_row,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    using KeyHolder = decltype(state.getKeyHolder(0, std::declval<Arena &>()));

    /// During processing of row #i we will prefetch HashTable cell for row #(i + prefetch_look_ahead).
    PrefetchingHelper prefetching;
    size_t prefetch_look_ahead = PrefetchingHelper::getInitialLookAheadValue();

    if constexpr (Method::low_cardinality_optimization && !top_k)
    {
        if (!all_keys_are_const && state.canCountPositions(row_begin, row_end))
        {
            executeImplBatchCountPositions<prefetch>(method, state, aggregates_pool, row_begin, row_end, no_more_keys, overflow_row, prefetch_look_ahead);
            return;
        }
    }

    TopKRowFilter<top_k, decltype(method.top_k_heap)> top_k_rows(method.top_k_heap);
    const DistinctKeyCounterFeed<typename Method::Data, State> distinct_key_feed{
        distinct_key_counter, method.data, state, *aggregates_pool};

    if (all_keys_are_const)
    {
        const UInt64 count = row_end - row_begin;
        if (!no_more_keys)
        {
            auto emplace_result = state.emplaceKey(method.data, 0, *aggregates_pool);
            if (emplace_result.isInserted())
            {
                getInlineCountState(emplace_result.getMapped()) = count;
                if (distinct_key_feed.counter) [[unlikely]]
                    distinct_key_feed.addRow(0);
            }
            else
                getInlineCountState(emplace_result.getMapped()) += count;
        }
        else
        {
            auto find_result = state.findKey(method.data, 0, *aggregates_pool);
            if (find_result.isFound())
                getInlineCountState(find_result.getMapped()) = count;
            else if (overflow_row)
                getCountState(overflow_row) += count;
        }
    }
    else if (no_more_keys)
    {
        /// See the comment in `Set::executeImplCase`: without this the hash table fields are reloaded on every row.
        __builtin_assume_dereferenceable(&method.data, sizeof(method.data));
        __builtin_assume_dereferenceable(&state, sizeof(state));
        for (size_t i = row_begin; i < row_end; ++i)
        {
            auto find_result = state.findKey(method.data, i, *aggregates_pool);
            if (find_result.isFound())
                ++getInlineCountState(find_result.getMapped());
            else if (overflow_row)
                ++getCountState(overflow_row);
        }
    }
    else
    {
        top_k_rows.startBatch(key_columns, row_begin, row_end);

        static constexpr bool prefetch_cells = prefetch && HasPrefetchMemberFunc<decltype(method.data), KeyHolder>;
        ColumnsHashing::LookAheadKeysFor<prefetch_cells, KeyHolder> look_ahead_keys(row_begin);

        for (size_t i = row_begin; i < row_end; ++i)
        {
            if constexpr (prefetch_cells)
            {
                if (i == row_begin + PrefetchingHelper::iterationsToMeasure())
                    prefetch_look_ahead = prefetching.calcPrefetchLookAhead();

                look_ahead_keys.prefetch(state, method.data, i, prefetch_look_ahead, row_end, *aggregates_pool);
            }

            if (top_k_rows.skip(i))
                continue;

            auto emplace_result = look_ahead_keys.emplaceKey(state, method.data, i, *aggregates_pool);
            top_k_rows.admit(state, i, emplace_result);

            if (emplace_result.isInserted())
            {
                getInlineCountState(emplace_result.getMapped()) = 1;
                if (distinct_key_feed.counter) [[unlikely]]
                    distinct_key_feed.addRow(i);
            }
            else
                ++getInlineCountState(emplace_result.getMapped());

            if (top_k_rows.needsTrim())
            {
                trimHeapAndPruneHashTable(method, nullptr, i);
                state.resetCache();
            }
        }
    }

    top_k_rows.finish(row_end - row_begin);
}

/// `count()` alone over a `LowCardinality` key: one hash table access per distinct dictionary position of the batch.
template <bool prefetch, typename Method, typename State>
void Aggregator::executeImplBatchCountPositions(
    Method & method,
    State & state,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    bool no_more_keys,
    AggregateDataPtr overflow_row,
    size_t prefetch_look_ahead) const
{
    if (no_more_keys)
    {
        state.forEachPositionCount(row_begin, row_end, [&](size_t first_row, UInt64 count)
        {
            auto find_result = state.findKey(method.data, first_row, *aggregates_pool);
            if (find_result.isFound())
                getInlineCountState(find_result.getMapped()) += count;
            else if (overflow_row)
                getCountState(overflow_row) += count;
        });
        return;
    }

    const auto add_count = [&](size_t first_row, UInt64 count) ALWAYS_INLINE
    {
        auto emplace_result = state.emplaceKey(method.data, first_row, *aggregates_pool);
        if (emplace_result.isInserted())
            getInlineCountState(emplace_result.getMapped()) = count;
        else
            getInlineCountState(emplace_result.getMapped()) += count;
    };

    if constexpr (prefetch && requires { method.data.prefetchByHash(size_t{}); })
    {
        PODArrayWithStackMemory<std::pair<UInt32, UInt32>, 4096> position_rows;
        state.forEachPositionCount(row_begin, row_end, [&](size_t first_row, UInt64 count)
        {
            position_rows.emplace_back(static_cast<UInt32>(first_row - row_begin), static_cast<UInt32>(count));
        });
        for (size_t i = 0; i < position_rows.size(); ++i)
        {
            if (i + prefetch_look_ahead < position_rows.size())
                method.data.prefetchByHash(
                    state.getHash(method.data, row_begin + position_rows[i + prefetch_look_ahead].first, *aggregates_pool));
            add_count(row_begin + position_rows[i].first, position_rows[i].second);
        }
    }
    else
    {
        state.forEachPositionCount(row_begin, row_end, add_count);
    }
}

template <bool prefetch, bool top_k, typename Method, typename State>
requires MapAggregationState<State>
void NO_INLINE Aggregator::executeImplBatch(
    Method & method,
    State & state,
    const ColumnRawPtrs & key_columns,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    AggregateFunctionInstruction * aggregate_instructions,
    bool no_more_keys,
    bool all_keys_are_const,
    bool use_compiled_functions [[maybe_unused]],
    AggregateDataPtr overflow_row,
    AdaptiveDistinctKeyCounter * distinct_key_counter) const
{
    using KeyHolder = decltype(state.getKeyHolder(0, std::declval<Arena &>()));

    /// Optimization for special case when there are no aggregate functions.
    if (params.aggregates_size == 0)
    {
        if (no_more_keys)
            return;

        executeImplBatchNoAggregates<prefetch, top_k>(
            method, state, key_columns, aggregates_pool, row_begin, row_end, all_keys_are_const, distinct_key_counter);
        return;
    }

    /// Optimization for special case when aggregating by 8bit key.
    if constexpr (!top_k)
    {
        if (!no_more_keys)
        {
            if constexpr (std::is_same_v<Method, typename decltype(AggregatedDataVariants::key8)::element_type>)
            {
                if (!all_keys_are_const)
                {
                    if (is_simple_count)
                    {
                        const auto * key = state.getKeyData();
                        UInt64 * map = reinterpret_cast<UInt64 *>(method.data.data());
                        for (size_t i = row_begin; i < row_end; ++i)
                            ++map[key[i]];
                        return;
                    }

                    /// We use another method if there are aggregate functions with -Array combinator.
                    bool has_arrays = false;
                    for (AggregateFunctionInstruction * inst = aggregate_instructions; inst->that; ++inst)
                    {
                        if (inst->offsets)
                        {
                            has_arrays = true;
                            break;
                        }
                    }

                    if (!has_arrays && !hasSparseArguments(aggregate_instructions))
                    {
                        for (AggregateFunctionInstruction * inst = aggregate_instructions; inst->that; ++inst)
                        {
                            inst->batch_that->addBatchLookupTable8(
                                row_begin,
                                row_end,
                                reinterpret_cast<AggregateDataPtr *>(method.data.data()),
                                inst->state_offset,
                                [&](AggregateDataPtr & aggregate_data)
                                {
                                    AggregateDataPtr place
                                        = aggregates_pool->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
                                    createAggregateStates(place);
                                    aggregate_data = place;
                                },
                                state.getKeyData(),
                                inst->batch_arguments,
                                aggregates_pool);
                        }
                        return;
                    }
                }
            }
        }
    }

    if (is_simple_count)
    {
        executeImplBatchSimpleCount<prefetch, top_k>(
            method, state, key_columns, aggregates_pool, row_begin, row_end, no_more_keys, all_keys_are_const, overflow_row,
            distinct_key_counter);
        return;
    }

    /// During processing of row #i we will prefetch HashTable cell for row #(i + prefetch_look_ahead).
    /// After the paths above, which have their own: its `Stopwatch` reads the clock, once per batch.
    PrefetchingHelper prefetching;
    size_t prefetch_look_ahead = PrefetchingHelper::getInitialLookAheadValue();

    /// NOTE: only row_end-row_start is required, but:
    /// - this affects only optimize_aggregation_in_order,
    /// - this is just a pointer, so it should not be significant,
    /// - and plus this will require other changes in the interface.
    size_t places_size = all_keys_are_const ? 1 : row_end;
    AllocatorWithMemoryTracking<AggregateDataPtr> allocator;
    auto places_deleter = [&allocator, &places_size](auto * ptr)
    {
        if (ptr) [[likely]]
            allocator.deallocate(ptr, places_size);
    };
    std::unique_ptr<AggregateDataPtr[], decltype(places_deleter)> places(allocator.allocate(places_size), places_deleter);

    size_t key_start = 0;
    size_t key_end = 0;
    /// If all keys are const, key columns contain only 1 row.
    if (all_keys_are_const)
    {
        key_start = 0;
        key_end = 1;
    }
    else
    {
        key_start = row_begin;
        key_end = row_end;
    }

    state.resetCache();

    TopKRowFilter<top_k, decltype(method.top_k_heap)> top_k_rows(method.top_k_heap);
    const DistinctKeyCounterFeed<typename Method::Data, State> distinct_key_feed{
        distinct_key_counter, method.data, state, *aggregates_pool};
    [[maybe_unused]] std::vector<DestroyedState> destroyed_states;
    /// Assign at the branch tails so `no_more_keys` is not live across either loop.
    bool all_places_are_non_null = false;

    /// For all rows.
    if (!no_more_keys)
    {
        top_k_rows.startBatch(key_columns, key_start, key_end);

        static constexpr bool prefetch_cells = prefetch && HasPrefetchMemberFunc<decltype(method.data), KeyHolder>;
        ColumnsHashing::LookAheadKeysFor<prefetch_cells, KeyHolder> look_ahead_keys(key_start);

        for (size_t i = key_start; i < key_end; ++i)
        {
            AggregateDataPtr aggregate_data = nullptr;

            if constexpr (prefetch_cells)
            {
                if (i == key_start + PrefetchingHelper::iterationsToMeasure())
                    prefetch_look_ahead = prefetching.calcPrefetchLookAhead();

                /// Bound by `key_end` (not `row_end`): when all keys are const the key
                /// columns hold 1 row, so the look-ahead must not cross that row.
                look_ahead_keys.prefetch(state, method.data, i, prefetch_look_ahead, key_end, *aggregates_pool);
            }

            if (top_k_rows.skip(i))
            {
                places[i] = nullptr;
                continue;
            }

            auto emplace_result = look_ahead_keys.emplaceKey(state, method.data, i, *aggregates_pool);
            top_k_rows.admit(state, i, emplace_result);

            /// If a new key is inserted, initialize the states of the aggregate functions, and possibly something related to the key.
            if (emplace_result.isInserted())
            {
                /// exception-safety - if you can not allocate memory or create states, then destructors will not be called.
                emplace_result.setMapped(nullptr);

                if constexpr (top_k)
                {
                    auto & free_states = method.top_k_heap.free_states;
                    if (!free_states.empty())
                    {
                        aggregate_data = free_states.back();
                        free_states.pop_back();
                    }
                }

                if (!aggregate_data)
                    aggregate_data = aggregates_pool->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);

                createAggregateStates(aggregate_data, use_compiled_functions);
                emplace_result.setMapped(aggregate_data);
                if (distinct_key_feed.counter) [[unlikely]]
                    distinct_key_feed.addRow(i);
            }
            else
            {
                aggregate_data = emplace_result.getMapped();
            }

            if (top_k_rows.needsTrim())
            {
                trimHeapAndPruneHashTable(method, &destroyed_states, i);
                state.resetCache();
            }

            chassert(aggregate_data != nullptr);
            places[i] = aggregate_data;
        }

        if constexpr (top_k)
        {
            if (!destroyed_states.empty())
            {
                std::unordered_map<AggregateDataPtr, size_t> destroyed_before;
                destroyed_before.reserve(destroyed_states.size());
                for (const auto & destroyed : destroyed_states)
                {
                    auto & bound = destroyed_before[destroyed.slot];
                    bound = std::max(bound, destroyed.row + 1);
                }

                for (size_t j = key_start; j < key_end; ++j)
                {
                    if (!places[j])
                        continue;
                    auto it = destroyed_before.find(places[j]);
                    if (it != destroyed_before.end() && j < it->second)
                        places[j] = nullptr;
                }
            }
        }

        all_places_are_non_null = !top_k;
    }
    else
    {
        /// See the comment in `Set::executeImplCase`: without this the hash table fields are reloaded on every row.
        __builtin_assume_dereferenceable(&method.data, sizeof(method.data));
        __builtin_assume_dereferenceable(&state, sizeof(state));
        for (size_t i = key_start; i < key_end; ++i)
        {
            AggregateDataPtr aggregate_data = nullptr;
            /// Add only if the key already exists.
            auto find_result = state.findKey(method.data, i, *aggregates_pool);
            if (find_result.isFound())
                aggregate_data = find_result.getMapped();
            else
                aggregate_data = overflow_row;
            places[i] = aggregate_data;
        }

        all_places_are_non_null = false;
    }

    top_k_rows.finish(key_end - key_start);

    const bool has_only_one_value = top_k ? false : state.hasOnlyOneValueSinceLastReset();
    const bool use_jit = use_compiled_functions && !top_k;
    const bool skip_aggregation = top_k && all_keys_are_const && places[key_start] == nullptr;

    if (!skip_aggregation)
        executeAggregateInstructions(
            aggregates_pool,
            row_begin,
            row_end,
            aggregate_instructions,
            places.get(),
            key_start,
            has_only_one_value,
            all_keys_are_const,
            all_places_are_non_null,
            use_jit);
}

template <bool prefetch, bool top_k, typename Method, bool for_sub_range, bool use_cache>
struct Aggregator::BatchLoops
{
    using BaseState = std::conditional_t<use_cache, typename Method::State, typename Method::StateNoCache>;
    using State = std::conditional_t<for_sub_range, ColumnsHashing::SubRangeState<BaseState>, BaseState>;

    /// Not inline, so that a translation unit that declares the instantiation `extern` does not instantiate it.
    static void run(
        const Aggregator & aggregator,
        Method & method,
        State & state,
        const ColumnRawPtrs & key_columns,
        Arena * aggregates_pool,
        size_t row_begin,
        size_t row_end,
        AggregateFunctionInstruction * aggregate_instructions,
        bool no_more_keys,
        bool all_keys_are_const,
        bool use_compiled_functions,
        AggregateDataPtr overflow_row,
        AdaptiveDistinctKeyCounter * distinct_key_counter);
};

template <bool prefetch, bool top_k, typename Method, bool for_sub_range, bool use_cache>
void Aggregator::BatchLoops<prefetch, top_k, Method, for_sub_range, use_cache>::run(
    const Aggregator & aggregator,
    Method & method,
    State & state,
    const ColumnRawPtrs & key_columns,
    Arena * aggregates_pool,
    size_t row_begin,
    size_t row_end,
    AggregateFunctionInstruction * aggregate_instructions,
    bool no_more_keys,
    bool all_keys_are_const,
    bool use_compiled_functions,
    AggregateDataPtr overflow_row,
    AdaptiveDistinctKeyCounter * distinct_key_counter)
{
    aggregator.executeImplBatch<prefetch, top_k>(
        method, state, key_columns, aggregates_pool, row_begin, row_end, aggregate_instructions, no_more_keys,
        all_keys_are_const, use_compiled_functions, overflow_row, distinct_key_counter);
}

#define AGGREGATOR_EXECUTE_SIGNATURE(NAME) \
    (AGGREGATOR_VARIANT_METHOD(NAME) &, Arena *, size_t, size_t, ColumnRawPtrs &, AggregateFunctionInstruction *, \
     LastElementCacheStats &, bool, bool, AggregateDataPtr, AdaptiveDistinctKeyCounter *) const

/// `PREFIX` is `extern` or empty, so it cannot be parenthesized.
// NOLINTBEGIN(bugprone-macro-parentheses)
/// The entry points of the execution path for the variant `NAME` of kind `KIND` (see `Aggregator/VariantGroups.h`),
/// declared with `PREFIX` `extern` or instantiated with an empty one. A two-level variant is never executed for a
/// sub-range (see `Aggregator::executeImpl` for `AggregatedDataVariants`), and only a convertible one is executed until
/// the adaptive freeze.
#define AGGREGATOR_EXECUTE_INSTANTIATIONS(PREFIX, NAME, KIND) \
    PREFIX template void Aggregator::executeImpl<false, AGGREGATOR_VARIANT_METHOD(NAME)> AGGREGATOR_EXECUTE_SIGNATURE(NAME); \
    AGGREGATOR_IF_SINGLE_LEVEL_##KIND( \
        PREFIX template void Aggregator::executeImpl<true, AGGREGATOR_VARIANT_METHOD(NAME)> AGGREGATOR_EXECUTE_SIGNATURE(NAME);) \
    AGGREGATOR_IF_CONVERTIBLE_##KIND( \
        PREFIX template size_t Aggregator::executeImplUntilAdaptiveFreezeImpl<AGGREGATOR_VARIANT_METHOD(NAME)>( \
            AGGREGATOR_VARIANT_METHOD(NAME) &, LastElementCacheStats &, Arena *, size_t, size_t, ColumnRawPtrs &, \
            AggregateFunctionInstruction *, AdaptiveDistinctKeyCounter *) const;) \
    PREFIX template void Aggregator::trimHeapAndPruneHashTable<AGGREGATOR_VARIANT_METHOD(NAME)>( \
        AGGREGATOR_VARIANT_METHOD(NAME) &, std::vector<DestroyedState> *, size_t) const;

#define AGGREGATOR_INSTANTIATE_EXECUTE(NAME, KIND) AGGREGATOR_EXECUTE_INSTANTIATIONS(, NAME, KIND)
#define AGGREGATOR_EXTERN_EXECUTE(NAME, KIND) AGGREGATOR_EXECUTE_INSTANTIATIONS(extern, NAME, KIND)

/// The batch loops of the variant `NAME` for one combination of `prefetch` and `top_k`, for every hashing state that
/// `executeImpl` uses: with and without the consecutive keys cache, and for a single-level variant also for a sub-range.
#define AGGREGATOR_BATCH_INSTANTIATIONS(PREFIX, PREFETCH, TOP_K, NAME, KIND) \
    PREFIX template struct Aggregator::BatchLoops<PREFETCH, TOP_K, AGGREGATOR_VARIANT_METHOD(NAME), false, false>; \
    PREFIX template struct Aggregator::BatchLoops<PREFETCH, TOP_K, AGGREGATOR_VARIANT_METHOD(NAME), false, true>; \
    AGGREGATOR_IF_SINGLE_LEVEL_##KIND( \
        PREFIX template struct Aggregator::BatchLoops<PREFETCH, TOP_K, AGGREGATOR_VARIANT_METHOD(NAME), true, false>; \
        PREFIX template struct Aggregator::BatchLoops<PREFETCH, TOP_K, AGGREGATOR_VARIANT_METHOD(NAME), true, true>;)

#define AGGREGATOR_INSTANTIATE_BATCH(NAME, KIND) AGGREGATOR_BATCH_INSTANTIATIONS(, false, false, NAME, KIND)
#define AGGREGATOR_INSTANTIATE_BATCH_TOP_K(NAME, KIND) AGGREGATOR_BATCH_INSTANTIATIONS(, false, true, NAME, KIND)
#define AGGREGATOR_INSTANTIATE_BATCH_PREFETCH(NAME, KIND) AGGREGATOR_BATCH_INSTANTIATIONS(, true, false, NAME, KIND)
#define AGGREGATOR_INSTANTIATE_BATCH_PREFETCH_TOP_K(NAME, KIND) AGGREGATOR_BATCH_INSTANTIATIONS(, true, true, NAME, KIND)
#define AGGREGATOR_EXTERN_BATCH(NAME, KIND) \
    AGGREGATOR_BATCH_INSTANTIATIONS(extern, false, false, NAME, KIND) \
    AGGREGATOR_BATCH_INSTANTIATIONS(extern, false, true, NAME, KIND) \
    AGGREGATOR_BATCH_INSTANTIATIONS(extern, true, false, NAME, KIND) \
    AGGREGATOR_BATCH_INSTANTIATIONS(extern, true, true, NAME, KIND)
// NOLINTEND(bugprone-macro-parentheses)

}
