/// The producer kernels of adaptive aggregation consume blocks after the local table freezes, stage
/// missed rows as partition records and scan the table for local top-K pruning. `Aggregator::executeFrozen`
/// dispatches to the set kernel below or the map kernel in `ProducerImpl.h`.

#include <algorithm>
#include <bit>
#include <functional>
#include <optional>
#include <type_traits>
#include <variant>
#include <vector>

#include <Common/Arena.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/ProfileEvents.h>
#include <Interpreters/AdaptiveAggregation/ProducerImpl.h>
#include <Interpreters/KeyRunsWindow.h>
#include <base/sort.h>

namespace ProfileEvents
{
    extern const Event AdaptiveAggregationProbeBypasses;
    extern const Event AdaptiveAggregationDirectlyStagedBlocks;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_AGGREGATED_DATA_VARIANT;
}

/// The map kernels for ordinary and indexed keys are large with debug information. Compile them
/// separately and split the indexed maps by key representation. The set kernels stay here.
#define M(NAME) extern INSTANTIATE_ADAPTIVE_FROZEN_KERNEL(NAME)
APPLY_FOR_VARIANTS_WITH_KEY_ONLY_TWIN(M)
#undef M
#define M(NAME) extern INSTANTIATE_ADAPTIVE_FROZEN_INDEXED_KERNEL(NAME)
APPLY_FOR_VARIANTS_WITH_KEY_ONLY_TWIN(M)
APPLY_FOR_SINGLE_STRING_KEY_MAPS(M)
#undef M
extern INSTANTIATE_ADAPTIVE_FROZEN_CHUNKED_KERNEL(keys128)
extern INSTANTIATE_ADAPTIVE_FROZEN_CHUNKED_KERNEL(nullable_keys128)
#undef INSTANTIATE_ADAPTIVE_FROZEN_CHUNKED_KERNEL
#undef INSTANTIATE_ADAPTIVE_FROZEN_KERNEL
#undef INSTANTIATE_ADAPTIVE_FROZEN_INDEXED_KERNEL
#undef INSTANTIATE_ADAPTIVE_FROZEN_KERNEL_STATE

namespace
{
    /// The staging of a bypassed block makes room for the records of up to this many rows at a time, so the
    /// room that the batch keeps follows the records it stages, not the rows of the block.
    constexpr size_t adaptive_bypassed_chunk_rows = 4096;

    /// A window with at most this many runs is taken run by run: finding the runs and taking each run once
    /// costs less than taking every row. Near the limit both cost about the same, and switching between them
    /// costs more, so the next window is looked at only after a window with at most
    /// `adaptive_max_key_runs_to_continue` runs.
    constexpr size_t adaptive_max_key_runs_to_count = 48;
    constexpr size_t adaptive_max_key_runs_to_continue = 40;

    /// The most rows taken one by one before the runs are looked for again.
    constexpr size_t adaptive_max_rows_without_key_runs = 64 * key_runs_window_rows;

    /// Whether the rows from `row_begin` to `row_end` come in runs of equal keys, as sorted or clustered data
    /// has them: at most `adaptive_max_key_runs_to_continue` runs a window on average in four windows spread
    /// over the range. A range of up to four windows is not looked at.
    template <typename Key>
    bool adaptiveRangeHasKeyRuns(const Key * keys, size_t row_begin, size_t row_end)
    {
        constexpr size_t sample_windows = 4;
        const size_t rows = row_end - row_begin;
        if (rows <= sample_windows * key_runs_window_rows)
            return false;
        /// The last window needs the row after it.
        const size_t step = (rows - key_runs_window_rows - 1) / (sample_windows - 1);
        size_t runs = 0;
        for (size_t i = 0; i < sample_windows; ++i)
            runs += static_cast<size_t>(std::popcount(runEndsInWindow(keys + row_begin + i * step)));
        return runs <= sample_windows * adaptive_max_key_runs_to_continue;
    }

    /// Whether a block of a lone `count` with `State` may be staged run by run (see `stageBypassedKeyRuns`):
    /// a single number key of 4 or 8 bytes, which the state reads in place from the column as the record's
    /// key, on a little-endian target (see `runEndsInWindow`). The key data of the state of a `Nullable`
    /// key ignores the null map and that of a `LowCardinality` key is the dictionary, so neither qualifies.
    template <typename RecordKey, typename LocalMethod, typename State>
    constexpr bool adaptive_stages_key_runs = std::endian::native == std::endian::little
        && (std::is_same_v<RecordKey, UInt32> || std::is_same_v<RecordKey, UInt64>) && !keeps_null_key_slot<LocalMethod>
        && requires(const State & state) { requires std::is_same_v<std::remove_cvref_t<decltype(*state.getKeyData())>, RecordKey>; };

    /// Stages the rows from `begin` to `end` of a block of a lone `count`, whose keys come in runs, with the
    /// records that `stageBypassedRows` stages for them. It finds where the runs of equal keys end in each
    /// window with vector compares, and takes each run once: one hash and one record, whose count is the
    /// run's rows, instead of a compare, a branch and an addition per row. Where the runs are short, it takes
    /// the rows one by one: from a window with more than `adaptive_max_key_runs_to_count` runs, or after a
    /// window with more than `adaptive_max_key_runs_to_continue` runs, it takes one window of rows when the
    /// windows before it had runs, and otherwise twice as many rows as the last time, up to
    /// `adaptive_max_rows_without_key_runs`; then it looks for runs again. A window needs the row after it,
    /// so the last rows of the block are taken one by one too. Not inlined, so that the combiner's fields
    /// stay in registers.
    template <typename RecordKey, typename Data>
    void NO_INLINE stageBypassedKeyRuns(const Data & data, const RecordKey * keys, AdaptiveMissBatch & misses, size_t begin, size_t end)
    {
        AdaptiveBypassedRunCombiner<RecordKey, AdaptiveMissCombine::counts(), Data> combiner(data, misses);
        /// The rows before `room_end` have room for their records.
        size_t room_end = begin;
        const auto make_room = [&](size_t row, size_t rows_end) ALWAYS_INLINE
        {
            if (rows_end <= room_end)
                return;
            room_end = std::max(rows_end, row + std::min(end - row, adaptive_bypassed_chunk_rows));
            combiner.reserve(room_end - row);
        };
        size_t rows_without_runs = key_runs_window_rows / 2;
        for (size_t row = begin; row < end;)
        {
            bool found_runs = false;
            /// A window needs the row after it.
            for (; row + key_runs_window_rows < end; row += key_runs_window_rows)
            {
                UInt64 run_ends = runEndsInWindow(keys + row);
                const size_t runs = static_cast<size_t>(std::popcount(run_ends));
                if (runs > adaptive_max_key_runs_to_count)
                    break;

                make_room(row, row + key_runs_window_rows);
                size_t run_begin = 0;
                do
                {
                    const size_t run_end = static_cast<size_t>(std::countr_zero(run_ends)) + 1;
                    run_ends &= run_ends - 1;
                    combiner.add(row + run_begin, keys[row + run_begin], static_cast<UInt32>(run_end - run_begin));
                    run_begin = run_end;
                } while (run_ends);

                if (runs > adaptive_max_key_runs_to_continue)
                {
                    row += key_runs_window_rows;
                    break;
                }
                found_runs = true;
            }

            rows_without_runs = found_runs ? key_runs_window_rows
                                           : std::min(2 * rows_without_runs, adaptive_max_rows_without_key_runs);
            const size_t rows_end = std::min(end, row + rows_without_runs);
            make_room(row, rows_end);
            for (; row < rows_end; ++row)
                combiner.add(row, keys[row]);
        }
        combiner.finish(end - begin);
    }

    /// Stages the rows from `begin` to `end` one by one, with the records that an `AdaptiveRunCombiner`
    /// stages for them (see `AdaptiveBypassedRunCombiner`). The caller guarantees that every row misses and
    /// that the tails are closed (see `Aggregator::tryStageFrozenBlockDirectly`). Not inlined, so that the
    /// combiner's fields stay in registers.
    template <AdaptiveMissCombine kind, typename RecordKey, typename LocalMethod, typename State>
    void NO_INLINE stageBypassedRows(
        LocalMethod & local_method, State & find_state, Arena & scratch_pool, AdaptiveMissBatch & misses, size_t begin, size_t end)
    {
        AdaptiveBypassedRunCombiner<RecordKey, kind, typename LocalMethod::Data> combiner(local_method.data, misses);
        for (size_t chunk_begin = begin; chunk_begin < end;)
        {
            const size_t chunk_end = chunk_begin + std::min(end - chunk_begin, adaptive_bypassed_chunk_rows);
            combiner.reserve(chunk_end - chunk_begin);
            for (size_t i = chunk_begin; i < chunk_end; ++i)
            {
                auto && key_holder = find_state.getKeyHolder(i, scratch_pool);
                const RecordKey key = keyHolderGetKey(key_holder);
                keyHolderDiscardKey(key_holder);
                combiner.add(i, key);
            }
            chunk_begin = chunk_end;
        }
        combiner.finish(end - begin);
    }

    /// Stages the rows from `begin` to `end` of a block of a lone `count`: run by run when the state reads
    /// the keys in place and they come in runs (see `adaptiveRangeHasKeyRuns`), and otherwise one by one.
    /// Only a `count` takes runs: a repeat costs the row loop of a key-only block only a compare and a
    /// branch, which is predicted on regular runs, and there finding the runs did not pay back.
    template <typename RecordKey, typename LocalMethod, typename State>
    void stageBypassedCounts(
        LocalMethod & local_method, State & find_state, Arena & scratch_pool, AdaptiveMissBatch & misses, size_t begin, size_t end)
    {
        if constexpr (adaptive_stages_key_runs<RecordKey, LocalMethod, State>)
        {
            if (adaptiveRangeHasKeyRuns(find_state.getKeyData(), begin, end))
            {
                stageBypassedKeyRuns<RecordKey>(local_method.data, find_state.getKeyData(), misses, begin, end);
                return;
            }
        }
        stageBypassedRows<AdaptiveMissCombine::counts(), RecordKey>(local_method, find_state, scratch_pool, misses, begin, end);
    }

}

void AdaptiveAggregationProducer::FrozenState::recordLocalProbeResults(const AdaptiveLocalProbes & probes)
{
    /// The producer can still skip repeated rows after it stops probing the table.
    skipped_rows += probes.skipped_rows;
    if (bypass_local_probe)
        return;

    /// Keep the same sampling window in rows. A counted position saves one staged record
    /// on a hit, even when thousands of rows refer to it, so weigh that lookup only once.
    sampled_rows += probes.hit_rows + probes.missed_rows;
    sampled_hits += probes.hits;
    sampled_lookups += probes.hits + probes.misses;
    if (sampled_rows >= adaptive_bypass_sample_rows && sampled_hits * adaptive_bypass_hit_rate_inverse < sampled_lookups)
    {
        bypass_local_probe = true;
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationProbeBypasses);
    }
}

void Aggregator::executeFrozen(
    PreparedAggregateInputs & inputs,
    size_t row_begin,
    size_t row_end,
    AggregatedDataVariants & result,
    AdaptiveAggregationProducer & adaptive,
    MemoryTracker * local_memory_tracker) const
{
    /// The rows of the block are the base of the thaw's staged share (see `adaptiveStagingRepeats`).
    std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase).rows += row_end - row_begin;

#define M(NAME) \
    else if (result.type == AggregatedDataVariants::Type::NAME) \
        executeFrozenImpl( \
            *result.NAME, std::type_identity<std::decay_t<decltype(*result.NAME##_two_level)>>{}, result.aggregates_pool, \
            inputs, row_begin, row_end, adaptive, local_memory_tracker);

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
#undef M
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant in the adaptive frozen path.");
}

template <typename LocalMethod, typename SharedMethod>
bool NO_INLINE Aggregator::tryStageFrozenBlockDirectly(
    LocalMethod & local_method,
    std::type_identity<SharedMethod>,
    PreparedAggregateInputs & inputs,
    size_t row_begin,
    size_t row_end,
    AdaptiveAggregationProducer & adaptive) const
{
    using RecordKey = AdaptiveRecordKey<SharedMethod>;
    using State = typename LocalMethod::StateNoCache;
    if constexpr (adaptive_key_stages_bytes<RecordKey> || keeps_null_key_slot<LocalMethod>)
    {
        return false;
    }
    else
    {
        static_assert(SharedMethod::Data::NUM_BUCKETS == ADAPTIVE_AGGREGATION_NUM_BUCKETS);
        /// Tails that are open, or that reopen at this block, look the misses up, so the kernel stages the
        /// block.
        auto & tails = adaptive.getOrCreateTails<RecordKey>(/*compares_arguments=*/false, /*ordering_groups=*/0);
        if (tails.isOpenForNextBlock())
            return false;

        Arena scratch_pool;
        State local_find_state(inputs.keyColumns(), key_sizes, aggregation_state_cache);
        if constexpr (MapAggregationMethod<LocalMethod>)
        {
            if (is_simple_count)
                stageBypassedCounts<RecordKey>(local_method, local_find_state, scratch_pool, adaptive.misses, row_begin, row_end);
            else
                stageBypassedRows<AdaptiveMissCombine::keys(), RecordKey>(
                    local_method, local_find_state, scratch_pool, adaptive.misses, row_begin, row_end);
        }
        else
            stageBypassedRows<AdaptiveMissCombine::keys(), RecordKey>(
                local_method, local_find_state, scratch_pool, adaptive.misses, row_begin, row_end);

        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationDirectlyStagedBlocks);
        tails.addClosedMisses(row_end - row_begin);
        accountStagedBatch(
            inputs.columns(), adaptive, appendDelayedRecords<SharedMethod>(inputs, adaptive, local_find_state, scratch_pool));
        return true;
    }
}

template <typename LocalMethod, typename SharedMethod>
void Aggregator::executeFrozenImpl(
    LocalMethod & local_method,
    std::type_identity<SharedMethod> shared_method,
    Arena * aggregates_pool,
    PreparedAggregateInputs & inputs,
    size_t row_begin,
    size_t row_end,
    AdaptiveAggregationProducer & adaptive,
    MemoryTracker * local_memory_tracker) const
{
    const auto probe = [&](auto & state)
    {
        executeFrozenWithState(
            local_method, shared_method, aggregates_pool, inputs, row_begin, row_end, state, adaptive, local_memory_tracker);
    };

    if constexpr (IndexedKeyAggregationMethod<LocalMethod>)
    {
        if (const auto * indexes = inputs.keyIndexes())
        {
            /// The probe updates the frozen table directly. A lone `count` groups rows by position,
            /// and the other kernels reuse the last probe. Neither caches mapped values.
            IndexedKeyStateOf<LocalMethod> state(
                nullptr, /*memoizes=*/false, inputs.keyColumns(), *indexes, key_sizes, aggregation_state_cache);
            probe(state);
            return;
        }
    }

    /// Direct staging reads the key columns by logical row.
    if (!inputs.keysAreConstant() && (is_simple_count || !params.aggregates_size)
        && std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase).bypass_local_probe
        && tryStageFrozenBlockDirectly(local_method, shared_method, inputs, row_begin, row_end, adaptive))
        return;

    using State = typename LocalMethod::StateNoCache;
    if constexpr (!std::is_same_v<ColumnsHashing::ChunkedState<State>, State>)
    {
        if (!inputs.keysAreConstant() && ColumnsHashing::keysOutgrowCache<State>(row_end))
        {
            ColumnsHashing::ChunkedState<State> state(inputs.keyColumns(), key_sizes, aggregation_state_cache);
            probe(state);
            return;
        }
    }
    State state(inputs.keyColumns(), key_sizes, aggregation_state_cache);
    /// Rows before the freeze have already been aggregated. A constant key uses row zero.
    if constexpr (requires { state.skipRowsBefore(row_begin); })
    {
        if (!inputs.keysAreConstant())
            state.skipRowsBefore(row_begin);
    }
    probe(state);
}

std::optional<UInt64> Aggregator::adaptiveLocalTopKCount(AggregatedDataVariants & table, const AdaptiveTopKCountBins & bins) const
{
    chassert(is_simple_count);
    std::vector<UInt64> counts;
    const auto append_table_counts = [&](auto & method)
    {
        using Method = std::decay_t<decltype(method)>;
        if constexpr (MapAggregationMethod<Method>)
        {
            method.data.forEachMapped([&](AggregateDataPtr & mapped) { counts.push_back(getInlineCountState(mapped)); });
            /// The NULL key is a group of the table outside its cells (see `keeps_null_key_slot`).
            if constexpr (keeps_null_key_slot<Method>)
                if (method.data.hasNullKeyData())
                    counts.push_back(getInlineCountState(method.data.getNullKeyData()));
        }
    };
#define M(NAME) \
    else if (table.type == AggregatedDataVariants::Type::NAME) \
        append_table_counts(*table.NAME);

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
#undef M
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant in the adaptive frozen path.");

    bins.appendNonEmpty(counts);
    if (counts.size() < params.bucket_top_k)
        return std::nullopt;
    ::nth_element(counts.begin(), counts.begin() + (params.bucket_top_k - 1), counts.end(), std::greater<>());
    return counts[params.bucket_top_k - 1];
}

/// The set counterpart of the frozen kernel. A `GROUP BY` without aggregate functions has no places to
/// record and no states to advance, so a hit costs nothing beyond the probe and a miss stages the key
/// alone - which is all a set has to carry.
template <typename LocalMethod, typename SharedMethod, typename State>
requires SetAggregationMethod<LocalMethod>
void NO_INLINE Aggregator::executeFrozenWithState(
    LocalMethod & local_method,
    std::type_identity<SharedMethod>,
    Arena *,
    PreparedAggregateInputs & inputs,
    size_t row_begin,
    size_t row_end,
    State & local_find_state,
    AdaptiveAggregationProducer & adaptive,
    MemoryTracker *) const
{
    using RecordKey = AdaptiveRecordKey<SharedMethod>;
    static_assert(SharedMethod::Data::NUM_BUCKETS == ADAPTIVE_AGGREGATION_NUM_BUCKETS);

    Arena scratch_pool;

    const auto keep_key_bytes = adaptiveMissesKeepKeyBytes<RecordKey>(local_find_state);

    /// The kernel runs only while the producer is frozen, and phase transitions happen between
    /// blocks, so the reference stays valid for the whole block.
    auto & frozen = std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase);
    const bool bypass_local_probe = frozen.bypass_local_probe;
    const size_t num_rows = row_end - row_begin;

    auto & misses = adaptive.misses;
    const auto stage_misses = [&]
    {
        accountStagedBatch(
            inputs.columns(), adaptive, appendDelayedRecords<SharedMethod>(inputs, adaptive, local_find_state, scratch_pool));
    };

    if (inputs.keysAreConstant())
    {
        /// A NULL key goes to its slot without a lookup (see `AdaptiveAggregationProducer::FrozenState`).
        if constexpr (keeps_null_key_slot<LocalMethod>)
        {
            if (local_find_state.isNullAt(0))
            {
                local_method.data.hasNullKeyData() = true;
                return;
            }
        }

        auto && key_holder = local_find_state.getKeyHolder(0, scratch_pool);
        const auto & key = keyHolderGetKey(key_holder);
        const UInt64 hash = local_method.data.hash(key);

        /// The whole range carries one key and a set stores a key once, so at most a single record stands for
        /// it however many rows it spans: none when the key is that of its partition's tail.
        const auto found = local_method.data.find(key, hash);
        if (!found)
        {
            misses.setKeysConst();
            using KeepKeyBytes = std::remove_cv_t<decltype(keep_key_bytes)>;
            adaptive_producer_detail::stageConstantKeyMisses<RecordKey, AdaptiveMissCombine::keys(), KeepKeyBytes>(
                adaptive, keep_key_bytes, /*selection=*/nullptr, hash, key, row_begin, row_end);
            stage_misses();
        }
        frozen.recordLocalProbeResults(AdaptiveLocalProbes::forConstantKey(static_cast<bool>(found), num_rows));
        keyHolderDiscardKey(key_holder);
        return;
    }

    /// A set stores a key once, so a miss of the key of its partition's tail combines into the tail (see
    /// `AdaptivePartitionTails`).
    const AdaptiveLocalProbes probes = collectCombinedMisses</*with_count=*/false, RecordKey>(
        local_method, local_find_state, row_begin, row_end, scratch_pool, adaptive, bypass_local_probe, stage_misses);

    if constexpr (keeps_null_key_slot<LocalMethod>)
    {
        if (probes.null_rows)
            local_method.data.hasNullKeyData() = true;
    }
    frozen.recordLocalProbeResults(probes);

    stage_misses();
}

}
