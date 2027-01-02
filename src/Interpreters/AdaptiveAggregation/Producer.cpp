/// The producer kernels of adaptive aggregation consume blocks after the local table freezes, stage
/// missed rows as partition records and scan the table for local top-K pruning. `Aggregator::executeFrozen`
/// dispatches to the set kernel below or the map kernel in `ProducerImpl.h`.

#include <algorithm>
#include <bit>
#include <functional>
#include <optional>
#include <span>
#include <type_traits>
#include <variant>
#include <vector>

#include <Columns/ColumnReplicated.h>
#include <Common/Arena.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/ProfileEvents.h>
#include <Interpreters/AdaptiveAggregation/ProducerImpl.h>
#include <Interpreters/KeyRunsWindow.h>
#include <base/sort.h>

namespace ProfileEvents
{
    extern const Event AdaptiveAggregationDirectlyStagedBlocks;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_AGGREGATED_DATA_VARIANT;
}

/// The map kernels with a key-only twin account for about half the object size. Instantiate them in
/// `ProducerMapsWithKeyOnlyTwin.cpp` to keep each object under the size limit of the release build.
#define M(NAME) extern INSTANTIATE_ADAPTIVE_FROZEN_KERNEL(NAME)
APPLY_FOR_VARIANTS_WITH_KEY_ONLY_TWIN(M)
#undef M
extern INSTANTIATE_ADAPTIVE_FROZEN_CHUNKED_KERNEL(keys128)
extern INSTANTIATE_ADAPTIVE_FROZEN_CHUNKED_KERNEL(nullable_keys128)
#undef INSTANTIATE_ADAPTIVE_FROZEN_CHUNKED_KERNEL
#undef INSTANTIATE_ADAPTIVE_FROZEN_KERNEL
#undef INSTANTIATE_ADAPTIVE_FROZEN_KERNEL_STATE

namespace
{
    /// What the probe loop of the kernel of a lone `count` does with its rows when they are the keys of the
    /// groups of rows of replicated keys, one row per group (see `groupRowsOfReplicatedColumns`): row `i` of
    /// the key columns stands for the `rows_in_group[i]` rows of the block that refer to it. A hit adds them
    /// to the key's inline count, and the record of a miss counts them (see `FrozenTableProbe::stageMiss`).
    /// The rows of the block behind the misses and behind the groups of the NULL key are summed up for the
    /// caller, which reports the former and adds the latter to the key's slot.
    struct GroupCountRecordRows
    {
        static constexpr bool checks_null_rows = true;
        /// See `ArgumentRecordRows::only_bare_misses`: a row may hit or be of the NULL key.
        static constexpr bool only_bare_misses = false;
        /// The keys of the groups are the values of different rows of the nested columns, which repeat only by
        /// chance (see `KeyRecordRows::compares_previous_row`).
        static constexpr bool compares_previous_row = false;

        template <typename LookupResult>
        void ALWAYS_INLINE hit(size_t row, LookupResult it) const
        {
            getInlineCountState(it->getMapped()) += rows_in_group[row];
        }
        void ALWAYS_INLINE miss(size_t row) const { *missed_rows += rows_in_group[row]; }
        template <typename Data>
        void ALWAYS_INLINE nullRow(size_t row, Data &) const { *null_rows += rows_in_group[row]; }
        [[nodiscard]] UInt32 ALWAYS_INLINE missedRows(size_t row) const { return rows_in_group[row]; }

        const UInt32 * rows_in_group;
        size_t * missed_rows;
        size_t * null_rows;
    };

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

    /// The run detector and the shared combiner can read a single 4- or 8-byte numeric key in
    /// place on little-endian targets (see `runEndsInWindow`). For a `Nullable` key the data
    /// alone cannot identify equal keys because it omits the null map.
    template <typename RecordKey, typename LocalMethod, typename State>
    constexpr bool adaptive_reads_keys_in_place = std::endian::native == std::endian::little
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
        if constexpr (adaptive_reads_keys_in_place<RecordKey, LocalMethod, State>)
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

void Aggregator::executeFrozen(
    const Columns & columns,
    size_t row_begin,
    size_t row_end,
    AggregatedDataVariants & result,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
    AdaptiveAggregationProducer & adaptive,
    bool all_keys_are_const,
    MemoryTracker * local_memory_tracker) const
{
    auto & frozen = std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase);
    frozen.rows += row_end - row_begin;
    if (adaptive_state_bytes_per_distinct_input && frozen.thaw_sample)
    {
        const size_t index = adaptive_distinct_input_aggregate;
        chassert(index < aggregates_positions.size());
        frozen.thaw_sample->arguments = {aggregate_instructions[index].arguments, aggregates_positions[index].size()};
    }

    if (tryStageFrozenBlockDirectly(columns, row_begin, row_end, result, key_columns, aggregate_instructions, adaptive, all_keys_are_const))
        return;

    const auto run = [&](auto & local_method, auto shared_method)
    {
        using FindState = typename std::decay_t<decltype(local_method)>::StateNoCache;
        if constexpr (!std::is_same_v<ColumnsHashing::ChunkedState<FindState>, FindState>)
        {
            if (!all_keys_are_const && ColumnsHashing::keysOutgrowCache<FindState>(row_end))
            {
                executeFrozenImpl(local_method, shared_method, std::type_identity<ColumnsHashing::ChunkedState<FindState>>{},
                    result.aggregates_pool, columns, row_begin, row_end, key_columns, aggregate_instructions, adaptive,
                    all_keys_are_const, local_memory_tracker);
                return;
            }
        }
        executeFrozenImpl(local_method, shared_method, std::type_identity<FindState>{}, result.aggregates_pool, columns, row_begin,
            row_end, key_columns, aggregate_instructions, adaptive, all_keys_are_const, local_memory_tracker);
    };

#define M(NAME) \
    else if (result.type == AggregatedDataVariants::Type::NAME) \
        run(*result.NAME, std::type_identity<std::decay_t<decltype(*result.NAME##_two_level)>>{});

    if (false) {} // NOLINT
    APPLY_FOR_ADAPTIVE_VARIANTS(M)
#undef M
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant in the adaptive frozen path.");
}

void Aggregator::executeFrozenCountOfGroups(
    const Columns & columns,
    const ReplicatedRowsGroups & groups,
    AggregatedDataVariants & result,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
    AdaptiveAggregationProducer & adaptive) const
{
    chassert(is_simple_count);

    /// The thaw decision weighs misses against input rows even when the kernel probes whole groups.
    std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase).rows += groups.group_of_row.size();

    PaddedPODArray<UInt32> rows_in_group(groups.num_groups, 0);
    for (const UInt32 group : groups.group_of_row)
        ++rows_in_group[group];

#define M(NAME) \
    else if (result.type == AggregatedDataVariants::Type::NAME) \
        executeFrozenCountOfGroupsImpl( \
            *result.NAME, \
            std::type_identity<std::decay_t<decltype(*result.NAME##_two_level)>>{}, \
            columns, \
            key_columns, \
            aggregate_instructions, \
            adaptive, \
            rows_in_group);

    if (false) {} // NOLINT
    APPLY_FOR_ADAPTIVE_VARIANTS(M)
#undef M
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant in the adaptive frozen path.");
}

template <typename LocalMethod, typename SharedMethod>
void NO_INLINE Aggregator::executeFrozenCountOfGroupsImpl(
    LocalMethod & local_method,
    std::type_identity<SharedMethod>,
    const Columns & columns,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
    AdaptiveAggregationProducer & adaptive,
    const PaddedPODArray<UInt32> & rows_in_group) const
{
    /// The dispatch over the variants compiles this for every method, and only the methods that take the groups get
    /// the kernel (see `looksKeysUpByGroups`).
    if constexpr (!AggregationMethodOfKeyGroups<LocalMethod>)
    {
        throwMethodTakesNoKeyGroups();
    }
    else
    {
        using RecordKey = AdaptiveRecordKey<SharedMethod>;
        using State = typename LocalMethod::StateNoCache;
        static_assert(SharedMethod::Data::NUM_BUCKETS == ADAPTIVE_AGGREGATION_NUM_BUCKETS);

        const size_t num_groups = rows_in_group.size();
        Arena scratch_pool;

        State local_find_state(key_columns, key_sizes, aggregation_state_cache);
        const auto keep_key_bytes = adaptiveMissesKeepKeyBytes<RecordKey>(local_find_state);
        using KeepKeyBytes = std::remove_cv_t<decltype(keep_key_bytes)>;

        /// The kernel runs only while the producer is frozen, as `executeFrozenImpl` does.
        auto & frozen = std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase);
        auto & misses = adaptive.misses;
        /// The records of the batches that the block has staged.
        size_t staged_records = 0;
        const auto stage_misses = [&]
        {
            staged_records += misses.size();
            accountStagedBatch(
                columns, adaptive, appendDelayedRecords<SharedMethod>(aggregate_instructions, adaptive, local_find_state, scratch_pool));
        };
        using StageMisses = std::remove_cv_t<decltype(stage_misses)>;

        /// The kernel of a lone `count` of `executeFrozenImpl`, where a row of the key columns is the key of a
        /// group of rows of the block: a key in the local table gets the rows of its group, and any other key
        /// stages a miss that stands for them, which combines into the tail of its partition or starts a
        /// record as the miss of a row does.
        size_t missed_rows = 0;
        size_t null_rows = 0;
        using Probe = adaptive_producer_detail::FrozenTableProbe<
            RecordKey, LocalMethod, State, KeepKeyBytes, StageMisses, GroupCountRecordRows>;
        const Probe probe(
            local_method,
            local_find_state,
            scratch_pool,
            misses,
            frozen.bypassLocalProbe(),
            keep_key_bytes,
            stage_misses,
            GroupCountRecordRows{.rows_in_group = rows_in_group.data(), .missed_rows = &missed_rows, .null_rows = &null_rows});

        /// The pass of `combineRowMisses` over the groups. Its counters keep their units: the combiners count
        /// the rows of the block that started records, so they are told the rows of the block that missed,
        /// while a group looks the tail of its partition up once, however many rows it has, so the gate of
        /// the tails gets the lookups that found their key and the records that the others started.
        constexpr auto kind = AdaptiveMissCombine::counts();
        auto & tails = adaptive.getOrCreateTails<RecordKey>(/*key_only=*/false, /*selection=*/nullptr);
        AdaptiveLocalProbes probes;
        size_t group = 0;
        if (tails.startBlock())
        {
            AdaptiveTopKBins * const count_bins = adaptive.top_k_bins.holdsRowCounts() ? &adaptive.top_k_bins : nullptr;
            AdaptiveMissCombiner<RecordKey, kind, KeepKeyBytes> combiner(
                misses, tails, adaptive.ordering_ranks, &adaptive.row_arguments, count_bins, keep_key_bytes);
            bool open = true;
            while (open && group != num_groups)
            {
                const size_t chunk_end = group + std::min(num_groups - group, Probe::chunk_rows);
                const size_t records_before = staged_records + misses.size();
                const AdaptiveLocalProbes chunk = probe.probeRows(combiner, group, chunk_end);
                probes.hits += chunk.hits;
                probes.null_rows += chunk.null_rows;
                group = chunk_end;
                const size_t tail_hits = combiner.takeChunkLookups().hits;
                const size_t started_records = staged_records + misses.size() - records_before;
                open = tails.addLookups({.lookups = tail_hits + started_records, .hits = tail_hits});
            }
            combiner.finish(missed_rows);
        }
        if (group != num_groups)
        {
            AdaptiveRunCombiner<RecordKey, kind, KeepKeyBytes> combiner(misses, adaptive.ordering_ranks, keep_key_bytes);
            const size_t missed_rows_before = missed_rows;
            const AdaptiveLocalProbes rest = probe.probeRows(combiner, group, num_groups);
            combiner.finish(missed_rows - missed_rows_before);
            tails.addClosedMisses(num_groups - group - rest.hits - rest.null_rows);
            probes.hits += rest.hits;
            probes.null_rows += rest.null_rows;
        }

        /// The groups of the NULL key go to its slot without a lookup. The first of them fills the slot with a
        /// zero inline count, as the ordinary aggregation fills a new cell of a lone `count`.
        if constexpr (keeps_null_key_slot<LocalMethod>)
        {
            if (probes.null_rows)
            {
                auto & data = local_method.data;
                if (!data.hasNullKeyData())
                {
                    data.hasNullKeyData() = true;
                    data.getNullKeyData() = nullptr;
                }
                getInlineCountState(data.getNullKeyData()) += null_rows;
            }
        }
        frozen.recordLocalProbeResults(probes.hits, num_groups - probes.null_rows);
        stage_misses();
    }
}

bool Aggregator::tryStageFrozenBlockDirectly(
    const Columns & columns,
    size_t row_begin,
    size_t row_end,
    AggregatedDataVariants & result,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
    AdaptiveAggregationProducer & adaptive,
    bool all_keys_are_const) const
{
    if (all_keys_are_const || !(is_simple_count || params.aggregates_size == 0)
        || !std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase).bypassLocalProbe())
        return false;

#define M(NAME) \
    else if (result.type == AggregatedDataVariants::Type::NAME) \
        return tryStageFrozenBlockDirectlyImpl( \
            *result.NAME, \
            std::type_identity<std::decay_t<decltype(*result.NAME##_two_level)>>{}, \
            columns, \
            row_begin, \
            row_end, \
            key_columns, \
            aggregate_instructions, \
            adaptive);

    if (false) {} // NOLINT
    APPLY_FOR_ADAPTIVE_VARIANTS(M)
#undef M
    return false;
}

template <typename LocalMethod, typename SharedMethod>
bool NO_INLINE Aggregator::tryStageFrozenBlockDirectlyImpl(
    LocalMethod & local_method,
    std::type_identity<SharedMethod>,
    const Columns & columns,
    size_t row_begin,
    size_t row_end,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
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

        /// These keys use a set without aggregates, so only a lone `count` reaches the map here.
        constexpr bool counts = MapAggregationMethod<LocalMethod>;
        static_assert(!counts || AggregationMethodWithKeyOnlyTwin<LocalMethod>);

        /// Open tails need to see the misses, so the frozen kernel stages the block.
        auto & tails = adaptive.getOrCreateTails<RecordKey>(/*key_only=*/!counts, /*selection=*/nullptr);
        if (tails.isOpenForNextBlock())
            return false;

        Arena scratch_pool;
        State local_find_state(key_columns, key_sizes, aggregation_state_cache);
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationDirectlyStagedBlocks);
        tails.addClosedMisses(row_end - row_begin);

        if constexpr (counts)
            stageBypassedCounts<RecordKey>(local_method, local_find_state, scratch_pool, adaptive.misses, row_begin, row_end);
        else
        {
            if constexpr (adaptive_reads_keys_in_place<RecordKey, LocalMethod, State>)
            {
                /// The shared combiner computes the same routing hash as the local table, even
                /// when the table widens a 32-bit key.
                static_assert(std::is_base_of_v<HashCRC32<RecordKey>, typename LocalMethod::Data>
                    || std::is_base_of_v<HashCRC32<UInt64>, typename LocalMethod::Data>);
                const std::span<const RecordKey> input(local_find_state.getKeyData() + row_begin, row_end - row_begin);
                auto & combiner = adaptive.session->combiner;
                if (combiner && combiner->tryCombineDirect(adaptive, input, row_begin))
                {
                    tails.watchClosedRuns(input, local_method.data);
                    if (!adaptive.misses.empty())
                    {
                        const auto format = stagedKeyRecordFormat<SharedMethod, false>(adaptive_packed_key_bytes, has_nullable_keys);
                        accountStagedBatch(columns, adaptive, adaptive.appendFixedKeyRecords(format, nullptr));
                    }
                    return true;
                }
            }
            stageBypassedRows<AdaptiveMissCombine::keys(), RecordKey>(
                local_method, local_find_state, scratch_pool, adaptive.misses, row_begin, row_end);
        }

        accountStagedBatch(
            columns, adaptive, appendDelayedRecords<SharedMethod>(aggregate_instructions, adaptive, local_find_state, scratch_pool));
        return true;
    }
}

std::optional<UInt64> Aggregator::adaptiveLocalTopKCount(AggregatedDataVariants & table, const AdaptiveTopKBins & bins) const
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
    APPLY_FOR_ADAPTIVE_VARIANTS(M)
#undef M
    else
        throw Exception(ErrorCodes::UNKNOWN_AGGREGATED_DATA_VARIANT, "Unknown aggregated data variant in the adaptive frozen path.");

    bins.appendNonEmpty(counts);
    if (counts.size() < params.bucket_top_k.getLimit())
        return std::nullopt;
    ::nth_element(counts.begin(), counts.begin() + (params.bucket_top_k.getLimit() - 1), counts.end(), std::greater<>());
    return counts[params.bucket_top_k.getLimit() - 1];
}

/// The set counterpart of the frozen kernel. A `GROUP BY` without aggregate functions has no places to
/// record and no states to advance, so a hit costs nothing beyond the probe and a miss stages the key
/// alone - which is all a set has to carry.
template <typename LocalMethod, typename SharedMethod, typename FindState>
requires SetAggregationMethod<LocalMethod>
void NO_INLINE Aggregator::executeFrozenImpl(
    LocalMethod & local_method,
    std::type_identity<SharedMethod>,
    std::type_identity<FindState>,
    Arena *,
    const Columns & columns,
    size_t row_begin,
    size_t row_end,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
    AdaptiveAggregationProducer & adaptive,
    bool all_keys_are_const,
    MemoryTracker *) const
{
    using RecordKey = AdaptiveRecordKey<SharedMethod>;
    static_assert(SharedMethod::Data::NUM_BUCKETS == ADAPTIVE_AGGREGATION_NUM_BUCKETS);

    Arena scratch_pool;

    FindState local_find_state(key_columns, key_sizes, aggregation_state_cache);
    const auto keep_key_bytes = adaptiveMissesKeepKeyBytes<RecordKey>(local_find_state);
    /// The keys of the rows before `row_begin` (the part of the block aggregated before freezing) are not needed.
    /// If all keys are const, only row 0 is used.
    if constexpr (requires { local_find_state.skipRowsBefore(row_begin); })
    {
        if (!all_keys_are_const)
            local_find_state.skipRowsBefore(row_begin);
    }

    /// The kernel runs only while the producer is frozen, and phase transitions happen between
    /// blocks, so the reference stays valid for the whole block.
    auto & frozen = std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase);
    const bool bypass_local_probe = frozen.bypassLocalProbe();

    const auto stage_misses = [&]
    {
        accountStagedBatch(
            columns, adaptive, appendDelayedRecords<SharedMethod>(aggregate_instructions, adaptive, local_find_state, scratch_pool));
    };

    if (all_keys_are_const)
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
            collectConstantKeyMisses<RecordKey>(adaptive, keep_key_bytes, hash, key, row_begin, row_end);
            stage_misses();
        }
        frozen.recordLocalProbeResults(found ? row_end - row_begin : 0, row_end - row_begin);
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
    frozen.recordLocalProbeResults(probes.hits, row_end - row_begin - probes.null_rows);

    stage_misses();
}

}
