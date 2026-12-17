/// The producer kernels of the adaptive aggregation: the frozen consume path, the staging of missed rows as
/// partition records, and the scan of a frozen table for the local top of the top-K pruning. They are member
/// templates of `Aggregator` (defined here rather than in `Aggregator.cpp`, following
/// `ClientBaseOptimizedParts.cpp`), dispatched over the aggregation-method variants.

#include <algorithm>
#include <array>
#include <bit>
#include <cstring>
#include <functional>
#include <limits>
#include <optional>
#include <span>
#include <type_traits>
#include <vector>

#include <AggregateFunctions/IAggregateFunction.h>
#include <Columns/ColumnReplicated.h>
#include <Common/Arena.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/ProfileEvents.h>
#include <Common/findExtreme.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveAggregationImpl.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveMissCombiner.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Interpreters/AdaptiveAggregation/StagedArgumentSources.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/KeyRunsWindow.h>
#include <base/sort.h>

namespace ProfileEvents
{
    extern const Event AggregationOptimizedEqualRangesOfKeys;
    extern const Event AdaptiveAggregationProbeBypasses;
    extern const Event AdaptiveAggregationDirectlyStagedBlocks;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_AGGREGATED_DATA_VARIANT;
}

namespace
{
    /// Whether a batch that keeps the bytes of its keys holds as many of them as it may, so that the kernel stages it
    /// before it adds more misses (see `adaptive_miss_batch_max_key_bytes`).
    bool ALWAYS_INLINE missBatchKeyBytesFull(const AdaptiveMissBatch & misses, bool keep_key_bytes)
    {
        return keep_key_bytes && misses.getKeys().size() >= adaptive_miss_batch_max_key_bytes;
    }

    /// What the probe loop of a kernel whose records carry no aggregate arguments does with its rows besides
    /// staging the misses (see `FrozenTableProbe`). A hit of an aggregation by a lone `count` (`with_count`)
    /// adds one to the key's inline count, and a hit of one without aggregate functions costs nothing beyond
    /// the probe. A row of the NULL key is only counted: the caller adds the rows to the key's slot.
    template <bool with_count>
    struct KeyRecordRows
    {
        static constexpr bool checks_null_rows = true;
        /// See `ArgumentRecordRows::only_bare_misses`: a row may hit or be of the NULL key.
        static constexpr bool only_bare_misses = false;
        /// A lone `count` asks the probe loop to compare each row with the last probed row (see
        /// `FrozenTableProbe::compares_previous_row`, which also needs a fixed-width key), so that a row of
        /// sorted or clustered keys costs a comparison instead of a hash and a lookup. The kernel without
        /// aggregate functions and the argument kernels would stage the same calls with it, but no
        /// measurement shows that their repeats pay back the comparison that every row costs.
        static constexpr bool compares_previous_row = with_count;

        /// The lookup result comes by value: that of a string table reaches the mapped value only when not
        /// const.
        template <typename LookupResult>
        void ALWAYS_INLINE hit(size_t, LookupResult it) const
        {
            if constexpr (with_count)
                ++getInlineCountState(it->getMapped());
        }
        void ALWAYS_INLINE miss(size_t) const { }
        template <typename Data>
        void ALWAYS_INLINE nullRow(size_t, Data &) const { }
    };

    /// What the probe loop of a kernel whose records carry aggregate arguments does with its rows besides
    /// staging the misses (see `FrozenTableProbe`). With `record_places` every row gets its place in
    /// `places`: the key's for a hit, null for a miss, and the slot of the NULL key (`emplace_null_key`) for
    /// a row of that key. Without it the kernel bypasses the probe of a block that has no rows of the NULL
    /// key, so no row needs a place.
    template <bool record_places, typename EmplaceNullKey>
    struct ArgumentRecordRows
    {
        static constexpr bool checks_null_rows = record_places;
        /// Whether every row is a miss for which the kernel records nothing, so that the probe may leave out
        /// a miss that adds nothing to a record (see `FrozenTableProbe::marks_repeated_rows`). It holds
        /// without places: the kernel goes without them only for a bypassed probe of a block without rows of
        /// the NULL key.
        static constexpr bool only_bare_misses = !record_places;
        /// See `KeyRecordRows::compares_previous_row`.
        static constexpr bool compares_previous_row = false;

        template <typename LookupResult>
        void ALWAYS_INLINE hit(size_t row, LookupResult it) const
        {
            if constexpr (record_places)
                places[row] = it->getMapped();
        }
        void ALWAYS_INLINE miss(size_t row) const
        {
            if constexpr (record_places)
                places[row] = nullptr;
        }
        template <typename Data>
        void ALWAYS_INLINE nullRow(size_t row, Data & data) const
        {
            if constexpr (record_places)
                places[row] = emplace_null_key(data);
        }

        AggregateDataPtr * places;
        const EmplaceNullKey & emplace_null_key;
    };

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

    /// The probe loop of a frozen kernel over rows of its block (see `combineRowMisses`). A row whose key the
    /// local table holds is a hit, unless the probe is bypassed, and any other row is a miss, which goes to
    /// the stager that the driver passes. `Rows` tells what else the kernel does with a row (see
    /// `KeyRecordRows` and `ArgumentRecordRows`), including a row of the NULL key that the method keeps in a
    /// slot of its own, which takes no lookup (see `AdaptiveAggregationProducer::FrozenState`). When the loop
    /// compares rows (see `probeRows`), `Rows::hit` and `Rows::miss` also get the rows that repeat the key of
    /// an earlier row, and `hit` gets that row's lookup result. A batch whose kept key bytes reach their
    /// bound is staged by `stage_misses` in the middle of the block (see
    /// `adaptive_miss_batch_max_key_bytes`). The caller guarantees that everything the probe refers to
    /// outlives it.
    template <typename RecordKey, typename LocalMethod, typename State, typename KeepKeyBytes, typename StageMisses, typename Rows>
    class FrozenTableProbe
    {
    public:
        static constexpr size_t chunk_rows = AdaptiveTailsGate::chunk_rows;
        static constexpr bool reports_lookups = true;
        /// Whether the driver may mark the rows that repeat their previous row for `probeRows` to leave out
        /// (see `markRepeatedRows`): when every row is a miss for which the kernel records nothing
        /// (`Rows::only_bare_misses`) and the key is fixed-width, so that the marking can keep the previous
        /// row's key as a value.
        static constexpr bool marks_repeated_rows = Rows::only_bare_misses && !adaptive_key_stages_bytes<RecordKey>;

        FrozenTableProbe(
            LocalMethod & local_method_,
            State & find_state_,
            Arena & scratch_pool_,
            AdaptiveMissBatch & misses_,
            bool bypass_local_probe_,
            KeepKeyBytes keep_key_bytes_,
            const StageMisses & stage_misses_,
            Rows rows_)
            : local_method(local_method_)
            , find_state(find_state_)
            , scratch_pool(scratch_pool_)
            , misses(misses_)
            , bypass_local_probe(bypass_local_probe_)
            , keep_key_bytes(keep_key_bytes_)
            , stage_misses(stage_misses_)
            , rows(rows_)
        {
            chassert(!Rows::only_bare_misses || bypass_local_probe);
        }

        /// Probes the rows from `begin` to `end`, stages their misses through `stager`, and returns the hits
        /// and the rows of the NULL key.
        ///
        /// When the loop compares rows (`compares_previous_row`), a row with the key of the last probed row
        /// does what that row did, without being hashed or probed: a repeat of a hit is a hit of the same
        /// cell, and a repeat of a miss goes to the stager as its probe would send it, with that miss's hash
        /// and key. The frozen table does not change while the loop runs, so a key is a hit on every row or a
        /// miss on every row, and the stager and the probe statistics get the same calls as when every row is
        /// probed. For example, when the frozen table holds A but not B, the rows A, A, B, B, B probe A and B
        /// once each: the second A adds one to the count of A's cell, and the B rows go to the stager as
        /// three misses of B.
        ///
        /// With `repeated_rows`, which the driver passes only when the probe marks repeated rows
        /// (`marks_repeated_rows`) and the stager collapses them (see
        /// `AdaptiveMissCombiner::collapsesRepeats`), a run of rows marked as repeating their previous row in
        /// the key and the compared arguments is left out at once: it adds nothing to the record that the row
        /// before the run went to. Its rows are counted in `collapsed`, without a load of their keys, a hash
        /// or a call of the stager.
        template <typename Stager>
        AdaptiveLocalProbes ALWAYS_INLINE probeRows(Stager & stager, size_t begin, size_t end, const UInt8 * repeated_rows = nullptr) const
        {
            AdaptiveLocalProbes probes;
            /// The last missed key of fixed-width values and a string, and its hash, for the rows that repeat
            /// it. The loop keeps it for the rows of one call, so the first such key of a call is hashed and
            /// probed.
            [[maybe_unused]] RecordKey last_missed_key{};
            [[maybe_unused]] UInt64 last_missed_hash = 0;
            [[maybe_unused]] bool has_missed_key = false;
            /// Kept for the rows of one call, so the first row of a call is probed.
            [[maybe_unused]] LastProbedRow last_probed;
            for (size_t i = begin; i < end; ++i)
            {
                if constexpr (marks_repeated_rows)
                {
                    if (repeated_rows && repeated_rows[i - begin])
                    {
                        size_t run_end = i + 1;
                        while (run_end < end && repeated_rows[run_end - begin])
                            ++run_end;
                        probes.collapsed += run_end - i;
                        i = run_end - 1;
                        continue;
                    }
                }

                if constexpr (keeps_null_key_slot<LocalMethod> && Rows::checks_null_rows)
                {
                    if (find_state.isNullAt(i))
                    {
                        ++probes.null_rows;
                        rows.nullRow(i, local_method.data);
                        continue;
                    }
                }

                auto && key_holder = find_state.getKeyHolder(i, scratch_pool);
                const auto & key = keyHolderGetKey(key_holder);

                if constexpr (compares_previous_row)
                {
                    if (last_probed.matches(RecordKey(key)))
                    {
                        last_probed.repeat(i, rows, stager, probes);
                        keyHolderDiscardKey(key_holder);
                        continue;
                    }
                }

                if constexpr (is_keys_and_packed_string<RecordKey>)
                {
                    /// A key with an empty string that repeats the last missed key, as the rows of a missing
                    /// value often do, misses as well: it is missing from the local table. It goes to the
                    /// stager with that key's hash without being hashed or probed again, and its fixed-width
                    /// values decide it, as an empty string carries no hash.
                    if (key.str.isEmpty() && has_missed_key && last_missed_key.str.isEmpty() && key.keys == last_missed_key.keys)
                    {
                        rows.miss(i);
                        stageMiss(stager, i, last_missed_hash, key);
                        keyHolderDiscardKey(key_holder);
                        continue;
                    }
                }

                const UInt64 hash = local_method.data.hash(key);

                if (!bypass_local_probe)
                {
                    if (auto it = local_method.data.find(key, hash))
                    {
                        ++probes.hits;
                        rows.hit(i, it);
                        if constexpr (compares_previous_row)
                            last_probed.rememberHit(it, key);
                        keyHolderDiscardKey(key_holder);
                        continue;
                    }
                }

                rows.miss(i);
                stageMiss(stager, i, hash, key);
                if constexpr (compares_previous_row)
                    last_probed.rememberMiss(hash, key);
                if constexpr (is_keys_and_packed_string<RecordKey>)
                {
                    last_missed_key = key;
                    last_missed_hash = hash;
                    has_missed_key = true;
                }
                keyHolderDiscardKey(key_holder);
                if constexpr (adaptive_misses_may_keep_key_bytes<RecordKey, State>)
                {
                    if (missBatchKeyBytesFull(misses, keep_key_bytes))
                        stage_misses();
                }
            }
            return probes;
        }

        /// Sets `marks[i - begin]` to whether row `i` repeats row `i - 1` in the key and in the compared
        /// arguments of `arguments`, for the rows from `begin` to `end`. The kernel's first row,
        /// `rows_begin`, has no previous row. The caller guarantees that the rows before `end` are prepared
        /// in `arguments`.
        void markRepeatedRows(const AdaptiveRowArguments & arguments, size_t rows_begin, size_t begin, size_t end, UInt8 * marks) const
        {
            static_assert(marks_repeated_rows);
            arguments.markRepeatedRows(begin, end, marks);
            const size_t first = std::max(begin, rows_begin + 1);
            auto && previous_holder = find_state.getKeyHolder(first - 1, scratch_pool);
            RecordKey previous(keyHolderGetKey(previous_holder));
            keyHolderDiscardKey(previous_holder);
            for (size_t i = first; i < end; ++i)
            {
                auto && key_holder = find_state.getKeyHolder(i, scratch_pool);
                const RecordKey key(keyHolderGetKey(key_holder));
                keyHolderDiscardKey(key_holder);
                marks[i - begin] &= key == previous;
                previous = key;
            }
        }

    private:
        using LookupResult = typename LocalMethod::Data::LookupResult;

        /// Sends the miss of `row` to `stager`. Its record stands for the row, or for as many rows as the
        /// kernel's rows tell (see `GroupCountRecordRows`).
        template <typename Stager, typename Key>
        void ALWAYS_INLINE stageMiss(Stager & stager, size_t row, UInt64 hash, const Key & key) const
        {
            if constexpr (requires { rows.missedRows(row); })
                stager.add(static_cast<UInt32>(row), hash, key, rows.missedRows(row));
            else
                stager.add(static_cast<UInt32>(row), hash, key);
        }

        /// Whether the loop compares each row's key with that of the last probed row before probing it (see
        /// `probeRows`): when the kernel's rows ask for it (`Rows::compares_previous_row`) and the key is
        /// fixed-width, a value that stays valid for the next rows. A byte-staged key keeps the plain loop
        /// (`adaptive_key_stages_bytes`): measurements showed that string keys, also with fixed-width values,
        /// do not pay the comparison back, because a frequent string key such as the empty one costs little
        /// to build and find, while every row pays for the comparison. The view of a serialized key may not
        /// even outlive its row (`keyViewsAreBlockStable`).
        static constexpr bool compares_previous_row
            = Rows::compares_previous_row && !adaptive_key_stages_bytes<RecordKey>;

        /// The last row that `probeRows` probed, for the rows that repeat its key. It keeps whether the row
        /// hit or missed, its key, and what a repeat needs to do the same: the lookup result of a hit, or the
        /// hash of a miss, which the stager took with the key. Only a probed row replaces it, through one
        /// setter, so a row of the NULL key, which the loop does not probe, leaves it as it is.
        ///
        /// The consecutive-keys cache of the key states does not serve here: it keeps a copy of the mapped
        /// value, which for a lone `count` is the count itself (so `Aggregator::executeImpl` does not use it
        /// for one), and it keeps no hash for a repeated miss to be staged with.
        class LastProbedRow
        {
        public:
            [[nodiscard]] bool ALWAYS_INLINE matches(const RecordKey & row_key) const
            {
                return outcome != Outcome::none && row_key == key;
            }

            void ALWAYS_INLINE rememberHit(LookupResult row_found, const RecordKey & row_key)
            {
                outcome = Outcome::hit;
                found = row_found;
                key = row_key;
            }

            void ALWAYS_INLINE rememberMiss(UInt64 row_hash, const RecordKey & row_key)
            {
                outcome = Outcome::miss;
                hash = row_hash;
                key = row_key;
            }

            /// Does for `row`, which repeats the key of the last probed row, what that row did.
            template <typename Stager>
            void ALWAYS_INLINE repeat(size_t row, const Rows & kernel_rows, Stager & stager, AdaptiveLocalProbes & probes) const
            {
                if (outcome == Outcome::hit)
                {
                    ++probes.hits;
                    kernel_rows.hit(row, found);
                }
                else
                {
                    kernel_rows.miss(row);
                    stager.add(static_cast<UInt32>(row), hash, key);
                }
            }

        private:
            enum class Outcome : UInt8
            {
                none,
                hit,
                miss,
            };

            Outcome outcome = Outcome::none;
            RecordKey key{};
            LookupResult found{};
            UInt64 hash = 0;
        };

        LocalMethod & local_method;
        State & find_state;
        Arena & scratch_pool;
        AdaptiveMissBatch & misses;
        const bool bypass_local_probe;
        const KeepKeyBytes keep_key_bytes;
        const StageMisses & stage_misses;
        const Rows rows;
    };

    /// The probe of a block whose keys are all one constant key, of `hash`, that missed the frozen table (see
    /// `combineRowMisses`). It takes no lookup per row, so the driver hands it the whole block at once, as
    /// one chunk. Every row repeats the key, so the misses of the block are misses of the key that each stand
    /// for a range of its rows: one for all of them, or, for a row selection that counts rows, one per range
    /// of `rows_per_miss` rows, because a record stands for at most `staged_multiplicity_max` rows. The
    /// misses after the first repeat it, so they combine into its record while the record takes their rows.
    /// The miss of a row selection with one ordering group takes the arguments of the first row of the
    /// largest rank of its range, so the block's best row is among the records, and the miss of a selection
    /// without one those of the first row of its range. A selection that compares arguments compares the
    /// rows, and the best rows of several ordering groups are different rows, so there each row is a miss of
    /// its own.
    template <typename RecordKey, AdaptiveMissCombine kind>
    class ConstantKeyMissProbe
    {
    public:
        static constexpr size_t chunk_rows = std::numeric_limits<size_t>::max();
        /// The block looks the tail up once, whatever its rows, so it has no say in whether the lookups pay.
        /// Counted by its rows (see `AdaptiveMissCombiner::takeChunkLookups`), a record that it starts would
        /// weigh as many lookups without a hit.
        static constexpr bool reports_lookups = false;
        /// The block is one chunk, which a chunk of marks does not cover (see
        /// `FrozenTableProbe::marks_repeated_rows`).
        static constexpr bool marks_repeated_rows = false;

        /// `ranks` are the producer's ranks of the block, which a selection with one ordering group requires
        /// and the other kinds ignore.
        ConstantKeyMissProbe(UInt64 hash_, const RecordKey & key_, AdaptiveRowSelectionRanks * ranks_, size_t rows_per_miss_)
            : hash(hash_)
            , key(key_)
            , ranks(ranks_)
            , rows_per_miss(rows_per_miss_)
        {
        }

        template <typename Stager>
        AdaptiveLocalProbes ALWAYS_INLINE probeRows(Stager & stager, size_t begin, size_t end) const
        {
            if constexpr (kind.compares || kind.ordering == AdaptiveMissOrdering::several)
            {
                for (size_t row = begin; row < end; ++row)
                    stager.add(static_cast<UInt32>(row), hash, key);
            }
            else if constexpr (kind.selectsRows())
            {
                const Int64 * row_ranks = nullptr;
                if constexpr (kind.orders())
                {
                    ranks->rankUpTo(end);
                    row_ranks = ranks->data();
                }
                for (size_t range_begin = begin; range_begin < end;)
                {
                    const size_t range_end = range_begin + std::min(end - range_begin, rows_per_miss);
                    size_t row = range_begin;
                    if constexpr (kind.orders())
                        row = *findExtremeMaxIndex(row_ranks, range_begin, range_end);
                    stager.add(static_cast<UInt32>(row), hash, key, static_cast<UInt32>(range_end - range_begin));
                    range_begin = range_end;
                }
            }
            else
                stager.add(static_cast<UInt32>(begin), hash, key, static_cast<UInt32>(end - begin));
            return {};
        }

    private:
        const UInt64 hash;
        const RecordKey & key;
        AdaptiveRowSelectionRanks * const ranks;
        const size_t rows_per_miss;
    };

    /// Stages the misses of the rows from `row_begin` to `row_end` of a kernel whose records combine. `probe`
    /// is the kernel's probe loop: `probe.probeRows(stager, begin, end)` probes the rows from `begin` to
    /// `end`, stages their misses through `stager`, and returns the hits and the rows of the NULL key. While
    /// the tails are open, the loop runs through an `AdaptiveMissCombiner`, up to `Probe::chunk_rows` rows at
    /// a time, and the tails take the lookups of each chunk for their gate (see `AdaptiveTailsGate`), unless
    /// the probe reports none (`Probe::reports_lookups`). The rest of the block, or a whole block that starts
    /// with the tails closed, runs in a loop of its own, so that it carries none of the state of the tails,
    /// and its misses count toward the gate's next try. It runs through an `AdaptiveRunCombiner`, except for
    /// a selection that compares arguments, whose closed tails stage every miss as a record of its own: a
    /// repeat of the previous miss combines only when its arguments repeat too, and the gate closes the tails
    /// when few misses combine. The combiners get the parts of the producer that they work on: its batch of
    /// misses, its tails, the ranks and the compared arguments of the block's rows, and its count bins.
    template <typename RecordKey, AdaptiveMissCombine kind, typename KeepKeyBytes, typename Probe>
    AdaptiveLocalProbes ALWAYS_INLINE combineRowMisses(
        AdaptiveAggregationProducer & adaptive,
        KeepKeyBytes keep_key_bytes,
        const AdaptiveRowSelection * selection,
        size_t row_begin,
        size_t row_end,
        const Probe & probe)
    {
        auto & tails = adaptive.getOrCreateTails<RecordKey>(
            /*compares_arguments=*/kind.compares, /*ordering_groups=*/kind.orders() ? selection->ordering_groups.size() : 0);
        AdaptiveLocalProbes probes;
        size_t row = row_begin;
        if (tails.startBlock())
        {
            AdaptiveTopKCountBins * const count_bins = adaptive.count_bins.isAllocated() ? &adaptive.count_bins : nullptr;
            AdaptiveMissCombiner<RecordKey, kind, KeepKeyBytes> combiner(
                adaptive.misses, tails, adaptive.ordering_ranks, &adaptive.row_arguments, count_bins, keep_key_bytes, selection);
            bool open = true;
            /// A probe of bare misses leaves out the misses that repeat the previous row in the key and the
            /// compared arguments, when they add nothing to the record of that row (see
            /// `FrozenTableProbe::probeRows`). The block marks such rows until a chunk collapses none, so a
            /// block whose rows do not repeat marks one chunk.
            constexpr bool may_collapse = kind.compares && !kind.orders() && Probe::marks_repeated_rows;
            [[maybe_unused]] std::array<UInt8, AdaptiveTailsGate::chunk_rows> repeat_marks{};
            [[maybe_unused]] bool mark_repeats = false;
            if constexpr (may_collapse)
            {
                static_assert(Probe::chunk_rows == AdaptiveTailsGate::chunk_rows);
                mark_repeats = combiner.collapsesRepeats();
            }
            while (open && row != row_end)
            {
                const size_t chunk_end = row + std::min(row_end - row, Probe::chunk_rows);
                combiner.prepareRowsUpTo(chunk_end);
                AdaptiveLocalProbes chunk;
                if constexpr (may_collapse)
                {
                    const UInt8 * repeated_rows = nullptr;
                    if (mark_repeats)
                    {
                        probe.markRepeatedRows(adaptive.row_arguments, row_begin, row, chunk_end, repeat_marks.data());
                        repeated_rows = repeat_marks.data();
                    }
                    chunk = probe.probeRows(combiner, row, chunk_end, repeated_rows);
                    combiner.addCollapsedRepeats(chunk.collapsed);
                    if (repeated_rows && !chunk.collapsed)
                        mark_repeats = false;
                }
                else
                    chunk = probe.probeRows(combiner, row, chunk_end);
                probes.hits += chunk.hits;
                probes.null_rows += chunk.null_rows;
                row = chunk_end;
                if constexpr (Probe::reports_lookups)
                    open = tails.addLookups(combiner.takeChunkLookups());
            }
            combiner.finish(row - row_begin - probes.hits - probes.null_rows);
        }
        if (row != row_end)
        {
            AdaptiveLocalProbes rest;
            if constexpr (kind.compares)
            {
                if (adaptive.misses.hasMultiplicities())
                {
                    AdaptiveMissStager<RecordKey, KeepKeyBytes, /*with_multiplicities=*/true> stager{adaptive.misses, keep_key_bytes};
                    rest = probe.probeRows(stager, row, row_end);
                }
                else
                {
                    AdaptiveMissStager<RecordKey, KeepKeyBytes> stager{adaptive.misses, keep_key_bytes};
                    rest = probe.probeRows(stager, row, row_end);
                }
                tails.addClosedMisses(row_end - row - rest.hits - rest.null_rows);
            }
            else
            {
                /// `Aggregator::tryStageFrozenBlockDirectly` stages some blocks of key-only and count records
                /// outside the kernels, with the records and the counters of this pass (see
                /// `AdaptiveBypassedRunCombiner`), so a change of this pass applies there too.
                AdaptiveRunCombiner<RecordKey, kind, KeepKeyBytes> combiner(
                    adaptive.misses, adaptive.ordering_ranks, keep_key_bytes, selection);
                rest = probe.probeRows(combiner, row, row_end);
                const size_t missed_rows = row_end - row - rest.hits - rest.null_rows;
                combiner.finish(missed_rows);
                tails.addClosedMisses(missed_rows);
            }
            probes.hits += rest.hits;
            probes.null_rows += rest.null_rows;
        }
        return probes;
    }

    /// Stages the misses of the rows from `row_begin` to `row_end` of a block whose keys are all one constant
    /// key, of `hash`, that missed the frozen table, through the tails of the producer's partitions (see
    /// `ConstantKeyMissProbe`). `selection` is the aggregation's row selection, which a row selection
    /// requires.
    template <typename RecordKey, AdaptiveMissCombine kind, typename KeepKeyBytes>
    void ALWAYS_INLINE stageConstantKeyMisses(
        AdaptiveAggregationProducer & adaptive,
        KeepKeyBytes keep_key_bytes,
        const AdaptiveRowSelection * selection,
        UInt64 hash,
        const RecordKey & key,
        size_t row_begin,
        size_t row_end)
    {
        const bool counts_rows = kind.selectsRows() && selection->countsRows();
        const ConstantKeyMissProbe<RecordKey, kind> probe(
            hash,
            key,
            kind.ordering == AdaptiveMissOrdering::one ? &adaptive.ordering_ranks.front() : nullptr,
            counts_rows ? size_t{staged_multiplicity_max} : row_end - row_begin);
        combineRowMisses<RecordKey, kind, KeepKeyBytes>(adaptive, keep_key_bytes, selection, row_begin, row_end, probe);
    }

    /// Starts the producer's state of `selection` for the rows from `row_begin` to `row_end` of a block,
    /// whose arguments `aggregate_instructions` hold, at the header positions `aggregates_positions`: the
    /// ranks of each ordering column, and the argument columns of the compared aggregates.
    void startRowSelectionBlock(
        AdaptiveAggregationProducer & adaptive,
        const AdaptiveRowSelection & selection,
        const Aggregator::AggregateFunctionInstruction * aggregate_instructions,
        const ColumnNumbersList & aggregates_positions,
        size_t row_begin,
        size_t row_end)
    {
        if (!selection.ordering_columns.empty())
        {
            /// The aggregates that read an ordering column may hold different instances of it, with the same
            /// values.
            const auto columns = argumentColumnsByPosition(aggregates_positions, aggregate_instructions);
            for (size_t column = 0; column < selection.ordering_columns.size(); ++column)
            {
                const auto & ordering = selection.ordering_columns[column];
                const IColumn & instance = *columns[aggregates_positions[ordering.aggregate][ordering.argument]];
                adaptive.ordering_ranks[column].startBlock(ordering, instance, row_begin, row_end);
            }
        }
        if (selection.compares())
        {
            adaptive.row_arguments.startBlock(row_begin, row_end);
            for (const size_t aggregate : selection.compared_aggregates)
            {
                for (size_t argument = 0; argument < aggregates_positions[aggregate].size(); ++argument)
                    adaptive.row_arguments.addColumn(*aggregate_instructions[aggregate].arguments[argument]);
            }
        }
    }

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
    /// The rows of the block are the base of the thaw's staged share (see `adaptiveStagingRepeats`).
    std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase).rows += row_end - row_begin;

    if (tryStageFrozenBlockDirectly(columns, row_begin, row_end, result, key_columns, aggregate_instructions, adaptive, all_keys_are_const))
        return;

#define M(NAME) \
    else if (result.type == AggregatedDataVariants::Type::NAME) \
        executeFrozenImpl( \
            *result.NAME, \
            std::type_identity<std::decay_t<decltype(*result.NAME##_two_level)>>{}, \
            result.aggregates_pool, \
            columns, \
            row_begin, \
            row_end, \
            key_columns, \
            aggregate_instructions, \
            adaptive, \
            all_keys_are_const, \
            local_memory_tracker);

    if (false) {} // NOLINT
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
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

    /// The rows of the block, not its groups, are the base of the thaw's staged share, as in `executeFrozen`.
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
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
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
        using Probe = FrozenTableProbe<RecordKey, LocalMethod, State, KeepKeyBytes, StageMisses, GroupCountRecordRows>;
        const Probe probe(
            local_method,
            local_find_state,
            scratch_pool,
            misses,
            frozen.bypass_local_probe,
            keep_key_bytes,
            stage_misses,
            GroupCountRecordRows{.rows_in_group = rows_in_group.data(), .missed_rows = &missed_rows, .null_rows = &null_rows});

        /// The pass of `combineRowMisses` over the groups. Its counters keep their units: the combiners count
        /// the rows of the block that started records, so they are told the rows of the block that missed,
        /// while a group looks the tail of its partition up once, however many rows it has, so the gate of
        /// the tails gets the lookups that found their key and the records that the others started.
        constexpr auto kind = AdaptiveMissCombine::counts();
        auto & tails = adaptive.getOrCreateTails<RecordKey>(/*compares_arguments=*/false, /*ordering_groups=*/0);
        AdaptiveLocalProbes probes;
        size_t group = 0;
        if (tails.startBlock())
        {
            AdaptiveTopKCountBins * const count_bins = adaptive.count_bins.isAllocated() ? &adaptive.count_bins : nullptr;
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
        if (frozen.recordLocalProbeResults(probes.hits, num_groups - probes.null_rows))
            ProfileEvents::increment(ProfileEvents::AdaptiveAggregationProbeBypasses);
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
        || !std::get<AdaptiveAggregationProducer::FrozenState>(adaptive.phase).bypass_local_probe)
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
    APPLY_FOR_VARIANTS_CONVERTIBLE_TO_TWO_LEVEL(M)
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
        /// Tails that are open, or that reopen at this block, look the misses up, so the kernel stages the
        /// block.
        auto & tails = adaptive.getOrCreateTails<RecordKey>(/*compares_arguments=*/false, /*ordering_groups=*/0);
        if (tails.isOpenForNextBlock())
            return false;

        Arena scratch_pool;
        State local_find_state(key_columns, key_sizes, aggregation_state_cache);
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
            columns, adaptive, appendDelayedRecords<SharedMethod>(aggregate_instructions, adaptive, local_find_state, scratch_pool));
        return true;
    }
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
template <typename LocalMethod, typename SharedMethod>
requires SetAggregationMethod<LocalMethod>
void NO_INLINE Aggregator::executeFrozenImpl(
    LocalMethod & local_method,
    std::type_identity<SharedMethod>,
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

    typename LocalMethod::StateNoCache local_find_state(key_columns, key_sizes, aggregation_state_cache);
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
    const bool bypass_local_probe = frozen.bypass_local_probe;

    auto & misses = adaptive.misses;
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
            misses.setKeysConst();
            using KeepKeyBytes = std::remove_cv_t<decltype(keep_key_bytes)>;
            stageConstantKeyMisses<RecordKey, AdaptiveMissCombine::keys(), KeepKeyBytes>(
                adaptive, keep_key_bytes, /*selection=*/nullptr, hash, key, row_begin, row_end);
            stage_misses();
        }
        if (frozen.recordLocalProbeResults(found ? row_end - row_begin : 0, row_end - row_begin))
            ProfileEvents::increment(ProfileEvents::AdaptiveAggregationProbeBypasses);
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
    if (frozen.recordLocalProbeResults(probes.hits, row_end - row_begin - probes.null_rows))
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationProbeBypasses);

    stage_misses();
}

template <bool with_count, typename RecordKey, typename LocalMethod, typename State, typename StageMisses>
AdaptiveLocalProbes ALWAYS_INLINE Aggregator::collectCombinedMisses(
    LocalMethod & local_method,
    State & find_state,
    size_t row_begin,
    size_t row_end,
    Arena & scratch_pool,
    AdaptiveAggregationProducer & adaptive,
    bool bypass_local_probe,
    const StageMisses & stage_misses) const
{
    const auto keep_key_bytes = adaptiveMissesKeepKeyBytes<RecordKey>(find_state);
    using KeepKeyBytes = std::remove_cv_t<decltype(keep_key_bytes)>;
    using Rows = KeyRecordRows<with_count>;
    const FrozenTableProbe<RecordKey, LocalMethod, State, KeepKeyBytes, StageMisses, Rows> probe(
        local_method, find_state, scratch_pool, adaptive.misses, bypass_local_probe, keep_key_bytes, stage_misses, Rows{});
    constexpr auto kind = with_count ? AdaptiveMissCombine::counts() : AdaptiveMissCombine::keys();
    return combineRowMisses<RecordKey, kind, KeepKeyBytes>(adaptive, keep_key_bytes, /*selection=*/nullptr, row_begin, row_end, probe);
}

template <bool record_places, typename RecordKey, typename LocalMethod, typename State, typename EmplaceNullKey, typename StageMisses>
AdaptiveLocalProbes ALWAYS_INLINE Aggregator::collectArgumentMisses(
    LocalMethod & local_method,
    State & local_find_state,
    size_t row_begin,
    size_t row_end,
    Arena & scratch_pool,
    AdaptiveAggregationProducer & adaptive,
    bool bypass_local_probe,
    AggregateDataPtr * places_data,
    const EmplaceNullKey & emplace_null_key,
    const StageMisses & stage_misses) const
{
    const auto keep_key_bytes = adaptiveMissesKeepKeyBytes<RecordKey>(local_find_state);
    using KeepKeyBytes = std::remove_cv_t<decltype(keep_key_bytes)>;
    using Rows = ArgumentRecordRows<record_places, EmplaceNullKey>;
    const FrozenTableProbe<RecordKey, LocalMethod, State, KeepKeyBytes, StageMisses, Rows> probe(
        local_method,
        local_find_state,
        scratch_pool,
        adaptive.misses,
        bypass_local_probe,
        keep_key_bytes,
        stage_misses,
        Rows{.places = places_data, .emplace_null_key = emplace_null_key});

    /// Under a row selection the misses of a key combine into the tail of its partition by the rules of the
    /// selection (see `AdaptiveRowSelection`). Otherwise every miss is a record of its own.
    if (const AdaptiveRowSelection * selection = adaptive_row_selection.get())
    {
        return withRowSelectionCombine(*selection, [&]<AdaptiveMissCombine kind>() ALWAYS_INLINE
        {
            return combineRowMisses<RecordKey, kind, KeepKeyBytes>(adaptive, keep_key_bytes, selection, row_begin, row_end, probe);
        });
    }
    AdaptiveMissStager<RecordKey, KeepKeyBytes> stager{adaptive.misses, keep_key_bytes};
    return probe.probeRows(stager, row_begin, row_end);
}

template <typename LocalMethod, typename SharedMethod>
requires MapAggregationMethod<LocalMethod>
void NO_INLINE Aggregator::executeFrozenImpl(
    LocalMethod & local_method,
    std::type_identity<SharedMethod>,
    Arena * aggregates_pool,
    const Columns & columns,
    size_t row_begin,
    size_t row_end,
    ColumnRawPtrs & key_columns,
    AggregateFunctionInstruction * aggregate_instructions,
    AdaptiveAggregationProducer & adaptive,
    bool all_keys_are_const,
    MemoryTracker * local_memory_tracker) const
{
    using RecordKey = AdaptiveRecordKey<SharedMethod>;
    static_assert(SharedMethod::Data::NUM_BUCKETS == ADAPTIVE_AGGREGATION_NUM_BUCKETS);

    Arena scratch_pool;

    typename LocalMethod::StateNoCache local_find_state(key_columns, key_sizes, aggregation_state_cache);
    const auto keep_key_bytes = adaptiveMissesKeepKeyBytes<RecordKey>(local_find_state);
    /// Routing needs only the two-level twin's TYPE: the hash is the local table's canonical
    /// hash (identical to the twin's by construction - the pairing in `executeFrozen` binds a
    /// method to its own two-level form, which keeps the hash function), and the partitioning
    /// of the hash is static.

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
    const auto record_local_probes = [&](size_t hits, size_t rows)
    {
        if (frozen.recordLocalProbeResults(hits, rows))
            ProfileEvents::increment(ProfileEvents::AdaptiveAggregationProbeBypasses);
    };
    const bool bypass_local_probe = frozen.bypass_local_probe;
    auto & misses = adaptive.misses;
    const auto stage_misses = [&]
    {
        accountStagedBatch(
            columns, adaptive, appendDelayedRecords<SharedMethod>(aggregate_instructions, adaptive, local_find_state, scratch_pool));
    };

    /// Returns the slot of the NULL key, which takes the rows of the key without a lookup (see
    /// `AdaptiveAggregationProducer::FrozenState`). The first of them fills the slot as the ordinary
    /// aggregation fills a new cell: with created states (see `executeImplBatch`), a zero inline count for a
    /// lone `count`, or without aggregate functions the sentinel of `executeImplBatchNoAggregates`. Generic,
    /// so that its body compiles only for the methods that keep the slot.
    const auto emplace_null_key = [&](auto & data) -> AggregateDataPtr &
    {
        if (!data.hasNullKeyData())
        {
            data.hasNullKeyData() = true;
            data.getNullKeyData() = nullptr;
            if (params.aggregates_size == 0)
            {
                data.getNullKeyData() = reinterpret_cast<AggregateDataPtr>(0x1);
            }
            else if (!is_simple_count)
            {
                /// Local state growth belongs to this table, while the staging runs under the aggregator's
                /// tracker.
                std::optional<MemoryTrackerSwitcher> local_scope;
                if (local_memory_tracker)
                    local_scope.emplace(local_memory_tracker);
                AggregateDataPtr place = aggregates_pool->alignedAlloc(total_size_of_aggregate_states, align_aggregate_states);
                createAggregateStates(place);
                data.getNullKeyData() = place;
            }
        }
        return data.getNullKeyData();
    };

    /// With a row selection, the misses of a key that combine into its partition's tail stage one record (see
    /// `AdaptiveRowSelection`), which keeps the best of their rows in each ordering group and whose rows have
    /// the same bytes in the compared arguments. When the selection counts rows, the record also counts them.
    /// The combiners read the ranks and the compared arguments of the block's rows, which start here.
    const AdaptiveRowSelection * selection = adaptive_row_selection.get();
    if (selection)
        startRowSelectionBlock(adaptive, *selection, aggregate_instructions, aggregates_positions, row_begin, row_end);

    if (all_keys_are_const)
    {
        /// Applies the whole range, whose rows all carry one key, to the key's place in the table, mirroring
        /// the ordinary all-keys-are-const handling.
        const auto add_range_to_place = [&](AggregateDataPtr & place)
        {
            if (is_simple_count)
            {
                getInlineCountState(place) += row_end - row_begin;
            }
            else if (params.aggregates_size)
            {
                /// Local state growth belongs to this table, while the staging runs under the aggregator's tracker.
                std::optional<MemoryTrackerSwitcher> local_scope;
                if (local_memory_tracker)
                    local_scope.emplace(local_memory_tracker);

                for (size_t i = 0; i < aggregate_functions.size(); ++i)
                {
                    AggregateFunctionInstruction * inst = aggregate_instructions + i;
                    ProfileEvents::increment(ProfileEvents::AggregationOptimizedEqualRangesOfKeys);
                    addBatchSinglePlace(row_begin, row_end, inst, place + inst->state_offset, aggregates_pool);
                }
            }
        };

        /// A NULL key goes to its slot without a lookup.
        if constexpr (keeps_null_key_slot<LocalMethod>)
        {
            if (local_find_state.isNullAt(0))
            {
                add_range_to_place(emplace_null_key(local_method.data));
                return;
            }
        }

        auto && key_holder = local_find_state.getKeyHolder(0, scratch_pool);
        const auto & key = keyHolderGetKey(key_holder);
        const UInt64 hash = local_method.data.hash(key);

        auto found = local_method.data.find(key, hash);
        if (found)
        {
            add_range_to_place(found->getMapped());
        }
        else
        {
            misses.setKeysConst();
            /// When the records combine, the block's misses go through the tails of the producer's partitions
            /// or past them, as one chunk (see `ConstantKeyMissProbe`): a count record counts the block's
            /// rows, a record without aggregate functions carries the key alone, and the record of a row
            /// selection stands for the rows of the block that the selection lets it take.
            using KeepKeyBytes = std::remove_cv_t<decltype(keep_key_bytes)>;
            if (is_simple_count)
                stageConstantKeyMisses<RecordKey, AdaptiveMissCombine::counts(), KeepKeyBytes>(
                    adaptive, keep_key_bytes, selection, hash, key, row_begin, row_end);
            else if (selection)
                withRowSelectionCombine(*selection, [&]<AdaptiveMissCombine kind>() ALWAYS_INLINE
                {
                    stageConstantKeyMisses<RecordKey, kind, KeepKeyBytes>(
                        adaptive, keep_key_bytes, selection, hash, key, row_begin, row_end);
                });
            else if (params.aggregates_size == 0)
                stageConstantKeyMisses<RecordKey, AdaptiveMissCombine::keys(), KeepKeyBytes>(
                    adaptive, keep_key_bytes, selection, hash, key, row_begin, row_end);
            else
            {
                for (size_t i = row_begin; i < row_end; ++i)
                    misses.add<RecordKey>(static_cast<UInt32>(i), hash, key, keep_key_bytes);
            }
            stage_misses();
        }
        record_local_probes(found ? row_end - row_begin : 0, row_end - row_begin);
        keyHolderDiscardKey(key_holder);
        return;
    }

    /// The records of a lone `count` and those without aggregate functions carry no arguments, so a miss of
    /// the key of its partition's tail combines into the tail (see `AdaptivePartitionTails`).
    if (is_simple_count || params.aggregates_size == 0)
    {
        const AdaptiveLocalProbes probes = is_simple_count
            ? collectCombinedMisses</*with_count=*/true, RecordKey>(
                  local_method, local_find_state, row_begin, row_end, scratch_pool, adaptive, bypass_local_probe, stage_misses)
            : collectCombinedMisses</*with_count=*/false, RecordKey>(
                  local_method, local_find_state, row_begin, row_end, scratch_pool, adaptive, bypass_local_probe, stage_misses);
        if constexpr (keeps_null_key_slot<LocalMethod>)
        {
            if (probes.null_rows)
            {
                AggregateDataPtr & place = emplace_null_key(local_method.data);
                if (is_simple_count)
                    getInlineCountState(place) += probes.null_rows;
            }
        }
        record_local_probes(probes.hits, row_end - row_begin - probes.null_rows);
        stage_misses();
        return;
    }

    /// With the probe bypassed there is no hit, so there are no places to record, unless the block may have
    /// rows of the NULL key.
    if (bypass_local_probe && !local_find_state.mayHaveNullRows())
    {
        const AdaptiveLocalProbes probes = collectArgumentMisses</*record_places=*/false, RecordKey>(
            local_method, local_find_state, row_begin, row_end, scratch_pool, adaptive, bypass_local_probe,
            /*places_data=*/nullptr, emplace_null_key, stage_misses);
        record_local_probes(probes.hits, row_end - row_begin);
        stage_misses();
        return;
    }

    AllocatorWithMemoryTracking<AggregateDataPtr> allocator;
    const size_t places_size = row_end;
    auto places_deleter = [&allocator, &places_size](auto * ptr)
    {
        if (ptr) [[likely]]
            allocator.deallocate(ptr, places_size);
    };
    std::unique_ptr<AggregateDataPtr[], decltype(places_deleter)> places(allocator.allocate(places_size), places_deleter);

    const AdaptiveLocalProbes probes = collectArgumentMisses</*record_places=*/true, RecordKey>(
        local_method, local_find_state, row_begin, row_end, scratch_pool, adaptive, bypass_local_probe, places.get(),
        emplace_null_key, stage_misses);
    record_local_probes(probes.hits, row_end - row_begin - probes.null_rows);
    stage_misses();

    /// With no local hits and no NULL rows every place is null and the batch pass would only skip rows; the
    /// staged records carry the block's whole contribution.
    if (probes.hits + probes.null_rows != 0)
    {
        /// Keep the scratch allocations and staged records outside the local table's estimate.
        std::optional<MemoryTrackerSwitcher> local_scope;
        if (local_memory_tracker)
            local_scope.emplace(local_memory_tracker);

        executeAggregateInstructions(
            aggregates_pool,
            row_begin,
            row_end,
            aggregate_instructions,
            places.get(),
            /*key_start=*/row_begin,
            /*has_only_one_value_since_last_reset=*/false,
            /*all_keys_are_const=*/false,
            /*all_places_are_non_null=*/false,
            /*use_compiled_functions=*/false);
    }
}

}
