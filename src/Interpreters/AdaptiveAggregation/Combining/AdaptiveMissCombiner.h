#pragma once

#include <algorithm>
#include <array>
#include <ranges>
#include <span>

#include <base/defines.h>
#include <base/types.h>
#include <Common/ProfileEvents.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveMissBatch.h>
#include <Interpreters/AdaptiveAggregation/AdaptivePartitionLayout.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveGroupRanks.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptivePartitionTails.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowArguments.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveRowSelection.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKPruning.h>

/// How the frozen kernels of the adaptive aggregation stage their misses (see
/// `Aggregator::executeFrozenImpl`). When the aggregation's records combine, a kernel stages them through
/// one of two combiners, as the gate of the tails decides (see `AdaptiveTailsGate`): one folds the misses of
/// a key into the tail of its partition, and the other only the repeats of the previous miss. The driver of
/// the kernels, `combineRowMisses` in `ProducerImpl.h`, runs their probe loop through the combiners and hands
/// them the parts of the producer they work on. Otherwise a stager stages every miss as a record of its own.
/// Some blocks whose rows all miss while the tails are closed skip the kernel, and a third combiner stages
/// them with the records of the second (see `AdaptiveBypassedRunCombiner`).

namespace ProfileEvents
{
    extern const Event AdaptiveAggregationCombinedRows;
}

namespace DB
{

/// How a frozen kernel combines the records it stages (see `AdaptiveMissCombine`).
enum class AdaptiveMissRecords : UInt8
{
    /// A key match suffices, either because there are no aggregates or because any row serves.
    keys,
    /// Count records, of a lone `count`.
    counts,
    /// The records of a row selection (see `AdaptiveRowSelection`): the arguments of a row per slot and, when
    /// the selection counts rows, the number of rows the record stands for.
    rows,
};

/// How the misses of a frozen kernel combine into the tails of their partitions (see
/// `AdaptivePartitionTails`): by the records that the aggregation stages and, for the records of a row
/// selection, by the selection's shape. The kernels are compiled for each, so that a loop carries nothing
/// for the others. Only the factories build one, so that every value is a valid shape, and
/// `withRowSelectionCombine` gives the shape of a row selection.
struct AdaptiveMissCombine
{
    AdaptiveMissRecords records = AdaptiveMissRecords::keys;
    AdaptiveMissOrdering ordering = AdaptiveMissOrdering::none;
    /// Whether a miss combines only into a record whose rows it repeats in the compared arguments.
    bool compares = false;

    static constexpr AdaptiveMissCombine keys() { return {.records = AdaptiveMissRecords::keys}; }
    static constexpr AdaptiveMissCombine counts() { return {.records = AdaptiveMissRecords::counts}; }
    static constexpr AdaptiveMissCombine rows(AdaptiveMissOrdering ordering_, bool compared)
    {
        return {.records = AdaptiveMissRecords::rows, .ordering = ordering_, .compares = compared};
    }

    /// Whether combining needs the row selection to compare, order or count rows.
    [[nodiscard]] constexpr bool selectsRows() const { return records == AdaptiveMissRecords::rows; }

    /// Whether the records keep the best rows of ordering groups, by the ranks of the rows.
    [[nodiscard]] constexpr bool orders() const { return ordering != AdaptiveMissOrdering::none; }
};

/// Calls `callback` with the `AdaptiveMissCombine` of the records of `selection` as its template argument,
/// so that a kernel is compiled for each shape of a row selection. The kernel's loop must stay in the
/// kernel's function: in a function of its own, the loop reaches the kernel's probe and producer through
/// references and reloads their fields for every row. So this function and its lambda are inlined, and the
/// caller guarantees that `callback` is inlined too.
template <typename Callback>
decltype(auto) ALWAYS_INLINE withRowSelectionCombine(const AdaptiveRowSelection & selection, Callback && callback)
{
    const auto with_ordering = [&]<AdaptiveMissOrdering ordering>() ALWAYS_INLINE -> decltype(auto)
    {
        if (selection.compares())
            return callback.template operator()<AdaptiveMissCombine::rows(ordering, true)>();
        return callback.template operator()<AdaptiveMissCombine::rows(ordering, false)>();
    };
    switch (selection.ordering_groups.size())
    {
        case 0:
            /// When every aggregate accepts any row, the first miss supplies its arguments.
            /// Later misses of the same key need no access to that record.
            if (!selection.compares() && !selection.countsRows())
                return callback.template operator()<AdaptiveMissCombine::keys()>();
            return with_ordering.template operator()<AdaptiveMissOrdering::none>();
        case 1:
            return with_ordering.template operator()<AdaptiveMissOrdering::one>();
        default:
            return with_ordering.template operator()<AdaptiveMissOrdering::several>();
    }
}

/// What the two combiners share (see `AdaptiveMissCombiner` and `AdaptiveRunCombiner`): the batch of misses,
/// the ranks of the block's rows in the selection's ordering groups, the rules for the rows of a record of
/// `kind`, the key of the previous miss, and the rows of the misses that started records of their own, for
/// the report of the rows that combined.
///
/// A kernel keeps its combiner in the registers of its loop, so every member of a combiner is inlined, the
/// constructors too: a call that took the combiner's address would keep its fields in memory.
template <typename RecordKey, AdaptiveMissCombine kind, typename KeepKeyBytes>
class AdaptiveCombinerBase
{
public:
    /// Ends the combiner's pass, of `missed_rows` misses: reports the rows that combined into earlier
    /// records. Every missed row combines or starts a record, and counting the starts alone keeps the repeats
    /// free of the count. Inlined: a call that took the combiner's address would keep its fields out of the
    /// registers of the kernel's loop.
    void ALWAYS_INLINE finish(size_t missed_rows) const
    {
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationCombinedRows, missed_rows - started_rows);
    }

protected:
    /// `misses_` is the producer's batch of misses, and `selection` the aggregation's row selection, which a
    /// combiner of row selections requires and the other kinds ignore. A selection with ordering groups ranks
    /// the current block's rows by `ordering_ranks_`, the producer's ranks of the ordering columns (see
    /// `AdaptiveGroupRanks`). A selection that compares arguments compares two rows by `row_arguments_`, the
    /// compared arguments of the current block's rows.
    ALWAYS_INLINE AdaptiveCombinerBase(
        AdaptiveMissBatch & misses_,
        std::span<AdaptiveRowSelectionRanks> ordering_ranks_,
        AdaptiveRowArguments * row_arguments_,
        KeepKeyBytes keep_key_bytes_,
        const AdaptiveRowSelection * selection)
        : misses(misses_)
        , ranks(ordering_ranks_, selection)
        , row_arguments(row_arguments_)
        , selection_counts_rows(selection && selection->countsRows())
        , keep_key_bytes(keep_key_bytes_)
    {
        chassert(!kind.selectsRows() || selection);
        chassert(!kind.compares || row_arguments);
    }

    /// Whether the records count their rows: every count record, and the records of a row selection with a
    /// `count`.
    [[nodiscard]] bool ALWAYS_INLINE countsRows() const
    {
        if constexpr (kind.selectsRows())
            return selection_counts_rows;
        else
            return kind.records == AdaptiveMissRecords::counts;
    }

    /// Whether a row of rank `rank` is better than the record's row, of rank `kept_rank`: by a strictly
    /// larger rank, so the earlier row stays on a tie, as in `argMax`.
    [[nodiscard]] static bool ALWAYS_INLINE isBetterRow(Int64 rank, Int64 kept_rank) { return rank > kept_rank; }

    /// Adds `rows` rows to `multiplicity`, that of a pending record, and returns whether it did. The record
    /// of a row selection takes at most `staged_multiplicity_max` rows (see `stagedMultiplicityTakes`). A
    /// count takes only rows of the current block, whose rows are numbered in 32 bits, so it cannot pass the
    /// `UInt32` maximum, and the writer stores a count of any size (see `Aggregator::appendDelayedRecords`).
    [[nodiscard]] static bool ALWAYS_INLINE addToPendingRows(UInt32 & multiplicity, UInt32 rows)
    {
        if constexpr (kind.selectsRows())
        {
            if (!stagedMultiplicityTakes(multiplicity, rows))
                return false;
        }
        multiplicity += rows;
        return true;
    }

    /// Whether the miss of `key` with `hash` has the key of the previous miss, which `rememberKey` kept. A
    /// fixed-width key determines its hash, so only a string-like key compares the hash first, as a cheap
    /// filter. The caller guarantees that it kept a previous miss.
    [[nodiscard]] bool ALWAYS_INLINE hasPreviousKey(UInt64 hash, const RecordKey & key) const
    {
        if constexpr (adaptive_key_stages_bytes<RecordKey>)
        {
            if (hash != previous_hash)
                return false;
        }
        return key == previous_key;
    }

    void ALWAYS_INLINE rememberKey(UInt64 hash, const RecordKey & key)
    {
        previous_key = key;
        if constexpr (adaptive_key_stages_bytes<RecordKey>)
            previous_hash = hash;
    }

    /// Combines the miss of `row`, which stands for `rows` rows, into `descriptor`, a pending record of a
    /// row selection, by the rules of `AdaptiveRowSelection`, and returns whether it did. The miss must
    /// repeat the record's rows in the compared arguments, which every row of the record has, so its source
    /// row stands for them. A record that counts rows adds the miss's rows to its multiplicity, unless it is
    /// full. Each slot moves to the miss's row when that row is better in the slot's ordering group.
    /// `kept_ranks` are the ranks of the rows of the record's slots, which a move replaces. The caller
    /// guarantees that the row is ranked and its arguments are prepared.
    [[nodiscard]] bool ALWAYS_INLINE combineIntoPending(UInt32 descriptor, UInt32 row, UInt32 rows, Int64 * kept_ranks)
    {
        static_assert(kind.selectsRows());
        if constexpr (kind.compares)
        {
            if (!row_arguments->equal(row, misses.getSourceRows()[descriptor]))
                return false;
        }
        if (countsRows() && !addToPendingRows(misses.multiplicityOf(descriptor), rows))
            return false;
        if constexpr (kind.orders())
        {
            /// Group `g` owns slot `g`, a bit of `moved`.
            UInt32 moved = 0;
            for (size_t group = 0; group < ranks.groups(); ++group)
            {
                const Int64 rank = ranks.of(group, row);
                if (isBetterRow(rank, kept_ranks[group]))
                {
                    moved |= 1U << group;
                    kept_ranks[group] = rank;
                }
            }
            if (moved)
                misses.moveSlots(descriptor, row, moved, ranks.groups());
        }
        return true;
    }

    AdaptiveMissBatch & misses;
    /// The ranks of the current block's rows in the selection's ordering groups, which a combiner ranks as far
    /// as it compares them and then takes: `AdaptiveMissCombiner` with every chunk it prepares, and
    /// `AdaptiveRunCombiner` at its first repeat.
    AdaptiveGroupRanks<kind.ordering> ranks;
    AdaptiveRowArguments * const row_arguments;
    const bool selection_counts_rows;
    const KeepKeyBytes keep_key_bytes;
    /// The rows of the misses that started records of their own.
    size_t started_rows = 0;

private:
    /// The key of the previous miss, and the hash of a string-like key.
    RecordKey previous_key{};
    UInt64 previous_hash = 0;
};

/// Stages the misses of a frozen kernel whose records combine, while the tails are open. A miss combines into
/// the tail of its partition when the tail is a record of its key. Otherwise it becomes a descriptor of the
/// batch, which turns into the partition's tail. A miss of a constant-key block stands for rows of the block.
/// The rules:
///
/// - A key-only miss adds nothing to the tail.
/// - A count miss adds its rows to the tail's count: the descriptor's multiplicity while the tail is pending,
///   the record's count once it is written, while that count keeps its stored width (see
///   `AdaptivePartitionTails::addToCount`).
/// - A row-selection miss combines into a pending tail by the rules of `AdaptiveRowSelection` (see
///   `combineIntoPending`): it must repeat the tail's row in the compared arguments, adds its rows to the
///   tail's multiplicity when the selection counts rows, and moves each slot of the descriptor to its own row
///   when that row is better in the slot's ordering group. A row is better by a strictly larger rank, so the
///   earlier row stays on a tie, as in `argMax`.
/// - A written record keeps no row of the block, so a miss of a selection that compares arguments stages a
///   record of its own. Otherwise a row better in every ordering group rolls the record back, which is its
///   partition's last, and stages a descriptor of its own that carries the record's multiplicity, a row
///   better in no group adds its rows to the record's multiplicity when the selection counts rows, and a row
///   better in only some of several groups stages a record of its own: a written record cannot move one slot.
/// - The record of a row selection that counts rows never stands for more than `staged_multiplicity_max`
///   rows, and the count of a written count record never passes what its stored width holds: a miss that
///   would take either past stages a record of its own, which becomes the tail.
///
/// For example, under `argMax(x, t), count()` the misses A(t=5), A(t=9) of a block stage one descriptor, of
/// A(t=9) with multiplicity 2. A miss A(t=4) of the next block makes the written record count 3, and a miss
/// A(t=12) then replaces the record with a descriptor of A(t=12) with multiplicity 4.
///
/// The driver of the kernel takes the block through the combiner in chunks of rows (see `combineRowMisses`):
/// it prepares the rows of each chunk before it adds their misses (see `prepareRowsUpTo`), hands the lookups
/// of the chunk to the tails (see `takeChunkLookups`), and calls `finish` once, at the end of the combiner's
/// pass.
template <typename RecordKey, AdaptiveMissCombine kind, typename KeepKeyBytes>
class AdaptiveMissCombiner : public AdaptiveCombinerBase<RecordKey, kind, KeepKeyBytes>
{
    using Base = AdaptiveCombinerBase<RecordKey, kind, KeepKeyBytes>;
    using Base::countsRows;
    using Base::isBetterRow;
    using Base::addToPendingRows;
    using Base::combineIntoPending;
    using Base::hasPreviousKey;
    using Base::rememberKey;
    using Base::misses;
    using Base::ranks;
    using Base::row_arguments;
    using Base::keep_key_bytes;
    using Base::started_rows;

public:
    /// Stages the misses into `misses_` through `tails_`, the open tails of the producer's partitions.
    /// `selection` is the aggregation's row selection, which a combiner of row selections requires and the
    /// other kinds ignore, and with it the rows of the current block: `ordering_ranks_`, their ranks in the
    /// selection's ordering columns, and `row_arguments_`, their compared arguments, which a selection that
    /// compares arguments requires. `count_bins_` are the producer's count bins when the aggregation prunes
    /// by the top-K, or null: the rows that grow or leave a written record change its bin. The caller
    /// prepares the rows of the block before it adds their misses (see `prepareRowsUpTo`).
    ALWAYS_INLINE AdaptiveMissCombiner(
        AdaptiveMissBatch & misses_,
        AdaptivePartitionTails<RecordKey> & tails_,
        std::span<AdaptiveRowSelectionRanks> ordering_ranks_,
        AdaptiveRowArguments * row_arguments_,
        AdaptiveTopKBins * count_bins_,
        KeepKeyBytes keep_key_bytes_,
        const AdaptiveRowSelection * selection = nullptr)
        : Base(misses_, ordering_ranks_, row_arguments_, keep_key_bytes_, selection)
        , tails(tails_)
        , layout(tails_.layout())
        , count_bins(count_bins_)
    {
        chassert(tails.isOpen());
    }

    /// Prepares the rows of the block before `end` for the misses that the caller adds next: the combiner
    /// reads the rank of every row that it takes in each ordering group, and compares the rows by their
    /// arguments. Both fill only as far as asked (see `AdaptiveRowSelectionRanks` and
    /// `AdaptiveRowArguments`).
    void ALWAYS_INLINE prepareRowsUpTo(size_t end)
    {
        if constexpr (kind.orders())
        {
            ranks.rankUpTo(end);
            ranks.take();
        }
        if constexpr (kind.compares)
            row_arguments->prepareUpTo(end);
    }

    /// Stages the miss of `key` with `hash`, whose record takes the arguments of `row`. The miss stands for
    /// `rows` rows: one, or rows of a constant-key block. The caller guarantees that a miss of a row
    /// selection that counts rows stands for at most `staged_multiplicity_max` rows.
    ///
    /// Whatever the previous miss did, the tail of its partition is a record of its key afterwards, so a miss
    /// of the same key goes into that tail without a lookup. On data sorted by the key most repeats are
    /// consecutive, and comparing with the previous miss costs less than the lookup. The repeat of a key-only
    /// miss adds nothing, and that of a count miss into a pending tail adds its rows through a pointer to the
    /// descriptor's multiplicity, so either keeps the loop as small as a comparison with the previous key. A
    /// kernel whose key views do not outlive their row keeps no previous key, as it keeps no pending keys.
    void ALWAYS_INLINE add(UInt32 row, UInt64 hash, const RecordKey & key, UInt32 rows = 1)
    {
        chassert(!(kind.selectsRows() && countsRows()) || rows <= staged_multiplicity_max);
        if (repeatsPrevious(hash, key))
        {
            if constexpr (kind.records == AdaptiveMissRecords::counts)
                *previous_count += rows;
            else if constexpr (kind.selectsRows())
            {
                const bool combined = stage(*previous_tail, previous_partition, previous_pending, row, hash, key, rows);
                /// Closed tails combine no repeat when the arguments compare, so there a repeat that combines
                /// is a hit of the tails.
                if constexpr (kind.compares)
                    tail_hits += combined;
            }
            return;
        }
        const size_t partition = layout.partitionOf(hash);
        bool pending = true;
        if (tails.matches(partition, hash, key, !keep_key_bytes))
        {
            if constexpr (kind.records == AdaptiveMissRecords::keys)
                ++tail_hits;
            else
            {
                pending = tails.isPending(partition);
                if (stage(tails.at(partition), partition, pending, row, hash, key, rows))
                    ++tail_hits;
            }
        }
        else
            start(partition, row, hash, key, rows);
        if (!keep_key_bytes)
            remember(partition, pending, hash, key);
    }

    /// Whether a miss that repeats the previous miss in the key and the compared arguments may be left out
    /// (see `addCollapsedRepeats`): the records compare arguments, keep no ordering and count no rows, so
    /// such a miss adds nothing to the record that the previous miss went to.
    [[nodiscard]] bool ALWAYS_INLINE collapsesRepeats() const { return kind.compares && !kind.orders() && !countsRows(); }

    /// Takes `rows` misses that the probe left out because each repeats the previous miss in the key and the
    /// compared arguments (see `collapsesRepeats`). Each would have combined into that miss's record, which
    /// open tails count as a hit (see `takeChunkLookups`).
    void ALWAYS_INLINE addCollapsedRepeats(size_t rows) { tail_hits += rows; }

    /// What the lookups since the last call did, for the tails (see `AdaptivePartitionTails::addLookups`). A
    /// miss of one row that does not repeat the previous miss looks its partition's tail up once: it combines
    /// into a record of its key, a hit, or starts a record of one row. So the hits and the started rows add
    /// up to the lookups, and the kernel's loop needs no counter of lookups, which would cost it a register.
    /// A repeat of the previous miss counts only when it starts a record, which a full record makes it do:
    /// closed tails combine the repeats of the previous miss as well, so they tell nothing about the tails.
    /// Closed tails of a selection that compares arguments combine nothing (see `combineRowMisses`), so there
    /// a repeat of the previous miss also counts when it combines, as a hit. A constant-key block would count
    /// all its rows as lookups, so its probe reports none (see `ConstantKeyMissProbe`). Nothing here calls
    /// out of line: a call between two chunks would keep whatever lives across it out of the registers of the
    /// kernel's loop.
    [[nodiscard]] AdaptiveTailLookups ALWAYS_INLINE takeChunkLookups()
    {
        const size_t lookups = tail_hits + started_rows;
        const AdaptiveTailLookups chunk{.lookups = lookups - reported.lookups, .hits = tail_hits - reported.hits};
        reported = {.lookups = lookups, .hits = tail_hits};
        return chunk;
    }

private:
    using Tails = AdaptivePartitionTails<RecordKey>;
    using Tail = typename Tails::Tail;

    /// Whether the miss of `key` with `hash` repeats the previous miss, which `remember` kept.
    [[nodiscard]] bool ALWAYS_INLINE repeatsPrevious(UInt64 hash, const RecordKey & key) const
    {
        if constexpr (kind.records == AdaptiveMissRecords::keys)
            return has_previous_key && hasPreviousKey(hash, key);
        else if constexpr (kind.records == AdaptiveMissRecords::counts)
            return previous_count && hasPreviousKey(hash, key);
        else
            return previous_tail && hasPreviousKey(hash, key);
    }

    /// Keeps the miss of `key` with `hash`, whose tail is that of `partition`, as the previous miss. A count
    /// kernel keeps only a pending tail's multiplicity: the batch adds no descriptor until the next miss that
    /// is not a repeat, so the pointer stays valid, and a written tail's repeats go through the lookup.
    void ALWAYS_INLINE remember(size_t partition, bool pending, UInt64 hash, const RecordKey & key)
    {
        rememberKey(hash, key);
        if constexpr (kind.records == AdaptiveMissRecords::keys)
            has_previous_key = true;
        else if constexpr (kind.records == AdaptiveMissRecords::counts)
            previous_count = pending ? &misses.multiplicityOf(tails.at(partition).descriptor) : nullptr;
        else
        {
            previous_tail = &tails.at(partition);
            previous_partition = partition;
            previous_pending = pending;
        }
    }

    /// Combines the miss into `tail`, the tail of `partition` and a record of its key, or starts a record of
    /// its own, and returns whether it combined. `pending` tells whether the tail is pending, and becomes
    /// whether the partition's tail is pending afterwards.
    bool ALWAYS_INLINE stage(
        Tail & tail, size_t partition, bool & pending, UInt32 row, UInt64 hash, const RecordKey & key, UInt32 rows)
    {
        if (combine(tail, partition, pending, row, hash, key, rows))
            return true;
        start(partition, row, hash, key, rows);
        pending = true;
        return false;
    }

    /// Combines the miss into `tail`, a record of its key that is pending when `pending`, and returns whether
    /// it did. A replacement of a written record leaves a pending tail, which `pending` then tells.
    bool ALWAYS_INLINE combine(
        Tail & tail, size_t partition, bool & pending, UInt32 row, UInt64 hash, const RecordKey & key, UInt32 rows)
    {
        if constexpr (kind.records == AdaptiveMissRecords::counts)
            return addRows(tail, pending, hash, rows);
        else
        {
            if (pending)
                return combineIntoPending(tail.descriptor, row, rows, tails.ranksOf(partition));
            /// A written record keeps no row of the block to compare with.
            if constexpr (kind.compares)
                return false;
            if constexpr (kind.orders())
            {
                /// A written record cannot move one slot: a row better in every group replaces the record,
                /// and a row better in only some groups stages a record of its own.
                const Int64 * tail_ranks = tails.ranksOf(partition);
                size_t better = 0;
                for (size_t group = 0; group < ranks.groups(); ++group)
                    better += isBetterRow(ranks.of(group, row), tail_ranks[group]);
                if (better == ranks.groups())
                    return replaceWritten(tail, partition, pending, row, hash, key, rows);
                if (better != 0)
                    return false;
            }
            return !countsRows() || addRows(tail, pending, hash, rows);
        }
    }

    /// Replaces `tail`, a written record, by a descriptor of the miss of `row`, a better row of its key,
    /// which carries the record's multiplicity, and returns whether it did. The record is its partition's
    /// last, so the buffer rolls it back. A record that takes no more rows refuses the miss.
    bool ALWAYS_INLINE replaceWritten(
        Tail & tail, size_t partition, bool & pending, UInt32 row, UInt64 hash, const RecordKey & key, UInt32 rows)
    {
        UInt32 multiplicity = 0;
        if (countsRows())
        {
            multiplicity = tails.multiplicity(tail);
            if (!stagedMultiplicityTakes(multiplicity, rows))
                return false;
        }
        misses.addReplaced(tails.rollback(partition));
        /// The rows of the rolled-back record leave the count bins with it, and the descriptor that replaces
        /// it brings them back with its multiplicity when its batch is accounted.
        if (count_bins)
            count_bins->remove(hash, multiplicity);
        addDescriptor(partition, row, hash, key, multiplicity + rows);
        pending = true;
        return true;
    }

    /// Adds `rows` rows to the count or the multiplicity of `tail`, which is pending when `pending`, unless
    /// the record of a row selection takes no more rows (see `stagedMultiplicityTakes`) or they would take
    /// the count of a written count record past its stored width.
    bool ALWAYS_INLINE addRows(Tail & tail, bool pending, UInt64 hash, UInt32 rows)
    {
        if (pending)
            return addToPendingRows(misses.multiplicityOf(tail.descriptor), rows);
        if constexpr (kind.records == AdaptiveMissRecords::counts)
        {
            if (!tails.addToCount(tail, rows))
                return false;
        }
        else
        {
            if (!tails.addToMultiplicity(tail, rows))
                return false;
        }
        /// The rows of a descriptor reach the count bins with its multiplicity when its batch is accounted,
        /// and the rows that grow a written record reach them here.
        if (count_bins)
            count_bins->add(hash, rows);
        return true;
    }

    /// Stages the miss as a record of its own.
    void ALWAYS_INLINE start(size_t partition, UInt32 row, UInt64 hash, const RecordKey & key, UInt32 rows)
    {
        addDescriptor(partition, row, hash, key, rows);
        started_rows += rows;
    }

    void ALWAYS_INLINE addDescriptor(size_t partition, UInt32 row, UInt64 hash, const RecordKey & key, UInt32 rows)
    {
        const auto descriptor = static_cast<UInt32>(misses.size());
        if (countsRows())
            misses.template addCount<RecordKey>(row, hash, key, rows, keep_key_bytes);
        else
            misses.template add<RecordKey>(row, hash, key, keep_key_bytes);
        tails.template setLast<kind.records == AdaptiveMissRecords::keys>(partition, descriptor, hash, key);
        if constexpr (kind.orders())
        {
            Int64 * tail_ranks = tails.ranksOf(partition);
            for (size_t group = 0; group < ranks.groups(); ++group)
                tail_ranks[group] = ranks.of(group, row);
        }
    }

    Tails & tails;
    const AdaptivePartitionLayout layout;
    AdaptiveTopKBins * const count_bins;
    /// The hits of the tails, the misses that combined into a tail (see `takeChunkLookups`), and what
    /// `takeChunkLookups` reported.
    size_t tail_hits = 0;
    AdaptiveTailLookups reported;

    /// A repeat needs just the previous key, the multiplicity of a pending count, or the tail of
    /// a row selection. A kernel whose key views expire after each row keeps none of these.
    bool has_previous_key = false;
    UInt32 * previous_count = nullptr;
    Tail * previous_tail = nullptr;
    size_t previous_partition = 0;
    bool previous_pending = false;
};

/// Stages the misses of a frozen kernel whose records combine while the tails are closed (see
/// `AdaptiveTailsGate`). Every miss is a record of its own, except the repeats of the previous miss, which
/// combine into its record by the rules of `AdaptiveMissCombiner` for a pending tail. That record is the
/// last descriptor of the batch: a kernel that keeps the previous miss stages no batch between two misses.
/// A repeat that the record cannot take stages a record of its own, which the next repeats then combine
/// into.
///
/// The combiner keeps only the previous key and the ranks of the last record's rows, so its loop is as small
/// as that of an aggregation whose records do not combine. A kernel whose key views do not outlive their row
/// keeps no previous key. The batch of a row selection that counts rows carries no multiplicities until a
/// record takes a second row, so that a block without repeats stages as the block of an aggregation whose
/// records do not combine; that of `AdaptiveMissCombiner` carries them from its first record, because open
/// tails are there to combine.
template <typename RecordKey, AdaptiveMissCombine kind, typename KeepKeyBytes>
class AdaptiveRunCombiner : public AdaptiveCombinerBase<RecordKey, kind, KeepKeyBytes>
{
    using Base = AdaptiveCombinerBase<RecordKey, kind, KeepKeyBytes>;
    using Base::countsRows;
    using Base::addToPendingRows;
    using Base::combineIntoPending;
    using Base::hasPreviousKey;
    using Base::rememberKey;
    using Base::misses;
    using Base::ranks;
    using Base::keep_key_bytes;
    using Base::started_rows;

public:
    /// Stages the misses into `misses_`. `selection` is the aggregation's row selection, which a combiner of
    /// row selections requires and the other kinds ignore. A combiner with ordering groups ranks the block's
    /// rows in `ordering_ranks_`, the ranks of the selection's ordering columns, when its repeats compare two
    /// rows (see `AdaptiveRowSelectionRanks`).
    ALWAYS_INLINE AdaptiveRunCombiner(
        AdaptiveMissBatch & misses_,
        std::span<AdaptiveRowSelectionRanks> ordering_ranks_,
        KeepKeyBytes keep_key_bytes_,
        const AdaptiveRowSelection * selection = nullptr)
        : Base(misses_, ordering_ranks_, /*row_arguments_=*/nullptr, keep_key_bytes_, selection)
        , with_multiplicities(kind.records == AdaptiveMissRecords::counts || misses_.hasMultiplicities())
    {
        static_assert(!kind.compares, "Closed tails of a selection that compares arguments combine nothing");
    }

    /// Stages the miss of `key` with `hash`, as `AdaptiveMissCombiner::add` does, with the same guarantee of
    /// the caller about `rows`.
    void ALWAYS_INLINE add(UInt32 row, UInt64 hash, const RecordKey & key, UInt32 rows = 1)
    {
        chassert(!(kind.selectsRows() && countsRows()) || rows <= staged_multiplicity_max);
        if (has_previous && hasPreviousKey(hash, key))
        {
            /// A repeat that the last record cannot take starts a record of the same key here, and not on the
            /// path of the other misses below: what that path keeps in registers would otherwise have to
            /// outlive the calls of this branch.
            if (!combineIntoLast(row, rows))
            {
                misses.template addCount<RecordKey>(row, hash, key, rows, keep_key_bytes);
                started_rows += rows;
                /// The repeat ranked its row (see `combineIntoLast`).
                keepRanksOf(row);
            }
            return;
        }
        if (countsRows() && rows != 1 && !with_multiplicities)
            materializeMultiplicities();
        if (with_multiplicities)
            misses.template addCount<RecordKey>(row, hash, key, rows, keep_key_bytes);
        else
            misses.template add<RecordKey>(row, hash, key, keep_key_bytes);
        started_rows += rows;
        if (!keep_key_bytes)
        {
            rememberKey(hash, key);
            has_previous = true;
            /// A kernel of one group keeps the ranks of a record that starts once the block is ranked: before
            /// the block's first repeat, which ranks it, there are none, and that repeat takes those of the
            /// last record. A kernel of several groups takes them at the record's first repeat instead, so a
            /// record that no repeat follows costs nothing per group (see `combineIntoLast`).
            if constexpr (kind.ordering == AdaptiveMissOrdering::one)
            {
                if (ranks.taken())
                    keepRanksOf(row);
            }
            else if constexpr (kind.ordering == AdaptiveMissOrdering::several)
                last_ranks_taken = false;
        }
    }

private:
    /// Combines the miss, a repeat of the previous one, into the last record of the batch, and returns
    /// whether it did. Only the record of a row selection refuses rows (see `addToPendingRows`), and the
    /// batch then carries multiplicities, so the caller stages the miss with `AdaptiveMissBatch::addCount`.
    [[nodiscard]] bool ALWAYS_INLINE combineIntoLast(UInt32 row, UInt32 rows)
    {
        const auto record = static_cast<UInt32>(misses.size() - 1);
        if (countsRows() && !with_multiplicities)
            materializeMultiplicities();
        if constexpr (kind.selectsRows())
        {
            /// A record holds one row, its source row, until its first repeat.
            if constexpr (kind.ordering == AdaptiveMissOrdering::one)
            {
                /// The first repeat ranks the block's rows and takes the ranks of the last record's row,
                /// which the record's start could not take. A kernel of one group ranks the whole block and
                /// keeps the ranks of every record that starts after it: a flag or a test per row would take a
                /// register of its loop, whose registers are all taken.
                if (!ranks.taken())
                {
                    ranks.rankAll();
                    ranks.take();
                    keepRanksOf(misses.getSourceRows()[record]);
                }
            }
            else if constexpr (kind.ordering == AdaptiveMissOrdering::several)
            {
                /// A repeat ranks the chunk of its row in every column, and the record's first repeat ranks
                /// the chunk of the record's row and takes its ranks. On data whose repeats are rare, the
                /// kernel ranks the chunks of its repeats rather than the block, and takes the ranks of the
                /// records that a repeat follows rather than of every record, whatever the number of groups.
                ranks.rankChunkOf(row);
                if (!last_ranks_taken)
                {
                    const UInt32 record_row = misses.getSourceRows()[record];
                    ranks.rankChunkOf(record_row);
                    /// A repeat ranked a row in every column, so their ranks have their place.
                    if (!ranks.taken())
                        ranks.take();
                    keepRanksOf(record_row);
                }
            }
            if constexpr (kind.orders())
            {
                chassert(std::ranges::all_of(
                    std::views::iota(size_t{0}, ranks.groups()),
                    [&](size_t group) { return last_ranks[group] == ranks.of(group, misses.slotRow(group, record)); }));
            }
            return combineIntoPending(record, row, rows, last_ranks.data());
        }
        else
            return !countsRows() || addToPendingRows(misses.multiplicityOf(record), rows);
    }

    /// Takes the ranks of `row` as those of the last record's rows, every slot of which holds it: a record
    /// that starts, or a record at its first repeat. The caller guarantees that the row is ranked and that the
    /// combiner took the ranks.
    void ALWAYS_INLINE keepRanksOf(UInt32 row)
    {
        if constexpr (kind.orders())
        {
            for (size_t group = 0; group < ranks.groups(); ++group)
                last_ranks[group] = ranks.of(group, row);
            if constexpr (kind.ordering == AdaptiveMissOrdering::several)
                last_ranks_taken = true;
        }
    }

    /// Inlined, like every member: a call that took the combiner's address would keep its fields out of the
    /// registers of the kernel's loop.
    void ALWAYS_INLINE materializeMultiplicities()
    {
        misses.materializeMultiplicities();
        with_multiplicities = true;
    }

    /// Whether the records of the batch carry multiplicities: those of a count always, and those of a row
    /// selection that counts rows once one of them stands for several rows.
    bool with_multiplicities;
    /// Whether the combiner keeps a previous miss (see `AdaptiveCombinerBase::rememberKey`).
    bool has_previous = false;
    /// The ranks of the rows of the last record's slots, one per ordering group, which a repeat compares with
    /// the ranks of its row. Kept here, they stay in the registers of the kernel's loop: read through the
    /// record's slot rows, each repeat would wait for the slot move of the repeat before it. In a kernel of
    /// one group they are valid once the block is ranked, and in a kernel of several groups once
    /// `last_ranks_taken` says so (see `combineIntoLast`).
    std::array<Int64, AdaptiveGroupRanks<kind.ordering>::max_groups> last_ranks{};
    bool last_ranks_taken = false;
};

/// Stages the rows of a block that miss while the tails are closed, outside the frozen kernels (see
/// `Aggregator::tryStageFrozenBlockDirectly`), with the records that an `AdaptiveRunCombiner` stages for
/// them: a run of the previous run's key combines into its record, which counts the run's rows for a count
/// record, and any other run starts a record. Only for key-only and count records of a fixed-width key,
/// which it appends through array ends in registers (see `AdaptiveMissBatch::FixedKeyAppender`). It hashes,
/// with `data`, only the keys of the records that it starts. Every member is inlined, so that the caller's
/// loop keeps the combiner's fields in registers.
template <typename RecordKey, AdaptiveMissCombine kind, typename Data>
class AdaptiveBypassedRunCombiner
{
    static_assert(!kind.selectsRows());
    static constexpr bool with_count = kind.records == AdaptiveMissRecords::counts;

public:
    /// The runs start records only in the room that `reserve` makes.
    ALWAYS_INLINE AdaptiveBypassedRunCombiner(const Data & data_, AdaptiveMissBatch & misses)
        : data(data_)
        , appender(misses)
    {
    }

    /// Makes room for the records of the next `rows` rows.
    void ALWAYS_INLINE reserve(size_t rows) { appender.reserve(rows); }

    /// Takes the `rows` rows from `row` on, all of `key`. The caller guarantees that they follow every row
    /// that the combiner took and that it made room for them.
    void ALWAYS_INLINE add(size_t row, const RecordKey & key, UInt32 rows = 1)
    {
        if (has_previous && key == previous_key)
        {
            if constexpr (with_count)
                appender.lastMultiplicity() += rows;
            return;
        }
        if constexpr (with_count)
            appender.addCount(static_cast<UInt32>(row), data.hash(key), key, rows);
        else
            appender.add(static_cast<UInt32>(row), data.hash(key), key);
        previous_key = key;
        has_previous = true;
        ++started_rows;
    }

    /// Ends the pass over `missed_rows` rows: sets the sizes of the batch's arrays, and reports the rows
    /// that combined into earlier records, as `AdaptiveCombinerBase::finish` does. The first row of a run
    /// starts its record and the others combine into it, as when a kernel takes them one by one.
    void ALWAYS_INLINE finish(size_t missed_rows)
    {
        appender.commit();
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationCombinedRows, missed_rows - started_rows);
    }

private:
    const Data & data;
    AdaptiveMissBatch::FixedKeyAppender<RecordKey, with_count> appender;
    /// The key of the previous run, and whether there is one.
    RecordKey previous_key{};
    bool has_previous = false;
    /// The rows that started records.
    size_t started_rows = 0;
};

/// Stages every miss as a record of its own: for an aggregation whose records carry the arguments of their
/// rows and do not combine, and for the closed tails of a selection that compares arguments (see
/// `combineRowMisses`). Into a batch that carries multiplicities (`with_multiplicities`), which open tails
/// of a selection that counts rows started, each record goes with the multiplicity 1.
template <typename RecordKey, typename KeepKeyBytes, bool with_multiplicities = false>
struct AdaptiveMissStager
{
    AdaptiveMissBatch & misses;
    const KeepKeyBytes keep_key_bytes;

    void ALWAYS_INLINE add(UInt32 row, UInt64 hash, const RecordKey & key)
    {
        if constexpr (with_multiplicities)
            misses.addCount<RecordKey>(row, hash, key, /*multiplicity=*/1, keep_key_bytes);
        else
            misses.add<RecordKey>(row, hash, key, keep_key_bytes);
    }
};

}
