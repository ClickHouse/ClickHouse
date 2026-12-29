#pragma once

#include <algorithm>
#include <memory>

#include <base/defines.h>
#include <base/types.h>
#include <Common/PODArray.h>
#include <Common/PartitionedRecordBuffer.h>
#include <Common/ProfileEvents.h>
#include <Interpreters/AdaptiveAggregation/AdaptiveMissBatch.h>
#include <Interpreters/AdaptiveAggregation/AdaptivePartitionLayout.h>
#include <Interpreters/AdaptiveAggregation/Combining/AdaptiveTailsGate.h>
#include <Interpreters/AdaptiveAggregation/StagedRecords.h>

namespace ProfileEvents
{
    extern const Event AdaptiveAggregationTailClosures;
}

namespace DB
{

/// The tails of a frozen producer's partitions, which the producer holds through this base because their
/// entries are typed by the record key of the aggregation (see `AdaptivePartitionTails`).
class IAdaptivePartitionTails
{
public:
    explicit IAdaptivePartitionTails(const AdaptivePartitionLayout & layout) : gate(layout) {}
    virtual ~IAdaptivePartitionTails() = default;

    /// A hot partition can fall outside the sample of watched partitions. Give closed tails
    /// another try before the producer decides whether to start a new table.
    void retryCombining() { gate.reopen(); }

protected:
    AdaptiveTailsGate gate;
};

/// The tail of a partition is the last record that a frozen producer staged into it. A miss whose key equals
/// the key of its partition's tail can combine into the tail instead of staging a record of its own, by the
/// rules of the aggregation's records (see `AdaptiveMissCombiner`). The tails outlive blocks, so a row can
/// combine whenever no other key of its partition was staged since its key's last record, wherever the block
/// boundaries fall. For example, the
/// misses A, B, A stage three records when A and B share a partition, and two when they do not, because the
/// second A then combines into the first.
///
/// A tail is pending while its record is still a descriptor of the producer's batch of misses, and written
/// once the writer appended the record (see `Aggregator::appendDelayedRecords`), which then reports where it
/// put the records of the batch (see `recordsWritten`). Only the writer appends, in the order of the batch,
/// so a pending tail is its partition's last descriptor of the batch, and a written tail is its partition's
/// last record, which only it may roll back (see `rollback`). Every staging writes the whole batch, so no
/// pending tail outlives the block of its descriptor.
///
/// A tail keeps its key as the kernel probes it: a fixed-width key by value, and a string-like key as a view
/// into the block while pending and into its record once written. The tails belong to one frozen phase and
/// one fill of the producer's records: the producer drops them when it freezes, when it spills its records
/// and when it hands them over.
///
/// The misses look the tails up only while that pays, as the gate of the tails decides (see
/// `AdaptiveTailsGate`): the tails are open or closed. Tails that close empty themselves, because the
/// records staged past them are no tails (see `addLookups`).
///
/// While the tails are open, every miss of a kernel whose records combine looks its partition's tail up,
/// while the probes of the frozen table keep evicting the cache. The hashes and the states of the tails are
/// therefore kept apart from the rest, so the lookup of a miss that matches no tail reads an array of 8
/// bytes per partition, 8 KiB for 1024 partitions, which stays in the cache. The rest of a tail is read only
/// when the hashes match. The ranks of the tails' rows are kept apart too, in an array sized by the ordering
/// groups of the row selection, so the tails of an aggregation without them keep none (see `ranksOf`).
template <typename RecordKey>
class AdaptivePartitionTails final : public IAdaptivePartitionTails
{
public:
    /// What a tail holds besides its hash and its state.
    struct Tail
    {
        RecordKey key{};
        union
        {
            /// The descriptor of a pending tail in the batch.
            UInt32 descriptor;
            /// Where the record of a written tail keeps the number of rows it stands for, or null for a
            /// record without one: the start of a count record, whose format grows its count (see
            /// `addToCount`), or the multiplicity of the record of a row selection that counts rows (see
            /// `StagedRecordMultiplicity`).
            char * counter = nullptr;
        };
        /// The size of the record of a written tail and of the key it stores, which its rollback gives back
        /// to the buffer and to the accounting of the staged bytes (see `rollback`).
        UInt32 record_bytes = 0;
        UInt32 key_bytes = 0;
    };

    /// `partitions_` are the producer's partitions, of `layout_`, which hold the records of the written
    /// tails. The caller guarantees that the tails go before the records are spilled or handed over.
    /// `compared_arguments_` are the compared arguments of the block's rows when a miss combines only into a
    /// record whose rows it repeats in them (see `AdaptiveMissCombine::compares`), or null. The watch of
    /// closed tails then counts a record as a repeat only when its arguments repeat too (see
    /// `AdaptiveRecordRepeats`). The caller guarantees that they outlive the tails. `ordering_groups_` is the
    /// number of ordering groups of the row selection, 0 without one.
    AdaptivePartitionTails(
        const AdaptivePartitionLayout & layout_,
        PartitionedRecordBuffer & partitions_,
        AdaptiveRowArguments * compared_arguments_,
        size_t ordering_groups_)
        : IAdaptivePartitionTails(layout_)
        , partition_layout(layout_)
        , partitions(partitions_)
        , compared_arguments(compared_arguments_)
        , num_partitions(layout_.numPartitions())
        , ordering_groups(ordering_groups_)
        , hashes(std::make_unique<UInt64[]>(num_partitions))
        , states(std::make_unique<State[]>(num_partitions))
        , tails(std::make_unique<Tail[]>(num_partitions))
        , ranks(ordering_groups ? std::make_unique<Int64[]>(num_partitions * ordering_groups) : nullptr)
    {
    }

    [[nodiscard]] const AdaptivePartitionLayout & layout() const { return partition_layout; }

    /// Whether the misses look the tails up.
    [[nodiscard]] bool isOpen() const { return gate.isOpen(); }

    /// Whether the misses of the next block look the tails up: what `startBlock` will return (see
    /// `AdaptiveTailsGate::isOpenForNextBlock`).
    [[nodiscard]] bool isOpenForNextBlock() const { return gate.isOpenForNextBlock(); }

    /// Starts a block, and returns whether its misses look the tails up (see
    /// `AdaptiveTailsGate::startBlock`).
    bool startBlock() { return gate.startBlock(); }

    /// Takes the lookups of a chunk of misses through open tails, and returns whether the tails stay open
    /// (see `AdaptiveTailsGate::addLookups`). Tails that close are emptied.
    bool addLookups(AdaptiveTailLookups chunk)
    {
        if (gate.addLookups(chunk))
            return true;
        std::fill_n(states.get(), num_partitions, State::empty);
        ProfileEvents::increment(ProfileEvents::AdaptiveAggregationTailClosures);
        return false;
    }

    /// Counts `missed_rows` misses staged while the tails are closed toward their next try (see
    /// `AdaptiveTailsGate::addClosedMisses`).
    void addClosedMisses(size_t missed_rows) { gate.addClosedMisses(missed_rows); }

    /// The tail of the partition when it is a record of `key` with `hash`, or null. The key of a pending tail
    /// is compared only when `pending_keys_comparable`: a kernel whose key views do not outlive their row
    /// keeps no pending keys.
    Tail * ALWAYS_INLINE find(size_t partition, UInt64 hash, const RecordKey & key, bool pending_keys_comparable)
    {
        if (hashes[partition] != hash)
            return nullptr;
        const State state = states[partition];
        if (state == State::empty || (state == State::pending && !pending_keys_comparable))
            return nullptr;
        Tail & tail = tails[partition];
        return tail.key == key ? &tail : nullptr;
    }

    [[nodiscard]] bool ALWAYS_INLINE isPending(size_t partition) const { return states[partition] == State::pending; }

    /// Adds `rows` to the count of `tail`, a written count record, while the count keeps its stored width,
    /// and returns whether it did.
    [[nodiscard]] bool ALWAYS_INLINE addToCount(const Tail & tail, UInt32 rows) const
    {
        return add_to_count(tail.counter, rows);
    }

    /// The rows that `tail`, a written record of a row selection that counts rows, stands for.
    [[nodiscard]] UInt32 ALWAYS_INLINE multiplicity(const Tail & tail) const { return readStagedMultiplicity(tail.counter); }

    /// Adds `rows` to the multiplicity of `tail`, a written record of a row selection that counts rows,
    /// unless the record takes no more rows (see `stagedMultiplicityTakes`), and returns whether it did.
    [[nodiscard]] bool ALWAYS_INLINE addToMultiplicity(const Tail & tail, UInt32 rows) const
    {
        return addToStagedMultiplicity(tail.counter, rows);
    }

    /// Rolls back the record of the partition's written tail, the partition's last record (see
    /// `PartitionedRecordBuffer::rollback`), and empties the tail. Returns the bytes of the record and of its
    /// key, which the accounting of the staged bytes takes back.
    AdaptiveStagedBytes ALWAYS_INLINE rollback(size_t partition)
    {
        chassert(states[partition] == State::written);
        const Tail & tail = tails[partition];
        partitions.rollback(partition, tail.record_bytes);
        states[partition] = State::empty;
        return {.key_bytes = tail.key_bytes, .record_bytes = tail.record_bytes};
    }

    /// The tail of the partition. The caller guarantees that it holds a record.
    Tail & ALWAYS_INLINE at(size_t partition) { return tails[partition]; }

    /// The ranks of the rows of the slots of the record of the partition's tail, one per ordering group of
    /// the row selection, as the group reads them (see `AdaptiveGroupRanks::of`). The combiner sets them when
    /// the tail starts and updates them when a slot moves.
    [[nodiscard]] Int64 * ALWAYS_INLINE ranksOf(size_t partition) { return ranks.get() + partition * ordering_groups; }

    /// Makes descriptor `descriptor` of the batch, a record of `key` with `hash`, the pending tail of the
    /// partition. The caller sets its ranks (see `ranksOf`).
    void ALWAYS_INLINE setPending(size_t partition, UInt32 descriptor, UInt64 hash, const RecordKey & key)
    {
        hashes[partition] = hash;
        states[partition] = State::pending;
        Tail & tail = tails[partition];
        tail.key = key;
        tail.descriptor = descriptor;
    }

    /// Starts the writing of `batch`, whose records the writer appends in staging order. Open tails follow
    /// their records: the result is where the writer puts the positions of the batch's records, which
    /// `recordsWritten` then reads. Closed tails hold no record, so they follow none: the gate watches the
    /// batch instead (see `AdaptiveTailsGate::watchClosedBatch`), and the result is null.
    [[nodiscard]] char ** startBatch(const AdaptiveMissBatch & batch)
    {
        if (!gate.isOpen())
        {
            const AdaptiveRecordRepeats record_repeats{.source_rows = batch.getSourceRows().data(), .row_arguments = compared_arguments};
            gate.watchClosedBatch(batch.getHashes().data(), batch.size(), record_repeats);
            return nullptr;
        }
        positions.resize(batch.size());
        return positions.data();
    }

    /// Turns every pending tail into the record that the writer appended for its descriptor in `format`, at
    /// the position it put where `startBatch` told it. A count record keeps its rows in its count, which the
    /// format grows (see `addToCount`), and the record of a row selection that counts rows in its
    /// multiplicity (see `StagedRecordMultiplicity`). The states take a byte per partition, so a pass over
    /// all of them costs less than keeping a list of the pending ones in the kernel.
    template <typename Format>
    void recordsWritten(const Format & format)
    {
        if constexpr (Format::with_count)
            add_to_count = &Format::addToCount;
        for (size_t partition = 0; partition < num_partitions; ++partition)
        {
            if (states[partition] != State::pending)
                continue;
            Tail & tail = tails[partition];
            chassert(tail.descriptor < positions.size());
            char * record = positions[tail.descriptor];
            if constexpr (adaptive_key_stages_bytes<RecordKey>)
                tail.key = format.readKey(record, hashes[partition]);
            tail.counter = nullptr;
            if constexpr (Format::with_count)
                tail.counter = record;
            else if constexpr (Format::with_arguments)
            {
                if constexpr (Format::with_multiplicity)
                    tail.counter = format.multiplicityPosition(record);
            }
            tail.record_bytes = static_cast<UInt32>(format.bytes(record));
            tail.key_bytes = static_cast<UInt32>(format.key(record).second);
            states[partition] = State::written;
        }
    }

private:
    enum class State : UInt8
    {
        empty,
        pending,
        written,
    };

    const AdaptivePartitionLayout partition_layout;
    PartitionedRecordBuffer & partitions;
    AdaptiveRowArguments * const compared_arguments;
    const size_t num_partitions;
    const size_t ordering_groups;
    /// Arrays rather than vectors: hardened libc++ checks the bounds of every `std::vector` index, which
    /// every miss of the kernel would pay several times. The states start empty. `ranks` holds
    /// `ordering_groups` ranks per partition (see `ranksOf`).
    std::unique_ptr<UInt64[]> hashes;
    std::unique_ptr<State[]> states;
    std::unique_ptr<Tail[]> tails;
    std::unique_ptr<Int64[]> ranks;
    PaddedPODArray<char *> positions;
    /// The `addToCount` of the format of count records, which `recordsWritten` takes from the format.
    bool (*add_to_count)(char * record, UInt32 rows) = nullptr;
};

}
