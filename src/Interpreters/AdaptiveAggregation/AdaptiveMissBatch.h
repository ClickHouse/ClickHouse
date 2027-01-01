#pragma once

#include <algorithm>
#include <span>
#include <string_view>

#include <base/defines.h>
#include <base/types.h>
#include <base/unaligned.h>
#include <Common/HashTable/KeysAndPackedString.h>
#include <Common/PODArray.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Interpreters/AdaptiveAggregation/StagedRecords.h>

namespace DB
{

/// A batch of misses that keeps the bytes of its keys (see `AdaptiveMissBatch`) is staged once it holds this
/// many of them, in the middle of the block if need be. The serialized methods serialize row by row when the
/// keys of a block are large, so the kept keys of a whole block could take as much memory as its records.
/// Bounded, they are a small scratch per producer, which the writer reads back from the cache.
constexpr size_t adaptive_miss_batch_max_key_bytes = 256 << 10;

/// What `Aggregator::appendDelayedRecords` staged for a batch, for the accounting of the batch (see
/// `Aggregator::accountStagedBatch`): the bytes of the keys, and the bytes of the whole records as the buffer
/// holds them.
struct AdaptiveStagedBytes
{
    size_t key_bytes = 0;
    size_t record_bytes = 0;
};

/// The misses of a frozen producer's current block, or of a part of it, one descriptor per delayed record in
/// staging order: the routing hash, the source row of the record's arguments, the multiplicity of a record
/// that stands for several rows, and the key. The misses are added in row order. A descriptor stands for the
/// misses of its key that combined into it as the tail of its partition (see `AdaptivePartitionTails`): a
/// count record counts them, and the record of a row selection keeps the row its aggregates need (see
/// `AdaptiveRowSelection`). With an ordering group that is the best of their rows, so its source row moves
/// forward to a later row, and with several groups a record keeps the best row of each, its slots, of which
/// the source row is the first (see `slotRow`). The source rows are therefore distinct, but they ascend only
/// until a source row moves. A batch has a multiplicity for every record or for none: it is filled by `add`
/// while it has none and by `addCount` once it has them, from its first record or from
/// `materializeMultiplicities` on. A string-like key is kept as its size, and the writer reads its bytes from
/// the key state, which holds them for the whole block. When the state does not, as with the serialized
/// methods that serialize row by row, the kernel keeps the bytes as well, one key after another, and once for
/// all the records of a constant key: building the key again would serialize it a second time. The kernel
/// stages such a batch whenever the kept bytes reach `adaptive_miss_batch_max_key_bytes`. A fixed-width key
/// is kept as its value, which the kernel has at hand, while reading it back from the key columns would pack
/// it a second time. A key of fixed-width values and a string is kept as its size, `sizeof(Keys)` plus the
/// size of the string, from which the record format takes the size it stores, and the writer reads both parts
/// from the key state. The arrays are cleared after every staging but keep their capacity.
class AdaptiveMissBatch
{
public:
    /// Adds the miss of `row`, with the bytes of a string-like key if `keep_key_bytes`. The row follows every
    /// row that the batch took.
    template <typename RecordKey, typename Key>
    ALWAYS_INLINE void add(UInt32 row, UInt64 hash, const Key & key, bool keep_key_bytes)
    {
        chassert(source_rows.empty() || source_rows.back() < row);
        chassert(multiplicities.empty());
        source_rows.push_back(row);
        hashes.push_back(hash);
        addKey<RecordKey>(key, keep_key_bytes);
    }

    /// Adds a record of the key of `row` that stands for `multiplicity` rows, a count record or the record of
    /// a row selection that counts rows, with the bytes of a string-like key if `keep_key_bytes`. A
    /// fixed-width key stages no size: the writer substitutes the compile-time constant, so the hot staging
    /// loop skips a dead store per record.
    template <typename RecordKey, typename Key>
    ALWAYS_INLINE void addCount(UInt32 row, UInt64 hash, const Key & key, UInt32 multiplicity, bool keep_key_bytes)
    {
        chassert(source_rows.empty() || source_rows.back() < row);
        chassert(multiplicities.size() == source_rows.size());
        hashes.push_back(hash);
        multiplicities.push_back(multiplicity);
        addKey<RecordKey>(key, keep_key_bytes);
        source_rows.push_back(row);
    }

    /// The multiplicity of record `i` of a batch that has multiplicities, which grows by the rows that
    /// combine into the record. The reference is valid until the next `addCount`.
    ALWAYS_INLINE UInt32 & multiplicityOf(size_t i) { return multiplicities[i]; }

    /// Whether the records of the batch carry multiplicities. The records of a row selection that counts
    /// rows may go without while each stands for one row (see `AdaptiveRunCombiner`), and the writer then
    /// gives each the multiplicity 1.
    [[nodiscard]] bool hasMultiplicities() const { return !multiplicities.empty(); }

    /// Gives the records of the batch, all added by `add`, the multiplicity 1, before the first of them
    /// takes another row.
    void materializeMultiplicities()
    {
        chassert(multiplicities.empty());
        multiplicities.resize_fill(size(), 1);
    }

    /// The row that slot `slot` of record `i` holds, under a row selection with several ordering groups: the
    /// source row for the first slot, and for a further slot the row it moved to, or the record's first row
    /// while it has not moved.
    [[nodiscard]] ALWAYS_INLINE UInt32 slotRow(size_t slot, size_t i) const
    {
        if (slot == 0 || i >= records_with_slot_rows)
            return source_rows[i];
        return slot_rows[slot - 1][i];
    }

    /// The rows that slot `slot` holds for every record of the batch (see `slotRow`), once `fillSlotRows`
    /// filled them.
    [[nodiscard]] const UInt32 * slotRows(size_t slot) const
    {
        if (slot == 0 || records_with_slot_rows == 0)
            return source_rows.data();
        chassert(slot_rows[slot - 1].size() == source_rows.size());
        return slot_rows[slot - 1].data();
    }

    /// Gives the further slots of the records past `recordsWithSlotRows` their source rows, which they hold,
    /// so that `slotRows` covers every record. The writer calls it on the complete batch.
    void fillSlotRows()
    {
        if (records_with_slot_rows == 0)
            return;
        for (auto & rows : slot_rows)
            rows.insert(source_rows.begin() + rows.size(), source_rows.end());
    }

    /// Moves the slots of record `i` that `moved` has a bit for to `row`, a better row of its key in their
    /// ordering groups, under a row selection of `slots` slots (see `AdaptiveRowSelection`). The row is the
    /// kernel's current one, so it follows every row that the batch took. The first slot holds the source
    /// row, so the record of a selection with one slot keeps no other rows.
    ALWAYS_INLINE void moveSlots(size_t i, UInt32 row, UInt32 moved, size_t slots)
    {
        if (slots == 1)
        {
            chassert(moved == 1U);
            setSourceRow(i, row);
            return;
        }
        /// The records up to `i` keep the rows of their further slots from now on, before the first slot
        /// moves. Those that kept none moved no slot, so each of their further slots holds the source row.
        if (records_with_slot_rows <= i)
        {
            if (slot_rows.size() < slots - 1)
                slot_rows.resize(slots - 1);
            for (auto & rows : slot_rows)
                rows.insert(source_rows.begin() + records_with_slot_rows, source_rows.begin() + i + 1);
            records_with_slot_rows = i + 1;
        }
        if (moved & 1U)
            setSourceRow(i, row);
        for (size_t slot = 1; slot < slots; ++slot)
        {
            if ((moved >> slot) & 1U)
            {
                chassert(row > slot_rows[slot - 1][i]);
                slot_rows[slot - 1][i] = row;
            }
        }
    }

    /// The number of leading records that keep the rows of their further slots. The first move of a slot of a
    /// record makes the record and every record before it keep them, so the later records moved no slot and
    /// each of their slots holds the source row.
    [[nodiscard]] size_t recordsWithSlotRows() const { return records_with_slot_rows; }

    /// Notes that a record of the batch replaces a record of an earlier batch, of `staged` bytes, which a
    /// better row of its key rolled back (see `AdaptivePartitionTails::rollback`). The accounting counts the
    /// staged records net of them.
    ALWAYS_INLINE void addReplaced(const AdaptiveStagedBytes & staged)
    {
        ++replaced_records;
        replaced.key_bytes += staged.key_bytes;
        replaced.record_bytes += staged.record_bytes;
    }
    [[nodiscard]] size_t replacedRecords() const { return replaced_records; }
    [[nodiscard]] const AdaptiveStagedBytes & replacedBytes() const { return replaced; }

    /// Marks the block's keys as constant, before the misses are added: their columns hold a single row, from
    /// which every key is read, while the arguments of each record stay at its source row. The records then
    /// share the kept bytes of the key.
    void setKeysConst()
    {
        chassert(empty());
        keys_are_const = true;
    }
    [[nodiscard]] bool keysAreConst() const { return keys_are_const; }

    [[nodiscard]] size_t size() const { return hashes.size(); }
    [[nodiscard]] bool empty() const { return hashes.empty(); }

    /// The descriptors, read-only, for the writer and the accounting of the batch. The keys are the sizes of
    /// string-like keys with the bytes the kernel kept, one key after another, or the raw bytes of one
    /// fixed-width key per record.
    [[nodiscard]] const PaddedPODArray<UInt32> & getSourceRows() const { return source_rows; }
    [[nodiscard]] const PaddedPODArray<UInt64> & getHashes() const { return hashes; }
    [[nodiscard]] const PaddedPODArray<UInt64> & getKeySizes() const { return key_sizes; }
    [[nodiscard]] const PaddedPODArray<char> & getKeys() const { return keys; }
    [[nodiscard]] const PaddedPODArray<UInt32> & getMultiplicities() const { return multiplicities; }

    /// The writer records one position per retained descriptor. Open partition tails and the shared
    /// combiner need these positions in different batches, so they can reuse the same array.
    [[nodiscard]] std::span<char *> prepareRecordPositions()
    {
        positions.resize(size());
        return {positions.data(), size()};
    }

    /// Relearning, thawing and the shared combiner sample one key in this many by routing hash,
    /// so every occurrence of a key enters the same sample.
    static constexpr size_t key_sample_rate = 1 << 8;
    static constexpr bool isSampledHash(UInt64 hash) { return (hash & (key_sample_rate - 1)) == 0; }

    /// Visits the sampled records in staging order. About one hash in 256 qualifies, so test eight
    /// at a time and pay for the individual checks only in blocks that contain a sampled hash.
    template <typename F>
    void forEachSampledRecord(F && visit) const
    {
        const auto * data = hashes.data();
        const size_t total = size();
        const auto sample = [&](size_t i)
        {
            if (isSampledHash(data[i]))
                visit(i, data[i]);
        };

        constexpr size_t block_size = 8;
        size_t i = 0;
        for (; i + block_size <= total; i += block_size)
        {
            bool sampled = false;
            for (size_t j = i; j < i + block_size; ++j)
                sampled |= isSampledHash(data[j]);
            if (sampled)
                for (size_t j = i; j < i + block_size; ++j)
                    sample(j);
        }
        for (; i < total; ++i)
            sample(i);
    }

    /// Compacts a batch of fixed-width keys in staging order after `fillSlotRows`. A retained record
    /// keeps the source rows of all its ordering groups, even when they chose different rows.
    void keepFixed(size_t from, size_t to, size_t width)
    {
        if (from == to)
            return;
        chassert(to < from);
        hashes[to] = hashes[from];
        source_rows[to] = source_rows[from];
        if (!multiplicities.empty())
            multiplicities[to] = multiplicities[from];
        if (records_with_slot_rows)
            for (auto & rows : slot_rows)
                rows[to] = rows[from];
        memcpy(keys.data() + to * width, keys.data() + from * width, width);
    }

    void truncateFixed(size_t records, size_t width)
    {
        hashes.resize_assume_reserved(records);
        source_rows.resize_assume_reserved(records);
        keys.resize_assume_reserved(records * width);
        if (!multiplicities.empty())
            multiplicities.resize_assume_reserved(records);
        if (records_with_slot_rows)
        {
            for (auto & rows : slot_rows)
                rows.resize_assume_reserved(records);
            records_with_slot_rows = records;
        }
    }

    void clear()
    {
        source_rows.clear();
        for (auto & rows : slot_rows)
            rows.clear();
        records_with_slot_rows = 0;
        hashes.clear();
        key_sizes.clear();
        keys.clear();
        multiplicities.clear();
        keys_are_const = false;
        replaced_records = 0;
        replaced = {};
    }

    /// Appends misses of a fixed-width key as the batch's `add` would, or its `addCount` with multiplicities,
    /// through array ends that the caller's loop keeps in registers. The batch's `add` and `addCount` store
    /// every end back after each miss, and the key's bytes, stored as `char`, may alias the ends, so the next
    /// miss loads them all again. Its appends check nothing: the caller makes room for them with `reserve`.
    /// The caller guarantees that nothing else touches the batch until `commit` sets the sizes of the arrays.
    /// Every member is inlined: a call that took the appender's address would keep its ends in memory, where
    /// the stores of the keys' bytes may alias them.
    template <typename RecordKey, bool with_multiplicities>
    class FixedKeyAppender
    {
    public:
        explicit ALWAYS_INLINE FixedKeyAppender(AdaptiveMissBatch & batch_)
            : batch(batch_)
        {
            static_assert(!adaptive_key_stages_bytes<RecordKey>);
            const size_t records = batch.source_rows.size();
            chassert(batch.hashes.size() == records && batch.keys.size() == records * sizeof(RecordKey));
            chassert(with_multiplicities ? batch.multiplicities.size() == records : batch.multiplicities.empty());
            setEnds(records);
        }

        /// Makes room for `max_records` records after those appended so far. The arrays are sized to the room, so
        /// that the appends write within their sizes (ASan reports writes past the size of a `PODArray`), and
        /// `commit` shrinks them to the records appended.
        void ALWAYS_INLINE reserve(size_t max_records)
        {
            commit();
            const size_t records = batch.source_rows.size();
            const size_t room = records + max_records;
            batch.source_rows.reserve(room);
            batch.hashes.reserve(room);
            batch.keys.reserve(room * sizeof(RecordKey));
            if constexpr (with_multiplicities)
                batch.multiplicities.reserve(room);
            batch.source_rows.resize_assume_reserved(room);
            batch.hashes.resize_assume_reserved(room);
            batch.keys.resize_assume_reserved(room * sizeof(RecordKey));
            if constexpr (with_multiplicities)
                batch.multiplicities.resize_assume_reserved(room);
            setEnds(records);
        }

        void ALWAYS_INLINE add(UInt32 row, UInt64 hash, const RecordKey & key)
            requires(!with_multiplicities)
        {
            addDescriptor(row, hash, key);
        }

        void ALWAYS_INLINE addCount(UInt32 row, UInt64 hash, const RecordKey & key, UInt32 multiplicity)
            requires with_multiplicities
        {
            addDescriptor(row, hash, key);
            *multiplicities_end = multiplicity;
            ++multiplicities_end;
        }

        /// The multiplicity of the batch's last record. The caller guarantees that the batch has a record.
        UInt32 & ALWAYS_INLINE lastMultiplicity()
            requires with_multiplicities
        {
            return multiplicities_end[-1];
        }

        void ALWAYS_INLINE commit()
        {
            const size_t records = rows_end - batch.source_rows.data();
            batch.source_rows.resize_assume_reserved(records);
            batch.hashes.resize_assume_reserved(records);
            batch.keys.resize_assume_reserved(records * sizeof(RecordKey));
            if constexpr (with_multiplicities)
                batch.multiplicities.resize_assume_reserved(records);
        }

    private:
        void ALWAYS_INLINE setEnds(size_t records)
        {
            rows_end = batch.source_rows.data() + records;
            hashes_end = batch.hashes.data() + records;
            keys_end = batch.keys.data() + records * sizeof(RecordKey);
            if constexpr (with_multiplicities)
                multiplicities_end = batch.multiplicities.data() + records;
        }

        void ALWAYS_INLINE addDescriptor(UInt32 row, UInt64 hash, const RecordKey & key)
        {
            *rows_end = row;
            ++rows_end;
            *hashes_end = hash;
            ++hashes_end;
            unalignedStore<RecordKey>(keys_end, key);
            keys_end += sizeof(RecordKey);
        }

        AdaptiveMissBatch & batch;
        UInt32 * rows_end = nullptr;
        UInt64 * hashes_end = nullptr;
        char * keys_end = nullptr;
        [[maybe_unused]] UInt32 * multiplicities_end = nullptr;
    };

private:
    /// Moves the first slot of record `i`, its source row, to `row`, which follows every row that the batch
    /// took.
    ALWAYS_INLINE void setSourceRow(size_t i, UInt32 row)
    {
        chassert(row > source_rows[i]);
        source_rows[i] = row;
    }

    template <typename RecordKey, typename Key>
    ALWAYS_INLINE void addKey(const Key & key, bool keep_key_bytes)
    {
        if constexpr (is_keys_and_packed_string<RecordKey>)
        {
            /// The state reads the packed values and the string in place, so the batch keeps only the size of
            /// the key, which the record format turns into the size it stores (see
            /// `StagedKeysAndPackedStringKey`).
            key_sizes.push_back(sizeof(key.keys) + static_cast<std::string_view>(key.str).size());
        }
        else if constexpr (adaptive_key_stages_bytes<RecordKey>)
        {
            const auto bytes = static_cast<std::string_view>(key);
            /// The records of a constant key share the bytes kept for the first of them.
            if (keep_key_bytes && (!keys_are_const || key_sizes.empty()))
                keys.insert(bytes.data(), bytes.data() + bytes.size());
            key_sizes.push_back(bytes.size());
        }
        else
        {
            const RecordKey staged = key;
            const char * bytes = reinterpret_cast<const char *>(&staged);
            keys.insert(bytes, bytes + sizeof(staged));
        }
    }

    PaddedPODArray<UInt32> source_rows;
    /// The rows of the further slots of the records before `records_with_slot_rows`, or of every record once
    /// `fillSlotRows` ran, one array per slot (see `slotRow`). The arrays grow together, so they all have
    /// one size.
    VectorWithMemoryTracking<PaddedPODArray<UInt32>> slot_rows;
    size_t records_with_slot_rows = 0;
    PaddedPODArray<UInt64> hashes;
    PaddedPODArray<UInt64> key_sizes;
    PaddedPODArray<char> keys;
    PaddedPODArray<UInt32> multiplicities;
    PaddedPODArray<char *> positions;
    bool keys_are_const = false;
    size_t replaced_records = 0;
    AdaptiveStagedBytes replaced;
};

}
