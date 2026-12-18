#pragma once

#include <atomic>
#include <cstring>
#include <memory>
#include <mutex>
#include <string_view>
#include <type_traits>
#include <vector>

#include <Common/StringWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>

#include <base/defines.h>
#include <base/PackedStringRef.h>
#include <AggregateFunctions/IAggregateFunction_fwd.h>
#include <Common/Arena.h>
#include <Common/HashTable/HashTableKeyHolder.h>
#include <Common/assert_cast.h>
#include <Core/CompareHelper.h>
#include <Core/TypeId.h>

#include <Columns/ColumnTuple.h>
#include <Columns/ColumnVector.h>
#include <Columns/IColumn.h>

namespace DB
{

class ITopKThresholdTracker;
using TopKThresholdTrackerPtr = std::shared_ptr<ITopKThresholdTracker>;
struct TopKRejectedKeyCache;
class ColumnLowCardinality;
class ColumnString;

/** The tightest skip boundary any aggregation thread has published, shared by all
  * per-thread top-K sets of one `Aggregator`. A set at capacity K with boundary B proves
  * K distinct groups strictly better than any key worse than B - globally, not just for
  * the publishing thread - so every thread may skip against it (the same argument that
  * makes per-replica skipping sound). Publications only ever tighten the boundary.
  *
  * Publish and refresh both happen at most twice per block per thread, at its start and
  * end (a trim only marks the local boundary as pending), so a mutex around the key plus
  * a version counter for the cheap no-change check is enough. Deferring the publications to the block boundary
  * caps the sharing overhead when the local boundaries tighten on every trim while the
  * shared one never produces a skip - e.g. a DESC ranking over data that ascends in step
  * across all threads - at the cost of at most one block of staleness.
  */
struct SharedTopKBoundary
{
    std::mutex mutex;
    std::atomic<UInt64> version{0};
    MutableColumnPtr key;   /// single row, same structure as the tracking column; null until the first publication
};

/** The part of `TopKAggregationHeap` that does not depend on the hash-table key type.
  *
  * Everything here concerns the tracked key *values* - a column and the ranking over
  * it - and none of it varies with the `Key` the hash table is indexed by, so it is
  * compiled once in `TopKAggregationHeap.cpp` rather than once per aggregation method.
  * `AggregationMethod.h` embeds a heap in every method, and the ranking machinery
  * instantiates a comparator, an `nth_element` and a `partition` for each of the eleven
  * numeric heap column types, so leaving the algorithms in the header multiplied them by
  * the number of methods and dominated the cost of `Aggregator.cpp`.
  *
  * The per-row skip test stays inline: it is the innermost check of the aggregation loop,
  * and being key-independent it is instantiated once per translation unit instead of once
  * per method.
  */
struct TopKAggregationHeapBase
{
    MutableColumnPtr heap_column;           /// the tracked key values, one row per key (`ColumnTuple` for composite); null while not running
    bool is_composite = false;              /// `heap_column` is a `ColumnTuple`
    bool is_prefix_mode = false;            /// ranks only a key prefix, which identifies many groups: skip-only, the caller must not erase
    bool frozen = false;                    /// abandoned at runtime; aggregation proceeds as if the optimization were off
    std::vector<AggregateDataPtr> free_states;  /// state slots of pruned groups, reused by later inserts (arena memory is never returned)

    TopKAggregationHeapBase();
    ~TopKAggregationHeapBase();
    TopKAggregationHeapBase(const TopKAggregationHeapBase &) = delete;
    TopKAggregationHeapBase & operator=(const TopKAggregationHeapBase &) = delete;
    TopKAggregationHeapBase(TopKAggregationHeapBase &&) noexcept;
    TopKAggregationHeapBase & operator=(TopKAggregationHeapBase &&) noexcept;

    [[nodiscard]] size_t size() const { return heap_indices.size(); }

    /// Runs once per processed block; also the moment the boundary is published to the
    /// threshold tracker (see `publishBoundary`), so that the publication costs nothing per row.
    void recordRows(UInt64 observed, UInt64 skipped)
    {
        observed_rows += observed;
        skipped_rows += skipped;
        if (boundary_changed)
            publishBoundary();
        if (rejected_keys) [[unlikely]]
            advanceRejectedKeys(observed);
    }

    [[nodiscard]] bool everRejected() const { return skipped_rows > 0 || evicted_keys > 0; }

    [[nodiscard]] bool needsTrim() const { return heap_indices.size() > next_trim_size; }

    [[nodiscard]] bool shouldFreeze() const;

    /// Whether the next block certainly runs with the heap frozen. Unlike `shouldFreeze`, this
    /// accounts for the `exchangeSharedBoundary` call that precedes the freeze check, which may
    /// restart the profitability window once and so keep the heap active.
    [[nodiscard]] bool willBeInactive() const
    {
        if (frozen)
            return true;
        if (!shouldFreeze())
            return false;
        return tie_overflow || !shared_boundary || window_restarted_for_shared;
    }

    /// A skip boundary exists once the local set has filled to K, or earlier if another
    /// thread has published a shared boundary this thread can borrow.
    [[nodiscard]] bool hasBoundary() const { return boundary_is_shared || boundary_row != invalid_row; }

    /// Publishes the local boundary if a trim tightened it since the last exchange, and
    /// re-reads the shared one if another thread has tightened it; one atomic load when
    /// nothing changed on either side. Called before and after each block: before, so the
    /// freeze check and the skipping see the latest shared boundary; after, so the
    /// tightenings of a thread's last block still reach the threads that keep running.
    void exchangeSharedBoundary();

    /// Starts a batch of rows: keeps its ranked key columns (the first ones of `key_columns`) for `shouldSkip` and
    /// `push`, and marks the rows that rank below the boundary, so they cannot reach the result. Returns a byte per
    /// row, indexed by row; without a boundary no row is marked.
    const UInt8 * startBatch(const ColumnRawPtrs & key_columns, size_t begin, size_t end);

    /// Whether the row cannot reach the result. The boundary only tightens, so a row marked by `startBatch` stays
    /// skippable; the rows it kept are compared again only once the boundary has moved since then.
    [[nodiscard]] ALWAYS_INLINE bool shouldSkip(const UInt8 * bitmap, size_t row)
    {
        if (bitmap[row])
            return true;
        return skip_bitmap_stale && hasBoundary() && recheckRow(row);
    }

    /// `startBatch` for a loop that visits every dictionary position of a single collated `LowCardinality(String)` key once,
    /// at its first row. Returns a byte per dictionary entry, set when the boundary rejects the entry, or null when the
    /// heap does not decide this batch by entry; then the loop uses `startBatch`.
    const UInt8 * startBatchByEntry(const ColumnRawPtrs & key_columns, size_t begin, size_t end);

    /// `shouldSkip` for a batch started by `startBatchByEntry`, for the first row of a dictionary entry.
    [[nodiscard]] ALWAYS_INLINE bool shouldSkipEntry(const UInt8 * entries, size_t entry, size_t row)
    {
        if (entries[entry])
            return true;
        return skip_bitmap_stale && hasBoundary() && recheckRow(row);
    }

protected:
    static constexpr size_t invalid_row = static_cast<size_t>(-1);

    /// The tracked set.
    std::vector<size_t> heap_indices;       /// row indices into `heap_column`, in no particular order
    size_t boundary_row = invalid_row;      /// `heap_column` row of the worst kept key, i.e. the local skip boundary; fixed between trims
    bool boundary_changed = false;          /// the boundary moved since `publishBoundary` last ran
    TopKThresholdTrackerPtr threshold_tracker;  /// shared with the reading step of the plan, which filters and skips granules by the published boundary; may be null
    std::unique_ptr<Arena> key_arena;       /// owned bytes of pointer-bearing keys (`emplaceKey` may return a pointer into the source block); rebuilt from survivors at every trim
    size_t k = 0;                           /// the query's `LIMIT K`; trims shrink the set back to it

    /// The cross-thread boundary. The skip paths compare against `boundaryColumn()[boundaryRow()]`,
    /// which is the tighter of the local boundary and the shared one. Skipping against a foreign
    /// boundary is sound (K globally better groups exist), but local trims and evictions keep
    /// ranking against the local set only.
    SharedTopKBoundary * shared_boundary = nullptr; /// one per `Aggregator`; null when the sharing is disabled
    UInt64 shared_version_seen = 0;         /// last `SharedTopKBoundary::version` copied into `shared_cache_column`
    MutableColumnPtr shared_cache_column;   /// single-row local copy of the shared boundary key; null until first refresh
    bool boundary_is_shared = false;        /// the effective boundary is `shared_cache_column[0]`, not `heap_column[boundary_row]`
    bool publish_pending = false;           /// a trim tightened the local boundary since the last exchange

    /// Ranking configuration.
    bool has_collators = false;             /// some entry of `collators` is set
    std::vector<int> directions;            /// per ranked column: +1/-1 for ASC/DESC
    std::vector<int> nulls_directions;      /// per ranked column: NULLs/NaNs placement for `compareAt`/`CompareHelper`
    std::vector<std::shared_ptr<Collator>> collators;  /// per ranked column, null without `COLLATE`
    mutable std::unique_ptr<TopKRejectedKeyCache> rejected_keys;   /// only for a single collated `String` or `Nullable(String)` key
    TypeIndex typed_key_type = TypeIndex::Nothing;  /// single numeric key type for the inlined fast paths; `Nothing` means the virtual `compareAt` path

    std::vector<size_t> low_cardinality_columns;    /// positions of `ColumnLowCardinality` heap columns, for dictionary compaction after a trim

    /// Growth and trim control.
    static constexpr size_t max_tie_rows = 1ULL << 16;    /// rows an untrimmable boundary tie-set may add past `k` before the set freezes
    size_t trim_slack = 0;                  /// `k / 2` (the 1.5 load factor), at least 1; amortizes the O(size) trim
    size_t next_trim_size = 0;              /// the `needsTrim` threshold; raised when a tie-set blocks trimming
    size_t tie_overflow_limit = 0;          /// `k + max_tie_rows`; growing past it from an untrimmable tie-set sets `tie_overflow`
    bool tie_overflow = false;              /// sticky; makes `shouldFreeze` true regardless of the profitability window

    /// Profitability accounting.
    UInt64 observed_rows = 0;               /// fed by `recordRows`; the skip ratio drives the freeze decision
    UInt64 skipped_rows = 0;
    UInt64 evicted_keys = 0;                /// with `skipped_rows` defines `everRejected`, which suppresses hash-table size statistics
    UInt64 profitability_window = 0;        /// rows to observe before the freeze check; 0 disables it
    UInt64 window_start_observed_rows = 0;  /// `observed_rows` and `skipped_rows` when the freeze window last (re)started
    UInt64 window_start_skipped_rows = 0;
    bool window_restarted_for_shared = false; /// the window restarted once when the shared boundary first took effect

    /// Scratch buffers; members only to avoid per-batch/per-trim allocation.
    std::vector<UInt8> skip_bitmap;         /// per-row skip decisions of the current batch
    VectorWithMemoryTracking<UInt8> entry_rejected; /// per dictionary entry of a `LowCardinality` batch column: whether the boundary rejects it
    bool entries_reusable = false;          /// `entry_rejected` holds the decisions for the shared dictionary and boundary below
    UInt128 entries_dictionary_hash{};
    StringWithMemoryTracking entries_boundary;
    bool skip_bitmap_stale = false;         /// the boundary moved since the bitmap was filled, or there was none
    bool skip_bitmap_filled = false;        /// the bitmap of the current batch was compared with a boundary
    size_t batch_end = 0;                   /// the end of the current batch
    ColumnRawPtrs batch_columns;            /// the ranked key columns of the current batch
    const void * batch_typed_data = nullptr; /// the data of the numeric key column of the current batch, or null
    PaddedPODArray<UInt64> skip_compare_rows;   /// `compareColumn` scratch: the rows still tied with the boundary
    PaddedPODArray<Int8> skip_compare_results;  /// `compareColumn` scratch: each row compared with the boundary
    std::vector<size_t> evicted_rows;       /// `heap_column` rows dropped by the last `trimToK`
    IColumn::Filter trim_filter;            /// which `heap_column` rows survive a trim
    std::vector<size_t> trim_old_to_new;    /// old row index -> compacted row index, to remap `heap_indices`

    /// Sets up the ranked columns and the trim thresholds, and returns the number of rows
    /// the derived class should reserve for its per-row hash-table key array.
    size_t initBase(
        const ColumnRawPtrs & key_columns,
        size_t heap_key_count,
        size_t total_group_by_keys,
        size_t query_k,
        const VectorWithMemoryTracking<int> & dirs,
        const VectorWithMemoryTracking<int> & null_dirs,
        const VectorWithMemoryTracking<std::shared_ptr<Collator>> & cols,
        UInt64 observation_rows);

    void freezeBase();

    /// Appends the row to `heap_column` and admits it to the set. The derived class must
    /// append the matching hash-table key first, so that the two arrays stay index-aligned.
    /// Runs once per admitted row, hence inline; the one-shot boundary search it triggers when
    /// the set first fills is not, which keeps the comparators out of the including unit.
    void pushHeapRow(size_t row)
    {
        size_t new_idx = 0;

        if (is_composite)
        {
            auto & tuple = assert_cast<ColumnTuple &>(*heap_column);
            chassert(batch_columns.size() == tuple.tupleSize());
            new_idx = tuple.size();

            for (size_t i = 0; i < batch_columns.size(); ++i)
                tuple.getColumn(i).insertFrom(*batch_columns[i], row);

            tuple.addSize(1);
        }
        else
        {
            new_idx = heap_column->size();
            heap_column->insertFrom(*batch_columns[0], row);
        }

        heap_indices.push_back(new_idx);

        if (boundary_row == invalid_row && heap_indices.size() >= k)
            initBoundary();
    }

    /// Ranks the set, moves the boundary to the k-th best key and drops everything below it.
    /// The dropped rows are left in `evictedRows`; they stay addressable in `heap_column` and
    /// in the derived per-row key array until `finishCompaction` runs.
    [[gnu::hot]] void trimToK();

    [[nodiscard]] const std::vector<size_t> & evictedRows() const { return evicted_rows; }

    /// Marks the surviving rows of `heap_column`. Returns false when nothing has to be
    /// compacted, in which case `finishCompaction` must not be called.
    [[gnu::hot]] bool startCompaction();

    /// Set for every row of `heap_column` between `startCompaction` and `finishCompaction`.
    /// The surviving rows keep their relative order, so a derived per-row array is compacted
    /// by copying its marked entries down in one forward pass.
    [[nodiscard]] const IColumn::Filter & survivingRows() const { return trim_filter; }

    /// Drops the dead rows from `heap_column` and remaps the row indices. The derived class
    /// must have compacted its own per-row key array first.
    [[gnu::hot]] void finishCompaction();

    /// Both of these run once per admitted row on the pointer-bearing key paths, so they stay
    /// inline; being key-independent they cost one instantiation per translation unit.
    Arena & keyArena()
    {
        if (!key_arena)
            key_arena = std::make_unique<Arena>();
        return *key_arena;
    }

    /// The string hash table dispatches on keys by reading whole 8-byte words, touching up to
    /// 7 bytes past either end of the key: for a 1..8-byte key it may read the word that ends
    /// at the key's last byte, i.e. before `data()`, where a plain `Arena::insert` at the head
    /// of a chunk has nothing readable. The leading pad keeps that read in bounds; the trailing
    /// pad covers the forward reads without relying on the arena chunk's tail padding.
    static const char * copyKeyBytes(std::string_view bytes, Arena & arena)
    {
        char * buf = arena.alloc(bytes.size() + 16);
        memcpy(buf + 8, bytes.data(), bytes.size());
        return buf + 8;
    }

private:
    struct GenericComparator
    {
        const TopKAggregationHeapBase * owner;

        bool operator()(size_t a, size_t b) const;
    };

    template <typename T>
    struct TypedComparator
    {
        const T * data;
        int direction;
        int nulls_direction;

        explicit TypedComparator(const TopKAggregationHeapBase * owner)
            : data(assert_cast<const ColumnVector<T> &>(*owner->heap_column).getData().data())
            , direction(owner->directions[0])
            , nulls_direction(owner->nulls_directions[0])
        {
        }

        ALWAYS_INLINE bool operator()(size_t a, size_t b) const
        {
            return direction * CompareHelper<T>::compare(data[a], data[b], nulls_direction) < 0;
        }
    };

    template <typename F>
    static ALWAYS_INLINE bool dispatchNumericKeyType(TypeIndex type, F && f)
    {
        switch (type)
        {
            case TypeIndex::UInt8:     f.template operator()<UInt8>(); return true;
            case TypeIndex::UInt16:    f.template operator()<UInt16>(); return true;
            case TypeIndex::UInt32:    f.template operator()<UInt32>(); return true;
            case TypeIndex::UInt64:    f.template operator()<UInt64>(); return true;
            case TypeIndex::Int8:      f.template operator()<Int8>(); return true;
            case TypeIndex::Int16:     f.template operator()<Int16>(); return true;
            case TypeIndex::Int32:     f.template operator()<Int32>(); return true;
            case TypeIndex::Int64:     f.template operator()<Int64>(); return true;
            case TypeIndex::Float32:   f.template operator()<Float32>(); return true;
            case TypeIndex::Float64:   f.template operator()<Float64>(); return true;
            case TypeIndex::IPv4:      f.template operator()<IPv4>(); return true;
            default: return false;
        }
    }

    /// Instantiated only from `TopKAggregationHeap.cpp`; the comparators and the algorithms
    /// they drive are the bulk of the code and must not reach the including translation units.
    template <typename F>
    ALWAYS_INLINE void withComparator(F && f) const
    {
        const bool typed = dispatchNumericKeyType(typed_key_type, [&]<typename T>()
        {
            f(TypedComparator<T>(this));
        });
        if (!typed)
            f(GenericComparator{this});
    }

    /// The effective skip boundary: the shared one when it is strictly tighter than the local.
    [[nodiscard]] const IColumn & boundaryColumn() const { return boundary_is_shared ? *shared_cache_column : *heap_column; }
    [[nodiscard]] size_t boundaryRow() const { return boundary_is_shared ? 0 : boundary_row; }

    /// Recomputes `boundary_is_shared` after either boundary moved.
    void updateBoundaryChoice();

    /// Ranked comparison of two single-key rows (composite-aware); negative when `lhs` is better.
    [[nodiscard]] int compareRanked(const IColumn & lhs, size_t lhs_row, const IColumn & rhs, size_t rhs_row) const;

    void setK(size_t query_k);

    void init(
        const IColumn & source_column,
        size_t query_k,
        int direction,
        int nulls_direction,
        const VectorWithMemoryTracking<std::shared_ptr<Collator>> & cols);

    void init(
        const ColumnRawPtrs & source_columns,
        size_t query_k,
        const VectorWithMemoryTracking<int> & dirs,
        const VectorWithMemoryTracking<int> & null_dirs,
        const VectorWithMemoryTracking<std::shared_ptr<Collator>> & cols);

    void findLowCardinalityColumns();

    void compactDictionaries();

    /// Sets `boundary_row` to the worst key once the set first reaches `k`; runs once per heap.
    void initBoundary();

    /// Publishes the first ranked column of the boundary key to `threshold_tracker`, if any.
    /// Every key the heap still admits is at least as good as the boundary in the first column,
    /// so a row whose first column is worse can never reach the result: the reading step drops
    /// such rows early and skips whole granules that consist of them. The heaps of all
    /// aggregation streams publish into one tracker, which keeps the tightest bound; each of
    /// them is a valid bound on its own, since the stream has already seen `k` keys not worse
    /// than it.
    void publishBoundary();

    /// `shouldSkip` for a row the bitmap kept, after the boundary moved; out of line. If the batch started without a
    /// boundary, fills the bitmap of the rest of the batch once, in place, so the rows after it only read the bitmap.
    [[nodiscard, gnu::hot]] bool recheckRow(size_t row);

    /// Marks the rows from `begin` to `end` that rank below the boundary.
    void fillSkipBitmap(size_t begin, size_t end);

    /// `fillSkipBitmap` for a single collated `String` key, also inside `Nullable` or `LowCardinality`, through the
    /// collator's primary ranks. Returns false and marks nothing for other keys and for a NULL boundary.
    bool fillSkipBitmapRanked(size_t begin, size_t end);

    /// Decides every dictionary entry of the `LowCardinality` batch column against the boundary, which is not NULL, into
    /// `entry_rejected`. Batches that share a dictionary (the blocks of a wide part) reuse the decisions until the boundary moves.
    const UInt8 * decideEntries(const ColumnLowCardinality & column, const ColumnString & strings);

    /// Compares the row with the boundary key.
    [[nodiscard, gnu::hot]] bool aboveBoundary(size_t row) const;

    /// `aboveBoundary` for the keys that are not numeric; out of line, so the numeric path needs no stack frame.
    [[nodiscard]] NO_INLINE bool aboveBoundaryGeneric(size_t row) const;

    /// `aboveBoundary` for a collated key; a single `String` or `Nullable(String)` key goes through `rejected_keys`.
    [[nodiscard]] bool aboveBoundaryCollated(size_t row) const;

    template <bool with_collation>
    [[nodiscard]] bool aboveBoundaryImpl(size_t row) const;

    void advanceRejectedKeys(UInt64 rows);

    [[nodiscard]] int compareHeapRowsComposite(size_t a, size_t b) const;

    /// `with_collation = false` is valid only without `has_collators`.
    template <bool with_collation = true>
    [[nodiscard]] int compareColumns(const IColumn & lhs, size_t lhs_row, const IColumn & rhs, size_t rhs_row, size_t column_index) const
    {
        if constexpr (with_collation)
        {
            if (const auto & collator = collators[column_index])
                return lhs.compareAtWithCollation(lhs_row, rhs_row, rhs, nulls_directions[column_index], *collator);
        }
        return lhs.compareAt(lhs_row, rhs_row, rhs, nulls_directions[column_index]);
    }
};

/** A bounded set tracking the top-K best keys by the query's `ORDER BY`.
  * Supports single-column and composite (`ColumnTuple`) keys.
  *
  * No heap is maintained: only the boundary (the worst kept key) is ever
  * consulted, and it cannot change between trims - everything admitted is
  * strictly better than it - so admission is a plain `push_back` and a trim
  * is one `nth_element` past `next_trim_size` (~1.5x capacity).  Boundary
  * ties are never evicted, so a tie-set can grow the set; past
  * `tie_overflow_limit` it freezes.
  *
  * Adds to `TopKAggregationHeapBase` only what the hash-table key type touches:
  * the per-row key captured at admission, which lets an eviction erase the group.
  */
template <typename Key>
struct TopKAggregationHeap : public TopKAggregationHeapBase
{
    void initIfNeeded(
        const ColumnRawPtrs & key_columns,
        size_t heap_key_count,
        size_t total_group_by_keys,
        size_t query_k,
        const VectorWithMemoryTracking<int> & dirs,
        const VectorWithMemoryTracking<int> & null_dirs,
        const VectorWithMemoryTracking<std::shared_ptr<Collator>> & cols,
        UInt64 observation_rows,
        SharedTopKBoundary * shared,
        TopKThresholdTrackerPtr tracker)
    {
        if (heap_column)
            return;

        shared_boundary = shared;

        const size_t reserve_hint
            = initBase(key_columns, heap_key_count, total_group_by_keys, query_k, dirs, null_dirs, cols, observation_rows);
        threshold_tracker = std::move(tracker);

        hash_table_keys.clear();
        hash_table_keys.reserve(reserve_hint);
    }

    void freeze()
    {
        freezeBase();
        hash_table_keys = {};
    }

    /// Admits the row of the current batch (see `startBatch`).
    void push(size_t row) { push(row, Key{}); }

    void push(size_t row, const Key & hash_table_key)
    {
        if constexpr (keys_hold_pointers)
            hash_table_keys.push_back(persistHashTableKey(hash_table_key, keyArena()));
        else
            hash_table_keys.push_back(hash_table_key);

        pushHeapRow(row);
    }

    template <typename EvictCallback>
    [[gnu::hot]] size_t trimAndCompact(EvictCallback && on_evict)
    {
        trimToK();

        for (size_t evicted_row : evictedRows())
            on_evict(evicted_row);

        const size_t evicted_count = evictedRows().size();

        if (startCompaction())
        {
            compactHashTableKeys();
            finishCompaction();
        }

        return evicted_count;
    }

    size_t trimAndCompact()
    {
        return trimAndCompact([](size_t) { });
    }

    [[nodiscard]] const Key & hashTableKeyAt(size_t heap_row) const { return hash_table_keys[heap_row]; }

private:
    static constexpr bool keys_hold_pointers
        = std::is_same_v<Key, std::string_view> || std::is_same_v<Key, PackedStringRef> || is_keys_and_packed_string<Key>;

    std::vector<Key> hash_table_keys;       /// per `heap_column` row: the hash-table key captured at admission, for `erase` on eviction

    static Key persistHashTableKey(const Key & key, Arena & arena)
    {
        if constexpr (std::is_same_v<Key, std::string_view>)
        {
            if (key.empty())
                return {};
            return {copyKeyBytes(key, arena), key.size()};
        }
        else if constexpr (std::is_same_v<Key, PackedStringRef>)
        {
            /// These keys live in a plain `HashMap` compared by exact `memcmp`,
            /// so the ordinary unpadded persistence applies.
            ArenaPackedStringHolder holder{key, arena};
            keyHolderPersistKey(holder);
            return holder.key;
        }
        else if constexpr (is_keys_and_packed_string<Key>)
        {
            ArenaKeysAndPackedStringHolder<decltype(Key::keys)> holder{key, arena};
            keyHolderPersistKey(holder);
            return holder.key;
        }
        else
            return key;
    }

    [[gnu::hot]] void compactHashTableKeys()
    {
        std::unique_ptr<Arena> compacted_arena;
        if constexpr (keys_hold_pointers)
            compacted_arena = std::make_unique<Arena>();

        const auto & surviving = survivingRows();
        size_t new_idx = 0;
        for (size_t i = 0, rows = surviving.size(); i < rows; ++i)
        {
            if (!surviving[i])
                continue;
            if constexpr (keys_hold_pointers)
                hash_table_keys[new_idx] = persistHashTableKey(hash_table_keys[i], *compacted_arena);
            else
                hash_table_keys[new_idx] = hash_table_keys[i];
            ++new_idx;
        }
        hash_table_keys.resize(new_idx);

        if constexpr (keys_hold_pointers)
            key_arena = std::move(compacted_arena);
    }
};

}
