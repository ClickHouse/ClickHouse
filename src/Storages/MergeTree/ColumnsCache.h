#pragma once

#include <algorithm>
#include <atomic>
#include <condition_variable>
#include <functional>
#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <base/arithmeticOverflow.h>
#include <Access/Common/AccessType.h>
#include <Common/CacheBase.h>
#include <Common/HashTable/Hash.h>
#include <Common/IMemoryReleasableCache.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Columns/IColumn.h>
#include <Core/Defines.h>
#include <Core/UUID.h>

namespace DB
{

class MergeTreeIndexGranularity;
struct StorageID;

/// Key of a cached deserialized column: one stripe of consecutive granules of one column of one
/// data part.
///
/// The stripes of a part are fixed - `ColumnsCacheStripes` cuts the marks of the part into
/// stripes of about `ColumnsCacheStripes::TARGET_ROWS` rows - so every read of the part finds the
/// same entries no matter how it cuts the part into ranges: the ranges of a read task depend on
/// the number of threads, on the primary key analysis, on the query condition cache and on
/// `PREWHERE` skipping rows, and they differ between queries and even between two runs of the
/// same query. An entry holds the granules of its stripe that were read (the whole stripe after
/// a full scan, one or several runs of granules after reads that touched only some of them), so
/// reads that touch a few granules of a part still cache what they read, and the runs written by
/// different reads add up in the one entry of the stripe, see `ColumnsCacheEntry::pieces`.
///
/// A stripe rather than a granule, because every entry costs a lookup and a copy per read, and
/// for a narrow column a granule is a few KiB: the fixed cost per entry then exceeds the cost of
/// decompressing the granule, and with many threads the lookups contend on the cache.
///
/// The column is identified by a hash of the table UUID, the part name, the column name and the
/// identity of the schema it was read with (for a MergeTree part, also the name of the column in
/// the part), computed once per reader, so that a lookup neither copies strings nor hashes them.
/// The table UUID keeps the entries across `RENAME TABLE` and does not mix tables.
struct ColumnsCacheKey
{
    UInt128 column_identity = 0;
    size_t stripe = 0;

    bool operator==(const ColumnsCacheKey & other) const = default;
};

struct ColumnsCacheKeyHash
{
    size_t operator()(const ColumnsCacheKey & key) const
    {
        /// The Fibonacci multiply wraps by design.
        return intHash64(key.column_identity.items[UInt128::_impl::little(0)] ^ common::mulIgnoreOverflow(key.stripe, 0x9E3779B97F4A7C15ULL));
    }
};

/// The identity of a column of a part for the cache, see `ColumnsCacheKey`.
///
/// `schema_identity` is a hash of the table's column list (names, types, defaults) taken from the
/// very metadata snapshot the reader uses, see `getColumnsCacheSchemaIdentity`. Cache data of an
/// earlier schema must not be served after an `ALTER` makes the same column name refer to a
/// different column, as in `RENAME a TO b, ADD COLUMN a`: the column list changes, so the entries
/// written before the `ALTER` are no longer reachable. Because the identity is a function of the
/// metadata snapshot itself and not of a separately maintained counter, it needs no coordination
/// with the moment the new metadata is published: a reader can never hold the new schema together
/// with the identity of the old one. It is stable across reads of an unchanged table, so repeated
/// reads find their entries.
UInt128 getColumnsCacheColumnIdentity(
    const UUID & table_uuid, const String & part_name, const String & column_name, UInt64 schema_identity, const String & name_in_part = {});

/// Whether the columns cache can hold the columns of a part: entries are keyed by the table's UUID, which only
/// the tables of `Atomic` and `Replicated` databases have.
inline bool canUseColumnsCacheForPart(const UUID & table_uuid)
{
    return table_uuid != UUIDHelpers::Nil;
}

/// The name a part is known by in the columns cache: the name of the part, or for a projection part,
/// whose own name (the name of the projection) is not unique across its parent parts, the name of
/// the parent part and the projection, as `parent:projection`. Unique within a table.
String getColumnsCachePartName(const String & part_name, const String & parent_part_name);

/// The table that owns the columns cache entries of an external file (such as a `Parquet` file
/// in an object storage) read by the storage `storage_id`. `system.columns_cache` shows the entries
/// of a table only to a user who may see the table, and the entries of a table function (the nil
/// UUID) to a user who may read from its source. Returns `std::nullopt` for a table without a UUID
/// (e.g. in an `Ordinary` database): the provenance of its entries cannot be kept, so it does not
/// use the cache.
std::optional<UUID> getColumnsCacheTableUUIDOfExternalFile(const StorageID & storage_id);

/// How the marks of a part are cut into stripes: `stripe_marks` consecutive granules each, the
/// last stripe shorter. The same for every reader of the part, since it depends only on the
/// average size of a granule of the part.
struct ColumnsCacheStripes
{
    /// A stripe is about this many rows: one block of a read with the default `max_block_size`,
    /// so that a block served from the cache is one copy per column.
    static constexpr size_t TARGET_ROWS = 65536;
    static constexpr size_t MAX_STRIPE_MARKS = 256;

    size_t stripe_marks = 1;

    ColumnsCacheStripes() = default;
    explicit ColumnsCacheStripes(size_t avg_rows_per_mark);

    /// The stripes of a part, from the average size of its granules.
    static ColumnsCacheStripes forPart(const MergeTreeIndexGranularity & index_granularity);

    [[nodiscard]] size_t stripeOf(size_t mark) const { return mark / stripe_marks; }
    [[nodiscard]] size_t firstMark(size_t stripe) const { return stripe * stripe_marks; }
    [[nodiscard]] size_t endMark(size_t stripe, size_t marks_in_part) const { return std::min((stripe + 1) * stripe_marks, marks_in_part); }
};

/// Cached deserialized column data: the granules of one stripe that were read. Usually one run of consecutive
/// granules in one column, see `pieces`.
struct ColumnsCacheEntry
{
    /// The rows of the entry. Null in an entry of several pieces, see `pieces`.
    ColumnPtr column;

    /// What the key was made of, for `system.columns_cache` and for the per-part index.
    UUID table_uuid = UUIDHelpers::Nil;
    String part_name;
    String column_name;
    UInt64 schema_identity = 0;
    /// For an entry of a file (not of a `MergeTree` part): the source whose `READ` grant is required
    /// to see the entry in `system.columns_cache` when it belongs to no table, or when its table
    /// cannot be resolved any more.
    std::optional<AccessTypeObjects::Source> source;

    /// A run of consecutive granules [first_mark, end_mark) and their rows [row_begin, row_begin + rows) of the part.
    struct Run
    {
        size_t first_mark = 0;
        size_t end_mark = 0;
        size_t row_begin = 0;
        size_t rows = 0;
    };

    /// The granules the entry holds, [first_mark, end_mark), and their rows.
    ///
    /// For an entry of several pieces, `first_mark` and `row_begin` are of the first piece, `end_mark` is of the
    /// last one, and `rows` is the number of rows of all of them.
    size_t first_mark = 0;
    size_t end_mark = 0;
    size_t row_begin = 0;
    size_t rows = 0;

    /// The granules of a stripe are not always read by one read. A read of the ranges that an index has selected, or
    /// point reads, leave granules of the stripe unread, and the streams of a query read the ranges of a small part,
    /// or the ranges of a part that are read in the order of the key, next to each other. Each of them writes
    /// the run of granules that it has read, and the entry of the stripe is then made of these entries: `pieces`, in
    /// the order of the marks and without common granules, each with its own column, and `column` is null. No row is
    /// copied to put a piece into the entry of its stripe: otherwise every write would copy what the earlier ones
    /// have written. The pieces can follow one another without a gap, and can be the whole stripe. A read that takes
    /// all the rows of several such pieces into an empty column copies them into one column anyway, and writes that
    /// column in place of the pieces, see `IMergeTreeReader::serveRowsFromColumnsCacheEntry`: the next read of
    /// these rows shares it with the cache. See `ColumnsCache::mergeEntries`.
    VectorWithMemoryTracking<std::shared_ptr<ColumnsCacheEntry>> pieces;

    /// For a chunk of a `Parquet` file whose values are encoded in the file as indexes into a dictionary: the number
    /// of values in that dictionary; 0 otherwise. A step of `PREWHERE` that can run once per value of the dictionary
    /// instead of once per row reads such a chunk from the file again, see `Parquet::Reader::initColumnsCache`.
    size_t dictionary_size = 0;

    /// The key the entry is stored under. The eviction callback of the cache does not receive
    /// the key, and the cache has to know which entries of a part it holds, see `removePart`.
    ColumnsCacheKey key;

    /// Whether a read has found the entry since it was written, see `ColumnsCache::shouldAdmit`.
    mutable std::atomic<bool> used{false};

    /// Whether the memory of `column` is the server's rather than the query's that read it: set when the
    /// cache admits the entry and takes the memory off the query, see `ColumnsCache::setMany`, or from the
    /// start for an entry the cache builds itself. Such a column is released under
    /// `MemoryTrackerBlockerInThread`, so that the query or the user that happens to release it is not
    /// credited with memory it was never charged for. The rest of the entry is the server's from the
    /// start, see `makeColumnsCacheEntry`. Every piece has its own: the pieces were read by different queries.
    std::atomic<bool> owned_by_server{false};

    ColumnsCacheEntry() = default;
    ~ColumnsCacheEntry();

    /// The runs of granules of the entry: one per piece, in the order of the marks. Two of them can follow one another
    /// without a gap.
    size_t numRuns() const { return pieces.empty() ? 1 : pieces.size(); }
    Run getRun(size_t i) const
    {
        const ColumnsCacheEntry & piece = pieces.empty() ? *this : *pieces[i];
        return Run{piece.first_mark, piece.end_mark, piece.row_begin, piece.rows};
    }

    /// Whether the entry holds every granule of [from_mark, to_mark): in one piece, or in several that follow one
    /// another without a gap.
    bool coversMarks(size_t from_mark, size_t to_mark) const
    {
        if (pieces.empty())
            return first_mark <= from_mark && to_mark <= end_mark;
        /// From the piece with `from_mark`, as far as the pieces follow one another.
        auto it = std::partition_point(pieces.begin(), pieces.end(), [&](const auto & piece) { return piece->end_mark <= from_mark; });
        size_t covered_to = from_mark;
        for (; it != pieces.end() && covered_to < to_mark && (*it)->first_mark <= covered_to; ++it)
            covered_to = (*it)->end_mark;
        return covered_to >= to_mark;
    }

    /// Whether the entry holds every granule of `other`, run by run: the runs of `other` can have gaps between them.
    bool coversRunsOf(const ColumnsCacheEntry & other) const
    {
        for (size_t i = 0; i < other.numRuns(); ++i)
        {
            const auto run = other.getRun(i);
            if (!coversMarks(run.first_mark, run.end_mark))
                return false;
        }
        return true;
    }

    /// Calls `f(column, offset, count)` for the rows [row, row + count) of the part, piece by piece in the order of the
    /// rows: `count` rows of `column` from `offset`. Returns whether the entry holds all the rows; if it does not,
    /// `f` may have been called for the first of them.
    template <typename F>
    bool forEachPieceOfRows(size_t row, size_t count, F && f) const
    {
        if (pieces.empty())
        {
            if (row < row_begin || row + count > row_begin + rows)
                return false;
            f(column, row - row_begin, count);
            return true;
        }

        const size_t row_end = row + count;
        /// The first piece that ends after `row`.
        auto it = std::partition_point(pieces.begin(), pieces.end(), [&](const auto & piece) { return piece->row_begin + piece->rows <= row; });
        for (; it != pieces.end() && row < row_end; ++it)
        {
            const ColumnsCacheEntry & piece = **it;
            if (piece.row_begin > row)
                return false;
            const size_t count_in_piece = std::min(row_end, piece.row_begin + piece.rows) - row;
            f(piece.column, row - piece.row_begin, count_in_piece);
            row += count_in_piece;
        }
        return row == row_end;
    }
};

/// A new entry, whose own memory is the server's: allocated and released under
/// `MemoryTrackerBlockerInThread`, like the strings in it, which have to be assigned under it as well.
std::shared_ptr<ColumnsCacheEntry> makeColumnsCacheEntry();

struct ColumnsCacheWeightFunction
{
    /// Overhead for key storage, hash map entry, shared pointers, the column object, etc.
    static constexpr size_t COLUMNS_CACHE_OVERHEAD = 512;
    /// What a piece of an entry takes besides its rows: the entry object of the piece with its strings, the control
    /// block of its pointer, the column object.
    static constexpr size_t PIECE_OVERHEAD = 512;

    size_t operator()(const ColumnsCacheEntry & entry) const
    {
        /// The memory the entry retains, not the logical size of the rows in it. `PODArray`
        /// rounds an allocation up to a power of two elements, so the capacity a column holds
        /// can exceed `byteSize` by up to two times; the copy is shrunk to its rows before it is
        /// admitted, but the allocator still rounds to its size classes.
        /// `columns_cache_size` is documented as a bound on the memory the cache keeps, so the
        /// bound has to be enforced - and reported by `system.columns_cache`,
        /// `CurrentMetrics::ColumnsCacheBytes` and `ProfileEvents::ColumnsCacheEvictedBytes` -
        /// on the memory that is actually held. `allocatedBytes` descends into the nested
        /// columns of `Array`, `Tuple`, `Nullable` and `Map`, so composite shapes are covered
        /// too, and unlike `byteSize` it also counts the dictionary of a `LowCardinality`
        /// column when that dictionary is shared. The entry keeps the dictionary alive - once
        /// the part is gone the cache can be its only holder - so it has to be charged; several
        /// entries of the same column do share one dictionary object, and each of them is
        /// charged for it, which makes the accounting conservative (the cache holds less than
        /// its limit) rather than unbounded. The pieces of an entry are memory of the entry as
        /// well, each with its own object and column: for a stripe of many short pieces of a
        /// narrow column that is not small next to the rows.
        if (entry.pieces.empty())
            return entry.column->allocatedBytes() + COLUMNS_CACHE_OVERHEAD;

        size_t weight = COLUMNS_CACHE_OVERHEAD + entry.pieces.capacity() * sizeof(std::shared_ptr<ColumnsCacheEntry>);
        for (const auto & piece : entry.pieces)
            weight += piece->column->allocatedBytes() + PIECE_OVERHEAD;
        return weight;
    }
};

/// A stripe of a column that a reader is reading from the part to write it to the cache, see `ColumnsCache::claimFills`.
struct ColumnsCacheFill
{
    std::mutex mutex;
    std::condition_variable done_cv;
    bool done = false;
};

using ColumnsCacheFillPtr = std::shared_ptr<ColumnsCacheFill>;

/// Exponential moving average with weight `1 / inverse_weight`; starts at the first sample.
inline double updateRunningAverage(double average, double sample, double inverse_weight)
{
    return average > 0 ? average + (sample - average) / inverse_weight : sample;
}

class ColumnsCache;

/// The keys a reader has claimed, see `ColumnsCache::claimFills`. Released on destruction, which wakes up their waiters.
class ColumnsCacheFillClaims
{
public:
    ColumnsCacheFillClaims() = default;
    ColumnsCacheFillClaims(ColumnsCacheFillClaims && other) noexcept;
    ColumnsCacheFillClaims & operator=(ColumnsCacheFillClaims &&) = delete;
    ~ColumnsCacheFillClaims();

    [[nodiscard]] bool empty() const { return keys.empty(); }

private:
    friend class ColumnsCache;

    ColumnsCache * cache = nullptr;
    ColumnsCacheFillPtr fill;
    std::vector<ColumnsCacheKey> keys;
};

/// Cache of deserialized columns for MergeTree tables.
/// Eliminates the need to read compressed data, decompress, and deserialize
/// for frequently accessed data parts and columns.
///
/// Sharded by key, like the userspace page cache, so that the threads of a query - and of the
/// queries running next to it - do not contend on one mutex: a read looks up one entry per
/// column per stripe (see `ColumnsCacheKey`), and these lookups go to different shards.
///
/// Every shard gets an equal share of the size, and an entry has to fit into the probationary
/// segment of its shard to be admitted, so a small cache is split into fewer shards: one per
/// `BYTES_PER_SHARD` of the configured size, up to `MAX_SHARDS`. The number of shards is fixed at
/// construction; a cache that is enlarged by a configuration reload keeps its shards.
class ColumnsCache : public IMemoryReleasableCache
{
public:
    using Key = ColumnsCacheKey;
    using Mapped = ColumnsCacheEntry;
    using MappedPtr = std::shared_ptr<Mapped>;

    static constexpr size_t MAX_SHARDS = 16;
    static constexpr size_t BYTES_PER_SHARD = 256_MiB;

    static size_t numberOfShards(size_t max_size_in_bytes) { return std::clamp<size_t>(max_size_in_bytes / BYTES_PER_SHARD, 1, MAX_SHARDS); }

    ColumnsCache(
        const String & cache_policy,
        CurrentMetrics::Metric size_in_bytes_metric,
        CurrentMetrics::Metric count_metric,
        size_t max_size_in_bytes,
        size_t max_count,
        double size_ratio);

    ~ColumnsCache() override;

    /// The entries of the stripes [first_stripe, end_stripe) of a column: the entry of every
    /// stripe that is in the cache at its position, nullptr for the others. Each shard is locked
    /// once for all its keys.
    /// Does not update hit/miss profile events; the reader counts them per granule it reads.
    std::vector<MappedPtr> getMany(const UInt128 & column_identity, size_t first_stripe, size_t end_stripe);

    /// `getMany` that neither touches the priorities of the entries nor marks them as used: for a reader that
    /// looks at the entries to decide whether to read the column from the cache, and calls `getMany` if it does.
    /// An entry that such a reader leaves alone must not stay in the cache because of it.
    std::vector<MappedPtr> getManyWithoutAccess(const UInt128 & column_identity, size_t first_stripe, size_t end_stripe) const;

    /// nullptr for the keys that are not in the cache.
    std::vector<MappedPtr> getMany(const std::vector<Key> & keys);

    /// Insert the entries of several stripes. The key of every entry is `entry->key`.
    ///
    /// An entry that holds a part of a stripe is merged with the entry the cache holds for the
    /// stripe and with the other entries of the stripe in the call, so that the runs of granules
    /// written by different reads add up to the whole stripe; an entry contained in the one the
    /// cache holds is dropped. See `mergeEntries`.
    /// Readers that write granules of one stripe at the same time do not lose the granules of one
    /// another: the merged entry is stored only if the cache still holds the entry it was merged
    /// with, and is merged again with the new one otherwise.
    ///
    /// Returns what the write has added to the cache, for the per-query write budget: the weight
    /// of the entries that are in the cache afterwards and were not there before, and for a stripe
    /// that the cache had an entry of, the weight that its entry has grown by.
    ///
    /// The expected generation is captured through getInvalidationGeneration
    /// when the reader starts. A mismatch means the table or the whole cache
    /// was invalidated after the read began, so the deferred write is dropped.
    ///
    /// If `entries_resident` is given, it is set to whether the cache holds each of the entries right after
    /// the call: the entry was admitted, or the cache already held all its granules.
    size_t setMany(const std::vector<MappedPtr> & entries, UInt64 expected_table_generation, std::vector<bool> * entries_resident = nullptr);

    /// Take back entries a reader has written with `setMany`, when what it wrote turns out to be of no
    /// use, e.g. some chunks of a column of a `Parquet` row group that is served from the cache only
    /// with all its chunks. Only the very entries are removed: an entry the cache has meanwhile
    /// replaced or merged with another write of the same stripe is left alone.
    void removeEntries(const std::vector<MappedPtr> & entries);

    /// Whether the cache holds an entry under every one of the keys. Unlike `getMany`, it neither touches the
    /// priorities of the entries nor marks them as used, so a writer can check what of its write survived.
    bool containsAll(const std::vector<Key> & keys) const;

    /// Concurrent reads of the same uncached stripes read them from the part once: one reader claims
    /// a stripe, the others wait for its write and are served from the cache.
    ///
    /// `needed` are the keys a reader is about to read from the part, `to_claim` those of them it will
    /// write to the cache in full. Fills of `needed` by other readers are returned in `in_progress`;
    /// only when there are none, the unclaimed keys of `to_claim` are claimed.
    ///
    /// A reader must not wait while it holds claims, and must release them before it returns to the
    /// pipeline executor, so that waits cannot form a cycle. The claimant's write can still be
    /// rejected; the waiters then read for themselves.
    ColumnsCacheFillClaims claimFills(const std::vector<Key> & needed, const std::vector<Key> & to_claim, std::vector<ColumnsCacheFillPtr> & in_progress);

    /// Unchanged since a lookup: no fill has written anything since.
    [[nodiscard]] UInt64 releasedFills() const { return released_fills.load(); }
    [[nodiscard]] bool anyFillsInProgress() const { return claimed_keys.load() != 0; }

    /// Waits until the fills are released, at most `max_wait_ns` if given, and not after the query is cancelled.
    ///
    /// The claimant can be slower than the waiter (slower storage, less CPU), so a reader waits at most
    /// `MAX_WAIT_TO_READ_RATIO` times as long as reading the data itself would take, then reads it itself.
    /// Not less: with oversubscribed CPUs, waiters that give up early read the data again and slow down
    /// every other read.
    static constexpr double MAX_WAIT_TO_READ_RATIO = 4;
    /// And never longer than this: the estimate extrapolates from reads that can be dominated by a fixed
    /// latency (a remote disk), and a claimant can be stuck far longer than any read takes.
    static constexpr UInt64 MAX_FILL_WAIT_NANOSECONDS = 1'000'000'000;
    static void waitForFills(const std::vector<ColumnsCacheFillPtr> & fills, std::optional<UInt64> max_wait_ns);

    /// Average over all readers, for a reader that has not measured its own reads yet. The averages of
    /// the time and of the values of the reads rather than of their ratio, so that small reads, whose
    /// time is mostly a fixed latency, do not count as much as large ones.
    static constexpr double DEFAULT_READ_NANOSECONDS_PER_VALUE = 1.0;
    [[nodiscard]] double readNanosecondsPerValue() const;
    void recordRead(double nanoseconds, double values);

    /// Whether a stripe that is not in the cache should be written to it. Nothing is written
    /// while the cache is shrunk to nothing by `autoResize`: the copy would be rejected anyway.
    ///
    /// A cache smaller than the working set of the queries is worse than no cache: with the
    /// entries of one pass evicted before the next pass reaches them, every read pays for
    /// copying its rows into the cache and none is served from it. The protected segment of
    /// the SLRU policy keeps what was found at least once, but the probationary segment churns.
    /// So the bytes of the entries evicted before any read found them are counted against the
    /// bytes of the entries admitted: while most of what is admitted goes unused, the admission
    /// probability is halved (down to 1/64), and while most of it is used, or nothing is
    /// evicted, it is doubled back. A cache that holds its working set is not affected: nothing
    /// is evicted.
    bool shouldAdmit();

    /// Current invalidation token for a table. Advances each time removeTable is
    /// called (a metadata change that can remap column names) and each time
    /// clearAll is called (`SYSTEM DROP COLUMNS CACHE`). A reader captures this at
    /// the start of a read and passes it back to `setMany`, so a deferred write issued
    /// by a reader that started before the invalidation cannot repopulate the
    /// cache with stale data, and cannot resurrect entries an explicit drop
    /// removed.
    UInt64 getInvalidationGeneration(const UUID & table_uuid);

    /// Remove all cached entries for a specific data part.
    /// Called when the part leaves the table: from the destructor of the part, for outdated parts that
    /// nobody else holds any more (`isSharedPtrUnique`), and before a part is moved to `detached`.
    /// A reader holds the part through its `data_part_info_for_read` for as long as its deferred write
    /// is pending, so in the first two cases no reader can still write entries for the part after this
    /// call, and unlike removeTable this needs no invalidation stamp: nothing per part is retained once
    /// the entries are gone. A part moved to `detached` may still be held by a running read, and a part
    /// with its name can come back, for example by `SYSTEM RESTORE REPLICA`. Otherwise part names are
    /// not reused within a table, so a later part cannot find these entries.
    void removePart(const UUID & table_uuid, const String & part_name);

    /// Whether the cache holds any entry of the part. One lookup in the index, so that the cleanup
    /// of outdated parts can ask before it decides to clear the caches of a part.
    bool containsPart(const UUID & table_uuid, const String & part_name) const;

    /// Remove all cached entries for a specific table.
    /// Should be called on column metadata changes such as `RENAME COLUMN` that
    /// affect existing cache entries without rewriting parts. Cache keys identify
    /// columns by name, so a `RENAME a TO b; ADD COLUMN a` sequence could otherwise
    /// serve stale data for the freshly added `a`.
    void removeTable(const UUID & table_uuid);

    /// Drop every entry. Used by SYSTEM DROP COLUMNS CACHE.
    /// Advances the cache-wide invalidation generation first, so the drop is
    /// sticky: a reader that started before it cannot write its deferred entries
    /// back into the cache afterwards.
    void clearAll();

    /// Set the size of the cache from the configuration. Takes effect at once: the entries
    /// beyond the new size are evicted.
    void setConfiguredMaxSizeInBytes(size_t max_size_in_bytes);

    /// How `autoResize` behaves: the fraction of the memory limit that is kept free of the
    /// cache, and the length of the window the memory usage of the rest of the server is
    /// averaged (as a peak) over.
    void setAutoResizeSettings(double free_memory_ratio_, Int64 history_window_ms_);

    /// Give memory back to the queries when the server is short of it.
    ///
    /// The cache is bounded by `columns_cache_size`, but the bound counts against the same
    /// `max_server_memory_usage` as the queries do: on a server whose queries use most of its
    /// memory, a cache of a tenth of it pushes them over the limit, and they fail where they
    /// succeeded with the cache off. So the size in effect is lowered to what fits next to the
    /// peak memory usage of everything else - like the userspace page cache does - and raised
    /// again towards the configured size once that usage subsides:
    ///
    ///     target = min(configured size, memory_limit * (1 - free_memory_ratio) - peak usage excluding the cache)
    ///
    /// Called periodically by `MemoryWorker`, and by `MemoryTracker` when an allocation is about
    /// to exceed the limit, before it resorts to stopping a query. Returns true if the memory
    /// usage fits the limit after the resize. Does nothing for an allocation that an operation
    /// of the cache makes in the same thread: it may hold a mutex the resize takes.
    bool autoResize(Int64 memory_usage, size_t memory_limit) override;

    /// The size in effect, see `autoResize`; the configured size while the server has memory to spare.
    /// Also published as the `ColumnsCacheSizeLimit` metric.
    size_t maxSizeInBytes() const { return effective_max_size_in_bytes.load(std::memory_order_relaxed); }

    /// Whether the cache keeps an entry of `weight` under `key`, new or replacing the entry there: its shard has room for
    /// it next to the entries that SLRU protects, which do not make room for it (see `SLRUCachePolicy::maxSizeOfEntry`).
    /// A heavier entry would be evicted right after its insertion - after the probationary entries of its shard. `setMany`
    /// does not insert one, and the readers do not build one.
    bool keepsEntry(const Key & key, size_t weight) const;

    /// Whether an entry of `weight` is worth the work of building it for the cache, whatever its key: two such entries
    /// fit the share of a shard that the policy never reserves for protected entries. The cache may keep a heavier one,
    /// see `keepsEntry`, but two of them whose keys fall into the same shard evict one another on every read, each time
    /// for the price of building the entry, and each of them evicts most of the unprotected entries of the shard.
    [[nodiscard]] bool hasRoomForEntry(size_t weight) const { return weight <= unreserved_shard_size.load(std::memory_order_relaxed) / 2; }

    /// The size as configured by `columns_cache_size`: what `system.server_settings` reports, so
    /// that a configuration surface does not fluctuate with the memory pressure of the moment.
    size_t configuredMaxSizeInBytes() const { return configured_max_size_in_bytes.load(std::memory_order_relaxed); }
    size_t sizeInBytes() const;
    size_t count() const;

    /// Metadata for a cache entry, used by system.columns_cache.
    /// Does not hold a shared_ptr to column data, so it does not pin cached columns in memory.
    struct EntryMetadata
    {
        UUID table_uuid;
        String part_name;
        String column_name;
        std::optional<AccessTypeObjects::Source> source;
        size_t row_begin = 0;
        size_t rows = 0;
        size_t bytes = 0;
    };

    /// Get metadata for all cache entries for introspection (system.columns_cache table).
    /// Returns lightweight metadata without holding shared_ptrs to column data.
    std::vector<EntryMetadata> getAllEntriesMetadata();

    /// Test seam: `setMany` calls this after its entries have passed the generation check and have
    /// been recorded in the index, and before they are inserted into the shards. That is the window
    /// in which an invalidation makes the write stale without the first check being able to see it,
    /// and the recheck after the insertion is the only thing that takes the entries back out. Not
    /// set outside the tests, where checking one empty `std::function` per `setMany` is all it costs.
    std::function<void()> on_entries_staged_for_test;

    /// Test seam: `setMany` calls this right after its entries have been inserted into the shards
    /// and before the recheck that takes a stale write back out. That is the window in which a
    /// reader which started after the invalidation writes the same keys, and its entries are the
    /// ones the recheck has to leave alone, see `removeStaleEntries`.
    std::function<void()> on_entries_inserted_for_test;

    /// Test seam: `setMany` calls this after it has checked the residency of an entry it inserted and
    /// recorded its stripe again, before it checks the next one. Another thread can evict entries there.
    std::function<void()> on_residency_checked_for_test;

    /// Test seam: `clearAll` calls this after it has cleared a shard and erased its stripes from the
    /// index, before it clears the next one. A write can record stripes there.
    std::function<void(size_t)> on_shard_cleared_for_test;

    /// Test seam: `removeTable` and `removePart` call this after they have erased the stripes from the
    /// index, before they remove the entries from the shards. A write can record stripes there.
    std::function<void()> on_removal_staged_for_test;

private:
    friend class ColumnsCacheFillClaims;

    /// See `claimFills`. Touched only by reads that miss, once per block, so one mutex is enough.
    std::unordered_map<Key, ColumnsCacheFillPtr, ColumnsCacheKeyHash> fills;
    std::mutex fills_mutex;
    /// See `releasedFills` and `anyFillsInProgress`. Changed under `fills_mutex`, read without it.
    std::atomic<UInt64> released_fills{0};
    std::atomic<size_t> claimed_keys{0};

    /// Updated without a lock: a lost update only delays the average. Own cache line: every reader writes it.
    alignas(64) std::atomic<double> read_nanoseconds_average{0.0};
    std::atomic<double> read_values_average{0.0};

    void releaseFills(ColumnsCacheFillClaims & claims);

    using Base = CacheBase<ColumnsCacheKey, ColumnsCacheEntry, ColumnsCacheKeyHash, ColumnsCacheWeightFunction>;

    class Shard : public Base
    {
    public:
        Shard(ColumnsCache & parent_, const String & cache_policy, CurrentMetrics::Metric size_in_bytes_metric, CurrentMetrics::Metric count_metric, size_t max_size_in_bytes, size_t max_count, double size_ratio)
            : Base(cache_policy, size_in_bytes_metric, count_metric, max_size_in_bytes, max_count, size_ratio), parent(parent_)
        {
        }

        void onEntryRemoval(size_t weight_loss, const MappedPtr & mapped) override;

    private:
        ColumnsCache & parent;
    };

    std::vector<std::unique_ptr<Shard>> shards;

    size_t shardIndex(const Key & key) const { return ColumnsCacheKeyHash{}(key) % shards.size(); }
    Shard & shardOf(const Key & key) { return *shards[shardIndex(key)]; }

    struct PartIdentifier
    {
        UUID table_uuid;
        String part_name;

        bool operator==(const PartIdentifier & other) const = default;
    };

    struct PartIdentifierHash
    {
        size_t operator()(const PartIdentifier & id) const;
    };

    /// The stripes of a column of a part that are in the cache. The set is sparse on purpose:
    /// a bitmap would be sized by the highest stripe ever cached, so a single cached tail
    /// granule of a large part would keep a large allocation resident for as long as the part
    /// exists, outside the `columns_cache_size` bound. Here the memory is proportional to the
    /// entries the cache actually holds, and the buckets of a column and of a part are erased
    /// as soon as they become empty, see `forgetStripe`. What one resident stripe costs here - a
    /// hash set node - is an order of magnitude below the `COLUMNS_CACHE_OVERHEAD` every entry is
    /// already charged by `ColumnsCacheWeightFunction`, so the bound stays conservative.
    using CachedStripes = std::unordered_set<size_t>;
    using PartIndex = std::unordered_map<UInt128, CachedStripes, UInt128TrivialHash>;

    /// Which entries the cache holds, by part: what `removePart` and `removeTable` have to
    /// find quickly, and what the shards cannot answer without a scan of all their entries.
    /// A stripe is recorded by `setMany` before the entry is inserted into its shard and
    /// forgotten by `onEntryRemoval` when the entry is evicted. Guarded by `index_mutex`.
    ///
    /// Lock order: a shard's mutex is taken first and `index_mutex` second, because the
    /// eviction callback runs under the former and takes the latter. So nothing here ever
    /// calls into a shard while holding `index_mutex`.
    std::unordered_map<PartIdentifier, PartIndex, PartIdentifierHash> part_index;
    mutable std::mutex index_mutex;

    /// Per-table invalidation stamp, advanced by removeTable. See
    /// getInvalidationGeneration. Guarded by index_mutex.
    std::unordered_map<UUID, UInt64> table_generations;

    /// Cache-wide invalidation stamp, advanced by clearAll (`SYSTEM DROP COLUMNS
    /// CACHE`). It participates in the token returned by
    /// getInvalidationGeneration, so a drop also rejects deferred writes from
    /// readers that started before it. Guarded by index_mutex.
    UInt64 global_generation = 0;

    /// Source of invalidation stamps: every invalidation event takes the next value, so two
    /// different events never produce the same stamp. Guarded by index_mutex.
    UInt64 last_generation = 0;

    UInt64 nextGeneration() { ++last_generation; return last_generation; }

    /// The invalidation token a reader captures for a table: the later of the cache-wide and
    /// the per-table stamp. Stamps come from a single monotonic source, so the token changes
    /// on every invalidation of the table and on every drop of the whole cache, and a token
    /// captured before an invalidation can never compare equal to the current one. This also
    /// lets clearAll forget the per-table stamps: the new cache-wide stamp is greater than
    /// every stamp handed out before it.
    /// Must be called with index_mutex held.
    UInt64 currentGeneration(const UUID & table_uuid) const
    {
        auto it = table_generations.find(table_uuid);
        return std::max(global_generation, it == table_generations.end() ? UInt64(0) : it->second);
    }

    /// The size of the cache as configured, and the size in effect, which `autoResize` lowers
    /// while the server is short of memory. Every shard gets an equal share of it.
    std::atomic<size_t> configured_max_size_in_bytes;
    std::atomic<size_t> effective_max_size_in_bytes;

    /// The share of a shard that the policy never reserves for protected entries, and that much of the current size
    /// of a shard: an entry up to it is kept without looking at its shard, see `keepsEntry`.
    const double unreserved_share;
    std::atomic<size_t> unreserved_shard_size{0};

    /// The fraction of the server memory limit to keep free of the cache, see `autoResize`.
    std::atomic<double> free_memory_ratio{0.0};

    /// The peak of the memory used by everything but the cache over the last two history
    /// windows, so that `autoResize` does not grow the cache back at a brief dip of the
    /// memory usage only to evict it again a moment later. Guarded by `resize_mutex`, which
    /// also serializes the resizes themselves and the changes of the configured size.
    std::mutex resize_mutex;
    Int64 history_window_ms = 0;
    Int64 current_history_bucket = 0;
    size_t peak_memory_buckets[2] = {0, 0};

    /// Admission control, see `shouldAdmit`: the entries admitted and the entries evicted before
    /// any read found them, since the last adjustment, counted and in bytes, and the current
    /// admission probability as 2^-admission_log2.
    ///
    /// The two are compared in bytes: an entry of a column of long values is thousands of times
    /// larger than an entry of a column of numbers, and what the churn costs is the bytes copied.
    /// The adjustment is made after `ADMISSION_WINDOW` entries, or earlier, after
    /// `ADMISSION_WINDOW_MIN_ENTRIES` entries that are as large together as the cache: with
    /// entries of tens of MB a window of entries is many times the cache, which would churn
    /// through all of it before the first adjustment.
    static constexpr size_t ADMISSION_WINDOW = 1024;
    static constexpr size_t ADMISSION_WINDOW_MIN_ENTRIES = 8;
    static constexpr UInt64 MAX_ADMISSION_LOG2 = 6;
    std::atomic<size_t> recent_admitted{0};
    std::atomic<size_t> recent_evicted_unused{0};
    std::atomic<size_t> recent_admitted_bytes{0};
    std::atomic<size_t> recent_evicted_unused_bytes{0};
    std::atomic<UInt64> admission_log2{0};

    void accountAdmitted(size_t entries, size_t bytes);

    void setShardsMaxSize(size_t total_max_size_in_bytes);

    /// Put a new size limit in effect: the shards, the value `maxSizeInBytes` returns and the
    /// `ColumnsCacheSizeLimit` metric always move together.
    void setEffectiveMaxSize(size_t max_size_in_bytes);

    /// Remove the given entries from the shards. Must be called without `index_mutex`.
    void removeFromShards(const std::vector<Key> & keys);

    /// Take back the entries of a `setMany` whose write turned out to be stale, and only those:
    /// the key can meanwhile belong to a reader that started after the invalidation.
    void removeStaleEntries(const std::vector<Key> & keys, const std::vector<MappedPtr> & entries);

    /// Forget one entry of a part in `part_index`, erasing the buckets of the column and of the
    /// part when they hold nothing any more, so that the index retains no memory for what the
    /// cache no longer holds. Must be called with `index_mutex` held.
    void forgetStripe(const PartIdentifier & part, const UInt128 & column_identity, size_t stripe);

    /// The entry to store for a stripe given what the cache holds for it and the new entries of it: one of the
    /// new entries itself when it holds every granule of the others, an entry whose pieces are the pieces of all of
    /// them otherwise, or nothing when the new entries add no granule and none of them has the granules of several
    /// pieces of the entry of the cache in one column. See `setMany` and `ColumnsCacheEntry::pieces`.
    static MappedPtr mergeEntries(const MappedPtr & existing, const std::vector<MappedPtr> & incoming);

    /// `setMany` under `MemoryTrackerBlockerInThread`. Adds the memory of the admitted columns the
    /// query read to `bytes_to_hand_over`.
    size_t setManyImpl(const std::vector<MappedPtr> & entries, UInt64 expected_table_generation, size_t & bytes_to_hand_over, std::vector<bool> * entries_resident);

    /// One pass of `setManyImpl` over the entries with the numbers `pending`: merges them with what the cache holds
    /// for their stripes and stores the result. `pending` is left with the entries of the stripes that another
    /// reader has written between the merge and the insertion, for the next pass to merge with what it has stored.
    size_t setPendingEntries(
        const std::vector<MappedPtr> & entries, std::vector<size_t> & pending, UInt64 expected_table_generation,
        size_t & bytes_to_hand_over, std::vector<bool> * entries_resident);
};

using ColumnsCachePtr = std::shared_ptr<ColumnsCache>;

/// The size of the columns cache when `columns_cache_size` is not set in the server configuration:
/// `columns_cache_size_to_ram_ratio` of the memory available to the server, so that the cache scales
/// with the machine - a fixed size that suits a small server holds none of the working sets of the
/// heavier queries on a large one, and a cache that cannot hold what a query reads is pure overhead:
/// the query copies its data into the cache only to evict it again. Falls back to the built-in
/// default when the amount of memory is unknown.
size_t getDefaultColumnsCacheSize(size_t physical_server_memory, double size_to_ram_ratio);

/// Per-query shared accounting for columns cache writes.
/// One instance is created per query (in Context::makeQueryContext) and shared
/// by all of that query's read pools, so the documented per-query budgets
/// (`columns_cache_max_bytes_to_write_to_cache` and
/// `columns_cache_max_estimated_bytes_to_write_to_cache`) apply to the
/// query as a whole rather than to each `MergeTreeReadPoolBase` independently.
/// Without this, a query with several MergeTree read pipelines (for example a
/// `JOIN`, `UNION`, or subqueries) would let each pool write up to the full cap,
/// so total writes could exceed the configured budget by a multiple.
struct ColumnsCacheWriteBudget
{
    /// Running total of bytes actually written to the cache by this query.
    std::atomic<size_t> bytes_written{0};

    /// Running total of uncompressed bytes this query's read pools estimate they
    /// will read, accumulated part by part as the pools are constructed.
    std::atomic<size_t> estimated_bytes{0};

    /// Latches to true once `estimated_bytes` exceeds the estimate budget, after
    /// which every later pool of the query disables cache writes.
    std::atomic<bool> writes_disabled{false};
};

using ColumnsCacheWriteBudgetPtr = std::shared_ptr<ColumnsCacheWriteBudget>;

}
