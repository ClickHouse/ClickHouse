#include <algorithm>
#include <chrono>
#include <optional>

#include "config.h"

#include <base/scope_guard.h>
#include <Common/CurrentMetrics.h>
#include <Common/CurrentThread.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Jemalloc.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/MemoryTrackerBlockerInThread.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/formatReadable.h>
#include <Common/iota.h>
#include <Common/memory.h>
#include <Common/logger_useful.h>
#include <Common/ProfileEvents.h>
#include <Common/Scheduler/CurrentCPULease.h>
#include <Common/SipHash.h>
#include <Common/thread_local_rng.h>
#include <Core/Defines.h>
#include <IO/UncompressedCache.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Parsers/StorageID.h>
#include <Storages/MergeTree/ColumnsCache.h>
#include <Storages/MergeTree/MergeTreeIndexGranularity.h>

namespace CurrentMetrics
{
    extern const Metric ColumnsCacheSizeLimit;
}

namespace ProfileEvents
{
    extern const Event ColumnsCacheEvictedBytes;
    extern const Event ColumnsCacheEvictedEntries;
    extern const Event ColumnsCacheFillWaits;
    extern const Event ColumnsCacheFillWaitMicroseconds;
    extern const Event ColumnsCacheFillWaitTimeouts;
    extern const Event ColumnsCacheRedundantWrites;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

template class CacheBase<ColumnsCacheKey, ColumnsCacheEntry, ColumnsCacheKeyHash, ColumnsCacheWeightFunction>;

namespace
{

/// The number of operations of a columns cache in progress in this thread. They allocate under
/// the mutexes of the shards and `index_mutex`, and an allocation that exceeds the memory limit
/// calls `autoResize` from `MemoryTracker`, which takes these mutexes again: the shards' for their
/// sizes and evictions, and `index_mutex` in `onEntryRemoval`. So `autoResize` does nothing while
/// this is nonzero.
thread_local size_t operations_in_thread = 0;

struct OperationInThread
{
    OperationInThread() { ++operations_in_thread; }
    ~OperationInThread() { --operations_in_thread; }
};

/// The memory this thread has actually given back to the allocator since construction: what it
/// deallocated minus what it allocated, as jemalloc counts them. `autoResize` reports what it gave
/// back from this rather than from the decrease of the weight of the cache or the sizes of the evicted
/// columns, which cannot tell whether the memory is gone: evicting an entry a reader still holds, e.g.
/// the result of `getMany`, or whose column a query still shares, releases nothing; a `LowCardinality`
/// dictionary shared by several entries is in the weight of each of them and released once, with the
/// last one; the payload of a `Nullable` column a query keeps from `assumeNotNull` stays allocated
/// when the cache drops the column. The allocations of the resize itself cancel out, unless they
/// outlive it, which only makes the count smaller.
/// Without jemalloc nothing is counted as released, so the resize never authorizes an allocation over
/// the limit by itself.
class MemoryReleasedInThread
{
public:
    MemoryReleasedInThread() : allocated_before(allocated()), deallocated_before(deallocated()) {}

    [[nodiscard]] size_t get() const
    {
        const UInt64 allocated_since = allocated() - allocated_before;
        const UInt64 deallocated_since = deallocated() - deallocated_before;
        return deallocated_since > allocated_since ? deallocated_since - allocated_since : 0;
    }

private:
#if USE_JEMALLOC
    /// jemalloc keeps the totals of each thread at a fixed address for the lifetime of the thread.
    struct Counters
    {
        uint64_t * allocated = nullptr;
        uint64_t * deallocated = nullptr;

        Counters()
        {
            if (!Jemalloc::tryGetValue("thread.allocatedp", allocated) || !Jemalloc::tryGetValue("thread.deallocatedp", deallocated))
                allocated = deallocated = nullptr;
        }
    };

    static const Counters & counters()
    {
        static thread_local const Counters counters_of_thread;
        return counters_of_thread;
    }

    static UInt64 allocated() { return counters().allocated ? *counters().allocated : 0; }
    static UInt64 deallocated() { return counters().deallocated ? *counters().deallocated : 0; }
#else
    static UInt64 allocated() { return 0; }
    static UInt64 deallocated() { return 0; }
#endif

    const UInt64 allocated_before;
    const UInt64 deallocated_before;
};

}

size_t getDefaultColumnsCacheSize(size_t physical_server_memory, double size_to_ram_ratio)
{
    if (physical_server_memory == 0)
        return DEFAULT_COLUMNS_CACHE_MAX_SIZE;

    return static_cast<size_t>(static_cast<double>(physical_server_memory) * size_to_ram_ratio);
}

String getColumnsCachePartName(const String & part_name, const String & parent_part_name)
{
    if (parent_part_name.empty())
        return part_name;
    return parent_part_name + ":" + part_name;
}

UInt128 getColumnsCacheColumnIdentity(
    const UUID & table_uuid, const String & part_name, const String & column_name, UInt64 schema_identity, const String & name_in_part)
{
    SipHash hash;
    hash.update(table_uuid);
    hash.update(part_name);
    hash.update(column_name);
    hash.update(schema_identity);
    hash.update(name_in_part);
    return hash.get128();
}

namespace
{

/// The server-owned columns of entries that are gone while a query still holds the column: an entry
/// served whole shares its column with the read, see `IMergeTreeReader::serveRowsFromColumnsCacheEntry`.
/// The memory has to be released under `MemoryTrackerBlockerInThread`, and the query would release it
/// unblocked when it drops its reference, so the column is kept here until the query is done with it.
/// Never destroyed: an entry can outlive every static.
struct ParkedColumns
{
    std::mutex mutex;
    std::vector<ColumnPtr> columns TSA_GUARDED_BY(mutex);
    std::atomic<size_t> count{0};

    /// Both block the global tracker too, so that their own allocations cannot reach `autoResize`, which
    /// evicts entries and so parks columns itself. A free under the blocker still reaches the global
    /// tracker, see `MemoryTracker::free`.
    void park(ColumnPtr column)
    {
        MemoryTrackerBlockerInThread not_charged_to_query_or_user(VariableContext::Global);
        std::lock_guard lock(mutex);
        columns.push_back(std::move(column));
        count.store(columns.size(), std::memory_order_relaxed);
    }

    /// Release the columns nobody else holds any more. Nobody can take a new reference to a parked
    /// column, so one whose only holder is this list stays so.
    void releaseUnused()
    {
        if (count.load(std::memory_order_relaxed) == 0)
            return;

        MemoryTrackerBlockerInThread not_charged_to_query_or_user(VariableContext::Global);
        std::vector<ColumnPtr> unused;
        {
            if (!mutex.try_lock())
                return;
            std::lock_guard lock(mutex, std::adopt_lock);
            auto in_use_end = std::partition(columns.begin(), columns.end(), [](const ColumnPtr & column) { return column->use_count() > 1; });
            std::move(in_use_end, columns.end(), std::back_inserter(unused));
            columns.erase(in_use_end, columns.end());
            count.store(columns.size(), std::memory_order_relaxed);
        }
    }
};

ParkedColumns & parkedColumns()
{
    static auto * parked = new ParkedColumns;
    return *parked;
}

/// What the query was charged for `column`: its data, and the column objects, as `operator new` charged them.
/// A `LowCardinality` dictionary shared by N entries is counted N times, so the query is undercounted by up to
/// N - 1 dictionaries while it runs (its user is not). Accepted: bounded by the dictionary size.
size_t chargedBytesOfColumn(const IColumn & column)
{
    size_t bytes = column.allocatedBytes() + ::Memory::getActualAllocationSize(column.sizeOfObject());
    column.forEachSubcolumnRecursively([&](const IColumn & subcolumn) { bytes += ::Memory::getActualAllocationSize(subcolumn.sizeOfObject()); });
    return bytes;
}

}

std::shared_ptr<ColumnsCacheEntry> makeColumnsCacheEntry()
{
    /// Storage only: the destructor decides whether the column is the server's or the query's.
    return std::allocate_shared<ColumnsCacheEntry>(ServerOwnedAllocator<ColumnsCacheEntry>{});
}

/// Only the root is checked for other holders: a subcolumn a query keeps past the eviction (e.g. from `assumeNotNull`)
/// is released by that query, which is credited with it. Accepted: bounded by the subcolumn, and checking subcolumns
/// would never release entries that share a dictionary. `ColumnsCache::autoResize` counts only what is actually
/// deallocated, so such a subcolumn does not count as released there.
ColumnsCacheEntry::~ColumnsCacheEntry()
{
    ServerOwnedMemoryScope not_charged_to_query_or_user;
    String().swap(part_name);
    String().swap(column_name);
    source.reset();
    /// Every piece releases its column itself, as the server's or as the query's.
    VectorWithMemoryTracking<std::shared_ptr<ColumnsCacheEntry>>().swap(pieces);

    /// A column the query read and the cache did not admit is the query's, released as such.
    if (!column || !owned_by_server.load(std::memory_order_relaxed))
        return;

    if (column->use_count() > 1)
    {
        parkedColumns().park(std::move(column));
    }
    else
    {
        column.reset();
    }
}

std::optional<UUID> getColumnsCacheTableUUIDOfExternalFile(const StorageID & storage_id)
{
    if (storage_id.uuid != UUIDHelpers::Nil)
        return storage_id.uuid;
    /// The database name of the storages created by table functions, see `ITableFunction::getDatabaseName`.
    if (storage_id.database_name == "_table_function")
        return UUIDHelpers::Nil;
    return std::nullopt;
}

ColumnsCacheStripes::ColumnsCacheStripes(size_t avg_rows_per_mark)
{
    /// The average granule of the part decides how many granules make a stripe of about
    /// `TARGET_ROWS` rows. With a fixed `index_granularity` this is exact; with an adaptive one
    /// the stripes come out around the target.
    avg_rows_per_mark = std::max<size_t>(1, avg_rows_per_mark);
    stripe_marks = std::clamp<size_t>((TARGET_ROWS + avg_rows_per_mark / 2) / avg_rows_per_mark, 1, MAX_STRIPE_MARKS);
}

ColumnsCacheStripes ColumnsCacheStripes::forPart(const MergeTreeIndexGranularity & index_granularity)
{
    /// The last granule is usually short, so it is left out of the average.
    const size_t marks = index_granularity.getMarksCountWithoutFinal();
    const size_t rows = index_granularity.getTotalRows();
    if (marks <= 1)
        return ColumnsCacheStripes(rows);
    return ColumnsCacheStripes((rows - index_granularity.getMarkRows(marks - 1)) / (marks - 1));
}

size_t ColumnsCache::PartIdentifierHash::operator()(const PartIdentifier & id) const
{
    SipHash hash;
    hash.update(id.table_uuid);
    hash.update(id.part_name);
    return hash.get64();
}

ColumnsCache::ColumnsCache(
    const String & cache_policy,
    CurrentMetrics::Metric size_in_bytes_metric,
    CurrentMetrics::Metric count_metric,
    size_t max_size_in_bytes,
    size_t max_count,
    double size_ratio)
    : configured_max_size_in_bytes(max_size_in_bytes)
    , effective_max_size_in_bytes(max_size_in_bytes)
    /// SLRU keeps its protected segment within `size_ratio` of the size, see `SLRUCachePolicy`.
    , unreserved_share((cache_policy.empty() || cache_policy == "SLRU") ? 1.0 - std::clamp(size_ratio, 0.0, 1.0) : 1.0)
{
    const size_t num_shards = numberOfShards(max_size_in_bytes);
    const size_t shard_max_size = (max_size_in_bytes + num_shards - 1) / num_shards;
    unreserved_shard_size.store(static_cast<size_t>(static_cast<double>(shard_max_size) * unreserved_share), std::memory_order_relaxed);
    const size_t shard_max_count = max_count ? (max_count + num_shards - 1) / num_shards : 0;
    shards.reserve(num_shards);
    for (size_t i = 0; i < num_shards; ++i)
        shards.push_back(std::make_unique<Shard>(*this, cache_policy, size_in_bytes_metric, count_metric, shard_max_size, shard_max_count, size_ratio));

    CurrentMetrics::set(CurrentMetrics::ColumnsCacheSizeLimit, max_size_in_bytes);
}

ColumnsCache::~ColumnsCache() = default;

std::vector<ColumnsCache::MappedPtr> ColumnsCache::getMany(const UInt128 & column_identity, size_t first_stripe, size_t end_stripe)
{
    OperationInThread operation;

    /// A read of a few granules looks up one stripe: one shard, without grouping the keys by shard.
    if (end_stripe - first_stripe == 1)
    {
        std::vector<MappedPtr> result(1);
        const Key key{column_identity, first_stripe};
        result[0] = shardOf(key).get(key);
        if (result[0])
            result[0]->used.store(true, std::memory_order_relaxed);
        return result;
    }

    std::vector<Key> keys;
    keys.reserve(end_stripe - first_stripe);
    for (size_t stripe = first_stripe; stripe < end_stripe; ++stripe)
        keys.push_back(Key{column_identity, stripe});
    return getMany(keys);
}

std::vector<ColumnsCache::MappedPtr> ColumnsCache::getMany(const std::vector<Key> & keys)
{
    OperationInThread operation;

    std::vector<MappedPtr> result(keys.size());

    /// The keys spread over the shards; each shard is locked once for its keys.
    std::vector<std::vector<size_t>> positions_by_shard(shards.size());
    for (size_t i = 0; i < keys.size(); ++i)
        positions_by_shard[shardIndex(keys[i])].push_back(i);

    std::vector<Key> shard_keys;
    for (size_t shard = 0; shard < shards.size(); ++shard)
    {
        const auto & positions = positions_by_shard[shard];
        if (positions.empty())
            continue;

        shard_keys.clear();
        for (size_t i : positions)
            shard_keys.push_back(keys[i]);

        auto entries = shards[shard]->getMany(shard_keys);
        for (size_t j = 0; j < positions.size(); ++j)
        {
            if (entries[j])
                entries[j]->used.store(true, std::memory_order_relaxed);
            result[positions[j]] = std::move(entries[j]);
        }
    }

    return result;
}

std::vector<ColumnsCache::MappedPtr> ColumnsCache::getManyWithoutAccess(
    const UInt128 & column_identity, size_t first_stripe, size_t end_stripe) const
{
    OperationInThread operation;

    const size_t num_keys = end_stripe - first_stripe;
    std::vector<MappedPtr> result(num_keys);

    /// One stripe: one shard, without grouping the keys by shard, as in `getMany`.
    if (num_keys == 1)
    {
        const Key key{column_identity, first_stripe};
        result[0] = std::move(shards[shardIndex(key)]->getManyWithoutAccess({key})[0]);
        return result;
    }

    /// The keys of a column spread over the shards; each shard is locked once for its keys.
    std::vector<std::vector<size_t>> positions_by_shard(shards.size());
    for (size_t i = 0; i < num_keys; ++i)
        positions_by_shard[shardIndex(Key{column_identity, first_stripe + i})].push_back(i);

    std::vector<Key> keys;
    for (size_t shard = 0; shard < shards.size(); ++shard)
    {
        const auto & positions = positions_by_shard[shard];
        if (positions.empty())
            continue;

        keys.clear();
        for (size_t i : positions)
            keys.push_back(Key{column_identity, first_stripe + i});

        auto entries = shards[shard]->getManyWithoutAccess(keys);
        for (size_t j = 0; j < positions.size(); ++j)
            result[positions[j]] = std::move(entries[j]);
    }

    return result;
}

bool ColumnsCache::shouldAdmit()
{
    if (effective_max_size_in_bytes.load(std::memory_order_relaxed) == 0)
        return false;

    const UInt64 log2 = admission_log2.load(std::memory_order_relaxed);
    if (log2 == 0)
        return true;
    return (thread_local_rng() & ((UInt64(1) << log2) - 1)) == 0;
}

void ColumnsCache::accountAdmitted(size_t entries, size_t bytes)
{
    const size_t total_entries = recent_admitted.fetch_add(entries, std::memory_order_relaxed) + entries
        + recent_evicted_unused.load(std::memory_order_relaxed);
    const size_t total_bytes = recent_admitted_bytes.fetch_add(bytes, std::memory_order_relaxed) + bytes
        + recent_evicted_unused_bytes.load(std::memory_order_relaxed);

    /// See `ADMISSION_WINDOW`.
    const bool window_is_over = total_entries >= ADMISSION_WINDOW
        || (total_entries >= ADMISSION_WINDOW_MIN_ENTRIES && total_bytes >= effective_max_size_in_bytes.load(std::memory_order_relaxed));
    if (!window_is_over)
        return;

    /// Several threads can get here at once; each of them adjusts by what it takes out of the
    /// counters, which is a fair enough approximation.
    recent_admitted.store(0, std::memory_order_relaxed);
    recent_evicted_unused.store(0, std::memory_order_relaxed);
    const size_t window_admitted_bytes = recent_admitted_bytes.exchange(0, std::memory_order_relaxed);
    const size_t window_evicted_unused_bytes = recent_evicted_unused_bytes.exchange(0, std::memory_order_relaxed);
    if (window_admitted_bytes == 0)
        return;

    const double unused_ratio = static_cast<double>(window_evicted_unused_bytes) / static_cast<double>(window_admitted_bytes);
    UInt64 log2 = admission_log2.load(std::memory_order_relaxed);
    if (unused_ratio > 0.75 && log2 < MAX_ADMISSION_LOG2)
        admission_log2.store(log2 + 1, std::memory_order_relaxed);
    else if (unused_ratio < 0.25 && log2 > 0)
        admission_log2.store(log2 - 1, std::memory_order_relaxed);
}

UInt64 ColumnsCache::getInvalidationGeneration(const UUID & table_uuid)
{
    OperationInThread operation;

    std::lock_guard lock(index_mutex);
    return currentGeneration(table_uuid);
}

ColumnsCache::MappedPtr ColumnsCache::mergeEntries(const MappedPtr & existing, const std::vector<MappedPtr> & incoming)
{
    /// The entry of the cache first: where several entries have a row, it is taken from the first of them.
    std::vector<const ColumnsCacheEntry *> sources;
    sources.reserve(incoming.size() + 1);
    if (existing)
        sources.push_back(existing.get());
    for (const auto & entry : incoming)
        sources.push_back(entry.get());

    const auto holds_granules_of = [](const ColumnsCacheEntry & holder, const ColumnsCacheEntry & entry)
    {
        for (size_t i = 0; i < entry.numRuns(); ++i)
        {
            const auto run = entry.getRun(i);
            if (!holder.coversMarks(run.first_mark, run.end_mark))
                return false;
        }
        return true;
    };

    /// One of the entries holds every granule of the others. If it is the one of the cache, there is nothing new.
    /// If it is a new one, it is stored as it is, without a copy: a read of a whole stripe, or the only run of a
    /// stripe that the cache has nothing of.
    for (size_t i = 0; i < sources.size(); ++i)
    {
        bool holds_all = true;
        for (size_t j = 0; j < sources.size() && holds_all; ++j)
            holds_all = i == j || holds_granules_of(*sources[i], *sources[j]);
        if (!holds_all)
            continue;
        if (!existing || i != 0)
            return incoming[i - (existing ? 1 : 0)];

        /// Unless a new entry has the granules of several pieces of the entry of the cache in one column: a reader
        /// that has copied the rows of the pieces gives it to be shared with the next reads, and it takes the place
        /// of these pieces below, see `ColumnsCacheEntry::pieces`.
        const auto holds_several_pieces = [&](const MappedPtr & entry)
        {
            return std::count_if(existing->pieces.begin(), existing->pieces.end(), [&](const auto & piece)
            {
                return entry->first_mark <= piece->first_mark && piece->end_mark <= entry->end_mark;
            }) > 1;
        };
        if (std::none_of(incoming.begin(), incoming.end(), holds_several_pieces))
            return nullptr;
        break;
    }

    /// Otherwise the pieces of all of them, see `ColumnsCacheEntry::pieces`: those of the entry of the cache as they
    /// are, and each of the new entries as one more piece, without a copy of its rows. The same part, the same
    /// column and the same schema, so the rows agree where the entries overlap.
    std::vector<MappedPtr> pieces;
    if (existing)
    {
        if (existing->pieces.empty())
            pieces.push_back(existing);
        else
            pieces.assign(existing->pieces.begin(), existing->pieces.end());
    }

    /// The entries of the cache are never modified, a reader can hold them: a new entry that has only some rows
    /// to add gives them as a copy, which is the server's from the start.
    const auto make_piece_of = [](const ColumnsCacheEntry & entry, size_t first_mark, size_t end_mark, size_t row_begin, size_t rows)
    {
        auto piece = makeColumnsCacheEntry();
        piece->owned_by_server.store(true, std::memory_order_relaxed);
        piece->table_uuid = entry.table_uuid;
        piece->part_name = entry.part_name;
        piece->column_name = entry.column_name;
        piece->schema_identity = entry.schema_identity;
        piece->source = entry.source;
        piece->key = entry.key;
        piece->first_mark = first_mark;
        piece->end_mark = end_mark;
        piece->row_begin = row_begin;
        piece->rows = rows;
        auto column = entry.column->cloneEmpty();
        /// The copy must own its data: otherwise `insertRangeFrom` lets a `ColumnAggregateFunction` (also nested
        /// in a `Tuple`, `Array`, ...) share the states of the column of the reader by keeping a reference to it,
        /// which would keep that whole column alive in the cache, as memory of the query, outside of its weight.
        column->ensureOwnership();
        column->insertRangeFrom(*entry.column, row_begin - entry.row_begin, rows);
        column->shrinkToFit();
        piece->column = std::move(column);
        return piece;
    };

    for (const auto & entry : incoming)
    {
        /// A reader writes a run of granules that it has read, in one column.
        if (!entry->pieces.empty())
            throw Exception(ErrorCodes::LOGICAL_ERROR,
                "A new entry of column {} of part {} for the columns cache is made of {} pieces",
                entry->column_name, entry->part_name, entry->pieces.size());

        /// A piece has all the granules of the new entry: it stays, a reader can hold it.
        if (std::any_of(pieces.begin(), pieces.end(), [&](const auto & piece) { return piece->first_mark <= entry->first_mark && entry->end_mark <= piece->end_mark; }))
            continue;

        /// The pieces whose granules the new entry has all are not needed any more.
        std::erase_if(pieces, [&](const auto & piece) { return entry->first_mark <= piece->first_mark && piece->end_mark <= entry->end_mark; });

        /// What is left can overlap the entry at its beginning and at its end: the entry gives the granules between.
        size_t first_mark = entry->first_mark;
        size_t row_begin = entry->row_begin;
        size_t end_mark = entry->end_mark;
        size_t row_end = entry->row_begin + entry->rows;
        for (const auto & piece : pieces)
        {
            if (piece->first_mark <= first_mark && first_mark < piece->end_mark)
            {
                first_mark = piece->end_mark;
                row_begin = piece->row_begin + piece->rows;
            }
            if (piece->first_mark < end_mark && end_mark <= piece->end_mark)
            {
                end_mark = piece->first_mark;
                row_end = piece->row_begin;
            }
        }
        if (first_mark >= end_mark)
            continue;

        auto piece = first_mark == entry->first_mark && end_mark == entry->end_mark
            ? entry
            : make_piece_of(*entry, first_mark, end_mark, row_begin, row_end - row_begin);
        pieces.insert(
            std::partition_point(pieces.begin(), pieces.end(), [&](const auto & other) { return other->first_mark < piece->first_mark; }),
            std::move(piece));
    }

    if (pieces.size() == 1)
        return pieces.front();

    /// The cache builds the entry, so it is the server's from the start, not the query's that happens to write
    /// a part of it: `setMany` runs under `MemoryTrackerBlockerInThread`.
    const auto & prototype = *pieces.front();
    auto merged = makeColumnsCacheEntry();
    merged->owned_by_server.store(true, std::memory_order_relaxed);
    merged->table_uuid = prototype.table_uuid;
    merged->part_name = prototype.part_name;
    merged->column_name = prototype.column_name;
    merged->schema_identity = prototype.schema_identity;
    merged->source = prototype.source;
    merged->key = prototype.key;
    merged->first_mark = pieces.front()->first_mark;
    merged->end_mark = pieces.back()->end_mark;
    merged->row_begin = pieces.front()->row_begin;
    for (const auto & piece : pieces)
        merged->rows += piece->rows;
    merged->pieces.assign(pieces.begin(), pieces.end());

    return merged;
}

size_t ColumnsCache::setMany(const std::vector<MappedPtr> & entries, UInt64 expected_table_generation, std::vector<bool> * entries_resident)
{
    OperationInThread operation;

    /// What the cache allocates here - merged entries, the index, the cells of the shards - is the
    /// server's. The columns the query read become the server's once admitted, but taking them off
    /// the query has to wait until the blocker is gone: the memory the thread has not flushed to its
    /// trackers yet would be flushed under the blocker, to the global tracker only.
    size_t bytes_admitted = 0;
    {
        /// Also when the write throws: it is done in several passes if another reader writes the same stripes
        /// meanwhile, and the entries that the passes before the failed one have stored are the server's by then.
        size_t bytes_to_hand_over = 0;
        SCOPE_EXIT({
            if (bytes_to_hand_over)
                handOverCurrentQueryMemoryToServer(bytes_to_hand_over);
        });
        ServerOwnedMemoryScope not_charged_to_query_or_user;
        bytes_admitted = setManyImpl(entries, expected_table_generation, bytes_to_hand_over, entries_resident);
    }

    /// The insertion evicts what does not fit, and the columns of entries evicted earlier may be free by now.
    parkedColumns().releaseUnused();
    return bytes_admitted;
}

size_t ColumnsCache::setManyImpl(
    const std::vector<MappedPtr> & entries, UInt64 expected_table_generation, size_t & bytes_to_hand_over, std::vector<bool> * entries_resident)
{
    if (entries_resident)
        entries_resident->assign(entries.size(), false);

    /// The entries that are not written yet, by their numbers. Readers of different granules of one stripe write it
    /// at the same time: the ranges of a part that several streams read next to each other, the same stripe of a
    /// column in two queries. An entry whose stripe another reader has written between the merge with the entry of
    /// the cache and the insertion is left for one more pass, which merges it with what that reader has stored.
    /// Stored as it is, it would replace the granules of that reader, which would then be read from the part and
    /// written again by the next query, with one more copy of the rows of the stripe.
    std::vector<size_t> pending(entries.size());
    iota(pending.data(), pending.size(), size_t{0});

    size_t bytes_admitted = 0;
    while (!pending.empty())
        bytes_admitted += setPendingEntries(entries, pending, expected_table_generation, bytes_to_hand_over, entries_resident);
    return bytes_admitted;
}

size_t ColumnsCache::setPendingEntries(
    const std::vector<MappedPtr> & entries, std::vector<size_t> & pending, UInt64 expected_table_generation,
    size_t & bytes_to_hand_over, std::vector<bool> * entries_resident)
{
    /// Whatever happens to this pass, there is no other one unless it leaves entries for it.
    std::vector<size_t> entries_of_pass;
    entries_of_pass.swap(pending);

    const UUID & table_uuid = entries.front()->table_uuid;

    /// Reject the write if the table was invalidated (removeTable) or the whole
    /// cache was dropped (clearAll) after the reader captured the generation.
    /// Otherwise a deferred write from a reader that started before a `RENAME
    /// COLUMN` could repopulate the cache with stale data the invalidation was
    /// meant to drop, and a reader that started before a `SYSTEM DROP COLUMNS
    /// CACHE` could resurrect entries the drop removed. Checked under the same
    /// lock removeTable and clearAll use, so the comparison cannot race with a
    /// concurrent bump.
    {
        std::lock_guard lock(index_mutex);
        if (currentGeneration(table_uuid) != expected_table_generation)
            return 0;
    }

    /// Merge with what the cache holds for the stripes, see `mergeEntries`. The merge happens
    /// outside the locks, so another reader can write the stripe meanwhile: the entry the merge
    /// was made with is remembered, and the insertion checks that the cache still holds it.
    std::vector<Key> keys;
    std::vector<MappedPtr> to_store;
    std::vector<MappedPtr> merged_with;
    std::vector<size_t> weights_written;
    std::vector<size_t> weights;
    keys.reserve(entries_of_pass.size());
    to_store.reserve(entries_of_pass.size());
    merged_with.reserve(entries_of_pass.size());
    weights_written.reserve(entries_of_pass.size());
    weights.reserve(entries_of_pass.size());

    /// The runs of one stripe in the batch - a read that found the middle of the stripe in the cache and read
    /// the granules on both sides of it, or a read of several ranges of the stripe - are merged with each other
    /// and with what the cache holds at once, which copies the rows of the stripe once.
    std::unordered_map<Key, size_t, ColumnsCacheKeyHash> group_by_key;
    std::vector<std::vector<size_t>> groups;
    for (size_t entry_idx : entries_of_pass)
    {
        const auto [it, inserted] = group_by_key.emplace(entries[entry_idx]->key, groups.size());
        if (inserted)
            groups.emplace_back();
        groups[it->second].push_back(entry_idx);
    }

    /// For `entries_resident`: the entries whose granules the cache holds already, and the position in `keys` of the
    /// entry each of the others ends up in.
    std::vector<bool> already_resident(entries.size());
    std::vector<std::optional<size_t>> stored_at(entries.size());

    const size_t shard_max_size = shards.front()->maxSizeInBytes();
    std::vector<MappedPtr> incoming;
    for (const auto & group : groups)
    {
        const Key & key = entries[group.front()]->key;
        const MappedPtr existing = shardOf(key).get(key);

        incoming.clear();
        for (size_t entry_idx : group)
            incoming.push_back(entries[entry_idx]);
        auto merged = mergeEntries(existing, incoming);

        /// An entry whose weight exceeds the size limit of its shard, or the room the shard has for it, would be evicted
        /// right after insertion - in the latter case after the probationary entries of the shard. Reject it up front.
        /// This holds for an entry that grows the one the shard holds as well: the shard keeps that one instead.
        const size_t weight = merged ? ColumnsCacheWeightFunction{}(*merged) : 0;
        if (!merged || weight > shard_max_size || !keepsEntry(merged->key, weight))
        {
            for (size_t entry_idx : group)
            {
                if (existing && existing->coversRunsOf(*entries[entry_idx]))
                {
                    already_resident[entry_idx] = true;
                    ProfileEvents::increment(ProfileEvents::ColumnsCacheRedundantWrites);
                }
            }
            continue;
        }

        /// What the write adds to the cache, for the budget of the query: the whole entry, or what the entry of
        /// the stripe grows by. A column that takes the place of pieces with the same rows adds nothing, so that
        /// a query that is served from the cache does not spend its budget on it, see
        /// `IMergeTreeReader::serveRowsFromColumnsCacheEntry`. If the entry of the stripe is evicted before the
        /// insertion, the write adds the whole entry, see below.
        const size_t existing_weight = existing ? ColumnsCacheWeightFunction{}(*existing) : 0;
        const size_t weight_written = weight > existing_weight ? weight - existing_weight : 0;

        /// The entry of the stripe has been of use if the one it replaces has, see `shouldAdmit`.
        if (existing && existing->used.load(std::memory_order_relaxed))
            merged->used.store(true, std::memory_order_relaxed);

        for (size_t entry_idx : group)
            stored_at[entry_idx] = keys.size();
        keys.push_back(merged->key);
        to_store.push_back(std::move(merged));
        merged_with.push_back(existing);
        weights_written.push_back(weight_written);
        weights.push_back(weight);
    }

    if (to_store.empty())
    {
        if (entries_resident)
            for (size_t entry_idx : entries_of_pass)
                (*entries_resident)[entry_idx] = already_resident[entry_idx];
        return 0;
    }

    /// From here on, the index and the shards are updated in steps that must all happen: an exception
    /// in between would leave the index with stripes that no shard holds, or a shard with an entry that
    /// was taken out of its accounted size but not of its queue. The allocations are only for the
    /// bookkeeping, the columns are allocated already, so they are not allowed to fail the limit.
    LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);

    /// Record the stripes before the entries are inserted, so that the eviction callback, which
    /// may run inside the insertion itself, always finds the bit to reset.
    {
        std::lock_guard lock(index_mutex);
        if (currentGeneration(table_uuid) != expected_table_generation)
            return 0;

        for (size_t i = 0; i < keys.size(); ++i)
        {
            const auto & entry = *to_store[i];
            part_index[PartIdentifier{entry.table_uuid, entry.part_name}][keys[i].column_identity].insert(keys[i].stripe);
        }
    }

    if (on_entries_staged_for_test)
        on_entries_staged_for_test();

    /// An entry can fail admission: SLRU does not keep a probationary entry that does not fit
    /// the space left by the protected segment, even when it is within the overall size limit.
    /// In that case the eviction callback has already reset the bit. The entries the cache admits are the
    /// server's from here on: their memory stops counting against the query and its user, and is released
    /// as the server's, see `ColumnsCacheEntry::owned_by_server`. Handed over under the lock of the shard:
    /// a concurrent write of the same stripe can replace the entry right after it, and the memory of an
    /// entry the cache does not hold must stay the query's. A stale entry taken out below is handed over
    /// too, the same as an entry evicted after its admission.
    ///
    /// An entry is not stored if another reader has stored its own for the stripe since the merge: it has granules
    /// that the merged entry does not. The entries of the stripe are merged with it in the next pass.
    std::vector<bool> resident(keys.size());
    std::vector<bool> replaced(keys.size());
    for (size_t i = 0; i < keys.size(); ++i)
    {
        bool replaced_by_another_reader = false;
        resident[i] = shardOf(keys[i]).setUnlessReplacedAndContains(keys[i], merged_with[i], to_store[i], replaced_by_another_reader, [&](const MappedPtr & replaced_entry)
        {
            /// The entry the merge was made with is evicted: the write adds the whole entry.
            if (!replaced_entry)
                weights_written[i] = weights[i];

            /// Of an entry of several pieces, the ones that this query has read: the others are the server's already.
            const auto hand_over = [&](ColumnsCacheEntry & entry)
            {
                if (!entry.owned_by_server.exchange(true, std::memory_order_relaxed))
                    bytes_to_hand_over += chargedBytesOfColumn(*entry.column);
            };
            if (to_store[i]->pieces.empty())
                hand_over(*to_store[i]);
            for (const auto & piece : to_store[i]->pieces)
                hand_over(*piece);
        });
        replaced[i] = replaced_by_another_reader;
    }

    if (on_entries_inserted_for_test)
        on_entries_inserted_for_test();

    /// A stale writer of the same stripe, racing this call, releases the bucket of the stripe when
    /// it takes its own entry back out - see below - and the bucket has to be there for every entry
    /// the cache holds, or `removePart` would walk past this one and leave it resident for a part
    /// that is gone. So the stripe of every resident entry is recorded again. Recording it costs a
    /// lookup in a hash set that holds it already in every other case.
    ///
    /// The residency is checked again and the stripe recorded under the mutex of the shard, then
    /// `index_mutex` - the order `onEntryRemoval` uses: an eviction of the entry by another thread,
    /// such as a resize, happens either before, and the entry is not resident, or after, and the
    /// eviction callback resets the bit. Recorded from the residency found at the insertion, the
    /// bucket of an entry evicted in between would stay in the index with no entry in any shard.
    ///
    /// An invalidation can have happened between the check above and the insertion. The entries
    /// are then stale and nobody will look them up under this schema identity, but they would
    /// hold their memory until the eviction reaches them, so take them out right away.
    ///
    /// An entry that a later insertion of this call has evicted is not resident any more: it is neither reported
    /// as resident nor charged to the budget of the query. The same holds when the entry was evicted and another
    /// reader has stored its own entry under the same key since: the key is in the cache, but this write is not,
    /// so only the identity of the stored object tells whether the write has survived. The stripe is recorded
    /// in either case, because the bucket has to be there for whichever entry the cache holds.
    bool stale = false;
    for (size_t i = 0; i < keys.size() && !stale; ++i)
    {
        bool still_this_write = false;
        shardOf(keys[i]).doIfContains(keys[i], [&](const MappedPtr & current)
        {
            still_this_write = current == to_store[i];
            std::lock_guard lock(index_mutex);
            if (currentGeneration(table_uuid) != expected_table_generation)
            {
                stale = true;
                return;
            }
            const auto & entry = *to_store[i];
            part_index[PartIdentifier{entry.table_uuid, entry.part_name}][keys[i].column_identity].insert(keys[i].stripe);
        });
        resident[i] = still_this_write && resident[i];

        if (on_residency_checked_for_test)
            on_residency_checked_for_test();
    }

    if (stale)
    {
        removeStaleEntries(keys, to_store);
        return 0;
    }

    size_t bytes_admitted = 0;
    size_t entries_admitted = 0;
    for (size_t i = 0; i < keys.size(); ++i)
    {
        if (resident[i])
        {
            bytes_admitted += weights_written[i];
            ++entries_admitted;
        }
    }
    accountAdmitted(entries_admitted, bytes_admitted);

    for (size_t entry_idx : entries_of_pass)
    {
        if (stored_at[entry_idx] && replaced[*stored_at[entry_idx]])
            pending.push_back(entry_idx);
        else if (entries_resident)
            (*entries_resident)[entry_idx] = already_resident[entry_idx] || (stored_at[entry_idx] && resident[*stored_at[entry_idx]]);
    }

    return bytes_admitted;
}

void ColumnsCache::Shard::onEntryRemoval(size_t weight_loss, const MappedPtr & mapped)
{
    ProfileEvents::increment(ProfileEvents::ColumnsCacheEvictedEntries);
    ProfileEvents::increment(ProfileEvents::ColumnsCacheEvictedBytes, weight_loss);

    if (!mapped)
        return;

    if (!mapped->used.load(std::memory_order_relaxed))
    {
        parent.recent_evicted_unused.fetch_add(1, std::memory_order_relaxed);
        parent.recent_evicted_unused_bytes.fetch_add(weight_loss, std::memory_order_relaxed);
    }

    /// The cache policy has already subtracted the weight of the entry and removes it from its
    /// queue after this returns: an exception here would leave the entry there, unaccounted.
    LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);

    /// Runs under the mutex of the shard; `index_mutex` is taken second, see `part_index`.
    std::lock_guard lock(parent.index_mutex);

    parent.forgetStripe(PartIdentifier{mapped->table_uuid, mapped->part_name}, mapped->key.column_identity, mapped->key.stripe);
}

void ColumnsCache::forgetStripe(const PartIdentifier & part, const UInt128 & column_identity, size_t stripe)
{
    auto part_it = part_index.find(part);
    if (part_it == part_index.end())
        return;

    auto column_it = part_it->second.find(column_identity);
    if (column_it == part_it->second.end())
        return;

    column_it->second.erase(stripe);

    /// An empty bucket holds no information, only memory: erase it, so that the index of a part
    /// whose entries were all evicted costs nothing until the part is read again.
    if (column_it->second.empty())
        part_it->second.erase(column_it);
    if (part_it->second.empty())
        part_index.erase(part_it);
}

void ColumnsCache::removeFromShards(const std::vector<Key> & keys)
{
    if (on_removal_staged_for_test)
        on_removal_staged_for_test();

    /// The stripes of these keys are already erased from the index, but a writer that started after
    /// the invalidation may have written one of the keys again and recorded its stripe. The cache
    /// policies remove an entry without the eviction callback, so the stripe is forgotten together
    /// with the entry, under the mutex of the shard and then `index_mutex` - the order
    /// `onEntryRemoval` uses: otherwise the index would keep it with no entry in any shard.
    for (const auto & key : keys)
    {
        shardOf(key).removeIfMatches(key, [&](const MappedPtr & resident)
        {
            std::lock_guard lock(index_mutex);
            forgetStripe(PartIdentifier{resident->table_uuid, resident->part_name}, key.column_identity, key.stripe);
            return true;
        });
    }
}

void ColumnsCache::removeStaleEntries(const std::vector<Key> & keys, const std::vector<MappedPtr> & entries)
{
    for (size_t i = 0; i < keys.size(); ++i)
    {
        /// Only the entries this batch put in the shards, identified by the object and not by
        /// the key: an invalidation makes this write stale, and a reader that started after the
        /// invalidation is allowed to write the very same key - after a `SYSTEM DROP COLUMNS
        /// CACHE` it is exactly the reader that should repopulate the cache. Removing by key
        /// alone would throw its fresh entry away together with this stale one.
        ///
        /// The bucket of the stripe is released with the entry, under the mutex of the shard and
        /// then `index_mutex` - the order `onEntryRemoval` uses - so that the fresh writer cannot
        /// insert its entry in between and be left without its stripe recorded. It can still
        /// insert after this, which is what the recording at the end of `setMany` is for.
        shardOf(keys[i]).removeIfMatches(keys[i], [&](const MappedPtr & resident)
        {
            if (resident != entries[i])
                return false;

            std::lock_guard lock(index_mutex);
            forgetStripe(PartIdentifier{entries[i]->table_uuid, entries[i]->part_name}, keys[i].column_identity, keys[i].stripe);
            return true;
        });
    }
}

void ColumnsCache::removeEntries(const std::vector<MappedPtr> & entries)
{
    /// `removeStaleEntries` copies the path of a file into a `PartIdentifier` under the mutex of a shard,
    /// and an allocation over the global limit must not reach `autoResize`, which takes that mutex again.
    OperationInThread operation;
    /// A withdrawal must not stop halfway, with the index and the shards out of step, see `setMany`.
    LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
    /// The memory of the cache is the server's, see `setMany`.
    ServerOwnedMemoryScope not_charged_to_query_or_user;

    std::vector<Key> keys;
    keys.reserve(entries.size());
    for (const auto & entry : entries)
        keys.push_back(entry->key);
    removeStaleEntries(keys, entries);

    parkedColumns().releaseUnused();
}

bool ColumnsCache::containsAll(const std::vector<Key> & keys) const
{
    return std::ranges::all_of(keys, [&](const Key & key) { return shards[shardIndex(key)]->contains(key); });
}

ColumnsCacheFillClaims ColumnsCache::claimFills(
    const std::vector<Key> & needed, const std::vector<Key> & to_claim, std::vector<ColumnsCacheFillPtr> & in_progress)
{
    in_progress.clear();
    ColumnsCacheFillClaims result;
    result.cache = this;
    if (needed.empty() && to_claim.empty())
        return result;

    std::lock_guard lock(fills_mutex);
    for (const auto & key : needed)
    {
        auto it = fills.find(key);
        if (it != fills.end() && std::ranges::find(in_progress, it->second) == in_progress.end())
            in_progress.push_back(it->second);
    }

    if (!in_progress.empty() || to_claim.empty())
        return result;

    /// Allocated before claiming anything: a key claimed but not recorded in `result` would never be released.
    result.fill = std::allocate_shared<ColumnsCacheFill>(ServerOwnedAllocator<ColumnsCacheFill>{});
    result.keys.reserve(to_claim.size());

    /// The registry is the server's, whichever query grows it.
    ServerOwnedMemoryScope not_charged_to_query_or_user;
    for (const auto & key : to_claim)
    {
        if (fills.try_emplace(key, result.fill).second)
        {
            result.keys.push_back(key);
            ++claimed_keys;
        }
    }
    return result;
}

void ColumnsCache::releaseFills(ColumnsCacheFillClaims & claims)
{
    ServerOwnedMemoryScope not_charged_to_query_or_user;
    {
        std::lock_guard lock(fills_mutex);
        for (const auto & key : claims.keys)
        {
            chassert(fills.contains(key) && fills.at(key) == claims.fill);
            fills.erase(key);
        }
        claimed_keys -= claims.keys.size();
        ++released_fills;
    }

    {
        std::lock_guard lock(claims.fill->mutex);
        claims.fill->done = true;
    }
    claims.fill->done_cv.notify_all();
}

void ColumnsCache::waitForFills(const std::vector<ColumnsCacheFillPtr> & fills_to_wait, std::optional<UInt64> max_wait_ns)
{
    ProfileEvents::increment(ProfileEvents::ColumnsCacheFillWaits);
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ColumnsCacheFillWaitMicroseconds);
    CPULeaseParkGuard cpu_park;

    QueryStatusPtr query_status;
    if (auto query_context = CurrentThread::tryGetQueryContext())
        query_status = query_context->getProcessListElementSafe();

    using Clock = std::chrono::steady_clock;
    const auto deadline = max_wait_ns ? Clock::now() + std::chrono::nanoseconds(*max_wait_ns) : Clock::time_point::max();

    for (const auto & fill : fills_to_wait)
    {
        std::unique_lock lock(fill->mutex);
        /// In slices, to notice cancellation. Does not throw: the reader would take it for a broken part.
        while (!fill->done_cv.wait_until(lock, std::min(Clock::now() + std::chrono::milliseconds(100), deadline), [&] { return fill->done; }))
        {
            if (Clock::now() >= deadline)
            {
                ProfileEvents::increment(ProfileEvents::ColumnsCacheFillWaitTimeouts);
                return;
            }
            if (query_status && query_status->isKilled())
                return;
        }
    }
}

double ColumnsCache::readNanosecondsPerValue() const
{
    const double nanoseconds = read_nanoseconds_average.load(std::memory_order_relaxed);
    const double values = read_values_average.load(std::memory_order_relaxed);
    return nanoseconds > 0 && values > 0 ? nanoseconds / values : DEFAULT_READ_NANOSECONDS_PER_VALUE;
}

void ColumnsCache::recordRead(double nanoseconds, double values)
{
    read_nanoseconds_average.store(
        updateRunningAverage(read_nanoseconds_average.load(std::memory_order_relaxed), nanoseconds, 16), std::memory_order_relaxed);
    read_values_average.store(
        updateRunningAverage(read_values_average.load(std::memory_order_relaxed), values, 16), std::memory_order_relaxed);
}

ColumnsCacheFillClaims::ColumnsCacheFillClaims(ColumnsCacheFillClaims && other) noexcept
    : cache(other.cache), fill(std::move(other.fill)), keys(std::move(other.keys))
{
    other.keys.clear();
}

ColumnsCacheFillClaims::~ColumnsCacheFillClaims()
{
    if (!keys.empty())
        cache->releaseFills(*this);
}

void ColumnsCache::removeTable(const UUID & table_uuid)
{
    OperationInThread operation;
    /// An invalidation must not stop halfway, with the index and the shards out of step, see `setMany`.
    LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
    /// The memory of the cache is the server's, see `setMany`.
    ServerOwnedMemoryScope not_charged_to_query_or_user;

    /// Not under `index_mutex`: `maxSizeInBytes` of a shard takes the mutex of the shard.
    const bool disabled = shards.front()->maxSizeInBytes() == 0;

    std::vector<Key> keys_to_remove;
    {
        std::lock_guard lock(index_mutex);

        /// A zero-sized cache holds no entries, but readers that started while it was still
        /// enabled do hold a stamp and can insert once a config reload re-enables it, so the
        /// invalidation still has to be remembered. Advance the cache-wide stamp instead of a
        /// per-table one: it invalidates every stamp handed out so far just as well, and it
        /// keeps the per-table map from growing forever on a server where the cache is off.
        if (disabled)
        {
            global_generation = nextGeneration();
            table_generations.clear();
        }
        else
        {
            /// Advance the table's invalidation generation before clearing entries, so a
            /// deferred write from a reader that captured an older generation is rejected
            /// and cannot repopulate the cache with stale data after this invalidation.
            table_generations[table_uuid] = nextGeneration();
        }

        /// The index of the table is cleaned up in both cases: a cache that has just been
        /// disabled by a config reload has already evicted its entries, but the reload and
        /// this call can interleave, and an index bucket left behind would retain memory
        /// nothing accounts for.

        for (auto it = part_index.begin(); it != part_index.end();)
        {
            if (it->first.table_uuid != table_uuid)
            {
                ++it;
                continue;
            }

            for (const auto & [column_identity, stripes] : it->second)
                for (size_t stripe : stripes)
                    keys_to_remove.push_back(Key{column_identity, stripe});

            it = part_index.erase(it);
        }
    }

    removeFromShards(keys_to_remove);
}

void ColumnsCache::removePart(const UUID & table_uuid, const String & part_name)
{
    OperationInThread operation;
    /// An invalidation must not stop halfway, with the index and the shards out of step, see `setMany`.
    LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
    /// The memory of the cache is the server's, see `setMany`.
    ServerOwnedMemoryScope not_charged_to_query_or_user;

    /// No invalidation stamp is advanced here, see the declaration.
    std::vector<Key> keys_to_remove;
    {
        std::lock_guard lock(index_mutex);
        auto part_it = part_index.find(PartIdentifier{table_uuid, part_name});
        if (part_it == part_index.end())
            return;

        for (const auto & [column_identity, stripes] : part_it->second)
            for (size_t stripe : stripes)
                keys_to_remove.push_back(Key{column_identity, stripe});

        part_index.erase(part_it);
    }

    removeFromShards(keys_to_remove);
}

bool ColumnsCache::containsPart(const UUID & table_uuid, const String & part_name) const
{
    OperationInThread operation;

    std::lock_guard lock(index_mutex);
    return part_index.contains(PartIdentifier{table_uuid, part_name});
}

void ColumnsCache::clearAll()
{
    OperationInThread operation;
    /// An invalidation must not stop halfway, with the index and the shards out of step, see `setMany`.
    LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
    /// The memory of the cache is the server's, see `setMany`.
    ServerOwnedMemoryScope not_charged_to_query_or_user;

    {
        std::lock_guard lock(index_mutex);
        global_generation = nextGeneration();
        /// The new cache-wide stamp already invalidates every token captured so far, so the
        /// per-table stamps can be reclaimed instead of being kept forever.
        table_generations.clear();
    }

    recent_admitted.store(0, std::memory_order_relaxed);
    recent_evicted_unused.store(0, std::memory_order_relaxed);
    recent_admitted_bytes.store(0, std::memory_order_relaxed);
    recent_evicted_unused_bytes.store(0, std::memory_order_relaxed);
    admission_log2.store(0, std::memory_order_relaxed);

    /// A write that started before the stamp was advanced cannot land after this point:
    /// `setMany` checks the stamp again once its entries are in and removes them if it changed.
    ///
    /// The cache policies clear a shard without the eviction callback, so the stripes of the shard are
    /// erased from the index together with it, under the mutex of the shard and then `index_mutex`.
    /// A write that started after the stamp was advanced may record stripes at any time: those of a
    /// shard cleared before are kept with their entries, those of a shard cleared after go with them.
    /// Erased all at once before the shards, the index would keep the stripes recorded in between
    /// for entries that the clearing of their shards removes.
    for (size_t shard_index = 0; shard_index < shards.size(); ++shard_index)
    {
        shards[shard_index]->clearAndThen([&]
        {
            std::lock_guard lock(index_mutex);
            for (auto part_it = part_index.begin(); part_it != part_index.end();)
            {
                for (auto column_it = part_it->second.begin(); column_it != part_it->second.end();)
                {
                    std::erase_if(column_it->second, [&](size_t stripe)
                    {
                        return shardIndex(Key{column_it->first, stripe}) == shard_index;
                    });
                    if (column_it->second.empty())
                        column_it = part_it->second.erase(column_it);
                    else
                        ++column_it;
                }
                if (part_it->second.empty())
                    part_it = part_index.erase(part_it);
                else
                    ++part_it;
            }
        });

        if (on_shard_cleared_for_test)
            on_shard_cleared_for_test(shard_index);
    }
}

void ColumnsCache::setShardsMaxSize(size_t total_max_size_in_bytes)
{
    const size_t shard_max_size = (total_max_size_in_bytes + shards.size() - 1) / shards.size();
    for (auto & shard : shards)
        shard->setMaxSizeInBytes(shard_max_size);
    unreserved_shard_size.store(static_cast<size_t>(static_cast<double>(shard_max_size) * unreserved_share), std::memory_order_relaxed);
}

bool ColumnsCache::keepsEntry(const Key & key, size_t weight) const
{
    if (weight <= unreserved_shard_size.load(std::memory_order_relaxed))
        return true;
    return weight <= shards[shardIndex(key)]->maxSizeOfEntry(key);
}

void ColumnsCache::setEffectiveMaxSize(size_t max_size_in_bytes)
{
    effective_max_size_in_bytes.store(max_size_in_bytes, std::memory_order_relaxed);
    CurrentMetrics::set(CurrentMetrics::ColumnsCacheSizeLimit, max_size_in_bytes);
    setShardsMaxSize(max_size_in_bytes);
}

void ColumnsCache::setConfiguredMaxSizeInBytes(size_t max_size_in_bytes)
{
    /// Under `resize_mutex`, so a resize in progress, which computed its target from the old
    /// configured size, cannot put that target in effect after the new size. The allocations
    /// here must not reach `autoResize` from `MemoryTracker`: this thread already holds the mutex.
    MemoryTrackerBlockerInThread blocker(VariableContext::Global);
    std::lock_guard lock(resize_mutex);
    configured_max_size_in_bytes.store(max_size_in_bytes, std::memory_order_relaxed);
    setEffectiveMaxSize(max_size_in_bytes);
}

void ColumnsCache::setAutoResizeSettings(double free_memory_ratio_, Int64 history_window_ms_)
{
    free_memory_ratio.store(free_memory_ratio_, std::memory_order_relaxed);
    std::lock_guard lock(resize_mutex);
    history_window_ms = history_window_ms_;
}

size_t ColumnsCache::sizeInBytes() const
{
    size_t sum = 0;
    for (const auto & shard : shards)
        sum += shard->sizeInBytes();
    return sum;
}

size_t ColumnsCache::count() const
{
    size_t sum = 0;
    for (const auto & shard : shards)
        sum += shard->count();
    return sum;
}

bool ColumnsCache::autoResize(Int64 memory_usage_signed, size_t memory_limit)
{
    /// An allocation of an operation of the cache in this thread, which may hold the mutex the
    /// resize would take: it is left to the other means of `MemoryTracker`, stopping a query or
    /// the exception.
    if (operations_in_thread > 0)
        return false;

    /// This is called from `MemoryTracker` when an allocation is about to exceed the limit;
    /// anything allocated here must not be tracked, or it would end up right back there.
    /// The entries evicted below are the server's, and so is their release: a free under the
    /// blocker still reaches the global tracker, see `MemoryTracker::free`.
    MemoryTrackerBlockerInThread blocker(VariableContext::Global);

    const MemoryReleasedInThread released;

    /// Called periodically by `MemoryWorker`, so this is where the columns of evicted entries that
    /// queries no longer hold are released.
    parkedColumns().releaseUnused();

    /// One resize at a time: the periodic one and the ones from allocations that hit the limit
    /// can coincide, and a resize that finds another in progress has nothing to add to it.
    std::unique_lock lock(resize_mutex, std::try_to_lock);
    if (!lock.owns_lock())
        return false;

    const size_t configured_max_size = configured_max_size_in_bytes.load(std::memory_order_relaxed);
    const size_t cache_size = sizeInBytes();
    const size_t memory_usage = static_cast<size_t>(std::max<Int64>(memory_usage_signed, 0));
    const size_t usage_excluding_cache = memory_usage - std::min(cache_size, memory_usage);

    /// No limit: nothing to give memory back to.
    if (memory_limit == 0)
    {
        if (effective_max_size_in_bytes.load(std::memory_order_relaxed) != configured_max_size)
            setEffectiveMaxSize(configured_max_size);
        return true;
    }

    size_t peak = 0;
    if (history_window_ms <= 0)
    {
        peak = usage_excluding_cache;
    }
    else
    {
        /// The peak over the current and the previous window: a "leapfrogging" window that
        /// reacts to a rise at once and forgets a spike within two windows.
        const Int64 now_ms = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::steady_clock::now().time_since_epoch()).count();
        const Int64 bucket = now_ms / history_window_ms;
        if (bucket > current_history_bucket + 1)
            peak_memory_buckets[0] = peak_memory_buckets[1] = 0;
        else if (bucket == current_history_bucket + 1)
        {
            peak_memory_buckets[1] = peak_memory_buckets[0];
            peak_memory_buckets[0] = 0;
        }
        current_history_bucket = bucket;
        peak_memory_buckets[0] = std::max(peak_memory_buckets[0], usage_excluding_cache);
        peak = std::max(peak_memory_buckets[0], peak_memory_buckets[1]);
    }

    const double ratio = std::clamp(free_memory_ratio.load(std::memory_order_relaxed), 0.0, 1.0);
    const size_t reduced_limit = static_cast<size_t>(static_cast<double>(memory_limit) * (1.0 - ratio));
    const size_t target_size = std::min(configured_max_size, reduced_limit - std::min(peak, reduced_limit));

    const size_t previous_size = effective_max_size_in_bytes.load(std::memory_order_relaxed);
    if (target_size != previous_size)
    {
        LOG_TRACE(getLogger("ColumnsCache"),
            "Resizing the columns cache from {} to {} (configured {}): the server uses {} ({} without the cache, peak {}) of the limit {}",
            formatReadableSizeWithBinarySuffix(previous_size), formatReadableSizeWithBinarySuffix(target_size),
            formatReadableSizeWithBinarySuffix(configured_max_size), formatReadableSizeWithBinarySuffix(memory_usage),
            formatReadableSizeWithBinarySuffix(usage_excluding_cache), formatReadableSizeWithBinarySuffix(peak),
            formatReadableSizeWithBinarySuffix(memory_limit));
        setEffectiveMaxSize(target_size);
    }

    /// Only the memory actually deallocated counts, see `MemoryReleasedInThread`: an evicted entry that
    /// leaves the cache but not the memory must not let `MemoryTracker` accept an allocation over the limit.
    return memory_usage - std::min(released.get(), memory_usage) <= memory_limit;
}

std::vector<ColumnsCache::EntryMetadata> ColumnsCache::getAllEntriesMetadata()
{
    OperationInThread operation;

    std::vector<EntryMetadata> result;
    for (auto & shard : shards)
    {
        /// `dump()` returns a snapshot without changing the priorities of the entries, so the
        /// diagnostic query does not perturb the eviction order. The snapshot briefly holds the
        /// entries; only their metadata is kept.
        auto snapshot = shard->dump();
        result.reserve(result.size() + snapshot.size());
        for (const auto & item : snapshot)
        {
            if (!item.mapped)
                continue;
            const auto & entry = *item.mapped;
            /// `bytes` reports the memory the entry retains, the same quantity the cache is bounded
            /// by, so that the sum over `system.columns_cache` can be compared with
            /// `columns_cache_size`. See `ColumnsCacheWeightFunction`.
            /// An entry of several pieces is shown as a range of rows per piece, each with the bytes of its column; what
            /// the entry takes besides them is with the last one.
            const size_t bytes = ColumnsCacheWeightFunction{}(entry);
            const size_t num_runs = entry.numRuns();
            size_t bytes_left = bytes;
            for (size_t i = 0; i < num_runs; ++i)
            {
                const auto run = entry.getRun(i);
                const size_t run_bytes = i + 1 == num_runs
                    ? bytes_left
                    : std::min(bytes_left, entry.pieces[i]->column->allocatedBytes() + ColumnsCacheWeightFunction::PIECE_OVERHEAD);
                bytes_left -= run_bytes;
                result.push_back(EntryMetadata{entry.table_uuid, entry.part_name, entry.column_name, entry.source, run.row_begin, run.rows, run_bytes});
            }
        }
    }
    return result;
}

}
