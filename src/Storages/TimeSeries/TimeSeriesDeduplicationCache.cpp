#include <Storages/TimeSeries/TimeSeriesDeduplicationCache.h>

#include <Columns/ColumnsCommon.h>
#include <Columns/IColumn.h>
#include <Common/PODArray.h>
#include <Common/SipHash.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/thread_local_rng.h>
#include <Core/Block.h>

#include <algorithm>
#include <array>
#include <bit>
#include <mutex>
#include <random>

#include <boost/intrusive/list.hpp>


namespace DB
{

namespace
{
    /// An entry lives at least this part of the expiration period: the rest is cut off by a random amount,
    /// so the rows written together don't expire together.
    constexpr Float64 MIN_LIFETIME_RATIO = 0.8;

    /// Returns `block` without the rows filtered out, `num_passed_rows` is the number of rows passing the filter.
    Block applyFilter(const Block & block, PaddedSpan<const UInt8> filter, size_t num_passed_rows)
    {
        if (num_passed_rows == block.rows())
            return block;
        if (!num_passed_rows)
            return block.cloneEmpty();

        Columns filtered_columns;
        filtered_columns.reserve(block.columns());
        for (const auto & column : block)
            filtered_columns.push_back(column.column->filter(filter, num_passed_rows));
        return block.cloneWithColumns(filtered_columns);
    }
}

/// Each shard has its own mutex and the two queues of `SLRU`. Keep the row and links in the
/// hash table node. Copying a fixed-size `WrittenRow` while locked lets a reader release the lock
/// without retaining a reference to a node which another writer might immediately reuse.
struct TimeSeriesDeduplicationCache::Shard
{
private:
    struct Entry : boost::intrusive::list_base_hook<>
    {
        KeyHash key{};
        WrittenRow row;
        bool is_protected = false;
    };

public:
    Shard(size_t capacity_, CurrentMetrics::Metric entries_metric_, CurrentMetrics::Metric bytes_metric_)
        : capacity(capacity_), entries_metric(entries_metric_, 0), bytes_metric(bytes_metric_, 0)
    {
    }

    void getMany(const HashedRows & rows, std::span<const size_t> positions, WrittenRows & result)
    {
        std::lock_guard lock(mutex);
        for (size_t i : positions)
        {
            auto it = entries.find(rows[i].key_hash);
            if (it == entries.end())
                continue;

            touch(it->second);
            result[i] = it->second.row;
        }
    }

    using Batch = VectorWithMemoryTracking<std::pair<KeyHash, WrittenRow>>;

    void setMany(const Batch & batch)
    {
        if (!capacity)
            return;

        std::lock_guard lock(mutex);
        for (const auto & [key, row] : batch)
        {
            auto it = entries.find(key);
            if (it != entries.end())
            {
                it->second.row = row;
                touch(it->second);
                continue;
            }

            if (entries.size() == capacity)
            {
                /// At most half the entries are protected. Recycle the oldest probationary node
                /// without freeing and allocating a node for every miss in a full cache.
                auto victim = std::as_const(entries).find(probationary.front().key);
                probationary.pop_front();
                auto node = entries.extract(victim);
                node.key() = key;
                it = entries.insert(std::move(node)).position;
            }
            else
            {
                it = entries.try_emplace(key).first;
                entries_metric.add();
                bytes_metric.add(APPROXIMATE_ENTRY_SIZE);
            }

            it->second.key = key;
            it->second.row = row;
            probationary.push_back(it->second);
        }
    }

    void remove(KeyHash key)
    {
        std::lock_guard lock(mutex);
        auto it = entries.find(key);
        if (it == entries.end())
            return;

        auto & entry = it->second;
        auto & queue = entry.is_protected ? protected_queue : probationary;
        queue.erase(queue.iterator_to(entry));
        entries.erase(it);
        entries_metric.sub();
        bytes_metric.sub(APPROXIMATE_ENTRY_SIZE);
    }

private:
    const size_t capacity;
    std::mutex mutex;
    CurrentMetrics::Increment entries_metric TSA_GUARDED_BY(mutex);
    CurrentMetrics::Increment bytes_metric TSA_GUARDED_BY(mutex);

    /// Node addresses survive a rehash. Destroy the lists before their nodes.
    UnorderedMapWithMemoryTracking<KeyHash, Entry, UInt128TrivialHash> entries TSA_GUARDED_BY(mutex);
    boost::intrusive::list<Entry> probationary TSA_GUARDED_BY(mutex);
    boost::intrusive::list<Entry> protected_queue TSA_GUARDED_BY(mutex);

    void touch(Entry & entry) TSA_REQUIRES(mutex)
    {
        auto & queue = entry.is_protected ? protected_queue : probationary;
        protected_queue.splice(protected_queue.end(), queue, queue.iterator_to(entry));
        entry.is_protected = true;
        if (protected_queue.size() > capacity / 2)
        {
            protected_queue.front().is_protected = false;
            probationary.splice(probationary.end(), protected_queue, protected_queue.begin());
        }
    }
};

TimeSeriesDeduplicationCache::~TimeSeriesDeduplicationCache() = default;

TimeSeriesDeduplicationCache::TimeSeriesDeduplicationCache(
    size_t max_size_bytes_,
    UInt64 expiration_seconds_,
    CurrentMetrics::Metric entries_metric,
    CurrentMetrics::Metric bytes_metric,
    ProfileEvents::Event hits_event_,
    ProfileEvents::Event misses_event_,
    Clock clock_)
    : expiration_seconds(expiration_seconds_)
    , max_pending_rows(max_size_bytes_ / APPROXIMATE_ENTRY_SIZE)
    , hits_event(hits_event_)
    , misses_event(misses_event_)
    , clock(std::move(clock_))
{
    /// Use powers of two for `shardIndex`. Keep at least a few thousand entries per shard
    /// when splitting a cache so that uneven hash distribution wastes little capacity.
    constexpr size_t min_entries_per_shard = 4096;
    const size_t num_shards = std::bit_floor(std::clamp(max_pending_rows / min_entries_per_shard, 1uz, MAX_SHARDS));
    shards.reserve(num_shards);
    for (size_t i = 0; i != num_shards; ++i)
    {
        /// Divide in whole entries so the per-shard limits add up to the original capacity.
        const size_t entries = max_pending_rows / num_shards + (i < max_pending_rows % num_shards);
        shards.push_back(std::make_unique<Shard>(entries, entries_metric, bytes_metric));
    }
}

TimeSeriesDeduplicationCache::TimePoint TimeSeriesDeduplicationCache::currentTime() const
{
    return clock ? clock() : std::chrono::steady_clock::now();
}

Block TimeSeriesDeduplicationCache::filterOutWrittenRows(
    const Block & block, size_t key_column_index, PendingRows & pending_rows, PaddedPODArray<UInt8> filter)
{
    const size_t indices[] = {key_column_index};
    return filterOutWrittenRowsImpl(block, indices, pending_rows, std::move(filter));
}

Block TimeSeriesDeduplicationCache::filterOutWrittenRows(
    const Block & block, std::pair<size_t, size_t> key_column_indices, PendingRows & pending_rows, PaddedPODArray<UInt8> filter)
{
    const size_t indices[] = {key_column_indices.first, key_column_indices.second};
    return filterOutWrittenRowsImpl(block, indices, pending_rows, std::move(filter));
}

Block TimeSeriesDeduplicationCache::filterOutWrittenRowsImpl(
    const Block & block, std::span<const size_t> key_column_indices, PendingRows & pending_rows, PaddedPODArray<UInt8> filter)
{
    size_t num_rows = block.rows();
    if (num_rows == 0)
        return block.cloneEmpty();

    if (!filter.empty() && (countBytesInFilter(filter) == 0))
        return block.cloneEmpty();

    if (filter.empty())
        filter.resize_fill(num_rows, true);
    chassert(filter.size() == num_rows);

    size_t num_passed_rows = excludeWrittenRowsFromFilter(block, key_column_indices, filter, pending_rows);
    return applyFilter(block, filter, num_passed_rows);
}

size_t TimeSeriesDeduplicationCache::excludeWrittenRowsFromFilter(
    const Block & block, std::span<const size_t> key_column_indices, PaddedPODArray<UInt8> & filter, PendingRows & pending_rows)
{
    auto hashed_rows = hashRows(block, key_column_indices, filter);
    auto written_rows = getWrittenRows(hashed_rows);

    size_t num_hits = excludeDuplicateRowsFromFilter(hashed_rows, written_rows, filter, pending_rows);
    trimPendingRows(hashed_rows, written_rows, pending_rows, filter);

    size_t num_misses = hashed_rows.size() - num_hits;
    ProfileEvents::increment(hits_event, num_hits);
    ProfileEvents::increment(misses_event, num_misses);
    return num_misses;
}

TimeSeriesDeduplicationCache::WrittenRows TimeSeriesDeduplicationCache::getWrittenRows(const HashedRows & hashed_rows)
{
    /// Acquire one lock at a time. Write results at their original positions because a key
    /// may change more than once in one block, and trimming also depends on row order.
    std::array<VectorWithMemoryTracking<size_t>, MAX_SHARDS> positions;
    for (size_t i = 0; i != shards.size(); ++i)
        positions[i].reserve(hashed_rows.size() / shards.size());
    for (size_t i = 0; i != hashed_rows.size(); ++i)
        positions[shardIndex(hashed_rows[i].key_hash)].push_back(i);

    WrittenRows result(hashed_rows.size());
    for (size_t i = 0; i != shards.size(); ++i)
    {
        if (!positions[i].empty())
            shards[i]->getMany(hashed_rows, positions[i], result);
    }
    return result;
}

TimeSeriesDeduplicationCache::HashedRows TimeSeriesDeduplicationCache::hashRows(
    const Block & block, std::span<const size_t> key_column_indices, PaddedSpan<const UInt8> filter)
{
    size_t num_rows = block.rows();
    HashedRows hashed_rows;
    hashed_rows.reserve(num_rows);

    for (size_t row = 0; row != num_rows; ++row)
    {
        if (!filter[row])
            continue;

        SipHash key_hash_calculator;
        for (size_t key_column_index : key_column_indices)
            block.getByPosition(key_column_index).column->updateHashWithValue(row, key_hash_calculator);

        SipHash row_hash_calculator;
        for (const auto & column : block)
            column.column->updateHashWithValue(row, row_hash_calculator);

        hashed_rows.push_back({.key_hash = key_hash_calculator.get128(), .row_hash = row_hash_calculator.get128(), .row_in_filter = row});
    }
    return hashed_rows;
}

size_t TimeSeriesDeduplicationCache::excludeDuplicateRowsFromFilter(
    const HashedRows & hashed_rows, const WrittenRows & written_rows, PaddedPODArray<UInt8> & filter, PendingRows & pending_rows) const
{
    size_t num_excluded_rows = 0;
    auto now = currentTime();

    for (size_t i = 0; i != hashed_rows.size(); ++i)
    {
        const auto & [key_hash, row_hash, row_in_filter] = hashed_rows[i];

        /// The row of a key pending in this insert is compared with the pending row, not with the row written by an earlier insert.
        auto pending_it = pending_rows.find(key_hash);
        if (pending_it != pending_rows.end())
        {
            auto & pending_row_hash = pending_it->second;
            if (pending_row_hash == row_hash)
            {
                /// The same row is already pending, so it's skipped.
                filter[row_in_filter] = false;
                ++num_excluded_rows;
            }
            else
            {
                /// The row has other values than the pending row of the key, so it's written and becomes the pending row.
                pending_row_hash = row_hash;
            }
            continue;
        }

        /// The same row was written by an earlier insert and its entry hasn't expired, so it's skipped.
        const auto & written_row = written_rows[i];
        if (written_row && (written_row->row_hash == row_hash) && !isExpired(*written_row, now))
        {
            filter[row_in_filter] = false;
            ++num_excluded_rows;
            continue;
        }

        /// The row is new or its values have changed, so it's written and becomes the pending row of the key.
        pending_rows.emplace(key_hash, row_hash);
    }

    return num_excluded_rows;
}

void TimeSeriesDeduplicationCache::trimPendingRows(
    const HashedRows & hashed_rows, const WrittenRows & written_rows, PendingRows & pending_rows, PaddedSpan<const UInt8> filter)
{
    /// The map is capped by the capacity of the cache, see PendingRows.
    for (size_t i = hashed_rows.size(); (i > 0) && (pending_rows.size() > max_pending_rows); --i)
    {
        const auto & hashed_row = hashed_rows[i - 1];

        /// A duplicate row doesn't count, a key is forgotten by its last written row.
        if (!filter[hashed_row.row_in_filter])
            continue;

        if (pending_rows.erase(hashed_row.key_hash) && written_rows[i - 1])
            shards[shardIndex(hashed_row.key_hash)]->remove(hashed_row.key_hash);
    }
}

TimeSeriesDeduplicationCache::TimePoint TimeSeriesDeduplicationCache::getExpirationTime(TimePoint now, Float64 lifetime_ratio) const
{
    /// `steady_clock` counts nanoseconds in `Int64`, so an expiration period which doesn't fit means the entry never expires.
    auto max_lifetime_seconds = std::chrono::duration_cast<std::chrono::seconds>(TimePoint::max() - now).count();
    if (expiration_seconds >= static_cast<UInt64>(max_lifetime_seconds))
        return TimePoint::max();

    std::chrono::duration<Float64> lifetime{static_cast<Float64>(expiration_seconds) * lifetime_ratio};
    return now + std::chrono::duration_cast<TimePoint::duration>(lifetime);
}

bool TimeSeriesDeduplicationCache::isExpired(const WrittenRow & written_row, TimePoint now) const
{
    return now >= written_row.expiration_time;
}

void TimeSeriesDeduplicationCache::markRowsAsWritten(PendingRows && pending_rows_)
{
    PendingRows pending_rows = std::move(pending_rows_);

    std::array<Shard::Batch, MAX_SHARDS> batches;
    for (size_t i = 0; i != shards.size(); ++i)
        batches[i].reserve(pending_rows.size() / shards.size());

    /// A row already in the cache is replaced: either its values have changed, or a concurrent insert has just written the same
    /// row, and then the time of writing is correct anyway.
    auto now = currentTime();
    std::uniform_real_distribution<Float64> lifetime_ratio_distribution(MIN_LIFETIME_RATIO, 1);
    for (const auto & [key_hash, row_hash] : pending_rows)
    {
        Float64 lifetime_ratio = lifetime_ratio_distribution(thread_local_rng);
        batches[shardIndex(key_hash)].emplace_back(
            key_hash, WrittenRow{.row_hash = row_hash, .expiration_time = getExpirationTime(now, lifetime_ratio)});
    }

    for (size_t i = 0; i != shards.size(); ++i)
    {
        if (!batches[i].empty())
            shards[i]->setMany(batches[i]);
    }
}

}
