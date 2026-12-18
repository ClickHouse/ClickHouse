#include <Storages/TimeSeries/TimeSeriesDeduplicationCache.h>

#include <Columns/ColumnsCommon.h>
#include <Columns/IColumn.h>
#include <Common/PODArray.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/SipHash.h>
#include <Common/thread_local_rng.h>
#include <Core/Block.h>
#include <base/scope_guard.h>

#include <atomic>
#include <random>


namespace DB
{

namespace
{
    /// An entry lives at least this part of the expiration period: the rest is cut off by a random amount,
    /// so the rows written together don't expire together.
    constexpr Float64 MIN_LIFETIME_RATIO = 0.8;

    UInt64 allocateScopeId()
    {
        static std::atomic<UInt64> next_scope_id{1};
        return next_scope_id.fetch_add(1, std::memory_order_relaxed);
    }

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

TimeSeriesDeduplicationCache::TimeSeriesDeduplicationCache(
    size_t max_size_bytes_,
    UInt64 expiration_seconds_,
    CurrentMetrics::Metric entries_metric,
    CurrentMetrics::Metric bytes_metric,
    ProfileEvents::Event hits_event_,
    ProfileEvents::Event misses_event_,
    Clock clock_)
    : private_cache(std::in_place, bytes_metric, entries_metric, max_size_bytes_)
    , scope_id(0)
    , expiration_seconds(expiration_seconds_)
    , max_pending_rows(max_size_bytes_ / TimeSeriesDeduplicationWrittenRowWeight<KeyHash>::APPROXIMATE_ENTRY_SIZE)
    , hits_event(hits_event_)
    , misses_event(misses_event_)
    , clock(std::move(clock_))
{
    private_cache->markServerOwned();
}

TimeSeriesDeduplicationCache::TimeSeriesDeduplicationCache(
    TimeSeriesTagsDeduplicationCachePtr shared_cache_,
    UInt64 expiration_seconds_,
    ProfileEvents::Event hits_event_,
    ProfileEvents::Event misses_event_,
    Clock clock_)
    : shared_cache(std::move(shared_cache_))
    , scope_id(allocateScopeId())
    , expiration_seconds(expiration_seconds_)
    , max_pending_rows(shared_cache->maxSizeInBytes() / TimeSeriesTagsDeduplicationCache::APPROXIMATE_ENTRY_SIZE)
    , hits_event(hits_event_)
    , misses_event(misses_event_)
    , clock(std::move(clock_))
{
}

TimeSeriesDeduplicationCache::~TimeSeriesDeduplicationCache()
{
    invalidate();
}

void TimeSeriesDeduplicationCache::invalidate()
{
    invalidated.store(true, std::memory_order_seq_cst);
    if (shared_cache && has_written.exchange(false, std::memory_order_seq_cst))
        shared_cache->removeScope(scope_id);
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

    WrittenRows written_rows;
    if (shared_cache)
    {
        std::vector<TimeSeriesTagsCacheKey> keys;
        keys.reserve(hashed_rows.size());
        for (const auto & hashed_row : hashed_rows)
            keys.push_back(TimeSeriesTagsCacheKey{.scope_id = scope_id, .key_hash = hashed_row.key_hash});
        written_rows = shared_cache->getMany(keys);
    }
    else
    {
        std::vector<KeyHash> key_hashes;
        key_hashes.reserve(hashed_rows.size());
        for (const auto & hashed_row : hashed_rows)
            key_hashes.push_back(hashed_row.key_hash);
        written_rows = private_cache->getMany(key_hashes);
    }

    size_t num_hits = excludeDuplicateRowsFromFilter(hashed_rows, written_rows, filter, pending_rows);
    trimPendingRows(hashed_rows, written_rows, pending_rows, filter);

    size_t num_misses = hashed_rows.size() - num_hits;
    ProfileEvents::increment(hits_event, num_hits);
    ProfileEvents::increment(misses_event, num_misses);
    return num_misses;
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
        {
            if (shared_cache)
                shared_cache->remove(TimeSeriesTagsCacheKey{.scope_id = scope_id, .key_hash = hashed_row.key_hash});
            else
                private_cache->remove(hashed_row.key_hash);
        }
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
    if (pending_rows.empty())
        return;

    if (shared_cache)
    {
        if (invalidated.load(std::memory_order_seq_cst))
            return;

        std::vector<TimeSeriesTagsCacheKey> keys;
        std::vector<WrittenRowPtr> written_rows;
        keys.reserve(pending_rows.size());
        written_rows.reserve(pending_rows.size());

        auto now = currentTime();
        std::uniform_real_distribution<Float64> lifetime_ratio_distribution(MIN_LIFETIME_RATIO, 1);
        for (const auto & [key_hash, row_hash] : pending_rows)
        {
            Float64 lifetime_ratio = lifetime_ratio_distribution(thread_local_rng);
            keys.push_back(TimeSeriesTagsCacheKey{.scope_id = scope_id, .key_hash = key_hash});
            written_rows.push_back(makeServerOwned<WrittenRow>(
                WrittenRow{.row_hash = row_hash, .expiration_time = getExpirationTime(now, lifetime_ratio)}));
        }

        if (invalidated.load(std::memory_order_seq_cst))
            return;

        has_written.store(true, std::memory_order_seq_cst);
        SCOPE_EXIT({
            if (invalidated.load(std::memory_order_seq_cst))
                shared_cache->removeScope(scope_id);
        });

        shared_cache->setMany(keys, written_rows);
        return;
    }

    std::vector<KeyHash> key_hashes;
    std::vector<WrittenRowPtr> written_rows;
    key_hashes.reserve(pending_rows.size());
    written_rows.reserve(pending_rows.size());

    /// A row already in the cache is replaced: either its values have changed, or a concurrent insert has just written the same
    /// row, and then the time of writing is correct anyway.
    auto now = currentTime();
    std::uniform_real_distribution<Float64> lifetime_ratio_distribution(MIN_LIFETIME_RATIO, 1);
    for (const auto & [key_hash, row_hash] : pending_rows)
    {
        Float64 lifetime_ratio = lifetime_ratio_distribution(thread_local_rng);
        key_hashes.push_back(key_hash);
        written_rows.push_back(makeServerOwned<WrittenRow>(
            WrittenRow{.row_hash = row_hash, .expiration_time = getExpirationTime(now, lifetime_ratio)}));
    }

    private_cache->setMany(key_hashes, written_rows);
}

}
