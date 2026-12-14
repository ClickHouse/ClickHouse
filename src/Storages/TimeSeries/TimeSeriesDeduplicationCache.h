#pragma once

#include <Common/CacheBase.h>
#include <Common/CurrentMetrics.h>
#include <Common/HashTable/Hash.h>
#include <Common/PODArray.h>
#include <Common/PaddedSpan.h>
#include <Common/ProfileEvents.h>
#include <base/types.h>

#include <atomic>
#include <chrono>
#include <functional>
#include <memory>
#include <span>
#include <unordered_map>
#include <utility>
#include <vector>


namespace DB
{
class Block;

/// The latest row written for a key and the time when its entry expires.
struct TimeSeriesDeduplicationWrittenRow
{
    UInt128 row_hash{};
    std::chrono::steady_clock::time_point expiration_time{};
};

struct TimeSeriesDeduplicationWrittenRowWeight
{
    /// The approximate heap footprint of one entry: the node of the hash map with the key and the cell of the cache policy,
    /// the node of the recency list with the key, and the shared value with its control block.
    static constexpr size_t APPROXIMATE_ENTRY_SIZE
        = (sizeof(UInt128) + 6 * sizeof(void *))
        + (sizeof(UInt128) + 2 * sizeof(void *))
        + (sizeof(TimeSeriesDeduplicationWrittenRow) + 3 * sizeof(void *));

    size_t operator()(const TimeSeriesDeduplicationWrittenRow &) const { return APPROXIMATE_ENTRY_SIZE; }
};

/// Server-owned SLRU backing cache shared by `TimeSeriesDeduplicationCache` handles (or owned privately for explicit per-table limits).
class TimeSeriesTagsDeduplicationCache
    : public CacheBase<UInt128, TimeSeriesDeduplicationWrittenRow, UInt128TrivialHash, TimeSeriesDeduplicationWrittenRowWeight>
{
public:
    using Base = CacheBase<UInt128, TimeSeriesDeduplicationWrittenRow, UInt128TrivialHash, TimeSeriesDeduplicationWrittenRowWeight>;

    TimeSeriesTagsDeduplicationCache(
        CurrentMetrics::Metric bytes_metric,
        CurrentMetrics::Metric entries_metric,
        size_t max_size_bytes)
        : Base(bytes_metric, entries_metric, max_size_bytes)
    {
        markServerOwned();
    }
};

using TimeSeriesTagsDeduplicationCachePtr = std::shared_ptr<TimeSeriesTagsDeduplicationCache>;

/// Remembers the rows recently written to a target table of a TimeSeries table, so that the same rows
/// aren't written with every insert (the description of a metric family and the tags of a time series arrive with every scrape).
///
/// A row is identified by its key column, and the cache remembers the latest row of each key as the hash of all its values.
/// A row with a changed value is written and replaces the remembered one, so the target table gets the changes in their order.
/// Collapsing the duplicates is the job of the target table's engine (`ReplacingMergeTree` or `AggregatingMergeTree`).
///
/// An entry expires when its lifetime has passed since the row was written, hits don't prolong it. The actual lifetime of an entry
/// is uniformly random in the range `[0.8 * expiration_seconds, expiration_seconds]`, so the rows written together aren't all
/// written again at the same moment. So every row is written again at least once per expiration period, and any difference
/// between the cache and the table disappears within that period.
/// When the cache is full, the entries used only once are evicted first, then the least recently used ones (the `SLRU` policy).
/// The size of the cache is estimated from the number of entries.
///
/// The cache is local to the server and doesn't notice direct changes to the target table.
/// `SYSTEM DROP TIME SERIES CACHES` clears it without waiting for the expiration.
class TimeSeriesDeduplicationCache
{
public:
    using KeyHash = UInt128;
    using RowHash = UInt128;

    /// The rows which one insert is going to write, mapping the key of a row to the hash of its latest values. They are kept
    /// apart from the cache until the insert is finished, because a failed insert must not make the next inserts skip its rows.
    /// The map holds at most as many rows as the cache. When a block overflows it, the keys of the block's last written rows are
    /// forgotten and removed from the cache too, so that an older row of such a key isn't skipped when it's written again.
    using PendingRows = std::unordered_map<KeyHash, RowHash, UInt128TrivialHash>;

    using TimePoint = std::chrono::steady_clock::time_point;

    /// The source of the current time, replaceable by tests. An empty function uses the steady clock.
    using Clock = std::function<TimePoint()>;

    TimeSeriesDeduplicationCache(
        size_t max_size_bytes_,
        UInt64 expiration_seconds_,
        CurrentMetrics::Metric entries_metric,
        CurrentMetrics::Metric bytes_metric,
        ProfileEvents::Event hits_event_,
        ProfileEvents::Event misses_event_,
        Clock clock_ = {});

    TimeSeriesDeduplicationCache(
        TimeSeriesTagsDeduplicationCachePtr shared_cache_,
        UInt64 expiration_seconds_,
        ProfileEvents::Event hits_event_,
        ProfileEvents::Event misses_event_,
        Clock clock_ = {});

    /// Returns `block` without the rows already written by earlier inserts (found in the cache) and without the rows pending
    /// in the same insert (found in `pending_rows`). A row is identified by the column `key_column_index` and counts as the same
    /// only if all its values are equal. The other rows are added to `pending_rows`, pass them to `markRowsAsWritten`
    /// after they are written.
    /// The rows with `filter[row] == 0` (if `filter` is passed) are removed too, without being looked up.
    Block filterOutWrittenRows(const Block & block, size_t key_column_index, PendingRows & pending_rows, PaddedPODArray<UInt8> filter = {});

    /// The same for rows identified by two columns together.
    Block filterOutWrittenRows(
        const Block & block, std::pair<size_t, size_t> key_column_indices, PendingRows & pending_rows, PaddedPODArray<UInt8> filter = {});

    /// Moves the pending rows to the cache, so that `filterOutWrittenRows` skips them next time, and leaves `pending_rows` empty.
    /// Called after the pending rows have been written to the table.
    void markRowsAsWritten(PendingRows && pending_rows);

private:
    using WrittenRow = TimeSeriesDeduplicationWrittenRow;
    using Cache = TimeSeriesTagsDeduplicationCache;
    static constexpr size_t APPROXIMATE_ENTRY_SIZE = TimeSeriesDeduplicationWrittenRowWeight::APPROXIMATE_ENTRY_SIZE;

    /// A row of a block passing the filter, with the hash of its key and the hash of all its values.
    struct HashedRow
    {
        KeyHash key_hash;
        RowHash row_hash;
        size_t row_in_filter;
    };
    using HashedRows = std::vector<HashedRow>;

    /// The entries of the cache for the keys of `HashedRows`, in the same order. An entry is null if the key isn't in the cache.
    using WrittenRows = std::vector<Cache::MappedPtr>;

    /// Implements `filterOutWrittenRows` for rows identified by the columns `key_column_indices` together.
    Block filterOutWrittenRowsImpl(
        const Block & block, std::span<const size_t> key_column_indices, PendingRows & pending_rows, PaddedPODArray<UInt8> filter);

    /// Resets `filter` for the rows of `block` already written or pending, and adds the other rows passing the filter
    /// to `pending_rows`, which is then trimmed to the capacity of the cache. Returns the number of rows passing the filter.
    size_t excludeWrittenRowsFromFilter(
        const Block & block, std::span<const size_t> key_column_indices, PaddedPODArray<UInt8> & filter, PendingRows & pending_rows);

    /// Calculates the hashes of the rows of `block` passing `filter`.
    HashedRows hashRows(const Block & block, std::span<const size_t> key_column_indices, PaddedSpan<const UInt8> filter) const;

    /// Resets `filter` for the duplicate rows and returns the number of such duplicate rows.
    /// A row is considered a duplicate in one of the following cases:
    /// - its key is already pending in this insert and the row is the same as the pending row;
    /// - its key isn't pending and the row is the same as the row written by an earlier insert (the entry in `written_rows`),
    ///   and that entry hasn't expired.
    /// Each other row becomes the pending row.
    size_t excludeDuplicateRowsFromFilter(
        const HashedRows & hashed_rows,
        const WrittenRows & written_rows,
        PaddedPODArray<UInt8> & filter,
        PendingRows & pending_rows) const;

    /// Trims `pending_rows` to the capacity of the cache, starting from the keys of the last written rows of the block
    /// (the rows passing `filter`). The trimmed keys are removed from the cache too, see `PendingRows`.
    void trimPendingRows(
        const HashedRows & hashed_rows,
        const WrittenRows & written_rows,
        PendingRows & pending_rows,
        PaddedSpan<const UInt8> filter);

    /// Whether `written_row` has expired: such an entry doesn't make a row a duplicate.
    bool isExpired(const WrittenRow & written_row, TimePoint now) const;

    /// The time when an entry written at `now` expires: `lifetime_ratio` of the expiration period after `now`.
    TimePoint getExpirationTime(TimePoint now, Float64 lifetime_ratio) const;

    TimePoint currentTime() const;

    TimeSeriesTagsDeduplicationCachePtr cache;
    const UInt64 scope_id;
    const UInt64 expiration_seconds;
    const size_t max_pending_rows;
    const ProfileEvents::Event hits_event;
    const ProfileEvents::Event misses_event;
    const Clock clock;
};

using TimeSeriesDeduplicationCachePtr = std::shared_ptr<TimeSeriesDeduplicationCache>;

}
