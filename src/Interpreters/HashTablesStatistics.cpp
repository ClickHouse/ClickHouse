#include <Interpreters/HashTablesStatistics.h>

#include <Columns/IColumn.h>
#include <Core/Block.h>
#include <DataTypes/IDataType.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/logger_useful.h>
#include <base/unit.h>
#include <Poco/Logger.h>

#include <algorithm>
#include <limits>

namespace CurrentMetrics
{
    extern const Metric HashTableStatsTopKCandidateBytes;
}

namespace DB
{

std::optional<TopKCandidateEntry> TopKCandidateEntry::tryCreate(const Block & keys, bool learned, size_t max_weight)
{
    /// Skip a large copy that cannot fit. The new columns may reserve extra space, so check their
    /// actual weight too before an oversized entry can evict other queries' candidates.
    if (sizeof(TopKCandidateEntry) + keys.bytes() > max_weight)
        return {};

    /// A range insertion can share a dictionary with the query. Copy the keys into fresh columns
    /// while charging their storage to the server, which also owns their final release.
    ServerOwnedMemoryScope scope;
    auto copy = makeServerOwned<Block>();
    for (const auto & key : keys)
    {
        auto column = key.type->createColumn();
        for (size_t i = 0; i < key.column->size(); ++i)
            column->insertFrom(*key.column, i);
        copy->insert({std::move(column), key.type, key.name});
    }

    TopKCandidateEntry entry{std::move(copy), learned};
    if (entry.weight() > max_weight)
        return {};
    return entry;
}

std::string TopKCandidateEntry::dump() const
{
    return fmt::format("candidates={}, bytes={}, learned={}", keys->rows(), weight(), learned);
}

size_t TopKCandidateEntry::weight() const
{
    return sizeof(TopKCandidateEntry) + keys->allocatedBytes();
}

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

template <typename Entry>
std::optional<Entry> HashTablesStatistics<Entry>::getSizeHint(const Params & params)
{
    if (!params.isCollectionAndUseEnabled())
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Collection and use of the statistics should be enabled.");

    const auto cache = getHashTableStatsCache(params);
    if (!cache)
        return std::nullopt;

    if (const auto hint = cache->get(params.key))
    {
        LOG_TRACE(getLogger("HashTablesStatistics"), "An entry for key={} found in cache: {}", params.key, hint->dump());
        return *hint;
    }
    return std::nullopt;
}

/// Collection and use of the statistics should be enabled.
template <typename Entry>
void HashTablesStatistics<Entry>::update(const Entry & new_entry, const Params & params)
{
    if (!params.isCollectionAndUseEnabled())
        throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Collection and use of the statistics should be enabled.");

    const auto cache = getHashTableStatsCache(params);
    if (!cache)
        return;

    std::lock_guard lock(update_mutex);
    const auto hint = cache->get(params.key);
    // We'll maintain the maximum among all the observed values until another prediction is much lower (that should indicate some change)
    if (!hint || hint->shouldBeUpdated(new_entry))
    {
        auto entry = makeServerOwned<Entry>(new_entry);
        if constexpr (requires { hint->merge(new_entry); })
        {
            if (hint)
                *entry = hint->merge(new_entry);
        }
        LOG_TRACE(getLogger("HashTablesStatistics"), "Statistics updated for key={}: {}", params.key, entry->dump());
        cache->set(params.key, entry);
    }
}

template <typename Entry>
size_t HashTablesStatistics<Entry>::maxEntryWeight(const Params & params)
{
    const auto cache = getHashTableStatsCache(params);
    return cache ? cache->maxSizeInBytes() : 0;
}

template <typename Entry>
std::optional<HashTablesCacheStatistics> HashTablesStatistics<Entry>::getCacheStats() const
{
    std::lock_guard lock(mutex);
    if (hash_table_stats)
    {
        size_t hits = 0;
        size_t misses = 0;
        hash_table_stats->getStats(hits, misses);
        return DB::HashTablesCacheStatistics{.entries = hash_table_stats->count(), .hits = hits, .misses = misses};
    }
    return std::nullopt;
}

template <typename Entry>
HashTablesStatistics<Entry>::CachePtr HashTablesStatistics<Entry>::getHashTableStatsCache(const Params & params)
{
    std::lock_guard lock(mutex);
    if (!hash_table_stats)
    {
        /// The capacity of this process-wide cache is fixed when the first query that touches it
        /// creates it, so a caller with `max_entries_for_hash_table_stats = 0` must not create it:
        /// a zero-capacity cache evicts every insertion immediately and misses every lookup, which
        /// would silently disable the statistics for every later query in the process, whatever
        /// the settings of that query. Report "no statistics" for such a caller instead and leave
        /// the creation to a caller that is actually configured to keep entries.
        if (params.max_entries_for_hash_table_stats == 0)
            return nullptr;

        const size_t capacity = params.max_entries_for_hash_table_stats;
        if constexpr (std::is_same_v<Entry, TopKCandidateEntry>)
        {
            /// Budget a thousand 64-bit keys per entry on average. A longer list or wider keys
            /// can use the space of several short lists, subject to the same entry limit.
            constexpr size_t bytes_per_entry = 8_KiB;
            const size_t bytes = std::min(capacity, std::numeric_limits<size_t>::max() / bytes_per_entry) * bytes_per_entry;
            hash_table_stats = makeServerOwned<Cache>(CurrentMetrics::HashTableStatsTopKCandidateBytes, CurrentMetrics::end(), bytes, capacity);
        }
        else
            hash_table_stats = makeServerOwned<Cache>(CurrentMetrics::end(), CurrentMetrics::end(), capacity);
        hash_table_stats->markServerOwned();
    }
    return hash_table_stats;
}

std::optional<HashTablesCacheStatistics> getHashTablesCacheStatistics()
{
    HashTablesCacheStatistics res{};
    auto add = [&](const std::optional<HashTablesCacheStatistics> & stats)
    {
        if (stats)
        {
            res.entries += stats->entries;
            res.hits += stats->hits;
            res.misses += stats->misses;
        }
    };
    add(getHashTablesStatistics<AggregationEntry>().getCacheStats());
    add(getHashTablesStatistics<TopKCandidateEntry>().getCacheStats());
    add(getHashTablesStatistics<HashJoinEntry>().getCacheStats());
    add(getHashTablesStatistics<HashJoinMatchEntry>().getCacheStats());
    add(getHashTablesStatistics<RadixUniqExactEntry>().getCacheStats());
    return res;
}

std::optional<AggregationEntry> getSizeHint(const DB::StatsCollectingParams & stats_collecting_params, size_t tables_cnt)
{
    if (stats_collecting_params.isCollectionAndUseEnabled())
    {
        if (auto hint = DB::getHashTablesStatistics<AggregationEntry>().getSizeHint(stats_collecting_params))
        {
            const auto lower_limit = hint->sum_of_sizes / tables_cnt;
            const auto upper_limit = stats_collecting_params.max_size_to_preallocate / tables_cnt;
            if (hint->median_size > upper_limit)
            {
                /// Since we cannot afford to preallocate as much as needed, we would likely have to do at least one resize anyway.
                /// Though it still sounds better than N resizes, but in actuality we saw that one big resize (remember, HT-s grow exponentially)
                /// plus worse cache locality since we're dealing with big HT-s from the beginning yields worse performance.
                /// So let's just do nothing.
                LOG_TRACE(
                    getLogger("HashTablesStatistics"),
                    "No space were preallocated in hash tables because 'max_size_to_preallocate' has too small value: {}, "
                    "should be at least {}",
                    stats_collecting_params.max_size_to_preallocate,
                    hint->median_size * tables_cnt);
            }
            /// https://github.com/ClickHouse/ClickHouse/issues/44402#issuecomment-1359920703
            else if ((tables_cnt > 1 && hint->sum_of_sizes > 100'000) || hint->sum_of_sizes > 500'000)
            {
                return AggregationEntry{
                    .sum_of_sizes = hint->sum_of_sizes,
                    .median_size = std::max(lower_limit, hint->median_size),
                    .sum_of_sizes_with_empty_string = hint->sum_of_sizes_with_empty_string};
            }
        }
    }
    return std::nullopt;
}

std::optional<HashJoinMatchEntry> getHashJoinMatchHint(const DB::StatsCollectingParams & stats_collecting_params)
{
    if (stats_collecting_params.isCollectionAndUseEnabled())
        return DB::getHashTablesStatistics<HashJoinMatchEntry>().getSizeHint(stats_collecting_params);
    return std::nullopt;
}

template class HashTablesStatistics<AggregationEntry>;
template class HashTablesStatistics<TopKCandidateEntry>;
template class HashTablesStatistics<HashJoinEntry>;
template class HashTablesStatistics<HashJoinMatchEntry>;
template class HashTablesStatistics<RadixUniqExactEntry>;
}
