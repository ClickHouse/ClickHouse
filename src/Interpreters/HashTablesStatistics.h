#pragma once

#include <Common/CacheBase.h>
#include <Core/Block_fwd.h>

namespace DB
{

struct HashTablesCacheStatistics
{
    size_t entries = 0;
    size_t hits = 0;
    size_t misses = 0;
};

struct StatsCollectingParams
{
    StatsCollectingParams() = default;

    StatsCollectingParams(UInt64 key_, bool enable_, size_t max_entries_for_hash_table_stats_, size_t max_size_to_preallocate_)
        : key(enable_ ? key_ : 0)
        , max_entries_for_hash_table_stats(max_entries_for_hash_table_stats_)
        , max_size_to_preallocate(max_size_to_preallocate_)
    {
    }

    [[nodiscard]] bool isCollectionAndUseEnabled() const { return key != 0; }
    void disable() { key = 0; }

    StatsCollectingParams & setKey(UInt64 key_)
    {
        key = key_;
        return *this;
    }

    UInt64 key = 0;
    const size_t max_entries_for_hash_table_stats = 0;
    const size_t max_size_to_preallocate = 0;
};

struct HashJoinStatsCollectingParams
{
    StatsCollectingParams build;
    StatsCollectingParams match;
};

namespace MultiPassTopKImpl
{
struct TopKMemo;
}

/// Candidate keys vary in size. Evict them independently of the fixed-size aggregation statistics.
struct TopKCandidateEntry
{
    /// Copies the candidate keys into server-owned columns if the entry fits in the cache.
    [[nodiscard]] static std::optional<TopKCandidateEntry> tryCreate(const Block & keys, bool learned, size_t max_weight);

    [[nodiscard]] bool shouldBeUpdated(const TopKCandidateEntry &) const { return true; }
    [[nodiscard]] std::string dump() const;
    [[nodiscard]] size_t weight() const;

    ConstBlockPtr keys;

    /// These keys came from the full aggregation or its fallback. If they need another fallback,
    /// subsequent runs use the ordinary aggregation.
    bool learned = false;
};

struct AggregationEntry
{
    [[nodiscard]] bool shouldBeUpdated(const AggregationEntry & new_entry) const
    {
        return new_entry.sum_of_sizes < sum_of_sizes / 2 || sum_of_sizes < new_entry.sum_of_sizes || new_entry.median_size < median_size / 2
            || median_size < new_entry.median_size || new_entry.sum_of_sizes_with_empty_string < sum_of_sizes_with_empty_string / 2
            || sum_of_sizes_with_empty_string < new_entry.sum_of_sizes_with_empty_string
            || new_entry.adaptive_several_producers_staging_repeat_dominated != adaptive_several_producers_staging_repeat_dominated
            || new_entry.adaptive_lone_producer_staging_repeat_dominated != adaptive_lone_producer_staging_repeat_dominated
            || new_entry.top_k != top_k;
    }

    [[nodiscard]] std::string dump() const
    {
        return fmt::format(
            "sum_of_sizes={}, median_size={}, sum_of_sizes_with_empty_string={}, "
            "adaptive_several_producers_staging_repeat_dominated={}, adaptive_lone_producer_staging_repeat_dominated={}",
            sum_of_sizes,
            median_size,
            sum_of_sizes_with_empty_string,
            adaptive_several_producers_staging_repeat_dominated,
            adaptive_lone_producer_staging_repeat_dominated);
    }

    /// The adaptive verdict that holds for a run with one producer (`lone_producer`) or for a run with
    /// several, to read and to assign.
    [[nodiscard]] bool adaptiveStagingRepeatDominated(bool lone_producer) const
    {
        return lone_producer ? adaptive_lone_producer_staging_repeat_dominated : adaptive_several_producers_staging_repeat_dominated;
    }
    [[nodiscard]] bool & adaptiveStagingRepeatDominated(bool lone_producer)
    {
        return lone_producer ? adaptive_lone_producer_staging_repeat_dominated : adaptive_several_producers_staging_repeat_dominated;
    }

    /// The part of `median_size` with an empty string, by the share of such keys in `sum_of_sizes` (see
    /// `sum_of_sizes_with_empty_string`).
    [[nodiscard]] size_t medianSizeWithEmptyString() const
    {
        chassert(sum_of_sizes_with_empty_string <= sum_of_sizes && sum_of_sizes != 0);
        return static_cast<size_t>(
            static_cast<double>(median_size) * static_cast<double>(sum_of_sizes_with_empty_string) / static_cast<double>(sum_of_sizes));
    }

    size_t sum_of_sizes = 0; // used to determine if it's better to convert aggregation to two-level from the beginning
    size_t median_size = 0; // roughly the size we're going to preallocate on each thread
    /// The part of `sum_of_sizes` with an empty string in the tables of fixed-width keys and one `String`,
    /// which keep such keys in a sub-table of their own (see `KeysAndPackedStringHashTable`), and 0 for the
    /// other methods. Its share of `sum_of_sizes` splits the preallocation of such a table between its
    /// sub-tables.
    size_t sum_of_sizes_with_empty_string = 0;
    /// The adaptive verdicts of the runs of the query (see `Aggregator::adaptiveStagingVerdict`): the staged
    /// streams of a run were repeat-dominated, so freezing cannot pay for such a run, and the producers of later
    /// runs of its kind start thawed (see `Aggregator::adaptiveProducersStartThawed`). Runs without a verdict of
    /// their own carry the stored ones over (see `updateStatistics`).
    /// There is one verdict for the runs with several producers and one for the runs with a lone producer,
    /// because a lone producer thaws by a lower bound (see
    /// `adaptive_thaw_lone_producer_state_cost_multiplier`): the verdict of one kind of run says nothing
    /// about the other. A run stores and consults the verdict of its own kind (see
    /// `adaptiveStagingRepeatDominated`). For example, a query that a loaded server plans with one thread
    /// thaws and marks only its one-producer runs, and its later runs with 16 threads still freeze.
    bool adaptive_several_producers_staging_repeat_dominated = false;
    bool adaptive_lone_producer_staging_repeat_dominated = false;

    /// Stores the decision even when candidate caching is disabled.
    std::shared_ptr<MultiPassTopKImpl::TopKMemo> top_k{};
};

struct HashJoinEntry
{
    /// A stored size is kept until a run finds less than this fraction of it, so a hint may overstate the current size up to this factor.
    static constexpr size_t MAX_OVERESTIMATION_FACTOR = 2;

    [[nodiscard]] bool shouldBeUpdated(const HashJoinEntry & new_entry) const
    {
        return new_entry.ht_size < ht_size / MAX_OVERESTIMATION_FACTOR || ht_size < new_entry.ht_size
            || source_rows < new_entry.source_rows;
    }

    [[nodiscard]] std::string dump() const { return fmt::format("ht_size={}", ht_size); }

    size_t ht_size; // the size of the shared hash table
    size_t source_rows; // the number of rows in the source table
};

/// The last complete probe of a hash join: the rows and nonempty blocks it read, and its hash-table matches.
struct HashJoinMatchEntry
{
    [[nodiscard]] bool shouldBeUpdated(const HashJoinMatchEntry & new_entry) const
    {
        return probe_rows != new_entry.probe_rows || probe_blocks != new_entry.probe_blocks || matchesShouldBeUpdated(new_entry);
    }

    /// The probe of `new_entry`, with the matches of this entry unless `new_entry` measured matches that should replace them.
    [[nodiscard]] HashJoinMatchEntry merge(const HashJoinMatchEntry & new_entry) const
    {
        HashJoinMatchEntry entry = new_entry;
        if (!matchesShouldBeUpdated(new_entry))
            entry.matches = matches;
        return entry;
    }

    [[nodiscard]] std::string dump() const
    {
        return fmt::format(
            "matches={}, probe_rows={}, probe_blocks={}", matches ? std::to_string(*matches) : "unknown", probe_rows, probe_blocks);
    }

    std::optional<size_t> matches; // number of hash-table matches for a specific hash join, unknown if the probe did not count them.
    size_t probe_rows = 0;
    size_t probe_blocks = 0;

private:
    [[nodiscard]] bool matchesShouldBeUpdated(const HashJoinMatchEntry & new_entry) const
    {
        return new_entry.matches && (!matches || *new_entry.matches * 2 < *matches || *new_entry.matches > *matches * 2);
    }
};

/// The statistics of the radix partitioned `uniqExact` (see `RadixUniqExactTransform.h`).
struct RadixUniqExactEntry
{
    [[nodiscard]] bool shouldBeUpdated(const RadixUniqExactEntry & new_entry) const
    {
        auto differs = [](size_t lhs, size_t rhs) { return lhs < rhs / 2 || rhs < lhs / 2; };
        return differs(num_streams, new_entry.num_streams) || differs(num_distinct, new_entry.num_distinct)
            || differs(stream_distinct, new_entry.stream_distinct) || differs(stream_keys, new_entry.stream_keys);
    }

    [[nodiscard]] std::string dump() const
    {
        return fmt::format(
            "num_distinct={}, stream_distinct={}, stream_keys={}, num_streams={}",
            num_distinct,
            stream_distinct,
            stream_keys,
            num_streams);
    }

    /// The result.
    size_t num_distinct = 0;
    /// The median over the streams of the number of distinct keys of a stream (estimated for some of them).
    size_t stream_distinct = 0;
    /// The median over the streams of the number of keys of a stream, without NULLs and consecutive duplicates.
    size_t stream_keys = 0;
    size_t num_streams = 0;
};

/** Collects observed HashTable-s sizes to avoid redundant intermediate resizes.
  */
template <typename Entry>
class HashTablesStatistics
{
public:
    struct Weight
    {
        size_t operator()(const Entry & entry) const
        {
            if constexpr (requires { entry.weight(); })
                return entry.weight();
            else
                return 1;
        }
    };

    using Cache = DB::CacheBase<UInt64, Entry, std::hash<UInt64>, Weight>;
    using CachePtr = std::shared_ptr<Cache>;
    using Params = StatsCollectingParams;

    /// Collection and use of the statistics should be enabled.
    std::optional<Entry> getSizeHint(const Params & params);

    /// Collection and use of the statistics should be enabled. An entry with `merge` is merged into the stored one, under one lock.
    void update(const Entry & new_entry, const Params & params);

    /// The largest entry the cache can hold, in the units of `Weight`. A disabled cache holds none.
    [[nodiscard]] size_t maxEntryWeight(const Params & params);

    std::optional<DB::HashTablesCacheStatistics> getCacheStats() const;

private:
    /// Creates the cache on the first call that is configured to keep entries. Returns `nullptr`
    /// for a caller with `max_entries_for_hash_table_stats == 0`, which must not fix the capacity.
    CachePtr getHashTableStatsCache(const Params & params);

    mutable std::mutex mutex;
    CachePtr hash_table_stats TSA_GUARDED_BY(mutex);

    /// Makes the read and the write of `update` one step.
    std::mutex update_mutex;
};

template <typename Entry>
HashTablesStatistics<Entry> & getHashTablesStatistics()
{
    static HashTablesStatistics<Entry> hash_tables_stats;
    return hash_tables_stats;
}

std::optional<HashTablesCacheStatistics> getHashTablesCacheStatistics();

std::optional<AggregationEntry> getSizeHint(const DB::StatsCollectingParams & stats_collecting_params, size_t tables_cnt);
std::optional<HashJoinMatchEntry> getHashJoinMatchHint(const DB::StatsCollectingParams & stats_collecting_params);
}
