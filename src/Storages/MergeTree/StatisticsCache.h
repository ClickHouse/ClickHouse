#pragma once

#include <Common/CacheBase.h>
#include <Common/HashTable/Hash.h>
#include <Common/ProfileEvents.h>
#include <Storages/Statistics/Statistics.h>

namespace ProfileEvents
{
    extern const Event StatisticsCacheHits;
    extern const Event StatisticsCacheMisses;
}

namespace DB
{

/// Statistics of all columns of one data part, as read from disk.
///
/// The statistics of a column are absent when the part stores statistics for the column that cannot be used
/// because they were built for a different column type (a `MODIFY COLUMN` mutation is pending), or when the
/// part has no statistics for the column.
struct StatisticsCacheCell
{
    ColumnsStatistics stats;
    /// The memory retained by `stats` (see `ColumnStatistics::allocatedBytes`).
    size_t memory_bytes = 0;
};

struct StatisticsCacheWeightFunction
{
    /// The cell, the key in the hash map, the linked list nodes, the control blocks of the shared pointers, etc.
    static constexpr size_t STATISTICS_CACHE_OVERHEAD = 128;

    size_t operator()(const StatisticsCacheCell & cell) const { return STATISTICS_CACHE_OVERHEAD + cell.memory_bytes; }
};

extern template class CacheBase<UInt128, StatisticsCacheCell, UInt128TrivialHash, StatisticsCacheWeightFunction>;

/** Cache of column statistics of the data parts of MergeTree tables, one entry per part.
  *
  * The statistics of a part are small, so all of them are read at once. A data part is immutable, so an
  * entry never becomes stale: a new part is a miss, and a removed part has its entry removed. A query
  * merges the cached statistics of its parts on the fly, which is cheap, so the merged statistics are
  * never cached. The cached objects are shared between queries and must not be modified: merge them
  * into a fresh copy.
  */
class StatisticsCache : public CacheBase<UInt128, StatisticsCacheCell, UInt128TrivialHash, StatisticsCacheWeightFunction>
{
private:
    using Base = CacheBase<UInt128, StatisticsCacheCell, UInt128TrivialHash, StatisticsCacheWeightFunction>;

public:
    StatisticsCache(const String & cache_policy, size_t max_size_in_bytes, double size_ratio);

    /// The key of the statistics of the part stored at `part_path`.
    static UInt128 hash(const String & part_path);

    /// Does not count a miss: the statistics are loaded with `getOrLoad` then, which counts it.
    MappedPtr get(const Key & key)
    {
        auto result = Base::get(key);
        if (result)
            ProfileEvents::increment(ProfileEvents::StatisticsCacheHits);
        return result;
    }

    /// Like `CacheBase::getOrSet`, but the loaded value is not inserted if it is heavier than the whole cache:
    /// such an entry would only evict all other entries (e.g. of the narrow tables) before it is evicted itself.
    /// The weight is known only after loading, so concurrent misses of the same key may load it more than once.
    template <typename LoadFunc>
    MappedPtr getOrLoad(const Key & key, LoadFunc && load)
    {
        if (auto result = Base::get(key))
        {
            ProfileEvents::increment(ProfileEvents::StatisticsCacheHits);
            return result;
        }

        ProfileEvents::increment(ProfileEvents::StatisticsCacheMisses);
        MappedPtr result = load();
        if (StatisticsCacheWeightFunction()(*result) <= maxSizeInBytes())
            Base::set(key, result);
        return result;
    }
};

using StatisticsCachePtr = std::shared_ptr<StatisticsCache>;

}
