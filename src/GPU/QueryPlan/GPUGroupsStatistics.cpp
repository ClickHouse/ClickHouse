#include <GPU/QueryPlan/GPUGroupsStatistics.h>

#if USE_GPU

#include <base/defines.h>

#include <algorithm>
#include <mutex>

namespace DB
{

namespace
{

/// Of all the queries. As in `HashTablesStatistics`, the first query that makes the cache fixes how many entries it keeps, so
/// a query that keeps none does not make it.
class GroupsByKey
{
public:
    static std::shared_ptr<CacheBase<UInt64, size_t>> get(size_t max_entries)
    {
        static GroupsByKey groups_by_key;
        std::lock_guard lock(groups_by_key.mutex);
        if (!groups_by_key.cache && max_entries != 0)
            groups_by_key.cache = std::make_shared<CacheBase<UInt64, size_t>>(CurrentMetrics::end(), CurrentMetrics::end(), max_entries);
        return groups_by_key.cache;
    }

private:
    std::mutex mutex;
    std::shared_ptr<CacheBase<UInt64, size_t>> cache TSA_GUARDED_BY(mutex);
};

}

GPUGroupsStatistics::GPUGroupsStatistics(const StatsCollectingParams & params)
    : key(params.key)
    , max_size_to_preallocate(params.max_size_to_preallocate)
    , cache(params.isCollectionAndUseEnabled() ? GroupsByKey::get(params.max_entries_for_hash_table_stats) : nullptr)
{
}

size_t GPUGroupsStatistics::expectedGroups() const
{
    if (!cache)
        return 0;
    const auto groups = cache->get(key);
    return groups ? std::min(*groups, max_size_to_preallocate) : 0;
}

void GPUGroupsStatistics::update(size_t groups) const
{
    if (!cache)
        return;
    const auto known = cache->get(key);
    if (!known || *known < groups || groups < *known / 2)
        cache->set(key, std::make_shared<size_t>(groups));
}

}

#endif
