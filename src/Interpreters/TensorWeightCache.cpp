#include <Interpreters/TensorWeightCache.h>

#include <Common/CurrentMetrics.h>
#include <Common/ServerOwnedMemory.h>


namespace CurrentMetrics
{
    extern const Metric TensorWeightCacheBytes;
    extern const Metric TensorWeightCacheEntries;
}

namespace DB
{

TensorWeightCache::TensorWeightCache(size_t max_size_in_bytes)
    : CacheBase("LRU", CurrentMetrics::TensorWeightCacheBytes, CurrentMetrics::TensorWeightCacheEntries, max_size_in_bytes, NO_MAX_COUNT, 0)
{
}

TensorWeightsPtr TensorWeightCache::tryGetScalar(const IColumn & column) const
{
    const std::lock_guard lock(scalars_mutex);
    const auto it = scalars.find(&column);
    return it == scalars.end() ? nullptr : it->second.lock();
}

void TensorWeightCache::addScalar(const TensorWeightsPtr & weights)
{
    /// It grows with the server, not with the query.
    ServerOwnedMemoryScope scalars_not_charged_to_the_query;
    const std::lock_guard lock(scalars_mutex);
    std::erase_if(scalars, [](const auto & scalar) { return scalar.second.expired(); });
    scalars[weights->columns.at(0).get()] = weights;
}

}
