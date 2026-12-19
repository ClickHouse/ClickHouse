#include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergReadEstimateCache.h>

#if USE_AVRO

#include <Common/CurrentMetrics.h>
#include <Storages/Statistics/ConditionSelectivityEstimator.h>

namespace CurrentMetrics
{
    extern const Metric IcebergReadEstimateCacheBytes;
    extern const Metric IcebergReadEstimateCacheEntries;
}

namespace DB
{

template class CacheBase<UInt128, IcebergReadEstimateCacheCell, UInt128TrivialHash, IcebergReadEstimateCacheWeightFunction>;

IcebergReadEstimateCacheCell::IcebergReadEstimateCacheCell(const DataLakeReadEstimate & query_estimate)
    : estimate(query_estimate)
{
    if (estimate.estimator)
    {
        estimate.estimator = estimate.estimator->clone(ContextPtr{});
        memory_bytes = estimate.estimator->allocatedBytes();
    }
}

DataLakeReadEstimate IcebergReadEstimateCacheCell::getEstimate(ContextPtr context) const
{
    DataLakeReadEstimate result = estimate;
    if (result.estimator)
        result.estimator = result.estimator->clone(std::move(context));
    return result;
}

IcebergReadEstimateCache::IcebergReadEstimateCache(size_t max_size_in_bytes)
    : Base(CurrentMetrics::IcebergReadEstimateCacheBytes, CurrentMetrics::IcebergReadEstimateCacheEntries, max_size_in_bytes)
{
    /// Shared by all queries, see `CacheBase::markServerOwned`.
    markServerOwned();
}

}

#endif
