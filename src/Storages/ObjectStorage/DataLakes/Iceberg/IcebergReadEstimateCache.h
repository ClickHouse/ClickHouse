#pragma once

#include "config.h"

#if USE_AVRO

#include <Common/CacheBase.h>
#include <Common/HashTable/Hash.h>
#include <Common/ProfileEvents.h>
#include <Interpreters/Context_fwd.h>
#include <Storages/ObjectStorage/DataLakes/IDataLakeMetadata.h>

namespace ProfileEvents
{
    extern const Event IcebergReadEstimateCacheHits;
    extern const Event IcebergReadEstimateCacheMisses;
}

namespace DB
{

/// An estimate of an Iceberg read kept between queries. The whole cell is the server's memory, so it is made only by
/// `makeServerOwned<IcebergReadEstimateCacheCell>`, which constructs and destroys it in a `ServerOwnedMemoryScope`.
/// Its estimator has no context and is never used to estimate: a query estimates with its own copy from `getEstimate`.
struct IcebergReadEstimateCacheCell
{
    explicit IcebergReadEstimateCacheCell(const DataLakeReadEstimate & query_estimate);

    /// A copy that shares nothing with this cell and whose estimator estimates with `context`.
    DataLakeReadEstimate getEstimate(ContextPtr context) const;

    DataLakeReadEstimate estimate;
    /// The memory retained by the estimator of `estimate`.
    size_t memory_bytes = 0;
};

struct IcebergReadEstimateCacheWeightFunction
{
    /// The cell, the key in the hash map, the linked list nodes, the control blocks of the shared pointers, etc.
    static constexpr size_t ICEBERG_READ_ESTIMATE_CACHE_OVERHEAD = 128;

    size_t operator()(const IcebergReadEstimateCacheCell & cell) const { return ICEBERG_READ_ESTIMATE_CACHE_OVERHEAD + cell.memory_bytes; }
};

extern template class CacheBase<UInt128, IcebergReadEstimateCacheCell, UInt128TrivialHash, IcebergReadEstimateCacheWeightFunction>;

/** Cache of the estimates of Iceberg reads (see `IcebergMetadata::estimateRead`), keyed by the table, its metadata
  * version and snapshot, the columns read, the filter and the settings that change the estimate.
  *
  * A snapshot never changes, so an entry never becomes stale.
  */
class IcebergReadEstimateCache : public CacheBase<UInt128, IcebergReadEstimateCacheCell, UInt128TrivialHash, IcebergReadEstimateCacheWeightFunction>
{
private:
    using Base = CacheBase<UInt128, IcebergReadEstimateCacheCell, UInt128TrivialHash, IcebergReadEstimateCacheWeightFunction>;

public:
    explicit IcebergReadEstimateCache(size_t max_size_in_bytes);

    /// Every miss is computed and stored by the caller.
    MappedPtr get(const Key & key)
    {
        auto result = Base::get(key);
        ProfileEvents::increment(result ? ProfileEvents::IcebergReadEstimateCacheHits : ProfileEvents::IcebergReadEstimateCacheMisses);
        return result;
    }
};

using IcebergReadEstimateCachePtr = std::shared_ptr<IcebergReadEstimateCache>;

}

#endif
