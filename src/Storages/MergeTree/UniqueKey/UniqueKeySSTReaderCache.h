#pragma once

#include "config.h"

#include <Common/CurrentMetrics.h>

#include <memory>
#include <string>

#if USE_ROCKSDB

#include <Common/CacheBase.h>
#include <Common/SipHash.h>
#include <Storages/MergeTree/MergeTreeDataPartChecksum.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeySSTProbe.h>

#include <base/types.h>


namespace DB
{

/// Weight: the memory the reader's open left allocated.
struct UniqueKeySSTReaderWeightFunction
{
    size_t operator()(const SSTFileReader & reader) const
    {
        return reader.memoryUsage();
    }
};

/// The part's physical location (`disk:path` - a background move preserves the UUID but not
/// the location) plus the SST's content checksum, so a rebuilt SST is unreachable LRU garbage.
struct UniqueKeySSTReaderCacheKey
{
    String part_id;
    MergeTreeDataPartChecksum::uint128 file_hash;

    bool operator==(const UniqueKeySSTReaderCacheKey &) const = default;
};

struct UniqueKeySSTReaderCacheKeyHash
{
    size_t operator()(const UniqueKeySSTReaderCacheKey & key) const
    {
        SipHash hash;
        hash.update(key.part_id.size());
        hash.update(key.part_id.data(), key.part_id.size());
        hash.update(key.file_hash);
        return hash.get64();
    }
};

/// Process-wide cache of opened UNIQUE KEY SST readers.
class UniqueKeySSTReaderCache
    : public CacheBase<UniqueKeySSTReaderCacheKey, const SSTFileReader, UniqueKeySSTReaderCacheKeyHash, UniqueKeySSTReaderWeightFunction>
{
private:
    using Base = CacheBase<UniqueKeySSTReaderCacheKey, const SSTFileReader, UniqueKeySSTReaderCacheKeyHash, UniqueKeySSTReaderWeightFunction>;

public:
    UniqueKeySSTReaderCache(
        const String & cache_policy,
        CurrentMetrics::Metric size_in_bytes_metric,
        CurrentMetrics::Metric count_metric,
        size_t max_size_in_bytes,
        double size_ratio)
        : Base(cache_policy, size_in_bytes_metric, count_metric, max_size_in_bytes, /*max_count=*/0, size_ratio, MemoryConsumer::system().add())
    {
        /// Shared by all queries, see `CacheBase::markServerOwned`.
        markServerOwned();
    }
};

using UniqueKeySSTReaderCachePtr = std::shared_ptr<UniqueKeySSTReaderCache>;

}

#else

namespace DB
{

/// Stub type so Context.h can forward-declare a consistent shape.
class UniqueKeySSTReaderCache;
using UniqueKeySSTReaderCachePtr = std::shared_ptr<UniqueKeySSTReaderCache>;

}

#endif
