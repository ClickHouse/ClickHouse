#pragma once

#include "config.h"

#if USE_GPU

#include <Interpreters/HashTablesStatistics.h>
#include <Common/CacheBase.h>

#include <memory>

namespace DB
{

/** Of a `GROUP BY` on the GPU: how many groups it had in the earlier runs of its query, by the key of the aggregation it
  * replaces, for its strategy to expect that many at once rather than grow to them, see `GPU::GroupByOptions::expected_groups`.
  * Kept as `HashTablesStatistics` keeps those of the CPU, apart from them, as those are of the hash tables of the threads. Of a
  * query with the statistics disabled, it knows and keeps nothing.
  */
class GPUGroupsStatistics
{
public:
    GPUGroupsStatistics() = default;
    explicit GPUGroupsStatistics(const StatsCollectingParams & params);

    /// At most `max_size_to_preallocate`, or 0 where nothing is known.
    size_t expectedGroups() const;

    /// Keeps the most groups seen, until there are far fewer.
    void update(size_t groups) const;

private:
    using Cache = CacheBase<UInt64, size_t>;

    UInt64 key = 0;
    size_t max_size_to_preallocate = 0;
    /// Of all the queries, none where the statistics are disabled.
    std::shared_ptr<Cache> cache;
};

}

#endif
