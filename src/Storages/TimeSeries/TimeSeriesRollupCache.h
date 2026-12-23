#pragma once

#include <Common/CacheBase.h>
#include <Common/HashTable/Hash.h>
#include <Interpreters/Context_fwd.h>
#include <base/defines.h>
#include <base/extended_types.h>
#include <array>
#include <atomic>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>

namespace DB
{

class PrometheusQueryTree;
struct PrometheusQueryEvaluationSettings;
struct TimeSeriesRollupCacheEntry;
struct TimeSeriesRollupGrid;
struct TimeSeriesSettings;

/// Stores historical PromQL results for one `TimeSeries` table.
class TimeSeriesRollupCache : public std::enable_shared_from_this<TimeSeriesRollupCache>
{
public:
    explicit TimeSeriesRollupCache(const TimeSeriesSettings & settings);

    /// Block cache reads and publication for a whole multi-target operation, including its exceptional exit.
    class MutationGuard
    {
    public:
        explicit MutationGuard(std::shared_ptr<TimeSeriesRollupCache> cache_);
        ~MutationGuard();
        MutationGuard(const MutationGuard &) = delete;
        MutationGuard & operator=(const MutationGuard &) = delete;

    private:
        const std::shared_ptr<TimeSeriesRollupCache> cache;
    };

    /// Wall-clock cutoff before subtracting the evaluation step of each individual subtree.
    static std::optional<Int128> getCutoff(const TimeSeriesSettings & storage_settings, const ContextPtr & context, UInt32 time_scale);

    /// A validated range query. The deadline excludes the volatile tail of this evaluation grid.
    struct Query
    {
        const PrometheusQueryTree & tree;
        const PrometheusQueryEvaluationSettings & evaluation;
        Int64 window;
        const TimeSeriesRollupGrid & grid;
        bool drop_metric_name;
        bool allow_read_ahead;
    };

    struct Lookup;
    struct ReadPlan;
    std::optional<ReadPlan> lookup(const Query & query, const TimeSeriesSettings & storage_settings, const ContextPtr & context);

    bool isActive() const { return latest_timestamp.load() != std::numeric_limits<Int64>::min(); }
    void reset(const TimeSeriesSettings & settings);
    void invalidate();
    void invalidateIfNeeded(Int64 min_timestamp, Int64 max_timestamp) noexcept;
    void shutdown();

private:
    bool isExpired(const TimeSeriesRollupCacheEntry & entry) const TSA_REQUIRES(mutex);
    void clearUnlocked() TSA_REQUIRES(mutex);
    void trackWritesThrough(Int64 timestamp) TSA_REQUIRES(mutex);

    struct EntryWeight
    {
        size_t operator()(const TimeSeriesRollupCacheEntry & entry) const;
    };
    using Cache = CacheBase<UInt128, TimeSeriesRollupCacheEntry, UInt128TrivialHash, EntryWeight>;

    std::mutex mutex;
    Cache blocks TSA_GUARDED_BY(mutex);
    UInt64 expiration_seconds TSA_GUARDED_BY(mutex);
    UInt64 generation TSA_GUARDED_BY(mutex) = 0;
    /// A bounded history keeps insert completion allocation-free. Older blocks expire conservatively.
    std::array<std::pair<Int64, Int64>, 64> backfills TSA_GUARDED_BY(mutex) = {};
    size_t mutations TSA_GUARDED_BY(mutex) = 0;
    bool stopped TSA_GUARDED_BY(mutex) = false;
    std::atomic<Int64> latest_timestamp{std::numeric_limits<Int64>::min()};
};

}
