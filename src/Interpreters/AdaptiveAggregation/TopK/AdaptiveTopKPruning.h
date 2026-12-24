#pragma once

#include <algorithm>
#include <array>
#include <limits>
#include <memory>
#include <span>
#include <utility>
#include <vector>

#include <base/defines.h>
#include <base/types.h>
#include <Interpreters/AdaptiveAggregation/AdaptivePartitionLayout.h>

namespace DB
{

struct AggregatedDataVariants;

/// The count bins of the top-K pruning (see `AdaptiveTopKPruning`) sit on the hash bits 14..31, the bucket's and the
/// ten right below them, so every bucket owns 1024 consecutive bins and every partition or merge unit a run of them. A
/// bin then holds a few hundred rows of a hundred-million-row aggregation, which keeps the bounds of most bins below
/// the counts of a top 10 even when its groups have only a few hundred rows each.
constexpr size_t adaptive_count_bins_per_bucket = 1024;
constexpr size_t adaptive_count_bins = ADAPTIVE_AGGREGATION_NUM_BUCKETS * adaptive_count_bins_per_bucket;

inline size_t adaptiveCountBin(UInt64 hash)
{
    return (hash >> 14) & (adaptive_count_bins - 1);
}

/// A count bin's place among the bins of its bucket.
inline size_t ALWAYS_INLINE bucketCountBin(UInt64 hash)
{
    return adaptiveCountBin(hash) & (adaptive_count_bins_per_bucket - 1);
}

constexpr size_t adaptive_extreme_bin_shift = 3;
constexpr size_t adaptive_extreme_bins = adaptive_count_bins >> adaptive_extreme_bin_shift;
constexpr size_t adaptive_extreme_bins_per_bucket = adaptive_count_bins_per_bucket >> adaptive_extreme_bin_shift;

/// A producer's bins for top-K pruning. Narrow row counters keep the bins in cache. A saturated counter
/// leaves its bin unbounded so the merge cannot discard a group by undercounting it. For `min` and `max`,
/// each bin holds the best rank seen so far. These ranks need 64 bits, so the producer uses fewer bins
/// (see `adaptive_extreme_bin_shift`).
class AdaptiveTopKCountBins
{
public:
    [[nodiscard]] bool isAllocated() const { return bins != nullptr || extremes != nullptr; }

    [[nodiscard]] bool isExtremum() const { return extremes != nullptr; }

    [[nodiscard]] bool holdsRowCounts() const { return bins != nullptr; }

    /// Allocates the zeroed bins.
    void allocate(bool extremum)
    {
        if (extremum)
            extremes = std::make_unique<UInt64[]>(adaptive_extreme_bins);
        else
            bins = std::make_unique<UInt16[]>(adaptive_count_bins);
    }

    ALWAYS_INLINE void addExtreme(UInt64 hash, UInt64 key)
    {
        UInt64 & bin = extremes[adaptiveCountBin(hash) >> adaptive_extreme_bin_shift];
        bin = std::max(bin, key);
    }

    /// The rows in the bins that hold fewer than `bound` rows each. A saturated bin holds an unknown number
    /// of rows, so it is never among them.
    [[nodiscard]] UInt64 rowsInBinsBelow(UInt64 bound) const
    {
        UInt64 rows = 0;
        for (size_t bin = 0; bin < adaptive_count_bins; ++bin)
            if (bins[bin] < bound && bins[bin] != std::numeric_limits<UInt16>::max())
                rows += bins[bin];
        return rows;
    }

    /// Appends the row count of every bin that holds rows to `counts`: for a saturated bin the largest
    /// counter value, which is the least it can hold.
    void appendNonEmpty(std::vector<UInt64> & counts) const
    {
        for (size_t bin = 0; bin < adaptive_count_bins; ++bin)
            if (bins[bin])
                counts.push_back(bins[bin]);
    }

    /// Adds the rows of a contribution to the bin of its group's hash.
    ALWAYS_INLINE void add(UInt64 hash, UInt64 contribution)
    {
        UInt16 & bin = bins[adaptiveCountBin(hash)];
        bin = static_cast<UInt16>(std::min<UInt64>(UInt64{bin} + contribution, std::numeric_limits<UInt16>::max()));
    }

    /// Takes `rows` rows out of the bin of `hash`. The caller guarantees that `add` put them there. A
    /// saturated bin holds an unknown number of rows, so it stays saturated. Any other bin never saturated,
    /// so it holds every row added to it, and the rows come out exactly.
    ALWAYS_INLINE void remove(UInt64 hash, UInt64 rows)
    {
        UInt16 & bin = bins[adaptiveCountBin(hash)];
        if (bin == std::numeric_limits<UInt16>::max())
            return;
        chassert(bin >= rows);
        bin = static_cast<UInt16>(bin - rows);
    }

private:
    friend class AdaptiveTopKPruning;

    std::unique_ptr<UInt16[]> bins;
    std::unique_ptr<UInt64[]> extremes;
};

/// Bounds the ranks of groups for a descending top-K by `count`, `uniqExact`, `uniqExactIf` or `max`,
/// or an ascending one by `min` (see `Aggregator::Params::bucket_top_k`). Producers update their bins
/// for each staged record and for the groups of each table they spill or hand to the merge. A producer
/// without bins hands over its table and the merge includes its groups in the bounds of each bucket.
///
/// Summing counts gives an upper bound for every group in a bin. Each row adds at most one, and a union
/// of distinct values has at most as many elements as its parts together. For `min` and `max`, the best
/// rank of any row or partial group in the bin bounds the final rank of each group.
///
/// The merge starts with the buckets with the highest bounds so the threshold rises early. It skips
/// buckets, units, records and cells whose bounds fall below the threshold (see `AdaptiveTopKThreshold`).
class AdaptiveTopKPruning
{
public:
    explicit AdaptiveTopKPruning(bool extremum_) : extremum(extremum_) {}

    [[nodiscard]] bool isExtremum() const { return extremum; }

    /// A producer's finished bins and the largest bin of each bucket.
    struct ProducerBins
    {
        AdaptiveTopKCountBins counts;
        std::array<UInt16, ADAPTIVE_AGGREGATION_NUM_BUCKETS> max_bin_per_bucket{};
        std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> max_extreme_per_bucket{};
    };

    /// The bounds of the bins of a bucket.
    using BucketBounds = std::array<UInt64, adaptive_count_bins_per_bucket>;

    /// The bins of a bucket that can still hold a group of the top (see `selectBins`).
    using AliveBins = std::array<bool, adaptive_count_bins_per_bucket>;

    /// Which bins can hold a group of the top. The separate NULL key has no bin.
    enum class BinSelection : UInt8
    {
        Skip,
        KeepAll,
        Filter,
    };

    /// Takes a producer's bins at its finish and finds the largest bin of each bucket. Called before the producer takes
    /// the session's lock, so the scans of the finishing producers run in parallel.
    static ProducerBins finalizeProducerCounts(AdaptiveTopKCountBins && counts);

    /// Takes a producer's bins under the session's `producer_buffers_mutex`. Each bucket's bound combines
    /// the largest bins of its producers by summing counts or taking the best rank for `min` and `max`.
    void addProducerBins(ProducerBins && bins)
    {
        for (size_t bucket = 0; bucket < ADAPTIVE_AGGREGATION_NUM_BUCKETS; ++bucket)
        {
            if (extremum)
            {
                rank_bound_per_bucket[bucket] = std::max(rank_bound_per_bucket[bucket], bins.max_extreme_per_bucket[bucket]);
                continue;
            }
            rank_bound_per_bucket[bucket] += bins.max_bin_per_bucket[bucket];

            /// A saturated bin holds an unknown number of rows.
            if (bins.max_bin_per_bucket[bucket] == std::numeric_limits<UInt16>::max())
                bucket_is_unbounded[bucket] = true;
        }
        producer_bins.push_back(std::move(bins.counts));
    }

    /// Hands over the table of a producer without bins, under the session's `producer_buffers_mutex`. The
    /// merge includes its groups in the bounds. `max_rank_per_bucket`, unless null, holds the largest
    /// rank of any group in each bucket of the table. The producer measures this rank where the
    /// pruning can run without a freeze (see `Aggregator::adaptiveTopKPrunesHeavyStates`). A table without
    /// it takes no part in the order of the buckets.
    void addMergeCountedTable(
        const AggregatedDataVariants & table, const std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> * max_rank_per_bucket)
    {
        merge_counted_tables.push_back(&table);
        if (max_rank_per_bucket)
            for (size_t bucket = 0; bucket < ADAPTIVE_AGGREGATION_NUM_BUCKETS; ++bucket)
                rank_bound_per_bucket[bucket] = extremum
                    ? std::max(rank_bound_per_bucket[bucket], (*max_rank_per_bucket)[bucket])
                    : rank_bound_per_bucket[bucket] + (*max_rank_per_bucket)[bucket];
        else
            bucket_is_unbounded.fill(true);
    }

    /// Whether `table` is the table of a producer without bins, whose groups the merge adds to the bounds.
    [[nodiscard]] bool isMergeCounted(const AggregatedDataVariants & table) const
    {
        return std::ranges::find(merge_counted_tables, &table) != merge_counted_tables.end();
    }

    /// Orders the buckets by their bounds after all producers have handed over their bins or tables.
    /// The NULL group belongs to bucket 0 but has no bin, so its bound also contributes there.
    /// A table without per-bucket maxima cannot help the ordering, so the threshold may rise later.
    void orderBuckets(size_t producers, UInt64 null_key_bound);

    /// The bucket that the merge claim `claim` takes: the buckets with the largest bounds come first.
    [[nodiscard]] UInt32 bucketToMerge(UInt32 claim) const { return bucket_order[claim]; }

    /// No group can rank above the sum of the producers' largest counts or the best of their extremum
    /// ranks. A saturated count or a table without per-bucket maxima leaves the bucket unbounded.
    /// The merge skips a bucket whose bound falls below the threshold without reading its bins.
    [[nodiscard]] UInt64 bucketBound(size_t bucket) const
    {
        return bucket_is_unbounded[bucket] ? std::numeric_limits<UInt64>::max() : rank_bound_per_bucket[bucket];
    }

    /// Sums the producers' counts or takes their best extremum ranks. Saturated counters have no bound.
    /// The merge includes groups from tables handed over without bins.
    [[nodiscard]] BucketBounds boundsForBucket(size_t bucket) const;

    /// Adds the count of a group of `hash` to the bounds of its bucket, saturating at the unbounded value.
    static ALWAYS_INLINE void addToBounds(std::span<UInt64> bounds, UInt64 hash, UInt64 count)
    {
        UInt64 & bound = bounds[bucketCountBin(hash)];
        bound = count > std::numeric_limits<UInt64>::max() - bound ? std::numeric_limits<UInt64>::max() : bound + count;
    }

    static ALWAYS_INLINE void raiseBound(std::span<UInt64> bounds, UInt64 hash, UInt64 key)
    {
        UInt64 & bound = bounds[bucketCountBin(hash)];
        bound = std::max(bound, key);
    }

    /// Takes the producers' finished bins out, to be freed once the merge has bounded its last bucket.
    std::vector<AdaptiveTopKCountBins> takeProducerBins() { return std::exchange(producer_bins, {}); }

    /// Marks the bins whose bounds reach the threshold in `[first_partition, end_partition)`.
    /// The caller guarantees a nonempty range within one bucket. Only `Filter` needs a lookup
    /// in `alive`, and only the entries for the given range are valid.
    [[nodiscard]] static BinSelection selectBins(
        const BucketBounds & bounds,
        const AdaptivePartitionLayout & layout,
        size_t first_partition,
        size_t end_partition,
        UInt64 threshold,
        AliveBins & alive);

private:
    const bool extremum;

    /// The finished bins of the producers (see `boundsForBucket`).
    std::vector<AdaptiveTopKCountBins> producer_bins;
    std::vector<const AggregatedDataVariants *> merge_counted_tables;

    /// Combines each producer's largest bin or group rank per bucket. `orderBuckets` includes
    /// the separate NULL group in bucket 0. The result bounds the ranks in every bucket except those
    /// marked in `bucket_is_unbounded` (see `bucketBound`).
    std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> rank_bound_per_bucket{};
    std::array<bool, ADAPTIVE_AGGREGATION_NUM_BUCKETS> bucket_is_unbounded{};
    std::array<UInt8, ADAPTIVE_AGGREGATION_NUM_BUCKETS> bucket_order{};
};

}
