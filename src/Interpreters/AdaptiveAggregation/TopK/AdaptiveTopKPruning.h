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

/// A producer's count bins of the top-K pruning (see `AdaptiveTopKPruning`), allocated by its first freeze or
/// its first write of a table to disk, or at its finish if it started thawed, and kept until it finishes. The
/// counters are narrow, to keep the bins of a producer in its cache, and saturate: a saturated bin bounds
/// nothing, but it holds that many rows of one producer, so it is among the heaviest anyway.
class AdaptiveTopKCountBins
{
public:
    [[nodiscard]] bool isAllocated() const { return bins != nullptr; }

    /// Allocates the zeroed bins.
    void allocate() { bins = std::make_unique<UInt16[]>(adaptive_count_bins); }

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
};

/// The bin-bound top-K pruning of an aggregation that feeds `ORDER BY count() DESC LIMIT n`, or the same by `uniqExact`
/// or `uniqExactIf` (`Aggregator::Params::bucket_top_k`). A producer counts the rows of its staged records into its
/// bins, and the counts of the groups of its table when the table goes to disk or the producer finishes. A producer
/// without bins, such as one that finishes while its first table still learns, hands its table over instead, with the
/// largest count of each bucket where the pruning can run without a freeze, and the merge of each bucket adds the
/// table's groups in the bucket to the bucket's bounds. An aggregation in which no producer froze or wrote a table to
/// disk takes the adaptive merge for the pruning too when the pruning pays for its buckets (see
/// `Aggregator::prepareAdaptiveMerge`), and the merge reads the tables through their cell indexes. Summed over the
/// producers, a bin bounds the count of every group in it from above: a row adds one to a group's count at most, and
/// merging adds the counts of the merged groups for `count`, or at most adds them for the distinct count of
/// `uniqExact`, as a union has no more elements than its parts together. A group whose bin is bounded below the merge's
/// threshold, the worst of the `n` best exact counts converted so far (see `AdaptiveTopKThreshold`), has `n` groups
/// ahead of it, so the merge skips the units, staged records and source cells of such bins without draining them. The
/// merge takes the buckets with the largest bounds first, so the threshold rises early, and it skips a bucket whole
/// once the threshold is above the bound of the bucket (see `bucketBound`).
class AdaptiveTopKPruning
{
public:
    /// A producer's finished bins and the largest bin of each bucket.
    struct ProducerBins
    {
        AdaptiveTopKCountBins counts;
        std::array<UInt16, ADAPTIVE_AGGREGATION_NUM_BUCKETS> max_bin_per_bucket{};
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

    /// Hands a producer's finished bins over, under the session's `producer_buffers_mutex`, and adds its
    /// largest bin of each bucket to the bucket's bound.
    void addProducerBins(ProducerBins && bins)
    {
        for (size_t bucket = 0; bucket < ADAPTIVE_AGGREGATION_NUM_BUCKETS; ++bucket)
        {
            count_bound_per_bucket[bucket] += bins.max_bin_per_bucket[bucket];
            /// A saturated bin holds an unknown number of rows.
            if (bins.max_bin_per_bucket[bucket] == std::numeric_limits<UInt16>::max())
                bucket_is_unbounded[bucket] = true;
        }
        producer_bins.push_back(std::move(bins.counts));
    }

    /// Hands over the table of a producer without bins, under the session's `producer_buffers_mutex`. The
    /// merge adds its groups to the bounds (see `addToBounds`). `max_count_per_bucket`, unless null, holds
    /// the largest count of a group of each bucket in the table, which the producer measures where the
    /// pruning can run without a freeze (see `Aggregator::adaptiveTopKPrunesHeavyStates`). A table without
    /// it takes no part in the order of the buckets.
    void addMergeCountedTable(
        const AggregatedDataVariants & table, const std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> * max_count_per_bucket)
    {
        merge_counted_tables.push_back(&table);
        if (max_count_per_bucket)
            for (size_t bucket = 0; bucket < ADAPTIVE_AGGREGATION_NUM_BUCKETS; ++bucket)
                count_bound_per_bucket[bucket] += (*max_count_per_bucket)[bucket];
        else
            bucket_is_unbounded.fill(true);
    }

    /// Whether `table` is the table of a producer without bins, whose groups the merge adds to the bounds.
    [[nodiscard]] bool isMergeCounted(const AggregatedDataVariants & table) const
    {
        return std::ranges::find(merge_counted_tables, &table) != merge_counted_tables.end();
    }

    /// Orders the buckets by their bounds after all producers have handed over their bins or tables.
    /// The NULL group belongs to bucket 0 but has no count bin, so its bound also contributes there.
    /// A table without per-bucket maxima cannot help the ordering, so the threshold may rise later.
    void orderBuckets(size_t producers, UInt64 null_key_bound);

    /// The bucket that the merge claim `claim` takes: the buckets with the largest bounds come first.
    [[nodiscard]] UInt32 bucketToMerge(UInt32 claim) const { return bucket_order[claim]; }

    /// A rank that no group of the bucket exceeds: the sum of every producer's largest bin in the bucket and of the
    /// bucket's largest count in every table that the merge counts. A bin of the bucket is at most the sum of the
    /// producers' largest bins in it, and a group counts at most its bin and its counts in those tables. The largest
    /// value when the bucket has no such bound: a producer's largest bin saturated, or a table that the merge counts
    /// came without its largest counts. A bucket bounded below the merge's threshold holds no group of the top, so
    /// the merge skips it without summing its bins.
    [[nodiscard]] UInt64 bucketBound(size_t bucket) const
    {
        return bucket_is_unbounded[bucket] ? std::numeric_limits<UInt64>::max() : count_bound_per_bucket[bucket];
    }

    /// The bounds of a bucket's bins: their sums over the producers' bins, unbounded where a producer's counter
    /// saturated. The merge adds the groups of the tables it counts.
    [[nodiscard]] BucketBounds boundsForBucket(size_t bucket) const;

    /// Adds the count of a group of `hash` to the bounds of its bucket, saturating at the unbounded value.
    static ALWAYS_INLINE void addToBounds(std::span<UInt64> bounds, UInt64 hash, UInt64 count)
    {
        UInt64 & bound = bounds[bucketCountBin(hash)];
        bound = count > std::numeric_limits<UInt64>::max() - bound ? std::numeric_limits<UInt64>::max() : bound + count;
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
    /// The finished bins of the producers, which the bounds of the bins sum (see `boundsForBucket`).
    std::vector<AdaptiveTopKCountBins> producer_bins;
    std::vector<const AggregatedDataVariants *> merge_counted_tables;

    /// Sums the largest bin or group count from each producer for each bucket. `orderBuckets` includes
    /// the separate NULL group in bucket 0. The result bounds the ranks in every bucket except those
    /// marked in `bucket_is_unbounded` (see `bucketBound`).
    std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> count_bound_per_bucket{};
    std::array<bool, ADAPTIVE_AGGREGATION_NUM_BUCKETS> bucket_is_unbounded{};
    std::array<UInt8, ADAPTIVE_AGGREGATION_NUM_BUCKETS> bucket_order{};
};

}
