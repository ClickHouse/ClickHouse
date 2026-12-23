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

/// The magnitude of the value of `key`, the order-preserving key of the result of a `sum` (see
/// `Aggregator::extremumRankKey`): the key of a `UInt64` sum is its value, that of an `Int64` sum its value with the
/// sign bit flipped.
inline UInt64 adaptiveSumMagnitudeOfKey(UInt64 key, bool signed_keys)
{
    if (!signed_keys)
        return key;
    const Int64 value = static_cast<Int64>(key ^ (1ULL << 63));
    return value < 0 ? static_cast<UInt64>(-(value + 1)) + 1 : static_cast<UInt64>(value);
}

/// The largest key of a `sum` whose value has a magnitude of at most `bound`. A bound of 2^63 or more allows a signed
/// sum to wrap, so it gives the largest key.
inline UInt64 adaptiveSumBoundToKey(UInt64 bound, bool signed_keys)
{
    if (!signed_keys)
        return bound;
    return std::min<UInt64>(bound, std::numeric_limits<Int64>::max()) + (1ULL << 63);
}

/// A producer's count bins of the top-K pruning (see `AdaptiveTopKPruning`), allocated by its first freeze and kept
/// through the freezes that follow a write of its table to disk. The counters are narrow, to keep the bins of a producer
/// in its cache, and saturate: a saturated bin bounds nothing, but it holds that many rows of one producer, so it is
/// among the heaviest anyway.
class AdaptiveTopKCountBins
{
public:
    [[nodiscard]] bool isAllocated() const { return bins != nullptr || extremes != nullptr || sums != nullptr; }

    [[nodiscard]] bool isExtremum() const { return extremes != nullptr; }

    /// Whether the bins hold the sum of the magnitudes of the values of their rows and groups (see
    /// `Aggregator::Params::bucket_top_k_positive_sum`).
    [[nodiscard]] bool isPositiveSum() const { return sums != nullptr; }

    void allocatePositiveSums() { sums = std::make_unique<UInt32[]>(adaptive_count_bins); }

    /// Adds `amount`, the magnitude of the value of a row or of the sum of a group, to the bin of `hash`, saturating: a
    /// saturated bin bounds nothing.
    ALWAYS_INLINE void addSum(UInt64 hash, UInt64 amount)
    {
        const UInt64 clamped = std::min<UInt64>(amount, std::numeric_limits<UInt32>::max());
        UInt32 & bin = sums[adaptiveCountBin(hash)];
        bin = static_cast<UInt32>(std::min<UInt64>(UInt64{bin} + clamped, std::numeric_limits<UInt32>::max()));
        sums_max_bin = std::max(sums_max_bin, bin);
        if (__builtin_add_overflow(sums_total, clamped, &sums_total))
            sums_total = std::numeric_limits<UInt64>::max();
    }

    /// Counts the records whose values `addSum` took, and gives the bins up once they show that they cannot prune: after
    /// four records per bin on average, when the largest bin is below eight times the mean bin. The top of a sum is no
    /// larger than the largest bin, so with bins that close to their mean the threshold stays below most bounds, as with
    /// keys of similar weight, while keys of very different weight, whose top groups the pruning can separate, leave bins
    /// far above the mean. For example, `GROUP BY number % 1000000` with a uniform value gives up, and `GROUP BY UserID`
    /// over `hits` keeps its bins.
    void countPositiveSumRecords(size_t records)
    {
        sums_records += records;
        if (sums_records >= 4 * adaptive_count_bins && UInt64{sums_max_bin} * adaptive_count_bins / 8 < sums_total)
            giveUpPositiveSums();
    }

    /// Saturates every bin, so that no bin bounds anything, and stops taking values.
    void giveUpPositiveSums()
    {
        std::fill(sums.get(), sums.get() + adaptive_count_bins, std::numeric_limits<UInt32>::max());
        sums_given_up = true;
    }

    [[nodiscard]] bool positiveSumsGivenUp() const { return sums_given_up; }

    [[nodiscard]] bool holdsRowCounts() const { return bins != nullptr; }

    /// Allocates the zeroed bins.
    void allocate(bool extremum = false)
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
    std::unique_ptr<UInt32[]> sums;
    /// What `countPositiveSumRecords` weighs: the records and the clamped amounts taken, and the largest bin.
    size_t sums_records = 0;
    UInt64 sums_total = 0;
    UInt32 sums_max_bin = 0;
    bool sums_given_up = false;
};

/// The bin-bound top-K pruning of an aggregation that feeds `ORDER BY count() DESC LIMIT n`, or the same by `uniqExact`
/// or `uniqExactIf` (`Aggregator::Params::bucket_top_k`). Every producer that froze counts the rows of its staged
/// records, and at its finish the counts of the groups of its own table, into its bins. A producer that never froze
/// staged nothing, so its table is its whole contribution: it hands the table over without bins, with the largest count
/// of each bucket where the pruning can run without a freeze, and the merge of each bucket adds the table's groups in
/// the bucket to the bucket's bounds. An aggregation in which no producer froze takes the adaptive merge for the pruning
/// too when the pruning pays for its buckets (see `Aggregator::mergePrunesByTopK`), and the merge reads the
/// tables through their cell indexes. Summed over the producers, a bin bounds the count of every group in it from
/// above: a row adds one to a group's count at most, and merging adds the counts of the merged groups for `count`, or at
/// most adds them for the distinct count of `uniqExact`, as a union has no more elements than its parts together. A
/// group whose bin is bounded below the merge's threshold, the worst of the `n` best exact counts converted so far (see
/// `AdaptiveTopKThreshold`), has `n` groups ahead of it, so the merge skips the units, staged records and source cells
/// of such bins without draining them. The merge takes the buckets with the largest bounds first, so the threshold
/// rises early, and it skips a bucket whole once the threshold is above the bound of the bucket (see `bucketBound`).
///
/// An extremum rank (`Aggregator::Params::bucket_top_k_extremum`) bounds a bin by the largest rank key of its rows and
/// groups instead, and the bounds of the sources combine by their largest key rather than their sum: the `max` of a group
/// is the largest value of its rows and of the states merged into it.
///
/// A positive-sum rank (`Aggregator::Params::bucket_top_k_positive_sum`) bounds a bin by the saturating sum of the
/// magnitudes of the values of its rows and groups. The final sum of a group is the wrapping sum of those values, so its
/// magnitude is at most that sum unless the sum reaches the wrap, and then the bound is the largest key. Such bounds add
/// like row counts, in the units of the values, and become rank keys where they meet the threshold (see `boundToKey`).
class AdaptiveTopKPruning
{
public:
    explicit AdaptiveTopKPruning(bool extremum_ = false, bool positive_sum_ = false, bool signed_keys_ = false)
        : extremum(extremum_), positive_sum(positive_sum_), signed_keys(signed_keys_)
    {
    }

    [[nodiscard]] bool isExtremum() const { return extremum; }

    [[nodiscard]] bool isPositiveSum() const { return positive_sum; }

    /// The magnitude of the value of the rank key `key` of a positive-sum rank, in the units of its bounds.
    [[nodiscard]] UInt64 magnitudeOfKey(UInt64 key) const { return adaptiveSumMagnitudeOfKey(key, signed_keys); }

    /// The rank key that a bound of a positive-sum rank allows at most, the bound itself for the other ranks.
    [[nodiscard]] UInt64 boundToKey(UInt64 bound) const { return positive_sum ? adaptiveSumBoundToKey(bound, signed_keys) : bound; }

    /// Maps the bounds of a bucket's bins to rank keys, before `selectUnit` compares them with the threshold.
    void boundsToKeys(std::span<UInt64> bounds) const
    {
        if (positive_sum)
            for (auto & bound : bounds)
                bound = boundToKey(bound);
    }

    /// A producer's finished bins and the largest bin of each bucket.
    struct ProducerBins
    {
        AdaptiveTopKCountBins counts;
        std::array<UInt16, ADAPTIVE_AGGREGATION_NUM_BUCKETS> max_bin_per_bucket{};
        std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> max_extreme_per_bucket{};
    };

    /// The bounds of the bins of a bucket.
    using BucketBounds = std::array<UInt64, adaptive_count_bins_per_bucket>;

    /// The bins of a bucket that can still hold a group of the top (see `selectUnit`).
    using AliveBins = std::array<bool, adaptive_count_bins_per_bucket>;

    /// What the merge does with a merge unit at the threshold of the moment (see `selectUnit`).
    enum class UnitSelection : UInt8
    {
        /// No bin of the unit can hold a group of the top: the merge skips the unit.
        Skip,
        /// Every bin of the unit can: the merge drains all of it.
        KeepAll,
        /// Some bins can: the merge drains only the records and source cells of the bins marked alive.
        Filter,
    };

    /// Takes a producer's bins at its finish and finds the largest bin of each bucket. Called before the producer takes
    /// the session's lock, so the scans of the finishing producers run in parallel.
    static ProducerBins finalizeProducerCounts(AdaptiveTopKCountBins && counts);

    /// Hands a producer's finished bins over, under the session's `producer_buffers_mutex`, and adds its
    /// largest bin of each bucket to the bucket's bound.
    void addProducerBins(ProducerBins && bins)
    {
        positive_sums_given_up |= bins.counts.positiveSumsGivenUp();
        for (size_t bucket = 0; bucket < ADAPTIVE_AGGREGATION_NUM_BUCKETS; ++bucket)
        {
            if (extremum)
            {
                count_bound_per_bucket[bucket] = std::max(count_bound_per_bucket[bucket], bins.max_extreme_per_bucket[bucket]);
                continue;
            }
            if (positive_sum)
            {
                addSaturating(count_bound_per_bucket[bucket], bins.max_extreme_per_bucket[bucket]);
                /// A saturated bin holds an unknown sum.
                if (bins.max_extreme_per_bucket[bucket] == std::numeric_limits<UInt32>::max())
                    bucket_is_unbounded[bucket] = true;
                continue;
            }
            count_bound_per_bucket[bucket] += bins.max_bin_per_bucket[bucket];
            /// A saturated bin holds an unknown number of rows.
            if (bins.max_bin_per_bucket[bucket] == std::numeric_limits<UInt16>::max())
                bucket_is_unbounded[bucket] = true;
        }
        producer_bins.push_back(std::move(bins.counts));
    }

    /// Hands over the table of a producer that never froze, under the session's `producer_buffers_mutex`. The
    /// merge adds its groups to the bounds (see `addToBounds`). `max_count_per_bucket`, unless null, holds
    /// the largest count of a group of each bucket in the table, which the producer measures where the
    /// pruning can run without a freeze (see `Aggregator::adaptiveTopKPrunesWithoutFreeze`). A table without
    /// it takes no part in the order of the buckets.
    void addMergeCountedTable(
        const AggregatedDataVariants & table, const std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> * max_count_per_bucket)
    {
        merge_counted_tables.push_back(&table);
        if (!max_count_per_bucket)
        {
            bucket_is_unbounded.fill(true);
            return;
        }
        for (size_t bucket = 0; bucket < ADAPTIVE_AGGREGATION_NUM_BUCKETS; ++bucket)
        {
            if (extremum)
                count_bound_per_bucket[bucket] = std::max(count_bound_per_bucket[bucket], (*max_count_per_bucket)[bucket]);
            else if (positive_sum)
                addSaturating(count_bound_per_bucket[bucket], (*max_count_per_bucket)[bucket]);
            else
                count_bound_per_bucket[bucket] += (*max_count_per_bucket)[bucket];
        }
    }

    /// Whether `table` is the table of a producer that never froze, whose groups the merge adds to the bounds.
    [[nodiscard]] bool isMergeCounted(const AggregatedDataVariants & table) const
    {
        return std::ranges::find(merge_counted_tables, &table) != merge_counted_tables.end();
    }

    /// Whether all `producers` handed their bins or their tables over, which the bounds rely on: if some
    /// producer handed over neither, the pruning cannot be used. Called after the finish barrier, before the
    /// merge starts.
    [[nodiscard]] bool countsEveryProducer(size_t producers) const { return producer_bins.size() + merge_counted_tables.size() == producers; }

    /// Whether a producer gave its positive-sum bins up, which saturates all of them: then no bin or bucket is bounded.
    [[nodiscard]] bool positiveSumsGivenUp() const { return positive_sums_given_up; }

    /// Raises the bound of `bucket` to `bound`, a rank that a group of the bucket outside the bins does not
    /// exceed, such as the NULL key that bucket 0 holds for a method that keeps it in a slot of its own (see
    /// `AdaptiveTopKNullKey`). Called after the finish barrier, before `orderBuckets`. The bound of a positive-sum rank
    /// is a key, which the bucket's bound takes in the units of the values.
    void raiseBucketBound(size_t bucket, UInt64 bound)
    {
        count_bound_per_bucket[bucket] = std::max(count_bound_per_bucket[bucket], positive_sum ? magnitudeOfKey(bound) : bound);
    }

    /// Orders the buckets for the merge by their bounds, `count_bound_per_bucket`. A table without the
    /// largest counts of its buckets is not in this order, which only lets the threshold rise later. Called
    /// once, after the finish barrier and before the merge starts.
    void orderBuckets();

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
        return bucket_is_unbounded[bucket] ? std::numeric_limits<UInt64>::max() : boundToKey(count_bound_per_bucket[bucket]);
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

    static ALWAYS_INLINE void raiseBound(std::span<UInt64> bounds, UInt64 hash, UInt64 key)
    {
        UInt64 & bound = bounds[bucketCountBin(hash)];
        bound = std::max(bound, key);
    }

    /// Takes the producers' finished bins out, to be freed once the merge has bounded its last bucket.
    std::vector<AdaptiveTopKCountBins> takeProducerBins() { return std::exchange(producer_bins, {}); }

    /// Selects what the merge does with unit `unit` of the `units` that split the bucket, each a run of its partitions
    /// and so of its bins, at the merge's threshold of the moment, `threshold`: a bin can hold a group of the
    /// top while its bound in `bounds` reaches the threshold. Marks the unit's bins that can in `alive`,
    /// which the merge reads for `Filter`.
    UnitSelection selectUnit(const BucketBounds & bounds, size_t unit, size_t units, UInt64 threshold, AliveBins & alive) const;

private:
    static void addSaturating(UInt64 & bound, UInt64 amount)
    {
        bound = amount > std::numeric_limits<UInt64>::max() - bound ? std::numeric_limits<UInt64>::max() : bound + amount;
    }

    const bool extremum = false;
    const bool positive_sum = false;
    /// Whether the rank keys of a positive-sum rank are those of an `Int64` sum.
    const bool signed_keys = false;
    /// The finished bins of the producers that froze, which the bounds of the bins sum (see
    /// `boundsForBucket`).
    std::vector<AdaptiveTopKCountBins> producer_bins;
    std::vector<const AggregatedDataVariants *> merge_counted_tables;
    /// The sum of every producer's largest bin in each bucket and of the bucket's largest count in every
    /// table that the merge counts and that brought it, raised by `raiseBucketBound`. It orders the buckets
    /// for the merge (see `orderBuckets`), and it bounds the ranks of the groups of every bucket but those of
    /// `bucket_is_unbounded` (see `bucketBound`).
    std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> count_bound_per_bucket{};
    std::array<bool, ADAPTIVE_AGGREGATION_NUM_BUCKETS> bucket_is_unbounded{};
    std::array<UInt8, ADAPTIVE_AGGREGATION_NUM_BUCKETS> bucket_order{};
    bool positive_sums_given_up = false;
};

}
