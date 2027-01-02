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
#include <Interpreters/AdaptiveAggregation/TopK/BucketTopK.h>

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

/// The magnitude of a signed contribution to a sum, including the smallest `Int64`.
inline UInt64 adaptiveSumMagnitude(Int64 value)
{
    return value < 0 ? static_cast<UInt64>(~value) + 1 : static_cast<UInt64>(value);
}

/// Recovers the magnitude of a `sum` from its rank key (see `BucketTopK::integerKey`). A `UInt64`
/// sum is its own key. An `Int64` sum has its sign bit flipped.
inline UInt64 adaptiveSumMagnitudeOfKey(UInt64 key, bool signed_keys)
{
    if (!signed_keys)
        return key;
    return adaptiveSumMagnitude(static_cast<Int64>(key ^ (1ULL << 63)));
}

/// The largest key of a `sum` whose value has a magnitude of at most `bound`.
inline UInt64 adaptiveSumBoundToKey(UInt64 bound, bool signed_keys)
{
    if (!signed_keys)
        return bound;
    return std::min<UInt64>(bound, std::numeric_limits<Int64>::max()) + (1ULL << 63);
}

/// A producer's bins for top-K pruning. Narrow row counters keep the bins in cache: a byte per bin takes the
/// rows and moves them to the wider counter of the bin when it would overflow. A saturated counter
/// leaves its bin unbounded so the merge cannot discard a group by undercounting it. For `min`, `max`
/// and `avg`, each bin holds the best rank seen so far. These ranks take 64 bits, so there are fewer bins
/// (see `adaptive_extreme_bin_shift`).
class AdaptiveTopKBins
{
public:
    [[nodiscard]] bool isAllocated() const { return row_counts != nullptr || extremes != nullptr || sums != nullptr; }

    /// Allocates the zeroed bins for a single kind of bound.
    void allocate(BucketTopK::Bound bound)
    {
        chassert(!isAllocated());
        if (bound == BucketTopK::Bound::Count)
        {
            row_counts = std::make_unique<UInt16[]>(adaptive_count_bins);
            recent_rows = std::make_unique<UInt8[]>(adaptive_count_bins);
        }
        else if (bound == BucketTopK::Bound::Maximum)
            extremes = std::make_unique<UInt64[]>(adaptive_extreme_bins);
        else
            sums = std::make_unique<UInt32[]>(adaptive_count_bins);
    }

    /// Adds one partial group, whose contribution is its count, best rank or sum magnitude.
    ALWAYS_INLINE void addGroup(UInt64 hash, UInt64 contribution)
    {
        if (row_counts)
            add(hash, contribution);
        else if (extremes)
            addExtreme(hash, contribution);
        else
            addSum(hash, contribution);
    }

    /// Adds `amount`, the magnitude of the value of a row or of the sum of a group, to the bin of `hash`, saturating.
    ALWAYS_INLINE void addSum(UInt64 hash, UInt64 amount)
    {
        const UInt64 clamped = std::min<UInt64>(amount, std::numeric_limits<UInt32>::max());
        UInt32 & bin = sums[adaptiveCountBin(hash)];
        bin = static_cast<UInt32>(std::min<UInt64>(UInt64{bin} + clamped, std::numeric_limits<UInt32>::max()));
        sums_max_bin = std::max(sums_max_bin, bin);
        if (__builtin_add_overflow(sums_total, clamped, &sums_total))
            sums_total = std::numeric_limits<UInt64>::max();
    }

    /// After four records per bin on average, a largest bin below eight times the mean suggests
    /// that the sums are too uniform to separate the top groups. Even uniform bins can prune when
    /// their mean is below the `HAVING` bound, so keep collecting them in that case.
    void countPositiveSumRecords(size_t records, UInt64 having_rank = 0, bool signed_keys = false)
    {
        sums_records += records;
        if (sums_records >= 4 * adaptive_count_bins && UInt64{sums_max_bin} * adaptive_count_bins / 8 < sums_total
            && adaptiveSumBoundToKey(sums_total / adaptive_count_bins, signed_keys) >= having_rank)
            giveUpPositiveSums();
    }

    /// Saturates every bin, so that no bin bounds anything, and stops taking values.
    void giveUpPositiveSums()
    {
        std::fill(sums.get(), sums.get() + adaptive_count_bins, std::numeric_limits<UInt32>::max());
        sums_given_up = true;
    }

    [[nodiscard]] bool positiveSumsGivenUp() const { return sums_given_up; }

    [[nodiscard]] bool holdsRowCounts() const { return row_counts != nullptr; }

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
        {
            const UInt16 count = rowCount(bin);
            if (count < bound && count != std::numeric_limits<UInt16>::max())
                rows += count;
        }
        return rows;
    }

    /// Appends the row count of every bin that holds rows to `counts`: for a saturated bin the largest
    /// counter value, which is the least it can hold.
    void appendNonEmpty(std::vector<UInt64> & counts) const
    {
        for (size_t bin = 0; bin < adaptive_count_bins; ++bin)
            if (const UInt16 count = rowCount(bin))
                counts.push_back(count);
    }

    /// Adds the rows of a contribution to the bin of its group's hash.
    ALWAYS_INLINE void add(UInt64 hash, UInt64 contribution)
    {
        addRows(recent_rows.get(), row_counts.get(), hash, contribution);
    }

    /// Adds the rows of `size` records: `multiplicities[i]` rows for record `i`, or one row each when
    /// `multiplicities` is null.
    void addBatch(const UInt64 * hashes, const UInt32 * multiplicities, size_t size)
    {
        /// A store through `UInt8 *` may alias the members, so the loop keeps the pointers in locals.
        UInt8 * const recent = recent_rows.get();
        UInt16 * const counts = row_counts.get();
        for (size_t i = 0; i < size; ++i)
            addRows(recent, counts, hashes[i], multiplicities ? multiplicities[i] : 1);
    }

    /// Takes `rows` rows out of the bin of `hash`. The caller guarantees that `add` put them there. A
    /// saturated counter may have lost rows, so it stays saturated. Any other bin holds every row added to it, and
    /// the rows come out exactly.
    ALWAYS_INLINE void remove(UInt64 hash, UInt64 rows)
    {
        const size_t bin = adaptiveCountBin(hash);
        if (row_counts[bin] == std::numeric_limits<UInt16>::max())
            return;
        const UInt64 from_recent = std::min<UInt64>(rows, recent_rows[bin]);
        recent_rows[bin] = static_cast<UInt8>(recent_rows[bin] - from_recent);
        rows -= from_recent;
        chassert(row_counts[bin] >= rows);
        row_counts[bin] = static_cast<UInt16>(row_counts[bin] - rows);
    }

    /// Moves all rows to `row_counts`, which the merge reads. The bins take no rows after this.
    void finishRowCounts()
    {
        for (size_t bin = 0; bin < adaptive_count_bins; ++bin)
            row_counts[bin] = rowCount(bin);
        recent_rows.reset();
    }

private:
    friend class AdaptiveTopKPruning;

    static ALWAYS_INLINE void addRows(UInt8 * recent, UInt16 * counts, UInt64 hash, UInt64 rows)
    {
        const size_t bin = adaptiveCountBin(hash);
        rows += recent[bin];
        if (rows > std::numeric_limits<UInt8>::max()) [[unlikely]]
        {
            counts[bin] = static_cast<UInt16>(std::min<UInt64>(counts[bin] + rows, std::numeric_limits<UInt16>::max()));
            rows = 0;
        }
        recent[bin] = static_cast<UInt8>(rows);
    }

    /// The rows of a bin, or the largest counter value when it holds at least that many.
    [[nodiscard]] UInt16 rowCount(size_t bin) const
    {
        return static_cast<UInt16>(std::min<UInt32>(UInt32{row_counts[bin]} + recent_rows[bin], std::numeric_limits<UInt16>::max()));
    }

    /// The rows of a bin are the sum of its two counters. `finishRowCounts` frees `recent_rows`.
    std::unique_ptr<UInt16[]> row_counts;
    std::unique_ptr<UInt8[]> recent_rows;
    std::unique_ptr<UInt64[]> extremes;
    std::unique_ptr<UInt32[]> sums;
    size_t sums_records = 0;
    UInt64 sums_total = 0;
    UInt32 sums_max_bin = 0;
    bool sums_given_up = false;
};

/// Bounds the ranks of groups for a top-K (see `Aggregator::Params::bucket_top_k`). Producers update
/// their bins for each staged record and each group in tables they spill or hand to the merge. A producer
/// without bins hands over its table and the merge includes its groups in the bounds of each bucket.
///
/// Summing counts gives an upper bound for every group in a bin. Each row adds at most one, and a union
/// of distinct values has at most as many elements as its parts together. For `min` and `max`, the best
/// rank of any row or partial group in the bin bounds the final rank of each group. The same bound
/// applies to `avg` in either direction with an allowance for rounding (see `AdaptiveTopKAvg`).
///
/// The merge starts with the buckets with the highest bounds so the threshold rises early. It skips
/// buckets, units, records and cells whose bounds fall below the threshold (see `AdaptiveTopKThreshold`).
///
/// The sum of the magnitudes of a bin's rows and partial sums bounds every group's final sum.
/// If the sum can wrap, its bound is the largest key. These bounds add like row counts and become
/// rank keys before comparison (see `boundToKey`).
class AdaptiveTopKPruning
{
public:
    using Bound = BucketTopK::Bound;

    explicit AdaptiveTopKPruning(Bound bound_) : bound_kind(bound_)
    {
    }

    [[nodiscard]] Bound bound() const { return bound_kind; }

    [[nodiscard]] UInt64 boundToKey(UInt64 value) const { return adaptiveSumBoundToKey(value, bound_kind == Bound::SignedSum); }

    /// Maps the bounds of a bucket's bins to rank keys, before `selectBins` compares them with the threshold.
    void boundsToKeys(std::span<UInt64> bounds) const
    {
        if (bound_kind == Bound::SignedSum)
            for (auto & value : bounds)
                value = boundToKey(value);
    }

    /// A producer's finished bins and the largest bin of each bucket.
    struct ProducerBins
    {
        AdaptiveTopKBins bins;
        std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> max_per_bucket{};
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
    static ProducerBins finalizeProducerBins(AdaptiveTopKBins && bins);

    /// Takes a producer's bins under the session's `producer_buffers_mutex`. Each bucket's bound combines
    /// the largest bins by summing contributions or taking the best rank for `min`, `max` and `avg`.
    void addProducerBins(ProducerBins && producer)
    {
        positive_sums_given_up |= producer.bins.positiveSumsGivenUp();
        for (size_t bucket = 0; bucket < ADAPTIVE_AGGREGATION_NUM_BUCKETS; ++bucket)
        {
            const UInt64 maximum = producer.max_per_bucket[bucket];
            combine(rank_bound_per_bucket[bucket], maximum);

            /// A saturated counter holds an unknown amount. A maximum is always exact.
            if (bound_kind == Bound::Count && maximum == std::numeric_limits<UInt16>::max())
                bucket_is_unbounded[bucket] = true;
            if (usesSumBins() && maximum == std::numeric_limits<UInt32>::max())
                bucket_is_unbounded[bucket] = true;
        }
        producer_bins.push_back(std::move(producer.bins));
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
        if (!max_rank_per_bucket)
        {
            bucket_is_unbounded.fill(true);
            return;
        }
        for (size_t bucket = 0; bucket < ADAPTIVE_AGGREGATION_NUM_BUCKETS; ++bucket)
            combine(rank_bound_per_bucket[bucket], (*max_rank_per_bucket)[bucket]);
    }

    /// Whether `table` is the table of a producer without bins, whose groups the merge adds to the bounds.
    [[nodiscard]] bool isMergeCounted(const AggregatedDataVariants & table) const
    {
        return std::ranges::find(merge_counted_tables, &table) != merge_counted_tables.end();
    }

    /// Whether some producer gave its positive-sum bins up, which leaves no bin or bucket bounded.
    [[nodiscard]] bool positiveSumsGivenUp() const { return positive_sums_given_up; }

    /// Orders the buckets by their bounds after all producers have handed over their bins or tables.
    /// The NULL group belongs to bucket 0 but has no bin, so its bound also contributes there.
    /// A table without per-bucket maxima cannot help the ordering, so the threshold may rise later.
    void orderBuckets(size_t producers, UInt64 null_key_bound);

    /// The bucket that the merge claim `claim` takes: the buckets with the largest bounds come first.
    [[nodiscard]] UInt32 bucketToMerge(UInt32 claim) const { return bucket_order[claim]; }

    /// A saturated count or a table without per-bucket maxima leaves the bucket unbounded.
    /// The merge skips a bucket whose bound falls below `AdaptiveTopKThreshold::forPruning`
    /// without reading its bins.
    [[nodiscard]] UInt64 bucketBound(size_t bucket) const
    {
        return bucket_is_unbounded[bucket] ? std::numeric_limits<UInt64>::max() : boundToKey(rank_bound_per_bucket[bucket]);
    }

    /// Sums the producers' counts or takes their best extremum ranks. Saturated counters have no bound.
    /// The merge includes groups from tables handed over without bins.
    [[nodiscard]] BucketBounds boundsForBucket(size_t bucket) const;

    /// Adds the contribution of a group from a table without bins to its bucket's bounds.
    ALWAYS_INLINE void addToBounds(std::span<UInt64> bounds, UInt64 hash, UInt64 contribution) const
    {
        combine(bounds[bucketCountBin(hash)], contribution);
    }

    /// Takes the producers' finished bins out, to be freed once the merge has bounded its last bucket.
    std::vector<AdaptiveTopKBins> takeProducerBins() { return std::exchange(producer_bins, {}); }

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
    static void addSaturating(UInt64 & bound, UInt64 amount)
    {
        bound = amount > std::numeric_limits<UInt64>::max() - bound ? std::numeric_limits<UInt64>::max() : bound + amount;
    }

    [[nodiscard]] bool usesSumBins() const { return bound_kind == Bound::SignedSum || bound_kind == Bound::UnsignedSum; }

    void combine(UInt64 & value, UInt64 contribution) const
    {
        if (bound_kind == Bound::Maximum)
            value = std::max(value, contribution);
        else
            addSaturating(value, contribution);
    }

    const Bound bound_kind;

    /// The finished bins of the producers (see `boundsForBucket`).
    std::vector<AdaptiveTopKBins> producer_bins;
    std::vector<const AggregatedDataVariants *> merge_counted_tables;

    /// Combines each producer's largest bin or group rank per bucket. `orderBuckets` includes
    /// the separate NULL group in bucket 0. The result bounds the ranks in every bucket except those
    /// marked in `bucket_is_unbounded` (see `bucketBound`).
    std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> rank_bound_per_bucket{};
    std::array<bool, ADAPTIVE_AGGREGATION_NUM_BUCKETS> bucket_is_unbounded{};
    std::array<UInt8, ADAPTIVE_AGGREGATION_NUM_BUCKETS> bucket_order{};
    bool positive_sums_given_up = false;
};

}
