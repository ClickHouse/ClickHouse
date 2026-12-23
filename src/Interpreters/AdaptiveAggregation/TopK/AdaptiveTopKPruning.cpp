#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKPruning.h>

#include <algorithm>
#include <limits>
#include <Common/iota.h>

namespace DB
{

AdaptiveTopKPruning::ProducerBins AdaptiveTopKPruning::finalizeProducerCounts(AdaptiveTopKCountBins && counts)
{
    ProducerBins producer{.counts = std::move(counts)};
    if (producer.counts.isExtremum())
    {
        for (size_t bucket = 0; bucket < ADAPTIVE_AGGREGATION_NUM_BUCKETS; ++bucket)
        {
            const UInt64 * bucket_bins = producer.counts.extremes.get() + bucket * adaptive_extreme_bins_per_bucket;
            producer.max_extreme_per_bucket[bucket] = *std::max_element(bucket_bins, bucket_bins + adaptive_extreme_bins_per_bucket);
        }
        return producer;
    }
    for (size_t bucket = 0; bucket < ADAPTIVE_AGGREGATION_NUM_BUCKETS; ++bucket)
    {
        const UInt16 * bucket_bins = producer.counts.bins.get() + bucket * adaptive_count_bins_per_bucket;
        producer.max_bin_per_bucket[bucket] = *std::max_element(bucket_bins, bucket_bins + adaptive_count_bins_per_bucket);
    }
    return producer;
}

void AdaptiveTopKPruning::orderBuckets(size_t producers, UInt64 null_key_bound)
{
    chassert(producer_bins.size() + merge_counted_tables.size() == producers);
    count_bound_per_bucket[0] = std::max(count_bound_per_bucket[0], null_key_bound);
    iota(bucket_order.data(), bucket_order.size(), UInt8{0});
    std::ranges::stable_sort(bucket_order, [&](UInt8 lhs, UInt8 rhs) { return count_bound_per_bucket[lhs] > count_bound_per_bucket[rhs]; });
}

AdaptiveTopKPruning::BucketBounds AdaptiveTopKPruning::boundsForBucket(size_t bucket) const
{
    BucketBounds bounds{};
    if (extremum)
    {
        for (const auto & producer : producer_bins)
        {
            const UInt64 * extremes = producer.extremes.get() + bucket * adaptive_extreme_bins_per_bucket;
            for (size_t bin = 0; bin < adaptive_count_bins_per_bucket; ++bin)
                bounds[bin] = std::max(bounds[bin], extremes[bin >> adaptive_extreme_bin_shift]);
        }
        return bounds;
    }
    for (const auto & counts : producer_bins)
    {
        const UInt16 * bins = counts.bins.get() + bucket * adaptive_count_bins_per_bucket;
        for (size_t bin = 0; bin < adaptive_count_bins_per_bucket; ++bin)
        {
            if (bins[bin] == std::numeric_limits<UInt16>::max())
                bounds[bin] = std::numeric_limits<UInt64>::max();
            else if (bounds[bin] != std::numeric_limits<UInt64>::max())
                bounds[bin] += bins[bin];
        }
    }
    return bounds;
}

AdaptiveTopKPruning::BinSelection AdaptiveTopKPruning::selectBins(
    const BucketBounds & bounds,
    const AdaptivePartitionLayout & layout,
    size_t first_partition,
    size_t end_partition,
    UInt64 threshold,
    AliveBins & alive)
{
    chassert(first_partition < end_partition && layout.bucketOf(first_partition) == layout.bucketOf(end_partition - 1));
    chassert(adaptive_count_bins_per_bucket % layout.partitionsPerBucket() == 0);
    const size_t bins_per_partition = adaptive_count_bins_per_bucket / layout.partitionsPerBucket();
    const size_t first_bin = layout.subOf(first_partition) * bins_per_partition;
    const size_t bin_count = (end_partition - first_partition) * bins_per_partition;
    size_t alive_count = 0;
    for (size_t bin = first_bin; bin < first_bin + bin_count; ++bin)
    {
        alive[bin] = bounds[bin] >= threshold;
        alive_count += alive[bin];
    }
    if (!alive_count)
        return BinSelection::Skip;
    return alive_count == bin_count ? BinSelection::KeepAll : BinSelection::Filter;
}

}
