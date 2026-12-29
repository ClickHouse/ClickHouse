#include <gtest/gtest.h>

#include <array>
#include <limits>
#include <optional>

#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <Common/ThreadStatus.h>
#include <Common/tests/gtest_global_register.h>
#include <Core/SortDescription.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKNullKey.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKPruning.h>
#include <Interpreters/AdaptiveAggregation/TopK/AdaptiveTopKThreshold.h>
#include <Interpreters/Aggregator.h>

using namespace DB;

namespace
{

using Bound = BucketTopK::Bound;

constexpr UInt64 max_key = std::numeric_limits<UInt64>::max();

/// The key of an `Int64` sum.
UInt64 signedKey(Int64 value)
{
    return static_cast<UInt64>(value) ^ (1ULL << 63);
}

/// Adds a producer's partial sum of the NULL key, with key `rank`, as `Aggregator::accountAdaptiveTable` does.
void addPartialSum(AdaptiveTopKNullKey & key, UInt64 rank, bool signed_keys)
{
    AdaptiveTopKNullKey::TableRanks ranks;
    ranks.add(adaptiveSumMagnitudeOfKey(rank, signed_keys));
    key.addProducerRanks(ranks);
}

/// A hash whose count bin is bin `bin` of bucket `bucket`.
UInt64 hashOfBin(size_t bucket, size_t bin)
{
    return static_cast<UInt64>(bucket * adaptive_count_bins_per_bucket + bin) << 14;
}

}

TEST(AdaptiveTopKSumBounds, KeysAndMagnitudes)
{
    EXPECT_EQ(adaptiveSumMagnitudeOfKey(signedKey(0), true), 0);
    EXPECT_EQ(adaptiveSumMagnitudeOfKey(signedKey(-5), true), 5);
    EXPECT_EQ(adaptiveSumMagnitudeOfKey(signedKey(std::numeric_limits<Int64>::max()), true), std::numeric_limits<Int64>::max());
    EXPECT_EQ(adaptiveSumMagnitudeOfKey(signedKey(std::numeric_limits<Int64>::min()), true), 1ULL << 63);
    EXPECT_EQ(adaptiveSumMagnitudeOfKey(max_key, false), max_key);

    EXPECT_EQ(adaptiveSumBoundToKey(0, true), signedKey(0));
    EXPECT_EQ(adaptiveSumBoundToKey(5, true), signedKey(5));

    /// A signed sum can wrap once the magnitudes reach 2^63.
    EXPECT_EQ(adaptiveSumBoundToKey(1ULL << 63, true), max_key);
    EXPECT_EQ(adaptiveSumBoundToKey(max_key, true), max_key);
    EXPECT_EQ(adaptiveSumBoundToKey(max_key, false), max_key);
    EXPECT_EQ(adaptiveSumBoundToKey(5, false), 5);
}

TEST(AdaptiveTopKSumBounds, NullKeyBoundOnly)
{
    MainThreadStatus::getInstance();
    tryRegisterAggregateFunctions();
    const auto selection = [](const String & name, const DataTypes & types)
    {
        AggregateDescription aggregate;
        AggregateFunctionProperties properties;
        aggregate.function = AggregateFunctionFactory::instance().get(name, NullsAction::EMPTY, types, {}, properties);
        return BucketTopK::forAggregate(1, 0, aggregate, SortColumnDescription(name, -1, -1));
    };

    /// The magnitudes of two partial sums of `INT64_MIN` add up to 2^64.
    AdaptiveTopKNullKey signed_key;
    addPartialSum(signed_key, signedKey(std::numeric_limits<Int64>::min()), true);
    addPartialSum(signed_key, signedKey(std::numeric_limits<Int64>::min()), true);
    EXPECT_EQ(signed_key.upperBound(Bound::SignedSum), max_key);

    AdaptiveTopKNullKey small_signed_key;
    addPartialSum(small_signed_key, signedKey(7), true);
    addPartialSum(small_signed_key, signedKey(-3), true);
    EXPECT_EQ(small_signed_key.upperBound(Bound::SignedSum), signedKey(10));

    AdaptiveTopKNullKey unsigned_key;
    addPartialSum(unsigned_key, (1ULL << 63) + 1, false);
    addPartialSum(unsigned_key, (1ULL << 63) + 1, false);
    EXPECT_EQ(unsigned_key.upperBound(Bound::UnsignedSum), max_key);

    /// A partial sum is no lower bound, so the threshold takes nothing before the merge, and the unit that holds the NULL
    /// key offers it like a cell.
    AdaptiveTopKThreshold threshold(/*limit_=*/1, /*ascending_=*/false, /*best_possible_rank_=*/std::nullopt);
    const auto sum = selection("sum", {DB::make_intrusive<DataTypeInt32>()});
    ASSERT_EQ(sum.bound(), Bound::SignedSum);
    small_signed_key.offerBeforeMerge(threshold, sum, /*exact_count=*/false);
    EXPECT_EQ(threshold.current(), 0);
    EXPECT_FALSE(small_signed_key.replaceOffer(threshold, signedKey(4)));

    /// The NULL key of a count is offered with the sum of its ranks.
    AdaptiveTopKNullKey count_key;
    AdaptiveTopKNullKey::TableRanks count_ranks;
    count_ranks.add(3);
    count_ranks.add(4);
    count_key.addProducerRanks(count_ranks);
    AdaptiveTopKThreshold count_threshold(/*limit_=*/1, /*ascending_=*/false, /*best_possible_rank_=*/std::nullopt);
    count_key.offerBeforeMerge(count_threshold, selection("count", {}), /*exact_count=*/true);
    EXPECT_EQ(count_threshold.current(), 7);
}

TEST(AdaptiveTopKSumBounds, MergeCountedTablesSaturate)
{
    AggregatedDataVariants first;
    AggregatedDataVariants second;
    std::array<UInt64, ADAPTIVE_AGGREGATION_NUM_BUCKETS> max_per_bucket{};
    max_per_bucket[3] = (1ULL << 63) + 5;

    AdaptiveTopKPruning unsigned_pruning(Bound::UnsignedSum);
    unsigned_pruning.addMergeCountedTable(first, &max_per_bucket);
    unsigned_pruning.addMergeCountedTable(second, &max_per_bucket);
    EXPECT_EQ(unsigned_pruning.bucketBound(3), max_key);
    EXPECT_EQ(unsigned_pruning.bucketBound(4), 0);

    max_per_bucket[3] = 1ULL << 63;
    AdaptiveTopKPruning signed_pruning(Bound::SignedSum);
    signed_pruning.addMergeCountedTable(first, &max_per_bucket);
    signed_pruning.addMergeCountedTable(second, &max_per_bucket);
    EXPECT_EQ(signed_pruning.bucketBound(3), max_key);
    EXPECT_EQ(signed_pruning.bucketBound(4), signedKey(0));
}

TEST(AdaptiveTopKSumBounds, BinsSaturate)
{
    AdaptiveTopKBins bins;
    bins.allocate(Bound::UnsignedSum);
    bins.addSum(hashOfBin(5, 7), 1);

    /// The partial sum of a group in a producer's table can be any `UInt64`.
    bins.addSum(hashOfBin(5, 7), max_key);
    bins.addSum(hashOfBin(6, 0), 40);
    bins.addSum(hashOfBin(6, 1), 2);

    AdaptiveTopKPruning pruning(Bound::UnsignedSum);
    pruning.addProducerBins(AdaptiveTopKPruning::finalizeProducerBins(std::move(bins)));
    EXPECT_EQ(pruning.bucketBound(5), max_key);
    EXPECT_EQ(pruning.bucketBound(6), 40);
    const auto bounds = pruning.boundsForBucket(6);
    EXPECT_EQ(bounds[0], 40);
    EXPECT_EQ(bounds[1], 2);
    EXPECT_EQ(bounds[2], 0);
}

TEST(AdaptiveTopKSumBounds, BoundsBecomeKeys)
{
    AdaptiveTopKPruning pruning(Bound::SignedSum);
    std::array<UInt64, 3> bounds{0, 5, max_key};
    pruning.boundsToKeys(bounds);
    EXPECT_EQ(bounds[0], signedKey(0));
    EXPECT_EQ(bounds[1], signedKey(5));
    EXPECT_EQ(bounds[2], max_key);

    /// The NULL key's bound is a key, which the bucket's bound takes as the magnitude of its value.
    pruning.orderBuckets(/*producers=*/0, signedKey(100));
    EXPECT_EQ(pruning.bucketBound(0), signedKey(100));
    pruning.orderBuckets(/*producers=*/0, signedKey(-200));
    EXPECT_EQ(pruning.bucketBound(0), signedKey(200));
}

TEST(AdaptiveTopKSumBounds, GiveUp)
{
    /// Every bin takes the same amount: the bins cannot separate a top.
    AdaptiveTopKBins uniform;
    uniform.allocate(Bound::UnsignedSum);
    for (size_t round = 0; round < 4; ++round)
    {
        for (size_t bin = 0; bin < adaptive_count_bins; ++bin)
            uniform.addSum(static_cast<UInt64>(bin) << 14, 10);
        uniform.countPositiveSumRecords(adaptive_count_bins);
    }
    EXPECT_TRUE(uniform.positiveSumsGivenUp());

    /// A few heavy bins in many light ones keep the bins.
    AdaptiveTopKBins skewed;
    skewed.allocate(Bound::UnsignedSum);
    for (size_t round = 0; round < 4; ++round)
    {
        for (size_t bin = 0; bin < adaptive_count_bins; ++bin)
            skewed.addSum(static_cast<UInt64>(bin) << 14, bin % 1024 == 0 ? 1000000 : 1);
        skewed.countPositiveSumRecords(adaptive_count_bins);
    }
    EXPECT_FALSE(skewed.positiveSumsGivenUp());
}
