#include <gtest/gtest.h>

#include <cmath>
#include <limits>
#include <numbers>

#include <Processors/QueryPlan/RuntimeFilterBloomSizing.h>
#include <Common/Exception.h>

namespace DB
{
namespace
{

TEST(RuntimeFilterBloomSizing, ResolvesDefaultsAndValidatesMaxima)
{
    const auto defaults = resolveRuntimeBloomFilterDefaults({0, 0});
    EXPECT_EQ(defaults.bytes, 512 * 1024);
    EXPECT_EQ(defaults.hash_functions, 3);

    EXPECT_NO_THROW(validateRuntimeBloomFilterParameters({16 * 1024 * 1024, 10}));
    EXPECT_THROW(validateRuntimeBloomFilterParameters({16 * 1024 * 1024 + 1, 10}), Exception);
    EXPECT_THROW(validateRuntimeBloomFilterParameters({16 * 1024 * 1024, 11}), Exception);
}

TEST(RuntimeFilterBloomSizing, OccupancyHandlesEdgesAndIsMonotonic)
{
    const RuntimeBloomFilterParameters parameters{512 * 1024, 3};
    EXPECT_DOUBLE_EQ(estimateRuntimeBloomFilterSetBitsRatio(0, parameters), 0.0);

    const Float64 tiny = estimateRuntimeBloomFilterSetBitsRatio(1.0, RuntimeBloomFilterParameters{std::numeric_limits<UInt64>::max(), 1});
    EXPECT_GT(tiny, 0.0);
    EXPECT_LT(estimateRuntimeBloomFilterSetBitsRatio(100, parameters), estimateRuntimeBloomFilterSetBitsRatio(1000, parameters));
}

TEST(RuntimeFilterBloomSizing, StatisticsSizingRetainsCapAndConfiguredMinimum)
{
    EXPECT_EQ(growRuntimeBloomFilterBytesFromStats(1ULL << 40, 3, 512 * 1024, 0.5), 4 * 1024 * 1024);
    EXPECT_EQ(growRuntimeBloomFilterBytesFromStats(1ULL << 40, 3, 8 * 1024 * 1024, 0.5), 8 * 1024 * 1024);
}

TEST(RuntimeFilterBloomSizing, SentFilterIsNotSizedAboveTheCap)
{
    constexpr UInt64 default_bytes = 512 * 1024;
    constexpr UInt64 cap = 4 * 1024 * 1024;
    /// The most keys that `bytes` hold at half fill with three hash functions.
    const auto keys_at_half_fill = [](UInt64 bytes) { return static_cast<UInt64>(static_cast<double>(bytes) * 8 * std::numbers::ln2 / 3); };

    EXPECT_EQ(sentRuntimeBloomFilterBytesForKeys(1000, 3, default_bytes, 0.7), default_bytes);
    EXPECT_EQ(sentRuntimeBloomFilterBytesForKeys(keys_at_half_fill(cap), 3, default_bytes, 0.7), cap);
    EXPECT_EQ(sentRuntimeBloomFilterBytesForKeys(keys_at_half_fill(cap) + 1, 3, default_bytes, 0.7), 0);

    /// A larger default moves the cap.
    EXPECT_EQ(sentRuntimeBloomFilterBytesForKeys(keys_at_half_fill(2 * cap), 3, 2 * cap, 0.7), 2 * cap);
    EXPECT_EQ(sentRuntimeBloomFilterBytesForKeys(keys_at_half_fill(2 * cap) + 1, 3, 2 * cap, 0.7), 0);

    EXPECT_EQ(sentRuntimeBloomFilterBytesForKeys(1000, 3, default_bytes, 0.0), 0);
    EXPECT_EQ(sentRuntimeBloomFilterBytesForKeys(1000, 3, default_bytes, std::numeric_limits<Float64>::quiet_NaN()), 0);
}

TEST(RuntimeFilterBloomSizing, MaxRatioOfSetBitsKeepsTheFalsePositiveRate)
{
    EXPECT_EQ(maxRatioOfSetBitsAtBitsPerKey(0.7, 3, 3), 0.7);
    EXPECT_EQ(maxRatioOfSetBitsAtBitsPerKey(0.7, 0, 3), 0.7);

    for (const Float64 max_ratio_of_set_bits : {0.005, 0.05, 0.4, 0.7})
    {
        const Float64 false_positive_rate = std::pow(max_ratio_of_set_bits, 3.0);
        EXPECT_NEAR(
            std::pow(maxRatioOfSetBitsAtBitsPerKey(max_ratio_of_set_bits, 3, 8), 8.0), false_positive_rate, 1e-12 * false_positive_rate)
            << max_ratio_of_set_bits;
    }

    EXPECT_EQ(maxRatioOfSetBitsAtBitsPerKey(0.0, 3, 8), 0.0);
    EXPECT_EQ(maxRatioOfSetBitsAtBitsPerKey(1.0, 3, 8), 1.0);

    EXPECT_GT(growRuntimeBloomFilterBytesFromStats(50000, 8, 256, 0.4), growRuntimeBloomFilterBytesFromStats(50000, 8, 256, 0.5));
}

}
}
