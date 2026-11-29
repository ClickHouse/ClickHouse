#include <Interpreters/HashJoin/AutoFingerprintPolicy.h>

#include <gtest/gtest.h>

namespace DB
{

TEST(AutoFingerprintPolicy, InitialHitRateCutoff)
{
    constexpr size_t build_keys = 131072;
    constexpr size_t capacity = 262144;
    constexpr size_t sample_rows = AutoFingerprintPolicy::initial_sample_rows;
    constexpr uint64_t long_probe = 1ULL << 30;
    using Reason = AutoFingerprintPolicy::Reason;

    /// Adding eight possible hits places 402 hits below 10% and 403 above it.
    EXPECT_EQ(AutoFingerprintPolicy::select(long_probe, build_keys, capacity, sample_rows, 402), Reason::Selected);
    EXPECT_EQ(AutoFingerprintPolicy::select(long_probe, build_keys, capacity, sample_rows, 403), Reason::HighMatchRate);

    /// The same sample still needs enough remaining work to pay for construction.
    EXPECT_EQ(AutoFingerprintPolicy::select(16 * build_keys, build_keys, capacity, sample_rows, 402), Reason::InsufficientSaving);
}

}
