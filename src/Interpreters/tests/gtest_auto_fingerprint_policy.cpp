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
    EXPECT_EQ(AutoFingerprintPolicy::select(long_probe, build_keys, capacity, sample_rows, 402, sample_rows), Reason::Selected);
    EXPECT_EQ(AutoFingerprintPolicy::select(long_probe, build_keys, capacity, sample_rows, 403, sample_rows), Reason::HighMatchRate);

    /// The same sample still needs enough remaining work to pay for construction.
    EXPECT_EQ(AutoFingerprintPolicy::select(16 * build_keys, build_keys, capacity, sample_rows, 402, sample_rows), Reason::InsufficientSaving);

    /// A full source sample can contain fewer eligible probes after filtering NULLs or routing to a bucket.
    EXPECT_EQ(AutoFingerprintPolicy::select(long_probe, build_keys, capacity, 128, 0, sample_rows), Reason::Selected);
    EXPECT_EQ(AutoFingerprintPolicy::select(long_probe, build_keys, capacity, 128, 0, 128), Reason::SmallSample);
    EXPECT_EQ(AutoFingerprintPolicy::select(long_probe, build_keys, capacity, 0, 0, sample_rows), Reason::SmallSample);
}

}
