#include <AggregateFunctions/QuantileTDigest.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/Exception.h>
#include <Common/SipHash.h>

#include <gtest/gtest.h>

#include <limits>
#include <vector>

using namespace DB;

namespace DB::ErrorCodes
{
extern const int LOGICAL_ERROR;
}

namespace
{

/// The default instantiation, used by the aggregate functions and the `tdigest` statistics.
using TDigestFloat32 = QuantileTDigest<Float64>;
using TDigestFloat64 = QuantileTDigest<Float64, Float64, Float64>;

template <typename Digest>
String serializeDigest(const Digest & digest)
{
    WriteBufferFromOwnString buf;
    digest.serialize(buf);
    buf.finalize();
    return buf.str();
}

template <typename Digest>
void deserializeDigest(Digest & digest, const String & bytes)
{
    ReadBufferFromString buf(bytes);
    digest.deserialize(buf);
}

/// Values of both signs in a pseudo-random order, so that compressing sorts them.
std::vector<Float64> makeShuffledValues(size_t rows)
{
    std::vector<Float64> values;
    values.reserve(rows);
    for (size_t i = 0; i < rows; ++i)
        values.push_back(static_cast<Float64>((i * 7919) % rows) - static_cast<Float64>(rows / 3));
    return values;
}

template <typename Digest>
void checkCompressedCentroidsRoundTrip()
{
    Digest digest;
    const auto values = makeShuffledValues(10000);
    for (Float64 value : values)
        digest.add(value);

    const String serialized = serializeDigest(digest);
    const auto compressed = digest.getCompressedCentroids();
    /// The digest is not modified.
    EXPECT_EQ(serializeDigest(digest), serialized);

    ASSERT_FALSE(compressed.empty());
    ASSERT_LE(compressed.size(), Digest::getMaxCentroids());
    Float64 total = 0;
    for (size_t i = 0; i < compressed.size(); ++i)
    {
        if (i > 0)
            EXPECT_LE(compressed[i - 1].mean, compressed[i].mean);
        total += static_cast<Float64>(compressed[i].count);
    }
    EXPECT_EQ(total, static_cast<Float64>(values.size()));
    EXPECT_EQ(compressed.front().mean, -static_cast<Float64>(values.size() / 3));

    /// `serialize` writes exactly these centroids.
    String expected;
    {
        WriteBufferFromString buf(expected);
        writeVarUInt(compressed.size(), buf);
        buf.write(reinterpret_cast<const char *>(compressed.data()), compressed.size() * sizeof(compressed[0]));
        buf.finalize();
    }
    EXPECT_EQ(serialized, expected);

    /// Restoring the centroids is the same as deserializing them.
    Digest restored;
    restored.restoreCompressed({compressed.data(), compressed.size()});
    EXPECT_EQ(serializeDigest(restored), serialized);
    Digest deserialized;
    deserializeDigest(deserialized, serialized);
    for (Float64 value : {-4000.0, -1.5, 0.0, 1234.0, 6666.5, 1e6})
        EXPECT_EQ(restored.getCountLessThan(value), deserialized.getCountLessThan(value)) << value;
    for (Float64 level : {0.0, 0.01, 0.5, 0.99, 1.0})
        EXPECT_EQ(restored.get(level), deserialized.get(level)) << level;

    /// An empty digest has no centroids.
    EXPECT_TRUE(Digest().getCompressedCentroids().empty());
}

/// `count` centroids with the means `start + step * i` in order and the counts `1 + i % count_period`.
template <typename Digest>
std::vector<typename Digest::Centroid> makeSortedCentroids(size_t count, Float64 start, Float64 step, size_t count_period)
{
    std::vector<typename Digest::Centroid> centroids;
    for (size_t i = 0; i < count; ++i)
        centroids.emplace_back(start + step * static_cast<Float64>(i), static_cast<Float64>(1 + i % count_period));
    return centroids;
}

template <typename Digest>
void expectCompressedInOrder(const Digest & digest, Float64 expected_rows)
{
    const auto centroids = digest.getCompressedCentroids();
    ASSERT_LE(centroids.size(), Digest::getMaxCentroids());
    Float64 rows = 0;
    for (size_t i = 0; i < centroids.size(); ++i)
    {
        if (i > 0)
            EXPECT_LE(centroids[i - 1].mean, centroids[i].mean) << i;
        rows += static_cast<Float64>(centroids[i].count);
    }
    EXPECT_EQ(rows, expected_rows);
}

template <typename Digest>
void checkMergeSortedCentroids()
{
    /// Means of both sides coincide at the multiples of 6, and the right side repeats every mean.
    const auto left = makeSortedCentroids<Digest>(1500, -3000, 3, 7);
    auto right = makeSortedCentroids<Digest>(900, -1000, 2, 5);
    const auto right_once = right;
    right.clear();
    for (const auto & centroid : right_once)
    {
        right.push_back(centroid);
        right.push_back(centroid);
    }
    Float64 rows = 0;
    for (const auto & centroid : left)
        rows += static_cast<Float64>(centroid.count);
    for (const auto & centroid : right)
        rows += static_cast<Float64>(centroid.count);

    /// The same state as adding the centroids and compressing, which sorts them.
    Digest expected;
    expected.restoreCompressed(left);
    Digest right_digest;
    right_digest.restoreCompressed(right);
    expected.merge(right_digest);
    expected.compress();

    Digest merged;
    merged.restoreCompressed(left);
    merged.mergeSortedCentroids(right);
    EXPECT_EQ(serializeDigest(merged), serializeDigest(expected));
    expectCompressedInOrder(merged, rows);

    /// Into an empty digest.
    Digest from_empty;
    from_empty.mergeSortedCentroids(right);
    Digest expected_from_empty;
    expected_from_empty.merge(right_digest);
    expected_from_empty.compress();
    EXPECT_EQ(serializeDigest(from_empty), serializeDigest(expected_from_empty));

    /// Nothing to merge leaves a compressed digest as it is, and an empty digest empty.
    const String merged_state = serializeDigest(merged);
    merged.mergeSortedCentroids({});
    EXPECT_EQ(serializeDigest(merged), merged_state);
    Digest empty;
    empty.mergeSortedCentroids({});
    EXPECT_TRUE(empty.getCompressedCentroids().empty());
    EXPECT_EQ(serializeDigest(empty), serializeDigest(Digest()));

    /// A digest with added centroids is compressed first.
    Digest added;
    Digest added_compressed;
    for (Float64 value : makeShuffledValues(5000))
    {
        added.add(value);
        added_compressed.add(value);
    }
    added_compressed.compress();
    added.mergeSortedCentroids(right);
    added_compressed.mergeSortedCentroids(right);
    EXPECT_EQ(serializeDigest(added), serializeDigest(added_compressed));
}

}

/// The serialized states and quantiles of the default instantiation (`Float32` centroids) are the ones that the
/// `quantileTDigest` and `quantileTDigestWeighted` aggregate functions produced before `Float64` centroids were possible.
TEST(QuantileTDigest, DefaultInstantiationIsUnchanged)
{
    {
        TDigestFloat32 digest;
        for (UInt64 i = 0; i < 100000; ++i)
            digest.add(static_cast<Float64>((i * i) % 100003));
        const String state = serializeDigest(digest);
        EXPECT_EQ(state.size(), 4578u);
        EXPECT_EQ(sipHash64(state.data(), state.size()), 6914267189902886696ULL);
        EXPECT_EQ(digest.getFloat(0.01), 1004.80597f);
        EXPECT_EQ(digest.getFloat(0.1), 10007.533f);
        EXPECT_EQ(digest.getFloat(0.5), 49877.89f);
        EXPECT_EQ(digest.getFloat(0.9), 90001.53f);
        EXPECT_EQ(digest.getFloat(0.99), 99006.555f);
    }
    {
        TDigestFloat32 digest;
        for (UInt64 i = 0; i < 50000; ++i)
            digest.add(static_cast<Float64>((i * 7919) % 10007), i % 5 + 1);
        const String state = serializeDigest(digest);
        EXPECT_EQ(state.size(), 4090u);
        EXPECT_EQ(sipHash64(state.data(), state.size()), 12479277153059872056ULL);
        EXPECT_EQ(digest.getFloat(0.01), 99.45624f);
        EXPECT_EQ(digest.getFloat(0.1), 1000.4228f);
        EXPECT_EQ(digest.getFloat(0.5), 5003.4287f);
        EXPECT_EQ(digest.getFloat(0.9), 9005.86f);
        EXPECT_EQ(digest.getFloat(0.99), 9906.454f);
    }
    {
        TDigestFloat32 digest;
        for (UInt64 i = 0; i < 100000; ++i)
            digest.add(1'700'000'000.0 + static_cast<Float64>(i));
        const String state = serializeDigest(digest);
        EXPECT_EQ(state.size(), 4882u);
        EXPECT_EQ(sipHash64(state.data(), state.size()), 13068437301338270927ULL);
    }
}

TEST(QuantileTDigest, Float64CentroidsKeepLargeValues)
{
    /// `DateTime`-like values with a resolution of one second. Near 1.7e9, `Float32` has a resolution of 128 seconds.
    {
        constexpr UInt64 rows = 100000;
        const Float64 start = 1'700'000'037;
        TDigestFloat32 digest32;
        TDigestFloat64 digest64;
        for (UInt64 i = 0; i < rows; ++i)
        {
            digest32.add(start + static_cast<Float64>(i));
            digest64.add(start + static_cast<Float64>(i));
        }

        EXPECT_EQ(digest64.get(0.0), start);
        EXPECT_EQ(digest64.get(1.0), start + static_cast<Float64>(rows - 1));
        EXPECT_NE(digest32.get(0.0), start);
        for (Float64 level : {0.001, 0.1, 0.25, 0.5, 0.75, 0.9, 0.999})
        {
            EXPECT_NEAR(digest64.get(level), start + level * static_cast<Float64>(rows), 0.002 * rows) << level;
            const Float64 value = start + level * static_cast<Float64>(rows) + 0.5;
            EXPECT_NEAR(digest64.getCountLessThan(value), level * static_cast<Float64>(rows), 0.002 * rows) << level;
        }
    }

    /// Integers around 2^40. `Float32` has a resolution of 2^17 there and collapses all of them into one value.
    {
        const Float64 base = static_cast<Float64>(1ULL << 40);
        TDigestFloat32 digest32;
        TDigestFloat64 digest64;
        for (UInt64 i = 0; i < 1000; ++i)
        {
            digest32.add(base + static_cast<Float64>(i));
            digest64.add(base + static_cast<Float64>(i));
        }

        EXPECT_EQ(digest32.get(0.0), digest32.get(1.0));
        EXPECT_EQ(digest64.get(0.0), base);
        EXPECT_EQ(digest64.get(1.0), base + 999);
        EXPECT_NEAR(digest64.get(0.5), base + 500, 10);
        EXPECT_NEAR(digest64.getCountLessThan(base + 500), 500, 10);
    }

    /// Weights above 2^24 are exact in `Float64` counts.
    {
        const UInt64 weight = (1ULL << 30) + 1;
        TDigestFloat32 digest32;
        TDigestFloat64 digest64;
        digest32.add(1.0, weight);
        digest64.add(1.0, weight);
        EXPECT_EQ(digest64.getCompressedCentroids().front().count, static_cast<Float64>(weight));
        EXPECT_NE(static_cast<Float64>(digest32.getCompressedCentroids().front().count), static_cast<Float64>(weight));
    }
}

TEST(QuantileTDigest, CompressedCentroidsRoundTrip)
{
    checkCompressedCentroidsRoundTrip<TDigestFloat32>();
    checkCompressedCentroidsRoundTrip<TDigestFloat64>();
}

TEST(QuantileTDigest, MergeSortedCentroids)
{
    checkMergeSortedCentroids<TDigestFloat32>();
    checkMergeSortedCentroids<TDigestFloat64>();
}

TEST(QuantileTDigest, MergeSortedCentroidsKeepsEqualMeansInOrder)
{
    using Centroid = TDigestFloat64::Centroid;
    /// Twelve rows are too few to combine any two centroids, so the merged order is visible: the centroids of the digest
    /// come first among equal means.
    TDigestFloat64 digest;
    digest.restoreCompressed(std::vector<Centroid>{Centroid(1.0, 1.0), Centroid(1.0, 2.0), Centroid(5.0, 1.0)});
    digest.mergeSortedCentroids(std::vector<Centroid>{Centroid(0.0, 1.0), Centroid(1.0, 3.0), Centroid(5.0, 4.0)});

    const auto centroids = digest.getCompressedCentroids();
    const std::vector<std::pair<Float64, Float64>> expected = {{0.0, 1.0}, {1.0, 1.0}, {1.0, 2.0}, {1.0, 3.0}, {5.0, 1.0}, {5.0, 4.0}};
    ASSERT_EQ(centroids.size(), expected.size());
    for (size_t i = 0; i < expected.size(); ++i)
    {
        EXPECT_EQ(centroids[i].mean, expected[i].first) << i;
        EXPECT_EQ(centroids[i].count, expected[i].second) << i;
    }
    EXPECT_EQ(digest.getCountEqual(1.0), 6.0);
    EXPECT_EQ(digest.getCountEqual(5.0), 5.0);
    EXPECT_EQ(digest.getCountLessThan(1e9), 12.0);
}

TEST(QuantileTDigest, MergeSortedCentroidsStaysWithinMaxCentroids)
{
    /// Merging many runs of the maximum number of centroids, with equal and with growing counts.
    TDigestFloat64 digest;
    Float64 rows = 0;
    for (size_t run = 0; run < 40; ++run)
    {
        const auto centroids = makeSortedCentroids<TDigestFloat64>(
            TDigestFloat64::getMaxCentroids(), static_cast<Float64>(run), 40, run % 2 ? 1 : 1000000);
        for (const auto & centroid : centroids)
            rows += static_cast<Float64>(centroid.count);
        digest.mergeSortedCentroids(centroids);
        ASSERT_LE(digest.getCompressedCentroids().size(), TDigestFloat64::getMaxCentroids()) << run;
    }
    expectCompressedInOrder(digest, rows);
    EXPECT_EQ(digest.getCountLessThan(1e9), rows);
}

TEST(QuantileTDigest, MergeSortedCentroidsChecksCentroids)
{
    /// In debug and sanitizer builds constructing a `LOGICAL_ERROR` aborts the process, so the throw cannot be caught.
#ifndef DEBUG_OR_SANITIZER_BUILD
    using Centroid = TDigestFloat64::Centroid;
    const Float64 nan = std::numeric_limits<Float64>::quiet_NaN();
    const Float64 inf = std::numeric_limits<Float64>::infinity();

    const std::vector<std::vector<Centroid>> invalid = {
        {Centroid(nan, 1.0)},
        {Centroid(1.0, 0.0)},
        {Centroid(1.0, -1.0)},
        {Centroid(1.0, nan)},
        {Centroid(1.0, inf)},
        {Centroid(1.0, 1.0), Centroid(2.0, 1.0), Centroid(1.5, 1.0)},
    };
    for (size_t i = 0; i < invalid.size(); ++i)
    {
        TDigestFloat64 digest;
        for (Float64 value : makeShuffledValues(1000))
            digest.add(value);
        const String state = serializeDigest(digest);
        try
        {
            digest.mergeSortedCentroids(invalid[i]);
            ADD_FAILURE() << "invalid centroids " << i << " were merged";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::LOGICAL_ERROR) << i;
        }
        /// The digest was not modified.
        EXPECT_EQ(serializeDigest(digest), state) << i;
    }
#endif
}

TEST(QuantileTDigest, RestoreCompressedChecksCentroids)
{
    using Centroid = TDigestFloat64::Centroid;
    const Float64 nan = std::numeric_limits<Float64>::quiet_NaN();
    const Float64 inf = std::numeric_limits<Float64>::infinity();

    /// Equal means are allowed, and so is the maximum number of centroids.
    {
        TDigestFloat64 digest;
        const std::vector<Centroid> centroids = {Centroid(1.0, 1.0), Centroid(1.0, 2.0), Centroid(3.0, 1.0)};
        digest.restoreCompressed(centroids);
        EXPECT_EQ(digest.getCountEqual(1.0), 3.0);
        EXPECT_EQ(digest.getCompressedCentroids().size(), 3u);

        std::vector<Centroid> maximum;
        for (size_t i = 0; i < TDigestFloat64::getMaxCentroids(); ++i)
            maximum.emplace_back(static_cast<Float64>(i), 1.0);
        digest.restoreCompressed(maximum);
        EXPECT_EQ(digest.getCompressedCentroids().size(), TDigestFloat64::getMaxCentroids());
        EXPECT_EQ(digest.getCountLessThan(1e9), static_cast<Float64>(maximum.size()));
    }

    /// In debug and sanitizer builds constructing a `LOGICAL_ERROR` aborts the process, so the throw cannot be caught.
#ifndef DEBUG_OR_SANITIZER_BUILD
    std::vector<Centroid> too_many;
    for (size_t i = 0; i <= TDigestFloat64::getMaxCentroids(); ++i)
        too_many.emplace_back(static_cast<Float64>(i), 1.0);

    const std::vector<std::vector<Centroid>> invalid = {
        {Centroid(nan, 1.0)},
        {Centroid(inf, 1.0)},
        {Centroid(-inf, 1.0)},
        {Centroid(1.0, 0.0)},
        {Centroid(1.0, -1.0)},
        {Centroid(1.0, nan)},
        {Centroid(1.0, inf)},
        {Centroid(2.0, 1.0), Centroid(1.0, 1.0)},
        too_many,
    };
    for (size_t i = 0; i < invalid.size(); ++i)
    {
        TDigestFloat64 digest;
        try
        {
            digest.restoreCompressed(invalid[i]);
            ADD_FAILURE() << "invalid centroids " << i << " were restored";
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::LOGICAL_ERROR) << i;
        }
    }
#endif
}
