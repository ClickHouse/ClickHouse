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
