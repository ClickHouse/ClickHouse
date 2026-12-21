#include <Compression/PFor.h>

#include <cstdint>
#include <cstring>
#include <limits>
#include <random>
#include <span>
#include <vector>

#include <gtest/gtest.h>

using namespace DB;

namespace
{

/// Round-trips `in` through the headerless block API (what the text index uses) and checks:
///  - exact round-trip,
///  - exact bounded consumption (decode reports exactly what encode produced),
///  - deterministic encoding: re-encoding into two differently-poisoned buffers must yield
///    byte-identical output, i.e. no uninitialized slack bits.
template <typename T>
void checkBlocksRoundTrip(const std::vector<T> & in, PFor::Delta mode)
{
    const size_t n = in.size();
    const size_t bound = PFor::maxCompressedBytes<T>(n);

    std::vector<uint8_t> a(bound + 64, 0xAA);
    std::vector<uint8_t> b(bound + 64, 0x55);
    const size_t sa = PFor::encodeBlocks<T>(std::span<const T>(in), mode, a.data());
    const size_t sb = PFor::encodeBlocks<T>(std::span<const T>(in), mode, b.data());

    ASSERT_LE(sa, bound) << "encoded size exceeds maxCompressedBytes (n=" << n << ")";
    ASSERT_EQ(sa, sb) << "encoded size must not depend on buffer contents (n=" << n << ")";
    EXPECT_EQ(std::memcmp(a.data(), b.data(), sa), 0) << "encoding must be deterministic (n=" << n << ")";

    std::vector<T> decoded(n + 64, 0);
    const size_t consumed = PFor::decodeBlocks<T>(a.data(), n, mode, decoded.data());

    EXPECT_EQ(consumed, sa) << "decode must consume exactly what encode produced (n=" << n << ")";
    for (size_t i = 0; i < n; ++i)
        ASSERT_EQ(decoded[i], in[i]) << "mismatch at " << i << " of " << n;

    EXPECT_EQ(PFor::skipBlocks<T>(a.data(), n, a.data() + sa), sa) << "skip must step over exactly what encode produced (n=" << n << ")";
    if (n > 0)
        EXPECT_EQ(PFor::skipBlocks<T>(a.data(), n, a.data() + sa - 1), 0u) << "skip must fail closed on a truncated stream (n=" << n << ")";
}

/// Round-trips through the self-describing buffer API (varint count + flags + block stream).
template <typename T>
void checkSelfDescribingRoundTrip(const std::vector<T> & in, PFor::Delta mode)
{
    std::vector<uint8_t> compressed = PFor::compress<T>(std::span<const T>(in), mode);
    compressed.resize(compressed.size() + 64, 0); /// padding guard for the SIMD loads

    EXPECT_EQ(PFor::decompressedCount(std::span<const uint8_t>(compressed)), in.size());

    std::vector<T> decoded = PFor::decompress<T>(std::span<const uint8_t>(compressed));
    EXPECT_EQ(decoded, in);
}

/// Fills buffers of a few sizes with the prefixes of `in` that `EncodedBytesBound` accepts, as a caller does
/// that fills a buffer without encoding. Checks that each accepted prefix encodes within its buffer.
template <typename T, PFor::Delta mode>
void checkEncodedBytesBound(const std::vector<T> & in)
{
    for (const size_t max_bytes : {size_t{16}, size_t{256}, size_t{4096}})
    {
        PFor::EncodedBytesBound<T, mode> bound;
        size_t accepted = 0;
        while (accepted < in.size() && bound.tryAddValue(in[accepted], max_bytes))
            ++accepted;

        std::vector<uint8_t> out(PFor::maxCompressedBytes<T>(accepted));
        const size_t encoded = PFor::encodeBlocks<T>(std::span<const T>(in.data(), accepted), mode, out.data());
        ASSERT_LE(encoded, max_bytes) << "the bound accepts a prefix that does not fit (n=" << accepted << ")";
    }
}

/// Exercises both the headerless and the self-describing APIs, and the bound of the headerless encoding.
template <typename T>
void checkRoundTrip(const std::vector<T> & in, PFor::Delta mode)
{
    checkBlocksRoundTrip<T>(in, mode);
    checkSelfDescribingRoundTrip<T>(in, mode);
    switch (mode)
    {
        case PFor::Delta::none:
            checkEncodedBytesBound<T, PFor::Delta::none>(in);
            break;
        case PFor::Delta::d0:
            checkEncodedBytesBound<T, PFor::Delta::d0>(in);
            break;
        case PFor::Delta::d1:
            checkEncodedBytesBound<T, PFor::Delta::d1>(in);
            break;
    }
}

/// Inclusive prefix sum of `gaps` (turns gaps into a non-decreasing value stream).
template <typename T>
std::vector<T> cumulative(const std::vector<T> & gaps)
{
    std::vector<T> v(gaps.size());
    T acc = 0;
    for (size_t i = 0; i < gaps.size(); ++i)
    {
        acc = static_cast<T>(acc + gaps[i]);
        v[i] = acc;
    }
    return v;
}

/// Sizes around block boundaries (BLOCK = 128): empty, sub-block, exact, tail, multi-block.
const std::vector<size_t> & testSizes()
{
    static const std::vector<size_t> sizes = {0, 1, 2, 63, 64, 65, 127, 128, 129, 200, 255, 256, 257, 512, 1000, 5000};
    return sizes;
}

}

template <typename T>
class PForRoundTrip : public ::testing::Test
{
};

using ElementTypes = ::testing::Types<uint32_t, uint64_t>;
TYPED_TEST_SUITE(PForRoundTrip, ElementTypes);

/// Random values at every block boundary (no delta): base-width selection and partial tails.
TYPED_TEST(PForRoundTrip, RandomBoundaries)
{
    using T = TypeParam;
    std::mt19937_64 rng(0xC0FFEE); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    for (size_t n : testSizes())
    {
        std::vector<T> v(n);
        for (auto & x : v)
            x = static_cast<T>(rng());
        checkRoundTrip<T>(v, PFor::Delta::none);
    }
}

/// Constant / zero blocks, including a constant at every byte-width boundary (value needs k*8 bits).
TYPED_TEST(PForRoundTrip, ConstantBlocks)
{
    using T = TypeParam;
    for (size_t n : testSizes())
    {
        checkRoundTrip<T>(std::vector<T>(n, T{0}), PFor::Delta::none);
        checkRoundTrip<T>(std::vector<T>(n, std::numeric_limits<T>::max()), PFor::Delta::none);
        checkRoundTrip<T>(std::vector<T>(n, T{42}), PFor::Delta::none);
    }
    for (unsigned k = 1; k <= sizeof(T); ++k)
    {
        const T v = static_cast<T>((~T(0)) >> (8 * (sizeof(T) - k)));
        checkRoundTrip<T>(std::vector<T>(384, v), PFor::Delta::none);
        checkRoundTrip<T>(std::vector<T>(384, static_cast<T>(v >> 1)), PFor::Delta::none);
    }
}

/// Frame-of-reference: high base with a small spread.
TYPED_TEST(PForRoundTrip, ForHighBase)
{
    using T = TypeParam;
    std::mt19937_64 rng(0x1234); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    std::vector<T> v(600);
    std::uniform_int_distribution<uint64_t> d(0, 63);
    for (auto & x : v)
        x = static_cast<T>((sizeof(T) == 8 ? 0x1000000000ULL : 1'000'000ULL) + d(rng));
    checkRoundTrip<T>(v, PFor::Delta::none);
}

/// PFor exception path: mostly tiny values with rare huge outliers.
TYPED_TEST(PForRoundTrip, PForOutliers)
{
    using T = TypeParam;
    std::mt19937_64 rng(0x5678); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    std::vector<T> v(2000);
    std::uniform_int_distribution<uint32_t> small(0, 15);
    for (auto & x : v)
        x = small(rng);
    for (int k = 0; k < 25; ++k)
        v[rng() % v.size()] = static_cast<T>(std::numeric_limits<T>::max() - (rng() % 1000));
    checkRoundTrip<T>(v, PFor::Delta::none);
}

/// Few huge exceptions over a tiny base (vbyte exception mode).
TYPED_TEST(PForRoundTrip, VbyteMode)
{
    using T = TypeParam;
    std::vector<T> v(2000, 3);
    for (int k = 0; k < 6; ++k)
        v[100 + 300 * k] = static_cast<T>(std::numeric_limits<T>::max() - k);
    checkRoundTrip<T>(v, PFor::Delta::none);
}

/// Exceptions placed to hit all 16 per-group nibble masks.
TYPED_TEST(PForRoundTrip, BitmapNibbles)
{
    using T = TypeParam;
    std::vector<T> v(256, 1);
    for (unsigned g = 0; g < 16; ++g)
        for (unsigned k = 0; k < 4; ++k)
            if (g & (1u << k))
                v[g * 4 + k] = static_cast<T>(T(1) << (4 * sizeof(T)));
    checkRoundTrip<T>(v, PFor::Delta::none);
}

/// Delta (non-decreasing): doc-id-like varied gaps with occasional large jumps, plus dense gaps.
TYPED_TEST(PForRoundTrip, DeltaNonDecreasing)
{
    using T = TypeParam;
    std::mt19937_64 rng(0xD0C1D); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)

    std::vector<T> gaps(10000);
    std::uniform_int_distribution<uint32_t> g(1, 50);
    for (auto & x : gaps)
        x = g(rng);
    for (int k = 0; k < 100; ++k)
        gaps[rng() % gaps.size()] = static_cast<T>(100000 + (rng() % 1000000));
    checkRoundTrip<T>(cumulative<T>(gaps), PFor::Delta::d0);

    std::vector<T> dense(8000);
    std::uniform_int_distribution<uint32_t> g2(0, 2);
    for (auto & x : dense)
        x = g2(rng);
    checkRoundTrip<T>(cumulative<T>(dense), PFor::Delta::d0);

    checkRoundTrip<T>({}, PFor::Delta::d0);
    checkRoundTrip<T>(std::vector<T>{T{123456}}, PFor::Delta::d0);
}

/// Delta (strictly increasing): gap-1 encoding, including all-consecutive (gaps-1 == 0).
TYPED_TEST(PForRoundTrip, DeltaStrictlyIncreasing)
{
    using T = TypeParam;
    std::mt19937_64 rng(0x1AC1D); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    std::vector<T> v(5000);
    std::uniform_int_distribution<uint32_t> g(1, 40);
    T acc = 0;
    for (auto & x : v)
    {
        acc = static_cast<T>(acc + g(rng));
        x = acc;
    }
    checkRoundTrip<T>(v, PFor::Delta::d1);
    checkRoundTrip<T>(cumulative<T>(std::vector<T>(300, T{1})), PFor::Delta::d1);
}

/// First value at varint framing boundaries for the delta stream.
TYPED_TEST(PForRoundTrip, VbxFirstValue)
{
    using T = TypeParam;
    std::mt19937_64 rng(0xFADE); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    for (T first : {T(127), T(128), T(16383), T(16384), T((T(1) << 27) + 1), static_cast<T>(std::numeric_limits<T>::max() / 2)})
    {
        std::vector<T> v(700);
        v[0] = first;
        std::uniform_int_distribution<uint32_t> g(0, 6);
        for (size_t i = 1; i < v.size(); ++i)
            v[i] = static_cast<T>(v[i - 1] + g(rng));
        checkRoundTrip<T>(v, PFor::Delta::d0);
    }
}

/// 64-bit specific: a stream whose running value crosses 2^32 mid-block (the delta carry must
/// stay 64-bit), and full-width b == 64 blocks.
TYPED_TEST(PForRoundTrip, U64CrossBoundaryAndFullWidth)
{
    using T = TypeParam;
    if constexpr (sizeof(T) == 8)
    {
        std::mt19937_64 rng(0xB16B00); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
        std::vector<T> v(900);
        T acc = 0xFFFFFF00ull; /// crosses 2^32 within the first block
        std::uniform_int_distribution<uint32_t> g(1, 9);
        for (auto & x : v)
        {
            acc += g(rng);
            x = acc;
        }
        checkRoundTrip<T>(v, PFor::Delta::d0);
        checkRoundTrip<T>(v, PFor::Delta::d1);

        std::vector<T> w(640);
        for (auto & x : w)
            x = rng() | (T(1) << 63); /// forces b = 64
        checkRoundTrip<T>(w, PFor::Delta::none);
    }
}

/// Malformed self-describing buffers must fail closed (return {} / 0), never over-read or report a partial decode as success.
TEST(PForSelfDescribing, FailClosed)
{
    std::vector<uint32_t> values(500);
    for (size_t i = 0; i < values.size(); ++i)
        values[i] = static_cast<uint32_t>(i * 7 + 3);

    std::vector<uint8_t> good(PFor::maxCompressedBytes<uint32_t>(values.size()) + 64, 0);
    const size_t good_size = PFor::compressInto<uint32_t>(std::span<const uint32_t>(values), PFor::Delta::d0, good.data());
    auto span_of = [&](size_t n) { return std::span<const uint8_t>(good.data(), n); };

    std::vector<uint32_t> out(values.size() + 64, 0);

    /// Sanity: the intact buffer still decodes.
    EXPECT_EQ(PFor::decompress<uint32_t>(span_of(good_size)), values);
    EXPECT_EQ(PFor::decompressInto<uint32_t>(span_of(good_size), out.data()), values.size());

    /// Empty input: no header at all.
    EXPECT_TRUE(PFor::decompress<uint32_t>(std::span<const uint8_t>()).empty());
    EXPECT_EQ(PFor::decompressInto<uint32_t>(std::span<const uint8_t>(), out.data()), 0u);
    EXPECT_EQ(PFor::decompressedCount(std::span<const uint8_t>()), 0u);

    /// Truncated varint (lone continuation byte) and a count with no following flag byte.
    const std::vector<uint8_t> lone_cont = {0x80};
    EXPECT_EQ(PFor::decompressedCount(std::span<const uint8_t>(lone_cont)), 0u);
    EXPECT_TRUE(PFor::decompress<uint32_t>(std::span<const uint8_t>(lone_cont)).empty());
    const std::vector<uint8_t> count_only = {0x05};
    EXPECT_TRUE(PFor::decompress<uint32_t>(std::span<const uint8_t>(count_only)).empty());
    EXPECT_EQ(PFor::decompressedCount(std::span<const uint8_t>(count_only)), 0u);

    /// A count too large for the body must not be reported as a size to preallocate: 129 values cannot fit one byte.
    const std::vector<uint8_t> count_over_body = {0x81, 0x01, 0x00, 0x00};
    EXPECT_EQ(PFor::decompressedCount(std::span<const uint8_t>(count_over_body)), 0u);
    EXPECT_TRUE(PFor::decompress<uint32_t>(std::span<const uint8_t>(count_over_body)).empty());

    /// Invalid flag byte: reserved mode 3, and an undefined high bit set.
    const std::vector<uint8_t> mode3 = {0x01, 0x03, 0x00};
    EXPECT_TRUE(PFor::decompress<uint32_t>(std::span<const uint8_t>(mode3)).empty());
    const std::vector<uint8_t> undef_bit = {0x01, 0x08, 0x00};
    EXPECT_TRUE(PFor::decompress<uint32_t>(std::span<const uint8_t>(undef_bit)).empty());

    /// Truncated body: header intact, block stream cut short.
    EXPECT_TRUE(PFor::decompress<uint32_t>(span_of(good_size - 1)).empty());
    EXPECT_EQ(PFor::decompressInto<uint32_t>(span_of(good_size - 1), out.data()), 0u);

    /// Element-width mismatch: a uint64-tagged buffer decoded as uint32, and the reverse.
    std::vector<uint64_t> values64(values.begin(), values.end());
    std::vector<uint8_t> wide = PFor::compress<uint64_t>(std::span<const uint64_t>(values64), PFor::Delta::d0);
    EXPECT_TRUE(PFor::decompress<uint32_t>(std::span<const uint8_t>(wide)).empty());
    EXPECT_TRUE(PFor::decompress<uint64_t>(span_of(good_size)).empty());
}

/// An exception header that blockEncode can never emit must fail closed, not silently drop the
/// patch (hb == 0) or shift its bits out of T (hb > typeBits - b). A genuine exception still decodes.
TEST(PForBlockDecode, RejectsImpossibleExceptionHeader)
{
    /// Real exception block (small base + one outlier) round-trips unchanged.
    std::vector<uint32_t> v(200, 5);
    v[100] = 1u << 20;
    std::vector<uint8_t> enc(PFor::maxCompressedBytes<uint32_t>(v.size()));
    const size_t sz = PFor::encodeBlocks<uint32_t>(std::span<const uint32_t>(v), PFor::Delta::none, enc.data());
    std::vector<uint32_t> dec(v.size() + 64, 0);
    EXPECT_EQ(PFor::decodeBlocks<uint32_t>(enc.data(), v.size(), PFor::Delta::none, dec.data(), enc.data() + sz), sz);
    for (size_t i = 0; i < v.size(); ++i)
        ASSERT_EQ(dec[i], v[i]) << "at " << i;

    /// Hand-built single normal block: byte0 = b, byte1 = e, byte2 = hb. Here b = 4, e = 1.
    uint32_t out = 0;
    const std::vector<uint8_t> hb_zero = {4, 1, 0};   // hb == 0: patch would be a silent no-op
    EXPECT_EQ(PFor::decodeBlocks<uint32_t>(hb_zero.data(), 1, PFor::Delta::none, &out, hb_zero.data() + hb_zero.size()), 0u);
    const std::vector<uint8_t> hb_over = {4, 1, 29};  // hb > typeBits(32) - b(4): patch shifts out of range
    EXPECT_EQ(PFor::decodeBlocks<uint32_t>(hb_over.data(), 1, PFor::Delta::none, &out, hb_over.data() + hb_over.size()), 0u);

    /// Skipping validates the same header fields.
    EXPECT_EQ(PFor::skipBlocks<uint32_t>(hb_zero.data(), 1, hb_zero.data() + hb_zero.size()), 0u);
    EXPECT_EQ(PFor::skipBlocks<uint32_t>(hb_over.data(), 1, hb_over.data() + hb_over.size()), 0u);
}

/// A duplicate exception position would OR two patches into one value, so the block must be rejected.
TEST(PForBlockDecode, RejectsUnorderedExceptionPositions)
{
    /// Hand-built single normal block, cnt = 8: b = 4, e = 2, hb = 4, then 4 base bytes, 2 position bytes, 1 patch byte.
    const std::vector<uint8_t> block = {4, 2, 4, 0x11, 0x11, 0x11, 0x11, 3, 5, 0x21};
    constexpr size_t position_of_first = 7;
    std::vector<uint32_t> out(8 + 64, 0);
    auto decode = [&](const std::vector<uint8_t> & in)
    { return PFor::decodeBlocks<uint32_t>(in.data(), 8, PFor::Delta::none, out.data(), in.data() + in.size()); };

    /// Sanity: increasing positions decode and consume the whole block.
    EXPECT_EQ(decode(block), block.size());

    std::vector<uint8_t> duplicate = block;
    duplicate[position_of_first + 1] = duplicate[position_of_first];
    EXPECT_EQ(decode(duplicate), 0u);

    std::vector<uint8_t> decreasing = block;
    decreasing[position_of_first] = block[position_of_first + 1];
    decreasing[position_of_first + 1] = block[position_of_first];
    EXPECT_EQ(decode(decreasing), 0u);
}

/// The bounded varint reader must reject overlong (> 64-bit) encodings, not silently wrap them.
TEST(PForVarint, RejectsOverlong)
{
    auto parse = [](const std::vector<uint8_t> & bytes, uint64_t & v)
    { return PFor::detail::getVarintChecked(bytes.data(), bytes.data() + bytes.size(), v); };

    uint64_t v = 12345;
    /// 10th byte carries bit 63 only; payload 2 would set bit 64 and wrap to 0 (would report a bogus count).
    const std::vector<uint8_t> overlong = {0x80,0x80,0x80,0x80,0x80,0x80,0x80,0x80,0x80, 0x02};
    EXPECT_EQ(parse(overlong, v), nullptr);
    /// 10th byte with a continuation bit (an 11th byte) is likewise illegal for a 64-bit value.
    const std::vector<uint8_t> too_long = {0x80,0x80,0x80,0x80,0x80,0x80,0x80,0x80,0x80, 0x81};
    EXPECT_EQ(parse(too_long, v), nullptr);

    /// The maximal legal 64-bit varint (10th byte == 1) decodes to UINT64_MAX.
    const std::vector<uint8_t> max64 = {0xFF,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF,0xFF, 0x01};
    EXPECT_EQ(parse(max64, v), max64.data() + max64.size());
    EXPECT_EQ(v, std::numeric_limits<uint64_t>::max());

    /// A short varint still parses normally.
    const std::vector<uint8_t> small = {0x05};
    EXPECT_EQ(parse(small, v), small.data() + small.size());
    EXPECT_EQ(v, 5u);
}

namespace
{

/// Encodes `residuals` as they are (`Delta::none`), then decodes them in `mode` from `prev` with the check of `order`.
/// Returns whether the decode accepted the stream, and checks that it consumed the whole stream if it did.
template <typename T>
bool decodeResiduals(const std::vector<T> & residuals, PFor::Delta mode, T prev, PFor::Order order, std::vector<T> & out)
{
    std::vector<uint8_t> encoded(PFor::maxCompressedBytes<T>(residuals.size()) + 64, 0);
    const size_t size = PFor::encodeBlocks<T>(std::span<const T>(residuals), PFor::Delta::none, encoded.data());
    out.assign(residuals.size() + 64, 0);
    const size_t consumed = PFor::decodeBlocks<T>(encoded.data(), residuals.size(), mode, out.data(), encoded.data() + size, prev, order);
    EXPECT_TRUE(consumed == 0 || consumed == size);
    out.resize(residuals.size());
    return consumed != 0;
}

/// Decodes the deltas of a stream as the text index does: they are encoded with `Delta::none` and decoded in mode `d0`, as
/// the first block of a stream with `first_block`.
bool decodeDeltasStrictlyIncreasing(const std::vector<uint32_t> & deltas, uint32_t prev, bool first_block, std::vector<uint32_t> & out)
{
    const auto order = first_block ? PFor::Order::strict_first_block : PFor::Order::strict;
    return decodeResiduals<uint32_t>(deltas, PFor::Delta::d0, prev, order, out);
}

template <typename T>
bool decodeMonotonic(const std::vector<T> & residuals, PFor::Delta mode, T prev, std::vector<T> & out)
{
    return decodeResiduals<T>(residuals, mode, prev, PFor::Order::monotonic, out);
}

}

/// Valid streams decode to the prefix sums of the deltas through every block layout: constant, packed with and without
/// exceptions, full and partial, and deltas so wide that the order of a block is compared value by value.
TEST(PForStrictlyIncreasing, DecodesValidStreams)
{
    std::mt19937 rng(42); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    for (const size_t n : {1, 7, 8, 50, 127, 128, 129, 300})
    {
        std::vector<std::vector<uint32_t>> cases;
        cases.reserve(5);
        cases.emplace_back(n, 1);
        cases.emplace_back(n, 1000);
        auto & dense = cases.emplace_back(n);
        for (auto & d : dense)
            d = static_cast<uint32_t>(1 + rng() % 2);
        auto & outliers = cases.emplace_back(n);
        for (auto & d : outliers)
            d = static_cast<uint32_t>((rng() % 20 == 0) ? (1u << 20) + rng() % 1000 : 1 + rng() % 30);
        auto & wide = cases.emplace_back(n);
        for (auto & d : wide)
            d = static_cast<uint32_t>(std::numeric_limits<uint32_t>::max() / (n + 1) - rng() % 1000);

        for (auto deltas : cases)
        {
            for (const bool first_block : {false, true})
            {
                if (first_block)
                    deltas[0] = 0;

                std::vector<uint32_t> out;
                ASSERT_TRUE(decodeDeltasStrictlyIncreasing(deltas, 1000, first_block, out)) << "n = " << n;
                uint32_t expected = 1000;
                for (size_t i = 0; i < n; ++i)
                {
                    expected += deltas[i];
                    ASSERT_EQ(out[i], expected) << "at " << i << " of " << n;
                }
            }
        }
    }
}

/// A zero delta, and deltas whose sum overflows UInt32, break the order. Only the first value of the stream
/// may equal `prev`, and only in the first block of a stream.
TEST(PForStrictlyIncreasing, RejectsValuesOutOfOrder)
{
    std::vector<uint32_t> out;
    for (const size_t n : {1, 7, 50, 128, 300})
    {
        std::vector<size_t> zero_positions = {0, n / 2, n - 1};
        if (n > 128)
            zero_positions.push_back(128); /// The first value of the second block repeats the last value of the first one.

        for (const size_t pos : zero_positions)
        {
            std::vector<uint32_t> deltas(n, 3);
            deltas[pos] = 0;
            for (const bool first_block : {false, true})
                EXPECT_EQ(decodeDeltasStrictlyIncreasing(deltas, 1000, first_block, out), pos == 0 && first_block)
                    << "n = " << n << ", zero delta at " << pos;
        }

        /// The values end exactly at the largest UInt32, or overflow it at the last value.
        const auto max = std::numeric_limits<uint32_t>::max();
        for (const uint32_t delta : {1u, 3u})
        {
            const std::vector<uint32_t> deltas(n, delta);
            const auto last_fits = static_cast<uint32_t>(max - delta * n);
            EXPECT_TRUE(decodeDeltasStrictlyIncreasing(deltas, last_fits, false, out)) << "n = " << n;
            EXPECT_FALSE(decodeDeltasStrictlyIncreasing(deltas, last_fits + 1, false, out)) << "n = " << n;

            std::vector<uint32_t> irregular(n, delta);
            irregular[0] = 2;
            EXPECT_FALSE(decodeDeltasStrictlyIncreasing(irregular, static_cast<uint32_t>(max - delta * (n - 1)), false, out)) << "n = " << n;
        }
    }

    /// The sum of wide deltas overflows twice and ends above `prev`: such blocks are compared value by value. The deltas
    /// differ, so that the block is not a constant one, whose sum is known exactly.
    const std::vector<uint32_t> overflows_twice = {(1u << 31) + 1, (1u << 31) + 2, (1u << 31) + 3};
    EXPECT_FALSE(decodeDeltasStrictlyIncreasing(overflows_twice, 0, false, out));
    EXPECT_TRUE(decodeDeltasStrictlyIncreasing({(1u << 31) + 1, (1u << 30)}, 0, false, out));

    /// Two deltas {0, 5} packed at width 32, which the encoder would not choose. The bound of the block exceeds UInt32, so
    /// its values are compared one by one, and its first value equals `prev`, which only the first block of a stream allows.
    std::vector<uint8_t> full_width = {32, 0, 0, 0, 0, 0, 5, 0, 0, 0};
    const size_t full_width_bytes = full_width.size();
    full_width.resize(full_width_bytes + 64, 0);
    for (const bool first_block : {false, true})
    {
        out.assign(2 + 64, 0);
        const auto order = first_block ? PFor::Order::strict_first_block : PFor::Order::strict;
        const size_t consumed
            = PFor::decodeBlocks<uint32_t>(full_width.data(), 2, PFor::Delta::d0, out.data(), full_width.data() + full_width_bytes, 7, order);
        EXPECT_EQ(consumed, first_block ? full_width_bytes : 0);
    }
}

template <typename T>
class PForMonotonic : public ::testing::Test
{
};
TYPED_TEST_SUITE(PForMonotonic, ElementTypes);

/// In mode `d0`, `Order::monotonic` accepts zero deltas, so equal values, in constant and packed blocks. It rejects a prefix
/// sum that overflows T: through the bound of a block, and value by value for deltas so wide that the sum may overflow twice.
TYPED_TEST(PForMonotonic, NonDecreasingInD0)
{
    using T = TypeParam;
    constexpr T max = std::numeric_limits<T>::max();
    std::vector<T> out;
    for (const size_t n : {1, 7, 128, 300})
    {
        EXPECT_TRUE(decodeMonotonic<T>(std::vector<T>(n, 0), PFor::Delta::d0, 5, out)) << "n = " << n;
        EXPECT_EQ(out, std::vector<T>(n, 5));

        std::vector<T> some_zeros(n, 2);
        for (size_t i = 0; i < n; i += 3)
            some_zeros[i] = 0;
        EXPECT_TRUE(decodeMonotonic<T>(some_zeros, PFor::Delta::d0, 5, out)) << "n = " << n;
        EXPECT_EQ(out.back(), 5 + 2 * (n - (n + 2) / 3));

        /// The values end exactly at the largest T, or overflow it at the last value.
        const auto last_fits = static_cast<T>(max - 3 * n);
        EXPECT_TRUE(decodeMonotonic<T>(std::vector<T>(n, 3), PFor::Delta::d0, last_fits, out)) << "n = " << n;
        EXPECT_FALSE(decodeMonotonic<T>(std::vector<T>(n, 3), PFor::Delta::d0, static_cast<T>(last_fits + 1), out)) << "n = " << n;

        /// The same in a packed block.
        std::vector<T> irregular(n, 3);
        irregular[0] = 2;
        const auto irregular_fits = static_cast<T>(max - 3 * (n - 1) - 2);
        EXPECT_TRUE(decodeMonotonic<T>(irregular, PFor::Delta::d0, irregular_fits, out)) << "n = " << n;
        EXPECT_FALSE(decodeMonotonic<T>(irregular, PFor::Delta::d0, static_cast<T>(irregular_fits + 1), out)) << "n = " << n;
    }

    const T half = T(1) << (8 * sizeof(T) - 1);
    EXPECT_FALSE(decodeMonotonic<T>({half + 1, half + 2, half + 3}, PFor::Delta::d0, 0, out));
    EXPECT_TRUE(decodeMonotonic<T>({half + 1, half / 2}, PFor::Delta::d0, 0, out));
}

/// In mode `d1`, `Order::monotonic` accepts strictly increasing values only. A residual of the largest T restores a zero
/// delta, which repeats a value, and the prefix sum must not overflow T.
TYPED_TEST(PForMonotonic, StrictlyIncreasingInD1)
{
    using T = TypeParam;
    constexpr T max = std::numeric_limits<T>::max();
    std::vector<T> out;
    for (const size_t n : {1, 7, 128, 300})
    {
        EXPECT_TRUE(decodeMonotonic<T>(std::vector<T>(n, 0), PFor::Delta::d1, 5, out)) << "n = " << n;
        EXPECT_EQ(out.back(), 5 + n);

        /// The values end exactly at the largest T, or overflow it at the last value.
        const auto last_fits = static_cast<T>(max - 3 * n);
        EXPECT_TRUE(decodeMonotonic<T>(std::vector<T>(n, 2), PFor::Delta::d1, last_fits, out)) << "n = " << n;
        EXPECT_FALSE(decodeMonotonic<T>(std::vector<T>(n, 2), PFor::Delta::d1, static_cast<T>(last_fits + 1), out)) << "n = " << n;

        /// The same in a packed block.
        std::vector<T> irregular(n, 2);
        irregular[0] = 1;
        const auto irregular_fits = static_cast<T>(max - 3 * (n - 1) - 2);
        EXPECT_TRUE(decodeMonotonic<T>(irregular, PFor::Delta::d1, irregular_fits, out)) << "n = " << n;
        EXPECT_FALSE(decodeMonotonic<T>(irregular, PFor::Delta::d1, static_cast<T>(irregular_fits + 1), out)) << "n = " << n;

        std::vector<T> repeats(n, 1);
        repeats[n / 2] = max;
        EXPECT_FALSE(decodeMonotonic<T>(repeats, PFor::Delta::d1, 0, out)) << "n = " << n;

        /// The first block of a stream does not let its first value equal `prev` in `d1`, where the zero delta is an overflow.
        std::vector<T> repeats_first(n, 1);
        repeats_first[0] = max;
        EXPECT_FALSE(decodeResiduals<T>(repeats_first, PFor::Delta::d1, 5, PFor::Order::strict_first_block, out)) << "n = " << n;
    }

    /// A packed block of 128 residuals of width `typeBits - 7` with all bits set, which the encoder writes as a constant
    /// block instead. Each delta is one more than the largest residual, and they sum to exactly 2^typeBits, so the last value
    /// comes back to `prev`.
    const unsigned width = 8 * sizeof(T) - 7;
    const size_t block_bytes = 2 + 128 * width / 8;
    std::vector<uint8_t> block(block_bytes + 64, 0xFF);
    block[0] = static_cast<uint8_t>(width);
    block[1] = 0;
    out.assign(128 + 64, 0);
    EXPECT_EQ(PFor::decodeBlocks<T>(block.data(), 128, PFor::Delta::d1, out.data(), block.data() + block_bytes), 0u);
}

/// `decompress` checks the order of the delta mode in its header. `compress` takes only values in that order, so a
/// stream out of order is the residuals of `Delta::none` under the header of a delta mode, whose residuals overflow T on
/// the way back: a decreasing value in `d0`, and a repeated value in `d1`.
TYPED_TEST(PForMonotonic, DecompressChecksOrder)
{
    using T = TypeParam;
    const auto decompress_as = [](const std::vector<T> & values, PFor::Delta compress_mode, PFor::Delta header_mode)
    {
        std::vector<uint8_t> compressed = PFor::compress<T>(std::span<const T>(values), compress_mode);
        /// The count below 128 takes one byte of varint, and the mode is in the two low bits of the next byte.
        compressed[1] = static_cast<uint8_t>((compressed[1] & ~3u) | static_cast<unsigned>(header_mode));
        compressed.resize(compressed.size() + 64, 0); /// padding guard for the SIMD loads
        return PFor::decompress<T>(std::span<const uint8_t>(compressed));
    };
    const auto round_trip = [&](const std::vector<T> & values, PFor::Delta mode) { return decompress_as(values, mode, mode); };

    const std::vector<T> repeated = {10, 20, 20, 30};
    EXPECT_EQ(round_trip(repeated, PFor::Delta::d0), repeated);
    EXPECT_EQ(round_trip({10, 20, 21, 30}, PFor::Delta::d1), (std::vector<T>{10, 20, 21, 30}));
    EXPECT_EQ(round_trip({10, 20, 15, 30}, PFor::Delta::none), (std::vector<T>{10, 20, 15, 30}));

    const T max = std::numeric_limits<T>::max();
    /// The residuals of `{10, 20, 20, 30}` in `d1`, and of `{10, 20, 15, 30}` in `d0`.
    EXPECT_TRUE(decompress_as({9, 9, max, 9}, PFor::Delta::none, PFor::Delta::d1).empty());
    EXPECT_TRUE(decompress_as({10, 10, max - 4, 15}, PFor::Delta::none, PFor::Delta::d0).empty());
}
