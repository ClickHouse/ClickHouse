#include "config.h"

#if USE_SSL

#include <gtest/gtest.h>

#include <cstring>
#include <iomanip>
#include <openssl/evp.h>
#include <random>
#include <sstream>
#include <string>
#include <vector>

#include <Common/TargetSpecific.h>

#define SHA256_GTEST_UNIT_TEST
#include "Functions/FunctionSHA256.cpp" // NOLINT(bugprone-suspicious-include)

namespace
{

std::string digestToHex(const uint8_t * digest)
{
    std::ostringstream oss;
    oss << std::hex << std::setfill('0');
    for (int i = 0; i < 32; ++i)
        oss << std::setw(2) << static_cast<unsigned>(digest[i]);
    return oss.str();
}

std::string referenceSHA256Hex(const uint8_t * data, size_t len)
{
    unsigned char digest[32];
    EVP_MD_CTX * ctx = EVP_MD_CTX_new();
    EVP_DigestInit_ex(ctx, EVP_sha256(), nullptr);
    EVP_DigestUpdate(ctx, data, len);
    unsigned int md_len = 0;
    EVP_DigestFinal_ex(ctx, digest, &md_len);
    EVP_MD_CTX_free(ctx);
    return digestToHex(digest);
}

std::string referenceSHA256Hex(const std::string & s)
{
    return referenceSHA256Hex(reinterpret_cast<const uint8_t *>(s.data()), s.size());
}

/// FIPS 180-4 / NIST CAVP test vectors.
struct SHA256TestVector
{
    std::string input;
    std::string expected_hex;
};

const std::vector<SHA256TestVector> fips256_vectors = {
    {"", "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855"},
    {"abc", "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"},
    {"abcdbcdecdefdefgefghfghighijhijkijkljklmklmnlmnomnopnopq", "248d6a61d20638b8e5c026930c3e6039a33ce45964ff2167f6ecedd419db06c1"},
    {"abcdefghbcdefghicdefghijdefghijkefghijklfghijklmghijklmnhijklmnoijklmnopjklmnopqklmnopqrlmnopqrsmnopqrstnopqrstu", "cf5b16a778af8380036ce59e7b0492370b249b11e8f07a51afac45037afee9d1"},
};


// ============================================================
// Trait structs: pair each kernel with its target namespace
// ============================================================

struct ScalarSHA256Trait
{
    using Ops = DB::TargetSpecific::Default::ScalarSHA256Ops;
    static constexpr size_t lanes = Ops::lanes;

    static void skipIfUnsupported() { }

    static void compute(const uint8_t * const inputs[], const size_t lengths[], uint8_t * output, size_t actual_count)
    {
        DB::TargetSpecific::Default::sha256MultiBufCompute<Ops>(inputs, lengths, output, actual_count);
    }
};

#if defined(__AVX2__)

struct AVX2SHA256Trait
{
    using Ops = DB::TargetSpecific::Default::AVX2SHA256Ops;
    static constexpr size_t lanes = Ops::lanes;

    static void skipIfUnsupported() { }

    static void compute(const uint8_t * const inputs[], const size_t lengths[], uint8_t * output, size_t actual_count)
    {
        DB::TargetSpecific::Default::sha256MultiBufCompute<Ops>(inputs, lengths, output, actual_count);
    }
};

#endif

#if USE_X86_64_MULTITARGET_CODE && (defined(__x86_64__) || defined(_M_X64))

struct AVX512SHA256Trait
{
    using Ops = DB::TargetSpecific::x86_64_v4::AVX512SHA256Ops;
    static constexpr size_t lanes = Ops::lanes;

    static void skipIfUnsupported()
    {
        if (!DB::isArchSupported(DB::TargetArch::x86_64_v4))
            GTEST_SKIP() << "x86_64_v4 (AVX-512) not supported on this host";
    }

    static void compute(const uint8_t * const inputs[], const size_t lengths[], uint8_t * output, size_t actual_count)
    {
        DB::TargetSpecific::x86_64_v4::sha256MultiBufCompute<Ops>(inputs, lengths, output, actual_count);
    }
};

struct SHANISHA256Trait
{
    static constexpr size_t lanes = 8;

    static void skipIfUnsupported()
    {
        if (!DB::isArchSupported(DB::TargetArch::x86_64_sha))
            GTEST_SKIP() << "x86_64_sha (SHA-NI) not supported on this host";
    }

    static void compute(const uint8_t * const inputs[], const size_t lengths[], uint8_t * output, size_t actual_count)
    {
        DB::TargetSpecific::x86_64_sha::sha256NiComputeBatch(inputs, lengths, output, actual_count);
    }
};

#endif


// ============================================================
// Typed test suite
// ============================================================

template <typename T>
class SHA256MultiBufTest : public ::testing::Test
{
protected:
    void SetUp() override { T::skipIfUnsupported(); }
};

using SHA256Implementations = ::testing::Types<
    ScalarSHA256Trait
#if defined(__AVX2__)
    , AVX2SHA256Trait
#endif
#if USE_X86_64_MULTITARGET_CODE && (defined(__x86_64__) || defined(_M_X64))
    , AVX512SHA256Trait
    , SHANISHA256Trait
#endif
>;

TYPED_TEST_SUITE(SHA256MultiBufTest, SHA256Implementations);

template <typename Trait>
std::string computeOneSHA256(const std::string & input)
{
    constexpr size_t N = Trait::lanes;
    const uint8_t * inputs[N];
    size_t lengths[N];
    inputs[0] = reinterpret_cast<const uint8_t *>(input.data());
    lengths[0] = input.size();
    for (size_t j = 1; j < N; ++j)
    {
        inputs[j] = &sha256_dummy_lane_byte;
        lengths[j] = 0;
    }
    alignas(64) uint8_t output[N * 32];
    std::memset(output, 0xCC, sizeof(output));
    Trait::compute(inputs, lengths, output, 1);
    for (size_t j = 1; j < N; ++j)
    {
        for (size_t b = 0; b < 32; ++b)
            EXPECT_EQ(output[j * 32 + b], 0xCC) << "lane " << j << " byte " << b;
    }
    return digestToHex(output);
}

template <typename Trait>
std::vector<std::string> computeBatchSHA256(const std::vector<std::string> & batch_inputs)
{
    constexpr size_t N = Trait::lanes;
    size_t actual_count = batch_inputs.size();
    if (actual_count > N)
    {
        ADD_FAILURE() << "batch_inputs.size() (" << actual_count << ") exceeds Trait::lanes (" << N << ")";
        return {};
    }

    const uint8_t * inputs[N];
    size_t lengths[N];

    for (size_t j = 0; j < actual_count; ++j)
    {
        inputs[j] = reinterpret_cast<const uint8_t *>(batch_inputs[j].data());
        lengths[j] = batch_inputs[j].size();
    }
    for (size_t j = actual_count; j < N; ++j)
    {
        inputs[j] = &sha256_dummy_lane_byte;
        lengths[j] = 0;
    }

    alignas(64) uint8_t output[N * 32];
    std::memset(output, 0xCC, sizeof(output));

    Trait::compute(inputs, lengths, output, actual_count);

    for (size_t j = actual_count; j < N; ++j)
    {
        for (size_t b = 0; b < 32; ++b)
            EXPECT_EQ(output[j * 32 + b], 0xCC) << "lane " << j << " byte " << b;
    }

    std::vector<std::string> results;
    results.reserve(actual_count);
    for (size_t j = 0; j < actual_count; ++j)
        results.push_back(digestToHex(output + j * 32));
    return results;
}

TEST(SHA256Helpers, NumSHA256Blocks)
{
    EXPECT_EQ(numSHA256Blocks(0), 1u);
    EXPECT_EQ(numSHA256Blocks(1), 1u);
    EXPECT_EQ(numSHA256Blocks(55), 1u);
    EXPECT_EQ(numSHA256Blocks(56), 2u);
    EXPECT_EQ(numSHA256Blocks(63), 2u);
    EXPECT_EQ(numSHA256Blocks(64), 2u);
    EXPECT_EQ(numSHA256Blocks(119), 2u);
    EXPECT_EQ(numSHA256Blocks(120), 3u);
    EXPECT_EQ(numSHA256Blocks(128), 3u);
}

TEST(SHA256Helpers, PadFinalBlocks)
{
    {
        alignas(64) uint8_t buf[128] = {};
        size_t count = sha256PadFinalBlocks(reinterpret_cast<const uint8_t *>(""), 0, buf);
        EXPECT_EQ(count, 1u);
        EXPECT_EQ(buf[0], 0x80);
        for (int i = 1; i < 56; ++i)
            EXPECT_EQ(buf[i], 0) << "byte " << i;
        uint64_t stored_len = 0;
        for (int i = 0; i < 8; ++i)
            stored_len = (stored_len << 8) | buf[56 + i];
        EXPECT_EQ(stored_len, 0u);
    }
    {
        std::string input(55, 'x');
        alignas(64) uint8_t buf[128] = {};
        size_t count = sha256PadFinalBlocks(reinterpret_cast<const uint8_t *>(input.data()), 55, buf);
        EXPECT_EQ(count, 1u);
        EXPECT_EQ(buf[55], 0x80);
    }
    {
        std::string input(56, 'y');
        alignas(64) uint8_t buf[128] = {};
        size_t count = sha256PadFinalBlocks(reinterpret_cast<const uint8_t *>(input.data()), 56, buf);
        EXPECT_EQ(count, 2u);
        EXPECT_EQ(buf[0], 'y');
        EXPECT_EQ(buf[56], 0x80);
    }
}

TYPED_TEST(SHA256MultiBufTest, FIPSVectors)
{
    for (const auto & tv : fips256_vectors)
    {
        SCOPED_TRACE(tv.input);
        EXPECT_EQ(tv.expected_hex, computeOneSHA256<TypeParam>(tv.input));
        EXPECT_EQ(tv.expected_hex, referenceSHA256Hex(tv.input));
    }
}

TYPED_TEST(SHA256MultiBufTest, FullBatch)
{
    constexpr size_t N = TypeParam::lanes;
    std::vector<std::string> batch;
    batch.reserve(N);
    for (size_t i = 0; i < N; ++i)
        batch.push_back("input_" + std::to_string(i) + "_" + std::string(i * 5, 'A'));

    auto results = computeBatchSHA256<TypeParam>(batch);
    ASSERT_EQ(results.size(), N);
    for (size_t i = 0; i < N; ++i)
    {
        SCOPED_TRACE(i);
        EXPECT_EQ(results[i], referenceSHA256Hex(batch[i]));
    }
}

TYPED_TEST(SHA256MultiBufTest, VaryingLengthBatch)
{
    std::vector<size_t> target_lengths = {0, 1, 7, 15, 16, 31, 48, 55, 56, 63, 64, 80, 119, 120, 128, 200};
    constexpr size_t N = TypeParam::lanes;
    size_t count = std::min(target_lengths.size(), N);

    std::vector<std::string> batch;
    batch.reserve(count);
    for (size_t i = 0; i < count; ++i)
        batch.push_back(std::string(target_lengths[i], static_cast<char>('a' + (i % 26))));

    auto results = computeBatchSHA256<TypeParam>(batch);
    ASSERT_EQ(results.size(), count);
    for (size_t i = 0; i < count; ++i)
    {
        SCOPED_TRACE(batch[i].size());
        EXPECT_EQ(results[i], referenceSHA256Hex(batch[i]));
    }
}

TYPED_TEST(SHA256MultiBufTest, PaddingBoundaries)
{
    /// Covers every tail-length branch (0..64) plus multi-block padding boundaries.
    for (size_t len = 0; len <= 130; ++len)
    {
        std::string input(len, static_cast<char>('A' + (len % 26)));
        SCOPED_TRACE(len);
        EXPECT_EQ(referenceSHA256Hex(input), computeOneSHA256<TypeParam>(input));
    }
}

TYPED_TEST(SHA256MultiBufTest, MultiBlockLongStrings)
{
    for (size_t len : std::array<size_t, 4>{128, 500, 1000, 4096})
    {
        std::string input(len, 'Q');
        SCOPED_TRACE(len);
        EXPECT_EQ(referenceSHA256Hex(input), computeOneSHA256<TypeParam>(input));
    }
}

TYPED_TEST(SHA256MultiBufTest, SkewedBatchLengths)
{
    constexpr size_t N = TypeParam::lanes;
    std::vector<std::string> batch;
    batch.reserve(N);
    for (size_t j = 0; j + 1 < N; ++j)
        batch.emplace_back(j * 3, static_cast<char>('a' + (j % 26)));
    batch.emplace_back(2048, 'Z');

    auto results = computeBatchSHA256<TypeParam>(batch);
    ASSERT_EQ(results.size(), N);
    for (size_t j = 0; j < N; ++j)
        EXPECT_EQ(referenceSHA256Hex(batch[j]), results[j]) << "lane=" << j;
}

TYPED_TEST(SHA256MultiBufTest, StressRandom)
{
    constexpr size_t N = TypeParam::lanes;
    std::mt19937_64 rng(42); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp): deterministic seed for reproducible test
    std::uniform_int_distribution<size_t> len_dist(0, 1024);

    for (size_t iter = 0; iter < 200; ++iter)
    {
        size_t batch_size = (rng() % N) + 1;
        std::vector<std::string> batch;
        batch.reserve(batch_size);
        for (size_t j = 0; j < batch_size; ++j)
        {
            size_t len = len_dist(rng);
            std::string s(len, '\0');
            for (size_t k = 0; k < len; ++k)
                s[k] = static_cast<char>(rng() & 0xFF);
            batch.push_back(std::move(s));
        }

        auto results = computeBatchSHA256<TypeParam>(batch);
        ASSERT_EQ(results.size(), batch_size);
        for (size_t j = 0; j < batch_size; ++j)
        {
            SCOPED_TRACE("iter=" + std::to_string(iter) + " j=" + std::to_string(j) + " len=" + std::to_string(batch[j].size()));
            EXPECT_EQ(referenceSHA256Hex(batch[j]), results[j]);
        }
    }
}

}

#endif
