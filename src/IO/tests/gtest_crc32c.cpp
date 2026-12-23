#include <IO/Deflate/ChecksumKernels.h>
#include <IO/Deflate/Checksums.h>

#include <base/crc32c.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <random>
#include <string_view>
#include <vector>

#if defined(__SSE4_2__)
#    include <nmmintrin.h>
#endif

#if defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
#    include <arm_acle.h>
#endif


namespace
{

/// The table of the bytewise CRC32C, built bit by bit, independently of the code under test.
const std::array<UInt32, 256> & referenceTable()
{
    static const auto table = []
    {
        std::array<UInt32, 256> res{};
        for (UInt32 byte = 0; byte < 256; ++byte)
        {
            UInt32 reg = byte;
            for (size_t bit = 0; bit < 8; ++bit)
                reg = (reg >> 1) ^ ((reg & 1) ? 0x82F63B78 : 0);
            res[byte] = reg;
        }
        return res;
    }();
    return table;
}

UInt32 referenceRegister(UInt32 reg, const UInt8 * data, size_t size)
{
    const auto & table = referenceTable();
    for (size_t i = 0; i < size; ++i)
        reg = (reg >> 8) ^ table[(reg ^ data[i]) & 0xFF];
    return reg;
}

UInt32 referenceExtend(UInt32 crc, const UInt8 * data, size_t size)
{
    return ~referenceRegister(~crc, data, size);
}

/// CRC-32 or CRC32C bit by bit.
UInt32 bitwiseReference(bool castagnoli, UInt32 crc, const UInt8 * data, size_t size)
{
    const UInt32 polynomial = castagnoli ? 0x82F63B78 : 0xEDB88320;
    UInt32 reg = ~crc;
    for (size_t i = 0; i < size; ++i)
    {
        reg ^= data[i];
        for (size_t bit = 0; bit < 8; ++bit)
            reg = (reg >> 1) ^ ((reg & 1) ? polynomial : 0);
    }
    return ~reg;
}

UInt32 crc32cOfString(std::string_view s)
{
    return DB::Deflate::crc32c(0, s.data(), s.size());
}

std::vector<UInt8> randomBytes(size_t size, UInt64 seed)
{
    std::mt19937_64 rng(seed);
    std::vector<UInt8> res(size);
    for (auto & byte : res)
        byte = static_cast<UInt8>(rng());
    return res;
}

}


TEST(CRC32C, KnownVectors)
{
    EXPECT_EQ(crc32cOfString(""), 0x00000000u);
    EXPECT_EQ(crc32cOfString("a"), 0xC1D04330u);
    EXPECT_EQ(crc32cOfString("123456789"), 0xE3069283u);
    EXPECT_EQ(crc32cOfString("The quick brown fox jumps over the lazy dog"), 0x22620404u);

    /// RFC 3720 (iSCSI), appendix B.4.
    std::array<UInt8, 32> bytes{};
    EXPECT_EQ(DB::Deflate::crc32c(0, bytes.data(), bytes.size()), 0x8A9136AAu);
    bytes.fill(0xFF);
    EXPECT_EQ(DB::Deflate::crc32c(0, bytes.data(), bytes.size()), 0x62A8AB43u);
    for (size_t i = 0; i < bytes.size(); ++i)
        bytes[i] = static_cast<UInt8>(i);
    EXPECT_EQ(DB::Deflate::crc32c(0, bytes.data(), bytes.size()), 0x46DD794Eu);
    for (size_t i = 0; i < bytes.size(); ++i)
        bytes[i] = static_cast<UInt8>(31 - i);
    EXPECT_EQ(DB::Deflate::crc32c(0, bytes.data(), bytes.size()), 0x113FDB5Cu);
}

/// Every size up to a few kilobytes and many longer ones, at all alignments: each size range takes another code path.
TEST(CRC32C, MatchesReference)
{
    const std::vector<UInt8> data = randomBytes((1 << 20) + 64, 1);
    std::mt19937_64 rng(2);

    const auto check = [&](size_t size, size_t offset)
    {
        const UInt32 crc = static_cast<UInt32>(rng());
        const UInt8 * p = data.data() + offset;
        ASSERT_EQ(DB::Deflate::crc32c(crc, p, size), referenceExtend(crc, p, size)) << "size " << size << ", offset " << offset;
    };

    for (size_t size = 0; size <= 4096; ++size)
    {
        check(size, 0);
        check(size, 1 + rng() % 63);
    }
    for (size_t size = 4097; size <= 140000; size += 997)
        check(size, rng() % 64);
    for (size_t offset = 0; offset < 64; ++offset)
        check(1 << 20, offset);
}

/// Every kernel of both polynomials directly: the public functions do not reach some of them on a given machine.
TEST(CRC32C, AllKernels)
{
    const std::vector<UInt8> data = randomBytes(4097 + 8, 6);
    std::mt19937_64 rng(7);

    std::vector<size_t> sizes;
    for (size_t size = 0; size <= 320; ++size)
        sizes.push_back(size);
    for (size_t size : {1919, 1920, 2975, 2976, 4095, 4096, 4097})
        sizes.push_back(size);

    const auto kernels = DB::Deflate::Testing::crcKernels();
    for (const bool castagnoli : {false, true})
        ASSERT_TRUE(std::ranges::any_of(kernels, [&](const auto & kernel) { return kernel.castagnoli == castagnoli; }));

    for (const auto & kernel : kernels)
        for (const size_t size : sizes)
        {
            if (size < kernel.min_size || size > kernel.max_size)
                continue;
            for (const size_t offset : {0, 1, 3, 7})
            {
                const UInt32 crc = static_cast<UInt32>(rng());
                const UInt8 * p = data.data() + offset;
                ASSERT_EQ(kernel.function(crc, p, size), bitwiseReference(kernel.castagnoli, crc, p, size))
                    << kernel.name << (kernel.castagnoli ? ", CRC32C" : ", CRC-32") << ", size " << size << ", offset " << offset;
            }
        }
}

TEST(CRC32C, Continuation)
{
    const std::vector<UInt8> data = randomBytes(100000, 3);
    std::mt19937_64 rng(4);
    for (size_t i = 0; i < 300; ++i)
    {
        const size_t size = rng() % data.size();
        const size_t split = rng() % (size + 1);
        const UInt32 first = DB::Deflate::crc32c(0, data.data(), split);
        ASSERT_EQ(DB::Deflate::crc32c(first, data.data() + split, size - split), DB::Deflate::crc32c(0, data.data(), size));
    }
}

/// The steps of `base/crc32c.h` over a value are the same as the CRC32C instructions, where they exist.
TEST(CRC32C, Steps)
{
    std::mt19937_64 rng(5);
    for (size_t i = 0; i < 100000; ++i)
    {
        const UInt32 crc = static_cast<UInt32>(rng());
        const UInt64 value = rng();
        std::array<UInt8, 8> bytes{};
        for (size_t b = 0; b < 8; ++b)
            bytes[b] = static_cast<UInt8>(value >> (8 * b));

        ASSERT_EQ(crc32cU64(crc, value), referenceRegister(crc, bytes.data(), 8));
        ASSERT_EQ(crc32cU32(crc, static_cast<UInt32>(value)), referenceRegister(crc, bytes.data(), 4));
        ASSERT_EQ(crc32cU16(crc, static_cast<UInt16>(value)), referenceRegister(crc, bytes.data(), 2));
        ASSERT_EQ(crc32cU8(crc, static_cast<UInt8>(value)), referenceRegister(crc, bytes.data(), 1));

#if defined(__SSE4_2__)
        ASSERT_EQ(crc32cU64(crc, value), static_cast<UInt32>(_mm_crc32_u64(crc, value)));
        ASSERT_EQ(crc32cU32(crc, static_cast<UInt32>(value)), _mm_crc32_u32(crc, static_cast<UInt32>(value)));
        ASSERT_EQ(crc32cU16(crc, static_cast<UInt16>(value)), _mm_crc32_u16(crc, static_cast<UInt16>(value)));
        ASSERT_EQ(crc32cU8(crc, static_cast<UInt8>(value)), _mm_crc32_u8(crc, static_cast<UInt8>(value)));
#elif defined(__aarch64__) && defined(__ARM_FEATURE_CRC32)
        ASSERT_EQ(crc32cU64(crc, value), __crc32cd(crc, value));
        ASSERT_EQ(crc32cU32(crc, static_cast<UInt32>(value)), __crc32cw(crc, static_cast<UInt32>(value)));
        ASSERT_EQ(crc32cU16(crc, static_cast<UInt16>(value)), __crc32ch(crc, static_cast<UInt16>(value)));
        ASSERT_EQ(crc32cU8(crc, static_cast<UInt8>(value)), __crc32cb(crc, static_cast<UInt8>(value)));
#endif

        /// The steps of the ppc64le build and of `FunctionsStringHash` on s390x: the register is inverted around
        /// the step, and the bytes are taken from the most significant one.
        ASSERT_EQ(crc32cPPC64LE(crc, value), ~referenceRegister(~crc, bytes.data(), 8));
        std::array<UInt8, 8> big_endian_bytes{};
        for (size_t b = 0; b < 8; ++b)
            big_endian_bytes[b] = bytes[7 - b];
        ASSERT_EQ(crc32cS390X(crc, value), referenceRegister(crc, big_endian_bytes.data(), 8));
        ASSERT_EQ(crc32cS390X(crc, static_cast<UInt32>(value)), referenceRegister(crc, big_endian_bytes.data() + 4, 4));
    }

    /// The values of the removed libraries `crc32-vpmsum` and `crc32-s390x`, calculated with their own tables.
    EXPECT_EQ(crc32cU64(~0u, 0x0123456789ABCDEFull), 0x9A4F27DCu);
    EXPECT_EQ(crc32cPPC64LE(~0u, 0x0123456789ABCDEFull), 0x16679556u);
    EXPECT_EQ(crc32cS390X(~0u, 0x0123456789ABCDEFull), 0xD08DF0DFu);
}
