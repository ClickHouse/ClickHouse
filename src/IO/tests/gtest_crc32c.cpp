#include <IO/Deflate/ChecksumKernels.h>
#include <IO/Deflate/Checksums.h>

#include <base/crc32c.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <array>
#include <random>
#include <string_view>
#include <vector>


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
    std::mt19937_64 rng(2); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)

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
    std::mt19937_64 rng(7); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)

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
    std::mt19937_64 rng(4); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    for (size_t i = 0; i < 300; ++i)
    {
        const size_t size = rng() % data.size();
        const size_t split = rng() % (size + 1);
        const UInt32 first = DB::Deflate::crc32c(0, data.data(), split);
        ASSERT_EQ(DB::Deflate::crc32c(first, data.data() + split, size - split), DB::Deflate::crc32c(0, data.data(), size));
    }
}

/// The register after the bytes of `value` from the least significant one, bit by bit.
template <typename T>
UInt32 bitwiseStep(UInt32 reg, T value)
{
    for (size_t i = 0; i < sizeof(T); ++i)
    {
        reg ^= static_cast<UInt8>(static_cast<UInt64>(value) >> (8 * i));
        for (size_t bit = 0; bit < 8; ++bit)
            reg = (reg >> 1) ^ ((reg & 1) ? 0x82F63B78 : 0);
    }
    return reg;
}

/// `crc32cStep` (the instructions where they exist, the tables otherwise) against the bitwise definition.
TEST(CRC32C, Step)
{
    std::mt19937_64 rng(5); // NOLINT(bugprone-random-generator-seed,cert-msc32-c,cert-msc51-cpp)
    for (size_t i = 0; i < 100000; ++i)
    {
        const UInt32 crc = static_cast<UInt32>(rng());
        const UInt64 value = rng();
        ASSERT_EQ(crc32cStep(crc, value), bitwiseStep(crc, value));
        ASSERT_EQ(crc32cStep(crc, static_cast<UInt32>(value)), bitwiseStep(crc, static_cast<UInt32>(value)));
        ASSERT_EQ(crc32cStep(crc, static_cast<UInt16>(value)), bitwiseStep(crc, static_cast<UInt16>(value)));
        ASSERT_EQ(crc32cStep(crc, static_cast<UInt8>(value)), bitwiseStep(crc, static_cast<UInt8>(value)));
    }

    /// The same value at compile time, with the tables.
    constexpr UInt64 value = 0x0123456789ABCDEFull;
    static_assert(crc32cStep(~0u, value) == 0x9A4F27DCu);
    volatile UInt64 runtime_value = value;
    EXPECT_EQ(crc32cStep(~0u, static_cast<UInt64>(runtime_value)), 0x9A4F27DCu);
}
