#pragma once

#include <base/types.h>

#include <array>
#include <bit>
#include <concepts>


/** The steps of CRC32C (Castagnoli) over a value without the CRC32C instructions, for the platforms that have none
  * (ppc64le, s390x, and others). The step is the same as the instructions of SSE 4.2 (`_mm_crc32_u64`) and ARMv8
  * (`__crc32cd`): the register is not inverted before or after, and the bytes of the value are taken from the least
  * significant one. The checksum of a buffer is `crc32c` in `IO/Deflate/Checksums.h`.
  */

/// The bit-reflected generator polynomial of CRC32C without its x^32 term.
inline constexpr UInt32 CRC32C_POLYNOMIAL = 0x82F63B78;

/** The tables of "slicing-by-8" for a bit-reflected CRC with a 32-bit polynomial: TABLES[k][b] is the register after
  * the byte b followed by k zero bytes, starting from the zero register. With them, eight bytes are consumed
  * with eight independent table lookups instead of a chain of eight dependent ones.
  */
template <UInt32 POLYNOMIAL>
inline constexpr auto CRC32_SLICING_TABLES = []
{
    std::array<std::array<UInt32, 256>, 8> tables{};
    for (UInt32 byte = 0; byte < 256; ++byte)
    {
        UInt32 crc = byte;
        for (size_t bit = 0; bit < 8; ++bit)
            crc = (crc >> 1) ^ ((crc & 1) ? POLYNOMIAL : 0);
        tables[0][byte] = crc;
    }
    for (size_t k = 1; k < 8; ++k)
        for (size_t byte = 0; byte < 256; ++byte)
            tables[k][byte] = (tables[k - 1][byte] >> 8) ^ tables[0][tables[k - 1][byte] & 0xFF];
    return tables;
}();

constexpr UInt32 crc32cU8(UInt32 crc, UInt8 value)
{
    const auto & tables = CRC32_SLICING_TABLES<CRC32C_POLYNOMIAL>;
    return (crc >> 8) ^ tables[0][(crc ^ value) & 0xFF];
}

constexpr UInt32 crc32cU16(UInt32 crc, UInt16 value)
{
    const auto & tables = CRC32_SLICING_TABLES<CRC32C_POLYNOMIAL>;
    const UInt32 word = crc ^ value;
    return (crc >> 16) ^ tables[1][word & 0xFF] ^ tables[0][(word >> 8) & 0xFF];
}

constexpr UInt32 crc32cU32(UInt32 crc, UInt32 value)
{
    const auto & tables = CRC32_SLICING_TABLES<CRC32C_POLYNOMIAL>;
    const UInt32 word = crc ^ value;
    return tables[3][word & 0xFF] ^ tables[2][(word >> 8) & 0xFF] ^ tables[1][(word >> 16) & 0xFF] ^ tables[0][word >> 24];
}

constexpr UInt32 crc32cU64(UInt32 crc, UInt64 value)
{
    const auto & tables = CRC32_SLICING_TABLES<CRC32C_POLYNOMIAL>;
    const UInt64 word = value ^ crc;
    return tables[7][word & 0xFF] ^ tables[6][(word >> 8) & 0xFF] ^ tables[5][(word >> 16) & 0xFF] ^ tables[4][(word >> 24) & 0xFF]
        ^ tables[3][(word >> 32) & 0xFF] ^ tables[2][(word >> 40) & 0xFF] ^ tables[1][(word >> 48) & 0xFF] ^ tables[0][word >> 56];
}

/// The step for a value of 1, 2, 4 or 8 bytes.
template <std::unsigned_integral T>
requires(sizeof(T) == 1 || sizeof(T) == 2 || sizeof(T) == 4 || sizeof(T) == 8)
constexpr UInt32 crc32cStep(UInt32 crc, T value)
{
    if constexpr (sizeof(T) == 1)
        return crc32cU8(crc, value);
    else if constexpr (sizeof(T) == 2)
        return crc32cU16(crc, value);
    else if constexpr (sizeof(T) == 4)
        return crc32cU32(crc, value);
    else
        return crc32cU64(crc, value);
}

/** The steps of the ppc64le and s390x builds, which used the libraries `crc32-vpmsum` and `crc32-s390x`. Some of them
  * differ from the instructions of x86-64 and AArch64, and they are kept as they were, because they are visible
  * (`ngramSimHash`, `wordShingleMinHash` and the other functions of `FunctionsStringHash`, the hash tables, and the
  * tokens of the `sparseGrams` text indexes, which are stored). They are defined on every platform, to be tested everywhere.
  */

/// ppc64le: the register is inverted before and after the step, everywhere.
template <std::unsigned_integral T>
constexpr UInt32 crc32cPPC64LE(UInt32 crc, T value)
{
    return ~crc32cStep(~crc, value);
}

/// s390x, `FunctionsStringHash` only: the bytes of the value in memory, that is, from the most significant one.
/// The other users on s390x swapped the bytes first, which gives the plain step.
template <std::unsigned_integral T>
constexpr UInt32 crc32cS390X(UInt32 crc, T value)
{
    return crc32cStep(crc, std::byteswap(value));
}

/// The checksum of "123456789" is the customary check value of the algorithm.
static_assert([]
{
    UInt32 crc = 0xFFFFFFFF;
    for (const char c : {'1', '2', '3', '4', '5', '6', '7', '8', '9'})
        crc = crc32cU8(crc, static_cast<UInt8>(c));
    return ~crc;
}() == 0xE3069283);

/// The wider steps are the same as the steps over their bytes from the least significant one.
static_assert(crc32cU64(0x12345678, 0x0807060504030201ULL) == []
{
    UInt32 crc = 0x12345678;
    for (UInt8 byte = 1; byte <= 8; ++byte)
        crc = crc32cU8(crc, byte);
    return crc;
}());
static_assert(crc32cU32(0x9ABCDEF0, 0x04030201) == crc32cU8(crc32cU8(crc32cU8(crc32cU8(0x9ABCDEF0, 1), 2), 3), 4));
static_assert(crc32cU16(0x0F1E2D3C, 0x0201) == crc32cU8(crc32cU8(0x0F1E2D3C, 1), 2));
