#pragma once

#include <base/types.h>

#include <array>
#include <concepts>

#if defined(__SSE4_2__)
#    include <nmmintrin.h>
#endif

#if defined(__ARM_FEATURE_CRC32)
#    include <arm_acle.h>
#endif


/// The step of CRC32C (Castagnoli) over a value of 1, 2, 4 or 8 bytes: `crc32cStep`. It is the instruction `crc32` of
/// SSE 4.2 and `crc32c*` of ARMv8: the register is the low 32 bits of `crc` (as in `_mm_crc32_u64`, so that a register
/// kept in 64 bits needs no truncation), it is not inverted before or after, and the bytes of the value are taken
/// from the least significant one, on every platform and in either byte order. The checksum of a buffer is
/// `Deflate::crc32c` in `IO/Deflate/Checksums.h`.

/// The bit-reflected generator polynomial of CRC32C without its x^32 term.
inline constexpr UInt32 CRC32C_POLYNOMIAL = 0x82F63B78;

/// The tables of "slicing-by-8" for a bit-reflected CRC with a 32-bit polynomial: TABLES[k][b] is the register after
/// the byte b followed by k zero bytes, starting from the zero register. With them, eight bytes are consumed with
/// eight independent table lookups instead of a chain of eight dependent ones.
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

template <std::unsigned_integral T>
requires(sizeof(T) == 1 || sizeof(T) == 2 || sizeof(T) == 4 || sizeof(T) == 8)
constexpr UInt32 crc32cStep(UInt64 crc, T value)
{
    if !consteval
    {
#if defined(__SSE4_2__)
        /// x86-64 with SSE 4.2: Clang does not turn the table code below into the `crc32` instruction.
        if constexpr (sizeof(T) == 1)
            return _mm_crc32_u8(static_cast<UInt32>(crc), value);
        else if constexpr (sizeof(T) == 2)
            return _mm_crc32_u16(static_cast<UInt32>(crc), value);
        else if constexpr (sizeof(T) == 4)
            return _mm_crc32_u32(static_cast<UInt32>(crc), value);
        else
            return static_cast<UInt32>(_mm_crc32_u64(crc, value));
#elif defined(__ARM_FEATURE_CRC32)
        /// ARMv8 with the CRC extension (every AArch64 build): the same, for the `crc32c*` instructions.
        if constexpr (sizeof(T) == 1)
            return __crc32cb(static_cast<UInt32>(crc), value);
        else if constexpr (sizeof(T) == 2)
            return __crc32ch(static_cast<UInt32>(crc), value);
        else if constexpr (sizeof(T) == 4)
            return __crc32cw(static_cast<UInt32>(crc), value);
        else
            return __crc32cd(static_cast<UInt32>(crc), value);
#endif
    }

    /// The tables, for constant evaluation and the platforms without the instructions. The value is used as a number,
    /// so the byte order of the platform does not matter.
    const auto & tables = CRC32_SLICING_TABLES<CRC32C_POLYNOMIAL>;
    const UInt32 reg = static_cast<UInt32>(crc);
    const UInt64 word = value ^ reg;
    UInt32 res = 0;
    if constexpr (sizeof(T) < 4)
        res = reg >> (8 * sizeof(T));
    for (size_t i = 0; i < sizeof(T); ++i)
        res ^= tables[sizeof(T) - 1 - i][(word >> (8 * i)) & 0xFF];
    return res;
}

/// Which hash tables use `crc32cStep`. These choices are the ones the platforms always had: changing them changes
/// the hash function of the hash tables, and a CRC is easy to flood with colliding keys (see `gtest_hash_families.cpp`).
///
/// `CRC32C_HASH`: `intHashCRC32` (the hash tables of integers up to 64 bits). Where the CPU has the instructions,
/// and on ppc64le and s390x, where it was calculated in software. Elsewhere (x86-64 without SSE 4.2, RISC-V,
/// LoongArch) `intHash64`.
#if defined(__SSE4_2__) || defined(__ARM_FEATURE_CRC32) || (defined(__powerpc64__) && __BYTE_ORDER__ == __ORDER_LITTLE_ENDIAN__) \
    || defined(__s390x__)
inline constexpr bool CRC32C_HASH = true;
#else
inline constexpr bool CRC32C_HASH = false;
#endif

/// `CRC32C_STRING_HASH`: the hash tables of strings (`StringViewHash`, `StringHashTableHash`, `PackedStringHash`) and
/// of 128- and 256-bit keys (`UInt128HashCRC32`, `UInt256HashCRC32`). Where the CPU has the instructions, and on
/// s390x. Elsewhere, ppc64le included, CityHash.
#if defined(__SSE4_2__) || defined(__ARM_FEATURE_CRC32) || defined(__s390x__)
inline constexpr bool CRC32C_STRING_HASH = true;
#else
inline constexpr bool CRC32C_STRING_HASH = false;
#endif

/// The checksum of "123456789" is the customary check value of the algorithm.
static_assert([]
{
    UInt32 crc = 0xFFFFFFFF;
    for (const char c : {'1', '2', '3', '4', '5', '6', '7', '8', '9'})
        crc = crc32cStep(crc, static_cast<UInt8>(c));
    return ~crc;
}() == 0xE3069283);

/// The wider steps are the same as the steps over their bytes from the least significant one.
static_assert(crc32cStep(0x12345678, UInt64{0x0807060504030201ULL}) == []
{
    UInt32 crc = 0x12345678;
    for (UInt8 byte = 1; byte <= 8; ++byte)
        crc = crc32cStep(crc, byte);
    return crc;
}());
static_assert(crc32cStep(0x9ABCDEF0, UInt32{0x04030201}) == crc32cStep(crc32cStep(0x9ABCDEF0, UInt16{0x0201}), UInt16{0x0403}));
static_assert(crc32cStep(0x0F1E2D3C, UInt16{0x0201}) == crc32cStep(crc32cStep(0x0F1E2D3C, UInt8{1}), UInt8{2}));
