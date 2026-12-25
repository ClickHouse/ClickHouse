#include <Common/HashTable/Hash.h>
#include <Common/HashTable/StringHashTable.h>
#include <base/StringViewHash.h>
#include <base/crc32c.h>

#include <gtest/gtest.h>

#include <cstring>
#include <string>
#include <type_traits>
#include <unordered_set>


/// The family of the hash functions of the hash tables on every platform: CRC32C or another hash. It is written out
/// per platform, so that a change of a condition in `base/crc32c.h` that moves a platform to another family fails
/// to compile there (a cross-compilation is enough to see it). A CRC is easy to flood with colliding keys, and the
/// hash values of the tables are compared between servers, so such a change has to be deliberate.
#if defined(__x86_64__)
/// x86-64: CRC32C with SSE 4.2, `intHash64` and CityHash in the builds without it.
#    if defined(__SSE4_2__)
constexpr bool EXPECTED_CRC_INTEGERS = true;
constexpr bool EXPECTED_CRC_STRINGS = true;
#    else
constexpr bool EXPECTED_CRC_INTEGERS = false;
constexpr bool EXPECTED_CRC_STRINGS = false;
#    endif
#elif defined(__aarch64__)
/// AArch64: every build has the CRC32 extension.
constexpr bool EXPECTED_CRC_INTEGERS = true;
constexpr bool EXPECTED_CRC_STRINGS = true;
#elif defined(__powerpc64__)
/// ppc64le: CRC32C for integers, CityHash for strings and wide keys.
constexpr bool EXPECTED_CRC_INTEGERS = true;
constexpr bool EXPECTED_CRC_STRINGS = false;
#elif defined(__s390x__)
/// s390x: CRC32C for all of them.
constexpr bool EXPECTED_CRC_INTEGERS = true;
constexpr bool EXPECTED_CRC_STRINGS = true;
#else
/// RISC-V, LoongArch and the others: `intHash64` and CityHash.
constexpr bool EXPECTED_CRC_INTEGERS = false;
constexpr bool EXPECTED_CRC_STRINGS = false;
#endif

static_assert(CRC32C_HASH == EXPECTED_CRC_INTEGERS);
static_assert(CRC32C_STRING_HASH == EXPECTED_CRC_STRINGS);
static_assert(std::is_base_of_v<CRC32Hash, StringViewHash> == EXPECTED_CRC_STRINGS);
static_assert(std::is_base_of_v<StringViewHash64, StringViewHash> == !EXPECTED_CRC_STRINGS);

TEST(HashFamilies, Functions)
{
    const UInt64 key = 0x0123456789ABCDEFull;
    EXPECT_EQ(intHashCRC32(key) == crc32cStep(~0ULL, key), EXPECTED_CRC_INTEGERS);
    EXPECT_EQ(StringHashTableHash()(StringKey8{key}) == crc32cStep(~0ULL, key), EXPECTED_CRC_STRINGS);
    EXPECT_EQ(UInt128HashCRC32()(UInt128(key)) == crc32cStep(crc32cStep(~0ULL, key), UInt64{0}), EXPECTED_CRC_STRINGS);
}

/// Strings of 16 bytes on which the CRC32C of `CRC32Hash` is the same: the step of the second word depends only on its
/// high half and on its low half XOR the register, and the low half is chosen to cancel the register.
TEST(HashFamilies, StringsAreNotFloodedWhereTheyUseCityHash)
{
    constexpr size_t count = 4096;
    std::unordered_set<size_t> hashes;
    std::unordered_set<UInt32> crcs;
    for (UInt64 i = 0; i < count; ++i)
    {
        const UInt64 first = 0x6161616161616161ull + i;
        const UInt32 reg = crc32cStep(~0ULL, first);
        const UInt64 second = (UInt64{0x62626262} << 32) | (reg ^ 0x63636363u);
        std::string s(16, '\0');
        const UInt64 first_le = unalignedLoadLittleEndian<UInt64>(&first);
        const UInt64 second_le = unalignedLoadLittleEndian<UInt64>(&second);
        std::memcpy(s.data(), &first_le, 8);
        std::memcpy(s.data() + 8, &second_le, 8);
        crcs.insert(static_cast<UInt32>(CRC32Hash()(s)));
        hashes.insert(StringViewHash()(s));
    }
    /// The inputs collide in CRC32C on every platform.
    ASSERT_EQ(crcs.size(), 1);
    if constexpr (EXPECTED_CRC_STRINGS)
        GTEST_SKIP() << "the strings of the hash tables use CRC32C here, which these inputs flood";
    else
        EXPECT_EQ(hashes.size(), count);
}
