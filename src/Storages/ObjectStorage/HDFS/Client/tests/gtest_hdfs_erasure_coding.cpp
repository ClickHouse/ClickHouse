#include "config.h"

#if USE_HDFS

#include <gtest/gtest.h>

#include <Storages/ObjectStorage/HDFS/Client/ErasureCoding.h>

#include <fmt/format.h>

using namespace DB;
using namespace DB::HDFS;

namespace
{

/// The data repeats every 16 bytes, so the parity repeats too, and the size covers both the vectorized loop and its tail.
constexpr size_t PERIOD = 16;
constexpr size_t SIZE = PERIOD * 13;

ErasureCodingPolicy makePolicy(const String & codec, UInt32 data_units, UInt32 parity_units)
{
    ErasureCodingPolicy policy;
    policy.id = 1;
    policy.name = fmt::format("{}-{}-{}", codec, data_units, parity_units);
    policy.codec = codec;
    policy.data_units = data_units;
    policy.parity_units = parity_units;
    policy.cell_size = 1024 * 1024;
    return policy;
}

VectorWithMemoryTracking<String> makeData(size_t data_units)
{
    VectorWithMemoryTracking<String> data(data_units, String(SIZE, '\0'));
    for (size_t j = 0; j < data_units; ++j)
        for (size_t x = 0; x < SIZE; ++x)
            data[j][x] = static_cast<char>(j * 37 + x % PERIOD * 11 + 5);
    return data;
}

VectorWithMemoryTracking<String> encode(const ErasureCoder & coder, const VectorWithMemoryTracking<String> & data, size_t parity_units)
{
    VectorWithMemoryTracking<const UInt8 *> inputs;
    for (const auto & unit : data)
        inputs.push_back(reinterpret_cast<const UInt8 *>(unit.data()));
    VectorWithMemoryTracking<String> parity(parity_units, String(SIZE, '\0'));
    VectorWithMemoryTracking<UInt8 *> outputs;
    for (auto & unit : parity)
        outputs.push_back(reinterpret_cast<UInt8 *>(unit.data()));
    coder.encode(inputs, outputs, SIZE);
    return parity;
}

String toHex(const String & data)
{
    String result;
    for (char c : data)
        result += fmt::format("{:02x}", static_cast<unsigned>(static_cast<UInt8>(c)));
    return result;
}

/// Reconstructs the `erased` units from the others and checks them.
void checkDecode(const ErasureCoder & coder, const VectorWithMemoryTracking<String> & units, const VectorWithMemoryTracking<size_t> & erased)
{
    VectorWithMemoryTracking<const UInt8 *> inputs;
    for (size_t i = 0; i < units.size(); ++i)
    {
        const bool is_erased = std::find(erased.begin(), erased.end(), i) != erased.end();
        inputs.push_back(is_erased ? nullptr : reinterpret_cast<const UInt8 *>(units[i].data()));
    }
    VectorWithMemoryTracking<String> decoded(erased.size(), String(SIZE, '\0'));
    VectorWithMemoryTracking<UInt8 *> outputs;
    for (auto & unit : decoded)
        outputs.push_back(reinterpret_cast<UInt8 *>(unit.data()));
    coder.decode(inputs, erased, outputs, SIZE);
    for (size_t n = 0; n < erased.size(); ++n)
        EXPECT_EQ(toHex(decoded[n]), toHex(units[erased[n]])) << "unit " << erased[n];
}

}

/// The parity must be the same as with Hadoop. The expected values of a period were computed with
/// `gf_gen_cauchy1_matrix` and `ec_encode_data` of ISA-L, which Hadoop's `RSRawEncoder` is compatible with.
TEST(HDFSErasureCoding, ReedSolomonParityIsCompatibleWithHadoop)
{
    const std::vector<std::tuple<UInt32, UInt32, std::vector<String>>> cases = /// STYLE_CHECK_ALLOW_STD_CONTAINERS
    {
        {3, 2, {"59354c32b42c9aec26a92b3d088bfe7b", "7ae5e273348986bb3104e492bc74d5b1"}},
        {6, 3, {"1ced9b14b1de733785912f58e7421522", "1451a7a0e0902446ce9288d113188974", "1fa7c2d54fc36c3d2b167cfecc48b424"}},
        {10, 4, {"9b4102148e0763c49e7853000537a012", "d28726e7bc13f9c9b69a6753af0e6bc4",
                 "e83431ce0e6198f52d0a4dd1b0e634cf", "a9de1e487b7dc9bafc45e60d8c605480"}},
    };

    for (const auto & [data_units, parity_units, expected] : cases)
    {
        auto coder = createErasureCoder(makePolicy("RS", data_units, parity_units));
        auto parity = encode(*coder, makeData(data_units), parity_units);
        for (size_t p = 0; p < parity_units; ++p)
        {
            String expected_unit;
            for (size_t i = 0; i < SIZE / PERIOD; ++i)
                expected_unit += expected[p];
            EXPECT_EQ(toHex(parity[p]), expected_unit) << "RS-" << data_units << "-" << parity_units << ", parity unit " << p;
        }
    }
}

TEST(HDFSErasureCoding, ReedSolomonReconstructsErasedUnits)
{
    for (auto [data_units, parity_units] : {std::pair{3u, 2u}, std::pair{6u, 3u}, std::pair{10u, 4u}})
    {
        auto coder = createErasureCoder(makePolicy("rs", data_units, parity_units));
        auto units = makeData(data_units);
        for (auto & unit : encode(*coder, units, parity_units))
            units.push_back(unit);

        const size_t all_units = data_units + parity_units;
        /// Every single unit, every pair, and the maximal number of units: the first, the last and the parity ones.
        for (size_t i = 0; i < all_units; ++i)
        {
            checkDecode(*coder, units, {i});
            for (size_t j = i + 1; j < all_units; ++j)
                checkDecode(*coder, units, {i, j});
        }
        VectorWithMemoryTracking<size_t> first;
        VectorWithMemoryTracking<size_t> last;
        for (size_t i = 0; i < parity_units; ++i)
        {
            first.push_back(i);
            last.push_back(all_units - parity_units + i - 1);
        }
        checkDecode(*coder, units, first);
        checkDecode(*coder, units, last);
    }
}

TEST(HDFSErasureCoding, XOR)
{
    auto coder = createErasureCoder(makePolicy("XOR", 2, 1));
    auto units = makeData(2);
    auto parity = encode(*coder, units, 1);
    for (size_t x = 0; x < SIZE; ++x)
        EXPECT_EQ(parity[0][x], static_cast<char>(units[0][x] ^ units[1][x]));
    units.push_back(parity[0]);
    for (size_t i = 0; i < 3; ++i)
        checkDecode(*coder, units, {i});
}

TEST(HDFSErasureCoding, UnsupportedCodec)
{
    EXPECT_ANY_THROW(createErasureCoder(makePolicy("rs-legacy", 6, 3)));
}

TEST(HDFSErasureCoding, InternalBlockLength)
{
    /// Cells of 4 bytes, 3 data units: a stripe is 12 bytes.
    EXPECT_EQ(getInternalBlockLength(10, 4, 3, 0), 4);
    EXPECT_EQ(getInternalBlockLength(10, 4, 3, 1), 4);
    EXPECT_EQ(getInternalBlockLength(10, 4, 3, 2), 2);
    EXPECT_EQ(getInternalBlockLength(10, 4, 3, 3), 4);

    EXPECT_EQ(getInternalBlockLength(24, 4, 3, 0), 8);
    EXPECT_EQ(getInternalBlockLength(24, 4, 3, 2), 8);
    EXPECT_EQ(getInternalBlockLength(24, 4, 3, 4), 8);

    EXPECT_EQ(getInternalBlockLength(25, 4, 3, 0), 9);
    EXPECT_EQ(getInternalBlockLength(25, 4, 3, 1), 8);
    EXPECT_EQ(getInternalBlockLength(25, 4, 3, 2), 8);
    EXPECT_EQ(getInternalBlockLength(25, 4, 3, 3), 9);

    EXPECT_EQ(getInternalBlockLength(3, 4, 3, 1), 0);
}

#endif
