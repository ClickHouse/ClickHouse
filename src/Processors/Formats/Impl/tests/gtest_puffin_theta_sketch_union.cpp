#include "config.h"

#if USE_DATASKETCHES

#include <gtest/gtest.h>

#include <Processors/Formats/Impl/Puffin/PuffinThetaSketch.h>
#include <base/unaligned.h>

/// Ahead of the DataSketches headers: `unit_tests_dbms` finds the `MurmurHash3.h` of `contrib/murmurhash` first, which lacks theirs.
#include <../../common/include/MurmurHash3.h>
#include <theta_sketch.hpp>
#include <theta_union.hpp>

#include <pcg_random.hpp>

#include <array>
#include <random>

using namespace DB;

namespace
{

String serialize(const datasketches::compact_theta_sketch & sketch)
{
    const auto bytes = sketch.serialize();
    return String(reinterpret_cast<const char *>(bytes.data()), bytes.size());
}

datasketches::compact_theta_sketch deserializeThetaSketch(std::string_view bytes)
{
    return datasketches::compact_theta_sketch::deserialize(bytes.data(), bytes.size());
}

/// Exact or estimation mode, sampled for some, unordered for some, empty for some; values from `universe` so inputs overlap.
String randomSketch(pcg64 & rng, uint64_t universe)
{
    const auto lg_k = static_cast<uint8_t>(std::uniform_int_distribution<int>(12, 14)(rng));
    const float p = rng() % 4 == 0 ? std::uniform_real_distribution<float>(0.01f, 0.9f)(rng) : 1.0f;
    auto sketch = datasketches::update_theta_sketch::builder().set_lg_k(lg_k).set_p(p).build();

    size_t updates = 0;
    switch (rng() % 10)
    {
        case 0: break;
        case 1: case 2: updates = std::uniform_int_distribution<size_t>(1, 30)(rng); break;
        case 3: case 4: case 5: updates = std::uniform_int_distribution<size_t>(1000, 6000)(rng); break;
        default: updates = std::uniform_int_distribution<size_t>(6000, 12000)(rng); break;
    }
    for (size_t i = 0; i < updates; ++i)
        sketch.update(rng() % universe);

    return serialize(sketch.compact(/*ordered=*/ rng() % 2 == 0));
}

void checkUnionMatchesThetaUnion(const VectorWithMemoryTracking<String> & inputs)
{
    auto theta_union = datasketches::theta_union::builder().build();
    for (const auto & input : inputs)
        theta_union.update(deserializeThetaSketch(input));
    const auto expected = theta_union.get_result(/*ordered=*/ true);
    String expected_bytes = serialize(expected);
    if (static_cast<UInt8>(expected_bytes[0]) >= 2)
        unalignedStoreLittleEndian<Float32>(expected_bytes.data() + 12, 1.0f);

    const auto serialized = unionThetaSketches(VectorWithMemoryTracking<std::string_view>(inputs.begin(), inputs.end()));
    ASSERT_EQ(serialized.bytes, expected_bytes);
    ASSERT_EQ(serialized.ndv, static_cast<UInt64>(expected.get_estimate()));
}

}

/// `unionThetaSketches` gives the bytes of `theta_union` + `get_result(true)`, patched as `serializeCompact` patches them.
/// Red if the merge stops at the nominal size, keeps duplicates, skips sorting an input, or mistracks emptiness, theta or the boundary at k and k + 1 hashes.
TEST(PuffinThetaSketch, UnionMatchesThetaUnion)
{
    pcg64 rng(20261215);
    for (size_t test_case = 0; test_case < 100; ++test_case)
    {
        SCOPED_TRACE(test_case);
        const uint64_t universe = std::array<uint64_t, 3>{5000, 20000, uint64_t{1} << 62}[rng() % 3];
        VectorWithMemoryTracking<String> inputs(2 + rng() % 2);
        for (auto & input : inputs)
            input = randomSketch(rng, universe);
        ASSERT_NO_FATAL_FAILURE(checkUnionMatchesThetaUnion(inputs));
    }

    const String empty = serialize(datasketches::update_theta_sketch::builder().build().compact());
    ASSERT_NO_FATAL_FAILURE(checkUnionMatchesThetaUnion({empty, empty}));

    /// The sampling probability screens out the only update, so the input is non-empty with no hashes.
    auto screened = datasketches::update_theta_sketch::builder().set_p(0.01f).build();
    screened.update(uint64_t{1});
    ASSERT_NO_FATAL_FAILURE(checkUnionMatchesThetaUnion({serialize(screened.compact()), empty}));

    const auto exact = [](uint64_t begin, uint64_t end)
    {
        auto sketch = datasketches::update_theta_sketch::builder().build();
        for (uint64_t value = begin; value < end; ++value)
            sketch.update(value);
        return serialize(sketch.compact());
    };
    ASSERT_NO_FATAL_FAILURE(checkUnionMatchesThetaUnion({exact(0, 2048), exact(2048, 4096)}));
    ASSERT_NO_FATAL_FAILURE(checkUnionMatchesThetaUnion({exact(0, 2048), exact(2048, 4097)}));
}

#endif
