#include "config.h"

#if USE_DATASKETCHES

#include <gtest/gtest.h>

#include <Processors/Formats/Impl/Puffin/PuffinThetaSketch.h>
#include <Columns/IColumn.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <base/unaligned.h>

/// Ahead of the DataSketches headers: `unit_tests_dbms` finds the `MurmurHash3.h` of `contrib/murmurhash` first, which lacks theirs.
#include <../../common/include/MurmurHash3.h>
#include <theta_sketch.hpp>
#include <theta_union.hpp>

#include <pcg_random.hpp>

#include <algorithm>
#include <array>
#include <optional>
#include <random>

using namespace DB;

namespace
{

String serialize(const datasketches::compact_theta_sketch & sketch)
{
    const auto bytes = sketch.serialize();
    return String(reinterpret_cast<const char *>(bytes.data()), bytes.size());
}

/// The bytes `serializeCompact` writes for `sketch`.
String expectedBytes(const datasketches::compact_theta_sketch & sketch)
{
    String bytes = serialize(sketch);
    if (static_cast<UInt8>(bytes[0]) >= 2)
        unalignedStoreLittleEndian<Float32>(bytes.data() + 12, 1.0f);
    return bytes;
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
    const String expected_bytes = expectedBytes(expected);

    const auto serialized = unionThetaSketches(VectorWithMemoryTracking<std::string_view>(inputs.begin(), inputs.end()));
    ASSERT_EQ(serialized.bytes, expected_bytes);
    ASSERT_EQ(serialized.ndv, static_cast<UInt64>(expected.get_estimate()));
}

/// The value bytes of a row, `std::nullopt` for NULL.
using Rows = VectorWithMemoryTracking<std::optional<String>>;

/// `distinct` values, each at least once, over `rows` rows in random order; a value is NULL or empty with the given ratios.
Rows randomRows(pcg64 & rng, const DataTypePtr & type, size_t distinct, size_t rows, double null_ratio, double empty_ratio)
{
    const auto nested = removeNullable(type);
    VectorWithMemoryTracking<String> values(distinct);
    for (auto & value : values)
    {
        const std::array<uint64_t, 2> random{rng(), rng()};
        if (nested->getTypeId() == TypeIndex::String)
            value = std::to_string(random[0]).substr(0, 1 + random[0] % 20);
        else
            value.assign(reinterpret_cast<const char *>(random.data()), nested->getSizeOfValueInMemory());
    }

    std::uniform_real_distribution<double> uniform(0, 1);
    Rows result(rows);
    for (size_t i = 0; i < rows; ++i)
    {
        if (uniform(rng) < null_ratio)
            continue;
        if (uniform(rng) < empty_ratio)
            result[i] = String{};
        else
            result[i] = values[i < distinct ? i : rng() % distinct];
    }
    std::shuffle(result.begin(), result.end(), rng);
    return result;
}

/// Feeds `rows` to `sketch` in chunks of random sizes.
void updateInChunks(pcg64 & rng, PuffinColumnThetaSketch & sketch, const DataTypePtr & type, const Rows & rows)
{
    size_t begin = 0;
    while (begin < rows.size())
    {
        const size_t end = std::min<size_t>(rows.size(), begin + 1 + rng() % 70000);
        auto column = type->createColumn();
        for (size_t i = begin; i < end; ++i)
        {
            if (rows[i])
                column->insertData(rows[i]->data(), rows[i]->size());
            else
                column->insertData(nullptr, 0);
        }
        sketch.update(*column);
        begin = end;
    }
}

/// The sketch of `update_theta_sketch` over the non-NULL rows, compacted through `theta_union`.
datasketches::compact_theta_sketch expectedSketch(const Rows & rows)
{
    auto sketch = datasketches::update_theta_sketch::builder().build();
    for (const auto & row : rows)
        if (row)
            sketch.update(row->data(), row->size());
    auto theta_union = datasketches::theta_union::builder().build();
    theta_union.update(sketch);
    return theta_union.get_result();
}

void checkMatchesExpected(const PuffinColumnThetaSketch & sketch, const Rows & rows)
{
    const auto expected = expectedSketch(rows);
    const auto serialized = sketch.serialize();
    ASSERT_EQ(serialized.bytes, expectedBytes(expected));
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

/// A column sketch has the bytes of `update_theta_sketch` + `theta_union`: one value, k = 4096, k + 1, 7681, estimation, widths 3/4/8/16, strings.
/// Red if a trim keeps k - 1 hashes or duplicates or runs at k, theta is the k-th hash, empty or NULL counts, a width hashes wrong bytes, reset keeps state.
TEST(PuffinThetaSketch, EmptyStringIsDistinctFromNull)
{
    const auto type = makeNullable(make_intrusive<DataTypeString>());
    PuffinColumnThetaSketch sketch(type);
    pcg64 rng(145596);
    updateInChunks(rng, sketch, type, {std::nullopt, "", ""});
    const auto first = sketch.serialize();
    ASSERT_EQ(first.ndv, 1);

    sketch.reset();
    updateInChunks(rng, sketch, type, {"x", std::nullopt});
    const auto second = sketch.serialize();
    const auto merged = unionThetaSketches({first.bytes, second.bytes});
    ASSERT_EQ(merged.ndv, 2);
    ASSERT_EQ(merged.bytes, expectedBytes(expectedSketch({"", "x"})));
}

TEST(PuffinThetaSketch, ColumnSketchMatchesUpdateThetaSketch)
{
    struct Case
    {
        DataTypePtr type;
        size_t distinct;
        size_t rows;
        double null_ratio = 0;
        double empty_ratio = 0;
    };
    const DataTypePtr int32 = make_intrusive<DataTypeInt32>();
    const DataTypePtr int64 = make_intrusive<DataTypeInt64>();
    const DataTypePtr string = make_intrusive<DataTypeString>();
    const std::array cases{
        Case{int64, 1, 1},
        Case{int64, 4096, 4096},
        Case{int64, 4097, 4097},
        Case{int64, 7681, 16000},
        Case{int64, 200000, 200000},
        Case{makeNullable(int32), 1000, 20000, 0.3},
        Case{make_intrusive<DataTypeFixedString>(3), 5000, 5000},
        Case{make_intrusive<DataTypeFixedString>(16), 5000, 20000},
        Case{makeNullable(string), 50000, 60000, 0.3, 0.2},
        Case{string, 1, 1000, 0, 1},
        Case{makeNullable(int64), 1, 1000, 1},
        /// Repeats at the nominal size, then enough distinct values to rebuild the index after `trim`.
        Case{int64, 4096, 65536},
        Case{int64, 16384, 65536},
    };

    pcg64 rng(20261217);
    for (size_t i = 0; i < cases.size(); ++i)
    {
        SCOPED_TRACE(i);
        const auto & test_case = cases[i];
        const auto rows = randomRows(rng, test_case.type, test_case.distinct, test_case.rows, test_case.null_ratio, test_case.empty_ratio);
        PuffinColumnThetaSketch sketch(test_case.type);
        ASSERT_NO_FATAL_FAILURE(updateInChunks(rng, sketch, test_case.type, rows));
        ASSERT_NO_FATAL_FAILURE(checkMatchesExpected(sketch, rows));

        sketch.reset();
        ASSERT_NO_FATAL_FAILURE(checkMatchesExpected(sketch, {}));
        /// Rows from before the reset again, and new ones.
        Rows next_rows(rows.begin(), rows.begin() + std::min<size_t>(rows.size(), 6000));
        const auto new_rows = randomRows(rng, test_case.type, 3000, 6000, test_case.null_ratio, test_case.empty_ratio);
        next_rows.insert(next_rows.end(), new_rows.begin(), new_rows.end());
        ASSERT_NO_FATAL_FAILURE(updateInChunks(rng, sketch, test_case.type, next_rows));
        ASSERT_NO_FATAL_FAILURE(checkMatchesExpected(sketch, next_rows));
    }
}

#endif
