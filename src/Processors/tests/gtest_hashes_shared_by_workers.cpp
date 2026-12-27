#include <gtest/gtest.h>

#include <map>
#include <vector>

#include <Columns/IColumn.h>
#include <Columns/replaceNegativeZeros.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeFactory.h>
#include <Formats/FormatSettings.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Aggregator.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Processors/Transforms/ScatterByPartitionTransform.h>
#include <Common/FieldVisitorToString.h>
#include <Common/ThreadStatus.h>

using namespace DB;

/// The workers of a distributed query rely on hashes that other workers compute: the split of rows between
/// workers, the two-level aggregation bucket of partial states, and the Bloom filter of a join runtime filter.
/// The workers of a query run one version, so these hashes may change between releases, but never on a release
/// branch (see the rules above `DBMS_QUERY_PLAN_SERIALIZATION_VERSION`). These tests pin their values: if a change
/// is intended, update the expected values and do not backport the change.

namespace
{

struct KeyCase
{
    String type;
    /// Quoted SQL literals.
    std::vector<String> values;
};

const std::vector<KeyCase> & keyCases()
{
    static const std::vector<KeyCase> cases = {
        {"UInt8", {"0", "1", "2", "255"}},
        {"UInt16", {"0", "1", "1000", "65535"}},
        {"UInt32", {"0", "1", "123456", "4294967295"}},
        {"UInt64", {"0", "1", "1000000007", "18446744073709551615"}},
        {"UInt128", {"0", "1", "340282366920938463463374607431768211455"}},
        {"UInt256", {"0", "1", "115792089237316195423570985008687907853269984665640564039457584007913129639935"}},
        {"Int8", {"-128", "-1", "0", "1"}},
        {"Int16", {"-32768", "-1", "0", "1"}},
        {"Int32", {"-2147483648", "-1", "0", "1"}},
        {"Int64", {"-9223372036854775808", "-1", "0", "1"}},
        {"Int128", {"-1", "0", "1"}},
        {"Int256", {"-1", "0", "1"}},
        {"Float32", {"0", "-0", "1.5", "-2.25", "nan", "inf"}},
        {"Float64", {"0", "-0", "1.5", "-2.25", "nan", "inf"}},
        {"BFloat16", {"0", "-0", "1.5"}},
        {"Decimal32(2)", {"0", "1.25", "-3.5"}},
        {"Decimal64(4)", {"0", "1.25", "-3.5"}},
        {"Decimal128(10)", {"0", "1.25", "-3.5"}},
        {"Decimal256(20)", {"0", "1.25", "-3.5"}},
        {"Bool", {"false", "true"}},
        {"Date", {"'1970-01-01'", "'2026-12-04'"}},
        {"Date32", {"'1900-01-01'", "'2026-12-04'"}},
        {"DateTime('UTC')", {"'1970-01-01 00:00:00'", "'2026-12-04 12:34:56'"}},
        {"DateTime64(3, 'UTC')", {"'1970-01-01 00:00:00.000'", "'2026-12-04 12:34:56.789'"}},
        {"UUID", {"'00000000-0000-0000-0000-000000000000'", "'61f0c404-5cb3-11e7-907b-a6006ad3dba0'"}},
        {"IPv4", {"'0.0.0.0'", "'127.0.0.1'", "'10.20.30.40'"}},
        {"IPv6", {"'::'", "'::1'", "'2001:db8::1'"}},
        {"Enum8('a' = 1, 'b' = 2)", {"'a'", "'b'"}},
        {"String", {"''", "'a'", "'clickhouse'", "'a somewhat longer string of more than sixteen bytes'"}},
        {"FixedString(4)", {"'abcd'", "'ab'"}},
        {"Nullable(UInt64)", {"NULL", "0", "1"}},
        {"Nullable(String)", {"NULL", "''", "'a'"}},
        {"LowCardinality(String)", {"''", "'a'", "'b'"}},
        {"LowCardinality(Nullable(String))", {"NULL", "'a'"}},
        {"Array(UInt64)", {"[]", "[1, 2]", "[3]"}},
        {"Array(String)", {"[]", "['a', 'b']"}},
        {"Tuple(UInt64, String)", {"(1, 'a')", "(2, 'b')"}},
        {"Map(String, UInt64)", {"{}", "{'a': 1}"}},
        {"Variant(UInt64, String)", {"NULL", "1", "'a'"}},
        {"Dynamic", {"NULL", "1", "'a'"}},
        {"JSON", {"'{}'", R"('{"a": 1}')", R"('{"b": "x"}')"}},
    };
    return cases;
}

ColumnPtr makeColumn(const DataTypePtr & type, const std::vector<String> & values)
{
    auto column = type->createColumn();
    const auto serialization = type->getDefaultSerialization();
    const FormatSettings settings;
    for (const auto & value : values)
    {
        ReadBufferFromString in(value);
        serialization->deserializeTextQuoted(*column, in, settings);
        assertEOF(in);
    }
    return column;
}

template <typename T>
String render(const std::vector<T> & values)
{
    String result = "{";
    for (size_t i = 0; i < values.size(); ++i)
        result += (i ? ", " : "") + std::to_string(values[i]);
    return result + "}";
}

/// The outputs of the rows when a worker splits them between `outputs` workers.
std::vector<UInt64> rowSplit(const Columns & columns, const DataTypes & types, size_t outputs)
{
    ColumnNumbers key_columns(columns.size());
    for (size_t i = 0; i < columns.size(); ++i)
        key_columns[i] = i;
    PaddedPODArray<UInt32> hash;
    IColumn::Selector selector;
    ScatterByPartitionTransform::computeSelector(columns, key_columns, types, /*hash_cast_types=*/{}, outputs, hash, selector);
    return {selector.begin(), selector.end()};
}

/// The bits that the keys set in a join runtime Bloom filter of 64 bytes and 3 hash functions, read from its serialized state.
/// The classic layout is the one that is sent between workers.
std::vector<UInt64> bloomFilterBits(const ColumnPtr & column)
{
    ApproximateSetRuntimeFilter filter(/*bytes_limit_=*/64, /*bloom_filter_hash_functions_=*/3, ApproximateSetRuntimeFilter::Layout::Classic);
    filter.insert(column);
    WriteBufferFromOwnString out;
    filter.serialize(out);

    ReadBufferFromString in(out.str());
    UInt64 size_bytes = 0;
    UInt64 hash_functions = 0;
    UInt64 seed = 0;
    readVarUInt(size_bytes, in);
    readVarUInt(hash_functions, in);
    readVarUInt(seed, in);
    std::vector<UInt64> bits;
    for (UInt64 word_index = 0; !in.eof(); ++word_index)
    {
        UInt64 word = 0;
        readPODBinary(word, in);
        for (UInt64 bit = 0; bit < 64; ++bit)
            if (word & (1ULL << bit))
                bits.push_back(word_index * 64 + bit);
    }
    return bits;
}

Aggregator::Params makeAggregatorParams(const Names & keys)
{
    /// The defaults of the settings that choose the aggregation method, as a worker gets them.
    return Aggregator::Params(
        keys,
        /*aggregates_=*/{},
        /*overflow_row_=*/false,
        /*max_rows_to_group_by_=*/0,
        OverflowMode::THROW,
        /*group_by_two_level_threshold_=*/0,
        /*group_by_two_level_threshold_bytes_=*/0,
        /*max_bytes_before_external_group_by_=*/0,
        /*min_bytes_before_external_group_by_=*/0,
        /*empty_result_for_aggregation_by_empty_set_=*/false,
        /*tmp_data_scope_=*/nullptr,
        /*max_threads_=*/1,
        /*min_free_disk_space_=*/0,
        /*compile_aggregate_expressions_=*/false,
        /*min_count_to_compile_aggregate_expression_=*/0,
        /*max_block_size_=*/65536,
        /*enable_prefetch_=*/true,
        /*only_merge_=*/false,
        /*optimize_group_by_constant_keys_=*/true,
        /*min_hit_rate_to_use_consecutive_keys_optimization_=*/0.5,
        StatsCollectingParams{},
        /*enable_producing_buckets_out_of_order_in_aggregation_=*/true,
        /*serialize_string_with_zero_byte_=*/true,
        /*enable_parallel_single_level_merge_=*/true,
        /*enable_parallel_single_level_merge_by_index_=*/true,
        /*enable_packed_string_keys_=*/true,
        /*enable_fixed_and_packed_string_keys_=*/true,
        /*enable_adaptive_aggregator_=*/false,
        /*adaptive_aggregator_freeze_threshold_=*/0,
        /*adaptive_aggregator_freeze_threshold_bytes_=*/0,
        /*adaptive_aggregator_disable_thaw_=*/false,
        /*adaptive_aggregator_combine_arg_min_max_=*/false,
        /*use_aggregation_memory_tracker_=*/true);
}

/// The two-level bucket of each row's key in a partial aggregation, as the merging worker reads it from the block.
/// Empty when the aggregation method of these keys has no two-level form, so no bucket is sent.
std::vector<Int64> twoLevelBuckets(const Columns & columns, const DataTypes & types)
{
    MainThreadStatus::getInstance();
    ColumnsWithTypeAndName header_columns;
    Names keys;
    for (size_t i = 0; i < columns.size(); ++i)
    {
        keys.push_back("k" + std::to_string(i));
        header_columns.emplace_back(types[i]->createColumn(), types[i], keys.back());
    }
    const Block header(header_columns);
    const auto params = makeAggregatorParams(keys);
    const Aggregator aggregator(header, params);

    AggregatedDataVariants variants;
    ColumnRawPtrs key_columns(keys.size());
    Aggregator::AggregateColumns aggregate_columns;
    bool no_more_keys = false;
    const size_t rows = columns.front()->size();
    aggregator.executeOnBlock(columns, 0, rows, variants, key_columns, aggregate_columns, no_more_keys, /*adaptive=*/nullptr);
    if (!variants.isTwoLevel())
    {
        if (!variants.isConvertibleToTwoLevel())
            return {};
        variants.convertToTwoLevel();
    }

    std::map<String, Int64> bucket_of_key;
    for (const auto & agg_chunk : aggregator.convertToChunks(variants, /*final=*/false))
    {
        const auto & chunk_columns = agg_chunk.chunk.getColumns();
        for (size_t row = 0; row < agg_chunk.chunk.getNumRows(); ++row)
        {
            String key;
            for (size_t i = 0; i < keys.size(); ++i)
                key += applyVisitor(FieldVisitorToString(), (*chunk_columns[i])[row]) + "|";
            bucket_of_key[key] = agg_chunk.bucket_num;
        }
    }

    /// The aggregation makes `-0.` and `0.` one key, so the input keys are looked up the same way.
    Columns normalized_columns;
    for (const auto & column : columns)
        normalized_columns.push_back(replaceNegativeZeros(column));

    std::vector<Int64> buckets;
    for (size_t row = 0; row < rows; ++row)
    {
        String key;
        for (const auto & column : normalized_columns)
            key += applyVisitor(FieldVisitorToString(), (*column)[row]) + "|";
        buckets.push_back(bucket_of_key.at(key));
    }
    return buckets;
}

}

TEST(HashesSharedByWorkers, RowSplit)
{
    /// Type -> the output of each value when rows are split between 8 workers.
    const std::map<String, std::vector<UInt64>> expected = {
        {"UInt8", {6, 1, 1, 2}},
        {"UInt16", {6, 1, 1, 2}},
        {"UInt32", {6, 1, 3, 3}},
        {"UInt64", {6, 1, 2, 5}},
        {"UInt128", {0, 5, 2}},
        {"UInt256", {6, 0, 2}},
        {"Int8", {3, 2, 6, 1}},
        {"Int16", {7, 2, 6, 1}},
        {"Int32", {6, 3, 6, 1}},
        {"Int64", {3, 5, 6, 1}},
        {"Int128", {2, 0, 5}},
        {"Int256", {2, 6, 0}},
        {"Float32", {6, 6, 0, 4, 0, 2}},
        {"Float64", {6, 6, 5, 1, 3, 1}},
        {"BFloat16", {6, 6, 4}},
        {"Decimal32(2)", {6, 0, 1}},
        {"Decimal64(4)", {6, 2, 7}},
        {"Decimal128(10)", {0, 1, 2}},
        {"Decimal256(20)", {6, 3, 5}},
        {"Bool", {6, 1}},
        {"Date", {6, 5}},
        {"Date32", {6, 5}},
        {"DateTime('UTC')", {6, 5}},
        {"DateTime64(3, 'UTC')", {6, 4}},
        {"UUID", {0, 6}},
        {"IPv4", {6, 1, 4}},
        {"IPv6", {0, 7, 6}},
        {"Enum8('a' = 1, 'b' = 2)", {1, 1}},
        {"String", {6, 5, 6, 3}},
        {"FixedString(4)", {6, 0}},
        {"Nullable(UInt64)", {0, 6, 1}},
        {"Nullable(String)", {0, 6, 5}},
        {"LowCardinality(String)", {6, 5, 5}},
        {"LowCardinality(Nullable(String))", {0, 5}},
        {"Array(UInt64)", {3, 1, 6}},
        {"Array(String)", {3, 5}},
        {"Tuple(UInt64, String)", {6, 2}},
        {"Map(String, UInt64)", {3, 1}},
        {"Variant(UInt64, String)", {0, 1, 5}},
        {"Dynamic", {0, 1, 5}},
        {"JSON", {0, 7, 0}},
    };

    String actual_lines;
    for (const auto & [type_name, values] : keyCases())
    {
        const auto type = DataTypeFactory::instance().get(type_name);
        const auto actual = rowSplit({makeColumn(type, values)}, {type}, 8);
        actual_lines += "        {\"" + type_name + "\", " + render(actual) + "},\n";
        const auto it = expected.find(type_name);
        EXPECT_TRUE(it != expected.end() && it->second == actual) << type_name << ": " << render(actual);
    }
    EXPECT_EQ(expected.size(), keyCases().size()) << actual_lines;
}

TEST(HashesSharedByWorkers, RowSplitOfSeveralKeys)
{
    const auto uint64 = DataTypeFactory::instance().get("UInt64");
    const auto string = DataTypeFactory::instance().get("String");
    const auto actual = rowSplit(
        {makeColumn(uint64, {"0", "1", "2", "3"}), makeColumn(string, {"''", "'a'", "'b'", "'clickhouse'"})}, {uint64, string}, 8);
    EXPECT_EQ(actual, (std::vector<UInt64>{3, 5, 3, 5})) << render(actual);
}

TEST(HashesSharedByWorkers, RuntimeFilterBloomFilter)
{
    /// Type -> the bits that its values set. Types that a Bloom runtime filter does not support are not listed.
    const std::map<String, std::vector<UInt64>> expected = {
        {"UInt8", {95, 216, 260, 261, 266, 273, 301, 375, 394, 415, 453, 493}},
        {"UInt16", {13, 14, 99, 283, 314, 353, 368, 385, 405, 419, 429, 464}},
        {"UInt32", {22, 117, 118, 214, 251, 277, 278, 302, 305, 314, 328, 436}},
        {"UInt64", {18, 53, 58, 65, 74, 117, 150, 183, 375, 400, 419, 465}},
        {"UInt128", {18, 21, 100, 169, 173, 314, 350, 394, 466}},
        {"UInt256", {37, 102, 105, 113, 169, 253, 320, 364, 389}},
        {"Int8", {95, 126, 216, 260, 290, 301, 375, 394, 415, 453, 476, 493}},
        {"Int16", {13, 14, 49, 208, 314, 353, 368, 385, 404, 405, 419, 464}},
        {"Int32", {22, 47, 117, 118, 157, 214, 278, 302, 314, 328, 357, 436}},
        {"Int64", {18, 19, 53, 94, 117, 150, 171, 183, 375, 400, 419, 465}},
        {"Int128", {18, 21, 100, 169, 173, 314, 350, 394, 466}},
        {"Int256", {37, 102, 105, 113, 169, 253, 320, 364, 389}},
        {"Float32", {11, 48, 268, 278, 290, 302, 324, 328, 339, 352, 360, 367, 413, 451, 486}},
        {"Float64", {34, 40, 53, 71, 109, 117, 122, 183, 191, 206, 215, 295, 345, 367, 498}},
        {"BFloat16", {14, 67, 196, 314, 419, 452}},
        {"Decimal32(2)", {69, 278, 302, 317, 328, 379, 395, 443, 487}},
        {"Decimal64(4)", {44, 50, 53, 100, 117, 183, 431, 502}},
        {"Decimal128(10)", {10, 90, 173, 249, 305, 349, 394, 451, 466}},
        {"Decimal256(20)", {30, 37, 102, 169, 199, 200, 372, 424, 488}},
        {"Bool", {95, 301, 375, 394, 415, 453}},
        {"Date", {14, 115, 267, 314, 419, 446}},
        {"Date32", {41, 79, 83, 160, 281, 336}},
        {"DateTime('UTC')", {18, 48, 278, 288, 302, 328}},
        {"DateTime64(3, 'UTC')", {53, 117, 183, 333, 417, 503}},
        {"UUID", {15, 173, 265, 279, 394, 466}},
        {"IPv4", {103, 126, 278, 295, 302, 308, 328, 412, 466}},
        {"IPv6", {155, 173, 267, 321, 329, 393, 394, 466, 493}},
        {"Enum8('a' = 1, 'b' = 2)", {261, 266, 273, 375, 394, 415}},
        {"String", {0, 41, 47, 113, 164, 191, 212, 235, 264, 299, 350, 476}},
        {"FixedString(4)", {2, 136, 236, 324, 472, 485}},
        {"LowCardinality(String)", {39, 41, 47, 127, 191, 212, 217, 235, 299}},
        {"Array(UInt64)", {41, 47, 56, 185, 299, 441, 457, 467, 479}},
    };

    String actual_lines;
    size_t supported = 0;
    for (const auto & [type_name, values] : keyCases())
    {
        const auto type = DataTypeFactory::instance().get(type_name);
        if (!ApproximateSetRuntimeFilter::isDataTypeSupported(type))
            continue;
        ++supported;
        const auto actual = bloomFilterBits(makeColumn(type, values));
        actual_lines += "        {\"" + type_name + "\", " + render(actual) + "},\n";
        const auto it = expected.find(type_name);
        EXPECT_TRUE(it != expected.end() && it->second == actual) << type_name << ": " << render(actual);
    }
    EXPECT_EQ(expected.size(), supported) << actual_lines;
}

TEST(HashesSharedByWorkers, TwoLevelAggregationBucket)
{
    /// Type -> the two-level bucket of each value. Types whose aggregation method has no two-level form are not listed.
    const std::map<String, std::vector<Int64>> expected = {
        {"UInt32", {115, 58, 228, 0}},
        {"UInt64", {115, 58, 230, 183}},
        {"UInt128", {189, 79, 16}},
        {"UInt256", {117, 72, 157}},
        {"Int32", {29, 0, 115, 58}},
        {"Int64", {241, 183, 115, 58}},
        {"Int128", {16, 189, 79}},
        {"Int256", {157, 117, 72}},
        {"Float32", {115, 115, 152, 234, 175, 161}},
        {"Float64", {115, 115, 196, 151, 133, 24}},
        {"Decimal32(2)", {115, 202, 220}},
        {"Decimal64(4)", {115, 89, 75}},
        {"Decimal128(10)", {189, 63, 110}},
        {"Decimal256(20)", {117, 249, 203}},
        {"Date32", {164, 142}},
        {"DateTime('UTC')", {115, 182}},
        {"DateTime64(3, 'UTC')", {115, 199}},
        {"UUID", {189, 241}},
        {"IPv4", {115, 244, 92}},
        {"IPv6", {189, 79, 48}},
        {"String", {0, 45, 1, 212}},
        {"FixedString(4)", {201, 219}},
        {"Nullable(UInt64)", {0, 115, 58}},
        {"Nullable(String)", {0, 0, 45}},
        {"LowCardinality(String)", {0, 208, 118}},
        {"LowCardinality(Nullable(String))", {0, 208}},
        {"Array(UInt64)", {189, 106, 148}},
        {"Array(String)", {189, 246}},
        {"Tuple(UInt64, String)", {179, 76}},
        {"Map(String, UInt64)", {189, 162}},
        {"Variant(UInt64, String)", {132, 97, 225}},
        {"Dynamic", {105, 78, 222}},
        {"JSON", {189, 218, 108}},
    };

    String actual_lines;
    size_t two_level = 0;
    for (const auto & [type_name, values] : keyCases())
    {
        const auto type = DataTypeFactory::instance().get(type_name);
        const auto actual = twoLevelBuckets({makeColumn(type, values)}, {type});
        if (actual.empty())
            continue;
        ++two_level;
        actual_lines += "        {\"" + type_name + "\", " + render(actual) + "},\n";
        const auto it = expected.find(type_name);
        EXPECT_TRUE(it != expected.end() && it->second == actual) << type_name << ": " << render(actual);
    }
    EXPECT_EQ(expected.size(), two_level) << actual_lines;
}

TEST(HashesSharedByWorkers, TwoLevelAggregationBucketOfSeveralKeys)
{
    const auto uint64 = DataTypeFactory::instance().get("UInt64");
    const auto uint32 = DataTypeFactory::instance().get("UInt32");
    const auto string = DataTypeFactory::instance().get("String");
    /// Fixed keys only, fixed keys with one `String`, and keys that are serialized.
    const auto fixed = twoLevelBuckets({makeColumn(uint64, {"0", "1", "2"}), makeColumn(uint32, {"7", "8", "9"})}, {uint64, uint32});
    const auto fixed_and_string = twoLevelBuckets({makeColumn(uint64, {"0", "1", "2"}), makeColumn(string, {"''", "'a'", "'b'"})}, {uint64, string});
    const auto serialized = twoLevelBuckets({makeColumn(string, {"''", "'a'", "'b'"}), makeColumn(string, {"'x'", "'y'", "'z'"})}, {string, string});
    EXPECT_EQ(fixed, (std::vector<Int64>{71, 13, 87})) << render(fixed);
    EXPECT_EQ(fixed_and_string, (std::vector<Int64>{115, 114, 186})) << render(fixed_and_string);
    EXPECT_EQ(serialized, (std::vector<Int64>{44, 21, 50})) << render(serialized);
}
