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
        {"JSON", {"'{}'", "'{\"a\": 1}'", "'{\"b\": \"x\"}'"}},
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
    EXPECT_EQ(actual, (std::vector<UInt64>{})) << render(actual);
}

TEST(HashesSharedByWorkers, RuntimeFilterBloomFilter)
{
    /// Type -> the bits that its values set. Types that a Bloom runtime filter does not support are not listed.
    const std::map<String, std::vector<UInt64>> expected = {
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
    EXPECT_EQ(fixed, (std::vector<Int64>{})) << render(fixed);
    EXPECT_EQ(fixed_and_string, (std::vector<Int64>{})) << render(fixed_and_string);
    EXPECT_EQ(serialized, (std::vector<Int64>{})) << render(serialized);
}
