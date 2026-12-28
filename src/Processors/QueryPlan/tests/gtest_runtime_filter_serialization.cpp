#include <list>

#include <Columns/ColumnNullable.h>
#include <Columns/ColumnSet.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsNumber.h>
#include <Core/DistributedExecutionFormats.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/DataTypeEnum.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/SetSerialization.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/ISink.h>
#include <Processors/QueryPlan/BuildQueryPipelineSettings.h>
#include <Processors/QueryPlan/BuildRuntimeFilterStep.h>
#include <Processors/QueryPlan/ExchangeLookup.h>
#include <Processors/QueryPlan/IParameterLookup.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/RuntimeFilterLookup.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/Sinks/EmptySink.h>
#include <Processors/Sources/SourceFromSingleChunk.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/assert_cast.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/typeid_cast.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <bit>
#include <optional>

namespace DB
{
void registerBuildRuntimeFilterStep(QueryPlanStepRegistry & registry);
}

using namespace DB;

namespace DB::ErrorCodes
{
extern const int INCORRECT_DATA;
extern const int LOGICAL_ERROR;
}

namespace
{

constexpr UInt64 BLOOM_BYTES = 4096;
constexpr UInt64 EXACT_VALUES_LIMIT = 64;
constexpr UInt64 HASH_FUNCTIONS = 3;

RuntimeFilterGeometry makeGeometry(UInt64 bloom_bytes = BLOOM_BYTES)
{
    return RuntimeFilterGeometry{
        .exact_values_limit = EXACT_VALUES_LIMIT,
        .exact_bytes_limit = bloom_bytes,
        .bloom_filter_bytes = bloom_bytes,
        .bloom_filter_hash_functions = HASH_FUNCTIONS,
        .pass_ratio_threshold_for_disabling = 1.0,
        .blocks_to_skip_before_reenabling = 0,
        .max_ratio_of_set_bits_in_bloom_filter = 1.0,
    };
}

RuntimeFilterConfig makeConfig(const RuntimeFilterGeometry & geometry)
{
    return RuntimeFilterConfig{geometry.pass_ratio_threshold_for_disabling, geometry.blocks_to_skip_before_reenabling};
}

/// A partial as a build task makes it for the transport.
std::unique_ptr<AdaptiveSetRuntimeFilter> makeFilter()
{
    auto filter = std::make_unique<AdaptiveSetRuntimeFilter>(
        make_intrusive<DataTypeUInt64>(),
        makeGeometry(),
        /*distinct_keys_hint_=*/std::nullopt,
        /*distinct_keys_hint_matches_filter_key_=*/false);
    filter->boundExactSetByKeyBytes();
    return filter;
}

/// A partial in flight is not wrapped in a `RuntimeFilter`, so it has no evaluation state of its
/// own; lend it a private one for the call, the way the transport transforms do.
void finishInsert(AdaptiveSetRuntimeFilter & filter, const RuntimeFilterGeometry & geometry = makeGeometry())
{
    RuntimeFilterEvaluationState evaluation_state(makeConfig(geometry));
    filter.finishInsert(evaluation_state);
}

ColumnPtr makeColumn(UInt64 from, UInt64 to)
{
    auto column = ColumnUInt64::create();
    for (UInt64 i = from; i < to; ++i)
        column->insertValue(i);
    return column;
}

String serializeToString(AdaptiveSetRuntimeFilter & filter)
{
    WriteBufferFromOwnString out;
    filter.serialize(out, DistributedExecutionFormatsVersion{}.nativeRevision());
    return out.str();
}

std::unique_ptr<AdaptiveSetRuntimeFilter> deserializeFromString(const String & data, UInt64 bloom_bytes = BLOOM_BYTES)
{
    ReadBufferFromString in(data);
    return std::make_unique<AdaptiveSetRuntimeFilter>(
        AdaptiveSetRuntimeFilter::deserialize(in, make_intrusive<DataTypeUInt64>(), makeGeometry(bloom_bytes), DistributedExecutionFormatsVersion{}.nativeRevision()));
}

std::vector<bool> maskToVector(const ColumnPtr & mask, size_t rows)
{
    auto full = mask->convertToFullColumnIfConst();
    std::vector<bool> found(rows);
    for (size_t i = 0; i < found.size(); ++i)
        found[i] = full->getUInt(i) != 0;
    return found;
}

std::vector<bool> probe(const AdaptiveSetRuntimeFilter & filter, UInt64 from, UInt64 to)
{
    std::optional<size_t> rows_passed;
    return maskToVector(filter.find({makeColumn(from, to), make_intrusive<DataTypeUInt64>(), "probe"}, rows_passed), to - from);
}

/// The second byte of the state is the phase tag: 0 = exact values, 1 = bloom filter.
/// Reads the phase byte, which follows the version and the key range.
bool isBloomState(const String & state)
{
    ReadBufferFromString in(state);
    UInt64 version = 0;
    readVarUInt(version, in);
    UInt8 key_range_state = 0;
    readBinary(key_range_state, in);
    if (key_range_state == 2)
    {
        readFieldBinary(in);
        readFieldBinary(in);
    }
    UInt8 phase = 0;
    readBinary(phase, in);
    return phase == 1;
}

}

TEST(RuntimeFilterSerialization, GarbageFailsLoudly)
{
    WriteBufferFromOwnString bad_version;
    writeVarUInt(99, bad_version);
    EXPECT_THROW(deserializeFromString(bad_version.str()), Exception);

    WriteBufferFromOwnString bad_phase;
    writeVarUInt(1, bad_phase);
    writeBinary(UInt8(0), bad_phase); /// no key range
    writeBinary(UInt8(7), bad_phase);
    EXPECT_THROW(deserializeFromString(bad_phase.str()), Exception);

    /// A valid tracked state, then the same state with its minimum and maximum swapped.
    auto tracked = makeFilter();
    tracked->enableKeyRangeTracking();
    tracked->insert(makeColumn(5, 11));
    const String tracked_state = serializeToString(*tracked);
    EXPECT_NO_THROW(deserializeFromString(tracked_state));
    WriteBufferFromOwnString range_prefix;
    writeVarUInt(1, range_prefix);
    writeBinary(UInt8(2), range_prefix);
    WriteBufferFromOwnString swapped_range;
    writeFieldBinary(Field(UInt64(10)), swapped_range);
    writeFieldBinary(Field(UInt64(5)), swapped_range);
    ASSERT_TRUE(tracked_state.starts_with(range_prefix.str()));
    const String bad_range = range_prefix.str() + swapped_range.str()
        + tracked_state.substr(range_prefix.str().size() + swapped_range.str().size());
    EXPECT_THROW(deserializeFromString(bad_range), Exception);

    auto bloom = makeFilter();
    bloom->insert(makeColumn(0, 1000));
    const String bloom_state = serializeToString(*bloom);
    EXPECT_THROW(deserializeFromString(bloom_state.substr(0, bloom_state.size() / 2)), Exception);
    EXPECT_THROW(deserializeFromString(bloom_state, /*bloom_bytes=*/2 * BLOOM_BYTES), Exception);

    auto values = makeFilter();
    values->insert(makeColumn(0, 10));
    const String values_state = serializeToString(*values);
    EXPECT_THROW(deserializeFromString(values_state.substr(0, values_state.size() / 2)), Exception);

    /// Trailing bytes mean a framing bug: accepting them could silently drop part of the state.
    EXPECT_THROW(deserializeFromString(values_state + "x"), Exception);
    EXPECT_THROW(deserializeFromString(bloom_state + "x"), Exception);
    EXPECT_THROW(deserializeFromString(values_state + values_state), Exception);

    /// A row count above the exact-values limit is rejected before any column is allocated.
    WriteBufferFromOwnString oversized;
    writeVarUInt(1, oversized);
    writeBinary(UInt8(0), oversized); /// no key range
    writeBinary(UInt8(0), oversized);
    writeVarUInt(1000 * 1000 * 1000, oversized);
    EXPECT_THROW(deserializeFromString(oversized.str()), Exception);
}

TEST(RuntimeFilterSerialization, TransportedGeometryBounds)
{
    EXPECT_NO_THROW(makeGeometry().validateTransported());

    /// All-unset geometry could not have been produced by the building side.
    EXPECT_THROW(RuntimeFilterGeometry{}.validateTransported(), Exception);

    auto oversized = makeGeometry();
    oversized.exact_bytes_limit = MAX_RUNTIME_BLOOM_FILTER_BYTES + 1;
    EXPECT_THROW(oversized.validateTransported(), Exception);

    /// The transport sizing never lowers the exact budget below the bloom size.
    auto shrunk = makeGeometry();
    shrunk.exact_bytes_limit = BLOOM_BYTES - 1;
    EXPECT_THROW(shrunk.validateTransported(), Exception);

    auto too_many_hashes = makeGeometry();
    too_many_hashes.bloom_filter_hash_functions = MAX_RUNTIME_BLOOM_FILTER_HASH_FUNCTIONS + 1;
    EXPECT_THROW(too_many_hashes.validateTransported(), Exception);
}

TEST(RuntimeFilterSerialization, MergeOrderIndependence)
{
    /// The merge tree delivers partial states in a nondeterministic order; the union must not
    /// depend on it and must equal a single build over all keys. Two exact-phase partials, one
    /// bloom-phase partial and one empty partial cover every merge combination.
    auto direct = makeFilter();
    direct->insert(makeColumn(0, 3000));
    /// The union ends in the bloom phase, whose bits are a pure function of the value set, so
    /// even the serialized bytes must match.
    const String reference_state = serializeToString(*direct);
    ASSERT_TRUE(isBloomState(reference_state));

    auto part1 = makeFilter();
    part1->insert(makeColumn(0, 30));
    auto part2 = makeFilter();
    part2->insert(makeColumn(30, 90));
    auto part3 = makeFilter();
    part3->insert(makeColumn(90, 3000));
    auto empty = makeFilter();

    const std::vector<String> states{
        serializeToString(*part1), serializeToString(*part2), serializeToString(*part3), serializeToString(*empty)};

    std::vector<size_t> order{0, 1, 2, 3};
    do
    {
        auto merged = deserializeFromString(states[order[0]]);
        for (size_t i = 1; i < order.size(); ++i)
            merged->mergeFrom(*deserializeFromString(states[order[i]]));
        EXPECT_EQ(serializeToString(*merged), reference_state);
    } while (std::next_permutation(order.begin(), order.end()));

    /// A union of empty partials rejects every key.
    auto all_empty = deserializeFromString(states[3]);
    all_empty->mergeFrom(*deserializeFromString(states[3]));
    finishInsert(*all_empty);
    EXPECT_EQ(probe(*all_empty, 0, 10), std::vector<bool>(10, false));
}

namespace
{

DataTypePtr stringType()
{
    return make_intrusive<DataTypeString>();
}

ColumnPtr makeStringColumn(size_t count, size_t value_bytes)
{
    auto column = ColumnString::create();
    for (size_t i = 0; i < count; ++i)
    {
        String value = "value_" + std::to_string(i);
        value.resize(value_bytes, 'x');
        column->insertData(value.data(), value.size());
    }
    return column;
}

ColumnPtr makeShortStringColumn(size_t from, size_t to)
{
    auto column = ColumnString::create();
    for (size_t i = from; i < to; ++i)
    {
        const String value = std::to_string(i);
        column->insertData(value.data(), value.size());
    }
    return column;
}

}

TEST(RuntimeFilterSerialization, LongTypeNameFitsTheExactStateBound)
{
    /// The `Native` block carries the element type name verbatim, and an `Enum` name can exceed
    /// any fixed framing slack on its own; the receive bound must budget for it, or a compliant
    /// tiny exact state would be rejected. The byte budget must fit the 16-bit set's fixed hash
    /// table, so the state stays in the exact phase.
    DataTypeEnum16::Values values;
    values.reserve(30000);
    for (Int16 i = 0; i < 30000; ++i)
        values.emplace_back("value_padded_to_a_long_name_xxxxxxxxxxxxxxxxxxxx_" + std::to_string(i), i);
    const auto enum_type = make_intrusive<DataTypeEnum16>(std::move(values));

    const UInt64 bytes_limit = 1 << 20;
    ASSERT_GT(enum_type->getName().size(), bytes_limit + 64 * 1024);

    AdaptiveSetRuntimeFilter filter(
        enum_type, makeGeometry(bytes_limit),
        /*distinct_keys_hint_=*/std::nullopt,
        /*distinct_keys_hint_matches_filter_key_=*/false);
    filter.boundExactSetByKeyBytes();
    auto column = enum_type->createColumn();
    for (Int16 i = 0; i < 10; ++i)
        column->insert(i);
    filter.insert(std::move(column));

    const String state = serializeToString(filter);
    EXPECT_FALSE(isBloomState(state));

    ReadBufferFromString in(state);
    EXPECT_NO_THROW(AdaptiveSetRuntimeFilter::deserialize(in, enum_type, makeGeometry(bytes_limit), DistributedExecutionFormatsVersion{}.nativeRevision()));
}

TEST(RuntimeFilterSerialization, OversizedExactStateRejected)
{
    /// The declared row count bounds nothing for variable-width keys. The receiver must reject a
    /// state whose serialized bytes exceed the exact budget (plus framing slack) before it decodes
    /// the column.
    auto relaxed_geometry = makeGeometry();
    relaxed_geometry.exact_bytes_limit = 1 << 20;

    AdaptiveSetRuntimeFilter big(
        stringType(), relaxed_geometry,
        /*distinct_keys_hint_=*/std::nullopt,
        /*distinct_keys_hint_matches_filter_key_=*/false);
    big.insert(makeStringColumn(10, 20 * 1024));
    const String state = serializeToString(big);
    EXPECT_FALSE(isBloomState(state));
    EXPECT_GT(state.size(), makeGeometry().exact_bytes_limit + 64 * 1024);

    /// A receiver whose plan carries the relaxed budget accepts the state.
    {
        ReadBufferFromString in(state);
        EXPECT_NO_THROW(AdaptiveSetRuntimeFilter::deserialize(in, stringType(), relaxed_geometry, DistributedExecutionFormatsVersion{}.nativeRevision()));
    }

    /// A receiver with the standard budget rejects it, rows notwithstanding.
    {
        ReadBufferFromString in(state);
        try
        {
            AdaptiveSetRuntimeFilter::deserialize(in, stringType(), makeGeometry(), DistributedExecutionFormatsVersion{}.nativeRevision());
            FAIL() << "expected an exception";
        }
        catch (const Exception & e)
        {
            EXPECT_TRUE(e.message().contains("exceeds the limit")) << e.message();
        }
    }
}

TEST(RuntimeFilterSerialization, TransportedPartialOfUInt16KeysSwitchesToBloomFilter)
{
    /// A local filter would switch to a dense bitset, which the serialized state cannot carry.
    const auto type = make_intrusive<DataTypeUInt16>();
    AdaptiveSetRuntimeFilter filter(type, makeGeometry(), /*distinct_keys_hint_=*/std::nullopt, /*distinct_keys_hint_matches_filter_key_=*/false);
    filter.boundExactSetByKeyBytes();
    auto keys = ColumnUInt16::create();
    for (UInt16 key = 0; key < 2 * EXACT_VALUES_LIMIT; ++key)
        keys->insertValue(key);
    filter.insert(std::move(keys));

    const String state = serializeToString(filter);
    ReadBufferFromString in(state);
    auto received = AdaptiveSetRuntimeFilter::deserialize(in, type, makeGeometry(), DistributedExecutionFormatsVersion{}.nativeRevision());
    finishInsert(received);
    auto probe = ColumnUInt16::create();
    probe->insertValue(1);
    probe->insertValue(static_cast<UInt16>(2 * EXACT_VALUES_LIMIT - 1));
    std::optional<size_t> rows_passed;
    EXPECT_EQ(maskToVector(received.find(ColumnWithTypeAndName(std::move(probe), type, "k"), rows_passed), 2), (std::vector<bool>{true, true}));
}

TEST(RuntimeFilterSerialization, OnlyATransportedPartialBoundsTheKeyBytes)
{
    /// 2000 `UInt64` keys are 16000 bytes, but their hash table buffer is larger than 20000 bytes.
    auto geometry = makeGeometry();
    geometry.exact_bytes_limit = 20000;
    geometry.exact_values_limit = 100000;
    const auto make = [&](bool transported)
    {
        AdaptiveSetRuntimeFilter filter(
            make_intrusive<DataTypeUInt64>(), geometry,
            /*distinct_keys_hint_=*/std::nullopt,
            /*distinct_keys_hint_matches_filter_key_=*/false);
        if (transported)
            filter.boundExactSetByKeyBytes();
        filter.insert(makeColumn(0, 2000));
        return serializeToString(filter);
    };
    /// A local filter keeps the buffer bound, so it changes to a bloom filter.
    EXPECT_TRUE(isBloomState(make(/*transported=*/false)));
    EXPECT_FALSE(isBloomState(make(/*transported=*/true)));
}

TEST(RuntimeFilterSerialization, ShortStringKeysStayExactUpToTheRaisedRowBound)
{
    /// 20000 distinct short `String` keys, row bound raised to the estimate, byte budget at the
    /// settings floor. Actual key bytes fit, so the state stays exact through serialize,
    /// deserialize, and merge. Only the row and key-byte caps bound the exact phase; the hash
    /// table buffer is not a cap (for short keys it is many times the key-byte size).
    auto geometry = makeGeometry(/*bloom_bytes=*/512 * 1024);
    geometry.exact_values_limit = 20000;

    const auto probe_strings = [&](const AdaptiveSetRuntimeFilter & filter, size_t from, size_t to)
    {
        std::optional<size_t> rows_passed;
        return maskToVector(filter.find({makeShortStringColumn(from, to), stringType(), "probe"}, rows_passed), to - from);
    };

    AdaptiveSetRuntimeFilter part1(
        stringType(), geometry,
        /*distinct_keys_hint_=*/std::nullopt,
        /*distinct_keys_hint_matches_filter_key_=*/false);
    part1.boundExactSetByKeyBytes();
    part1.insert(makeShortStringColumn(0, 10000));
    AdaptiveSetRuntimeFilter part2(
        stringType(), geometry,
        /*distinct_keys_hint_=*/std::nullopt,
        /*distinct_keys_hint_matches_filter_key_=*/false);
    part2.boundExactSetByKeyBytes();
    part2.insert(makeShortStringColumn(10000, 20000));

    const String state1 = serializeToString(part1);
    const String state2 = serializeToString(part2);
    EXPECT_FALSE(isBloomState(state1));
    EXPECT_FALSE(isBloomState(state2));

    ReadBufferFromString in1(state1);
    auto merged = AdaptiveSetRuntimeFilter::deserialize(in1, stringType(), geometry, DistributedExecutionFormatsVersion{}.nativeRevision());
    ReadBufferFromString in2(state2);
    merged.mergeFrom(AdaptiveSetRuntimeFilter::deserialize(in2, stringType(), geometry, DistributedExecutionFormatsVersion{}.nativeRevision()));

    /// The complete 20000-key union still fits both caps, so it forwards exact as well.
    EXPECT_FALSE(isBloomState(serializeToString(merged)));

    finishInsert(merged, geometry);
    EXPECT_EQ(probe_strings(merged, 0, 20000), std::vector<bool>(20000, true));
    EXPECT_EQ(probe_strings(merged, 20000, 20100), std::vector<bool>(100, false));
}

TEST(RuntimeFilterSerialization, LongStringKeysStillDegradeAtTheByteCap)
{
    /// The raised row bound must not weaken the byte cap: keys whose actual bytes blow
    /// `exact_bytes_limit` degrade to the settings-sized bloom filter at build time, so a
    /// degraded partial never costs more on the wire than the settings geometry.
    auto geometry = makeGeometry(/*bloom_bytes=*/512 * 1024);
    geometry.exact_values_limit = 20000;

    AdaptiveSetRuntimeFilter filter(
        stringType(), geometry,
        /*distinct_keys_hint_=*/std::nullopt,
        /*distinct_keys_hint_matches_filter_key_=*/false);
    filter.boundExactSetByKeyBytes();
    filter.insert(makeStringColumn(20000, 200));

    const String state = serializeToString(filter);
    EXPECT_TRUE(isBloomState(state));
    /// Bloom parameters, seed, and words; framing is a few varints.
    EXPECT_LE(state.size(), geometry.bloom_filter_bytes + 64);
}

TEST(RuntimeFilterSerialization, DegradedBloomIsSizedByGeometryNotTheExactByteBound)
{
    /// A transported plan may raise the exact-phase byte budget above the settings geometry, because
    /// the estimate-raised row bound needs room for the keys. The bloom filter that the exact phase
    /// degrades to must not follow it: it stays at `bloom_filter_bytes`, the width every node that
    /// merges a partial of this exchange allocates. Blooms of different widths cannot be merged.
    const auto type = make_intrusive<DataTypeUInt64>();
    auto geometry = makeGeometry();
    geometry.exact_bytes_limit = 64 * BLOOM_BYTES;
    geometry.exact_values_limit = 4;

    AdaptiveSetRuntimeFilter filter(
        type, geometry,
        /*distinct_keys_hint_=*/std::nullopt,
        /*distinct_keys_hint_matches_filter_key_=*/false);
    filter.boundExactSetByKeyBytes();
    /// Overflows the row bound while the raised byte budget is nowhere near exhausted.
    filter.insert(makeColumn(0, 100));

    const String state = serializeToString(filter);
    ASSERT_TRUE(isBloomState(state));

    /// `deserialize` accepts a bloom state only if the width it declares is exactly
    /// `geometry.bloom_filter_bytes`, so a successful round trip pins the allocation.
    ReadBufferFromString in(state);
    EXPECT_NO_THROW(AdaptiveSetRuntimeFilter::deserialize(in, type, geometry, DistributedExecutionFormatsVersion{}.nativeRevision()));

    /// Had the bloom been sized from the exact byte bound, this is the geometry that would take it.
    auto sized_from_exact_bound = geometry;
    sized_from_exact_bound.bloom_filter_bytes = geometry.exact_bytes_limit;
    ReadBufferFromString sized_from_exact_bound_in(state);
    EXPECT_THROW(AdaptiveSetRuntimeFilter::deserialize(sized_from_exact_bound_in, type, sized_from_exact_bound, DistributedExecutionFormatsVersion{}.nativeRevision()), Exception);
}

namespace
{

/// Rows of (value, is NULL). Value 0 is the default of the nested type, any other value is a key.
ColumnPtr makeNullableColumn(const DataTypePtr & nested_type, const std::vector<std::pair<UInt64, bool>> & rows)
{
    auto nested = nested_type->createColumn();
    auto null_map = ColumnUInt8::create();
    for (const auto & [value, is_null] : rows)
    {
        if (value == 0)
            nested->insertDefault();
        else if (isString(nested_type))
            nested->insert(Field(std::to_string(value)));
        else
            nested->insert(Field(value));
        null_map->insertValue(is_null);
    }
    return ColumnNullable::create(std::move(nested), std::move(null_map));
}

/// Rows of a `LowCardinality(Nullable(...))` column, `std::nullopt` is a NULL.
ColumnPtr makeLowCardinalityNullableColumn(const DataTypePtr & type, const std::vector<std::optional<String>> & rows)
{
    auto column = type->createColumn();
    for (const auto & value : rows)
        column->insert(value ? Field(*value) : Field());
    return column;
}

}

TEST(RuntimeFilterSerialization, TransportedPartialsOfNullableKeysSkipNulls)
{
    for (const auto & nested_type : DataTypes{make_intrusive<DataTypeUInt64>(), stringType()})
    {
        const auto type = makeNullable(nested_type);
        const auto make_partial = [&](UInt64 from, UInt64 to)
        {
            /// The NULL rows hold the default nested value, which is not a key.
            std::vector<std::pair<UInt64, bool>> rows{{0, true}, {0, true}};
            for (UInt64 value = from; value < to; ++value)
                rows.emplace_back(value, false);
            AdaptiveSetRuntimeFilter filter(type, makeGeometry(), /*distinct_keys_hint_=*/std::nullopt, /*distinct_keys_hint_matches_filter_key_=*/false);
            filter.boundExactSetByKeyBytes();
            filter.insert(makeNullableColumn(nested_type, rows));
            return serializeToString(filter);
        };
        const String bloom_state = make_partial(1, 1001);
        const String exact_state = make_partial(5001, 5011);
        ASSERT_TRUE(isBloomState(bloom_state)) << type->getName();
        ASSERT_FALSE(isBloomState(exact_state)) << type->getName();

        for (const auto & [first, second] : {std::pair{bloom_state, exact_state}, std::pair{exact_state, bloom_state}})
        {
            ReadBufferFromString first_in(first);
            auto merged = AdaptiveSetRuntimeFilter::deserialize(first_in, type, makeGeometry(), DistributedExecutionFormatsVersion{}.nativeRevision());
            ReadBufferFromString second_in(second);
            merged.mergeFrom(AdaptiveSetRuntimeFilter::deserialize(second_in, type, makeGeometry(), DistributedExecutionFormatsVersion{}.nativeRevision()));
            finishInsert(merged);

            /// A key of each partial, a NULL whose nested value is a key, and the default nested value.
            const auto probe_column = makeNullableColumn(nested_type, {{10, false}, {5005, false}, {10, true}, {0, false}});
            std::optional<size_t> rows_passed;
            const auto mask = merged.find({probe_column, type, "probe"}, rows_passed);
            EXPECT_EQ(maskToVector(mask, 4), (std::vector<bool>{true, true, false, false})) << type->getName();
            EXPECT_EQ(rows_passed.value_or(0), 2u) << type->getName();
        }
    }
}

TEST(RuntimeFilterSerialization, TransportedPartialsOfLowCardinalityNullableKeysSkipNulls)
{
    const auto type = make_intrusive<DataTypeLowCardinality>(makeNullable(stringType()));
    const auto make_partial = [&](UInt64 from, UInt64 to)
    {
        std::vector<std::optional<String>> rows{std::nullopt, std::nullopt};
        for (UInt64 value = from; value < to; ++value)
            rows.emplace_back(std::to_string(value));
        AdaptiveSetRuntimeFilter filter(type, makeGeometry(), /*distinct_keys_hint_=*/std::nullopt, /*distinct_keys_hint_matches_filter_key_=*/false);
        filter.boundExactSetByKeyBytes();
        filter.insert(makeLowCardinalityNullableColumn(type, rows));
        return serializeToString(filter);
    };
    const String bloom_state = make_partial(1, 1001);
    const String exact_state = make_partial(5001, 5011);
    ASSERT_TRUE(isBloomState(bloom_state));
    ASSERT_FALSE(isBloomState(exact_state));

    for (const auto & [first, second] : {std::pair{bloom_state, exact_state}, std::pair{exact_state, bloom_state}})
    {
        ReadBufferFromString first_in(first);
        auto merged = AdaptiveSetRuntimeFilter::deserialize(first_in, type, makeGeometry(), DistributedExecutionFormatsVersion{}.nativeRevision());
        ReadBufferFromString second_in(second);
        merged.mergeFrom(AdaptiveSetRuntimeFilter::deserialize(second_in, type, makeGeometry(), DistributedExecutionFormatsVersion{}.nativeRevision()));
        finishInsert(merged);

        /// A key of each partial, a NULL, and the default nested value.
        const auto probe_column = makeLowCardinalityNullableColumn(type, {"10", "5005", std::nullopt, ""});
        std::optional<size_t> rows_passed;
        const auto mask = merged.find({probe_column, type, "probe"}, rows_passed);
        EXPECT_EQ(maskToVector(mask, 4), (std::vector<bool>{true, true, false, false}));
        EXPECT_EQ(rows_passed.value_or(0), 2u);
    }
}

namespace
{

SharedHeader serializationHeader()
{
    auto type = make_intrusive<DataTypeUInt64>();
    return std::make_shared<const Block>(Block{ColumnWithTypeAndName(ColumnUInt64::create(), type, "x")});
}

BuildRuntimeFilterStep
makeBuildStep(bool with_topology, const String & filter_key = "rendezvous-key", const RuntimeFilterGeometry & geometry = makeGeometry())
{
    auto header = serializationHeader();
    BuildRuntimeFilterStep step(
        header,
        "x",
        make_intrusive<DataTypeUInt64>(),
        "f",
        filter_key,
        RuntimeFilterBuildOptions{
            .geometry = geometry,
            .polarity = RuntimeFilterPolarity::Contains,
            .track_key_range = false,
            .distinct_keys_hint = std::nullopt,
            .distinct_keys_hint_matches_filter_key = false});
    if (with_topology)
        step.setTreeExchange("exchange_7", {"0", "1", "2", "3"}, /*fan_in_=*/2);
    return step;
}

/// The step version a stream at `plan_version` carries for `BuildRuntimeFilter`, chosen by the
/// registry the way `QueryPlan::serialize` chooses it.
UInt64 buildStepVersionToWrite(UInt64 plan_version)
{
    QueryPlanStepRegistry registry;
    registerBuildRuntimeFilterStep(registry);
    return registry.versionToWrite("BuildRuntimeFilter", plan_version);
}

/// Writes the step's settings into `settings` and returns the serialized step body.
String serializeBuildStep(
    const BuildRuntimeFilterStep & step, UInt64 version, QueryPlanSerializationSettings & settings, bool for_cache_key = false)
{
    step.serializeSettings(settings, version);

    WriteBufferFromOwnString out;
    SerializedSetsRegistry serialize_registry;
    serialize_registry.for_cache_key = for_cache_key;
    IQueryPlanStep::Serialization serialization(
        out, serialize_registry, QueryPlanSerializationVersion(version), buildStepVersionToWrite(version), for_cache_key);
    step.serialize(serialization);
    return out.str();
}

}

TEST(RuntimeFilterSerialization, BuildStepCacheKeyOmitsRendezvousKey)
{
    auto first = makeBuildStep(/*with_topology=*/true, "key-1");
    auto second = makeBuildStep(/*with_topology=*/true, "key-2");

    QueryPlanSerializationSettings settings;
    EXPECT_NE(
        serializeBuildStep(first, DBMS_QUERY_PLAN_SERIALIZATION_VERSION, settings),
        serializeBuildStep(second, DBMS_QUERY_PLAN_SERIALIZATION_VERSION, settings));
    EXPECT_EQ(
        serializeBuildStep(first, DBMS_QUERY_PLAN_SERIALIZATION_VERSION, settings, /*for_cache_key=*/true),
        serializeBuildStep(second, DBMS_QUERY_PLAN_SERIALIZATION_VERSION, settings, /*for_cache_key=*/true));
}

namespace
{

std::unique_ptr<AdaptiveSetRuntimeFilter> makeSplitBlockFilter(UInt64 bloom_bytes)
{
    auto filter = std::make_unique<AdaptiveSetRuntimeFilter>(
        make_intrusive<DataTypeUInt64>(),
        makeGeometry(bloom_bytes),
        /*distinct_keys_hint_=*/std::nullopt,
        /*distinct_keys_hint_matches_filter_key_=*/false);
    filter->boundExactSetByKeyBytes(ApproximateSetRuntimeFilter::Layout::SplitBlock);
    return filter;
}

UInt64 stateVersion(const String & state)
{
    ReadBufferFromString in(state);
    UInt64 version = 0;
    readVarUInt(version, in);
    return version;
}

void expectIncorrectData(const String & state, UInt64 bloom_bytes)
{
    try
    {
        deserializeFromString(state, bloom_bytes);
        FAIL() << "expected an exception";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA) << e.message();
    }
}

String toHex(const String & data)
{
    static constexpr char digits[] = "0123456789abcdef";
    String hex;
    for (const unsigned char c : data)
    {
        hex += digits[c >> 4];
        hex += digits[c & 15];
    }
    return hex;
}

bool carriesSplitBlockSetting(const BuildRuntimeFilterStep & step, UInt64 version)
{
    QueryPlanSerializationSettings settings;
    step.serializeSettings(settings, version);
    WriteBufferFromOwnString out;
    settings.write(out);
    return out.str().contains("join_runtime_bloom_filter_split_block");
}

QueryPlanStepPtr roundTripBuildStep(const BuildRuntimeFilterStep & step, UInt64 version)
{
    QueryPlanSerializationSettings settings;
    const String payload = serializeBuildStep(step, version, settings);

    ReadBufferFromString in(payload);
    DeserializedSetsRegistry registry;
    IQueryPlanStep::Deserialization deserialization(
        in,
        registry,
        getContext().context,
        step.getInputHeaders(),
        step.getOutputHeader(),
        settings,
        QueryPlanSerializationVersion(version),
        buildStepVersionToWrite(version));
    auto restored = BuildRuntimeFilterStep::deserialize(deserialization);
    EXPECT_TRUE(in.eof());
    return restored;
}

/// The parameters of one build task: `BuildRuntimeFilterStep` reads only its `bucket_id`.
class BucketParameter : public IParameterLookup
{
public:
    explicit BucketParameter(String bucket_)
        : bucket(std::move(bucket_))
    {
    }
    [[nodiscard]] Field getParameter(const String &) const override { return Field(bucket); }

private:
    const String bucket;
};

/// Keeps every state a build task sends.
class CollectingStatesSink : public ISink
{
public:
    CollectingStatesSink(SharedHeader header, std::shared_ptr<std::vector<String>> states_)
        : ISink(std::move(header))
        , states(std::move(states_))
    {
    }

    String getName() const override { return "CollectingStatesSink"; }

protected:
    void consume(Chunk chunk) override
    {
        const auto & column = assert_cast<const ColumnString &>(*chunk.getColumns().front());
        for (size_t i = 0; i < column.size(); ++i)
            states->emplace_back(column.getDataAt(i));
    }

private:
    std::shared_ptr<std::vector<String>> states;
};

struct CollectingExchangeLookup : IExchangeLookup
{
    explicit CollectingExchangeLookup(std::shared_ptr<std::vector<String>> states_)
        : states(std::move(states_))
    {
    }

    std::shared_ptr<ISink> createSink(SharedHeader input_header, const ExchangeStreamId &, bool) override
    {
        return std::make_shared<CollectingStatesSink>(std::move(input_header), states);
    }

    std::shared_ptr<ISource> createSource(SharedHeader, const ExchangeStreamId &, bool, bool) override
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A build task receives no exchange streams");
    }

    std::shared_ptr<std::vector<String>> states;
};

}

TEST(RuntimeFilterSerialization, SplitBlockStateRoundTrip)
{
    /// 4040 bytes are not whole 32-byte blocks: the split block layout takes 4032 of them, the classic one 4040.
    auto filter = makeSplitBlockFilter(4040);
    filter->insert(makeColumn(0, 1000));
    const String state = serializeToString(*filter);
    EXPECT_EQ(stateVersion(state), 2u);
    EXPECT_TRUE(isBloomState(state));

    auto received = deserializeFromString(state, 4040);
    EXPECT_EQ(received->describe().kind, RuntimeFilterKind::BloomFilter);
    EXPECT_EQ(received->describe().bytes, 4032u);
    finishInsert(*received, makeGeometry(4040));
    EXPECT_EQ(probe(*received, 0, 1000), std::vector<bool>(1000, true));
}

TEST(RuntimeFilterSerialization, SplitBlockStateIsValidated)
{
    auto filter = makeSplitBlockFilter(4040);
    filter->insert(makeColumn(0, 1000));
    const String state = serializeToString(*filter);
    EXPECT_NO_THROW(deserializeFromString(state, 4040));

    /// Every receiver of one exchange allocates the blocks of the plan's geometry.
    expectIncorrectData(state, 8000);
    EXPECT_THROW(deserializeFromString(state.substr(0, state.size() - 1), 4040), Exception);
    EXPECT_THROW(deserializeFromString(state + "x", 4040), Exception);

    /// Version, no key range, the bloom phase and the size in bytes, then the seed.
    WriteBufferFromOwnString prefix;
    writeVarUInt(2, prefix);
    writeBinary(UInt8(0), prefix);
    writeBinary(UInt8(1), prefix);
    writeVarUInt(4032, prefix);
    ASSERT_TRUE(state.starts_with(prefix.str()));
    ASSERT_EQ(state[prefix.str().size()], 42);
    String other_seed = state;
    other_seed[prefix.str().size()] = 43;
    expectIncorrectData(other_seed, 4040);
}

TEST(RuntimeFilterSerialization, ExactStatesOfTheSplitBlockLayoutSwitchToIt)
{
    /// A merge task's union of exact states can overflow: it switches to the layout the states name.
    auto part1 = makeSplitBlockFilter(4040);
    part1->insert(makeColumn(0, 40));
    auto part2 = makeSplitBlockFilter(4040);
    part2->insert(makeColumn(40, 80));
    const String state1 = serializeToString(*part1);
    const String state2 = serializeToString(*part2);
    EXPECT_EQ(stateVersion(state1), 2u);
    EXPECT_FALSE(isBloomState(state1));

    auto merged = deserializeFromString(state1, 4040);
    merged->mergeFrom(*deserializeFromString(state2, 4040));
    EXPECT_EQ(merged->describe().kind, RuntimeFilterKind::BloomFilter);
    EXPECT_EQ(merged->describe().bytes, 4032u);
    const String merged_state = serializeToString(*merged);
    EXPECT_EQ(stateVersion(merged_state), 2u);
    EXPECT_TRUE(isBloomState(merged_state));

    auto bloom = makeSplitBlockFilter(4040);
    bloom->insert(makeColumn(100, 300));
    auto exact_and_bloom = deserializeFromString(state1, 4040);
    exact_and_bloom->mergeFrom(*deserializeFromString(serializeToString(*bloom), 4040));
    finishInsert(*exact_and_bloom, makeGeometry(4040));
    EXPECT_EQ(probe(*exact_and_bloom, 0, 40), std::vector<bool>(40, true));
    EXPECT_EQ(probe(*exact_and_bloom, 100, 300), std::vector<bool>(200, true));
}

TEST(RuntimeFilterSerialization, StateBytesArePinned)
{
    /// Servers of one version, x86 and aarch64 alike, must set the same bits: the receivers merge and probe them.
    if constexpr (std::endian::native != std::endian::little)
        GTEST_SKIP() << "The words of the state are pinned in little-endian order";

    const auto state_of = [](const DataTypePtr & type, std::optional<ApproximateSetRuntimeFilter::Layout> layout, ColumnPtr keys)
    {
        AdaptiveSetRuntimeFilter filter(
            type, makeGeometry(64),
            /*distinct_keys_hint_=*/std::nullopt,
            /*distinct_keys_hint_matches_filter_key_=*/false);
        if (layout)
            filter.boundExactSetByKeyBytes(*layout);
        else
            filter.boundExactSetByKeyBytes();
        filter.insert(std::move(keys));
        return toHex(serializeToString(filter));
    };

    const auto split_block = ApproximateSetRuntimeFilter::Layout::SplitBlock;
    EXPECT_EQ(state_of(make_intrusive<DataTypeUInt64>(), split_block, makeColumn(0, 100)), "020001402acbeff5fddf3d7b7dbffefefff7fcfdfdfbff3adfefffa7fdf757ff5ddff6d7bebfff7fbedf6fffdfaff7fcff7fddfe7befffef7de55f7bf2ffdffdfffbf2bdf7");
    EXPECT_EQ(state_of(stringType(), split_block, makeShortStringColumn(0, 100)), "020001402abff7fedefabff77fb5f7fdffffff3df5fbdf9e7ffff76b6bbf6cbffbfddef6df7fb9ef6abebfef6d8fdec77f7ef3d3d7dbad7b7dfdfd1efbfee7e3efbfd65f5e");
    /// The bytes of the classic state are those of master.
    EXPECT_EQ(
        state_of(make_intrusive<DataTypeUInt64>(), std::nullopt, makeColumn(0, 100)),
        "01000140032a0c37a03d67c07bc0817daef5bcfc6242c230d6313c12df69e09a2c1b21e0c863114846a6aa705b8f25a0ce0c4d328b304a332a60bcf8cca22d42fa90814bbdd4");
}

TEST(RuntimeFilterSerialization, BuildStepSendsTheSplitBlockLayoutAbovePlanVersion23)
{
    const auto sends_split_block = [](const BuildRuntimeFilterStep & step, UInt64 version)
    {
        auto restored = roundTripBuildStep(step, version);
        const auto * restored_step = typeid_cast<const BuildRuntimeFilterStep *>(restored.get());
        if (!restored_step)
        {
            ADD_FAILURE() << "expected a BuildRuntimeFilterStep";
            return false;
        }
        EXPECT_EQ(restored_step->hasFilterExchanges(), step.hasFilterExchanges());
        return restored_step->sendsSplitBlockBloomFilter();
    };

    const auto with_topology = makeBuildStep(/*with_topology=*/true);
    EXPECT_TRUE(carriesSplitBlockSetting(with_topology, DBMS_QUERY_PLAN_SERIALIZATION_VERSION));
    EXPECT_TRUE(sends_split_block(with_topology, DBMS_QUERY_PLAN_SERIALIZATION_VERSION));

    /// Release 26.12 shipped plan version 23 and does not know the name, so every partial of the exchange is classic.
    constexpr UInt64 pre_split_block_version = 23;
    EXPECT_FALSE(carriesSplitBlockSetting(with_topology, pre_split_block_version));
    EXPECT_FALSE(sends_split_block(with_topology, pre_split_block_version));

    EXPECT_FALSE(carriesSplitBlockSetting(makeBuildStep(/*with_topology=*/false), DBMS_QUERY_PLAN_SERIALIZATION_VERSION));

    auto classic = makeBuildStep(/*with_topology=*/false);
    classic.setTreeExchange("exchange_7", {"0", "1", "2", "3"}, /*fan_in_=*/2, /*split_block_bloom_filter_=*/false);
    EXPECT_FALSE(carriesSplitBlockSetting(classic, DBMS_QUERY_PLAN_SERIALIZATION_VERSION));
    EXPECT_FALSE(sends_split_block(classic, DBMS_QUERY_PLAN_SERIALIZATION_VERSION));
}

/// A build task of a plan from release 26.12 or older sends a state that the merge tasks of that release read: version 1.
TEST(RuntimeFilterSerialization, ABuildTaskSendsTheStateVersionOfItsPlanVersion)
{
    auto query_context = Context::createCopy(getContext().context);
    query_context->makeQueryContext();

    std::optional<ThreadStatus> thread_status;
    if (!CurrentThread::isInitialized())
        thread_status.emplace();
    auto thread_group = std::make_shared<ThreadGroup>(query_context, 0);
    ThreadGroupSwitcher thread_group_switcher(thread_group, ThreadName::UNKNOWN, /*allow_existing_group=*/true);

    /// Release 26.11 shipped plan version 21, and release 26.12 shipped 23.
    for (const auto & [version, expected_state_version] :
         {std::pair<UInt64, UInt64>{21, 1},
          std::pair<UInt64, UInt64>{23, 1},
          std::pair<UInt64, UInt64>{DBMS_QUERY_PLAN_SERIALIZATION_VERSION, 2}})
    {
        SCOPED_TRACE(version);
        /// Each case is a query of its own: the build task registers its filter in the query's lookup.
        query_context->setRuntimeFilterLookup(createRuntimeFilterLookup());

        auto restored = roundTripBuildStep(makeBuildStep(/*with_topology=*/true), version);
        auto * step = typeid_cast<BuildRuntimeFilterStep *>(restored.get());
        ASSERT_NE(step, nullptr);

        QueryPipelineBuilder builder;
        builder.init(Pipe(std::make_shared<SourceFromSingleChunk>(serializationHeader(), Chunk(Columns{makeColumn(0, 10)}, 10))));

        auto states = std::make_shared<std::vector<String>>();
        BuildQueryPipelineSettings settings(query_context);
        settings.parameter_lookup = std::make_shared<BucketParameter>("0");
        settings.exchange_lookup = std::make_shared<CollectingExchangeLookup>(states);
        step->transformPipeline(builder, settings);
        /// A `NullSink` would close the data stream at once, and the build task would send nothing.
        builder.setSinks([](const SharedHeader & header, QueryPipelineBuilder::StreamType) -> ProcessorPtr
                         { return std::make_shared<EmptySink>(header); });
        auto pipeline = QueryPipelineBuilder::getPipeline(std::move(builder));
        CompletedPipelineExecutor(pipeline).execute();

        ASSERT_EQ(states->size(), 1u);
        EXPECT_EQ(stateVersion(states->front()), expected_state_version);
    }
}
