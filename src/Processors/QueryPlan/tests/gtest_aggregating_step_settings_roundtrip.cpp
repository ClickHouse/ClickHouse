#include <gtest/gtest.h>

#include <Core/Block.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Aggregator.h>
#include <Interpreters/Context.h>
#include <Interpreters/SetSerialization.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Common/Exception.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>

namespace DB
{
namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsBool serialize_string_in_memory_with_zero_byte;
    extern const QueryPlanSerializationSettingsBool use_aggregation_memory_tracker;
}
namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
}
}

using namespace DB;

namespace
{

/// Drive the real production path: `serializeSettings` -> `write` -> a FRESH
/// settings object -> `read`, exactly as `QueryPlan::serialize` and
/// `QueryPlan::deserialize` do per step. Returns the value the executing node would see.
bool roundTripSerializeStringWithZeroByte(const IQueryPlanStep & step, UInt64 version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION)
{
    QueryPlanSerializationSettings written;
    step.serializeSettings(written, version);

    WriteBufferFromOwnString out;
    written.write(out);

    ReadBufferFromString in(out.str());
    QueryPlanSerializationSettings read;
    read.read(in);

    return read[QueryPlanSerializationSetting::serialize_string_in_memory_with_zero_byte];
}

/// Whether the name appears in the settings stream written by `QueryPlanSerializationSettings::write`.
bool wireCarriesSerializeStringWithZeroByte(const IQueryPlanStep & step, UInt64 version)
{
    QueryPlanSerializationSettings written;
    step.serializeSettings(written, version);

    WriteBufferFromOwnString out;
    written.write(out);

    return out.str().contains("serialize_string_in_memory_with_zero_byte");
}

SharedHeader makeHeader()
{
    auto type = std::make_shared<DataTypeUInt64>();
    return std::make_shared<const Block>(Block({ColumnWithTypeAndName(type->createColumn(), type, "k")}));
}

/// Two `String` keys: the aggregation takes a serialized method for them.
SharedHeader makeStringKeysHeader()
{
    auto type = std::make_shared<DataTypeString>();
    return std::make_shared<const Block>(
        Block({ColumnWithTypeAndName(type->createColumn(), type, "s1"), ColumnWithTypeAndName(type->createColumn(), type, "s2")}));
}

Aggregator::Params makeParams(const Names & keys = {"k"})
{
    /// Merge-only constructor.
    return Aggregator::Params(
        keys,
        AggregateDescriptions{},
        /*overflow_row=*/false,
        /*max_threads=*/1,
        /*max_block_size=*/65536,
        /*min_hit_rate_to_use_consecutive_keys_optimization=*/0.5f,
        /*enable_packed_string_keys=*/true,
        /*enable_fixed_and_packed_string_keys=*/true);
}

std::unique_ptr<AggregatingStep> makeAggregatingStepFromParams(Aggregator::Params params, SharedHeader header = makeHeader())
{
    return std::make_unique<AggregatingStep>(
        header,
        std::move(params),
        GroupingSetsParamsList{},
        /*final=*/true,
        /*max_block_size=*/65536,
        /*aggregation_in_order_max_block_bytes=*/0,
        /*merge_threads=*/1,
        /*temporary_data_merge_threads=*/1,
        /*storage_has_evenly_distributed_read=*/false,
        /*group_by_use_nulls=*/false,
        /*sort_description_for_merging=*/SortDescription{},
        /*group_by_sort_description=*/SortDescription{},
        /*should_produce_results_in_order_of_bucket_number=*/false,
        /*memory_bound_merging_of_aggregation_results_enabled=*/false,
        /*explicit_sorting_required_for_aggregation_in_order=*/false);
}

std::unique_ptr<AggregatingStep> makeAggregatingStep()
{
    return makeAggregatingStepFromParams(makeParams());
}

/// Serialize a step through the production path and return its byte stream.
String serializeStep(const IQueryPlanStep & step, UInt64 version, bool for_cache_key = false)
{
    WriteBufferFromOwnString out;
    SerializedSetsRegistry registry;
    IQueryPlanStep::Serialization ctx{out, registry};
    ctx.version = version;
    ctx.for_cache_key = for_cache_key;
    step.serialize(ctx);
    return out.str();
}

std::unique_ptr<MergingAggregatedStep> makeMergingAggregatedStep(const Names & keys = {"k"}, SharedHeader header = makeHeader())
{
    return std::make_unique<MergingAggregatedStep>(
        header,
        makeParams(keys),
        GroupingSetsParamsList{},
        /*final=*/true,
        /*memory_efficient_aggregation=*/false,
        /*memory_efficient_merge_threads=*/1,
        /*should_produce_results_in_order_of_bucket_number=*/false,
        /*max_block_size=*/65536,
        /*memory_bound_merging_max_block_bytes=*/0,
        /*memory_bound_merging_of_aggregation_results_enabled=*/false);
}

/// `serialize` packs `params.overflow_row` as flag bit 2 and a non-empty
/// `sort_description_for_merging` as bit 32, so this spans the four flag combinations.
std::unique_ptr<AggregatingStep> makeAggregatingStepWithOverflowRow(bool overflow_row, bool in_order)
{
    Aggregator::Params params(
        Names{"k"},
        AggregateDescriptions{},
        overflow_row,
        /*max_threads=*/1,
        /*max_block_size=*/65536,
        /*min_hit_rate_to_use_consecutive_keys_optimization=*/0.5f,
        /*enable_packed_string_keys=*/true,
        /*enable_fixed_and_packed_string_keys=*/true);

    SortDescription sort_description;
    if (in_order)
        sort_description.push_back(SortColumnDescription(std::string("k")));

    return std::make_unique<AggregatingStep>(
        makeHeader(),
        std::move(params),
        GroupingSetsParamsList{},
        /*final=*/true,
        /*max_block_size=*/65536,
        /*aggregation_in_order_max_block_bytes=*/0,
        /*merge_threads=*/1,
        /*temporary_data_merge_threads=*/1,
        /*storage_has_evenly_distributed_read=*/false,
        /*group_by_use_nulls=*/false,
        sort_description,
        sort_description,
        /*should_produce_results_in_order_of_bucket_number=*/false,
        /*memory_bound_merging_of_aggregation_results_enabled=*/false,
        /*explicit_sorting_required_for_aggregation_in_order=*/false);
}

/// Feeds a step's own bytes back through `AggregatingStep::deserialize` the way
/// `QueryPlan::deserialize` does. Returns the error code, or 0 when the stream is accepted.
int deserializeStepErrorCode(const String & bytes, UInt64 version)
{
    ReadBufferFromString in(bytes);
    DeserializedSetsRegistry registry;
    auto header = makeHeader();
    SharedHeaders input_headers{header};
    QueryPlanSerializationSettings settings;
    IQueryPlanStep::Deserialization ctx{
        in, registry, {}, getContext().context, input_headers, header, settings, 0, version, 0, false};
    try
    {
        AggregatingStep::deserialize(ctx);
        return 0;
    }
    catch (const Exception & e)
    {
        return e.code();
    }
}

}

/// The `String` values inside the keys are serialized in memory without a zero byte at the end, while a peer
/// that still has the `serialize_string_in_memory_with_zero_byte` setting takes the layout from the plan, whose
/// default for the name is `true`: the layout with the byte. So `false` must reach the wire for every peer
/// (https://github.com/ClickHouse/ClickHouse/issues/112079 is what happens to such a peer otherwise), and at
/// every version: `v25.8.12.129-lts` lacks the name while `v25.8.13.73-lts` has it, yet both advertise version 0.
TEST(AggregatingStepSettingsRoundTrip, StringKeysWithoutZeroByteReachTheWireAtEveryVersion)
{
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();

    for (UInt64 version : {UInt64{0}, UInt64{DBMS_QUERY_PLAN_SERIALIZATION_VERSION}})
    {
        EXPECT_TRUE(wireCarriesSerializeStringWithZeroByte(*makeAggregatingStep(), version)) << "version " << version;
        EXPECT_TRUE(wireCarriesSerializeStringWithZeroByte(*makeMergingAggregatedStep(), version)) << "version " << version;

        /// And survive the full write -> read round trip, not merely appear on the wire.
        EXPECT_FALSE(roundTripSerializeStringWithZeroByte(*makeAggregatingStep(), version)) << "version " << version;
        EXPECT_FALSE(roundTripSerializeStringWithZeroByte(*makeMergingAggregatedStep(), version)) << "version " << version;
    }
}

/// `use_aggregation_memory_tracker` must travel in the serialized plan: a deserialized `AggregatingStep` takes
/// every other aggregation setting from the plan, so reading this one from the receiver's session would drop
/// a `SETTINGS use_aggregation_memory_tracker = 0` of the initiator
/// (https://github.com/ClickHouse/ClickHouse/issues/123756).
namespace
{

QueryPlanSerializationSettings writeAndReadSettings(const IQueryPlanStep & step, UInt64 version)
{
    QueryPlanSerializationSettings written;
    step.serializeSettings(written, version);

    WriteBufferFromOwnString out;
    written.write(out);

    ReadBufferFromString in(out.str());
    QueryPlanSerializationSettings read;
    read.read(in);
    return read;
}

bool deserializedUseAggregationMemoryTracker(
    bool value, UInt64 version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION, bool receiver_session_value = true)
{
    auto params = makeParams();
    params.use_aggregation_memory_tracker = value;
    auto step = makeAggregatingStepFromParams(std::move(params));

    String bytes = serializeStep(*step, version);
    QueryPlanSerializationSettings settings = writeAndReadSettings(*step, version);

    auto receiver_context = Context::createCopy(getContext().context);
    receiver_context->setSetting("use_aggregation_memory_tracker", Field(receiver_session_value));

    ReadBufferFromString in(bytes);
    DeserializedSetsRegistry registry;
    auto header = makeHeader();
    SharedHeaders input_headers{header};
    IQueryPlanStep::Deserialization ctx{
        in, registry, {}, receiver_context, input_headers, header, settings, 0, version, 0, false};

    auto restored = AggregatingStep::deserialize(ctx);
    return typeid_cast<AggregatingStep &>(*restored).getParams().use_aggregation_memory_tracker;
}

}

TEST(AggregatingStepSettingsRoundTrip, UseAggregationMemoryTrackerSurvivesDeserialization)
{
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();

    /// The receiver's session keeps the default `true`, so `false` is the direction that diverges.
    EXPECT_FALSE(deserializedUseAggregationMemoryTracker(false));
    EXPECT_TRUE(deserializedUseAggregationMemoryTracker(true));
}

TEST(AggregatingStepSettingsRoundTrip, UseAggregationMemoryTrackerFromReceiverSessionForOlderStreams)
{
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();

    /// An older stream does not carry the name, so the receiver's session decides, not the default `true`.
    constexpr UInt64 older_version = DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_MEMORY_TRACKER - 1;
    EXPECT_FALSE(deserializedUseAggregationMemoryTracker(true, older_version, /*receiver_session_value=*/false));
    EXPECT_TRUE(deserializedUseAggregationMemoryTracker(false, older_version, /*receiver_session_value=*/true));

    /// A current stream carries the initiator's value, whatever the receiver's session says.
    EXPECT_FALSE(deserializedUseAggregationMemoryTracker(false, DBMS_QUERY_PLAN_SERIALIZATION_VERSION, /*receiver_session_value=*/true));
    EXPECT_TRUE(deserializedUseAggregationMemoryTracker(true, DBMS_QUERY_PLAN_SERIALIZATION_VERSION, /*receiver_session_value=*/false));
}

TEST(AggregatingStepSettingsRoundTrip, UseAggregationMemoryTrackerNotWrittenToOlderPeers)
{
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();

    auto params = makeParams();
    params.use_aggregation_memory_tracker = false;
    auto step = makeAggregatingStepFromParams(std::move(params));

    /// An older peer throws on a name it does not know, so the name must stay off the wire towards it.
    QueryPlanSerializationSettings written;
    step->serializeSettings(written, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_MEMORY_TRACKER - 1);
    WriteBufferFromOwnString out;
    written.write(out);
    EXPECT_FALSE(out.str().contains("use_aggregation_memory_tracker"));

    auto current_peer = writeAndReadSettings(*step, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_MEMORY_TRACKER);
    EXPECT_FALSE(current_peer[QueryPlanSerializationSetting::use_aggregation_memory_tracker]);
}

/// Version gates of the `only_merge` flag (bit 128 on `AggregatingStep`, introduced in
/// `DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ONLY_MERGE_AGGREGATION`): only a gtest can
/// drive a peer version below it. End-to-end round-trip coverage of the flag itself is carried
/// by the executed pushdown tests (every executed pushed query serializes and deserializes its
/// distributed fragments). The merge-only `Params` constructor used by `makeAggregatingStep`
/// sets `only_merge`, so every step above already carries the flag; `cloneWithKeys` below
/// produces the ordinary twin.

TEST(AggregatingStepOnlyMergeVersionGates, SerializationBelowMinVersionThrows)
{
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();

    auto step = makeAggregatingStep();
    try
    {
        serializeStep(*step, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ONLY_MERGE_AGGREGATION - 1);
        FAIL() << "expected SUPPORT_IS_DISABLED";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::SUPPORT_IS_DISABLED);
    }
}

TEST(AggregatingStepOnlyMergeVersionGates, Bit128InStreamBelowMinVersionThrows)
{
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();

    /// The exact bytes a current initiator emits, replayed as a stream one version older than
    /// the flag: the bit is garbage there and must be rejected, mirroring the serialize gate.
    auto step = makeAggregatingStep();
    String bytes = serializeStep(*step, DBMS_QUERY_PLAN_SERIALIZATION_VERSION);

    ReadBufferFromString in(bytes);
    DeserializedSetsRegistry registry;
    auto header = makeHeader();
    SharedHeaders input_headers{header};
    QueryPlanSerializationSettings settings;
    IQueryPlanStep::Deserialization ctx{
        in, registry, {}, getContext().context, input_headers, header, settings, 0,
        DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ONLY_MERGE_AGGREGATION - 1, 0, false};
    try
    {
        AggregatingStep::deserialize(ctx);
        FAIL() << "expected INCORRECT_DATA";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA);
    }
}

/// `only_merge` changes how the input columns are interpreted (state columns vs argument
/// columns), so two steps differing only in it must not share a stats/preallocation cache key.
TEST(AggregatingStepOnlyMergeVersionGates, CacheKeySerializationIsolatesOnlyMerge)
{
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();

    auto merge_only_params = makeParams();
    auto ordinary_params = merge_only_params.cloneWithKeys(merge_only_params.keys, /*only_merge_=*/false);
    auto merge_only = makeAggregatingStepFromParams(std::move(merge_only_params));
    auto ordinary = makeAggregatingStepFromParams(std::move(ordinary_params));

    EXPECT_NE(
        serializeStep(*ordinary, DBMS_QUERY_PLAN_SERIALIZATION_VERSION, /*for_cache_key=*/true),
        serializeStep(*merge_only, DBMS_QUERY_PLAN_SERIALIZATION_VERSION, /*for_cache_key=*/true));
}

/// A plan that aggregates in order and also needs the aggregation overflow row raises the
/// `TotalsHavingTransform` logical error on the node executing it. Planning refuses the pair, but a
/// plan arriving from a peer is not planned here, and only a gtest can present that stream: a
/// server that refuses to build the pair also never serializes it.

TEST(AggregatingStepOverflowRowInOrder, StreamWithBothIsRejected)
{
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();

    auto step = makeAggregatingStepWithOverflowRow(/*overflow_row=*/true, /*in_order=*/true);
    const String bytes = serializeStep(*step, DBMS_QUERY_PLAN_SERIALIZATION_VERSION);

    EXPECT_EQ(deserializeStepErrorCode(bytes, DBMS_QUERY_PLAN_SERIALIZATION_VERSION), ErrorCodes::INCORRECT_DATA);
}

/// The other three combinations, so that a guard keyed on either flag alone would fail here.
TEST(AggregatingStepOverflowRowInOrder, EitherFlagAloneIsAccepted)
{
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();

    for (auto [overflow_row, in_order] : {std::pair{true, false}, std::pair{false, true}, std::pair{false, false}})
    {
        auto step = makeAggregatingStepWithOverflowRow(overflow_row, in_order);
        const String bytes = serializeStep(*step, DBMS_QUERY_PLAN_SERIALIZATION_VERSION);

        EXPECT_EQ(deserializeStepErrorCode(bytes, DBMS_QUERY_PLAN_SERIALIZATION_VERSION), 0)
            << "overflow_row=" << overflow_row << " in_order=" << in_order;
    }
}

/// A plan whose `serialize_string_in_memory_with_zero_byte` is on comes from an initiator that serializes the
/// `String` values inside the keys with a zero byte at the end. This server cannot follow that layout, and the
/// hash of a serialized key numbers the two-level buckets. Only a gtest can present such a plan: this server
/// always writes `false`.
namespace
{

/// The settings of the plan of `step`, with the layout of the keys as an initiator with the setting `value` writes it.
QueryPlanSerializationSettings settingsOfInitiatorWithZeroByte(const IQueryPlanStep & step, bool value)
{
    QueryPlanSerializationSettings settings = writeAndReadSettings(step, DBMS_QUERY_PLAN_SERIALIZATION_VERSION);
    settings[QueryPlanSerializationSetting::serialize_string_in_memory_with_zero_byte] = value;
    return settings;
}

/// The two-level threshold of an `AggregatingStep` over `keys` after it is read from a plan of such an initiator.
size_t deserializedTwoLevelThreshold(const Names & keys, const SharedHeader & header, bool initiator_zero_byte)
{
    auto params = makeParams(keys);
    params.group_by_two_level_threshold = 100000;
    params.group_by_two_level_threshold_bytes = 100000;
    auto step = makeAggregatingStepFromParams(std::move(params), header);

    const String bytes = serializeStep(*step, DBMS_QUERY_PLAN_SERIALIZATION_VERSION);
    QueryPlanSerializationSettings settings = settingsOfInitiatorWithZeroByte(*step, initiator_zero_byte);

    ReadBufferFromString in(bytes);
    DeserializedSetsRegistry registry;
    SharedHeaders input_headers{header};
    IQueryPlanStep::Deserialization ctx{
        in, registry, {}, getContext().context, input_headers, header, settings, 0, DBMS_QUERY_PLAN_SERIALIZATION_VERSION, 0, false};

    auto restored = AggregatingStep::deserialize(ctx);
    const auto & restored_params = typeid_cast<AggregatingStep &>(*restored).getParams();
    EXPECT_EQ(restored_params.group_by_two_level_threshold, restored_params.group_by_two_level_threshold_bytes);
    return restored_params.group_by_two_level_threshold;
}

/// The error code of reading a `MergingAggregatedStep` over `keys` from a plan of such an initiator, or 0.
int deserializeMergingAggregatedErrorCode(const Names & keys, const SharedHeader & header, bool initiator_zero_byte)
{
    auto step = makeMergingAggregatedStep(keys, header);

    const String bytes = serializeStep(*step, DBMS_QUERY_PLAN_SERIALIZATION_VERSION);
    QueryPlanSerializationSettings settings = settingsOfInitiatorWithZeroByte(*step, initiator_zero_byte);

    ReadBufferFromString in(bytes);
    DeserializedSetsRegistry registry;
    SharedHeaders input_headers{header};
    IQueryPlanStep::Deserialization ctx{
        in, registry, {}, getContext().context, input_headers, header, settings, 0, DBMS_QUERY_PLAN_SERIALIZATION_VERSION, 0, false};
    try
    {
        MergingAggregatedStep::deserialize(ctx);
        return 0;
    }
    catch (const Exception & e)
    {
        return e.code();
    }
}

}

TEST(AggregatingStepStringKeysWithZeroByte, SerializedKeysStaySingleLevel)
{
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();

    /// The buckets of this server would differ from the buckets of the initiator, so it produces none.
    EXPECT_EQ(deserializedTwoLevelThreshold({"s1", "s2"}, makeStringKeysHeader(), /*initiator_zero_byte=*/true), 0);

    /// An initiator that turned the setting off has the layout of this server.
    EXPECT_EQ(deserializedTwoLevelThreshold({"s1", "s2"}, makeStringKeysHeader(), /*initiator_zero_byte=*/false), 100000);

    /// The key of the other methods is not serialized, so the setting of the initiator does not matter.
    EXPECT_EQ(deserializedTwoLevelThreshold({"k"}, makeHeader(), /*initiator_zero_byte=*/true), 100000);
}

TEST(MergingAggregatedStepStringKeysWithZeroByte, SerializedKeysAreRejected)
{
    tryRegisterFunctions();
    tryRegisterAggregateFunctions();

    /// The step cannot avoid the buckets of its input, which are numbered by the layout of the initiator.
    EXPECT_EQ(
        deserializeMergingAggregatedErrorCode({"s1", "s2"}, makeStringKeysHeader(), /*initiator_zero_byte=*/true),
        ErrorCodes::NOT_IMPLEMENTED);

    EXPECT_EQ(deserializeMergingAggregatedErrorCode({"s1", "s2"}, makeStringKeysHeader(), /*initiator_zero_byte=*/false), 0);
    EXPECT_EQ(deserializeMergingAggregatedErrorCode({"k"}, makeHeader(), /*initiator_zero_byte=*/true), 0);
}
