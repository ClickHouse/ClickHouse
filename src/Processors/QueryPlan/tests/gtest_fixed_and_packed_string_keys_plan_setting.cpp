#include <gtest/gtest.h>

#include <Core/Block.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/VarInt.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Aggregator.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/CubeStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/RollupStep.h>

using namespace DB;

namespace DB::QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsUInt64 group_by_two_level_threshold;
    extern const QueryPlanSerializationSettingsUInt64 group_by_two_level_threshold_bytes;
}

/// `enable_fixed_and_packed_string_keys_in_aggregation` defaults to `false` in `QueryPlanSerializationSettings`: the
/// serialized method, which an initiator that predates the setting uses for fixed-width keys and one `String` key. So
/// a peer below `DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_HASH_VERSION` must receive `true` whenever
/// an aggregation step can choose one of the `keys*_packed_string` methods. From that version `Aggregating` and
/// `MergingAggregated` carry the choice of the methods and the hash version in their bytes instead.
namespace
{

constexpr UInt64 current_version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION;
constexpr UInt64 pre_hash_version_version = DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_HASH_VERSION - 1;

constexpr std::string_view fixed_and_packed_setting = "enable_fixed_and_packed_string_keys_in_aggregation";
constexpr std::string_view nullable_setting = "enable_nullable_fixed_and_packed_string_keys_in_aggregation";

Aggregator::Params makeParams(const Names & keys, bool enable_fixed_and_packed_string_keys, size_t group_by_two_level_threshold = 100000)
{
    Aggregator::Params params(
        keys,
        AggregateDescriptions{},
        /*overflow_row=*/false,
        /*max_threads=*/1,
        /*max_block_size=*/65536,
        /*min_hit_rate_to_use_consecutive_keys_optimization=*/0.5f,
        /*enable_packed_string_keys=*/true,
        enable_fixed_and_packed_string_keys);
    params.group_by_two_level_threshold = group_by_two_level_threshold;
    return params;
}

/// Whether the name appears in the settings stream written by `QueryPlanSerializationSettings::write`.
bool wireCarriesSetting(const QueryPlanSerializationSettings & settings, std::string_view setting = fixed_and_packed_setting)
{
    WriteBufferFromOwnString out;
    settings.write(out);
    return out.str().contains(setting);
}

QueryPlanSerializationSettings aggregatingStepSettings(
    const Block & header,
    const Names & keys,
    bool enable_fixed_and_packed_string_keys,
    UInt64 version,
    size_t group_by_two_level_threshold = 100000,
    bool final = true)
{
    auto params = makeParams(keys, enable_fixed_and_packed_string_keys, group_by_two_level_threshold);
    params.group_by_two_level_threshold_bytes = 50000000;

    AggregatingStep step(
        std::make_shared<const Block>(header),
        params,
        GroupingSetsParamsList{},
        final,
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

    QueryPlanSerializationSettings settings;
    step.serializeSettings(settings, version);
    return settings;
}

bool aggregatingStepCarriesSetting(
    const Block & header,
    const Names & keys,
    bool enable_fixed_and_packed_string_keys,
    UInt64 version,
    size_t group_by_two_level_threshold = 100000,
    std::string_view setting = fixed_and_packed_setting)
{
    return wireCarriesSetting(
        aggregatingStepSettings(header, keys, enable_fixed_and_packed_string_keys, version, group_by_two_level_threshold), setting);
}

bool mergingAggregatedStepCarriesSetting(
    const Block & header,
    const Names & keys,
    bool enable_fixed_and_packed_string_keys,
    UInt64 version,
    std::string_view setting = fixed_and_packed_setting)
{
    MergingAggregatedStep step(
        std::make_shared<const Block>(header),
        /// The planner builds merge params with the short `Params` constructor, which leaves both two-level
        /// thresholds at `0`: they say nothing about the bucket layout of this step's input.
        makeParams(keys, enable_fixed_and_packed_string_keys, /*group_by_two_level_threshold=*/0),
        GroupingSetsParamsList{},
        /*final=*/true,
        /*memory_efficient_aggregation=*/false,
        /*memory_efficient_merge_threads=*/1,
        /*should_produce_results_in_order_of_bucket_number=*/false,
        /*max_block_size=*/65536,
        /*memory_bound_merging_max_block_bytes=*/0,
        /*memory_bound_merging_of_aggregation_results_enabled=*/false);

    QueryPlanSerializationSettings settings;
    step.serializeSettings(settings, version);
    return wireCarriesSetting(settings, setting);
}

template <typename Step>
bool rollupLikeStepCarriesSetting(
    const Block & header,
    const Names & keys,
    bool enable_fixed_and_packed_string_keys,
    UInt64 version,
    std::string_view setting = fixed_and_packed_setting)
{
    Step step(
        std::make_shared<const Block>(header),
        makeParams(keys, enable_fixed_and_packed_string_keys, /*group_by_two_level_threshold=*/0),
        /*final=*/true,
        /*use_nulls=*/false);

    QueryPlanSerializationSettings settings;
    step.serializeSettings(settings, version);
    return wireCarriesSetting(settings, setting);
}

Block makeHeader(const std::vector<std::pair<String, DataTypePtr>> & columns)
{
    ColumnsWithTypeAndName result;
    for (const auto & [name, type] : columns)
        result.emplace_back(type->createColumn(), type, name);
    return Block(std::move(result));
}

DataTypePtr stringType()
{
    return DB::make_intrusive<DataTypeString>();
}

DataTypePtr uint64Type()
{
    return DB::make_intrusive<DataTypeUInt64>();
}

/// `UInt64` and `String`: the `keys64_packed_string` method.
Block numberAndString()
{
    return makeHeader({{"k", uint64Type()}, {"s", stringType()}});
}

/// `UInt32` and `Nullable(String)`: the `keys64_packed_string` method with a byte of null flags.
Block numberAndNullableString()
{
    return makeHeader({{"n", DB::make_intrusive<DataTypeUInt32>()}, {"s", makeNullable(stringType())}});
}

}

TEST(FixedAndPackedStringKeysPlanSetting, EmittedTowardsOldPeersWhenTheMethodCanBeChosen)
{
    const Block header = numberAndString();
    EXPECT_TRUE(aggregatingStepCarriesSetting(header, {"k", "s"}, true, pre_hash_version_version));
    EXPECT_TRUE(mergingAggregatedStepCarriesSetting(header, {"k", "s"}, true, pre_hash_version_version));

    /// Also with both two-level thresholds at `0`.
    EXPECT_TRUE(aggregatingStepCarriesSetting(header, {"k", "s"}, true, pre_hash_version_version, /*group_by_two_level_threshold=*/0));

    /// The `keys128_packed_string` method: 12 bytes of fixed-width values.
    const Block wider = makeHeader({{"k", uint64Type()}, {"n", DB::make_intrusive<DataTypeUInt32>()}, {"s", stringType()}});
    EXPECT_TRUE(aggregatingStepCarriesSetting(wider, {"k", "n", "s"}, true, pre_hash_version_version));

    /// The `keys32_packed_string` method: 4 bytes of fixed-width values.
    const Block narrower = makeHeader({{"n", DB::make_intrusive<DataTypeUInt32>()}, {"s", stringType()}});
    EXPECT_TRUE(aggregatingStepCarriesSetting(narrower, {"n", "s"}, true, pre_hash_version_version));
}

TEST(FixedAndPackedStringKeysPlanSetting, NotEmittedTowardsCurrentPeers)
{
    /// The bytes of the steps carry the choice.
    const Block header = numberAndString();
    EXPECT_FALSE(aggregatingStepCarriesSetting(header, {"k", "s"}, true, current_version));
    EXPECT_FALSE(mergingAggregatedStepCarriesSetting(header, {"k", "s"}, true, current_version));
}

TEST(FixedAndPackedStringKeysPlanSetting, NotEmittedWhenDisabled)
{
    /// The receiver's default is the serialized method already.
    const Block header = numberAndString();
    for (const UInt64 version : {current_version, pre_hash_version_version})
    {
        EXPECT_FALSE(aggregatingStepCarriesSetting(header, {"k", "s"}, false, version));
        EXPECT_FALSE(mergingAggregatedStepCarriesSetting(header, {"k", "s"}, false, version));
        EXPECT_FALSE(rollupLikeStepCarriesSetting<RollupStep>(header, {"k", "s"}, false, version));
        EXPECT_FALSE(rollupLikeStepCarriesSetting<CubeStep>(header, {"k", "s"}, false, version));
    }
}

TEST(FixedAndPackedStringKeysPlanSetting, NotEmittedWhenTheMethodIsUnreachable)
{
    const Block header = numberAndString();
    /// `count()`: no keys at all.
    EXPECT_FALSE(aggregatingStepCarriesSetting(header, {}, true, pre_hash_version_version));

    /// A lone `String` key, which has the packed method.
    const Block only_string = makeHeader({{"s", stringType()}});
    EXPECT_FALSE(aggregatingStepCarriesSetting(only_string, {"s"}, true, pre_hash_version_version));
    EXPECT_FALSE(mergingAggregatedStepCarriesSetting(only_string, {"s"}, true, pre_hash_version_version));
    EXPECT_FALSE(rollupLikeStepCarriesSetting<RollupStep>(only_string, {"s"}, true, current_version));
    EXPECT_FALSE(rollupLikeStepCarriesSetting<CubeStep>(only_string, {"s"}, true, current_version));
}

TEST(FixedAndPackedStringKeysPlanSetting, RollupAndCubeCarryTheValueTowardsPeersThatKnowIt)
{
    const Block header = numberAndString();
    EXPECT_TRUE(rollupLikeStepCarriesSetting<RollupStep>(header, {"k", "s"}, true, current_version));
    EXPECT_TRUE(rollupLikeStepCarriesSetting<CubeStep>(header, {"k", "s"}, true, current_version));
}

/// This server never writes `enable_nullable_fixed_and_packed_string_keys_in_aggregation`. It only reads it from a plan
/// without the hash version.
TEST(FixedAndPackedStringKeysPlanSetting, NullableKeysSettingNeverEmitted)
{
    const Block header = numberAndNullableString();
    for (const UInt64 version : {current_version, pre_hash_version_version})
    {
        EXPECT_FALSE(aggregatingStepCarriesSetting(header, {"n", "s"}, true, version, /*group_by_two_level_threshold=*/100000, nullable_setting));
        EXPECT_FALSE(mergingAggregatedStepCarriesSetting(header, {"n", "s"}, true, version, nullable_setting));
        EXPECT_FALSE(rollupLikeStepCarriesSetting<RollupStep>(header, {"n", "s"}, true, version, nullable_setting));
        EXPECT_FALSE(rollupLikeStepCarriesSetting<CubeStep>(header, {"n", "s"}, true, version, nullable_setting));
    }
}

/// A peer below the hash version numbers the buckets of nullable keys differently, so a partial aggregation towards it
/// produces single-level blocks.
TEST(AggregationHashVersion, PartialAggregationTowardsOldPeersIsSingleLevelForNullableKeys)
{
    auto thresholds = [](const QueryPlanSerializationSettings & settings)
    {
        return std::pair<UInt64, UInt64>(
            settings[QueryPlanSerializationSetting::group_by_two_level_threshold],
            settings[QueryPlanSerializationSetting::group_by_two_level_threshold_bytes]);
    };
    const std::pair<UInt64, UInt64> zero{0, 0};
    const std::pair<UInt64, UInt64> kept{100000, 50000000};

    const Block nullable = numberAndNullableString();
    EXPECT_EQ(thresholds(aggregatingStepSettings(nullable, {"n", "s"}, true, pre_hash_version_version, 100000, /*final=*/false)), zero);
    /// The same version on both sides.
    EXPECT_EQ(thresholds(aggregatingStepSettings(nullable, {"n", "s"}, true, current_version, 100000, /*final=*/false)), kept);
    /// A final aggregation gives no buckets to another process.
    EXPECT_EQ(thresholds(aggregatingStepSettings(nullable, {"n", "s"}, true, pre_hash_version_version, 100000, /*final=*/true)), kept);
    /// The method is off: both sides use the serialized method.
    EXPECT_EQ(thresholds(aggregatingStepSettings(nullable, {"n", "s"}, false, pre_hash_version_version, 100000, /*final=*/false)), kept);
    /// No nullable key: hash version 0 numbers the buckets in the same way.
    EXPECT_EQ(thresholds(aggregatingStepSettings(numberAndString(), {"k", "s"}, true, pre_hash_version_version, 100000, /*final=*/false)), kept);
}

TEST(AggregationHashVersion, RoundTrip)
{
    for (const auto hash_version : {AggregationHashVersion::Initial, AggregationHashVersion::Latest})
    {
        for (const bool packed : {false, true})
        {
            for (const bool fixed_and_packed : {false, true})
            {
                const AggregationMethods written{
                    .hash_version = hash_version,
                    .enable_packed_string_keys = packed,
                    .enable_fixed_and_packed_string_keys = fixed_and_packed,
                };

                WriteBufferFromOwnString out;
                serializeAggregationMethods(written, out);
                ReadBufferFromString in(out.str());
                const auto read = deserializeAggregationMethods(in);
                EXPECT_EQ(read.hash_version, hash_version);
                EXPECT_EQ(read.enable_packed_string_keys, packed);
                EXPECT_EQ(read.enable_fixed_and_packed_string_keys, fixed_and_packed);
                EXPECT_TRUE(in.eof());
            }
        }
    }
}

TEST(AggregationHashVersion, UnknownVersionAndBitsAreRejected)
{
    {
        WriteBufferFromOwnString out;
        writeVarUInt(static_cast<UInt64>(AggregationHashVersion::Latest) + 1, out);
        writeIntBinary(UInt8(3), out);
        ReadBufferFromString in(out.str());
        EXPECT_ANY_THROW(deserializeAggregationMethods(in));
    }
    {
        WriteBufferFromOwnString out;
        writeVarUInt(static_cast<UInt64>(AggregationHashVersion::Latest), out);
        writeIntBinary(UInt8(4), out);
        ReadBufferFromString in(out.str());
        EXPECT_ANY_THROW(deserializeAggregationMethods(in));
    }
}
