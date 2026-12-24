#include <gtest/gtest.h>

#include <Core/Block.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Aggregator.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/CubeStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/RollupStep.h>

using namespace DB;

/// `enable_fixed_and_packed_string_keys_in_aggregation` defaults to `false` in
/// `QueryPlanSerializationSettings`: the serialized method, which an initiator that predates the setting
/// uses for fixed-width keys and one `String` key. So a peer that knows the name must receive `true`
/// whenever an aggregation step can choose one of the `keys*_packed_string` methods. Otherwise it would
/// aggregate with the serialized method and split keys over different two-level buckets.
namespace
{

constexpr UInt64 current_version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION;
constexpr UInt64 pre_nullable_setting_version
    = DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_NULLABLE_FIXED_AND_PACKED_STRING_KEYS_SETTING - 1;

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

bool aggregatingStepCarriesSetting(
    const Block & header,
    const Names & keys,
    bool enable_fixed_and_packed_string_keys,
    UInt64 version,
    size_t group_by_two_level_threshold = 100000,
    std::string_view setting = fixed_and_packed_setting,
    bool enable_nullable_fixed_and_packed_string_keys = true)
{
    auto params = makeParams(keys, enable_fixed_and_packed_string_keys, group_by_two_level_threshold);
    params.enable_nullable_fixed_and_packed_string_keys = enable_nullable_fixed_and_packed_string_keys;

    AggregatingStep step(
        std::make_shared<const Block>(header),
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

    QueryPlanSerializationSettings settings;
    step.serializeSettings(settings, version);
    return wireCarriesSetting(settings, setting);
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

TEST(FixedAndPackedStringKeysPlanSetting, EmittedTowardsCurrentPeersWhenTheMethodCanBeChosen)
{
    const Block header = numberAndString();
    EXPECT_TRUE(aggregatingStepCarriesSetting(header, {"k", "s"}, true, current_version));
    EXPECT_TRUE(mergingAggregatedStepCarriesSetting(header, {"k", "s"}, true, current_version));

    /// Also with both two-level thresholds at `0`.
    EXPECT_TRUE(aggregatingStepCarriesSetting(header, {"k", "s"}, true, current_version, /*group_by_two_level_threshold=*/0));

    /// The `keys128_packed_string` method: 12 bytes of fixed-width values.
    const Block wider = makeHeader({{"k", uint64Type()}, {"n", DB::make_intrusive<DataTypeUInt32>()}, {"s", stringType()}});
    EXPECT_TRUE(aggregatingStepCarriesSetting(wider, {"k", "n", "s"}, true, current_version));

    /// The `keys32_packed_string` method: 4 bytes of fixed-width values.
    const Block narrower = makeHeader({{"n", DB::make_intrusive<DataTypeUInt32>()}, {"s", stringType()}});
    EXPECT_TRUE(aggregatingStepCarriesSetting(narrower, {"n", "s"}, true, current_version));
}

TEST(FixedAndPackedStringKeysPlanSetting, NotEmittedWhenDisabled)
{
    /// The receiver's default is the serialized method already.
    const Block header = numberAndString();
    EXPECT_FALSE(aggregatingStepCarriesSetting(header, {"k", "s"}, false, current_version));
    EXPECT_FALSE(mergingAggregatedStepCarriesSetting(header, {"k", "s"}, false, current_version));
    EXPECT_FALSE(rollupLikeStepCarriesSetting<RollupStep>(header, {"k", "s"}, false, current_version));
    EXPECT_FALSE(rollupLikeStepCarriesSetting<CubeStep>(header, {"k", "s"}, false, current_version));
}

TEST(FixedAndPackedStringKeysPlanSetting, NotEmittedWhenTheMethodIsUnreachable)
{
    const Block header = numberAndString();
    /// `count()`: no keys at all.
    EXPECT_FALSE(aggregatingStepCarriesSetting(header, {}, true, current_version));

    /// A lone `String` key, which has the packed method.
    EXPECT_FALSE(aggregatingStepCarriesSetting(header, {"s"}, true, current_version));
    EXPECT_FALSE(mergingAggregatedStepCarriesSetting(header, {"s"}, true, current_version));
    EXPECT_FALSE(rollupLikeStepCarriesSetting<RollupStep>(header, {"s"}, true, current_version));
    EXPECT_FALSE(rollupLikeStepCarriesSetting<CubeStep>(header, {"s"}, true, current_version));
}

TEST(FixedAndPackedStringKeysPlanSetting, RollupAndCubeCarryTheValueTowardsPeersThatKnowIt)
{
    const Block header = numberAndString();
    EXPECT_TRUE(rollupLikeStepCarriesSetting<RollupStep>(header, {"k", "s"}, true, current_version));
    EXPECT_TRUE(rollupLikeStepCarriesSetting<CubeStep>(header, {"k", "s"}, true, current_version));
}

/// `enable_nullable_fixed_and_packed_string_keys_in_aggregation` is written as the setting above, for nullable keys in
/// these methods, from its own plan version.
TEST(FixedAndPackedStringKeysPlanSetting, NullableKeysEmittedTowardsCurrentPeersWhenTheMethodCanBeChosen)
{
    const Block header = numberAndNullableString();
    EXPECT_TRUE(aggregatingStepCarriesSetting(
        header, {"n", "s"}, true, current_version, /*group_by_two_level_threshold=*/100000, nullable_setting));
    EXPECT_TRUE(aggregatingStepCarriesSetting(
        header, {"n", "s"}, true, current_version, /*group_by_two_level_threshold=*/0, nullable_setting));
    EXPECT_TRUE(mergingAggregatedStepCarriesSetting(header, {"n", "s"}, true, current_version, nullable_setting));
    EXPECT_TRUE(rollupLikeStepCarriesSetting<RollupStep>(header, {"n", "s"}, true, current_version, nullable_setting));
    EXPECT_TRUE(rollupLikeStepCarriesSetting<CubeStep>(header, {"n", "s"}, true, current_version, nullable_setting));

    /// A `LowCardinality(Nullable(String))` key and a nullable fixed-width key.
    const Block low_cardinality = makeHeader(
        {{"n", DB::make_intrusive<DataTypeUInt32>()}, {"s", DB::make_intrusive<DataTypeLowCardinality>(makeNullable(stringType()))}});
    EXPECT_TRUE(aggregatingStepCarriesSetting(
        low_cardinality, {"n", "s"}, true, current_version, /*group_by_two_level_threshold=*/100000, nullable_setting));
    const Block nullable_number = makeHeader({{"n", makeNullable(DB::make_intrusive<DataTypeUInt32>())}, {"s", stringType()}});
    EXPECT_TRUE(aggregatingStepCarriesSetting(
        nullable_number, {"n", "s"}, true, current_version, /*group_by_two_level_threshold=*/100000, nullable_setting));
}

TEST(FixedAndPackedStringKeysPlanSetting, NullableKeysEmittedTowardsOldPeersOnlyWhereTheMergeCouldMixMethods)
{
    const Block header = numberAndNullableString();
    EXPECT_TRUE(aggregatingStepCarriesSetting(
        header, {"n", "s"}, true, pre_nullable_setting_version, /*group_by_two_level_threshold=*/100000, nullable_setting));
    EXPECT_FALSE(aggregatingStepCarriesSetting(
        header, {"n", "s"}, true, pre_nullable_setting_version, /*group_by_two_level_threshold=*/0, nullable_setting));
    EXPECT_TRUE(mergingAggregatedStepCarriesSetting(header, {"n", "s"}, true, pre_nullable_setting_version, nullable_setting));
    EXPECT_FALSE(rollupLikeStepCarriesSetting<RollupStep>(header, {"n", "s"}, true, pre_nullable_setting_version, nullable_setting));
    EXPECT_FALSE(rollupLikeStepCarriesSetting<CubeStep>(header, {"n", "s"}, true, pre_nullable_setting_version, nullable_setting));
}

TEST(FixedAndPackedStringKeysPlanSetting, NullableKeysSettingNotEmittedWithoutANullableKeyInTheMethod)
{
    const Block header = numberAndString();
    const Block wide = makeHeader({{"n", DB::make_intrusive<DataTypeUInt128>()}, {"s", makeNullable(stringType())}});
    for (const UInt64 version : {current_version, pre_nullable_setting_version})
    {
        /// No nullable key.
        EXPECT_FALSE(aggregatingStepCarriesSetting(
            header, {"k", "s"}, true, version, /*group_by_two_level_threshold=*/100000, nullable_setting));
        EXPECT_FALSE(mergingAggregatedStepCarriesSetting(header, {"k", "s"}, true, version, nullable_setting));
        EXPECT_FALSE(rollupLikeStepCarriesSetting<RollupStep>(header, {"k", "s"}, true, version, nullable_setting));
        EXPECT_FALSE(rollupLikeStepCarriesSetting<CubeStep>(header, {"k", "s"}, true, version, nullable_setting));

        /// 16 bytes of fixed-width values leave no room for the null flags: `nullable_prealloc_serialized`.
        EXPECT_FALSE(aggregatingStepCarriesSetting(
            wide, {"n", "s"}, true, version, /*group_by_two_level_threshold=*/100000, nullable_setting));
        EXPECT_FALSE(mergingAggregatedStepCarriesSetting(wide, {"n", "s"}, true, version, nullable_setting));
    }
}

TEST(FixedAndPackedStringKeysPlanSetting, NullableKeysSettingNotEmittedWhenDisabled)
{
    const Block header = numberAndNullableString();
    for (const UInt64 version : {current_version, pre_nullable_setting_version})
    {
        EXPECT_FALSE(aggregatingStepCarriesSetting(
            header, {"n", "s"}, false, version, /*group_by_two_level_threshold=*/100000, nullable_setting));
        EXPECT_FALSE(mergingAggregatedStepCarriesSetting(header, {"n", "s"}, false, version, nullable_setting));
        EXPECT_FALSE(rollupLikeStepCarriesSetting<RollupStep>(header, {"n", "s"}, false, version, nullable_setting));
        EXPECT_FALSE(rollupLikeStepCarriesSetting<CubeStep>(header, {"n", "s"}, false, version, nullable_setting));

        /// A step of a plan whose initiator did not write the name keeps such keys on `nullable_prealloc_serialized`.
        EXPECT_FALSE(aggregatingStepCarriesSetting(
            header,
            {"n", "s"},
            true,
            version,
            /*group_by_two_level_threshold=*/100000,
            nullable_setting,
            /*enable_nullable_fixed_and_packed_string_keys=*/false));
    }
}
