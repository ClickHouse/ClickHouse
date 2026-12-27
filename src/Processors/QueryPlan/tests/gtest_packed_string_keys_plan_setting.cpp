#include <gtest/gtest.h>

#include <Core/Block.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Aggregator.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/MergingAggregatedStep.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>

using namespace DB;

/// `enable_packed_string_keys_in_aggregation` must reach the wire whenever the legacy method is requested, so the
/// setting cannot silently stop taking effect on remote aggregation.
namespace
{

constexpr UInt64 current_version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION;
constexpr UInt64 pre_hash_version_version = DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_AGGREGATION_HASH_VERSION - 1;

Aggregator::Params makeParams(const Names & keys, bool enable_packed_string_keys, size_t group_by_two_level_threshold = 100000)
{
    Aggregator::Params params(
        keys,
        AggregateDescriptions{},
        /*overflow_row=*/false,
        /*max_threads=*/1,
        /*max_block_size=*/65536,
        /*min_hit_rate_to_use_consecutive_keys_optimization=*/0.5f,
        enable_packed_string_keys,
        /*enable_fixed_and_packed_string_keys=*/true);
    params.group_by_two_level_threshold = group_by_two_level_threshold;
    return params;
}

/// The name as it appears in the settings stream written by `QueryPlanSerializationSettings::write`.
bool wireCarriesSetting(const QueryPlanSerializationSettings & settings)
{
    WriteBufferFromOwnString out;
    settings.write(out);
    return out.str().contains("enable_packed_string_keys_in_aggregation");
}

bool aggregatingStepCarriesSetting(
    const Block & header,
    const Names & keys,
    bool enable_packed_string_keys,
    UInt64 version,
    size_t group_by_two_level_threshold = 100000)
{
    AggregatingStep step(
        std::make_shared<const Block>(header),
        makeParams(keys, enable_packed_string_keys, group_by_two_level_threshold),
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
    return wireCarriesSetting(settings);
}

bool mergingAggregatedStepCarriesSetting(const Block & header, const Names & keys, bool enable_packed_string_keys, UInt64 version)
{
    MergingAggregatedStep step(
        std::make_shared<const Block>(header),
        /// The planner builds merge params with the short `Params` constructor, which leaves both two-level
        /// thresholds at `0` - the bucket layout of this step's input is not knowable from them.
        makeParams(keys, enable_packed_string_keys, /*group_by_two_level_threshold=*/0),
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
    return wireCarriesSetting(settings);
}

Block headerWithKey(const DataTypePtr & type)
{
    return Block({ColumnWithTypeAndName(type->createColumn(), type, "k")});
}

}

TEST(PackedStringKeysPlanSetting, NotEmittedByDefault)
{
    const Block string_key = headerWithKey(DB::make_intrusive<DataTypeString>());

    /// The default needs nothing on the wire - the receiver's default is the packed method already.
    EXPECT_FALSE(aggregatingStepCarriesSetting(string_key, {"k"}, true, current_version));
    EXPECT_FALSE(mergingAggregatedStepCarriesSetting(string_key, {"k"}, true, current_version));
}

TEST(PackedStringKeysPlanSetting, AlwaysEmittedWhenDisabledTowardsPeersBelowTheHashVersion)
{
    const Block string_key = headerWithKey(DB::make_intrusive<DataTypeString>());

    /// A supported peer below the hash version knows the name, so the value is written whenever the legacy method is
    /// requested - even for plans where it changes nothing - and the setting always takes effect remotely.
    EXPECT_TRUE(aggregatingStepCarriesSetting(string_key, {"k"}, false, pre_hash_version_version));
    EXPECT_TRUE(mergingAggregatedStepCarriesSetting(string_key, {"k"}, false, pre_hash_version_version));

    /// In particular with both two-level thresholds at `0`, where the setting cannot change anything.
    EXPECT_TRUE(aggregatingStepCarriesSetting(string_key, {"k"}, false, pre_hash_version_version, /*group_by_two_level_threshold=*/0));
    EXPECT_TRUE(aggregatingStepCarriesSetting(
        headerWithKey(DB::make_intrusive<DataTypeUInt64>()), {"k"}, false, pre_hash_version_version));
}

TEST(PackedStringKeysPlanSetting, NotEmittedTowardsCurrentPeers)
{
    /// The bytes of the steps carry the choice (see `serializeAggregationMethods`).
    const Block string_key = headerWithKey(DB::make_intrusive<DataTypeString>());
    EXPECT_FALSE(aggregatingStepCarriesSetting(string_key, {"k"}, false, current_version));
    EXPECT_FALSE(mergingAggregatedStepCarriesSetting(string_key, {"k"}, false, current_version));
}
