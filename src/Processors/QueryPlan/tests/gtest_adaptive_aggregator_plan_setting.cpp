#include <gtest/gtest.h>

#include <Core/BaseSettings.h>
#include <Core/Block.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Aggregator.h>
#include <Processors/QueryPlan/AggregatingStep.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>

namespace DB
{
namespace QueryPlanSerializationSetting
{
    extern const QueryPlanSerializationSettingsBool adaptive_aggregator_disable_thaw;
    extern const QueryPlanSerializationSettingsBool adaptive_aggregator_combine_rows;
}
}

using namespace DB;

/// `adaptive_aggregator_combine_rows`, a name of a later query-plan serialization version, may go on the wire
/// only towards a peer that knows it.
///
/// The reader of `QueryPlanSerializationSettings` in a peer that predates the name throws on a name it does not
/// know. Writing the name towards a peer that predates it
/// would make every serialized aggregation plan unreadable there, so under `serialize_query_plan = 1` a mixed-version
/// cluster would stop aggregating altogether. Leaving it off changes only the speed and the memory of the
/// aggregation, not its result.
namespace
{

constexpr UInt64 current_version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION;
constexpr UInt64 pre_combine_rows_version
    = DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_ADAPTIVE_AGGREGATOR_COMBINE_ROWS - 1;

QueryPlanSerializationSettings serializeAggregatingStep(
    bool enable_adaptive_aggregator, UInt64 version, bool disable_thaw = false, bool combine_rows = false)
{
    auto type = make_intrusive<DataTypeUInt64>();
    Block header({ColumnWithTypeAndName(type->createColumn(), type, "k")});

    Aggregator::Params params(
        Names{"k"},
        AggregateDescriptions{},
        /*overflow_row=*/false,
        /*max_threads=*/1,
        /*max_block_size=*/65536,
        /*min_hit_rate_to_use_consecutive_keys_optimization=*/0.5f,
        /*enable_packed_string_keys=*/true,
        /*enable_fixed_and_packed_string_keys=*/true);
    params.enable_adaptive_aggregator = enable_adaptive_aggregator;
    params.adaptive_aggregator_freeze_threshold = 4096;
    params.adaptive_aggregator_freeze_threshold_bytes = 4096;
    params.adaptive_aggregator_disable_thaw = disable_thaw;
    params.adaptive_aggregator_combine_rows = combine_rows;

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
    return settings;
}

/// The names as they appear in the settings stream written by `QueryPlanSerializationSettings::write`.
bool wireCarries(const QueryPlanSerializationSettings & settings, std::string_view name)
{
    WriteBufferFromOwnString out;
    settings.write(out);
    return out.str().contains(name);
}

}

TEST(AdaptiveAggregatorPlanSetting, CarriedTowardsAPeerThatKnowsTheNames)
{
    /// Both values are written for a peer at the current version, whichever way the setting is resolved, so the
    /// initiator's decision - including an admission that turned it off - reaches the remote aggregation.
    for (bool enabled : {false, true})
    {
        const auto settings = serializeAggregatingStep(enabled, current_version);
        EXPECT_TRUE(wireCarries(settings, "enable_adaptive_aggregator")) << "enabled = " << enabled;
        EXPECT_TRUE(wireCarries(settings, "adaptive_aggregator_freeze_threshold")) << "enabled = " << enabled;
        EXPECT_TRUE(wireCarries(settings, "adaptive_aggregator_freeze_threshold_bytes")) << "enabled = " << enabled;
    }
}

TEST(AdaptiveAggregatorPlanSetting, DisableThawCarriedTowardsAPeerThatKnowsTheName)
{
    /// The value is written for a peer at the current version whichever way it is set, and reaches the remote
    /// aggregation as it was set.
    for (bool disable_thaw : {false, true})
    {
        const auto settings = serializeAggregatingStep(/*enable_adaptive_aggregator=*/true, current_version, disable_thaw);
        EXPECT_TRUE(wireCarries(settings, "adaptive_aggregator_disable_thaw")) << "disable_thaw = " << disable_thaw;
        EXPECT_EQ(settings[QueryPlanSerializationSetting::adaptive_aggregator_disable_thaw], disable_thaw);
    }
}

TEST(AdaptiveAggregatorPlanSetting, CombineRowsCarriedTowardsAPeerThatKnowsTheName)
{
    /// The value is written for a peer at the current version whichever way it is set, and reaches the remote
    /// aggregation as it was set.
    for (bool keep : {false, true})
    {
        const auto settings = serializeAggregatingStep(
            /*enable_adaptive_aggregator=*/true, current_version, /*disable_thaw=*/false,
            /*combine_rows=*/keep);
        EXPECT_TRUE(wireCarries(settings, "adaptive_aggregator_combine_rows")) << "keep = " << keep;
        EXPECT_EQ(settings[QueryPlanSerializationSetting::adaptive_aggregator_combine_rows], keep);
    }
}

TEST(AdaptiveAggregatorPlanSetting, CombineRowsNotCarriedTowardsAPeerThatPredatesTheName)
{
    /// A peer that knows the other adaptive names but not this one receives them without it, and stages every
    /// missed row, which changes only the speed and the memory.
    for (bool keep : {false, true})
    {
        const auto settings = serializeAggregatingStep(
            /*enable_adaptive_aggregator=*/true, pre_combine_rows_version, /*disable_thaw=*/false,
            /*combine_rows=*/keep);
        EXPECT_FALSE(wireCarries(settings, "adaptive_aggregator_combine_rows")) << "keep = " << keep;
        EXPECT_TRUE(wireCarries(settings, "enable_adaptive_aggregator")) << "keep = " << keep;
    }
}

TEST(AdaptiveAggregatorPlanSetting, CombineRowsReadUnderItsOldName)
{
    /// Release 26.12 writes the setting as `adaptive_aggregator_combine_arg_min_max`, an alias of
    /// `adaptive_aggregator_combine_rows`, so a newer worker takes the value that such an initiator
    /// sends. The stream has the layout of `QueryPlanSerializationSettings::write`: the name, the flags
    /// and the value of each setting, and an empty name at the end.
    for (bool keep : {false, true})
    {
        WriteBufferFromOwnString out;
        BaseSettingsHelpers::writeString("adaptive_aggregator_combine_arg_min_max", out);
        BaseSettingsHelpers::writeFlags(BaseSettingsHelpers::Flags{}, out);
        BaseSettingsHelpers::writeString(keep ? "1" : "0", out);
        BaseSettingsHelpers::writeString(std::string_view{}, out);

        ReadBufferFromString in(out.str());
        QueryPlanSerializationSettings settings;
        settings.read(in);
        EXPECT_EQ(settings[QueryPlanSerializationSetting::adaptive_aggregator_combine_rows], keep) << "keep = " << keep;
    }
}
