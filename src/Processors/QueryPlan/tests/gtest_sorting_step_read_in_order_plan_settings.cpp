#include <gtest/gtest.h>

#include <Core/QueryPlanProtocolDefines.h>
#include <Core/Settings.h>
#include <IO/WriteBufferFromString.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/SortingStep.h>

namespace DB::Setting
{
extern const SettingsBool read_in_order_use_buffering;
extern const SettingsBool read_in_order_use_virtual_row;
extern const SettingsBool read_in_order_use_virtual_row_per_block;
}

using namespace DB;

/// The replicas of plan-based parallel replicas build `SortingStep::Settings` from the plan settings. The read-in-order
/// buffering settings are written only towards a peer whose plan version has them; a plan without them gets the
/// defaults of the query settings.
namespace
{

SortingStep::Settings settingsFromQuery(bool use_buffering, bool use_virtual_row_per_block)
{
    DB::Settings query_settings;
    query_settings[Setting::read_in_order_use_buffering] = use_buffering;
    query_settings[Setting::read_in_order_use_virtual_row] = true;
    query_settings[Setting::read_in_order_use_virtual_row_per_block] = use_virtual_row_per_block;
    return SortingStep::Settings(query_settings);
}

SortingStep::Settings roundTrip(const SortingStep::Settings & settings, UInt64 version)
{
    QueryPlanSerializationSettings plan_settings;
    settings.updatePlanSettings(plan_settings, version);
    return SortingStep::Settings(plan_settings);
}

}

TEST(SortingStepReadInOrderPlanSettings, CurrentVersionKeepsTheValues)
{
    for (bool use_buffering : {false, true})
    {
        for (bool use_virtual_row_per_block : {false, true})
        {
            const auto restored
                = roundTrip(settingsFromQuery(use_buffering, use_virtual_row_per_block), DBMS_QUERY_PLAN_SERIALIZATION_VERSION);
            EXPECT_EQ(restored.read_in_order_use_buffering, use_buffering);
            EXPECT_EQ(restored.read_in_order_use_virtual_row_per_block, use_virtual_row_per_block);
        }
    }
}

TEST(SortingStepReadInOrderPlanSettings, OlderVersionOmitsThem)
{
    const UInt64 version = DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_READ_IN_ORDER_BUFFERING - 1;
    QueryPlanSerializationSettings plan_settings;
    settingsFromQuery(/*use_buffering=*/false, /*use_virtual_row_per_block=*/true).updatePlanSettings(plan_settings, version);
    WriteBufferFromOwnString out;
    plan_settings.write(out);
    EXPECT_EQ(out.str().find("read_in_order_use_buffering"), String::npos);
    EXPECT_EQ(out.str().find("read_in_order_use_virtual_row_per_block"), String::npos);

    const SortingStep::Settings restored(plan_settings);
    EXPECT_EQ(restored.read_in_order_use_buffering, DB::Settings{}[Setting::read_in_order_use_buffering]);
    EXPECT_FALSE(restored.read_in_order_use_virtual_row_per_block);
}
