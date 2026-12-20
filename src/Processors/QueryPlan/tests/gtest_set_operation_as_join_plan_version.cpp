#include <gtest/gtest.h>

#include <Processors/QueryPlan/QueryPlanStepRegistry.h>

namespace DB
{
void registerDistinctStep(QueryPlanStepRegistry & registry);
void registerJoinStep(QueryPlanStepRegistry & registry);
}

using namespace DB;

namespace
{

/// Release 26.11 reads `Distinct` up to version 2 and `Join` only at version 0.
constexpr UInt64 release_26_11_plan_version = 21;
/// Release 26.12 is the first one that reads `Join` versions 1 and 2 (set operation, input sides) and `Distinct` version 3.
constexpr UInt64 release_26_12_plan_version = 22;

}

TEST(SetOperationAsJoinPlanVersion, EachReleaseGetsTheStepVersionsItReads)
{
    QueryPlanStepRegistry registry;
    registerDistinctStep(registry);
    registerJoinStep(registry);

    for (const String name : {"Distinct", "PreDistinct"})
    {
        EXPECT_EQ(registry.versionToWrite(name, release_26_11_plan_version), 2u) << name;
        EXPECT_EQ(registry.versionToWrite(name, release_26_12_plan_version), 3u) << name;
    }
    EXPECT_EQ(registry.versionToWrite("Join", release_26_11_plan_version), 0u);
    EXPECT_EQ(registry.versionToWrite("Join", release_26_12_plan_version), 2u);
}
