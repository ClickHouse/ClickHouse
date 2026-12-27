#include <gtest/gtest.h>

#include <Core/QueryPlanProtocolDefines.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>

#include <limits>

using namespace DB;

/// The newest version of every step of the server is written at `DBMS_QUERY_PLAN_SERIALIZATION_VERSION`. Else this binary
/// never writes it, for example when its gate is above the version. The style check `check_query_plan_version_gates.py`
/// sees only the text of the gates, and this test sees their values.
TEST(QueryPlanStepVersions, NewestStepVersionIsWrittenAtCurrentPlanVersion)
{
    QueryPlanStepRegistry registry;
    QueryPlanStepRegistry::registerPlanSteps(registry);

    const auto names = registry.getStepNames();
    ASSERT_FALSE(names.empty());
    for (const auto & name : names)
        EXPECT_EQ(
            registry.versionToWrite(name, DBMS_QUERY_PLAN_SERIALIZATION_VERSION),
            registry.versionToWrite(name, std::numeric_limits<UInt64>::max()))
            << "The newest version of step `" << name << "` needs a plan version above "
            << DBMS_QUERY_PLAN_SERIALIZATION_VERSION << ". Set `DBMS_QUERY_PLAN_SERIALIZATION_VERSION` to "
            << "`DBMS_NEXT_QUERY_PLAN_SERIALIZATION_VERSION`.";
}
