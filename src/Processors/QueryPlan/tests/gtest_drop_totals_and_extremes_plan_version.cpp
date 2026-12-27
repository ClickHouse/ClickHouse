#include <gtest/gtest.h>

#include <Core/Block.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Processors/QueryPlan/BypassExtremesSteps.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/ReadNothingStep.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/tests/gtest_register_query_plan_steps.h>
#include <Common/tests/gtest_global_context.h>

using namespace DB;

namespace DB
{
void registerBypassExtremesSteps(QueryPlanStepRegistry & registry);
}

namespace
{

/// Release 26.12 does not know the step `DropTotalsAndExtremes`.
constexpr UInt64 release_26_12_plan_version = 23;

String serializePlan(bool drop_totals, UInt64 plan_version)
{
    tryRegisterReadNothingStep();
    static struct Register { Register() { registerBypassExtremesSteps(QueryPlanStepRegistry::instance()); } } registered;

    auto type = make_intrusive<DataTypeUInt64>();
    auto header = std::make_shared<const Block>(Block({ColumnWithTypeAndName(type->createColumn(), type, "k")}));

    QueryPlan plan;
    plan.addStep(ReadNothingStep::create(header));
    if (drop_totals)
        plan.addStep(std::make_unique<DropTotalsAndExtremesStep>(plan.getCurrentHeader()));

    WriteBufferFromOwnString out;
    plan.serialize(out, QueryPlanSerializationChoice{.version = QueryPlanSerializationVersion(plan_version)});
    return out.str();
}

}

TEST(DropTotalsAndExtremesPlanVersion, OlderPeerGetsThePlanWithoutTheStep)
{
    EXPECT_EQ(
        serializePlan(/*drop_totals=*/ true, release_26_12_plan_version),
        serializePlan(/*drop_totals=*/ false, release_26_12_plan_version));
}

TEST(DropTotalsAndExtremesPlanVersion, PeerThatKnowsTheStepGetsIt)
{
    ReadBufferFromOwnString in(serializePlan(
        /*drop_totals=*/ true, DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_DROP_TOTALS_AND_EXTREMES));

    const auto & context = getContext().context;
    auto plan = QueryPlan::makeSets(QueryPlan::deserialize(in, context, /*max_type_complexity=*/ 0), context);

    const auto * root = plan.getRootNode();
    EXPECT_NE(typeid_cast<const DropTotalsAndExtremesStep *>(root->step.get()), nullptr);
    ASSERT_EQ(root->children.size(), 1u);
    EXPECT_NE(typeid_cast<const ReadNothingStep *>(root->children.front()->step.get()), nullptr);
}
