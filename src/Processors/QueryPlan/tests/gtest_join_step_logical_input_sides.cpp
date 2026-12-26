#include <gtest/gtest.h>

#include <Core/Block.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/DataTypesNumber.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinOperator.h>
#include <Interpreters/SetSerialization.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/QueryPlanStepRegistry.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Common/Exception.h>
#include <Common/tests/gtest_global_context.h>

namespace DB
{
void registerJoinStep(QueryPlanStepRegistry & registry);

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
    extern const int INCORRECT_DATA;
}
}

using namespace DB;

namespace
{

constexpr UInt64 current_version = DBMS_QUERY_PLAN_SERIALIZATION_VERSION;
constexpr UInt64 version_without_sides = DBMS_MIN_QUERY_PLAN_SERIALIZATION_VERSION_WITH_JOIN_INPUT_SIDES - 1;

SharedHeader makeHeader(const String & name)
{
    auto type = make_intrusive<DataTypeUInt64>();
    return std::make_shared<const Block>(Block{ColumnWithTypeAndName(type->createColumn(), type, name)});
}

/// Input 0 of the DAG is the right side, as after `JoinStepLogical::swapInputs`.
std::unique_ptr<JoinStepLogical> makeStep(const String & left_name, const String & right_name)
{
    auto left_header = makeHeader(left_name);
    auto right_header = makeHeader(right_name);
    auto type = make_intrusive<DataTypeUInt64>();
    ActionsDAG dag;
    dag.addInput(right_name, type);
    dag.getOutputs().push_back(&dag.addInput(left_name, type));
    JoinExpressionActions actions(*left_header, *right_header, std::move(dag), {JoinTableSide::Right, JoinTableSide::Left});
    auto actions_after_join = actions.getActionsDAG()->getOutputs();

    QueryPlanSerializationSettings plan_settings;
    return std::make_unique<JoinStepLogical>(
        left_header, right_header, JoinOperator{}, std::move(actions), std::move(actions_after_join),
        JoinSettings(plan_settings, current_version), SortingStep::Settings(plan_settings));
}

class JoinStepLogicalInputSides : public testing::Test
{
protected:
    QueryPlanStepRegistry registry;

    void SetUp() override { registerJoinStep(registry); }

    [[nodiscard]] String serializeStep(const IQueryPlanStep & step, UInt64 plan_version) const
    {
        WriteBufferFromOwnString out;
        SerializedSetsRegistry sets;
        IQueryPlanStep::Serialization ctx(
            out, sets, QueryPlanSerializationVersion(plan_version), registry.versionToWrite("Join", plan_version));
        step.serialize(ctx);
        return out.str();
    }

    [[nodiscard]] std::unique_ptr<JoinStepLogical> deserializeStep(
        const String & bytes, const SharedHeaders & input_headers, const IQueryPlanStep & original, UInt64 plan_version) const
    {
        ReadBufferFromString in(bytes);
        QueryPlanSerializationSettings settings;
        DeserializedSetsRegistry sets;
        IQueryPlanStep::Deserialization ctx(
            in, sets, getContext().context, input_headers, original.getOutputHeader(), settings,
            QueryPlanSerializationVersion(plan_version), registry.versionToWrite("Join", plan_version));
        auto step = registry.createStep("Join", ctx);
        EXPECT_TRUE(in.eof());
        return std::unique_ptr<JoinStepLogical>(static_cast<JoinStepLogical *>(step.release()));
    }

    static void expectRightThenLeft(const JoinStepLogical & step)
    {
        const auto & actions = step.getExpressionActions();
        const auto & inputs = actions.getActionsDAG()->getInputs();
        ASSERT_EQ(inputs.size(), 2);
        EXPECT_TRUE(JoinActionRef(inputs[0], actions).fromRight());
        EXPECT_TRUE(JoinActionRef(inputs[1], actions).fromLeft());
    }
};

}

TEST_F(JoinStepLogicalInputSides, SidesOfSharedNameSurviveRoundTrip)
{
    const auto step = makeStep("__join_result_dummy", "__join_result_dummy");
    const auto bytes = serializeStep(*step, current_version);
    const auto restored = deserializeStep(bytes, step->getInputHeaders(), *step, current_version);
    expectRightThenLeft(*restored);
    EXPECT_EQ(serializeStep(*restored, current_version), bytes);
}

TEST_F(JoinStepLogicalInputSides, OlderPeerGetsJoinOfDistinctNames)
{
    const auto step = makeStep("l", "r");
    const auto bytes = serializeStep(*step, version_without_sides);
    expectRightThenLeft(*deserializeStep(bytes, step->getInputHeaders(), *step, version_without_sides));
}

TEST_F(JoinStepLogicalInputSides, SharedNameIsRefusedBelowVersion)
{
    const auto step = makeStep("__join_result_dummy", "__join_result_dummy");
    try
    {
        (void)serializeStep(*step, version_without_sides);
        FAIL() << "a join whose inputs share a name was serialized for an older peer";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::SUPPORT_IS_DISABLED);
    }

    /// A stream from an older peer, read with inputs that share a name.
    const auto distinct_names_step = makeStep("l", "r");
    const auto bytes = serializeStep(*distinct_names_step, version_without_sides);
    try
    {
        (void)deserializeStep(bytes, step->getInputHeaders(), *step, version_without_sides);
        FAIL() << "a join whose inputs share a name was read from an older stream";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::SUPPORT_IS_DISABLED);
    }
}

TEST_F(JoinStepLogicalInputSides, SideThatContradictsTheHeaderIsRefused)
{
    const auto step = makeStep("l", "r");
    const auto bytes = serializeStep(*step, current_version);
    /// The written sides read against swapped headers name the side that does not have the input.
    const SharedHeaders swapped_headers{step->getInputHeaders().back(), step->getInputHeaders().front()};
    try
    {
        (void)deserializeStep(bytes, swapped_headers, *step, current_version);
        FAIL() << "a join input was read with a side that does not have it";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA);
    }
}
