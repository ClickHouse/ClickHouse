#include <gtest/gtest.h>

#include <Core/Block.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/DataTypeString.h>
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
constexpr UInt64 step_version_without_assignments = 2;
constexpr UInt64 step_version_without_positions = 3;

SharedHeader makeHeader(const String & name)
{
    auto type = make_intrusive<DataTypeUInt64>();
    return std::make_shared<const Block>(Block{ColumnWithTypeAndName(type->createColumn(), type, name)});
}

/// Input 0 of the DAG is the right side, as after `JoinStepLogical::swapInputs`.
/// With `assign_constant_to_right`, the join expression is an alias of a constant that is assigned to the right side.
std::unique_ptr<JoinStepLogical> makeStep(const String & left_name, const String & right_name, bool assign_constant_to_right = false)
{
    auto left_header = makeHeader(left_name);
    auto right_header = makeHeader(right_name);
    auto type = make_intrusive<DataTypeUInt64>();
    ActionsDAG dag;
    dag.addInput(right_name, type);
    dag.getOutputs().push_back(&dag.addInput(left_name, type));
    JoinExpressionActions actions(*left_header, *right_header, std::move(dag), {JoinTableSide::Right, JoinTableSide::Left});

    JoinOperator join_operator;
    if (assign_constant_to_right)
    {
        join_operator.kind = JoinKind::Inner;
        auto & actions_dag = *actions.getActionsDAG();
        auto constant_type = make_intrusive<DataTypeUInt8>();
        const auto & constant = actions_dag.addColumn(constant_type->createColumnConst(1, 1), constant_type, "constant");
        join_operator.expression.emplace_back(&actions_dag.addAlias(constant, "constant_alias"), actions);
        join_operator.expression.back().setSourceRelations(BitSet().set(1));
    }

    auto outputs = actions.getActionsDAG()->getOutputs();
    QueryPlanSerializationSettings plan_settings;
    return std::make_unique<JoinStepLogical>(
        left_header, right_header, std::move(join_operator), std::move(actions), std::move(outputs),
        JoinSettings(plan_settings, current_version), SortingStep::Settings(plan_settings));
}

class JoinStepLogicalInputSides : public testing::Test
{
protected:
    QueryPlanStepRegistry registry;

    void SetUp() override { registerJoinStep(registry); }

    [[nodiscard]] String serializeStep(const IQueryPlanStep & step, UInt64 plan_version, std::optional<UInt64> step_version = {}) const
    {
        WriteBufferFromOwnString out;
        SerializedSetsRegistry sets;
        IQueryPlanStep::Serialization ctx(
            out, sets, QueryPlanSerializationVersion(plan_version), step_version.value_or(registry.versionToWrite("Join", plan_version)));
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

TEST_F(JoinStepLogicalInputSides, SourceAssignmentSurvivesRoundTrip)
{
    const auto step = makeStep("l", "r", /*assign_constant_to_right=*/ true);
    const auto bytes = serializeStep(*step, current_version);
    const auto restored = deserializeStep(bytes, step->getInputHeaders(), *step, current_version);

    const auto & expression = restored->getJoinOperator().expression;
    ASSERT_EQ(expression.size(), 1);
    EXPECT_EQ(expression.front().getColumnName(), "constant_alias");
    EXPECT_TRUE(expression.front().fromRight());
    EXPECT_EQ(serializeStep(*restored, current_version), bytes);

    try
    {
        (void)serializeStep(*step, current_version, step_version_without_assignments);
        FAIL() << "a join with a source assignment was serialized for an older peer";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::SUPPORT_IS_DISABLED);
    }
}

TEST_F(JoinStepLogicalInputSides, JoinWithoutSourceAssignmentsKeepsItsBytes)
{
    const auto step = makeStep("l", "r");
    EXPECT_EQ(
        serializeStep(*step, current_version, step_version_without_positions),
        serializeStep(*step, current_version, step_version_without_assignments));
}

/// The left side has two columns `x`. The first input of the name reads the second column, which the names cannot say.
TEST_F(JoinStepLogicalInputSides, SlotsOfRepeatedNameSurviveRoundTrip)
{
    auto type = make_intrusive<DataTypeUInt64>();
    auto left_header = std::make_shared<const Block>(
        Block{ColumnWithTypeAndName(type->createColumn(), type, "x"), ColumnWithTypeAndName(type->createColumn(), type, "x")});
    auto right_header = makeHeader("r");

    ActionsDAG dag;
    const auto * second_x = &dag.addInput("x", type);
    const auto * first_x = &dag.addInput("x", type);
    const auto * r = &dag.addInput("r", type);
    dag.getOutputs().push_back(second_x);
    JoinExpressionActions actions(std::move(dag), {{second_x, {0, 1}}, {first_x, {0, 0}}, {r, {1, 0}}});

    QueryPlanSerializationSettings plan_settings;
    const JoinStepLogical step(
        left_header, right_header, JoinOperator{}, std::move(actions), ActionsDAG::NodeRawConstPtrs{second_x},
        JoinSettings(plan_settings, current_version), SortingStep::Settings(plan_settings));

    const auto bytes = serializeStep(step, current_version);
    const auto restored = deserializeStep(bytes, step.getInputHeaders(), step, current_version);
    const auto & restored_actions = restored->getExpressionActions();
    const auto & inputs = restored_actions.getActionsDAG()->getInputs();
    ASSERT_EQ(inputs.size(), 3);
    EXPECT_EQ(restored_actions.getInputSlot(inputs[0]), (JoinInputSlot{0, 1}));
    EXPECT_EQ(restored_actions.getInputSlot(inputs[1]), (JoinInputSlot{0, 0}));
    EXPECT_EQ(restored_actions.getInputSlot(inputs[2]), (JoinInputSlot{1, 0}));

    try
    {
        (void)serializeStep(step, current_version, step_version_without_positions);
        FAIL() << "a join whose slots the names do not find was serialized for an older peer";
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

TEST_F(JoinStepLogicalInputSides, InputOfAnotherTypeThanItsColumnIsRefused)
{
    const auto step = makeStep("l", "r");
    const auto bytes = serializeStep(*step, current_version);
    auto string_type = make_intrusive<DataTypeString>();
    const SharedHeaders headers{
        step->getInputHeaders().front(),
        std::make_shared<const Block>(Block{ColumnWithTypeAndName(string_type->createColumn(), string_type, "r")})};
    try
    {
        (void)deserializeStep(bytes, headers, *step, current_version);
        FAIL() << "a join input was read against a column of another type";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA);
    }
}

TEST(JoinExpressionActionsSources, AssignmentReachesNodesAfterRepeatedOne)
{
    JoinExpressionActions actions(*makeHeader("l"), *makeHeader("r"));
    auto & dag = *actions.getActionsDAG();
    auto type = make_intrusive<DataTypeUInt8>();
    const auto * u = &dag.addColumn(type->createColumnConst(1, 1), type, "u");
    const auto * v = &dag.addColumn(type->createColumnConst(1, 1), type, "v");
    const auto * v_alias = &dag.addAlias(*v, "v_alias");
    const auto root = JoinActionRef::transform(
        {JoinActionRef(u, actions), JoinActionRef(v, actions), JoinActionRef(v_alias, actions)},
        JoinActionRef::AddFunction(JoinConditionOperator::And));

    /// The planner reads the sources before the assignment, so every node has a cached empty set.
    ASSERT_TRUE(root.fromNone());
    root.setSourceRelations(BitSet().set(0));

    /// The walk reaches `v` a second time through the root, after `v_alias`. It must still visit `u`.
    for (const auto * node : {u, v, v_alias})
        EXPECT_TRUE(JoinActionRef(node, actions).fromLeft()) << node->result_name;
}
