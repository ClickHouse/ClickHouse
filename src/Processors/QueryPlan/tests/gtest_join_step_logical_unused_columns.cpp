#include <gtest/gtest.h>

#include <Core/Block.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/JoinExpressionActions.h>
#include <Interpreters/JoinOperator.h>
#include <Processors/QueryPlan/JoinStepLogical.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/typeid_cast.h>

using namespace DB;

namespace
{

SharedHeader makeHeader(const Names & names)
{
    Block header;
    for (const auto & name : names)
    {
        auto type = DB::make_intrusive<DataTypeUInt64>();
        header.insert({type->createColumn(), type, name});
    }
    return std::make_shared<const Block>(std::move(header));
}

/// A CROSS JOIN whose DAG reads `right_inputs` of the right side first and then `appended_left_inputs` of the left
/// side, as when a left input was added after the others, such as one consuming a column the left side appended. Every
/// input is an output, so the join reads nothing for itself.
std::unique_ptr<JoinStepLogical> makeJoin(
    const Names & left_inputs, const Names & right_inputs, const Names & appended_left_inputs, bool exchange_first_two_left_slots = false)
{
    Names left_names = left_inputs;
    left_names.insert(left_names.end(), appended_left_inputs.begin(), appended_left_inputs.end());
    auto left_header = makeHeader(left_names);
    auto right_header = makeHeader(right_inputs);

    JoinExpressionActions expression_actions(*makeHeader(left_inputs), *right_header);
    for (size_t i = 0; i < appended_left_inputs.size(); ++i)
        expression_actions.addInput(appended_left_inputs[i], DB::make_intrusive<DataTypeUInt64>(), {0, left_inputs.size() + i});

    auto actions_dag = expression_actions.getActionsDAG();
    for (const auto * input : actions_dag->getInputs())
        actions_dag->getOutputs().push_back(input);

    if (exchange_first_two_left_slots)
    {
        auto slots = expression_actions.getInputSlots();
        std::swap(slots.at(actions_dag->getInputs().at(0)), slots.at(actions_dag->getInputs().at(1)));
        expression_actions.rebindInputs(std::move(slots));
    }

    QueryPlanSerializationSettings settings;
    return std::make_unique<JoinStepLogical>(
        left_header,
        right_header,
        JoinOperator{},
        std::move(expression_actions),
        ActionsDAG::NodeRawConstPtrs{},
        JoinSettings(settings, DBMS_QUERY_PLAN_SERIALIZATION_VERSION),
        SortingStep::Settings(settings));
}

VectorWithMemoryTracking<size_t> allPositions(const IQueryPlanStep & step)
{
    VectorWithMemoryTracking<size_t> positions(step.getOutputHeader()->columns());
    for (size_t position = 0; position < positions.size(); ++position)
        positions[position] = position;
    return positions;
}

}

/// The right side's only input comes right after the first left one, where the left header width does not point.
/// Nothing reads any output, so the join keeps the first column of each side, and only the appended left one goes.
TEST(JoinStepLogicalUnusedColumns, KeepsAColumnOfEachSideWhenInputsAreNotLeftThenRight)
{
    const auto join = makeJoin({"a"}, {"c"}, {"d"});
    ASSERT_TRUE(join->canRemoveUnusedColumns());

    const auto unneeded = join->getUnneededColumns(allPositions(*join));
    ASSERT_EQ(unneeded.size(), 2u);
    EXPECT_EQ(unneeded[0], VectorWithMemoryTracking<size_t>({1}));
    EXPECT_TRUE(unneeded[1].empty());
}

/// The only left input comes after the right one, so the first input of the join is a right one.
TEST(JoinStepLogicalUnusedColumns, KeepsTheLeftColumnWhenTheFirstInputIsARightOne)
{
    const auto join = makeJoin({}, {"c"}, {"d"});
    ASSERT_TRUE(join->canRemoveUnusedColumns());

    const auto unneeded = join->getUnneededColumns(allPositions(*join));
    ASSERT_EQ(unneeded.size(), 2u);
    EXPECT_TRUE(unneeded[0].empty());
    EXPECT_TRUE(unneeded[1].empty());
}

/// Two left columns have one name, and the first input reads the second column, which the rule of names cannot give.
/// The input follows its column through a clone, a pruning and a swap.
TEST(JoinStepLogicalUnusedColumns, InputOfRepeatedNameKeepsItsColumn)
{
    const auto cloned = makeJoin({"x", "x"}, {"y"}, {}, /*exchange_first_two_left_slots=*/ true)->clone();
    auto & join = typeid_cast<JoinStepLogical &>(*cloned);

    const auto & actions = join.getExpressionActions();
    const auto * first_input = join.getActionsDAG().getInputs().at(0);
    EXPECT_EQ(actions.getInputSlot(first_input), (JoinInputSlot{0, 1}));

    /// Nothing reads the second input, and the left side drops its column, the first `x`.
    ASSERT_EQ(join.getUnneededColumns({1}).at(0), VectorWithMemoryTracking<size_t>({0}));
    join.removeUnusedColumns({1}, {{{0}, makeHeader({"x"})}, IQueryPlanStep::PrunedInput::unchanged(join.getInputHeaders().at(1))});

    ASSERT_EQ(join.getActionsDAG().getInputs().size(), 2u);
    EXPECT_EQ(join.getActionsDAG().getInputs().front(), first_input);
    EXPECT_EQ(actions.getInputSlot(first_input), (JoinInputSlot{0, 0}));

    join.swapInputs();
    EXPECT_EQ(actions.getInputSlot(first_input), (JoinInputSlot{1, 0}));
    EXPECT_EQ(join.getOutputHeader()->getNames(), Names({"x", "y"}));
}
