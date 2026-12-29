#include <gtest/gtest.h>

#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ActionsDAG.h>

using namespace DB;

/// The header is (k, x, x), and the DAG has an input for each `x`. The filter reads the second `x` only.
/// The pushed filter must read the second `x` too, and it gets an unused input for the first one.
TEST(ActionsDAGPushedFilterInputs, CopyOfAnInputReadsTheColumnOfTheSameRank)
{
    const auto type = DB::make_intrusive<DataTypeUInt8>();

    ActionsDAG dag;
    dag.addInput("x", type);
    const auto & second_x = dag.addInput("x", type);
    const auto & filter = dag.addAlias(second_x, "f");

    const ColumnsWithTypeAndName all_inputs{{nullptr, type, "k"}, {nullptr, type, "x"}, {nullptr, type, "x"}};
    const auto pushed = ActionsDAG::createActionsForConjunction({&filter}, all_inputs, nullptr, &dag.getInputs());
    ASSERT_TRUE(pushed);

    const auto & inputs = pushed->dag.getInputs();
    ASSERT_EQ(inputs.size(), 3);
    const auto * pushed_filter = pushed->dag.getOutputs().at(pushed->filter_pos);
    EXPECT_EQ(pushed_filter->children.front(), inputs[2]);

    /// The header has one `x`, so the second input has no column: the builder declines.
    const ColumnsWithTypeAndName one_x{{nullptr, type, "k"}, {nullptr, type, "x"}};
    EXPECT_FALSE(ActionsDAG::createActionsForConjunction({&filter}, one_x, nullptr, &dag.getInputs()));

    /// The filter is the second `x` itself. A caller would find the first `x` by the name: the builder declines.
    EXPECT_FALSE(ActionsDAG::createActionsForConjunction({&second_x}, all_inputs, nullptr, &dag.getInputs()));
}
