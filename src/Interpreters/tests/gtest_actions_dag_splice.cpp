#include <gtest/gtest.h>

#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/ActionsDAG.h>

using namespace DB;

/// `splice` binds by node. Equal names of the inputs and the outputs must not decide the binding.
TEST(ActionsDAGSplice, BindsEqualNamesByNode)
{
    const auto type = DB::make_intrusive<DataTypeUInt64>();

    ActionsDAG first;
    const auto * a = &first.addInput("a", type);
    const auto * b = &first.addInput("b", type);
    const auto * second_a = &first.addInput("a", type);
    first.getOutputs() = {a, b, second_a, a};

    ActionsDAG second;
    const auto * reads_second_a = &second.addInput("a", type);
    const auto * reads_a = &second.addInput("a", type);
    const auto * imported = &second.addInput("c", type);
    const auto * alias_of_second_a = &second.addAlias(*reads_second_a, "s");
    const auto * alias_of_a = &second.addAlias(*reads_a, "f");

    /// The second DAG reads the positions 2 and 3 of the first one. The positions 0 and 1 pass.
    const ActionsDAG::NodeMapping substitutions{{reads_second_a, second_a}, {reads_a, a}};
    first.splice(std::move(second), substitutions, {alias_of_second_a, alias_of_a, reads_a, imported, a, b});

    EXPECT_EQ(alias_of_second_a->children.front(), second_a);
    EXPECT_EQ(alias_of_a->children.front(), a);
    EXPECT_EQ(first.getInputs(), (ActionsDAG::NodeRawConstPtrs{a, b, second_a, imported}));
    EXPECT_EQ(first.getOutputs(), (ActionsDAG::NodeRawConstPtrs{alias_of_second_a, alias_of_a, a, imported, a, b}));
    EXPECT_EQ(first.getNodes().size(), 6);
}
