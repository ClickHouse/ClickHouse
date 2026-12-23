#include <gtest/gtest.h>

#include <Common/tests/gtest_global_register.h>

#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/ActionsDAG.h>

using namespace DB;

/// An unused arrayJoin whose name a passenger already has: the element must cross the step under another name.
TEST(ActionsDAGExtractArrayJoin, UnusedResultDoesNotShadowPassenger)
{
    tryRegisterFunctions();
    auto element_type = DB::make_intrusive<DataTypeUInt8>();
    ActionsDAG dag;
    const auto & array = dag.addInput("a", DB::make_intrusive<DataTypeArray>(element_type));
    const auto & passenger = dag.addInput("x", element_type);
    dag.addFunction(FunctionFactory::instance().get("arrayJoin", nullptr), {&array}, "x");
    dag.getOutputs() = {&passenger};

    auto res = dag.extractFirstArrayJoin();
    ASSERT_TRUE(res.has_value());
    EXPECT_NE(res->array_join_column_name, "x");

    ASSERT_EQ(res->before.getOutputs().size(), 1);
    EXPECT_EQ(res->before.getOutputs().front()->result_name, res->array_join_column_name);

    bool has_passenger = false;
    bool has_element = false;
    for (const auto * input : res->after.getInputs())
    {
        has_passenger |= input->result_name == "x";
        has_element |= input->result_name == res->array_join_column_name;
    }
    EXPECT_TRUE(has_passenger);
    EXPECT_TRUE(has_element);
    ASSERT_EQ(res->after.getOutputs().size(), 1);
    EXPECT_EQ(res->after.getOutputs().front()->result_name, "x");
}
