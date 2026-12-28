#include <gtest/gtest.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnString.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/ActionsDAG.h>
#include <Interpreters/ExpressionActions.h>

using namespace DB;

TEST(ExpressionActions, MaterializationIsLocalToTheCall)
{
    tryRegisterFunctions();
    const auto type = DB::make_intrusive<DataTypeString>();
    const Block header{ColumnWithTypeAndName(type, "s"), ColumnWithTypeAndName(type, "suffix")};
    ActionsDAG dag;
    const auto & s = dag.addInput("s", type);
    const auto & suffix = dag.addInput("suffix", type);
    const auto & joined = dag.addFunction(FunctionFactory::instance().get("concat", getContext().context), {&s, &suffix}, "joined");
    dag.getOutputs() = {&joined, &s};
    ExpressionActions actions(std::move(dag));

    auto values = ColumnString::create();
    values->insert("x");
    ColumnPtr replicated = ColumnReplicated::create(ColumnPtr(std::move(values)), ColumnUInt8::create(2, UInt8{0}));
    auto suffixes = ColumnString::create();
    suffixes->insert("a");
    suffixes->insert("b");
    size_t rows = 2;
    auto result = actions.executeOnColumns({replicated, std::move(suffixes)}, header, actions.getInputPositions(header), rows);
    ASSERT_EQ(result.size(), 2);
    EXPECT_EQ(result[0]->getDataAt(0), "xa");
    EXPECT_EQ(result[0]->getDataAt(1), "xb");
    EXPECT_EQ(result[1], replicated);
}

TEST(ExpressionActions, SplitsOnlyReferencedStringsAfterSelectiveFilter)
{
    tryRegisterFunctions();
    const auto type = DB::make_intrusive<DataTypeString>();
    const Block header{ColumnWithTypeAndName(type, "s")};
    ActionsDAG dag;
    const auto & s = dag.addInput("s", type);
    const auto & split = dag.addFunction(FunctionFactory::instance().get("splitByWhitespace", getContext().context), {&s}, "words");
    dag.getOutputs() = {&split};
    ExpressionActions actions(std::move(dag));

    auto values = ColumnString::create();
    values->insertManyDefaults(7);
    values->insert("two words");
    ColumnPtr input = ColumnReplicated::create(ColumnPtr(std::move(values)), ColumnUInt8::create(2, UInt8{7}));
    size_t rows = 2;
    auto result = actions.executeOnColumns({input}, header, actions.getInputPositions(header), rows);
    const auto & words = assert_cast<const ColumnReplicated &>(*result.front());
    ASSERT_EQ(words.getNestedColumn()->size(), 1);
    EXPECT_EQ(words.getIndexes().getIndexAt(1), 0);
    EXPECT_EQ(words[1], Field(Array{"two", "words"}));
}

TEST(ExpressionActions, ArrayJoinKeepsSharedIndexesAcrossInputsAndResults)
{
    const auto type = DB::make_intrusive<DataTypeString>();
    const auto array_type = DB::make_intrusive<DataTypeArray>(DB::make_intrusive<DataTypeUInt8>());
    const Block header{
        ColumnWithTypeAndName(type, "s"), ColumnWithTypeAndName(array_type, "arr"), ColumnWithTypeAndName(type, "extra")};
    ActionsDAG dag;
    const auto & s = dag.addInput("s", type);
    const auto & arr = dag.addInput("arr", array_type);
    const auto & element = dag.addArrayJoin(arr, "element");
    dag.getOutputs() = {&s, &element};
    ExpressionActionsSettings settings;
    settings.enable_lazy_columns_replication = true;
    ExpressionActions actions(std::move(dag), settings);

    /// `s` is an action result and `extra` passes through as an unused input.
    const ColumnPtr indexes = ColumnUInt8::create(2, UInt8{0});
    auto make_column = [&](const String & value)
    {
        auto data = ColumnString::create();
        data->insert(value);
        return ColumnReplicated::create(std::move(data), indexes);
    };
    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->getData() = {1, 3};
    const ColumnPtr arrays = ColumnArray::create(ColumnUInt8::create(3, UInt8{1}), std::move(offsets));
    size_t rows = 2;
    const auto result = actions.executeOnColumns(
        {make_column("a"), arrays, make_column("b")}, header, actions.getInputPositions(header), rows);
    ASSERT_EQ(rows, 3);
    ASSERT_EQ(result.size(), 3);
    const auto & first = assert_cast<const ColumnReplicated &>(*result[0]);
    const auto & extra = assert_cast<const ColumnReplicated &>(*result[2]);
    EXPECT_EQ(first.getIndexesColumn(), extra.getIndexesColumn());
    EXPECT_EQ(first.getDataAt(2), "a");
    EXPECT_EQ(extra.getDataAt(2), "b");
}
