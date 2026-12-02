#include <gtest/gtest.h>

#include <Columns/ColumnConst.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnTuple.h>
#include <Common/assert_cast.h>
#include <Common/tests/gtest_global_context.h>
#include <Common/tests/gtest_global_register.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
#include <DataTypes/DataTypesNumber.h>
#include <Functions/FunctionFactory.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Merges/Algorithms/MergeTreeReadInfo.h>
#include <Processors/Transforms/FilterSortedStreamByRange.h>

namespace DB
{

namespace
{

Field makeId(UInt64 value)
{
    return Tuple{value / 1000, UUID{UInt128{value % 1000}}};
}

enum class RangeMode
{
    Ordinary,
    WideDictionary,
    VirtualRow,
    ConstantKey,
    Cancelled,
};

struct RangeCase
{
    const char * name;
    std::optional<UInt64> lower;
    std::optional<UInt64> upper;
    UInt64 first;
    UInt64 last;
    RangeMode mode = RangeMode::Ordinary;
};

void checkRange(const RangeCase & test)
{
    SCOPED_TRACE(test.name);
    const auto id_type = std::make_shared<DataTypeTuple>(DataTypes{
        std::make_shared<DataTypeUInt64>(), std::make_shared<DataTypeLowCardinality>(std::make_shared<DataTypeUUID>())});
    const auto value_type = std::make_shared<DataTypeUInt64>();
    const auto header = std::make_shared<const Block>(Block{
        {id_type->createColumn(), id_type, "id"}, {value_type->createColumn(), value_type, "value"}});
    ActionsDAG dag(header->getColumnsWithTypeAndName());
    const auto add_function = [&](const char * name, ActionsDAG::NodeRawConstPtrs arguments) -> const ActionsDAG::Node &
    {
        return dag.addFunction(FunctionFactory::instance().get(name, getContext().context), std::move(arguments), {});
    };
    const auto & key_tuple = add_function("tuple", {dag.getInputs()[0]});
    const auto add_comparison = [&](const char * name, const char * constant_name, UInt64 bound) -> const ActionsDAG::Node *
    {
        const auto & constant = dag.addColumn(id_type->createColumnConst(1, makeId(bound)), id_type, constant_name);
        const auto & bound_tuple = add_function("tuple", {&constant});
        return &add_function(name, {&key_tuple, &bound_tuple});
    };
    const auto * lower_test = test.lower ? add_comparison("greater", "lower", *test.lower) : nullptr;
    const auto * upper_test = test.upper ? add_comparison("lessOrEquals", "upper", *test.upper) : nullptr;
    const auto * filter = lower_test ? lower_test : upper_test;
    if (lower_test && upper_test)
        filter = &add_function("and", {lower_test, upper_test});
    dag.getOutputs() = {filter, dag.getInputs()[0], dag.getInputs()[1]};
    const auto filter_name = filter->result_name;
    auto predicate = std::make_shared<ExpressionActions>(std::move(dag));

    const auto make_bound = [&](const std::optional<UInt64> & bound) -> ColumnPtr
    {
        if (!bound)
            return {};
        auto column = id_type->createColumn();
        column->insert(makeId(*bound));
        return column;
    };
    auto lower = make_bound(test.lower);
    auto upper = make_bound(test.upper);
    const size_t rows = test.last - test.first + 1;
    auto ids = id_type->createColumn();
    auto values = value_type->createColumn();
    std::vector<UInt64> expected;
    const bool virtual_row = test.mode == RangeMode::VirtualRow;
    const bool constant_key = test.mode == RangeMode::ConstantKey;
    const bool cancelled = test.mode == RangeMode::Cancelled;
    for (UInt64 value = test.first; value <= test.last; ++value)
    {
        const auto id = constant_key ? test.first : value;
        ids->insert(makeId(id));
        values->insert(value);
        const bool in_range = (!test.lower || id > *test.lower) && (!test.upper || id <= *test.upper);
        if (!cancelled && (virtual_row || in_range))
            expected.push_back(value);
    }

    if (test.mode == RangeMode::WideDictionary)
    {
        const auto & key = assert_cast<const ColumnLowCardinality &>(assert_cast<const ColumnTuple &>(*ids).getColumn(1));
        const auto & bound = assert_cast<const ColumnLowCardinality &>(assert_cast<const ColumnTuple &>(*lower).getColumn(1));
        ASSERT_GT(key.getIndexes().sizeOfValueIfFixed(), bound.getIndexes().sizeOfValueIfFixed());
    }

    ColumnPtr keys = constant_key ? id_type->createColumnConst(rows, makeId(test.first)) : ColumnPtr(std::move(ids));
    Chunk chunk(Columns{std::move(keys), std::move(values)}, rows);
    const auto original_columns = chunk.getColumns();
    const auto marks = std::make_shared<MarkRangesInfo>(UUID{}, "part", 4, false, MarkRanges{{0, 4}});
    marks->rows_per_mark = 8;
    chunk.getChunkInfos().add(marks);
    if (virtual_row)
        chunk.getChunkInfos().add(std::make_shared<MergeTreeReadInfo>(0, *header, nullptr));
    auto control = chunk.clone();

    FilterSortedStreamByRange expression_only(header, predicate, filter_name, true);
    FilterSortedStreamByRange direct_comparison(
        header, predicate, filter_name, true, false, FilterSortedStreamByRange::KeyRange{0, std::move(lower), std::move(upper)});
    if (cancelled)
    {
        expression_only.cancel();
        direct_comparison.cancel();
    }
    expression_only.transform(control);
    direct_comparison.transform(chunk);

    ASSERT_EQ(chunk.getNumRows(), expected.size());
    ASSERT_EQ(control.getNumRows(), expected.size());
    for (size_t row = 0; row < expected.size(); ++row)
    {
        EXPECT_EQ((*chunk.getColumns()[1])[row], Field(expected[row]));
        EXPECT_EQ((*control.getColumns()[1])[row], Field(expected[row]));
        EXPECT_EQ((*chunk.getColumns()[0])[row], (*control.getColumns()[0])[row]);
    }
    if (cancelled)
        return;

    const auto info = chunk.getChunkInfos().get<MarkRangesInfo>();
    const auto control_info = control.getChunkInfos().get<MarkRangesInfo>();
    ASSERT_TRUE(info);
    ASSERT_TRUE(control_info);
    EXPECT_EQ(info->has_dropped_rows, expected.size() != rows);
    EXPECT_EQ(info->has_dropped_rows, control_info->has_dropped_rows);
    EXPECT_EQ(info->rows_per_mark, control_info->rows_per_mark);
    EXPECT_EQ(info->rows_per_mark, !expected.empty() && expected.size() < rows ? 0 : 8);
    EXPECT_EQ(info->mark_ranges, marks->mark_ranges);
    EXPECT_EQ(info->part_name, marks->part_name);
    EXPECT_FALSE(marks->has_dropped_rows);
    EXPECT_EQ(marks->rows_per_mark, 8);
    EXPECT_EQ(isVirtualRow(chunk), virtual_row);
    if (expected.size() == rows && !virtual_row && !constant_key)
        EXPECT_EQ(chunk.getColumns(), original_columns);
}

}

TEST(FilterSortedStreamByRange, MatchesExpressionAndPreservesMarkRanges)
{
    tryRegisterFunctions();
    for (const auto & test : {
             RangeCase{"all pass, including upper equality", 10, 20, 11, 20},
             RangeCase{"all fail, including lower equality", 10, 20, 3, 10},
             RangeCase{"all fail above upper", 10, 20, 21, 30},
             RangeCase{"single row at lower", 10, 20, 10, 10},
             RangeCase{"single row at upper", 10, 20, 20, 20},
             RangeCase{"straddles both bounds", 10, 20, 5, 25},
             RangeCase{"different first tuple elements", 999, 1001, 998, 1003},
             RangeCase{"no lower bound", {}, 20, 5, 25},
             RangeCase{"no upper bound", 10, {}, 5, 25},
             RangeCase{"wider row dictionary than boundary dictionary", 5, 290, 1, 300, RangeMode::WideDictionary},
             RangeCase{"virtual row outside the range", 10, 20, 3, 3, RangeMode::VirtualRow},
             RangeCase{"constant key outside the range", 10, 20, 3, 7, RangeMode::ConstantKey},
             RangeCase{"cancelled before filtering", 10, 20, 11, 20, RangeMode::Cancelled},
         })
        checkRange(test);
}

}
