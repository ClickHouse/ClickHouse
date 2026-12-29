#include <gtest/gtest.h>

#include <Core/Block.h>
#include <DataTypes/DataTypesNumber.h>
#include <Processors/QueryPlan/LimitStep.h>
#include <Processors/QueryPlan/SortingStep.h>
#include <Common/Exception.h>

using namespace DB;

namespace DB::ErrorCodes
{
extern const int NOT_FOUND_COLUMN_IN_BLOCK;
}

namespace
{

using Positions = VectorWithMemoryTracking<size_t>;

SharedHeader makeHeader(const Names & names)
{
    Block header;
    for (const auto & name : names)
        header.insert(ColumnWithTypeAndName(make_intrusive<DataTypeUInt64>(), name));
    return std::make_shared<const Block>(std::move(header));
}

SortDescription sortBy(const Names & names)
{
    SortDescription description;
    for (const auto & name : names)
        description.emplace_back(name, -1, 1);
    return description;
}

Positions positions(const PositionalSortDescription & description)
{
    Positions result;
    for (const auto & column : description)
        result.push_back(column.column_number);
    return result;
}

}

TEST(PositionalSortSteps, SortingFollowsItsColumnsToNewHeader)
{
    SortingStep step(makeHeader({"a", "b", "c"}), sortBy({"c", "a"}), /*limit_=*/ 0, SortingStep::Settings(8192));
    step.convertToFinishSorting(sortBy({"c"}), /*use_buffering_=*/ false, /*apply_virtual_row_conversions_=*/ false);
    step.setPartitionByDescription(sortBy({"a"}));
    EXPECT_EQ(positions(step.getPositionalSortDescription()), (Positions{2, 0}));

    step.updateInputHeader(makeHeader({"c", "x", "b", "a"}));
    EXPECT_EQ(positions(step.getPositionalSortDescription()), (Positions{0, 3}));
    EXPECT_EQ(step.getSortDescription(), sortBy({"c", "a"}));
    EXPECT_EQ(step.getPartitionByDescription(), sortBy({"a"}));
    EXPECT_EQ(step.getUnneededColumns({0, 1, 2, 3}).front(), (Positions{1, 2}));
}

TEST(PositionalSortSteps, LimitWithTiesFollowsItsColumnsToNewHeader)
{
    LimitStep step(makeHeader({"a", "b"}), 10, 0, /*always_read_till_end_=*/ false, /*with_ties_=*/ true, sortBy({"b"}));
    EXPECT_EQ(positions(step.getPositionalTiesDescription()), (Positions{1}));

    step.updateInputHeader(makeHeader({"b", "a"}));
    EXPECT_EQ(positions(step.getPositionalTiesDescription()), (Positions{0}));
    EXPECT_EQ(step.getTiesDescription(), sortBy({"b"}));
}

TEST(PositionalSortSteps, SortingUsesFirstColumnOfName)
{
    SortingStep step(makeHeader({"x", "a", "a"}), sortBy({"a"}), /*limit_=*/ 0, SortingStep::Settings(8192));
    EXPECT_EQ(positions(step.getPositionalSortDescription()), (Positions{1}));
    EXPECT_EQ(step.getUnneededColumns({0, 1, 2}).front(), (Positions{0, 2}));
}

TEST(PositionalSortSteps, SortingKeepsFillDescription)
{
    auto description = sortBy({"a", "b"});
    description[1].with_fill = true;
    description[1].alias = "b_alias";
    description[1].fill_description.fill_step = Int64(-2);

    SortingStep step(makeHeader({"a", "b"}), description, /*limit_=*/ 0, SortingStep::Settings(8192));
    step.updateInputHeader(makeHeader({"b", "a"}));

    const auto restored = step.getSortDescription();
    EXPECT_FALSE(restored[0].with_fill);
    EXPECT_TRUE(restored[1].with_fill);
    EXPECT_EQ(restored[1].alias, "b_alias");
    EXPECT_EQ(restored[1].fill_description.fill_step, Field(Int64(-2)));
}

TEST(PositionalSortSteps, HeaderWithoutSortColumnThrows)
{
    SortingStep step(makeHeader({"a", "b"}), sortBy({"b"}), /*limit_=*/ 0, SortingStep::Settings(8192));
    try
    {
        step.updateInputHeader(makeHeader({"a"}));
        FAIL() << "The header has no sort column";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::NOT_FOUND_COLUMN_IN_BLOCK);
    }
}
