#include <gtest/gtest.h>

#include <Core/Block.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>

using namespace DB;

namespace
{

Block makeBlock()
{
    return Block{
        {DB::make_intrusive<DataTypeUInt8>(), "x"},
        {DB::make_intrusive<DataTypeUInt8>(), "y"},
        {DB::make_intrusive<DataTypeString>(), "x"}};
}

}

/// A lookup by name finds the other column with this name after one of them is erased.
TEST(BlockRepeatedNames, EraseOneOfTheColumns)
{
    Block block = makeBlock();

    block.erase(0);
    ASSERT_TRUE(block.has("x"));
    ASSERT_EQ(block.getPositionByName("x"), 1);
    ASSERT_EQ(block.getByName("x").type->getName(), "String");

    block.erase("x");
    ASSERT_FALSE(block.has("x"));
    ASSERT_EQ(block.getPositionByName("y"), 0);
}

TEST(BlockRepeatedNames, EraseColumnBetweenThem)
{
    Block block = makeBlock();

    block.erase(1);
    ASSERT_EQ(block.getPositionByName("x"), 0);
}
