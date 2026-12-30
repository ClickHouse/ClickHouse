#include <gtest/gtest.h>

#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>

using namespace DB;

TEST(ColumnNullable, NothingRowsAreNull)
{
    auto column = ColumnNullable::create(ColumnNothing::create(2), ColumnUInt8::create(2, static_cast<UInt8>(0)));
    EXPECT_TRUE(column->isNullAt(0));
    EXPECT_TRUE(column->isNullAt(1));

    auto without_null_map = ColumnNullable::create(ColumnNothing::create(0));
    ASSERT_TRUE(without_null_map->dropNullMapIfNoNulls());
    without_null_map->getNestedColumnNoMaterialize().insertManyDefaults(2);
    without_null_map->materializeNullMap();
    EXPECT_TRUE(without_null_map->isNullAt(0));
    EXPECT_TRUE(without_null_map->isNullAt(1));
}

TEST(ColumnNullable, NothingRowsInsertedFromNotNullableAreNull)
{
    auto source = ColumnNothing::create(3);
    auto column = ColumnNullable::create(ColumnNothing::create(0));
    column->insertFromNotNullable(*source, 0);
    column->insertRangeFromNotNullable(*source, 0, 2);
    column->insertManyFromNotNullable(*source, 1, 2);
    column->insertData("", 0);
    ASSERT_EQ(column->size(), 6);
    for (size_t i = 0; i < column->size(); ++i)
        EXPECT_TRUE(column->isNullAt(i));
}

TEST(ColumnNullable, NothingUninitializedColumnIsNull)
{
    auto column = make_intrusive<DataTypeNullable>(make_intrusive<DataTypeNothing>())->createUninitializedColumnWithSize(42);
    ASSERT_EQ(column->size(), 42);
    for (size_t i = 0; i < column->size(); ++i)
        EXPECT_TRUE(column->isNullAt(i));
}
