#include <gtest/gtest.h>

#include <Columns/ColumnNothing.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>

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
