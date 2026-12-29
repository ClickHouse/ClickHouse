#include <Interpreters/validateParameterizedViewSchema.h>

#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeString.h>
#include <Storages/ColumnsDescription.h>

#include <gtest/gtest.h>

using namespace DB;

TEST(ValidateParameterizedViewSchema, EmptyDeclaredColumnsDoesNotThrow)
{
    NamesAndTypesList actual = {{"n", make_intrusive<DataTypeUInt64>()}};
    ColumnsDescription declared;
    EXPECT_NO_THROW(validateParameterizedViewSchema("test_view", actual, declared));
}

TEST(ValidateParameterizedViewSchema, MatchingSchemaDoesNotThrow)
{
    NamesAndTypesList actual = {
        {"n", make_intrusive<DataTypeUInt64>()},
        {"s", make_intrusive<DataTypeString>()},
    };
    ColumnsDescription declared;
    declared.add(ColumnDescription("n", make_intrusive<DataTypeUInt64>()));
    declared.add(ColumnDescription("s", make_intrusive<DataTypeString>()));
    EXPECT_NO_THROW(validateParameterizedViewSchema("test_view", actual, declared));
}

TEST(ValidateParameterizedViewSchema, ColumnCountMismatchThrows)
{
    NamesAndTypesList actual = {{"n", make_intrusive<DataTypeUInt64>()}};
    ColumnsDescription declared;
    declared.add(ColumnDescription("n", make_intrusive<DataTypeUInt64>()));
    declared.add(ColumnDescription("s", make_intrusive<DataTypeString>()));
    EXPECT_THROW(validateParameterizedViewSchema("test_view", actual, declared), Exception);
}

TEST(ValidateParameterizedViewSchema, ColumnNameMismatchThrows)
{
    NamesAndTypesList actual = {{"x", make_intrusive<DataTypeUInt64>()}};
    ColumnsDescription declared;
    declared.add(ColumnDescription("n", make_intrusive<DataTypeUInt64>()));
    EXPECT_THROW(validateParameterizedViewSchema("test_view", actual, declared), Exception);
}

TEST(ValidateParameterizedViewSchema, ColumnTypeMismatchThrows)
{
    NamesAndTypesList actual = {{"n", make_intrusive<DataTypeString>()}};
    ColumnsDescription declared;
    declared.add(ColumnDescription("n", make_intrusive<DataTypeUInt64>()));
    EXPECT_THROW(validateParameterizedViewSchema("test_view", actual, declared), Exception);
}

TEST(ValidateParameterizedViewSchema, SingleColumnMatchDoesNotThrow)
{
    NamesAndTypesList actual = {{"n", make_intrusive<DataTypeUInt64>()}};
    ColumnsDescription declared;
    declared.add(ColumnDescription("n", make_intrusive<DataTypeUInt64>()));
    EXPECT_NO_THROW(validateParameterizedViewSchema("test_view", actual, declared));
}
