#include <Columns/ColumnConst.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnsNumber.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/Utils.h>

#include <limits>

#include <gtest/gtest.h>

using namespace DB;

namespace
{

struct Value
{
    DataTypePtr type;
    ColumnPtr column;
    size_t row = 0;
};

/// The value is in the last row, after some other rows, so that the rows of the two sides are different.
Value makeValue(const String & type_name, const Field & field, size_t rows_before = 0)
{
    auto type = DataTypeFactory::instance().get(type_name);
    auto column = type->createColumn();
    for (size_t i = 0; i < rows_before; ++i)
        column->insertDefault();
    column->insert(field);
    return {type, std::move(column), rows_before};
}

bool isSame(const Value & lhs, const Value & rhs)
{
    const bool result = isSameValue(*lhs.column, *lhs.type, lhs.row, *rhs.column, *rhs.type, rhs.row);
    /// The relation is symmetric.
    EXPECT_EQ(result, isSameValue(*rhs.column, *rhs.type, rhs.row, *lhs.column, *lhs.type, lhs.row));
    return result;
}

bool isSame(const String & lhs_type, const Field & lhs, const String & rhs_type, const Field & rhs)
{
    return isSame(makeValue(lhs_type, lhs), makeValue(rhs_type, rhs, 2));
}

Field makeArray(std::initializer_list<Field> values)
{
    return Array(values.begin(), values.end());
}

Field makeTuple(std::initializer_list<Field> values)
{
    return Tuple(values.begin(), values.end());
}

}

TEST(IsSameValue, Integers)
{
    EXPECT_TRUE(isSame("UInt8", UInt64(1), "Int32", Int64(1)));
    EXPECT_TRUE(isSame("Int8", Int64(-1), "Int256", Int256(-1)));
    EXPECT_TRUE(isSame("UInt64", std::numeric_limits<UInt64>::max(), "UInt128", UInt128(std::numeric_limits<UInt64>::max())));
    EXPECT_FALSE(isSame("UInt8", UInt64(255), "Int8", Int64(-1)));
    EXPECT_FALSE(isSame("UInt64", std::numeric_limits<UInt64>::max(), "Int64", Int64(-1)));
    EXPECT_FALSE(isSame("UInt16", UInt64(1), "UInt16", UInt64(2)));
}

TEST(IsSameValue, Floats)
{
    const Float64 nan = std::numeric_limits<Float64>::quiet_NaN();

    EXPECT_TRUE(isSame("Float64", Float64(1.5), "Float64", Float64(1.5)));
    EXPECT_FALSE(isSame("Float64", Float64(0.0), "Float64", Float64(-0.0)));
    EXPECT_FALSE(isSame("Float32", Float64(0.0), "Float32", Float64(-0.0)));
    EXPECT_FALSE(isSame("BFloat16", Float64(0.0), "BFloat16", Float64(-0.0)));

    /// The same type: a NaN is the same value only with the same bits.
    EXPECT_TRUE(isSame("Float64", nan, "Float64", nan));
    EXPECT_FALSE(isSame("Float64", nan, "Float64", -nan));

    /// Other floating point types.
    EXPECT_TRUE(isSame("Float32", Float64(0.5), "Float64", Float64(0.5)));
    EXPECT_TRUE(isSame("BFloat16", Float64(1.0), "Float32", Float64(1.0)));
    EXPECT_TRUE(isSame("BFloat16", Float64(-2.0), "Float64", Float64(-2.0)));
    EXPECT_FALSE(isSame("Float32", Float64(0.1), "Float64", Float64(0.1)));
    EXPECT_FALSE(isSame("Float32", Float64(0.0), "Float64", Float64(-0.0)));
    EXPECT_FALSE(isSame("Float32", nan, "Float64", nan));
    EXPECT_FALSE(isSame("BFloat16", nan, "Float32", nan));

    /// An integer and a floating point number are other values.
    EXPECT_FALSE(isSame("UInt8", UInt64(1), "Float64", Float64(1.0)));
}

TEST(IsSameValue, Nullable)
{
    EXPECT_TRUE(isSame("Nullable(UInt8)", Null(), "Nullable(Int64)", Null()));
    EXPECT_TRUE(isSame("Nullable(UInt8)", UInt64(1), "Int64", Int64(1)));
    EXPECT_TRUE(isSame("Nullable(String)", String("a"), "String", String("a")));
    EXPECT_FALSE(isSame("Nullable(UInt8)", Null(), "UInt8", UInt64(0)));
    EXPECT_FALSE(isSame("Nullable(UInt8)", Null(), "Nullable(UInt8)", UInt64(0)));
}

TEST(IsSameValue, LowCardinality)
{
    EXPECT_TRUE(isSame("LowCardinality(String)", String("a"), "String", String("a")));
    EXPECT_TRUE(isSame("LowCardinality(Nullable(String))", Null(), "Nullable(String)", Null()));
    EXPECT_TRUE(isSame("LowCardinality(UInt8)", UInt64(3), "LowCardinality(Nullable(Int32))", Int64(3)));
    EXPECT_FALSE(isSame("LowCardinality(String)", String("a"), "LowCardinality(String)", String("b")));
    EXPECT_FALSE(isSame("LowCardinality(Nullable(String))", Null(), "String", String("")));
}

TEST(IsSameValue, Const)
{
    auto value = makeValue("UInt32", UInt64(7), 3);
    Value constant{value.type, ColumnConst::create(value.column->cut(3, 1), 10), 5};
    EXPECT_TRUE(isSame(constant, makeValue("Int8", Int64(7), 1)));
    EXPECT_FALSE(isSame(constant, makeValue("Int8", Int64(8), 1)));
}

TEST(IsSameValue, Sparse)
{
    /// 100 rows, with the value 5 in row 50 and the default value in the other rows.
    auto type = DataTypeFactory::instance().get("UInt64");
    auto values = type->createColumn();
    values->insertDefault();
    values->insert(UInt64(5));
    auto offsets = ColumnUInt64::create();
    offsets->insertValue(50);

    Value sparse_value{type, ColumnSparse::create(std::move(values), std::move(offsets), 100), 50};
    ASSERT_TRUE(typeid_cast<const ColumnSparse *>(sparse_value.column.get()));
    Value sparse_default{type, sparse_value.column, 10};

    EXPECT_TRUE(isSame(sparse_value, makeValue("Int32", Int64(5))));
    EXPECT_TRUE(isSame(sparse_default, makeValue("Int32", Int64(0))));
    EXPECT_FALSE(isSame(sparse_value, sparse_default));
}

TEST(IsSameValue, Array)
{
    EXPECT_TRUE(isSame("Array(UInt8)", makeArray({UInt64(1), UInt64(2)}), "Array(Int64)", makeArray({Int64(1), Int64(2)})));
    EXPECT_TRUE(isSame("Array(UInt8)", makeArray({}), "Array(String)", makeArray({})));
    EXPECT_TRUE(isSame("Array(Nullable(UInt8))", makeArray({Null()}), "Array(Nullable(Int8))", makeArray({Null()})));
    EXPECT_FALSE(isSame("Array(UInt8)", makeArray({UInt64(1)}), "Array(UInt8)", makeArray({UInt64(1), UInt64(1)})));
    EXPECT_FALSE(isSame("Array(Float64)", makeArray({Float64(0.0)}), "Array(Float64)", makeArray({Float64(-0.0)})));
    EXPECT_FALSE(isSame("Array(UInt8)", makeArray({UInt64(1)}), "UInt8", UInt64(1)));
}

TEST(IsSameValue, Tuple)
{
    EXPECT_TRUE(isSame("Tuple(UInt8, String)", makeTuple({UInt64(1), String("a")}), "Tuple(Int64, String)", makeTuple({Int64(1), String("a")})));
    EXPECT_FALSE(isSame("Tuple(UInt8, String)", makeTuple({UInt64(1), String("a")}), "Tuple(UInt8, String)", makeTuple({UInt64(1), String("b")})));
    EXPECT_FALSE(isSame("Tuple(UInt8)", makeTuple({UInt64(1)}), "Tuple(UInt8, UInt8)", makeTuple({UInt64(1), UInt64(1)})));
    EXPECT_FALSE(isSame("Tuple(Float32)", makeTuple({Float64(0.0)}), "Tuple(Float32)", makeTuple({Float64(-0.0)})));
}

TEST(IsSameValue, Map)
{
    const Field lhs = Map{makeTuple({UInt64(1), String("a")}), makeTuple({UInt64(2), String("b")})};
    const Field rhs = Map{makeTuple({Int64(1), String("a")}), makeTuple({Int64(2), String("b")})};
    const Field other = Map{makeTuple({Int64(1), String("a")}), makeTuple({Int64(2), String("c")})};
    const Field shorter = Map{makeTuple({Int64(1), String("a")})};

    EXPECT_TRUE(isSame("Map(UInt8, String)", lhs, "Map(Int32, String)", rhs));
    EXPECT_FALSE(isSame("Map(UInt8, String)", lhs, "Map(Int32, String)", other));
    EXPECT_FALSE(isSame("Map(UInt8, String)", lhs, "Map(Int32, String)", shorter));
}

TEST(IsSameValue, Variant)
{
    EXPECT_TRUE(isSame("Variant(String, UInt64)", UInt64(1), "Variant(String, UInt64)", UInt64(1)));
    EXPECT_TRUE(isSame("Variant(String, UInt64)", String("a"), "Variant(String, UInt64)", String("a")));
    EXPECT_TRUE(isSame("Variant(String, UInt64)", Null(), "Variant(String, UInt64)", Null()));
    EXPECT_FALSE(isSame("Variant(String, UInt64)", UInt64(1), "Variant(String, UInt64)", UInt64(2)));
    EXPECT_FALSE(isSame("Variant(String, UInt64)", UInt64(1), "Variant(String, UInt64)", Null()));

    /// The discriminators depend on the list of the types.
    EXPECT_FALSE(isSame("Variant(String, UInt64)", UInt64(1), "Variant(Int8, String, UInt64)", UInt64(1)));
}

TEST(IsSameValue, Dynamic)
{
    EXPECT_TRUE(isSame("Dynamic", UInt64(1), "Dynamic", UInt64(1)));
    EXPECT_TRUE(isSame("Dynamic", String("a"), "Dynamic(max_types=2)", String("a")));
    EXPECT_TRUE(isSame("Dynamic", Null(), "Dynamic", Null()));
    EXPECT_FALSE(isSame("Dynamic", UInt64(1), "Dynamic", UInt64(2)));
    EXPECT_FALSE(isSame("Dynamic", UInt64(1), "Dynamic", Null()));

    /// A value of another type is another value.
    EXPECT_FALSE(isSame("Dynamic", UInt64(1), "Dynamic", Int64(1)));
    EXPECT_FALSE(isSame("Dynamic", UInt64(1), "Dynamic", String("1")));

    /// A value in the shared variant is compared by its binary form, which has its type and the bits of its value.
    EXPECT_TRUE(isSame("Dynamic(max_types=0)", UInt64(1), "Dynamic(max_types=0)", UInt64(1)));
    EXPECT_TRUE(isSame("Dynamic(max_types=0)", UInt64(1), "Dynamic", UInt64(1)));
    EXPECT_FALSE(isSame("Dynamic(max_types=0)", UInt64(1), "Dynamic(max_types=0)", UInt64(2)));
    EXPECT_FALSE(isSame("Dynamic(max_types=0)", UInt64(1), "Dynamic(max_types=0)", Int64(1)));
    EXPECT_FALSE(isSame("Dynamic(max_types=0)", Float64(0.0), "Dynamic(max_types=0)", Float64(-0.0)));
}

TEST(IsSameValue, Scalars)
{
    EXPECT_TRUE(isSame("String", String("abc"), "String", String("abc")));
    EXPECT_FALSE(isSame("String", String("abc"), "String", String("abd")));
    EXPECT_TRUE(isSame("FixedString(2)", String("ab"), "FixedString(2)", String("ab")));
    EXPECT_FALSE(isSame("String", String("ab"), "FixedString(2)", String("ab")));

    EXPECT_TRUE(isSame("Decimal(10, 2)", DecimalField<Decimal64>(150, 2), "Decimal(10, 2)", DecimalField<Decimal64>(150, 2)));
    EXPECT_FALSE(isSame("Decimal(10, 2)", DecimalField<Decimal64>(150, 2), "Decimal(10, 2)", DecimalField<Decimal64>(151, 2)));
    EXPECT_FALSE(isSame("Decimal(10, 2)", DecimalField<Decimal64>(150, 2), "Decimal(10, 3)", DecimalField<Decimal64>(1500, 3)));
    EXPECT_FALSE(isSame("Decimal(9, 2)", DecimalField<Decimal32>(150, 2), "Decimal(18, 2)", DecimalField<Decimal64>(150, 2)));

    EXPECT_TRUE(isSame("Date", UInt64(10), "Date", UInt64(10)));
    EXPECT_FALSE(isSame("Date", UInt64(10), "Date32", Int64(10)));
    /// The time zone is not a part of the value.
    EXPECT_TRUE(isSame("DateTime('UTC')", UInt64(1000), "DateTime('Asia/Tokyo')", UInt64(1000)));
    EXPECT_FALSE(isSame("DateTime('UTC')", UInt64(1000), "DateTime('UTC')", UInt64(1001)));

    EXPECT_TRUE(isSame("Enum8('a' = 1, 'b' = 2)", Int64(2), "Enum8('a' = 1, 'b' = 2)", Int64(2)));
    EXPECT_FALSE(isSame("Enum8('a' = 1, 'b' = 2)", Int64(2), "Enum8('a' = 1, 'c' = 2)", Int64(2)));

    EXPECT_TRUE(isSame("UUID", UUID(UInt128(42)), "UUID", UUID(UInt128(42))));
    EXPECT_FALSE(isSame("UUID", UUID(UInt128(42)), "UInt128", UInt128(42)));
    EXPECT_TRUE(isSame("IPv4", IPv4(1), "IPv4", IPv4(1)));
    EXPECT_FALSE(isSame("IPv4", IPv4(1), "UInt32", UInt64(1)));
    EXPECT_TRUE(isSame("IntervalDay", Int64(3), "IntervalDay", Int64(3)));
    EXPECT_FALSE(isSame("IntervalDay", Int64(3), "IntervalHour", Int64(3)));

    /// `Bool` is `UInt8` with a custom name. The callers compare the types.
    EXPECT_TRUE(isSame("Bool", true, "UInt8", UInt64(1)));
}
