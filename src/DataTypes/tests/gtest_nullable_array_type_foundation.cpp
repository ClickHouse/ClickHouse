#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/getLeastSupertype.h>
#include <Functions/FunctionHelpers.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>

#include <gtest/gtest.h>

using namespace DB;

namespace
{

DataTypePtr arrayOfUInt8()
{
    return make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt8>());
}

DataTypePtr nullableArrayOfUInt8()
{
    return makeNullableAllowingArray(arrayOfUInt8());
}

/// [1, 2]
MutableColumnPtr makeArrayUInt8Column()
{
    auto values = ColumnUInt8::create();
    values->insertValue(1);
    values->insertValue(2);

    auto offsets = ColumnArray::ColumnOffsets::create();
    offsets->getData().push_back(2);

    return ColumnArray::create(std::move(values), std::move(offsets));
}

/// [1, 2], NULL, [], NULL, [3]
ColumnPtr makeNullableArrayColumn()
{
    auto column = nullableArrayOfUInt8()->createColumn();
    column->insert(Array{UInt64(1), UInt64(2)});
    column->insert(Field());
    column->insert(Array{});
    column->insert(Field());
    column->insert(Array{UInt64(3)});
    return column;
}

void expectSameRows(const IColumn & expected, const IColumn & actual)
{
    ASSERT_EQ(expected.size(), actual.size());
    for (size_t row = 0; row < expected.size(); ++row)
    {
        SCOPED_TRACE(row);
        EXPECT_EQ(expected.isNullAt(row), actual.isNullAt(row));
        EXPECT_EQ(expected[row], actual[row]);
    }
}

void expectNullableArrayColumn(const IColumn & column)
{
    ASSERT_EQ(column.getDataType(), TypeIndex::Nullable);
    EXPECT_EQ(assert_cast<const ColumnNullable &>(column).getNestedColumn().getDataType(), TypeIndex::Array);
}

}

/// `Array` keeps reporting that it cannot be inside `Nullable`. The design rests on this: while the predicate keeps its
/// meaning, no existing code path can start producing `Nullable(Array(...))` by itself, so only the explicit opt-in
/// sites can.
TEST(NullableArrayFoundation, ArrayStillCannotBeInsideNullable)
{
    EXPECT_FALSE(arrayOfUInt8()->canBeInsideNullable());
    EXPECT_FALSE(makeArrayUInt8Column()->canBeInsideNullable());
}

TEST(NullableArrayFoundation, MakeNullableRejectsArray)
{
    EXPECT_THROW(makeNullable(arrayOfUInt8()), Exception);
}

/// `makeNullableSafe` returns the type unchanged rather than throwing, which is how a `Nullable(Array)` can be silently
/// degraded to `Array`. Pinned, so that the behaviour is deliberate; the sites where it matters are audited separately.
TEST(NullableArrayFoundation, MakeNullableSafeLeavesArrayUnwrapped)
{
    auto type = arrayOfUInt8();
    EXPECT_TRUE(makeNullableSafe(type)->equals(*type));
    EXPECT_FALSE(makeNullableSafe(type)->isNullable());
}

TEST(NullableArrayFoundation, MakeNullableAllowingArrayWrapsArray)
{
    auto type = nullableArrayOfUInt8();

    ASSERT_TRUE(type->isNullable());
    EXPECT_EQ(type->getName(), "Nullable(Array(UInt8))");
    EXPECT_TRUE(removeNullable(type)->equals(*arrayOfUInt8()));
}

TEST(NullableArrayFoundation, MakeNullableAllowingArrayIsIdempotent)
{
    auto once = nullableArrayOfUInt8();
    auto twice = makeNullableAllowingArray(once);

    EXPECT_TRUE(twice->equals(*once));
}

/// The opt-in is for `Array` only; it must not become a way to wrap anything at all.
TEST(NullableArrayFoundation, MakeNullableAllowingArrayStillHonoursOtherRestrictions)
{
    EXPECT_THROW(makeNullableAllowingArray(DataTypeFactory::instance().get("Map(String, UInt8)")), Exception);
    EXPECT_THROW(makeNullableAllowingArray(DataTypeFactory::instance().get("Variant(UInt8, String)")), Exception);
}

/// The factory accepts the type name, because it reads types back from table metadata and the native protocol.
/// `allow_experimental_nullable_array_type` is enforced where a query introduces the type, by `validateDataType`.
TEST(NullableArrayFoundation, FactoryAcceptsTheTypeName)
{
    EXPECT_TRUE(DataTypeFactory::instance().get("Nullable(Array(UInt8))")->equals(*nullableArrayOfUInt8()));
    EXPECT_EQ(DataTypeFactory::instance().get("Tuple(Nullable(Array(UInt8)))")->getName(), "Tuple(Nullable(Array(UInt8)))");
    EXPECT_EQ(
        DataTypeFactory::instance().get("Array(Nullable(Array(Nullable(UInt8))))")->getName(),
        "Array(Nullable(Array(Nullable(UInt8))))");
    EXPECT_THROW((void)DataTypeFactory::instance().get("Nullable(Map(String, UInt8))"), Exception);
}

TEST(NullableArrayFoundation, Predicates)
{
    const auto & factory = DataTypeFactory::instance();

    EXPECT_TRUE(isNullableArray(*nullableArrayOfUInt8()));
    EXPECT_FALSE(isNullableArray(*arrayOfUInt8()));
    EXPECT_FALSE(isNullableArray(*factory.get("Nullable(UInt8)")));
    EXPECT_FALSE(isNullableArray(*factory.get("Array(Nullable(Array(UInt8)))")));

    EXPECT_TRUE(hasNullableArray(*nullableArrayOfUInt8()));
    EXPECT_TRUE(hasNullableArray(*factory.get("Array(Nullable(Array(UInt8)))")));
    EXPECT_TRUE(hasNullableArray(*factory.get("Tuple(a UInt8, b Nullable(Array(String)))")));
    EXPECT_TRUE(hasNullableArray(*factory.get("Map(String, Nullable(Array(UInt8)))")));
    EXPECT_FALSE(hasNullableArray(*factory.get("Array(Nullable(UInt8))")));
    EXPECT_FALSE(hasNullableArray(*factory.get("Nullable(Tuple(a Array(UInt8)))")));
}

/// A rewrite of the children of a `Nullable(Array)` keeps it one, because the original was built through the door.
TEST(NullableArrayFoundation, CloneWithChildrenKeepsNullableArray)
{
    auto type = nullableArrayOfUInt8();
    DataTypePtr array_of_uint16 = make_intrusive<DataTypeArray>(make_intrusive<DataTypeUInt16>());

    auto cloned = type->cloneWithChildren({array_of_uint16});
    EXPECT_EQ(cloned->getName(), "Nullable(Array(UInt16))");
}

/// A `Nullable(Array)` column and its type must agree, since the two are built through independent doors.
TEST(NullableArrayFoundation, TypeCreatesMatchingColumn)
{
    auto type = nullableArrayOfUInt8();
    auto column = type->createColumn();

    expectNullableArrayColumn(*column);
    EXPECT_TRUE(column->empty());

    expectNullableArrayColumn(*type->createColumnConstWithDefaultValue(3)->convertToFullColumnIfConst());
}

TEST(NullableArrayFoundation, DefaultValueIsNull)
{
    auto type = nullableArrayOfUInt8();
    auto column = type->createColumn();
    type->insertDefaultInto(*column);

    ASSERT_EQ(column->size(), 1u);
    EXPECT_TRUE(column->isNullAt(0));
}

/// The column-side door: the ordinary `create` keeps rejecting a `ColumnArray`, so that a code path whose result type
/// is `Array(T)` cannot return a `Nullable` column by accident.
TEST(NullableArrayFoundation, ColumnNullableCreateRejectsArray)
{
    auto null_map = ColumnUInt8::create();
    null_map->insertValue(0);
    EXPECT_THROW(ColumnNullable::create(makeArrayUInt8Column(), std::move(null_map)), Exception);
    EXPECT_THROW(ColumnNullable::create(makeArrayUInt8Column()), Exception);

    ColumnPtr array = makeArrayUInt8Column();
    EXPECT_THROW(makeNullable(array), Exception);
}

TEST(NullableArrayFoundation, ColumnNullableCreateAllowingArrayAcceptsArray)
{
    auto null_map = ColumnUInt8::create();
    null_map->insertValue(1);

    ColumnPtr column;
    ASSERT_NO_THROW(column = ColumnNullable::createAllowingArray(makeArrayUInt8Column(), std::move(null_map)));
    EXPECT_EQ(column->size(), 1u);
    EXPECT_TRUE(column->isNullAt(0));

    ColumnPtr array = makeArrayUInt8Column();
    ColumnPtr without_null_map;
    ASSERT_NO_THROW(without_null_map = makeNullableAllowingArray(array));
    expectNullableArrayColumn(*without_null_map);
    EXPECT_FALSE(without_null_map->isNullAt(0));
}

TEST(NullableArrayFoundation, ColumnNullableCreateAllowingArrayStillHonoursOtherRestrictions)
{
    auto null_map_data = ColumnUInt8::create();
    null_map_data->insertValue(0);
    auto const_null_map = ColumnConst::create(std::move(null_map_data), 1);
    EXPECT_THROW(ColumnNullable::createAllowingArray(makeArrayUInt8Column(), const_null_map->assumeMutable()), Exception);

    /// `Nullable` inside `Nullable` stays impossible.
    auto nullable_column = DataTypeFactory::instance().get("Nullable(UInt8)")->createColumn();
    nullable_column->insertDefault();
    EXPECT_THROW(ColumnNullable::createAllowingArray(std::move(nullable_column)), Exception);
}

/// The operations of a `Nullable(Array)` column rebuild it from its own parts, so they must go through the door too.
TEST(NullableArrayFoundation, ColumnOperationsKeepNullableArray)
{
    auto column = makeNullableArrayColumn();

    IColumn::Filter filter{1, 1, 0, 0, 1};
    auto filtered = column->filter(filter, -1);
    expectNullableArrayColumn(*filtered);
    ASSERT_EQ(filtered->size(), 3u);
    EXPECT_FALSE(filtered->isNullAt(0));
    EXPECT_TRUE(filtered->isNullAt(1));
    EXPECT_EQ((*filtered)[2], Field(Array{UInt64(3)}));

    IColumn::Permutation permutation{4, 3, 2, 1, 0};
    auto permuted = column->permute(permutation, 0);
    expectNullableArrayColumn(*permuted);
    EXPECT_EQ((*permuted)[0], Field(Array{UInt64(3)}));
    EXPECT_TRUE(permuted->isNullAt(1));

    auto resized = column->cloneResized(7);
    expectNullableArrayColumn(*resized);
    ASSERT_EQ(resized->size(), 7u);
    EXPECT_TRUE(resized->isNullAt(3));

    /// Each row once, except row 3, which is dropped: [1, 2], NULL, [], [3].
    IColumn::Offsets offsets{1, 2, 3, 3, 4};
    auto replicated = column->replicate(offsets);
    expectNullableArrayColumn(*replicated);
    ASSERT_EQ(replicated->size(), 4u);
    EXPECT_TRUE(replicated->isNullAt(1));

    auto cut = column->cut(1, 3);
    expectNullableArrayColumn(*cut);
    expectSameRows(*column->filter(IColumn::Filter{0, 1, 1, 1, 0}, -1), *cut);

    expectNullableArrayColumn(*column->cloneEmpty());

    auto compressed = column->compress(/*force_compression=*/ true);
    expectSameRows(*column, *compressed->decompress());
}

/// `wrapInNullable` keeps rejecting an array, so that a function with an `Array(T)` result cannot return a
/// `Nullable` column by accident; `wrapArrayInNullable` is for a result of type `Nullable(Array(T))`.
TEST(NullableArrayFoundation, WrapInNullableRejectsArray)
{
    ColumnPtr array = makeArrayUInt8Column();
    auto null_map = ColumnUInt8::create();
    null_map->insertValue(1);
    ColumnPtr null_map_ptr = std::move(null_map);

    EXPECT_THROW(wrapInNullable(array, null_map_ptr), Exception);

    ColumnPtr wrapped;
    ASSERT_NO_THROW(wrapped = wrapArrayInNullable(array, null_map_ptr));
    expectNullableArrayColumn(*wrapped);
    EXPECT_TRUE(wrapped->isNullAt(0));

    auto nullable_uint8 = DataTypeFactory::instance().get("Nullable(UInt8)");
    auto argument = nullable_uint8->createColumn();
    argument->insert(Field());
    ColumnsWithTypeAndName arguments{{std::move(argument), nullable_uint8, "x"}};

    EXPECT_THROW(wrapInNullable(array, arguments, arrayOfUInt8(), 1), Exception);
    ASSERT_NO_THROW(wrapped = wrapArrayInNullable(array, arguments, arrayOfUInt8(), 1));
    expectNullableArrayColumn(*wrapped);
    EXPECT_TRUE(wrapped->isNullAt(0));
}

/// A common type keeps an existing `Nullable(Array)` nullable, but never creates one out of an `Array` and a `NULL`.
TEST(NullableArrayFoundation, LeastSupertype)
{
    const auto & factory = DataTypeFactory::instance();

    EXPECT_EQ(getLeastSupertype(DataTypes{nullableArrayOfUInt8(), factory.get("Nullable(Array(UInt16))")})->getName(),
        "Nullable(Array(UInt16))");
    EXPECT_EQ(getLeastSupertype(DataTypes{nullableArrayOfUInt8(), makeNullable(make_intrusive<DataTypeNothing>())})->getName(),
        "Nullable(Array(UInt8))");

    EXPECT_EQ(getLeastSupertype(DataTypes{arrayOfUInt8(), factory.get("Nullable(Array(UInt16))")})->getName(),
        "Nullable(Array(UInt16))");
    EXPECT_EQ(tryGetLeastSupertype(DataTypes{nullableArrayOfUInt8(), factory.get("UInt8")}), nullptr);

    auto from_array_and_null = tryGetLeastSupertype(DataTypes{arrayOfUInt8(), makeNullable(make_intrusive<DataTypeNothing>())});
    EXPECT_TRUE(!from_array_and_null || !hasNullableArray(*from_array_and_null));
}

TEST(NullableArrayFoundation, BinaryEncodingRoundtrip)
{
    for (const auto & name : {"Nullable(Array(UInt8))", "Array(Nullable(Array(Nullable(String))))", "Tuple(a Nullable(Array(UInt8)))"})
    {
        SCOPED_TRACE(name);
        auto type = DataTypeFactory::instance().get(name);

        WriteBufferFromOwnString out;
        encodeDataType(type, out);
        out.finalize();

        ReadBufferFromString in(out.str());
        EXPECT_TRUE(decodeDataType(in)->equals(*type));
    }
}
