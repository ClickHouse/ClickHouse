#include <Columns/ColumnObject.h>
#include <Formats/FormatSettings.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVariant.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>

#include <limits>
#include <Core/Field.h>
#include <gtest/gtest.h>
#include <Common/Arena.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTracker.h>
#include <Common/SipHash.h>
#include <Common/scope_guard_safe.h>

using namespace DB;

TEST(ColumnObject, CreateEmpty)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_types=10, max_dynamic_paths=20, a.b UInt32, a.c Array(String))");
    auto col = type->createColumn();
    const auto & col_object = assert_cast<const ColumnObject &>(*col);
    const auto & typed_paths = col_object.getTypedPaths();
    ASSERT_TRUE(typed_paths.contains("a.b"));
    ASSERT_EQ(typed_paths.at("a.b")->getName(), "UInt32");
    ASSERT_TRUE(typed_paths.contains("a.c"));
    ASSERT_EQ(typed_paths.at("a.c")->getName(), "Array(String)");
    ASSERT_TRUE(col_object.getDynamicPaths().empty());
    ASSERT_TRUE(col_object.getSharedDataOffsets().empty());
    ASSERT_TRUE(col_object.getSharedDataPathsAndValues().first->empty());
    ASSERT_TRUE(col_object.getSharedDataPathsAndValues().second->empty());
    ASSERT_EQ(col_object.getMaxDynamicTypes(), 10);
    ASSERT_EQ(col_object.getMaxDynamicPaths(), 20);
}

TEST(ColumnObject, HasOnlyTypeDefaults)
{
    auto static_type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=1, a UInt32)");
    auto static_column = static_type->createColumn();
    auto & static_object = assert_cast<ColumnObject &>(*static_column);

    ASSERT_TRUE(static_object.hasOnlyTypeDefaults());
    static_object.insert(Object{});
    static_object.insert(Object{{"a", Field{0u}}});
    ASSERT_TRUE(static_object.hasOnlyTypeDefaults());

    auto dynamic_type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=1)");
    auto dynamic_column = dynamic_type->createColumn();
    auto & dynamic_object = assert_cast<ColumnObject &>(*dynamic_column);

    ASSERT_TRUE(dynamic_object.hasOnlyTypeDefaults());
    dynamic_object.insert(Object{});
    ASSERT_TRUE(dynamic_object.hasOnlyTypeDefaults());
    dynamic_object.insert(Object{{"a", Field{0u}}});
    ASSERT_FALSE(dynamic_object.hasOnlyTypeDefaults());
}

TEST(ColumnObject, GetName)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_types=10, max_dynamic_paths=20, b.d UInt32, a.b Array(String))");
    auto col = type->createColumn();
    ASSERT_EQ(col->getName(), "Object(max_dynamic_paths=20, max_dynamic_types=10, a.b Array(String), b.d UInt32)");
}

static Field deserializeFieldFromSharedData(ColumnString * values, size_t n)
{
    auto data = values->getDataAt(n);
    ReadBufferFromMemory buf(data);
    Field res;
    DataTypeDynamic().getDefaultSerialization()->deserializeBinary(res, buf, FormatSettings());
    return res;
}

TEST(ColumnObject, InsertField)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_types=10, max_dynamic_paths=2, b.d UInt32, a.b Array(String))");
    auto col = type->createColumn();
    auto & col_object = assert_cast<ColumnObject &>(*col);
    const auto & typed_paths = col_object.getTypedPaths();
    const auto & dynamic_paths = col_object.getDynamicPaths();
    const auto & shared_data_nested_column = col_object.getSharedDataNestedColumn();
    const auto & shared_data_offsets = col_object.getSharedDataOffsets();
    const auto [shared_data_paths, shared_data_values] = col_object.getSharedDataPathsAndValues();
    Object empty_object;
    col_object.insert(empty_object);
    ASSERT_EQ(col_object[0], (Object{{"a.b", Array{}}, {"b.d", Field(0u)}}));
    ASSERT_EQ(typed_paths.at("a.b")->size(), 1);
    ASSERT_TRUE(typed_paths.at("a.b")->isDefaultAt(0));
    ASSERT_EQ(typed_paths.at("b.d")->size(), 1);
    ASSERT_TRUE(typed_paths.at("b.d")->isDefaultAt(0));
    ASSERT_TRUE(dynamic_paths.empty());
    ASSERT_EQ(shared_data_nested_column.size(), 1);
    ASSERT_TRUE(shared_data_nested_column.isDefaultAt(0));

    Object object1 = {{"a.b", Array{String("Hello"), String("World")}}, {"a.c", Field(42)}};
    col_object.insert(object1);
    ASSERT_EQ(col_object[1], (Object{{"a.b", Array{String("Hello"), String("World")}}, {"b.d", Field(0u)}, {"a.c", Field(42)}}));
    ASSERT_EQ(typed_paths.at("a.b")->size(), 2);
    ASSERT_EQ((*typed_paths.at("a.b"))[1], (Array{String("Hello"), String("World")}));
    ASSERT_EQ(typed_paths.at("b.d")->size(), 2);
    ASSERT_TRUE(typed_paths.at("b.d")->isDefaultAt(1));
    ASSERT_EQ(dynamic_paths.size(), 1);
    ASSERT_TRUE(dynamic_paths.contains("a.c"));
    ASSERT_EQ(dynamic_paths.at("a.c")->size(), 2);
    ASSERT_TRUE(dynamic_paths.at("a.c")->isDefaultAt(0));
    ASSERT_EQ((*dynamic_paths.at("a.c"))[1], Field(42));
    ASSERT_EQ(shared_data_nested_column.size(), 2);
    ASSERT_TRUE(shared_data_nested_column.isDefaultAt(1));

    Object object2 = {{"b.d", Field(142u)}, {"a.c", Field(43)}, {"a.d", Field("str")}, {"a.e", Field(242)}, {"a.f", Array{Field(42), Field(43)}}};
    col_object.insert(object2);
    ASSERT_EQ(col_object[2], (Object{{"a.b", Array{}}, {"b.d", Field(142u)}, {"a.c", Field(43)}, {"a.d", Field("str")}, {"a.e", Field(242)}, {"a.f", Array{Field(42), Field(43)}}}));
    ASSERT_EQ(typed_paths.at("a.b")->size(), 3);
    ASSERT_TRUE(typed_paths.at("a.b")->isDefaultAt(2));
    ASSERT_EQ(typed_paths.at("b.d")->size(), 3);
    ASSERT_EQ((*typed_paths.at("b.d"))[2], Field(142u));
    ASSERT_EQ(dynamic_paths.size(), 2);
    ASSERT_TRUE(dynamic_paths.contains("a.c"));
    ASSERT_EQ(dynamic_paths.at("a.c")->size(), 3);
    ASSERT_EQ((*dynamic_paths.at("a.c"))[2], Field(43));
    ASSERT_TRUE(dynamic_paths.contains("a.d"));
    ASSERT_EQ(dynamic_paths.at("a.d")->size(), 3);
    ASSERT_EQ((*dynamic_paths.at("a.d"))[2], Field("str"));

    ASSERT_EQ(shared_data_nested_column.size(), 3);
    ASSERT_EQ(shared_data_offsets[2] - shared_data_offsets[1], 2);
    ASSERT_EQ((*shared_data_paths)[0], "a.e");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 0), Field(242));
    ASSERT_EQ((*shared_data_paths)[1], "a.f");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 1), (Array({Field(42), Field(43)})));

    Object object3 = {{"b.a", Field("Str")}, {"b.b", Field(2)}, {"b.c", Field(Tuple{Field(42), Field("Str")})}};
    col_object.insert(object3);
    ASSERT_EQ(col_object[3], (Object{{"a.b", Array{}}, {"b.d", Field(0u)}, {"b.a", Field("Str")}, {"b.b", Field(2)}, {"b.c", Field(Tuple{Field(42), Field("Str")})}}));
    ASSERT_EQ(typed_paths.at("a.b")->size(), 4);
    ASSERT_TRUE(typed_paths.at("a.b")->isDefaultAt(3));
    ASSERT_EQ(typed_paths.at("b.d")->size(), 4);
    ASSERT_TRUE(typed_paths.at("b.d")->isDefaultAt(3));
    ASSERT_EQ(dynamic_paths.size(), 2);
    ASSERT_EQ(dynamic_paths.at("a.c")->size(), 4);
    ASSERT_TRUE(dynamic_paths.at("a.c")->isDefaultAt(3));
    ASSERT_EQ(dynamic_paths.at("a.d")->size(), 4);
    ASSERT_TRUE(dynamic_paths.at("a.d")->isDefaultAt(3));

    ASSERT_EQ(shared_data_nested_column.size(), 4);
    ASSERT_EQ(shared_data_offsets[3] - shared_data_offsets[2], 3);
    ASSERT_EQ((*shared_data_paths)[2], "b.a");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 2), Field("Str"));
    ASSERT_EQ((*shared_data_paths)[3], "b.b");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 3), Field(2));
    ASSERT_EQ((*shared_data_paths)[4], "b.c");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 4), Field(Tuple{Field(42), Field("Str")}));

    Object object4 = {{"c.c", Field(Null())}, {"c.d", Field(Null())}};
    col_object.insert(object4);
    ASSERT_TRUE(shared_data_nested_column.isDefaultAt(4));
}

TEST(ColumnObject, InsertFrom)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_types=10, max_dynamic_paths=2, b.d UInt32, a.b Array(String))");
    auto col = type->createColumn();
    auto & col_object = assert_cast<ColumnObject &>(*col);
    col_object.insert(Object{{"a.a", Field(42)}});

    const auto & typed_paths = col_object.getTypedPaths();
    const auto & dynamic_paths = col_object.getDynamicPaths();
    const auto & shared_data_nested_column = col_object.getSharedDataNestedColumn();
    const auto & shared_data_offsets = col_object.getSharedDataOffsets();
    const auto [shared_data_paths, shared_data_values] = col_object.getSharedDataPathsAndValues();

    auto src_col1 = type->createColumn();
    auto & src_col_object1 = assert_cast<ColumnObject &>(*src_col1);
    src_col_object1.insert(Object{{"b.d", Field(43u)}, {"a.c", Field("Str1")}});
    col_object.insertFrom(src_col_object1, 0);
    ASSERT_EQ((*typed_paths.at("a.b"))[1], Field(Array{}));
    ASSERT_EQ((*typed_paths.at("b.d"))[1], Field(43u));
    ASSERT_EQ(dynamic_paths.size(), 2);
    ASSERT_EQ((*dynamic_paths.at("a.a"))[1], Field(Null()));
    ASSERT_EQ((*dynamic_paths.at("a.c"))[1], Field("Str1"));
    ASSERT_TRUE(shared_data_nested_column.isDefaultAt(1));

    auto src_col2 = type->createColumn();
    auto & src_col_object2 = assert_cast<ColumnObject &>(*src_col2);
    src_col_object2.insert(Object{{"a.b", Array{"Str4", "Str5"}}, {"b.d", Field(44u)}, {"a.d", Field("Str2")}, {"a.e", Field("Str3")}});
    col_object.insertFrom(src_col_object2, 0);
    ASSERT_EQ((*typed_paths.at("a.b"))[2], Field(Array{"Str4", "Str5"}));
    ASSERT_EQ((*typed_paths.at("b.d"))[2], Field(44u));
    ASSERT_EQ(dynamic_paths.size(), 2);
    ASSERT_EQ((*dynamic_paths.at("a.a"))[2], Field(Null()));
    ASSERT_EQ((*dynamic_paths.at("a.c"))[2], Field(Null()));
    ASSERT_EQ(shared_data_offsets[2] - shared_data_offsets[1], 2);
    ASSERT_EQ((*shared_data_paths)[0], "a.d");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 0), Field("Str2"));
    ASSERT_EQ((*shared_data_paths)[1], "a.e");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 1), Field("Str3"));

    auto src_col3 = type->createColumn();
    auto & src_col_object3 = assert_cast<ColumnObject &>(*src_col3);
    src_col_object3.insert(Object{{"a.h", Field("Str6")}, {"h.h", Field("Str7")}});
    src_col_object3.insert(Object{{"a.a", Field("Str10")}, {"a.c", Field(45u)}, {"a.h", Field("Str6")}, {"h.h", Field("Str7")}, {"a.f", Field("Str8")}, {"a.g", Field("Str9")}, {"a.i", Field("Str11")}, {"a.u", Field(Null())}});
    col_object.insertFrom(src_col_object3, 1);
    ASSERT_EQ((*typed_paths.at("a.b"))[3], Field(Array{}));
    ASSERT_EQ((*typed_paths.at("b.d"))[3], Field(0u));
    ASSERT_EQ(dynamic_paths.size(), 2);
    ASSERT_EQ((*dynamic_paths.at("a.a"))[3], Field("Str10"));
    ASSERT_EQ((*dynamic_paths.at("a.c"))[3], Field(45u));
    ASSERT_EQ(shared_data_offsets[3] - shared_data_offsets[2], 5);
    ASSERT_EQ((*shared_data_paths)[2], "a.f");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 2), Field("Str8"));
    ASSERT_EQ((*shared_data_paths)[3], "a.g");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 3), Field("Str9"));
    ASSERT_EQ((*shared_data_paths)[4], "a.h");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 4), Field("Str6"));
    ASSERT_EQ((*shared_data_paths)[5], "a.i");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 5), Field("Str11"));
    ASSERT_EQ((*shared_data_paths)[6], "h.h");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 6), Field("Str7"));
}


TEST(ColumnObject, InsertRangeFrom)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_types=10, max_dynamic_paths=2, b.d UInt32, a.b Array(String))");
    auto col = type->createColumn();
    auto & col_object = assert_cast<ColumnObject &>(*col);
    col_object.insert(Object{{"a.a", Field(42)}});

    const auto & typed_paths = col_object.getTypedPaths();
    const auto & dynamic_paths = col_object.getDynamicPaths();
    const auto & shared_data_nested_column = col_object.getSharedDataNestedColumn();
    const auto & shared_data_offsets = col_object.getSharedDataOffsets();
    const auto [shared_data_paths, shared_data_values] = col_object.getSharedDataPathsAndValues();

    auto src_col1 = type->createColumn();
    auto & src_col_object1 = assert_cast<ColumnObject &>(*src_col1);
    src_col_object1.insert(Object{{"b.d", Field(43u)}, {"a.c", Field("Str1")}});
    src_col_object1.insert(Object{{"a.b", Field(Array{"Str1", "Str2"})}, {"a.a", Field("Str1")}});
    src_col_object1.insert(Object{{"b.d", Field(45u)}, {"a.c", Field("Str2")}});
    col_object.insertRangeFrom(src_col_object1, 0, 3);
    ASSERT_EQ((*typed_paths.at("a.b"))[1], Field(Array{}));
    ASSERT_EQ((*typed_paths.at("a.b"))[2], Field(Array{"Str1", "Str2"}));
    ASSERT_EQ((*typed_paths.at("a.b"))[3], Field(Array{}));
    ASSERT_EQ((*typed_paths.at("b.d"))[1], Field(43u));
    ASSERT_EQ((*typed_paths.at("b.d"))[2], Field(0u));
    ASSERT_EQ((*typed_paths.at("b.d"))[3], Field(45u));
    ASSERT_EQ(dynamic_paths.size(), 2);
    ASSERT_EQ((*dynamic_paths.at("a.a"))[1], Field(Null()));
    ASSERT_EQ((*dynamic_paths.at("a.a"))[2], Field("Str1"));
    ASSERT_EQ((*dynamic_paths.at("a.a"))[3], Field(Null()));
    ASSERT_EQ((*dynamic_paths.at("a.c"))[1], Field("Str1"));
    ASSERT_EQ((*dynamic_paths.at("a.c"))[2], Field(Null()));
    ASSERT_EQ((*dynamic_paths.at("a.c"))[3], Field("Str2"));
    ASSERT_TRUE(shared_data_nested_column.isDefaultAt(1));
    ASSERT_TRUE(shared_data_nested_column.isDefaultAt(2));
    ASSERT_TRUE(shared_data_nested_column.isDefaultAt(3));

    auto src_col2 = type->createColumn();
    auto & src_col_object2 = assert_cast<ColumnObject &>(*src_col2);
    src_col_object2.insert(Object{{"a.b", Array{"Str4", "Str5"}}, {"a.d", Field("Str2")}, {"a.e", Field("Str3")}});
    src_col_object2.insert(Object{{"b.d", Field(44u)}, {"a.d", Field("Str22")}, {"a.e", Field("Str33")}});
    src_col_object2.insert(Object{{"a.b", Array{"Str44", "Str55"}}, {"a.d", Field("Str222")}, {"a.e", Field("Str333")}});
    col_object.insertRangeFrom(src_col_object2, 0, 3);
    ASSERT_EQ((*typed_paths.at("a.b"))[4], Field(Array{"Str4", "Str5"}));
    ASSERT_EQ((*typed_paths.at("a.b"))[5], Field(Array{}));
    ASSERT_EQ((*typed_paths.at("a.b"))[6], Field(Array{"Str44", "Str55"}));
    ASSERT_EQ((*typed_paths.at("b.d"))[4], Field(0u));
    ASSERT_EQ((*typed_paths.at("b.d"))[5], Field(44u));
    ASSERT_EQ((*typed_paths.at("b.d"))[6], Field(0u));
    ASSERT_EQ(dynamic_paths.size(), 2);
    ASSERT_EQ((*dynamic_paths.at("a.a"))[4], Field(Null()));
    ASSERT_EQ((*dynamic_paths.at("a.a"))[5], Field(Null()));
    ASSERT_EQ((*dynamic_paths.at("a.a"))[6], Field(Null()));
    ASSERT_EQ((*dynamic_paths.at("a.c"))[4], Field(Null()));
    ASSERT_EQ((*dynamic_paths.at("a.c"))[5], Field(Null()));
    ASSERT_EQ((*dynamic_paths.at("a.c"))[6], Field(Null()));
    ASSERT_EQ(shared_data_offsets[4] - shared_data_offsets[3], 2);
    ASSERT_EQ((*shared_data_paths)[0], "a.d");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 0), Field("Str2"));
    ASSERT_EQ((*shared_data_paths)[1], "a.e");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 1), Field("Str3"));
    ASSERT_EQ(shared_data_offsets[5] - shared_data_offsets[4], 2);
    ASSERT_EQ((*shared_data_paths)[2], "a.d");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 2), Field("Str22"));
    ASSERT_EQ((*shared_data_paths)[3], "a.e");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 3), Field("Str33"));
    ASSERT_EQ(shared_data_offsets[6] - shared_data_offsets[5], 2);
    ASSERT_EQ((*shared_data_paths)[4], "a.d");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 4), Field("Str222"));
    ASSERT_EQ((*shared_data_paths)[5], "a.e");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 5), Field("Str333"));

    auto src_col3 = type->createColumn();
    auto & src_col_object3 = assert_cast<ColumnObject &>(*src_col3);
    src_col_object3.insert(Object{{"a.h", Field("Str6")}, {"h.h", Field("Str7")}});
    src_col_object3.insert(Object{{"a.h", Field("Str6")}, {"h.h", Field("Str7")}, {"a.f", Field("Str8")}, {"a.g", Field("Str9")}, {"a.i", Field("Str11")}});
    src_col_object3.insert(Object{{"a.a", Field("Str10")}});
    src_col_object3.insert(Object{{"a.h", Field("Str6")}, {"a.c", Field(45u)}, {"h.h", Field("Str7")}, {"a.i", Field("Str11")}});
    col_object.insertRangeFrom(src_col_object3, 1, 3);
    ASSERT_EQ((*typed_paths.at("a.b"))[7], Field(Array{}));
    ASSERT_EQ((*typed_paths.at("a.b"))[8], Field(Array{}));
    ASSERT_EQ((*typed_paths.at("a.b"))[9], Field(Array{}));
    ASSERT_EQ((*typed_paths.at("b.d"))[7], Field(0u));
    ASSERT_EQ((*typed_paths.at("b.d"))[8], Field(0u));
    ASSERT_EQ((*typed_paths.at("b.d"))[9], Field(0u));
    ASSERT_EQ(dynamic_paths.size(), 2);
    ASSERT_EQ((*dynamic_paths.at("a.a"))[7], Field(Null()));
    ASSERT_EQ((*dynamic_paths.at("a.a"))[8], Field("Str10"));
    ASSERT_EQ((*dynamic_paths.at("a.a"))[9], Field(Null()));
    ASSERT_EQ((*dynamic_paths.at("a.c"))[7], Field(Null()));
    ASSERT_EQ((*dynamic_paths.at("a.c"))[8], Field(Null()));
    ASSERT_EQ((*dynamic_paths.at("a.c"))[9], Field(45u));
    ASSERT_EQ(shared_data_offsets[7] - shared_data_offsets[6], 5);
    ASSERT_EQ((*shared_data_paths)[6], "a.f");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 6), Field("Str8"));
    ASSERT_EQ((*shared_data_paths)[7], "a.g");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 7), Field("Str9"));
    ASSERT_EQ((*shared_data_paths)[8], "a.h");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 8), Field("Str6"));
    ASSERT_EQ((*shared_data_paths)[9], "a.i");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 9), Field("Str11"));
    ASSERT_EQ((*shared_data_paths)[10], "h.h");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 10), Field("Str7"));
    ASSERT_EQ(shared_data_offsets[8] - shared_data_offsets[7], 0);
    ASSERT_EQ(shared_data_offsets[9] - shared_data_offsets[8], 3);
    ASSERT_EQ((*shared_data_paths)[11], "a.h");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 11), Field("Str6"));
    ASSERT_EQ((*shared_data_paths)[12], "a.i");
    ASSERT_EQ(deserializeFieldFromSharedData(shared_data_values, 12), Field("Str11"));
}

static void assertObjectColumnsEqual(const ColumnObject & actual, const ColumnObject & expected)
{
    ASSERT_EQ(actual.size(), expected.size());
    ASSERT_EQ(actual.getMaxDynamicPaths(), expected.getMaxDynamicPaths());
    ASSERT_EQ(actual.getMaxDynamicPathsUpperBound(), expected.getMaxDynamicPathsUpperBound());
    ASSERT_TRUE(actual.dynamicStructureEquals(expected));
    actual.validateDynamicPathsSizes();
    expected.validateDynamicPathsSizes();
    for (const auto & [_, column] : actual.getTypedPaths())
        ASSERT_EQ(column->size(), actual.size());

    const auto & shared = actual.getSharedDataNestedColumn();
    ASSERT_EQ(shared.getData().size(), shared.getOffsets().back());
    const auto [paths, values] = actual.getSharedDataPathsAndValues();
    ASSERT_EQ(paths->size(), values->size());
    ASSERT_EQ(paths->size(), shared.getData().size());
    for (size_t row = 0; row < actual.size(); ++row)
    {
        ASSERT_EQ(actual[row], expected[row]) << row;
        ASSERT_EQ(shared[row], expected.getSharedDataNestedColumn()[row]) << row;
    }
}

TEST(ColumnObject, RollbackRestoresDynamicPathLimits)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=4)");
    auto source = type->createColumn();
    auto updated_source = type->createColumn();
    auto destination = type->createColumn();
    auto & source_object = assert_cast<ColumnObject &>(*source);
    auto & updated_source_object = assert_cast<ColumnObject &>(*updated_source);
    auto & destination_object = assert_cast<ColumnObject &>(*destination);

    source_object.setMaxDynamicPathsUpperBound(2);
    auto checkpoint = destination_object.getCheckpoint();
    destination_object.takeMaxDynamicPathsUpperBoundFrom(source_object);
    ASSERT_EQ(destination_object.getMaxDynamicPaths(), 2);
    ASSERT_EQ(destination_object.getMaxDynamicPathsUpperBound(), 2);

    destination_object.rollback(*checkpoint);
    ASSERT_EQ(destination_object.getMaxDynamicPaths(), 4);
    ASSERT_EQ(destination_object.getMaxDynamicPathsUpperBound(), 4);

    updated_source_object.setMaxDynamicPathsUpperBound(3);
    destination_object.takeMaxDynamicPathsUpperBoundFrom(updated_source_object);
    destination_object.updateCheckpoint(*checkpoint);

    source_object.setMaxDynamicPathsUpperBound(1);
    destination_object.takeMaxDynamicPathsUpperBoundFrom(source_object);
    ASSERT_EQ(destination_object.getMaxDynamicPaths(), 1);
    ASSERT_EQ(destination_object.getMaxDynamicPathsUpperBound(), 1);

    destination_object.rollback(*checkpoint);
    ASSERT_EQ(destination_object.getMaxDynamicPaths(), 3);
    ASSERT_EQ(destination_object.getMaxDynamicPathsUpperBound(), 3);
}

TEST(ColumnObject, InsertManyFrom)
{
    for (const String & type_name :
         {"JSON",
          "JSON(max_dynamic_paths=0)",
          "JSON(max_dynamic_paths=1, max_dynamic_types=1)",
          "JSON(max_dynamic_paths=2, n UInt64, s String, a Array(String), t Tuple(UInt64, String))"})
    {
        SCOPED_TRACE(type_name);
        auto type = DataTypeFactory::instance().get(type_name);
        auto source = type->createColumn();
        source->insert(Object{});
        source->insert(
            Object{
                {"n", Field(42u)},
                {"s", Field(String("a\0b", 3))},
                {"a", Array{"", "value"}},
                {"t", Tuple{7u, "tuple"}},
                {"x", Field(1u)}});
        source->insert(Object{{"n", Field(5u)}, {"s", Field("")}, {"x", Field("string")}, {"y", Field(Null())}});
        for (size_t position : {0u, 1u, 2u})
        {
            for (size_t length : {0u, 1u, 2u, 17u, 1024u})
            {
                SCOPED_TRACE(position);
                SCOPED_TRACE(length);
                auto bulk = source->cloneEmpty();
                auto scalar = source->cloneEmpty();
                bulk->insertDefault();
                scalar->insertDefault();
                bulk->insertManyFrom(*source, position, length);
                for (size_t i = 0; i < length; ++i)
                    scalar->insertFrom(*source, position);
                assertObjectColumnsEqual(assert_cast<const ColumnObject &>(*bulk), assert_cast<const ColumnObject &>(*scalar));
            }
        }
    }
}

TEST(ColumnObject, InsertManyFromFreshDestination)
{
    for (const String & type_name :
         {"JSON", "JSON(max_dynamic_paths=0)", "JSON(max_dynamic_paths=1, max_dynamic_types=1)", "JSON(n UInt64, s String)"})
    {
        SCOPED_TRACE(type_name);
        auto type = DataTypeFactory::instance().get(type_name);
        auto source = type->createColumn();
        source->insert(Object{});
        source->insert(Object{{"n", Field(42u)}, {"s", Field("repeated")}, {"x", Field(7u)}, {"y", Field("overflow")}});
        source->insert(Object{{"n", Field(5u)}, {"s", Field("")}, {"x", Field("string")}});

        for (size_t position : {0u, 1u, 2u})
        {
            for (size_t length : {0u, 1u, 2u, 17u, 1024u})
            {
                SCOPED_TRACE(position);
                SCOPED_TRACE(length);
                auto bulk = type->createColumn();
                auto scalar = type->createColumn();
                const Field source_value = (*source)[position];
                bulk->insertManyFrom(*source, position, length);
                for (size_t i = 0; i < length; ++i)
                    scalar->insertFrom(*source, position);
                assertObjectColumnsEqual(assert_cast<const ColumnObject &>(*bulk), assert_cast<const ColumnObject &>(*scalar));
                ASSERT_EQ(source->size(), 3);
                ASSERT_EQ((*source)[position], source_value);
            }
        }
    }
}

TEST(ColumnObject, InsertManyFromReservesScalarDynamicValues)
{
    auto type = DataTypeFactory::instance().get("JSON");
    auto source = type->createColumn();
    source->insert(Object{{"n", Field(42u)}, {"s", Field("repeated")}});
    constexpr size_t length = 65536;

    for (bool matching_layout : {false, true})
    {
        SCOPED_TRACE(matching_layout);
        auto bulk = matching_layout ? source->cloneEmpty() : type->createColumn();
        auto scalar = matching_layout ? source->cloneEmpty() : type->createColumn();
        bulk->reserve(length);
        scalar->reserve(length);

        bulk->insertManyFrom(*source, 0, length);
        for (size_t i = 0; i < length; ++i)
            scalar->insertFrom(*source, 0);

        assertObjectColumnsEqual(assert_cast<const ColumnObject &>(*bulk), assert_cast<const ColumnObject &>(*scalar));
        ASSERT_LT(bulk->allocatedBytes(), scalar->allocatedBytes());

        /// Small appends still grow the payloads as needed after the exact reservation.
        for (size_t i = 0; i < 16; ++i)
        {
            bulk->insertManyFrom(*source, 0, 2);
            scalar->insertFrom(*source, 0);
            scalar->insertFrom(*source, 0);
        }
        assertObjectColumnsEqual(assert_cast<const ColumnObject &>(*bulk), assert_cast<const ColumnObject &>(*scalar));
    }
}

TEST(ColumnObject, InsertManyFromSharedData)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=0)");
    auto source = type->createColumn();
    source->insert(Object{});
    source->insert(Object{{"x", Field("value")}});
    source->insert(Object{{"x", Field("value")}, {"y", Field(42u)}});
    for (size_t position : {0u, 1u, 2u})
    {
        auto bulk = source->cloneEmpty();
        auto scalar = source->cloneEmpty();
        bulk->insertManyFrom(*source, position, 257);
        for (size_t i = 0; i < 257; ++i)
            scalar->insertFrom(*source, position);
        assertObjectColumnsEqual(assert_cast<const ColumnObject &>(*bulk), assert_cast<const ColumnObject &>(*scalar));
    }
}

TEST(ColumnObject, InsertManyFromDifferentLayouts)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=2, max_dynamic_types=1)");
    auto source = type->createColumn();
    source->insert(Object{{"x", Field(42u)}, {"y", Field("source")}, {"z", Field(5u)}});
    source->insert(Object{{"x", Field(Null())}, {"y", Field("value")}, {"z", Field(9u)}});

    for (size_t position : {0u, 1u})
    {
        auto bulk = type->createColumn();
        auto scalar = type->createColumn();
        for (auto * destination : {bulk.get(), scalar.get()})
            destination->insert(Object{{"x", Field("destination")}, {"z", Field(1u)}});
        bulk->insertManyFrom(*source, position, 5);
        for (size_t i = 0; i < 5; ++i)
            scalar->insertFrom(*source, position);
        assertObjectColumnsEqual(assert_cast<const ColumnObject &>(*bulk), assert_cast<const ColumnObject &>(*scalar));
    }
}

TEST(ColumnObject, InsertManyFromSharedDataPromotion)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=2)");
    auto source = type->createColumn();
    auto & source_object = assert_cast<ColumnObject &>(*source);
    source_object.setMaxDynamicPaths(0);
    source->insert(Object{{"x", Field("promoted")}, {"y", Field(42u)}, {"z", Field(1u)}});
    auto bulk = type->createColumn();
    auto scalar = type->createColumn();
    ASSERT_TRUE(bulk->dynamicStructureEquals(*source));
    bulk->insertManyFrom(*source, 0, 5);
    for (size_t i = 0; i < 5; ++i)
        scalar->insertFrom(*source, 0);
    assertObjectColumnsEqual(assert_cast<const ColumnObject &>(*bulk), assert_cast<const ColumnObject &>(*scalar));
    ASSERT_EQ(assert_cast<const ColumnObject &>(*bulk).getDynamicPaths().size(), 2);
}

TEST(ColumnObject, InsertManyFromUpperBoundAndZeroLength)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=4)");
    auto source = type->createColumn();
    assert_cast<ColumnObject &>(*source).setMaxDynamicPathsUpperBound(0);
    auto bulk = type->createColumn();
    bulk->insertManyFrom(*source, std::numeric_limits<size_t>::max(), 0);
    ASSERT_TRUE(bulk->empty());
    ASSERT_EQ(assert_cast<const ColumnObject &>(*bulk).getMaxDynamicPathsUpperBound(), 4);

    source->insert(Object{{"x", Field(42u)}});
    auto scalar = type->createColumn();
    bulk->insertManyFrom(*source, 0, 5);
    for (size_t i = 0; i < 5; ++i)
        scalar->insertFrom(*source, 0);
    assertObjectColumnsEqual(assert_cast<const ColumnObject &>(*bulk), assert_cast<const ColumnObject &>(*scalar));
    ASSERT_EQ(assert_cast<const ColumnObject &>(*bulk).getMaxDynamicPathsUpperBound(), 0);
}

TEST(ColumnObject, InsertManyFromSelf)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=1, s String)");
    auto bulk = type->createColumn();
    auto scalar = type->createColumn();
    const Object value{{"s", Field(String(8192, 's'))}, {"x", Field(String(8192, 'x'))}, {"y", Field("shared")}};
    bulk->insert(value);
    scalar->insert(value);
    bulk->insertManyFrom(*bulk, 0, 17);
    for (size_t i = 0; i < 17; ++i)
        scalar->insertFrom(*scalar, 0);
    assertObjectColumnsEqual(assert_cast<const ColumnObject &>(*bulk), assert_cast<const ColumnObject &>(*scalar));
}

TEST(ColumnObject, InsertManyFromRollbackAfterAllocationFailure)
{
    auto type = DataTypeFactory::instance().get("JSON(t Tuple(UInt64, String))");
    auto source = type->createColumn();
    source->insert(Object{{"t", Tuple{42u, String(65536, 'x')}}});
    auto destination = source->cloneEmpty();
    destination->insertDefault();
    auto & destination_object = assert_cast<ColumnObject &>(*destination);
    auto & tuple = assert_cast<ColumnTuple &>(*destination_object.getTypedPaths().at("t"));
    tuple.getColumn(0).reserve(1025);
    auto expected = source->cloneEmpty();
    expected->insertDefault();
    auto checkpoint = destination->getCheckpoint();
    {
        CurrentThread::flushUntrackedMemory();
        const auto old_limit = total_memory_tracker.getHardLimit();
        SCOPE_EXIT_SAFE(total_memory_tracker.setHardLimit(old_limit));
        total_memory_tracker.setHardLimit(total_memory_tracker.get() + 1024);
        ASSERT_THROW(destination->insertManyFrom(*source, 0, 1024), Exception);
    }
    ASSERT_EQ(tuple.getColumn(0).size(), 1025);
    ASSERT_EQ(tuple.getColumn(1).size(), 1);
    destination->rollback(*checkpoint);
    assertObjectColumnsEqual(assert_cast<const ColumnObject &>(*destination), assert_cast<const ColumnObject &>(*expected));
    destination->insertManyFrom(*source, 0, 2);
    expected->insertFrom(*source, 0);
    expected->insertFrom(*source, 0);
    assertObjectColumnsEqual(assert_cast<const ColumnObject &>(*destination), assert_cast<const ColumnObject &>(*expected));
}

TEST(ColumnObject, InsertManyFromPartiallyAliasedArray)
{
    auto shared_string = ColumnString::create();
    const String value(8192, 'x');
    shared_string->insert(value);

    auto make_object = [&]
    {
        auto offsets = ColumnArray::ColumnOffsets::create();
        offsets->insertValue(1);
        MutableColumnPtr nested = shared_string->getPtr();
        UnorderedMapWithMemoryTracking<String, MutableColumnPtr> typed_paths;
        typed_paths.emplace("a", ColumnArray::create(std::move(nested), std::move(offsets)));
        auto empty_object = ColumnObject::create({}, 0, 16);
        auto shared_data = empty_object->getSharedDataPtr()->cloneResized(1);
        return ColumnObject::create(std::move(typed_paths), {}, std::move(shared_data), 0, 0, 0, 16);
    };

    auto source = make_object();
    auto destination = make_object();
    ASSERT_NE(source->getTypedPaths().at("a").get(), destination->getTypedPaths().at("a").get());
    destination->insertManyFrom(*source, 0, 17);
    ASSERT_EQ(destination->size(), 18);
    ASSERT_EQ(destination->getTypedPaths().at("a")->size(), 18);
    ASSERT_EQ(shared_string->size(), 18);
    for (size_t row = 0; row < destination->size(); ++row)
        ASSERT_EQ((*destination)[row], (Object{{"a", Array{value}}}));
}

TEST(ColumnObject, InsertManyFromLargeCountAndOverflow)
{
    auto source = ColumnObject::create({}, 1, 16);
    source->insert(Object{{"n", Field(42u)}});
    auto destination = source->cloneEmpty();
    destination->insertManyFrom(*source, 0, 65536);
    ASSERT_EQ(destination->size(), 65536);
    const auto & object = assert_cast<const ColumnObject &>(*destination);
    object.validateDynamicPathsSizes();
    ASSERT_EQ(object[0], (*source)[0]);
    ASSERT_EQ(object[65535], (*source)[0]);
    ASSERT_THROW(destination->insertManyFrom(*source, 0, std::numeric_limits<size_t>::max()), Exception);
    ASSERT_EQ(destination->size(), 65536);
    object.validateDynamicPathsSizes();
}

TEST(ColumnObject, SerializeDeserializerFromArena)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_types=10, max_dynamic_paths=2, b.d UInt32, a.b Array(String))");
    auto col = type->createColumn();
    auto & col_object = assert_cast<ColumnObject &>(*col);
    col_object.insert(Object{{"b.d", Field(42u)}, {"a.b", Array{"Str1", "Str2"}}, {"a.a", Tuple{"Str3", 441u}}, {"a.c", Field("Str4")}, {"a.d", Array{Field(45), Field(46)}}, {"a.e", Field(47)}});
    col_object.insert(Object{{"b.a", Field(48)}, {"b.b", Array{Field(49), Field(50)}}});
    col_object.insert(Object{{"b.d", Field(442u)}, {"a.b", Array{"Str11", "Str22"}}, {"a.a", Tuple{"Str33", 444u}}, {"a.c", Field("Str44")}, {"a.d", Array{Field(445), Field(446)}}, {"a.e", Field(447)}});

    Arena arena;
    const char * pos = nullptr;
    auto ref1 = col_object.serializeValueIntoArena(0, arena, pos, nullptr);
    col_object.serializeValueIntoArena(1, arena, pos, nullptr);
    col_object.serializeValueIntoArena(2, arena, pos, nullptr);

    auto col2 = type->createColumn();
    auto & col_object2 = assert_cast<ColumnObject &>(*col2);
    ReadBufferFromString in({ref1.data(), arena.usedBytes()}); /// NOLINT(bugprone-suspicious-stringview-data-usage)
    col_object2.deserializeAndInsertFromArena(in, nullptr);
    col_object2.deserializeAndInsertFromArena(in, nullptr);
    col_object2.deserializeAndInsertFromArena(in, nullptr);
    ASSERT_TRUE(in.eof());
    ASSERT_EQ(col_object2.size(), 3);

    ASSERT_EQ(col_object2[0], (Object{{"b.d", Field(42u)}, {"a.b", Array{"Str1", "Str2"}}, {"a.a", Tuple{"Str3", 441u}}, {"a.c", Field("Str4")}, {"a.d", Array{Field(45), Field(46)}}, {"a.e", Field(47)}}));
    ASSERT_EQ(col_object2[1], (Object{{"b.d", Field{0u}}, {"a.b", Array{}}, {"b.a", Field(48)}, {"b.b", Array{Field(49), Field(50)}}}));
    ASSERT_EQ(col_object2[2], (Object{{"b.d", Field(442u)}, {"a.b", Array{"Str11", "Str22"}}, {"a.a", Tuple{"Str33", 444u}}, {"a.c", Field("Str44")}, {"a.d", Array{Field(445), Field(446)}}, {"a.e", Field(447)}}));
}

TEST(ColumnObject, rollback)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_types=10, max_dynamic_paths=2, a.a UInt32, a.b UInt32)");
    auto col = type->createColumn();
    auto & col_object = assert_cast<ColumnObject &>(*col);
    const auto & typed_paths = col_object.getTypedPaths();
    const auto & dynamic_paths = col_object.getDynamicPaths();
    const auto & shared_data = col_object.getSharedDataColumn();

    auto assert_sizes = [&](size_t size)
    {
        for (const auto & [name, column] : typed_paths)
            ASSERT_EQ(column->size(), size);

        for (const auto & [name, column] : dynamic_paths)
            ASSERT_EQ(column->size(), size);

        ASSERT_EQ(shared_data.size(), size);
    };

    auto checkpoint = col_object.getCheckpoint();

    col_object.insert(Object{{"a.a", Field{1u}}});
    col_object.updateCheckpoint(*checkpoint);

    col_object.insert(Object{{"a.b", Field{2u}}});
    col_object.insert(Object{{"a.a", Field{3u}}});

    col_object.rollback(*checkpoint);

    assert_sizes(1);
    ASSERT_EQ(typed_paths.size(), 2);
    ASSERT_EQ(dynamic_paths.size(), 0);

    ASSERT_EQ((*typed_paths.at("a.a"))[0], Field{1u});
    ASSERT_EQ((*typed_paths.at("a.b"))[0], Field{0u});

    col_object.insert(Object{{"a.c", Field{"ccc"}}});

    checkpoint = col_object.getCheckpoint();

    col_object.insert(Object{{"a.d", Field{"ddd"}}});
    col_object.insert(Object{{"a.e", Field{"eee"}}});

    assert_sizes(4);
    ASSERT_EQ(typed_paths.size(), 2);
    ASSERT_EQ(dynamic_paths.size(), 2);

    ASSERT_EQ((*typed_paths.at("a.a"))[0], Field{1u});
    ASSERT_EQ((*dynamic_paths.at("a.c"))[1], Field{"ccc"});
    ASSERT_EQ((*dynamic_paths.at("a.d"))[2], Field{"ddd"});

    col_object.rollback(*checkpoint);

    assert_sizes(2);
    ASSERT_EQ(typed_paths.size(), 2);
    ASSERT_EQ(dynamic_paths.size(), 1);

    ASSERT_EQ((*typed_paths.at("a.a"))[0], Field{1u});
    ASSERT_EQ((*dynamic_paths.at("a.c"))[1], Field{"ccc"});
}

TEST(ColumnObject, RepairDuplicatesInDynamicPathsAndSharedData)
{
    auto type_with_dynamic_paths = DataTypeFactory::instance().get("JSON");
    auto column_with_dynamic_paths = type_with_dynamic_paths->createColumn();
    auto & column_object_with_dynamic_paths = assert_cast<ColumnObject &>(*column_with_dynamic_paths);
    column_object_with_dynamic_paths.insert(Object{{"a", Field{1u}}});
    column_object_with_dynamic_paths.insert(Object{{"b", Field{1u}}});
    column_object_with_dynamic_paths.insert(Object{{"c", Field{1u}}});
    column_object_with_dynamic_paths.insert(Object{{"d", Field{1u}}});

    auto type_with_shared_data_paths = DataTypeFactory::instance().get("JSON(max_dynamic_paths=0)");
    auto column_with_shared_data_paths = type_with_shared_data_paths->createColumn();
    auto & column_object_with_shared_data_paths = assert_cast<ColumnObject &>(*column_with_shared_data_paths);
    column_object_with_shared_data_paths.insert(Object{});
    column_object_with_shared_data_paths.insert(Object{{"a", Field{1u}}, {"c", Field{1u}}});
    column_object_with_shared_data_paths.insert(Object{{"d", Field{1u}}, {"b", Field{1u}}});
    column_object_with_shared_data_paths.insert(Object{});

    UnorderedMapWithMemoryTracking<String, MutableColumnPtr> dynamic_paths;
    for (const auto & [path, column] : column_object_with_dynamic_paths.getDynamicPaths())
        dynamic_paths[path] = IColumn::mutate(column);

    auto column_object = ColumnObject::create({}, std::move(dynamic_paths), IColumn::mutate(column_object_with_shared_data_paths.getSharedDataPtr()), 4, 4, 4, 16);
    column_object->repairDuplicatesInDynamicPathsAndSharedData(0);
    ASSERT_EQ((*column_object)[0], (Object{{"a", Field(1u)}}));
    ASSERT_EQ((*column_object)[1], (Object{{"a", Field(1u)}, {"b", Field(1u)}, {"c", Field(1u)}}));
    ASSERT_EQ((*column_object)[2], (Object{{"b", Field(1u)}, {"c", Field(1u)}, {"d", Field(1u)}}));
    ASSERT_EQ((*column_object)[3], (Object{{"d", Field(1u)}}));
}

TEST(ColumnObject, TryInsertRestoresSortedDynamicPaths)
{
    /// "b" is a typed UInt32 path; everything else becomes a dynamic path.
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_types=10, max_dynamic_paths=10, b UInt32)");
    auto col = type->createColumn();
    auto & col_object = assert_cast<ColumnObject &>(*col);
    const auto & dynamic_paths = col_object.getDynamicPaths();

    /// One valid row so we have something to serialize later.
    col_object.insert(Object{{"b", Field{5u}}});
    ASSERT_EQ(col_object.size(), 1u);
    ASSERT_EQ(dynamic_paths.size(), 0u);

    /// tryInsert with Object{"a_new": 1, "b": "not_a_number"}.
    /// Fields are processed in alphabetical order ("a_new" before "b"), so:
    ///   1. "a_new" is new → tryToAddNewDynamicPath succeeds, "a_new" is added to all
    ///      three structures including sorted_dynamic_paths.
    ///   2. ColumnDynamic::tryInsert(1u) for "a_new" succeeds.
    ///   3. ColumnUInt32::tryInsert(String) for "b" returns false.
    ///   4. restore_sizes() is called.
    ///      BUG 1: new_dynamic_paths was never populated, so the loop that removes
    ///             newly-added paths is a no-op — "a_new" is left in dynamic_paths,
    ///             dynamic_paths_ptrs, and sorted_dynamic_paths with a rolled-back size.
    ///      BUG 2: even after populating new_dynamic_paths, the old code erased from
    ///             dynamic_paths before sorted_dynamic_paths, leaving a dangling view.
    ///      FIX:   record the path in new_dynamic_paths immediately after
    ///             tryToAddNewDynamicPath succeeds, and erase sorted_dynamic_paths
    ///             before dynamic_paths.
    bool result = col_object.tryInsert(Object{{"a_new", Field{1u}}, {"b", Field{String("not_a_number")}}});
    ASSERT_FALSE(result);

    ASSERT_EQ(col_object.size(), 1u);
    ASSERT_EQ(dynamic_paths.size(), 0u);   /// "a_new" must be fully rolled back

    /// serializeValueIntoArena iterates sorted_dynamic_paths.
    /// Without the fix the stale "a_new" entry causes undefined behavior here (see comment above).
    Arena arena;
    const char * begin = nullptr;
    auto ref = col_object.serializeValueIntoArena(0, arena, begin, nullptr);

    /// Round-trip sanity check.
    ReadBufferFromMemory buf(ref.data(), ref.size());
    col_object.deserializeAndInsertFromArena(buf, nullptr);
    ASSERT_EQ(col_object.size(), 2u);
    ASSERT_EQ(col_object[1], col_object[0]);
}

/// A logically equal object must hash identically whether its paths are stored in dynamic path
/// columns or in shared_data.
TEST(ColumnObject, HashIsIndependentOfDynamicVsSharedLayout)
{
    std::vector<Object> rows = {
        Object{{"a", Field(1)}, {"b", Field("x")}, {"c", Field(2.5)}, {"d", Array{Field(1), Field(2)}}},
        Object{{"a", Field(10)}, {"e", Field("y")}, {"f", Field(7u)}},
        Object{{"g", Field(Null())}, {"a", Field(-3)}},
    };

    auto build = [&](const String & type_str)
    {
        auto type = DataTypeFactory::instance().get(type_str);
        auto col = type->createColumn();
        auto & obj = assert_cast<ColumnObject &>(*col);
        for (const auto & row : rows)
            obj.insert(row);
        return col;
    };

    /// Large budget -> every path lives in its own dynamic path column.
    auto all_dynamic = build("JSON(max_dynamic_types=32, max_dynamic_paths=64)");
    /// Tiny budget -> overflow paths spill into shared_data.
    auto with_shared = build("JSON(max_dynamic_types=32, max_dynamic_paths=2)");

    /// Make sure something actually ended up in shared_data.
    const auto & shared_offsets = assert_cast<const ColumnObject &>(*with_shared).getSharedDataOffsets();
    ASSERT_GT(shared_offsets.back(), 0u);

    for (size_t n = 0; n < rows.size(); ++n)
    {
        SipHash ha;
        SipHash hb;
        all_dynamic->updateHashWithValue(n, ha);
        with_shared->updateHashWithValue(n, hb);
        ASSERT_EQ(ha.get128(), hb.get128()) << "hash mismatch at row " << n;
    }
}

/// A shared_data entry can legitimately be encoded as the Nothing type with no payload: this is
/// exactly how `SerializationDynamic::serializeBinary` encodes a NULL value (see
/// SerializationDynamic.cpp: "Serialize NULL as Nothing type with no value"), and pre-existing code in
/// ColumnObject.cpp (e.g. `getValueNameImpl`, and the shared-data duplicate-repair path) already
/// special-cases `isNothing(...)` on a type decoded from shared_data for exactly this reason.
///
/// NOTE: this is NOT reachable via `insertRangeFrom` demoting a NULL dynamic-path value into
/// shared_data: `ColumnObject::serializePathAndValueIntoSharedData` explicitly skips NULL values
/// ("we cannot distinguish cases when path has Null value or is absent in the row and consider them
/// equivalent"), so demotion of a NULL never writes a shared_data entry for that path/row at all. We
/// build the entry directly instead, using the same encoding `SerializationDynamic::serializeBinary`
/// produces for a NULL value.
///
/// Decoding such an entry must not throw (`SerializationNothing::deserializeBinary` always throws
/// `NOT_IMPLEMENTED`) and must hash deterministically, so hash-based GROUP BY / DISTINCT / uniq* keep
/// working on it.
TEST(ColumnObject, HashSharedDataNothingEntry)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_types=10, max_dynamic_paths=0)");
    auto col = type->createColumn();
    auto & object = assert_cast<ColumnObject &>(*col);

    /// Manually append a shared_data entry for path "g" whose value is encoded as Nothing (a
    /// serialized NULL with no payload).
    auto [shared_data_paths, shared_data_values] = object.getSharedDataPathsAndValues();
    shared_data_paths->insertData("g", 1);
    auto & shared_data_values_chars = shared_data_values->getChars();
    {
        WriteBufferFromVector<ColumnString::Chars> value_buf(shared_data_values_chars, AppendModeTag());
        encodeDataType(DB::make_intrusive<DataTypeNothing>(), value_buf);
    }
    shared_data_values->getOffsets().push_back(shared_data_values_chars.size());
    object.getSharedDataOffsets().push_back(shared_data_paths->size());

    ASSERT_EQ(object.size(), 1u);

    /// Must not throw (regression: used to throw NOT_IMPLEMENTED from SerializationNothing).
    SipHash actual;
    ASSERT_NO_THROW(object.updateHashWithValue(0, actual));

    /// The hash must match hashing the number of paths, the path with its size and ColumnVariant::NULL_DISCRIMINATOR directly,
    /// i.e. the same null handling ColumnDynamic::updateHashWithValue performs for a NULL value,
    /// rather than hashing a type name and attempting to deserialize a value that doesn't exist.
    /// SipHash::get128 finalizes and mutates internal state, so it must only be called once per
    /// instance (see the ATTENTION note on SipHash::get128) - capture the result instead of calling
    /// it again below.
    SipHash expected;
    expected.update(size_t(1)); /// number of paths
    expected.update(size_t(1)); /// size of "g"
    expected.update(std::string_view("g"));
    expected.update(ColumnVariant::NULL_DISCRIMINATOR);
    auto actual_hash = actual.get128();
    ASSERT_EQ(expected.get128(), actual_hash);

    /// Hashing must be deterministic across repeated calls.
    SipHash actual_again;
    object.updateHashWithValue(0, actual_again);
    ASSERT_EQ(actual_hash, actual_again.get128());
}

TEST(ColumnObject, PrepareForSquashingScalesDynamicPathsByFactor)
{
    /// `factor` declares how many source-sized batches will be appended, so it must reach the
    /// dynamic paths' discriminators/offsets too, not only their variants. Regression:
    /// reserve(total_size) instead of reserve(total_size * factor) left them sized for one batch.
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_types=10, max_dynamic_paths=10)");

    /// The reservation must exceed the initial allocation of the discriminators (4096 bytes, one byte per row), which the
    /// non-empty target below already has, otherwise the capacity assertions below are vacuous.
    static constexpr size_t source_rows = 1'000;
    auto source = type->createColumn();
    auto & source_object = assert_cast<ColumnObject &>(*source);
    for (size_t i = 0; i != source_rows; ++i)
        source_object.insert(Object{{"a", Field{UInt64(i)}}});
    /// Load-bearing precondition: if "a" landed in shared data the assertions below would be vacuous.
    ASSERT_EQ(source_object.getDynamicPaths().size(), 1u);
    ASSERT_TRUE(source_object.getDynamicPaths().contains("a"));

    auto target = type->createColumn();
    auto & target_object = assert_cast<ColumnObject &>(*target);
    target_object.insert(Object{{"a", Field{UInt64(1'000)}}});

    VectorWithMemoryTracking<ColumnPtr> sources;
    sources.push_back(std::move(source));

    static constexpr size_t factor = 8;
    const size_t expected_reservation = (target_object.size() + sources.front()->size()) * factor;
    target_object.prepareForSquashing(sources, factor);

    /// Control, asserted first so it is reached even while the regression below still fails:
    /// shared_data already includes the non-empty target and scales by `factor`, and must keep doing so.
    ASSERT_GE(target_object.getSharedDataPtr()->capacity(), expected_reservation);

    /// Regression: the rows that the target already has were not included, so every dynamic path grew
    /// (reallocated and copied its discriminators and offsets) during the squashing.
    ASSERT_TRUE(target_object.getDynamicPathsPtrs().contains("a"));
    const size_t dynamic_path_capacity = target_object.getDynamicPathsPtrs().at("a")->capacity();
    ASSERT_GE(dynamic_path_capacity, expected_reservation);

    /// The reservation is enough: the dynamic path does not grow while the `factor` batches are inserted.
    for (size_t batch = 0; batch != factor; ++batch)
        target_object.insertRangeFrom(*sources.front(), 0, source_rows);
    ASSERT_EQ(target_object.getDynamicPathsPtrs().at("a")->capacity(), dynamic_path_capacity);
}
