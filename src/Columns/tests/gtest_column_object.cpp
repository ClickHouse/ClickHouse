#include <Columns/ColumnObject.h>
#include <Formats/FormatSettings.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnVariant.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeNothing.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <Interpreters/convertFieldToType.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>

#include <Common/Arena.h>
#include <Common/SipHash.h>
#include <Core/Field.h>
#include <gtest/gtest.h>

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

TEST(ColumnObject, DefaultPathTypeStorage)
{
    for (const auto & [name, expected_dynamic, expected_shared, value] : {
             std::tuple<String, String, String, Field>{"Int64", "Variant(Int64)", "Int64", Field(Int64(42))},
             std::tuple<String, String, String, Field>{"String", "Variant(String)", "String", Field(String("x"))},
             std::tuple<String, String, String, Field>{"Nullable(Int64)", "Variant(Int64)", "Int64", Field(Int64(0))},
             std::tuple<String, String, String, Field>{"Nullable(String)", "Variant(String)", "String", Field(String(""))},
             std::tuple<String, String, String, Field>{"LowCardinality(String)", "Variant(LowCardinality(String))", "LowCardinality(String)", Field(String(""))},
             std::tuple<String, String, String, Field>{"LowCardinality(Nullable(String))", "Variant(LowCardinality(String))", "LowCardinality(String)", Field(String(""))}})
    {
        SCOPED_TRACE(name);
        auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=1, DEFAULT PATH TYPE " + name + ")");
        auto column = type->createColumn();
        auto & object = assert_cast<ColumnObject &>(*column);
        object.insert(Object{{"a", value}, {"b", value}});
        object.insert(Object{});
        ASSERT_EQ(object.getDefaultPathType()->getName(), name);
        ASSERT_EQ(object.getDynamicPaths().at("a")->getName(), expected_dynamic);
        ASSERT_EQ(object.getSharedDataPathsAndDefaultTypeValues().second->getName(), expected_shared);
        ASSERT_EQ((*object.getSharedDataPathsAndDefaultTypeValues().second)[0], value);
        ASSERT_FALSE(object.getDynamicPaths().at("a")->isDefaultAt(0));
        ASSERT_TRUE(object.getDynamicPaths().at("a")->isDefaultAt(1));

        auto check_structure = [&](const ColumnPtr & result)
        {
            const auto & result_object = assert_cast<const ColumnObject &>(*result);
            ASSERT_TRUE(object.structureEquals(result_object));
            ASSERT_EQ(result_object.getDefaultPathType()->getName(), name);
            ASSERT_EQ(result_object.getSharedDataPathsAndDefaultTypeValues().second->getName(), expected_shared);
            ASSERT_EQ(result_object.getDynamicPaths().at("a")->getName(), expected_dynamic);
        };
        check_structure(object.cloneEmpty());
        check_structure(object.cloneResized(3));
        check_structure(object.filter(IColumn::Filter{1, 0}, 1));
        check_structure(object.compress(true)->decompress());
        for (const auto & part : object.scatter(2, IColumn::Selector{0, 1}))
            check_structure(part->getPtr());

        /// Move a value from shared storage to a runtime path and back.
        auto other = type->createColumn();
        auto & other_object = assert_cast<ColumnObject &>(*other);
        other_object.setDynamicPaths(VectorWithMemoryTracking<String>{"b"});
        other_object.insertFrom(object, 0);
        ASSERT_EQ(other_object.getDynamicPaths().at("b")->getName(), expected_dynamic);
        ASSERT_EQ(object.compareAt(0, 0, other_object, 1), 0);
        SipHash hash1;
        SipHash hash2;
        object.updateHashWithValue(0, hash1);
        other_object.updateHashWithValue(0, hash2);
        ASSERT_EQ(hash1.get64(), hash2.get64());
        UInt32 weak1 = 0;
        UInt32 weak2 = 0;
        object.computeHashInto(0, 1, &weak1, true);
        other_object.computeHashInto(0, 1, &weak2, true);
        ASSERT_EQ(weak1, weak2);

        Arena arena;
        const char * begin = nullptr;
        auto bytes = object.serializeValueIntoArena(0, arena, begin, nullptr);
        ReadBufferFromMemory buffer(bytes);
        auto restored = type->createColumn();
        restored->deserializeAndInsertFromArena(buffer, nullptr);
        ASSERT_EQ(object.compareAt(0, 0, *restored, 1), 0);

        /// Field insertion follows the same null-input rules as JSON parsing: a null value
        /// is a missing path (`NULL` discriminator in the `Variant` column).
        object.insert(Object{{"a", Field()}, {"b", Field()}});
        ASSERT_TRUE(object.tryInsert(Object{{"a", Field()}, {"b", Field()}}));
        ASSERT_TRUE(object.getDynamicPaths().at("a")->isNullAt(2));
        ASSERT_TRUE(object.getDynamicPaths().at("a")->isNullAt(3));
        ASSERT_EQ(object.getSharedDataOffsets()[1], object.getSharedDataOffsets()[3]);
    }
}

TEST(ColumnObject, DefaultPathTypeDynamicPathLayout)
{
    /// Non-Nullable `DEFAULT PATH TYPE T`: dynamic paths are `Variant(T)` and explicit `default(T)` is preserved.
    {
        auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=2, DEFAULT PATH TYPE Int64)");
        auto column = type->createColumn();
        auto & object = assert_cast<ColumnObject &>(*column);
        object.insert(Object{{"a", Int64(42)}});
        object.insert(Object{});
        object.insert(Object{{"a", Int64(0)}, {"b", Int64(7)}});

        const auto & path_a = assert_cast<const ColumnVariant &>(*object.getDynamicPaths().at("a"));
        ASSERT_EQ(path_a.getName(), "Variant(Int64)");
        ASSERT_FALSE(path_a.isNullAt(0));
        ASSERT_TRUE(path_a.isNullAt(1));
        ASSERT_FALSE(path_a.isNullAt(2));
        ASSERT_EQ(path_a[0], Field(Int64(42)));
        ASSERT_EQ(path_a[1], Field());
        ASSERT_EQ(path_a[2], Field(Int64(0)));

        /// Explicit `default(T)` is distinguished from absent rows via the `Variant` discriminator.
        ASSERT_EQ(object[0], Field(Object{{"a", Int64(42)}}));
        ASSERT_EQ(object[1], Field(Object{}));
        ASSERT_EQ(object[2], Field(Object{{"a", Int64(0)}, {"b", Int64(7)}}));
    }

    /// Nullable `DEFAULT PATH TYPE Nullable(X)`: dynamic paths are `Variant(X)` and explicit `default(X)` is preserved.
    {
        auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=2, DEFAULT PATH TYPE Nullable(Int64))");
        auto column = type->createColumn();
        auto & object = assert_cast<ColumnObject &>(*column);
        object.insert(Object{{"a", Int64(42)}});
        object.insert(Object{});
        object.insert(Object{{"a", Int64(0)}, {"b", Int64(7)}});

        const auto & path_a = assert_cast<const ColumnVariant &>(*object.getDynamicPaths().at("a"));
        ASSERT_EQ(path_a.getName(), "Variant(Int64)");
        ASSERT_FALSE(path_a.isNullAt(0));
        ASSERT_TRUE(path_a.isNullAt(1));
        ASSERT_FALSE(path_a.isNullAt(2));

        ASSERT_EQ(object[0], Field(Object{{"a", Int64(42)}}));
        ASSERT_EQ(object[1], Field(Object{}));
        ASSERT_EQ(object[2], Field(Object{{"a", Int64(0)}, {"b", Int64(7)}}));
    }

    /// `LowCardinality(Nullable(X))`: dynamic paths are `Variant(LowCardinality(X))`.
    {
        auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=2, DEFAULT PATH TYPE LowCardinality(Nullable(String)))");
        auto column = type->createColumn();
        auto & object = assert_cast<ColumnObject &>(*column);
        object.insert(Object{{"a", String("hi")}});
        object.insert(Object{});
        object.insert(Object{{"a", String("")}, {"b", String("ok")}});

        const auto & path_a = assert_cast<const ColumnVariant &>(*object.getDynamicPaths().at("a"));
        ASSERT_EQ(path_a.getName(), "Variant(LowCardinality(String))");
        ASSERT_FALSE(path_a.isNullAt(0));
        ASSERT_TRUE(path_a.isNullAt(1));
        ASSERT_FALSE(path_a.isNullAt(2));

        ASSERT_EQ(object[0], Field(Object{{"a", String("hi")}}));
        ASSERT_EQ(object[1], Field(Object{}));
        ASSERT_EQ(object[2], Field(Object{{"a", String("")}, {"b", String("ok")}}));
    }
}

TEST(ColumnObject, DefaultPathTypeVariantCloneResized)
{
    /// Variant(T) stores sparse nested values. Truncating to an earlier row must also truncate the
    /// nested variant column according to the discriminators.
    auto variant_type = DataTypeFactory::instance().get("Variant(Int64)");
    auto variant = variant_type->createColumn();
    auto & column = assert_cast<ColumnVariant &>(*variant);
    column.insert(Int64(1));
    column.insertDefault();
    column.insert(Int64(3));
    column.insert(Int64(4));

    auto truncated = column.cloneResized(2);
    const auto & truncated_variant = assert_cast<const ColumnVariant &>(*truncated);
    ASSERT_EQ(truncated_variant.size(), 2);
    ASSERT_EQ(truncated_variant.getVariantByGlobalDiscriminator(0).size(), 1);
    truncated_variant.validateState();
    ASSERT_EQ((*truncated)[0], Field(Int64(1)));
    ASSERT_TRUE(truncated_variant.isNullAt(1));
}

TEST(ColumnObject, DefaultPathTypeGetName)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_types=10, max_dynamic_paths=20, DEFAULT PATH TYPE Int64, a UInt32)");
    auto col = type->createColumn();
    ASSERT_EQ(col->getName(), "Object(max_dynamic_paths=20, max_dynamic_types=10, DEFAULT PATH TYPE Int64, a UInt32)");
    auto plain = DataTypeFactory::instance().get("JSON(max_dynamic_types=10, max_dynamic_paths=20, a UInt32)")->createColumn();
    ASSERT_NE(col->getName(), plain->getName());
    ASSERT_FALSE(col->structureEquals(*plain));
}

TEST(ColumnObject, DefaultPathTypeInsertFieldMismatch)
{
    /// A value that cannot be converted to `T` must not leave subcolumns misaligned.
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64, t UInt32)");
    auto column = type->createColumn();
    auto & object = assert_cast<ColumnObject &>(*column);
    object.insert(Object{{"a", Int64(1)}, {"b", Int64(2)}, {"t", UInt64(1)}});

    /// "a" is a dynamic path, "b" is in shared data, "c" is a new path that goes to shared data.
    for (const auto & bad : {Object{{"a", String("x")}, {"t", UInt64(2)}}, Object{{"a", Int64(3)}, {"b", String("x")}, {"t", UInt64(2)}}, Object{{"c", String("x")}, {"t", UInt64(2)}}})
    {
        ASSERT_ANY_THROW(object.insert(bad));
        ASSERT_FALSE(object.tryInsert(bad));
        ASSERT_EQ(object.size(), 1);
        ASSERT_EQ(object.getTypedPaths().at("t")->size(), 1);
        ASSERT_EQ(object.getDynamicPaths().size(), 1);
        ASSERT_EQ(object.getDynamicPaths().at("a")->size(), 1);
        ASSERT_EQ(object.getSharedDataPathsAndDefaultTypeValues().first->size(), 1);
        ASSERT_EQ(object.getSharedDataPathsAndDefaultTypeValues().second->size(), 1);
    }

    object.insert(Object{{"a", Int64(3)}, {"b", Int64(4)}});
    ASSERT_EQ(object.size(), 2);
    ASSERT_EQ(object[1], Field(Object{{"a", Int64(3)}, {"b", Int64(4)}, {"t", UInt64(0)}}));
}

TEST(ColumnObject, DefaultPathTypeInsertFieldConversion)
{
    /// `convertFieldToType` parses JSON string literals into `Object` fields already converted to `T`,
    /// after which `ColumnObject::insert` accepts them directly.
    for (const auto & [name, json_text, expected] : {
             std::tuple{"String", String(R"({"a":1,"b":1})"), Field(String("1"))},
             std::tuple{"Float64", String(R"({"a":1,"b":1})"), Field(Float64(1))},
             std::tuple{"Int64", String(R"({"a":"7","b":"7"})"), Field(Int64(7))},
             std::tuple{"Nullable(Int64)", String(R"({"a":"7","b":"7"})"), Field(Int64(7))},
             std::tuple{"Array(String)", String(R"({"a":[1,2],"b":[1,2]})"), Field(Array{String("1"), String("2")})}})
    {
        auto type = DataTypeFactory::instance().get(std::string("JSON(max_dynamic_paths=1, DEFAULT PATH TYPE ") + name + ")");
        auto column = type->createColumn();
        auto & object = assert_cast<ColumnObject &>(*column);
        auto converted = convertFieldToType(Field(json_text), *type);
        ASSERT_FALSE(converted.isNull()) << name;
        object.insert(converted);
        ASSERT_TRUE(object.tryInsert(converted));
        ASSERT_EQ(object.getSharedDataPathsAndDefaultTypeValues().second->size(), 2);
        for (size_t row = 0; row != 2; ++row)
            ASSERT_EQ(object[row], Field(Object{{"a", expected}, {"b", expected}})) << name;
    }
}

TEST(ColumnObject, DefaultPathTypeInsertRangeFromDifferentLayouts)
{
    for (const std::string & type_name : {"JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Int64)", "JSON(max_dynamic_paths=1, DEFAULT PATH TYPE Nullable(Int64))"})
    {
        auto type = DataTypeFactory::instance().get(type_name);
        const bool is_nullable = type_name.contains("Nullable");

        /// Source: "a" is a dynamic path, "b" is in shared data.
        auto src = type->createColumn();
        auto & src_object = assert_cast<ColumnObject &>(*src);
        src_object.insert(Object{{"a", Int64(1)}, {"b", Int64(2)}});
        src_object.insert(Object{{"b", Int64(0)}});
        src_object.insert(Object{});
        src_object.insert(Object{{"a", Int64(0)}});

        /// Destination: "b" is a dynamic path, "a" goes to shared data.
        auto dst = type->createColumn();
        auto & dst_object = assert_cast<ColumnObject &>(*dst);
        dst_object.insert(Object{{"b", Int64(5)}});
        dst_object.insertRangeFrom(src_object, 0, src_object.size());
        dst_object.insertFrom(src_object, 0);

        ASSERT_EQ(dst_object.size(), 6);
        ASSERT_TRUE(dst_object.getDynamicPaths().contains("b"));
        ASSERT_FALSE(dst_object.getDynamicPaths().contains("a"));
        ASSERT_EQ(dst_object[0], Field(Object{{"b", Int64(5)}}));
        for (size_t i = 0; i != src_object.size(); ++i)
        {
            ASSERT_EQ(dst_object[i + 1], src_object[i]) << type_name;
            ASSERT_EQ(dst_object.compareAt(i + 1, i, src_object, 1), 0) << type_name;
            SipHash dst_hash;
            SipHash src_hash;
            dst_object.updateHashWithValue(i + 1, dst_hash);
            src_object.updateHashWithValue(i, src_hash);
            ASSERT_EQ(dst_hash.get64(), src_hash.get64()) << type_name;
        }
        ASSERT_EQ(dst_object[5], src_object[0]);

        auto same = type->createColumn();
        same->insertRangeFrom(src_object, 0, src_object.size());
        for (size_t i = 0; i != src_object.size(); ++i)
            ASSERT_EQ((*same)[i], src_object[i]);
        if (is_nullable)
        {
            for (const auto & [_, path_column] : assert_cast<const ColumnObject &>(*same).getDynamicPaths())
                assert_cast<const ColumnVariant &>(*path_column).validateState();
        }
    }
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

static Field deserializeFieldFromSharedData(IColumn * values, size_t n)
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

TEST(ColumnObject, InsertFromMappingAfterRollback)
{
    for (bool insert_range : {false, true})
    {
        SCOPED_TRACE(insert_range);
        auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=2, typed UInt32)");
        auto source = type->createColumn();
        source->insert(Object{{"typed", Field{7u}}, {"a", Field{42u}}});
        auto column = type->createColumn();
        auto & destination = assert_cast<ColumnObject &>(*column);
        const auto & destination_const = destination;
        auto checkpoint = destination.getCheckpoint();

        auto insert = [&]
        {
            if (insert_range)
                destination.insertRangeFrom(*source, 0, 1);
            else
                destination.insertFrom(*source, 0);
        };

        insert();
        insert();
        ASSERT_EQ(destination.size(), 2);
        destination.rollback(*checkpoint);
        ASSERT_TRUE(destination.empty());
        ASSERT_TRUE(destination_const.getDynamicPaths().empty());

        insert();
        insert();
        ASSERT_EQ(destination.size(), 2);
        ASSERT_EQ(destination_const.getDynamicPaths().size(), 1);
        ASSERT_EQ(destination_const.getDynamicPaths().at("a")->size(), 2);
        ASSERT_EQ(destination_const.getTypedPaths().at("typed")->size(), 2);
        ASSERT_EQ(destination_const.getSharedDataPtr()->size(), 2);
        ASSERT_EQ(destination[0], (Object{{"typed", Field{7u}}, {"a", Field{42u}}}));
        ASSERT_EQ(destination[1], destination[0]);
    }
}

TEST(ColumnObject, InsertFromMappingAfterSourceAddsPath)
{
    for (bool insert_range : {false, true})
    {
        SCOPED_TRACE(insert_range);
        auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=2)");
        auto source = type->createColumn();
        source->insert(Object{{"a", Field{42u}}});
        auto column = type->createColumn();
        auto & destination = assert_cast<ColumnObject &>(*column);
        const auto & destination_const = destination;

        auto insert = [&](size_t row)
        {
            if (insert_range)
                destination.insertRangeFrom(*source, row, 1);
            else
                destination.insertFrom(*source, row);
        };

        insert(0);
        source->insert(Object{{"a", Field{43u}}, {"b", Field{44u}}});
        insert(1);
        insert(0);

        ASSERT_EQ(destination.size(), 3);
        ASSERT_EQ(destination_const.getDynamicPaths().size(), 2);
        ASSERT_EQ(destination_const.getDynamicPaths().at("a")->size(), 3);
        ASSERT_EQ(destination_const.getDynamicPaths().at("b")->size(), 3);
        ASSERT_EQ(destination_const.getSharedDataPtr()->size(), 3);
        ASSERT_EQ(destination[0], (Object{{"a", Field{42u}}}));
        ASSERT_EQ(destination[1], (Object{{"a", Field{43u}}, {"b", Field{44u}}}));
        ASSERT_EQ(destination[2], destination[0]);
    }
}

TEST(ColumnObject, InsertFromFixedDynamicStructure)
{
    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=4)");

    auto source_column = type->createColumn();
    auto & source = assert_cast<ColumnObject &>(*source_column);
    source.insert(Object{{"a", Field{1u}}, {"b", Field{2u}}});
    source.insert(Object{{"a", Field{3u}}, {"c", Field{"x"}}});
    ASSERT_EQ(source.getDynamicStructureId(), 0);
    source.fixDynamicStructure();
    ASSERT_NE(source.getDynamicStructureId(), 0);

    for (bool insert_range : {false, true})
    {
        SCOPED_TRACE(insert_range);
        auto column = type->createColumn();
        auto & destination = assert_cast<ColumnObject &>(*column);
        destination.setDynamicPaths(VectorWithMemoryTracking<String>{"a", "d"});
        destination.fixDynamicStructure();
        const auto structure_id = destination.getDynamicStructureId();
        ASSERT_NE(structure_id, 0);
        ASSERT_NE(structure_id, source.getDynamicStructureId());

        /// The second pass uses the cached mapping.
        for (size_t pass = 0; pass != 2; ++pass)
        {
            if (insert_range)
            {
                destination.insertRangeFrom(source, 0, 2);
            }
            else
            {
                destination.insertFrom(source, 0);
                destination.insertFrom(source, 1);
            }
        }

        const auto & destination_const = destination;
        ASSERT_EQ(destination.size(), 4);
        ASSERT_EQ(destination_const.getDynamicPaths().size(), 2);
        ASSERT_EQ(destination_const.getDynamicPaths().at("d")->size(), 4);
        for (size_t i = 0; i != 4; ++i)
            ASSERT_EQ(destination[i], source[i % 2]);

        ASSERT_EQ(assert_cast<const ColumnObject &>(*destination.clone()).getDynamicStructureId(), structure_id);
        auto empty_column = destination.cloneEmpty();
        auto & empty = assert_cast<ColumnObject &>(*empty_column);
        ASSERT_EQ(empty.getDynamicStructureId(), structure_id);
        empty.setMaxDynamicPaths(4);
        ASSERT_EQ(empty.getDynamicStructureId(), 0);
    }
}

/// `LOGICAL_ERROR` aborts instead of unwinding in debug and sanitizer builds, which are the builds that run unit tests.
#ifdef DEBUG_OR_SANITIZER_BUILD

TEST(ColumnObjectDeathTest, ChangeFixedDynamicStructure)
{
    ::testing::FLAGS_gtest_death_test_style = "threadsafe";

    auto type = DataTypeFactory::instance().get("JSON(max_dynamic_paths=4)");
    auto column = type->createColumn();
    auto & object = assert_cast<ColumnObject &>(*column);
    auto checkpoint = object.getCheckpoint();
    object.insert(Object{{"a", Field{1u}}});
    object.fixDynamicStructure();

    VectorWithMemoryTracking<std::pair<String, ColumnPtr>> new_paths;
    new_paths.emplace_back("b", ColumnDynamic::create());
    EXPECT_DEATH(object.setDynamicPaths(new_paths), "Cannot add dynamic paths to non-empty Object column with fixed dynamic structure");
    EXPECT_DEATH(object.rollback(*checkpoint), "Cannot rollback Object column with fixed dynamic structure");
}

#endif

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
    auto & shared_data_values_chars = assert_cast<ColumnString &>(*shared_data_values).getChars();
    {
        WriteBufferFromVector<ColumnString::Chars> value_buf(shared_data_values_chars, AppendModeTag());
        encodeDataType(DB::make_intrusive<DataTypeNothing>(), value_buf);
    }
    assert_cast<ColumnString &>(*shared_data_values).getOffsets().push_back(shared_data_values_chars.size());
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
