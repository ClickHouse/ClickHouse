#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDate.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <DataTypes/DataTypeNested.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>

#include <gtest/gtest.h>

using namespace DB;

namespace
{

ColumnPtr makeSampleStringIntMap()
{
    auto keys = ColumnString::create();
    auto values = ColumnInt64::create();
    auto offsets = ColumnArray::ColumnOffsets::create();

    keys->insertData("a", 1);
    values->insertValue(10);
    keys->insertData("b", 1);
    values->insertValue(20);
    offsets->getData().push_back(2);

    keys->insertData("b", 1);
    values->insertValue(30);
    offsets->getData().push_back(3);

    offsets->getData().push_back(3);

    return ColumnMap::create(std::move(keys), std::move(values), std::move(offsets));
}

}

TEST(MapDynamicSubcolumn, PreservesAndUnwrapsColumnReplicated)
{
    auto map_type = make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeInt64>());
    auto nested_map = makeSampleStringIntMap();

    auto indexes = ColumnUInt8::create();
    indexes->insertValue(0);
    indexes->insertValue(1);
    indexes->insertValue(0);
    indexes->insertValue(2);
    indexes->insertValue(1);
    ColumnPtr replicated = ColumnReplicated::create(nested_map, std::move(indexes));

    /// `IDataType::getSubcolumn` and `tryGetSubcolumn` must unwrap `ColumnReplicated`
    /// and re-wrap the extracted dynamic subcolumn without throwing `ILLEGAL_COLUMN`.
    for (bool use_try : {false, true})
    {
        ColumnPtr extracted;
        ASSERT_NO_THROW(extracted = use_try ? map_type->tryGetSubcolumn("key_a", replicated) : map_type->getSubcolumn("key_a", replicated));
        ASSERT_NE(extracted, nullptr);
        EXPECT_NE(typeid_cast<const ColumnReplicated *>(extracted.get()), nullptr);
        ASSERT_EQ(extracted->size(), 5u);
        auto full = extracted->convertToFullColumnIfReplicated();
        const auto & data = assert_cast<const ColumnInt64 &>(*full).getData();
        EXPECT_EQ(data[0], 10);
        EXPECT_EQ(data[1], 0);
        EXPECT_EQ(data[2], 10);
        EXPECT_EQ(data[3], 0);
        EXPECT_EQ(data[4], 0);
    }

    EXPECT_EQ(map_type->tryGetSubcolumn("nonexistent_subcolumn", replicated), nullptr);

    /// Direct `getDynamicSubcolumnInfo` with default `SerializationMap` and a `ColumnReplicated`
    /// or `ColumnConst` must unwrap safely instead of hitting `assert_cast<const ColumnMap &>` UB.
    auto direct_data = ISerialization::SubstreamData(map_type->getDefaultSerialization()).withType(map_type).withColumn(replicated);
    auto direct_info = map_type->getDynamicSubcolumnInfo("key_b", direct_data, 0, true);
    ASSERT_NE(direct_info, nullptr);
    ASSERT_NE(direct_info->data.column, nullptr);
    const auto & direct_vals = assert_cast<const ColumnInt64 &>(*direct_info->data.column).getData();
    ASSERT_EQ(direct_vals.size(), 5u);
    EXPECT_EQ(direct_vals[0], 20);
    EXPECT_EQ(direct_vals[1], 30);
    EXPECT_EQ(direct_vals[2], 20);
    EXPECT_EQ(direct_vals[3], 0);
    EXPECT_EQ(direct_vals[4], 30);

    ColumnPtr const_map = ColumnConst::create(nested_map->cut(0, 1), 4);
    auto const_data = ISerialization::SubstreamData(map_type->getDefaultSerialization()).withType(map_type).withColumn(const_map);
    auto const_info = map_type->getDynamicSubcolumnInfo("key_a", const_data, 0, true);
    ASSERT_NE(const_info, nullptr);
    ASSERT_NE(const_info->data.column, nullptr);
    const auto & const_vals = assert_cast<const ColumnInt64 &>(*const_info->data.column).getData();
    ASSERT_EQ(const_vals.size(), 4u);
    for (size_t i = 0; i < 4; ++i)
        EXPECT_EQ(const_vals[i], 10);

    /// `ColumnReplicated(ColumnConst(ColumnMap))` must also unwrap cleanly without nested special wrappers.
    auto const_indexes = ColumnUInt8::create();
    const_indexes->insertValue(0);
    const_indexes->insertValue(1);
    const_indexes->insertValue(0);
    ColumnPtr inner_const = ColumnConst::create(nested_map->cut(0, 1), 2);
    ColumnPtr replicated_const = ColumnReplicated::create(inner_const, std::move(const_indexes));
    auto rep_const_data = ISerialization::SubstreamData(map_type->getDefaultSerialization()).withType(map_type).withColumn(replicated_const);
    auto rep_const_info = map_type->getDynamicSubcolumnInfo("key_a", rep_const_data, 0, true);
    ASSERT_NE(rep_const_info, nullptr);
    ASSERT_NE(rep_const_info->data.column, nullptr);
    ASSERT_EQ(rep_const_info->data.column->size(), 3u);
    for (size_t i = 0; i < 3; ++i)
        EXPECT_EQ(assert_cast<const ColumnInt64 &>(*rep_const_info->data.column).getData()[i], 10);

    /// `IDataType::getSubcolumn` on `ColumnReplicated(Tuple(x Sparse(Int64)))` must strip `ColumnSparse`
    /// before re-wrapping in `ColumnReplicated` (never producing `ColumnReplicated(ColumnSparse)`).
    auto tuple_type = make_intrusive<DataTypeTuple>(DataTypes{make_intrusive<DataTypeInt64>()}, Names{"x"});
    auto sparse_vals = ColumnInt64::create();
    sparse_vals->insertDefault();
    sparse_vals->insertValue(77);
    auto sparse_offsets = ColumnUInt64::create();
    sparse_offsets->insertValue(1);
    ColumnPtr sparse_col = ColumnSparse::create(std::move(sparse_vals), std::move(sparse_offsets), 3);
    Columns tuple_cols{sparse_col};
    ColumnPtr tuple_col = ColumnTuple::create(std::move(tuple_cols));
    auto tup_indexes = ColumnUInt8::create();
    tup_indexes->insertValue(0);
    tup_indexes->insertValue(1);
    tup_indexes->insertValue(2);
    tup_indexes->insertValue(1);
    ColumnPtr rep_tuple = ColumnReplicated::create(tuple_col, std::move(tup_indexes));

    ColumnPtr extracted_sparse;
    ASSERT_NO_THROW(extracted_sparse = tuple_type->getSubcolumn("x", rep_tuple));
    ASSERT_NE(extracted_sparse, nullptr);
    const auto * rep_extracted = typeid_cast<const ColumnReplicated *>(extracted_sparse.get());
    ASSERT_NE(rep_extracted, nullptr);
    EXPECT_EQ(typeid_cast<const ColumnSparse *>(rep_extracted->getNestedColumn().get()), nullptr);
    auto full_sparse = extracted_sparse->convertToFullColumnIfReplicated();
    const auto & sparse_data = assert_cast<const ColumnInt64 &>(*full_sparse).getData();
    ASSERT_EQ(sparse_data.size(), 4u);
    EXPECT_EQ(sparse_data[0], 0);
    EXPECT_EQ(sparse_data[1], 77);
    EXPECT_EQ(sparse_data[2], 0);
    EXPECT_EQ(sparse_data[3], 77);
}

TEST(MapDynamicSubcolumn, RejectsTrailingGarbageInKeyName)
{
    auto uint_map = make_intrusive<DataTypeMap>(make_intrusive<DataTypeUInt64>(), make_intrusive<DataTypeInt64>());
    EXPECT_TRUE(uint_map->hasSubcolumn("key_123"));
    EXPECT_FALSE(uint_map->hasSubcolumn("key_123abc"));
    EXPECT_FALSE(uint_map->hasSubcolumn("key_123 "));

    auto date_map = make_intrusive<DataTypeMap>(make_intrusive<DataTypeDate>(), make_intrusive<DataTypeInt64>());
    EXPECT_TRUE(date_map->hasSubcolumn("key_2020-01-01"));
    EXPECT_FALSE(date_map->hasSubcolumn("key_2020-01-01junk"));
}

TEST(MapDynamicSubcolumn, DirectTypeWalkHandlesNestedMapsAndWideJSON)
{
    auto str_type = make_intrusive<DataTypeString>();
    auto int32_type = make_intrusive<DataTypeInt32>();
    auto int64_type = make_intrusive<DataTypeInt64>();
    auto map_i32 = make_intrusive<DataTypeMap>(str_type, int32_type);
    auto map_i64 = make_intrusive<DataTypeMap>(str_type, int64_type);

    /// Wide JSON nested inside Tuple (separate type instances as after DETACH/ATTACH)
    DataTypeObject::TypedPathsMap typed_paths;
    for (size_t i = 0; i < 16; ++i)
        typed_paths.emplace("key_p" + std::to_string(i), str_type);
    typed_paths.emplace("m", map_i32);

    DataTypeObject::TypedPathsMap typed_paths_copy = typed_paths;
    DataTypeObject::TypedPathsMap typed_paths_altered = typed_paths;
    typed_paths_altered["m"] = map_i64;

    auto json_a = make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON, typed_paths);
    auto json_b = make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON, typed_paths_copy);
    auto json_altered = make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON, typed_paths_altered);

    auto tuple_json_a = make_intrusive<DataTypeTuple>(DataTypes{json_a}, Strings{"j"});
    auto tuple_json_b = make_intrusive<DataTypeTuple>(DataTypes{json_b}, Strings{"j"});
    auto tuple_json_altered = make_intrusive<DataTypeTuple>(DataTypes{json_altered}, Strings{"j"});

    /// Ordinary `key_...` JSON paths inside Tuple are not Map key subcolumns.
    EXPECT_FALSE(trySplitMapKeyValueSubcolumn(*tuple_json_a, "j.key_p1").has_value());
    EXPECT_FALSE(isAlteredMapKeyValueSubcolumn(*tuple_json_a, *tuple_json_b, "j.key_p1", "j.key_p1"));
    EXPECT_FALSE(isAlteredMapKeyValueSubcolumn(*tuple_json_a, *tuple_json_altered, "j.key_p1", "j.key_p1"));

    /// Typed Map inside JSON inside Tuple resolves owner and detects alters.
    auto json_map_split = trySplitMapKeyValueSubcolumn(*tuple_json_a, "j.m.key_x");
    ASSERT_TRUE(json_map_split.has_value());
    EXPECT_EQ(json_map_split->owner_subcolumn_name, "j.m");
    EXPECT_EQ(json_map_split->key_subcolumn_name, "key_x");
    EXPECT_TRUE(json_map_split->owner_type->equals(*map_i32));
    EXPECT_FALSE(isAlteredMapKeyValueSubcolumn(*tuple_json_a, *tuple_json_b, "j.m.key_x", "j.m.key_x"));
    EXPECT_TRUE(isAlteredMapKeyValueSubcolumn(*tuple_json_a, *tuple_json_altered, "j.m.key_x", "j.m.key_x"));

    /// Tuple with dotted element name alongside prefix element name.
    auto dotted_tuple = make_intrusive<DataTypeTuple>(DataTypes{str_type, map_i32}, Strings{"a", "a.b"});
    auto dotted_split = trySplitMapKeyValueSubcolumn(*dotted_tuple, "a.b.key_k");
    ASSERT_TRUE(dotted_split.has_value());
    EXPECT_EQ(dotted_split->owner_subcolumn_name, "a.b");
    EXPECT_EQ(dotted_split->key_subcolumn_name, "key_k");
    EXPECT_TRUE(dotted_split->owner_type->equals(*map_i32));

    /// Nested(m Map) and Array(Map) preserve outer Array depth on owner and value types.
    auto nested_i32 = createNested(DataTypes{map_i32}, Names{"m"});
    auto nested_i64 = createNested(DataTypes{map_i64}, Names{"m"});
    auto nested_split = trySplitMapKeyValueSubcolumn(*nested_i32, "m.key_k");
    ASSERT_TRUE(nested_split.has_value());
    EXPECT_EQ(nested_split->owner_subcolumn_name, "m");
    EXPECT_TRUE(nested_split->owner_type->equals(*make_intrusive<DataTypeArray>(map_i32)));
    EXPECT_FALSE(isAlteredMapKeyValueSubcolumn(*nested_i32, *nested_i32, "m.key_k", "m.key_k"));
    EXPECT_TRUE(isAlteredMapKeyValueSubcolumn(*nested_i32, *nested_i64, "m.key_k", "m.key_k"));

    /// Map altered to JSON must still be flagged as altered for `key_a`.
    EXPECT_TRUE(isAlteredMapKeyValueSubcolumn(*map_i32, *json_a, "key_a", "key_a"));
    EXPECT_FALSE(isAlteredMapKeyValueSubcolumn(*json_a, *json_b, "key_a", "key_a"));

    /// Overlapping dotted tuple names and declared shadowing must match normal SubcolumnResolution precedence.
    auto map_str = make_intrusive<DataTypeMap>(str_type, str_type);
    auto overlap_part = make_intrusive<DataTypeTuple>(
        DataTypes{map_i32, map_i32, map_i32, int32_type},
        Strings{"a", "a.b", "a.key_b", "a.key_x"});
    auto overlap_storage = make_intrusive<DataTypeTuple>(
        DataTypes{map_str, map_i32, map_i32, int32_type},
        Strings{"a", "a.b", "a.key_b", "a.key_x"});

    auto overlap_ab = trySplitMapKeyValueSubcolumn(*overlap_storage, "a.b.key_x");
    ASSERT_TRUE(overlap_ab.has_value());
    EXPECT_EQ(overlap_ab->owner_subcolumn_name, "a.b");
    EXPECT_EQ(overlap_ab->key_subcolumn_name, "key_x");
    EXPECT_FALSE(isAlteredMapKeyValueSubcolumn(*overlap_part, *overlap_storage, "a.b.key_x", "a.b.key_x"));

    auto overlap_akeyb = trySplitMapKeyValueSubcolumn(*overlap_storage, "a.key_b.key_x");
    ASSERT_TRUE(overlap_akeyb.has_value());
    EXPECT_EQ(overlap_akeyb->owner_subcolumn_name, "a.key_b");
    EXPECT_EQ(overlap_akeyb->key_subcolumn_name, "key_x");
    EXPECT_FALSE(isAlteredMapKeyValueSubcolumn(*overlap_part, *overlap_storage, "a.key_b.key_x", "a.key_b.key_x"));

    /// Declared tuple element `a.key_x` shadows dynamic key `key_x` of sibling map `a`.
    EXPECT_FALSE(trySplitMapKeyValueSubcolumn(*overlap_storage, "a.key_x").has_value());
    EXPECT_FALSE(isAlteredMapKeyValueSubcolumn(*overlap_part, *overlap_storage, "a.key_x", "a.key_x"));

    /// Nested Map reached through `.values` resolves owner `values` and detects inner alters.
    auto map_of_map_i32 = make_intrusive<DataTypeMap>(str_type, map_i32);
    auto map_of_map_str = make_intrusive<DataTypeMap>(str_type, map_str);
    auto map_values_split = trySplitMapKeyValueSubcolumn(*map_of_map_str, "values.key_absent");
    ASSERT_TRUE(map_values_split.has_value());
    EXPECT_EQ(map_values_split->owner_subcolumn_name, "values");
    EXPECT_EQ(map_values_split->key_subcolumn_name, "key_absent");
    EXPECT_TRUE(map_values_split->owner_type->equals(*make_intrusive<DataTypeArray>(map_str)));
    EXPECT_TRUE(isAlteredMapKeyValueSubcolumn(*map_of_map_i32, *map_of_map_str, "values.key_absent", "values.key_absent"));
    EXPECT_FALSE(isAlteredMapKeyValueSubcolumn(*map_of_map_i32, *map_of_map_i32, "values.key_absent", "values.key_absent"));
}
