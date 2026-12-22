#include <Columns/ColumnArray.h>
#include <Columns/ColumnConst.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnReplicated.h>
#include <Columns/ColumnSparse.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeVariant.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/SerializationArray.h>
#include <DataTypes/Serializations/SerializationInfo.h>
#include <DataTypes/Serializations/SerializationInfoSettings.h>
#include <DataTypes/Serializations/SerializationMap.h>
#include <DataTypes/Serializations/SerializationNamed.h>
#include <DataTypes/Serializations/SerializationObject.h>
#include <DataTypes/Serializations/SerializationTuple.h>
#include <IO/WriteBufferFromString.h>
#include <Common/Exception.h>

#include <gtest/gtest.h>

using namespace DB;

namespace
{

SerializationPtr unwrapNamed(const SerializationPtr & ser)
{
    if (const auto * named = typeid_cast<const SerializationNamed *>(ser.get()))
        return named->getNested();
    return ser;
}

}

TEST(MapNormalizeKeys, SerializationInfoSettingsAndJSON)
{
    /// `map_normalize_keys = true` requires `WITH_TYPES`.
    EXPECT_THROW(
        SerializationInfoSettings(
            1.0, false, false,
            MergeTreeSerializationInfoVersion::BASIC,
            MergeTreeStringSerializationVersion::SINGLE_STREAM,
            MergeTreeNullableSerializationVersion::BASIC,
            MergeTreeMapSerializationVersion::BASIC,
            true,
            /*map_normalize_keys_=*/true),
        Exception);

    /// `map_normalize_keys = false` downgrades to BASIC and omits the JSON key.
    {
        SerializationInfoSettings settings(
            1.0, false, false,
            MergeTreeSerializationInfoVersion::WITH_TYPES,
            MergeTreeStringSerializationVersion::SINGLE_STREAM,
            MergeTreeNullableSerializationVersion::BASIC,
            MergeTreeMapSerializationVersion::BASIC,
            false,
            /*map_normalize_keys_=*/false);
        SerializationInfoByName infos(settings);
        EXPECT_EQ(infos.getVersion(), MergeTreeSerializationInfoVersion::BASIC);
        EXPECT_FALSE(infos.getSettings().map_normalize_keys);
        WriteBufferFromOwnString buf;
        infos.writeJSON(buf);
        EXPECT_EQ(buf.str().find("map_normalize_keys"), std::string::npos);
    }

    /// `map_normalize_keys = true` keeps WITH_TYPES, persists even with empty columns, and round-trips via JSON.
    {
        SerializationInfoSettings settings(
            1.0, false, false,
            MergeTreeSerializationInfoVersion::WITH_TYPES,
            MergeTreeStringSerializationVersion::SINGLE_STREAM,
            MergeTreeNullableSerializationVersion::BASIC,
            MergeTreeMapSerializationVersion::BASIC,
            true,
            /*map_normalize_keys_=*/true);
        SerializationInfoByName infos(settings);
        EXPECT_EQ(infos.getVersion(), MergeTreeSerializationInfoVersion::WITH_TYPES);
        EXPECT_TRUE(infos.needsPersistence());
        EXPECT_TRUE(infos.getSettings().map_normalize_keys);

        WriteBufferFromOwnString buf;
        infos.writeJSON(buf);
        const String json = buf.str();
        EXPECT_NE(json.find("\"map_normalize_keys\":true"), std::string::npos);

        auto loaded = SerializationInfoByName::readJSONFromString({}, json);
        EXPECT_EQ(loaded.getVersion(), MergeTreeSerializationInfoVersion::WITH_TYPES);
        EXPECT_TRUE(loaded.getSettings().map_normalize_keys);
        EXPECT_EQ(loaded.getSettings().map_serialization_version, MergeTreeMapSerializationVersion::BASIC);
    }

    /// Non-boolean or version-0 `map_normalize_keys` must be rejected.
    EXPECT_THROW(
        SerializationInfoByName::readJSONFromString(
            {}, R"({"columns":[],"map_normalize_keys":1,"types_serialization_versions":{"string":0},"version":1})"),
        Exception);
    EXPECT_THROW(
        SerializationInfoByName::readJSONFromString(
            {}, R"({"columns":[],"map_normalize_keys":true,"version":0})"),
        Exception);

    /// `enableAllSupportedSerializations` never enables `map_normalize_keys`.
    EXPECT_FALSE(SerializationInfoSettings::enableAllSupportedSerializations().map_normalize_keys);
}

TEST(MapNormalizeKeys, EligibilityAndAutoTruncation)
{
    SerializationInfoSettings norm_basic(
        1.0, false, false,
        MergeTreeSerializationInfoVersion::WITH_TYPES,
        MergeTreeStringSerializationVersion::SINGLE_STREAM,
        MergeTreeNullableSerializationVersion::BASIC,
        MergeTreeMapSerializationVersion::BASIC,
        true,
        /*map_normalize_keys_=*/true);
    SerializationInfoSettings norm_buckets(
        1.0, false, false,
        MergeTreeSerializationInfoVersion::WITH_TYPES,
        MergeTreeStringSerializationVersion::SINGLE_STREAM,
        MergeTreeNullableSerializationVersion::BASIC,
        MergeTreeMapSerializationVersion::WITH_BUCKETS,
        true,
        /*map_normalize_keys_=*/true);
    SerializationInfoSettings raw_basic(
        1.0, false, false,
        MergeTreeSerializationInfoVersion::WITH_TYPES,
        MergeTreeStringSerializationVersion::SINGLE_STREAM,
        MergeTreeNullableSerializationVersion::BASIC,
        MergeTreeMapSerializationVersion::BASIC,
        true,
        /*map_normalize_keys_=*/false);
    SerializationInfoSettings raw_buckets(
        1.0, false, false,
        MergeTreeSerializationInfoVersion::WITH_TYPES,
        MergeTreeStringSerializationVersion::SINGLE_STREAM,
        MergeTreeNullableSerializationVersion::BASIC,
        MergeTreeMapSerializationVersion::WITH_BUCKETS,
        true,
        /*map_normalize_keys_=*/false);

    /// Top-level `Map(String, V)` with arbitrary value types is eligible and pooled separately from non-normalized.
    auto str_map = make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeInt64>());
    auto ser_norm = str_map->getSerialization(norm_basic);
    auto ser_raw = str_map->getSerialization(raw_basic);
    auto ser_buckets = str_map->getSerialization(norm_buckets);

    ASSERT_NE(ser_norm.get(), ser_raw.get());
    EXPECT_TRUE(assert_cast<const SerializationMap &>(*ser_norm).hasNormalizedKeys());
    EXPECT_FALSE(assert_cast<const SerializationMap &>(*ser_raw).hasNormalizedKeys());
    EXPECT_TRUE(assert_cast<const SerializationMap &>(*ser_buckets).hasNormalizedKeys());

    auto variant_val_map = make_intrusive<DataTypeMap>(
        make_intrusive<DataTypeString>(),
        make_intrusive<DataTypeVariant>(DataTypes{make_intrusive<DataTypeInt64>(), make_intrusive<DataTypeString>()}));
    EXPECT_TRUE(assert_cast<const SerializationMap &>(*variant_val_map->getSerialization(norm_basic)).hasNormalizedKeys());

    auto dynamic_val_map = make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeDynamic>());
    EXPECT_TRUE(assert_cast<const SerializationMap &>(*dynamic_val_map->getSerialization(norm_basic)).hasNormalizedKeys());

    auto json_val_map = make_intrusive<DataTypeMap>(
        make_intrusive<DataTypeString>(), make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON));
    EXPECT_TRUE(assert_cast<const SerializationMap &>(*json_val_map->getSerialization(norm_basic)).hasNormalizedKeys());

    /// Non-String keys are ineligible.
    auto uint_map = make_intrusive<DataTypeMap>(make_intrusive<DataTypeUInt64>(), make_intrusive<DataTypeInt64>());
    EXPECT_FALSE(DataTypeMap::isNormalizableMapType(*uint_map));
    EXPECT_FALSE(assert_cast<const SerializationMap &>(*uint_map->getSerialization(norm_basic)).hasNormalizedKeys());

    auto lc_map = make_intrusive<DataTypeMap>(
        make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), make_intrusive<DataTypeInt64>());
    EXPECT_FALSE(DataTypeMap::isNormalizableMapType(*lc_map));
    EXPECT_FALSE(assert_cast<const SerializationMap &>(*lc_map->getSerialization(norm_basic)).hasNormalizedKeys());

    /// Every non-Map container (`Tuple`, `Array`, `Variant`, `Dynamic`, `JSON`) and nested `Map` values
    /// automatically truncate `map_normalize_keys = false` while preserving `WITH_BUCKETS`.
    auto tuple_type = make_intrusive<DataTypeTuple>(DataTypes{str_map}, Names{"m"});
    {
        auto tuple_ser_settings = static_cast<const IDataType &>(*tuple_type).getSerialization(norm_buckets);
        const auto & elem_map = assert_cast<const SerializationMap &>(
            *unwrapNamed(assert_cast<const SerializationTuple &>(*tuple_ser_settings).getElementsSerializations()[0]));
        EXPECT_FALSE(elem_map.hasNormalizedKeys());
        EXPECT_EQ(elem_map.getMapSerializationVersion(), MergeTreeMapSerializationVersion::WITH_BUCKETS);

        auto tuple_info = tuple_type->createSerializationInfo(norm_buckets);
        auto tuple_ser_info = tuple_type->getSerialization(*tuple_info);
        const auto & elem_map_info = assert_cast<const SerializationMap &>(
            *unwrapNamed(assert_cast<const SerializationTuple &>(*tuple_ser_info).getElementsSerializations()[0]));
        EXPECT_FALSE(elem_map_info.hasNormalizedKeys());
        EXPECT_EQ(elem_map_info.getMapSerializationVersion(), MergeTreeMapSerializationVersion::WITH_BUCKETS);

        /// `SerializationInfoTuple::createWithType` (used during mutations) must also clear `map_normalize_keys`.
        auto tuple_rebuilt = tuple_info->createWithType(*tuple_type, *tuple_type, norm_buckets);
        auto tuple_ser_rebuilt = tuple_type->getSerialization(*tuple_rebuilt);
        const auto & elem_map_rebuilt = assert_cast<const SerializationMap &>(
            *unwrapNamed(assert_cast<const SerializationTuple &>(*tuple_ser_rebuilt).getElementsSerializations()[0]));
        EXPECT_FALSE(elem_map_rebuilt.hasNormalizedKeys());
        EXPECT_EQ(elem_map_rebuilt.getMapSerializationVersion(), MergeTreeMapSerializationVersion::WITH_BUCKETS);
    }

    auto array_type = make_intrusive<DataTypeArray>(str_map);
    auto array_ser_ptr = array_type->getSerialization(norm_buckets);
    const auto & array_map = assert_cast<const SerializationMap &>(*assert_cast<const SerializationArray &>(*array_ser_ptr).getNestedSerialization());
    EXPECT_FALSE(array_map.hasNormalizedKeys());
    EXPECT_EQ(array_map.getMapSerializationVersion(), MergeTreeMapSerializationVersion::WITH_BUCKETS);

    auto nested_map = make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), str_map);
    auto outer_ser = nested_map->getSerialization(norm_buckets);
    const auto & outer_map = assert_cast<const SerializationMap &>(*outer_ser);
    EXPECT_TRUE(outer_map.hasNormalizedKeys());
    const auto & inner_map = assert_cast<const SerializationMap &>(*outer_map.getValueSerialization());
    EXPECT_FALSE(inner_map.hasNormalizedKeys());
    EXPECT_EQ(inner_map.getMapSerializationVersion(), MergeTreeMapSerializationVersion::WITH_BUCKETS);

    auto variant_of_map = make_intrusive<DataTypeVariant>(DataTypes{str_map, make_intrusive<DataTypeInt64>()});
    EXPECT_EQ(variant_of_map->getSerialization(norm_buckets).get(), variant_of_map->getSerialization(raw_buckets).get());

    auto json_typed_map = make_intrusive<DataTypeObject>(
        DataTypeObject::SchemaFormat::JSON,
        DataTypeObject::TypedPathsMap{{"m", str_map}},
        std::unordered_set<String>{},
        std::vector<String>{});
    auto json_ser = json_typed_map->getSerialization(norm_buckets);
    const auto * json_obj_ser = dynamic_cast<const SerializationObject *>(json_ser.get());
    ASSERT_NE(json_obj_ser, nullptr);
    auto typed_it = json_obj_ser->getTypedPathsSerializations().find("m");
    ASSERT_NE(typed_it, json_obj_ser->getTypedPathsSerializations().end());
    EXPECT_FALSE(assert_cast<const SerializationMap &>(*typed_it->second).hasNormalizedKeys());
    EXPECT_EQ(assert_cast<const SerializationMap &>(*typed_it->second).getMapSerializationVersion(), MergeTreeMapSerializationVersion::WITH_BUCKETS);

    auto dynamic_col = make_intrusive<DataTypeDynamic>();
    EXPECT_EQ(dynamic_col->getSerialization(norm_buckets).get(), dynamic_col->getSerialization(raw_buckets).get());
}

TEST(MapNormalizeKeys, NormalizeAndSortedLookupMatchesLinear)
{
    auto map_type = make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeInt64>());
    auto raw_keys = ColumnString::create();
    auto raw_vals = ColumnInt64::create();
    auto raw_offsets = ColumnArray::ColumnOffsets::create();

    auto push_row = [&](const std::vector<std::pair<String, Int64>> & entries)
    {
        for (const auto & [k, v] : entries)
        {
            raw_keys->insertData(k.data(), k.size());
            raw_vals->insertValue(v);
        }
        raw_offsets->getData().push_back(raw_keys->size());
    };

    push_row({});
    push_row({{"", 1}});
    push_row({{"z", 10}, {"a", 20}, {"z", 999}, {String("a\0b", 3), 30}, {"\xcf\x80", 40}, {"", 5}});
    for (size_t sz : {size_t(15), size_t(16), size_t(17), size_t(64), size_t(128)})
    {
        std::vector<std::pair<String, Int64>> row;
        row.reserve(sz);
        for (size_t step = 0; step < sz; ++step)
        {
            const size_t i = sz - 1 - step;
            row.emplace_back("k_" + std::string(i < 10 ? "00" : (i < 100 ? "0" : "")) + std::to_string(i), static_cast<Int64>(sz * 1000 + i));
        }
        push_row(row);
    }

    ColumnPtr raw_map = ColumnMap::create(std::move(raw_keys), std::move(raw_vals), std::move(raw_offsets));
    ColumnPtr normalized = normalizeMapColumnKeys(raw_map, *map_type);

    /// Idempotent when already canonical (returns the same column pointer without reallocating).
    EXPECT_EQ(normalizeMapColumnKeys(normalized, *map_type).get(), normalized.get());

    /// Wrapped columns (`Const`, `Sparse`, `Replicated`) normalize properly and keep wrappers.
    ColumnPtr const_col = ColumnConst::create(raw_map->cut(2, 1), 3);
    ColumnPtr norm_const = normalizeMapColumnKeys(const_col, *map_type);
    ASSERT_NE(typeid_cast<const ColumnConst *>(norm_const.get()), nullptr);
    EXPECT_EQ(norm_const->size(), 3u);

    auto sparse_offsets = ColumnUInt64::create();
    sparse_offsets->insertValue(0);
    sparse_offsets->insertValue(2);
    auto sparse_vals = raw_map->cloneEmpty();
    sparse_vals->insertDefault();
    sparse_vals->insertFrom(*raw_map, 2);
    sparse_vals->insertFrom(*raw_map, 3);
    ColumnPtr sparse_col = ColumnSparse::create(std::move(sparse_vals), std::move(sparse_offsets), 5);
    ColumnPtr norm_sparse = normalizeMapColumnKeys(sparse_col, *map_type);
    ASSERT_NE(typeid_cast<const ColumnSparse *>(norm_sparse.get()), nullptr);

    auto rep_indexes = ColumnUInt8::create();
    rep_indexes->insertValue(0);
    rep_indexes->insertValue(2);
    rep_indexes->insertValue(2);
    ColumnPtr rep_col = ColumnReplicated::create(raw_map, std::move(rep_indexes));
    ColumnPtr norm_rep = normalizeMapColumnKeys(rep_col, *map_type);
    ASSERT_NE(typeid_cast<const ColumnReplicated *>(norm_rep.get()), nullptr);

    /// Verify strictly ascending unique UTF-8 keys and keep-first duplicate value.
    const auto & norm_nested = assert_cast<const ColumnMap &>(*normalized).getNestedColumn();
    const auto & norm_keys = assert_cast<const ColumnString &>(assert_cast<const ColumnTuple &>(norm_nested.getData()).getColumn(0));
    const auto & norm_offs = norm_nested.getOffsets();
    for (size_t row = 0; row < norm_offs.size(); ++row)
        for (size_t j = norm_offs[ssize_t(row) - 1] + 1; j < norm_offs[row]; ++j)
            EXPECT_LT(norm_keys.getDataAt(j - 1), norm_keys.getDataAt(j));

    for (const String & probe : {String(""), String("a"), String("a\0b", 3), String("k_000"), String("k_015"), String("k_016"), String("k_063"), String("k_127"), String("z"), String("\xcf\x80"), String("missing")})
    {
        auto key_col = ColumnString::create();
        key_col->insertData(probe.data(), probe.size());
        auto val_lin = ColumnInt64::create();
        auto val_srt = ColumnInt64::create();
        extractKeyValueFromMap(norm_nested, *key_col, *val_lin, 0, norm_nested.size(), false);
        extractKeyValueFromMap(norm_nested, *key_col, *val_srt, 0, norm_nested.size(), true);
        EXPECT_EQ(val_lin->getData(), val_srt->getData()) << "probe=" << probe;
        if (probe == "z")
            EXPECT_EQ(val_srt->getData()[2], 10);
    }
}

TEST(MapNormalizeKeys, MonotonicAndFallbackKeepFirst)
{
    using KeyValueRow = std::vector<std::pair<String, Int64>>;

    auto map_type = make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeInt64>());
    auto raw_keys = ColumnString::create();
    auto raw_vals = ColumnInt64::create();
    auto raw_offsets = ColumnArray::ColumnOffsets::create();

    std::vector<KeyValueRow> expected_rows;
    auto add_case = [&](const KeyValueRow & input, KeyValueRow expected)
    {
        for (const auto & [k, v] : input)
        {
            raw_keys->insertData(k.data(), k.size());
            raw_vals->insertValue(v);
        }
        raw_offsets->getData().push_back(raw_keys->size());
        expected_rows.push_back(std::move(expected));
    };

    /// Canonical prefix copied in bulk.
    add_case({{"a", 1}, {"b", 2}}, {{"a", 1}, {"b", 2}});

    /// Weakly ascending with duplicates at start, middle, and end (`first_unordered`).
    add_case(
        {{"a", 10}, {"a", 11}, {"b", 20}, {"b", 21}, {"c", 30}, {"c", 31}},
        {{"a", 10}, {"b", 20}, {"c", 30}});

    /// All identical keys.
    add_case({{"x", 100}, {"x", 101}, {"x", 102}}, {{"x", 100}});

    /// Strictly descending.
    add_case({{"z", 1}, {"m", 2}, {"a", 3}}, {{"a", 3}, {"m", 2}, {"z", 1}});

    /// Weakly descending starting with an equal pair (`["b", "b", "a"]`).
    add_case({{"b", 10}, {"b", 11}, {"a", 20}}, {{"a", 20}, {"b", 10}});

    /// Weakly descending with duplicates at start, middle, and end (including empty string and embedded NUL).
    add_case(
        {{"c", 1}, {"c", 2}, {String("b\0x", 3), 3}, {String("b\0x", 3), 4}, {"", 5}, {"", 6}},
        {{"", 5}, {String("b\0x", 3), 3}, {"c", 1}});

    /// Non-monotonic after equal prefix (`["a", "a", "b", "a"]`): must fall back to `::stableSort`.
    add_case(
        {{"a", 10}, {"a", 11}, {"b", 20}, {"a", 12}},
        {{"a", 10}, {"b", 20}});

    /// Non-monotonic after ascending + equal (`["a", "b", "b", "a"]`): must fall back to `::stableSort`.
    add_case(
        {{"a", 10}, {"b", 20}, {"b", 21}, {"a", 11}},
        {{"a", 10}, {"b", 20}});

    /// Empty, single-element (empty string), 2-element reversed/equal, and strictly-ascending rows after unordered rows.
    add_case({}, {});
    add_case({{"", 99}}, {{"", 99}});
    add_case({{"b", 1}, {"a", 2}}, {{"a", 2}, {"b", 1}});
    add_case({{"k", 7}, {"k", 8}}, {{"k", 7}});
    add_case({{"a", 1}, {"b", 2}, {"c", 3}}, {{"a", 1}, {"b", 2}, {"c", 3}});

    /// Wide row (> 4 KiB stack buffer threshold) in non-monotonic order with duplicate keys (heap spill + keep-first).
    {
        constexpr size_t unique_keys = 150;
        KeyValueRow wide_in;
        KeyValueRow wide_expected;
        wide_in.reserve(unique_keys * 2);
        wide_expected.reserve(unique_keys);

        auto fmt_key = [](size_t i)
        {
            return "k_" + std::string(i < 10 ? "00" : (i < 100 ? "0" : "")) + std::to_string(i);
        };

        /// Insert keys in shuffled-like deterministic order first (first occurrence has value `1000 + i`),
        /// then append duplicates in reverse order (later occurrence has value `9000 + i`).
        for (size_t step = 0; step < unique_keys; ++step)
        {
            const size_t i = (step * 37 + 13) % unique_keys;
            wide_in.emplace_back(fmt_key(i), static_cast<Int64>(1000 + i));
        }
        for (size_t i = unique_keys; i > 0; --i)
            wide_in.emplace_back(fmt_key(i - 1), static_cast<Int64>(9000 + (i - 1)));
        for (size_t i = 0; i < unique_keys; ++i)
            wide_expected.emplace_back(fmt_key(i), static_cast<Int64>(1000 + i));

        add_case(wide_in, std::move(wide_expected));
    }

    ColumnPtr raw_map = ColumnMap::create(std::move(raw_keys), std::move(raw_vals), std::move(raw_offsets));
    ColumnPtr normalized = normalizeMapColumnKeys(raw_map, *map_type);
    EXPECT_EQ(normalizeMapColumnKeys(normalized, *map_type).get(), normalized.get());

    const auto & norm_nested = assert_cast<const ColumnMap &>(*normalized).getNestedColumn();
    const auto & norm_tuple = assert_cast<const ColumnTuple &>(norm_nested.getData());
    const auto & norm_keys = assert_cast<const ColumnString &>(norm_tuple.getColumn(0));
    const auto & norm_vals = assert_cast<const ColumnInt64 &>(norm_tuple.getColumn(1)).getData();
    const auto & norm_offs = norm_nested.getOffsets();

    ASSERT_EQ(norm_offs.size(), expected_rows.size());
    for (size_t row = 0; row < expected_rows.size(); ++row)
    {
        const size_t begin = norm_offs[ssize_t(row) - 1];
        const size_t end = norm_offs[row];
        ASSERT_EQ(end - begin, expected_rows[row].size()) << "row=" << row;
        for (size_t j = 0; j < expected_rows[row].size(); ++j)
        {
            EXPECT_EQ(norm_keys.getDataAt(begin + j), expected_rows[row][j].first) << "row=" << row << " j=" << j;
            EXPECT_EQ(norm_vals[begin + j], expected_rows[row][j].second) << "row=" << row << " j=" << j;
        }
    }

    /// Descending map at row 0 (`begin == 0`) exercises the reverse fast-path boundary under UBSan.
    {
        auto k = ColumnString::create();
        auto v = ColumnInt64::create();
        auto o = ColumnArray::ColumnOffsets::create();
        for (const auto & [key, val] : KeyValueRow{{"z", 1}, {"z", 2}, {"a", 3}})
        {
            k->insertData(key.data(), key.size());
            v->insertValue(val);
        }
        o->getData().push_back(k->size());

        ColumnPtr out = normalizeMapColumnKeys(ColumnMap::create(std::move(k), std::move(v), std::move(o)), *map_type);
        const auto & nested = assert_cast<const ColumnMap &>(*out).getNestedColumn();
        const auto & tuple = assert_cast<const ColumnTuple &>(nested.getData());
        const auto & out_keys = assert_cast<const ColumnString &>(tuple.getColumn(0));
        const auto & out_vals = assert_cast<const ColumnInt64 &>(tuple.getColumn(1)).getData();
        ASSERT_EQ(out_keys.size(), 2u);
        EXPECT_EQ(out_keys.getDataAt(0), "a");
        EXPECT_EQ(out_vals[0], 3);
        EXPECT_EQ(out_keys.getDataAt(1), "z");
        EXPECT_EQ(out_vals[1], 1);
    }
}
