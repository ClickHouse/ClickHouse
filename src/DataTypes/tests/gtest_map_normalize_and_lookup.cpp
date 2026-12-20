#include <gtest/gtest.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnFixedString.h>
#include <Columns/ColumnLowCardinality.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Core/NamesAndTypes.h>
#include <AggregateFunctions/AggregateFunctionFactory.h>
#include <DataTypes/DataTypeAggregateFunction.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeCustom.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeDynamic.h>
#include <DataTypes/DataTypeFixedString.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeMapHelpers.h>
#include <DataTypes/DataTypeObject.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypeUUID.h>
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
#include <Common/tests/gtest_global_register.h>

#include <cmath>
#include <limits>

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

TEST(MapNormalizeAndLookup, SerializationInfoSettingsAndJSON)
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

    /// `map_normalize_keys = false` with all defaults downgrades to BASIC and omits the JSON key.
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

    /// Corrupted non-boolean or version-0 `map_normalize_keys` must be rejected.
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

TEST(MapNormalizeAndLookup, SerializationEligibilityAndAutoTruncation)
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

    auto string_map = make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeInt64>());
    auto ser_norm = string_map->getSerialization(norm_basic);
    auto ser_raw = string_map->getSerialization(raw_basic);
    auto ser_buckets = string_map->getSerialization(norm_buckets);

    ASSERT_NE(ser_norm.get(), ser_raw.get());
    EXPECT_TRUE(assert_cast<const SerializationMap &>(*ser_norm).hasNormalizedKeys());
    EXPECT_FALSE(assert_cast<const SerializationMap &>(*ser_raw).hasNormalizedKeys());
    EXPECT_TRUE(assert_cast<const SerializationMap &>(*ser_buckets).hasNormalizedKeys());

    /// Comparable non-String keys and dynamic/Variant/JSON value types are eligible for `map_normalize_keys`.
    auto uint_map = make_intrusive<DataTypeMap>(make_intrusive<DataTypeUInt64>(), make_intrusive<DataTypeInt64>());
    EXPECT_TRUE(DataTypeMap::isNormalizableMap(*uint_map));
    EXPECT_TRUE(assert_cast<const SerializationMap &>(*uint_map->getSerialization(norm_basic)).hasNormalizedKeys());

    auto tuple_key_map = make_intrusive<DataTypeMap>(
        make_intrusive<DataTypeTuple>(DataTypes{make_intrusive<DataTypeInt64>(), make_intrusive<DataTypeString>()}),
        make_intrusive<DataTypeInt64>());
    EXPECT_TRUE(DataTypeMap::isNormalizableMap(*tuple_key_map));
    EXPECT_TRUE(assert_cast<const SerializationMap &>(*tuple_key_map->getSerialization(norm_basic)).hasNormalizedKeys());

    auto variant_val_map = make_intrusive<DataTypeMap>(
        make_intrusive<DataTypeString>(),
        make_intrusive<DataTypeVariant>(DataTypes{make_intrusive<DataTypeInt64>(), make_intrusive<DataTypeString>()}));
    EXPECT_TRUE(DataTypeMap::isNormalizableMap(*variant_val_map));
    EXPECT_TRUE(assert_cast<const SerializationMap &>(*variant_val_map->getSerialization(norm_basic)).hasNormalizedKeys());

    auto dynamic_val_map = make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeDynamic>());
    EXPECT_TRUE(DataTypeMap::isNormalizableMap(*dynamic_val_map));
    EXPECT_TRUE(assert_cast<const SerializationMap &>(*dynamic_val_map->getSerialization(norm_basic)).hasNormalizedKeys());

    auto json_val_map = make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON));
    EXPECT_TRUE(DataTypeMap::isNormalizableMap(*json_val_map));
    EXPECT_TRUE(assert_cast<const SerializationMap &>(*json_val_map->getSerialization(norm_basic)).hasNormalizedKeys());

    /// Non-comparable or dynamic KEY types must never set `hasNormalizedKeys`.
    auto dynamic_key_map = make_intrusive<DataTypeMap>(make_intrusive<DataTypeDynamic>(), make_intrusive<DataTypeInt64>());
    EXPECT_FALSE(DataTypeMap::isNormalizableMap(*dynamic_key_map));
    EXPECT_FALSE(assert_cast<const SerializationMap &>(*dynamic_key_map->getSerialization(norm_basic)).hasNormalizedKeys());

    auto json_key_map = make_intrusive<DataTypeMap>(make_intrusive<DataTypeObject>(DataTypeObject::SchemaFormat::JSON), make_intrusive<DataTypeInt64>());
    EXPECT_FALSE(DataTypeMap::isNormalizableMap(*json_key_map));
    EXPECT_FALSE(assert_cast<const SerializationMap &>(*json_key_map->getSerialization(norm_basic)).hasNormalizedKeys());

    tryRegisterAggregateFunctions();
    AggregateFunctionProperties props;
    auto agg_func = AggregateFunctionFactory::instance().get("sum", NullsAction::EMPTY, DataTypes{make_intrusive<DataTypeUInt64>()}, Array{}, props);
    auto agg_type = make_intrusive<DataTypeAggregateFunction>(agg_func, DataTypes{make_intrusive<DataTypeUInt64>()}, Array{});
    auto agg_key_map = make_intrusive<DataTypeMap>(agg_type, make_intrusive<DataTypeInt64>());
    EXPECT_FALSE(DataTypeMap::isKeyComparable(*agg_type));
    EXPECT_FALSE(DataTypeMap::isNormalizableMap(*agg_key_map));
    EXPECT_FALSE(assert_cast<const SerializationMap &>(*agg_key_map->getSerialization(norm_basic)).hasNormalizedKeys());

    /// `DataTypeVariant::isComparable()` is hardcoded true; `isKeyComparable` must catch non-comparable children via `forEachChild`.
    auto variant_agg_key = make_intrusive<DataTypeVariant>(DataTypes{agg_type, make_intrusive<DataTypeInt64>()});
    auto variant_agg_map = make_intrusive<DataTypeMap>(variant_agg_key, make_intrusive<DataTypeInt64>());
    EXPECT_TRUE(variant_agg_key->isComparable());
    EXPECT_FALSE(DataTypeMap::isKeyComparable(*variant_agg_key));
    EXPECT_FALSE(DataTypeMap::isNormalizableMap(*variant_agg_map));
    EXPECT_FALSE(assert_cast<const SerializationMap &>(*variant_agg_map->getSerialization(norm_basic)).hasNormalizedKeys());

    /// Plain Tuple propagates `map_normalize_keys`; `IDataType::getSerialization` automatically truncates
    /// `map_normalize_keys` for all other containers (`Array`, `Variant`, `Dynamic`, `JSON`) while preserving `WITH_BUCKETS`.
    auto tuple_type = make_intrusive<DataTypeTuple>(DataTypes{string_map}, Names{"m"});
    auto tuple_info = tuple_type->createSerializationInfo(norm_basic);
    auto tuple_ser_ptr = tuple_type->getSerialization(*tuple_info);
    const auto & tuple_ser = assert_cast<const SerializationTuple &>(*tuple_ser_ptr);
    const auto elem_ser = unwrapNamed(tuple_ser.getElementsSerializations()[0]);
    EXPECT_TRUE(assert_cast<const SerializationMap &>(*elem_ser).hasNormalizedKeys());

    auto array_type = make_intrusive<DataTypeArray>(string_map);
    auto array_ser_ptr = array_type->getSerialization(norm_buckets);
    const auto & array_ser = assert_cast<const SerializationArray &>(*array_ser_ptr);
    const auto & nested_array_map = assert_cast<const SerializationMap &>(*array_ser.getNestedSerialization());
    EXPECT_FALSE(nested_array_map.hasNormalizedKeys());
    EXPECT_EQ(nested_array_map.getMapSerializationVersion(), MergeTreeMapSerializationVersion::WITH_BUCKETS);

    auto nested_map_in_map = make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), string_map);
    auto outer_map_ser = nested_map_in_map->getSerialization(norm_buckets);
    const auto & outer_map = assert_cast<const SerializationMap &>(*outer_map_ser);
    EXPECT_TRUE(outer_map.hasNormalizedKeys());
    const auto & inner_map = assert_cast<const SerializationMap &>(*outer_map.getValueSerialization());
    EXPECT_FALSE(inner_map.hasNormalizedKeys());
    EXPECT_EQ(inner_map.getMapSerializationVersion(), MergeTreeMapSerializationVersion::WITH_BUCKETS);

    auto variant_of_map = make_intrusive<DataTypeVariant>(DataTypes{string_map, make_intrusive<DataTypeInt64>()});
    EXPECT_EQ(variant_of_map->getSerialization(norm_buckets).get(), variant_of_map->getSerialization(raw_buckets).get());
    EXPECT_NE(variant_of_map->getSerialization(norm_buckets).get(), variant_of_map->getSerialization(raw_basic).get());

    auto json_typed_map = make_intrusive<DataTypeObject>(
        DataTypeObject::SchemaFormat::JSON,
        DataTypeObject::TypedPathsMap{{"m", string_map}},
        std::unordered_set<String>{},
        std::vector<String>{});
    auto json_ser = json_typed_map->getSerialization(norm_buckets);
    const auto * json_typed = dynamic_cast<const SerializationObject *>(json_ser.get());
    ASSERT_NE(json_typed, nullptr);
    auto typed_it = json_typed->getTypedPathsSerializations().find("m");
    ASSERT_NE(typed_it, json_typed->getTypedPathsSerializations().end());
    EXPECT_FALSE(assert_cast<const SerializationMap &>(*typed_it->second).hasNormalizedKeys());
    EXPECT_EQ(assert_cast<const SerializationMap &>(*typed_it->second).getMapSerializationVersion(), MergeTreeMapSerializationVersion::WITH_BUCKETS);

    auto dynamic_col_type = make_intrusive<DataTypeDynamic>();
    EXPECT_EQ(dynamic_col_type->getSerialization(norm_buckets).get(), dynamic_col_type->getSerialization(raw_buckets).get());
    EXPECT_NE(dynamic_col_type->getSerialization(norm_buckets).get(), dynamic_col_type->getSerialization(raw_basic).get());
}

TEST(MapNormalizeAndLookup, SortedLookupMatchesLinearAcrossEdgeCases)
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

    const String nul_key("a\0b", 3);
    const String nul_key2("a\0a", 3);
    const String utf8_hi("\xff\x80z", 3);
    const String utf8_lo("\x80\x01", 2);

    /// Row 0: empty
    push_row({});
    /// Row 1: 1 key (empty string)
    push_row({{"", 7}});
    /// Row 2: unsorted with duplicates + NUL + high-bit UTF-8 + common prefixes
    push_row({{"ab", 10}, {"", 1}, {"a", 2}, {"ab", 999}, {nul_key, 3}, {nul_key2, 4}, {"aa", 5}, {utf8_hi, 6}, {utf8_lo, 8}});
    /// Rows 3..6: sizes straddling BINARY_SEARCH_THRESHOLD (15, 16, 17, 90) with shifting key positions
    for (size_t sz : {size_t(15), size_t(16), size_t(17), size_t(90)})
    {
        std::vector<std::pair<String, Int64>> row;
        for (size_t idx = sz; idx > 0; --idx)
        {
            const size_t i = idx - 1;
            String k = "k_" + std::string(i < 10 ? "0" : "") + std::to_string(i);
            row.emplace_back(k, static_cast<Int64>(sz * 1000 + i));
        }
        if (sz == 16)
            row.emplace_back("", 42);
        if (sz == 90)
            row.emplace_back(nul_key, 777);
        push_row(row);
    }
    /// Row 7: empty after wide row (resets prediction safety)
    push_row({});
    /// Row 8: stable schema rows repeated to exercise O(1) prev_rel prediction
    for (size_t rep = 0; rep < 5; ++rep)
    {
        std::vector<std::pair<String, Int64>> row;
        for (size_t i = 0; i < 32; ++i)
            row.emplace_back("k_" + std::string(i < 10 ? "0" : "") + std::to_string(i), static_cast<Int64>(rep * 100 + i));
        push_row(row);
    }

    ColumnPtr raw_map = ColumnMap::create(std::move(raw_keys), std::move(raw_vals), std::move(raw_offsets));
    ColumnPtr normalized_map = normalizeMapColumnKeys(raw_map, *map_type);
    const auto & norm_nested = assert_cast<const ColumnMap &>(*normalized_map).getNestedColumn();

    /// Verify keep-first deduplication and strict ascending order on row 2.
    const auto & norm_keys = assert_cast<const ColumnString &>(assert_cast<const ColumnTuple &>(norm_nested.getData()).getColumn(0));
    const auto & norm_offs = norm_nested.getOffsets();
    for (size_t row = 0; row < norm_offs.size(); ++row)
    {
        for (size_t j = norm_offs[ssize_t(row) - 1] + 1; j < norm_offs[row]; ++j)
            EXPECT_LT(norm_keys.getDataAt(j - 1), norm_keys.getDataAt(j));
    }

    const std::vector<String> probe_keys{
        "", "a", "aa", "ab", "ac", nul_key, nul_key2, utf8_lo, utf8_hi,
        "k_00", "k_01", "k_07", "k_14", "k_15", "k_16", "k_31", "k_45", "k_89", "k_90", "zzz_absent",
    };

    for (const auto & probe : probe_keys)
    {
        auto key_col = ColumnString::create();
        key_col->insertData(probe.data(), probe.size());

        auto val_linear = ColumnInt64::create();
        auto val_sorted = ColumnInt64::create();
        extractKeyValueFromMap(norm_nested, *key_col, *val_linear, 0, norm_nested.size(), /*sorted_keys=*/false);
        extractKeyValueFromMap(norm_nested, *key_col, *val_sorted, 0, norm_nested.size(), /*sorted_keys=*/true);
        ASSERT_EQ(val_linear->size(), val_sorted->size());
        for (size_t r = 0; r < val_linear->size(); ++r)
            EXPECT_EQ(val_linear->getData()[r], val_sorted->getData()[r]) << "key=" << probe << " row=" << r;

        auto ex_linear = ColumnUInt8::create();
        auto ex_sorted = ColumnUInt8::create();
        extractMapKeyExists(norm_nested, *key_col, *ex_linear, /*sorted_keys=*/false);
        extractMapKeyExists(norm_nested, *key_col, *ex_sorted, /*sorted_keys=*/true);
        ASSERT_EQ(ex_linear->size(), ex_sorted->size());
        for (size_t r = 0; r < ex_linear->size(); ++r)
            EXPECT_EQ(ex_linear->getData()[r], ex_sorted->getData()[r]) << "exists key=" << probe << " row=" << r;
    }
}

TEST(MapNormalizeAndLookup, NonStringComparableKeysNormalizeAndSortedLookup)
{
    /// 1. Int64 keys (ColumnVector fast path: negatives, duplicates, threshold straddling 15/16/17/64).
    {
        auto map_type = make_intrusive<DataTypeMap>(make_intrusive<DataTypeInt64>(), make_intrusive<DataTypeInt64>());
        auto raw_keys = ColumnInt64::create();
        auto raw_vals = ColumnInt64::create();
        auto raw_offsets = ColumnArray::ColumnOffsets::create();

        auto push_row = [&](const std::vector<std::pair<Int64, Int64>> & entries)
        {
            for (const auto & [k, v] : entries)
            {
                raw_keys->insertValue(k);
                raw_vals->insertValue(v);
            }
            raw_offsets->getData().push_back(raw_keys->size());
        };

        push_row({});
        push_row({{10, 1}, {-5, 2}, {0, 3}, {10, 999}, {std::numeric_limits<Int64>::min(), 4}, {std::numeric_limits<Int64>::max(), 5}});
        for (size_t sz : {size_t(15), size_t(16), size_t(17), size_t(64)})
        {
            std::vector<std::pair<Int64, Int64>> row;
            for (size_t idx = sz; idx > 0; --idx)
            {
                const size_t i = idx - 1;
                row.emplace_back(static_cast<Int64>(i) * 3 - 20, static_cast<Int64>(sz * 1000 + i));
            }
            push_row(row);
        }

        ColumnPtr raw_map = ColumnMap::create(std::move(raw_keys), std::move(raw_vals), std::move(raw_offsets));
        ColumnPtr normalized = normalizeMapColumnKeys(raw_map, *map_type);
        const auto & norm_nested = assert_cast<const ColumnMap &>(*normalized).getNestedColumn();
        const auto & norm_keys = assert_cast<const ColumnInt64 &>(assert_cast<const ColumnTuple &>(norm_nested.getData()).getColumn(0));
        const auto & norm_offs = norm_nested.getOffsets();
        for (size_t row = 0; row < norm_offs.size(); ++row)
            for (size_t j = norm_offs[ssize_t(row) - 1] + 1; j < norm_offs[row]; ++j)
                EXPECT_LT(norm_keys.getData()[j - 1], norm_keys.getData()[j]);

        for (Int64 probe : {std::numeric_limits<Int64>::min(), Int64(-20), Int64(-5), Int64(0), Int64(10), Int64(25), Int64(169), Int64(99999), std::numeric_limits<Int64>::max()})
        {
            auto key_col = ColumnInt64::create();
            key_col->insertValue(probe);
            auto val_lin = ColumnInt64::create();
            auto val_srt = ColumnInt64::create();
            extractKeyValueFromMap(norm_nested, *key_col, *val_lin, 0, norm_nested.size(), false);
            extractKeyValueFromMap(norm_nested, *key_col, *val_srt, 0, norm_nested.size(), true);
            EXPECT_EQ(val_lin->getData(), val_srt->getData()) << "Int64 probe=" << probe;
        }
        /// Verify keep-first on duplicate key 10 in row 1.
        auto k10 = ColumnInt64::create();
        k10->insertValue(10);
        auto v10 = ColumnInt64::create();
        extractKeyValueFromMap(norm_nested, *k10, *v10, 0, norm_nested.size(), true);
        EXPECT_EQ(v10->getData()[1], 1);
    }

    /// 2. Float64 keys (`CompareHelper<Float64>` with `-inf`, `-0.0` vs `+0.0`, and duplicate `NaN`s).
    {
        auto map_type = make_intrusive<DataTypeMap>(make_intrusive<DataTypeFloat64>(), make_intrusive<DataTypeInt64>());
        auto raw_keys = ColumnFloat64::create();
        auto raw_vals = ColumnInt64::create();
        auto raw_offsets = ColumnArray::ColumnOffsets::create();

        const Float64 nan_val = std::numeric_limits<Float64>::quiet_NaN();
        const Float64 inf_val = std::numeric_limits<Float64>::infinity();
        for (auto [k, v] : std::vector<std::pair<Float64, Int64>>{{nan_val, 11}, {1.5, 2}, {-0.0, 3}, {+0.0, 999}, {-inf_val, 1}, {nan_val, 888}, {inf_val, 4}})
        {
            raw_keys->insertValue(k);
            raw_vals->insertValue(v);
        }
        raw_offsets->getData().push_back(raw_keys->size());

        ColumnPtr raw_map = ColumnMap::create(std::move(raw_keys), std::move(raw_vals), std::move(raw_offsets));
        ColumnPtr normalized = normalizeMapColumnKeys(raw_map, *map_type);
        const auto & norm_nested = assert_cast<const ColumnMap &>(*normalized).getNestedColumn();
        const auto & norm_keys = assert_cast<const ColumnFloat64 &>(assert_cast<const ColumnTuple &>(norm_nested.getData()).getColumn(0));
        ASSERT_EQ(norm_keys.size(), 5u);
        EXPECT_TRUE(std::isnan(norm_keys.getData()[4]));

        for (Float64 probe : {-inf_val, 0.0, 1.5, inf_val, nan_val, 42.0})
        {
            auto key_col = ColumnFloat64::create();
            key_col->insertValue(probe);
            auto val_lin = ColumnInt64::create();
            auto val_srt = ColumnInt64::create();
            extractKeyValueFromMap(norm_nested, *key_col, *val_lin, 0, norm_nested.size(), false);
            extractKeyValueFromMap(norm_nested, *key_col, *val_srt, 0, norm_nested.size(), true);
            EXPECT_EQ(val_lin->getData(), val_srt->getData());
        }
    }

    /// 3. FixedString(4) keys (incl. NUL bytes).
    {
        auto map_type = make_intrusive<DataTypeMap>(make_intrusive<DataTypeFixedString>(4), make_intrusive<DataTypeInt64>());
        auto raw_keys = ColumnFixedString::create(4);
        auto raw_vals = ColumnInt64::create();
        auto raw_offsets = ColumnArray::ColumnOffsets::create();

        for (auto [k, v] : std::vector<std::pair<String, Int64>>{{String("b\0\0\0", 4), 2}, {String("a\0\0\0", 4), 1}, {String("b\0\0\0", 4), 99}, {String("a\0\0a", 4), 3}})
        {
            raw_keys->insertData(k.data(), 4);
            raw_vals->insertValue(v);
        }
        raw_offsets->getData().push_back(raw_keys->size());

        ColumnPtr raw_map = ColumnMap::create(std::move(raw_keys), std::move(raw_vals), std::move(raw_offsets));
        ColumnPtr normalized = normalizeMapColumnKeys(raw_map, *map_type);
        const auto & norm_nested = assert_cast<const ColumnMap &>(*normalized).getNestedColumn();

        for (const String & probe : {String("a\0\0\0", 4), String("a\0\0a", 4), String("b\0\0\0", 4), String("zzzz", 4)})
        {
            auto key_col = ColumnFixedString::create(4);
            key_col->insertData(probe.data(), 4);
            auto val_lin = ColumnInt64::create();
            auto val_srt = ColumnInt64::create();
            extractKeyValueFromMap(norm_nested, *key_col, *val_lin, 0, norm_nested.size(), false);
            extractKeyValueFromMap(norm_nested, *key_col, *val_srt, 0, norm_nested.size(), true);
            EXPECT_EQ(val_lin->getData(), val_srt->getData());
        }
    }

    /// 4. LowCardinality(String) keys (preserves LowCardinality wrapper, dictionary NotFound + sorted lookup).
    {
        auto lc_type = make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>());
        auto map_type = make_intrusive<DataTypeMap>(lc_type, make_intrusive<DataTypeInt64>());
        auto raw_keys = lc_type->createColumn();
        auto raw_vals = ColumnInt64::create();
        auto raw_offsets = ColumnArray::ColumnOffsets::create();

        for (size_t row = 0; row < 3; ++row)
        {
            for (size_t idx = 24; idx > 0; --idx)
            {
                const size_t i = idx - 1;
                String k = "lc_" + std::string(i < 10 ? "0" : "") + std::to_string(i);
                raw_keys->insertData(k.data(), k.size());
                raw_vals->insertValue(static_cast<Int64>(row * 100 + i));
            }
            raw_offsets->getData().push_back(raw_keys->size());
        }

        ColumnPtr raw_map = ColumnMap::create(std::move(raw_keys), std::move(raw_vals), std::move(raw_offsets));
        ColumnPtr normalized = normalizeMapColumnKeys(raw_map, *map_type);
        const auto & norm_nested = assert_cast<const ColumnMap &>(*normalized).getNestedColumn();
        EXPECT_NE(typeid_cast<const ColumnLowCardinality *>(&assert_cast<const ColumnTuple &>(norm_nested.getData()).getColumn(0)), nullptr);

        for (const String & probe : {String(""), String("aaa_before"), String("lc_00"), String("lc_12"), String("lc_12a"), String("lc_23"), String("absent")})
        {
            auto key_col = lc_type->createColumn();
            key_col->insertData(probe.data(), probe.size());
            auto val_lin = ColumnInt64::create();
            auto val_srt = ColumnInt64::create();
            auto ex_lin = ColumnUInt8::create();
            auto ex_srt = ColumnUInt8::create();
            extractKeyValueFromMap(norm_nested, *key_col, *val_lin, 0, norm_nested.size(), false);
            extractKeyValueFromMap(norm_nested, *key_col, *val_srt, 0, norm_nested.size(), true);
            extractMapKeyExists(norm_nested, *key_col, *ex_lin, false);
            extractMapKeyExists(norm_nested, *key_col, *ex_srt, true);
            EXPECT_EQ(val_lin->getData(), val_srt->getData()) << "LC probe=" << probe;
            EXPECT_EQ(ex_lin->getData(), ex_srt->getData()) << "LC exists probe=" << probe;
        }
    }

    /// 5. Tuple(Int64, String) keys (generic `compareAt(..., 1)` path).
    {
        auto key_type = make_intrusive<DataTypeTuple>(DataTypes{make_intrusive<DataTypeInt64>(), make_intrusive<DataTypeString>()});
        auto map_type = make_intrusive<DataTypeMap>(key_type, make_intrusive<DataTypeInt64>());
        auto raw_keys = key_type->createColumn();
        auto raw_vals = ColumnInt64::create();
        auto raw_offsets = ColumnArray::ColumnOffsets::create();

        for (auto [k1, k2, v] : std::vector<std::tuple<Int64, String, Int64>>{{2, "a", 20}, {1, "b", 12}, {1, "a", 11}, {1, "b", 999}, {0, "z", 1}})
        {
            raw_keys->insert(Tuple{k1, k2});
            raw_vals->insertValue(v);
        }
        raw_offsets->getData().push_back(raw_keys->size());

        ColumnPtr raw_map = ColumnMap::create(std::move(raw_keys), std::move(raw_vals), std::move(raw_offsets));
        ColumnPtr normalized = normalizeMapColumnKeys(raw_map, *map_type);
        const auto & norm_nested = assert_cast<const ColumnMap &>(*normalized).getNestedColumn();
        ASSERT_EQ(assert_cast<const ColumnTuple &>(norm_nested.getData()).getColumn(0).size(), 4u);

        for (const auto & [k1, k2] : std::vector<std::pair<Int64, String>>{{0, "z"}, {1, "a"}, {1, "b"}, {2, "a"}, {3, "x"}})
        {
            auto key_col = key_type->createColumn();
            key_col->insert(Tuple{k1, k2});
            auto ex_lin = ColumnUInt8::create();
            auto ex_srt = ColumnUInt8::create();
            extractMapKeyExists(norm_nested, *key_col, *ex_lin, false);
            extractMapKeyExists(norm_nested, *key_col, *ex_srt, true);
            EXPECT_EQ(ex_lin->getData(), ex_srt->getData());
        }
    }
}

TEST(MapNormalizeAndLookup, IsCrossTypeMapKeySubcolumnTimezones)
{
    auto map_dt_utc = make_intrusive<DataTypeMap>(make_intrusive<DataTypeDateTime>("UTC"), make_intrusive<DataTypeUInt8>());
    auto map_dt_sh = make_intrusive<DataTypeMap>(make_intrusive<DataTypeDateTime>("Asia/Shanghai"), make_intrusive<DataTypeUInt8>());
    auto map_dt_utc_2 = make_intrusive<DataTypeMap>(make_intrusive<DataTypeDateTime>("UTC"), make_intrusive<DataTypeUInt8>());
    auto map_dt_default = make_intrusive<DataTypeMap>(make_intrusive<DataTypeDateTime>(), make_intrusive<DataTypeUInt8>());

    EXPECT_TRUE(isCrossTypeMapKeySubcolumn(map_dt_utc, map_dt_sh, "exists_2020-01-01 08:00:00"));
    EXPECT_TRUE(isCrossTypeMapKeySubcolumn(map_dt_utc, map_dt_sh, "key_2020-01-01 08:00:00"));
    EXPECT_TRUE(isCrossTypeMapKeySubcolumn(map_dt_utc, map_dt_default, "exists_2020-01-01 00:00:00"));
    EXPECT_FALSE(isCrossTypeMapKeySubcolumn(map_dt_utc, map_dt_utc_2, "exists_2020-01-01 00:00:00"));

    auto map_dt64_utc = make_intrusive<DataTypeMap>(make_intrusive<DataTypeDateTime64>(3, "UTC"), make_intrusive<DataTypeUInt8>());
    auto map_dt64_sh = make_intrusive<DataTypeMap>(make_intrusive<DataTypeDateTime64>(3, "Asia/Shanghai"), make_intrusive<DataTypeUInt8>());
    EXPECT_TRUE(isCrossTypeMapKeySubcolumn(map_dt64_utc, map_dt64_sh, "exists_2020-01-01 08:00:00.123"));

    /// Unrelated sibling Tuple element changing timezone must not force a cast on an unchanged Map leaf.
    auto tup_utc = make_intrusive<DataTypeTuple>(
        DataTypes{map_dt_utc, make_intrusive<DataTypeDateTime>("UTC")}, Names{"m", "other"});
    auto tup_other_sh = make_intrusive<DataTypeTuple>(
        DataTypes{map_dt_utc_2, make_intrusive<DataTypeDateTime>("Asia/Shanghai")}, Names{"m", "other"});
    auto tup_map_sh = make_intrusive<DataTypeTuple>(
        DataTypes{map_dt_sh, make_intrusive<DataTypeDateTime>("UTC")}, Names{"m", "other"});
    EXPECT_FALSE(isCrossTypeMapKeySubcolumn(tup_utc, tup_other_sh, "m.exists_2020-01-01 00:00:00"));
    EXPECT_TRUE(isCrossTypeMapKeySubcolumn(tup_utc, tup_map_sh, "m.exists_2020-01-01 08:00:00"));
}
