#include <gmock/gmock.h>
#include <gtest/gtest.h>

#include <Columns/ColumnObject.h>
#include <Columns/IColumn.h>
#include <Core/NamesAndTypes.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <DataTypes/Serializations/SerializationInfo.h>
#include <DataTypes/Serializations/SerializationInfoObject.h>
#include <DataTypes/Serializations/SerializationInfoTuple.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/DataTypeTuple.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteBufferFromString.h>
#include <Poco/JSON/Object.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Core/Block.h>

namespace DB
{

namespace ErrorCodes
{
extern const int CORRUPTED_DATA;
extern const int ILLEGAL_COLUMN;
extern const int INCORRECT_DATA;
}

namespace
{

SerializationInfoSettings defaultSettings()
{
    SerializationInfoSettings s;
    s.ratio_of_defaults_for_sparse = 0.9375;
    s.choose_kind = true;
    return s;
}

SerializationInfoSettings alwaysDefaultSettings()
{
    SerializationInfoSettings s;
    s.ratio_of_defaults_for_sparse = 1.0;
    s.choose_kind = false;
    return s;
}

SerializationInfo::Data makeData(size_t num_rows, size_t num_defaults)
{
    SerializationInfo::Data d;
    d.num_rows = num_rows;
    d.num_defaults = num_defaults;
    return d;
}

Poco::JSON::Object makeKindObj(const std::string & kind, size_t num_rows, size_t num_defaults)
{
    Poco::JSON::Object obj;
    obj.set("kind", kind);
    obj.set("num_rows", static_cast<Poco::UInt64>(num_rows));
    obj.set("num_defaults", static_cast<Poco::UInt64>(num_defaults));
    return obj;
}

template <typename F>
void expectErrorCode(F && f, int code, const std::string & message_part = "")
{
    try
    {
        f();
        ADD_FAILURE() << "Expected an exception with code " << code;
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), code) << e.message();
        if (!message_part.empty())
            EXPECT_THAT(e.message(), testing::HasSubstr(message_part));
    }
}

void expectMalformedKindFails(const std::string & kind)
{
    SerializationInfo info({ISerialization::Kind::DEFAULT}, defaultSettings());
    auto obj = makeKindObj(kind, 100, 10);
    expectErrorCode([&] { info.fromJSON(obj); }, ErrorCodes::CORRUPTED_DATA, "Unknown serialization kind");
}

/// Makes a `serialization.json` of version 0 with one column entry.
std::string makeInfosJSON(const std::string & column_entry)
{
    return R"({"columns":[)" + column_entry + R"(],"version":0})";
}

std::string makeColumnEntry(const std::string & name, const std::string & kind)
{
    return R"({"kind":")" + kind + R"(","name":")" + name + R"(","num_defaults":5,"num_rows":10})";
}

std::string makeTupleElementEntry(const std::string & kind)
{
    return R"({"kind":")" + kind + R"(","num_defaults":5,"num_rows":10})";
}

ISerialization::KindStack readKindStackFromJSON(const NamesAndTypesList & columns, const std::string & json, const std::string & name)
{
    auto infos = SerializationInfoByName::readJSONFromString(columns, json);
    auto info = infos.tryGet(name);
    EXPECT_NE(info, nullptr);
    return info ? info->getKindStack() : ISerialization::KindStack{};
}

void expectJSONRejected(const NamesAndTypesList & columns, const std::string & json)
{
    expectErrorCode([&] { SerializationInfoByName::readJSONFromString(columns, json); }, ErrorCodes::INCORRECT_DATA);
}

DataTypePtr uint64Type()
{
    return make_intrusive<DataTypeUInt64>();
}

DataTypePtr mapType()
{
    return make_intrusive<DataTypeMap>(make_intrusive<DataTypeString>(), uint64Type());
}

DataTypePtr tupleType()
{
    return make_intrusive<DataTypeTuple>(DataTypes{uint64Type(), uint64Type()}, Strings{"a", "b"});
}

/// Tuple(a Tuple(x UInt64, y UInt64), b UInt64).
DataTypePtr nestedTupleType()
{
    auto inner = make_intrusive<DataTypeTuple>(DataTypes{uint64Type(), uint64Type()}, Strings{"x", "y"});
    return make_intrusive<DataTypeTuple>(DataTypes{inner, uint64Type()}, Strings{"a", "b"});
}

}

TEST(SerializationInfoJSON, RoundTripDefault)
{
    ISerialization::KindStack kind_stack{ISerialization::Kind::DEFAULT};
    SerializationInfo info(kind_stack, defaultSettings(), makeData(1000, 100));

    Poco::JSON::Object obj;
    info.toJSON(obj);

    EXPECT_EQ(obj.getValue<std::string>("kind"), "Default");
    EXPECT_EQ(obj.getValue<size_t>("num_rows"), 1000);
    EXPECT_EQ(obj.getValue<size_t>("num_defaults"), 100);

    SerializationInfo restored(kind_stack, defaultSettings());
    restored.fromJSON(obj);

    EXPECT_EQ(restored.getKindStack(), kind_stack);
    EXPECT_EQ(restored.getData().num_rows, 1000);
    EXPECT_EQ(restored.getData().num_defaults, 100);
}

TEST(SerializationInfoJSON, RoundTripSparse)
{
    ISerialization::KindStack kind_stack{ISerialization::Kind::DEFAULT, ISerialization::Kind::SPARSE};
    SerializationInfo info(kind_stack, defaultSettings(), makeData(1000000, 950000));

    Poco::JSON::Object obj;
    info.toJSON(obj);

    EXPECT_EQ(obj.getValue<std::string>("kind"), "Sparse");
    EXPECT_EQ(obj.getValue<size_t>("num_rows"), 1000000);
    EXPECT_EQ(obj.getValue<size_t>("num_defaults"), 950000);

    SerializationInfo restored({ISerialization::Kind::DEFAULT}, defaultSettings());
    restored.fromJSON(obj);

    EXPECT_EQ(restored.getKindStack(), kind_stack);
    EXPECT_EQ(restored.getData().num_rows, 1000000);
    EXPECT_EQ(restored.getData().num_defaults, 950000);
}

TEST(SerializationInfoJSON, RoundTripDetachedOverSparse)
{
    /// kindStackToString reverses the non-Default elements:
    ///   [Default, Sparse, Detached] -> "DetachedOverSparse"
    /// stringToKindStack reads left-to-right:
    ///   "DetachedOverSparse" -> [Default, Detached, Sparse]
    /// So the round-trip reverses the inner order.
    ISerialization::KindStack kind_stack{ISerialization::Kind::DEFAULT, ISerialization::Kind::SPARSE, ISerialization::Kind::DETACHED};
    SerializationInfo info(kind_stack, defaultSettings(), makeData(500, 490));

    Poco::JSON::Object obj;
    info.toJSON(obj);

    EXPECT_EQ(obj.getValue<std::string>("kind"), "DetachedOverSparse");

    SerializationInfo restored({ISerialization::Kind::DEFAULT}, defaultSettings());
    restored.fromJSON(obj);

    ISerialization::KindStack expected_after_roundtrip{
        ISerialization::Kind::DEFAULT, ISerialization::Kind::DETACHED, ISerialization::Kind::SPARSE};
    EXPECT_EQ(restored.getKindStack(), expected_after_roundtrip);
    EXPECT_EQ(restored.getData().num_rows, 500);
    EXPECT_EQ(restored.getData().num_defaults, 490);
}

TEST(SerializationInfoJSON, RoundTripZeroRows)
{
    ISerialization::KindStack kind_stack{ISerialization::Kind::DEFAULT};
    SerializationInfo info(kind_stack, defaultSettings(), makeData(0, 0));

    Poco::JSON::Object obj;
    info.toJSON(obj);

    SerializationInfo restored({ISerialization::Kind::DEFAULT}, defaultSettings());
    restored.fromJSON(obj);

    EXPECT_EQ(restored.getData().num_rows, 0);
    EXPECT_EQ(restored.getData().num_defaults, 0);
    EXPECT_EQ(restored.getKindStack(), kind_stack);
}

TEST(SerializationInfoJSON, FromJSONMissingFieldThrows)
{
    SerializationInfo info({ISerialization::Kind::DEFAULT}, defaultSettings());

    {
        Poco::JSON::Object obj;
        obj.set("kind", "Default");
        obj.set("num_rows", 100);
        /// missing num_defaults
        EXPECT_THROW(info.fromJSON(obj), DB::Exception);
    }

    {
        Poco::JSON::Object obj;
        obj.set("kind", "Default");
        obj.set("num_defaults", 10);
        /// missing num_rows
        EXPECT_THROW(info.fromJSON(obj), DB::Exception);
    }

    {
        Poco::JSON::Object obj;
        obj.set("num_rows", 100);
        obj.set("num_defaults", 10);
        /// missing kind
        EXPECT_THROW(info.fromJSON(obj), DB::Exception);
    }
}

TEST(SerializationInfoJSON, FromJSONOverwritesExistingData)
{
    ISerialization::KindStack initial_stack{ISerialization::Kind::DEFAULT};
    SerializationInfo info(initial_stack, defaultSettings(), makeData(1, 0));

    auto obj = makeKindObj("Sparse", 2000, 1999);
    info.fromJSON(obj);

    ISerialization::KindStack expected{ISerialization::Kind::DEFAULT, ISerialization::Kind::SPARSE};
    EXPECT_EQ(info.getKindStack(), expected);
    EXPECT_EQ(info.getData().num_rows, 2000);
    EXPECT_EQ(info.getData().num_defaults, 1999);
}

TEST(SerializationInfoByNameJSON, WriteJSONCanBeReadBack)
{
    SerializationInfoSettings settings;
    settings.ratio_of_defaults_for_sparse = 0.5;
    settings.choose_kind = true;
    settings.version = MergeTreeSerializationInfoVersion::WITH_TYPES;
    settings.string_serialization_version = MergeTreeStringSerializationVersion::WITH_SIZE_STREAM;
    settings.propagate_types_serialization_versions_to_nested_types = true;

    auto string_type = make_intrusive<DataTypeString>();
    NamesAndTypesList columns
    {
        {"string\"with\\escapes", string_type},
        {"tuple", make_intrusive<DataTypeTuple>(DataTypes{string_type, string_type}, Strings{"a", "b"})},
    };

    SerializationInfoByName infos(columns, settings);

    WriteBufferFromOwnString out;
    infos.writeJSON(out);
    auto json = out.str();

    EXPECT_THAT(json, testing::HasSubstr(R"("name":"string\"with\\escapes")"));
    EXPECT_THAT(json, testing::HasSubstr(R"("subcolumns")"));
    EXPECT_THAT(json, testing::HasSubstr(R"("types_serialization_versions")"));

    auto restored = SerializationInfoByName::readJSONFromString(columns, json);
    EXPECT_EQ(restored.getVersion(), MergeTreeSerializationInfoVersion::WITH_TYPES);
    EXPECT_EQ(restored.getSettings().string_serialization_version, MergeTreeStringSerializationVersion::WITH_SIZE_STREAM);
    EXPECT_TRUE(restored.getSettings().propagate_types_serialization_versions_to_nested_types);
    EXPECT_NE(restored.tryGet("string\"with\\escapes"), nullptr);
    EXPECT_NE(restored.tryGet("tuple"), nullptr);
}

TEST(SerializationInfoObject, EnabledOnlyForSubcolumnsVersion)
{
    auto json_type = DataTypeFactory::instance().get(
        "JSON(n JSON(x String, max_dynamic_paths=0), y String, max_dynamic_paths=0)");
    NamesAndTypesList columns{{"j", json_type}};

    SerializationInfoSettings settings;
    settings.ratio_of_defaults_for_sparse = 0.5;
    settings.choose_kind = true;
    settings.version = MergeTreeSerializationInfoVersion::WITH_TYPES;

    SerializationInfoByName old_infos(columns, settings);
    EXPECT_EQ(old_infos.tryGet("j"), nullptr);

    settings.version = MergeTreeSerializationInfoVersion::WITH_SUBCOLUMNS;
    SerializationInfoByName infos(columns, settings);
    const auto * object_info = typeid_cast<const SerializationInfoObject *>(infos.tryGet("j").get());
    ASSERT_NE(object_info, nullptr);
    EXPECT_FALSE(object_info->getSettings().choose_kind);
    const auto * nested_object_info
        = typeid_cast<const SerializationInfoObject *>(object_info->getTypedPathInfo("n").get());
    ASSERT_NE(nested_object_info, nullptr);
    EXPECT_TRUE(nested_object_info->getTypedPathInfo("x")->getSettings().choose_kind);
    EXPECT_TRUE(object_info->getTypedPathInfo("y")->getSettings().choose_kind);

    WriteBufferFromOwnString out;
    infos.writeJSON(out);
    auto restored = SerializationInfoByName::readJSONFromString(columns, out.str());
    EXPECT_EQ(restored.getVersion(), MergeTreeSerializationInfoVersion::WITH_SUBCOLUMNS);
    EXPECT_NE(typeid_cast<const SerializationInfoObject *>(restored.tryGet("j").get()), nullptr);
}

TEST(SerializationInfoObject, CreateWithChangedTypedPaths)
{
    auto old_type = DataTypeFactory::instance().get("JSON(x String, y UInt64, max_dynamic_paths=0)");
    auto new_type = DataTypeFactory::instance().get("JSON(x String, z UInt64, max_dynamic_paths=0)");

    auto settings = defaultSettings();
    settings.version = MergeTreeSerializationInfoVersion::WITH_SUBCOLUMNS;

    auto old_info = old_type->createSerializationInfo(settings);
    old_info->addDefaults(100);
    auto new_info = old_info->createWithType(*old_type, *new_type, settings);
    const auto * object_info = typeid_cast<const SerializationInfoObject *>(new_info.get());
    ASSERT_NE(object_info, nullptr);

    const auto sparse_kind = ISerialization::KindStack({ISerialization::Kind::DEFAULT, ISerialization::Kind::SPARSE});
    EXPECT_EQ(object_info->getTypedPathInfo("x")->getKindStack(), sparse_kind);
    EXPECT_EQ(object_info->getTypedPathInfo("z")->getKindStack(), sparse_kind);
    EXPECT_THROW((void)object_info->getTypedPathInfo("y"), DB::Exception);
}

TEST(SerializationInfoObject, DoesNotScanDefaultsForOuterColumn)
{
    auto type = DataTypeFactory::instance().get("JSON(x String, max_dynamic_paths=0)");
    auto settings = defaultSettings();
    settings.version = MergeTreeSerializationInfoVersion::WITH_SUBCOLUMNS;

    auto info = type->createSerializationInfo(settings);
    auto column = type->createColumn();
    type->insertDefaultInto(*column);
    info->add(*column);

    const auto * object_info = typeid_cast<const SerializationInfoObject *>(info.get());
    ASSERT_NE(object_info, nullptr);
    EXPECT_EQ(object_info->getData().num_rows, 1);
    EXPECT_EQ(object_info->getData().num_defaults, 0);
    EXPECT_EQ(object_info->getTypedPathInfo("x")->getData().num_defaults, 1);
}

TEST(SerializationInfoByName, DowngradesWithoutEligibleSubcolumns)
{
    SerializationInfoSettings settings;
    settings.ratio_of_defaults_for_sparse = 0.5;
    settings.choose_kind = true;
    settings.version = MergeTreeSerializationInfoVersion::WITH_SUBCOLUMNS;

    auto uint_type = DataTypeFactory::instance().get("UInt64");
    EXPECT_EQ(
        SerializationInfoByName(NamesAndTypesList{{"n", uint_type}}, settings).getVersion(),
        MergeTreeSerializationInfoVersion::WITH_MISSING_COLUMNS);

    auto tuple_settings = settings;
    tuple_settings.nullable_serialization_version = MergeTreeNullableSerializationVersion::ALLOW_SPARSE;
    for (const auto & type_name : {"Tuple(s String)", "Tuple(a Nullable(String))"})
    {
        EXPECT_EQ(
            SerializationInfoByName(NamesAndTypesList{{"t", DataTypeFactory::instance().get(type_name)}}, tuple_settings).getVersion(),
            MergeTreeSerializationInfoVersion::WITH_MISSING_COLUMNS);
    }

    settings.string_serialization_version = MergeTreeStringSerializationVersion::WITH_SIZE_STREAM;
    EXPECT_EQ(
        SerializationInfoByName(NamesAndTypesList{{"n", uint_type}}, settings).getVersion(),
        MergeTreeSerializationInfoVersion::WITH_MISSING_COLUMNS);

    settings.string_serialization_version = MergeTreeStringSerializationVersion::SINGLE_STREAM;
    auto ineligible_json = DataTypeFactory::instance().get(
        "JSON(x JSON(max_dynamic_paths=0), max_dynamic_paths=0)");
    EXPECT_EQ(
        SerializationInfoByName(NamesAndTypesList{{"j", ineligible_json}}, settings).getVersion(),
        MergeTreeSerializationInfoVersion::WITH_MISSING_COLUMNS);

    auto eligible_json = DataTypeFactory::instance().get("JSON(x String, max_dynamic_paths=0)");
    SerializationInfoByName eligible_infos(NamesAndTypesList{{"j", eligible_json}}, settings);
    EXPECT_EQ(eligible_infos.getVersion(), MergeTreeSerializationInfoVersion::WITH_SUBCOLUMNS);
    EXPECT_NE(eligible_infos.tryGet("j"), nullptr);
}

TEST(SerializationInfoByNameJSON, MissingColumnsDoNotDowngradeConfiguredVersion)
{
    SerializationInfoSettings settings;
    settings.version = MergeTreeSerializationInfoVersion::WITH_MISSING_COLUMNS;

    SerializationInfoByName infos(settings);
    infos.setMissingColumns({
        {.name = "z", .type_name = "String"},
        {.name = "a", .type_name = "UInt64"},
    });

    WriteBufferFromOwnString out;
    infos.writeJSON(out);
    const auto json = out.str();
    auto restored = SerializationInfoByName::readJSONFromString({}, json);

    EXPECT_LT(json.find(R"("name":"a")"), json.find(R"("name":"z")"));
    EXPECT_EQ(infos.getVersion(), settings.version);
    EXPECT_EQ(restored.getVersion(), settings.version);
    ASSERT_EQ(restored.getMissingColumns().size(), 2);
    EXPECT_EQ(restored.getMissingColumns()[0].name, "a");
    EXPECT_EQ(restored.getMissingColumns()[0].type_name, "UInt64");
    EXPECT_EQ(restored.getMissingColumns()[1].name, "z");
    EXPECT_EQ(restored.getMissingColumns()[1].type_name, "String");
    ASSERT_NE(restored.getMissingColumnInfo("a"), nullptr);
    EXPECT_EQ(restored.getMissingColumnInfo("a")->type_name, "UInt64");
}

TEST(SerializationInfoByNameJSON, RejectsMissingColumnsBeforeTheirFormatVersion)
{
    constexpr auto * json = R"({"columns":[],"missing_columns":[{"name":"value","type":"UInt64"}],"version":1})";
    EXPECT_THROW(SerializationInfoByName::readJSONFromString({}, json), DB::Exception);
}

TEST(SerializationInfoByNameJSON, RejectsDuplicateMissingColumns)
{
    constexpr auto * json = R"({"columns":[],"types_serialization_versions":{"string":0},"missing_columns":[{"name":"value","type":"UInt64"},{"name":"value","type":"String"}],"version":2})";
    EXPECT_THROW(SerializationInfoByName::readJSONFromString({}, json), DB::Exception);
}

TEST(SerializationInfoByNameJSON, RejectsUnknownMissingColumnField)
{
    constexpr auto * json = R"({"columns":[],"types_serialization_versions":{"string":0},"missing_columns":[{"name":"value","type":"UInt64","expression":"1"}],"version":2})";
    EXPECT_THROW(SerializationInfoByName::readJSONFromString({}, json), DB::Exception);
}

TEST(SerializationInfoByNameJSON, RejectsPhysicalMissingColumnConflict)
{
    constexpr auto * json = R"({"columns":[],"types_serialization_versions":{"string":0},"missing_columns":[{"name":"value","type":"UInt64"}],"version":2})";
    NamesAndTypesList columns{{"value", make_intrusive<DataTypeUInt64>()}};
    EXPECT_THROW(SerializationInfoByName::readJSONFromString(columns, json), DB::Exception);
}

TEST(SerializationInfoByNameJSON, RejectsInvalidMissingColumnType)
{
    constexpr auto * json = R"({"columns":[],"types_serialization_versions":{"string":0},"missing_columns":[{"name":"value","type":"NotAType"}],"version":2})";
    EXPECT_THROW(SerializationInfoByName::readJSONFromString({}, json), DB::Exception);
}

TEST(SerializationInfoSettings, OnlyWithTypesCanDowngradeToBasic)
{
    SerializationInfoSettings with_types;
    with_types.version = MergeTreeSerializationInfoVersion::WITH_TYPES;
    with_types.tryDowngradeToBasic();
    EXPECT_EQ(with_types.version, MergeTreeSerializationInfoVersion::BASIC);

    SerializationInfoSettings with_nested_propagation;
    with_nested_propagation.version = MergeTreeSerializationInfoVersion::WITH_TYPES;
    with_nested_propagation.propagate_types_serialization_versions_to_nested_types = true;
    with_nested_propagation.tryDowngradeToBasic();
    EXPECT_EQ(with_nested_propagation.version, MergeTreeSerializationInfoVersion::WITH_TYPES);

    SerializationInfoSettings with_missing;
    with_missing.version = MergeTreeSerializationInfoVersion::WITH_MISSING_COLUMNS;
    with_missing.tryDowngradeToBasic();
    EXPECT_EQ(with_missing.version, MergeTreeSerializationInfoVersion::WITH_MISSING_COLUMNS);
}

/// Malformed kind tests. The kind name comes from stored data, so stringToKind throws CORRUPTED_DATA.

TEST(SerializationInfoJSON, FromJSONEmptyKind)
{
    expectMalformedKindFails("");
}
TEST(SerializationInfoJSON, FromJSONUnknownKind)
{
    expectMalformedKindFails("FooBar");
}
TEST(SerializationInfoJSON, FromJSONKindWrongCase)
{
    expectMalformedKindFails("sparse");
}
TEST(SerializationInfoJSON, FromJSONKindAllCaps)
{
    expectMalformedKindFails("SPARSE");
}
TEST(SerializationInfoJSON, FromJSONKindWithTrailingOver)
{
    expectMalformedKindFails("SparseOver");
}
TEST(SerializationInfoJSON, FromJSONKindWithLeadingOver)
{
    expectMalformedKindFails("OverSparse");
}
TEST(SerializationInfoJSON, FromJSONKindDoubleOver)
{
    expectMalformedKindFails("DetachedOverOverSparse");
}
TEST(SerializationInfoJSON, FromJSONKindWithWhitespace)
{
    expectMalformedKindFails(" Sparse");
}
TEST(SerializationInfoJSON, FromJSONKindJustOver)
{
    expectMalformedKindFails("Over");
}

/// chooseKindStack tests

TEST(SerializationInfoJSON, ChooseKindStackDefaultBelowThreshold)
{
    auto kind_stack = SerializationInfo::chooseKindStack(makeData(1000, 900), defaultSettings()); /// 0.9 < 0.9375

    ISerialization::KindStack expected{ISerialization::Kind::DEFAULT};
    EXPECT_EQ(kind_stack, expected);
}

TEST(SerializationInfoJSON, ChooseKindStackSparseAboveThreshold)
{
    auto kind_stack = SerializationInfo::chooseKindStack(makeData(1000, 950), defaultSettings()); /// 0.95 > 0.9375

    ISerialization::KindStack expected{ISerialization::Kind::DEFAULT, ISerialization::Kind::SPARSE};
    EXPECT_EQ(kind_stack, expected);
}

TEST(SerializationInfoJSON, ChooseKindStackAlwaysDefault)
{
    auto kind_stack = SerializationInfo::chooseKindStack(makeData(1000, 1000), alwaysDefaultSettings());

    ISerialization::KindStack expected{ISerialization::Kind::DEFAULT};
    EXPECT_EQ(kind_stack, expected);
}

TEST(SerializationInfoJSON, ChooseKindStackZeroRows)
{
    auto kind_stack = SerializationInfo::chooseKindStack(makeData(0, 0), defaultSettings());

    ISerialization::KindStack expected{ISerialization::Kind::DEFAULT};
    EXPECT_EQ(kind_stack, expected);
}

/// Only a reader that accepts `Kind::DETACHED` at all reaches this check, and no such reader is exposed
/// to a client, so it cannot be covered by a functional test.
TEST(SerializationInfoBinary, RejectsDetachedThatIsNotOutermost)
{
    /// COMBINATION encoding of {Default, Detached, Sparse}.
    const char kinds[] = {5, 3, 0, 2, 1};
    ReadBufferFromMemory in(kinds, sizeof(kinds));

    SerializationInfo info({ISerialization::Kind::DEFAULT}, defaultSettings());
    EXPECT_THROW(info.deserializeFromKindsBinary(in, ISerialization::KindSet::all()), Exception);
}

TEST(SerializationInfoBinary, AcceptsDetachedOverSparse)
{
    /// COMBINATION encoding of {Default, Sparse, Detached}.
    const char kinds[] = {5, 3, 0, 1, 2};
    ReadBufferFromMemory in(kinds, sizeof(kinds));

    SerializationInfo info({ISerialization::Kind::DEFAULT}, defaultSettings());
    info.deserializeFromKindsBinary(in, ISerialization::KindSet::all());

    ISerialization::KindStack expected{ISerialization::Kind::DEFAULT, ISerialization::Kind::SPARSE, ISerialization::Kind::DETACHED};
    EXPECT_EQ(info.getKindStack(), expected);
}

/// The full stack a writer can build, with every kind in its canonical position.
TEST(SerializationInfoBinary, AcceptsDetachedOverReplicatedOverSparse)
{
    /// COMBINATION encoding of {Default, Sparse, Replicated, Detached}.
    const char kinds[] = {5, 4, 0, 1, 3, 2};
    ReadBufferFromMemory in(kinds, sizeof(kinds));

    SerializationInfo info({ISerialization::Kind::DEFAULT}, defaultSettings());
    info.deserializeFromKindsBinary(in, ISerialization::KindSet::all());

    ISerialization::KindStack expected{
        ISerialization::Kind::DEFAULT,
        ISerialization::Kind::SPARSE,
        ISerialization::Kind::REPLICATED,
        ISerialization::Kind::DETACHED};
    EXPECT_EQ(info.getKindStack(), expected);
}

/// The binary path reads all stacks first, then checks them. The rules for tuple elements must stay the same.
TEST(SerializationInfoBinary, TupleRejectsDetachedElement)
{
    /// Tuple stack {Default}, then the element stacks {Default, Detached} and {Default}.
    const char kinds[] = {0, 2, 0};
    ReadBufferFromMemory in(kinds, sizeof(kinds));

    auto info = tupleType()->createSerializationInfo(defaultSettings());
    expectErrorCode([&] { info->deserializeFromKindsBinary(in, ISerialization::KindSet::all()); }, ErrorCodes::INCORRECT_DATA);
}

TEST(SerializationInfoBinary, TupleAcceptsDetachedTupleWithSparseElement)
{
    /// Tuple stack {Default, Detached}, then the element stacks {Default, Sparse} and {Default}.
    const char kinds[] = {2, 1, 0};
    ReadBufferFromMemory in(kinds, sizeof(kinds));

    auto info = tupleType()->createSerializationInfo(defaultSettings());
    info->deserializeFromKindsBinary(in, ISerialization::KindSet::all());

    const auto & tuple_info = assert_cast<const SerializationInfoTuple &>(*info);
    EXPECT_EQ(info->getKindStack(), (ISerialization::KindStack{ISerialization::Kind::DEFAULT, ISerialization::Kind::DETACHED}));
    EXPECT_EQ(tuple_info.getElementKindStack(0), (ISerialization::KindStack{ISerialization::Kind::DEFAULT, ISerialization::Kind::SPARSE}));
    EXPECT_EQ(tuple_info.getElementKindStack(1), ISerialization::KindStack{ISerialization::Kind::DEFAULT});
}

TEST(SerializationKindStack, CheckKindStack)
{
    using Kind = ISerialization::Kind;
    const auto all = ISerialization::KindSet::all();

    ISerialization::checkKindStack({Kind::DEFAULT}, all);
    ISerialization::checkKindStack({Kind::DEFAULT, Kind::SPARSE}, SerializationInfo::persistent_kinds);
    ISerialization::checkKindStack({Kind::DEFAULT, Kind::SPARSE, Kind::REPLICATED, Kind::DETACHED}, all);

    auto expect_rejected = [](const ISerialization::KindStack & stack, ISerialization::KindSet allowed)
    {
        expectErrorCode([&] { ISerialization::checkKindStack(stack, allowed); }, ErrorCodes::INCORRECT_DATA);
    };

    expect_rejected({}, all);
    expect_rejected({Kind::SPARSE}, all);
    expect_rejected({Kind::DEFAULT, Kind::SPARSE, Kind::SPARSE}, all);
    expect_rejected({Kind::DEFAULT, Kind::DEFAULT}, all);
    expect_rejected({Kind::DEFAULT, Kind::DETACHED, Kind::SPARSE}, all);
    expect_rejected({Kind::DEFAULT, Kind::REPLICATED, Kind::SPARSE}, all);
    expect_rejected({Kind::DEFAULT, Kind::DETACHED}, SerializationInfo::persistent_kinds);
    expect_rejected({Kind::DEFAULT, Kind::REPLICATED}, SerializationInfo::persistent_kinds);
}

TEST(SerializationInfoByNameJSON, AcceptsPersistentKinds)
{
    using Kind = ISerialization::Kind;
    NamesAndTypesList columns{{"x", uint64Type()}};

    EXPECT_EQ(readKindStackFromJSON(columns, makeInfosJSON(makeColumnEntry("x", "Default")), "x"), ISerialization::KindStack{Kind::DEFAULT});
    EXPECT_EQ(
        readKindStackFromJSON(columns, makeInfosJSON(makeColumnEntry("x", "Sparse")), "x"),
        (ISerialization::KindStack{Kind::DEFAULT, Kind::SPARSE}));
}

/// Old versions can write Sparse for a Tuple itself and an entry for a column of any type. Such parts must stay readable.
TEST(SerializationInfoByNameJSON, AcceptsSparseOnTupleAndMap)
{
    using Kind = ISerialization::Kind;
    NamesAndTypesList columns{{"t", tupleType()}, {"m", mapType()}};

    auto tuple_entry = R"({"kind":"Sparse","name":"t","num_defaults":5,"num_rows":10,"subcolumns":[)"
        + makeTupleElementEntry("Sparse") + "," + makeTupleElementEntry("Default") + "]}";
    auto json = R"({"columns":[)" + tuple_entry + "," + makeColumnEntry("m", "Sparse") + R"(],"version":0})";

    auto infos = SerializationInfoByName::readJSONFromString(columns, json);
    ASSERT_NE(infos.tryGet("t"), nullptr);
    ASSERT_NE(infos.tryGet("m"), nullptr);
    EXPECT_EQ(infos.tryGet("t")->getKindStack(), (ISerialization::KindStack{Kind::DEFAULT, Kind::SPARSE}));
    EXPECT_EQ(infos.tryGet("m")->getKindStack(), (ISerialization::KindStack{Kind::DEFAULT, Kind::SPARSE}));

    /// The Sparse kind of the Tuple itself is ignored, so the Tuple gets its usual serialization.
    auto serialization = tupleType()->getSerialization(*infos.tryGet("t"));
    EXPECT_EQ(serialization->getKindStack(), ISerialization::KindStack{Kind::DEFAULT});
}

TEST(SerializationInfoByNameJSON, AcceptsWrittenSparseColumns)
{
    SerializationInfoSettings settings;
    settings.ratio_of_defaults_for_sparse = 0.5;
    settings.choose_kind = true;

    NamesAndTypesList columns{{"x", uint64Type()}, {"t", tupleType()}};
    SerializationInfoByName infos(columns, settings);
    auto x_column = uint64Type()->createColumn();
    x_column->insertManyDefaults(10);
    auto t_column = tupleType()->createColumn();
    t_column->insertManyDefaults(10);
    infos.add(Block{ColumnWithTypeAndName(std::move(x_column), uint64Type(), "x"), ColumnWithTypeAndName(std::move(t_column), tupleType(), "t")});

    WriteBufferFromOwnString out;
    infos.writeJSON(out);
    auto json = out.str();
    EXPECT_THAT(json, testing::HasSubstr(R"("kind":"Sparse")"));

    auto restored = SerializationInfoByName::readJSONFromString(columns, json);
    ASSERT_NE(restored.tryGet("x"), nullptr);
    EXPECT_EQ(restored.tryGet("x")->getKindStack(), infos.tryGet("x")->getKindStack());
}

TEST(SerializationInfoByNameJSON, RejectsKindsThatAreNotPersistent)
{
    NamesAndTypesList columns{{"x", uint64Type()}, {"m", mapType()}};

    for (const auto * kind : {"SparseOverSparse", "SparseOverSparseOverSparse", "Detached", "Replicated", "DetachedOverSparse", "SparseOverDetached", "SparseOverDefault"})
        expectJSONRejected(columns, makeInfosJSON(makeColumnEntry("x", kind)));

    expectJSONRejected(columns, makeInfosJSON(makeColumnEntry("m", "Detached")));
    expectJSONRejected(columns, makeInfosJSON(makeColumnEntry("m", "Replicated")));
    expectJSONRejected(columns, makeInfosJSON(makeColumnEntry("m", "SparseOverSparse")));
}

TEST(SerializationInfoByNameJSON, ErrorShowsColumnName)
{
    NamesAndTypesList columns{{"some_column", uint64Type()}};
    expectErrorCode(
        [&] { SerializationInfoByName::readJSONFromString(columns, makeInfosJSON(makeColumnEntry("some_column", "SparseOverSparse"))); },
        ErrorCodes::INCORRECT_DATA,
        "some_column");
}

TEST(SerializationInfoByNameJSON, RejectsBadTupleStacks)
{
    NamesAndTypesList columns{{"t", tupleType()}, {"n", nestedTupleType()}};

    auto make_tuple = [](const std::string & kind, const std::string & first, const std::string & second)
    {
        return R"({"kind":")" + kind + R"(","name":"t","num_defaults":5,"num_rows":10,"subcolumns":[)"
            + makeTupleElementEntry(first) + "," + makeTupleElementEntry(second) + "]}";
    };

    expectJSONRejected(columns, makeInfosJSON(make_tuple("Detached", "Default", "Default")));
    expectJSONRejected(columns, makeInfosJSON(make_tuple("Default", "Detached", "Default")));
    expectJSONRejected(columns, makeInfosJSON(make_tuple("Default", "Default", "Replicated")));
    expectJSONRejected(columns, makeInfosJSON(make_tuple("Default", "SparseOverSparse", "Default")));

    /// A bad stack in an element of a nested tuple.
    auto make_nested = [](const std::string & inner_kind)
    {
        auto inner = R"({"kind":"Default","num_defaults":5,"num_rows":10,"subcolumns":[)"
            + makeTupleElementEntry(inner_kind) + "," + makeTupleElementEntry("Default") + "]}";
        return R"({"kind":"Default","name":"n","num_defaults":5,"num_rows":10,"subcolumns":[)"
            + inner + "," + makeTupleElementEntry("Default") + "]}";
    };

    EXPECT_EQ(readKindStackFromJSON(columns, makeInfosJSON(make_nested("Sparse")), "n"), ISerialization::KindStack{ISerialization::Kind::DEFAULT});
    expectJSONRejected(columns, makeInfosJSON(make_nested("SparseOverSparse")));
    expectJSONRejected(columns, makeInfosJSON(make_nested("Detached")));
}

/// `fromJSON` only parses. A caller that skips `SerializationInfoByName::readJSON` must not get a double Sparse wrapper.
TEST(SerializationKindStack, WrapRejectsBadStack)
{
    using Kind = ISerialization::Kind;
    auto info = uint64Type()->createSerializationInfo(defaultSettings());

    info->setKindStack({Kind::DEFAULT, Kind::SPARSE, Kind::SPARSE});
    expectErrorCode([&] { uint64Type()->getSerialization(*info); }, ErrorCodes::INCORRECT_DATA);

    info->setKindStack({Kind::DEFAULT, Kind::DETACHED, Kind::SPARSE});
    expectErrorCode([&] { uint64Type()->getSerialization(*info); }, ErrorCodes::INCORRECT_DATA);

    info->setKindStack({Kind::DEFAULT, Kind::SPARSE});
    EXPECT_EQ(uint64Type()->getSerialization(*info)->getKindStack(), (ISerialization::KindStack{Kind::DEFAULT, Kind::SPARSE}));
}

/// A dynamic subcolumn of a Map needs `SerializationMap`. Another serialization gives an error, not a bad cast.
TEST(SerializationKindStack, MapKeySubcolumnOfWrappedMap)
{
    using Kind = ISerialization::Kind;
    auto type = mapType();
    NameAndTypePair subcolumn("m", "key_a", type, uint64Type());

    auto info = type->createSerializationInfo(defaultSettings());
    EXPECT_NE(IDataType::getSerialization(subcolumn, *info), nullptr);

    for (const auto & stack : {ISerialization::KindStack{Kind::DEFAULT, Kind::DETACHED}, ISerialization::KindStack{Kind::DEFAULT, Kind::REPLICATED}})
    {
        info->setKindStack(stack);
        expectErrorCode([&] { IDataType::getSerialization(subcolumn, *info); }, ErrorCodes::ILLEGAL_COLUMN, "SerializationMap");
    }
}

}
