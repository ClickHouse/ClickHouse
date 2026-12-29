#include <gtest/gtest.h>

#include <Columns/ColumnConst.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <DataTypes/Serializations/SerializationInfo.h>
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/Context.h>
#include <Interpreters/SetSerialization.h>
#include <Processors/QueryPlan/QueryPlanSerializationSettings.h>
#include <Processors/QueryPlan/Serialization.h>
#include <Storages/prepareReadingFromFormat.h>
#include <Common/tests/gtest_global_context.h>

using namespace DB;

namespace
{

constexpr UInt64 legacy_step_version = ReadFromFormatInfo::SERIALIZATION_VERSION_WITH_COLUMNS_ADDED_AFTER_FORMAT - 1;
constexpr UInt64 current_step_version = ReadFromFormatInfo::SERIALIZATION_VERSION_WITH_COLUMNS_ADDED_AFTER_FORMAT;

ReadFromFormatInfo makeInfo(NameSet columns_added_after_format)
{
    ReadFromFormatInfo info;
    NamesAndTypesList columns{{"id", DB::make_intrusive<DataTypeInt64>()}, {"_change_type", DB::make_intrusive<DataTypeString>()}};
    for (const auto & column : columns)
    {
        info.source_header.insert({column.type->createColumn(), column.type, column.name});
        info.format_header.insert({column.type->createColumn(), column.type, column.name});
    }
    info.columns_description = ColumnsDescription(columns);
    info.requested_columns = columns;
    info.columns_added_after_format = std::move(columns_added_after_format);
    return info;
}

String serialize(const ReadFromFormatInfo & info, UInt64 step_version)
{
    WriteBufferFromOwnString out;
    SerializedSetsRegistry registry;
    QueryPlanStepSerialization ctx(out, registry, QueryPlanSerializationVersion(), step_version);
    info.serialize(ctx);
    return out.str();
}

ReadFromFormatInfo deserialize(const String & bytes, UInt64 step_version)
{
    ReadBufferFromString in(bytes);
    DeserializedSetsRegistry registry;
    QueryPlanSerializationSettings settings;
    ContextPtr context = getContext().context;
    SharedHeaders input_headers;
    SharedHeader output_header;

    QueryPlanStepDeserialization ctx(
        in, registry, context, input_headers, output_header, settings, QueryPlanSerializationVersion(), step_version);
    auto info = ReadFromFormatInfo::deserialize(ctx);
    EXPECT_TRUE(in.eof());
    return info;
}

}

/// At the step version from before `columns_added_after_format`, the bytes are those of the old format, which the peer
/// of an older release reads, and the set is read as empty.
TEST(ReadFromFormatInfoSerialization, LegacyStepVersionKeepsOldFormat)
{
    const String without_columns = serialize(makeInfo({}), legacy_step_version);
    const String with_columns = serialize(makeInfo({"_change_type"}), legacy_step_version);
    EXPECT_EQ(without_columns, with_columns);

    auto restored = deserialize(with_columns, legacy_step_version);
    EXPECT_TRUE(restored.columns_added_after_format.empty());
    EXPECT_EQ(with_columns, serialize(restored, legacy_step_version));
}

/// The hints describe the insertion table, so they can have columns that are not read.
TEST(ReadFromFormatInfoSerialization, WritesOnlyHintsOfReadColumns)
{
    auto make_info_with_hints = [](bool with_unread_column)
    {
        auto info = makeInfo({});
        auto id_type = DB::make_intrusive<DataTypeInt64>();
        auto change_type = DB::make_intrusive<DataTypeString>();
        Block block{
            {id_type->createColumnConstWithDefaultValue(100)->convertToFullColumnIfConst(), id_type, "id"},
            {change_type->createColumnConst(100, "insert")->convertToFullColumnIfConst(), change_type, "_change_type"}};
        if (with_unread_column)
        {
            auto unread_type = DB::make_intrusive<DataTypeUInt64>();
            block.insert({unread_type->createColumnConstWithDefaultValue(100)->convertToFullColumnIfConst(), unread_type, "unread"});
        }

        SerializationInfoSettings settings;
        settings.ratio_of_defaults_for_sparse = 0.9375;
        settings.choose_kind = true;
        info.serialization_hints = SerializationInfoByName(block.getNamesAndTypesList(), settings);
        info.serialization_hints.add(block);
        return info;
    };

    using Kind = ISerialization::Kind;
    for (auto step_version : {legacy_step_version, current_step_version})
    {
        const String bytes = serialize(make_info_with_hints(/* with_unread_column = */ true), step_version);
        EXPECT_EQ(serialize(make_info_with_hints(/* with_unread_column = */ false), step_version), bytes);

        auto restored = deserialize(bytes, step_version);
        Names names;
        for (const auto & [name, _] : restored.serialization_hints)
            names.push_back(name);
        EXPECT_EQ((Names{"_change_type", "id"}), names);
        EXPECT_EQ((ISerialization::KindStack{Kind::DEFAULT, Kind::SPARSE}), restored.serialization_hints.getKindStack("id"));
        EXPECT_EQ((ISerialization::KindStack{Kind::DEFAULT}), restored.serialization_hints.getKindStack("_change_type"));
        EXPECT_EQ(bytes, serialize(restored, step_version));
    }
}

TEST(ReadFromFormatInfoSerialization, CurrentStepVersionRoundTrips)
{
    for (const auto & columns : {NameSet{}, NameSet{"_change_type", "id"}})
    {
        const String bytes = serialize(makeInfo(columns), current_step_version);
        auto restored = deserialize(bytes, current_step_version);
        EXPECT_EQ(columns, restored.columns_added_after_format);
        EXPECT_EQ(bytes, serialize(restored, current_step_version));
    }

    EXPECT_NE(serialize(makeInfo({}), legacy_step_version), serialize(makeInfo({}), current_step_version));
}
