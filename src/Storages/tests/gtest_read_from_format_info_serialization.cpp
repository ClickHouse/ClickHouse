#include <gtest/gtest.h>

#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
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

/// The read of a Delta Lake table with column mapping `k_old` -> physical `k`, `k` -> physical `v`.
ReadFromFormatInfo makeInfoWithColumnsReadUnderOtherNames(NameSet columns_read_under_other_names)
{
    auto type = DB::make_intrusive<DataTypeInt64>();
    NamesAndTypesList physical{{"v", type}, {"k", type}};

    ReadFromFormatInfo info;
    info.source_header = Block({{type, "k"}, {type, "k_old"}});
    info.format_header = Block({{type, "v"}, {type, "k"}});
    info.columns_description = ColumnsDescription(physical);
    info.requested_columns = physical;
    info.columns_read_under_other_names = std::move(columns_read_under_other_names);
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

TEST(ReadFromFormatInfoSerialization, KeepsColumnsReadUnderOtherNames)
{
    /// Ten names: the size of the set is written as the byte '\n'.
    NameSet ten_names;
    for (size_t i = 0; i < 10; ++i)
        ten_names.insert("c" + std::to_string(i));

    for (const UInt64 step_version : {legacy_step_version, current_step_version})
        for (const NameSet & names : {NameSet{"k", "k_old"}, ten_names})
            EXPECT_EQ(
                deserialize(serialize(makeInfoWithColumnsReadUnderOtherNames(names), step_version), step_version)
                    .columns_read_under_other_names,
                names);
}

TEST(ReadFromFormatInfoSerialization, NoTrailerWithoutColumnsReadUnderOtherNames)
{
    for (const UInt64 step_version : {legacy_step_version, current_step_version})
    {
        const String without = serialize(makeInfoWithColumnsReadUnderOtherNames({}), step_version);
        const String with = serialize(makeInfoWithColumnsReadUnderOtherNames({"k", "k_old"}), step_version);

        EXPECT_TRUE(deserialize(without, step_version).columns_read_under_other_names.empty());
        ASSERT_GT(with.size(), without.size());
        EXPECT_TRUE(with.starts_with(without.substr(0, without.size() - 1)));
        EXPECT_TRUE(without.ends_with('\n'));
        EXPECT_TRUE(with.ends_with('\n'));
    }
}
