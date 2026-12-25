#include <Processors/Formats/Impl/MCAPColumns.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatSettings.h>
#include <base/EnumReflection.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}

const NamesAndTypes & getMCAPColumns()
{
    static const NamesAndTypes columns = []
    {
        const DataTypePtr string = make_intrusive<DataTypeString>();
        const DataTypePtr low_cardinality_string = make_intrusive<DataTypeLowCardinality>(string);
        const DataTypePtr time = make_intrusive<DataTypeDateTime64>(9);
        const DataTypePtr id = make_intrusive<DataTypeUInt16>();

        NamesAndTypes res(magic_enum::enum_count<MCAPColumn>());
        auto set = [&](MCAPColumn column, const String & name, const DataTypePtr & type)
        {
            res[static_cast<size_t>(column)] = {name, type};
        };
        set(MCAPColumn::Topic, "topic", low_cardinality_string);
        set(MCAPColumn::LogTime, "log_time", time);
        set(MCAPColumn::PublishTime, "publish_time", time);
        set(MCAPColumn::Sequence, "sequence", make_intrusive<DataTypeUInt32>());
        set(MCAPColumn::Data, "data", string);
        set(MCAPColumn::Message, "message", DataTypeFactory::instance().get("Nullable(JSON)"));
        set(MCAPColumn::MessageOmittedPaths, "message_omitted_paths", make_intrusive<DataTypeArray>(string));
        set(MCAPColumn::MessageEncoding, "message_encoding", low_cardinality_string);
        set(MCAPColumn::SchemaName, "schema_name", low_cardinality_string);
        set(MCAPColumn::SchemaEncoding, "schema_encoding", low_cardinality_string);
        set(MCAPColumn::SchemaData, "schema_data", low_cardinality_string);
        set(MCAPColumn::ChannelId, "channel_id", id);
        set(MCAPColumn::SchemaId, "schema_id", id);
        set(MCAPColumn::ChannelMetadata, "channel_metadata", make_intrusive<DataTypeMap>(low_cardinality_string, low_cardinality_string));
        return res;
    }();
    return columns;
}

std::optional<MCAPColumn> tryGetMCAPColumn(std::string_view name)
{
    const auto & columns = getMCAPColumns();
    const auto it = std::ranges::find(columns, name, &NameAndTypePair::name);
    if (it == columns.end())
        return std::nullopt;
    return static_cast<MCAPColumn>(it - columns.begin());
}

bool isMCAPChannelColumn(MCAPColumn column)
{
    switch (column)
    {
        case MCAPColumn::LogTime:
        case MCAPColumn::PublishTime:
        case MCAPColumn::Sequence:
        case MCAPColumn::Data:
        case MCAPColumn::Message:
        case MCAPColumn::MessageOmittedPaths:
            return false;
        case MCAPColumn::Topic:
        case MCAPColumn::MessageEncoding:
        case MCAPColumn::SchemaName:
        case MCAPColumn::SchemaEncoding:
        case MCAPColumn::SchemaData:
        case MCAPColumn::ChannelId:
        case MCAPColumn::SchemaId:
        case MCAPColumn::ChannelMetadata:
            return true;
    }
}

ColumnPtr createMCAPChannelColumn(MCAPColumn column, const MCAPChannels & channels, std::span<const UInt32> positions)
{
    MutableColumnPtr res = getMCAPColumn(column).type->createColumn();

    auto insert_strings = [&](auto && get)
    {
        for (const UInt32 i : positions)
        {
            const std::string_view value = get(i);
            res->insertData(value.data(), value.size());
        }
    };
    auto insert_ids = [&](auto && get)
    {
        for (const UInt32 i : positions)
            assert_cast<ColumnUInt16 &>(*res).insertValue(get(i));
    };

    switch (column)
    {
        case MCAPColumn::Topic:
            insert_strings([&](size_t i) { return std::string_view(channels.getChannel(i).topic); });
            break;
        case MCAPColumn::MessageEncoding:
            insert_strings([&](size_t i) { return std::string_view(channels.getChannel(i).message_encoding); });
            break;
        case MCAPColumn::SchemaName:
            insert_strings([&](size_t i) { return std::string_view(channels.getSchema(i).name); });
            break;
        case MCAPColumn::SchemaEncoding:
            insert_strings([&](size_t i) { return std::string_view(channels.getSchema(i).encoding); });
            break;
        case MCAPColumn::SchemaData:
            insert_strings([&](size_t i) { return std::string_view(channels.getSchema(i).data); });
            break;
        case MCAPColumn::ChannelId:
            insert_ids([&](size_t i) { return channels.getChannel(i).id; });
            break;
        case MCAPColumn::SchemaId:
            insert_ids([&](size_t i) { return channels.getSchema(i).id; });
            break;
        case MCAPColumn::ChannelMetadata:
        {
            auto & map = assert_cast<ColumnMap &>(*res);
            auto & keys = map.getNestedData().getColumn(0);
            auto & values = map.getNestedData().getColumn(1);
            for (const UInt32 i : positions)
            {
                for (const auto & [key, value] : channels.getChannel(i).metadata)
                {
                    keys.insertData(key.data(), key.size());
                    values.insertData(value.data(), value.size());
                }
                map.getNestedColumn().getOffsets().push_back(keys.size());
            }
            break;
        }
        default:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The column '{}' of the MCAP format is not a property of a channel", getMCAPColumn(column).name);
    }
    return res;
}

RequestedTypeCastSettings getMCAPCastSettings(const FormatSettings & format_settings)
{
    return {
        .null_as_default = format_settings.null_as_default,
        .check_conversion_from_numbers_to_enum = format_settings.check_conversion_from_numbers_to_enum,
        .format_settings = &format_settings};
}

}
