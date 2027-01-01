#include <Processors/Formats/Impl/MCAPColumns.h>

#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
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

        NamesAndTypes res(magic_enum::enum_count<MCAPColumn>());
        auto set = [&](MCAPColumn column, const String & name, const DataTypePtr & type)
        {
            res[static_cast<size_t>(column)] = {name, type};
        };
        set(MCAPColumn::Topic, "topic", low_cardinality_string);
        set(MCAPColumn::LogTime, "log_time", time);
        set(MCAPColumn::PublishTime, "publish_time", time);
        set(MCAPColumn::Sequence, "sequence", make_intrusive<DataTypeUInt32>());
        set(MCAPColumn::Message, "message", DataTypeFactory::instance().get("Nullable(JSON)"));
        set(MCAPColumn::MessageEncoding, "message_encoding", low_cardinality_string);
        set(MCAPColumn::SchemaName, "schema_name", low_cardinality_string);
        set(MCAPColumn::ChannelId, "channel_id", make_intrusive<DataTypeUInt16>());
        set(MCAPColumn::Data, "data", string);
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
        case MCAPColumn::Topic:
        case MCAPColumn::MessageEncoding:
        case MCAPColumn::SchemaName:
        case MCAPColumn::ChannelId:
            return true;
        case MCAPColumn::LogTime:
        case MCAPColumn::PublishTime:
        case MCAPColumn::Sequence:
        case MCAPColumn::Message:
        case MCAPColumn::Data:
            return false;
    }
}

ColumnPtr createMCAPChannelColumn(MCAPColumn column, const MCAPChannels & channels, std::span<const UInt32> positions)
{
    MutableColumnPtr res = getMCAPColumn(column).type->createColumn();
    for (const UInt32 position : positions)
    {
        const MCAPChannel & channel = channels.getChannel(position);
        std::string_view value;
        switch (column)
        {
            case MCAPColumn::Topic:
                value = channel.topic;
                break;
            case MCAPColumn::MessageEncoding:
                value = channel.message_encoding;
                break;
            case MCAPColumn::SchemaName:
                value = channels.getSchema(position).name;
                break;
            case MCAPColumn::ChannelId:
                assert_cast<ColumnUInt16 &>(*res).insertValue(channel.id);
                continue;
            default:
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The column '{}' of the MCAP format is not a property of a channel", getMCAPColumn(column).name);
        }
        res->insertData(value.data(), value.size());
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

size_t getMinBytesOfValue(const DataTypePtr & type)
{
    if (const auto * nullable = typeid_cast<const DataTypeNullable *>(type.get()))
        return 1 + getMinBytesOfValue(nullable->getNestedType());
    if (const auto * tuple = typeid_cast<const DataTypeTuple *>(type.get()))
    {
        size_t bytes = 0;
        for (const auto & element : tuple->getElements())
            bytes += getMinBytesOfValue(element);
        return bytes;
    }
    /// The other types have an offset or an index.
    return type->haveMaximumSizeOfValue() ? type->getMaximumSizeOfValueInMemory() : sizeof(UInt64);
}

}
