#include <Processors/Formats/Impl/MCAPBlockBuilder.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>
#include <Common/typeid_cast.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int THERE_IS_NO_COLUMN;
}

namespace
{

/// A byte of an array of small numbers in CDR gives up to 4 bytes of JSON.
constexpr size_t json_bytes_ratio = 4;

constexpr size_t max_block_bytes = DEFAULT_BLOCK_SIZE * 256;

/// A column of this type has the value of a channel in every row. A LowCardinality column has only its position.
bool isCopiedToEveryRow(const DataTypePtr & type)
{
    if (type->lowCardinality())
        return false;
    if (const auto * map = typeid_cast<const DataTypeMap *>(type.get()))
        return isCopiedToEveryRow(map->getKeyType()) || isCopiedToEveryRow(map->getValueType());
    return true;
}

/// A message type can have thousands of fields, and each of them takes the bytes also in the rows whose messages do not have it.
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

ColumnPtr createTimeColumn(std::span<const MCAPMessage> messages, UInt64 MCAPMessage::* time)
{
    auto res = ColumnDateTime64::create(messages.size(), 9);
    auto & values = res->getData();
    for (size_t i = 0; i < messages.size(); ++i)
        values[i] = mcapTimeToDateTime64(messages[i].*time);
    return res;
}

ColumnPtr createUInt32Column(std::span<const MCAPMessage> messages, UInt32 MCAPMessage::* field)
{
    auto res = ColumnUInt32::create(messages.size());
    auto & values = res->getData();
    for (size_t i = 0; i < messages.size(); ++i)
        values[i] = messages[i].*field;
    return res;
}

ColumnPtr createDataColumn(std::span<const MCAPMessage> messages)
{
    size_t size = 0;
    for (const auto & message : messages)
        size += message.data.size();

    auto res = ColumnString::create();
    res->reserve(messages.size());
    res->getChars().reserve_exact(size);
    for (const auto & message : messages)
        res->insertData(message.data.data(), message.data.size());
    return res;
}

template <typename F>
decltype(auto) decodeWithContext(const MCAPChannel & channel, const MCAPSchema & schema, F && f)
{
    try
    {
        return f();
    }
    catch (Exception & e)
    {
        e.addMessage("While decoding a message of the topic '{}' with the schema '{}'", channel.topic, schema.name);
        throw;
    }
}

}

MCAPBlockBuilder::MCAPBlockBuilder(const Block & header_, const MCAPChannels & channels_, const FormatSettings & format_settings_)
    : header(header_)
    , channels(channels_)
    , format_settings(format_settings_)
{
    static constexpr std::string_view message_field_prefix = "message.";

    for (const auto & column : header)
    {
        row_bytes += getMinBytesOfValue(column.type);

        const auto source = tryGetMCAPColumn(column.name);
        if (!source && !column.name.starts_with(message_field_prefix))
            throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "Column '{}' is not presented in input data.", column.name);

        if (!source || (source == MCAPColumn::Message && isTuple(removeNullable(column.type))))
        {
            const String path = source ? String() : column.name.substr(message_field_prefix.size());
            message_columns.push_back({MCAPMessageColumn::Kind::Field, path, column.name, column.type});
            message_bytes_ratio += 1;
        }
        else if (source == MCAPColumn::Message || source == MCAPColumn::MessageOmittedPaths)
        {
            const auto kind = source == MCAPColumn::Message ? MCAPMessageColumn::Kind::JSON : MCAPMessageColumn::Kind::OmittedPaths;
            message_columns.push_back({kind, {}, column.name, column.type});
            message_bytes_ratio += json_bytes_ratio;
        }
        else
        {
            columns.push_back({*source, column.name, column.type, nullptr});
            message_bytes_ratio += source == MCAPColumn::Data;
        }
    }
}

bool MCAPBlockBuilder::needsOnlyChannelAndLogTime() const
{
    return message_columns.empty() && std::ranges::all_of(columns, [](const Column & column)
    {
        return column.source == MCAPColumn::LogTime || isMCAPChannelColumn(column.source);
    });
}

void MCAPBlockBuilder::update()
{
    if (num_known_channels == channels.size())
        return;

    num_known_channels = channels.size();
    channel_bytes.assign(channels.size(), 0);
    VectorWithMemoryTracking<UInt32> positions(channels.size());
    iota(positions.data(), positions.size(), UInt32(0));
    for (auto & column : columns)
    {
        if (!isMCAPChannelColumn(column.source))
            continue;

        column.channel_values = createMCAPChannelColumn(column.source, channels, positions);
        if (isCopiedToEveryRow(column.type))
            for (size_t i = 0; i < channels.size(); ++i)
                channel_bytes[i] += column.channel_values->byteSizeAt(i);
    }
}

size_t MCAPBlockBuilder::getBlockSize(std::span<const MCAPMessage> messages) const
{
    const size_t max_rows = std::min<size_t>(messages.size(), DEFAULT_BLOCK_SIZE);
    UInt64 bytes = 0;
    for (size_t i = 0; i < max_rows; ++i)
    {
        bytes += row_bytes + messages[i].data.size() * message_bytes_ratio + channel_bytes[messages[i].channel];
        if (bytes >= max_block_bytes)
            return i + 1;
    }
    return max_rows;
}

MCAPBlock MCAPBlockBuilder::build(std::span<const MCAPMessage> & messages, Decoders & decoders) const
{
    MCAPBlock block;
    block.num_messages = getBlockSize(messages);
    const auto block_messages = messages.first(block.num_messages);
    messages = messages.subspan(block.num_messages);

    NamedColumns made_columns;
    makeColumns(block_messages, made_columns);
    if (!message_columns.empty())
        makeMessageColumns(block_messages, decoders, made_columns);

    Columns res;
    res.reserve(header.columns());
    for (const auto & column : header)
        res.push_back(made_columns.at(column.name)->convertToFullColumnIfConst());
    block.chunk = Chunk(std::move(res), block.num_messages);
    return block;
}

ColumnPtr MCAPBlockBuilder::castTo(const DataTypePtr & type, const String & name, const ColumnPtr & values, const DataTypePtr & values_type) const
{
    ColumnWithTypeAndName res(values, values_type, name);
    castColumnToRequestedType(res, type, getMCAPCastSettings(format_settings));
    return res.column;
}

void MCAPBlockBuilder::makeColumns(std::span<const MCAPMessage> messages, NamedColumns & res) const
{
    ColumnPtr channel_indexes;
    for (const auto & column : columns)
    {
        ColumnPtr values;
        switch (column.source)
        {
            case MCAPColumn::LogTime:
                values = createTimeColumn(messages, &MCAPMessage::log_time);
                break;
            case MCAPColumn::PublishTime:
                values = createTimeColumn(messages, &MCAPMessage::publish_time);
                break;
            case MCAPColumn::Sequence:
                values = createUInt32Column(messages, &MCAPMessage::sequence);
                break;
            case MCAPColumn::Data:
                values = createDataColumn(messages);
                break;
            default:
                if (!channel_indexes)
                    channel_indexes = createUInt32Column(messages, &MCAPMessage::channel);
                values = column.channel_values->index(*channel_indexes, 0);
                break;
        }
        res[column.name] = castTo(column.type, column.name, values, getMCAPColumn(column.source).type);
    }
}

void MCAPBlockBuilder::makeMessageColumns(std::span<const MCAPMessage> messages, Decoders & decoders, NamedColumns & res) const
{
    static const DataTypePtr text_type = make_intrusive<DataTypeString>();
    static const DataTypePtr nullable_text_type = make_intrusive<DataTypeNullable>(text_type);

    const Columns decoded = decode(messages, decoders);
    for (size_t i = 0; i < message_columns.size(); ++i)
    {
        const auto & column = message_columns[i];
        ColumnPtr & values = res[column.name];
        switch (column.kind)
        {
            case MCAPMessageColumn::Kind::Field:
                values = decoded[i];
                break;
            case MCAPMessageColumn::Kind::JSON:
            {
                const auto & text = assert_cast<const ColumnNullable &>(*decoded[i]);
                if (isNullableOrLowCardinalityNullable(column.type))
                    values = castTo(column.type, column.name, decoded[i], nullable_text_type);
                else
                    values = castTo(column.type, column.name, text.getNestedColumnPtr(), text_type);
                break;
            }
            case MCAPMessageColumn::Kind::OmittedPaths:
                values = castTo(column.type, column.name, decoded[i], getMCAPColumn(MCAPColumn::MessageOmittedPaths).type);
                break;
        }
    }
}

Columns MCAPBlockBuilder::decode(std::span<const MCAPMessage> messages, Decoders & decoders) const
{
    if (decoders.size() < channels.size())
        decoders.resize(channels.size());

    /// A decoder gives only the messages of its channel, so the rows are put back in the order of the messages after it.
    VectorWithMemoryTracking<UInt32> block_channels;
    VectorWithMemoryTracking<UInt64> num_channel_messages(channels.size());
    auto positions = ColumnUInt64::create(messages.size());
    auto & positions_data = positions->getData();
    for (size_t i = 0; i < messages.size(); ++i)
    {
        const auto & message = messages[i];
        const auto & channel = channels.getChannel(message.channel);
        const auto & schema = channels.getSchema(message.channel);
        decodeWithContext(channel, schema, [&]
        {
            auto & decoder = decoders[message.channel];
            if (!decoder)
                decoder = createMCAPMessageDecoder(channel, schema, message_columns, format_settings);
            if (!decoder)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Messages in the encoding '{}' with a schema in the encoding '{}' cannot be read into columns, only as the type JSON. "
                    "The setting `input_format_mcap_topic` or a condition on `topic` selects other messages",
                    channel.message_encoding, schema.encoding);
            decoder->add(message.data);
        });

        if (num_channel_messages[message.channel] == 0)
            block_channels.push_back(message.channel);
        positions_data[i] = num_channel_messages[message.channel];
        ++num_channel_messages[message.channel];
    }

    MutableColumns merged;
    VectorWithMemoryTracking<UInt64> channel_begins(channels.size());
    UInt64 num_rows = 0;
    for (const UInt32 channel : block_channels)
    {
        Columns channel_columns = decodeWithContext(
            channels.getChannel(channel), channels.getSchema(channel), [&] { return decoders[channel]->takeColumns(); });
        if (block_channels.size() == 1)
            return channel_columns;

        channel_begins[channel] = num_rows;
        num_rows += num_channel_messages[channel];
        if (merged.empty())
            for (auto & column : channel_columns)
                merged.push_back(IColumn::mutate(std::move(column)));
        else
            for (size_t i = 0; i < merged.size(); ++i)
                merged[i]->insertRangeFrom(*channel_columns[i], 0, channel_columns[i]->size());
    }

    for (size_t i = 0; i < messages.size(); ++i)
        positions_data[i] += channel_begins[messages[i].channel];

    Columns res;
    res.reserve(merged.size());
    for (const auto & column : merged)
        res.push_back(column->index(*positions, 0));
    return res;
}

}
