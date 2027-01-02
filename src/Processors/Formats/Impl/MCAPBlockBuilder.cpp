#include <Processors/Formats/Impl/MCAPBlockBuilder.h>

#include <Columns/ColumnString.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>
#include <Core/Block.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int THERE_IS_NO_COLUMN;
}

namespace
{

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

MCAPBlockBuilder::MCAPBlockBuilder(
    const Block & header_, const NameToNameSetMap & json_paths, const MCAPChannels & channels_, const FormatSettings & format_settings_)
    : header(header_)
    , channels(channels_)
    , format_settings(format_settings_)
{
    static constexpr std::string_view message_field_prefix = "message.";

    MessageColumns json;
    MessageColumns fields;
    for (size_t position = 0; position < header.columns(); ++position)
    {
        const auto & column = header.getByPosition(position);
        row_bytes += getMinBytesOfValue(column.type);

        const auto source = tryGetMCAPColumn(column.name);
        if (!source && !column.name.starts_with(message_field_prefix))
            throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "Column '{}' is not presented in input data.", column.name);

        if (source && source != MCAPColumn::Message)
        {
            columns.push_back({*source, position, nullptr});
            continue;
        }
        MCAPMessageColumn message_column{source ? String() : column.name.substr(message_field_prefix.size()), column.name, column.type, {}};
        if (const auto it = json_paths.find(column.name); message_column.isJSON() && it != json_paths.end())
            message_column.json_paths = it->second;
        auto & decoded = message_column.isJSON() ? json : fields;
        decoded.columns.push_back(std::move(message_column));
        decoded.positions.push_back(position);
    }

    for (auto * decoded : {&json, &fields})
        if (!decoded->columns.empty())
            message_columns.push_back(std::move(*decoded));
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
    VectorWithMemoryTracking<UInt32> positions(channels.size());
    iota(positions.data(), positions.size(), UInt32(0));
    for (auto & column : columns)
        if (isMCAPChannelColumn(column.source))
            column.channel_values = createMCAPChannelColumn(column.source, channels, positions);
}

size_t MCAPBlockBuilder::getBlockSize(std::span<const MCAPMessage> messages) const
{
    const size_t max_rows = std::min<size_t>(messages.size(), format_settings.mcap.max_block_size);
    UInt64 bytes = 0;
    for (size_t i = 0; i < max_rows; ++i)
    {
        bytes += row_bytes + messages[i].data.size();
        if (bytes >= format_settings.mcap.prefer_block_bytes)
            return i + 1;
    }
    return max_rows;
}

Chunk MCAPBlockBuilder::build(std::span<const MCAPMessage> & messages, Decoders & decoders) const
{
    const size_t num_rows = getBlockSize(messages);
    const auto block_messages = messages.first(num_rows);
    messages = messages.subspan(num_rows);

    Columns res(header.columns());
    makeColumns(block_messages, res);
    decoders.resize(message_columns.size());
    for (size_t i = 0; i < message_columns.size(); ++i)
    {
        Columns decoded = decode(block_messages, message_columns[i].columns, decoders[i]);
        for (size_t j = 0; j < decoded.size(); ++j)
            res[message_columns[i].positions[j]] = std::move(decoded[j]);
    }
    return Chunk(std::move(res), num_rows);
}

ColumnPtr MCAPBlockBuilder::castTo(size_t position, const ColumnPtr & values, const DataTypePtr & values_type) const
{
    const auto & column = header.getByPosition(position);
    ColumnWithTypeAndName res(values, values_type, column.name);
    castColumnToRequestedType(res, column.type, getMCAPCastSettings(format_settings));
    return res.column->convertToFullColumnIfConst();
}

void MCAPBlockBuilder::makeColumns(std::span<const MCAPMessage> messages, Columns & res) const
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
        res[column.position] = castTo(column.position, values, getMCAPColumn(column.source).type);
    }
}

Columns MCAPBlockBuilder::decode(
    std::span<const MCAPMessage> messages, const MCAPMessageColumns & decoded_columns, ChannelDecoders & decoders) const
{
    if (decoders.size() < channels.size())
        decoders.resize(channels.size());

    /// Each channel is decoded on its own, then the rows are put back in the order of the messages.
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
                decoder = std::make_unique<MCAPMessageDecoder>(channel, schema, decoded_columns, format_settings);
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
