#include <Processors/Formats/Impl/MCAPBlockBuilder.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnNullable.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnsCommon.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Columns/FilterDescription.h>
#include <Common/Exception.h>
#include <Common/assert_cast.h>
#include <Common/iota.h>
#include <Common/typeid_cast.h>
#include <Core/Block.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <Formats/FormatFilterInfo.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Storages/SelectQueryInfo.h>

#include <algorithm>
#include <ranges>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int LOGICAL_ERROR;
    extern const int THERE_IS_NO_COLUMN;
}

namespace
{

/// A byte of an array of small numbers in CDR gives up to 4 bytes of JSON.
constexpr size_t json_bytes_ratio = 4;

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

ColumnPtr createSequenceColumn(std::span<const MCAPMessage> messages)
{
    auto res = ColumnUInt32::create(messages.size());
    auto & values = res->getData();
    for (size_t i = 0; i < messages.size(); ++i)
        values[i] = messages[i].sequence;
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

ColumnPtr createChannelIndexes(std::span<const MCAPMessage> messages)
{
    auto res = ColumnUInt32::create(messages.size());
    auto & values = res->getData();
    for (size_t i = 0; i < messages.size(); ++i)
        values[i] = messages[i].channel;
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
    const Block & header_, const MCAPChannels & channels_, const FormatSettings & format_settings_, const FormatFilterInfo * filter_info)
    : header(header_)
    , channels(channels_)
    , format_settings(format_settings_)
{
    NameSet made_columns;
    if (filter_info && filter_info->row_level_filter)
    {
        const auto & filter = *filter_info->row_level_filter;
        addActions(filter.actions, filter.column_name, *filter_info, made_columns);
    }
    if (filter_info && filter_info->prewhere_info)
    {
        const auto & prewhere = *filter_info->prewhere_info;
        addActions(prewhere.prewhere_actions, prewhere.need_filter ? prewhere.prewhere_column_name : String(), *filter_info, made_columns);
    }
    addStep(header.getNamesAndTypesList(), made_columns);

    NameSet needed = header.getNamesAndTypesList().getNameSet();
    for (auto & step : std::views::reverse(steps))
    {
        step.needed_later = needed;
        if (step.actions)
            for (const auto & name : step.actions->getRequiredColumns())
                needed.insert(name);
    }
}

MCAPBlockBuilder::~MCAPBlockBuilder() = default;

void MCAPBlockBuilder::addStep(const NamesAndTypesList & inputs, NameSet & made_columns)
{
    static constexpr std::string_view message_field_prefix = "message.";

    auto & step = steps.emplace_back();
    for (const auto & input : inputs)
    {
        if (!made_columns.insert(input.name).second)
            continue;

        row_bytes += getMinBytesOfValue(input.type);
        Column column;
        column.name = input.name;
        column.type = input.type;
        if (const auto source = tryGetMCAPColumn(input.name))
            column.source = *source;
        else if (input.name.starts_with(message_field_prefix))
        {
            column.source = MCAPColumn::Message;
            column.path = input.name.substr(message_field_prefix.size());
        }
        else
            throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "Column '{}' is not presented in input data.", input.name);

        if (column.source == MCAPColumn::Message && (!column.path.empty() || isTuple(removeNullable(column.type))))
        {
            step.typed_message_columns.push_back({column.path, column.name, column.type});
            message_bytes_ratio += 1;
            continue;
        }

        if (column.source == MCAPColumn::Message || column.source == MCAPColumn::MessageOmittedPaths)
            message_bytes_ratio += json_bytes_ratio;
        else if (column.source == MCAPColumn::Data)
            message_bytes_ratio += 1;
        step.columns.push_back(std::move(column));
    }
}

void MCAPBlockBuilder::addActions(
    const ActionsDAG & dag, const String & filter_column_name, const FormatFilterInfo & filter_info, NameSet & made_columns)
{
    const auto context = filter_info.context.lock();
    if (!context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Context has expired");

    auto actions = std::make_shared<const ExpressionActions>(dag.clone(), ExpressionActionsSettings(context));
    addStep(actions->getRequiredColumnsWithTypes(), made_columns);
    for (const auto * output : actions->getActionsDAG().getOutputs())
        made_columns.insert(output->result_name);

    steps.back().actions = std::move(actions);
    steps.back().filter_column_name = filter_column_name;
}

bool MCAPBlockBuilder::needsOnlyChannelAndLogTime() const
{
    return std::ranges::all_of(steps, [](const Step & step)
    {
        return step.typed_message_columns.empty() && std::ranges::all_of(step.columns, [](const Column & column)
        {
            return column.source == MCAPColumn::LogTime || isMCAPChannelColumn(column.source);
        });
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
    for (auto & step : steps)
    {
        for (auto & column : step.columns)
        {
            if (!isMCAPChannelColumn(column.source))
                continue;

            column.channel_values = createMCAPChannelColumn(column.source, channels, positions);
            if (isCopiedToEveryRow(column.type))
                for (size_t i = 0; i < channels.size(); ++i)
                    channel_bytes[i] += column.channel_values->byteSizeAt(i);
        }
    }
}

size_t MCAPBlockBuilder::getBlockSize(std::span<const MCAPMessage> messages) const
{
    const size_t max_rows = std::min<size_t>(messages.size(), format_settings.mcap.max_block_size);
    const size_t max_bytes = format_settings.mcap.prefer_block_bytes;
    if (max_bytes == 0)
        return max_rows;

    UInt64 bytes = 0;
    for (size_t i = 0; i < max_rows; ++i)
    {
        bytes += row_bytes + messages[i].data.size() * message_bytes_ratio + channel_bytes[messages[i].channel];
        if (bytes >= max_bytes)
            return i + 1;
    }
    return max_rows;
}

MCAPBlock MCAPBlockBuilder::build(std::span<const MCAPMessage> & messages, Decoders & decoders) const
{
    MCAPBlock block;
    block.num_messages = getBlockSize(messages);
    block.chunk = buildChunk(messages.first(block.num_messages), decoders);
    messages = messages.subspan(block.num_messages);
    return block;
}

Chunk MCAPBlockBuilder::buildChunk(std::span<const MCAPMessage> messages, Decoders & decoders) const
{
    NamedColumns columns;
    for (size_t step_index = 0; step_index < steps.size(); ++step_index)
    {
        const Step & step = steps[step_index];
        makeColumns(step_index, messages, decoders, columns);
        if (!step.actions)
            break;

        Block block;
        for (const auto & input : step.actions->getRequiredColumnsWithTypes())
            block.insert({columns.at(input.name), input.type, input.name});
        size_t num_rows = messages.size();
        step.actions->execute(block, num_rows);

        size_t num_passed = num_rows;
        ColumnPtr mask;
        if (!step.filter_column_name.empty())
        {
            mask = FilterDescription::preprocessFilterColumn(block.getByName(step.filter_column_name).column);
            num_passed = countBytesInFilter(assert_cast<const ColumnUInt8 &>(*mask).getData());
            if (num_passed == 0)
                return {};
        }

        for (const auto & column : block)
            columns[column.name] = column.column;
        std::erase_if(columns, [&](const auto & column) { return !step.needed_later.contains(column.first); });
        if (num_passed == num_rows)
            continue;

        const auto & filter = assert_cast<const ColumnUInt8 &>(*mask).getData();
        for (auto & [_, column] : columns)
            column = column->filter(filter, num_passed);

        /// After the first filter `messages` are `passed_messages` too, and each of them only moves to the start.
        auto & passed_messages = decoders.passed_messages;
        passed_messages.resize(std::max(passed_messages.size(), num_passed));
        for (size_t i = 0, position = 0; i < num_rows; ++i)
            if (filter[i])
                passed_messages[position++] = messages[i];
        messages = {passed_messages.data(), num_passed};
    }

    Columns res;
    res.reserve(header.columns());
    for (const auto & column : header)
        res.push_back(columns.at(column.name)->convertToFullColumnIfConst());
    return Chunk(std::move(res), messages.size());
}

void MCAPBlockBuilder::castTo(const Column & column, const ColumnPtr & values, const DataTypePtr & type, NamedColumns & columns) const
{
    ColumnWithTypeAndName res(values, type, column.name);
    castColumnToRequestedType(res, column.type, getMCAPCastSettings(format_settings));
    columns[column.name] = std::move(res.column);
}

void MCAPBlockBuilder::makeColumns(
    size_t step_index, std::span<const MCAPMessage> messages, Decoders & decoders, NamedColumns & columns) const
{
    const Step & step = steps[step_index];
    ColumnPtr channel_indexes;
    bool needs_json = false;
    for (const auto & column : step.columns)
    {
        const DataTypePtr & type = getMCAPColumn(column.source).type;
        switch (column.source)
        {
            case MCAPColumn::LogTime:
                castTo(column, createTimeColumn(messages, &MCAPMessage::log_time), type, columns);
                break;
            case MCAPColumn::PublishTime:
                castTo(column, createTimeColumn(messages, &MCAPMessage::publish_time), type, columns);
                break;
            case MCAPColumn::Sequence:
                castTo(column, createSequenceColumn(messages), type, columns);
                break;
            case MCAPColumn::Data:
                castTo(column, createDataColumn(messages), type, columns);
                break;
            case MCAPColumn::Message:
            case MCAPColumn::MessageOmittedPaths:
                needs_json = true;
                break;
            default:
                if (!channel_indexes)
                    channel_indexes = createChannelIndexes(messages);
                castTo(column, column.channel_values->index(*channel_indexes, 0), type, columns);
                break;
        }
    }

    if (needs_json)
        decodeAsJSON(step, messages, decoders, columns);
    if (!step.typed_message_columns.empty())
        decodeAsColumns(step_index, messages, decoders, columns);
}

void MCAPBlockBuilder::decodeAsJSON(
    const Step & step, std::span<const MCAPMessage> messages, Decoders & decoders, NamedColumns & columns) const
{
    if (decoders.json.size() < channels.size())
        decoders.json.resize(channels.size());

    const bool needs_omitted_paths = std::ranges::contains(step.columns, MCAPColumn::MessageOmittedPaths, &Column::source);
    auto omitted_paths = ColumnArray::create(ColumnString::create());
    auto & omitted_path = assert_cast<ColumnString &>(omitted_paths->getData());
    MCAPOmittedPaths omitted;

    auto text = ColumnString::create();
    auto & text_offsets = text->getOffsets();
    text_offsets.reserve(messages.size());
    auto null_map = ColumnUInt8::create(messages.size(), static_cast<UInt8>(0));
    bool has_nulls = false;
    {
        WriteBufferFromVector<ColumnString::Chars> out(text->getChars());
        for (size_t i = 0; i < messages.size(); ++i)
        {
            const auto & message = messages[i];
            const auto & channel = channels.getChannel(message.channel);
            const auto & schema = channels.getSchema(message.channel);
            omitted.clear();
            const bool is_decoded = decodeWithContext(channel, schema, [&]
            {
                auto & decoder = decoders.json[message.channel];
                if (!decoder)
                    decoder = createMCAPMessageDecoder(channel, schema, format_settings.mcap.max_array_size_in_message);
                return *decoder && (*decoder)->decode(message.data, out, needs_omitted_paths ? &omitted : nullptr);
            });

            /// It is the value for the types that have no NULL.
            if (!is_decoded)
                writeCString("{}", out);
            null_map->getData()[i] = !is_decoded;
            has_nulls |= !is_decoded;
            text_offsets.push_back(out.count());

            if (needs_omitted_paths)
            {
                for (const auto & path : omitted.get())
                    omitted_path.insertData(path.data(), path.size());
                omitted_paths->getOffsets().push_back(omitted_path.size());
            }
        }
        out.finalize();
    }

    static const DataTypePtr text_type = make_intrusive<DataTypeString>();
    static const DataTypePtr nullable_text_type = make_intrusive<DataTypeNullable>(text_type);

    const ColumnPtr text_column = std::move(text);
    const ColumnPtr null_map_column = std::move(null_map);
    for (const auto & column : step.columns)
    {
        if (column.source == MCAPColumn::MessageOmittedPaths)
            castTo(column, omitted_paths->getPtr(), getMCAPColumn(column.source).type, columns);
        else if (column.source == MCAPColumn::Message && has_nulls && isNullableOrLowCardinalityNullable(column.type))
            castTo(column, ColumnNullable::create(text_column, null_map_column), nullable_text_type, columns);
        else if (column.source == MCAPColumn::Message)
            castTo(column, text_column, text_type, columns);
    }
}

void MCAPBlockBuilder::decodeAsColumns(
    size_t step_index, std::span<const MCAPMessage> messages, Decoders & decoders, NamedColumns & columns) const
{
    const auto & typed_columns = steps[step_index].typed_message_columns;
    if (decoders.typed.size() < steps.size())
        decoders.typed.resize(steps.size());
    auto & step_decoders = decoders.typed[step_index];
    if (step_decoders.size() < channels.size())
        step_decoders.resize(channels.size());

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
            auto & decoder = step_decoders[message.channel];
            if (!decoder)
                decoder = createMCAPTypedMessageDecoder(channel, schema, typed_columns, format_settings);
            if (!decoder)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Messages in the encoding '{}' with a schema in the encoding '{}' cannot be read into columns. "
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
            channels.getChannel(channel), channels.getSchema(channel), [&] { return step_decoders[channel]->takeColumns(); });
        if (block_channels.size() == 1)
        {
            for (size_t i = 0; i < typed_columns.size(); ++i)
                columns[typed_columns[i].name] = std::move(channel_columns[i]);
            return;
        }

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
    for (size_t i = 0; i < typed_columns.size(); ++i)
        columns[typed_columns[i].name] = merged[i]->index(*positions, 0);
}

}
