#include <Processors/Formats/Impl/MCAPBlockInputFormat.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnMap.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsDateTime.h>
#include <Columns/ColumnsNumber.h>
#include <Common/assert_cast.h>
#include <Common/typeid_cast.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Common/ProfileEvents.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/castColumnToRequestedType.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/WriteBufferFromVector.h>
#include <IO/WriteHelpers.h>
#include <IO/WithFileSize.h>
#include <Processors/Formats/IRowInputFormat.h>
#include <Processors/Formats/Impl/MCAPSummary.h>
#include <Storages/MergeTree/KeyCondition.h>

#include <algorithm>
#include <array>
#include <limits>

namespace ProfileEvents
{
    extern const Event MCAPPrunedChunks;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int THERE_IS_NO_COLUMN;
}

namespace
{

enum MCAPColumn : size_t
{
    COL_TOPIC,
    COL_LOG_TIME,
    COL_PUBLISH_TIME,
    COL_SEQUENCE,
    COL_DATA,
    COL_MESSAGE,
    COL_MESSAGE_OMITTED_PATHS,
    COL_MESSAGE_ENCODING,
    COL_SCHEMA_NAME,
    COL_SCHEMA_ENCODING,
    COL_SCHEMA_DATA,
    COL_CHANNEL_ID,
    COL_SCHEMA_ID,
    COL_CHANNEL_METADATA,

    COL_COUNT,
};

const NamesAndTypes & getMCAPColumns()
{
    static const NamesAndTypes columns = []
    {
        const DataTypePtr string = make_intrusive<DataTypeString>();
        const DataTypePtr low_cardinality_string = make_intrusive<DataTypeLowCardinality>(string);
        const DataTypePtr time = make_intrusive<DataTypeDateTime64>(9);
        const DataTypePtr id = make_intrusive<DataTypeUInt16>();

        NamesAndTypes res(COL_COUNT);
        res[COL_TOPIC] = {"topic", low_cardinality_string};
        res[COL_LOG_TIME] = {"log_time", time};
        res[COL_PUBLISH_TIME] = {"publish_time", time};
        res[COL_SEQUENCE] = {"sequence", make_intrusive<DataTypeUInt32>()};
        res[COL_DATA] = {"data", string};
        /// The format writes a JSON object as text, and a column of the JSON type is made from it.
        res[COL_MESSAGE] = {"message", string};
        res[COL_MESSAGE_OMITTED_PATHS] = {"message_omitted_paths", make_intrusive<DataTypeArray>(string)};
        res[COL_MESSAGE_ENCODING] = {"message_encoding", low_cardinality_string};
        res[COL_SCHEMA_NAME] = {"schema_name", low_cardinality_string};
        res[COL_SCHEMA_ENCODING] = {"schema_encoding", low_cardinality_string};
        res[COL_SCHEMA_DATA] = {"schema_data", low_cardinality_string};
        res[COL_CHANNEL_ID] = {"channel_id", id};
        res[COL_SCHEMA_ID] = {"schema_id", id};
        res[COL_CHANNEL_METADATA] = {"channel_metadata", make_intrusive<DataTypeMap>(low_cardinality_string, low_cardinality_string)};
        return res;
    }();
    return columns;
}

size_t getMCAPColumnIndex(const String & name)
{
    const auto & columns = getMCAPColumns();
    const auto it = std::ranges::find(columns, name, &NameAndTypePair::name);
    if (it == columns.end())
        throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "Column '{}' is not presented in input data.", name);
    return it - columns.begin();
}

/// What a column is a property of.
enum class Source : UInt8
{
    Message,
    Channel,
    Schema,
};

Source getSource(size_t column)
{
    switch (column)
    {
        case COL_LOG_TIME:
        case COL_PUBLISH_TIME:
        case COL_SEQUENCE:
        case COL_DATA:
        case COL_MESSAGE:
        case COL_MESSAGE_OMITTED_PATHS:
            return Source::Message;
        case COL_SCHEMA_NAME:
        case COL_SCHEMA_ENCODING:
        case COL_SCHEMA_DATA:
        case COL_SCHEMA_ID:
            return Source::Schema;
        default:
            return Source::Channel;
    }
}

void insertValue(IColumn & to, size_t column, const MCAPChannel & channel)
{
    switch (column)
    {
        case COL_TOPIC:
            to.insertData(channel.topic.data(), channel.topic.size());
            break;
        case COL_MESSAGE_ENCODING:
            to.insertData(channel.message_encoding.data(), channel.message_encoding.size());
            break;
        case COL_CHANNEL_ID:
            assert_cast<ColumnUInt16 &>(to).insertValue(channel.id);
            break;
        case COL_CHANNEL_METADATA:
        {
            auto & map = assert_cast<ColumnMap &>(to);
            auto & keys = map.getNestedData().getColumn(0);
            auto & values = map.getNestedData().getColumn(1);
            for (const auto & [key, value] : channel.metadata)
            {
                keys.insertData(key.data(), key.size());
                values.insertData(value.data(), value.size());
            }
            map.getNestedColumn().getOffsets().push_back(keys.size());
            break;
        }
        default:
            chassert(false);
    }
}

void insertValue(IColumn & to, size_t column, const MCAPSchema & schema)
{
    switch (column)
    {
        case COL_SCHEMA_NAME:
            to.insertData(schema.name.data(), schema.name.size());
            break;
        case COL_SCHEMA_ENCODING:
            to.insertData(schema.encoding.data(), schema.encoding.size());
            break;
        case COL_SCHEMA_DATA:
            to.insertData(schema.data.data(), schema.data.size());
            break;
        case COL_SCHEMA_ID:
            assert_cast<ColumnUInt16 &>(to).insertValue(schema.id);
            break;
        default:
            chassert(false);
    }
}

/// A column of this type has the value of a channel in every row. A LowCardinality column has only its position.
bool isCopiedToEveryRow(const DataTypePtr & type)
{
    if (type->lowCardinality())
        return false;
    if (const auto * map = typeid_cast<const DataTypeMap *>(type.get()))
        return isCopiedToEveryRow(map->getKeyType()) || isCopiedToEveryRow(map->getValueType());
    return true;
}

constexpr UInt32 not_in_block = std::numeric_limits<UInt32>::max();

/// A Message Index record has the id of a channel and the size of its entries. An entry has a time and an offset.
constexpr UInt64 message_index_record_size = mcap_record_header_size + sizeof(UInt16) + sizeof(UInt32);
constexpr UInt64 message_index_entry_size = 2 * sizeof(UInt64);

}

MCAPBlockInputFormat::MCAPBlockInputFormat(
    ReadBuffer & in_,
    SharedHeader header_,
    const FormatSettings & format_settings_,
    bool is_remote_fs_,
    FormatFilterInfoPtr format_filter_info_)
    : IInputFormat(std::move(header_), &in_)
    , format_settings(format_settings_)
    , is_remote_fs(is_remote_fs_)
    , format_filter_info(std::move(format_filter_info_))
{
    for (const auto & name : getPort().getHeader().getNames())
        column_indexes.push_back(getMCAPColumnIndex(name));
}

void MCAPBlockInputFormat::decodeMessage(const MCAPMessage & message, WriteBuffer & out, MCAPOmittedPaths * omitted)
{
    if (omitted)
        omitted->clear();

    const auto & channels = reader->getChannels();
    if (decoders.size() < channels.size())
        decoders.resize(channels.size());

    const auto & channel = channels[message.channel_index];
    const auto & schema = reader->getSchemas()[reader->getSchemaIndex(channel)];
    try
    {
        auto & decoder = decoders[message.channel_index];
        if (!decoder)
            decoder = createMCAPMessageDecoder(channel, schema, format_settings.mcap.max_array_size_in_message);

        /// The messages of an encoding that is not supported are empty objects.
        if (*decoder)
            (*decoder)->decode(message.data, out, omitted);
        else
            writeCString("{}", out);
    }
    catch (Exception & e)
    {
        e.addMessage("While decoding a message of the topic '{}' with the schema '{}'", channel.topic, schema.name);
        throw;
    }
}

Hyperrectangle MCAPBlockInputFormat::getRanges(const MCAPChannel & channel, const MCAPSchema & schema) const
{
    Hyperrectangle ranges(key_types.size(), Range::createWholeUniverse());
    auto set = [&](size_t column, Field value)
    {
        if (key_columns[column])
            ranges[*key_columns[column]] = Range(FieldRef(std::move(value)));
    };

    set(COL_TOPIC, String(channel.topic));
    set(COL_MESSAGE_ENCODING, String(channel.message_encoding));
    set(COL_CHANNEL_ID, channel.id);
    set(COL_SCHEMA_NAME, String(schema.name));
    set(COL_SCHEMA_ENCODING, String(schema.encoding));
    set(COL_SCHEMA_DATA, String(schema.data));
    set(COL_SCHEMA_ID, schema.id);
    return ranges;
}

bool MCAPBlockInputFormat::canHaveRows(const Hyperrectangle & ranges) const
{
    return key_condition->checkInHyperrectangle(ranges, key_types).can_be_true;
}

/// Whether the summary section has the index of every chunk, and the channel with its schema of every message.
static bool hasAllChunksAndChannels(const MCAPSummary & summary)
{
    const auto & statistics = summary.statistics;
    if (!statistics || statistics->chunk_count != summary.chunks.size())
        return false;

    UnorderedSetWithMemoryTracking<UInt16> schema_ids;
    for (const auto & schema : summary.schemas)
        schema_ids.insert(schema.id);

    UnorderedSetWithMemoryTracking<UInt16> channel_ids;
    for (const auto & channel : summary.channels)
        if (channel.schema_id == 0 || schema_ids.contains(channel.schema_id))
            channel_ids.insert(channel.id);

    /// Without the number of messages of each channel it is not known which channels have messages, so all of them are needed.
    /// With it, the statistics of some writers count only the channels that have messages, and the summary section has more.
    if (statistics->channel_message_counts.empty()
        && (statistics->channel_count != channel_ids.size() || statistics->schema_count != schema_ids.size()))
        return false;

    for (const auto & [channel_id, num_messages] : statistics->channel_message_counts)
        if (num_messages != 0 && !channel_ids.contains(channel_id))
            return false;

    for (const auto & chunk : summary.chunks)
        for (const UInt16 channel_id : chunk.channel_ids)
            if (!channel_ids.contains(channel_id))
                return false;

    return true;
}

bool MCAPBlockInputFormat::planRanges(
    const MCAPSummary & summary, bool can_use_message_index, MCAPRanges & skipped, MCAPRanges & message_indexes) const
{
    /// The ranges of the channels that can have rows at some time. The other channels of the summary have a null.
    UnorderedMapWithMemoryTracking<UInt16, std::optional<Hyperrectangle>> channels;
    if (key_condition)
    {
        UnorderedMapWithMemoryTracking<UInt16, const MCAPSchema *> schemas;
        for (const auto & schema : summary.schemas)
            schemas.emplace(schema.id, &schema);

        static const MCAPSchema no_schema;
        for (const auto & channel : summary.channels)
        {
            /// Such a channel has no messages, see `hasAllChunksAndChannels`.
            const auto schema = schemas.find(channel.schema_id);
            if (channel.schema_id != 0 && schema == schemas.end())
                continue;

            Hyperrectangle ranges = getRanges(channel, channel.schema_id ? *schema->second : no_schema);
            const bool can_have_rows = canHaveRows(ranges);
            channels.emplace(channel.id, can_have_rows ? std::optional(std::move(ranges)) : std::nullopt);
        }
    }

    VectorWithMemoryTracking<const MCAPChunkIndex *> chunks;
    for (const auto & chunk : summary.chunks)
        chunks.push_back(&chunk);
    std::ranges::sort(chunks, {}, &MCAPChunkIndex::offset);

    const auto time_column = key_condition ? key_columns[COL_LOG_TIME] : std::nullopt;
    Hyperrectangle any_channel(key_types.size(), Range::createWholeUniverse());

    VectorWithMemoryTracking<UInt8> can_have_rows(chunks.size(), 1);
    size_t pruned = 0;
    bool use_message_index = can_use_message_index;
    UInt64 num_index_entries = 0;
    UInt64 index_bytes = 0;
    UInt64 chunk_bytes = 0;

    UInt64 position = mcap_magic.size();
    for (size_t i = 0; i < chunks.size(); ++i)
    {
        const auto * chunk = chunks[i];
        if (chunk->offset < position || chunk->offset > summary.data_end || chunk->length > summary.data_end - chunk->offset
            || chunk->message_index_length > summary.data_end - chunk->offset - chunk->length)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP file: its index of chunks has a chunk of {} bytes at {} with {} bytes of message indexes, "
                "which is not between {} and {}. The settings `input_format_mcap_filter_push_down` and "
                "`input_format_mcap_use_message_index` disable the use of the index",
                chunk->length, chunk->offset, chunk->message_index_length, position, summary.data_end);
        position = chunk->offset + chunk->length + chunk->message_index_length;

        if (key_condition)
        {
            const Range time(
                FieldRef(DecimalField<DateTime64>(mcapTimeToDateTime64(chunk->message_start_time), 9)), true,
                FieldRef(DecimalField<DateTime64>(mcapTimeToDateTime64(chunk->message_end_time), 9)), true);

            can_have_rows[i] = false;
            if (chunk->channel_ids.empty())
            {
                /// The writer did not say which channels the chunk has.
                if (time_column)
                    any_channel[*time_column] = time;
                can_have_rows[i] = canHaveRows(any_channel);
            }
            for (const UInt16 channel_id : chunk->channel_ids)
            {
                const auto channel = channels.find(channel_id);
                if (channel == channels.end())
                {
                    can_have_rows[i] = true;
                    break;
                }
                if (!channel->second)
                    continue;

                if (time_column)
                    (*channel->second)[*time_column] = time;
                if (canHaveRows(*channel->second))
                {
                    can_have_rows[i] = true;
                    break;
                }
            }
            pruned += !can_have_rows[i];
        }

        /// The number of entries is known only if there is a record for each listed channel and nothing else.
        const UInt64 records_size = message_index_record_size * chunk->channel_ids.size();
        if (chunk->channel_ids.empty() || chunk->message_index_length < records_size
            || (chunk->message_index_length - records_size) % message_index_entry_size != 0)
            use_message_index = false;
        else
            num_index_entries += (chunk->message_index_length - records_size) / message_index_entry_size;

        if (can_have_rows[i])
        {
            index_bytes += chunk->message_index_length;
            chunk_bytes += chunk->length;
        }
    }

    /// The message indexes are read only if they have all the messages of the file and are smaller than the chunks.
    use_message_index = use_message_index && num_index_entries == summary.statistics->message_count && index_bytes < chunk_bytes;
    if (pruned == 0 && !use_message_index)
        return false;

    auto skip = [&](UInt64 begin, UInt64 end)
    {
        if (begin == end)
            return;
        if (!skipped.empty() && skipped.back().second == begin)
            skipped.back().second = end;
        else
            skipped.emplace_back(begin, end);
    };

    for (size_t i = 0; i < chunks.size(); ++i)
    {
        const UInt64 chunk_end = chunks[i]->offset + chunks[i]->length;
        const UInt64 index_end = chunk_end + chunks[i]->message_index_length;
        if (!can_have_rows[i])
        {
            skip(chunks[i]->offset, index_end);
        }
        else if (use_message_index)
        {
            skip(chunks[i]->offset, chunk_end);
            message_indexes.emplace_back(chunk_end, index_end);
        }
        else
        {
            skip(chunk_end, index_end);
        }
    }

    ProfileEvents::increment(ProfileEvents::MCAPPrunedChunks, pruned);
    return true;
}

void MCAPBlockInputFormat::initKeyCondition()
{
    if (!format_settings.mcap.filter_push_down || !format_filter_info)
        return;

    const auto & header = getPort().getHeader();
    format_filter_info->initKeyConditionOnce(header);
    const auto & condition = format_filter_info->key_condition;
    if (!condition || condition->alwaysUnknownOrTrue())
        return;

    key_types.resize(condition->getNumKeyColumns());
    key_columns.assign(COL_COUNT, std::nullopt);
    for (const auto & [name, key_column] : condition->getKeyColumns())
    {
        if (const auto * column = header.findByName(name))
        {
            key_types[key_column] = column->type;
            const size_t mcap_column = column_indexes[header.getPositionByName(name)];
            /// The condition gets the values in the MCAP type of the column.
            if (removeLowCardinality(column->type)->equals(*removeLowCardinality(getMCAPColumns()[mcap_column].type)))
                key_columns[mcap_column] = key_column;
        }
        else if (const auto * additional_column = format_filter_info->additional_columns.findByName(name))
            key_types[key_column] = additional_column->type;
        else
            return;
    }
    /// The condition is on other columns, such as the virtual columns of the file.
    if (std::ranges::none_of(key_columns, [](const auto & key_column) { return key_column.has_value(); }))
        return;
    key_condition = condition;
}

void MCAPBlockInputFormat::open()
{
    reader.emplace(*in, format_settings.mcap.verify_checksums, format_settings.mcap.allow_truncated_file);
    if (need_only_count)
    {
        size_t file_size = 0;
        if (auto * seekable = tryGetSeekableMCAPInput(*in, format_settings, file_size))
        {
            const MCAPSummary summary
                = readMCAPSummary(*seekable, file_size, /* with_chunk_indexes = */ false, format_settings.mcap.allow_truncated_file);
            if (summary.statistics)
                rows_to_count = summary.statistics->message_count;
            else
                seekable->seek(0, SEEK_SET);
        }
        return;
    }

    initKeyCondition();

    /// A message index has only the time and the channel of a message.
    /// On a remote storage it is one request per chunk, which is slower than the read of the chunks.
    const bool can_use_message_index = format_settings.mcap.use_message_index && !is_remote_fs && !column_indexes.empty()
        && std::ranges::all_of(column_indexes, [](size_t column) { return column == COL_LOG_TIME || getSource(column) != Source::Message; });
    if (!key_condition && !can_use_message_index)
        return;

    size_t file_size = 0;
    auto * seekable = tryGetSeekableMCAPInput(*in, format_settings, file_size);
    if (!seekable)
        return;

    const MCAPSummary summary
        = readMCAPSummary(*seekable, file_size, /* with_chunk_indexes = */ true, format_settings.mcap.allow_truncated_file);
    seekable->seek(0, SEEK_SET);

    if (!hasAllChunksAndChannels(summary))
        return;

    MCAPRanges skipped;
    MCAPRanges message_indexes;
    if (!planRanges(summary, can_use_message_index, skipped, message_indexes))
        return;

    reader->skipRanges(*seekable, summary, std::move(skipped), std::move(message_indexes));
    seekable_in = seekable;
}

Chunk MCAPBlockInputFormat::read()
{
    if (!reader)
        open();

    if (rows_to_count)
    {
        const UInt64 num_rows = std::exchange(*rows_to_count, 0);
        return num_rows ? getChunkForCount(num_rows) : Chunk{};
    }

    const auto & header = getPort().getHeader();
    const auto & channels = reader->getChannels();
    const auto & schemas = reader->getSchemas();

    std::array<bool, COL_COUNT> need{};
    bool need_channel = false;
    if (!need_only_count)
    {
        for (size_t column : column_indexes)
        {
            need[column] = true;
            need_channel |= getSource(column) != Source::Message;
        }
    }

    auto log_time = ColumnDateTime64::create(0, 9);
    auto publish_time = ColumnDateTime64::create(0, 9);
    auto sequence = ColumnUInt32::create();
    auto data = ColumnString::create();
    /// Blocks of one file have about the same size, and to grow a column of large messages is to copy them again.
    data->getChars().reserve(data_bytes_of_previous_block);

    /// The paths are known only after a message is decoded.
    const bool need_decoded = need[COL_MESSAGE] || need[COL_MESSAGE_OMITTED_PATHS];
    auto decoded = ColumnString::create();
    std::optional<WriteBufferFromVector<ColumnString::Chars>> decoded_out;
    if (need_decoded)
        decoded_out.emplace(decoded->getChars());

    auto omitted_paths = ColumnArray::create(ColumnString::create());
    auto & omitted_path = assert_cast<ColumnString &>(omitted_paths->getData());
    MCAPOmittedPaths omitted;

    /// The values of the channels and schemas that the block uses are stored once, and a row has the position of its channel.
    MutableColumns values(column_indexes.size());
    if (need_channel)
        for (size_t i = 0; i < column_indexes.size(); ++i)
            if (getSource(column_indexes[i]) != Source::Message)
                values[i] = getMCAPColumns()[column_indexes[i]].type->createColumn();

    auto channel_of_row = ColumnUInt16::create();
    auto schema_of_channel = ColumnUInt16::create();
    VectorWithMemoryTracking<size_t> block_channels;
    VectorWithMemoryTracking<size_t> block_schemas;
    /// The bytes that a row copies from its channel and from the schema of the channel.
    VectorWithMemoryTracking<size_t> channel_bytes;
    VectorWithMemoryTracking<size_t> schema_bytes;

    auto add_values = [&](Source source, const auto & record)
    {
        size_t bytes = 0;
        for (size_t i = 0; i < column_indexes.size(); ++i)
        {
            if (getSource(column_indexes[i]) != source)
                continue;
            insertValue(*values[i], column_indexes[i], record);
            if (isCopiedToEveryRow(header.getByPosition(i).type))
                bytes += values[i]->byteSizeAt(values[i]->size() - 1);
        }
        return bytes;
    };

    /// The skipped chunks count as read, so the position in the file is used with them.
    auto get_offset = [&] { return seekable_in ? static_cast<size_t>(seekable_in->getPosition()) : getDataOffsetMaybeCompressed(*in); };

    /// A message can be large, for example an image, so a block is also limited by its bytes.
    const size_t max_rows = format_settings.mcap.max_block_size;
    const size_t max_bytes = format_settings.mcap.prefer_block_bytes;
    const size_t offset_before = get_offset();
    size_t num_rows = 0;
    size_t num_bytes = 0;
    size_t num_skipped = 0;

    MCAPMessage message;
    while (num_rows < max_rows && (max_bytes == 0 || num_bytes < max_bytes) && reader->next(message))
    {
        if (key_condition)
        {
            if (channel_verdicts.size() < channels.size())
                channel_verdicts.resize(channels.size(), 0);

            UInt8 & verdict = channel_verdicts[message.channel_index];
            if (verdict == 0)
            {
                const auto & channel = channels[message.channel_index];
                verdict = canHaveRows(getRanges(channel, schemas[reader->getSchemaIndex(channel)])) ? 1 : 2;
            }
            if (verdict == 2)
            {
                /// The block gets no rows for a long time if the condition rejects most channels.
                if (++num_skipped % CANCELLATION_CHECK_PERIOD_ROWS == 0 && isCancelled())
                    break;
                continue;
            }
        }

        ++num_rows;

        if (need_channel)
        {
            if (channel_positions.size() < channels.size())
                channel_positions.resize(channels.size(), not_in_block);

            UInt32 & position = channel_positions[message.channel_index];
            if (position == not_in_block)
            {
                const auto & channel = channels[message.channel_index];
                if (schema_positions.size() < schemas.size())
                    schema_positions.resize(schemas.size(), not_in_block);

                const size_t schema_index = reader->getSchemaIndex(channel);
                UInt32 & schema_position = schema_positions[schema_index];
                if (schema_position == not_in_block)
                {
                    schema_bytes.push_back(add_values(Source::Schema, schemas[schema_index]));
                    schema_position = static_cast<UInt32>(block_schemas.size());
                    block_schemas.push_back(schema_index);
                }

                channel_bytes.push_back(add_values(Source::Channel, channel) + schema_bytes[schema_position]);
                schema_of_channel->insertValue(static_cast<UInt16>(schema_position));
                position = static_cast<UInt32>(block_channels.size());
                block_channels.push_back(message.channel_index);
            }

            channel_of_row->insertValue(static_cast<UInt16>(position));
            num_bytes += channel_bytes[position];
        }

        if (need[COL_LOG_TIME])
            log_time->insertValue(mcapTimeToDateTime64(message.log_time));
        if (need[COL_PUBLISH_TIME])
            publish_time->insertValue(mcapTimeToDateTime64(message.publish_time));
        if (need[COL_SEQUENCE])
            sequence->insertValue(message.sequence);
        if (need[COL_DATA])
        {
            data->insertData(message.data.data(), message.data.size());
            num_bytes += message.data.size();
        }
        if (need_decoded)
        {
            const size_t size_before = decoded_out->count();
            decodeMessage(message, *decoded_out, need[COL_MESSAGE_OMITTED_PATHS] ? &omitted : nullptr);
            decoded->getOffsets().push_back(decoded_out->count());
            num_bytes += decoded_out->count() - size_before;

            if (need[COL_MESSAGE_OMITTED_PATHS])
            {
                for (const auto & path : omitted.get())
                    omitted_path.insertData(path.data(), path.size());
                omitted_paths->getOffsets().push_back(omitted_path.size());
            }
        }
    }

    if (decoded_out)
        decoded_out->finalize();

    approx_bytes_read_for_chunk = get_offset() - offset_before;
    data_bytes_of_previous_block = data->getChars().size();

    for (size_t index : block_channels)
        channel_positions[index] = not_in_block;
    for (size_t index : block_schemas)
        schema_positions[index] = not_in_block;

    if (num_rows == 0)
        return {};

    if (need_only_count)
        return getChunkForCount(num_rows);

    std::array<ColumnPtr, COL_COUNT> message_columns;
    message_columns[COL_LOG_TIME] = std::move(log_time);
    message_columns[COL_PUBLISH_TIME] = std::move(publish_time);
    message_columns[COL_SEQUENCE] = std::move(sequence);
    message_columns[COL_DATA] = std::move(data);
    message_columns[COL_MESSAGE] = std::move(decoded);
    message_columns[COL_MESSAGE_OMITTED_PATHS] = std::move(omitted_paths);

    const RequestedTypeCastSettings cast_settings{
        .check_conversion_from_numbers_to_enum = format_settings.check_conversion_from_numbers_to_enum};
    ColumnPtr schema_of_row;

    Columns columns;
    columns.reserve(column_indexes.size());
    for (size_t i = 0; i < column_indexes.size(); ++i)
    {
        const size_t column_index = column_indexes[i];
        const Source source = getSource(column_index);
        const auto & requested = header.getByPosition(i);

        ColumnWithTypeAndName column(message_columns[column_index], getMCAPColumns()[column_index].type, requested.name);
        if (source != Source::Message)
            column.column = std::move(values[i]);
        castColumnToRequestedType(column, requested.type, cast_settings, i);

        if (source == Source::Channel)
        {
            column.column = column.column->index(*channel_of_row, 0);
        }
        else if (source == Source::Schema)
        {
            if (!schema_of_row)
                schema_of_row = schema_of_channel->index(*channel_of_row, 0);
            column.column = column.column->index(*schema_of_row, 0);
        }
        columns.push_back(std::move(column.column));
    }

    return Chunk(std::move(columns), num_rows);
}

MCAPSchemaReader::MCAPSchemaReader(ReadBuffer & in_)
    : ISchemaReader(in_)
{
}

NamesAndTypesList MCAPSchemaReader::readSchema()
{
    NamesAndTypes columns = getMCAPColumns();
    columns[COL_MESSAGE].type = DataTypeFactory::instance().get("JSON");
    return NamesAndTypesList(columns.begin(), columns.end());
}

void registerInputFormatMCAP(FormatFactory & factory);
void registerInputFormatMCAP(FormatFactory & factory)
{
    factory.registerRandomAccessInputFormat(
        "MCAP",
        [](ReadBuffer & buf,
           const Block & sample,
           const FormatSettings & settings,
           const ReadSettings &,
           bool is_remote_fs,
           FormatParserSharedResourcesPtr,
           FormatFilterInfoPtr format_filter_info) -> InputFormatPtr
        {
            return std::make_shared<MCAPBlockInputFormat>(
                buf, std::make_shared<const Block>(sample), settings, is_remote_fs, std::move(format_filter_info));
        });
    factory.markFormatSupportsSubsetOfColumns("MCAP");

    factory.setDocumentation("MCAP", Documentation{
        .description = R"DOCS_MD(
| Input | Output  | Alias |
|-------|---------|-------|
| ✔     | ✗       |       |

## Description {#description}

The `MCAP` format reads [MCAP](https://mcap.dev) files. MCAP is a container
file format for timestamped messages. It is used to record the data of robots,
for example by ROS 2 and by Foxglove.

A message of an MCAP file belongs to a *channel*: a stream of messages with a
name (the *topic*) and an encoding. A channel can have a *schema*, which
describes the structure of its messages. The format produces one row per
message, and every row also has the properties of the channel and of the
schema of its message.

The `message` column has the message decoded by the schema of its channel, as
a `JSON` object, see [Decoding of messages](#decoding-of-messages). The bytes
of a message are also returned in the `data` column as they are in the file.
The `message_encoding` column names their encoding, and the `schema_name`,
`schema_encoding` and `schema_data` columns hold the schema that describes
them.

The [MCAPMetadata](/reference/formats/MCAPMetadata) format reads the metadata
of a file, such as its channels and the time range of its messages, without
the messages.

<Note>
A file is read from its start to its end, so it can also be read from a stream.
Messages inside chunks and outside of chunks are read. A chunk can be
uncompressed or compressed with `zstd` or `lz4`. Attachments and metadata
records are skipped.
</Note>

<Note>
A file that ends before its Footer record, for example a recording that was
interrupted, is an error. With the setting
`input_format_mcap_allow_truncated_file` the format returns the messages
before the place where the file ends. The messages of a chunk that is not
whole are not returned.
</Note>

## Columns {#columns}

The `MCAP` format produces the following columns:

| Column | Type | Description |
|--------|------|-------------|
| `topic` | `LowCardinality(String)` | Topic of the channel of the message, for example `/camera/image` |
| `log_time` | `DateTime64(9)` | Time when the message was recorded |
| `publish_time` | `DateTime64(9)` | Time when the message was published. It is equal to `log_time` if the writer does not know it |
| `sequence` | `UInt32` | Sequence number of the message in its channel. `0` if the writer does not set it |
| `data` | `String` | Bytes of the message |
| `message` | `JSON` | The message decoded by the schema of its channel. An empty object if the format does not decode the encoding |
| `message_omitted_paths` | `Array(String)` | Paths of the arrays that `message` does not have because of their size, see [Decoding of messages](#decoding-of-messages) |
| `message_encoding` | `LowCardinality(String)` | Encoding of `data`, for example `json`, `protobuf`, `cdr` (ROS 2) or `ros1` |
| `schema_name` | `LowCardinality(String)` | Name of the schema of the channel, for example `sensor_msgs/msg/Image`. Empty if the channel has no schema |
| `schema_encoding` | `LowCardinality(String)` | Encoding of `schema_data`, for example `jsonschema`, `protobuf`, `ros2msg` or `ros1msg` |
| `schema_data` | `LowCardinality(String)` | The schema itself in `schema_encoding`, for example the text of a `.msg` file or a binary `FileDescriptorSet` of Protobuf |
| `channel_id` | `UInt16` | Identifier of the channel in the file |
| `schema_id` | `UInt16` | Identifier of the schema in the file. `0` if the channel has no schema |
| `channel_metadata` | `Map(LowCardinality(String), LowCardinality(String))` | Metadata of the channel that the writer added, for example the quality of service profiles of a ROS 2 topic |

An MCAP file stores a time as the number of nanoseconds since an epoch that the
writer chooses. It is usually the Unix epoch, and the time columns show it as
such. If the writer used another epoch, for example the start of the robot,
`toUnixTimestamp64Nano(log_time)` gives the number of nanoseconds back.

The [well-known encodings](https://mcap.dev/spec/registry) of messages and of
schemas are listed in the MCAP specification.

## Decoding of messages {#decoding-of-messages}

The `message` column has the fields of a message as paths of a `JSON` object,
so a query reads them by name:

```sql
SELECT log_time, message.header.frame_id, message.linear_acceleration.z
FROM file('recording.mcap', MCAP)
WHERE topic = '/imu'
```

The format decodes these messages:

| `message_encoding` | `schema_encoding` | Messages |
|--------------------|-------------------|----------|
| `json` | any | JSON objects. They are taken as they are |
| `cdr` | `ros2msg` | ROS 2 messages. The schema is the text of the `.msg` files |
| `protobuf` | `protobuf` | Protobuf messages. The schema is a binary `FileDescriptorSet` |

The message of another encoding is an empty object. So is a ROS 2 message
whose type has a `wstring` field or that is not in the plain CDR encoding, and
a JSON message that is not an object.

- An array with more than `input_format_mcap_max_array_size_in_message`
  elements is `NULL`, and so is a Protobuf `bytes` field with more bytes.
  Images and point clouds are such arrays, and they stay in the `data` column.
  The `message_omitted_paths` column has the paths of these arrays, for
  example `['data']` for an image. It tells an array that was left out from
  a field that the message does not have. A path has the names of the fields
  of the schema, so the same field of all the elements of an array has one
  path, such as `status.values`.
- A `NaN` or an infinity is `NULL`, because JSON has no such numbers.
- A Protobuf `bytes` field is a string in base64, an enum is the name of its
  value, and a field has the name that it has in the `.proto` file. An
  extension has its full name in brackets, such as `[package.name]`.
- A message that cannot be decoded by its schema is an error.

The messages are decoded only if a query uses the `message` or the
`message_omitted_paths` column. With the type `String` for the `message`
column in the structure of the table function, it has the JSON object as text.

A field of a message is a path of the `JSON` type, such as
`message.linear_acceleration.z`. A path has the type `Dynamic`, so a function
that needs a number needs a conversion, such as
`message.linear_acceleration.z::Float64`. A path that the message does not
have is `NULL`. A nested message as a whole is read with the `^` prefix, such
as `message.^header`.

To get a field with its type, give the type of its path in the structure of
the table function:

```sql title="Query"
SELECT avg(message.linear_acceleration.z)
FROM file('recording.mcap', MCAP, 'topic String, message JSON(linear_acceleration.z Float64)')
WHERE topic = '/imu'
```

## Filter pushdown {#filter-pushdown}

The format uses the `WHERE` condition of the query to read less.

- It does not read the chunks that cannot have matching messages. The summary
  section at the end of a file has the time range and the channels of every
  chunk. A chunk is skipped if the condition on `log_time` and on the columns
  of a channel (`topic`, `channel_id`, `message_encoding`, `schema_name`,
  `schema_encoding`, `schema_data`, `schema_id`) rejects all its channels. For
  this the input must support seek, and the summary section must have
  statistics, the index of every chunk, and the channels and schemas of all the
  messages. Otherwise the whole file is read.
- It does not return the messages of the channels that the condition rejects.
  This works for every input.

ClickHouse applies the full condition to the rows that the format returns, so
the pushdown does not change the result of a query. The profile events
`MCAPReadChunks` and `MCAPPrunedChunks` count the chunks that were read and
skipped.

Some writers list every channel of the file in the index of every chunk. Then
a condition on a channel does not skip chunks, and only a condition on
`log_time` does.

## Reading without the messages {#reading-without-the-messages}

A writer can put a *message index* after every chunk. It has the time and the
channel of every message of the chunk. If a query needs only the `log_time`
column and the columns of a channel, the format reads the message indexes
instead of the chunks. The chunks are then not read and not decompressed, and
the rows and their order are the same. For a file with large messages, such as
images, it is a small part of the file.

The format does it if the file is local, the summary section is complete as
for the filter pushdown, the message indexes have all the messages of the
file, and the message indexes take fewer bytes than the chunks. A file in a
remote storage, such as S3, is read by its chunks, because the message indexes
would take a request per chunk.

The checksum of a chunk is not verified when its message index is read,
because the chunk is not read. The profile event `MCAPReadMessageIndexes`
counts the chunks that were read in this way.

A query that only counts the rows, such as `SELECT count()` without a
condition, takes the number of messages from the statistics in the summary
section, if the file has them and the input supports seek.

## Example usage {#example-usage}

Count the messages of each topic:

```sql title="Query"
SELECT
    topic,
    message_encoding,
    schema_name,
    count() AS messages,
    min(log_time) AS first,
    max(log_time) AS last
FROM file('recording.mcap', MCAP)
GROUP BY ALL
ORDER BY topic
```

```text title="Response"
┌─topic─┬─message_encoding─┬─schema_name─────────────┬─messages─┬─────────────────────────first─┬──────────────────────────last─┐
│ /imu  │ json             │ Imu                     │       10 │ 2026-01-01 00:00:00.000000000 │ 2026-01-01 00:00:00.027000000 │
│ /log  │ json             │                         │       10 │ 2026-01-01 00:00:00.002000000 │ 2026-01-01 00:00:00.029000000 │
│ /pose │ cdr              │ geometry_msgs/msg/Point │       10 │ 2026-01-01 00:00:00.001000000 │ 2026-01-01 00:00:00.028000000 │
└───────┴──────────────────┴─────────────────────────┴──────────┴───────────────────────────────┴───────────────────────────────┘
```

Read the fields of JSON messages:

```sql title="Query"
SELECT
    log_time,
    JSONExtractFloat(data, 'x') AS x,
    JSONExtractFloat(data, 'y') AS y
FROM file('recording.mcap', MCAP)
WHERE topic = '/imu'
ORDER BY log_time
LIMIT 3
```

```text title="Response"
┌──────────────────────log_time─┬───x─┬──y─┐
│ 2026-01-01 00:00:00.000000000 │   0 │  0 │
│ 2026-01-01 00:00:00.003000000 │ 0.3 │ -3 │
│ 2026-01-01 00:00:00.006000000 │ 0.6 │ -6 │
└───────────────────────────────┴─────┴────┘
```

Read the time of a measurement, which a ROS 2 message has in its header, and
join the messages of two topics by time. Each message of `/pose` gets the last
message of `/imu` before it, if it is at most 5 milliseconds older:

```sql title="Query"
SELECT
    log_time,
    fromUnixTimestamp64Nano(message.header.stamp.sec::Int64 * 1000000000 + message.header.stamp.nanosec::Int64) AS stamp
FROM file('recording.mcap', MCAP)
WHERE topic = '/camera/image';

SELECT
    pose.log_time,
    pose.message.z::Float64 AS z,
    imu.message.x::Float64 AS x,
    age('ms', imu.log_time, pose.log_time) AS lag_ms
FROM (SELECT _file, log_time, message FROM file('recording.mcap', MCAP) WHERE topic = '/pose') AS pose
ASOF JOIN (SELECT _file, log_time, message FROM file('recording.mcap', MCAP) WHERE topic = '/imu') AS imu
    ON pose._file = imu._file AND imu.log_time <= pose.log_time
WHERE lag_ms <= 5
ORDER BY pose.log_time
LIMIT 3
```

```text title="Response"
┌──────────────────────log_time─┬──z─┬───x─┬─lag_ms─┐
│ 2026-01-01 00:00:00.001000000 │ -1 │   0 │      1 │
│ 2026-01-01 00:00:00.004000000 │ -1 │ 0.3 │      1 │
│ 2026-01-01 00:00:00.007000000 │ -1 │ 0.6 │      1 │
└───────────────────────────────┴────┴─────┴────────┘
```

Store the messages of many files in a table:

```sql title="Query"
CREATE TABLE messages
(
    topic LowCardinality(String),
    log_time DateTime64(9),
    sequence UInt32,
    data String
)
ENGINE = MergeTree
ORDER BY (topic, log_time);

INSERT INTO messages
SELECT topic, log_time, sequence, data
FROM file('recordings/*.mcap', MCAP);
```

## Format settings {#format-settings}

| Setting | Description | Default |
|---------|-------------|---------|
| `input_format_mcap_max_block_size` | The maximum number of messages (rows) in one block. | `65409` |
| `input_format_mcap_prefer_block_bytes` | A block is finished once the bytes of its rows reach this amount, even if it has fewer than `input_format_mcap_max_block_size` rows. It limits the memory of a block for files with large messages, such as images. The count has the bytes of the `data` column and of the channel and schema columns whose type is not `LowCardinality`, because such a column stores the value of the channel in every row. `0` disables the limit. | `16744704` |
| `input_format_mcap_verify_checksums` | Verify the checksums of the chunks. A chunk whose checksum does not match is an error. | `1` |
| `input_format_mcap_filter_push_down` | Use the `WHERE` condition to skip chunks and messages, see [Filter pushdown](#filter-pushdown). | `1` |
| `input_format_mcap_max_array_size_in_message` | The largest array that the `message` column has. A larger array is `NULL`, see [Decoding of messages](#decoding-of-messages). | `4096` |
| `input_format_mcap_allow_truncated_file` | Read a file that ends before its Footer record up to the place where it ends. Without the setting such a file is an error. | `0` |
| `input_format_mcap_use_message_index` | Read the message indexes of a local file instead of its chunks when a query needs only the time and the channel of the messages, see [Reading without the messages](#reading-without-the-messages). | `1` |
)DOCS_MD"});
}

void registerMCAPSchemaReader(FormatFactory & factory);
void registerMCAPSchemaReader(FormatFactory & factory)
{
    factory.registerSchemaReader(
        "MCAP",
        [](ReadBuffer & buf, const FormatSettings &)
        {
            return std::make_shared<MCAPSchemaReader>(buf);
        });
}

}
