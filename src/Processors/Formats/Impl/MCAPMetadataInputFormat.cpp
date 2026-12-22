#include <Processors/Formats/Impl/MCAPMetadataInputFormat.h>

#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatFactory.h>
#include <Formats/castColumnToRequestedType.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/WithFileSize.h>
#include <Processors/Formats/Impl/MCAPRecords.h>

#include <algorithm>
#include <array>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int NOT_IMPLEMENTED;
    extern const int THERE_IS_NO_COLUMN;
}

namespace
{

enum MCAPMetadataColumn : size_t
{
    COL_PROFILE,
    COL_LIBRARY,
    COL_NUM_MESSAGES,
    COL_NUM_CHUNKS,
    COL_MESSAGE_START_TIME,
    COL_MESSAGE_END_TIME,
    COL_SCHEMAS,
    COL_CHANNELS,
    COL_CHUNKS,
    COL_ATTACHMENTS,
    COL_METADATA,

    COL_COUNT,
};

const NamesAndTypes & getMCAPMetadataColumns()
{
    static const NamesAndTypes columns = []
    {
        const DataTypePtr string = make_intrusive<DataTypeString>();
        const DataTypePtr uint16 = make_intrusive<DataTypeUInt16>();
        const DataTypePtr uint64 = make_intrusive<DataTypeUInt64>();
        const DataTypePtr time = make_intrusive<DataTypeDateTime64>(9);
        const DataTypePtr map = make_intrusive<DataTypeMap>(string, string);

        auto nullable = [](const DataTypePtr & type) -> DataTypePtr { return make_intrusive<DataTypeNullable>(type); };
        auto tuples = [](const DataTypes & types, const Strings & names) -> DataTypePtr
        {
            return make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(types, names));
        };

        NamesAndTypes res(COL_COUNT);
        res[COL_PROFILE] = {"profile", string};
        res[COL_LIBRARY] = {"library", string};
        res[COL_NUM_MESSAGES] = {"num_messages", nullable(uint64)};
        res[COL_NUM_CHUNKS] = {"num_chunks", nullable(make_intrusive<DataTypeUInt32>())};
        res[COL_MESSAGE_START_TIME] = {"message_start_time", nullable(time)};
        res[COL_MESSAGE_END_TIME] = {"message_end_time", nullable(time)};
        res[COL_SCHEMAS] = {"schemas", tuples({uint16, string, string, string}, {"id", "name", "encoding", "data"})};
        res[COL_CHANNELS] = {"channels", tuples(
            {uint16, string, uint16, string, map, nullable(uint64)},
            {"id", "topic", "schema_id", "message_encoding", "metadata", "num_messages"})};
        res[COL_CHUNKS] = {"chunks", tuples(
            {time, time, uint64, uint64, string, uint64, uint64, make_intrusive<DataTypeArray>(uint16)},
            {"message_start_time", "message_end_time", "offset", "length", "compression", "compressed_size", "uncompressed_size",
                "channel_ids"})};
        res[COL_ATTACHMENTS] = {"attachments", tuples(
            {string, string, time, uint64, uint64, uint64}, {"name", "media_type", "log_time", "data_size", "offset", "length"})};
        res[COL_METADATA] = {"metadata", tuples({string, map}, {"name", "metadata"})};
        return res;
    }();
    return columns;
}

size_t getMCAPMetadataColumnIndex(const String & name)
{
    const auto & columns = getMCAPMetadataColumns();
    const auto it = std::ranges::find(columns, name, &NameAndTypePair::name);
    if (it == columns.end())
        throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "Column '{}' is not presented in input data.", name);
    return it - columns.begin();
}

Field toField(std::string_view value)
{
    return String(value);
}

Field toField(const MCAPMap & map)
{
    Map res;
    for (const auto & [key, value] : map)
        res.push_back(Tuple{toField(key), toField(value)});
    return res;
}

Field toTimeField(UInt64 nanoseconds)
{
    return DecimalField<DateTime64>(mcapTimeToDateTime64(nanoseconds), 9);
}

struct Statistics
{
    UInt64 message_count = 0;
    UInt32 chunk_count = 0;
    UInt64 message_start_time = 0;
    UInt64 message_end_time = 0;
    /// Empty if the writer did not count the messages of each channel.
    UnorderedMapWithMemoryTracking<UInt16, UInt64> channel_message_counts;
};

struct Summary
{
    std::optional<Statistics> statistics;
    VectorWithMemoryTracking<MCAPChannel> channels;
    Array schemas;
    Array chunks;
    Array attachments;
    /// The offset and the length of every Metadata record.
    VectorWithMemoryTracking<std::pair<UInt64, UInt64>> metadata_records;
};

void addRecord(Summary & summary, MCAPOpcode opcode, std::string_view record)
{
    switch (opcode)
    {
        case MCAPOpcode::Schema:
        {
            const MCAPSchema schema = readMCAPSchema(record);
            summary.schemas.push_back(Tuple{schema.id, toField(schema.name), toField(schema.encoding), toField(schema.data)});
            break;
        }
        case MCAPOpcode::Channel:
        {
            summary.channels.push_back(readMCAPChannel(record));
            break;
        }
        case MCAPOpcode::Statistics:
        {
            MCAPRecordFields fields(record, "Statistics");
            Statistics statistics;
            statistics.message_count = fields.read<UInt64>();
            /// The numbers of schemas, channels, attachments and metadata records.
            fields.take(sizeof(UInt16) + 3 * sizeof(UInt32));
            statistics.chunk_count = fields.read<UInt32>();
            statistics.message_start_time = fields.read<UInt64>();
            statistics.message_end_time = fields.read<UInt64>();

            MCAPRecordFields counts(fields.readPrefixed(), "Statistics");
            while (!counts.empty())
            {
                const auto channel_id = counts.read<UInt16>();
                statistics.channel_message_counts[channel_id] = counts.read<UInt64>();
            }
            summary.statistics = std::move(statistics);
            break;
        }
        case MCAPOpcode::ChunkIndex:
        {
            MCAPRecordFields fields(record, "Chunk Index");
            const auto message_start_time = fields.read<UInt64>();
            const auto message_end_time = fields.read<UInt64>();
            const auto offset = fields.read<UInt64>();
            const auto length = fields.read<UInt64>();

            /// The chunk has a Message Index record for each channel with messages in it.
            Array channel_ids;
            MCAPRecordFields message_index_offsets(fields.readPrefixed(), "Chunk Index");
            while (!message_index_offsets.empty())
            {
                channel_ids.push_back(message_index_offsets.read<UInt16>());
                message_index_offsets.take(sizeof(UInt64));
            }
            /// The length of the Message Index records.
            fields.take(sizeof(UInt64));

            const std::string_view compression = fields.readPrefixed();
            const auto compressed_size = fields.read<UInt64>();
            const auto uncompressed_size = fields.read<UInt64>();
            summary.chunks.push_back(Tuple{
                toTimeField(message_start_time), toTimeField(message_end_time), offset, length,
                toField(compression), compressed_size, uncompressed_size, std::move(channel_ids)});
            break;
        }
        case MCAPOpcode::AttachmentIndex:
        {
            MCAPRecordFields fields(record, "Attachment Index");
            const auto offset = fields.read<UInt64>();
            const auto length = fields.read<UInt64>();
            const auto log_time = fields.read<UInt64>();
            /// The time when the attachment was created.
            fields.take(sizeof(UInt64));
            const auto data_size = fields.read<UInt64>();
            const std::string_view name = fields.readPrefixed();
            const std::string_view media_type = fields.readPrefixed();
            summary.attachments.push_back(Tuple{toField(name), toField(media_type), toTimeField(log_time), data_size, offset, length});
            break;
        }
        case MCAPOpcode::MetadataIndex:
        {
            MCAPRecordFields fields(record, "Metadata Index");
            const auto offset = fields.read<UInt64>();
            const auto length = fields.read<UInt64>();
            summary.metadata_records.emplace_back(offset, length);
            break;
        }
        default:
            break;
    }
}

void readSummary(ReadBuffer & in, UInt64 size, Summary & summary)
{
    PaddedPODArray<char> buffer;
    while (size != 0)
    {
        if (size < mcap_record_header_size)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged MCAP file: the summary section ends inside a record");
        const MCAPRecordHeader header = readMCAPRecordHeader(in);
        size -= mcap_record_header_size;

        if (header.size > size)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP file: a record of {} bytes does not fit into the {} bytes of the summary section that are left",
                header.size, size);
        size -= header.size;

        switch (header.opcode)
        {
            case MCAPOpcode::Schema:
            case MCAPOpcode::Channel:
            case MCAPOpcode::Statistics:
            case MCAPOpcode::ChunkIndex:
            case MCAPOpcode::AttachmentIndex:
            case MCAPOpcode::MetadataIndex:
                addRecord(summary, header.opcode, readMCAPRecord(in, header.size, buffer));
                break;
            default:
                skipMCAPRecord(in, header.size);
        }
    }
}

/// The end of a file usually holds its whole summary section, so one read gets it.
constexpr size_t tail_size_limit = 256 * 1024;

}

MCAPMetadataInputFormat::MCAPMetadataInputFormat(ReadBuffer & in_, SharedHeader header_, const FormatSettings & format_settings_)
    : IInputFormat(std::move(header_), &in_)
    , format_settings(format_settings_)
{
    for (const auto & name : getPort().getHeader().getNames())
        column_indexes.push_back(getMCAPMetadataColumnIndex(name));
}

Chunk MCAPMetadataInputFormat::read()
{
    if (done)
        return {};
    done = true;

    auto * seekable = dynamic_cast<SeekableReadBuffer *>(in);
    const auto file_size = tryGetFileSizeFromReadBuffer(*in);
    if (!format_settings.seekable_read || !seekable || !file_size || !seekable->checkIfActuallySeekable())
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The MCAPMetadata format needs an input of a known size that supports seek");

    const size_t magic_and_footer_size = mcap_footer_size + mcap_magic.size();
    if (*file_size < mcap_magic.size() + magic_and_footer_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Not an MCAP file: it has only {} bytes", *file_size);

    const size_t tail_size = std::min(*file_size, tail_size_limit);
    const size_t tail_offset = *file_size - tail_size;
    PaddedPODArray<char> tail(tail_size);
    seekable->seek(tail_offset, SEEK_SET);
    in->readStrict(tail.data(), tail_size);

    const size_t footer_offset = *file_size - magic_and_footer_size;
    const char * footer = tail.data() + (footer_offset - tail_offset);
    if (std::string_view(footer + mcap_footer_size, mcap_magic.size()) != mcap_magic)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Not an MCAP file: the magic bytes are wrong at the end of the file");

    const MCAPRecordHeader footer_header = parseMCAPRecordHeader({footer, mcap_record_header_size});
    if (footer_header.opcode != MCAPOpcode::Footer || footer_header.size != mcap_footer_size - mcap_record_header_size)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged MCAP file: it does not end with the Footer record");

    Summary summary;
    /// Zero if the file has no summary section.
    if (const auto summary_offset = unalignedLoadLittleEndian<UInt64>(footer + mcap_record_header_size))
    {
        if (summary_offset < mcap_magic.size() || summary_offset > footer_offset)
            throw Exception(ErrorCodes::INCORRECT_DATA,
                "Damaged MCAP file: the summary section starts at {}, and the Footer record starts at {}", summary_offset, footer_offset);

        const size_t summary_size = footer_offset - summary_offset;
        if (summary_offset >= tail_offset)
        {
            ReadBufferFromMemory summary_in(tail.data() + (summary_offset - tail_offset), summary_size);
            readSummary(summary_in, summary_size, summary);
        }
        else
        {
            seekable->seek(summary_offset, SEEK_SET);
            readSummary(*in, summary_size, summary);
        }
    }

    std::array<bool, COL_COUNT> need{};
    for (size_t column : column_indexes)
        need[column] = true;

    PaddedPODArray<char> buffer;

    Field profile;
    Field library;
    if (need[COL_PROFILE] || need[COL_LIBRARY])
    {
        seekable->seek(0, SEEK_SET);
        readMCAPMagic(*in, "start");
        const MCAPRecordHeader header = readMCAPRecordHeader(*in);
        if (header.opcode != MCAPOpcode::Header || header.size > footer_offset)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged MCAP file: it does not start with the Header record");

        MCAPRecordFields fields(readMCAPRecord(*in, header.size, buffer), "Header");
        profile = toField(fields.readPrefixed());
        library = toField(fields.readPrefixed());
    }

    Array metadata;
    if (need[COL_METADATA])
    {
        /// The summary section has only the places of the Metadata records.
        for (const auto & [offset, length] : summary.metadata_records)
        {
            if (offset > footer_offset || length > footer_offset - offset || length < mcap_record_header_size)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Damaged MCAP file: a Metadata Index record refers to {} bytes at {}", length, offset);

            seekable->seek(offset, SEEK_SET);
            const MCAPRecordHeader header = readMCAPRecordHeader(*in);
            if (header.opcode != MCAPOpcode::Metadata || header.size != length - mcap_record_header_size)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Damaged MCAP file: a Metadata Index record refers to {} bytes at {}, which are not a Metadata record", length, offset);

            MCAPRecordFields fields(readMCAPRecord(*in, header.size, buffer), "Metadata");
            const std::string_view name = fields.readPrefixed();
            metadata.push_back(Tuple{toField(name), toField(fields.readMap())});
        }
    }

    const auto & statistics = summary.statistics;
    const bool has_messages = statistics && statistics->message_count != 0;

    const auto & header = getPort().getHeader();
    const RequestedTypeCastSettings cast_settings{
        .check_conversion_from_numbers_to_enum = format_settings.check_conversion_from_numbers_to_enum};

    Columns columns;
    columns.reserve(column_indexes.size());
    for (size_t i = 0; i < column_indexes.size(); ++i)
    {
        Field value;
        switch (column_indexes[i])
        {
            case COL_PROFILE:
                value = profile;
                break;
            case COL_LIBRARY:
                value = library;
                break;
            case COL_NUM_MESSAGES:
                if (statistics)
                    value = statistics->message_count;
                break;
            case COL_NUM_CHUNKS:
                if (statistics)
                    value = statistics->chunk_count;
                break;
            case COL_MESSAGE_START_TIME:
                if (has_messages)
                    value = toTimeField(statistics->message_start_time);
                break;
            case COL_MESSAGE_END_TIME:
                if (has_messages)
                    value = toTimeField(statistics->message_end_time);
                break;
            case COL_SCHEMAS:
                value = summary.schemas;
                break;
            case COL_CHANNELS:
            {
                Array channels;
                for (const auto & channel : summary.channels)
                {
                    Field num_messages;
                    if (statistics && !statistics->channel_message_counts.empty())
                    {
                        const auto it = statistics->channel_message_counts.find(channel.id);
                        num_messages = it == statistics->channel_message_counts.end() ? 0 : it->second;
                    }
                    channels.push_back(Tuple{
                        channel.id, toField(channel.topic), channel.schema_id, toField(channel.message_encoding),
                        toField(channel.metadata), std::move(num_messages)});
                }
                value = std::move(channels);
                break;
            }
            case COL_CHUNKS:
                value = summary.chunks;
                break;
            case COL_ATTACHMENTS:
                value = summary.attachments;
                break;
            case COL_METADATA:
                value = metadata;
                break;
            default:
                chassert(false);
        }

        const auto & requested = header.getByPosition(i);
        const auto & type = getMCAPMetadataColumns()[column_indexes[i]].type;
        auto column = type->createColumn();
        column->insert(value);

        ColumnWithTypeAndName res(std::move(column), type, requested.name);
        castColumnToRequestedType(res, requested.type, cast_settings, i);
        columns.push_back(std::move(res.column));
    }

    return Chunk(std::move(columns), 1);
}

MCAPMetadataSchemaReader::MCAPMetadataSchemaReader(ReadBuffer & in_)
    : ISchemaReader(in_)
{
}

NamesAndTypesList MCAPMetadataSchemaReader::readSchema()
{
    const auto & columns = getMCAPMetadataColumns();
    return NamesAndTypesList(columns.begin(), columns.end());
}

void registerInputFormatMCAPMetadata(FormatFactory & factory);
void registerInputFormatMCAPMetadata(FormatFactory & factory)
{
    factory.registerRandomAccessInputFormat(
        "MCAPMetadata",
        [](ReadBuffer & buf,
           const Block & sample,
           const FormatSettings & settings,
           const ReadSettings &,
           bool /* is_remote_fs */,
           FormatParserSharedResourcesPtr,
           FormatFilterInfoPtr) -> InputFormatPtr
        {
            return std::make_shared<MCAPMetadataInputFormat>(buf, std::make_shared<const Block>(sample), settings);
        });
    factory.markFormatSupportsSubsetOfColumns("MCAPMetadata");

    factory.setDocumentation("MCAPMetadata", Documentation{
        .description = R"DOCS_MD(
| Input | Output  | Alias |
|-------|---------|-------|
| ✔     | ✗       |       |

## Description {#description}

The `MCAPMetadata` format reads the metadata of an [MCAP](https://mcap.dev)
file and produces one row per file. MCAP is a container file format for
timestamped messages. It is used to record the data of robots, for example by
ROS 2 and by Foxglove.

The format does not read the messages, which the [MCAP](/reference/formats/MCAP)
format does. An MCAP file can end with a *summary
section*, where the writer puts a copy of the channels and of the schemas, the
statistics of the messages, and an index of the chunks, of the attachments and
of the metadata records. The format reads this section, so its cost does not
depend on the size of the file. The last 256 KiB of a file usually hold the
whole section, and then it takes one read.

This makes it possible to keep a catalog of the files of an object storage in
a table and to find the files, and the chunks in them, that have the data of a
topic for a time range.

<Note>
The summary section and every part of it are optional. The format returns only
what the summary section has. The counts and the times are `NULL` if it has no
statistics, and an array is empty if it has no records of that kind. The format
does not scan the file to find the rest.
</Note>

<Note>
The input must have a known size and support seek, for example a file, an
object of an object storage, or a URL of a server that supports range requests.
The `profile` and `library` columns take one more read at the start of the
file, and the `metadata` column takes one read per metadata record. A query
that does not use these columns does not make these reads.
</Note>

## Columns {#columns}

| Column | Type | Description |
|--------|------|-------------|
| `profile` | `String` | Profile of the file, for example `ros2`. It names the conventions that the writer follows for the encodings of messages and of schemas |
| `library` | `String` | Name and version of the program that wrote the file |
| `num_messages` | `Nullable(UInt64)` | Number of messages in the file |
| `num_chunks` | `Nullable(UInt32)` | Number of chunks in the file |
| `message_start_time` | `Nullable(DateTime64(9))` | The earliest `log_time` of a message, which is the time when the message was recorded. `NULL` if the file has no messages |
| `message_end_time` | `Nullable(DateTime64(9))` | The latest `log_time` of a message |
| `schemas` | `Array(Tuple(...))` | Schemas. A schema describes the structure of the messages of a channel |
| `channels` | `Array(Tuple(...))` | Channels. A channel is a stream of messages with a name, which is its topic |
| `chunks` | `Array(Tuple(...))` | Chunks. A chunk is a block of messages, which is usually compressed |
| `attachments` | `Array(Tuple(...))` | Attachments. An attachment is a file that the writer put into the MCAP file, for example a calibration |
| `metadata` | `Array(Tuple(...))` | Metadata records. A metadata record is a named set of key-value pairs, for example the identifier of the robot and the version of its software |

An MCAP file stores a time as the number of nanoseconds since an epoch that the
writer chooses. It is usually the Unix epoch, and the time columns show it as
such.

The elements of `schemas`:

| Element | Type | Description |
|---------|------|-------------|
| `id` | `UInt16` | Identifier of the schema in the file |
| `name` | `String` | Name of the schema, for example `sensor_msgs/msg/Image` |
| `encoding` | `String` | Encoding of `data`, for example `ros2msg`, `protobuf` or `jsonschema` |
| `data` | `String` | The schema itself |

The elements of `channels`:

| Element | Type | Description |
|---------|------|-------------|
| `id` | `UInt16` | Identifier of the channel in the file |
| `topic` | `String` | Topic of the channel, for example `/camera/image` |
| `schema_id` | `UInt16` | Identifier of the schema of the messages. `0` if the channel has no schema |
| `message_encoding` | `String` | Encoding of the messages, for example `cdr` (ROS 2), `json` or `protobuf` |
| `metadata` | `Map(String, String)` | Metadata of the channel that the writer added |
| `num_messages` | `Nullable(UInt64)` | Number of messages of the channel. `NULL` if the writer did not count the messages of each channel |

The elements of `chunks`:

| Element | Type | Description |
|---------|------|-------------|
| `message_start_time` | `DateTime64(9)` | The earliest `log_time` of a message in the chunk |
| `message_end_time` | `DateTime64(9)` | The latest `log_time` of a message in the chunk |
| `offset` | `UInt64` | Offset of the chunk from the start of the file, in bytes |
| `length` | `UInt64` | Length of the chunk in the file, in bytes |
| `compression` | `String` | Compression of the chunk: `zstd`, `lz4`, or an empty string for no compression |
| `compressed_size` | `UInt64` | Size of the messages of the chunk in the file, in bytes |
| `uncompressed_size` | `UInt64` | Size of the messages of the chunk after decompression, in bytes |
| `channel_ids` | `Array(UInt16)` | Identifiers of the channels that have a message index for the chunk. A channel that is not in the list has no messages in the chunk, and some writers list every channel of the file. Empty if the writer did not write message indexes |

The elements of `attachments`:

| Element | Type | Description |
|---------|------|-------------|
| `name` | `String` | Name of the attachment, for example `calibration.yaml` |
| `media_type` | `String` | Media type of the attachment, for example `text/plain` |
| `log_time` | `DateTime64(9)` | Time when the attachment was recorded |
| `data_size` | `UInt64` | Size of the attachment, in bytes |
| `offset` | `UInt64` | Offset of the attachment record from the start of the file, in bytes |
| `length` | `UInt64` | Length of the attachment record in the file, in bytes |

The elements of `metadata`:

| Element | Type | Description |
|---------|------|-------------|
| `name` | `String` | Name of the metadata record |
| `metadata` | `Map(String, String)` | Key-value pairs of the metadata record |

## Example usage {#example-usage}

List the channels of a file:

```sql title="Query"
SELECT
    channel.topic AS topic,
    channel.message_encoding AS message_encoding,
    channel.num_messages AS num_messages
FROM file('recording.mcap', MCAPMetadata)
ARRAY JOIN channels AS channel
```

```text title="Response"
┌─topic─┬─message_encoding─┬─num_messages─┐
│ /imu  │ json             │           10 │
│ /pose │ cdr              │           10 │
│ /log  │ json             │           10 │
└───────┴──────────────────┴──────────────┘
```

Read the statistics and the metadata records of a file:

```sql title="Query"
SELECT library, num_messages, num_chunks, message_start_time, message_end_time, metadata
FROM file('recording.mcap', MCAPMetadata)
FORMAT Vertical
```

```text title="Response"
Row 1:
──────
library:            clickhouse-test
num_messages:       30
num_chunks:         7
message_start_time: 2026-01-01 00:00:00.000000000
message_end_time:   2026-01-01 00:00:00.029000000
metadata:           [('robot',{'name':'r2','site':'lab'})]
```

Keep a catalog of files in a table and find the files that have the messages
of a topic for a time range:

```sql title="Query"
CREATE TABLE recordings
(
    path String,
    topic LowCardinality(String),
    start_time DateTime64(9),
    end_time DateTime64(9),
    num_messages UInt64
)
ENGINE = MergeTree
ORDER BY (topic, start_time);

INSERT INTO recordings
SELECT _path, channel.topic, message_start_time, message_end_time, channel.num_messages
FROM
(
    SELECT _path, message_start_time, message_end_time, arrayJoin(channels) AS channel
    FROM file('recordings/*.mcap', MCAPMetadata)
);

SELECT path
FROM recordings
WHERE topic = '/log' AND num_messages > 0
    AND start_time < '2026-01-01 00:00:01' AND end_time >= '2026-01-01 00:00:00.020'
```

```text title="Response"
┌─path─────────────────┐
│ recordings/run1.mcap │
└──────────────────────┘
```
)DOCS_MD"});
}

void registerMCAPMetadataSchemaReader(FormatFactory & factory);
void registerMCAPMetadataSchemaReader(FormatFactory & factory)
{
    factory.registerSchemaReader(
        "MCAPMetadata",
        [](ReadBuffer & buf, const FormatSettings &)
        {
            return std::make_shared<MCAPMetadataSchemaReader>(buf);
        });
}

}
