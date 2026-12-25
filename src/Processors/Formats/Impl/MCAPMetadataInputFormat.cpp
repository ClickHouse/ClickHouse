#include <Processors/Formats/Impl/MCAPMetadataInputFormat.h>

#include <Columns/ColumnArray.h>
#include <Columns/ColumnDecimal.h>
#include <Columns/ColumnString.h>
#include <Columns/ColumnTuple.h>
#include <Columns/ColumnsNumber.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/assert_cast.h>
#include <Core/Field.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatFactory.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/SeekableReadBuffer.h>
#include <Processors/Formats/Impl/MCAPColumns.h>
#include <Processors/Formats/Impl/MCAPSummary.h>

#include <algorithm>
#include <array>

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

constexpr size_t header_read_size = 4096;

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
            {uint16, string, uint16, string, string, map, nullable(uint64)},
            {"id", "topic", "schema_id", "schema_name", "message_encoding", "metadata", "num_messages"})};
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

/// A long recording has many thousands of chunks, so their column is filled without a `Field` for each value.
MutableColumnPtr createChunksColumn(const MCAPSummary & summary, const DataTypePtr & type)
{
    auto column = type->createColumn();
    auto & chunks = assert_cast<ColumnArray &>(*column);
    auto & chunk = assert_cast<ColumnTuple &>(chunks.getData());

    auto & message_start_time = assert_cast<ColumnDecimal<DateTime64> &>(chunk.getColumn(0)).getData();
    auto & message_end_time = assert_cast<ColumnDecimal<DateTime64> &>(chunk.getColumn(1)).getData();
    auto & offset = assert_cast<ColumnUInt64 &>(chunk.getColumn(2)).getData();
    auto & length = assert_cast<ColumnUInt64 &>(chunk.getColumn(3)).getData();
    auto & compression = assert_cast<ColumnString &>(chunk.getColumn(4));
    auto & compressed_size = assert_cast<ColumnUInt64 &>(chunk.getColumn(5)).getData();
    auto & uncompressed_size = assert_cast<ColumnUInt64 &>(chunk.getColumn(6)).getData();
    auto & channel_ids = assert_cast<ColumnArray &>(chunk.getColumn(7));
    auto & channel_id = assert_cast<ColumnUInt16 &>(channel_ids.getData()).getData();

    for (const auto & index : summary.chunks)
    {
        message_start_time.push_back(mcapTimeToDateTime64(index.message_start_time));
        message_end_time.push_back(mcapTimeToDateTime64(index.message_end_time));
        offset.push_back(index.offset);
        length.push_back(index.length);
        compression.insertData(index.compression.data(), index.compression.size());
        compressed_size.push_back(index.compressed_size);
        uncompressed_size.push_back(index.uncompressed_size);
        channel_id.insert(index.channel_ids.begin(), index.channel_ids.end());
        channel_ids.getOffsets().push_back(channel_id.size());
    }
    chunks.getOffsets().push_back(summary.chunks.size());
    return column;
}

}

MCAPMetadataInputFormat::MCAPMetadataInputFormat(ReadBuffer & in_, SharedHeader header_, const FormatSettings & format_settings_)
    : IInputFormat(std::move(header_), &in_)
    , format_settings(format_settings_)
    , block_missing_values(getPort().getHeader().columns())
{
    for (const auto & name : getPort().getHeader().getNames())
        column_indexes.push_back(getMCAPMetadataColumnIndex(name));
}

Chunk MCAPMetadataInputFormat::read()
{
    if (done)
        return {};
    done = true;

    size_t file_size = 0;
    auto * seekable = tryGetSeekableMCAPInput(*in, format_settings, file_size);
    if (!seekable)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The MCAPMetadata format needs an input of a known size that supports seek");

    std::array<bool, COL_COUNT> need{};
    for (size_t column : column_indexes)
        need[column] = true;

    const MCAPSummary summary = readMCAPSummary(*seekable, file_size, need[COL_CHUNKS], format_settings.mcap.allow_truncated_file);

    /// The start of the file, where the Header record is.
    PaddedPODArray<char> head;
    PaddedPODArray<char> buffer;

    /// A read from a remote storage has an end, because without it the storage sends a whole buffer of the file.
    auto get_bytes = [&](UInt64 offset, UInt64 size) -> std::string_view
    {
        if (offset + size <= head.size())
            return {head.data() + offset, size};
        if (const char * bytes = summary.tail.find(offset, size))
            return {bytes, size};

        seekToMCAPRange(*seekable, offset, std::min<UInt64>(file_size, offset + size));
        return readMCAPRecord(*in, size, buffer);
    };

    Field profile;
    Field library;
    if (need[COL_PROFILE] || need[COL_LIBRARY])
    {
        const std::string_view start = get_bytes(0, std::min(file_size, header_read_size));
        head.assign(start.begin(), start.end());

        ReadBufferFromMemory head_in(head.data(), head.size());
        readMCAPMagic(head_in, "start");
        const MCAPRecordHeader header = readMCAPRecordHeader(head_in);
        if (header.opcode != MCAPOpcode::Header || header.size > summary.data_end)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Damaged MCAP file: it does not start with the Header record");

        MCAPRecordFields fields(get_bytes(mcap_magic.size() + mcap_record_header_size, header.size), "Header");
        profile = toField(fields.readPrefixed());
        library = toField(fields.readPrefixed());
    }

    Array metadata;
    if (need[COL_METADATA])
    {
        /// The summary section has only the places of the Metadata records.
        for (const auto & [offset, length] : summary.metadata)
        {
            if (offset > summary.data_end || length > summary.data_end - offset || length < mcap_record_header_size)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Damaged MCAP file: a Metadata Index record refers to {} bytes at {}", length, offset);

            const std::string_view record = get_bytes(offset, length);
            const MCAPRecordHeader header = parseMCAPRecordHeader(record.substr(0, mcap_record_header_size));
            if (header.opcode != MCAPOpcode::Metadata || header.size != length - mcap_record_header_size)
                throw Exception(ErrorCodes::INCORRECT_DATA,
                    "Damaged MCAP file: a Metadata Index record refers to {} bytes at {}, which are not a Metadata record", length, offset);

            MCAPRecordFields fields(record.substr(mcap_record_header_size), "Metadata");
            const std::string_view name = fields.readPrefixed();
            metadata.push_back(Tuple{toField(name), toField(fields.readMap())});
        }
    }

    seekable->setReadUntilEnd();

    const auto & statistics = summary.statistics;
    const bool has_messages = statistics && statistics->message_count != 0;

    const auto & header = getPort().getHeader();
    const RequestedTypeCastSettings cast_settings = getMCAPCastSettings(format_settings);
    BlockMissingValues * missing_values = format_settings.defaults_for_omitted_fields ? &block_missing_values : nullptr;

    Columns columns;
    columns.reserve(column_indexes.size());
    for (size_t i = 0; i < column_indexes.size(); ++i)
    {
        const auto & type = getMCAPMetadataColumns()[column_indexes[i]].type;
        MutableColumnPtr column;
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
            {
                Array schemas;
                for (const auto & schema : summary.schemas)
                    schemas.push_back(Tuple{schema.id, toField(schema.name), toField(schema.encoding), toField(schema.data)});
                value = std::move(schemas);
                break;
            }
            case COL_CHANNELS:
            {
                UnorderedMapWithMemoryTracking<UInt16, std::string_view> schema_names;
                for (const auto & schema : summary.schemas)
                    schema_names.emplace(schema.id, schema.name);
                /// A channel without a schema has this id.
                schema_names[0] = {};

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
                        channel.id, toField(channel.topic), channel.schema_id, toField(schema_names[channel.schema_id]),
                        toField(channel.message_encoding), toField(channel.metadata), std::move(num_messages)});
                }
                value = std::move(channels);
                break;
            }
            case COL_CHUNKS:
                column = createChunksColumn(summary, type);
                break;
            case COL_ATTACHMENTS:
            {
                Array attachments;
                for (const auto & attachment : summary.attachments)
                    attachments.push_back(Tuple{
                        toField(attachment.name), toField(attachment.media_type), toTimeField(attachment.log_time),
                        attachment.data_size, attachment.offset, attachment.length});
                value = std::move(attachments);
                break;
            }
            case COL_METADATA:
                value = metadata;
                break;
            default:
                chassert(false);
        }

        const auto & requested = header.getByPosition(i);
        if (!column)
        {
            column = type->createColumn();
            column->insert(value);
        }

        ColumnWithTypeAndName res(std::move(column), type, requested.name);
        castColumnToRequestedType(res, requested.type, cast_settings, i, missing_values);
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
a table, and to find the files that have the messages of a topic for a time
range without a request to every file, see [Example usage](#example-usage).

The `chunks` column has the place of every chunk in the file. With it, a program
that reads the recordings directly from the storage requests only the chunks that
it needs. The [MCAP](/reference/formats/MCAP) format finds the chunks of a file by
itself. The index of the chunks is most of the summary section of a long
recording: it takes tens of megabytes for a recording of tens of thousands of
chunks. A query that does not use the column does not read it, if the file has
the offsets of the groups of its summary section, as the files of the common
writers do.

<Note>
The summary section and every part of it are optional. The format returns only
what the summary section has. The counts and the times are `NULL` if it has no
statistics, and an array is empty if it has no records of that kind. The format
does not scan the file to find the rest.
</Note>

<Note>
A file that ends before its Footer record, for example a recording that was
interrupted, is an error. With the setting
`input_format_mcap_allow_truncated_file` such a file gives a row with `NULL`
counts and times and empty arrays. The [MCAP](/reference/formats/MCAP) format
then reads its messages.
</Note>

<Note>
A damaged file is an error, for example a recording that has only zero bytes
after a loss of power. The error stops a query that reads many files. An
[S3Queue](/reference/engines/table-engines/integrations/s3queue) table marks
such a file as `Failed` in
[system.s3queue_metadata_cache](/reference/system-tables/s3queue_metadata_cache)
and loads the other files.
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
| `schema_name` | `String` | Name of the schema, which is the type of the messages, for example `sensor_msgs/msg/Image`. Empty if the channel has no schema or the summary section does not have it |
| `message_encoding` | `String` | Encoding of the messages, for example `cdr` (ROS 2), `json` or `protobuf` |
| `metadata` | `Map(String, String)` | Metadata of the channel that the writer added |
| `num_messages` | `Nullable(UInt64)` | Number of messages of the channel. `NULL` if the writer did not count the messages of each channel |

The elements of `chunks`:

| Element | Type | Description |
|---------|------|-------------|
| `message_start_time` | `DateTime64(9)` | The earliest `log_time` of a message in the chunk |
| `message_end_time` | `DateTime64(9)` | The latest `log_time` of a message in the chunk |
| `offset` | `UInt64` | Offset of the chunk record from the start of the file, in bytes |
| `length` | `UInt64` | Length of the chunk record in the file, in bytes |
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
    channel.schema_name AS schema_name,
    channel.message_encoding AS message_encoding,
    channel.num_messages AS num_messages
FROM file('recording.mcap', MCAPMetadata)
ARRAY JOIN channels AS channel
```

```text title="Response"
┌─topic─┬─schema_name─────────────┬─message_encoding─┬─num_messages─┐
│ /imu  │ Imu                     │ json             │           10 │
│ /pose │ geometry_msgs/msg/Point │ cdr              │           10 │
│ /log  │                         │ json             │           10 │
└───────┴─────────────────────────┴──────────────────┴──────────────┘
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

Keep a catalog of files in a table, with a row for each topic of a file:

```sql title="Query"
CREATE TABLE recordings
(
    path String,
    size UInt64,
    topic LowCardinality(String),
    schema_name LowCardinality(String),
    start_time DateTime64(9),
    end_time DateTime64(9),
    num_messages Nullable(UInt64)
)
ENGINE = MergeTree
ORDER BY (topic, start_time);

INSERT INTO recordings
SELECT _path, _size, channel.topic, channel.schema_name, message_start_time, message_end_time, channel.num_messages
FROM
(
    SELECT _path, _size, message_start_time, message_end_time, channels
    FROM file('recordings/*.mcap', MCAPMetadata)
)
LEFT ARRAY JOIN channels AS channel
SETTINGS input_format_mcap_allow_truncated_file = 1;
```

`LEFT ARRAY JOIN` keeps the files without channels in their summary section, such
as a recording that was interrupted. Such a file has one row with an empty topic,
and its `num_messages` is `NULL`.

A query reads `max_threads` files at the same time. If it reads thousands of
files from an object storage, it mostly waits for the storage, so it is faster
with more threads than CPU cores, for example with `max_threads = 128`. The
setting `max_threads_min_free_memory_per_thread` can lower this number.

Different robots often have different topics for the same kind of data, but the
types of the messages are usually standard. For example, the condition
`schema_name = 'sensor_msgs/msg/Imu'` finds the data of IMU sensors under any topic.

Find the files that have the messages of a topic for a time range:

```sql title="Query"
SELECT basename(path) AS file, num_messages
FROM recordings
WHERE topic = '/log' AND start_time < '2026-01-01 00:00:00.025' AND end_time >= '2026-01-01 00:00:00.020'
```

```text title="Response"
┌─file───────────┬─num_messages─┐
│ recording.mcap │           10 │
└────────────────┴──────────────┘
```

Read the messages of a topic for a time range from the files that have them.
Only these files are opened:

```sql title="Query"
SELECT log_time, message
FROM file('recordings/*.mcap', MCAP)
WHERE topic = '/log' AND log_time >= '2026-01-01 00:00:00.020' AND log_time < '2026-01-01 00:00:00.025'
    AND _path IN
    (
        SELECT path
        FROM recordings
        WHERE topic = '/log' AND start_time < '2026-01-01 00:00:00.025' AND end_time >= '2026-01-01 00:00:00.020'
    )
```

```text title="Response"
┌──────────────────────log_time─┬─message───────────┐
│ 2026-01-01 00:00:00.020000000 │ {"msg":"step 20"} │
│ 2026-01-01 00:00:00.023000000 │ {"msg":"step 23"} │
└───────────────────────────────┴───────────────────┘
```

Keep the places of the chunks in a table. A chunk without message indexes does not
name its channels, so it gets all the topics of the file:

```sql title="Query"
CREATE TABLE recording_chunks
(
    path String,
    topics Array(LowCardinality(String)),
    start_time DateTime64(9),
    end_time DateTime64(9),
    offset UInt64,
    length UInt64
)
ENGINE = MergeTree
ORDER BY (path, start_time);

INSERT INTO recording_chunks
SELECT
    _path,
    arrayMap(c -> c.topic, arrayFilter(c -> empty(chunk.channel_ids) OR has(chunk.channel_ids, c.id), channels)),
    chunk.message_start_time,
    chunk.message_end_time,
    chunk.offset,
    chunk.length
FROM
(
    SELECT _path, channels, chunks
    FROM file('recordings/*.mcap', MCAPMetadata)
)
ARRAY JOIN chunks AS chunk
SETTINGS input_format_mcap_allow_truncated_file = 1;
```

Find the parts of the files that can have the messages of a topic for a time range:

```sql title="Query"
SELECT basename(path) AS file, offset, length
FROM recording_chunks
WHERE has(topics, '/log') AND start_time < '2026-01-01 00:00:00.025' AND end_time >= '2026-01-01 00:00:00.020'
ORDER BY path, offset
```

```text title="Response"
┌─file───────────┬─offset─┬─length─┐
│ recording.mcap │   1598 │    214 │
│ recording.mcap │   1937 │    225 │
└────────────────┴────────┴────────┘
```

Keep the catalog up to date. A table of the `S3Queue` engine finds the new
files of a bucket, and a materialized view puts their metadata into the
`recordings` table. The `_path` column of the `s3` table function starts with the
name of the bucket and the `_path` column of an `S3Queue` table does not, so the
view adds the name:

```sql title="Query"
CREATE TABLE recordings_queue
(
    message_start_time DateTime64(9),
    message_end_time DateTime64(9),
    channels Array(Tuple(topic String, schema_name String, num_messages Nullable(UInt64)))
)
ENGINE = S3Queue('https://bucket.s3.amazonaws.com/recordings/**/*.mcap', 'MCAPMetadata')
SETTINGS mode = 'unordered', input_format_mcap_allow_truncated_file = 1;

CREATE MATERIALIZED VIEW recordings_view TO recordings AS
SELECT
    concat('bucket/', _path) AS path,
    _size AS size,
    channel.topic AS topic,
    channel.schema_name AS schema_name,
    message_start_time AS start_time,
    message_end_time AS end_time,
    channel.num_messages AS num_messages
FROM recordings_queue
LEFT ARRAY JOIN channels AS channel;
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
    /// The cache also has the number of rows of a file.
    factory.registerAdditionalInfoForSchemaCacheGetter("MCAPMetadata", [](const FormatSettings & settings)
    {
        return fmt::format("allow_truncated_file={}", settings.mcap.allow_truncated_file);
    });
}

}
