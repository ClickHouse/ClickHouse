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
#include <DataTypes/DataTypeFactory.h>
#include <DataTypes/DataTypeMap.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypeTuple.h>
#include <DataTypes/DataTypesNumber.h>
#include <Formats/FormatFactory.h>
#include <Processors/Formats/Impl/MCAPColumns.h>
#include <Processors/Formats/Impl/MCAPFile.h>
#include <Processors/Formats/Impl/MCAPSummary.h>
#include <base/EnumReflection.h>

#include <algorithm>

namespace DB
{

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int THERE_IS_NO_COLUMN;
}

enum MCAPMetadataColumn : size_t
{
    COL_PROFILE,
    COL_LIBRARY,
    COL_IS_TRUNCATED,
    COL_NUM_MESSAGES,
    COL_NUM_CHUNKS,
    COL_MESSAGE_START_TIME,
    COL_MESSAGE_END_TIME,
    COL_SCHEMAS,
    COL_CHANNELS,
    COL_CHUNKS,
    COL_ATTACHMENTS,
    COL_METADATA,
};

namespace
{

/// The times of MCAP are in nanoseconds.
constexpr UInt32 time_scale = 9;

const NamesAndTypes & getHeaderForMCAPMetadata()
{
    static const NamesAndTypes columns = []
    {
        const DataTypePtr string = make_intrusive<DataTypeString>();
        const DataTypePtr uint16 = make_intrusive<DataTypeUInt16>();
        const DataTypePtr uint64 = make_intrusive<DataTypeUInt64>();
        const DataTypePtr time = make_intrusive<DataTypeDateTime64>(time_scale);
        const DataTypePtr map = make_intrusive<DataTypeMap>(string, string);

        auto nullable = [](const DataTypePtr & type) -> DataTypePtr { return make_intrusive<DataTypeNullable>(type); };
        auto array_of_tuples = [](const DataTypes & types, const Strings & names) -> DataTypePtr
        {
            return make_intrusive<DataTypeArray>(make_intrusive<DataTypeTuple>(types, names));
        };

        NamesAndTypes res(magic_enum::enum_count<MCAPMetadataColumn>());
        res[COL_PROFILE] = {"profile", string};
        res[COL_LIBRARY] = {"library", string};
        res[COL_IS_TRUNCATED] = {"is_truncated", DataTypeFactory::instance().get("Bool")};
        res[COL_NUM_MESSAGES] = {"num_messages", nullable(uint64)};
        res[COL_NUM_CHUNKS] = {"num_chunks", nullable(make_intrusive<DataTypeUInt32>())};
        res[COL_MESSAGE_START_TIME] = {"message_start_time", nullable(time)};
        res[COL_MESSAGE_END_TIME] = {"message_end_time", nullable(time)};
        res[COL_SCHEMAS] = {"schemas", array_of_tuples({uint16, string, string, string}, {"id", "name", "encoding", "data"})};
        res[COL_CHANNELS] = {"channels", array_of_tuples(
            {uint16, string, uint16, string, string, map, nullable(uint64)},
            {"id", "topic", "schema_id", "schema_name", "message_encoding", "metadata", "num_messages"})};
        res[COL_CHUNKS] = {"chunks", array_of_tuples(
            {time, time, uint64, uint64, string, uint64, uint64, make_intrusive<DataTypeArray>(uint16)},
            {"message_start_time", "message_end_time", "offset", "length", "compression", "compressed_size", "uncompressed_size",
                "channel_ids"})};
        res[COL_ATTACHMENTS] = {"attachments", array_of_tuples(
            {string, string, time, uint64, uint64, uint64}, {"name", "media_type", "log_time", "data_size", "offset", "length"})};
        res[COL_METADATA] = {"metadata", array_of_tuples({string, map}, {"name", "metadata"})};
        return res;
    }();
    return columns;
}

MCAPMetadataColumn getColumnIdx(const String & name)
{
    const auto & columns = getHeaderForMCAPMetadata();
    const auto it = std::ranges::find(columns, name, &NameAndTypePair::name);
    if (it == columns.end())
        throw Exception(ErrorCodes::THERE_IS_NO_COLUMN, "Column '{}' is not presented in input data.", name);
    return static_cast<MCAPMetadataColumn>(it - columns.begin());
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
    return DecimalField<DateTime64>(mcapTimeToDateTime64(nanoseconds), time_scale);
}

struct MCAPHeader
{
    std::string_view profile;
    std::string_view library;
};

/// The strings live until the next read of the file.
MCAPHeader readHeader(MCAPFile & file)
{
    constexpr UInt64 first_read_size = 4096;
    MCAPRecordFields start(file.read({0, std::min(file.size(), first_read_size)}), "start of the file");
    checkMCAPMagic(start.take(mcap_magic.size()));
    const UInt64 size = mcap_record_header_size + start.readHeader().size;

    MCAPRecordFields fields(file.readRecord({mcap_magic.size(), size}, MCAPOpcode::Header), "Header record");
    const std::string_view profile = fields.readPrefixed();
    const std::string_view library = fields.readPrefixed();
    return {profile, library};
}

Array readMetadata(MCAPFile & file, const MCAPSummary & summary)
{
    Array res;
    for (const ByteRange & range : summary.metadata)
    {
        MCAPRecordFields fields(file.readRecord(range, MCAPOpcode::Metadata), "Metadata record");
        const std::string_view name = fields.readPrefixed();
        res.push_back(Tuple{toField(name), toField(fields.readMap())});
    }
    return res;
}

Array getSchemas(const MCAPSummary & summary)
{
    Array res;
    for (const auto & schema : summary.schemas)
        res.push_back(Tuple{schema.id, toField(schema.name), toField(schema.encoding), toField(schema.data)});
    return res;
}

Array getChannels(const MCAPSummary & summary)
{
    UnorderedMapWithMemoryTracking<UInt16, std::string_view> schema_names;
    for (const auto & schema : summary.schemas)
        schema_names.emplace(schema.id, schema.name);

    const auto & statistics = summary.statistics;
    /// A file without messages has no counts to write, and all of them are zero.
    const bool has_counts = statistics && (statistics->message_count == 0 || !statistics->channel_message_counts.empty());

    auto find_or = [](const auto & map, UInt16 id, auto default_value)
    {
        const auto it = map.find(id);
        return it == map.end() ? default_value : it->second;
    };

    Array res;
    for (const auto & channel : summary.channels)
        res.push_back(Tuple{
            channel.id, toField(channel.topic), channel.schema_id, toField(find_or(schema_names, channel.schema_id, std::string_view{})),
            toField(channel.message_encoding), toField(channel.metadata),
            has_counts ? Field(find_or(statistics->channel_message_counts, channel.id, UInt64{0})) : Field()});
    return res;
}

Array getAttachments(const MCAPSummary & summary)
{
    Array res;
    for (const auto & attachment : summary.attachments)
        res.push_back(Tuple{
            toField(attachment.name), toField(attachment.media_type), toTimeField(attachment.log_time),
            attachment.data_size, attachment.range.offset, attachment.range.size});
    return res;
}

/// A long recording has many thousands of chunks, so they are inserted without a `Field` for each value.
void insertChunks(IColumn & column, const MCAPSummary & summary)
{
    auto & chunks = assert_cast<ColumnArray &>(column);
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
        offset.push_back(index.range.offset);
        length.push_back(index.range.size);
        compression.insertData(index.compression.data(), index.compression.size());
        compressed_size.push_back(index.compressed_size);
        uncompressed_size.push_back(index.uncompressed_size);
        channel_id.insert(index.channel_ids.begin(), index.channel_ids.end());
        channel_ids.getOffsets().push_back(channel_id.size());
    }
    chunks.getOffsets().push_back(summary.chunks.size());
}

void insertValue(IColumn & to, MCAPMetadataColumn column, MCAPFile & file, const MCAPSummary & summary)
{
    const auto & statistics = summary.statistics;
    const bool has_messages = statistics && statistics->message_count != 0;

    switch (column)
    {
        case COL_PROFILE:
            to.insert(toField(readHeader(file).profile));
            break;
        case COL_LIBRARY:
            to.insert(toField(readHeader(file).library));
            break;
        case COL_IS_TRUNCATED:
            to.insert(summary.is_file_truncated);
            break;
        case COL_NUM_MESSAGES:
            to.insert(statistics ? Field(statistics->message_count) : Field());
            break;
        case COL_NUM_CHUNKS:
            to.insert(statistics ? Field(statistics->chunk_count) : Field());
            break;
        case COL_MESSAGE_START_TIME:
            to.insert(has_messages ? toTimeField(statistics->message_start_time) : Field());
            break;
        case COL_MESSAGE_END_TIME:
            to.insert(has_messages ? toTimeField(statistics->message_end_time) : Field());
            break;
        case COL_SCHEMAS:
            to.insert(getSchemas(summary));
            break;
        case COL_CHANNELS:
            to.insert(getChannels(summary));
            break;
        case COL_CHUNKS:
            insertChunks(to, summary);
            break;
        case COL_ATTACHMENTS:
            to.insert(getAttachments(summary));
            break;
        case COL_METADATA:
            to.insert(readMetadata(file, summary));
            break;
    }
}

}

MCAPMetadataInputFormat::MCAPMetadataInputFormat(ReadBuffer & in_, SharedHeader header_, const FormatSettings & format_settings_)
    : IInputFormat(std::move(header_), &in_)
    , format_settings(format_settings_)
    , block_missing_values(getPort().getHeader().columns())
{
    for (const auto & name : getPort().getHeader().getNames())
        requested_columns.push_back(getColumnIdx(name));
}

Chunk MCAPMetadataInputFormat::read()
{
    if (done)
        return {};
    done = true;

    auto file = format_settings.seekable_read ? MCAPFile::tryOpen(*in) : std::nullopt;
    if (!file)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED,
            "The MCAPMetadata format reads the end of a file, so it needs an input of a known size that supports seek "
            "and the setting `input_format_allow_seeks`");

    const bool with_chunks = std::ranges::contains(requested_columns, COL_CHUNKS);
    const MCAPSummary summary = readMCAPSummary(*file, with_chunks, format_settings.mcap.allow_truncated_file);

    const RequestedTypeCastSettings cast_settings = getMCAPCastSettings(format_settings);
    BlockMissingValues * missing_values = format_settings.defaults_for_omitted_fields ? &block_missing_values : nullptr;

    const auto & header = getPort().getHeader();
    Columns columns;
    columns.reserve(requested_columns.size());
    for (size_t i = 0; i < requested_columns.size(); ++i)
    {
        const auto & type = getHeaderForMCAPMetadata()[requested_columns[i]].type;
        auto column = type->createColumn();
        insertValue(*column, requested_columns[i], *file, summary);

        const auto & requested = header.getByPosition(i);
        ColumnWithTypeAndName res(std::move(column), type, requested.name);
        castColumnToRequestedType(res, requested.type, cast_settings, i, missing_values);
        columns.push_back(std::move(res.column));
    }
    return Chunk(std::move(columns), 1);
}

NamesAndTypesList MCAPMetadataSchemaReader::readSchema()
{
    const auto & columns = getHeaderForMCAPMetadata();
    return {columns.begin(), columns.end()};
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

The `MCAPMetadata` format reads the metadata of [MCAP](https://mcap.dev) files and returns one row per file.
MCAP is a container for timestamped messages. ROS 2 and Foxglove use it to record the data of robots.

Use the format to see what a recording contains, or to build a catalog of the recordings in a bucket.
The format does not read the messages, use the [MCAP](/reference/formats/MCAP) format for them. The metadata comes from the summary section at the end of a file, so even a very large file usually takes only a few small requests.

The summary section is optional. If a file has no summary section, or has only a part of it, the missing counts and times are `NULL` and the missing arrays are empty.

A damaged file causes an exception, which stops a query that reads many files. An [S3Queue](/reference/engines/table-engines/integrations/s3queue) table marks such a file as `Failed` and loads the other files. The format does not verify the checksum of the summary section, and reads the start of a file only for the `profile` and `library` columns, so it does not find all damage.

The input must support seek, for example a local file, an object in an object storage, or a URL of a server that supports range requests. A pipe and a compressed file, such as `.mcap.gz`, are not supported.

## Columns {#columns}

- `profile` (`String`) - conventions that the writer follows, for example `ros2`
- `library` (`String`) - name and version of the library that wrote the file
- `is_truncated` (`Bool`) - whether the file has no end, for example because the recording was interrupted. Such a file causes an exception if the setting `input_format_mcap_allow_truncated_file` is disabled
- `num_messages` (`Nullable(UInt64)`) - number of messages
- `num_chunks` (`Nullable(UInt32)`) - number of chunks
- `message_start_time`, `message_end_time` (`Nullable(DateTime64(9))`) - time when the first and the last message were recorded, `NULL` if there are no messages
- `schemas` - types of the messages:
  - `id` (`UInt16`) - identifier of the schema in the file
  - `name` (`String`) - for example `sensor_msgs/msg/Imu`
  - `encoding` (`String`) - encoding of `data`, for example `ros2msg`, `protobuf` or `jsonschema`
  - `data` (`String`) - the schema itself
- `channels` - streams of messages:
  - `id` (`UInt16`) - identifier of the channel in the file
  - `topic` (`String`) - for example `/imu/data`
  - `schema_id` (`UInt16`) - identifier of the schema of the messages, `0` if they have no schema
  - `schema_name` (`String`) - name of that schema
  - `message_encoding` (`String`) - for example `cdr` (ROS 2), `protobuf` or `json`
  - `metadata` (`Map(String, String)`) - key-value pairs that the writer added to the channel
  - `num_messages` (`Nullable(UInt64)`) - number of messages, `NULL` if the writer did not count them for each channel
- `chunks` - blocks of messages, usually compressed. A program can use their places to download only a part of a recording. They are most of the metadata of a long recording, so select this column only if you need it:
  - `message_start_time`, `message_end_time` (`DateTime64(9)`) - time when the first and the last message of the chunk were recorded
  - `offset`, `length` (`UInt64`) - place of the chunk in the file, in bytes
  - `compression` (`String`) - `zstd`, `lz4`, or empty for no compression
  - `compressed_size`, `uncompressed_size` (`UInt64`) - size of the content of the chunk, in bytes
  - `channel_ids` (`Array(UInt16)`) - channels that can have messages in the chunk, empty if the writer did not list them
- `attachments` - files inside the recording, for example a calibration:
  - `name`, `media_type` (`String`) - for example `calibration.yaml` and `text/plain`
  - `log_time` (`DateTime64(9)`) - time when the attachment was recorded
  - `data_size` (`UInt64`) - size of the attachment, in bytes
  - `offset`, `length` (`UInt64`) - place of the attachment record in the file, in bytes
- `metadata` - named sets of key-value pairs, for example the robot and the version of its software:
  - `name` (`String`)
  - `metadata` (`Map(String, String)`)

MCAP stores a time as a number of nanoseconds and leaves the epoch to the writer. The format assumes the Unix epoch.

## Example usage {#example-usage}

List the topics of a recording:

```sql title="Query"
SELECT channel.topic AS topic, channel.schema_name AS schema_name, channel.num_messages AS num_messages
FROM file('recording.mcap', MCAPMetadata)
ARRAY JOIN channels AS channel
```

```text title="Response"
┌─topic───────────────┬─schema_name────────────┬─num_messages─┐
│ /camera/front/image │ sensor_msgs/msg/Image  │        18000 │
│ /imu/data           │ sensor_msgs/msg/Imu    │        60000 │
│ /tf                 │ tf2_msgs/msg/TFMessage │        30000 │
└─────────────────────┴────────────────────────┴──────────────┘
```

Build a catalog of the recordings in a bucket, with one row for each topic of a file. `LEFT ARRAY JOIN` keeps the files without topics. The query mostly waits for the storage, so for thousands of files use more threads than CPU cores:

```sql title="Query"
CREATE TABLE recordings
ENGINE = MergeTree
ORDER BY (schema_name, topic)
AS SELECT
    _path AS path,
    channel.topic AS topic,
    channel.schema_name AS schema_name,
    channel.num_messages AS num_messages,
    message_start_time AS start_time,
    message_end_time AS end_time
FROM s3('https://bucket.s3.amazonaws.com/recordings/**/*.mcap', MCAPMetadata)
LEFT ARRAY JOIN channels AS channel
SETTINGS max_threads = 128
```

Find the recordings of a time range that have IMU data. The names of the topics differ between robots, but the names of the schemas are usually standard:

```sql title="Query"
SELECT path, topic, num_messages
FROM recordings
WHERE schema_name = 'sensor_msgs/msg/Imu' AND start_time < '2026-12-01 09:40:00' AND end_time >= '2026-12-01 09:35:00'
```

```text title="Response"
┌─path───────────────────────────┬─topic─────┬─num_messages─┐
│ bucket/recordings/drive_1.mcap │ /imu/data │        60000 │
└────────────────────────────────┴───────────┴──────────────┘
```

Read the messages of these recordings. Only the files that the subquery returns are opened:

```sql title="Query"
SELECT topic, count() AS num_messages
FROM s3('https://bucket.s3.amazonaws.com/recordings/**/*.mcap', MCAP)
WHERE schema_name = 'sensor_msgs/msg/Imu' AND log_time >= '2026-12-01 09:35:00' AND log_time < '2026-12-01 09:40:00'
    AND _path IN
    (
        SELECT path
        FROM recordings
        WHERE schema_name = 'sensor_msgs/msg/Imu' AND start_time < '2026-12-01 09:40:00' AND end_time >= '2026-12-01 09:35:00'
    )
GROUP BY topic
```

```text title="Response"
┌─topic─────┬─num_messages─┐
│ /imu/data │        30000 │
└───────────┴──────────────┘
```

To load the new recordings as they appear, use an [S3Queue](/reference/engines/table-engines/integrations/s3queue) table and a materialized view. The queue also loads the files that are already in the bucket, so start with an empty `recordings` table. By default it remembers only the last 1000 files and loads the older ones again, so set `tracked_files_limit` to more than the number of files in the bucket. The `_path` column of the queue does not have the name of the bucket, and the view adds it:

```sql title="Query"
CREATE TABLE recordings_queue
(
    channels Array(Tuple(topic String, schema_name String, num_messages Nullable(UInt64))),
    message_start_time Nullable(DateTime64(9)),
    message_end_time Nullable(DateTime64(9))
)
ENGINE = S3Queue('https://bucket.s3.amazonaws.com/recordings/**/*.mcap', 'MCAPMetadata')
SETTINGS mode = 'unordered', tracked_files_limit = 1000000;

CREATE MATERIALIZED VIEW recordings_view TO recordings AS
SELECT
    concat('bucket/', _path) AS path,
    channel.topic AS topic,
    channel.schema_name AS schema_name,
    channel.num_messages AS num_messages,
    message_start_time AS start_time,
    message_end_time AS end_time
FROM recordings_queue
LEFT ARRAY JOIN channels AS channel;
```

## Format settings {#format-settings}

| Setting | Description | Default |
|---------|-------------|---------|
| `input_format_mcap_allow_truncated_file` | Read a file that is truncated, for example because the recording was interrupted. Its `is_truncated` is `true`, its counts and times are `NULL`, and its arrays are empty. The [MCAP](/reference/formats/MCAP) format reads its messages up to the place where it ends. If the setting is disabled, such a file causes an exception. | `false` |
)DOCS_MD"});
}

void registerMCAPMetadataSchemaReader(FormatFactory & factory);
void registerMCAPMetadataSchemaReader(FormatFactory & factory)
{
    factory.registerExternalSchemaReader("MCAPMetadata", [](const FormatSettings &)
    {
        return std::make_shared<MCAPMetadataSchemaReader>();
    });
    /// The cached number of rows of a truncated file is only for the same value of the setting.
    factory.registerAdditionalInfoForSchemaCacheGetter("MCAPMetadata", [](const FormatSettings & settings)
    {
        return fmt::format("allow_truncated_file={}", settings.mcap.allow_truncated_file);
    });
}

}
