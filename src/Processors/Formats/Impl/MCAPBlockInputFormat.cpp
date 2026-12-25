#include <Processors/Formats/Impl/MCAPBlockInputFormat.h>

#include <Common/CurrentThread.h>
#include <Common/ProfileEvents.h>
#include <Common/setThreadName.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatParserSharedResources.h>
#include <IO/SeekableReadBuffer.h>
#include <IO/SharedThreadPools.h>
#include <IO/WithFileSize.h>
#include <Processors/Formats/Impl/MCAPColumns.h>
#include <Processors/Formats/Impl/MCAPSummary.h>

namespace ProfileEvents
{
    extern const Event MCAPPrunedChunks;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int EMPTY_DATA_PASSED;
}

MCAPBlockInputFormat::MCAPBlockInputFormat(
    ReadBuffer & in_,
    SharedHeader header_,
    const FormatSettings & format_settings_,
    bool is_remote_fs_,
    FormatParserSharedResourcesPtr parser_shared_resources_,
    FormatFilterInfoPtr format_filter_info_)
    : IInputFormat(std::move(header_), &in_)
    , format_settings(format_settings_)
    , is_remote_fs(is_remote_fs_)
    , parser_shared_resources(std::move(parser_shared_resources_))
    , format_filter_info(std::move(format_filter_info_))
{
}

/// The number of messages of the topic, or of the whole file if it is empty. Returns nothing if the statistics do not have it.
static std::optional<UInt64> getNumMessages(const MCAPSummary & summary, const String & topic)
{
    const auto & statistics = summary.statistics;
    if (!statistics || topic.empty())
        return statistics ? std::optional(statistics->message_count) : std::nullopt;

    UInt64 num_messages = 0;
    UInt64 num_messages_of_topic = 0;
    for (const auto & channel : summary.channels)
    {
        const auto count = statistics->channel_message_counts.find(channel.id);
        if (count == statistics->channel_message_counts.end())
            continue;
        num_messages += count->second;
        if (std::string_view(channel.topic) == topic)
            num_messages_of_topic += count->second;
    }

    /// The writer did not count the messages of each channel, or the summary section does not have all the channels.
    if (num_messages != statistics->message_count)
        return std::nullopt;
    return num_messages_of_topic;
}

void MCAPBlockInputFormat::open()
{
    size_t file_size = 0;
    auto * seekable_in = tryGetSeekableMCAPInput(*in, format_settings, file_size);
    std::optional<MCAPSummary> summary;
    if (seekable_in)
        summary = readMCAPSummary(*seekable_in, file_size, /* with_chunk_indexes = */ !need_only_count, format_settings.mcap.allow_truncated_file);

    if (summary && need_only_count)
    {
        rows_to_count = getNumMessages(*summary, format_settings.mcap.topic);
        if (rows_to_count)
            return;
    }

    const auto & header = getPort().getHeader();
    filter.emplace(header, format_settings, format_filter_info.get());
    builder.emplace(header, channels, format_settings, format_filter_info.get());

    if (summary && !need_only_count && hasAllMCAPChunksAndChannels(*summary) && openParts(*seekable_in, *summary))
        return;

    if (seekable_in)
        seekToMCAPRange(*seekable_in, 0, file_size);
    file_reader.emplace(*in, format_settings.mcap.verify_checksums, format_settings.mcap.allow_truncated_file);
}

bool MCAPBlockInputFormat::openParts(SeekableReadBuffer & seekable_in, MCAPSummary & summary)
{
    for (const auto & schema : summary.schemas)
        channels.addSchema(schema);
    /// A channel without its schema has no messages, see `hasAllMCAPChunksAndChannels`.
    for (const auto & channel : summary.channels)
        if (channels.hasSchema(channel.schema_id))
            channels.addChannel(channel);
    filter->update(channels);

    auto plan = planMCAPRead(
        summary,
        [&](const MCAPChunkIndex & chunk) { return filter->isChunkNeeded(chunk, channels); },
        format_settings.mcap.use_message_index && builder->needsOnlyChannelAndLogTime(),
        is_remote_fs);
    if (!plan)
        return false;
    ProfileEvents::increment(ProfileEvents::MCAPPrunedChunks, plan->num_pruned_chunks);

    parser_shared_resources->initOnce([&]
    {
        if (parser_shared_resources->max_parsing_threads <= 1)
            parser_shared_resources->parsing_runner.initManual();
        else
            parser_shared_resources->parsing_runner.initThreadPool(
                getFormatParsingThreadPool().get(), parser_shared_resources->max_parsing_threads, ThreadName::MCAP_DECODER, CurrentThread::getGroup());
    });

    builder->update();
    parts_reader.emplace(
        seekable_in, std::move(summary.tail), std::move(plan->parts), channels, *filter, *builder,
        format_settings.mcap.verify_checksums, *parser_shared_resources, [this] { return isCancelled(); });
    return true;
}

bool MCAPBlockInputFormat::readBlockFromStart(MCAPBlock & block)
{
    if (!rest_messages.empty())
    {
        if (need_only_count)
        {
            block = {};
            block.chunk = getChunkForCount(rest_messages.size());
            block.num_messages = rest_messages.size();
            rest_messages = {};
        }
        else
        {
            block = builder->build(rest_messages, decoders);
        }
        return true;
    }

    const size_t offset = getDataOffsetMaybeCompressed(*in);
    if (!file_reader->read(records))
        return false;

    messages.clear();
    readMCAPMessagesAndChannels({records.data(), records.size()}, channels, *filter, messages);
    builder->update();
    rest_messages = {messages.data(), messages.size()};
    block = {};
    block.num_bytes = getDataOffsetMaybeCompressed(*in) - offset;
    return true;
}

bool MCAPBlockInputFormat::readBlock(MCAPBlock & block)
{
    return parts_reader ? parts_reader->read(block) : readBlockFromStart(block);
}

Chunk MCAPBlockInputFormat::read()
{
    if (!is_open)
    {
        open();
        is_open = true;
    }

    num_rows_read = 0;
    num_bytes_read = 0;
    if (rows_to_count)
    {
        num_rows_read = std::exchange(*rows_to_count, 0);
        return num_rows_read ? getChunkForCount(num_rows_read) : Chunk{};
    }

    MCAPBlock block;
    while (!isCancelled() && readBlock(block))
    {
        num_rows_read += block.num_messages;
        num_bytes_read += block.num_bytes;
        if (block.chunk.hasRows())
            return std::move(block.chunk);
    }
    return {};
}

void MCAPBlockInputFormat::resetReadBuffer()
{
    /// Its jobs read the buffer.
    parts_reader.reset();
    IInputFormat::resetReadBuffer();
}

MCAPSchemaReader::MCAPSchemaReader(ReadBuffer & in_, const FormatSettings & format_settings_)
    : ISchemaReader(in_)
    , format_settings(format_settings_)
{
}

MCAPChannels MCAPSchemaReader::readChannels()
{
    MCAPChannels channels;
    size_t file_size = 0;
    if (auto * seekable_in = tryGetSeekableMCAPInput(in, format_settings, file_size))
    {
        const MCAPSummary summary
            = readMCAPSummary(*seekable_in, file_size, /* with_chunk_indexes = */ false, format_settings.mcap.allow_truncated_file);
        for (const auto & schema : summary.schemas)
            channels.addSchema(schema);
        for (const auto & channel : summary.channels)
            if (channels.hasSchema(channel.schema_id))
                channels.addChannel(channel);
        if (summary.statistics && channels.size() >= summary.statistics->channel_count)
            return channels;
        seekToMCAPRange(*seekable_in, 0, file_size);
    }

    MCAPFileReader file_reader(in, format_settings.mcap.verify_checksums, format_settings.mcap.allow_truncated_file);
    MCAPFilter filter({}, format_settings, nullptr);
    PaddedPODArray<char> records;
    MCAPMessages messages;
    while (messages.empty() && file_reader.read(records))
        readMCAPMessagesAndChannels({records.data(), records.size()}, channels, filter, messages);
    return channels;
}

DataTypePtr MCAPSchemaReader::readMessageType()
{
    const String & topic = format_settings.mcap.topic;
    const MCAPChannels channels = readChannels();

    DataTypePtr type;
    bool has_topic = false;
    for (size_t i = 0; i < channels.size(); ++i)
    {
        const auto & channel = channels.getChannel(i);
        if (std::string_view(channel.topic) != topic)
            continue;

        /// Several publishers of one topic can have different schemas.
        const DataTypePtr channel_type = getMCAPMessageType(channel, channels.getSchema(i), format_settings);
        if (!channel_type || (has_topic && !type->equals(*channel_type)))
            return nullptr;
        type = channel_type;
        has_topic = true;
    }

    /// The topic can be in the next file.
    if (!has_topic)
        throw Exception(ErrorCodes::EMPTY_DATA_PASSED,
            "MCAP file has no topic '{}', which the setting `input_format_mcap_topic` selects", topic);
    return type;
}

NamesAndTypesList MCAPSchemaReader::readSchema()
{
    const DataTypePtr message_type = format_settings.mcap.topic.empty() ? nullptr : readMessageType();

    NamesAndTypesList res;
    for (const auto & column : getMCAPColumns())
    {
        if (!message_type)
            res.push_back(column);
        else if (column.name == getMCAPColumn(MCAPColumn::Message).name)
            res.emplace_back(column.name, message_type);
        /// The arrays are all in the columns of the message.
        else if (column.name != getMCAPColumn(MCAPColumn::MessageOmittedPaths).name)
            res.push_back(column);
    }
    return res;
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
           FormatParserSharedResourcesPtr parser_shared_resources,
           FormatFilterInfoPtr format_filter_info) -> InputFormatPtr
        {
            return std::make_shared<MCAPBlockInputFormat>(
                buf, std::make_shared<const Block>(sample), settings, is_remote_fs, std::move(parser_shared_resources), std::move(format_filter_info));
        });
    factory.markFormatSupportsSubsetOfColumns("MCAP");
    factory.registerPrewhereSupportChecker("MCAP", [](const FormatSettings &) { return true; });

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

There are three ways to read the messages:

- With the setting `input_format_mcap_topic` the format reads one topic, and
  the `message` column has the fields of its messages with their own types, see
  [Messages of one topic](#messages-of-one-topic). It is the fastest way.
- Without the setting the `message` column has the messages of all the topics
  as `JSON` objects, see [Messages of all topics](#messages-of-all-topics).
- The `data` column has the bytes of a message as they are in the file. The
  `message_encoding` column names their encoding, and the `schema_name`,
  `schema_encoding` and `schema_data` columns hold the schema that describes
  them.

The [MCAPMetadata](/reference/formats/MCAPMetadata) format reads the metadata
of a file, such as its channels and the time range of its messages, without
the messages.

<Note>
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
| `message` | `Nullable(JSON)` or `Tuple` | The message decoded by the schema of its channel. `NULL` if the format does not decode its encoding |
| `message_omitted_paths` | `Array(String)` | Paths of the arrays that the JSON object in `message` does not have because of their size, see [Messages of all topics](#messages-of-all-topics) |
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
schemas are listed in the MCAP specification. The format decodes these messages:

| `message_encoding` | `schema_encoding` | Messages |
|--------------------|-------------------|----------|
| `json` | any | JSON objects |
| `cdr` | `ros2msg` | ROS 2 messages. The schema is the text of the `.msg` files |
| `protobuf` | `protobuf` | Protobuf messages. The schema is a binary `FileDescriptorSet` |

A ROS 2 message whose type has a `wstring` field or that is not in the plain CDR
encoding is not decoded. A message that is damaged is an error. The messages are
decoded only if a query uses the `message` or the `message_omitted_paths` column.

## Messages of one topic {#messages-of-one-topic}

The setting `input_format_mcap_topic` selects a topic. The format then reads only
its messages, and the schema inference takes the type of the `message` column
from the schema of the topic:

```sql title="Query"
SELECT log_time, message.header.frame_id, message.linear_acceleration.z
FROM file('recording.mcap', MCAP)
ORDER BY log_time
LIMIT 3
SETTINGS input_format_mcap_topic = '/imu'
```

Only the fields that the query uses are decoded. Arrays have all their elements,
also the bytes of an image or of a point cloud.

| Field | Type |
|-------|------|
| A number, a boolean, a string of ROS 2 or of Protobuf, `bytes` of Protobuf | The same type in ClickHouse, such as `Float64`, `Bool` or `String` |
| `builtin_interfaces/Time` of ROS 2, `google.protobuf.Timestamp` | `DateTime64(9)` |
| A nested message | `Tuple` with the names of its fields |
| An array, a `repeated` field | `Array` |
| A `map` of Protobuf | `Map` |
| An `enum` of Protobuf | `LowCardinality(String)` with the name of the value |
| `number`, `boolean`, `string` of a JSON Schema | `Float64`, `Bool`, `String` |
| `integer` of a JSON Schema | `Int64`, or `UInt64` if its `minimum` is not negative |
| `object`, `array` of a JSON Schema | `Tuple`, `Array` |
| A value of a JSON Schema that can have several types or that contains itself | `String` with the text of the JSON value |

A field that a message can leave out is `Nullable`: an `optional` field of
Protobuf, the fields of a nested Protobuf message, a property of a JSON Schema
that is not `required` or that can be `null`. The setting
`schema_inference_make_columns_nullable` changes it. An extension of Protobuf has
its full name in brackets, such as ``message.`[package.name]` ``. The type does not
have the groups of Protobuf and a message type inside of itself. If the schema
does not tell the fields of the messages, for example for a JSON topic without a
schema, the `message` column has the type `Nullable(JSON)`.

A field of a JSON message is found by its path: `message.cpu.user` is the field
`user` of the object `cpu`, and it is also a field with the name `cpu.user`. If a
message has both of them, a query of the path is an error, and a query of the
whole `message` returns both.

A type in the structure of the table function works in the same way without the
setting. It can have any fields of the messages with other types, and it can be
used for several topics. A field that a message does not have gets the default
value, and a nested message that is not there is `NULL` in a `Nullable(Tuple)`:

```sql title="Query"
SELECT topic, avg(message.x) AS x, avg(message.y) AS y
FROM file('recording.mcap', MCAP, 'topic String, message Tuple(x Float64, y Float32)')
WHERE topic IN ('/imu', '/pose')
GROUP BY topic
ORDER BY topic
```

```text title="Response"
┌─topic─┬────x─┬─────y─┐
│ /imu  │ 1.35 │ -13.5 │
│ /pose │ 14.5 │  7.25 │
└───────┴──────┴───────┘
```

Each subquery can have its own topic, for example to join two topics by time.
Each message of `/pose` gets the last message of `/imu` before it, if it is at
most 5 milliseconds older:

```sql title="Query"
SELECT
    pose.log_time,
    pose.message.z AS z,
    imu.message.x AS x,
    age('ms', imu.log_time, pose.log_time) AS lag_ms
FROM (SELECT _file, log_time, message FROM file('recording.mcap', MCAP) SETTINGS input_format_mcap_topic = '/pose') AS pose
ASOF JOIN (SELECT _file, log_time, message FROM file('recording.mcap', MCAP) SETTINGS input_format_mcap_topic = '/imu') AS imu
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

## Messages of all topics {#messages-of-all-topics}

Without the setting `input_format_mcap_topic` the `message` column has the
messages as `JSON` objects, so one query can read topics with different schemas.
The fields of a message are paths of the object:

```sql title="Query"
SELECT topic, log_time, message.x, message.y
FROM file('recording.mcap', MCAP)
WHERE topic IN ('/imu', '/pose')
ORDER BY log_time
LIMIT 2
```

```text title="Response"
┌─topic─┬──────────────────────log_time─┬─message.x─┬─message.y─┐
│ /imu  │ 2026-01-01 00:00:00.000000000 │ 0         │ 0         │
│ /pose │ 2026-01-01 00:00:00.001000000 │ 1         │ 0.5       │
└───────┴───────────────────────────────┴───────────┴───────────┘
```

A path has the type `Dynamic`, so a function that needs a number needs a
conversion, such as `message.x::Float64`. A path that the message does not have
is `NULL`. A nested message as a whole is read with the `^` prefix, such as
`message.^header`. With the type `String` for the `message` column in the
structure of the table function, it has the JSON object as text.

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
- JSON messages are taken as they are. A JSON message that is not an object is
  `NULL`.

## Reading a part of a file {#reading-a-part-of-a-file}

The summary section at the end of a file has the time range and the channels of
every chunk. The format uses it to read less:

- It does not read the chunks that cannot have messages for the query. A chunk is
  skipped if its time range does not match the condition on `log_time`, or if the
  setting `input_format_mcap_topic` and the condition on the columns of a channel
  (`topic`, `channel_id`, `channel_metadata`, `message_encoding`, `schema_name`,
  `schema_encoding`, `schema_data`, `schema_id`) reject all its channels.
- It does not decode the messages that the condition on the other columns
  rejects. ClickHouse moves such a condition to `PREWHERE`, and then the columns
  that it does not need are made only for the rows that pass. A condition on a
  field of a message, such as `message.x > 1`, is checked after the read.
- If a query needs only the `log_time` column and the columns of a channel, it
  reads the *message indexes* instead of the chunks, if it is less work. A
  message index has the time and the channel of every message of a chunk. For a
  file with large messages, such as images, it is a small part of the file. The
  checksums of the chunks are not verified then.
- `SELECT count()` without a condition takes the number of messages from the
  statistics in the summary section.

For this the input must support seek, and the summary section must have
statistics, the index of every chunk, and the channels and schemas of all the
messages. The parts of such a file are read, decompressed and decoded in
`max_parsing_threads` threads. The rows stay in the order of the file. Another
file, or a stream, is read from its start to its end in one thread.

A query reads `max_threads` files at the same time. If it reads thousands of
small files from an object storage, it mostly waits for the storage, so it is
faster with more threads than CPU cores, for example with `max_threads = 128`.
The setting `max_threads_min_free_memory_per_thread` can lower this number.

The profile events `MCAPReadChunks`, `MCAPPrunedChunks` and
`MCAPReadMessageIndexes` count the chunks that were read, that were skipped, and
whose message index was read instead.

Some writers list every channel of the file in the index of every chunk. Then
a condition on a channel does not skip chunks, and only a condition on
`log_time` does.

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

Store the messages of one topic of many files in a table with a column for each
field:

```sql title="Query"
CREATE TABLE imu
ENGINE = MergeTree
ORDER BY (file, log_time)
AS SELECT _file AS file, log_time, message.*
FROM file('recordings/*.mcap', MCAP)
SETTINGS input_format_mcap_topic = '/imu';
```

Store the messages of all the topics:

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
| `input_format_mcap_topic` | Read only the messages of this topic, and give the `message` column the type of its schema, see [Messages of one topic](#messages-of-one-topic). An empty string means all the topics. | |
| `input_format_mcap_max_block_size` | The maximum number of messages (rows) in one block. | `65409` |
| `input_format_mcap_prefer_block_bytes` | A block is finished once its messages have this many bytes, even if it has fewer than `input_format_mcap_max_block_size` rows. It limits the memory of a block for files with large messages, such as images. The bytes of a message count for each of the columns that are made from it, and four times for its text as JSON. Each row also counts the fixed size of the types of its columns, and the values of its channel in the columns that are not `LowCardinality`. `0` disables the limit. | `16744704` |
| `input_format_mcap_verify_checksums` | Verify the checksums of the chunks. A chunk whose checksum does not match is an error. | `1` |
| `input_format_mcap_filter_push_down` | Use the condition of the query to skip chunks and messages, see [Reading a part of a file](#reading-a-part-of-a-file). | `1` |
| `input_format_mcap_use_message_index` | Read the message indexes of a file instead of its chunks when a query needs only the time and the channel of the messages, see [Reading a part of a file](#reading-a-part-of-a-file). | `1` |
| `input_format_mcap_max_array_size_in_message` | The largest array in a JSON object of the `message` column. A larger array is `NULL`, see [Messages of all topics](#messages-of-all-topics). | `4096` |
| `input_format_mcap_allow_truncated_file` | Read a file that ends before its Footer record up to the place where it ends. Without the setting such a file is an error. | `0` |
)DOCS_MD"});
}

void registerMCAPSchemaReader(FormatFactory & factory);
void registerMCAPSchemaReader(FormatFactory & factory)
{
    factory.registerSchemaReader(
        "MCAP",
        [](ReadBuffer & buf, const FormatSettings & settings)
        {
            return std::make_shared<MCAPSchemaReader>(buf, settings);
        });
    factory.registerAdditionalInfoForSchemaCacheGetter("MCAP", [](const FormatSettings & settings)
    {
        return fmt::format(
            "topic={}, allow_truncated_file={}, schema_inference_make_columns_nullable={}",
            settings.mcap.topic, settings.mcap.allow_truncated_file, settings.schema_inference_make_columns_nullable);
    });
}

}
