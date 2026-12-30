#include <Processors/Formats/Impl/MCAPBlockInputFormat.h>

#include <Common/CurrentThread.h>
#include <Common/ProfileEvents.h>
#include <Common/setThreadName.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatParserSharedResources.h>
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
    for (const auto & [id, channel] : summary.channels)
    {
        const auto count = statistics->channel_message_counts.find(id);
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

static void addChannels(const MCAPSummary & summary, MCAPChannels & channels)
{
    for (const auto & [_, schema] : summary.schemas)
        channels.addSchema(schema);
    /// A channel without its schema has no messages, see `hasAllMCAPChannels`.
    for (const auto & [_, channel] : summary.channels)
        if (channels.hasSchema(channel.schema_id))
            channels.addChannel(channel);
}

void MCAPBlockInputFormat::open()
{
    auto file = format_settings.seekable_read ? MCAPFile::tryOpen(*in) : std::nullopt;
    std::optional<MCAPSummary> summary;
    if (file)
        summary = readMCAPSummary(*file, /* with_chunks = */ !need_only_count, format_settings.mcap.allow_truncated_file);

    if (summary && need_only_count)
    {
        rows_to_count = getNumMessages(*summary, format_settings.mcap.topic);
        if (rows_to_count)
            return;
    }

    const auto & header = getPort().getHeader();
    filter.emplace(header, format_settings, format_filter_info.get());
    builder.emplace(header, channels, format_settings);

    if (summary && !need_only_count && hasAllMCAPChunksAndChannels(*summary) && openParts(*file, *summary))
        return;

    if (file)
        file->rewind();
    sequential_reader.emplace(*in, format_settings.mcap.verify_checksums, format_settings.mcap.allow_truncated_file);
}

bool MCAPBlockInputFormat::openParts(MCAPFile & file, const MCAPSummary & summary)
{
    addChannels(summary, channels);
    filter->update(channels);

    auto plan = planMCAPRead(
        summary,
        [&](const MCAPChunkIndex & chunk) { return filter->isChunkNeeded(chunk, channels); },
        builder->needsOnlyChannelAndLogTime(),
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
        std::move(file), std::move(plan->parts), channels, *filter, *builder,
        format_settings.mcap.verify_checksums, *parser_shared_resources, [this] { return isCancelled(); });
    return true;
}

bool MCAPBlockInputFormat::readBlockFromStart(Chunk & block)
{
    if (!rest_messages.empty())
    {
        if (need_only_count)
        {
            block = getChunkForCount(rest_messages.size());
            rest_messages = {};
        }
        else
        {
            block = builder->build(rest_messages, decoders);
        }
        return true;
    }

    const size_t offset = getDataOffsetMaybeCompressed(*in);
    if (!sequential_reader->read(records))
        return false;

    messages.clear();
    readMCAPMessagesAndChannels({records.data(), records.size()}, channels, *filter, messages);
    builder->update();
    rest_messages = {messages.data(), messages.size()};
    block = {};
    num_bytes_read += getDataOffsetMaybeCompressed(*in) - offset;
    return true;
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

    Chunk block;
    while (!isCancelled() && (parts_reader ? parts_reader->read(block, num_bytes_read) : readBlockFromStart(block)))
    {
        if (block.hasRows())
        {
            num_rows_read = block.getNumRows();
            return block;
        }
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
    if (auto file = format_settings.seekable_read ? MCAPFile::tryOpen(in) : std::nullopt)
    {
        const MCAPSummary summary = readMCAPSummary(*file, /* with_chunks = */ false, format_settings.mcap.allow_truncated_file);
        if (hasAllMCAPChannels(summary))
        {
            addChannels(summary, channels);
            return channels;
        }
        file->rewind();
    }

    MCAPSequentialReader reader(in, format_settings.mcap.verify_checksums, format_settings.mcap.allow_truncated_file);
    MCAPFilter filter({}, format_settings, nullptr);
    PaddedPODArray<char> records;
    MCAPMessages messages;
    /// A channel can start at any place of the file.
    while (reader.read(records))
    {
        messages.clear();
        readMCAPMessagesAndChannels({records.data(), records.size()}, channels, filter, messages);
    }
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

    factory.setDocumentation("MCAP", Documentation{
        .description = R"DOCS_MD(
| Input | Output  | Alias |
|-------|---------|-------|
| ✔     | ✗       |       |

## Description {#description}

[MCAP](https://mcap.dev) is a file format for recordings of robots. ROS 2 and
Foxglove write it. A recording is a list of *messages*. Each message has a time
and belongs to a *topic*, which is a named stream such as `/imu/data`. The
*schema* of the topic describes the fields of its messages.

The `MCAP` format returns one row per message. The `message` column has the
decoded fields, so `message.linear_acceleration.z` is a number that you can
filter, average and plot.

To list recordings with their topics, message counts and times without reading
the messages, use the [MCAPMetadata](/reference/formats/MCAPMetadata) format,
which returns one row per file.

## Quick start {#quick-start}

The examples read `shuttle.mcap`, a recording of a shuttle bus with ROS 2.

First, find the topics of the file:

```sql title="Query"
SELECT topic, schema_name, count() AS messages, min(log_time) AS first, max(log_time) AS last
FROM file('shuttle.mcap', MCAP)
WHERE topic LIKE '/imu/%'
GROUP BY ALL
ORDER BY topic
LIMIT 3
```

```text title="Response"
┌─topic────────────┬─schema_name───────────────────┬─messages─┬─────────────────────────first─┬──────────────────────────last─┐
│ /imu/data        │ sensor_msgs/msg/Imu           │      166 │ 2024-09-03 02:32:03.325968298 │ 2024-09-03 02:32:09.960850232 │
│ /imu/mag         │ sensor_msgs/msg/MagneticField │      332 │ 2024-09-03 02:32:03.325982098 │ 2024-09-03 02:32:09.988319151 │
│ /imu/nav_sat_fix │ sensor_msgs/msg/NavSatFix     │       34 │ 2024-09-03 02:32:03.337535502 │ 2024-09-03 02:32:09.899788864 │
└──────────────────┴───────────────────────────────┴──────────┴───────────────────────────────┴───────────────────────────────┘
```

Then select a topic with the setting `input_format_mcap_topic` and look at its
fields. ClickHouse takes them from the schema in the file:

```sql title="Query"
SELECT toTypeName(message)
FROM file('shuttle.mcap', MCAP)
LIMIT 1
SETTINGS input_format_mcap_topic = '/imu/velocity'
FORMAT TSVRaw
```

```text title="Response"
Tuple(
    header Tuple(
        stamp DateTime64(9),
        frame_id String),
    twist Tuple(
        linear Tuple(
            x Float64,
            y Float64,
            z Float64),
        angular Tuple(
            x Float64,
            y Float64,
            z Float64)))
```

A `Tuple` is a message with named fields. Join the names with dots to read a
field:

```sql title="Query"
SELECT log_time, message.twist.linear.x AS speed
FROM file('shuttle.mcap', MCAP)
ORDER BY log_time
LIMIT 3
SETTINGS input_format_mcap_topic = '/imu/velocity'
```

```text title="Response"
┌──────────────────────log_time─┬──────────────speed─┐
│ 2024-09-03 02:32:03.325936413 │  2.583082914352417 │
│ 2024-09-03 02:32:03.326181740 │ 2.5830841064453125 │
│ 2024-09-03 02:32:03.326339431 │ 2.5805611610412598 │
└───────────────────────────────┴────────────────────┘
```

## One topic or many topics {#one-topic-or-many-topics}

The setting `input_format_mcap_topic` changes the type of the `message` column.
Use it whenever a query reads one topic, it is also faster.

|  | With the setting | Without the setting |
|--|------------------|---------------------|
| Topics in one query | One | All, filter them with `WHERE topic = ...` |
| Type of `message` | `Tuple`, each field has its own type | `JSON`, each field has the type `Dynamic`, which is a value of any type |
| `avg(message.x)` | Works | Needs a conversion: `avg(message.x::Nullable(Float64))` |
| A nested message as a whole | `message.header` | `message.^header` |
| A field that does not exist, for example a typo | An error | `NULL` |
| An array with more than 4096 elements, such as an image or a point cloud | All the elements | `NULL`, and `message_omitted_paths` has its name |

Without the setting one query can compare topics with different fields:

```sql title="Query"
SELECT
    topic,
    count() AS messages,
    round(avg(message.linear_acceleration.z::Nullable(Float64)), 3) AS acc_z
FROM file('shuttle.mcap', MCAP)
WHERE topic IN ('/imu/data', '/imu/mag')
GROUP BY topic
ORDER BY topic
```

```text title="Response"
┌─topic─────┬─messages─┬─acc_z─┐
│ /imu/data │      166 │ 9.777 │
│ /imu/mag  │      332 │  ᴺᵁᴸᴸ │
└───────────┴──────────┴───────┘
```

<Note>
Convert to `Nullable(Float64)` and not to `Float64`. The magnetometer has no
acceleration, and `::Float64` makes `0` from the missing field.
</Note>

## Examples {#examples}

### Load one topic of many recordings into a table {#load-one-topic}

Files without the topic are skipped.

```sql title="Query"
CREATE TABLE imu
ENGINE = MergeTree
ORDER BY (file, log_time)
AS SELECT
    _file AS file,
    log_time,
    message.header.stamp AS measured_at,
    message.linear_acceleration.z AS acc_z
FROM file('*.mcap', MCAP)
SETTINGS input_format_mcap_topic = '/imu/data'
```

### Compare the time of a sensor with the time of the recording {#sensor-delay}

`message.header.stamp` is the time of the measurement, and `log_time` is the
time when the message was recorded:

```sql title="Query"
SELECT topic, round(avg(age('us', message.header.stamp, log_time)) / 1000, 1) AS delay_ms
FROM file('shuttle.mcap', MCAP)
WHERE schema_name IN ('sensor_msgs/msg/Imu', 'sensor_msgs/msg/LaserScan')
GROUP BY topic
ORDER BY topic
```

```text title="Response"
┌─topic───────────────────────────┬─delay_ms─┐
│ /imu/data                       │      2.3 │
│ /lidar/localisation_merged/scan │      5.5 │
│ /lidar_safety/sick_lms_1xx/scan │     49.7 │
│ /scan                           │    121.8 │
└─────────────────────────────────┴──────────┘
```

### Join two topics by time {#join-topics}

Each subquery has its own topic. A message of `/imu/velocity` gets the last
message of `/imu/data` before it:

```sql title="Query"
SELECT
    velocity.log_time,
    velocity.message.twist.linear.x AS speed,
    imu.message.linear_acceleration.x AS acc_x
FROM (SELECT _file, log_time, message FROM file('shuttle.mcap', MCAP) SETTINGS input_format_mcap_topic = '/imu/velocity') AS velocity
ASOF JOIN (SELECT _file, log_time, message FROM file('shuttle.mcap', MCAP) SETTINGS input_format_mcap_topic = '/imu/data') AS imu
    ON velocity._file = imu._file AND imu.log_time <= velocity.log_time
ORDER BY velocity.log_time
LIMIT 3
```

```text title="Response"
┌──────────────────────log_time─┬──────────────speed─┬──────────────acc_x─┐
│ 2024-09-03 02:32:03.326181740 │ 2.5830841064453125 │ 0.7439795136451721 │
│ 2024-09-03 02:32:03.326339431 │ 2.5805611610412598 │ 0.7439795136451721 │
│ 2024-09-03 02:32:03.337459286 │  2.580568313598633 │ 0.7439795136451721 │
└───────────────────────────────┴────────────────────┴────────────────────┘
```

### Save an image to a file {#save-an-image}

The field `data` of a `sensor_msgs/msg/CompressedImage` message is a complete
JPEG or PNG file, and the `RawBLOB` format writes it as it is:

```sql title="Query"
SELECT message.data
FROM file('anymal.mcap', MCAP)
ORDER BY log_time
LIMIT 1
INTO OUTFILE 'front.jpg'
FORMAT RawBLOB
SETTINGS input_format_mcap_topic = '/gt_box/hdr_front/image_raw/compressed'
```

The column `data` is not the image: it is the whole message, with a header
before the image.

### Read the points of a lidar {#read-lidar-points}

A `sensor_msgs/msg/PointCloud2` message has its points as bytes in the field
`data`. One point takes `point_step` bytes, and the field `fields` tells where
each value of a point starts. Here `x`, `y` and `z` are `Float32` at the bytes 0,
4 and 8:

```sql title="Query"
SELECT
    i AS point,
    i * message.point_step AS start,
    reinterpretAsFloat32(char(message.data[start + 1], message.data[start + 2], message.data[start + 3], message.data[start + 4])) AS x,
    reinterpretAsFloat32(char(message.data[start + 5], message.data[start + 6], message.data[start + 7], message.data[start + 8])) AS y,
    reinterpretAsFloat32(char(message.data[start + 9], message.data[start + 10], message.data[start + 11], message.data[start + 12])) AS z
FROM file('shuttle.mcap', MCAP)
ARRAY JOIN range(message.width * message.height) AS i
ORDER BY log_time, i
LIMIT 3
SETTINGS input_format_mcap_topic = '/lidar/velodyne/front/cloud'
```

```text title="Response"
┌─point─┬─start─┬─────────x─┬─────────y─┬───────────z─┐
│     0 │     0 │ 1.0641043 │ 1.9016529 │  -0.5838958 │
│     1 │    22 │ 1.5755602 │  2.814519 │ 0.056301463 │
│     2 │    44 │ 1.2064327 │ 2.1542394 │ -0.57002604 │
└───────┴───────┴───────────┴───────────┴─────────────┘
```

## Which messages are decoded {#encodings}

| Messages | `message_encoding` | `schema_encoding` |
|----------|--------------------|-------------------|
| ROS 2 | `cdr` | `ros2msg` |
| Protobuf | `protobuf` | `protobuf` |
| JSON objects | `json` | any |

These messages are not decoded:

- ROS 1, ROS 2 with a schema in the IDL language (`ros2idl`), FlatBuffers,
  Cap'n Proto, CBOR, MessagePack and any other encoding
- ROS 2 messages with a `wstring` field
- ROS 2 messages in another variant of CDR, such as XCDR2
- JSON messages that are not an object, such as `[1, 2]`

For them `message` is `NULL` in the type `JSON`, and an error if the query needs
the fields of a `Tuple`. The other columns work as usual, so you can still count
the messages and filter them by topic and time. The bytes of a message are in
`data` and its schema is in `schema_data`, so another program can decode them.

Images, videos and other compressed data inside of a message stay as bytes.

## Columns {#columns}

| Column | Type | Description |
|--------|------|-------------|
| `topic` | `LowCardinality(String)` | Topic of the message, for example `/camera/image` |
| `log_time` | `DateTime64(9)` | Time when the message was recorded |
| `publish_time` | `DateTime64(9)` | Time when the message was published. It is equal to `log_time` if the writer does not know it |
| `sequence` | `UInt32` | Sequence number of the message in its channel. `0` if the writer does not set it |
| `data` | `String` | Bytes of the message as they are in the file |
| `message` | `Nullable(JSON)` or `Tuple` | Decoded message, see [One topic or many topics](#one-topic-or-many-topics) |
| `message_omitted_paths` | `Array(String)` | Names of the large arrays that are `NULL` in the `JSON` of `message`, for example `['data']` for an image |
| `message_encoding` | `LowCardinality(String)` | Encoding of `data`, for example `json`, `protobuf`, `cdr` (ROS 2) or `ros1` |
| `schema_name` | `LowCardinality(String)` | Type of the message, for example `sensor_msgs/msg/Image`. Empty if there is no schema |
| `schema_encoding` | `LowCardinality(String)` | Encoding of `schema_data`, for example `jsonschema`, `protobuf`, `ros2msg` or `ros1msg` |
| `schema_data` | `LowCardinality(String)` | The schema itself, for example the text of a `.msg` file or a binary `FileDescriptorSet` of Protobuf |
| `channel_id` | `UInt16` | Identifier of the channel in the file. A *channel* is a topic with one encoding and one schema. A file can have several channels with the same topic |
| `schema_id` | `UInt16` | Identifier of the schema in the file. `0` if there is no schema |
| `channel_metadata` | `Map(LowCardinality(String), LowCardinality(String))` | Metadata of the channel that the writer added, for example the quality of service profiles of a ROS 2 topic |

The rows have the order of the file, which can differ from the order of the
time. Use `ORDER BY log_time` if you need it.

The time columns count from the Unix epoch. Some writers count from another
moment, for example the start of the robot, and the dates are then close to 1970.
`toUnixTimestamp64Nano(log_time)` gives the number of nanoseconds in the file.

## Types of the fields {#types-of-the-fields}

With `input_format_mcap_topic` the fields have these types:

| Field | Type |
|-------|------|
| A number, a boolean, a string, `bytes` of Protobuf | The same type in ClickHouse, such as `Float64`, `Bool` or `String` |
| `builtin_interfaces/Time` of ROS 2, `google.protobuf.Timestamp` | `DateTime64(9)` |
| A nested message | `Tuple` with the names of its fields |
| An array, a `repeated` field | `Array` |
| A `map` of Protobuf | `Map` |
| An `enum` of Protobuf | `LowCardinality(String)` with the name of the value |

- A Protobuf field that a message can leave out, such as an `optional` field, is
  `Nullable`. The setting `schema_inference_make_columns_nullable` changes it.
- An extension of Protobuf has its full name in brackets, such as
  ``message.`[package.name]` ``.
- Protobuf groups and a Protobuf type inside of itself are left out.
- JSON messages have the type `JSON` also with the setting, and so does a topic
  that has several different schemas in the file.
- A schema with more than 10000 fields in all its nested messages, or with more
  than 100 messages inside of each other, is an error. Name the fields that you
  need in the structure of the table function to read such messages.

The `JSON` of `message` has the same fields, with these differences:

- An array or a map with more than 4096 elements is `NULL`, and so is a Protobuf
  `bytes` field with more bytes.
- A `NaN` or an infinity is `NULL`, because JSON has no such numbers.
- A Protobuf `bytes` field is a string in base64.

With the type `String` for `message` in the structure of the table function, the
column has the JSON object as text. A structure with a `Tuple` reads the fields
that you name from several topics:

```sql title="Query"
SELECT topic, max(message.header.stamp) AS last
FROM file('shuttle.mcap', MCAP, 'topic String, message Tuple(header Tuple(stamp DateTime64(9)))')
WHERE topic IN ('/imu/data', '/imu/mag')
GROUP BY topic
ORDER BY topic
```

```text title="Response"
┌─topic─────┬──────────────────────────last─┐
│ /imu/data │ 2024-09-03 02:32:09.960537831 │
│ /imu/mag  │ 2024-09-03 02:32:09.985632574 │
└───────────┴───────────────────────────────┘
```

Check the names in such a structure: a field that a message does not have is not
an error, it gets the default value of its type, such as `0`.

## If something looks wrong {#troubleshooting}

| What you see | Reason | What to do |
|--------------|--------|------------|
| `Illegal type Dynamic of argument for aggregate function avg` | The query reads `message` as `JSON` | Set `input_format_mcap_topic`, or convert the field with `::Nullable(Float64)` |
| A field is `NULL` in every row | A typo, a nested message, or a large array | Look at one whole `message`. Read a nested message with `message.^header`. For an array see `message_omitted_paths` |
| A field of an array of messages is `NULL` | In `JSON` the array needs brackets | `message.fields[].name` |
| The whole `message` is `NULL` | The format does not decode this encoding | See [Which messages are decoded](#encodings) |
| `MCAP file has no topic '...'` | The name in the setting is wrong. The first `/` is a part of the name | List the topics as in [Quick start](#quick-start) |
| The terminal is full of unreadable characters | `SELECT *` prints `data` and the text of the schema for each row | `SELECT * EXCEPT (data, schema_data)`, or name the columns |

## Interrupted and damaged files {#damaged-files}

A truncated file, for example a recording that was interrupted, is an error.
With the setting `input_format_mcap_allow_truncated_file` the format returns the
messages before the place where the file ends, without the messages of a chunk
that is not whole.

A damaged chunk, index or message is an error too. With
`input_format_allow_seeks = 0` the format reads the messages without the index.

## Reading a part of a file {#reading-a-part-of-a-file}

The messages of a file are usually in *chunks*, which are compressed with `zstd`
or `lz4`. The summary at the end of the file has the time range and the channels
of every chunk. The format uses it to read less:

- A chunk is skipped if the condition on `log_time`, on the columns of a channel
  (such as `topic` and `schema_name`) or the setting `input_format_mcap_topic`
  rejects all its messages.
- If a query needs only `log_time` and the columns of a channel, the format reads
  the *message indexes*, which have the time and the channel of every message,
  instead of the chunks. For a file with images it is a small part of the file.
  The checksums of the chunks are not verified then.
- `SELECT count()` without a condition reads only the summary.

The chunks of one file are read and decoded in `max_parsing_threads` threads.
A file without the summary, or an input that does not support seek, is read from
its start to its end in one thread. With the setting `input_format_mcap_topic` it
is read twice, the first time to find all the schemas of the topic. Give the
structure of the table function to read it once.

A query reads `max_threads` files at the same time. For thousands of small files
in an object storage a larger number is faster, for example `max_threads = 128`,
because the threads mostly wait for the storage.

The profile events `MCAPReadChunks`, `MCAPPrunedChunks` and
`MCAPReadMessageIndexes` count the chunks that were read, that were skipped, and
whose message index was read instead.

## Format settings {#format-settings}

| Setting | Description | Default |
|---------|-------------|---------|
| `input_format_mcap_topic` | Read only the messages of this topic, and give the `message` column the type of its schema. An empty string means all the topics. | |
| `input_format_mcap_verify_checksums` | Verify the checksums of the chunks. A chunk whose checksum does not match is an error. | `1` |
| `input_format_mcap_allow_truncated_file` | Read a truncated file up to the place where it ends. If the setting is disabled, such a file causes an exception. | `0` |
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
