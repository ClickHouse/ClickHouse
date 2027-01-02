#include <Processors/Formats/Impl/MCAPBlockInputFormat.h>

#include <Common/CurrentThread.h>
#include <Common/NamePrompter.h>
#include <Common/ProfileEvents.h>
#include <Common/setThreadName.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatFilterInfo.h>
#include <Formats/FormatParserSharedResources.h>
#include <IO/SharedThreadPools.h>
#include <IO/ReadSettings.h>
#include <IO/WithFileSize.h>
#include <Interpreters/Context.h>
#include <Processors/Formats/Impl/MCAPColumns.h>
#include <Processors/Formats/Impl/MCAPSummary.h>

#include <algorithm>

#include <fmt/ranges.h>

namespace ProfileEvents
{
    extern const Event MCAPPrunedChunks;
}

namespace DB
{

namespace Setting
{
    extern const SettingsString input_format_mcap_topic;
}

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int EMPTY_DATA_PASSED;
}

MCAPBlockInputFormat::MCAPBlockInputFormat(
    ReadBuffer & in_,
    SharedHeader header_,
    const FormatSettings & format_settings_,
    UInt64 max_part_size_,
    bool is_remote_,
    FormatParserSharedResourcesPtr parser_shared_resources_,
    FormatFilterInfoPtr format_filter_info_)
    : IInputFormat(std::move(header_), &in_)
    , format_settings(format_settings_)
    , max_part_size(max_part_size_)
    , is_remote(is_remote_)
    , parser_shared_resources(std::move(parser_shared_resources_))
    , format_filter_info(std::move(format_filter_info_))
{
}

static std::optional<UInt64> getNumMessages(const MCAPSummary & summary, const String & topic)
{
    const auto & statistics = summary.statistics;
    if (!statistics || topic.empty())
        return statistics ? std::optional(statistics->message_count) : std::nullopt;
    if (!statistics->has_all_messages_in_channel_counts || !hasAllMCAPChannels(summary))
        return std::nullopt;

    UInt64 num_messages = 0;
    for (const auto & [channel_id, count] : statistics->channel_message_counts)
        if (count != 0 && std::string_view(summary.channels.at(channel_id).topic) == topic)
            num_messages += count;
    return num_messages;
}

[[noreturn]] static void throwNoTopic(const String & topic, const MCAPChannels & channels)
{
    VectorWithMemoryTracking<String> topics;
    for (size_t i = 0; i < channels.size(); ++i)
        topics.emplace_back(channels.getChannel(i).topic);
    std::ranges::sort(topics);
    topics.erase(std::ranges::unique(topics).begin(), topics.end());

    auto shown_topics = NamePrompter<3>::getHints(topic, topics);
    if (shown_topics.empty())
        shown_topics.assign(topics.begin(), topics.begin() + std::min<size_t>(topics.size(), 10));

    String topics_of_file;
    if (!topics.empty())
        topics_of_file = fmt::format("{} '{}'", topics.size() == shown_topics.size() ? ":" : ", such as", fmt::join(shown_topics, "', '"));

    throw Exception(ErrorCodes::EMPTY_DATA_PASSED,
        "MCAP file has no topic '{}', which the setting `input_format_mcap_topic` selects. Number of its topics is {}{}",
        topic, topics.size(), topics_of_file);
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

void MCAPBlockInputFormat::checkTopicOfQuery() const
{
    const auto context = format_filter_info ? format_filter_info->context.lock() : nullptr;
    if (!context)
        return;

    const String & topic = context->getSettingsRef()[Setting::input_format_mcap_topic];
    if (!topic.empty() && topic != format_settings.mcap.topic)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The setting `input_format_mcap_topic` of the query is '{}', but the table was created with '{}'. "
            "A table takes this setting only from `SETTINGS` of its `CREATE TABLE` query. "
            "Create a table with this topic, or reset the setting and filter the table by the column `topic`",
            topic, format_settings.mcap.topic);
}

void MCAPBlockInputFormat::open()
{
    checkTopicOfQuery();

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
    filter.emplace(header, channels, format_settings, format_filter_info.get());
    builder.emplace(header, json_paths_to_read, channels, format_settings);

    if (summary && !need_only_count && hasAllMCAPChunksAndChannels(*summary) && openParts(*file, *summary))
        return;

    if (file)
        file->rewind();
    sequential_reader.emplace(*in, format_settings);
}

bool MCAPBlockInputFormat::openParts(MCAPFile & file, const MCAPSummary & summary)
{
    addChannels(summary, channels);

    auto plan = planMCAPRead(
        summary,
        [&](const MCAPChunkIndex & chunk) { return filter->isChunkNeeded(chunk, *summary.statistics); },
        {
            .can_use_message_index = builder->needsOnlyChannelAndLogTime(),
            .max_part_size = max_part_size,
            .is_remote = is_remote,
        });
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
        format_settings, *parser_shared_resources, [this] { return isCancelled(); });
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
    readMCAPChannels({records.data(), records.size()}, channels);
    readMCAPMessages({records.data(), records.size()}, channels, *filter, messages);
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
    /// Its jobs still read the buffer.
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

    MCAPSequentialReader reader(in, format_settings);
    PaddedPODArray<char> records;
    /// A channel can start at any place of the file.
    while (reader.read(records))
        readMCAPChannels({records.data(), records.size()}, channels);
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
        const DataTypePtr channel_type = tryGetMCAPMessageType(channel, channels.getSchema(i), format_settings);
        if (!channel_type || (has_topic && !type->equals(*channel_type)))
            return nullptr;
        type = channel_type;
        has_topic = true;
    }

    /// The topic can be in the next file.
    if (!has_topic)
        throwNoTopic(topic, channels);
    return type;
}

NamesAndTypesList MCAPSchemaReader::readSchema()
{
    const DataTypePtr message_type = format_settings.mcap.topic.empty() ? nullptr : readMessageType();

    NamesAndTypesList res;
    for (const auto & column : getMCAPColumns())
        if (column.name != getMCAPColumn(MCAPColumn::Data).name)
            res.emplace_back(column.name, message_type && column.name == getMCAPColumn(MCAPColumn::Message).name ? message_type : column.type);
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
           const ReadSettings & read_settings,
           bool is_remote_fs,
           FormatParserSharedResourcesPtr parser_shared_resources,
           FormatFilterInfoPtr format_filter_info) -> InputFormatPtr
        {
            UInt64 max_part_size = settings.mcap.prefer_block_bytes;
            /// A smaller request to a remote storage takes about as long.
            if (is_remote_fs)
                max_part_size = std::max<UInt64>(max_part_size, read_settings.remote_fs_settings.min_bytes_for_seek);

            return std::make_shared<MCAPBlockInputFormat>(
                buf,
                std::make_shared<const Block>(sample),
                settings,
                max_part_size,
                is_remote_fs,
                std::move(parser_shared_resources),
                std::move(format_filter_info));
        });
    factory.markFormatSupportsSubsetOfColumns("MCAP");
    factory.markFormatSupportsTupleElements("MCAP");
    factory.registerVirtualColumns("MCAP", {getMCAPColumn(MCAPColumn::Data)});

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
        stamp Nullable(DateTime64(9)),
        frame_id Nullable(String)),
    twist Tuple(
        linear Tuple(
            x Nullable(Float64),
            y Nullable(Float64),
            z Nullable(Float64)),
        angular Tuple(
            x Nullable(Float64),
            y Nullable(Float64),
            z Nullable(Float64))))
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

The messages of one topic have one schema, so ClickHouse knows their fields before
it runs the query, and `message` is a `Tuple`. Each topic has its own schema, so
the messages of several topics are `JSON`, where every row can have other fields.
The setting `input_format_mcap_topic` chooses between them. Use it whenever a query
reads one topic.

|  | With the setting | Without the setting |
|--|------------------|---------------------|
| Topics in one query | One | All, filter them with `WHERE topic = ...` |
| Type of `message` | `Tuple`, each field has its own type | `JSON`, each field has the type `Dynamic`, which is a value of any type |
| `avg(message.x)` | Works | Needs a conversion: `avg(message.x::Nullable(Float64))` |
| A nested message as a whole | `message.header` | `message.^header` |
| A field of an array of messages | `message.points.x` | `message.points[].x` |
| A name that no message has, for example a typo | An error | `NULL` |

In both cases the format decodes only the fields that the query names, so
`message.header.stamp` of a camera does not copy the image. JSON messages are parsed
as a whole.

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

A structure with a `Tuple` reads the fields that you name from several topics:

```sql title="Query"
SELECT topic, max(message.header.stamp) AS last
FROM file('shuttle.mcap', MCAP, 'topic String, message Tuple(header Tuple(stamp Nullable(DateTime64(9))))')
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

## Recordings with different fields {#recordings-with-different-fields}

The software of a robot changes, and so do its messages. ClickHouse takes the
fields from the first recording that has the topic. If another recording does not
have a field, the field is `NULL`, or empty if it is an array or a map.

A field that only the later recordings have is an unknown identifier. Name it in
a structure, as in the last example, or read the messages as `JSON` without the
setting.

In a structure that you write yourself, use `Nullable` types. A missing field of
another type has the default value of the type, such as `0`.

## Tables {#tables}

Load the messages that you query often into a table. Recordings without the topic
are skipped:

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

To load whole messages, use `SELECT *`. Messages that are [not decoded](#encodings)
have only their bytes, so add the column `_data` for them.

A table over the files themselves, for example with the engine `S3`, takes the
settings of the format only from its `CREATE TABLE` query:

```sql title="Query"
CREATE TABLE imu_files
ENGINE = S3('https://bucket.s3.amazonaws.com/recordings/*.mcap', 'MCAP')
SETTINGS input_format_mcap_topic = '/imu/data'
```

A `SELECT` query with another `input_format_mcap_topic` is an error. Filter a
table of all the topics with `WHERE topic = ...`.

## Examples {#examples}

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

The column `_data` is not the image: it is the whole message, with a header
before the image.

### Read the points of a lidar {#read-lidar-points}

A `sensor_msgs/msg/PointCloud2` message has its points as bytes in the field
`data`. One point takes `point_step` bytes, and `fields` tells where each value of
a point starts:

```sql title="Query"
SELECT message.point_step, message.fields.name, message.fields.offset
FROM file('shuttle.mcap', MCAP)
LIMIT 1
SETTINGS input_format_mcap_topic = '/lidar/velodyne/front/cloud'
```

```text title="Response"
┌─message.point_step─┬─message.fields.name─────────────────────┬─message.fields.offset─┐
│                 22 │ ['x','y','z','intensity','ring','time'] │ [0,4,8,12,16,18]      │
└────────────────────┴─────────────────────────────────────────┴───────────────────────┘
```

Cut `data` into points of 22 bytes, and take the values from them. `x`, `y` and `z`
are `Float32`, and the positions in `substring` start with 1:

```sql title="Query"
SELECT
    log_time,
    count() AS points,
    min(reinterpretAsFloat32(substring(point, 9, 4))) AS min_z,
    max(reinterpretAsFloat32(substring(point, 9, 4))) AS max_z
FROM file('shuttle.mcap', MCAP)
ARRAY JOIN reinterpret(message.data, 'Array(FixedString(22))') AS point
GROUP BY log_time
ORDER BY log_time
LIMIT 3
SETTINGS input_format_mcap_topic = '/lidar/velodyne/front/cloud'
```

```text title="Response"
┌──────────────────────log_time─┬─points─┬───────min_z─┬──────max_z─┐
│ 2024-09-03 02:32:03.400012242 │  22035 │   -0.798198 │  16.669971 │
│ 2024-09-03 02:32:03.588814925 │  22121 │   -0.798198 │ 14.4141865 │
│ 2024-09-03 02:32:03.792579441 │  22332 │ -0.81165653 │   14.46487 │
└───────────────────────────────┴────────┴─────────────┴────────────┘
```

### Load the numbers of all the topics into one table {#load-all-numbers}

A table with a row for each number needs no columns for the fields of a topic.
The query takes the paths of the `JSON` messages with their values, and an element
of an array becomes a row with its position:

```sql title="Query"
CREATE TABLE signals
ENGINE = MergeTree
ORDER BY (topic, path, position, log_time)
AS SELECT topic, log_time, path, position, toFloat64OrNull(number) AS value
FROM
(
    SELECT topic, log_time, path, splitByChar(',', trimBoth(text, '[]')) AS numbers
    FROM file('shuttle.mcap', MCAP)
    ARRAY JOIN
        JSONAllPaths(message) AS path,
        JSONAllValues(message) AS text,
        mapValues(JSONAllPathsWithTypes(message)) AS type
    WHERE topic LIKE '/imu/%' AND match(type, '^(Array\\(|Nullable\\()*(Int|UInt|Float)') AND text != '[]'
)
ARRAY JOIN numbers AS number, arrayEnumerate(numbers) AS position
```

```sql title="Query"
SELECT path, position, count() AS values, avg(value) AS average
FROM signals
WHERE topic = '/imu/data' AND path IN ('linear_acceleration.z', 'orientation_covariance')
GROUP BY path, position
ORDER BY path, position
LIMIT 3
```

```text title="Response"
┌─path───────────────────┬─position─┬─values─┬─────────────average─┐
│ linear_acceleration.z  │        1 │    166 │   9.776585067611142 │
│ orientation_covariance │        1 │    166 │ 9.91298489583533e-7 │
│ orientation_covariance │        2 │    166 │                   0 │
└────────────────────────┴──────────┴────────┴─────────────────────┘
```

The condition on `topic` leaves out the topics with large arrays, such as laser
scans, which would have a row for each distance. Arrays of messages are not in
the table.

## Columns {#columns}

| Column | Type | Description |
|--------|------|-------------|
| `topic` | `LowCardinality(String)` | Topic of the message, for example `/camera/image` |
| `log_time` | `DateTime64(9)` | Time when the message was recorded |
| `publish_time` | `DateTime64(9)` | Time when the message was published. It is equal to `log_time` if the writer does not know it |
| `sequence` | `UInt32` | Sequence number of the message in its channel. `0` if the writer does not set it |
| `message` | `Tuple` or `Nullable(JSON)` | Decoded message, see [One topic or many topics](#one-topic-or-many-topics). With the type `String` in the structure of the table function, it is the JSON object as text |
| `message_encoding` | `LowCardinality(String)` | Encoding of the message, for example `json`, `protobuf`, `cdr` (ROS 2) or `ros1` |
| `schema_name` | `LowCardinality(String)` | Type of the message, for example `sensor_msgs/msg/Image`. Empty if there is no schema |
| `channel_id` | `UInt16` | Identifier of the channel in the file. A *channel* is a topic with one encoding and one schema. A file can have several channels with the same topic |
| `_data` | `String` | Bytes of the message as they are in the file. It is a virtual column: `SELECT *` does not return it |

The text of the schemas and the metadata of the channels are in the
[MCAPMetadata](/reference/formats/MCAPMetadata) format.

The rows have the order of the file, which can differ from the order of the
time. Use `ORDER BY log_time` if you need it.

The time columns count from the Unix epoch. Some writers count from another
moment, for example the start of the robot, and the dates are then close to 1970.
`toUnixTimestamp64Nano(log_time)` gives the number of nanoseconds in the file.

## Which messages are decoded {#encodings}

| Messages | `message_encoding` | Encoding of the schema |
|----------|--------------------|------------------------|
| ROS 2 | `cdr` | `ros2msg` |
| Protobuf | `protobuf` | `protobuf` |
| JSON objects | `json` | any |

These messages are not decoded:

- ROS 1, ROS 2 with a schema in the IDL language (`ros2idl`), FlatBuffers,
  Cap'n Proto, CBOR, MessagePack and any other encoding
- ROS 2 messages with a `wstring` field
- ROS 2 messages in another variant of CDR, such as XCDR2
- JSON messages that are not an object, such as `[1, 2]`
- messages whose schema is damaged, has more than 100 messages inside of each
  other, or has more than 10000 fields in all its nested messages
- Protobuf messages with a nested message that has a field `null` and a field that
  is left out, see [Types of the fields](#types-of-the-fields)

Their `message` is `NULL`, and the other topics and columns work as usual. A
query that reads such a topic into a `Tuple` gets an error with the reason. If the
reason is the number of fields or the field `null`, a query can still read single
fields, such as `message.id`.

Images, videos and other compressed data inside of a message stay as bytes.

## Types of the fields {#types-of-the-fields}

| Field | Type |
|-------|------|
| A number, a boolean, a string | The same type in ClickHouse, such as `Float64`, `Bool` or `String` |
| `bytes` of Protobuf, `uint8[]`, `byte[]` and `char[]` of ROS 2 | `String` with the bytes as they are |
| `builtin_interfaces/Time` of ROS 2, `google.protobuf.Timestamp` | `DateTime64(9)` |
| A nested message | `Tuple` with the names of its fields |
| An array, a `repeated` field | `Array` |
| A `map` of Protobuf | `Map` |
| An `enum` of Protobuf | `LowCardinality(String)` with the name of the value |

With `input_format_mcap_topic` the types are also `Nullable`, except for arrays,
maps and their elements. The setting `schema_inference_make_columns_nullable`
changes it.

Without it the values in `JSON` have the same types, a nested message and a map
become paths, and an array of messages is an array of `JSON`. A map with thousands of
different keys is faster to read as a `Map`, with the setting.

- An array of ROS 2 with a fixed size, such as `uint8[9]`, is `Array(UInt8)`.
  `reinterpret(message.x, 'String')` and `reinterpret(message.x, 'Array(UInt8)')`
  convert numbers to bytes and bytes to numbers.
- Protobuf groups, extensions and a Protobuf type inside of itself are left out.
- A `Tuple` cannot have a field with the name `null`, so this field is only in `JSON`.
- JSON messages have the type `JSON` also with the setting, and so does a topic
  that has several different schemas in the file.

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
| `input_format_mcap_max_block_size` | The maximum number of messages in one block. | `65409` |
| `input_format_mcap_prefer_block_bytes` | A block is finished once its messages reach this number of bytes. A thread also reads about as many bytes of a file at once, so a smaller value takes less memory. A thread reads at least `remote_read_min_bytes_for_seek` bytes at once from a remote storage. | `1048576` |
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
