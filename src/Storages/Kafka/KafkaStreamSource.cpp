#include <Storages/Kafka/KafkaStreamSource.h>

#include <Columns/IColumn.h>
#include <Core/Streaming/CursorTree.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <IO/WriteHelpers.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatParserSharedResources.h>
#include <IO/EmptyReadBuffer.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/ReadHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DeadLetterQueue.h>
#include <Interpreters/getColumnFromBlock.h>
#include <Processors/Executors/StreamingFormatExecutor.h>
#include <Storages/Kafka/Clients/Net/Transport.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <chrono>
#include <limits>

#include <fmt/ranges.h>

namespace ProfileEvents
{
extern const Event KafkaMessagesRead;
extern const Event KafkaMessagesFailed;
extern const Event KafkaRowsRead;
}

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int INVALID_CURSOR_LOOKUP;
extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
}

namespace
{

constexpr auto METADATA_TIMEOUT = std::chrono::milliseconds(10'000);

/// How long an idle source waits before the next round over the partitions at most, whatever `kafka_poll_timeout_ms` is:
/// the fetches do not wait on the broker, so it is the latency of a message that comes to an idle stream.
constexpr UInt64 MAX_IDLE_WAIT_MS = 100;

/// How often an unbounded stream checks the topics for new partitions.
constexpr UInt64 PARTITIONS_DISCOVERY_INTERVAL_MS = 5'000;

/// The cursor tree splits its keys by dots, so a topic name is a single key, where `.` is written as `%2E` and `%` as `%25`.
String escapeTopicName(const String & topic)
{
    String result;
    result.reserve(topic.size());
    for (const char c : topic)
    {
        if (c == '.')
            result += "%2E";
        else if (c == '%')
            result += "%25";
        else
            result += c;
    }
    return result;
}

String unescapeTopicName(const String & key)
{
    String result;
    result.reserve(key.size());
    for (size_t i = 0; i < key.size(); ++i)
    {
        if (key[i] != '%')
        {
            result += key[i];
            continue;
        }
        const std::string_view escaped = std::string_view(key).substr(i, 3);
        if (escaped == "%2E" || escaped == "%2e")
            result += '.';
        else if (escaped == "%25")
            result += '%';
        else
            throw Exception(ErrorCodes::INVALID_CURSOR_LOOKUP,
                "Invalid escape sequence in the topic name '{}' in the cursor: a dot is written as %2E and a percent sign as %25", key);
        i += 2;
    }
    return result;
}

[[noreturn]] void throwInvalidCursorShape(const String & key)
{
    throw Exception(ErrorCodes::INVALID_CURSOR_LOOKUP,
        "The cursor of a Kafka table must map a topic to a map from a partition number to an offset, "
        "{{'<topic>': {{'<partition>': <offset of the last read message>}}}}, where a dot in the topic name is written as %2E, "
        "but it has the key '{}'", key);
}

}

KafkaStreamSource::KafkaStreamSource(
    Params params_,
    const StorageSnapshotPtr & storage_snapshot_,
    const ContextPtr & context_,
    const Names & columns,
    const StreamSettings & stream_settings_,
    LoggerPtr log_)
    : ISource(std::make_shared<const Block>(storage_snapshot_->getSampleBlockForColumns(columns)))
    , params(std::move(params_))
    , storage_snapshot(storage_snapshot_)
    , context(context_)
    , stream_settings(stream_settings_)
    , log(std::move(log_))
    , non_virtual_header(storage_snapshot->metadata->getSampleBlockNonMaterialized())
    , virtual_header(storage_snapshot->metadata->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader))
{
    /// A physical column shadows the virtual column with the same name (e.g. `_offset`), see `StorageSnapshot::getSampleBlockForColumns`.
    for (const auto & column : non_virtual_header)
        if (virtual_header.has(column.name))
            virtual_header.erase(column.name);

    /// The same lookup as in `StorageSnapshot::getSampleBlockForColumns`, which the header of the source is built with.
    const auto & columns_description = storage_snapshot->metadata->getColumns();
    requested_columns.reserve(columns.size());
    for (const auto & name : columns)
    {
        if (auto column = columns_description.tryGetColumnOrSubcolumn(GetColumnsOptions::All, name))
            requested_columns.push_back(std::move(*column));
        else
            requested_columns.emplace_back(name, getPort().getHeader().getByName(name).type);
    }

    /// The client reads the metadata of a topic again only when its copy is older than `metadata_max_age`: an unbounded
    /// stream asks for it every `PARTITIONS_DISCOVERY_INTERVAL_MS` to find the new partitions.
    if (stream_settings.subscribe_for_updates)
        params.client_configuration.metadata_max_age
            = std::min(params.client_configuration.metadata_max_age, std::chrono::milliseconds(PARTITIONS_DISCOVERY_INTERVAL_MS));
    client = std::make_unique<Kafka::Client>(std::move(params.client_configuration));
}

KafkaStreamSource::~KafkaStreamSource() = default;

void KafkaStreamSource::onCancel() noexcept
{
    cancelled_flag = true;
    client->notify();
}

void KafkaStreamSource::start()
{
    if (stream_settings.cursor)
    {
        for (const auto & [key, topic_entry] : *stream_settings.cursor)
        {
            const auto * topic_cursor = std::get_if<CursorTreeNodePtr>(&topic_entry);
            if (!topic_cursor)
                throwInvalidCursorShape(key);
            const String topic = unescapeTopicName(key);
            /// Only the topics of the table are read: the offsets of another topic (e.g. a misspelled one, or one removed
            /// from the table) would be silently ignored, and the topics of the table would be read from the beginning.
            if (std::find(params.topics.begin(), params.topics.end(), topic) == params.topics.end())
                throw Exception(ErrorCodes::INVALID_CURSOR_LOOKUP,
                    "The cursor has the topic {}, which is not in the topics of the table: {}", topic, fmt::join(params.topics, ", "));

            for (const auto & [partition_key, partition_entry] : **topic_cursor)
            {
                const auto * offset = std::get_if<Int64>(&partition_entry);
                Int32 partition = 0;
                if (!offset || !tryParse(partition, partition_key) || partition < 0)
                    throwInvalidCursorShape(key + "." + partition_key);

                /// -1 means that nothing was read. The next offset must be representable.
                if (*offset < -1 || *offset == std::numeric_limits<Int64>::max())
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Invalid offset {} in the cursor for partition {} of topic {}", *offset, partition, topic);

                cursor_offsets[TopicPartition{topic, partition}] = *offset;
            }
        }
    }

    discoverPartitions();

    /// The partitions of a topic are never removed, so the cursor cannot have a partition that does not exist.
    for (const auto & [topic_partition, offset] : cursor_offsets)
        if (!partitions.contains(topic_partition))
            throw Exception(ErrorCodes::INVALID_CURSOR_LOOKUP,
                "The cursor has the offset {} for partition {} of topic {}, which does not exist",
                offset, topic_partition.second, topic_partition.first);

    started = true;
    since_partitions_discovery.restart();
}

void KafkaStreamSource::discoverPartitions()
{
    /// A topic that does not exist or that the client is not allowed to describe is an error: reading only the rest
    /// of the topics would be a silently incomplete result.
    const auto metadata = client->getMetadata(std::vector<String>(params.topics.begin(), params.topics.end()), METADATA_TIMEOUT);

    for (const auto & topic_metadata : metadata.topics)
    {
        const auto & topic = topic_metadata.name;
        /// A topic always has partitions: a topic without them is one whose metadata is not available at the moment
        /// (the client keeps `LEADER_NOT_AVAILABLE`, e.g. during the creation of the topic, as a topic without
        /// partitions). Reading the rest of the topics would be a silently incomplete result, and a bounded stream
        /// would end at once. The partitions discovered later by an unbounded stream do not need this: the partitions
        /// that are already known are read anyway, and the next discovery asks again.
        if (topic_metadata.partitions.empty() && !started)
            throw Exception(ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
                "The metadata of topic {} has no partitions: the topic is not available at the moment", topic);

        for (const auto & partition_metadata : topic_metadata.partitions)
        {
            const Int32 partition = partition_metadata.partition;
            if (partitions.contains(TopicPartition{topic, partition}))
                continue;

            PartitionState state;
            const Kafka::TopicPartition kafka_topic_partition{topic, partition};
            const auto cursor_it = cursor_offsets.find(TopicPartition{topic, partition});
            if (cursor_it != cursor_offsets.end())
                state.last_offset = cursor_it->second;

            /// `TAIL` skips the messages that the partition has at the start of the stream, as if the cursor pointed to
            /// its last message. The partitions that an unbounded stream discovers later are created after its start,
            /// so all of their messages are new and they are read from the beginning.
            const bool skip_existing = stream_settings.tail && !started && cursor_it == cursor_offsets.end();

            /// A bounded stream reads the messages that exist at its start: up to the end of the partition, which is
            /// the last stable offset when only the committed messages are read.
            if (!stream_settings.subscribe_for_updates)
            {
                const Int64 low = client->listOffset(kafka_topic_partition, Kafka::OffsetSpec::earliest(), METADATA_TIMEOUT);
                const Int64 high = client->listOffset(kafka_topic_partition, Kafka::OffsetSpec::latest(), METADATA_TIMEOUT);
                if (skip_existing)
                    state.last_offset = high - 1;
                const Int64 next_offset = state.last_offset + 1;
                if (state.last_offset >= 0 && (next_offset > high || next_offset < low))
                    throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "The offset {} in the cursor for partition {} of topic {} is outside of the partition, which has the offsets from {} to {}",
                        state.last_offset, partition, topic, low, high - 1);

                state.start_offset = low;
                state.end_offset = high;
                if (high <= low || next_offset >= high)
                    markReachedEnd(state);
            }
            else if (skip_existing)
            {
                state.last_offset = client->listOffset(kafka_topic_partition, Kafka::OffsetSpec::latest(), METADATA_TIMEOUT) - 1;
            }

            partitions.emplace(TopicPartition{topic, partition}, std::move(state));
        }
    }
}

Kafka::PartitionReader & KafkaStreamSource::getReader(const TopicPartition & topic_partition, PartitionState & state)
{
    if (state.reader)
        return *state.reader;

    const auto & [topic, partition] = topic_partition;
    const Kafka::TopicPartition kafka_topic_partition{topic, partition};
    /// An offset outside of the partition (e.g. a cursor beyond its end, or before its beginning after the retention)
    /// makes the fetch fail, instead of reading the partition again from the beginning or skipping to its end.
    if (state.last_offset >= 0)
        state.reader = std::make_unique<Kafka::PartitionReader>(*client, kafka_topic_partition, state.last_offset + 1);
    else if (!stream_settings.subscribe_for_updates)
        /// A bounded stream reads from the beginning of the partition as of its start: if the retention removes these
        /// messages meanwhile, the fetch fails instead of silently reading fewer messages.
        state.reader = std::make_unique<Kafka::PartitionReader>(*client, kafka_topic_partition, state.start_offset);
    else
        state.reader = std::make_unique<Kafka::PartitionReader>(*client, kafka_topic_partition, Kafka::OffsetSpec::earliest(), METADATA_TIMEOUT);

    state.reader->setFetchMaxBytes(params.fetch_max_bytes);
    state.reader->setFetchMinBytes(params.fetch_min_bytes);
    state.reader->setFetchMaxWait(params.fetch_max_wait);

    LOG_DEBUG(log, "Streaming topic {} partition {} from offset {}", topic, partition, state.reader->position());
    return *state.reader;
}

bool KafkaStreamSource::allPartitionsReachedEnd() const
{
    for (const auto & [_, state] : partitions)
        if (!state.reached_end)
            return false;
    return true;
}

void KafkaStreamSource::markReachedEnd(PartitionState & state)
{
    state.reached_end = true;
    state.last_offset = std::max(state.last_offset, state.end_offset - 1);
}

void KafkaStreamSource::finishIfAllPartitionsReachedEnd()
{
    if (!stream_settings.subscribe_for_updates && !stream_finished && allPartitionsReachedEnd())
    {
        reportFinalCursor();
        stream_finished = true;
    }
}

void KafkaStreamSource::reportFinalCursor() const
{
    /// Only an incremental refresh of a materialized view has the holder of the cursor.
    auto streaming_cursor = context->getStreamingCursor();
    if (!streaming_cursor)
        return;

    auto cursor = std::make_shared<CursorTreeNode>();
    for (const auto & [topic_partition, state] : partitions)
        if (state.last_offset >= 0)
            cursor->getSubtreeOrCreate(escapeTopicName(topic_partition.first))->setValue(toString(topic_partition.second), state.last_offset);
    streaming_cursor->merge(cursor);
}

#if defined(OS_LINUX) || defined(OS_DARWIN)
IProcessor::Status KafkaStreamSource::prepare()
{
    auto status = ISource::prepare();
    /// Nothing to read now: wait for the timer armed in `generateImpl`, without occupying a thread.
    if (status == Status::Ready && idle && !isCancelled())
        return Status::Async;
    return status;
}

void KafkaStreamSource::work()
{
    /// It is called after the timer fires (or immediately, when the source is not idle).
    if (idle)
    {
        idle_timer.reset();
        idle = false;
    }
    ISource::work();
}

int KafkaStreamSource::schedule()
{
    return idle_timer.getDescriptor();
}
#endif

std::optional<Chunk> KafkaStreamSource::tryGenerate()
{
    /// An idle stream returns an empty chunk, which does not finish the source.
    auto chunk = generate();
    if (!chunk && (stream_finished || isCancelled()))
        return std::nullopt;
    return chunk;
}

Chunk KafkaStreamSource::generate()
{
    if (stream_finished || isCancelled())
        return {};

    /// The requests to the brokers end at once when the query is cancelled, see `onCancel`.
    const Kafka::Net::InterruptionScope interruption(cancelled_flag);
    try
    {
        return generateImpl();
    }
    catch (const Kafka::Exception & e)
    {
        if (e.getKind() == Kafka::ErrorKind::Wakeup && isCancelled())
            return {};
        throw;
    }
}

Chunk KafkaStreamSource::generateImpl()
{
    if (!started)
        start();

    const bool bounded = !stream_settings.subscribe_for_updates;

    MutableColumns virtual_columns = virtual_header.cloneEmptyColumns();

    EmptyReadBuffer empty_buf;
    auto parser_shared_resources = FormatParserSharedResources::singleThreaded(context->getSettingsRef());
    auto create_format = [&]
    {
        return FormatFactory::instance().getInput(
            params.format_name, empty_buf, non_virtual_header, context, params.max_block_size, std::nullopt, parser_shared_resources);
    };

    std::optional<String> exception_message;
    bool is_dead_letter = false;
    const Kafka::Record * current_record = nullptr;
    const TopicPartition * current_topic_partition = nullptr;

    auto on_error = [&](const MutableColumns & result_columns, const ColumnCheckpoints & checkpoints, Exception & e) -> size_t
    {
        /// A memory limit is a state of the server, not a property of the message: the error mode would skip a valid
        /// message, and the next read would continue after it. The query fails instead, and the cursor stays in place.
        if (isMemoryAllocationError(e))
            throw std::move(e);

        ProfileEvents::increment(ProfileEvents::KafkaMessagesFailed);

        switch (params.handle_error_mode)
        {
            case StreamingHandleErrorMode::STREAM:
            {
                exception_message = e.message();
                /// The default of the data type, which is not the default of the column for some types (e.g. `Enum`).
                for (size_t i = 0; i < result_columns.size(); ++i)
                {
                    result_columns[i]->rollback(*checkpoints[i]);
                    non_virtual_header.getByPosition(i).type->insertDefaultInto(*result_columns[i]);
                }
                return 1;
            }
            case StreamingHandleErrorMode::DEAD_LETTER_QUEUE:
            {
                exception_message = e.message();
                for (size_t i = 0; i < result_columns.size(); ++i)
                    result_columns[i]->rollback(*checkpoints[i]);
                is_dead_letter = true;
                return 0;
            }
            case StreamingHandleErrorMode::DEFAULT:
            {
                e.addMessage("while parsing Kafka message (topic: {}, partition: {}, offset: {})",
                    current_topic_partition->first, current_topic_partition->second, current_record->offset);
                throw std::move(e);
            }
        }
    };

    StreamingFormatExecutor executor(non_virtual_header, std::move(create_format), std::move(on_error));

    const Field table_name = params.storage_id.getTableName();
    size_t total_rows = 0;

    finishIfAllPartitionsReachedEnd();
    if (stream_finished || isCancelled())
        return {};

    if (!bounded && since_partitions_discovery.elapsedMilliseconds() >= PARTITIONS_DISCOVERY_INTERVAL_MS)
    {
        discoverPartitions();
        since_partitions_discovery.restart();
    }

    size_t active_partitions = 0;
    for (const auto & [_, state] : partitions)
        if (!state.reached_end)
            ++active_partitions;
    if (active_partitions == 0)
    {
        /// An unbounded stream of topics without partitions yet: wait for the next discovery without spinning.
        idle = true;
#if defined(OS_LINUX) || defined(OS_DARWIN)
        idle_timer.setRelative(std::clamp<UInt64>(params.poll_timeout_ms, 1, MAX_IDLE_WAIT_MS) * 1000);
#endif
        return {};
    }

#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// The round takes what the brokers have without waiting: an idle source waits for its timer instead, see `prepare`.
    const std::chrono::milliseconds wait{0};
#else
    /// When the previous round returned nothing, this one waits for messages, `kafka_poll_timeout_ms` for all partitions
    /// together. Otherwise it takes what the brokers have without waiting.
    const std::chrono::milliseconds wait{idle ? std::max<size_t>(params.poll_timeout_ms / active_partitions, 1) : 0};
#endif
    size_t remaining_records = params.poll_max_batch_size ? params.poll_max_batch_size : std::numeric_limits<size_t>::max();
    bool got_records = false;

    /// The partitions are polled in turn, starting after the one that was polled last, so that a partition with
    /// many messages does not hold back the others.
    auto it = next_partition ? partitions.lower_bound(*next_partition) : partitions.begin();
    for (size_t i = 0; i < partitions.size() && remaining_records > 0 && !isCancelled(); ++i, ++it)
    {
        if (it == partitions.end())
            it = partitions.begin();

        const auto & topic_partition = it->first;
        auto & state = it->second;
        if (state.reached_end)
            continue;

        auto & reader = getReader(topic_partition, state);
        const auto records = reader.poll(wait, remaining_records);
        remaining_records -= std::min(remaining_records, records.size());
        if (!records.empty())
            got_records = true;

        for (const auto & record : records)
        {
            /// A message appended after the start of a bounded stream is not read.
            if (bounded && record.offset >= state.end_offset)
                break;

            ProfileEvents::increment(ProfileEvents::KafkaMessagesRead);

            current_record = &record;
            current_topic_partition = &topic_partition;
            exception_message.reset();
            is_dead_letter = false;

            const std::string_view payload = record.value ? std::string_view(*record.value) : std::string_view();
            const std::string_view key = record.key ? std::string_view(*record.key) : std::string_view();
            size_t new_rows = 0;
            if (record.value && payload.size() >= params.schema_registry_skip_bytes)
            {
                ReadBufferFromMemory buf(payload.data() + params.schema_registry_skip_bytes, payload.size() - params.schema_registry_skip_bytes);
                new_rows = executor.execute(buf);
            }

            state.last_offset = record.offset;

            if (new_rows)
            {
                ProfileEvents::increment(ProfileEvents::KafkaRowsRead, new_rows);

                Array headers_names;
                Array headers_values;
                headers_names.reserve(record.headers.size());
                headers_values.reserve(record.headers.size());
                for (const auto & header : record.headers)
                {
                    headers_names.emplace_back(std::string_view(header.key));
                    headers_values.emplace_back(header.value ? std::string_view(*header.value) : std::string_view());
                }

                const bool has_timestamp = record.timestamp_ms >= 0;

                for (size_t row = 0; row < new_rows; ++row)
                {
                    for (size_t column_index = 0; column_index < virtual_columns.size(); ++column_index)
                    {
                        const auto & name = virtual_header.getByPosition(column_index).name;
                        auto & column = virtual_columns[column_index];
                        if (name == "_topic")
                            column->insert(topic_partition.first);
                        else if (name == "_key")
                            column->insertData(key.data(), key.size());
                        else if (name == "_offset")
                            column->insert(static_cast<UInt64>(record.offset));
                        else if (name == "_partition")
                            column->insert(static_cast<UInt64>(topic_partition.second));
                        else if (name == "_timestamp" && has_timestamp)
                            column->insert(record.timestamp_ms / 1000);
                        else if (name == "_timestamp_ms" && has_timestamp)
                            column->insert(DecimalField<Decimal64>(record.timestamp_ms, 3));
                        else if (name == "_headers.name")
                            column->insert(headers_names);
                        else if (name == "_headers.value")
                            column->insert(headers_values);
                        else if (name == "_table")
                            column->insert(table_name);
                        else if (name == "_raw_message" && exception_message)
                            column->insertData(payload.data(), payload.size());
                        else if (name == "_error" && exception_message)
                            column->insertData(exception_message->data(), exception_message->size());
                        else
                            column->insertDefault();
                    }
                }

                total_rows += new_rows;
            }

            if (is_dead_letter)
            {
                const auto time_now = std::chrono::system_clock::now();
                if (auto dead_letter_queue = context->getDeadLetterQueue())
                    dead_letter_queue->add([&](DeadLetterQueueElement & element) { element = DeadLetterQueueElement{
                            .table_engine = DeadLetterQueueElement::StreamType::Kafka,
                            .event_time = timeInSeconds(time_now),
                            .event_time_microseconds = timeInMicroseconds(time_now),
                            .database = params.storage_id.database_name,
                            .table = params.storage_id.table_name,
                            .raw_message = String(payload),
                            .error = exception_message.value(),
                            .details = DeadLetterQueueElement::KafkaDetails{
                                .topic_name = topic_partition.first,
                                .partition = topic_partition.second,
                                .offset = record.offset,
                                .key = String(key)}}; });
                else
                    LOG_WARNING(log, "Table system.dead_letter_queue is not configured, skipping message");
            }
        }

        /// The position advances past the control batches (e.g. transaction markers) too.
        if (bounded && (reader.position() >= state.end_offset || state.last_offset + 1 >= state.end_offset))
            markReachedEnd(state);

        auto next = std::next(it);
        next_partition = next == partitions.end() ? partitions.begin()->first : next->first;
    }

    idle = !got_records;
#if defined(OS_LINUX) || defined(OS_DARWIN)
    if (idle)
        idle_timer.setRelative(std::clamp<UInt64>(params.poll_timeout_ms, 1, MAX_IDLE_WAIT_MS) * 1000);
#endif

    current_record = nullptr;
    current_topic_partition = nullptr;

    /// The rows are returned before the stream finishes, see `tryGenerate`.
    finishIfAllPartitionsReachedEnd();

    if (!total_rows)
        return {};

    auto result_block = non_virtual_header.cloneWithColumns(executor.getResultColumns());
    auto virtual_block = virtual_header.cloneWithColumns(std::move(virtual_columns));
    for (const auto & column : virtual_block.getColumnsWithTypeAndName())
        result_block.insert(column);

    /// The query can request subcolumns (e.g. an element of a `Tuple` or a path of a `JSON`), while the format parses
    /// the whole columns, so the requested columns are extracted from the parsed block.
    const size_t num_rows = result_block.rows();
    Columns result_columns;
    result_columns.reserve(requested_columns.size());
    for (const auto & requested_column : requested_columns)
        result_columns.push_back(getColumnFromBlock(result_block, requested_column));

    return Chunk(std::move(result_columns), num_rows);
}

}
