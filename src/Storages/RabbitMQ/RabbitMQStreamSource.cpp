#include <Storages/RabbitMQ/RabbitMQStreamSource.h>

#include <Columns/ColumnConst.h>
#include <Columns/IColumn.h>
#include <Core/Streaming/CursorTree.h>
#include <Core/UUID.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatParserSharedResources.h>
#include <IO/EmptyReadBuffer.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <Interpreters/DeadLetterQueue.h>
#include <Processors/Executors/StreamingFormatExecutor.h>
#include <Storages/StorageInMemoryMetadata.h>
#include <Common/DateLUT.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace ErrorCodes
{
extern const int BAD_ARGUMENTS;
extern const int CANNOT_CONNECT_RABBITMQ;
}

/// Waiting for a message is split into slices of this length, so that a cancelled query does not wait for the whole poll.
static constexpr uint64_t RECEIVE_SLICE_MS = 100;

RabbitMQStreamSource::RabbitMQStreamSource(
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
    /// The parser fills only the ordinary columns. The requested `MATERIALIZED` columns get the defaults of their types,
    /// as documented for the engine: their values are never taken from a message, even if it has a matching field.
    , non_virtual_header(storage_snapshot_->metadata->getSampleBlockNonMaterialized())
    , virtual_header(storage_snapshot->metadata->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader))
    , headers_position(virtual_header.findPositionByName("_headers"))
    , channel_id("stream_" + toString(UUIDHelpers::generateV4()))
{
}

RabbitMQStreamSource::~RabbitMQStreamSource()
{
    /// Does not throw: it closes the connection gracefully if it is usable, otherwise just closes the socket.
    if (connection)
        connection->disconnect();
}

void RabbitMQStreamSource::start()
{
    /// A queue name may contain dots, and the cursor tree splits the keys of the query by dots. So the offsets are taken
    /// from the collapsed form of the tree, where the path of an offset is the queue name.
    std::map<String, Int64> cursor_offsets;
    if (stream_settings.cursor)
    {
        for (const auto & entry : cursorTreeToMap(stream_settings.cursor))
        {
            const auto & tuple = entry.safeGet<Tuple>();
            cursor_offsets[tuple.at(0).safeGet<String>()] = tuple.at(1).safeGet<Int64>();
        }
    }

    for (const auto & queue : params.queues)
    {
        Int64 last_offset = -1;
        if (auto it = cursor_offsets.find(queue); it != cursor_offsets.end())
        {
            last_offset = it->second;
            /// The read starts at the next offset, which must be representable.
            if (last_offset < 0 || last_offset == std::numeric_limits<Int64>::max())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid offset {} in the cursor for queue {}", last_offset, queue);
        }
        last_offsets[queue] = last_offset;
    }

    connection = std::make_unique<RabbitMQConnection>(params.configuration, log);
    connection->connect();
    auto & amqp = connection->get();

    /// A stream queue requires a prefetch limit: it delivers no more than that many unacknowledged messages.
    amqp.qos(static_cast<UInt16>(std::clamp<size_t>(params.max_block_size, 1, 1000)));

    for (const auto & [queue, last_offset] : last_offsets)
    {
        /// `TAIL` skips the messages that are already in the queue: `next` starts at the first message published after
        /// the consumer attaches.
        const String start_offset = last_offset >= 0 ? std::to_string(last_offset + 1) : (stream_settings.tail ? "next" : "first");

        AMQP::FieldTable arguments;
        if (last_offset >= 0)
            arguments.addInteger("x-stream-offset", last_offset + 1);
        else
            arguments.addString("x-stream-offset", start_offset);

        queue_by_consumer_tag[amqp.consume(queue, arguments)] = queue;

        LOG_DEBUG(log, "Streaming RabbitMQ queue {} from offset {}", queue, start_offset);
    }
}

void RabbitMQStreamSource::reportFinalCursor() const
{
    /// Only an incremental refresh of a materialized view has the holder of the cursor.
    auto streaming_cursor = context->getStreamingCursor();
    if (!streaming_cursor)
        return;

    auto cursor = std::make_shared<CursorTreeNode>();
    for (const auto & [queue, last_offset] : last_offsets)
        if (last_offset >= 0)
            cursor->setValue(queue, last_offset);
    streaming_cursor->merge(cursor);
}

std::optional<Chunk> RabbitMQStreamSource::tryGenerate()
{
    /// An idle stream returns an empty chunk after a poll, so that the thread runs other processors in the meantime
    /// (e.g. the other tables of a `Merge` table) instead of waiting here.
    auto chunk = generate();
    if (!chunk && (stream_finished || isCancelled()))
        return std::nullopt;
    return chunk;
}

std::optional<RabbitMQStreamSource::Message> RabbitMQStreamSource::receiveMessage(uint64_t timeout_ms)
{
    auto & amqp = connection->get();
    Stopwatch watch;
    std::optional<AMQP::Delivery> delivery;
    while (!delivery && !isCancelled())
    {
        const uint64_t elapsed_ms = watch.elapsedMilliseconds();
        if (elapsed_ms >= timeout_ms)
            break;
        const uint64_t wait_ms = std::min(timeout_ms - elapsed_ms, RECEIVE_SLICE_MS);
        delivery = amqp.receiveDelivery(Poco::Timespan(static_cast<Poco::Timespan::TimeDiff>(wait_ms) * 1000));

        /// The broker closes the channel, but not the connection, e.g. if a queue cannot be consumed.
        if (const auto & reason = amqp.getChannelCloseReason(); !reason.empty())
            throw Exception(ErrorCodes::CANNOT_CONNECT_RABBITMQ,
                "The broker closed the channel of a streaming read from RabbitMQ: {}", reason);
    }

    if (!delivery)
        return std::nullopt;

    auto queue = queue_by_consumer_tag.find(delivery->consumer_tag);
    if (queue == queue_by_consumer_tag.end())
        throw Exception(ErrorCodes::CANNOT_CONNECT_RABBITMQ,
            "A streaming read from RabbitMQ got a message for the unknown consumer {}", delivery->consumer_tag);

    const auto offset = AMQP::findIntegerField(delivery->headers, "x-stream-offset");
    if (!offset || *offset < 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "A message of queue {} has no `x-stream-offset` header, so the queue is not a stream queue", queue->second);

    return Message{.queue = queue->second, .offset = *offset, .delivery = std::move(*delivery)};
}

Chunk RabbitMQStreamSource::generate()
{
    if (stream_finished)
        return {};

    if (!started)
    {
        start();
        started = true;
    }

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
    auto on_error = [&](const MutableColumns & result_columns, const ColumnCheckpoints & checkpoints, Exception & e) -> size_t
    {
        switch (params.handle_error_mode)
        {
            case StreamingHandleErrorMode::STREAM:
            {
                exception_message = e.message();
                for (size_t i = 0; i < result_columns.size(); ++i)
                {
                    result_columns[i]->rollback(*checkpoints[i]);
                    /// The default of the type, not of the column: e.g. zero is not a value of an `Enum` without it.
                    non_virtual_header.getByPosition(i).type->insertDefaultInto(*result_columns[i]);
                }
                return 1;
            }
            case StreamingHandleErrorMode::DEAD_LETTER_QUEUE:
            {
                /// The message produces no rows and is recorded in `system.dead_letter_queue`.
                exception_message = e.message();
                for (size_t i = 0; i < result_columns.size(); ++i)
                    result_columns[i]->rollback(*checkpoints[i]);
                is_dead_letter = true;
                return 0;
            }
            case StreamingHandleErrorMode::DEFAULT:
                throw std::move(e);
        }
    };

    StreamingFormatExecutor executor(non_virtual_header, std::move(create_format), std::move(on_error));

    const Field table_name = params.storage_id.getTableName();
    size_t total_rows = 0;

    /// The rows already read are returned once the flush interval passes since the start of the chunk, even if messages
    /// keep arriving faster than the poll timeout.
    Stopwatch flush_watch;
    const uint64_t flush_interval_ms = params.flush_interval_ms;

    while (!isCancelled() && total_rows < params.max_block_size)
    {
        uint64_t timeout_ms = params.poll_timeout_ms;
        if (total_rows && flush_interval_ms)
        {
            const uint64_t elapsed_ms = flush_watch.elapsedMilliseconds();
            if (elapsed_ms >= flush_interval_ms)
                break;
            timeout_ms = std::min(timeout_ms, flush_interval_ms - elapsed_ms);
        }

        auto received = receiveMessage(timeout_ms);
        if (!received)
        {
            if (total_rows || isCancelled())
                break;

            /// RabbitMQ does not report the end of a stream queue, so a bounded stream ends when it is idle.
            if (bounded)
            {
                reportFinalCursor();
                stream_finished = true;
            }
            break;
        }

        const auto & message = *received;
        const auto & delivery = message.delivery;

        /// A stream queue does not remove an acknowledged message; the acknowledgement only grants credit for more messages.
        connection->get().ack(delivery.delivery_tag, /* multiple */ false);

        /// A stream queue starts the delivery at the beginning of the chunk of the requested offset, so the messages
        /// before it may come again.
        if (message.offset <= last_offsets[message.queue])
            continue;

        exception_message.reset();
        is_dead_letter = false;
        ReadBufferFromMemory buf(delivery.body.data(), delivery.body.size());
        const size_t new_rows = delivery.body.empty() ? 0 : executor.execute(buf);
        last_offsets[message.queue] = message.offset;

        if (is_dead_letter)
            addToDeadLetterQueue(message, *exception_message);

        /// The headers are decoded as in `RabbitMQSource`. The broker adds `x-stream-offset` to every message of a stream queue.
        Field headers;
        if (new_rows && headers_position)
        {
            Map map;
            for (const auto & [header_name, header_value] : AMQP::decodeFieldTable(delivery.headers))
                map.push_back(Field(Tuple{Field(header_name), Field(header_value)}));
            headers = std::move(map);
        }

        for (size_t i = 0; i < new_rows; ++i)
        {
            for (size_t column_index = 0; column_index < virtual_columns.size(); ++column_index)
            {
                const auto & name = virtual_header.getByPosition(column_index).name;
                auto & column = virtual_columns[column_index];
                if (name == "_exchange_name")
                    column->insert(params.exchange_name);
                else if (name == "_channel_id")
                    column->insert(channel_id);
                else if (name == "_delivery_tag")
                    column->insert(delivery.delivery_tag);
                else if (name == "_redelivered")
                    column->insert(delivery.redelivered);
                else if (name == "_message_id")
                    column->insert(delivery.message_id);
                else if (name == "_timestamp")
                    column->insert(delivery.timestamp);
                else if (name == "_table")
                    column->insert(table_name);
                else if (name == "_raw_message" && exception_message)
                    column->insertData(delivery.body.data(), delivery.body.size());
                else if (name == "_error" && exception_message)
                    column->insertData(exception_message->data(), exception_message->size());
                else if (name == "_headers")
                    column->insert(headers);
                else
                    column->insertDefault();
            }
        }
        total_rows += new_rows;
    }

    if (!total_rows)
        return {};

    auto result_block = non_virtual_header.cloneWithColumns(executor.getResultColumns());
    auto virtual_block = virtual_header.cloneWithColumns(std::move(virtual_columns));

    /// The requested columns, in the order of the header. A subcolumn is extracted from its parsed parent column.
    const auto & columns = storage_snapshot->metadata->getColumns();
    const auto & header = getPort().getHeader();
    Columns output_columns;
    output_columns.reserve(header.columns());
    for (const auto & output : header)
    {
        if (auto column = columns.tryGetColumnOrSubcolumn(GetColumnsOptions::All, output.name))
        {
            ColumnPtr parent;
            if (const auto * parsed = result_block.findByName(column->getNameInStorage()))
                parent = parsed->column;
            else
                parent = column->getTypeInStorage()->createColumnConstWithDefaultValue(total_rows)->convertToFullColumnIfConst();

            if (column->isSubcolumn())
                output_columns.push_back(column->getTypeInStorage()->getSubcolumn(column->getSubcolumnName(), parent));
            else
                output_columns.push_back(std::move(parent));
        }
        else
        {
            output_columns.push_back(virtual_block.getByName(output.name).column);
        }
    }

    return Chunk(std::move(output_columns), total_rows);
}

void RabbitMQStreamSource::addToDeadLetterQueue(const Message & message, const String & error) const
{
    auto dead_letter_queue = context->getDeadLetterQueue();
    if (!dead_letter_queue)
    {
        LOG_WARNING(log, "Table system.dead_letter_queue is not configured, skipping message");
        return;
    }

    const auto time_now = std::chrono::system_clock::now();
    dead_letter_queue->add([&](DeadLetterQueueElement & element)
    {
        element = DeadLetterQueueElement{
            .table_engine = DeadLetterQueueElement::StreamType::RabbitMQ,
            .event_time = timeInSeconds(time_now),
            .event_time_microseconds = timeInMicroseconds(time_now),
            .database = params.storage_id.database_name,
            .table = params.storage_id.table_name,
            .raw_message = message.delivery.body,
            .error = error,
            .details = DeadLetterQueueElement::RabbitMQDetails{
                .exchange_name = params.exchange_name,
                .message_id = message.delivery.message_id,
                .timestamp = message.delivery.timestamp,
                .redelivered = message.delivery.redelivered,
                .delivery_tag = message.delivery.delivery_tag,
                .channel_id = channel_id,
            },
        };
    });
}

}
