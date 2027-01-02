#pragma once

#include <Core/Block.h>
#include <Core/StreamingHandleErrorMode.h>
#include <Core/Streaming/Settings.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/ISource.h>
#include <Storages/RabbitMQ/RabbitMQConnection.h>
#include <Parsers/StorageID.h>
#include <Storages/StorageSnapshot.h>
#include <Common/Logger.h>

#include <map>
#include <memory>
#include <optional>


namespace DB
{

/// Reads the stream queues (`x-queue-type = stream`) of a `RabbitMQ` table for a streaming query
/// (`SELECT ... FROM rabbitmq_table STREAM`).
///
/// A stream queue keeps its messages after they are consumed and lets a consumer start at an offset.
/// Unlike a direct `SELECT` from the table, this source uses its own connection and does not take
/// the messages away from the consumers of the table. It starts after the offsets in the cursor of the query:
///     {'<queue name>': <offset of the last read message>, ...}
/// A queue absent in the cursor is read from the beginning, or, with `TAIL`, from the first message published after the start.
///
/// RabbitMQ does not report the end of a stream queue, so a bounded stream (`STREAM BOUNDED`) finishes
/// once no message arrives during `poll_timeout_ms`. A chunk is returned once `flush_interval_ms` passes since its start.
class RabbitMQStreamSource final : public ISource
{
public:
    struct Params
    {
        RabbitMQConfiguration configuration;
        std::vector<String> queues;
        String exchange_name;
        String format_name;
        StreamingHandleErrorMode handle_error_mode = StreamingHandleErrorMode::DEFAULT;
        size_t max_block_size = 0;
        size_t poll_timeout_ms = 0;
        /// The rows read are returned once this much time passes since the start of a chunk (0 - only by the row limit).
        size_t flush_interval_ms = 0;
        StorageID storage_id = StorageID::createEmpty();
    };

    RabbitMQStreamSource(
        Params params_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        const Names & columns,
        const StreamSettings & stream_settings_,
        LoggerPtr log_);

    ~RabbitMQStreamSource() override;

    String getName() const override { return "RabbitMQStreamSource"; }

    Chunk generate() override;
    std::optional<Chunk> tryGenerate() override;

    /// An unbounded stream never ends by itself, so the pipeline must not rely on its end
    /// (e.g. spill `DISTINCT` to disk and wait for the end of data to emit the rest).
    bool isUnboundedSource() const override { return stream_settings.subscribe_for_updates; }

private:
    struct Message
    {
        String queue;
        Int64 offset = 0;
        AMQP::Delivery delivery;
    };

    void start();
    void reportFinalCursor() const;

    /// Waits for the next message at most `timeout_ms`, checking for the cancellation of the query meanwhile.
    std::optional<Message> receiveMessage(uint64_t timeout_ms);

    void addToDeadLetterQueue(const Message & message, const String & error) const;

    Params params;
    StorageSnapshotPtr storage_snapshot;
    ContextPtr context;
    const StreamSettings stream_settings;
    LoggerPtr log;

    const Block non_virtual_header;
    const Block virtual_header;
    /// The position of the `_headers` virtual column, absent if the table has its own column `_headers`.
    const std::optional<size_t> headers_position;

    std::unique_ptr<RabbitMQConnection> connection;
    /// The identity of the single channel of the connection, unique for each streaming read, because the delivery tags
    /// are numbered per channel. It is the `_channel_id` virtual column.
    const String channel_id;
    /// Consumer tag -> the queue it consumes.
    std::map<String, String> queue_by_consumer_tag;

    /// Queue name -> the offset of the last read message (or of the cursor), -1 if nothing was read.
    std::map<String, Int64> last_offsets;
    bool started = false;
    bool stream_finished = false;
};

}
