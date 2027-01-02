#pragma once

#include <Core/StreamingHandleErrorMode.h>
#include <Formats/FormatSettings.h>
#include <Processors/ISource.h>
#include <Storages/RabbitMQ/RabbitMQConsumer.h>
#include <Storages/RabbitMQ/StorageRabbitMQ.h>

#include <mutex>
#include <optional>


namespace DB
{

class RabbitMQSource final : public ISource
{

public:
    RabbitMQSource(
            StorageRabbitMQ & storage_,
            const StorageSnapshotPtr & storage_snapshot_,
            ContextPtr context_,
            const Names & columns,
            size_t max_block_size_,
            UInt64 max_execution_time_,
            StreamingHandleErrorMode handle_error_mode_,
            bool nack_broken_messages_,
            bool ack_in_suffix,
            LoggerPtr log_,
            std::optional<UInt64> cancel_epoch_ = {},
            bool wait_on_worker_ = false);

    ~RabbitMQSource() override;

    String getName() const override { return storage.getName(); }
    String getChannelID() const { return consumer->getChannelID(); }

    Chunk generate() override;

    bool hasPendingMessages() const { return consumer && consumer->hasPendingMessages(); }
    [[nodiscard]] std::unique_lock<std::mutex> lockConsumer() { return consumer ? consumer->lockForUse() : std::unique_lock<std::mutex>{}; }
    bool needChannelUpdate();
    void updateChannel();
    bool sendAck();
    bool sendNack(bool requeue = false);

    bool wasConsumptionAborted() const { return consumption_aborted; }

    /// The format settings for parsing the data consumed in the background, pinned to the engine context so the definer's
    /// profile cannot change how the data is parsed (see `StreamingSQLSecurity::makeParsingFormatSettings`). A background
    /// streaming source must set this; a direct `SELECT` leaves it empty, so the format uses `context`'s settings.
    void setParsingFormatSettings(std::optional<FormatSettings> value) { parsing_format_settings = std::move(value); }

    /// Leaves the virtual column `_headers` empty. For a caller that knows that it is not read.
    void setSkipHeaders(bool value) { skip_headers = value; }

private:
    StorageRabbitMQ & storage;
    StorageSnapshotPtr storage_snapshot;
    ContextPtr context;
    const Names column_names;
    const size_t max_block_size;
    const StreamingHandleErrorMode handle_error_mode;
    const bool ack_in_suffix;
    const bool nack_broken_messages;

    bool is_finished = false;
    bool consumption_aborted = false;
    /// Set only for a REFRESH-while-stopped background cycle; see waitUntilMessage.
    bool wait_on_worker = false;
    const Block non_virtual_header;
    const Block virtual_header;
    /// Absent if the table has its own column `_headers`.
    const std::optional<size_t> headers_position;
    bool skip_headers = false;
    const UInt64 cancel_epoch;

    LoggerPtr log;
    RabbitMQConsumerPtr consumer;

    uint64_t max_execution_time_ms = 0;
    Stopwatch total_stopwatch {CLOCK_MONOTONIC_COARSE};
    /// Per-source deadline for the self-driving REFRESH cycle (see waitUntilMessage).
    std::optional<Stopwatch> drive_stopwatch;

    RabbitMQConsumer::CommitInfo commit_info;
    /// Pinned to the engine context when parsing as the definer, so the definer's profile cannot change how the data is
    /// parsed. Empty for a direct `SELECT` and for parsing without a definer: then the format uses `context`'s settings.
    std::optional<FormatSettings> parsing_format_settings;

    RabbitMQSource(
        StorageRabbitMQ & storage_,
        const StorageSnapshotPtr & storage_snapshot_,
        std::pair<Block, Block> headers,
        ContextPtr context_,
        const Names & columns,
        size_t max_block_size_,
        UInt64 max_execution_time_,
        StreamingHandleErrorMode handle_error_mode_,
        bool nack_broken_messages_,
        bool ack_in_suffix,
        LoggerPtr log_,
        std::optional<UInt64> cancel_epoch_ = {},
        bool wait_on_worker_ = false);

    Chunk generateImpl(std::unique_lock<std::mutex> & consumer_lock);

    /// Absolute budget bounding the whole self-driving REFRESH cycle: the flush interval when set, else
    /// a finite default (the flush interval may be 0, i.e. no per-cycle time budget).
    uint64_t driveBudgetMs() const;

    /// Wait on this worker until a message is pending (bounded, cancel-aware).
    /// Returns true if a message is now pending, false if it timed out / was cancelled / stopped.
    bool waitUntilMessage();
};

}
