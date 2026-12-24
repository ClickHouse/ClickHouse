#pragma once

#include <Core/StreamingHandleErrorMode.h>
#include <Formats/FormatSettings.h>
#include <Processors/ISource.h>
#include <Storages/NATS/INATSConsumer.h>
#include <Storages/NATS/StorageNATS.h>
#include <Common/Logger.h>

#include <optional>


namespace DB
{

class NATSSource final : public ISource
{
public:
    NATSSource(
        StorageNATS & storage_,
        const StorageSnapshotPtr & storage_snapshot_,
        ContextPtr context_,
        const Names & columns,
        size_t max_block_size_,
        StreamingHandleErrorMode handle_error_mode_,
        std::optional<UInt64> cancel_epoch_ = {});

    ~NATSSource() override;

    String getName() const override { return storage.getName(); }
    INATSConsumerPtr getConsumer() { return consumer; }

    Chunk generate() override;

    bool queueEmpty() const
    {
        if (!consumer)
            return true;
        auto lock = consumer->lockForUse();
        return consumer->queueEmpty();
    }

    void setTimeLimit(Poco::Timespan max_execution_time_) { max_execution_time = max_execution_time_; }

    void setWaitForFlushInterval(bool value) { wait_for_flush_interval = value; }

    void setCommitOnSelect(bool value) { commit_on_select = value; }

    /// A source of a streaming cycle into the materialized views rather than of a direct `SELECT`.
    void setBackgroundStreaming(bool value) { background_streaming = value; }

    /// The format settings for parsing the data consumed in the background, pinned to the engine context so the definer's
    /// profile cannot change how the data is parsed (see `StreamingSQLSecurity::makeParsingFormatSettings`). A background
    /// streaming source must set this; a direct `SELECT` leaves it empty, so the format uses `context`'s settings.
    void setParsingFormatSettings(std::optional<FormatSettings> value) { parsing_format_settings = std::move(value); }

    bool wasConsumptionAborted() const { return consumption_aborted; }

private:
    /// `consumer_lock` is released while the format parses a message.
    Chunk generateImpl(std::unique_lock<std::mutex> & consumer_lock);
    bool checkTimeLimit() const;
    /// Waits `nats_reconnect_wait` before the next attempt to connect, unless the query is cancelled or its time is up.
    void waitBeforeReconnect();

    StorageNATS & storage;
    StorageSnapshotPtr storage_snapshot;
    ContextPtr context;
    LoggerPtr log;
    Names column_names;
    const size_t max_block_size;
    StreamingHandleErrorMode handle_error_mode;

    bool is_finished = false;
    bool consumption_aborted = false;
    const Block non_virtual_header;
    const Block virtual_header;
    /// Epoch snapshot taken when this source starts; a SYSTEM STOP/CANCEL that advances the storage's
    /// cancel epoch past this value aborts this source's in-flight block (see StreamingBackgroundControl).
    const UInt64 cancel_epoch;

    INATSConsumerPtr consumer;
    bool unsubscribe_on_destroy = false;
    /// The connection was lost, and the consumer has not subscribed again yet.
    bool resubscribe_pending = false;

    Poco::Timespan max_execution_time = 0;
    bool wait_for_flush_interval = false;
    bool commit_on_select = false;
    bool background_streaming = false;
    Stopwatch total_stopwatch {CLOCK_MONOTONIC_COARSE};
    /// Pinned to the engine context when parsing as the definer, so the definer's profile cannot change how the data is
    /// parsed. Empty for a direct `SELECT` and for parsing without a definer: then the format uses `context`'s settings.
    std::optional<FormatSettings> parsing_format_settings;

    NATSSource(
        StorageNATS & storage_,
        const StorageSnapshotPtr & storage_snapshot_,
        std::pair<Block, Block> headers,
        ContextPtr context_,
        const Names & columns,
        size_t max_block_size_,
        StreamingHandleErrorMode handle_error_mode_,
        std::optional<UInt64> cancel_epoch_ = {});
};

}
