#pragma once

#include <Core/Block.h>
#include <Core/StreamingHandleErrorMode.h>
#include <Core/Streaming/Settings.h>
#include <Interpreters/Context_fwd.h>
#include <Processors/ISource.h>
#include <Storages/NATS/NATSConnection.h>
#include <Storages/StorageSnapshot.h>
#include <Common/Logger.h>

#include <chrono>
#include <memory>
#include <optional>
#include <vector>

#include <Poco/JSON/Object.h>


namespace DB
{

/// Reads the JetStream stream of a `NATS` table for a streaming query (`SELECT ... FROM nats_table STREAM`).
///
/// Unlike a direct `SELECT` from the table, it does not use the durable consumer of the table and does not
/// acknowledge the messages. It creates an ephemeral pull consumer of the subjects of the table, starting
/// after the stream sequence in the cursor of the query:
///     {'<stream name>': <stream sequence of the last read message>}
/// Without the cursor, the stream is read from the beginning.
///
/// A bounded stream (`STREAM BOUNDED`) finishes once it has read all the messages of the stream at its start;
/// the messages published later are not read. For an incremental refresh of a materialized view, it reports
/// the last sequence of the stream at its start as the cursor through `Context::getStreamingCursor`, before
/// it returns any rows.
class NATSStreamSource final : public ISource
{
public:
    struct Params
    {
        /// A connection of this read only. The table keeps it alive while the read does not use it.
        NATSStreamConnectionPtr connection;
        String stream_name;
        std::vector<String> subjects;
        String format_name;
        StreamingHandleErrorMode handle_error_mode = StreamingHandleErrorMode::DEFAULT;
        size_t max_block_size = 0;
        size_t poll_timeout_ms = 0;
        String table_name;
    };

    NATSStreamSource(
        Params params_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        const Names & columns,
        const StreamSettings & stream_settings_,
        LoggerPtr log_);

    ~NATSStreamSource() override;

    String getName() const override { return "NATSStreamSource"; }

    /// An unbounded read waits for new messages and never finishes on its own. The pipeline must know this,
    /// so that it does not choose operators that wait for the end of their input (e.g. external `DISTINCT`).
    bool isUnboundedSource() const override { return stream_settings.subscribe_for_updates; }

    Status prepare() override;
    Chunk generate() override;
    std::optional<Chunk> tryGenerate() override;

private:
    void start();
    bool hasNothingPending();
    void reportCursor(UInt64 sequence) const;

    /// Sends a request to the JetStream API and returns its reply, throws if the reply is an error.
    Poco::JSON::Object::Ptr requestAPI(const String & subject, const String & data, const String & action);

    /// Requests at most `batch` messages from the consumer and returns the ones that arrived until `deadline`. Messages that
    /// arrive late for a previous request are returned too, they come in the order of the consumer.
    std::vector<NATSClient::Message> fetch(size_t batch, std::chrono::steady_clock::time_point deadline);

    Params params;
    StorageSnapshotPtr storage_snapshot;
    ContextPtr context;
    const StreamSettings stream_settings;
    LoggerPtr log;

    const Block non_virtual_header;
    const Block virtual_header;

    /// The name of the ephemeral consumer created for this read.
    String consumer_name;

    /// The subscription to `<inbox>.*`, the reply subjects of the pull requests.
    String inbox;
    UInt64 sid = 0;
    /// The number of pull requests sent: each one has its own reply subject, to tell the end of the current request from
    /// the end of an earlier one, which the client stopped waiting for.
    UInt64 num_pull_requests = 0;

    /// The stream sequence of the last read message (or of the cursor), 0 if nothing was read.
    UInt64 last_sequence = 0;
    /// For a bounded read, the last stream sequence at its start: later messages are not read.
    UInt64 end_sequence = 0;
    /// The number of messages received by the consumer.
    UInt64 received_messages = 0;
    /// The subjects of the table overlap, so the consumer reads all the subjects of the stream, and the messages
    /// of the other subjects are skipped here.
    bool filter_subjects_locally = false;
    bool started = false;
    bool stream_finished = false;
};

}
