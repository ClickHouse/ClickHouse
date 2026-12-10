#pragma once

#include <Core/Block.h>
#include <Core/StreamingHandleErrorMode.h>
#include <Core/Streaming/Settings.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/StorageID.h>
#include <Processors/ISource.h>
#include <Storages/StorageSnapshot.h>
#include <Storages/Kafka/Clients/Client.h>
#include <Storages/Kafka/Clients/PartitionReader.h>
#include <Common/Logger.h>
#include <Common/Stopwatch.h>
#include <Common/TimerDescriptor.h>

#include <atomic>
#include <chrono>
#include <map>
#include <memory>
#include <optional>


namespace DB
{

/// Reads the topics of a `Kafka` table for a streaming query (`SELECT ... FROM kafka_table STREAM`).
///
/// Unlike a direct `SELECT` from the table, it does not consume the messages on behalf of the consumer group:
/// it does not join the group, does not use the offsets committed by the group and never commits.
/// Instead, it reads all partitions of the topics, starting at the cursor of the query:
///     {'<topic>': {'<partition>': <offset of the last read message>, ...}, ...}
/// The cursor splits its keys by dots, so a dot in a topic name is written as `%2E` (and `%` as `%25`).
/// A partition absent in the cursor is read from the beginning. An offset outside of a partition is an error.
/// The cursor of the read can be reconstructed from the `_topic`, `_partition` and `_offset` virtual columns.
///
/// A bounded stream (`STREAM BOUNDED`) finishes once it reaches the end of every partition (at the start of the read).
/// For an incremental refresh of a materialized view, it reports the cursor it advanced to through `Context::getStreamingCursor`.
/// An unbounded stream checks the topics for new partitions periodically.
///
/// The partitions are read with the in-tree client (`Storages/Kafka/Clients`), one `Kafka::PartitionReader` each.
/// The client is synchronous, so the fetches do not wait on the broker. When a round over the partitions returns
/// nothing, the source does not occupy a thread of the pipeline: `prepare` returns `Async` on a timer of
/// `kafka_poll_timeout_ms` (at most 100 ms), and the next round starts when it fires.
/// The cancellation of the query interrupts the requests to the brokers.
class KafkaStreamSource final : public ISource
{
public:
    struct Params
    {
        Kafka::ClientConfig client_configuration;
        /// How many bytes of a partition one fetch asks for.
        Int32 fetch_max_bytes = 1 << 20;
        /// The broker holds a fetch, up to `fetch_max_wait`, while it has less than that.
        Int32 fetch_min_bytes = 1;
        /// How long the broker holds one fetch at most.
        std::chrono::milliseconds fetch_max_wait{500};
        Names topics;
        String format_name;
        StreamingHandleErrorMode handle_error_mode = StreamingHandleErrorMode::DEFAULT;
        size_t schema_registry_skip_bytes = 0;
        size_t poll_max_batch_size = 0;
        size_t poll_timeout_ms = 0;
        size_t max_block_size = 0;
        StorageID storage_id = StorageID::createEmpty();
    };

    KafkaStreamSource(
        Params params_,
        const StorageSnapshotPtr & storage_snapshot_,
        const ContextPtr & context_,
        const Names & columns,
        const StreamSettings & stream_settings_,
        LoggerPtr log_);

    ~KafkaStreamSource() override;

    String getName() const override { return "KafkaStreamSource"; }
    bool isUnboundedSource() const override { return stream_settings.subscribe_for_updates; }

    Chunk generate() override;
    std::optional<Chunk> tryGenerate() override;
    void onCancel() noexcept override;

#if defined(OS_LINUX) || defined(OS_DARWIN)
    Status prepare() override;
    void work() override;
    int schedule() override;
#endif

private:
    struct PartitionState
    {
        /// The offset of the last message read (or of the cursor), -1 if nothing was read.
        Int64 last_offset = -1;
        /// The end of the partition is reached (for a bounded stream).
        bool reached_end = false;
        /// The end of a bounded stream: the last stable offset of the partition at its start.
        Int64 end_offset = 0;
        /// The beginning of the partition at the start of a bounded stream, where it is read from without a cursor.
        Int64 start_offset = 0;
        /// Reads the partition from the offset after `last_offset`, created when the partition is read first.
        std::unique_ptr<Kafka::PartitionReader> reader;
    };

    using TopicPartition = std::pair<String, Int32>;

    Chunk generateImpl();
    void start();
    /// Adds the partitions of the topics that are not known yet.
    void discoverPartitions();
    Kafka::PartitionReader & getReader(const TopicPartition & topic_partition, PartitionState & state);
    bool allPartitionsReachedEnd() const;
    void finishIfAllPartitionsReachedEnd();
    /// Marks the end of a bounded stream reached in the partition: the cursor is the last offset of the stream,
    /// also when it is a control batch (e.g. a transaction marker) or an aborted message, which are not returned.
    static void markReachedEnd(PartitionState & state);
    void reportFinalCursor() const;

    Params params;
    StorageSnapshotPtr storage_snapshot;
    ContextPtr context;
    const StreamSettings stream_settings;
    LoggerPtr log;

    const Block non_virtual_header;
    /// Without the virtual columns that a physical column of the table shadows.
    Block virtual_header;
    /// The columns of the query, which can be subcolumns of the columns of the table.
    NamesAndTypes requested_columns;

    /// The offsets of the cursor of the query, including the partitions that do not exist yet.
    std::map<TopicPartition, Int64> cursor_offsets;

    /// Set by `onCancel`: interrupts the requests to the brokers of the thread that reads, see `Kafka::Net::InterruptionScope`.
    std::atomic<bool> cancelled_flag = false;
    /// Created in the constructor (it does not connect to the brokers), so that `onCancel` can use it from another thread.
    /// Declared before the partitions, so that their readers are destroyed before it.
    std::unique_ptr<Kafka::Client> client;
    std::map<TopicPartition, PartitionState> partitions;
    bool started = false;
    /// The partition that the next round over the partitions starts with.
    std::optional<TopicPartition> next_partition;
    /// For an unbounded stream: the time since the last check for new partitions.
    Stopwatch since_partitions_discovery;
    /// The last round over the partitions returned nothing: the next one waits for messages.
    bool idle = false;
#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// Armed when the source gets idle: `prepare` returns `Async` on it, so that an idle source does not occupy a thread.
    TimerDescriptor idle_timer;
#endif
    bool stream_finished = false;
};

}
