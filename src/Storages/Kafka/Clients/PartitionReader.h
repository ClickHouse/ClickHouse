#pragma once

#include <Storages/Kafka/Clients/Client.h>

#include <chrono>
#include <optional>
#include <vector>

namespace DB::Kafka
{

/// Stateful convenience over Client::fetch for one topic-partition: tracks the
/// position, buffers the overflow when max_records caps a poll, advances past
/// control batches. Maps 1:1 onto the StorageKafka2 consumption pattern
/// (KafkaConsumer2::consume). Not thread-safe — use one instance per consuming
/// thread, like every ClickHouse consumer object.
class PartitionReader
{
public:
    PartitionReader(Client & client_, TopicPartition tp_, Int64 start_offset_);
    /// Resolves earliest/latest/by-timestamp into the start position first.
    PartitionReader(Client & client_, TopicPartition tp_, OffsetSpec start, std::chrono::milliseconds timeout);

    /// Records from the current position, at most max_records. Returns
    /// buffered records immediately; otherwise long-polls the broker for up to
    /// max_wait (plus a round-trip margin). An empty result means "nothing new
    /// within max_wait".
    std::vector<Record> poll(std::chrono::milliseconds max_wait, size_t max_records = SIZE_MAX);

    /// Next offset the caller has not seen yet.
    [[nodiscard]] Int64 position() const { return pos; }
    void seek(Int64 offset);

    [[nodiscard]] const TopicPartition & topicPartition() const { return tp; }
    /// High watermark observed by the most recent fetch, -1 before the first.
    [[nodiscard]] Int64 highWatermark() const { return high_watermark; }
    /// Per-fetch partition byte budget (default 1 MiB).
    void setFetchMaxBytes(Int32 max_bytes) { fetch_max_bytes = max_bytes; }
    /// The broker holds a fetch, up to the `max_wait` of the poll, while it has less than that (default 1 byte).
    void setFetchMinBytes(Int32 min_bytes) { fetch_min_bytes = min_bytes; }

private:
    using Clock = std::chrono::steady_clock;

    /// The replica that the leader named for the fetches of this partition (KIP-392).
    struct ReadReplica
    {
        Int32 node_id = -1;
        Clock::time_point expires_at{};
    };

    void serve(std::vector<Record> & out, size_t max_records);

    Client & client;
    TopicPartition tp;
    Int64 pos = 0;
    Int64 high_watermark = -1;
    Int32 fetch_max_bytes = 1 << 20;
    Int32 fetch_min_bytes = 1;
    /// Fetched-but-not-yet-served records plus where the last fetch ended
    /// (which can be past the last record: trailing control batches).
    std::vector<Record> buffer;
    size_t buffer_pos = 0;
    Int64 fetched_next_offset = -1;
    /// Where the fetches go instead of the leader, until the replica fails or the choice gets old.
    std::optional<ReadReplica> read_replica;
};

}
