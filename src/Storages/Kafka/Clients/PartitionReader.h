#pragma once

#include <Storages/Kafka/Clients/Client.h>
#include <Storages/Kafka/Clients/PartitionStatistics.h>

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

    /// Records from the current position, at most `max_records`. Returns
    /// buffered records immediately; otherwise fetches from the broker until
    /// records arrive or `max_wait` is over (plus a round-trip margin): a fetch
    /// that the broker answers with nothing, after it has held it for the
    /// fetch max wait, is sent again. An empty result means "nothing new
    /// within `max_wait`". With a fetch max wait of zero it is one fetch.
    std::vector<Record> poll(std::chrono::milliseconds max_wait, size_t max_records = SIZE_MAX);

    /// Next offset the caller has not seen yet.
    [[nodiscard]] Int64 position() const { return statistics.position; }
    void seek(Int64 offset);

    [[nodiscard]] const TopicPartition & topicPartition() const { return statistics.partition; }
    /// High watermark observed by the most recent fetch, -1 before the first.
    [[nodiscard]] Int64 highWatermark() const { return statistics.high_watermark; }
    [[nodiscard]] const PartitionStatistics & getStatistics() const { return statistics; }
    void setCommittedOffset(Int64 offset) { statistics.committed_offset = offset; }
    [[nodiscard]] UInt64 fetchRequests() const { return fetch_requests; }
    [[nodiscard]] UInt64 fetchErrors() const { return fetch_errors; }
    /// The partition has records after the position that a poll gets without waiting for them: the ones
    /// that are fetched already, or, as far as the most recent fetch saw, the ones that the next fetch
    /// brings at once. It is a hint: the end of the partition that it compares the position with is
    /// as old as that fetch.
    [[nodiscard]] bool hasMore() const;
    /// Per-fetch partition byte budget (default 1 MiB).
    void setFetchMaxBytes(Int32 max_bytes) { fetch_max_bytes = max_bytes; }
    /// The broker holds a fetch, up to the fetch max wait, while it has less than that (default 1 byte).
    void setFetchMinBytes(Int32 min_bytes) { fetch_min_bytes = min_bytes; }
    /// How long the broker holds one fetch at most (default 500 ms): after that it answers with what it has,
    /// which is less than the fetch min bytes, or nothing. It is not the time of a poll, which is `max_wait`.
    void setFetchMaxWait(std::chrono::milliseconds max_wait) { fetch_max_wait = max_wait; }

private:
    using Clock = std::chrono::steady_clock;

    /// The replica that the leader named for the fetches of this partition (KIP-392).
    struct ReadReplica
    {
        Int32 node_id = -1;
        Clock::time_point expires_at{};
    };

    void serve(std::vector<Record> & out, size_t max_records);
    /// One fetch, which the broker holds for `wait` at most, into the buffer. Returns false when the poll
    /// has to end without it: the replica that the fetch was sent to cannot serve it.
    bool fetchIntoBuffer(std::chrono::milliseconds wait);

    Client & client;
    PartitionStatistics statistics;
    UInt64 fetch_requests = 0;
    UInt64 fetch_errors = 0;
    Int32 fetch_max_bytes = 1 << 20;
    Int32 fetch_min_bytes = 1;
    std::chrono::milliseconds fetch_max_wait{500};
    /// Fetched-but-not-yet-served records plus where the last fetch ended
    /// (which can be past the last record: trailing control batches).
    VectorWithMemoryTracking<Record> buffer;
    size_t buffer_pos = 0;
    /// Where the fetches go instead of the leader, until the replica fails or the choice gets old.
    std::optional<ReadReplica> read_replica;
};

}
