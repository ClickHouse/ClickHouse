#pragma once

#include <Storages/Kafka/Clients/Client.h>

#include <chrono>
#include <limits>
#include <memory>
#include <optional>
#include <vector>

namespace DB::Kafka
{

/// Pipelined ("async") producer for one topic-partition — zero threads, like
/// everything else here: progress happens only inside send()/pump()/poll()/flush()
/// on the caller's thread; between calls, pending acks sit in the kernel
/// socket buffer.
///
/// send() encodes the records into wire batches (auto-split under the
/// broker's batch limit), takes them over, writes them on a held connection
/// and returns WITHOUT waiting for acks, keeping at most max_in_flight produce
/// requests outstanding (it blocks on the oldest ack when the window is full).
/// flush() drains every outstanding ack.
///
/// Semantics:
///  * The producer owns a batch from the moment it is accepted until it is
///    acknowledged or fails for good. A batch that hit a transient condition -
///    a lost connection, a moved partition leader, not enough replicas - is
///    sent again after a pause, until `delivery_timeout` passes since it was
///    accepted or until it has been sent again `max_retries` times.
///    Like in other clients without idempotence, a batch that is sent
///    again can be written twice (the broker wrote it, the acknowledgement was
///    lost) and can be written after a later batch.
///  * `ErrorKind::Timeout` from send()/pump()/flush() only says that the work
///    is not finished by the caller's deadline. Nothing is lost and nothing has
///    to be passed again: call pump() or flush() to continue.
///  * Any other exception is the final failure of some batches: the broker
///    rejected them with an error that another attempt cannot fix, or they
///    were not delivered in `delivery_timeout` or in `max_retries` more
///    attempts. The producer stays usable; the
///    batches that are not affected are still drainable.
///  * Not thread-safe: one instance per producing thread.
class PartitionProducer
{
public:
    struct Options
    {
        /// -1 = all ISR, 1 = leader only, 0 = fire-and-forget (no acks, no
        /// tracking; poll/flush return nothing).
        Int16 acks = -1;
        /// Produce requests kept in flight before send() blocks on an ack.
        size_t max_in_flight = 5;
        /// Wire-size threshold for splitting records into batches. Must stay
        /// under the broker's message.max.bytes (default 1 MiB). Applies to the
        /// uncompressed record data.
        size_t max_batch_bytes = 900UL * 1024;
        Compression compression = Compression::None;
        /// -1 = the codec's default level.
        int compression_level = -1;
        /// How long a batch may stay undelivered before the producer gives up
        /// on it (`message.timeout.ms` of librdkafka). Not set: no limit, a record waits for the brokers
        /// for as long as its producer lives (`message.timeout.ms = 0`).
        std::optional<std::chrono::milliseconds> delivery_timeout{std::chrono::milliseconds{300'000}};
        /// The pause before a batch is sent again.
        std::chrono::milliseconds retry_backoff{100};
        /// How many times a batch that was on the wire and was not acknowledged
        /// is sent again before the producer gives up on it
        /// (`message.send.max.retries` of librdkafka). Zero: every batch is sent
        /// at most once.
        size_t max_retries = std::numeric_limits<size_t>::max();
        /// How long a broker may wait for the acknowledgements of the replicas
        /// before it answers with an error (`request.timeout.ms` of a producer
        /// of librdkafka). By default it is the request timeout of the client,
        /// but not less than a second and not more than 30 seconds.
        std::optional<std::chrono::milliseconds> ack_timeout{};
        /// Whether `poll` and `flush` return the acknowledgements. They wait for the caller, one for every
        /// delivered batch, so a caller that does not take them (a failed delivery is an exception anyway)
        /// turns it off, and then the producer keeps nothing about a delivered batch.
        bool collect_acks = true;
    };

    /// One acknowledged produce request.
    struct Ack
    {
        Int64 base_offset = -1;
        Int64 log_append_time_ms = -1;
        size_t record_count = 0;
    };

    PartitionProducer(Client & client, TopicPartition tp); // default Options
    PartitionProducer(Client & client, TopicPartition tp, Options options);
    /// Internal/testing: bind directly to a cluster.
    PartitionProducer(Cluster & cluster, TopicPartition tp, Options options);
    ~PartitionProducer();
    PartitionProducer(const PartitionProducer &) = delete;
    PartitionProducer & operator=(const PartitionProducer &) = delete;

    /// Accept the records: encode them into batches and queue the batches. No
    /// I/O. Record offsets are assigned by the broker; set
    /// key/value/headers/timestamp_ms (-1 = now).
    void enqueue(const std::vector<Record> & records);
    /// The same for the records that the caller accepted earlier:
    /// `delivery_timeout` is counted from `accepted_at`.
    void enqueue(const std::vector<Record> & records, std::chrono::steady_clock::time_point accepted_at);

    /// Put the accepted batches on the wire. Blocks only while the in-flight
    /// window is full or a failed batch waits for its next attempt.
    void pump(std::chrono::milliseconds timeout);

    /// enqueue() + pump().
    void send(const std::vector<Record> & records, std::chrono::milliseconds timeout);

    /// Collect acks without blocking for new ones: drains whatever responses
    /// already arrived, returns everything collected since the last call.
    std::vector<Ack> poll();

    /// Wait for every outstanding ack; returns all acks collected since the
    /// last poll()/flush().
    std::vector<Ack> flush(std::chrono::milliseconds timeout);

    /// Produce requests currently awaiting an ack.
    [[nodiscard]] size_t inFlight() const;
    /// Accepted batches that are not on the wire: not sent yet, or waiting to be sent again.
    [[nodiscard]] size_t queued() const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

/// The reason why records are not delivered, after one more attempt has failed with `error` and has
/// lasted for `lasted`; `reason` is what was known before it. For `PartitionProducer` and `TopicProducer`.
///
/// `stopped` tells that the attempt ended by a timeout at the moment when the records could not wait any
/// longer. The steps of a producer are limited by the time that is left to its records, so it is the
/// producer that stopped the attempt, and the attempt may have had a millisecond: the brokers did not
/// fail in it. Such an attempt does not replace the reason of the attempts before it. It is added to
/// that reason when it lasted long enough to tell something (a broker that did not answer), and it is
/// the reason, together with the time that it had, when there is no other one.
String deliveryFailureReason(const String & reason, const Exception & error, bool stopped, std::chrono::nanoseconds lasted);

}
