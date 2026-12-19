#pragma once

#include <Storages/Kafka/Clients/Client.h>
#include <Storages/Kafka/Clients/Partitioner.h>

#include <chrono>
#include <limits>
#include <memory>
#include <optional>
#include <vector>

namespace DB::Kafka
{

/// Producer for one topic: routes records across partitions with one of the
/// partitioners of librdkafka. By default it is the one of the Java client:
/// keyed records by murmur2(key) % partitions (stable across clients), unkeyed
/// records to a sticky partition that re-sticks after ~max_batch_bytes of data
/// (KIP-480-style batching).
/// A thin router over per-partition PartitionProducers; same pipelining,
/// error and thread-safety semantics (not thread-safe, one per thread):
///  * the producer owns the records from the moment `send` took them, and sends
///    them again after transient failures until `delivery_timeout` passes;
///  * nothing is requested from the brokers before the first record. If the
///    brokers are not reachable or do not know the topic at that moment, the
///    records wait for them like for any other transient failure: an outage
///    of the brokers that is shorter than `delivery_timeout` loses nothing;
///  * the brokers are asked about the partitions of the topic again when their
///    answer is older than `metadata_max_age` of the client, so the partitions
///    that are added to the topic get records as well;
///  * `ErrorKind::Timeout` from send()/pump()/flush() only says that the work is
///    not finished by the caller's deadline: nothing is lost, and the records
///    must not be passed again - call pump() or flush() to continue;
///  * any other exception is the final failure of some records.
class TopicProducer
{
public:
    struct Options
    {
        Int16 acks = -1;
        size_t max_in_flight = 5; /// per partition
        size_t max_batch_bytes = 900UL * 1024;
        Compression compression = Compression::None;
        int compression_level = -1; /// -1 = the codec's default
        PartitionerType partitioner = PartitionerType::Murmur2Random;
        /// How long a record may stay undelivered before the producer gives up
        /// on it (`message.timeout.ms` of librdkafka). Not set: no limit, a record waits for the brokers
        /// for as long as its producer lives (`message.timeout.ms = 0`).
        std::optional<std::chrono::milliseconds> delivery_timeout{std::chrono::milliseconds{300'000}};
        /// The pause before records are sent again.
        std::chrono::milliseconds retry_backoff{100};
        /// How many times the records that were on the wire and were not
        /// acknowledged are sent again (`message.send.max.retries` of librdkafka).
        size_t max_retries = std::numeric_limits<size_t>::max();
        /// How long a broker may wait for the acknowledgements of the replicas
        /// (see `PartitionProducer::Options`).
        std::optional<std::chrono::milliseconds> ack_timeout{};
        /// Ask the brokers to create the topic if it does not exist (it works
        /// when the brokers have `auto.create.topics.enable`).
        bool allow_auto_create_topics = false;
        /// How long the records wait for a topic that the brokers do not know,
        /// since the producer asked about it for the first time
        /// (`topic.metadata.propagation.max.ms` of librdkafka): a topic that
        /// has just been created is not known to all brokers at once.
        std::chrono::milliseconds topic_propagation_timeout{30'000};
        /// Whether `poll` and `flush` return the acknowledgements (see `PartitionProducer::Options`).
        bool collect_acks = true;
    };

    /// One acknowledged produce request of one partition.
    struct Ack
    {
        Int32 partition = 0;
        Int64 base_offset = -1;
        Int64 log_append_time_ms = -1;
        size_t record_count = 0;
    };

    TopicProducer(Client & client, String topic); // default Options
    TopicProducer(Client & client, String topic, Options options);
    /// Internal/testing: bind directly to a cluster.
    TopicProducer(Cluster & cluster, String topic, Options options);
    ~TopicProducer();
    TopicProducer(const TopicProducer &) = delete;
    TopicProducer & operator=(const TopicProducer &) = delete;

    /// Take the records over, route them and put them on the wire (one call
    /// may fan out to several partitions). Blocks only while a target
    /// partition's window is full, failed records wait for the next attempt,
    /// or the partitions of the topic are not known yet.
    void send(std::vector<Record> records, std::chrono::milliseconds timeout);

    /// Continue to put the records taken by send() on the wire.
    void pump(std::chrono::milliseconds timeout);

    /// Non-blocking drain of arrived acks across all partitions.
    std::vector<Ack> poll();

    /// Wait for every outstanding ack (all partitions). When it throws, the
    /// acks collected so far and the other partitions' outstanding batches stay
    /// drainable by a later poll()/flush().
    std::vector<Ack> flush(std::chrono::milliseconds timeout);

    /// Produce requests currently awaiting an ack.
    [[nodiscard]] size_t inFlight() const;
    /// Accepted batches that are not on the wire.
    [[nodiscard]] size_t queued() const;

private:
    struct Impl;
    std::unique_ptr<Impl> impl;
};

}
