#pragma once

#include <Columns/IColumn_fwd.h>
#include <Storages/IMessageProducer.h>
#include <Storages/Kafka/Clients/Client.h>
#include <Storages/Kafka/Clients/TopicProducer.h>
#include <Storages/Kafka/KafkaConfigLoader.h>

#include <Common/CurrentMetrics.h>

#include <atomic>
#include <chrono>
#include <optional>
#include <vector>

namespace CurrentMetrics
{
    extern const Metric KafkaProducers;
}

namespace DB
{
class Block;

/// Producer of the `Kafka` engines: one client and one pipelined `Kafka::TopicProducer` per `INSERT`.
///
/// The partition of a message is chosen by the configured partitioner (the `partitioner` property;
/// by default, CRC-32 of the key, and a partition that changes from batch to batch for messages
/// without a key or with an empty key), so the messages go where they went with librdkafka.
///
/// The messages are collected into batches (by count, size and time: the `batch.num.messages`,
/// `batch.size` and `linger.ms` properties) and handed over to the client, which sends them without
/// waiting for the acknowledgements of the previous ones and sends them again after transient
/// failures. `finish` waits until everything is acknowledged: the `INSERT` succeeds only if all
/// messages are delivered. A message that is not delivered in `message.timeout.ms` fails the `INSERT`.
///
/// Like with librdkafka, brokers that are not reachable do not fail the `INSERT` at once: the
/// messages wait for them until `message.timeout.ms` passes, and for a topic that the brokers do
/// not know, until `topic.metadata.propagation.max.ms` passes. Unlike librdkafka, the producer
/// does not keep a queue of `queue.buffering.max.messages` messages: when a batch cannot be put
/// on the wire, the `INSERT` waits, so the memory is bounded by the batches in flight.
class KafkaProducer : public IMessageProducer
{
public:
    struct Options
    {
        Kafka::TopicProducer::Options producer;
        /// One wait for the brokers. Between the waits the producer checks whether the table is
        /// shut down or the query is cancelled.
        std::chrono::milliseconds poll_timeout{500};
        size_t batch_num_messages = 10'000;
        std::chrono::milliseconds linger{5};
        /// `message.max.bytes`: the limit of one message, see `produce`.
        size_t message_max_bytes = 1'000'000;
    };

    /// The options that correspond to the loaded configuration of a producer.
    static Options makeOptions(const KafkaConfigLoader::ProducerConfiguration & configuration, std::chrono::milliseconds poll_timeout);

    KafkaProducer(
        Kafka::ClientConfig client_config,
        Options options_,
        const std::string & topic_,
        std::atomic<bool> & shutdown_called_,
        const Block & header,
        bool map_virtual_columns_on_write = false);

    void produce(const String & message, size_t rows_in_message, const Columns & columns, size_t last_row) override;

    void start(const ContextPtr &) override {}
    void finish() override;
    void cancel() noexcept override;
    void interrupt() noexcept override;

private:
    using Clock = std::chrono::steady_clock;

    /// Hands the collected batch over to the client and waits until the client has room for the next one.
    void sendBatch();
    /// Calls `step` until it stops timing out.
    template <typename Step>
    void waitFor(Step && step);

    CurrentMetrics::Increment metric_increment{CurrentMetrics::KafkaProducers};

    const Options options;
    const std::string topic;

    /// Order matters: the producer references the client.
    Kafka::Client client;
    Kafka::TopicProducer producer;

    std::vector<Kafka::Record> batch;
    size_t batch_bytes = 0;
    Clock::time_point batch_started_at{};

    std::atomic<bool> & shutdown_called;
    /// The query is cancelled, see `interrupt`.
    std::atomic<bool> interrupted = false;

    std::optional<size_t> key_column_index;
    std::optional<size_t> timestamp_column_index;
    std::optional<size_t> headers_name_column_index;
    std::optional<size_t> headers_value_column_index;
};

}
