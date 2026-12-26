#pragma once

#include <base/types.h>
#include <Core/Names.h>
#include <Storages/Kafka/Clients/ClientConfig.h>
#include <Storages/Kafka/Clients/GroupConsumer.h>
#include <Storages/Kafka/Clients/TopicProducer.h>
#include <Storages/Kafka/Clients/Types.h>
#include <Interpreters/Context_fwd.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/Logger.h>

#include <chrono>
#include <map>

namespace DB
{
struct KafkaSettings;
class NamedCollection;

/// Builds the configuration of the Kafka client from the settings of a table and from the `<kafka>`
/// sections of the server configuration or of a named collection.
///
/// The properties in these sections have the names of the librdkafka configuration properties
/// (with `_` in place of `.`), because that is what the tables were configured with when the engines
/// used librdkafka. Every property is one of:
///  - supported: mapped to the corresponding option of the client;
///  - accepted and ignored: it tunes an internal mechanism of librdkafka that the client does not
///    have (queues, threads, sockets), so a configuration that sets it must continue to work;
///  - not supported: the client cannot do what the property asks for, and ignoring it would change
///    the behaviour in a way that matters (for example, an authentication method). It is an error.
///  - unknown: not a property of librdkafka. It is an error.
struct KafkaConfigLoader
{
    static inline const String CONFIG_KAFKA_TAG = "kafka";
    static inline const String CONFIG_KAFKA_TOPIC_TAG = "kafka_topic";
    static inline const String CONFIG_NAME_TAG = "name";
    static inline const String CONFIG_KAFKA_CONSUMER_TAG = "consumer";
    static inline const String CONFIG_KAFKA_PRODUCER_TAG = "producer";

    /// The nested `kafka.*` keys that the definition of a table sets over its named collection, with their values.
    /// Only the overrides are kept, not the resulting collection: the collection is read again for every client,
    /// so that `ALTER NAMED COLLECTION` and a reload of the server configuration reach an existing table.
    using NamedCollectionOverrides = std::map<String, String>;

    struct LoadConfigParams
    {
        const Poco::Util::AbstractConfiguration & config;
        String & collection_name;
        const NamedCollectionOverrides & collection_overrides;
        const Names & topics;
        LoggerPtr & log;
        ContextPtr context;
    };

    struct ConsumerConfigParams : public LoadConfigParams
    {
        String brokers;
        String group;
        bool multiple_consumers;
        size_t consumer_number;
        String client_id;
        size_t max_block_size;
    };

    struct ProducerConfigParams : public LoadConfigParams
    {
        String brokers;
        String client_id;
    };

    struct ConsumerConfiguration
    {
        Kafka::ClientConfig client;
        /// `group_id` and `topics` are filled from the parameters.
        Kafka::GroupConsumerConfig group;
        /// `statistics.interval.ms`: how often the statistics shown in `system.kafka_consumers`
        /// are refreshed. Zero disables them.
        std::chrono::milliseconds statistics_interval{3'000};
        /// `queued.max.messages.kbytes`, in bytes: the size of the queue of fetched messages of a consumer
        /// of librdkafka. Here it is the most that the fetch of a consumer asks for when `fetch.max.bytes`
        /// is not set, and the most that one poll of the engine that keeps the offsets in Keeper takes.
        Int64 queued_max_bytes = 65536 * 1024;
    };

    struct ProducerConfiguration
    {
        Kafka::ClientConfig client;
        /// The defaults are the ones of librdkafka where they differ from the ones of the client:
        /// the `consistent_random` partitioner, and topics that do not exist are created.
        Kafka::TopicProducer::Options options;
        /// `batch.num.messages` and `linger.ms`: messages are collected into one produce request
        /// until one of the limits (or the size limit in `options`) is reached.
        size_t batch_num_messages = 10'000;
        std::chrono::milliseconds linger{5};
        /// `message.max.bytes`: a message above it is refused before any of it is sent, see `KafkaProducer::produce`.
        size_t message_max_bytes = 1'000'000;
    };

    /// `TKafkaStorage` is `StorageKafka` or `StorageKafka2`: the source of the table settings and
    /// the owner of the context of AWS MSK IAM authentication.
    template <typename TKafkaStorage>
    static ConsumerConfiguration getConsumerConfiguration(TKafkaStorage & storage, const ConsumerConfigParams & params);

    template <typename TKafkaStorage>
    static ProducerConfiguration getProducerConfiguration(TKafkaStorage & storage, const ProducerConfigParams & params);

    /// Takes the overrides out of the collection returned by `tryGetNamedCollectionWithOverrides`.
    static NamedCollectionOverrides getNamedCollectionOverrides(const NamedCollection & collection);

    /// Throws if a named collection created with SQL, or an override, sets a property that is not explicitly allowed.
    /// Throws also if an override sets the brokers, the consumer group or the client id: these have table settings.
    /// The same check is done when the configuration of a consumer or a producer is loaded, because the named
    /// collection can change while the table exists.
    static void checkNamedCollection(
        const String & collection_name, const NamedCollectionOverrides & overrides, const ContextPtr & context);
    static bool isSensitiveNamedCollectionKey(std::string_view key);
};
}
