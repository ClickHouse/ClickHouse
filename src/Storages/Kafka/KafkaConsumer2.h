#pragma once

#include <Core/Names.h>
#include <IO/ReadBuffer.h>
#include <Storages/Kafka/IKafkaExceptionInfoSink.h>
#include <Storages/Kafka/StorageKafkaUtils.h>
#include <Storages/Kafka/Clients/Client.h>
#include <Storages/Kafka/Clients/PartitionReader.h>
#include <base/types.h>
#include <Common/CurrentMetrics.h>
#include <Common/MapWithMemoryTracking.h>

#include <mutex>
#include <unordered_map>
#include <unordered_set>

namespace CurrentMetrics
{
extern const Metric KafkaConsumers;
}

namespace Poco
{
class Logger;
}

namespace DB
{

using LoggerPtr = std::shared_ptr<Poco::Logger>;

class KafkaConsumer2;
using KafkaConsumer2Ptr = std::shared_ptr<KafkaConsumer2>;

/// Consumer of the Kafka2 engine, built on the in-tree Kafka client
/// (Storages/Kafka/Clients): a synchronous, zero-thread client where every
/// assigned topic-partition is a PartitionReader positioned at an explicit
/// offset. There are no consumer groups, no rebalancing and no background
/// callbacks — KeeperHandlingConsumer owns the assignment through Keeper
/// locks, and the Kafka-side commit is a group-less best-effort mirror.
class KafkaConsumer2 : public IKafkaExceptionInfoSink, public std::enable_shared_from_this<KafkaConsumer2>
{
public:
    /// Sentinel for "no offset stored in Keeper". At the first poll of such a partition the
    /// consumer resolves it to the broker-committed offset of the consumer group, and when the
    /// group has none, to what `auto.offset.reset` says (the earliest offset by default).
    static inline constexpr int64_t INVALID_OFFSET = -1001;

    struct TopicPartition
    {
        String topic;
        int32_t partition_id = 0;

        bool operator==(const TopicPartition &) const = default;
        bool operator<(const TopicPartition & other) const;
    };

    using TopicPartitions = std::vector<TopicPartition>;

    struct TopicPartitionHash
    {
        std::size_t operator()(const TopicPartition & tp) const;
    };

    struct TopicPartitionEquality
    {
        bool operator()(const TopicPartition & lhs, const TopicPartition & rhs) const
        {
            return lhs.topic == rhs.topic && lhs.partition_id == rhs.partition_id;
        }
    };

    struct TopicPartitionOffset : public TopicPartition
    {
        int64_t offset{INVALID_OFFSET};
    };

    using CurrentOffsetsMap = std::unordered_map<TopicPartition, int64_t, TopicPartitionHash, TopicPartitionEquality>;
    using ExceptionsBuffer = StorageKafkaUtils::ConsumerStatistics::ExceptionsBuffer;
    struct Stat
    {
        CurrentOffsetsMap current_offsets;
        UInt64 num_messages_read{};
        ExceptionsBuffer exceptions_buffer;
        String statistics_json;
    };

    using TopicPartitionOffsets = std::vector<TopicPartitionOffset>;

    KafkaConsumer2(
        LoggerPtr log_,
        size_t max_batch_size,
        size_t poll_timeout_,
        const std::atomic<bool> & stopped_,
        const Names & topics_,
        size_t skip_bytes_ = 0);

    ~KafkaConsumer2() override;

    /// What the consumer takes from the configuration of the table and of the server.
    struct Configuration
    {
        Kafka::ClientConfig client;
        /// `group.id`: the consumer group whose offsets in the brokers are where a partition without an offset
        /// in Keeper starts, and which gets a copy of every committed offset. It is `kafka_group_name` of the table,
        /// unless the configuration sets `group.id`.
        String group_id;
        /// `fetch.message.max.bytes`: how many bytes of a partition one fetch asks for.
        Int32 fetch_max_bytes = 1 << 20;
        /// `fetch.min.bytes`: the broker holds a fetch, up to `fetch.wait.max.ms`, while it has less than that.
        Int32 fetch_min_bytes = 1;
        /// `fetch.wait.max.ms`: how long the broker holds one fetch at most. A poll sends fetches until records
        /// arrive or its timeout is over.
        std::chrono::milliseconds fetch_max_wait{500};
        /// `queued.max.messages.kbytes`: how many bytes of messages one poll takes at most, see `poll_continues`.
        /// It was the size of the queue that librdkafka fetched the messages of a partition into ahead of
        /// the polls, which is what a poll could take at once.
        size_t poll_max_bytes = 64UL << 20;
        /// `auto.offset.reset`: where to read a partition from when there is no offset for it,
        /// or when its offset is out of range (the records were deleted, the topic was created again).
        Kafka::OffsetResetPolicy offset_reset_policy = Kafka::OffsetResetPolicy::Earliest;
        std::chrono::milliseconds statistics_interval{};
    };

    /// Creating the client is cheap (it owns no threads and connects lazily),
    /// but it is still done on first use only, like before.
    void createConsumer(Configuration configuration);
    bool hasConsumer() const { return client != nullptr; }

    /// Makes a call that waits for a broker look at the flag that stops the consumer (`stopped_` of the
    /// constructor) at once, see `Kafka::Net::InterruptionScope`. Called after the flag is set, from another
    /// thread: it can be called simultaneously with everything but `createConsumer`.
    void notifyStopped() const;

    auto pollTimeout() const { return poll_timeout; }

    /// The poll has more messages: the ones that are fetched already, and the ones that the partition had
    /// right after the last fetch of the poll, which the next `consume` fetches (see `poll_continues`).
    inline bool hasMorePolledMessages() const
    {
        return (stalled_status == StalledStatus::NOT_STALLED) && (current != messages.end() || poll_continues);
    }

    inline bool isStalled() const { return stalled_status != StalledStatus::NOT_STALLED; }

    /// True when the last `consume` was cut short by a stop, leaving the batch incomplete.
    inline bool wasStoppedWhileConsuming() const { return stalled_status == StalledStatus::CONSUMER_STOPPED; }

    /// Positions the readers of the given topic-partitions at the given offsets. A partition with
    /// the `INVALID_OFFSET` sentinel gets its position at its first poll. Partitions missing from
    /// the list are dropped. It makes no requests to the brokers.
    void updateOffsets(TopicPartitionOffsets && topic_partition_offsets);

    /// Polls batch of messages from the given topic-partition and returns read buffer containing the next message or
    /// nullptr when there are no messages to process. A single call pulls at most
    /// `min(message_count, batch_size)` messages into the consumer, and all the calls of one poll together
    /// at most `batch_size` (see `poll_continues`).
    ReadBufferPtr consume(const TopicPartition & topic_partition, const std::optional<uint64_t> & message_count);

    /// Best-effort group-less commit to Kafka; Keeper is the source of truth.
    void commit(const TopicPartitionOffset & topic_partition_offset);

    // Return values for the message that's being read.
    const String & currentTopic() const { return current_topic_partition.topic; }
    /// The key and the payload are views into the message: they are valid until the next one is consumed.
    std::string_view currentKey() const
    {
        const auto & key = current[-1].key;
        return key ? std::string_view(*key) : std::string_view();
    }
    auto currentOffset() const { return current[-1].offset; }
    auto currentPartition() const { return current_topic_partition.partition_id; }
    /// Milliseconds since epoch, nullopt when the broker sent no timestamp.
    std::optional<int64_t> currentTimestampMs() const
    {
        const auto timestamp_ms = current[-1].timestamp_ms;
        return timestamp_ms >= 0 ? std::optional{timestamp_ms} : std::nullopt;
    }
    const VectorWithMemoryTracking<Kafka::RecordHeader> & currentHeaderList() const { return current[-1].headers; }
    std::string_view currentPayload() const
    {
        const auto & value = current[-1].value;
        return value ? std::string_view(*value) : std::string_view();
    }

    /// Build the full list of partitions for our subscribed topics. A topic that the brokers do not
    /// know has no partitions. The list is empty if the brokers did not answer.
    TopicPartitionOffsets getAllTopicPartitionOffsets();

    Stat getStat() const;

    void setExceptionInfo(const std::string & text, bool with_stacktrace) override;

private:
    using Messages = std::vector<Kafka::Record>;

    CurrentMetrics::Increment metric_increment{CurrentMetrics::KafkaConsumers};

    enum class StalledStatus
    {
        NOT_STALLED,
        NO_MESSAGES_RETURNED,
        CONSUMER_STOPPED,
        NO_ASSIGNMENT,
        ERRORS_RETURNED
    };

    /// system.kafka_consumers data is retrieved asynchronously
    /// so we have to protect exceptions_buffer
    mutable std::mutex exception_mutex;
    const size_t EXCEPTIONS_DEPTH = 10;
    ExceptionsBuffer exceptions_buffer TSA_GUARDED_BY(exception_mutex);

    std::atomic<UInt64> num_messages_read = 0;

    std::unique_ptr<Kafka::Client> client;
    Int32 fetch_max_bytes = 1 << 20;
    Int32 fetch_min_bytes = 1;
    std::chrono::milliseconds fetch_max_wait{500};
    size_t poll_max_bytes = 64UL << 20;
    Kafka::OffsetResetPolicy offset_reset_policy = Kafka::OffsetResetPolicy::Earliest;
    LoggerPtr log;
    const size_t batch_size = 1;
    const size_t poll_timeout = 0;
    const size_t skip_bytes = 0;

    StalledStatus stalled_status = StalledStatus::NO_MESSAGES_RETURNED;

    const std::atomic<bool> & stopped;

    Messages messages;
    Messages::const_iterator current;
    /// The records do not carry their topic-partition; it is the one of the last poll.
    TopicPartition current_topic_partition;

    /// A poll is more than one fetch. A fetch brings `fetch.message.max.bytes` of a partition (a megabyte
    /// by default), which can be far fewer messages than a poll is for: `batch_size`, which is
    /// `kafka_poll_max_batch_size`. So while the partition has more records right after a fetch, the poll
    /// continues: when the messages of the fetch are consumed, the next `consume` fetches again, without
    /// a wait for new records. The messages of a poll are not gathered: the consumer holds the ones of
    /// one fetch, and the ones of the fetch before it while it fetches. The poll ends when
    /// the partition has no more records, after `batch_size` messages or `poll_max_bytes` bytes of them,
    /// or with the last message of the count that `consume` was called for.
    /// The block of a table is cut only between the polls, and a direct `SELECT` returns the messages of
    /// one poll, so this is what makes it return up to `kafka_poll_max_batch_size` rows, as it did when
    /// librdkafka fetched the messages ahead of the polls.
    bool poll_continues = false;
    /// The messages that the poll in progress has pulled into the consumer, and the bytes of them.
    size_t poll_messages = 0;
    size_t poll_bytes = 0;

    /// One positioned reader per assigned topic-partition whose start offset is known. The
    /// assigned topic-partitions are the keys of `offsets_snapshot`.
    MapWithMemoryTracking<TopicPartition, Kafka::PartitionReader> readers;

    std::chrono::milliseconds statistics_interval{};
    std::chrono::steady_clock::time_point next_statistics_update{};
    String client_id;
    String statistics_json TSA_GUARDED_BY(offsets_snapshot_mutex);
    UInt64 fetch_requests = 0;
    UInt64 fetch_errors = 0;
    UInt64 bytes_consumed = 0;
    void updateStatistics();

    /// Reader positions for `getStat`, which runs concurrently with `consume`
    /// (PartitionReader itself is single-threaded). `INVALID_OFFSET` for a partition
    /// that was not polled yet and has no offset in Keeper.
    mutable std::mutex offsets_snapshot_mutex;
    CurrentOffsetsMap offsets_snapshot TSA_GUARDED_BY(offsets_snapshot_mutex);

    const Names topics;
    /// The consumer group in the brokers, see `Configuration::group_id`.
    String group;
    /// The topics that the brokers did not know the last time, to report it once and not at every poll.
    std::unordered_set<String> unknown_topics;

    void resetIfStopped();
    ReadBufferPtr getNextMessage();
    /// The reader of an assigned topic-partition. It asks the brokers for the start offset of
    /// a partition that has none in Keeper, so it throws `Kafka::Exception`.
    Kafka::PartitionReader & readerFor(const TopicPartition & topic_partition);
    Kafka::PartitionReader & createReader(const TopicPartition & topic_partition, Int64 offset);
    /// The offset to read a partition from according to `auto.offset.reset`.
    Int64 resetOffset(const Kafka::TopicPartition & tp);
    /// A poll of the reader, which waits for records for `timeout` at most. An offset that is out of range
    /// is reset once according to `auto.offset.reset`.
    Messages pollReader(Kafka::PartitionReader & reader, size_t max_messages, std::chrono::milliseconds timeout);
};

}
