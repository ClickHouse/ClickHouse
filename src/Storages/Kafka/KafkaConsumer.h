#pragma once

#include <Core/Names.h>
#include <IO/ReadBuffer.h>
#include <Storages/Kafka/Clients/GroupConsumer.h>
#include <Storages/Kafka/IKafkaExceptionInfoSink.h>
#include <Storages/Kafka/StorageKafkaUtils.h>
#include <boost/circular_buffer.hpp>
#include <Common/CurrentMetrics.h>
#include <Common/DateLUT.h>

#include <algorithm>
#include <map>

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

/// A consumer of the `Kafka` table engine: a member of the consumer group of the table.
///
/// It is a wrapper around `Kafka::GroupConsumer` that keeps what the engine needs on top of it:
/// the batch of polled messages that is being parsed, the offsets to commit when the block is
/// written, and the statistics for `system.kafka_consumers`.
///
/// The object lives as long as the table. The group consumer inside is created on first use and
/// closed when the consumer is not used for a while (see `kafka_consumers_pool_ttl_ms`).
class KafkaConsumer : public IKafkaExceptionInfoSink
{
public:
    using Stat = StorageKafkaUtils::ConsumerStatistics;
    using GroupConsumerPtr = std::shared_ptr<Kafka::GroupConsumer>;

    KafkaConsumer(
        LoggerPtr log_,
        size_t max_batch_size,
        size_t poll_timeout_,
        bool intermediate_commit_,
        const std::atomic<bool> & stopped_,
        const Names & _topics,
        size_t skip_bytes_ = 0
    );

    ~KafkaConsumer() override;

    /// `statistics_interval` is how often the statistics JSON for `system.kafka_consumers` is
    /// refreshed; zero disables it.
    /// `transport_factory` is for the tests: the connections of the client to brokers that live in memory.
    void createConsumer(
        Kafka::ClientConfig client_config,
        Kafka::GroupConsumerConfig group_config,
        std::chrono::milliseconds statistics_interval_,
        Kafka::TransportFactory transport_factory = {});
    /// The three methods below are called by the storage under its mutex, and only for a consumer that is not in use.
    bool hasConsumer() const { return consumer != nullptr; }
    /// Detaches the group consumer. The caller closes it (`Kafka::GroupConsumer::close`), which
    /// leaves the group and can take a while, without holding the mutex of the storage.
    GroupConsumerPtr moveConsumer();
    /// For the task of the storage that keeps the sessions of the consumers alive.
    GroupConsumerPtr getGroupConsumer() const { return consumer; }

    void commit(); // Commit all processed messages.
    /// Join the consumer group, if the consumer is not a member already.
    /// `reading_cancelled` is the flag of the one who reads (a query that is cancelled, for example): when it
    /// is set, a poll does not wait for the brokers, as when the table is being stopped. It is only for
    /// the polls: the commits of the offsets, and the request to leave the group, are not interrupted.
    void subscribe(const std::atomic<bool> & reading_cancelled);

    // used during exception processing to restart the consumption from last committed offset
    // Notes: duplicates can appear if the some data were already flushed
    // it causes rebalance (and is an expensive way of exception handling)
    void markDirty();

    /// Abort an in-flight batch while staying in the consumer group, rewinding to the block start so the
    /// whole block is redelivered even if `kafka_commit_every_batch` committed part of it mid-block.
    void rewindToLastCommitted();

    /// Called once the in-flight block has reached its durable boundary (committed after the insert), so
    /// the next block tracks a fresh start. See `block_start_offsets`.
    void cleanBlockStartOffsets() { block_start_offsets.clear(); }

    auto pollTimeout() const { return poll_timeout; }

    /// Replaces the number of messages a single poll returns. `0` restores the configured
    /// `kafka_poll_max_batch_size`.
    void setPollBatchSizeOverride(size_t size) { poll_batch_size_override = size; }

    bool hasMorePolledMessages() const
    {
        return (stalled_status == NOT_STALLED) && (current != messages.end());
    }

    bool polledDataUnusable() const
    {
        return  (stalled_status != NOT_STALLED) && (stalled_status != NO_MESSAGES_RETURNED);
    }

    bool isStalled() const { return stalled_status != NOT_STALLED; }

    /// How many polls with the timeout of the consumer fit in the time of the last poll, one at least.
    /// A poll lasts longer than its timeout when a broker does not answer (the client waits for it in the thread
    /// that polls), and the one who counts the polls without messages counts the time that a block waits for them.
    size_t lastPollAttempts() const { return std::max<size_t>(1, last_poll_elapsed_ms / std::max<size_t>(1, poll_timeout)); }

    /// `kafka_commit_every_batch`: `consume` commits the previous poll before fetching the next,
    /// so the earlier polls of a block are already committed while it is still being filled.
    bool commitsBetweenPolls() const { return intermediate_commit; }

    void storeLastReadMessageOffset();
    void resetToLastCommitted(const char * msg);

    /// Polls batch of messages from Kafka and returns read buffer containing the next message or
    /// nullptr when there are no messages to process. For `reading_cancelled` see `subscribe`.
    ReadBufferPtr consume(const std::atomic<bool> & reading_cancelled);

    // Return values for the message that's being read.
    String currentTopic() const { return *current[-1].topic; }
    /// The key and the payload are views into the message: they are valid until the next one is consumed.
    std::string_view currentKey() const
    {
        const auto & key = current[-1].record.key;
        return key ? std::string_view(*key) : std::string_view();
    }
    auto currentOffset() const { return current[-1].record.offset; }
    auto currentPartition() const { return current[-1].partition; }
    /// Milliseconds since the epoch; nothing if the message has no timestamp.
    std::optional<Int64> currentTimestampMs() const
    {
        const auto timestamp_ms = current[-1].record.timestamp_ms;
        return timestamp_ms >= 0 ? std::optional{timestamp_ms} : std::nullopt;
    }
    const VectorWithMemoryTracking<Kafka::RecordHeader> & currentHeaderList() const { return current[-1].record.headers; }
    std::string_view currentPayload() const
    {
        const auto & value = current[-1].record.value;
        return value ? std::string_view(*value) : std::string_view();
    }

    void setExceptionInfo(const std::string & text, bool with_stacktrace) override;

    void inUse() { in_use = true; }
    void notInUse()
    {
        in_use = false;
        last_used_usec = timeInMicroseconds(std::chrono::system_clock::now());
    }

    // For system.kafka_consumers
    Stat getStat() const;

    bool isInUse() const { return in_use; }
    UInt64 getLastUsedUsec() const { return last_used_usec; }

    std::string getMemberId() const;

private:
    using Messages = std::vector<Kafka::ConsumedRecord>;
    using ExceptionsBuffer = StorageKafkaUtils::ConsumerStatistics::ExceptionsBuffer;
    using Clock = std::chrono::steady_clock;
    CurrentMetrics::Increment metric_increment{CurrentMetrics::KafkaConsumers};

    enum StalledStatus
    {
        NOT_STALLED,
        NO_MESSAGES_RETURNED,
        REBALANCE_HAPPENED,
        CONSUMER_STOPPED,
        NO_ASSIGNMENT,
        ERRORS_RETURNED
    };

    /// The callbacks of the group consumer reach this object through the link, and only while
    /// `owner` is set: the group consumer is closed after it is detached (see `moveConsumer`), on
    /// another thread, when this object can already serve a new group consumer or can be destroyed.
    struct CallbackLink
    {
        std::mutex mutex;
        KafkaConsumer * owner = nullptr;
    };

    mutable std::mutex statistics_mutex;
    /// The statistics JSON, see `StorageKafkaUtils::ConsumerStatistics::rdkafka_stat`.
    std::string statistics_json;
    Clock::time_point statistics_updated_at{};
    std::chrono::milliseconds statistics_interval{0};

    GroupConsumerPtr consumer;
    std::shared_ptr<CallbackLink> callback_link;
    /// For the statistics.
    String client_id;

    LoggerPtr log;
    const size_t batch_size = 1;
    /// Consumers are pooled and handed to whichever source needs one, so the size has to be
    /// (re)installed on every acquisition.
    size_t poll_batch_size_override = 0;
    const size_t poll_timeout = 0;
    const size_t skip_bytes = 0;
    size_t offsets_stored = 0;
    /// True after the first `subscribe`: the consumer is, or is going to be, a member of the group.
    bool subscribed = false;
    bool current_subscription_valid = false;

    StalledStatus stalled_status = NO_MESSAGES_RETURNED;

    bool intermediate_commit = true;
    size_t waited_for_assignment = 0;
    /// How long the last poll took, see `lastPollAttempts`.
    size_t last_poll_elapsed_ms = 0;

    const std::atomic<bool> & stopped;

    Messages messages;
    Messages::const_iterator current;

    std::optional<std::vector<Kafka::TopicPartition>> assignment;
    const Names topics;

    /// For every partition, the offset after the last message that was parsed: what `commit` commits.
    std::map<Kafka::TopicPartition, Int64> stored_offsets;

    /// Offset of the first message of the current, not-yet-durably-committed block
    std::map<Kafka::TopicPartition, Int64> block_start_offsets;

    /// system.kafka_consumers data is retrieved asynchronously
    ///  so we have to protect exceptions_buffer
    mutable std::mutex exception_mutex;
    const size_t EXCEPTIONS_DEPTH = 10;
    ExceptionsBuffer exceptions_buffer;

    std::atomic<UInt64> last_poll_timestamp = 0;
    std::atomic<UInt64> num_messages_read = 0;
    std::atomic<UInt64> last_commit_timestamp = 0;
    std::atomic<UInt64> num_commits = 0;
    std::atomic<UInt64> last_rebalance_timestamp = 0;
    std::atomic<UInt64> num_rebalance_assignments = 0;
    std::atomic<UInt64> num_rebalance_revocations = 0;
    std::atomic<bool> in_use = false;
    /// Last used time (for TTL)
    std::atomic<UInt64> last_used_usec = 0;

    void onAssigned(const std::vector<Kafka::TopicPartition> & topic_partitions);
    void onRevoked(const std::vector<Kafka::TopicPartition> & topic_partitions);
    void onError(const Kafka::Exception & e);
    void detachCallbacks();

    void doPoll(const std::atomic<bool> & reading_cancelled);
    void cleanUnprocessed();
    void cleanAssignment();
    void resetIfStopped();
    ReadBufferPtr getNextMessage();
    void trackCurrentBlockStart(const Kafka::ConsumedRecord & message);
    void updateStatistics();
};

}
