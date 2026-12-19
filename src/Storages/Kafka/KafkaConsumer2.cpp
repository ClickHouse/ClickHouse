#include <Storages/Kafka/KafkaConsumer2.h>

#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteBufferFromString.h>
#include <Storages/Kafka/KafkaStatisticsWriter.h>
#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/Clients/Net/Transport.h>
#include <Storages/Kafka/Clients/Protocol/BrokerError.h>
#include <Storages/Kafka/Clients/Types.h>
#include <fmt/ranges.h>
#include <base/scope_guard.h>
#include <Common/CurrentMetrics.h>
#include <Common/DateLUT.h>
#include <Common/ProfileEvents.h>
#include <Common/SipHash.h>
#include <Common/maskURIPassword.h>
#include <Common/StackTrace.h>
#include <Common/logger_useful.h>

#include <unordered_set>

namespace ProfileEvents
{
extern const Event KafkaMessagesPolled;
extern const Event KafkaCommitFailures;
extern const Event KafkaCommits;
extern const Event KafkaConsumerErrors;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
};

using namespace std::chrono_literals;
static constexpr auto GET_KAFKA_METADATA_TIMEOUT = 1000ms;
/// Offset resolution is a coordinator round trip with internal retries.
static constexpr auto OFFSET_RESOLUTION_TIMEOUT = 10000ms;

namespace
{

/// Brokers that are not reachable and a topic that the brokers do not know (yet, or anymore) are
/// conditions of the outside world. The consumer tries again by itself, so they are not errors of
/// the server, and the `Kafka` engine with the offsets in the brokers reports them as warnings too.
bool isTransient(const Kafka::Exception & e)
{
    return e.getKind() == Kafka::ErrorKind::Timeout || e.isRetriable();
}

}

bool KafkaConsumer2::TopicPartition::operator<(const TopicPartition & other) const
{
    return std::tie(topic, partition_id) < std::tie(other.topic, other.partition_id);
}

KafkaConsumer2::KafkaConsumer2(
    LoggerPtr log_,
    size_t max_batch_size,
    size_t poll_timeout_,
    const std::atomic<bool> & stopped_,
    const Names & topics_,
    size_t skip_bytes_)
    : exceptions_buffer(EXCEPTIONS_DEPTH)
    , log(log_)
    , batch_size(max_batch_size)
    , poll_timeout(poll_timeout_)
    , skip_bytes(skip_bytes_)
    , stopped(stopped_)
    , current(messages.begin())
    , topics(topics_)
{
}

/// The client owns no threads and runs no callbacks, so the destruction is
/// a plain synchronous teardown.
KafkaConsumer2::~KafkaConsumer2() = default;

void KafkaConsumer2::createConsumer(Configuration configuration)
{
    if (client)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "KafkaConsumer2::createConsumer called when consumer already exists");

    group = std::move(configuration.group_id);
    fetch_max_bytes = configuration.fetch_max_bytes;
    fetch_min_bytes = configuration.fetch_min_bytes;
    fetch_max_wait = configuration.fetch_max_wait;
    poll_max_bytes = configuration.poll_max_bytes;
    offset_reset_policy = configuration.offset_reset_policy;
    statistics_interval = configuration.statistics_interval;
    client_id = configuration.client.client_id;
    client = std::make_unique<Kafka::Client>(std::move(configuration.client));
}

Kafka::PartitionReader & KafkaConsumer2::createReader(const TopicPartition & topic_partition, Int64 offset)
{
    auto & reader = readers
        .try_emplace(topic_partition, *client, Kafka::TopicPartition{topic_partition.topic, topic_partition.partition_id}, offset)
        .first->second;
    reader.setFetchMaxBytes(fetch_max_bytes);
    reader.setFetchMinBytes(fetch_min_bytes);
    reader.setFetchMaxWait(fetch_max_wait);
    return reader;
}

void KafkaConsumer2::updateOffsets(TopicPartitionOffsets && topic_partition_offsets)
{
    chassert(client);

    /// No requests to the brokers here. This is also how the consumer is returned to the committed
    /// offsets after a failure, so it must not depend on the brokers being reachable, and a topic
    /// that the brokers do not know must not take the other partitions of the assignment with it.
    CurrentOffsetsMap new_offsets;
    for (const auto & tpo : topic_partition_offsets)
        new_offsets.emplace(tpo, tpo.offset);

    std::erase_if(readers, [&](const auto & entry) { return !new_offsets.contains(entry.first); });
    for (const auto & [tp, offset] : new_offsets)
    {
        /// Without an offset, where to start is asked from the brokers at the first poll of the partition, see `readerFor`.
        if (offset == INVALID_OFFSET)
            readers.erase(tp);
        else
        {
            const auto it = readers.find(tp);
            auto & reader = it == readers.end() ? createReader(tp, offset) : it->second;
            reader.seek(offset);
            reader.setCommittedOffset(offset);
        }
    }

    messages.clear();
    current = messages.end();
    /// The readers are at other offsets now: what the poll in progress knew about its partition is void.
    poll_continues = false;
    {
        std::lock_guard lock(offsets_snapshot_mutex);
        offsets_snapshot = std::move(new_offsets);
    }
    stalled_status = StalledStatus::NOT_STALLED;
}

Kafka::PartitionReader & KafkaConsumer2::readerFor(const TopicPartition & topic_partition)
{
    if (const auto it = readers.find(topic_partition); it != readers.end())
        return it->second;

    {
        std::lock_guard lock(offsets_snapshot_mutex);
        if (!offsets_snapshot.contains(topic_partition))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Topic-partition [{}:{}] is not assigned; `updateOffsets` must assign it first",
                topic_partition.topic,
                topic_partition.partition_id);
    }

    /// The partition has no offset in Keeper. It starts at the offset that the consumer group has
    /// in the brokers, and where `auto.offset.reset` says when the group has none either.
    const Kafka::TopicPartition tp{topic_partition.topic, topic_partition.partition_id};
    Int64 offset = -1;
    for (const auto & committed : client->fetchCommittedOffsets(group, {tp}, OFFSET_RESOLUTION_TIMEOUT))
        offset = committed.offset;
    if (offset < 0)
    {
        offset = resetOffset(tp);
        LOG_TRACE(
            log,
            "Topic-partition [{}:{}] has no committed offset in Keeper or Kafka, starting from the offset {}",
            tp.topic,
            tp.partition,
            offset);
    }

    auto & reader = createReader(topic_partition, offset);
    {
        std::lock_guard lock(offsets_snapshot_mutex);
        offsets_snapshot[topic_partition] = offset;
    }
    return reader;
}

Int64 KafkaConsumer2::resetOffset(const Kafka::TopicPartition & tp)
{
    switch (offset_reset_policy)
    {
        case Kafka::OffsetResetPolicy::Earliest:
            return client->listOffset(tp, Kafka::OffsetSpec::earliest(), OFFSET_RESOLUTION_TIMEOUT);
        case Kafka::OffsetResetPolicy::Latest:
            return client->listOffset(tp, Kafka::OffsetSpec::latest(), OFFSET_RESOLUTION_TIMEOUT);
        case Kafka::OffsetResetPolicy::Error:
            throw Kafka::Exception(
                Kafka::BrokerCode{Kafka::BrokerError::OFFSET_OUT_OF_RANGE},
                "There is no valid offset for {}[{}] and `auto.offset.reset` is to fail",
                tp.topic,
                tp.partition);
    }
}

void KafkaConsumer2::notifyStopped() const
{
    if (client)
        client->notify();
}

KafkaConsumer2::Messages
KafkaConsumer2::pollReader(Kafka::PartitionReader & reader, size_t max_messages, std::chrono::milliseconds timeout)
{
    /// Keep the consumer totals across partition reassignments, including fetches that fail.
    const auto requests_before = reader.fetchRequests();
    const auto errors_before = reader.fetchErrors();
    const auto bytes_before = reader.getStatistics().bytes_consumed;
    SCOPE_EXIT({
        fetch_requests += reader.fetchRequests() - requests_before;
        fetch_errors += reader.fetchErrors() - errors_before;
        bytes_consumed += reader.getStatistics().bytes_consumed - bytes_before;
    });
    try
    {
        return reader.poll(timeout, max_messages);
    }
    catch (const Kafka::Exception & e)
    {
        if (e.getKind() != Kafka::ErrorKind::Broker || e.getBrokerCode() != Kafka::BrokerError::OFFSET_OUT_OF_RANGE)
            throw;
    }

    /// The records at the offset do not exist: they were deleted by the retention of the topic while
    /// nobody read it, or the topic was created again. It was the same with librdkafka: the partition
    /// continues from where `auto.offset.reset` says, and the messages in between, if any, are lost.
    const auto & tp = reader.topicPartition();
    const auto offset = resetOffset(tp);
    LOG_WARNING(
        log,
        "The offset {} of topic-partition [{}:{}] is out of range, continuing from the offset {}",
        reader.position(),
        tp.topic,
        tp.partition,
        offset);
    reader.seek(offset);
    return reader.poll(timeout, max_messages);
}

// it does the poll when needed
ReadBufferPtr KafkaConsumer2::consume(const TopicPartition & topic_partition, const std::optional<uint64_t> & message_count)
{
    resetIfStopped();
    if (stalled_status == StalledStatus::CONSUMER_STOPPED)
        return nullptr;

    // TODO: it should be okay to continue after clearing the leftover messages of another topic-partition
    // instead of returning nullptr.
    if (current != messages.end() && current_topic_partition != topic_partition)
        return nullptr;

    if (stalled_status == StalledStatus::NOT_STALLED && current != messages.end())
    {
        if (auto next_message = getNextMessage(); next_message)
            return next_message;
    }

    /// Either the next fetch of the poll in progress, or the first one of a new poll, see `poll_continues`.
    const bool poll_in_progress
        = stalled_status == StalledStatus::NOT_STALLED && poll_continues && current_topic_partition == topic_partition;
    poll_continues = false;
    if (!poll_in_progress)
    {
        poll_messages = 0;
        poll_bytes = 0;
    }
    /// The poll in progress knows that the partition has more records: there is nothing to wait for, and
    /// if the brokers return nothing after all (the records of a transaction that is not decided yet), the
    /// poll ends without the wait of a new one.
    const std::chrono::milliseconds timeout{poll_in_progress ? size_t{0} : poll_timeout};

    stalled_status = StalledStatus::NO_MESSAGES_RETURNED;

    LOG_TRACE(log, "Batch size {}", batch_size);
    /// The requested count may exceed the configured batch size (e.g. when a large intent is
    /// replayed), but a single poll must still respect `kafka_poll_max_batch_size`. The caller
    /// pulls the rest with further calls.
    const auto messages_to_pull = std::min<uint64_t>(message_count.value_or(batch_size), batch_size - poll_messages);

    Messages new_messages;
    Kafka::PartitionReader * reader = nullptr;
    try
    {
        /// The requests for the offsets and the fetch wait for a broker longer than the timeout of the poll:
        /// a fetch for as long as the broker may hold it and five seconds more, the offsets for ten seconds.
        /// When the consumer is being stopped they end at once: the one that stops the table (also to move it
        /// to another session of Keeper) waits for this thread, see `StorageKafka2::partialShutdown`.
        const Kafka::Net::InterruptionScope interruption(stopped);
        reader = &readerFor(topic_partition);
        new_messages = pollReader(*reader, messages_to_pull, timeout);
    }
    catch (const Kafka::Exception & e)
    {
        if (e.getKind() == Kafka::ErrorKind::Wakeup)
        {
            /// Not an error of the consumer: it is being stopped, or the query that reads from it is cancelled
            /// (see `Kafka2Source::generateImpl`).
            LOG_TRACE(log, "The poll of topic-partition [{}:{}] was interrupted: {}", topic_partition.topic, topic_partition.partition_id, e.message());
            resetIfStopped();
            return nullptr;
        }

        /// Fetch errors are transient from the engine's point of view (stale
        /// leaders and lost connections are retried inside the client already):
        /// report them and stall; the next cycle retries. This mirrors the old
        /// behavior where broker errors arrived as error messages in the batch.
        ProfileEvents::increment(ProfileEvents::KafkaConsumerErrors);
        if (isTransient(e))
            LOG_WARNING(
                log,
                "Consumer error while polling topic-partition [{}:{}]: {}",
                topic_partition.topic,
                topic_partition.partition_id,
                e.message());
        else
            LOG_ERROR(
                log,
                "Consumer error while polling topic-partition [{}:{}]: {}",
                topic_partition.topic,
                topic_partition.partition_id,
                e.message());
        setExceptionInfo(e.message(), /* with_stacktrace = */ false);
        if (reader)
            updateStatistics();
        stalled_status = StalledStatus::ERRORS_RETURNED;
        return nullptr;
    }

    num_messages_read += new_messages.size();
    updateStatistics();

    resetIfStopped();
    if (stalled_status == StalledStatus::CONSUMER_STOPPED)
        return nullptr;

    if (new_messages.empty())
    {
        LOG_TRACE(log, "Stalled");
        return nullptr;
    }

    messages = std::move(new_messages);
    current = messages.begin();
    current_topic_partition = topic_partition;
    {
        std::lock_guard lock(offsets_snapshot_mutex);
        offsets_snapshot[topic_partition] = reader->position();
    }

    poll_messages += messages.size();
    for (const auto & message : messages)
        poll_bytes += (message.key ? message.key->size() : 0) + (message.value ? message.value->size() : 0);
    /// A call for a count of messages (what is left of the replay of an intent, the single message of a
    /// retry) that got all of them ends the poll: the caller ends its batch with them, and the next batch
    /// is another poll.
    const bool count_is_reached = message_count.has_value() && messages.size() >= *message_count;
    poll_continues = !count_is_reached && poll_messages < batch_size && poll_bytes < poll_max_bytes && reader->hasMore();
    LOG_TRACE(
        log,
        "Polled batch of {} messages from [{}:{}]. Next position: {}",
        messages.size(),
        topic_partition.topic,
        topic_partition.partition_id,
        reader->position());

    ProfileEvents::increment(ProfileEvents::KafkaMessagesPolled, messages.size());

    stalled_status = StalledStatus::NOT_STALLED;
    return getNextMessage();
}

void KafkaConsumer2::commit(const TopicPartitionOffset & topic_partition_offset)
{
    chassert(client);
    /// Keeper has already committed this offset. The broker commit below is only a mirror.
    if (auto it = readers.find(topic_partition_offset); it != readers.end())
        it->second.setCommittedOffset(topic_partition_offset.offset);
    static constexpr auto max_retries = 5;
    bool committed = false;

    LOG_TEST(
        log,
        "Trying to commit offset {} to Kafka for topic-partition [{}:{}]",
        topic_partition_offset.offset,
        topic_partition_offset.topic,
        topic_partition_offset.partition_id);

    const std::vector<Kafka::TopicPartitionOffset> offsets_to_commit{
        {.topic = topic_partition_offset.topic,
         .partition = topic_partition_offset.partition_id,
         .offset = topic_partition_offset.offset,
         .leader_epoch = -1,
         .metadata = {}}};

    for (auto try_count = 0; try_count < max_retries && !committed; ++try_count)
    {
        try
        {
            /// The broker may transiently reject the commit, e.g. while the replicas of the
            /// __consumer_offsets topic catch up, or on client-server connectivity problems.
            client->commitOffsets(group, offsets_to_commit, StorageKafkaUtils::COMMIT_TIMEOUT_MS);
            committed = true;
            LOG_INFO(
                log,
                "Committed offset {} to Kafka for topic-partition [{}:{}]",
                topic_partition_offset.offset,
                topic_partition_offset.topic,
                topic_partition_offset.partition_id);
        }
        catch (const Kafka::Exception & e)
        {
            /// Failing to commit is not an error: Kafka is not the primary store of committed
            /// offsets, it only matters when a table is dropped and recreated.
            LOG_ERROR(log, "Exception during attempt to commit to Kafka: {}", e.message());
        }
    }

    if (!committed)
    {
        ProfileEvents::increment(ProfileEvents::KafkaCommitFailures);
        LOG_ERROR(log, "All commit attempts failed");
    }
    else
    {
        ProfileEvents::increment(ProfileEvents::KafkaCommits);
    }
}

KafkaConsumer2::TopicPartitionOffsets KafkaConsumer2::getAllTopicPartitionOffsets()
{
    chassert(client);
    TopicPartitionOffsets topic_partition_offsets;

    for (const auto & topic : topics)
    {
        try
        {
            /// A part of the reading, as the poll itself: see `consume`.
            const Kafka::Net::InterruptionScope interruption(stopped);
            const auto metadata = client->getMetadata({topic}, GET_KAFKA_METADATA_TIMEOUT);
            for (const auto & topic_metadata : metadata.topics)
            {
                for (const auto & partition_metadata : topic_metadata.partitions)
                {
                    topic_partition_offsets.emplace_back(
                        TopicPartitionOffset{{topic_metadata.name, partition_metadata.partition}, INVALID_OFFSET});
                }
            }
            if (unknown_topics.erase(topic))
                LOG_INFO(log, "Topic {} has partitions to read again", topic);
        }
        catch (const Kafka::Exception & e)
        {
            /// A topic that the brokers do not know has no partitions to read. The other topics of
            /// the table are read without it, like it was with librdkafka.
            if (e.getKind() == Kafka::ErrorKind::Broker && e.getBrokerCode() == Kafka::BrokerError::UNKNOWN_TOPIC_OR_PARTITION)
            {
                if (unknown_topics.insert(topic).second)
                    LOG_WARNING(log, "Topic {} has no partitions to read: {}", topic, e.message());
                continue;
            }

            /// Not an error: the consumer is being stopped, or the query that reads from it is cancelled.
            if (e.getKind() == Kafka::ErrorKind::Wakeup)
            {
                topic_partition_offsets.clear();
                break;
            }

            if (isTransient(e))
                LOG_WARNING(log, "Exception during getting topic partitions from Kafka: {}", e.message());
            else
                LOG_ERROR(log, "Exception during getting topic partitions from Kafka: {}", e.message());
            topic_partition_offsets.clear();
            break;
        }
    }

    return topic_partition_offsets;
}

KafkaConsumer2::Stat KafkaConsumer2::getStat() const
{
    Stat stat;
    {
        std::lock_guard lock(offsets_snapshot_mutex);
        stat.current_offsets = offsets_snapshot;
        stat.statistics_json = statistics_json;
    }
    stat.num_messages_read = num_messages_read.load();
    {
        std::lock_guard lock(exception_mutex);
        stat.exceptions_buffer = exceptions_buffer;
    }
    return stat;
}

void KafkaConsumer2::updateStatistics()
{
    if (statistics_interval == 0ms)
        return;
    const auto now = std::chrono::steady_clock::now();
    if (now < next_statistics_update)
        return;

    WriteBufferFromOwnString out;
    writeKafkaStatisticsHeader(out, client_id, num_messages_read.load(), bytes_consumed, fetch_requests, fetch_errors);
    KafkaStatisticsTopicsWriter topics_writer(out);
    for (const auto & entry : readers)
        topics_writer.writePartition(entry.second.getStatistics());
    topics_writer.finish();
    out << '}';

    std::lock_guard lock(offsets_snapshot_mutex);
    statistics_json = std::move(out.str());
    next_statistics_update = now + statistics_interval;
}

void KafkaConsumer2::setExceptionInfo(const std::string & text, bool with_stacktrace)
{
    std::string enriched_text = text;
    /// `DB::Exception` masks credentials in its message, but the text can be of another exception.
    maskSecretsInText(enriched_text);

    if (with_stacktrace)
    {
        if (!enriched_text.ends_with('\n'))
            enriched_text.append(1, '\n');
        enriched_text.append(StackTrace().toString());
    }

    std::lock_guard<std::mutex> lock(exception_mutex);
    exceptions_buffer.push_back({std::move(enriched_text), timeInSeconds(std::chrono::system_clock::now())});
}

ReadBufferPtr KafkaConsumer2::getNextMessage()
{
    while (current != messages.end())
    {
        const auto & value = current->value;
        ++current;

        /// Kafka messages can have an absent (null) payload.
        if (value && value->size() >= skip_bytes)
            return std::make_shared<ReadBufferFromMemory>(value->data() + skip_bytes, value->size() - skip_bytes);
    }

    return nullptr;
}

void KafkaConsumer2::resetIfStopped()
{
    if (stopped)
    {
        stalled_status = StalledStatus::CONSUMER_STOPPED;
        /// Discard the interrupted batch; a later batch must not continue from its middle.
        messages.clear();
        current = messages.end();
        poll_continues = false;
    }
}

std::size_t KafkaConsumer2::TopicPartitionHash::operator()(const TopicPartition & tp) const
{
    SipHash s;
    s.update(tp.topic);
    s.update(tp.partition_id);
    return s.get64();
}

}
