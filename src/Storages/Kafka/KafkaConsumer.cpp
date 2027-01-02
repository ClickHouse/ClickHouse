#include <Storages/Kafka/KafkaConsumer.h>

#include <algorithm>
#include <Formats/FormatSettings.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromMemory.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/Clients/Net/Transport.h>
#include <Storages/Kafka/StorageKafkaUtils.h>
#include <base/defines.h>
#include <boost/algorithm/string/join.hpp>
#include <fmt/ranges.h>
#include <Common/CurrentMetrics.h>
#include <Common/DateLUT.h>
#include <Common/ProfileEvents.h>
#include <Common/StackTrace.h>
#include <Common/Stopwatch.h>
#include <Common/maskURIPassword.h>
#include <Common/logger_useful.h>
#include <Storages/Kafka/IKafkaExceptionInfoSink.h>

namespace CurrentMetrics
{
    extern const Metric KafkaAssignedPartitions;
    extern const Metric KafkaConsumersWithAssignment;
}

namespace ProfileEvents
{
extern const Event KafkaRebalanceRevocations;
extern const Event KafkaRebalanceAssignments;
extern const Event KafkaRebalanceErrors;
extern const Event KafkaMessagesPolled;
extern const Event KafkaCommitFailures;
extern const Event KafkaCommits;
extern const Event KafkaConsumerErrors;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_COMMIT_OFFSET;
}

using namespace std::chrono_literals;
const auto MAX_TIME_TO_WAIT_FOR_ASSIGNMENT_MS = 15000;
const std::size_t POLL_TIMEOUT_WO_ASSIGNMENT_MS = 50;
/// How long the consumer waits for the coordinator to confirm that it left the group.
const auto LEAVE_GROUP_TIMEOUT_MS = 5000ms;

namespace
{

Kafka::TopicPartitionOffset makeOffset(const Kafka::TopicPartition & topic_partition, Int64 offset)
{
    Kafka::TopicPartitionOffset res;
    res.topic = topic_partition.topic;
    res.partition = topic_partition.partition;
    res.offset = offset;
    return res;
}

String formatPartitions(const std::vector<Kafka::TopicPartition> & topic_partitions)
{
    WriteBufferFromOwnString out;
    out << "[";
    for (size_t i = 0; i < topic_partitions.size(); ++i)
    {
        if (i != 0)
            out << ", ";
        out << topic_partitions[i].topic << "[" << topic_partitions[i].partition << "]";
    }
    out << "]";
    return out.str();
}

String formatOffsets(const std::vector<Kafka::TopicPartitionOffset> & offsets)
{
    WriteBufferFromOwnString out;
    out << "[";
    for (size_t i = 0; i < offsets.size(); ++i)
    {
        if (i != 0)
            out << ", ";
        out << offsets[i].topic << "[" << offsets[i].partition << ":";
        /// A negative offset means that no message of the partition was returned yet.
        if (offsets[i].offset < 0)
            out << "#";
        else
            out << offsets[i].offset;
        out << "]";
    }
    out << "]";
    return out.str();
}

}


KafkaConsumer::KafkaConsumer(
    LoggerPtr log_,
    size_t max_batch_size,
    size_t poll_timeout_,
    bool intermediate_commit_,
    const std::atomic<bool> & stopped_,
    const Names & _topics,
    size_t skip_bytes_)
    : log(log_)
    , batch_size(max_batch_size)
    , poll_timeout(poll_timeout_)
    , skip_bytes(skip_bytes_)
    , intermediate_commit(intermediate_commit_)
    , stopped(stopped_)
    , current(messages.begin())
    , topics(_topics)
    , exceptions_buffer(EXCEPTIONS_DEPTH)
{
}

void KafkaConsumer::createConsumer(
    Kafka::ClientConfig client_config,
    Kafka::GroupConsumerConfig group_config,
    std::chrono::milliseconds statistics_interval_,
    Kafka::TransportFactory transport_factory)
{
    chassert(!consumer);

    client_id = client_config.client_id;
    statistics_interval = statistics_interval_;
    offset_reset_reads_from_beginning = group_config.auto_offset_reset == Kafka::OffsetResetPolicy::Earliest;

    auto link = std::make_shared<CallbackLink>();
    link->owner = this;

    Kafka::GroupConsumer::Callbacks callbacks;
    // called (synchronously, during poll) when we enter the consumer group
    callbacks.on_assigned = [link](const std::vector<Kafka::TopicPartition> & topic_partitions)
    {
        std::lock_guard lock(link->mutex);
        if (link->owner)
            link->owner->onAssigned(topic_partitions);
    };
    // called (synchronously, during poll) when we leave the consumer group
    callbacks.on_revoked = [link](const std::vector<Kafka::TopicPartition> & topic_partitions)
    {
        std::lock_guard lock(link->mutex);
        if (link->owner)
            link->owner->onRevoked(topic_partitions);
    };
    callbacks.on_error = [link](const Kafka::Exception & e)
    {
        std::lock_guard lock(link->mutex);
        if (link->owner)
            link->owner->onError(e);
    };
    callbacks.on_rebalance_failed = [] { ProfileEvents::increment(ProfileEvents::KafkaRebalanceErrors); };

    consumer = std::make_shared<Kafka::GroupConsumer>(
        std::move(client_config), std::move(group_config), std::move(callbacks), std::move(transport_factory));
    callback_link = std::move(link);
}

void KafkaConsumer::onAssigned(const std::vector<Kafka::TopicPartition> & topic_partitions)
{
    CurrentMetrics::add(CurrentMetrics::KafkaAssignedPartitions, topic_partitions.size());
    ProfileEvents::increment(ProfileEvents::KafkaRebalanceAssignments);

    if (topic_partitions.empty())
    {
        LOG_INFO(log, "Got empty assignment: Not enough partitions in the topic for all consumers?");
    }
    else
    {
        LOG_TRACE(log, "Topics/partitions assigned: {}", formatPartitions(topic_partitions));
        CurrentMetrics::add(CurrentMetrics::KafkaConsumersWithAssignment, 1);
    }

    assignment = topic_partitions;
    waited_for_assignment = 0;
    num_rebalance_assignments++;
}

void KafkaConsumer::onRevoked(const std::vector<Kafka::TopicPartition> & topic_partitions)
{
    ProfileEvents::increment(ProfileEvents::KafkaRebalanceRevocations);

    // Rebalance is happening now, and now we have a chance to finish the work
    // with topics/partitions we were working with before rebalance
    LOG_TRACE(log, "Rebalance initiated. Revoking partitions: {}", formatPartitions(topic_partitions));

    // we can not flush data to target from that point (it is pulled, not pushed)
    // so the best we can now it to
    // 1) repeat last commit in sync mode (async could be still in queue, we need to be sure is is properly committed before rebalance)
    // 2) stop / brake the current reading:
    //     * clean buffered non-committed messages
    //     * set flag / flush

    cleanUnprocessed();
    cleanBlockStartOffsets();

    stalled_status = REBALANCE_HAPPENED;
    last_rebalance_timestamp = timeInSeconds(std::chrono::system_clock::now());

    chassert(!assignment.has_value() || topic_partitions.size() == assignment->size());
    cleanAssignment();
    waited_for_assignment = 0;

    /// For now we use the slower (but reliable) synchronous commit in the main loop, so there is no need to commit here.
    num_rebalance_revocations++;
}

void KafkaConsumer::onError(const Kafka::Exception & e)
{
    /// The client has already logged the error, and it tries again by itself: the error is counted and shown
    /// in `system.kafka_consumers`, and it does not change what the poll that reported it is for the block.
    ProfileEvents::increment(ProfileEvents::KafkaConsumerErrors);
    /// The stack trace would only show the client's own frames, which says nothing about the error of a broker.
    setExceptionInfo(e.message(), /* with_stacktrace = */ false);
}

void KafkaConsumer::detachCallbacks()
{
    if (!callback_link)
        return;
    {
        std::lock_guard lock(callback_link->mutex);
        callback_link->owner = nullptr;
    }
    callback_link.reset();
}

KafkaConsumer::GroupConsumerPtr KafkaConsumer::moveConsumer()
{
    /// The group consumer revokes the assignment when it is closed, but it does not reach this object anymore.
    detachCallbacks();

    cleanUnprocessed();
    cleanBlockStartOffsets();
    cleanAssignment();

    subscribed = false;
    current_subscription_valid = false;
    waited_for_assignment = 0;
    if (stalled_status != CONSUMER_STOPPED)
        stalled_status = NO_MESSAGES_RETURNED;

    return std::exchange(consumer, nullptr);
}

KafkaConsumer::~KafkaConsumer()
{
    if (!consumer)
        return;

    detachCallbacks();
    cleanUnprocessed();
    cleanAssignment();

    try
    {
        consumer->close(LEAVE_GROUP_TIMEOUT_MS);
    }
    catch (...)
    {
        tryLogCurrentException(log, "While closing a Kafka consumer");
    }
}


void KafkaConsumer::commit()
{
    for (const auto & position : consumer->getPositions())
    {
        if (position.offset < 0)
            LOG_TRACE(log, "Polled offset INVALID (topic: {}, partition: {})", position.topic, position.partition);
        else
            LOG_TRACE(log, "Polled offset {} (topic: {}, partition: {})", position.offset, position.topic, position.partition);
    }

    if (hasMorePolledMessages())
    {
        LOG_WARNING(log, "Logical error. Not all polled messages were processed.");
    }

    if (offsets_stored > 0)
    {
        std::vector<Kafka::TopicPartitionOffset> offsets;
        offsets.reserve(stored_offsets.size());
        for (const auto & [topic_partition, offset] : stored_offsets)
            offsets.push_back(makeOffset(topic_partition, offset));

        // if we will do async commit here (which is faster)
        // we may need to repeat commit in sync mode in revocation callback,
        // but it seems like existing API doesn't allow us to to that
        // in a controlled manner (i.e. we don't know the offsets to commit then)

        size_t max_retries = 5;
        bool committed = false;

        while (!committed && max_retries > 0)
        {
            try
            {
                // broker may reject commit if during offsets.commit.timeout.ms (5000 by default),
                // there were not enough replicas available for the __consumer_offsets topic.
                // also some other temporary issues like client-server connectivity problems are possible
                consumer->commit(offsets, StorageKafkaUtils::COMMIT_TIMEOUT_MS);
                committed = true;
                for (const auto & offset : offsets)
                    LOG_TRACE(log, "Committed offset {} (topic: {}, partition: {})", offset.offset, offset.topic, offset.partition);
                last_commit_timestamp = timeInSeconds(std::chrono::system_clock::now());
                num_commits += 1;
            }
            catch (const Kafka::Exception & e)
            {
                LOG_ERROR(log, "Exception during commit attempt: {}", e.message());
                setExceptionInfo(e.message(), /* with_stacktrace = */ true);
            }
            --max_retries;
        }

        if (!committed)
        {
            // TODO: insert atomicity / transactions is needed here (possibility to rollback, on 2 phase commits)
            ProfileEvents::increment(ProfileEvents::KafkaCommitFailures);
            throw Exception(ErrorCodes::CANNOT_COMMIT_OFFSET,
                            "All commit attempts failed. Last block was already written to target table(s), "
                            "but was not committed to Kafka.");
        }

        ProfileEvents::increment(ProfileEvents::KafkaCommits);
        stored_offsets.clear();
    }
    else
    {
        LOG_TRACE(log, "Nothing to commit.");
    }

    offsets_stored = 0;
}

void KafkaConsumer::subscribe(const std::atomic<bool> & reading_cancelled)
{
    cleanUnprocessed();

    // we can reset any flags (except of CONSUMER_STOPPED) before attempt of reading new block of data
    if (stalled_status != CONSUMER_STOPPED)
        stalled_status = NO_MESSAGES_RETURNED;

    if (subscribed)
    {
        LOG_TRACE(log, "Already subscribed to topics: [{}]", boost::algorithm::join(topics, ", "));

        if (assignment.has_value())
            LOG_TRACE(log, "Already assigned to: {}", formatPartitions(assignment.value()));
        else
            LOG_TRACE(log, "No assignment");

        if (current_subscription_valid)
            return;
    }

    if (stopped)
    {
        LOG_TRACE(log, "Consumer is stopped; cannot subscribe.");
        return;
    }

    LOG_TRACE(log, "Subscribing to topics: [{}]", boost::algorithm::join(topics, ", "));

    /// The consumer was marked dirty: it leaves the group and joins it again as a new member, which
    /// makes the group rebalance and resets the positions to the committed offsets.
    if (subscribed)
        consumer->rejoin(LEAVE_GROUP_TIMEOUT_MS);

    subscribed = true;
    current_subscription_valid = true;

    // Immediately poll for messages (+callbacks) after successful subscription.
    doPoll(reading_cancelled);
}

void KafkaConsumer::cleanUnprocessed()
{
    messages.clear();
    current = messages.end();
    offsets_stored = 0;
    stored_offsets.clear();
}

/// Sole owner of the decrements for `KafkaAssignedPartitions` and `KafkaConsumersWithAssignment`.
/// Every path that drops an assignment reaches it - the revocation callback, `moveConsumer` and
/// `KafkaConsumer`'s destructor - so a caller that also decrements on its own makes the gauge drift
/// by one per rebalance until it passes zero.
void KafkaConsumer::cleanAssignment()
{
    if (assignment.has_value())
    {
        CurrentMetrics::sub(CurrentMetrics::KafkaAssignedPartitions, assignment->size());
        if (!assignment->empty())
            CurrentMetrics::sub(CurrentMetrics::KafkaConsumersWithAssignment, 1);
        assignment.reset();
    }
}

void KafkaConsumer::markDirty()
{
    LOG_TRACE(log, "Marking consumer as dirty after failure, so it will rejoin consumer group on the next usage.");

    cleanUnprocessed();

    // Next subscribe call will redo subscription, causing a rebalance/offset reset and potential duplicates.
    current_subscription_valid = false;
}

void KafkaConsumer::resetToLastCommitted(const char * msg)
{
    if (!assignment.has_value() || assignment->empty())
    {
        LOG_TRACE(log, "Not assigned; cannot reset to last committed position.");
        return;
    }
    /// The committed offsets are requested by the next poll.
    for (const auto & topic_partition : *assignment)
        consumer->seekToCommitted(topic_partition);
    LOG_TRACE(log, "{} Returned to committed position: {}", msg, formatPartitions(*assignment));
}

void KafkaConsumer::rewindToLastCommitted()
{
    cleanUnprocessed();

    if (block_start_offsets.empty() || !assignment.has_value() || assignment->empty())
    {
        /// No mid-block commits to undo (e.g. `kafka_commit_every_batch` is off)
        cleanBlockStartOffsets();
        resetToLastCommitted("Aborted in-flight block.");
        return;
    }

    std::vector<Kafka::TopicPartitionOffset> block_starts;
    block_starts.reserve(block_start_offsets.size());
    for (const auto & [topic_partition, offset] : block_start_offsets)
        block_starts.push_back(makeOffset(topic_partition, offset));

    /// Rewind to where the in-flight block started. Re-commit the block partitions
    size_t max_retries = 5;
    while (max_retries > 0)
    {
        try
        {
            for (const auto & topic_partition : *assignment)
            {
                const auto it = block_start_offsets.find(topic_partition);
                if (it != block_start_offsets.end())
                    consumer->seek(makeOffset(topic_partition, it->second));
                else
                    consumer->seekToCommitted(topic_partition);
            }

            consumer->commit(block_starts, StorageKafkaUtils::COMMIT_TIMEOUT_MS);
            LOG_TRACE(log, "Aborted in-flight block, rewound to block start: {}", formatOffsets(block_starts));
            cleanBlockStartOffsets();
            return;
        }
        catch (const Kafka::Exception & e)
        {
            --max_retries;
            LOG_WARNING(log, "Exception while rewinding to block start (attempts left: {}): {}", max_retries, e.message());
            if (max_retries == 0)
                throw;
        }
    }
}


void KafkaConsumer::doPoll(const std::atomic<bool> & reading_cancelled)
{
    chassert(current == messages.end());

    while (true)
    {
        stalled_status = NO_MESSAGES_RETURNED;

        // we already wait enough for assignment in the past,
        // let's make polls shorter and not block other consumer
        // which can work successfully in parallel
        // POLL_TIMEOUT_WO_ASSIGNMENT_MS (50ms) is 100% enough just to check if we got assignment
        //  (see https://github.com/ClickHouse/ClickHouse/issues/11218)
        auto actual_poll_timeout_ms = (waited_for_assignment >= MAX_TIME_TO_WAIT_FOR_ASSIGNMENT_MS)
                        ? std::min(POLL_TIMEOUT_WO_ASSIGNMENT_MS,poll_timeout)
                        : poll_timeout;

        /// Don't drop old messages immediately, since we may need them for virtual columns.
        Messages new_messages;
        const Stopwatch poll_watch;
        try
        {
            /// A poll is many exchanges with the brokers (the connections, the metadata, the join of the group,
            /// the offsets, the fetches), and each of them waits for its broker as long as the timeouts of the
            /// client allow, which is much longer than the timeout of the poll when a broker takes connections
            /// and does not answer. When the table is being stopped, all of them end at once: the one that
            /// stops the table waits for this thread, see `StorageKafka::shutdown`. It is the same when
            /// the one who reads is cancelled: `KILL QUERY` waits for this thread too.
            /// It is only for the poll: a commit of the offsets of a block that is already written is not
            /// interrupted.
            const Kafka::Net::InterruptionScope interruption(stopped);
            const Kafka::Net::InterruptionScope cancellation(reading_cancelled);
            new_messages = consumer->poll(std::chrono::milliseconds(actual_poll_timeout_ms), batch_size);
        }
        catch (const Kafka::Exception & e)
        {
            if (e.getKind() == Kafka::ErrorKind::Wakeup)
            {
                /// Not an error of the consumer: the table is being stopped, or the one who reads is cancelled.
                LOG_TRACE(log, "The poll was interrupted: {}", e.message());
                last_poll_timestamp = timeInSeconds(std::chrono::system_clock::now());
                resetIfStopped();
                return;
            }

            ProfileEvents::increment(ProfileEvents::KafkaConsumerErrors);
            setExceptionInfo(e.message(), /* with_stacktrace = */ true);
            last_poll_timestamp = timeInSeconds(std::chrono::system_clock::now());
            /// A configuration that cannot work, like an empty name of the consumer group, is not
            /// going to work on the next attempt either: the one who reads has to get the error
            /// instead of an empty result.
            if (e.getKind() == Kafka::ErrorKind::Config || e.getKind() == Kafka::ErrorKind::NotSupported)
                throw;
            /// An error that the client does not retry by itself, like a failed authentication.
            /// The consumer stays usable: the next attempt to read tries to join the group again.
            LOG_ERROR(log, "Exception during poll: {}", e.message());
            /// Polling again right away would only repeat the error.
            stalled_status = ERRORS_RETURNED;
            return;
        }
        last_poll_timestamp = timeInSeconds(std::chrono::system_clock::now());
        last_poll_elapsed_ms = poll_watch.elapsedMilliseconds();
        num_messages_read += new_messages.size();
        updateStatistics();

        resetIfStopped();

        if (stalled_status == CONSUMER_STOPPED)
        {
            return;
        }
        if (stalled_status == REBALANCE_HAPPENED)
        {
            if (!new_messages.empty())
            {
                // we have polled something just after rebalance.
                // we will not use current batch, so we need to return to last committed position
                // otherwise we will continue polling from that position
                resetToLastCommitted("Rewinding last poll after rebalance.");
            }
            return;
        }

        if (new_messages.empty())
        {
            // While we wait for an assignment after subscription, we'll poll zero messages anyway.
            // If we're doing a manual select then it's better to get something after a wait, then immediate nothing.
            if (!assignment.has_value())
            {
                /// A poll lasts longer than its timeout when a broker does not answer: the client waits for
                /// it in this thread. Such a poll is counted with the time that it took, or the wait for
                /// an assignment would be as many timeouts of the client as there are polls in it.
                waited_for_assignment += std::max<size_t>(poll_timeout, last_poll_elapsed_ms);
                if (waited_for_assignment < MAX_TIME_TO_WAIT_FOR_ASSIGNMENT_MS)
                {
                    continue;
                }

                LOG_WARNING(log, "Can't get assignment. Will keep trying.");
                stalled_status = NO_ASSIGNMENT;
                return;
            }

            if (assignment->empty())
            {
                LOG_TRACE(log, "Empty assignment.");
                return;
            }

            /// It is so also when the poll has reported errors (see `onError`): a broker that is down or
            /// a partition without a leader is what the client goes on after by itself, and it says nothing
            /// about the messages that the block has already got. If such a poll made the polled data unusable,
            /// the source would reject the rows of its block, whose offsets are already stored to be committed.
            /// It is the same in `KafkaConsumer2`.
            LOG_TRACE(log, "Stalled.");
            return;
        }

        messages = std::move(new_messages);
        current = messages.begin();

        ProfileEvents::increment(ProfileEvents::KafkaMessagesPolled, messages.size());

        LOG_TRACE(
            log,
            "Polled batch of {} messages. Offsets position: {}",
            messages.size(),
            formatOffsets(consumer->getPositions()));

        stalled_status = NOT_STALLED;

        break;
    }
}

/// Consumes a single message from the buffered polled batch
/// does the poll if needed
ReadBufferPtr KafkaConsumer::consume(const std::atomic<bool> & reading_cancelled)
{
    resetIfStopped();

    if (polledDataUnusable())
        return nullptr;

    if (hasMorePolledMessages())
        return getNextMessage();

    if (intermediate_commit)
        commit();

    doPoll(reading_cancelled);

    return stalled_status == NOT_STALLED ? getNextMessage() : nullptr;
}

ReadBufferPtr KafkaConsumer::getNextMessage()
{
    while (current != messages.end())
    {
        const auto & value = current->record.value;
        ++current;

        /// A message without a value (a tombstone) is skipped, as well as one that is shorter than the prefix to skip.
        if (value && value->size() >= skip_bytes)
            return std::make_shared<ReadBufferFromMemory>(value->data() + skip_bytes, value->size() - skip_bytes);
    }

    return nullptr;
}


void KafkaConsumer::resetIfStopped()
{
    // we can react on stop only during fetching data
    // after block is formed (i.e. during copying data to MV / committing)  we ignore stop attempts
    if (stopped)
    {
        stalled_status = CONSUMER_STOPPED;
        cleanUnprocessed();
    }
}


void KafkaConsumer::storeLastReadMessageOffset()
{
    if (!isStalled())
    {
        const auto & message = *(current - 1);
        trackCurrentBlockStart(message);
        stored_offsets[Kafka::TopicPartition{*message.topic, message.partition}] = message.record.offset + 1;
        ++offsets_stored;
    }
}

void KafkaConsumer::trackCurrentBlockStart(const Kafka::ConsumedRecord & message)
{
    block_start_offsets.try_emplace(Kafka::TopicPartition{*message.topic, message.partition}, message.record.offset);
}

void KafkaConsumer::setExceptionInfo(const std::string & text, bool with_stacktrace)
{
    std::string enriched_text = text;
    /// `DB::Exception` masks credentials in its message, but the text can be of another exception
    /// (the one of a materialized view comes here as the text of `getCurrentExceptionMessage`).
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

std::string KafkaConsumer::getMemberId() const
{
    if (!consumer)
        return "";

    return consumer->getMemberID();
}

/// The statistics have the structure of the statistics of librdkafka (the subset that makes sense
/// for this client), because this is what the column `rdkafka_stat` of `system.kafka_consumers` had,
/// and what the tools that read it expect.
void KafkaConsumer::updateStatistics()
{
    if (statistics_interval == 0ms)
        return;

    const auto now = Clock::now();
    {
        std::lock_guard lock(statistics_mutex);
        if (!statistics_json.empty() && now - statistics_updated_at < statistics_interval)
            return;
    }

    const auto statistics = consumer->getStatistics();
    const auto wall_now = std::chrono::system_clock::now();

    WriteBufferFromOwnString out;
    out << R"({"name":)";
    writeJSONString(client_id + "#consumer", out, {});
    out << R"(,"client_id":)";
    writeJSONString(client_id, out, {});
    out << R"(,"type":"consumer")";
    out << R"(,"ts":)" << timeInMicroseconds(wall_now);
    out << R"(,"time":)" << timeInSeconds(wall_now);
    out << R"(,"rxmsgs":)" << statistics.records_consumed;
    out << R"(,"rxmsg_bytes":)" << statistics.bytes_consumed;
    out << R"(,"fetch_requests":)" << statistics.fetch_requests;
    out << R"(,"fetch_errors":)" << statistics.fetch_errors;

    out << R"(,"topics":{)";
    std::string_view current_topic;
    bool first_topic = true;
    bool first_partition = true;
    /// The partitions are ordered by the topic.
    for (const auto & partition : statistics.partitions)
    {
        if (first_topic || partition.partition.topic != current_topic)
        {
            if (!first_topic)
                out << "}},";
            first_topic = false;
            first_partition = true;
            current_topic = partition.partition.topic;
            writeJSONString(partition.partition.topic, out, {});
            out << R"(:{"topic":)";
            writeJSONString(partition.partition.topic, out, {});
            out << R"(,"partitions":{)";
        }
        if (!first_partition)
            out << ",";
        first_partition = false;

        const Int64 consumed_up_to = std::max(partition.position, partition.committed_offset);
        const Int64 consumer_lag = partition.high_watermark >= 0 && consumed_up_to >= 0
            ? std::max<Int64>(0, partition.high_watermark - consumed_up_to)
            : -1;
        out << R"(")" << partition.partition.partition << R"(":{)";
        out << R"("partition":)" << partition.partition.partition;
        out << R"(,"leader":)" << partition.leader;
        out << R"(,"fetch_state":")" << (partition.fetch_offset >= 0 ? "active" : "offset-query") << R"(")";
        out << R"(,"next_offset":)" << partition.fetch_offset;
        out << R"(,"app_offset":)" << partition.position;
        out << R"(,"committed_offset":)" << partition.committed_offset;
        out << R"(,"lo_offset":)" << partition.log_start_offset;
        out << R"(,"hi_offset":)" << partition.high_watermark;
        out << R"(,"ls_offset":)" << partition.last_stable_offset;
        out << R"(,"consumer_lag":)" << consumer_lag;
        out << R"(,"fetchq_cnt":)" << partition.records_buffered;
        out << R"(,"rxmsgs":)" << partition.records_consumed;
        out << R"(,"rxbytes":)" << partition.bytes_consumed;
        out << "}";
    }
    if (!first_topic)
        out << "}}";
    out << "}";

    out << R"(,"cgrp":{"state":)";
    writeJSONString(statistics.state, out, {});
    out << R"(,"member_id":)";
    writeJSONString(statistics.member_id, out, {});
    out << R"(,"generation_id":)" << statistics.generation_id;
    out << R"(,"assignment_strategy":)";
    writeJSONString(statistics.assignment_strategy, out, {});
    out << R"(,"rebalance_age":)" << statistics.rebalance_age_ms;
    out << R"(,"rebalance_cnt":)" << statistics.rebalances;
    out << R"(,"assignment_size":)" << statistics.partitions.size();
    out << R"(,"heartbeats":)" << statistics.heartbeats;
    out << R"(,"commits":)" << statistics.commits;
    out << "}}";

    std::lock_guard lock(statistics_mutex);
    statistics_json = std::move(out.str());
    statistics_updated_at = now;
}

KafkaConsumer::Stat KafkaConsumer::getStat() const
{
    KafkaConsumer::Stat::Assignments assignments;

    if (consumer)
    {
        for (auto & position : consumer->getPositions())
            assignments.push_back({std::move(position.topic), position.partition, position.offset, std::nullopt});
    }

    return {
        .consumer_id = getMemberId(),
        .assignments = std::move(assignments),
        .last_poll_time = last_poll_timestamp.load(),
        .num_messages_read = num_messages_read.load(),
        .num_messages_skipped = num_messages_skipped.load(),

        .last_commit_timestamp = last_commit_timestamp.load(),
        .last_rebalance_timestamp = last_rebalance_timestamp.load(),
        .num_commits = num_commits.load(),
        .num_rebalance_assignments = num_rebalance_assignments.load(),
        .num_rebalance_revocations = num_rebalance_revocations.load(),
        .exceptions_buffer = [&]()
        {
            std::lock_guard<std::mutex> lock(exception_mutex);
            return exceptions_buffer;
        }(),
        .in_use = in_use.load(),
        .last_used_usec = last_used_usec.load(),
        .rdkafka_stat = [&]()
        {
            std::lock_guard<std::mutex> lock(statistics_mutex);
            return statistics_json;
        }(),
    };
}

}
