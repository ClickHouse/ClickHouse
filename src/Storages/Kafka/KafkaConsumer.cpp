#include <Storages/Kafka/KafkaConsumer.h>

#include <algorithm>
#include <set>
#include <IO/ReadBufferFromMemory.h>
#include <Storages/Kafka/StorageKafkaUtils.h>
#include <base/defines.h>
#include <base/scope_guard.h>
#include <boost/algorithm/string/join.hpp>
#include <cppkafka/cppkafka.h>
#include <fmt/ranges.h>
#include <Common/CurrentMetrics.h>
#include <Common/DateLUT.h>
#include <Common/ProfileEvents.h>
#include <Common/StackTrace.h>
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
const auto DRAIN_TIMEOUT_MS = 5000ms;
const auto SEEK_TIMEOUT_MS = 5000ms;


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

void KafkaConsumer::createConsumer(cppkafka::Configuration consumer_config)
{
    chassert(!consumer.get());

    /// Using this should be safe, since cppkafka::Consumer can poll messages
    /// (including statistics, which will trigger the callback below) only via
    /// KafkaConsumer.
    if (consumer_config.get("statistics.interval.ms") != "0")
    {
        consumer_config.set_stats_callback([this](cppkafka::KafkaHandleBase &, const std::string & stat_json)
        {
            setRDKafkaStat(stat_json);
        });
    }
    /// The canonical spelling of `latest` returned by `librdkafka` is `largest`.
    start_at_latest = consumer_config.get("auto.offset.reset") == "largest";
    consumer = std::make_shared<cppkafka::Consumer>(std::move(consumer_config));
    consumer->set_destroy_flags(RD_KAFKA_DESTROY_F_NO_CONSUMER_CLOSE);

    // called (synchronously, during poll) when we enter the consumer group
    // The cooperative protocol (always used by `group.protocol=consumer`, KIP-848) passes only the added partitions.
    consumer->set_assignment_callback([this](const cppkafka::TopicPartitionList & topic_partitions)
    {
        cooperative = consumer->get_rebalance_protocol() == "COOPERATIVE";
        if (cooperative && start_at_latest && can_commit_offsets && !topic_partitions.empty())
        {
            try
            {
                initializeMissingOffsets(topic_partitions);
            }
            catch (...)
            {
                /// A `cppkafka` callback cannot propagate an exception through the C poll API.
                /// Discard the poll and leave this assignment before delivering any of its records.
                assignment_exception = std::current_exception();
            }
        }

        CurrentMetrics::add(CurrentMetrics::KafkaAssignedPartitions, topic_partitions.size());
        ProfileEvents::increment(ProfileEvents::KafkaRebalanceAssignments);

        if (!assignment.has_value())
            assignment.emplace();

        if (assignment->empty() && !topic_partitions.empty())
            CurrentMetrics::add(CurrentMetrics::KafkaConsumersWithAssignment, 1);

        assignment->insert(assignment->end(), topic_partitions.begin(), topic_partitions.end());

        if (assignment->empty())
            LOG_INFO(log, "Got empty assignment: Not enough partitions in the topic for all consumers?");
        else
            LOG_TRACE(log, "Topics/partitions assigned: {}", topic_partitions);

        waited_for_assignment = 0;
        num_rebalance_assignments++;
    });

    // called (synchronously, during poll) when we leave the consumer group
    // The cooperative protocol revokes only a part of the assignment, `doPoll` rewinds the rest.
    consumer->set_revocation_callback([this](const cppkafka::TopicPartitionList & topic_partitions)
    {
        ProfileEvents::increment(ProfileEvents::KafkaRebalanceRevocations);

        // Rebalance is happening now, and now we have a chance to finish the work
        // with topics/partitions we were working with before rebalance
        LOG_TRACE(log, "Rebalance initiated. Revoking partitions: {}", topic_partitions);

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

        if (assignment.has_value() && topic_partitions.size() < assignment->size())
        {
            std::set<cppkafka::TopicPartition> revoked_partitions(topic_partitions.begin(), topic_partitions.end());
            auto revoked = std::erase_if(*assignment, [&](const auto & assigned) { return revoked_partitions.contains(assigned); });
            CurrentMetrics::sub(CurrentMetrics::KafkaAssignedPartitions, revoked);
        }
        else
        {
            cleanAssignment();
        }
        waited_for_assignment = 0;

        // for now we use slower (but reliable) sync commit in main loop, so no need to repeat
        // try
        // {
        //     consumer->commit();
        // }
        // catch (cppkafka::HandleException & e)
        // {
        //     LOG_WARNING(log, "Commit error: {}", e.what());
        // }
        num_rebalance_revocations++;
    });

    consumer->set_rebalance_error_callback([this](cppkafka::Error err)
    {
        LOG_ERROR(log, "Rebalance error: {}", err);
        ProfileEvents::increment(ProfileEvents::KafkaRebalanceErrors);
        IKafkaExceptionInfoSink::setExceptionInfo(err, /* with_stacktrace = */ true);
    });
}

ConsumerPtr && KafkaConsumer::moveConsumer()
{
    // messages & assignment should be destroyed before consumer
    cleanUnprocessed();
    cleanAssignment();

    StorageKafkaUtils::consumerGracefulStop(
        *consumer,
        DRAIN_TIMEOUT_MS,
        log,
        [this](const cppkafka::Error & err) { IKafkaExceptionInfoSink::setExceptionInfo(err, /* with_stacktrace = */ true); });

    return std::move(consumer);
}

KafkaConsumer::~KafkaConsumer()
{
    if (!consumer)
        return;

    cleanUnprocessed();
    cleanAssignment();

    StorageKafkaUtils::consumerGracefulStop(
        *consumer,
        DRAIN_TIMEOUT_MS,
        log,
        [this](const cppkafka::Error & err) { IKafkaExceptionInfoSink::setExceptionInfo(err, /* with_stacktrace = */ true); });
}


void KafkaConsumer::commit()
{
    auto print_offsets = [this] (const char * prefix, const cppkafka::TopicPartitionList & offsets)
    {
        for (const auto & topic_part : offsets)
        {
            auto print_special_offset = [&topic_part]
            {
                switch (topic_part.get_offset())
                {
                    case cppkafka::TopicPartition::OFFSET_BEGINNING: return "BEGINNING";
                    case cppkafka::TopicPartition::OFFSET_END: return "END";
                    case cppkafka::TopicPartition::OFFSET_STORED: return "STORED";
                    case cppkafka::TopicPartition::OFFSET_INVALID: return "INVALID";
                    default: return "";
                }
            };

            if (topic_part.get_offset() < 0)
            {
                LOG_TRACE(log, "{} {} (topic: {}, partition: {})", prefix, print_special_offset(), topic_part.get_topic(), topic_part.get_partition());
            }
            else
            {
                LOG_TRACE(log, "{} {} (topic: {}, partition: {})", prefix, topic_part.get_offset(), topic_part.get_topic(), topic_part.get_partition());
            }
        }
    };

    print_offsets("Polled offset", consumer->get_offsets_position(consumer->get_assignment()));

    if (hasMorePolledMessages())
    {
        LOG_WARNING(log, "Logical error. Not all polled messages were processed.");
    }

    if (offsets_stored > 0)
    {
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
                // See https://github.com/confluentinc/librdkafka/issues/1470
                // broker may reject commit if during offsets.commit.timeout.ms (5000 by default),
                // there were not enough replicas available for the __consumer_offsets topic.
                // also some other temporary issues like client-server connectivity problems are possible
                consumer->commit();
                committed = true;
                print_offsets("Committed offset", consumer->get_offsets_committed(consumer->get_assignment()));
                last_commit_timestamp = timeInSeconds(std::chrono::system_clock::now());
                num_commits += 1;
            }
            catch (const cppkafka::HandleException & e)
            {
                // If there were actually no offsets to commit, return. Retrying won't solve
                // anything here
                if (e.get_error() == RD_KAFKA_RESP_ERR__NO_OFFSET)
                    committed = true;
                else
                {
                    LOG_ERROR(log, "Exception during commit attempt: {}", e.what());
                    setExceptionInfo(e.what(), /* with_stacktrace = */ true);
                }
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
    }
    else
    {
        LOG_TRACE(log, "Nothing to commit.");
    }

    offsets_stored = 0;
}

void KafkaConsumer::subscribe(bool commit_offsets)
{
    cleanUnprocessed();

    // we can reset any flags (except of CONSUMER_STOPPED) before attempt of reading new block of data
    if (stalled_status != CONSUMER_STOPPED)
        stalled_status = NO_MESSAGES_RETURNED;

    auto subscription = consumer->get_subscription();
    if (!subscription.empty() && (assignment_exception || (cooperative && start_at_latest && commit_offsets && !can_commit_offsets)))
    {
        /// A writer needs a durable starting position even if this consumer was first used by a read-only `SELECT`.
        consumer->unsubscribe();
        subscription.clear();
    }
    assignment_exception = {};
    can_commit_offsets = commit_offsets;

    if (!subscription.empty())
    {
        LOG_TRACE(log, "Already subscribed to topics: [{}]", boost::algorithm::join(subscription, ", "));

        if (assignment.has_value())
            LOG_TRACE(log, "Already assigned to: {}", assignment.value());
        else
            LOG_TRACE(log, "No assignment");

        if (current_subscription_valid)
            return;

        /// Re-subscribing under the cooperative protocol keeps the assignment and the fetch positions.
        if (cooperative)
            resetToLastCommitted("Rewinding dirty consumer.");
    }

    size_t max_retries = 5;

    while (true)
    {
        --max_retries;

        if (stopped)
        {
            LOG_TRACE(log, "Consumer is stopped; cannot subscribe.");
            return;
        }

        LOG_TRACE(log, "Subscribing to topics: [{}]", boost::algorithm::join(topics, ", "));

        try
        {
            consumer->subscribe(topics);
        }
        catch (const cppkafka::HandleException & e)
        {
            LOG_ERROR(log, "Exception during subscribe: {}", e.what());

            if (max_retries > 0 && e.get_error() == RD_KAFKA_RESP_ERR__TIMED_OUT)
                continue;

            setExceptionInfo(e.what(), /* with_stacktrace = */ true);
            throw;
        }

        subscription = consumer->get_subscription();

        if (subscription.empty())
        {
            if (max_retries > 0)
            {
                LOG_WARNING(log, "Subscription is empty. Will try to resubscribe.");
                continue;
            }
            else
            {
                throw Exception(ErrorCodes::CANNOT_COMMIT_OFFSET, "Can not get subscription.");
            }
        }
        else
        {
            LOG_TRACE(log, "Subscribed to topics: [{}]", boost::algorithm::join(subscription, ", "));
            break;
        }
    }

    current_subscription_valid = true;

    // Immediately poll for messages (+callbacks) after successful subscription.
    doPoll();
}

void KafkaConsumer::cleanUnprocessed()
{
    messages.clear();
    current = messages.end();
    offsets_stored = 0;
}

/// Sole owner of the decrements for `KafkaAssignedPartitions` and `KafkaConsumersWithAssignment`, except a
/// partial cooperative revocation. Every path that drops an assignment reaches it - the revocation callback,
/// `moveConsumer` and `KafkaConsumer`'s destructor - so a caller that also decrements on its own makes the gauge
/// drift by one per rebalance until it passes zero.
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

static void fetchLatestOffsets(const cppkafka::Consumer & consumer, cppkafka::TopicPartitionList & partitions)
{
    auto * handle = consumer.get_handle();
    const auto timeout_ms = static_cast<int>(consumer.get_timeout().count());
    auto * options = rd_kafka_AdminOptions_new(handle, RD_KAFKA_ADMIN_OP_LISTOFFSETS);
    SCOPE_EXIT(rd_kafka_AdminOptions_destroy(options));
    if (auto error = rd_kafka_AdminOptions_set_request_timeout(options, timeout_ms, nullptr, 0))
        throw cppkafka::HandleException(error);

    /// Match the consumer's end offset. An open transaction can put the last stable offset below the high watermark.
    const auto isolation = consumer.get_configuration().get("isolation.level") == "read_committed"
        ? RD_KAFKA_ISOLATION_LEVEL_READ_COMMITTED : RD_KAFKA_ISOLATION_LEVEL_READ_UNCOMMITTED;
    if (auto * error = rd_kafka_AdminOptions_set_isolation_level(options, isolation))
    {
        SCOPE_EXIT(rd_kafka_error_destroy(error));
        throw cppkafka::HandleException(rd_kafka_error_code(error));
    }

    for (auto & tp : partitions)
        tp.set_offset(RD_KAFKA_OFFSET_SPEC_LATEST);
    auto request = cppkafka::convert(partitions);
    cppkafka::Queue queue(rd_kafka_queue_new(handle));
    rd_kafka_ListOffsets(handle, request.get(), options, queue.get_handle());

    auto * reply = rd_kafka_queue_poll(queue.get_handle(), timeout_ms);
    cppkafka::Event event(reply);
    if (!event)
        throw cppkafka::HandleException(RD_KAFKA_RESP_ERR__TIMED_OUT);
    if (auto error = event.get_error())
        throw cppkafka::HandleException(error);

    size_t count = 0;
    const auto ** infos = rd_kafka_ListOffsets_result_infos(rd_kafka_event_ListOffsets_result(reply), &count);
    if (count != partitions.size())
        throw Exception(ErrorCodes::CANNOT_COMMIT_OFFSET, "Expected {} end offsets from Kafka, received {}", partitions.size(), count);
    partitions.clear();
    for (size_t i = 0; i < count; ++i)
    {
        const auto * tp = rd_kafka_ListOffsetsResultInfo_topic_partition(infos[i]);
        if (tp->err)
            throw cppkafka::HandleException(tp->err);
        if (tp->offset < 0)
            throw Exception(ErrorCodes::CANNOT_COMMIT_OFFSET, "Missing end offset for Kafka topic {} partition {}", tp->topic, tp->partition);
        partitions.emplace_back(tp->topic, tp->partition, tp->offset);
    }
}

void KafkaConsumer::initializeMissingOffsets(const cppkafka::TopicPartitionList & partitions)
{
    /// With `auto.offset.reset=latest`, repeating the initial offset lookup on rollback or on a new
    /// owner would skip the unfinished block. Establish the group checkpoint before fetching starts.
    auto missing = consumer->get_offsets_committed(partitions);
    std::erase_if(missing, [](const auto & tp) { return tp.get_offset() != cppkafka::TopicPartition::OFFSET_INVALID; });
    if (missing.empty())
        return;

    fetchLatestOffsets(*consumer, missing);
    consumer->commit(missing, consumer->get_timeout());
}

void KafkaConsumer::resetToLastCommitted(const char * msg)
{
    if (!assignment.has_value() || assignment->empty())
    {
        LOG_TRACE(log, "Not assigned; cannot reset to last committed position.");
        return;
    }
    auto committed_offset = consumer->get_offsets_committed(consumer->get_assignment());
    rewindTo(committed_offset);
    LOG_TRACE(log, "{} Returned to committed position: {}", msg, committed_offset);
}

/// The cooperative rebalance protocol (always used by `group.protocol=consumer`, KIP-848) rejects `assign`, so seek
/// instead. Only the partitions read from need it, the others still start from the committed offsets, and librdkafka
/// rejects seeking a partition before its fetcher starts. Unlike `assign`, `seek` keeps the stored offsets, which the
/// next commit would persist, so reset them too.
void KafkaConsumer::rewindTo(const cppkafka::TopicPartitionList & offsets)
{
    if (!cooperative)
    {
        consumer->assign(offsets);
        return;
    }

    const auto positions = consumer->get_offsets_position(offsets);
    cppkafka::TopicPartitionList read_from;
    for (size_t i = 0; i < offsets.size(); ++i)
        if (positions[i].get_offset() >= 0)
            read_from.push_back(offsets[i]);

    consumer->store_offsets(offsets);
    if (!read_from.empty())
        consumer->seek(read_from, SEEK_TIMEOUT_MS);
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

    /// Rewind to where the in-flight block started. Re-commit the block partitions
    size_t max_retries = 5;
    while (max_retries > 0)
    {
        try
        {
            auto positions = consumer->get_offsets_committed(consumer->get_assignment());
            for (auto & tp : positions)
                for (const auto & start : block_start_offsets)
                    if (tp.get_partition() == start.get_partition() && tp.get_topic() == start.get_topic())
                        tp.set_offset(start.get_offset());

            rewindTo(positions);
            consumer->commit(block_start_offsets);
            LOG_TRACE(log, "Aborted in-flight block, rewound to block start: {}", block_start_offsets);
            cleanBlockStartOffsets();
            return;
        }
        catch (const cppkafka::HandleException & e)
        {
            --max_retries;
            LOG_WARNING(log, "Exception while rewinding to block start (attempts left: {}): {}", max_retries, e.what());
            if (max_retries == 0)
                throw;
        }
    }
}


void KafkaConsumer::doPoll()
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
        auto new_messages = consumer->poll_batch(batch_size,
                            std::chrono::milliseconds(actual_poll_timeout_ms));
        if (assignment_exception)
            std::rethrow_exception(assignment_exception);
        last_poll_timestamp = timeInSeconds(std::chrono::system_clock::now());

        // Remove messages with errors and log any exceptions.
        auto num_errors = StorageKafkaUtils::eraseMessageErrors(
            new_messages,
            log,
            [this](const cppkafka::Error & err) { IKafkaExceptionInfoSink::setExceptionInfo(err, /* with_stacktrace = */ true); });
        num_messages_read += new_messages.size();

        resetIfStopped();

        if (stalled_status == CONSUMER_STOPPED)
        {
            return;
        }
        if (stalled_status == REBALANCE_HAPPENED)
        {
            // we will not use current batch, so we need to return to last committed position
            // otherwise we will continue polling from that position. That is needed even if nothing was polled now:
            // the cooperative protocol keeps the partitions that were not revoked, and the batch read from them is dropped.
            resetToLastCommitted("Rewinding after rebalance.");
            return;
        }

        if (new_messages.empty())
        {
            // While we wait for an assignment after subscription, we'll poll zero messages anyway.
            // If we're doing a manual select then it's better to get something after a wait, then immediate nothing.
            if (!assignment.has_value())
            {
                waited_for_assignment += poll_timeout; // Rough calculation for total wait time.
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

            if (num_errors > 0)
            {
                LOG_WARNING(log, "Only errors polled.");
                stalled_status = ERRORS_RETURNED;
                return;
            }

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
            consumer->get_offsets_position(consumer->get_assignment()));

        stalled_status = NOT_STALLED;

        break;
    }
}

/// Consumes a single message from the buffered polled batch
/// does the poll if needed
ReadBufferPtr KafkaConsumer::consume()
{
    resetIfStopped();

    if (polledDataUnusable())
        return nullptr;

    if (hasMorePolledMessages())
        return getNextMessage();

    if (intermediate_commit && !cooperative)
        commit();

    doPoll();

    return stalled_status == NOT_STALLED ? getNextMessage() : nullptr;
}

ReadBufferPtr KafkaConsumer::getNextMessage()
{
    if (current == messages.end())
        return nullptr;

    const auto * data = current->get_payload().get_data();
    size_t size = current->get_payload().get_size();
    ++current;

    if (data && size >= skip_bytes)
        return std::make_shared<ReadBufferFromMemory>(data + skip_bytes, size - skip_bytes);

    return getNextMessage();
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
        trackCurrentBlockStart(*(current - 1));
        consumer->store_offset(*(current - 1));
        ++offsets_stored;
    }
}

void KafkaConsumer::trackCurrentBlockStart(const cppkafka::Message & message)
{
    for (const auto & tp : block_start_offsets)
        if (tp.get_partition() == message.get_partition() && tp.get_topic() == message.get_topic())
            return;
    block_start_offsets.emplace_back(message.get_topic(), message.get_partition(), message.get_offset());
}

void KafkaConsumer::setExceptionInfo(const std::string & text, bool with_stacktrace)
{
    std::string enriched_text = text;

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

    return consumer->get_member_id();
}

KafkaConsumer::Stat KafkaConsumer::getStat() const
{
    KafkaConsumer::Stat::Assignments assignments;
    cppkafka::TopicPartitionList cpp_assignments;
    cppkafka::TopicPartitionList cpp_offsets;

    if (consumer)
    {
        try
        {
            cpp_assignments = consumer->get_assignment();
        }
        catch (const cppkafka::HandleException & e)
        {
            /// A consumer with an empty `group.id` has no assignment, librdkafka reports it as an unknown group.
            if (e.get_error() != RD_KAFKA_RESP_ERR__UNKNOWN_GROUP)
                throw;
        }
        cpp_offsets = consumer->get_offsets_position(cpp_assignments);
    }

    for (size_t num = 0; num < cpp_assignments.size(); ++num)
    {
        assignments.push_back({
            cpp_assignments[num].get_topic(),
            cpp_assignments[num].get_partition(),
            cpp_offsets[num].get_offset(),
            std::nullopt,
        });
    }

    return {
        .consumer_id = getMemberId(),
        .assignments = std::move(assignments),
        .last_poll_time = last_poll_timestamp.load(),
        .num_messages_read = num_messages_read.load(),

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
            std::lock_guard<std::mutex> lock(rdkafka_stat_mutex);
            return rdkafka_stat;
        }(),
    };
}

}
