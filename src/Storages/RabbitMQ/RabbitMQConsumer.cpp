#include <Storages/RabbitMQ/RabbitMQConsumer.h>

#include <IO/ReadBufferFromMemory.h>
#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>

#include <base/EnumReflection.h>


namespace DB
{

/// Waiting for messages is done in slices of this length, to notice that the consumer is stopped or the read is cancelled.
static constexpr UInt64 WAIT_SLICE_MS = 100;

/// Bound the deliveries buffered in memory by `checkConnection`: the rest stays in the socket or in the broker.
static constexpr size_t MAX_READ_AHEAD_DELIVERIES = 100000;
static constexpr size_t MAX_READ_AHEAD_BYTES = 64 * 1024 * 1024;

/// The unacknowledged deliveries of a consumer (`basic.qos`), as with the previous client. Set explicitly, so that a
/// default prefetch configured on the broker does not apply, and blocks end when the window is used up.
static constexpr UInt16 PREFETCH_COUNT = 65535;

RabbitMQConsumer::RabbitMQConsumer(
        const RabbitMQConfiguration & configuration_,
        const std::vector<String> & queues_,
        size_t channel_id_base_,
        const String & channel_base_,
        LoggerPtr log_)
        : connection(configuration_, log_)
        , queues(queues_)
        , channel_base(channel_base_)
        , channel_id_base(channel_id_base_)
        , log(log_)
{
}

void RabbitMQConsumer::stop()
{
    /// A source notices it within a wait slice; a read that has started is bounded by the request timeout.
    /// The socket is not shut down here: the closing handshake in `closeConnections` must reach the broker,
    /// which removes the consumers before it confirms the closing, so that the queues can be deleted after it.
    stopped = true;
}

void RabbitMQConsumer::setError(const String & what)
{
    LOG_ERROR(log, "Consumer failed on channel {} while {}: {}", channel_id, what, getCurrentExceptionMessage(false));
    state = State::ERROR;
}

void RabbitMQConsumer::updateChannel()
{
    const bool is_reconnect = channel_id_counter > 0;
    state = State::ERROR;
    last_commited_delivery_tag = 0;
    last_skipped_delivery_tag = 0;
    last_received_delivery_tag = 0;
    last_consumed_delivery_tag = 0;
    last_consumed_delivery_tag_before_current = 0;
    rejected_delivery_tags.clear();
    num_rejected_delivery_tags = 0;
    /// A delivery of the old channel can no longer be acked and the broker redelivers it.
    pending.reset();

    try
    {
        connection.connect();
        connection.get().qos(PREFETCH_COUNT);
        for (const auto & queue_name : queues)
        {
            connection.get().consume(queue_name);
            LOG_TRACE(log, "Consumer {} is subscribed to queue {}", channel_id_base, queue_name);
        }
    }
    catch (...) /// Ok: setError logs the exception
    {
        setError("subscribing to the queues");
        return;
    }

    /// 1. channel_id_base - indicates current consumer buffer.
    /// 2. channel_id_counter - indicates serial number of created channel for current buffer
    ///    (incremented on each channel update).
    /// 3. channel_base is to guarantee that channel_id is unique for each table.
    const UInt64 counter = channel_id_counter;
    ++channel_id_counter;
    channel_id = fmt::format("{}_{}_{}", channel_id_base, counter, channel_base);
    state = State::OK;

    if (is_reconnect)
        LOG_DEBUG(log, "Connection restored, consumer channel {} is ready", channel_id);
    else
        LOG_TRACE(log, "Channel {} is successfully created", channel_id);
}

bool RabbitMQConsumer::receive(UInt64 timeout_ms)
{
    if (pending)
        return true;
    if (state != State::OK)
        return false;

    /// Empty messages yield no rows. They are skipped, also a long run of them that is already there (at most a prefetch
    /// window), and acknowledged with the next commit (deliveries arrive in the order of their tags, so everything before
    /// one was consumed or skipped already), otherwise they would stay unacknowledged.
    for (size_t skipped = 0; skipped <= PREFETCH_COUNT; ++skipped)
    {
        try
        {
            /// Only the first one waits: after an empty message, only what is already there is read.
            const UInt64 wait_ms = skipped ? 0 : timeout_ms;
            pending = connection.get().receiveDelivery(Poco::Timespan(static_cast<Poco::Timespan::TimeDiff>(wait_ms) * 1000));
        }
        catch (...) /// Ok: setError logs the exception
        {
            setError("receiving messages");
            return false;
        }

        if (!pending)
            return false;

        last_received_delivery_tag = std::max(last_received_delivery_tag, pending->delivery_tag);
        if (!pending->body.empty())
            return true;

        last_skipped_delivery_tag = pending->delivery_tag;
        pending.reset();
    }
    return false;
}

bool RabbitMQConsumer::isPrefetchWindowUsedUp() const
{
    return !pending && state == State::OK
        && last_received_delivery_tag >= last_commited_delivery_tag + num_rejected_delivery_tags + PREFETCH_COUNT;
}

bool RabbitMQConsumer::hasPendingMessages()
{
    return !stopped && receive(0);
}

void RabbitMQConsumer::waitForMessages(std::optional<uint64_t> timeout_ms, std::function<bool()> is_cancelled)
{
    const UInt64 timeout = timeout_ms.value_or(SANITY_TIMEOUT);
    Stopwatch watch;
    while (!stopped && !(is_cancelled && is_cancelled()) && state == State::OK)
    {
        const UInt64 elapsed = watch.elapsedMilliseconds();
        if (elapsed >= timeout)
            return;
        if (receive(std::min(WAIT_SLICE_MS, timeout - elapsed)))
            return;
    }
}

bool RabbitMQConsumer::checkConnection()
{
    if (state != State::OK)
        return false;

    try
    {
        connection.get().receiveAvailable(MAX_READ_AHEAD_DELIVERIES, MAX_READ_AHEAD_BYTES);
    }
    catch (...) /// Ok: setError logs the exception
    {
        setError("checking the connection");
    }
    return state == State::OK;
}

ReadBufferPtr RabbitMQConsumer::consume()
{
    if (stopped || !receive(0))
        return nullptr;

    current = MessageData{
        .message = std::move(pending->body),
        .message_id = std::move(pending->message_id),
        .headers = std::move(pending->headers),
        .timestamp = pending->timestamp,
        .redelivered = pending->redelivered,
        .delivery_tag = pending->delivery_tag,
        .channel_id = channel_id};
    last_consumed_delivery_tag_before_current = last_consumed_delivery_tag;
    last_consumed_delivery_tag = std::max(last_consumed_delivery_tag, current.delivery_tag);
    pending.reset();

    return std::make_shared<ReadBufferFromMemory>(current.message);
}

void RabbitMQConsumer::putBackCurrentMessage()
{
    chassert(!pending);
    pending = AMQP::Delivery{
        .body = std::move(current.message),
        .headers = std::move(current.headers),
        .message_id = std::move(current.message_id),
        .timestamp = current.timestamp,
        .delivery_tag = current.delivery_tag,
        .redelivered = current.redelivered};
    last_consumed_delivery_tag = last_consumed_delivery_tag_before_current;
}

void RabbitMQConsumer::rejectDelivery(UInt64 delivery_tag, bool requeue)
{
    /// Deliveries are rejected in the order of their tags. One that is settled already is not counted again.
    if (delivery_tag > last_commited_delivery_tag
        && (rejected_delivery_tags.empty() || delivery_tag > rejected_delivery_tags.back().second))
    {
        if (!rejected_delivery_tags.empty() && rejected_delivery_tags.back().second + 1 == delivery_tag)
            rejected_delivery_tags.back().second = delivery_tag;
        else
            rejected_delivery_tags.emplace_back(delivery_tag, delivery_tag);
        ++num_rejected_delivery_tags;
    }
    connection.get().reject(delivery_tag, requeue);
}

void RabbitMQConsumer::settleUpTo(UInt64 delivery_tag)
{
    last_commited_delivery_tag = delivery_tag;
    while (!rejected_delivery_tags.empty() && rejected_delivery_tags.front().second <= delivery_tag)
    {
        num_rejected_delivery_tags -= rejected_delivery_tags.front().second - rejected_delivery_tags.front().first + 1;
        rejected_delivery_tags.pop_front();
    }
    /// A delivery that is acknowledged or nacked with `multiple` is never one that was rejected.
    chassert(rejected_delivery_tags.empty() || rejected_delivery_tags.front().first > delivery_tag);
}

bool RabbitMQConsumer::ackMessages(const CommitInfo & commit_info)
{
    if (state != State::OK)
    {
        LOG_TEST(log, "State is {}, will not ack messages", magic_enum::enum_name(state));
        return false;
    }

    /// Do not send ack to server if message's channel is not the same as
    /// current running channel because delivery tags are scoped per channel,
    /// so if channel fails, all previous delivery tags become invalid.
    /// A commit without consumed messages (no channel) can still acknowledge skipped empty messages of the current channel.
    if (!commit_info.channel_id.empty() && commit_info.channel_id != channel_id)
    {
        LOG_TEST(log, "Channel ID changed {} -> {}, will not ack messages", commit_info.channel_id, channel_id);
        return false;
    }
    /// The broker closes the channel on an acknowledgement of a rejected delivery. The one right before the last range
    /// of rejected deliveries is not rejected.
    UInt64 last_consumed_to_ack = last_consumed_delivery_tag;
    if (!rejected_delivery_tags.empty() && rejected_delivery_tags.back().second == last_consumed_to_ack)
        last_consumed_to_ack = rejected_delivery_tags.back().first - 1;
    const UInt64 ack_delivery_tag = std::max(
        commit_info.channel_id.empty() ? last_consumed_to_ack : commit_info.delivery_tag, last_skipped_delivery_tag);

    try
    {
        for (const auto & delivery_tag : commit_info.failed_delivery_tags)
        {
            rejectDelivery(delivery_tag, /* requeue */ false);
            LOG_TRACE(log, "Consumer rejected message with deliveryTag {} on channel {}", delivery_tag, channel_id);
        }

        /// Duplicate ack?
        if (ack_delivery_tag > last_commited_delivery_tag)
        {
            connection.get().ack(ack_delivery_tag, /* multiple */ true);
            settleUpTo(ack_delivery_tag);

            LOG_TRACE(
                log, "Consumer committed messages with deliveryTags up to {} on channel {}",
                last_commited_delivery_tag, channel_id);

            return true;
        }
    }
    catch (...) /// Ok: setError logs the exception
    {
        setError("acknowledging messages");
        return false;
    }

    if (commit_info.delivery_tag)
    {
        LOG_ERROR(
            log,
            "Did not commit messages for {}:{}, (current commit point {}:{})",
            commit_info.channel_id, commit_info.delivery_tag,
            channel_id, last_commited_delivery_tag);
    }

    return false;
}

bool RabbitMQConsumer::nackMessages(const CommitInfo & commit_info, bool requeue)
{
    const char * verb = requeue ? "requeue" : "nack";

    if (state != State::OK)
    {
        LOG_TEST(log, "State is {}, will not {} messages", magic_enum::enum_name(state), verb);
        return false;
    }

    if (commit_info.channel_id != channel_id)
    {
        LOG_TEST(log, "Channel ID changed {} -> {}, will not {} messages", commit_info.channel_id, channel_id, verb);
        return false;
    }

    try
    {
        for (const auto & delivery_tag : commit_info.failed_delivery_tags)
        {
            rejectDelivery(delivery_tag, requeue);
            LOG_TRACE(log, "Consumer did {} message with deliveryTag {} on channel {}", verb, delivery_tag, channel_id);
        }

        /// Nothing to reject.
        if (!commit_info.delivery_tag || commit_info.delivery_tag <= last_commited_delivery_tag)
        {
            LOG_TEST(log, "Delivery tag is {}, last committed delivery tag: {}, will not {} messages",
                     commit_info.delivery_tag, last_commited_delivery_tag, verb);
            return false;
        }

        connection.get().nack(commit_info.delivery_tag, /* multiple */ true, requeue);
        /// Settled: a later commit must not acknowledge these tags again, which the broker refuses by closing the channel.
        settleUpTo(commit_info.delivery_tag);
    }
    catch (...) /// Ok: setError logs the exception
    {
        setError(fmt::format("trying to {} messages", verb));
        return false;
    }

    LOG_TRACE(
        log, "Consumer did {} messages with deliveryTags from {} to {} on channel {}",
        verb, last_commited_delivery_tag, commit_info.delivery_tag, channel_id);

    return true;
}

void RabbitMQConsumer::closeConnections()
{
    connection.disconnect();
    pending.reset();
    state = State::NONE;
    LOG_TRACE(log, "Consumer channel {} is closed", channel_id);
}

}
