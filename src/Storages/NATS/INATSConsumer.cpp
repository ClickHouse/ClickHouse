#include <Storages/NATS/INATSConsumer.h>

#include <IO/ReadBufferFromMemory.h>
#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int CANNOT_CONNECT_NATS;
    extern const int INVALID_STATE;
}

/// Waiting for messages is done in slices of this length, to notice that the consumer is stopped.
static constexpr UInt64 WAIT_SLICE_MS = 100;
/// A consumer that nobody reads from requests more messages only while it buffers fewer than this.
static constexpr size_t MAX_BUFFERED_WHILE_IDLE = 10000;
/// The limit of the messages that a consumer keeps, also across reconnects: each connection buffers at most as many too.
static constexpr size_t MAX_BUFFERED_MESSAGES = 1000000;
/// And of their size.
static constexpr size_t MAX_BUFFERED_BYTES = 512 * 1024 * 1024;

INATSConsumer::INATSConsumer(
    const NATSConfiguration & configuration,
    const std::vector<String> & subjects_,
    const String & subscribe_queue_name,
    LoggerPtr log_,
    const std::atomic<bool> & stopped_)
    : connection(configuration, log_)
    , subjects(subjects_)
    , log(log_)
    , stopped(stopped_)
    , queue_name(subscribe_queue_name)
{
}

void INATSConsumer::connect()
{
    if (connection.isConnected())
        return;

    salvageReceived();
    if (mustWaitBeforeConnecting())
        throw Exception(ErrorCodes::CANNOT_CONNECT_NATS, "Waiting `nats_reconnect_wait` before connecting to NATS again (last error: {})",
            connection.lastErrorForLog());
    try
    {
        connection.connect();
    }
    catch (...)
    {
        next_connect_attempt = std::chrono::steady_clock::now() + std::chrono::milliseconds(std::max(connection.getReconnectWait(), 0));
        throw;
    }
    sendPendingResponses();
}

void INATSConsumer::sendPendingResponses()
{
    if (pending_responses.empty())
        return;

    try
    {
        for (const auto & [reply, payload] : pending_responses)
            getConnection().publish(reply, "", payload);
        getConnection().flush();
        LOG_DEBUG(log, "Sent {} responses to messages received on a previous connection", pending_responses.size());
    }
    catch (...)
    {
        /// Kept for the next connection if this one failed meanwhile: it is not known which of them reached the server.
        if (connection.hasFailed())
        {
            LOG_INFO(log, "The connection failed while sending {} responses to messages received on a previous connection, "
                "they are sent again after connecting again: {}", pending_responses.size(), getCurrentExceptionMessage(false));
            return;
        }
        LOG_WARNING(log, "Failed to send {} responses to messages received on a previous connection (the server may redeliver them): {}",
            pending_responses.size(), getCurrentExceptionMessage(false));
    }
    pending_responses.clear();
}

void INATSConsumer::discardUnreadCoreMessages()
{
    DequeWithMemoryTracking<MessageData> kept;
    size_t num_discarded = 0;
    if (put_back && !(needsAck() && !put_back->reply.empty()))
    {
        put_back.reset();
        ++num_discarded;
    }
    for (auto & message : buffered)
    {
        if (needsAck() && !message.reply.empty())
            kept.push_back(std::move(message));
        else
            ++num_discarded;
    }
    buffered = std::move(kept);
    recountBufferedBytes();
    if (num_discarded)
        LOG_DEBUG(log, "Discarded {} messages that were received but not read before unsubscribing", num_discarded);
}

void INATSConsumer::recountBufferedBytes()
{
    buffered_bytes = 0;
    for (const auto & message : buffered)
        buffered_bytes += message.bytes();
}

void INATSConsumer::keepAlive()
{
    std::unique_lock lock(use_mutex, std::try_to_lock);
    if (!lock.owns_lock() || !connection.isConnected())
        return;
    serviceConnected();
}

bool INATSConsumer::reconnectIfNeeded()
{
    std::unique_lock lock(use_mutex, std::try_to_lock);
    if (!lock.owns_lock() || connection.isConnected())
        return true;
    const bool was_subscribed = subscribed || resubscribe_wanted;
    String error;
    reconnect(error);
    return !was_subscribed || subscribed;
}

void INATSConsumer::addReceived(NATSClient::Message message)
{
    if (!message.data.empty()
        && (buffered.size() >= MAX_BUFFERED_MESSAGES || buffered_bytes + message.subject.size() + message.reply.size() + message.data.size() > MAX_BUFFERED_BYTES))
    {
        /// As at the limit of a connection: core NATS cannot redeliver, as with a slow consumer of the previous client,
        /// and JetStream redelivers what is not acknowledged.
        ++num_dropped_messages;
        if (!std::exchange(dropping_messages, true))
            LOG_WARNING(log, "{} messages from NATS are not read, dropping the new ones (dropped {} in total)", buffered.size(), num_dropped_messages);
        return;
    }
    dropping_messages = false;

    if (!message.data.empty())
    {
        buffered.push_back(MessageData{.message = std::move(message.data), .subject = std::move(message.subject), .reply = std::move(message.reply)});
        buffered_bytes += buffered.back().bytes();
        return;
    }

    /// An empty JetStream message is acknowledged at once, as by the previous client, so that it is not redelivered and
    /// does not count against `max_ack_pending` of the consumer. Without a connection, after connecting again.
    if (needsAck() && !message.reply.empty())
    {
        if (connection.hasFailed())
        {
            pending_responses.emplace_back(std::move(message.reply), "+ACK");
            return;
        }
        try
        {
            getConnection().publish(message.reply, "", "+ACK");
            getConnection().sendBuffered();
        }
        catch (...)
        {
            LOG_WARNING(log, "Failed to acknowledge an empty message (the server may redeliver it): {}", getCurrentExceptionMessage(false));
        }
    }
}

void INATSConsumer::salvageReceived()
{
    if (!subscribed)
        return;

    size_t num_salvaged = 0;
    for (auto & message : connection.takeReceived())
    {
        if (auto accepted = acceptMessage(std::move(message)))
        {
            addReceived(std::move(*accepted));
            ++num_salvaged;
        }
    }
    if (num_salvaged)
        LOG_DEBUG(log, "Kept {} messages received on the connection", num_salvaged);
}

bool INATSConsumer::maintainConnection(String & error)
{
    if (connection.isConnected())
    {
        serviceConnected();
        return true;
    }
    return reconnect(error);
}

void INATSConsumer::serviceConnected()
{
    /// Takes what the connection received while idle: control messages of JetStream (e.g. the end of a pull request)
    /// are processed, and data is buffered. A JetStream consumer keeps pulling while the buffer is below the limit,
    /// so that the backlog is delivered as with the previous client, which a pull request that expired before it
    /// was filled would otherwise stop. Each pull request adds at most one batch above the limit.
    try
    {
        if (buffered.size() < MAX_BUFFERED_WHILE_IDLE)
            salvageReceived();
        if (subscribed && buffered.size() < MAX_BUFFERED_WHILE_IDLE && !getConnection().hasReceived())
            keepReceivingWhileIdle();
    }
    catch (...)
    {
        /// The connection is checked again on the next call.
        tryLogCurrentException(log, "Cannot request messages from NATS");
    }
}

bool INATSConsumer::reconnect(String & error)
{
    /// Quietly, without an attempt: the last one failed less than `nats_reconnect_wait` ago.
    if (mustWaitBeforeConnecting())
    {
        error = fmt::format("waiting `nats_reconnect_wait` before connecting again (last error: {})", connection.lastErrorForLog());
        return false;
    }

    const bool was_subscribed = subscribed || resubscribe_wanted;
    try
    {
        if (was_subscribed)
            LOG_INFO(log, "A subscription stopped consuming from the NATS server, resubscribing (last error: {})", connection.lastErrorForLog());
        else
            LOG_INFO(log, "No connection to NATS {} (last error: {}), connecting", connection.connectionInfoForLog(), connection.lastErrorForLog());
        connect();
        subscribed = false;
        if (was_subscribed)
            subscribe();
        return true;
    }
    catch (...)
    {
        subscribed = false;
        /// The next attempt (e.g. once a restarting server is back) subscribes again.
        resubscribe_wanted = was_subscribed;
        error = getCurrentExceptionMessage(false);
        LOG_WARNING(log, "Cannot connect to NATS {}: {}", connection.connectionInfoForLog(), error);
        return false;
    }
}

void INATSConsumer::subscribe()
{
    if (subscribed)
        return;

    connect();
    resubscribe_wanted = false;
    try
    {
        subscribeImpl();
    }
    catch (...)
    {
        /// Some of the subscriptions may have been accepted (e.g. the server refused only one subject). They would take
        /// messages from the other members of the queue group without anything reading them: closing the connection
        /// removes them all on the server.
        connection.disconnect();
        throw;
    }
    subscribed = true;
}

void INATSConsumer::unsubscribe()
{
    subscription_stale = false;
    resubscribe_wanted = false;
    if (!subscribed)
        return;

    if (!connection.isConnected())
    {
        /// Nothing can be returned to the server, so what was received is kept, and inserted after connecting again.
        salvageReceived();
        subscribed = false;
        return;
    }
    try
    {
        /// Waits until the server has processed the unsubscription, so that every message of the subscriptions has arrived.
        unsubscribeImpl();
        LOG_DEBUG(log, "Consumer unsubscribed");
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot unsubscribe a NATS consumer");
    }
    /// What has arrived is kept (core NATS cannot deliver it again) or returned by the caller (JetStream), also if the
    /// unsubscription failed after reading some messages.
    salvageReceived();
    subscribed = false;
}

void INATSConsumer::disconnect()
{
    subscribed = false;
    resubscribe_wanted = false;
    connection.disconnect();
}

bool INATSConsumer::receive(UInt64 timeout_ms)
{
    if (put_back || !buffered.empty())
        return true;
    if (!subscribed || connection.hasFailed())
        return false;

    try
    {
        while (auto message = receiveImpl(timeout_ms))
        {
            addReceived(std::move(*message));
            if (!buffered.empty())
                return true;
            timeout_ms = 0;
        }
    }
    catch (const Exception & e)
    {
        /// The server refused something (e.g. a JetStream pull request): that is not an empty queue.
        if (e.code() == ErrorCodes::ACCESS_DENIED || e.code() == ErrorCodes::INVALID_STATE)
            throw;
        tryLogCurrentException(log, "Cannot receive messages from NATS");
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot receive messages from NATS");
    }
    return false;
}

bool INATSConsumer::queueEmpty()
{
    return !receive(0);
}

ReadBufferPtr INATSConsumer::consume(std::optional<UInt64> timeout_ms)
{
    if (stopped)
        return nullptr;

    if (!timeout_ms)
    {
        if (!receive(0))
            return nullptr;
    }
    else
    {
        Stopwatch watch;
        while (!receive(std::min(WAIT_SLICE_MS, *timeout_ms - std::min(*timeout_ms, watch.elapsedMilliseconds()))))
        {
            if (stopped || watch.elapsedMilliseconds() >= *timeout_ms || !subscribed || connection.hasFailed())
                return nullptr;
        }
    }

    if (put_back)
    {
        current = std::move(*put_back);
        put_back.reset();
    }
    else
    {
        current = std::move(buffered.front());
        buffered.pop_front();
        buffered_bytes -= current.bytes();
    }

    if (needsAck())
        consumed_messages.push_back(current.reply);

    return std::make_shared<ReadBufferFromMemory>(current.message);
}

void INATSConsumer::putBackLastConsumed()
{
    put_back = std::move(current);
    /// `consume` recorded its reply subject last.
    if (needsAck())
        consumed_messages.pop_back();
}

void INATSConsumer::respond(std::vector<String> & messages, std::string_view payload, bool throw_if_refused)
{
    if (messages.empty())
        return;

    if (!connection.isConnected())
    {
        LOG_DEBUG(log, "The connection is lost, {} for {} messages is sent after connecting again", payload, messages.size());
        for (auto & reply : messages)
            pending_responses.emplace_back(std::move(reply), String(payload));
        messages.clear();
        return;
    }

    try
    {
        for (const auto & reply : messages)
            getConnection().publish(reply, "", payload);
        getConnection().flush();
    }
    catch (...)
    {
        if (connection.hasFailed())
        {
            /// It is not known which of them reached the server: all of them are sent again after connecting again.
            /// An acknowledgement sent twice is the same as once.
            LOG_INFO(log, "The connection failed while sending {} for {} messages, they are sent again after connecting again: {}",
                payload, messages.size(), getCurrentExceptionMessage(false));
            for (auto & reply : messages)
                pending_responses.emplace_back(std::move(reply), String(payload));
            messages.clear();
            return;
        }
        if (throw_if_refused && getCurrentExceptionCode() == ErrorCodes::ACCESS_DENIED)
        {
            messages.clear();
            throw;
        }
        LOG_WARNING(log, "Failed to send {} for {} messages (the server may redeliver them): {}",
            payload, messages.size(), getCurrentExceptionMessage(false));
    }
    messages.clear();
}

void INATSConsumer::finishAndReturnUnprocessed(SkippedMessages skipped_messages_action)
{
    if (subscribed && !connection.isConnected())
    {
        /// What was received but not consumed is kept and inserted after connecting again. The consumed messages, which
        /// were not committed, are returned to the server, and the skipped ones resolved, after connecting again: the reply
        /// subjects of JetStream messages work over any connection, see `respond`.
        unsubscribe();
        respond(consumed_messages, "-NAK");
        respond(skipped_messages, skipped_messages_action == SkippedMessages::Acknowledge ? "+ACK" : "-NAK");
        return;
    }

    /// What was received but not consumed, also what the connection has received already, goes back to the server
    /// (JetStream), or is kept to be inserted after the consumer subscribes again (core NATS, which cannot redeliver).
    salvageReceived();
    std::vector<String> unprocessed;
    std::vector<String> unprocessed_empty;
    DequeWithMemoryTracking<MessageData> kept;
    if (put_back && needsAck() && !put_back->reply.empty())
    {
        unprocessed.push_back(std::move(put_back->reply));
        put_back.reset();
    }
    for (auto & message : buffered)
    {
        /// A core NATS message can have a reply subject too, of its publisher: that is not an acknowledgement subject.
        if (needsAck() && !message.reply.empty())
            unprocessed.push_back(std::move(message.reply));
        else
            kept.push_back(std::move(message));
    }
    buffered = std::move(kept);
    recountBufferedBytes();
    if (subscribed && !connection.hasFailed())
    {
        try
        {
            drainBeforeUnsubscribe(unprocessed, unprocessed_empty);
        }
        catch (...)
        {
            tryLogCurrentException(log, "Cannot receive the remaining messages from NATS");
        }
    }

    /// Unsubscribe before the messages are returned: otherwise the server delivers them again at once to a pull request
    /// of this consumer that is still waiting, and they stay unacknowledged until the ACK deadline.
    unsubscribe();

    respond(consumed_messages, "-NAK");
    respond(skipped_messages, skipped_messages_action == SkippedMessages::Acknowledge ? "+ACK" : "-NAK");
    respond(unprocessed, "-NAK");
    /// A message without data yields nothing: it is acknowledged, as when it is received normally, see `addReceived`.
    respond(unprocessed_empty, "+ACK");
}

void INATSConsumer::ackConsumed()
{
    std::vector<String> all = std::move(consumed_messages);
    all.insert(all.end(), std::make_move_iterator(skipped_messages.begin()), std::make_move_iterator(skipped_messages.end()));
    consumed_messages.clear();
    skipped_messages.clear();
    respond(all, "+ACK", /* throw_if_refused */ true);
}

void INATSConsumer::markLastConsumedSkipped()
{
    /// Core NATS messages are not recorded.
    if (consumed_messages.empty())
        return;

    skipped_messages.push_back(std::move(consumed_messages.back()));
    consumed_messages.pop_back();
}

void INATSConsumer::dropConsumed()
{
    consumed_messages.clear();
    skipped_messages.clear();
}

void INATSConsumer::returnConsumed()
{
    respond(consumed_messages, "-NAK");
    respond(skipped_messages, "-NAK");
}

}
