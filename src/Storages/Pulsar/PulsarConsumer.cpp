#include <Storages/Pulsar/PulsarConsumer.h>

#include <IO/ReadBufferFromMemory.h>
#include <Common/Exception.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>

#include <algorithm>


namespace DB
{

namespace
{

/// How often a poll that is waiting for messages checks whether it has to stop.
constexpr UInt64 POLL_SLICE_MS = 100;

}

PulsarConsumer::PulsarConsumer(
    LoggerPtr logger_, std::unique_ptr<Pulsar::Consumer> consumer_, size_t max_batch_size_, std::chrono::milliseconds poll_timeout_)
    : log(logger_)
    , consumer(std::move(consumer_))
    , max_batch_size(max_batch_size_)
    , poll_timeout(poll_timeout_)
    , next_message(polled_messages.end())
{
}

ReadBufferPtr PulsarConsumer::getNextMessage()
{
    /// Empty messages are skipped iteratively: a single poll can return the whole batch of them,
    /// and recursing once per skipped message could overflow the stack.
    while (next_message != polled_messages.end())
    {
        /// The payload points into a buffer owned by the message, which stays in `polled_messages`
        /// until the next poll.
        const auto payload = next_message->payload();

        /// The message is acknowledged only after the block it belongs to is durably written (see commit).
        pending_acks.emplace_back(next_message->id());
        ++next_message;

        if (!payload.empty())
            return std::make_shared<ReadBufferFromMemory>(payload);
    }

    return nullptr;
}

ReadBufferPtr PulsarConsumer::consume(const std::function<bool()> & should_stop)
{
    if (hasPolledMessages())
        return getNextMessage();
    if (!polled_messages.empty())
    {
        polled_messages.clear();
        next_message = polled_messages.end();
    }
    Pulsar::Messages new_messages;
    try
    {
        /// The client waits for messages without looking at the state of the query or of the table, and
        /// `pulsar_poll_timeout_ms` may be long. So the poll is made of short ones: on its timeout the client
        /// returns whatever messages were collected (possibly none), and after every short poll that
        /// returned nothing, `should_stop` decides whether to go on waiting.
        /// An exception is not an idle topic, and must not be mistaken for one, otherwise
        /// background streaming would silently stall forever.
        const auto poll_timeout_ms = static_cast<UInt64>(poll_timeout.count());
        Stopwatch watch;
        while (true)
        {
            const UInt64 elapsed_ms = watch.elapsedMilliseconds();
            const UInt64 slice_ms = elapsed_ms < poll_timeout_ms ? std::min(POLL_SLICE_MS, poll_timeout_ms - elapsed_ms) : 0;
            new_messages = consumer->batchReceive(max_batch_size, std::chrono::milliseconds(slice_ms));
            /// A slice shorter than usual was the last one of the poll.
            if (!new_messages.empty() || slice_ms < POLL_SLICE_MS || should_stop())
                break;
        }
    }
    catch (...)
    {
        /// The client requires a consumer to be closed and created again after a call has thrown,
        /// so the storage drops it and recreates the slot (see `returnConsumer`).
        usable = false;
        throw;
    }
    if (new_messages.empty())
        return nullptr;
    LOG_TRACE(log, "Polled messages: {}", new_messages.size());
    polled_messages = std::move(new_messages);
    next_message = polled_messages.begin();
    return getNextMessage();
}

void PulsarConsumer::commit()
{
    if (pending_acks.empty())
        return;

    try
    {
        consumer->acknowledge(pending_acks);
    }
    catch (...)
    {
        /// Not a fatal error for the query: the engine provides at-least-once semantics, so the
        /// messages may be processed again. To make sure they are actually redelivered, the consumer
        /// must not go back to the pool: the storage closes it (which puts all its unacknowledged
        /// messages onto the redelivery path) and recreates the slot (see `returnConsumer`).
        tryLogCurrentException(log, fmt::format("Failed to acknowledge {} messages", pending_acks.size()), LogsLevel::warning);
        usable = false;
    }
    pending_acks.clear();
}

void PulsarConsumer::rollback()
{
    /// Forget everything that was consumed but not durably written, and the prefetched but not yet
    /// returned tail of the current batch, so that nothing of it can be acknowledged or read later.
    pending_acks.clear();
    polled_messages.clear();
    next_message = polled_messages.end();

    /// The messages go back to the subscription when the consumer is closed: the storage closes a
    /// consumer that is not usable and recreates the slot (see `returnConsumer`), and the broker then
    /// hands out all the unacknowledged messages of the closed consumer again. This covers the
    /// messages forgotten above and the receiver queue of the client, which is invisible here.
    ///
    /// The messages are not negatively acknowledged before that, and not only because it would be
    /// redundant. On a negative acknowledgement the broker starts to redeliver the message at once,
    /// and to this very consumer if the subscription has no other one. If the consumer is closed
    /// while such a redelivery is in progress and the next consumer subscribes right after, a
    /// broker older than 4.0.15, 4.2.6 or 5.0.1 (https://github.com/apache/pulsar/pull/27007) forgets
    /// the messages still waiting for the redelivery and does not rewind the subscription for the
    /// new consumer, so they are not delivered to anyone until something else is published to the
    /// topic.
    usable = false;
}

}
