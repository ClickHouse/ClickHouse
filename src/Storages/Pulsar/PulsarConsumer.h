#pragma once

#include <IO/ReadBuffer.h>
#include <Common/Logger.h>
#include <Storages/Pulsar/Client/Consumer.h>
#include <Common/VectorWithMemoryTracking.h>

#include <chrono>
#include <functional>
#include <memory>

namespace DB
{

class StoragePulsar;

class PulsarConsumer
{
    friend class StoragePulsar;

public:
    /// `consumer_` is a subscription created by `Pulsar::Client::subscribe`. One poll returns at most
    /// `max_batch_size_` messages and waits for them for at most `poll_timeout_`.
    PulsarConsumer(
        LoggerPtr logger_, std::unique_ptr<Pulsar::Consumer> consumer_, size_t max_batch_size_, std::chrono::milliseconds poll_timeout_);

    ReadBufferPtr getNextMessage();
    /// Returns the next message, or `nullptr` if there is none. When no message is buffered, polls
    /// the broker and waits for messages for at most the poll timeout. While it waits, `should_stop`
    /// is called about ten times a second, and the wait ends as soon as it returns true.
    ReadBufferPtr consume(const std::function<bool()> & should_stop);

    /// Acknowledge all consumed messages. Must be called only after the blocks built
    /// from these messages have been durably written, to keep at-least-once delivery.
    void commit();
    /// Negatively acknowledge all consumed but uncommitted messages and the prefetched unread
    /// tail of the current batch, requesting redelivery. The consumer becomes unusable: the
    /// storage closes it to also redeliver the messages prefetched by the client.
    void rollback();
    /// Give up all consumed but unacknowledged messages without negatively acknowledging them,
    /// after a read that completed normally but must not acknowledge (`pulsar_commit_on_select = 0`).
    /// The consumer becomes unusable: the storage closes it, and the broker redelivers its
    /// unacknowledged messages right away, without the negative acknowledgement delay.
    void release();

    /// Whether some messages were handed to the parser but not yet acknowledged.
    [[nodiscard]] bool hasUncommitted() const { return !pending_acks.empty(); }
    /// How many: every message that `consume` has passed, also those without a payload, which it skips.
    [[nodiscard]] size_t numUncommitted() const { return pending_acks.size(); }

    [[nodiscard]] String currentTopic() const { return next_message[-1].topic(); }
    [[nodiscard]] String currentOrderingKey() const { return next_message[-1].orderingKey(); }
    [[nodiscard]] String currentPartitionKey() const { return next_message[-1].partitionKey(); }
    /// The producer-set event timestamp in milliseconds. Presence is tracked separately, because a
    /// producer may legitimately set the timestamp to 0 (the Unix epoch), which is indistinguishable
    /// from an unset one by value alone. Unlike the publish timestamp, the broker never assigns it.
    [[nodiscard]] bool currentHasTimestamp() const { return next_message[-1].hasEventTime(); }
    [[nodiscard]] UInt64 currentTimestamp() const { return next_message[-1].eventTime(); }
    [[nodiscard]] String currentPayload() const { return String{next_message[-1].payload()}; }

    [[nodiscard]] bool isStalled() const { return polled_messages.empty(); }

    /// Whether the message returned last is followed by other messages of the same batch of the producer.
    /// The client acknowledges a batch to the broker only when all its messages are acknowledged, so a
    /// reader that stops here leaves the batch unacknowledged even after `commit`.
    [[nodiscard]] bool isInsideBatch() const
    {
        return next_message != polled_messages.begin() && !next_message[-1].id().isLastInBatch();
    }

    /// A consumer that hit a receive error, failed to
    /// acknowledge messages, or was rolled back must not be returned to the pool: the storage
    /// drops it and recreates the slot instead.
    [[nodiscard]] bool isUsable() const { return usable; }

private:
    LoggerPtr log;
    std::unique_ptr<Pulsar::Consumer> consumer;
    const size_t max_batch_size;
    const std::chrono::milliseconds poll_timeout;
    bool usable = true;
    Pulsar::Messages polled_messages;
    Pulsar::Messages::const_iterator next_message;
    VectorWithMemoryTracking<Pulsar::MessageId> pending_acks;

    [[nodiscard]] bool hasPolledMessages() const { return next_message != polled_messages.end(); }
};

}
