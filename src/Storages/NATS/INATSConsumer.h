#pragma once

#include <Core/Names.h>
#include <IO/ReadBuffer.h>
#include <Storages/NATS/NATSConnection.h>
#include <Common/DequeWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <base/types.h>

#include <atomic>
#include <chrono>
#include <memory>
#include <mutex>
#include <optional>

namespace DB
{

/// A consumer with its own connection to NATS. Messages are read from the socket only while the consumer is used.
/// A consumer has a single owner at a time: the storage while it is in its pool, or the source that took it out with
/// `popConsumer` until it gives it back with `pushConsumer`. A source holds `lockForUse` while it uses the consumer, so
/// that the storage can keep the connection alive with `serviceWhileOwned` in between (e.g. while a slow materialized
/// view processes the block of the source).
class INATSConsumer
{
public:
    INATSConsumer(
        const NATSConfiguration & configuration,
        const std::vector<String> & subjects_,
        const String & subscribe_queue_name,
        LoggerPtr log_,
        const std::atomic<bool> & stopped_);
    virtual ~INATSConsumer() = default;

    struct MessageData
    {
        String message;
        String subject;
        /// The subject to acknowledge a JetStream message on. Empty for core NATS, which has no acknowledgements.
        String reply;

        /// The bytes that count against the bound of buffered messages.
        [[nodiscard]] size_t bytes() const { return message.size() + subject.size() + reply.size(); }
    };

    [[nodiscard]] bool isSubscribed() const { return subscribed; }

    /// Held by a source while it uses the consumer.
    [[nodiscard]] std::unique_lock<std::mutex> lockForUse() { return std::unique_lock(use_mutex); }

    /// For any consumer, also one that a source holds, if nobody uses it right now (it is not locked): answers the `PING`
    /// of the server and reads what has arrived, without waiting. Otherwise the server closes a connection that nobody
    /// reads, e.g. while a source waits for the rest of the pipeline. A lost connection is left to `reconnectIfNeeded`,
    /// so that keeping the other connections alive does not wait for it. Does not throw.
    void keepAlive();

    /// For any consumer that nobody uses right now: connects and subscribes again if the connection is lost (so that core
    /// NATS messages published after a server restart are not lost while a source holds the consumer). Does not throw.
    /// Returns false if the consumer was subscribed and could not subscribe again.
    bool reconnectIfNeeded();

    /// A direct `SELECT` handed the consumer back still subscribed while the table has no views. Its subscription and
    /// what it received meanwhile are replaced when the streaming starts, see `StorageNATS::subscribeConsumers`.
    /// A consumer whose reconnection failed meanwhile counts as subscribed: it subscribes again by itself, and then still
    /// holds what it received while the table had no views. Only the cleanup of `subscribeConsumers` (`unsubscribe`)
    /// clears the mark, not a resubscription after a reconnect.
    void markSubscriptionStale() { subscription_stale = subscribed || resubscribe_wanted; }
    [[nodiscard]] bool isSubscriptionStale() const { return subscription_stale; }

    /// True when the connection was lost, so that only a re-subscribe, which connects again, resumes consuming.
    bool needsResubscribe() { return subscribed && !connection.isConnected(); }

    /// Connects, if there is no usable connection. Throws `CANNOT_CONNECT_NATS`.
    void connect();

    /// Keeps the connection of a consumer that nobody reads from alive: answers the `PING` of the server,
    /// and connects again if the connection is lost. A subscribed consumer subscribes again then.
    /// A subscribed JetStream consumer keeps a pull request waiting on the server while it has nothing buffered.
    /// Does not throw. Returns whether the consumer is connected, otherwise sets `error`.
    bool maintainConnection(String & error);

    /// Drops the core NATS messages that were received but not read, after a deliberate unsubscribe (`SYSTEM STOP`, the
    /// last view is gone, a direct `SELECT` ended): they are not inserted after the subscription is resumed, as with the
    /// previous client. JetStream messages are returned to the server instead, see `finishAndReturnUnprocessed`.
    void discardUnreadCoreMessages();

    [[nodiscard]] int getReconnectWait() const { return connection.getReconnectWait(); }

    /// Connects if needed and subscribes.
    void subscribe();
    /// Cancels the subscriptions, keeping the connection.
    void unsubscribe();

    /// Closes the connection.
    void disconnect();

    /// What to do with the messages `nats_skip_broken_messages` passed over when they are resolved
    /// before a commit: a streaming cycle never inserts them, so its skip is final (`Acknowledge`),
    /// while a direct `SELECT` consumes nothing until it commits (`ReturnToBroker`).
    enum class SkippedMessages
    {
        Acknowledge,
        ReturnToBroker,
    };

    /// Unsubscribe, and return to the broker every message that was delivered but not committed, so it is redelivered
    /// at once instead of after the ACK deadline.
    void finishAndReturnUnprocessed(SkippedMessages skipped_messages_action);

    void ackConsumed();
    /// Forget the consumed messages; they are redelivered after the ACK deadline.
    void dropConsumed();
    /// Return the consumed messages to the broker, keeping the subscription.
    void returnConsumed();

    /// The message `consume` returned last yielded no rows: it no longer holds back a resubscribe.
    void markLastConsumedSkipped();

    /// The message `consume` returned last is not consumed: the next `consume` returns it again. Does not allocate.
    void putBackLastConsumed();

    /// True while a consumed message may still turn into rows that nothing has acknowledged yet.
    [[nodiscard]] bool hasConsumedMessages() const { return !consumed_messages.empty(); }

    [[nodiscard]] size_t subjectsCount() const { return subjects.size(); }

    [[nodiscard]] bool isConsumerStopped() const { return stopped; }

    /// Whether no message is available without waiting.
    bool queueEmpty();

    [[nodiscard]] auto getSubject() const { return current.subject; }
    [[nodiscard]] const String & getCurrentMessage() const { return current.message; }

    /// Return read buffer containing next available message or nullptr if there are no messages to
    /// process. With `timeout_ms` set, waits up to that long for a message; without it, returns at once.
    ReadBufferPtr consume(std::optional<UInt64> timeout_ms = std::nullopt);

protected:
    NATSClient::Connection & getConnection() { return connection.get(); }
    [[nodiscard]] const std::vector<String> & getSubjects() const { return subjects; }
    [[nodiscard]] const LoggerPtr & getLogger() const { return log; }
    [[nodiscard]] const String & getQueueName() const { return queue_name; }

    virtual void subscribeImpl() = 0;
    virtual void unsubscribeImpl() = 0;

    /// Waits for the next message of the subscriptions at most `timeout_ms`.
    virtual std::optional<NATSClient::Message> receiveImpl(UInt64 timeout_ms) = 0;

    /// Returns the message if it is a message of the subscriptions of this consumer, which `receiveImpl` returns.
    virtual std::optional<NATSClient::Message> acceptMessage(NATSClient::Message message) = 0;

    [[nodiscard]] virtual bool needsAck() const { return false; }

    /// Before unsubscribing: waits until nothing more is going to be delivered, and appends the reply subjects of what was
    /// to `replies`, or to `empty_replies` for the messages without data, which are acknowledged as in `addReceived`
    /// (as they arrive, so that they are kept also if a later read fails).
    virtual void drainBeforeUnsubscribe(std::vector<String> & /* replies */, std::vector<String> & /* empty_replies */) {}

    /// Called for a subscribed consumer that nobody reads from, which has nothing buffered.
    virtual void keepReceivingWhileIdle() {}

private:
    /// Reads the next message into `buffered`, waiting at most `timeout_ms`. Returns whether there is one.
    bool receive(UInt64 timeout_ms);

    /// The two cases of `maintainConnection`.
    void serviceConnected();
    bool reconnect(String & error);

    /// Keeps the messages that the lost connection has received already: they are inserted as usual, and the
    /// acknowledgements of JetStream messages are sent over the next connection.
    void salvageReceived();
    void addReceived(NATSClient::Message message);

    /// Sends `payload` (an acknowledgement or a negative one) for every message in `messages` and clears it.
    /// Without a connection, they are sent after connecting again: the reply subjects of JetStream work over any connection.
    /// With `throw_if_refused`, a refusal of the server (a permissions violation) fails the caller, e.g. a commit, which must
    /// not look successful while the server redelivers the messages. The other callers (returning messages, also from
    /// destructors) only log it: the server redelivers what was not acknowledged after the ACK deadline.
    void respond(std::vector<String> & messages, std::string_view payload, bool throw_if_refused = false);
    void sendPendingResponses();

    NATSConnection connection;
    const std::vector<String> subjects;
    LoggerPtr log;
    const std::atomic<bool> & stopped;
    const String queue_name;

    bool subscribed = false;
    bool subscription_stale = false;
    /// The connection of a subscribed consumer was lost, and connecting again failed: `maintainConnection` subscribes again
    /// once it connects. Cleared by `subscribe`, `unsubscribe` and `disconnect`.
    bool resubscribe_wanted = false;
    /// After a failed attempt to connect, the next one is not before this time (`nats_reconnect_wait`), whoever makes it.
    std::chrono::steady_clock::time_point next_connect_attempt;
    [[nodiscard]] bool mustWaitBeforeConnecting() const { return std::chrono::steady_clock::now() < next_connect_attempt; }

    std::mutex use_mutex;
    /// The total size of the messages in `buffered`.
    size_t buffered_bytes = 0;
    void recountBufferedBytes();
    /// The number of messages dropped because `buffered` was full.
    UInt64 num_dropped_messages = 0;
    bool dropping_messages = false;

    DequeWithMemoryTracking<MessageData> buffered;
    /// A message that `consume` returned and that was put back: it is read before `buffered`.
    std::optional<MessageData> put_back;
    MessageData current;
    /// The reply subjects of the consumed JetStream messages.
    std::vector<String> consumed_messages;
    /// Consumed messages that yielded no rows, committed together with `consumed_messages`.
    std::vector<String> skipped_messages;
    /// Pairs of a reply subject and a payload that could not be sent because the connection was lost.
    VectorWithMemoryTracking<std::pair<String, String>> pending_responses;
};

}
