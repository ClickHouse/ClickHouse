#pragma once

#include <Core/Names.h>
#include <base/types.h>
#include <Common/DequeWithMemoryTracking.h>
#include <IO/ReadBuffer.h>
#include <Storages/RabbitMQ/RabbitMQConnection.h>

#include <atomic>
#include <functional>
#include <mutex>
#include <optional>
#include <utility>


namespace DB
{

static constexpr auto SANITY_TIMEOUT = 1000 * 60 * 10; /// 10min.

/// A consumer of the table's queues with its own connection and channel. Deliveries are read from the socket
/// only while the consumer is used, and whoever uses it holds `lockForUse`.
/// Only `stop` and `keepAlive` can be called concurrently with the other methods.
class RabbitMQConsumer
{
public:
    RabbitMQConsumer(
        const RabbitMQConfiguration & configuration_,
        const std::vector<String> & queues_,
        size_t channel_id_base_,
        const String & channel_base_,
        LoggerPtr log_);

    struct CommitInfo
    {
        UInt64 delivery_tag = 0;
        String channel_id;
        std::vector<UInt64> failed_delivery_tags;
    };

    struct MessageData
    {
        String message;
        String message_id;
        /// The encoded field table of the headers, see `AMQP::decodeFieldTable`.
        String headers;
        UInt64 timestamp = 0;
        bool redelivered = false;
        UInt64 delivery_tag = 0;
        String channel_id;
    };

    const MessageData & currentMessage() { return current; }
    const String & getChannelID() const { return channel_id; }

    /// Return read buffer containing next available message
    /// or nullptr if there are no messages to process.
    ReadBufferPtr consume();

    /// Whether the connection or the channel failed, so `updateChannel` is needed to read and commit messages.
    bool needChannelUpdate() const { return state != State::OK; }

    /// Connects again and subscribes to the queues. Does not throw: if it fails, the consumer stays in the error state.
    /// Deliveries of the previous channel can not be acknowledged anymore, and the broker delivers them again.
    void updateChannel();

    void stop();
    bool isConsumerStopped() const { return stopped.load(); }

    [[nodiscard]] std::unique_lock<std::mutex> lockForUse() { return std::unique_lock(use_mutex); }

    /// Sends a heartbeat if it is due, unless the consumer is in use right now. Does not throw.
    void keepAlive();

    bool ackMessages(const CommitInfo & commit_info);
    bool nackMessages(const CommitInfo & commit_info, bool requeue = false);

    /// Whether a message is available without waiting: received before or already in the socket.
    bool hasPendingMessages();

    /// Whether the broker delivers nothing more until something is acknowledged: all deliveries of the prefetch window
    /// (see `PREFETCH_COUNT`) are read and not settled yet. A block ends then, rather than waiting for more rows.
    [[nodiscard]] bool isPrefetchWindowUsedUp() const;

    /// Waits until a message is available, the timeout passes, the consumer is stopped, or `is_cancelled` returns true.
    void waitForMessages(std::optional<uint64_t> timeout_ms = std::nullopt, std::function<bool()> is_cancelled = {});

    /// Whether the connection is still usable, reading what is already in the socket to notice its closing by the broker.
    /// Messages that are read from a connection which is closed already are delivered again by the broker, so a source checks
    /// the connection before it lets its block be inserted, to avoid inserting them twice.
    bool checkConnection();

    /// Closes the connection, which cancels the subscriptions and returns unacknowledged messages to the queues.
    void closeConnections();

private:
    /// Reads the next delivery into `pending`, waiting at most `timeout_ms`. Returns whether there is one.
    bool receive(UInt64 timeout_ms);

    void rejectDelivery(UInt64 delivery_tag, bool requeue);
    /// Records that the deliveries up to `delivery_tag` are settled by an ack or a nack with `multiple`.
    void settleUpTo(UInt64 delivery_tag);

    void setError(const String & what);

    std::mutex use_mutex;
    RabbitMQConnection connection;

    const std::vector<String> queues;
    const String channel_base;
    const size_t channel_id_base;

    LoggerPtr log;
    std::atomic<bool> stopped = false;

    String channel_id;
    UInt64 channel_id_counter = 0;

    enum class State : uint8_t
    {
        NONE,
        OK,
        ERROR,
    };
    State state = State::NONE;

    std::optional<AMQP::Delivery> pending;
    MessageData current;

    UInt64 last_commited_delivery_tag = 0;
    /// Deliveries after `last_commited_delivery_tag` that were rejected one by one, as ranges of consecutive tags in
    /// ascending order, and their number. They are settled, so they do not use up the prefetch window.
    DequeWithMemoryTracking<std::pair<UInt64, UInt64>> rejected_delivery_tags;
    UInt64 num_rejected_delivery_tags = 0;
    /// The last empty message of the current channel: it yields no rows and is acknowledged with the next commit.
    UInt64 last_skipped_delivery_tag = 0;
    /// The last delivery of the current channel, to know when the prefetch window is used up.
    UInt64 last_received_delivery_tag = 0;
    /// The last message of the current channel that any reader consumed: an empty commit acknowledges what earlier readers
    /// (e.g. direct `SELECT`s without `rabbitmq_commit_on_select`) left unacknowledged, as with the previous client.
    /// Otherwise a full prefetch window of such messages would stop the deliveries for good.
    UInt64 last_consumed_delivery_tag = 0;
};

}
