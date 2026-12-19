#pragma once

#include <Storages/RabbitMQ/RabbitMQPublisher.h>

#include <atomic>
#include <chrono>
#include <condition_variable>
#include <mutex>
#include <optional>
#include <vector>

namespace DB
{

/// Keeps idle publishers (a connection with an open channel) of one table, so that `INSERT` queries
/// do not pay for connecting to RabbitMQ every time.
class RabbitMQPublisherPool
{
public:
    RabbitMQPublisherPool(
        const RabbitMQConfiguration & configuration_,
        const Names & routing_keys_,
        const String & exchange_name_,
        AMQP::ExchangeType exchange_type_,
        bool persistent_,
        size_t max_idle_publishers_,
        LoggerPtr log_);

    /// Returns the most recently released publisher that is still usable, otherwise a new connected one.
    RabbitMQPublisherPtr acquire();

    /// Takes back a publisher with a usable channel and no pending deliveries.
    /// Closes it instead if the pool is full or shut down.
    void release(RabbitMQPublisherPtr publisher);

    void cleanupIdlePublishers();

    void shutdown();

private:
    struct IdlePublisher
    {
        RabbitMQPublisherPtr publisher;
        std::chrono::steady_clock::time_point released_at;
        /// When `cleanupIdlePublishers` has last found it usable.
        std::chrono::steady_clock::time_point checked_at;
    };

    /// Pops the most recently released publisher.
    std::optional<IdlePublisher> popIdlePublisher();

    const RabbitMQConfiguration configuration;
    const Names routing_keys;
    const String exchange_name;
    const AMQP::ExchangeType exchange_type;
    const bool persistent;
    const size_t max_idle_publishers;
    LoggerPtr log;

    /// Needed to generate unique channel ids.
    std::atomic<size_t> publisher_id = 1;

    /// The network is only touched outside of the mutex. Therefore publishers are taken out of `idle_publishers`
    /// before they are checked or disconnected, also in `cleanupIdlePublishers`.
    /// The publishers are ordered by the time of release.
    std::mutex mutex;
    std::vector<IdlePublisher> idle_publishers;
    bool is_shutdown = false;

    /// A publisher that `cleanupIdlePublishers` has taken out is still idle and comes back as soon as it is checked.
    /// If there are no other idle publishers, `acquire` waits for it: otherwise an `INSERT` that coincides with
    /// the cleanup would find the pool empty and open one more connection.
    size_t num_publishers_being_checked = 0;

    /// Notified when a publisher comes into `idle_publishers` and when a check is over.
    std::condition_variable pool_changed;
};

using RabbitMQPublisherPoolPtr = std::shared_ptr<RabbitMQPublisherPool>;

}
