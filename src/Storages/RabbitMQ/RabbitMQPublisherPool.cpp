#include <Storages/RabbitMQ/RabbitMQPublisherPool.h>

#include <Common/logger_useful.h>
#include <base/scope_guard.h>

#include <algorithm>


namespace DB
{

RabbitMQPublisherPool::RabbitMQPublisherPool(
    const RabbitMQConfiguration & configuration_,
    const Names & routing_keys_,
    const String & exchange_name_,
    AMQP::ExchangeType exchange_type_,
    bool persistent_,
    size_t max_idle_publishers_,
    LoggerPtr log_)
    : configuration(configuration_)
    , routing_keys(routing_keys_)
    , exchange_name(exchange_name_)
    , exchange_type(exchange_type_)
    , persistent(persistent_)
    , max_idle_publishers(max_idle_publishers_)
    , log(log_)
{
}

RabbitMQPublisherPtr RabbitMQPublisherPool::acquire()
{
    while (auto idle = popIdlePublisher())
    {
        if (idle->publisher->isReusable())
        {
            LOG_TRACE(log, "Reusing an idle producer connection");
            return std::move(idle->publisher);
        }

        LOG_DEBUG(log, "Discarding an idle producer connection, which is no longer usable");
        idle->publisher->disconnect();
    }

    auto publisher = std::make_unique<RabbitMQPublisher>(
        configuration, routing_keys, exchange_name, exchange_type, publisher_id.fetch_add(1), persistent, log);
    publisher->connect();
    return publisher;
}

void RabbitMQPublisherPool::release(RabbitMQPublisherPtr publisher)
{
    {
        std::lock_guard lock(mutex);
        if (!is_shutdown && idle_publishers.size() < max_idle_publishers)
        {
            idle_publishers.push_back({std::move(publisher), std::chrono::steady_clock::now(), {}});

            /// `acquire` may be waiting for a publisher that is being checked, and can take this one instead.
            pool_changed.notify_one();
            return;
        }
    }

    publisher->disconnect();
}

void RabbitMQPublisherPool::shutdown()
{
    std::vector<IdlePublisher> publishers_to_disconnect;
    {
        std::lock_guard lock(mutex);
        is_shutdown = true;
        publishers_to_disconnect.swap(idle_publishers);
    }

    /// Idle publishers have no pending deliveries, so closing the connection does not lose messages.
    for (auto & idle : publishers_to_disconnect)
        idle.publisher->disconnect();
}

void RabbitMQPublisherPool::cleanupIdlePublishers()
{
    /// The publishers released after this moment have just been used, so they are not checked.
    const auto cleanup_start = std::chrono::steady_clock::now();

    /// Closing a connection may take a while, so it is done at the end.
    std::vector<IdlePublisher> publishers_to_disconnect;
    size_t num_discarded = 0;

    while (true)
    {
        /// Only one publisher at a time is taken out of the pool: an `INSERT` can use the other ones meanwhile,
        /// and waits for this one only if there are no other ones.
        std::optional<IdlePublisher> idle;
        {
            std::lock_guard lock(mutex);
            auto it = std::find_if(idle_publishers.begin(), idle_publishers.end(), [&](const IdlePublisher & candidate)
            {
                return candidate.released_at < cleanup_start && candidate.checked_at < cleanup_start;
            });
            if (it == idle_publishers.end())
                break;

            idle.emplace(std::move(*it));
            idle_publishers.erase(it);
            ++num_publishers_being_checked;
        }

        /// `acquire` may be waiting for this publisher, so it must be told that the check is over,
        /// also if it ends with an exception. The publisher is put back before that.
        SCOPE_EXIT({
            {
                std::lock_guard lock(mutex);
                --num_publishers_being_checked;
            }
            pool_changed.notify_all();
        });

        const bool is_usable = idle->publisher->isReusable();

        std::lock_guard lock(mutex);
        if (is_usable && !is_shutdown)
        {
            idle->checked_at = std::chrono::steady_clock::now();

            /// The pool is ordered by the time of release, and publishers may have been released in the meantime.
            auto position = std::upper_bound(
                idle_publishers.begin(), idle_publishers.end(), idle->released_at,
                [](const auto & released_at, const IdlePublisher & other) { return released_at < other.released_at; });
            idle_publishers.insert(position, std::move(*idle));

            /// They may also have filled the pool, then the oldest publisher is closed.
            while (idle_publishers.size() > max_idle_publishers)
            {
                publishers_to_disconnect.push_back(std::move(idle_publishers.front()));
                idle_publishers.erase(idle_publishers.begin());
            }
        }
        else
        {
            if (!is_usable)
                ++num_discarded;
            publishers_to_disconnect.push_back(std::move(*idle));
        }
    }

    if (num_discarded)
        LOG_DEBUG(log, "Discarded {} idle producer connections, which are no longer usable", num_discarded);

    for (auto & idle : publishers_to_disconnect)
        idle.publisher->disconnect();
}

std::optional<RabbitMQPublisherPool::IdlePublisher> RabbitMQPublisherPool::popIdlePublisher()
{
    std::unique_lock lock(mutex);

    /// See the comment on `num_publishers_being_checked`. It is the check that `acquire` does itself
    /// for the publisher it takes, so waiting for it takes no longer than taking that publisher would.
    pool_changed.wait(lock, [this] { return !idle_publishers.empty() || !num_publishers_being_checked; });

    if (idle_publishers.empty())
        return {};

    auto idle = std::move(idle_publishers.back());
    idle_publishers.pop_back();
    return idle;
}

}
