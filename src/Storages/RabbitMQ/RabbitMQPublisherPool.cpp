#include <Storages/RabbitMQ/RabbitMQPublisherPool.h>

#include <Common/logger_useful.h>
#include <base/scope_guard.h>

#include <algorithm>
#include <iterator>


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
            idle_publishers.push_back({std::move(publisher), std::chrono::steady_clock::now()});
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
    std::vector<IdlePublisher> publishers_to_check;
    {
        std::lock_guard lock(mutex);
        publishers_to_check.swap(idle_publishers);
        num_publishers_being_checked += publishers_to_check.size();
    }

    /// Closing a connection may take a while, so it is done after the usable publishers are back in the pool.
    std::vector<IdlePublisher> publishers_to_disconnect;
    size_t num_discarded = 0;
    {
        /// `acquire` waits for the publishers that are being checked, so it must be told that the check is over,
        /// also if it ends with an exception.
        const auto num_being_checked = publishers_to_check.size();
        SCOPE_EXIT({
            {
                std::lock_guard lock(mutex);
                num_publishers_being_checked -= num_being_checked;
            }
            publishers_checked.notify_all();
        });

        std::vector<IdlePublisher> usable_publishers;
        for (auto & idle : publishers_to_check)
        {
            if (idle.publisher->isReusable())
                usable_publishers.push_back(std::move(idle));
            else
                publishers_to_disconnect.push_back(std::move(idle));
        }
        num_discarded = publishers_to_disconnect.size();

        std::lock_guard lock(mutex);
        if (is_shutdown)
        {
            std::move(usable_publishers.begin(), usable_publishers.end(), std::back_inserter(publishers_to_disconnect));
        }
        else
        {
            /// Publishers released in the meantime are more recent, so the checked ones go to the front.
            idle_publishers.insert(
                idle_publishers.begin(), std::make_move_iterator(usable_publishers.begin()), std::make_move_iterator(usable_publishers.end()));

            /// The released ones may have filled the pool while it was being checked, then the oldest ones are closed.
            if (idle_publishers.size() > max_idle_publishers)
            {
                const auto num_excess = idle_publishers.size() - max_idle_publishers;
                std::move(idle_publishers.begin(), idle_publishers.begin() + num_excess, std::back_inserter(publishers_to_disconnect));
                idle_publishers.erase(idle_publishers.begin(), idle_publishers.begin() + num_excess);
            }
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

    /// See the comment on `num_publishers_being_checked`. The check does not wait for the network,
    /// while opening a connection instead would take several round trips.
    publishers_checked.wait(lock, [this] { return !idle_publishers.empty() || !num_publishers_being_checked; });

    if (idle_publishers.empty())
        return {};

    auto idle = std::move(idle_publishers.back());
    idle_publishers.pop_back();
    return idle;
}

}
