#include <Storages/RabbitMQ/RabbitMQProducer.h>

#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>


namespace DB
{

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int CANNOT_CONNECT_RABBITMQ;
    extern const int LOGICAL_ERROR;
}

RabbitMQProducer::RabbitMQProducer(
    RabbitMQPublisherPoolPtr publisher_pool_,
    std::atomic<bool> & shutdown_called_,
    LoggerPtr log_)
    : AsynchronousMessageProducer(log_)
    , publisher_pool(std::move(publisher_pool_))
    , shutdown_called(shutdown_called_)
    , payloads(RabbitMQPublisher::BATCH)
{
}

void RabbitMQProducer::initialize()
{
    LOG_TRACE(log, "Initializing producer");
    publisher = publisher_pool->acquire();
}

void RabbitMQProducer::start(const ContextPtr & context)
{
    query_status = context->getProcessListElementSafe();
    AsynchronousMessageProducer::start(context);
}

void RabbitMQProducer::stopProducingTask()
{
    payloads.finish();
}

void RabbitMQProducer::finishImpl()
{
    if (can_reuse_publisher)
        publisher_pool->release(std::move(publisher));
    else
        publisher->disconnect();
    if (stopped_by_shutdown)
        throw Exception(ErrorCodes::ABORTED, "Table is detached");
    if (query_status)
        query_status->throwIfKilled();
    if (!publish_error.empty())
        throw Exception(publish_error_code ? publish_error_code : ErrorCodes::CANNOT_CONNECT_RABBITMQ, "{}", publish_error);
}

void RabbitMQProducer::produce(const String & message, size_t, const Columns &, size_t)
{
    Payload payload;
    payload.message = message;
    ++payload_counter;
    payload.id = payload_counter;
    LOG_TEST(log, "Pushing message with id {}", payload.id);
    if (!payloads.push(std::move(payload)))
    {
        /// The producing task has stopped and closed the queue: `finish` throws its error.
        finish();
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Could not push to payloads queue");
    }
}

void RabbitMQProducer::cancel() noexcept
{
    try
    {
      finish();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
}

void RabbitMQProducer::startProducingTaskLoop()
{
    LOG_TRACE(log, "Starting producer loop");

    while (!payloads.isFinishedAndEmpty() || publisher->hasPendingDeliveries())
    {
        if (shutdown_called.load())
        {
            stopped_by_shutdown = true;
            break;
        }

        if (query_status && query_status->isKilled())
            break;
        try
        {
            publish_error = publisher->publishStep(payloads);
        }
        catch (const Exception & e)
        {
            /// The task runs in a schedule pool, which would only log the exception: it fails the INSERT instead.
            publish_error = e.message();
            publish_error_code = e.code();
        }
        catch (...)
        {
            publish_error = getCurrentExceptionMessage(false);
        }
        if (!publish_error.empty())
            break;
    }

    if (stopped_by_shutdown || !publish_error.empty() || (query_status && query_status->isKilled()))
    {
        /// Nothing pops `payloads` anymore, so `produce` must not wait for free space in it.
        /// The publisher is not reused: `can_reuse_publisher` stays false, so `finishImpl` disconnects it.
        payloads.finish();
        return;
    }

    /// All messages are confirmed, so the next insert can continue on the same channel.
    if (!shutdown_called.load() && publisher->isReusable())
        can_reuse_publisher = true;
}

}
