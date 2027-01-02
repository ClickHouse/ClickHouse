#include <Storages/NATS/NATSSource.h>

#include <Columns/IColumn.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatParserSharedResources.h>
#include <IO/EmptyReadBuffer.h>
#include <Interpreters/Context.h>
#include <Processors/Executors/StreamingFormatExecutor.h>
#include <Storages/NATS/INATSConsumer.h>
#include <Common/FailPoint.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>

namespace DB
{
namespace Setting
{
    extern const SettingsMilliseconds rabbitmq_max_wait_ms;
    extern const SettingsUInt64 interactive_delay;
}

namespace ErrorCodes
{
    extern const int CANNOT_CONNECT_NATS;
    extern const int FAULT_INJECTED;
}

namespace FailPoints
{
    extern const char nats_fail_resubscribe_within_query[];
}

static std::pair<Block, Block> getHeaders(const StorageSnapshotPtr & storage_snapshot)
{
    auto non_virtual_header = storage_snapshot->metadata->getSampleBlockNonMaterialized();
    auto virtual_header = storage_snapshot->metadata->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader);

    return {non_virtual_header, virtual_header};
}

static Block getSampleBlock(const Block & non_virtual_header, const Block & virtual_header)
{
    auto header = non_virtual_header;
    /// A physical column overrides the virtual column with the same name.
    for (const auto & column : virtual_header)
        header.insertUnique(column);

    return header;
}

NATSSource::NATSSource(
    StorageNATS & storage_,
    const StorageSnapshotPtr & storage_snapshot_,
    ContextPtr context_,
    const Names & columns,
    size_t max_block_size_,
    StreamingHandleErrorMode handle_error_mode_,
    std::optional<UInt64> cancel_epoch_)
    : NATSSource(storage_, storage_snapshot_, getHeaders(storage_snapshot_), context_, columns, max_block_size_, handle_error_mode_, cancel_epoch_)
{
}

NATSSource::NATSSource(
    StorageNATS & storage_,
    const StorageSnapshotPtr & storage_snapshot_,
    std::pair<Block, Block> headers,
    ContextPtr context_,
    const Names & columns,
    size_t max_block_size_,
    StreamingHandleErrorMode handle_error_mode_,
    std::optional<UInt64> cancel_epoch_)
    : ISource(std::make_shared<const Block>(getSampleBlock(headers.first, headers.second)))
    , storage(storage_)
    , storage_snapshot(storage_snapshot_)
    , context(context_)
    , log(getLogger("NATSSource (" + storage_.getStorageID().getFullTableName() + ")"))
    , column_names(columns)
    , max_block_size(max_block_size_)
    , handle_error_mode(handle_error_mode_)
    , non_virtual_header(std::move(headers.first))
    , virtual_header(std::move(headers.second))
    , cancel_epoch(cancel_epoch_.value_or(storage_.currentCancelEpoch()))
{
}


NATSSource::~NATSSource()
{
    if (!consumer)
        return;

    std::unique_lock consumer_lock = consumer->lockForUse();

    /// What a direct `SELECT` committed is acknowledged by `generate` already, so whatever it still
    /// holds goes back to the broker while the subscription is alive; otherwise the broker hides it
    /// until the ACK deadline.
    if (unsubscribe_on_destroy)
    {
        /// The subscription of a direct `SELECT` ends with it, together with its local queue.
        consumer->finishAndReturnUnprocessed(INATSConsumer::SkippedMessages::ReturnToBroker);
        consumer->unsubscribe();
        consumer->discardUnreadCoreMessages();
    }
    else if (!background_streaming)
    {
        /// A direct `SELECT` that got a consumer still subscribed by the streaming task leaves it
        /// subscribed, and its local queue to whoever takes the consumer next. The table has no views,
        /// so the subscription is replaced when the streaming starts again.
        consumer->returnConsumed();
        consumer->markSubscriptionStale();
    }
    else
    {
        /// A streaming cycle keeps the subscription and the local queue for the next cycle. Its
        /// insert failed if it did not acknowledge, and the messages are redelivered.
        consumer->dropConsumed();
    }

    /// Released before the consumer is given back, which takes the lock of the pool.
    consumer_lock.unlock();
    storage.pushConsumer(consumer);
}

void NATSSource::waitBeforeReconnect()
{
    /// In short slices, to notice that the query is cancelled or the table is stopped.
    Stopwatch watch;
    const auto reconnect_wait = static_cast<UInt64>(std::max(consumer->getReconnectWait(), 0));
    while (watch.elapsedMilliseconds() < reconnect_wait && checkTimeLimit() && !isCancelled()
           && !storage.isConsumeCancelRequested(cancel_epoch) && !consumer->isConsumerStopped())
        sleepForMilliseconds(std::min<UInt64>(100, reconnect_wait - watch.elapsedMilliseconds()));
}

bool NATSSource::checkTimeLimit() const
{
    if (max_execution_time != 0)
    {
        auto elapsed_ns = total_stopwatch.elapsed();

        /// Compare in whole microseconds: converting the timeout to nanoseconds overflows for huge values.
        if (elapsed_ns / 1000 > static_cast<UInt64>(max_execution_time.totalMicroseconds()))
            return false;
    }

    return true;
}

Chunk NATSSource::generate()
{
    if (!consumer)
    {
        auto timeout = std::chrono::milliseconds(context->getSettingsRef()[Setting::rabbitmq_max_wait_ms].totalMilliseconds());
        consumer = storage.popConsumer(timeout);
        if (!consumer)
            return {};
    }

    /// Between the calls (e.g. while the rest of the pipeline processes the block), the storage keeps the connection alive.
    auto consumer_lock = consumer->lockForUse();
    auto chunk = generateImpl(consumer_lock);

    if (!chunk && commit_on_select && !consumption_aborted && consumer)
        consumer->ackConsumed();

    return chunk;
}

Chunk NATSSource::generateImpl(std::unique_lock<std::mutex> & consumer_lock)
{
    if (is_finished)
        return {};

    if (!consumer->isSubscribed() && !unsubscribe_on_destroy)
    {
        consumer->subscribe();
        unsubscribe_on_destroy = true;
    }

    is_finished = true;

    /// Give this consumer its flush-time budget starting from when consumption actually begins,
    /// rather than letting the budget expire while waiting for a pipeline CPU slot under constrained concurrency.
    total_stopwatch.restart();

    MutableColumns virtual_columns = virtual_header.cloneEmptyColumns();
    EmptyReadBuffer empty_buf;
    auto parser_shared_resources = FormatParserSharedResources::singleThreaded(context->getSettingsRef());
    auto create_format = [&]
    {
        return FormatFactory::instance().getInput(
            storage.getFormatName(),
            empty_buf,
            non_virtual_header,
            context,
            max_block_size,
            parsing_format_settings,
            parser_shared_resources);
    };
    std::optional<String> exception_message;
    size_t total_rows = 0;
    bool read_message_again = false;
    auto on_error = [&](const MutableColumns & result_columns, const ColumnCheckpoints & checkpoints, Exception & e)
    {
        /// A memory limit is a state of the server, not of this message: the message is read again by the next block.
        if (handle_error_mode != StreamingHandleErrorMode::DEFAULT && total_rows != 0 && isMemoryAllocationError(e))
        {
            for (size_t i = 0; i < result_columns.size(); ++i)
                result_columns[i]->rollback(*checkpoints[i]);
            read_message_again = true;
            return 0;
        }

        if (handle_error_mode == StreamingHandleErrorMode::STREAM)
        {
            exception_message = e.message();
            for (size_t i = 0; i < result_columns.size(); ++i)
            {
                // We could already push some rows to result_columns before exception, we need to fix it.
                result_columns[i]->rollback(*checkpoints[i]);

                // All data columns will get default value in case of error.
                non_virtual_header.getByPosition(i).type->insertDefaultInto(*result_columns[i]);
            }

            return 1;
        }

        throw std::move(e);
    };

    StreamingFormatExecutor executor(non_virtual_header, std::move(create_format), on_error);

    const Field table_name = storage.getStorageID().getTableName();

    while (true)
    {
        if (isCancelled() || storage.isConsumeCancelRequested(cancel_epoch))
        {
            consumption_aborted = true;
            return {};
        }

        /// A direct read holds its consumer until it ends, so a subscription that stopped consuming
        /// is recovered here rather than by `StorageNATS::maintainIdleConsumers`. Only a
        /// consumer that holds no message which may still owe rows is recovered, because the
        /// recovery returns everything it holds to the broker. A skipped message owes nothing:
        /// a streaming cycle acknowledges it, as its skip is final, while a direct `SELECT` has not
        /// reached its commit point in `generate` yet and returns it.
        /// `unsubscribe_on_destroy` is kept: a streaming consumer stays subscribed for the next cycle.
        if (total_rows == 0 && !consumer->hasConsumedMessages() && consumer->queueEmpty() && consumer->needsResubscribe())
        {
            LOG_INFO(log, "A subscription stopped consuming from the NATS server, resubscribing within a running query");
            consumer->finishAndReturnUnprocessed(
                background_streaming ? INATSConsumer::SkippedMessages::Acknowledge
                                     : INATSConsumer::SkippedMessages::ReturnToBroker);
            consumer->unsubscribe();
            resubscribe_pending = true;
        }

        if (resubscribe_pending)
        {
            try
            {
                fiu_do_on(FailPoints::nats_fail_resubscribe_within_query,
                {
                    throw Exception(ErrorCodes::FAULT_INJECTED, "Injected failure of resubscribing within a running query");
                });
                consumer->subscribe();
                resubscribe_pending = false;
            }
            catch (...)
            {
                /// A consumer the streaming task subscribed no longer reports that it needs to be
                /// recovered once it is unsubscribed, so `subscribeConsumers` has to subscribe it.
                if (!unsubscribe_on_destroy)
                    storage.markConsumersNotReady();

                if (background_streaming)
                {
                    /// Let the other sources of the cycle insert what they have.
                    tryLogCurrentException(log, "Cannot resubscribe a NATS consumer");
                    return {};
                }

                /// The server is restarting: a direct `SELECT` waits for it within its time limit, as with the previous
                /// client, which reconnected in the background. Other errors (e.g. a missing stream) are final.
                if (getCurrentExceptionCode() != ErrorCodes::CANNOT_CONNECT_NATS || !checkTimeLimit())
                    throw;
                LOG_INFO(log, "Cannot connect to NATS, retrying: {}", getCurrentExceptionMessage(false));
                waitBeforeReconnect();
                continue;
            }
        }

        if (consumer->isConsumerStopped() || !checkTimeLimit())
            break;

        exception_message.reset();
        size_t new_rows = 0;

        ReadBufferPtr buf;
        if (wait_for_flush_interval)
            buf = consumer->consume(std::max<UInt64>(100, context->getSettingsRef()[Setting::interactive_delay] / 1000));
        else
            buf = consumer->consume();

        if (buf)
        {
            /// Parsing can take long (e.g. a slow schema registry, a large message), and it uses only the message that
            /// `consume` returned, which the storage does not touch: meanwhile it keeps the connection alive.
            consumer_lock.unlock();
            try
            {
                new_rows = executor.execute(*buf);
            }
            catch (...)
            {
                consumer_lock.lock();
                throw;
            }
            consumer_lock.lock();

            if (read_message_again)
            {
                consumer->putBackLastConsumed();
                LOG_DEBUG(log, "Memory limit exceeded while reading a message after {} rows, the block ends before it", total_rows);
                break;
            }

            /// Passed over by `nats_skip_broken_messages`.
            if (new_rows == 0)
                consumer->markLastConsumedSkipped();
        }
        else if (!wait_for_flush_interval)
            break;

        if (new_rows)
        {
            auto subject = consumer->getSubject();
            virtual_columns[0]->insertMany(subject, new_rows);
            virtual_columns[1]->insertMany(table_name, new_rows);
            if (handle_error_mode == StreamingHandleErrorMode::STREAM)
            {
                if (exception_message)
                {
                    const auto & current_message = consumer->getCurrentMessage();
                    virtual_columns[2]->insertData(current_message);
                    virtual_columns[3]->insertData(*exception_message);
                }
                else
                {
                    /// A good message can hold many rows, so these two columns need one
                    /// NULL per row, same as `_subject` and `_table` above.
                    virtual_columns[2]->insertManyDefaults(new_rows);
                    virtual_columns[3]->insertManyDefaults(new_rows);
                }
            }

            total_rows = total_rows + new_rows;
        }

        if (total_rows >= max_block_size)
            break;
    }

    if (isCancelled() || storage.isConsumeCancelRequested(cancel_epoch))
    {
        consumption_aborted = true;
        return {};
    }

    if (total_rows == 0)
        return {};

    auto result_columns = executor.getResultColumns();
    for (size_t i = 0; i < virtual_columns.size(); ++i)
        if (!non_virtual_header.has(virtual_header.getByPosition(i).name))
            result_columns.push_back(std::move(virtual_columns[i]));

    return Chunk(std::move(result_columns), total_rows);
}

}
