#include <Storages/Pulsar/PulsarSource.h>

#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatParserSharedResources.h>
#include <Formats/ParseError.h>
#include <IO/EmptyReadBuffer.h>
#include <Interpreters/Context.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Executors/StreamingFormatExecutor.h>
#include <Storages/StorageSnapshot.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>


namespace DB
{

namespace Setting
{
    extern const SettingsMilliseconds pulsar_max_wait_ms;
}

namespace ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int LOGICAL_ERROR;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int STD_EXCEPTION;
    extern const int TIMEOUT_EXCEEDED;
}

namespace
{

/// How often a source of a streaming cycle checks whether the views of the cycle have changed.
constexpr UInt64 VIEWS_CHECK_INTERVAL_MS = 100;

/// Whether the exception thrown while parsing a message was caused by the state of the server or of the query
/// (a memory limit, a failed allocation, a timeout, a cancellation, an internal error) rather than by the message.
/// Such a failure says nothing about the message, so the message must be neither skipped nor turned into an
/// error row: it has to stay unacknowledged and be redelivered. The list is narrow on purpose: every other
/// exception is attributed to the message, otherwise a message that a format rejects with an error code
/// outside of `isParseError` would be redelivered forever with `pulsar_handle_error_mode = 'stream'`.
bool isNotCausedByMessage(const Exception & e)
{
    const int code = e.code();
    if (code == ErrorCodes::MEMORY_LIMIT_EXCEEDED
        || code == ErrorCodes::CANNOT_ALLOCATE_MEMORY
        || code == ErrorCodes::TIMEOUT_EXCEEDED
        || code == ErrorCodes::QUERY_WAS_CANCELLED
        || code == ErrorCodes::LOGICAL_ERROR)
        return true;

    /// `StreamingFormatExecutor` wraps a `std::exception` with its type name in front of the message.
    return code == ErrorCodes::STD_EXCEPTION && e.message().starts_with("std::bad_alloc");
}

}

PulsarSource::PulsarSource(
    StoragePulsar & storage_,
    const StorageSnapshotPtr & storage_snapshot_,
    const ContextPtr & context_,
    const Names & columns_,
    size_t max_block_size_,
    LoggerPtr log_,
    UInt64 max_execution_time_,
    bool commit_in_suffix_,
    std::optional<UInt64> cancel_epoch_,
    bool direct_reader_,
    std::function<bool()> views_changed_)
    : ISource(std::make_shared<const Block>(storage_snapshot_->getSampleBlockForColumns(columns_)))
    , storage(storage_)
    , storage_snapshot(storage_snapshot_)
    , context(context_)
    , column_names(columns_)
    , max_block_size(max_block_size_)
    , log(log_)
    , max_execution_time(max_execution_time_)
    , handle_error_mode(storage.getStreamingHandleErrorMode())
    , skip_broken_messages(handle_error_mode == StreamingHandleErrorMode::DEFAULT ? storage.getSkipBrokenMessages() : 0)
    , commit_in_suffix(commit_in_suffix_)
    , direct_reader(direct_reader_)
    , cancel_epoch(cancel_epoch_.value_or(storage_.currentCancelEpoch()))
    , views_changed(std::move(views_changed_))
    , non_virtual_header(storage_snapshot->metadata->getSampleBlockNonMaterialized())
    , virtual_header(storage_snapshot->metadata->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader))
{
}

PulsarSource::~PulsarSource()
{
    if (consumer)
    {
        /// If some consumed messages were not acknowledged, they must not stay attached to the
        /// pooled consumer, where a later query could acknowledge messages it never returned.
        /// After a direct SELECT with `pulsar_commit_on_select = 0` read to its end, release them:
        /// the consumer is closed and the broker hands them out again immediately, so a repeated
        /// SELECT sees them. If the read was aborted (an early stop because of LIMIT or an
        /// exception), request redelivery of the whole batch, including the messages prefetched by
        /// the client. After a successful `commit` there is nothing uncommitted, and the leftover
        /// prefetched tail stays buffered for the next reader.
        if (consumer->hasUncommitted())
        {
            if (reached_end)
                consumer->release();
            else
                consumer->rollback();
        }
        /// A rolled back or released consumer, or one that hit a terminal receive error, is closed
        /// and recreated by the storage instead of being returned to the pool.
        storage.returnConsumer(consumer);
    }

    if (direct_reader)
        storage.active_direct_readers.fetch_sub(1);
}

Chunk PulsarSource::generate()
{
    auto chunk = generateImpl();
    if (!chunk)
    {
        reached_end = true;
        if (commit_in_suffix)
            commit();
    }

    return chunk;
}

void PulsarSource::commit()
{
    if (consumer)
        consumer->commit();
}

void PulsarSource::rollback()
{
    if (consumer)
        consumer->rollback();
}

Chunk PulsarSource::generateImpl()
{
    if (!consumer)
    {
        auto timeout = std::chrono::milliseconds(context->getSettingsRef()[Setting::pulsar_max_wait_ms].totalMilliseconds());
        consumer = storage.popConsumer(timeout, [this] { return isCancelled() || storage.isConsumeCancelRequested(cancel_epoch); });
    }

    if (is_finished || !consumer)
        return {};

    Stopwatch stopwatch;

    is_finished = true;
    MutableColumns virtual_columns = virtual_header.cloneEmptyColumns();

    auto put_error_to_stream = handle_error_mode == StreamingHandleErrorMode::STREAM;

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
            std::nullopt,
            parser_shared_resources);
    };

    std::optional<std::string> exception_message;
    size_t total_rows = 0;
    /// The budget of `pulsar_skip_broken_messages` covers the whole block, not a single message:
    /// the parser and its own error counters are reset after every message.
    size_t skipped_broken_messages = 0;

    auto on_error = [&](const MutableColumns & result_columns, const ColumnCheckpoints & checkpoints, Exception & e) -> size_t
    {
        /// Resource and internal failures (such as `MEMORY_LIMIT_EXCEEDED`) are not caused by the message.
        /// Neither recovery below applies to them: skipping the message, or replacing it with an error row
        /// of default values, would acknowledge and lose a valid message. Fail the read instead, so that
        /// the message is redelivered.
        if (isNotCausedByMessage(e))
            throw std::move(e);

        /// Only genuine input errors may be skipped.
        if (isParseError(e.code()) && skipped_broken_messages < skip_broken_messages)
        {
            ++skipped_broken_messages;
            /// Drop the rows of the broken message that were parsed before the error.
            for (size_t i = 0; i < result_columns.size(); ++i)
                result_columns[i]->rollback(*checkpoints[i]);
            LOG_DEBUG(log, "Skipped a broken message ({} of {} allowed per block): {}", skipped_broken_messages, skip_broken_messages, e.message());
            return 0;
        }

        if (put_error_to_stream)
        {
            exception_message = e.message();
            for (size_t i = 0; i < result_columns.size(); ++i)
            {
                // We could already push some rows to result_columns
                // before exception, we need to fix it.
                result_columns[i]->rollback(*checkpoints[i]);

                /// All data columns get the default value of their type in case of an error. It is not always
                /// the zero value of the column: an `Enum` may have no element with the value 0.
                non_virtual_header.getByPosition(i).type->insertDefaultInto(*result_columns[i]);
            }

            return 1;
        }
        else
        {
            throw std::move(e);
        }
    };

    StreamingFormatExecutor executor(non_virtual_header, std::move(create_format), std::move(on_error));

    /// An exit condition for reading from an empty topic: without it, a direct SELECT
    /// (which has no time limit) would poll forever. Mirrors Kafka's failed-poll counter.
    static constexpr size_t MAX_FAILED_POLL_ATTEMPTS = 10;
    size_t failed_poll_attempts = 0;

    bool cancelled = false;

    /// `KILL QUERY` or the client cancels the query through `isCancelled`, `SYSTEM STOP/CANCEL STREAMING`
    /// through the epoch.
    auto is_cancelled = [&] { return isCancelled() || storage.isConsumeCancelRequested(cancel_epoch); };

    auto is_time_limit_exceeded = [&] { return max_execution_time != 0 && stopwatch.elapsedMilliseconds() > max_execution_time; };

    /// Whether the views of the streaming cycle have changed: then the block is returned as it is, so that the
    /// cycle ends. The views are looked up in the catalog, so they are compared several times a second
    /// rather than for every message.
    bool flush_for_changed_views = false;
    UInt64 last_views_check_ms = 0;
    auto have_views_changed = [&]
    {
        if (views_changed && !flush_for_changed_views)
        {
            const UInt64 now_ms = stopwatch.elapsedMilliseconds();
            if (now_ms - last_views_check_ms >= VIEWS_CHECK_INTERVAL_MS)
            {
                last_views_check_ms = now_ms;
                flush_for_changed_views = views_changed();
            }
        }
        return flush_for_changed_views;
    };

    /// Checked while a poll is waiting for messages, so that a poll of an idle topic, which lasts for up to
    /// `pulsar_poll_timeout_ms`, delays neither a cancellation, nor the flush of the block, nor `DROP` or
    /// `DETACH` of a view that the streaming cycle inserts into (the view is in use until the cycle ends).
    auto should_stop_polling = [&] { return is_cancelled() || is_time_limit_exceeded() || have_views_changed(); };

    while (true)
    {
        /// Without the check of `isCancelled`, a direct SELECT reading messages that parse to zero rows
        /// would never reach its row limit or the failed-poll limit and would ignore the cancellation.
        if (is_cancelled())
        {
            cancelled = true;
            break;
        }

        size_t new_rows = 0;
        exception_message.reset();
        /// `consume` returns nothing also when it has only passed messages without a payload, so whether it
        /// has read anything is told by the number of the messages it has passed.
        const size_t consumed_before = consumer->numUncommitted();
        if (auto buf = consumer->consume(should_stop_polling))
        {
            /// The cancel may have arrived while `consume` was blocked polling; check again so the
            /// just-polled message is dropped with the rest of the block rather than acknowledged.
            if (is_cancelled())
            {
                cancelled = true;
                break;
            }
            new_rows = executor.execute(*buf);
        }
        else if (consumer->numUncommitted() == consumed_before)
            ++failed_poll_attempts;

        if (new_rows)
        {
            auto topic = consumer->currentTopic();
            auto ordering_key = consumer->currentOrderingKey();
            auto partition_key = consumer->currentPartitionKey();
            auto has_timestamp = consumer->currentHasTimestamp();
            auto timestamp_raw = consumer->currentTimestamp();

            for (size_t i = 0; i < new_rows; ++i)
            {
                virtual_columns[0]->insert(topic);
                virtual_columns[1]->insert(ordering_key);
                virtual_columns[2]->insert(partition_key);
                if (has_timestamp)
                {
                    auto ts = std::chrono::milliseconds(timestamp_raw);
                    virtual_columns[3]->insert(std::chrono::duration_cast<std::chrono::seconds>(ts).count());
                    virtual_columns[4]->insert(
                        DecimalField<Decimal64>(std::chrono::duration_cast<std::chrono::milliseconds>(ts).count(), 3));
                }
                else
                {
                    virtual_columns[3]->insertDefault();
                    virtual_columns[4]->insertDefault();
                }
                if (put_error_to_stream)
                {
                    if (exception_message)
                    {
                        const auto & payload = consumer->currentPayload();
                        virtual_columns[5]->insertData(payload.data(), payload.size());
                        virtual_columns[6]->insertData(exception_message->data(), exception_message->size());
                    }
                    else
                    {
                        virtual_columns[5]->insertDefault();
                        virtual_columns[6]->insertDefault();
                    }
                }
            }
            total_rows += new_rows;
        }

        /// The client acknowledges a batch of the producer to the broker only when all its messages are
        /// acknowledged. So a block does not end inside a batch: otherwise the batch would stay unacknowledged
        /// after a successful commit, and closing the consumer would redeliver the rows that are already
        /// written. The whole batch is received at once, so reading the rest of it does not wait for the broker.
        /// If nothing was read this time, the rest of the batch is not there (the connection was lost), and
        /// the block ends as usual.
        if (consumer->numUncommitted() > consumed_before && consumer->isInsideBatch())
            continue;

        if (total_rows >= max_block_size || is_time_limit_exceeded() || failed_poll_attempts >= MAX_FAILED_POLL_ATTEMPTS
            || have_views_changed())
            break;
    }

    if (cancelled)
    {
        /// Drop the partial block and request redelivery of its messages, so nothing polled
        /// after the cancel can be acknowledged.
        consumer->rollback();
        return {};
    }

    if (total_rows == 0)
        return {};

    auto result_block = non_virtual_header.cloneWithColumns(executor.getResultColumns());
    auto virtual_block = virtual_header.cloneWithColumns(std::move(virtual_columns));

    /// A physical column may shadow a virtual column with the same name; the physical one takes precedence.
    for (const auto & column : virtual_block.getColumnsWithTypeAndName())
        result_block.insertUnique(column);

    auto converting_dag = ActionsDAG::makeConvertingActions(
        result_block.cloneEmpty().getColumnsWithTypeAndName(),
        getPort().getHeader().getColumnsWithTypeAndName(),
        ActionsDAG::MatchColumnsMode::Name,
        context);

    auto converting_actions = std::make_shared<ExpressionActions>(std::move(converting_dag));
    converting_actions->execute(result_block);

    return Chunk(result_block.getColumns(), result_block.rows());
}
}
