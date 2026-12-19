#include <Storages/Kafka/KafkaSource.h>

#include <Columns/IColumn.h>
#include <Core/Settings.h>
#include <Formats/FormatFactory.h>
#include <Formats/FormatParserSharedResources.h>
#include <IO/EmptyReadBuffer.h>
#include <Interpreters/Context.h>
#include <Interpreters/DeadLetterQueue.h>
#include <Interpreters/ExpressionActions.h>
#include <Processors/Executors/StreamingFormatExecutor.h>
#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/KafkaConsumer.h>
#include <Storages/Kafka/StorageKafkaUtils.h>
#include <Common/logger_useful.h>
#include <Common/saturatedDuration.h>

#include <Common/ProfileEvents.h>

namespace ProfileEvents
{
extern const Event KafkaMessagesRead;
extern const Event KafkaMessagesFailed;
extern const Event KafkaRowsRead;
extern const Event KafkaRowsRejected;
}

namespace DB
{
namespace Setting
{
extern const SettingsMilliseconds kafka_max_wait_ms;
}

namespace ErrorCodes
{
extern const int LOGICAL_ERROR;
}

// with default poll timeout (500ms) it will give about 5 sec delay for doing 10 retries
// when selecting from empty topic
const auto MAX_FAILED_POLL_ATTEMPTS = 10;

KafkaSource::KafkaSource(
    StorageKafka & storage_,
    const StorageSnapshotPtr & storage_snapshot_,
    const ContextPtr & context_,
    const Names & columns,
    LoggerPtr log_,
    size_t max_block_size_,
    bool commit_in_suffix_,
    std::optional<UInt64> cancel_epoch_,
    std::optional<FormatSettings> format_settings_,
    std::optional<std::vector<StoragePtr>> streaming_views_)
    : ISource(std::make_shared<const Block>(storage_snapshot_->getSampleBlockForColumns(columns)))
    , storage(storage_)
    , storage_snapshot(storage_snapshot_)
    , context(context_)
    , column_names(columns)
    , log(log_)
    , max_block_size(max_block_size_)
    , commit_in_suffix(commit_in_suffix_)
    , non_virtual_header(storage_snapshot->metadata->getSampleBlockNonMaterialized())
    , virtual_header(storage_snapshot->metadata->virtuals.getSampleBlock(VirtualsKind::All, VirtualsMaterializationPlace::Reader))
    , handle_error_mode(storage.getStreamingHandleErrorMode())
    , cancel_epoch(cancel_epoch_.value_or(storage_.currentCancelEpoch()))
    , format_settings(std::move(format_settings_))
    , streaming_views(std::move(streaming_views_))
{
}

KafkaSource::~KafkaSource()
{
    if (!consumer)
        return;

    if (broken)
        consumer->markDirty();

    storage.pushConsumer(consumer);
}

bool KafkaSource::checkTimeLimit() const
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

Chunk KafkaSource::generateImpl()
{
    if (is_finished)
        return {};

    is_finished = true;
    // now it's one-time usage InputStream
    // one block of the needed size (or with desired flush timeout) is formed in one internal iteration
    // otherwise external iteration will reuse that and logic will became even more fuzzy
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
            format_settings,
            parser_shared_resources);
    };

    std::optional<std::string> exception_message;
    size_t total_rows = 0;
    size_t failed_poll_attempts = 0;
    bool is_dead_letter = false;

    auto on_error = [&](const MutableColumns & result_columns, const ColumnCheckpoints & checkpoints, Exception & e)
    {
        ProfileEvents::increment(ProfileEvents::KafkaMessagesFailed);

        switch (handle_error_mode)
        {
            case StreamingHandleErrorMode::STREAM:
            {
                exception_message = e.message();
                for (size_t i = 0; i < result_columns.size(); ++i)
                {
                    // We could already push some rows to result_columns before exception, we need to fix it.
                    result_columns[i]->rollback(*checkpoints[i]);

                    // all data columns will get default value in case of error
                    non_virtual_header.getByPosition(i).type->insertDefaultInto(*result_columns[i]);
                }
                return 1;
            }
            case StreamingHandleErrorMode::DEAD_LETTER_QUEUE:
            {
                exception_message = e.message();
                for (size_t i = 0; i < result_columns.size(); ++i)
                {
                    // We could already push some rows to result_columns before exception, we need to fix it.
                    result_columns[i]->rollback(*checkpoints[i]);
                }

                is_dead_letter = true;
                return 0;
            }
            case StreamingHandleErrorMode::DEFAULT:
            {
                e.addMessage(
                    "while parsing Kafka message (topic: {}, partition: {}, offset: {})",
                    consumer->currentTopic(),
                    consumer->currentPartition(),
                    consumer->currentOffset());
                consumer->setExceptionInfo(e.message(), /* with_stacktrace = */ true);
                throw std::move(e);
            }
        }
    };

    StreamingFormatExecutor executor(non_virtual_header, std::move(create_format), std::move(on_error));

    /// Taken after the format is created: a format that cannot be created must not make the consumer rejoin its group.
    if (!consumer)
    {
        auto timeout = saturatedMilliseconds(context->getSettingsRef()[Setting::kafka_max_wait_ms].totalMilliseconds());
        consumer = storage.popConsumer(timeout);

        if (!consumer)
            return {};

        /// The flag of the cancellation of the query ends the polls of the consumer at once: a poll waits
        /// for the brokers, for as long as the timeouts of the client when they do not answer, and
        /// `KILL QUERY` waits for this thread.
        consumer->subscribe(getCancellationFlag());

        broken = true;
    }

    const auto storage_id = storage.getStorageID();
    const Field table_name = storage_id.getTableName();

    bool cancelled = false;
    bool consumed_any = false;
    /// With another `auto.offset.reset`, a rewind restarts a partition without a valid committed offset at its end.
    const bool check_views = streaming_views.has_value() && consumer->offsetResetReadsFromBeginning();

    /// `KILL QUERY` or the client cancels the query through `isCancelled`, `SYSTEM STOP/CANCEL STREAMING`
    /// through the epoch.
    auto is_cancelled = [&] { return isCancelled() || storage.isConsumeCancelRequested(cancel_epoch); };

    while (true)
    {
        if (is_cancelled())
        {
            cancelled = true;
            break;
        }

        size_t new_rows = 0;
        exception_message.reset();
        is_dead_letter = false;

        /// The first message may come from the batch `subscribe()` polled; later, `consume()` polls when the batch is used up.
        const bool new_batch = !consumed_any || !consumer->hasMorePolledMessages();
        if (auto buf = consumer->consume(getCancellationFlag()))
        {
            /// The cancel may have arrived while consume() was blocked polling; check again so the
            /// just-polled message is dropped with the rest of the block rather than committed.
            if (is_cancelled())
            {
                cancelled = true;
                break;
            }
            consumed_any = true;
            if (new_batch && check_views
                && StorageKafkaUtils::viewsChanged(storage_id, context->getGlobalContext(), *streaming_views))
            {
                ended_on_views_change = true;
                break;
            }
            ProfileEvents::increment(ProfileEvents::KafkaMessagesRead);
            new_rows = executor.execute(*buf);
        }

        if (new_rows || is_dead_letter)
        {
            // In read_kafka_message(), KafkaConsumer::nextImpl()
            // will be called, that may make something unusable, i.e. clean
            // KafkaConsumer::messages, which is accessed from
            // KafkaConsumer::currentTopic() (and other helpers).
            if (consumer->isStalled())
                throw Exception(ErrorCodes::LOGICAL_ERROR, "Polled messages became unusable");

            ProfileEvents::increment(ProfileEvents::KafkaRowsRead, new_rows);

            consumer->storeLastReadMessageOffset();

            auto topic = consumer->currentTopic();
            const auto key = consumer->currentKey();
            auto offset = consumer->currentOffset();
            auto partition = consumer->currentPartition();
            const auto timestamp_ms = consumer->currentTimestampMs();
            const auto & header_list = consumer->currentHeaderList();

            Array headers_names;
            Array headers_values;

            if (!header_list.empty())
            {
                headers_names.reserve(header_list.size());
                headers_values.reserve(header_list.size());
                for (const auto & header : header_list)
                {
                    headers_names.emplace_back(std::string_view(header.key));
                    headers_values.emplace_back(header.value ? std::string_view(*header.value) : std::string_view());
                }
            }

            for (size_t i = 0; i < new_rows; ++i)
            {
                virtual_columns[0]->insert(topic);
                virtual_columns[1]->insertData(key.data(), key.size());
                virtual_columns[2]->insert(offset);
                virtual_columns[3]->insert(partition);
                if (timestamp_ms)
                {
                    virtual_columns[4]->insert(*timestamp_ms / 1000);
                    virtual_columns[5]->insert(DecimalField<Decimal64>(*timestamp_ms, 3));
                }
                else
                {
                    virtual_columns[4]->insertDefault();
                    virtual_columns[5]->insertDefault();
                }
                virtual_columns[6]->insert(headers_names);
                virtual_columns[7]->insert(headers_values);
                virtual_columns[8]->insert(table_name);
                if (handle_error_mode == StreamingHandleErrorMode::STREAM)
                {
                    if (exception_message)
                    {
                        const auto payload = consumer->currentPayload();
                        virtual_columns[9]->insertData(payload.data(), payload.size());
                        virtual_columns[10]->insertData(exception_message->data(), exception_message->size());
                    }
                    else
                    {
                        virtual_columns[9]->insertDefault();
                        virtual_columns[10]->insertDefault();
                    }
                }
            }
            if (is_dead_letter)
            {
                chassert(exception_message);
                const auto time_now = std::chrono::system_clock::now();

                auto dead_letter_queue = context->getDeadLetterQueue();
                if (!dead_letter_queue)
                    LOG_WARNING(log, "Table system.dead_letter_queue is not configured, skipping message");
                else
                    dead_letter_queue->add([&](DeadLetterQueueElement & element) { element = DeadLetterQueueElement{
                            .table_engine = DeadLetterQueueElement::StreamType::Kafka,
                            .event_time = timeInSeconds(time_now),
                            .event_time_microseconds = timeInMicroseconds(time_now),
                            .database = storage_id.database_name,
                            .table = storage_id.table_name,
                            .raw_message = String(consumer->currentPayload()),
                            .error = exception_message.value(),
                            .details = DeadLetterQueueElement::KafkaDetails{
                                .topic_name = consumer->currentTopic(),
                                .partition = consumer->currentPartition(),
                                .offset = consumer->currentOffset(),
                                .key = String(consumer->currentKey())}}; });
            }

            total_rows = total_rows + new_rows;
        }
        else if (consumer->polledDataUnusable())
        {
            break;
        }
        else if (consumer->isStalled())
        {
            failed_poll_attempts += consumer->lastPollAttempts();
        }
        else
        {
            // We came here in case of tombstone (or sometimes zero-length) messages, and it is not something abnormal
            // TODO: it seems like in case of StreamingHandleErrorMode::STREAM or DEAD_LETTER_QUEUE
            //  we may need to process those differently
            //  currently we just skip them with note in logs.
            consumer->storeLastReadMessageOffset();
            LOG_DEBUG(
                log,
                "Parsing of message (topic: {}, partition: {}, offset: {}) return no rows.",
                consumer->currentTopic(),
                consumer->currentPartition(),
                consumer->currentOffset());
        }

        if (!consumer->hasMorePolledMessages()
            && (total_rows >= max_block_size || !checkTimeLimit() || failed_poll_attempts >= MAX_FAILED_POLL_ATTEMPTS))
        {
            break;
        }
    }

    if (cancelled || ended_on_views_change || is_cancelled())
    {
        if (ended_on_views_change)
            LOG_TRACE(log, "Dependent views changed since the streaming cycle started, rewinding the block");
        try
        {
            consumer->rewindToLastCommitted();
        }
        catch (const Kafka::Exception & e)
        {
            LOG_WARNING(log, "Failed to rewind to last committed offset on abort: {}", e.message());
            consumer->cleanBlockStartOffsets();
            consumer->markDirty();
        }
        return {};
    }

    if (total_rows == 0)
    {
        return {};
    }
    if (consumer->polledDataUnusable())
    {
        // the rows were counted already before by KafkaRowsRead,
        // so let's count the rows we ignore separately
        // (they will be retried after the rebalance)
        ProfileEvents::increment(ProfileEvents::KafkaRowsRejected, total_rows);
        return {};
    }

    /// MATERIALIZED columns can be added here, but I think
    // they are not needed here:
    // and it's misleading to use them here,
    // as columns 'materialized' that way stays 'ephemeral'
    // i.e. will not be stored anywhere
    // If needed any extra columns can be added using DEFAULT they can be added at MV level if needed.

    auto result_block = non_virtual_header.cloneWithColumns(executor.getResultColumns());
    auto virtual_block = virtual_header.cloneWithColumns(std::move(virtual_columns));

    for (const auto & column : virtual_block.getColumnsWithTypeAndName())
        result_block.insert(column);

    auto converting_dag = ActionsDAG::makeConvertingActions(
        result_block.cloneEmpty().getColumnsWithTypeAndName(),
        getPort().getHeader().getColumnsWithTypeAndName(),
        ActionsDAG::MatchColumnsMode::Name,
        context);

    auto converting_actions = std::make_shared<ExpressionActions>(std::move(converting_dag));
    converting_actions->execute(result_block);

    return Chunk(result_block.getColumns(), result_block.rows());
}

Chunk KafkaSource::generate()
{
    auto chunk = generateImpl();
    if (!chunk && commit_in_suffix)
        commit();

    return chunk;
}

void KafkaSource::commit()
{
    if (!consumer)
        return;

    consumer->commit();
    consumer->cleanBlockStartOffsets();

    broken = false;
}

}
