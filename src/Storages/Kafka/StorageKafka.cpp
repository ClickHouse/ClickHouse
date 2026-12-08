#include <Storages/Kafka/StorageKafka.h>
#include <Storages/Kafka/KafkaStreamSource.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/Transforms/ReadToEndTransform.h>

#include <Access/DefinerDependencies.h>
#include <Databases/IDatabase.h>
#include <Formats/FormatFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTIdentifier.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/ASTSQLSecurity.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/QueryPlan/ISourceStep.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromStreamLikeEngine.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Storages/AlterCommands.h>
#include <Storages/Kafka/KafkaConfigLoader.h>
#include <Storages/Kafka/KafkaProducer.h>
#include <Storages/Kafka/KafkaSettings.h>
#include <Storages/Kafka/KafkaSource.h>
#include <Storages/Kafka/StorageKafkaUtils.h>
#include <Storages/MessageQueueSink.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StreamingStorageRegistry.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/Macros.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/Stopwatch.h>
#include <Common/ThreadPool.h>
#include <Common/formatReadable.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>

#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <Common/CurrentMetrics.h>
#include <Common/ProfileEvents.h>

namespace CurrentMetrics
{
    extern const Metric KafkaBackgroundReads;
    extern const Metric KafkaConsumersInUse;
    extern const Metric KafkaWrites;
}

namespace ProfileEvents
{
    extern const Event KafkaDirectReads;
    extern const Event KafkaBackgroundReads;
    extern const Event KafkaWrites;
    extern const Event KafkaMVNotReady;
}


namespace DB
{
namespace Setting
{
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsNonZeroUInt64 max_insert_block_size;
    extern const SettingsUInt64 output_format_avro_rows_in_file;
    extern const SettingsMilliseconds stream_flush_interval_ms;
    extern const SettingsMilliseconds stream_poll_timeout_ms;
    extern const SettingsBool use_concurrency_control;
}

namespace KafkaSetting
{
    extern const KafkaSettingsUInt64 input_format_allow_errors_num;
    extern const KafkaSettingsFloat input_format_allow_errors_ratio;
    extern const KafkaSettingsString kafka_broker_list;
    extern const KafkaSettingsString kafka_client_id;
    extern const KafkaSettingsBool kafka_commit_every_batch;
    extern const KafkaSettingsBool kafka_commit_on_select;
    extern const KafkaSettingsUInt64 kafka_consumers_pool_ttl_ms;
    extern const KafkaSettingsMilliseconds kafka_flush_interval_ms;
    extern const KafkaSettingsMilliseconds kafka_consumer_reschedule_ms;
    extern const KafkaSettingsString kafka_format;
    extern const KafkaSettingsString kafka_group_name;
    extern const KafkaSettingsStreamingHandleErrorMode kafka_handle_error_mode;
    extern const KafkaSettingsUInt64 kafka_max_block_size;
    extern const KafkaSettingsBool kafka_map_virtual_columns_on_write;
    extern const KafkaSettingsUInt64 kafka_max_rows_per_message;
    extern const KafkaSettingsUInt64 kafka_num_consumers;
    extern const KafkaSettingsUInt64 kafka_poll_max_batch_size;
    extern const KafkaSettingsMilliseconds kafka_poll_timeout_ms;
    extern const KafkaSettingsString kafka_schema;
    extern const KafkaSettingsUInt64 kafka_schema_registry_skip_bytes;
    extern const KafkaSettingsBool kafka_thread_per_consumer;
    extern const KafkaSettingsString kafka_topic_list;
}

namespace FailPoints
{
    extern const char storage_kafka_pause_heartbeat_of_first_consumer[];
}

namespace ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int LOGICAL_ERROR;
    extern const int QUERY_NOT_ALLOWED;
    extern const int ABORTED;
}

class ReadFromStorageKafka final : public ReadFromStreamLikeEngine
{
public:
    ReadFromStorageKafka(
        const Names & column_names_,
        StoragePtr storage_,
        const StorageSnapshotPtr & storage_snapshot_,
        SelectQueryInfo & query_info,
        ContextPtr context_)
        : ReadFromStreamLikeEngine{column_names_, storage_snapshot_, query_info.storage_limits, context_}
        , column_names{column_names_}
        , storage{storage_}
        , storage_snapshot{storage_snapshot_}
    {
    }

    [[nodiscard]] String getName() const override { return "ReadFromStorageKafka"; }

private:
    Pipe makePipe() final
    {
        auto & kafka_storage = storage->as<StorageKafka &>();
        if (kafka_storage.shutdown_called)
            throw Exception(ErrorCodes::ABORTED, "Table is detached");

        if (!DatabaseCatalog::instance().getDependentViews(kafka_storage.getStorageID()).empty())
            throw Exception(ErrorCodes::QUERY_NOT_ALLOWED, "Cannot read from StorageKafka with attached materialized views");

        ProfileEvents::increment(ProfileEvents::KafkaDirectReads);

        /// Always use all consumers at once, otherwise SELECT may not read messages from all partitions.
        Pipes pipes;
        pipes.reserve(kafka_storage.num_consumers);
        auto modified_context = Context::createCopy(getContext());
        modified_context->applySettingsChanges(kafka_storage.settings_adjustments);

        // Claim as many consumers as requested, but don't block
        for (size_t i = 0; i < kafka_storage.num_consumers; ++i)
        {
            /// Use block size of 1, otherwise LIMIT won't work properly as it will buffer excess messages in the last block
            /// TODO: probably that leads to awful performance.
            /// FIXME: seems that doesn't help with extra reading and committing unprocessed messages.
            pipes.emplace_back(std::make_shared<KafkaSource>(
                kafka_storage,
                storage_snapshot,
                modified_context,
                column_names,
                kafka_storage.log,
                1,
                (*kafka_storage.kafka_settings)[KafkaSetting::kafka_commit_on_select]));
        }

        LOG_DEBUG(kafka_storage.log, "Starting reading {} streams", pipes.size());
        return Pipe::unitePipes(std::move(pipes));
    }

    const Names column_names;
    StoragePtr storage;
    StorageSnapshotPtr storage_snapshot;
};

StorageKafka::StorageKafka(
    const StorageID & table_id_,
    ContextPtr context_,
    const ColumnsDescription & columns_,
    const String & comment,
    const ASTPtr & sql_security_,
    std::unique_ptr<KafkaSettings> kafka_settings_,
    const String & collection_name_,
    bool schema_from_named_collection_)
    : IStreamingStorage(table_id_)
    , WithContext(context_->getGlobalContext())
    , kafka_settings(std::move(kafka_settings_))
    , macros_info{.table_id = table_id_}
    , topics(StorageKafkaUtils::parseTopics(getContext()->getMacros()->expand((*kafka_settings)[KafkaSetting::kafka_topic_list].value, macros_info)))
    , brokers(StorageKafkaUtils::validateBrokerList(
          getContext()->getMacros()->expand((*kafka_settings)[KafkaSetting::kafka_broker_list].value, macros_info), context_))
    , group(getContext()->getMacros()->expand((*kafka_settings)[KafkaSetting::kafka_group_name].value, macros_info))
    , client_id(
          (*kafka_settings)[KafkaSetting::kafka_client_id].value.empty()
              ? StorageKafkaUtils::getDefaultClientId(table_id_)
              : getContext()->getMacros()->expand((*kafka_settings)[KafkaSetting::kafka_client_id].value, macros_info))
    , format_name(getContext()->getMacros()->expand((*kafka_settings)[KafkaSetting::kafka_format].value))
    , max_rows_per_message((*kafka_settings)[KafkaSetting::kafka_max_rows_per_message].value)
    , schema_name(getContext()->getMacros()->expand((*kafka_settings)[KafkaSetting::kafka_schema].value, macros_info))
    , num_consumers((*kafka_settings)[KafkaSetting::kafka_num_consumers].value)
    , log(getLogger("StorageKafka (" + table_id_.getFullTableName() + ")"))
    , intermediate_commit((*kafka_settings)[KafkaSetting::kafka_commit_every_batch].value)
    , settings_adjustments(StorageKafkaUtils::createSettingsAdjustments(*kafka_settings, schema_name))
    , thread_per_consumer((*kafka_settings)[KafkaSetting::kafka_thread_per_consumer].value)
    , collection_name(collection_name_)
    , schema_from_named_collection(schema_from_named_collection_)
{
    kafka_settings->sanityCheck(getContext());

    if (auto mode = getStreamingHandleErrorMode();
        mode == StreamingHandleErrorMode::STREAM || mode == StreamingHandleErrorMode::DEAD_LETTER_QUEUE)
    {
        (*kafka_settings)[KafkaSetting::input_format_allow_errors_num] = 0;
        (*kafka_settings)[KafkaSetting::input_format_allow_errors_ratio] = 0;
    }

    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(StorageKafkaUtils::createVirtuals((*kafka_settings)[KafkaSetting::kafka_handle_error_mode]));
    if (sql_security_)
        storage_metadata.setSQLSecurity(sql_security_->as<ASTSQLSecurity &>());
    setInMemoryMetadata(storage_metadata);

    auto task_count = thread_per_consumer ? num_consumers : 1;
    for (size_t i = 0; i < task_count; ++i)
    {
        auto task = getContext()->getMessageBrokerSchedulePool()->createTask(getStorageID(), log->name(), [this, i]{ threadFunc(i); });
        task->deactivate();
        tasks.emplace_back(std::make_shared<TaskContext>(std::move(task)));
    }

    /// Not in the pool of the streaming tasks: a streaming task keeps its thread while it collects
    /// a block, for as long as `kafka_flush_interval_ms`, so when all the threads of that pool are
    /// taken by streaming tasks, nothing would send the heartbeats, and the consumers would lose
    /// their membership in the group after the session timeout. A heartbeat is a short request,
    /// but when the group coordinator does not answer it, it waits for as long as the session
    /// timeout: so every consumer has a task of its own, and does not wait behind another one.
    heartbeat_tasks.reserve(num_consumers);
    for (size_t i = 0; i < num_consumers; ++i)
    {
        auto task = getContext()->getSchedulePool()->createTask(getStorageID(), log->name() + " (heartbeats)", [this, i]{ heartbeatFunc(i); });
        task->deactivate();
        heartbeat_tasks.emplace_back(std::move(task));
    }

    consumers.resize(num_consumers);
    for (size_t i = 0; i < num_consumers; ++i)
        consumers[i] = createKafkaConsumer(i);

    if (storage_metadata.sql_security_type == SQLSecurityType::DEFINER)
        DefinerDependencies::instance().addDependency(*storage_metadata.definer, table_id_);

    /// Must be the last statement: a joinable `ThreadFromGlobalPool` aborts if the constructor throws after it.
    cleanup_thread = std::make_unique<ThreadFromGlobalPool>([this]()
    {
        DB::setThreadName(ThreadName::KAFKA_CLEANUP);
        cleanConsumersByTTL();
    });
}

StorageKafka::~StorageKafka()
{
    if (!shutdown_called)
        shutdown(false);
}

void StorageKafka::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr query_context,
    QueryProcessingStage::Enum /* processed_stage */,
    size_t /* max_block_size */,
    size_t /* num_streams */)
{
    if (query_info.isStream())
    {
        readStream(query_plan, column_names, storage_snapshot, query_info, query_context);
        return;
    }

    query_plan.addStep(std::make_unique<ReadFromStorageKafka>(
        column_names, shared_from_this(), storage_snapshot, query_info, std::move(query_context)));
}

void StorageKafka::readStream(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    const SelectQueryInfo & query_info,
    ContextPtr query_context)
{
    if (shutdown_called)
        throw Exception(ErrorCodes::ABORTED, "Table is detached");

    const auto & stream_settings = *query_info.table_expression_modifiers->getStreamSettings();
    if (stream_settings.watermark)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "WATERMARK is not supported for STREAM from a table with engine Kafka");

    auto modified_context = Context::createCopy(query_context);
    modified_context->applySettingsChanges(settings_adjustments);

    auto consumer_configuration = getConsumerConfiguration(0);
    KafkaStreamSource::Params params{
        .client_configuration = std::move(consumer_configuration.client),
        /// A fetch is for one partition, and a broker returns the smaller of the size for a partition
        /// (`fetch.message.max.bytes`) and the size of a fetch (`fetch.max.bytes`).
        .fetch_max_bytes = std::min(consumer_configuration.group.max_partition_fetch_bytes, consumer_configuration.group.fetch_max_bytes),
        .fetch_min_bytes = consumer_configuration.group.fetch_min_bytes,
        .fetch_max_wait = consumer_configuration.group.fetch_max_wait,
        .topics = topics,
        .format_name = format_name,
        .handle_error_mode = getStreamingHandleErrorMode(),
        .schema_registry_skip_bytes = getSchemaRegistrySkipBytes(),
        .poll_max_batch_size = getPollMaxBatchSize(),
        .poll_timeout_ms = getPollTimeoutMillisecond(),
        .max_block_size = getMaxBlockSize(),
        .storage_id = getStorageID(),
    };

    auto source = std::make_shared<KafkaStreamSource>(
        std::move(params), storage_snapshot, modified_context, column_names, stream_settings, log);
    source->setStorageLimits(query_info.storage_limits);

    Pipe pipe(std::move(source));
    /// An incremental refresh of a materialized view: the source reports the cursor only when it reaches the end.
    if (auto streaming_cursor = modified_context->getStreamingCursor())
        pipe.addSimpleTransform([&](const SharedHeader & header) { return std::make_shared<ReadToEndTransform>(header, streaming_cursor); });

    /// `ReadFromStorageStep` keeps `query_info`, so `hasUnboundedStream` sees the `STREAM` modifier
    /// and the planner builds the plan for an unbounded stream.
    auto step = std::make_unique<ReadFromStorageStep>(std::move(pipe), shared_from_this(), modified_context, query_info);
    step->setStepDescription("Read from Kafka STREAM");
    query_plan.addStep(std::move(step));
}


SinkToStoragePtr StorageKafka::write(const ASTPtr &, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    auto modified_context = Context::createCopy(local_context);
    modified_context->applySettingsChanges(settings_adjustments);

    CurrentMetrics::Increment metric_increment{CurrentMetrics::KafkaWrites};
    ProfileEvents::increment(ProfileEvents::KafkaWrites);

    if (topics.size() > 1)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Can't write to Kafka table with multiple topics");

    auto producer_configuration = getProducerConfiguration();

    const Settings & settings = getContext()->getSettingsRef();
    size_t poll_timeout = settings[Setting::stream_poll_timeout_ms].totalMilliseconds();
    auto header = metadata_snapshot->getSampleBlockNonMaterialized();

    const bool map_virtual_columns_on_write = (*kafka_settings)[KafkaSetting::kafka_map_virtual_columns_on_write];
    auto payload_split = StorageKafkaUtils::splitPayloadColumns(header, map_virtual_columns_on_write);

    auto producer_options = KafkaProducer::makeOptions(producer_configuration, std::chrono::milliseconds(poll_timeout));
    auto producer = std::make_unique<KafkaProducer>(
        std::move(producer_configuration.client), std::move(producer_options), topics[0], shutdown_called, header, map_virtual_columns_on_write);

    LOG_TRACE(log, "Kafka producer created");

    size_t max_rows = max_rows_per_message;
    /// Need for backward compatibility.
    if (format_name == "Avro" && local_context->getSettingsRef()[Setting::output_format_avro_rows_in_file].changed)
        max_rows = local_context->getSettingsRef()[Setting::output_format_avro_rows_in_file].value;
    auto format_header = std::make_shared<const Block>(std::move(payload_split.format_header));
    return std::make_shared<MessageQueueSink>(
        std::make_shared<const Block>(std::move(header)),
        format_header,
        std::move(payload_split.format_column_indices),
        getFormatName(),
        max_rows,
        std::move(producer),
        getName(),
        modified_context);
}


void StorageKafka::startup()
{
    /// Consumers are also created by direct reads from the table, which do not depend on streaming to views.
    for (auto & task : heartbeat_tasks)
        task->activateAndSchedule();

    if (getContext()->getMessageQueueDisableInsertion())
    {
        StreamingStorageRegistry::instance().registerTable(getStorageID());
        LOG_INFO(log, "Streaming to views is disabled");
        return;
    }

    // Start the reader thread
    for (auto & task : tasks)
    {
        task->holder->activateAndSchedule();
    }
    StreamingStorageRegistry::instance().registerTable(getStorageID());
}

void StorageKafka::scheduleStreamingTasksImpl()
{
    for (auto & task : tasks)
        task->holder->schedule();
}


void StorageKafka::shutdown(bool)
{
    // Interrupt streaming, inform consumers to stop
    for (auto & task : tasks)
        task->stream_cancelled = true;

    shutdown_called = true;
    cleanup_cv.notify_one();

    /// A stream can be inside a poll that waits for a broker, for as long as the timeouts of the client
    /// allow (a broker that takes connections and does not answer is waited for much longer than the timeout
    /// of the poll). It ends the poll when it sees the flag, see `KafkaConsumer::doPoll`.
    notifyConsumers();

    {
        LOG_TRACE(log, "Waiting for consumers cleanup thread");
        Stopwatch watch;
        if (cleanup_thread)
        {
            cleanup_thread->join();
            cleanup_thread.reset();
        }
        LOG_TRACE(log, "Consumers cleanup thread finished in {} ms.", watch.elapsedMilliseconds());
    }

    {
        LOG_TRACE(log, "Waiting for streaming jobs");
        Stopwatch watch;
        for (auto & task : tasks)
        {
            LOG_TEST(log, "Waiting for cleanup of a task");
            task->holder->deactivate();
        }
        LOG_TRACE(log, "Streaming jobs finished in {} ms.", watch.elapsedMilliseconds());
    }

    {
        LOG_TRACE(log, "Closing {} consumers", consumers.size());
        Stopwatch watch;
        cleanConsumers();
        LOG_TRACE(log, "Consumers closed in {} ms.", watch.elapsedMilliseconds());
    }

    /// After the consumers: the sessions stay alive while the ones that are still in use are waited for.
    for (auto & task : heartbeat_tasks)
        task->deactivate();

    StreamingStorageRegistry::instance().unregisterTable(getStorageID(), /* if_exists */ true);
}

void StorageKafka::renameInMemory(const StorageID & new_table_id)
{
    const auto prev_storage_id = getStorageID();
    IStorage::renameInMemory(new_table_id);
    StreamingStorageRegistry::instance().renameTable(prev_storage_id, getStorageID(), /* if_exists */ true);
}

void StorageKafka::checkAlterIsPossible(const AlterCommands & commands, ContextPtr /*local_context*/) const
{
    StorageKafkaUtils::checkAlterIsPossible(commands, getName(), schema_from_named_collection, collection_name);
}

void StorageKafka::alter(const AlterCommands & params, ContextPtr local_context, AlterLockHolder &, DDLGuardPtr &)
{
    auto table_id = getStorageID();
    auto metadata_snapshot = getInMemoryMetadataPtr(local_context, false);
    StorageInMemoryMetadata new_metadata = *metadata_snapshot;
    params.apply(new_metadata, local_context);
    DatabaseCatalog::instance().getDatabase(table_id.database_name)->alterTable(local_context, table_id, new_metadata, /*validate_new_create_query=*/true);
    StorageKafkaUtils::updateDefinerDependency(new_metadata, table_id);
    setInMemoryMetadata(new_metadata);
}

void StorageKafka::drop()
{
    auto metadata_snapshot = getInMemoryMetadataPtr(CurrentThread::tryGetQueryContext(), false);
    if (metadata_snapshot->sql_security_type == SQLSecurityType::DEFINER)
        DefinerDependencies::instance().removeDependencies(getStorageID());
}

void StorageKafka::cleanConsumers()
{
    /// The consumers leave the consumer group when they are closed, which is a request to a broker:
    /// it is done without the lock.
    std::vector<KafkaConsumer::GroupConsumerPtr> consumers_to_close;

    {
        std::unique_lock lock(mutex);
        /// Wait until all consumers will be released, with a timeout to avoid hanging forever
        /// if a consumer is somehow stuck in-use.
        if (!cv.wait_for(lock, std::chrono::seconds(KAFKA_CONSUMER_CLOSE_TIMEOUT_S), [&, this]()
        {
            auto it = std::find_if(consumers.begin(), consumers.end(), [](const auto & ptr)
            {
                return ptr->isInUse();
            });
            return it == consumers.end();
        }))
        {
            LOG_WARNING(log, "Timed out waiting for {} consumer(s) to be released, proceeding with shutdown",
                std::count_if(consumers.begin(), consumers.end(), [](const auto & ptr) { return ptr->isInUse(); }));
        }

        size_t skipped = 0;
        for (const auto & consumer : consumers)
        {
            if (!consumer->hasConsumer())
                continue;
            if (consumer->isInUse())
            {
                ++skipped;
                continue;
            }
            consumers_to_close.push_back(consumer->moveConsumer());
        }
        if (skipped)
            LOG_WARNING(log, "Skipped closing {} consumer(s) that are still in use", skipped);
    }

    closeConsumers(consumers_to_close);

    {
        std::unique_lock lock(mutex);
        consumers.clear();
    }
}

void StorageKafka::notifyConsumers()
{
    std::lock_guard lock(mutex);
    for (const auto & consumer : consumers)
        if (const auto group_consumer = consumer->getGroupConsumer())
            group_consumer->notify();
}

void StorageKafka::closeConsumers(std::vector<KafkaConsumer::GroupConsumerPtr> & consumers_to_close)
{
    /// One budget for all of them: when the coordinator does not answer, it does not answer to anyone,
    /// and the group removes the members by itself when their sessions time out.
    static constexpr std::chrono::milliseconds leave_group_timeout{5000};
    const auto deadline = std::chrono::steady_clock::now() + leave_group_timeout;

    for (auto & consumer : consumers_to_close)
    {
        try
        {
            const auto remaining
                = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
            consumer->close(std::max(remaining, std::chrono::milliseconds::zero()));
        }
        catch (...)
        {
            tryLogCurrentException(log, "While closing a Kafka consumer");
        }
    }
    consumers_to_close.clear();
}

void StorageKafka::pushConsumer(KafkaConsumerPtr consumer)
{
    std::lock_guard lock(mutex);
    consumer->notInUse();
    cv.notify_one();
    CurrentMetrics::sub(CurrentMetrics::KafkaConsumersInUse, 1);
}

KafkaConsumerPtr StorageKafka::popConsumer(std::chrono::milliseconds timeout)
{
    std::unique_lock lock(mutex);

    if (shutdown_called)
        throw Exception(ErrorCodes::ABORTED, "Table is detached");

    KafkaConsumerPtr ret_consumer_ptr;
    std::optional<size_t> closed_consumer_index;
    for (size_t i = 0; i < consumers.size(); ++i)
    {
        auto & consumer_ptr = consumers[i];

        if (consumer_ptr->isInUse())
            continue;

        if (consumer_ptr->hasConsumer())
        {
            ret_consumer_ptr = consumer_ptr;
            break;
        }

        if (!closed_consumer_index.has_value() && !consumer_ptr->hasConsumer())
        {
            closed_consumer_index = i;
        }
    }

    /// 1. There is consumer available - return it.
    if (ret_consumer_ptr)
    {
        /// Noop
    }
    /// 2. There is no consumer, but we can create a new one.
    else if (!ret_consumer_ptr && closed_consumer_index.has_value())
    {
        ret_consumer_ptr = consumers[*closed_consumer_index];

        auto consumer_configuration = getConsumerConfiguration(*closed_consumer_index);
        /// It should be OK to create consumer under lock, since it should be fast (without subscribing).
        ret_consumer_ptr->createConsumer(
            std::move(consumer_configuration.client),
            std::move(consumer_configuration.group),
            consumer_configuration.statistics_interval);
        LOG_TRACE(log, "Created #{} consumer", *closed_consumer_index);
    }
    /// 3. There is no free consumer and num_consumers already created, waiting @timeout.
    else
    {
        cv.wait_for(lock, timeout, [&]()
        {
            /// Note we are waiting only opened, free, consumers, since consumer cannot be closed right now
            auto it = std::find_if(consumers.begin(), consumers.end(), [](const auto & ptr)
            {
                return !ptr->isInUse() && ptr->hasConsumer();
            });
            if (it != consumers.end())
            {
                ret_consumer_ptr = *it;
                return true;
            }
            return false;
        });
    }

    if (ret_consumer_ptr)
    {
        CurrentMetrics::add(CurrentMetrics::KafkaConsumersInUse, 1);
        ret_consumer_ptr->inUse();
    }
    return ret_consumer_ptr;
}

StreamingHandleErrorMode StorageKafka::getStreamingHandleErrorMode() const
{
    return (*kafka_settings)[KafkaSetting::kafka_handle_error_mode];
}

KafkaConsumerPtr StorageKafka::createKafkaConsumer(size_t consumer_number)
{
    /// NOTE: we pass |stream_cancelled| by reference here, so the buffers should not outlive the storage.
    auto & stream_cancelled = thread_per_consumer ? tasks[consumer_number]->stream_cancelled : tasks.back()->stream_cancelled;

    KafkaConsumerPtr kafka_consumer_ptr = std::make_shared<KafkaConsumer>(
        log,
        getPollMaxBatchSize(),
        getPollTimeoutMillisecond(),
        intermediate_commit,
        stream_cancelled,
        topics,
        getSchemaRegistrySkipBytes());
    return kafka_consumer_ptr;
}

KafkaConfigLoader::ConsumerConfiguration StorageKafka::getConsumerConfiguration(size_t consumer_number)
{
    KafkaConfigLoader::ConsumerConfigParams params{
        {getContext()->getConfigRef(), collection_name, topics, log, getContext()},
        brokers,
        group,
        num_consumers > 1,
        consumer_number,
        client_id,
        getMaxBlockSize()};
    return KafkaConfigLoader::getConsumerConfiguration(*this, params);
}

KafkaConfigLoader::ProducerConfiguration StorageKafka::getProducerConfiguration()
{
    KafkaConfigLoader::ProducerConfigParams params{
        {getContext()->getConfigRef(), collection_name, topics, log, getContext()},
        brokers,
        client_id};
    return KafkaConfigLoader::getProducerConfiguration(*this, params);
}

void StorageKafka::cleanConsumersByTTL()
{
    UInt64 ttl_usec = (*kafka_settings)[KafkaSetting::kafka_consumers_pool_ttl_ms] * 1'000;

    std::unique_lock lock(mutex);
    std::chrono::milliseconds timeout(KAFKA_CONSUMERS_CLEANUP_CHECK_INTERVAL_MS);
    while (!cleanup_cv.wait_for(lock, timeout, [this]() { return shutdown_called == true; }))
    {
        /// Copy consumers for closing to a new vector to close them without a lock
        std::vector<KafkaConsumer::GroupConsumerPtr> consumers_to_close;

        UInt64 now_usec = timeInMicroseconds(std::chrono::system_clock::now());
        {
            for (size_t i = 0; i < consumers.size(); ++i)
            {
                auto & consumer_ptr = consumers[i];

                UInt64 consumer_last_used_usec = consumer_ptr->getLastUsedUsec();
                chassert(consumer_last_used_usec <= now_usec);

                if (!consumer_ptr->hasConsumer())
                    continue;
                if (consumer_ptr->isInUse())
                    continue;

                if (now_usec - consumer_last_used_usec > ttl_usec)
                {
                    LOG_TRACE(log, "Closing #{} consumer (id: {})", i, consumer_ptr->getMemberId());
                    consumers_to_close.push_back(consumer_ptr->moveConsumer());
                }
            }
        }

        if (!consumers_to_close.empty())
        {
            lock.unlock();

            Stopwatch watch;
            size_t closed = consumers_to_close.size();
            closeConsumers(consumers_to_close);
            LOG_TRACE(log, "{} consumers had been closed (due to {} usec timeout). Took {} ms.",
                closed, ttl_usec, watch.elapsedMilliseconds());

            lock.lock();
        }

        ttl_usec = (*kafka_settings)[KafkaSetting::kafka_consumers_pool_ttl_ms] * 1'000;
    }

    LOG_TRACE(log, "Consumers cleanup thread finished");
}

void StorageKafka::heartbeatFunc(size_t consumer_index)
{
    /// How soon a consumer that has just joined its group gets its first heartbeat, at the latest.
    static constexpr std::chrono::milliseconds max_delay{1000};
    auto delay = max_delay;

    try
    {
        KafkaConsumer::GroupConsumerPtr group_consumer;
        {
            std::lock_guard lock(mutex);
            /// There are no consumers anymore when the table is shut down.
            if (consumer_index < consumers.size())
                group_consumer = consumers[consumer_index]->getGroupConsumer();
        }

        if (group_consumer)
        {
            /// A heartbeat that the group coordinator does not answer, for the tests.
            if (consumer_index == 0)
                FailPointInjection::pauseFailPoint(FailPoints::storage_kafka_pause_heartbeat_of_first_consumer);

            /// Nothing is sent when the heartbeat is not due yet.
            delay = std::min(delay, group_consumer->heartbeat());
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "While sending a heartbeat of a Kafka consumer");
    }

    heartbeat_tasks[consumer_index]->scheduleAfter(std::max<Int64>(1, delay.count()));
}

size_t StorageKafka::getMaxBlockSize() const
{
    return (*kafka_settings)[KafkaSetting::kafka_max_block_size].changed ? (*kafka_settings)[KafkaSetting::kafka_max_block_size].value
                                                        : (getContext()->getSettingsRef()[Setting::max_insert_block_size].value / num_consumers);
}

size_t StorageKafka::getPollMaxBatchSize() const
{
    size_t batch_size = (*kafka_settings)[KafkaSetting::kafka_poll_max_batch_size].changed ? (*kafka_settings)[KafkaSetting::kafka_poll_max_batch_size].value
                                                                          : getContext()->getSettingsRef()[Setting::max_block_size].value;

    return std::min(batch_size,getMaxBlockSize());
}

size_t StorageKafka::getPollTimeoutMillisecond() const
{
    return (*kafka_settings)[KafkaSetting::kafka_poll_timeout_ms].changed ? (*kafka_settings)[KafkaSetting::kafka_poll_timeout_ms].totalMilliseconds()
                                                         : getContext()->getSettingsRef()[Setting::stream_poll_timeout_ms].totalMilliseconds();
}

size_t StorageKafka::getSchemaRegistrySkipBytes() const
{
    return (*kafka_settings)[KafkaSetting::kafka_schema_registry_skip_bytes].value;
}

void StorageKafka::threadFunc(size_t idx)
{
    chassert(idx < tasks.size());
    auto task = tasks[idx];
    std::string exception_str;

    try
    {
        auto table_id = getStorageID();
        size_t num_views = DatabaseCatalog::instance().getDependentViews(table_id).size();
        const UInt64 cycle_epoch = stream_control.currentCancelEpoch();
        const bool deps_ready = num_views == 0 || StorageKafkaUtils::checkDependencies(table_id, getContext());
        const bool run_cycle = deps_ready && stream_control.claimCycle(task->last_seen_refresh_epoch);

        if (num_views && run_cycle)
        {
            auto start_time = std::chrono::steady_clock::now();

            // Keep streaming as long as there are attached views and streaming is not cancelled
            while (!task->stream_cancelled)
            {
                if (!StorageKafkaUtils::checkDependencies(table_id, getContext()))
                {
                    ProfileEvents::increment(ProfileEvents::KafkaMVNotReady);
                    break;
                }

                LOG_DEBUG(log, "Started streaming to {} attached views", num_views);

                // Exit the loop & reschedule if some stream stalled
                auto some_stream_is_stalled = streamToViews(cycle_epoch);
                if (some_stream_is_stalled)
                {
                    LOG_TRACE(log, "Stream(s) stalled. Rescheduling in {} ms.", (*kafka_settings)[KafkaSetting::kafka_consumer_reschedule_ms].totalMilliseconds());
                    break;
                }

                if (stream_control.isBlocked() || stream_control.isCancelRequested(cycle_epoch))
                    break;

                auto ts = std::chrono::steady_clock::now();
                auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(ts-start_time);
                if (duration.count() > KAFKA_MAX_THREAD_WORK_DURATION_MS)
                {
                    LOG_TRACE(log, "Thread work duration limit exceeded. Rescheduling in {} ms.", (*kafka_settings)[KafkaSetting::kafka_consumer_reschedule_ms].totalMilliseconds());
                    break;
                }
            }
        }
        else if (num_views && stream_control.isBlocked())
            LOG_DEBUG(log, "Consumption is stopped");
        else if (num_views)
            ProfileEvents::increment(ProfileEvents::KafkaMVNotReady);
        else
            LOG_DEBUG(log, "No attached views");

    }
    catch (...)
    {
        exception_str = getCurrentExceptionMessage(true /* with_stacktrace */);
    }

    if (!exception_str.empty())
    {
        LOG_ERROR(log, "{} {}", __PRETTY_FUNCTION__, exception_str);

        auto safe_consumers = getSafeConsumers();
        for (auto const & consumer_ptr : safe_consumers.consumers)
        {
            /// propagate materialized view exception to all consumers
            consumer_ptr->setExceptionInfo(exception_str, false /* no stacktrace, reuse passed one */);
        }
    }

    // Wait for attached views
    if (!task->stream_cancelled)
        task->holder->scheduleAfter((*kafka_settings)[KafkaSetting::kafka_consumer_reschedule_ms].totalMilliseconds());
}


bool StorageKafka::streamToViews(UInt64 cycle_epoch)
{
    Stopwatch watch;

    auto table_id = getStorageID();
    auto table = DatabaseCatalog::instance().getTable(table_id, getContext());
    if (!table)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Engine table {} doesn't exist.", table_id.getNameForLogs());

    CurrentMetrics::Increment metric_increment{CurrentMetrics::KafkaBackgroundReads};
    ProfileEvents::increment(ProfileEvents::KafkaBackgroundReads);

    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    auto storage_snapshot = getStorageSnapshot(metadata_snapshot, getContext());

    // Create an INSERT query for streaming data
    auto insert = make_intrusive<ASTInsertQuery>();
    insert->table_id = table_id;

    size_t block_size = getMaxBlockSize();

    auto kafka_context = Context::createCopy(getContext());
    kafka_context->makeQueryContext();
    kafka_context->applySettingsChanges(settings_adjustments);
    const auto format_settings
        = StorageKafkaUtils::getBackgroundConsumerFormatSettings(*metadata_snapshot, kafka_context, schema_from_named_collection);

    // Create a stream for each consumer and join them in a union stream
    // Only insert into dependent views and expect that input blocks contain virtual columns
    InterpreterInsertQuery interpreter(
        insert,
        kafka_context,
        /* allow_materialized */ false,
        /* no_squash */ true,
        /* no_destination */ true,
        /* async_insert */ false);
    auto block_io = interpreter.execute();

    // Create a stream for each consumer and join them in a union stream
    std::vector<std::shared_ptr<KafkaSource>> sources;
    Pipes pipes;

    auto stream_count = thread_per_consumer ? 1 : num_consumers;
    sources.reserve(stream_count);
    pipes.reserve(stream_count);
    for (size_t i = 0; i < stream_count; ++i)
    {
        auto source = std::make_shared<KafkaSource>(
            *this, storage_snapshot, kafka_context, block_io.pipeline.getHeader().getNames(), log, block_size, false, cycle_epoch, format_settings);
        sources.emplace_back(source);
        pipes.emplace_back(source);

        // Limit read batch to maximum block size to allow DDL
        StreamLocalLimits limits;

        Poco::Timespan max_execution_time = (*kafka_settings)[KafkaSetting::kafka_flush_interval_ms].changed
            ? (*kafka_settings)[KafkaSetting::kafka_flush_interval_ms]
            : getContext()->getSettingsRef()[Setting::stream_flush_interval_ms];

        source->setTimeLimit(max_execution_time);
    }

    auto pipe = Pipe::unitePipes(std::move(pipes));

    // We can't cancel during copyData, as it's not aware of commits and other kafka-related stuff.
    // It will be cancelled on underlying layer (kafka buffer)

    std::atomic_size_t rows = 0;
    {
        block_io.pipeline.complete(std::move(pipe));

        // we need to read all consumers in parallel (sequential read may lead to situation
        // when some of consumers are not used, and will break some Kafka consumer invariants)
        block_io.pipeline.setNumThreads(stream_count);
        block_io.pipeline.setConcurrencyControl(kafka_context->getSettingsRef()[Setting::use_concurrency_control]);

        block_io.pipeline.setProgressCallback([&](const Progress & progress) { rows += progress.read_rows.load(); });
        CompletedPipelineExecutor executor(block_io.pipeline);
        executor.execute();
    }

    bool some_stream_is_stalled = false;
    for (auto & source : sources)
    {
        some_stream_is_stalled = some_stream_is_stalled || source->isStalled();
        source->commit();
    }

    UInt64 milliseconds = watch.elapsedMilliseconds();
    LOG_DEBUG(log, "Pushing {} rows to {} took {} ms.",
        formatReadableQuantity(rows.load()), table_id.getNameForLogs(), milliseconds);

    return some_stream_is_stalled;
}
}
