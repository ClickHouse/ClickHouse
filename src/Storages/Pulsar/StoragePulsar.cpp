#include <Storages/Pulsar/StoragePulsar.h>

#include <Core/Settings.h>
#include <DataTypes/DataTypeArray.h>
#include <DataTypes/DataTypeDateTime.h>
#include <DataTypes/DataTypeDateTime64.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <DataTypes/DataTypesNumber.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/InsertDependenciesBuilder.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromStreamLikeEngine.h>
#include <QueryPipeline/Pipe.h>
#include <Storages/MessageQueueSink.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/Pulsar/PulsarProducer.h>
#include <Storages/Pulsar/PulsarSettings.h>
#include <Storages/Pulsar/PulsarSource.h>
#include <Storages/SelectQueryInfo.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StreamingSQLSecurity.h>
#include <Common/FailPoint.h>
#include <Common/Macros.h>
#include <Common/RemoteHostFilter.h>
#include <base/scope_guard.h>
#include <Common/getNumberOfCPUCoresToUse.h>
#include <Common/logger_useful.h>
#include <Common/parseAddress.h>

#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/trim.hpp>

#include <algorithm>
#include <limits>

namespace DB
{

namespace Setting
{
    extern const SettingsBool enable_pulsar;
    extern const SettingsNonZeroUInt64 max_block_size;
    extern const SettingsNonZeroUInt64 max_insert_block_size;
    extern const SettingsUInt64 output_format_avro_rows_in_file;
    extern const SettingsMilliseconds stream_flush_interval_ms;
    extern const SettingsMilliseconds stream_poll_timeout_ms;
    extern const SettingsBool use_concurrency_control;
}

namespace PulsarSetting
{
    extern const PulsarSettingsBool pulsar_commit_on_select;
    extern const PulsarSettingsMilliseconds pulsar_flush_interval_ms;
    extern const PulsarSettingsString pulsar_format;
    extern const PulsarSettingsString pulsar_group_name;
    extern const PulsarSettingsStreamingHandleErrorMode pulsar_handle_error_mode;
    extern const PulsarSettingsUInt64 pulsar_max_block_size;
    extern const PulsarSettingsUInt64 pulsar_max_rows_per_message;
    extern const PulsarSettingsUInt64 pulsar_num_consumers;
    extern const PulsarSettingsUInt64 pulsar_poll_max_batch_size;
    extern const PulsarSettingsMilliseconds pulsar_poll_timeout_ms;
    extern const PulsarSettingsString pulsar_schema;
    extern const PulsarSettingsString pulsar_service_url;
    extern const PulsarSettingsUInt64 pulsar_skip_broken_messages;
    extern const PulsarSettingsString pulsar_subscription_initial_position;
    extern const PulsarSettingsString pulsar_topic_list;
}

namespace FailPoints
{
    extern const char pulsar_streaming_pause_before_insert[];
    extern const char pulsar_streaming_pause_after_insert_resolution[];
}

namespace ErrorCodes
{
extern const int NOT_IMPLEMENTED;
extern const int LOGICAL_ERROR;
extern const int BAD_ARGUMENTS;
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int QUERY_NOT_ALLOWED;
extern const int ABORTED;
extern const int CANNOT_CONNECT_PULSAR;
extern const int SUPPORT_IS_DISABLED;
}

class ReadFromStoragePulsar final : public ReadFromStreamLikeEngine
{
public:
    ReadFromStoragePulsar(
        const Names & column_names_,
        StoragePtr storage_,
        const StorageSnapshotPtr & storage_snapshot_,
        SelectQueryInfo & query_info,
        ContextPtr context_)
        : ReadFromStreamLikeEngine(column_names_, storage_snapshot_, query_info.storage_limits, context_)
        , column_names(column_names_)
        , storage(storage_)
        , storage_snapshot(storage_snapshot_)
    {
    }

    [[nodiscard]] String getName() const override { return "ReadFromStoragePulsar"; }

private:
    Pipe makePipe() final
    {
        auto & pulsar_storage = storage->as<StoragePulsar &>();
        if (pulsar_storage.shutdown_called.load())
            throw Exception(ErrorCodes::ABORTED, "Table is detached");

        /// Atomically reject materialized views and register direct readers. A view that is
        /// attached after this point will see `active_direct_readers` in `streaming` and wait
        /// until this SELECT is complete, so it cannot lose acknowledged messages to this read.
        size_t live_consumers = 0;
        {
            std::lock_guard lock{pulsar_storage.consumers_mutex};
            if (!DatabaseCatalog::instance().getDependentViews(pulsar_storage.getStorageID()).empty()
                || pulsar_storage.active_mv_streamers.load() > 0)
                throw Exception(ErrorCodes::QUERY_NOT_ALLOWED, "Cannot read from StoragePulsar with attached materialized views");

            live_consumers = pulsar_storage.created_consumers;
            pulsar_storage.active_direct_readers.fetch_add(live_consumers);
        }
        if (live_consumers == 0 && getContext()->getMessageQueueDisableInsertion())
            throw Exception(
                ErrorCodes::QUERY_NOT_ALLOWED,
                "Cannot read from a Pulsar table while the server setting `message_queue_disable_insertion` "
                "or `disable_insertion_and_mutation` is enabled: the table does not subscribe to its topics");
        if (live_consumers == 0)
            throw Exception(
                ErrorCodes::CANNOT_CONNECT_PULSAR,
                "Pulsar consumers setup is not finished (0 out of {} consumers created), retrying in the background. "
                "Connection to the broker might not be established yet",
                pulsar_storage.num_consumers);

        size_t sources_created = 0;
        SCOPE_EXIT(
        {
            if (sources_created < live_consumers)
                pulsar_storage.active_direct_readers.fetch_sub(live_consumers - sources_created);
        });

        /// Use all live consumers at once, otherwise SELECT may not read messages from all partitions.
        Pipes pipes;
        pipes.reserve(live_consumers);
        auto modified_context = pulsar_storage.addSettings(getContext());

        // Claim as many consumers as available, but don't block
        for (size_t i = 0; i < live_consumers; ++i)
        {
            auto source = std::make_shared<PulsarSource>(
                pulsar_storage,
                storage_snapshot,
                modified_context,
                column_names,
                1,
                pulsar_storage.log,
                0,
                (*pulsar_storage.pulsar_settings)[PulsarSetting::pulsar_commit_on_select].value,
                std::nullopt,
                true);
            /// From here on the source owns its reservation in `active_direct_readers` and releases it
            /// in its destructor, even if constructing the `Pipe` below throws.
            ++sources_created;
            pipes.emplace_back(std::move(source));
        }

        return Pipe::unitePipes(std::move(pipes));
    }

    const Names column_names;
    StoragePtr storage;
    StorageSnapshotPtr storage_snapshot;
};

namespace
{

Pulsar::InitialPosition parseSubscriptionInitialPosition(const String & value)
{
    if (value == "earliest")
        return Pulsar::InitialPosition::Earliest;
    if (value == "latest")
        return Pulsar::InitialPosition::Latest;
    throw Exception(
        ErrorCodes::BAD_ARGUMENTS,
        "Invalid `pulsar_subscription_initial_position` '{}': it must be `earliest` or `latest`",
        value);
}

/// The engine opens outbound connections to the brokers listed in `pulsar_service_url`, so the
/// address must pass the server's outbound allowlist (`remote_url_allow_hosts`), like every other
/// remote surface (`RabbitMQ`, `ArrowFlight`, ...). Called before the client is constructed, and
/// again from the client's connection validator for every physical broker address the client
/// learns from lookup responses (see `createClientConfiguration`).
void checkServiceURLIsAllowed(const String & service_url, const ContextPtr & context)
{
    /// A service URL is `<scheme>://host[:port]`, optionally listing several brokers as
    /// `pulsar://host1:6650,host2:6650`. The scheme also defines the default port.
    /// Only the Pulsar binary protocol is supported. The client has no HTTP transport, so
    /// `http://` and `https://` are rejected here, when the table is created.
    static constexpr std::pair<std::string_view, UInt16> schemes[]
        = {{"pulsar+ssl://", 6651}, {"pulsar://", 6650}};

    std::string_view rest{service_url};
    UInt16 default_port = 0;
    bool scheme_found = false;
    for (const auto & [scheme, port] : schemes)
    {
        if (rest.starts_with(scheme))
        {
            rest.remove_prefix(scheme.size());
            default_port = port;
            scheme_found = true;
            break;
        }
    }

    if (!scheme_found)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Invalid `pulsar_service_url` '{}': it must start with `pulsar://` or `pulsar+ssl://`",
            service_url);

    /// A trailing path is not a part of the broker address.
    if (auto slash = rest.find('/'); slash != std::string_view::npos)
        rest = rest.substr(0, slash);

    std::vector<String> addresses;
    boost::split(addresses, String{rest}, [](char c) { return c == ','; });
    for (auto & address : addresses)
    {
        boost::trim(address);
        if (address.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid `pulsar_service_url` '{}': empty broker address", service_url);

        const auto [host, port] = parseAddress(address, default_port);
        context->getRemoteHostFilter().checkHostAndPort(host, toString(port));
    }
}

Pulsar::ClientConfiguration createClientConfiguration()
{
    Pulsar::ClientConfiguration config;
    /// The service URL is checked against `remote_url_allow_hosts` when the table is created, but
    /// the client also follows lookup responses and dials the returned broker addresses directly,
    /// so a redirecting broker could otherwise steer the server to a host outside the allowlist.
    /// The client calls the validator before every connection, on the thread of the call that
    /// connects, and the exception rejecting the address propagates out of that call. The rejection
    /// is also logged here with the address, because the call is often made by a background task.
    config.connection_validator = [](const String & host, UInt16 port)
    {
        try
        {
            Context::getGlobalContextInstance()->getRemoteHostFilter().checkHostAndPort(host, toString(port));
        }
        catch (...)
        {
            tryLogCurrentException(
                getLogger("StoragePulsar"), fmt::format("Rejected a connection to the Pulsar broker at '{}:{}'", host, port));
            throw;
        }
    };
    return config;
}

}

void StoragePulsar::checkTableCanBeRenamed(const StorageID & new_name) const
{
    const auto old_name = getStorageID();
    /// Compare with the names that were used for the expansion, so that renaming the table back is allowed.
    const auto & expanded_name = macros_info.table_id;
    const bool table_changes = macros_info.expanded_table && new_name.table_name != expanded_name.table_name;
    const bool database_changes = macros_info.expanded_database && new_name.database_name != expanded_name.database_name;
    if (!table_changes && !database_changes)
        return;

    /// Converting an `Ordinary` database to `Atomic` on server startup moves all tables to a temporary
    /// database and renames it back, so the names stay the same in the end (like for `ReplicatedMergeTree`).
    const bool is_server_startup = Context::getGlobalContextInstance()->getApplicationType() == Context::ApplicationType::SERVER
        && !Context::getGlobalContextInstance()->isServerCompletelyStarted();
    const bool move_to_atomic = old_name.uuid == UUIDHelpers::Nil && new_name.uuid != UUIDHelpers::Nil;
    if (is_server_startup && move_to_atomic && !table_changes)
        return;

    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "Cannot rename Pulsar table {}, because one of its `pulsar_*` settings uses the implicit `{{database}}` or `{{table}}` macro "
        "through a macro from the server configuration that was changed after the table was created, so the topic or the subscription "
        "would change after the table is reloaded. Recreate the table: then the macros are unfolded on `CREATE` and the table can be renamed",
        old_name.getNameForLogs());
}

void StoragePulsar::checkTableCanBeRenamedByDatabaseRename(const String & new_database_name) const
{
    auto new_name = getStorageID();
    new_name.database_name = new_database_name;
    checkTableCanBeRenamed(new_name);
}

String StoragePulsar::expandMacros(const String & value)
{
    /// The settings are independent, so each of them is expanded from the top level: `Macros::expand`
    /// does not restore the recursion depth, and `{uuid}` is rejected below the top level.
    Macros::MacroExpansionInfo info{.table_id = macros_info.table_id};
    auto result = getContext()->getMacros()->expand(value, info);
    macros_info.expanded_database |= info.expanded_database;
    macros_info.expanded_table |= info.expanded_table;
    macros_info.expanded_uuid |= info.expanded_uuid;
    macros_info.expanded_other |= info.expanded_other;
    macros_info.has_unknown |= info.has_unknown;
    return result;
}

void StoragePulsar::rename(const String & /*new_path_to_table_data*/, const StorageID & new_table_id)
{
    checkTableCanBeRenamed(new_table_id);
    renameInMemory(new_table_id);
}

StoragePulsar::StoragePulsar(
    const StorageID & table_id_,
    ContextPtr context_,
    const ColumnsDescription & columns_,
    const String & comment,
    std::unique_ptr<PulsarSettings> pulsar_settings_,
    LoadingStrictnessLevel mode)
    : IStreamingStorage(table_id_)
    /// The table outlives the query that creates it, and its background tasks read settings from this context,
    /// so it is the global one whatever context the caller passes (the factory passes the global one already).
    , WithContext(context_->getGlobalContext())
    , pulsar_settings(std::move(pulsar_settings_))
    , macros_info{.table_id = table_id_}
    , format_name(getContext()->getMacros()->expand((*pulsar_settings)[PulsarSetting::pulsar_format].value))
    , num_consumers((*pulsar_settings)[PulsarSetting::pulsar_num_consumers].value)
    , max_rows_per_message((*pulsar_settings)[PulsarSetting::pulsar_max_rows_per_message].value)
    , group_name(expandMacros((*pulsar_settings)[PulsarSetting::pulsar_group_name].value))
    , schema_name(expandMacros((*pulsar_settings)[PulsarSetting::pulsar_schema].value))
    , log(getLogger("Storage Pulsar(" + table_id_.table_name + ")"))
    , pulsar_client(
          expandMacros((*pulsar_settings)[PulsarSetting::pulsar_service_url].value),
          createClientConfiguration())
    , topics(parseTopics(expandMacros((*pulsar_settings)[PulsarSetting::pulsar_topic_list].value)))
    , semaphore(0, static_cast<int>(num_consumers))
{
    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setVirtuals(createVirtuals());
    storage_metadata.setComment(comment);
    setInMemoryMetadata(storage_metadata);

    /// The pool never holds more than `num_consumers` consumers, so with the memory reserved here, adding
    /// a consumer to the pool or returning one to it (which the destructor of a source does) never allocates
    /// and can not fail.
    consumers.reserve(num_consumers);

    /// With `message_queue_disable_insertion` (or `disable_insertion_and_mutation`) the table stays idle, as in
    /// the other message queue engines.
    /// Subscribing is not a passive check: it creates the subscription on the broker, which fixes where the
    /// subscription starts (`pulsar_subscription_initial_position`), and it makes the broker hand messages to
    /// consumers that nothing reads. It would also fail `CREATE` while the broker is unreachable, although
    /// the table is not going to consume anything.
    if (!getContext()->getMessageQueueDisableInsertion())
    {
        try
        {
            createConsumers();
        }
        catch (...)
        {
            /// A failure to subscribe must fail CREATE TABLE, but must not prevent the server
            /// from loading an already existing table when the broker is temporarily unreachable.
            /// The missing consumers are then recreated by `init_task` once the broker is back.
            if (mode == LoadingStrictnessLevel::CREATE)
                throw;
            tryLogCurrentException(log, "Failed to subscribe to Pulsar topics on startup; will keep retrying in the background");
        }
    }
    streamer = getContext()->getMessageBrokerSchedulePool()->createTask(getStorageID(), "PulsarStreamingTask", [this]() { streaming(); });
    streamer->deactivate();
    init_task = getContext()->getMessageBrokerSchedulePool()->createTask(getStorageID(), "PulsarInitTask", [this]() { initConsumersFunc(); });
    init_task->deactivate();
}

void StoragePulsar::startup()
{
    /// Neither task is started in this mode: `init_task` would subscribe (see the constructor).
    if (getContext()->getMessageQueueDisableInsertion())
    {
        LOG_INFO(log, "Streaming to views is disabled");
        return;
    }

    /// `init_task` only (re)creates consumers and never inserts anything. It serves direct SELECTs too:
    /// they need it to replace the consumers that are dropped after an error.
    init_task->activateAndSchedule();
    streamer->activateAndSchedule();
}

void StoragePulsar::shutdown(bool /* is_drop */)
{
    shutdown_called.store(true);

    /// Close the client before waiting for the background tasks: a task may be blocked inside the client,
    /// subscribing or polling an idle topic for up to `pulsar_poll_timeout_ms`, and the client does not look
    /// at `shutdown_called`. `Pulsar::Client::close` may be called from another thread; it interrupts these
    /// calls, and every later call fails right away.
    LOG_TRACE(log, "Closing Pulsar client");
    pulsar_client.close();
    LOG_TRACE(log, "Pulsar client closed");

    init_task->deactivate();
    streamer->deactivate();
}


void StoragePulsar::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr query_context,
    QueryProcessingStage::Enum /* processed_stage */,
    size_t /* max_block_size */,
    size_t /* num_streams */)
{
    query_plan.addStep(
        std::make_unique<ReadFromStoragePulsar>(column_names, shared_from_this(), storage_snapshot, query_info, std::move(query_context)));
}

void StoragePulsar::pushConsumer(PulsarConsumerPtr consumer, bool is_new)
{
    std::lock_guard guard{consumers_mutex};
    /// Does not allocate: the constructor reserved the memory for all `num_consumers` of them.
    consumers.push_back(std::move(consumer));
    if (is_new)
        ++created_consumers;
    semaphore.set();
}

PulsarConsumerPtr StoragePulsar::popConsumer(std::chrono::milliseconds timeout, const std::function<bool()> & is_cancelled)
{
    /// Wait for a free consumer in short slices, so that a cancelled query (`KILL QUERY` does not wake
    /// the semaphore) stops waiting. A zero timeout does not wait at all: an unbounded wait could never
    /// finish when another source of the same pipeline (e.g. `UNION ALL` over the same table) holds the
    /// only consumer until it is destroyed together with the pipeline.
    static constexpr std::chrono::milliseconds wait_slice{100};
    const auto deadline = std::chrono::steady_clock::now() + timeout;
    while (true)
    {
        auto remaining = std::chrono::duration_cast<std::chrono::milliseconds>(deadline - std::chrono::steady_clock::now());
        auto slice = std::clamp(remaining, std::chrono::milliseconds::zero(), wait_slice);
        if (semaphore.tryWait(slice.count()))
            break;
        if (slice < wait_slice || is_cancelled())
            return nullptr;
    }

    // Take the first available consumer from the list
    std::lock_guard lock{consumers_mutex};
    auto consumer = consumers.back();
    consumers.pop_back();

    return consumer;
}

void StoragePulsar::returnConsumer(PulsarConsumerPtr consumer)
{
    if (consumer->isUsable())
    {
        pushConsumer(std::move(consumer));
        return;
    }

    /// The consumer hit a terminal receive error, failed to acknowledge, or was rolled back:
    /// re-pooling it would make later cycles pop a dead consumer or one with stranded prefetched
    /// messages. Close it (which redelivers all its unacknowledged messages) and let `init_task`
    /// recreate the slot.
    {
        std::lock_guard lock{consumers_mutex};
        --created_consumers;
    }
    consumer->consumer->close();
    LOG_DEBUG(log, "Dropped an unusable Pulsar consumer; a new one will be created");
    if (!shutdown_called.load())
        init_task->schedule();
}

void StoragePulsar::createConsumers()
{
    while (true)
    {
        {
            std::lock_guard lock{consumers_mutex};
            if (created_consumers >= num_consumers)
                return;
        }
        auto consumer = createConsumer();
        /// The consumer is counted in the same critical section in which it reaches the pool, so
        /// `created_consumers` never includes a consumer that is not there.
        pushConsumer(std::move(consumer), /* is_new */ true);
    }
}

void StoragePulsar::initConsumersFunc()
{
    if (shutdown_called.load())
        return;

    try
    {
        createConsumers();
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to create Pulsar consumers, will retry");
        if (!shutdown_called.load())
            init_task->scheduleAfter(PULSAR_RESCHEDULE_MS);
    }
}

SinkToStoragePtr
StoragePulsar::write(const ASTPtr &, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    auto modified_context = addSettings(local_context);

    if (topics.size() > 1)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Can't write to Pulsar table with multiple topics!");

    /// The insert chain ends with all physical columns (including MATERIALIZED ones), while the
    /// message payload contains only the non-materialized columns, as they are read back.
    const auto & header = metadata_snapshot->getSampleBlock();

    size_t max_rows = max_rows_per_message;
    /// Need for backward compatibility.
    if (format_name == "Avro" && local_context->getSettingsRef()[Setting::output_format_avro_rows_in_file].changed)
        max_rows = local_context->getSettingsRef()[Setting::output_format_avro_rows_in_file].value;

    /// `MessageQueueSink` advances the row only inside the per-message loop, so a zero limit
    /// would make an `INSERT` into a row-based format spin without ever consuming a row.
    /// The table setting is validated at `CREATE`, but the query setting above can override it.
    if (max_rows < 1)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The maximum number of rows per Pulsar message must be at least 1 (check `output_format_avro_rows_in_file`)");

    auto producer = std::make_unique<PulsarProducer>(createProducer(), topics[0], shutdown_called, header);

    return std::make_shared<MessageQueueSink>(
        std::make_shared<const Block>(header),
        std::make_shared<const Block>(metadata_snapshot->getSampleBlockNonMaterialized()),
        getFormatName(),
        max_rows,
        std::move(producer),
        getName(),
        modified_context);
}

ContextMutablePtr StoragePulsar::addSettings(ContextPtr local_context) const
{
    auto modified_context = Context::createCopy(local_context);
    modified_context->setSetting("input_format_skip_unknown_fields", true);
    if ((*pulsar_settings)[PulsarSetting::pulsar_handle_error_mode] == StreamingHandleErrorMode::DEAD_LETTER_QUEUE)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "DEAD_LETTER_QUEUE is not supported by the table engine");

    /// Since we are reusing the same context for all queries executed simultaneously, we don't want to used shared `analyze_count`
    modified_context->setSetting("max_analyze_depth", Field{0});

    if ((*pulsar_settings)[PulsarSetting::pulsar_schema].changed)
        modified_context->setSetting("format_schema", schema_name);

    /// Apply all other settings from the table definition (non-pulsar-related, e.g. format settings).
    modified_context->applySettingsChanges(pulsar_settings->getFormatSettings());

    /// The parser is reset after every message, so its own error allowance would apply per message.
    /// `PulsarSource` counts the broken messages of the whole block against `pulsar_skip_broken_messages` instead.
    /// Set after the format settings of the table, so that they can not restore a per-message allowance
    /// (a definition that sets them is rejected on `CREATE`, but may come from an older version).
    modified_context->setSetting("input_format_allow_errors_num", Field{0});
    modified_context->setSetting("input_format_allow_errors_ratio", 0.);

    /// It does not make sense to use auto detection here, since the format
    /// will be reset for each message, plus, auto detection takes CPU
    /// time.
    modified_context->setSetting("input_format_csv_detect_header", false);
    modified_context->setSetting("input_format_tsv_detect_header", false);
    modified_context->setSetting("input_format_custom_detect_header", false);

    return modified_context;
}

ProducerPtr StoragePulsar::createProducer()
{
    Pulsar::ProducerConfiguration config;
    /// `send` waits for the receipt of the broker for the send timeout, so the timeout must be positive.
    /// Use the same effective timeout as the consumers, with the same upper bound.
    const size_t send_timeout_ms = getPollTimeoutMilliseconds();
    if (send_timeout_ms == 0 || send_timeout_ms > static_cast<size_t>(std::numeric_limits<int>::max()))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The setting `pulsar_poll_timeout_ms` (or the inherited `stream_poll_timeout_ms`), used as the send timeout "
            "of the Pulsar producer, must be positive and not bigger than {} milliseconds, but it is {}",
            std::numeric_limits<int>::max(),
            send_timeout_ms);
    config.send_timeout = std::chrono::milliseconds(send_timeout_ms);

    if (topics.size() > 1)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Can't write to Pulsar table with multiple topics!");

    try
    {
        return pulsar_client.createProducer(topics[0], config);
    }
    catch (Exception & e)
    {
        e.addMessage("While creating a Pulsar producer for the topic {}", topics[0]);
        throw;
    }
}

PulsarConsumerPtr StoragePulsar::createConsumer()
{
    const size_t poll_timeout_ms = getPollTimeoutMilliseconds();
    /// With a zero timeout `batchReceive` would return without waiting for any message,
    /// so a read from a topic would spin instead of waiting for the broker.
    if (poll_timeout_ms == 0)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The setting `pulsar_poll_timeout_ms` (or the inherited `stream_poll_timeout_ms`) must be positive");

    Pulsar::ConsumerConfiguration config;
    /// The client defaults to `InitialPosition::Latest`, which would silently skip the backlog of a non-empty topic.
    config.initial_position = parseSubscriptionInitialPosition((*pulsar_settings)[PulsarSetting::pulsar_subscription_initial_position].value);

    std::unique_ptr<Pulsar::Consumer> consumer;
    try
    {
        consumer = pulsar_client.subscribe(topics, group_name, config);
    }
    catch (Exception & e)
    {
        e.addMessage("While subscribing to the Pulsar topics [{}]", fmt::join(topics, ", "));
        throw;
    }
    return std::make_shared<PulsarConsumer>(log, std::move(consumer), getPollMaxBatchSize(), std::chrono::milliseconds(poll_timeout_ms));
}

size_t StoragePulsar::getPollTimeoutMilliseconds() const
{
    return (*pulsar_settings)[PulsarSetting::pulsar_poll_timeout_ms].changed
        ? (*pulsar_settings)[PulsarSetting::pulsar_poll_timeout_ms].totalMilliseconds()
        : getContext()->getSettingsRef()[Setting::stream_poll_timeout_ms].totalMilliseconds();
}

size_t StoragePulsar::getPollMaxBatchSize() const
{
    size_t batch_size = (*pulsar_settings)[PulsarSetting::pulsar_poll_max_batch_size].changed
        ? (*pulsar_settings)[PulsarSetting::pulsar_poll_max_batch_size].value
        : getContext()->getSettingsRef()[Setting::max_block_size].value;

    /// A single `batchReceive` must not prefetch more than one block: a larger prefetch would leave
    /// an unread tail attached to the consumer, which an aborted SELECT then has to give up.
    /// The generic `max_block_size` / `max_insert_block_size` defaults are not validated at CREATE,
    /// so the result is clamped to the same bound as `pulsar_poll_max_batch_size`.
    return std::min({batch_size, getMaxBlockSize(), static_cast<size_t>(std::numeric_limits<int>::max())});
}

size_t StoragePulsar::getMaxBlockSize() const
{
    if ((*pulsar_settings)[PulsarSetting::pulsar_max_block_size].changed)
        return (*pulsar_settings)[PulsarSetting::pulsar_max_block_size].value;

    /// The derived default can round down to zero when there are more consumers than
    /// `max_insert_block_size` rows, and a zero block size would stall every read.
    return std::max<size_t>(1, getContext()->getSettingsRef()[Setting::max_insert_block_size].value / num_consumers);
}

StreamingHandleErrorMode StoragePulsar::getStreamingHandleErrorMode() const
{
    return (*pulsar_settings)[PulsarSetting::pulsar_handle_error_mode];
}

UInt64 StoragePulsar::getSkipBrokenMessages() const
{
    return (*pulsar_settings)[PulsarSetting::pulsar_skip_broken_messages].value;
}

Names StoragePulsar::parseTopics(String topic_list) const
{
    Names result;
    boost::split(result, topic_list, [](char c) { return c == ','; });
    for (String & topic : result)
        boost::trim(topic);
    return result;
}

VirtualColumnsDescription StoragePulsar::createVirtuals()
{
    VirtualColumnsDescription desc;

    desc.addEphemeral("_topic", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Reader);
    desc.addEphemeral("_ordering_key", make_intrusive<DataTypeString>(), "", VirtualsMaterializationPlace::Reader);
    desc.addEphemeral("_partition_key", make_intrusive<DataTypeString>(), "", VirtualsMaterializationPlace::Reader);
    desc.addEphemeral("_timestamp", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime>()), "", VirtualsMaterializationPlace::Reader);
    desc.addEphemeral("_timestamp_ms", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeDateTime64>(3)), "", VirtualsMaterializationPlace::Reader);

    if ((*pulsar_settings)[PulsarSetting::pulsar_handle_error_mode] == StreamingHandleErrorMode::STREAM)
    {
        desc.addEphemeral("_raw_message", make_intrusive<DataTypeString>(), "", VirtualsMaterializationPlace::Reader);
        desc.addEphemeral("_error", make_intrusive<DataTypeString>(), "", VirtualsMaterializationPlace::Reader);
    }

    return desc;
}


bool StoragePulsar::checkDependencies(const StorageID & table_id)
{
    /// The check shared with the other streaming engines: the dependent views and their target tables are
    /// attached, and the server has finished loading its tables. The dependencies are registered before the
    /// tables are loaded, and an insert skips a dependent view that is not attached yet, so a cycle that
    /// ran earlier would acknowledge messages which that view never gets.
    if (DatabaseCatalog::instance().getReadyDependentViews(table_id, getContext()).empty())
        return false;

    /// An insert is pushed further, to the views of the target tables, so wait for all of them as well.
    DependentViews views;
    return collectDependentViews(table_id, views);
}

StoragePulsar::DependentViews StoragePulsar::getDependentViewsOfInsert(const StorageID & table_id) const
{
    DependentViews views;
    collectDependentViews(table_id, views);
    return views;
}

bool StoragePulsar::collectDependentViews(const StorageID & table_id, DependentViews & views) const
{
    bool all_attached = true;
    for (const auto & view_id : DatabaseCatalog::instance().getDependentViews(table_id))
    {
        /// The dependencies may form a cycle, so a view is visited once.
        auto [it, inserted] = views.try_emplace(view_id.getFullTableName());
        if (!inserted)
            continue;

        auto view = DatabaseCatalog::instance().tryGetTable(view_id, getContext());
        it->second.view = view.get();
        if (!view)
        {
            all_attached = false;
            continue;
        }

        /// An insert into a materialized view is pushed further, to the views of its target table.
        if (const auto * materialized_view = dynamic_cast<const StorageMaterializedView *>(view.get()))
        {
            auto target = materialized_view->tryGetTargetTable();
            it->second.target = target.get();
            if (!target || !collectDependentViews(target->getStorageID(), views))
                all_attached = false;
        }
    }
    return all_attached;
}

void StoragePulsar::scheduleStreamingTasksImpl()
{
    streamer->schedule();
}

void StoragePulsar::streaming()
{
    bool incremented_mv_streamers = false;
    try
    {
        auto table_id = getStorageID();
        // Check if at least one direct dependency is attached
        size_t num_views = DatabaseCatalog::instance().getDependentViews(table_id).size();
        const UInt64 cycle_epoch = stream_control.currentCancelEpoch();
        const UInt64 refresh_epoch = last_seen_refresh_epoch;
        const bool deps_ready = num_views == 0 || checkDependencies(table_id);
        const bool run_cycle = deps_ready && stream_control.claimCycle(last_seen_refresh_epoch);

        if (num_views && run_cycle)
        {
            {
                std::lock_guard lock{consumers_mutex};
                if (active_direct_readers.load() > 0)
                {
                    LOG_DEBUG(log, "Direct readers are active, skipping Pulsar MV streaming this round");
                    last_seen_refresh_epoch = refresh_epoch;
                }
                else
                {
                    active_mv_streamers.fetch_add(1);
                    incremented_mv_streamers = true;
                }
            }

            if (incremented_mv_streamers)
            {
                auto start_time = std::chrono::steady_clock::now();

                while (!shutdown_called.load())
                {
                    if (!checkDependencies(table_id))
                        break;

                    if (streamToViews(cycle_epoch))
                        break;

                    if (stream_control.isBlocked() || stream_control.isCancelRequested(cycle_epoch))
                        break;

                    auto ts = std::chrono::steady_clock::now();
                    auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(ts - start_time);
                    if (duration.count() > PULSAR_MAX_THREAD_WORK_DURATION_MS)
                        break;
                }
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, __PRETTY_FUNCTION__);
    }

    if (incremented_mv_streamers)
        active_mv_streamers.fetch_sub(1);

    // Wait for attached views
    if (!shutdown_called.load())
        streamer->scheduleAfter(PULSAR_RESCHEDULE_MS);
}

bool StoragePulsar::streamToViews(UInt64 cycle_epoch)
{
    auto table_id = getStorageID();
    auto table = DatabaseCatalog::instance().getTable(table_id, getContext());
    if (!table)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Engine table {} doesn't exist.", table_id.getNameForLogs());

    /// The consumer pool may be incomplete: after ATTACH with the broker unreachable, or after
    /// a poisoned consumer was dropped, `init_task` is still recreating the missing consumers.
    /// A source for a missing slot would just spend the whole poll timeout waiting for a consumer
    /// that cannot appear, throttling the healthy sources, so fan out only over the live consumers
    /// and report a stall when there are none.
    size_t stream_count = 0;
    {
        std::lock_guard lock{consumers_mutex};
        stream_count = created_consumers;
    }
    if (stream_count == 0)
    {
        LOG_TRACE(log, "No consumers created yet (connection to the broker might not be established), skipping the streaming cycle");
        return true;
    }

    auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    auto storage_snapshot = getStorageSnapshot(metadata_snapshot, getContext());

    // Create an INSERT query for streaming data
    auto insert = make_intrusive<ASTInsertQuery>();
    insert->table_id = table_id;

    size_t block_size = getMaxBlockSize();

    auto pulsar_context = addSettings(getContext());
    pulsar_context->makeQueryContext();

    /// Lets a test drop the dependent views in the window between the readiness check
    /// in `streaming` and the resolution of the view chain below.
    FailPointInjection::pauseFailPoint(FailPoints::pulsar_streaming_pause_before_insert);

    /// The cycle keeps the views it inserts into in use (and locked) until it ends, so a synchronous `DROP`
    /// or `DETACH` of such a view waits for the cycle, which may itself be waiting for messages from an idle
    /// topic for as long as `pulsar_poll_timeout_ms`. A view that is being removed leaves the dependencies
    /// right away, so the sources compare the views with the ones seen here while they read, and return
    /// what they have read once the two differ. The views are compared as storages, not only by name: a
    /// view created again under the same name, or a replaced target table, is a change too, and the cycle
    /// must not go on writing to what was there before. The views are taken before the chain is resolved:
    /// a change in between only ends the cycle earlier, while a snapshot taken after the resolution would
    /// miss a view removed in between.
    auto views_changed = [this, table_id, views = getDependentViewsOfInsert(table_id)]
    {
        return getDependentViewsOfInsert(table_id) != views;
    };

    // Only insert into dependent views and expect that input blocks contain virtual columns
    InterpreterInsertQuery interpreter(
        insert,
        pulsar_context,
        /* allow_materialized */ false,
        /* no_squash */ true,
        /* no_destination */ true,
        /* async_insert */ false);
    auto block_io = interpreter.execute();

    /// Lets a test re-attach a view after the chain was resolved without it.
    FailPointInjection::pauseFailPoint(FailPoints::pulsar_streaming_pause_after_insert_resolution);

    /// `streaming` checked the dependent views before this cycle, but `InterpreterInsertQuery::execute`
    /// has just resolved the view chain again. If the last view was dropped or detached in between,
    /// the chain ends in a `NullSinkToStorage`: the polled messages would be discarded and then
    /// acknowledged below, so they would be lost. Inspect the dependencies captured by the resolved
    /// chain itself rather than the catalog: a view re-attached after `execute` is visible in the
    /// catalog but is not a part of this chain. The chain keeps the resolved storages alive, so a
    /// view removed after this point still receives (or rejects) the blocks.
    const auto & insert_dependencies = block_io.pipeline.getResources().insert_dependencies_holders;
    const bool chain_has_views = std::any_of(
        insert_dependencies.begin(),
        insert_dependencies.end(),
        [](const auto & dependencies) { return dependencies && dependencies->isViewsInvolved(); });
    if (!chain_has_views)
    {
        LOG_DEBUG(log, "The dependent views of {} were dropped or detached while the streaming cycle was being prepared, skipping it", table_id.getNameForLogs());
        return true;
    }

    /// Parse the messages with the rights of the table's `SQL SECURITY`; the insert into the views keeps using `pulsar_context`.
    auto parsing_context = makeParsingContext(pulsar_context, *metadata_snapshot);
    /// Pin the format settings to the engine context, so the definer's profile cannot change how the data is parsed.
    const auto parsing_format_settings = makeParsingFormatSettings(pulsar_context, *metadata_snapshot);

    // Create a stream for each consumer and join them in a union stream
    std::vector<std::shared_ptr<PulsarSource>> sources;
    Pipes pipes;

    sources.reserve(stream_count);
    pipes.reserve(stream_count);
    for (size_t i = 0; i < stream_count; ++i)
    {
        Poco::Timespan max_execution_time = (*pulsar_settings)[PulsarSetting::pulsar_flush_interval_ms].changed
            ? (*pulsar_settings)[PulsarSetting::pulsar_flush_interval_ms]
            : getContext()->getSettingsRef()[Setting::stream_flush_interval_ms];

        auto source = std::make_shared<PulsarSource>(
            *this,
            storage_snapshot,
            parsing_context,
            block_io.pipeline.getHeader().getNames(),
            block_size,
            log,
            max_execution_time.totalMilliseconds(),
            /* commit_in_suffix */ false,
            cycle_epoch,
            /* direct_reader */ false,
            views_changed);
        source->setParsingFormatSettings(parsing_format_settings);
        sources.emplace_back(source);
        pipes.emplace_back(source);
    }

    auto pipe = Pipe::unitePipes(std::move(pipes));

    block_io.pipeline.complete(std::move(pipe));

    block_io.pipeline.setNumThreads(stream_count);
    block_io.pipeline.setConcurrencyControl(pulsar_context->getSettingsRef()[Setting::use_concurrency_control]);

    std::atomic_size_t rows = 0;
    block_io.pipeline.setProgressCallback([&](const Progress & progress) { rows += progress.read_rows.load(); });
    CompletedPipelineExecutor executor(block_io.pipeline);
    try
    {
        executor.execute();
    }
    catch (...)
    {
        /// The blocks were not written: give up the polled messages instead of acknowledging
        /// them, so that they are delivered again, to keep at-least-once delivery.
        for (auto & source : sources)
            source->rollback();
        throw;
    }

    LOG_TRACE(log, "Processed messages: {}", rows.load());

    /// The pipeline finished successfully, so the blocks that the sources returned are written to the views
    /// and their messages can be acknowledged. This holds after `SYSTEM STOP/CANCEL` as well: a source that
    /// noticed the cancellation returned no block and has already given up its messages, so
    /// it has nothing to acknowledge, while a block that was already on its way to the views is committed,
    /// as for the other streaming engines, rather than written and then delivered once more.
    bool some_stream_is_stalled = false;
    for (auto & source : sources)
    {
        some_stream_is_stalled = some_stream_is_stalled || source->isStalled();
        source->commit();
    }

    return some_stream_is_stalled;
}


/// The settings of a `Pulsar` table with `changes` applied, with the values of the format settings the engine sets itself
/// (`StoragePulsar::addSettings`): it skips unknown fields unless the table states otherwise, and always disables the
/// parser's own error allowance, whatever the table states: `PulsarSource` counts the broken messages of a block against
/// `pulsar_skip_broken_messages`.
static SettingDescriptions enumeratePulsarSettings(ContextPtr context, const SettingsChanges & changes)
{
    auto settings = enumerateStreamingEngineDefaults<PulsarSettings>(context, changes);
    for (auto & setting : settings)
    {
        if (setting.name == "input_format_skip_unknown_fields")
        {
            if (changes.tryGet(setting.name))
                continue;
            setting.value = "1";
        }
        else if (setting.name == "input_format_allow_errors_num" || setting.name == "input_format_allow_errors_ratio")
        {
            setting.value = "0";
            setting.readonly = true;
            setting.comment += " A `Pulsar` table uses `pulsar_skip_broken_messages` instead.";
        }
        else
            continue;
        setting.changed = true;
        setting.set_by_engine = true;
    }
    return settings;
}

namespace
{

SecretArgumentsSpec pulsarSecretArguments()
{
    return {.destination_keys = {"pulsar_service_url"}};
}

}

void registerStoragePulsar(StorageFactory & factory);
void registerStoragePulsar(StorageFactory & factory)
{
    auto creator_fn = [](const StorageFactory::Arguments & args)
    {
        const bool is_fresh_definition = isFreshDefinition(args.mode);

        /// Existing tables must load on server startup and short ATTACH must keep working
        /// regardless of the current value of the setting. A full ATTACH supplies a new
        /// engine definition and is therefore gated exactly like CREATE.
        if (is_fresh_definition
            && !args.getLocalContext()->getSettingsRef()[Setting::enable_pulsar])
        {
            throw Exception(
                ErrorCodes::SUPPORT_IS_DISABLED,
                "Experimental Pulsar table engine is not enabled (the setting `enable_pulsar`)");
        }

        auto pulsar_settings = std::make_unique<PulsarSettings>();

        /// The settings of the table whose value was unfolded from the `{database}` and `{table}` macros
        /// and stored in the definition (see below). The rest of the definition is the same for all of them.
        static constexpr std::string_view broker_identity_setting_names[]
            = {"pulsar_service_url", "pulsar_topic_list", "pulsar_group_name", "pulsar_schema"};

        auto expand_table_macros = [&](const String & value)
        {
            const auto macros = args.getContext()->getMacros();
            Macros::MacroExpansionInfo info;
            /// NOTE: it's not recursive
            info.expand_special_macros_only = true;
            info.table_id = args.table_id;
            info.table_id.uuid = UUIDHelpers::Nil;
            auto expanded = macros->expand(value, info);
            if (!expanded.contains('{'))
                return expanded;

            /// `{database}` and `{table}` may also be reached through a macro from the server configuration.
            /// Then the whole value is stored expanded, because its broker identity depends on the names of the
            /// table, which may change while the table is detached (for example, by `RENAME DATABASE`).
            Macros::MacroExpansionInfo full_info{.table_id = args.table_id};
            auto fully_expanded = macros->expand(expanded, full_info);
            if (full_info.expanded_database || full_info.expanded_table)
                return fully_expanded;
            return expanded;
        };

        /// A repeated setting is applied in order, so its last occurrence wins, while `SettingsChanges::setSetting`
        /// (which stores the unfolded value below) replaces the first one. The stored definition would then keep
        /// the macros in the effective occurrence, and a renamed table would move to another topic or subscription
        /// on the next load. The settings that identify the broker side of the table must be unambiguous.
        if (is_fresh_definition && args.storage_def->settings)
        {
            for (const auto & setting_name : broker_identity_setting_names)
            {
                const auto occurrences = std::ranges::count_if(
                    args.storage_def->settings->changes, [&](const SettingChange & change) { return change.name == setting_name; });
                if (occurrences > 1)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "The setting `{}` is specified {} times in the definition of the `Pulsar` table, it must be specified once",
                        setting_name,
                        occurrences);
            }
        }

        String named_collection_name;
        String definer_key_from_named_collection;
        auto named_collection = tryGetNamedCollectionWithOverrides(
            args.engine_args, args.getLocalContext(), pulsarSecretArguments(), true, nullptr, &args.table_id);
        if (named_collection)
        {
            /// `SETTINGS` of the table are applied on top of the collection, so they are overrides of its keys:
            /// a key that is `NOT OVERRIDABLE` can not be replaced, and replacing a stored key requires
            /// `SHOW NAMED COLLECTIONS SECRETS`, as for the other broker engines. The only exception is the value of
            /// a collection key unfolded from the table macros, which this function stores in the definition itself
            /// (see below), so that the definition stays loadable. A fresh definition (`CREATE` or a full `ATTACH`)
            /// may carry it only with the names of this table. A replayed one keeps the names the table had when
            /// it was created, so it may differ after a `RENAME`. A replayed definition is recognized by the macros
            /// in the collection value alone, independently of their current expansion: a macro from the server
            /// configuration may be changed so that it no longer reaches `{database}` or `{table}`, while the value
            /// stored when the table was created stays frozen.
            if (args.storage_def->settings)
            {
                const bool is_replayed_definition = isReplayedTableDefinition(args.mode, args.query, args.getLocalContext());
                for (const auto & change : args.storage_def->settings->changes)
                {
                    const bool is_broker_identity_setting
                        = std::ranges::find(broker_identity_setting_names, change.name) != std::end(broker_identity_setting_names);
                    if (is_broker_identity_setting && named_collection->has(change.name)
                        && change.value.getType() == Field::Types::String)
                    {
                        const auto stored_value = named_collection->get<String>(change.name);
                        if (is_replayed_definition)
                        {
                            if (stored_value.contains('{'))
                                continue;
                        }
                        else
                        {
                            const auto expanded_value = expand_table_macros(stored_value);
                            if (expanded_value != stored_value && change.value.safeGet<String>() == expanded_value)
                                continue;
                        }
                    }
                    checkNamedCollectionOverride(*named_collection, change.name, args.getLocalContext(), pulsarSecretArguments());
                }
            }
            pulsar_settings->loadFromNamedCollection(named_collection);
            named_collection_name = named_collection->getName();
            definer_key_from_named_collection = StreamingSQLSecurity::findKeyFromNamedCollection(
                *named_collection, *args.storage_def, {"pulsar_service_url", "pulsar_topic_list", "pulsar_format"});
        }
        else if (!args.storage_def->settings)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Pulsar engine must have settings");

        if (args.storage_def->settings)
            pulsar_settings->loadFromQuery(*args.storage_def);

        if (!(*pulsar_settings)[PulsarSetting::pulsar_service_url].changed)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "You must specify `pulsar_service_url` setting");

        /// Unfold the `{database}` and `{table}` macros for a fresh definition (`CREATE` or a full `ATTACH`)
        /// and store the result in the definition. Otherwise a renamed table would expand them to the new
        /// name on the next load, silently switching to another topic or subscription (and replaying the backlog).
        if (is_fresh_definition)
        {
            const std::pair<const char *, const PulsarSettingsString *> broker_identity_settings[] = {
                {"pulsar_service_url", &PulsarSetting::pulsar_service_url},
                {"pulsar_topic_list", &PulsarSetting::pulsar_topic_list},
                {"pulsar_group_name", &PulsarSetting::pulsar_group_name},
                {"pulsar_schema", &PulsarSetting::pulsar_schema},
            };
            static_assert(std::size(broker_identity_settings) == std::size(broker_identity_setting_names));
            for (const auto & [setting_name, setting] : broker_identity_settings)
            {
                auto & field = (*pulsar_settings)[*setting];
                const String value = field.value;
                const auto expanded = expand_table_macros(value);
                if (expanded == value)
                    continue;

                field = expanded;
                if (!args.storage_def->settings)
                {
                    auto settings_ast = make_intrusive<ASTSetQuery>();
                    settings_ast->is_standalone = false;
                    args.storage_def->set(args.storage_def->settings, settings_ast);
                }
                args.storage_def->settings->changes.setSetting(setting_name, expanded);
            }
        }

        /// Validate the address the server is about to dial against `remote_url_allow_hosts`.
        /// Unconditionally - for an `ATTACH` too, so that a table created before the allowlist was
        /// tightened cannot keep connecting to a host that is no longer allowed.
        Macros::MacroExpansionInfo macros_info{.table_id = args.table_id};
        checkServiceURLIsAllowed(
            args.getContext()->getMacros()->expand((*pulsar_settings)[PulsarSetting::pulsar_service_url].value, macros_info),
            args.getContext());

        /// `PulsarSource` parses messages without evaluating column expressions, so a `DEFAULT`
        /// expression would silently be replaced by the type default for a missing field.
        /// Allow only ordinary columns without an expression and `ALIAS` columns, like `Kafka` does.
        if (is_fresh_definition)
        {
            for (const auto & column : args.columns)
            {
                const auto & default_desc = column.default_desc;
                const bool supported = default_desc.kind == ColumnDefaultKind::Alias
                    || (default_desc.kind == ColumnDefaultKind::Default && !default_desc.expression);
                if (!supported)
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "The `Pulsar` table engine doesn't support DEFAULT/MATERIALIZED/EPHEMERAL expressions for columns, "
                        "but column `{}` has one",
                        column.name);
            }
        }

        /// The parser's own error allowance would be reset after every message and could skip any number
        /// of broken messages in a block, so `PulsarSource` ignores it and uses `pulsar_skip_broken_messages`.
        if (is_fresh_definition)
        {
            for (const auto & change : pulsar_settings->getFormatSettings())
            {
                if ((change.name == "input_format_allow_errors_num" || change.name == "input_format_allow_errors_ratio")
                    && !change.value.isNull() && change.value != Field{UInt64{0}} && change.value != Field{Float64{0}})
                    throw Exception(
                        ErrorCodes::BAD_ARGUMENTS,
                        "The setting `{}` is not supported by the `Pulsar` table engine, use `pulsar_skip_broken_messages` instead",
                        change.name);
            }
        }

        if (!(*pulsar_settings)[PulsarSetting::pulsar_group_name].changed)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "You must specify `pulsar_group_name` setting");

        if (!(*pulsar_settings)[PulsarSetting::pulsar_format].changed)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "You must specify `pulsar_format` setting");

        if (!(*pulsar_settings)[PulsarSetting::pulsar_topic_list].changed)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "You must specify `pulsar_topic_list` setting");

        /// A table with zero consumers could never consume anything, and `num_consumers`
        /// is used as a divisor in `getMaxBlockSize`.
        if ((*pulsar_settings)[PulsarSetting::pulsar_num_consumers].value < 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The setting `pulsar_num_consumers` must be at least 1");

        /// An unreasonably large value would make CREATE / ATTACH open that many consumers eagerly
        /// (and anything above INT_MAX would overflow the semaphore capacity), so cap it the same
        /// way as `kafka_num_consumers`. The limit depends on the local CPU count, so a definition
        /// read back from metadata may have been accepted on a bigger server. Validate only
        /// a freshly introduced one, so existing tables stay loadable.
        const auto max_consumers = std::max<UInt64>(getNumberOfCPUCoresToUse(), 16);
        if (is_fresh_definition && (*pulsar_settings)[PulsarSetting::pulsar_num_consumers].value > max_consumers)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "The setting `pulsar_num_consumers` can not be bigger than {}. "
                "A single consumer can read any number of topics and partitions. "
                "Extra consumers are relatively expensive, "
                "and using a lot of them can lead to high memory and CPU usage",
                max_consumers);

        /// A zero block size would stop `PulsarSource` after its first (empty) loop iteration,
        /// and a zero poll batch size would make `batchReceive` return no messages.
        if ((*pulsar_settings)[PulsarSetting::pulsar_max_block_size].changed
            && (*pulsar_settings)[PulsarSetting::pulsar_max_block_size].value < 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The setting `pulsar_max_block_size` must be at least 1");

        if ((*pulsar_settings)[PulsarSetting::pulsar_poll_max_batch_size].changed
            && (*pulsar_settings)[PulsarSetting::pulsar_poll_max_batch_size].value < 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The setting `pulsar_poll_max_batch_size` must be at least 1");

        constexpr auto max_pulsar_batch_size = static_cast<UInt64>(std::numeric_limits<int>::max());
        if ((*pulsar_settings)[PulsarSetting::pulsar_max_block_size].value > max_pulsar_batch_size)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The setting `pulsar_max_block_size` must not exceed {}", max_pulsar_batch_size);

        if ((*pulsar_settings)[PulsarSetting::pulsar_poll_max_batch_size].value > max_pulsar_batch_size)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The setting `pulsar_poll_max_batch_size` must not exceed {}", max_pulsar_batch_size);

        /// `MessageQueueSink` advances the row only inside the per-message loop, so a zero limit
        /// would make an `INSERT` into a row-based format spin without ever consuming a row.
        if ((*pulsar_settings)[PulsarSetting::pulsar_max_rows_per_message].value < 1)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The setting `pulsar_max_rows_per_message` must be at least 1");

        /// `batchReceive` arms its timer only for a positive timeout: with a zero one it waits for a full
        /// batch, so on an idle topic neither cancellation nor table shutdown could interrupt it.
        /// `createConsumer` re-checks the effective value for definitions loaded from metadata.
        if (is_fresh_definition)
        {
            const auto & poll_timeout = (*pulsar_settings)[PulsarSetting::pulsar_poll_timeout_ms];
            const auto effective_poll_timeout_ms = poll_timeout.changed
                ? poll_timeout.totalMilliseconds()
                : args.getContext()->getSettingsRef()[Setting::stream_poll_timeout_ms].totalMilliseconds();
            if (effective_poll_timeout_ms == 0)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "The setting `pulsar_poll_timeout_ms` (or the inherited `stream_poll_timeout_ms`) must be positive");
        }

        parseSubscriptionInitialPosition((*pulsar_settings)[PulsarSetting::pulsar_subscription_initial_position].value);

        /// The mode is accepted by the generic `StreamingHandleErrorMode` parser but not implemented
        /// by this engine, so reject any freshly supplied definition (CREATE or full ATTACH) up front
        /// instead of failing on the first broken message.
        if (is_fresh_definition
            && (*pulsar_settings)[PulsarSetting::pulsar_handle_error_mode] == StreamingHandleErrorMode::DEAD_LETTER_QUEUE)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "`dead_letter_queue` mode of `pulsar_handle_error_mode` is not supported by the table engine");

        /// A schema query of `format_schema_source = 'query'` runs as the definer; block it when it comes from the collection.
        if (named_collection && definer_key_from_named_collection.empty())
            definer_key_from_named_collection = StreamingSQLSecurity::findSchemaKeyFromNamedCollection(
                *named_collection, *args.storage_def, "pulsar_schema");

        StreamingSQLSecurity::checkDefinerNotFromNamedCollection(
            args.query, args.mode, named_collection_name, definer_key_from_named_collection);
        auto storage = std::make_shared<StoragePulsar>(
            args.table_id, args.getContext(), args.columns, args.comment, std::move(pulsar_settings), args.mode);
        storage->setDefinerKeyFromNamedCollection(named_collection_name, definer_key_from_named_collection);
        return storage;
    };

    factory.registerStorage(
        "Pulsar",
        creator_fn,
        pulsarSecretArguments(),
        StorageFactory::StorageFeatures{
            .supports_settings = true,
            .parses_background_data_as_definer = true,
            .source_access_type = AccessTypeObjects::Source::PULSAR,
            .named_collection_argument = true,
            .has_builtin_setting_fn = PulsarSettings::hasBuiltin,
            .enumerate_engine_settings_fn = enumeratePulsarSettings,
            /// A table that does not state them takes the server's `max_insert_block_size`, `max_block_size`,
            /// `stream_poll_timeout_ms` and `stream_flush_interval_ms`.
            .is_inherited_setting_fn = [](std::string_view name)
            {
                static constexpr std::string_view names[] = {
                    "pulsar_max_block_size", "pulsar_poll_max_batch_size", "pulsar_poll_timeout_ms", "pulsar_flush_interval_ms"};
                return std::ranges::find(names, name) != std::end(names);
            },
        },
        Documentation{
            .description = R"DOCS_MD(
This engine allows integrating ClickHouse with [Apache Pulsar](https://pulsar.apache.org/).

`Pulsar` lets you:

- Subscribe to one or more Pulsar topics and publish to a single Pulsar topic (`INSERT` is supported only for tables with exactly one topic).
- Process new messages as they become available.

The engine is experimental. To create a table with it, the setting `enable_pulsar` must be enabled.

## Creating a table {#creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name [ON CLUSTER cluster]
(
    name1 [type1] [ALIAS expr1],
    name2 [type2] [ALIAS expr2],
    ...
) ENGINE = Pulsar SETTINGS
    pulsar_service_url = 'pulsar://host:port',
    pulsar_topic_list = 'topic1,topic2,...',
    pulsar_group_name = 'group_name',
    pulsar_format = 'data_format'[,]
    [pulsar_schema = '',]
    [pulsar_num_consumers = N,]
    [pulsar_max_block_size = N,]
    [pulsar_skip_broken_messages = N,]
    [pulsar_poll_timeout_ms = N,]
    [pulsar_poll_max_batch_size = N,]
    [pulsar_flush_interval_ms = N,]
    [pulsar_handle_error_mode = 'default',]
    [pulsar_max_rows_per_message = 1,]
    [pulsar_commit_on_select = false,]
    [pulsar_subscription_initial_position = 'earliest']
```

Required parameters:

- `pulsar_service_url` – The Pulsar binary-protocol broker URL, for example, `pulsar://localhost:6650` or `pulsar+ssl://localhost:6651`. Several brokers can be listed as `pulsar://host1:6650,host2:6650`. Every listed host must be allowed by the [remote_url_allow_hosts](/operations/server-configuration-parameters/settings#remote_url_allow_hosts) server setting, otherwise the table is not created and `UNACCEPTABLE_URL` is thrown. The allowlist also constrains every broker address the client later learns from lookup responses: a connection to a host outside the allowlist is rejected and logged.
- `pulsar_group_name` – The subscription name. All consumers sharing the same group name belong to the same subscription.
- `pulsar_format` – Message format. Uses the same notation as the SQL `FORMAT` function, such as `JSONEachRow`. For more information, see the [Formats](/reference/formats/index) section.
- `pulsar_topic_list` – A comma-separated list of Pulsar topics to consume from. Writing via `INSERT` is supported only when the list contains exactly one topic; an `INSERT` into a table with multiple topics throws `NOT_IMPLEMENTED`.

Optional parameters:

- `pulsar_schema` – Parameter that must be used if the format requires a schema definition. For example, [Cap'n Proto](https://capnproto.org/) requires the path to the schema file and the name of the root `schema.capnp:Message` object.
- `pulsar_num_consumers` – The number of consumers per table. Default: `1`. Specify more consumers if the throughput of one consumer is insufficient. The value can not exceed the number of CPU cores (but at least `16` is always allowed).
- `pulsar_max_block_size` – The maximum batch size (in messages) for a poll. Default: `max(1, max_insert_block_size / pulsar_num_consumers)`. A block ends only at the boundary of a batch of the producer, so it can exceed this size by less than one such batch: the broker takes an acknowledgement only for a whole batch.
- `pulsar_skip_broken_messages` – Parser tolerance to schema-incompatible messages per block. Default: `0`. If `pulsar_skip_broken_messages = N` then the engine skips up to *N* Pulsar messages that cannot be parsed in each block (a message equals a row of data); a skipped message is dropped as a whole and is acknowledged together with the block. One more broken message in the same block fails the block, and its messages are not acknowledged.
- `pulsar_poll_timeout_ms` – Timeout for a single poll from Pulsar. Default: [stream_poll_timeout_ms](/reference/settings/session-settings/stream#stream_poll_timeout_ms).
- `pulsar_poll_max_batch_size` – The maximum number of messages to be polled in a single Pulsar poll. Default: [max_block_size](/reference/settings/session-settings/max-block-size#max_block_size).
- `pulsar_flush_interval_ms` – Timeout for flushing data read from Pulsar. When it expires, the messages read so far are flushed, even if a poll is still waiting for more. Default: [stream_flush_interval_ms](/reference/settings/session-settings/stream#stream_flush_interval_ms).
- `pulsar_handle_error_mode` – How to handle errors for the Pulsar engine. Possible values: `default` (the exception will be thrown if we fail to parse a message), `stream` (the exception message and raw message will be saved in the virtual columns `_error` and `_raw_message`).
- `pulsar_max_rows_per_message` – The maximum number of rows written in one Pulsar message for row-based formats. Default: `1`.
- `pulsar_commit_on_select` – Acknowledge polled messages when a direct `SELECT` query is made from the table. Default: `false`.
- `pulsar_subscription_initial_position` – Where a subscription that does not exist yet starts reading: `earliest` (the whole backlog of the topics) or `latest` (only messages published after the subscription is created). It has no effect when the subscription named by `pulsar_group_name` already exists on the broker. Default: `earliest`.

## Description {#description}

`SELECT` is not particularly useful for reading messages (except for debugging). Messages are acknowledged after a direct `SELECT` only when `pulsar_commit_on_select = true`; otherwise they can be read again. It is more practical to create real-time threads using [materialized views](/reference/statements/create/view). To do this:

1. Use the engine to create a Pulsar consumer and consider it a data stream.
2. Create a table with the desired structure.
3. Create a materialized view that converts data from the engine and puts it into a previously created table.

When the `MATERIALIZED VIEW` joins the engine, it starts collecting data in the background. This allows you to continually receive messages from Pulsar and convert them to the required format using `SELECT`.
One Pulsar table can have as many materialized views as you like; they do not read data from the table directly, but receive new records (in blocks). This way you can write to several tables with different detail levels (with grouping - aggregation and without).

Example:

```sql
CREATE TABLE queue
(
    key UInt64,
    value UInt64
) ENGINE = Pulsar
  SETTINGS pulsar_service_url = 'pulsar://localhost:6650',
           pulsar_topic_list = 'topic1',
           pulsar_group_name = 'group1',
           pulsar_format = 'JSONEachRow';

CREATE TABLE daily
(
    key UInt64,
    value UInt64
) ENGINE = MergeTree() ORDER BY key;

CREATE MATERIALIZED VIEW consumer TO daily
    AS SELECT key, value FROM queue;

SELECT key, value FROM daily ORDER BY key;
```

To stop receiving streamed data or to change the conversion logic, detach the materialized view:

```sql
DETACH TABLE consumer;
ATTACH TABLE consumer;
```

Detaching or dropping the materialized view does not wait for a poll in progress, however long `pulsar_poll_timeout_ms` is: the engine stops waiting for more messages, writes the messages it has already read, and releases the view.

While the server setting `message_queue_disable_insertion` or `disable_insertion_and_mutation` is enabled, the table does not subscribe to its topics: nothing is streamed to materialized views, and a direct `SELECT` is rejected. `INSERT` works as usual.

## Virtual columns {#virtual-columns}

- `_topic` – Pulsar topic. Data type: `LowCardinality(String)`.
- `_ordering_key` – The ordering key of the message. Data type: `String`.
- `_partition_key` – The partition key of the message. Data type: `String`.
- `_timestamp` – The event timestamp of the message; `NULL` when the producer did not set it. Data type: `Nullable(DateTime)`.
- `_timestamp_ms` – The event timestamp of the message in milliseconds; `NULL` when the producer did not set it. Data type: `Nullable(DateTime64(3))`.

Additional virtual columns when `pulsar_handle_error_mode = 'stream'`:

- `_raw_message` – Raw message that could not be parsed successfully. Data type: `String`.
- `_error` – Exception message happened during failed parsing. Data type: `String`.

Note: `_raw_message` and `_error` virtual columns are filled only in case of an exception during parsing; they are always empty when the message was parsed successfully.

)DOCS_MD" + StreamingSQLSecurity::documentation("Pulsar(...)") + R"DOCS_MD(## Data durability {#data-durability}

The `Pulsar` engine can silently lose already-consumed rows if the OS page cache is discarded before the inserted data is written to disk. After a batch is pushed to the dependent materialized views, the consumer acknowledges those messages, which lets the subscription advance past them. The inserted rows, however, are only durable once the target part is fsynced, which does not happen synchronously by default (`fsync_after_insert = 0`). If the page cache is lost after the acknowledgement but before the target part is fsynced, the messages are no longer redelivered to the subscription, so the rows are lost with no error and `count()` is simply smaller. A plain process kill does not expose this, because the kernel keeps the page cache and eventually writes it back. A loss of the page cache does expose it; examples are a device-level power loss and an unclean host or kernel reset.

For the recommended materialized-view consumption path (the acknowledgement is sent only after the whole insert pipeline finishes), setting `fsync_after_insert = 1` (and `fsync_part_directory = 1`) on the target `MergeTree` tables makes the inserted parts durable before the acknowledgement is sent, which narrows this window substantially. The setting must be enabled on every `MergeTree` table the batch is inserted into, including cascaded materialized-view targets; any such table left at the default can still lose its part. Asynchronous intermediaries do not gain durability from this setting alone: for example a `Distributed` target inserts in the background when `distributed_foreground_insert = 0`, which is the default outside ClickHouse Cloud, so it needs its own durability settings or synchronous insertion. This mitigation also does not apply to a direct `INSERT ... SELECT ... FROM <pulsar_table>` with `pulsar_commit_on_select = 1`, where messages are acknowledged when the read reaches its end rather than after the destination has written a durable part.
)DOCS_MD",
            .syntax
            = "ENGINE = Pulsar() SETTINGS pulsar_service_url = 'pulsar://host:port', pulsar_topic_list = 'topic', pulsar_group_name = "
              "'group', pulsar_format = 'format', ...",
            .related = {"Kafka", "NATS", "RabbitMQ"}});
}

}
