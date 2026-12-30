#include <algorithm>
#include <Core/BackgroundSchedulePool.h>
#include <Core/Settings.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypeNullable.h>
#include <DataTypes/DataTypeString.h>
#include <Databases/LoadingStrictnessLevel.h>
#include <Interpreters/Context.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/ExpressionActions.h>
#include <Interpreters/FunctionSecretArgumentsFinder.h>
#include <Interpreters/InterpreterInsertQuery.h>
#include <Interpreters/InterpreterSelectQuery.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTExpressionList.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTSetQuery.h>
#include <Storages/NATS/NATS_fwd.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/ReadFromPreparedSource.h>
#include <Processors/Transforms/ExpressionTransform.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Storages/MessageQueueSink.h>
#include <Storages/NATS/NATSCoreConsumer.h>
#include <Storages/NATS/NATSCoreProducer.h>
#include <Storages/NATS/NATSJetStreamConsumer.h>
#include <Storages/NATS/NATSJetStreamProducer.h>
#include <Storages/NATS/NATSConnection.h>
#include <Storages/NATS/NATSSettings.h>
#include <Storages/NATS/NATSSource.h>
#include <Storages/NATS/StorageNATS.h>
#include <Storages/NATS/NATSStreamSource.h>
#include <Storages/NamedCollectionsHelpers.h>
#include <Storages/StorageFactory.h>
#include <Storages/StorageMaterializedView.h>
#include <Storages/StreamingSQLSecurity.h>
#include <boost/algorithm/string/split.hpp>
#include <boost/algorithm/string/trim.hpp>
#include <Poco/Util/AbstractConfiguration.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/HiddenSecret.h>
#include <Common/Macros.h>
#include <Common/NamedCollections/NamedCollectionsFactory.h>
#include <Common/RemoteHostFilter.h>
#include <Common/StringUtils.h>
#include <Common/ThreadPool.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>

namespace DB
{
namespace Setting
{
extern const SettingsMilliseconds stream_poll_timeout_ms;
extern const SettingsNonZeroUInt64 max_insert_block_size;
extern const SettingsMilliseconds rabbitmq_max_wait_ms;
extern const SettingsMilliseconds stream_flush_interval_ms;
extern const SettingsBool stream_like_engine_allow_direct_select;
extern const SettingsString stream_like_engine_insert_queue;
}

namespace NATSSetting
{
extern const NATSSettingsSecretString nats_credentials;
extern const NATSSettingsString nats_credential_file;
extern const NATSSettingsString nats_ca_file;
extern const NATSSettingsString nats_client_cert_file;
extern const NATSSettingsString nats_client_key_file;
extern const NATSSettingsMilliseconds nats_flush_interval_ms;
extern const NATSSettingsBool nats_wait_for_flush_interval;
extern const NATSSettingsBool nats_commit_on_select;
extern const NATSSettingsString nats_format;
extern const NATSSettingsStreamingHandleErrorMode nats_handle_error_mode;
extern const NATSSettingsUInt64 nats_max_block_size;
extern const NATSSettingsUInt64 nats_max_rows_per_message;
extern const NATSSettingsString nats_consumer_name;
extern const NATSSettingsNonZeroUInt64 nats_num_consumers;
extern const NATSSettingsSecretString nats_password;
extern const NATSSettingsString nats_queue_group;
extern const NATSSettingsUInt64 nats_reconnect_wait;
extern const NATSSettingsString nats_schema;
extern const NATSSettingsBool nats_secure;
extern const NATSSettingsString nats_server_list;
extern const NATSSettingsUInt64 nats_skip_broken_messages;
extern const NATSSettingsUInt64 nats_startup_connect_tries;
extern const NATSSettingsString nats_subjects;
extern const NATSSettingsSecretString nats_token;
extern const NATSSettingsString nats_url;
extern const NATSSettingsString nats_stream;
extern const NATSSettingsString nats_username;
}

static const auto RESCHEDULE_MS = 500;
static constexpr size_t KEEPALIVE_DURING_STREAMING_MS = 200;
static const auto MAX_THREAD_WORK_DURATION_MS = 60000;


namespace ErrorCodes
{
extern const int NOT_IMPLEMENTED;
extern const int LOGICAL_ERROR;
extern const int BAD_ARGUMENTS;
extern const int NUMBER_OF_ARGUMENTS_DOESNT_MATCH;
extern const int CANNOT_CONNECT_NATS;
extern const int INVALID_STATE;
extern const int QUERY_NOT_ALLOWED;
}

namespace FailPoints
{
extern const char nats_pause_before_building_insert_pipeline[];
extern const char nats_pause_before_checking_direct_select_connection[];
}

namespace
{

/// Checks a NATS address against the remote host filter and returns the address rebuilt from its parsed
/// parts - the string to hand to the NATS client in place of the original value. The remote host filter must see
/// exactly the host and port the client will dial, so the value is not passed on as it was written: the
/// rebuilt address is `[scheme://][credentials@]host:port` with an explicit port, a form the client
/// re-parses to the same host and port.
///
/// The client (`NATSClient::ServerAddress::parse`) reads a URL of the form `[scheme://][user[:password]@]host[:port]`, splits the
/// credentials at the last `@`, allows a `/path` after the port, and connects to port 4222 when none is given. An address which such a
/// re-parse could read differently - a NUL, a `/`, an empty host, a character outside printable ASCII -
/// is rejected instead of repaired. Throws `UNACCEPTABLE_URL` for a host the filter does not allow and
/// `BAD_ARGUMENTS` for an address it cannot parse safely.
/// An address for an error message: the credentials are hidden with everything before them, since the
/// address may have no scheme or one that is not valid.
String addressForErrorMessage(const String & address)
{
    if (const auto at_sign = address.rfind('@'); at_sign != String::npos)
        return String(HIDDEN_SECRET) + address.substr(at_sign);
    return address;
}

String validateNATSAddress(const String & address, const RemoteHostFilter & remote_host_filter)
{
    if (address.contains('\0'))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "NATS address must not contain NUL characters");

    String host_and_port = address;

    String scheme;
    if (const auto scheme_end = host_and_port.find("://"); scheme_end != String::npos)
    {
        scheme = host_and_port.substr(0, scheme_end + strlen("://"));
        host_and_port = host_and_port.substr(scheme_end + strlen("://"));

        for (const char c : scheme.substr(0, scheme_end))
            if (!isAlphaASCII(c))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Invalid scheme in NATS address '{}'", addressForErrorMessage(address));
    }

    String credentials;
    if (const auto credentials_end = host_and_port.rfind('@'); credentials_end != String::npos)
    {
        credentials = host_and_port.substr(0, credentials_end + 1);
        host_and_port = host_and_port.substr(credentials_end + 1);

        /// The credentials are kept verbatim (a password may contain almost anything, including
        /// non-ASCII), only ASCII control characters (which include DEL) are rejected.
        for (const char c : credentials)
            if (isASCII(c) && !isPrintableASCII(c))
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Unexpected character in the credentials of NATS address '{}'", addressForErrorMessage(address));
    }

    String canonical = remote_host_filter.checkAndGetCanonicalHostAndPort(host_and_port, 4222, "NATS address");
    /// The canonical form has an IPv6 address without brackets (`2001:db8::1:4222`), which the client cannot read back:
    /// it needs `[2001:db8::1]:4222`.
    if (const auto colon = canonical.rfind(':'); colon != String::npos && !canonical.starts_with('[')
        && canonical.find(':') != colon)
        canonical = "[" + canonical.substr(0, colon) + "]" + canonical.substr(colon);
    return scheme + credentials + canonical;
}

}


StorageNATS::StorageNATS(
    const StorageID & table_id_,
    ContextPtr context_,
    const ColumnsDescription & columns_,
    const String & comment,
    std::unique_ptr<NATSSettings> nats_settings_,
    LoadingStrictnessLevel mode,
    bool authentication_determined_by_table_,
    bool destination_from_server_config_,
    bool fresh_definition_)
    : IStreamingStorage(table_id_)
    , WithContext(context_->getGlobalContext())
    , nats_settings(std::move(nats_settings_))
    , subjects(parseList(getContext()->getMacros()->expand((*nats_settings)[NATSSetting::nats_subjects]), ','))
    , format_name(getContext()->getMacros()->expand((*nats_settings)[NATSSetting::nats_format]))
    , schema_name(getContext()->getMacros()->expand((*nats_settings)[NATSSetting::nats_schema]))
    , num_consumers((*nats_settings)[NATSSetting::nats_num_consumers].value)
    , max_rows_per_message((*nats_settings)[NATSSetting::nats_max_rows_per_message])
    , log(getLogger("StorageNATS (" + table_id_.getFullTableName() + ")"))
    , semaphore(0, static_cast<int>(num_consumers))
    , throw_on_startup_failure(mode == LoadingStrictnessLevel::CREATE)
    , fresh_definition(fresh_definition_)
{
    if (fresh_definition
        && (subjects.empty() || std::any_of(subjects.begin(), subjects.end(), [](const String & s) { return s.empty(); })))
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Setting `nats_subjects` must contain at least one subject, and subjects must not be empty");
    }
    auto nats_username = getContext()->getMacros()->expand((*nats_settings)[NATSSetting::nats_username]);
    auto nats_password = getContext()->getMacros()->expand(String((*nats_settings)[NATSSetting::nats_password].value));
    auto nats_token = getContext()->getMacros()->expand(String((*nats_settings)[NATSSetting::nats_token].value));
    auto nats_credential_file = getContext()->getMacros()->expand((*nats_settings)[NATSSetting::nats_credential_file]);
    auto nats_credentials = getContext()->getMacros()->expand(String((*nats_settings)[NATSSetting::nats_credentials].value));
    auto nats_ca_file = getContext()->getMacros()->expand((*nats_settings)[NATSSetting::nats_ca_file]);
    auto nats_client_cert_file = getContext()->getMacros()->expand((*nats_settings)[NATSSetting::nats_client_cert_file]);
    auto nats_client_key_file = getContext()->getMacros()->expand((*nats_settings)[NATSSetting::nats_client_key_file]);

    /// The client sends every configured authentication method in the `CONNECT` frame, so a table
    /// authentication method must not be combined with the server-global fallback: inline
    /// credentials can be used with a query-supplied destination.
    /// The decision is made on provenance rather than on the resulting values. A query which
    /// clears the authentication a named collection carries - `nats_username = ''` - would
    /// otherwise resurrect the global fallback and send the global account to the destination it
    /// selected. `authentication_determined_by_table` says whether the table definition decided
    /// its authentication at all, in either direction, including clearing it.
    const bool has_table_authentication = authentication_determined_by_table_ || !nats_username.empty() || !nats_password.empty()
        || !nats_token.empty() || !nats_credential_file.empty() || !nats_credentials.empty();

    const bool use_global_credentials = !has_table_authentication && destination_from_server_config_;
    auto global_credential = [&](const char * key) { return getContext()->getConfigRefSlow().getString(key, ""); };
    const String global_username = use_global_credentials ? global_credential("nats.user") : "";
    const String global_password = use_global_credentials ? global_credential("nats.password") : "";
    const String global_token = use_global_credentials ? global_credential("nats.token") : "";
    const String global_credential_file = use_global_credentials ? global_credential("nats.credential_file") : "";

    if (!has_table_authentication && !destination_from_server_config_
        && std::ranges::any_of(
            std::array{"nats.user", "nats.password", "nats.token", "nats.credential_file"},
            [&](const char * key) { return !global_credential(key).empty(); }))
        LOG_WARNING(
            log,
            "The credentials of the `<nats>` section of the server configuration are not used by this table: they are used only by "
            "a table that takes `nats_url` or `nats_server_list` from a named collection defined in the server configuration file. "
            "Set the credentials of the table, or take its NATS server from such a named collection");

    configuration
        = {.url = getContext()->getMacros()->expand((*nats_settings)[NATSSetting::nats_url]),
           .servers = parseList(getContext()->getMacros()->expand((*nats_settings)[NATSSetting::nats_server_list]), ','),
           .username = nats_username.empty() ? global_username : nats_username,
           .password = SecretString(nats_password.empty() ? global_password : nats_password),
           .token = SecretString(nats_token.empty() ? global_token : nats_token),
           .credential_file = nats_credential_file.empty() ? global_credential_file : nats_credential_file,
           .credentials = SecretString(nats_credentials),
           .ca_file = nats_ca_file,
           .client_cert_file = nats_client_cert_file,
           .client_key_file = nats_client_key_file,
           .max_connect_tries = static_cast<UInt64>((*nats_settings)[NATSSetting::nats_startup_connect_tries].value),
           .reconnect_wait = static_cast<int>((*nats_settings)[NATSSetting::nats_reconnect_wait].value),
           .secure = (*nats_settings)[NATSSetting::nats_secure].value,
           /// The servers that the cluster advertises are checked by the same filter as the configured ones.
           .check_discovered_server = [weak_context = ContextWeakPtr(context_->getGlobalContext())](const String & address)
           {
               const auto context = weak_context.lock();
               if (!context)
                   throw Exception(ErrorCodes::CANNOT_CONNECT_NATS, "The server is shutting down");
               return validateNATSAddress(address, context->getRemoteHostFilter());
           }};

    const auto & remote_host_filter = context_->getRemoteHostFilter();
    if (!configuration.url.empty())
        configuration.url = validateNATSAddress(configuration.url, remote_host_filter);
    for (auto & server : configuration.servers)
        if (!server.empty())
            server = validateNATSAddress(server, remote_host_filter);

    if (configuration.client_cert_file.empty() != configuration.client_key_file.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Settings nats_client_cert_file and nats_client_key_file must be specified together");

    if (!configuration.secure && !(configuration.ca_file.empty() && configuration.client_cert_file.empty()))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "TLS certificates are specified for a NATS table without nats_secure");

    /// The files are checked for a definition the user supplies now, so an unusable one is reported
    /// before the table exists even on a server which never connects to the broker.
    if (fresh_definition && !(configuration.ca_file.empty() && configuration.client_cert_file.empty()))
        validateNATSCertificates(configuration);

    StorageInMemoryMetadata storage_metadata;
    storage_metadata.setColumns(columns_);
    storage_metadata.setComment(comment);
    storage_metadata.setVirtuals(createVirtuals((*nats_settings)[NATSSetting::nats_handle_error_mode]));
    setInMemoryMetadata(storage_metadata);

    nats_context = addSettings(getContext());
    nats_context->makeQueryContext();

    try
    {
        /// The server must be reachable with these credentials, so that a wrong definition is reported at once.
        /// The consumers connect themselves later.
        if (!getContext()->getMessageQueueDisableInsertion())
        {
            NATSConnection probe(configuration, log);
            connectWithRetries(probe);
        }
    }
    catch (...)
    {
        if (throw_on_startup_failure)
            throw;

        tryLogCurrentException(log);
    }

    streaming_task
        = getContext()->getMessageBrokerSchedulePool()->createTask(getStorageID(), "NATSStreamingTask", [this] { threadFunc(); });
    streaming_task->deactivate();

    initialize_consumers_task = getContext()->getMessageBrokerSchedulePool()->createTask(
        getStorageID(), "NATSInitializeConsumersTask", [this] { initializeConsumersFunc(); });
    initialize_consumers_task->deactivate();

    idle_consumers_task = getContext()->getMessageBrokerSchedulePool()->createTask(
        getStorageID(), "NATSIdleConsumersTask", [this] { idleConsumersFunc(); });
    idle_consumers_task->deactivate();

    reconnect_consumers_task = getContext()->getMessageBrokerSchedulePool()->createTask(
        getStorageID(), "NATSReconnectConsumersTask", [this] { reconnectConsumersFunc(); });
    reconnect_consumers_task->deactivate();
}
StorageNATS::~StorageNATS() = default;

VirtualColumnsDescription StorageNATS::createVirtuals(StreamingHandleErrorMode handle_error_mode)
{
    VirtualColumnsDescription desc;
    desc.addEphemeral("_subject", make_intrusive<DataTypeString>(), "", VirtualsMaterializationPlace::Reader);
    desc.addEphemeral(
        "_table", make_intrusive<DataTypeLowCardinality>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Reader);

    if (handle_error_mode == StreamingHandleErrorMode::STREAM)
    {
        desc.addEphemeral(
            "_raw_message",
            make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()),
            "",
            VirtualsMaterializationPlace::Reader);
        desc.addEphemeral(
            "_error", make_intrusive<DataTypeNullable>(make_intrusive<DataTypeString>()), "", VirtualsMaterializationPlace::Reader);
    }

    return desc;
}

Names StorageNATS::parseList(const String & list, char delim)
{
    Names result;
    if (list.empty())
        return result;
    boost::split(result, list, [delim](char c) { return c == delim; });
    for (String & key : result)
        boost::trim(key);

    return result;
}


String StorageNATS::getTableBasedName(String name, const StorageID & table_id)
{
    if (name.empty())
        return fmt::format("{}_{}", table_id.database_name, table_id.table_name);
    return fmt::format("{}_{}_{}", name, table_id.database_name, table_id.table_name);
}


ContextMutablePtr StorageNATS::addSettings(ContextPtr local_context) const
{
    auto modified_context = Context::createCopy(local_context);
    modified_context->setSetting("input_format_skip_unknown_fields", true);
    modified_context->setSetting("input_format_allow_errors_ratio", 0.);
    if ((*nats_settings)[NATSSetting::nats_handle_error_mode] == StreamingHandleErrorMode::DEFAULT)
        modified_context->setSetting("input_format_allow_errors_num", (*nats_settings)[NATSSetting::nats_skip_broken_messages].value);
    else if ((*nats_settings)[NATSSetting::nats_handle_error_mode] == StreamingHandleErrorMode::DEAD_LETTER_QUEUE)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "DEAD_LETTER_QUEUE is not supported by the table engine");
    else
        modified_context->setSetting("input_format_allow_errors_num", Field{0});

    /// Since we are reusing the same context for all queries executed simultaneously, we don't want to used shared `analyze_count`
    modified_context->setSetting("max_analyze_depth", Field{0});

    if (!schema_name.empty())
        modified_context->setSetting("format_schema", schema_name);

    /// check for non-nats-related settings
    modified_context->applySettingsChanges(nats_settings->getFormatSettings());

    /// It does not make sense to use auto detection here, since the format
    /// will be reset for each message, plus, auto detection takes CPU
    /// time.
    modified_context->setSetting("input_format_csv_detect_header", false);
    modified_context->setSetting("input_format_tsv_detect_header", false);
    modified_context->setSetting("input_format_custom_detect_header", false);

    return modified_context;
}


void StorageNATS::connectWithRetries(NATSConnection & connection) const
{
    const UInt64 tries = std::max<UInt64>(configuration.max_connect_tries, 1);
    for (UInt64 i = 0;; ++i)
    {
        try
        {
            connection.connect();
            return;
        }
        catch (...)
        {
            if (i + 1 >= tries)
                throw Exception(
                    ErrorCodes::CANNOT_CONNECT_NATS, "Cannot connect to NATS {}: {}", connectionInfoForLog(), getCurrentExceptionMessage(false));
            LOG_DEBUG(log, "Connect to {} attempt #{} failed: {}", connectionInfoForLog(), i + 1, getCurrentExceptionMessage(false));
        }
    }
}

String StorageNATS::connectionInfoForLog() const
{
    /// The addresses can contain credentials.
    return configuration.url.empty() ? "cluster: [hidden]" : "url: [hidden]";
}

void StorageNATS::initializeConsumersFunc()
{
    if (consumers_ready)
        return;

    createConsumers();

    if (const auto error = maintainIdleConsumers(); !error.empty())
    {
        /// Retried every `RESCHEDULE_MS`: the same error is not repeated in the log at the warning level.
        if (error != last_initialize_error)
            LOG_WARNING(log, "Cannot initialize consumers: {}", error);
        else
            LOG_TRACE(log, "Cannot initialize consumers: {}", error);
        last_initialize_error = error;
        initialize_consumers_task->scheduleAfter(RESCHEDULE_MS);
        return;
    }
    last_initialize_error.clear();

    size_t num_views = DatabaseCatalog::instance().getDependentViews(getStorageID()).size();
    if (num_views == 0)
    {
        /// A direct `SELECT` can hand a consumer back still subscribed after the last view is gone.
        /// A stopped or paused table must hold no subscription, see `threadFunc`.
        if (stream_control.isBlocked())
            unsubscribeHandedBackConsumers();

        stream_control.claimCycle(last_seen_refresh_epoch);
        initialize_consumers_task->scheduleAfter(RESCHEDULE_MS);
        return;
    }

    if (!subscribeConsumers())
    {
        /// The consumers that did subscribe would take messages (with core NATS, also from the other members of a queue
        /// group) while nothing streams them: they subscribe again together with the rest on the next attempt.
        unsubscribeConsumers(/* discard_unread */ false);
        initialize_consumers_task->scheduleAfter(RESCHEDULE_MS);
        return;
    }

    streaming_task->activateAndSchedule();
}

void StorageNATS::createConsumers()
{
    std::lock_guard setup_lock(consumers_setup_mutex);

    if (num_created_consumers != 0)
        return;

    for (size_t i = 0; i < num_consumers; ++i)
    {
        auto consumer = createConsumer();
        {
            std::lock_guard lock(created_consumers_mutex);
            created_consumers.push_back(consumer);
        }
        pushConsumer(consumer);
        ++num_created_consumers;
    }
}

bool StorageNATS::subscribeConsumers()
{
    std::lock_guard lock(consumers_mutex);
    size_t num_initialized = 0;
    for (auto & consumer : consumers)
    {
        auto consumer_lock = consumer->lockForUse();
        try
        {
            /// A consumer that is still subscribed (e.g. handed back by a direct `SELECT`) keeps its subscription
            /// and what it has received: replacing it would drop core NATS messages that cannot be delivered again.
            /// Only a consumer that lost its connection connects and subscribes again.
            if (consumer->isSubscriptionStale())
            {
                /// Handed back subscribed by a direct `SELECT` while the table had no views: what it received meanwhile
                /// is returned to the server (JetStream) or dropped (core NATS), as for any viewless table.
                consumer->finishAndReturnUnprocessed(INATSConsumer::SkippedMessages::Acknowledge);
                consumer->unsubscribe();
                consumer->discardUnreadCoreMessages();
                consumer->subscribe();
            }
            else if (consumer->needsResubscribe())
            {
                String error;
                if (!consumer->maintainConnection(error))
                    throw Exception(ErrorCodes::CANNOT_CONNECT_NATS, "Cannot connect to NATS {}: {}", connectionInfoForLog(), error);
            }
            else
            {
                consumer->subscribe();
            }
            ++num_initialized;
        }
        catch (...)
        {
            tryLogCurrentException(log);
            break;
        }
    }

    const bool are_consumers_initialized = num_initialized == num_created_consumers;
    if (are_consumers_initialized)
    {
        consumers_ready.store(true);
        subscription_stale.store(false);
    }

    return are_consumers_initialized;
}

String StorageNATS::maintainIdleConsumers()
{
    std::lock_guard lock(consumers_mutex);
    String first_error;
    for (auto & consumer : consumers)
    {
        auto consumer_lock = consumer->lockForUse();
        const bool was_subscribed = consumer->isSubscribed();
        String error;
        if (!consumer->maintainConnection(error) && first_error.empty())
            first_error = error;

        /// A consumer that could not subscribe again has to be subscribed by `subscribeConsumers`.
        if (was_subscribed && !consumer->isSubscribed())
            consumers_ready.store(false);
    }

    /// The consumers that sources hold are not checked: they are used.
    if (!consumers.empty())
        consumers_connected.store(first_error.empty());
    return first_error;
}

void StorageNATS::unsubscribeHandedBackConsumers()
{
    std::lock_guard lock(consumers_mutex);
    for (auto & consumer : consumers)
    {
        auto consumer_lock = consumer->lockForUse();
        if (!consumer->isSubscribed())
            continue;

        consumer->finishAndReturnUnprocessed(INATSConsumer::SkippedMessages::Acknowledge);
        consumer->unsubscribe();
        consumer->discardUnreadCoreMessages();
    }
}

void StorageNATS::unsubscribeConsumers(bool discard_unread)
{
    std::lock_guard lock(consumers_mutex);
    for (auto & consumer : consumers)
    {
        auto consumer_lock = consumer->lockForUse();
        consumer->finishAndReturnUnprocessed(INATSConsumer::SkippedMessages::Acknowledge);
        consumer->unsubscribe();
        if (discard_unread)
            consumer->discardUnreadCoreMessages();
    }

    consumers_ready.store(false);
}

std::vector<INATSConsumerPtr> StorageNATS::getCreatedConsumers()
{
    std::lock_guard lock(created_consumers_mutex);
    return created_consumers;
}

std::vector<NATSStreamConnectionPtr> StorageNATS::getStreamConnections()
{
    std::lock_guard lock(stream_connections_mutex);
    std::vector<NATSStreamConnectionPtr> result;
    std::erase_if(stream_connections, [&](const auto & weak)
    {
        auto connection = weak.lock();
        if (!connection)
            return true;
        result.push_back(std::move(connection));
        return false;
    });
    return result;
}

void StorageNATS::idleConsumersFunc()
{
    if (shutdown_called)
        return;
    /// Does not wait for anything: a consumer or a streaming read that is used or reconnecting is locked and skipped.
    for (const auto & consumer : getCreatedConsumers())
        consumer->keepAlive();
    for (const auto & connection : getStreamConnections())
        connection->keepAlive();
    idle_consumers_task->scheduleAfter(RESCHEDULE_MS);
}

void StorageNATS::reconnectConsumersFunc()
{
    if (shutdown_called)
        return;
    for (const auto & consumer : getCreatedConsumers())
        if (!consumer->reconnectIfNeeded())
            consumers_ready.store(false);
    reconnect_consumers_task->scheduleAfter(RESCHEDULE_MS);
}


/* Need to deactivate this way because otherwise might get a deadlock when first deactivate streaming task in shutdown and then
 * inside streaming task try to deactivate any other task
 */
void StorageNATS::deactivateTask(BackgroundSchedulePool::TaskHolder & task)
{
    std::unique_lock<std::mutex> lock(task_mutex, std::defer_lock);
    lock.lock();
    task->deactivate();
}


size_t StorageNATS::getMaxBlockSize() const
{
    return (*nats_settings)[NATSSetting::nats_max_block_size].changed
        ? (*nats_settings)[NATSSetting::nats_max_block_size].value
        : (getContext()->getSettingsRef()[Setting::max_insert_block_size].value / num_consumers);
}


void StorageNATS::readStream(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    const SelectQueryInfo & query_info,
    ContextPtr local_context)
{
    const auto & stream_settings = *query_info.table_expression_modifiers->getStreamSettings();
    if (stream_settings.time)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "WATERMARK and PROCTIME are not supported for STREAM from a table with engine NATS");
    if (stream_settings.window)
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "TUMBLE and HOP are not supported for STREAM from a table with engine NATS");

    /// A read with an empty block would never fetch a message and never finish.
    const size_t max_block_size = getMaxBlockSize();
    if (max_block_size == 0)
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
            "The block size of a table with engine NATS must not be zero for STREAM, check the setting `nats_max_block_size`");

    auto modified_context = addSettings(local_context);

    auto connection = std::make_shared<NATSStreamConnection>(configuration, log);
    {
        std::lock_guard lock(stream_connections_mutex);
        stream_connections.push_back(connection);
    }

    NATSStreamSource::Params params{
        .connection = std::move(connection),
        .stream_name = getStreamName(),
        .subjects = subjects,
        .format_name = format_name,
        .handle_error_mode = (*nats_settings)[NATSSetting::nats_handle_error_mode],
        .max_block_size = max_block_size,
        .poll_timeout_ms = std::max<size_t>(100, modified_context->getSettingsRef()[Setting::stream_poll_timeout_ms].totalMilliseconds()),
        .table_name = getStorageID().getTableName(),
    };

    auto source = std::make_shared<NATSStreamSource>(
        std::move(params), storage_snapshot, modified_context, column_names, stream_settings, log);
    /// `ReadFromStorageStep` keeps the query info with the `STREAM` modifiers, so that the planner recognizes
    /// an unbounded read (`hasUnboundedStream`) and builds a streaming plan for it. It also sets the storage limits.
    auto step = std::make_unique<ReadFromStorageStep>(Pipe(std::move(source)), shared_from_this(), modified_context, query_info);
    step->setStepDescription("Read from NATS STREAM");
    query_plan.addStep(std::move(step));
    query_plan.addInterpreterContext(modified_context);
}

void StorageNATS::read(
    QueryPlan & query_plan,
    const Names & column_names,
    const StorageSnapshotPtr & storage_snapshot,
    SelectQueryInfo & query_info,
    ContextPtr local_context,
    QueryProcessingStage::Enum /* processed_stage */,
    size_t /* max_block_size */,
    size_t /* num_streams */)
{
    if (query_info.isStream())
    {
        readStream(query_plan, column_names, storage_snapshot, query_info, local_context);
        return;
    }

    if (num_created_consumers == 0)
        throw Exception(ErrorCodes::CANNOT_CONNECT_NATS, "NATS consumers setup not finished. Connection might be not established");

    if (!local_context->getSettingsRef()[Setting::stream_like_engine_allow_direct_select])
        throw Exception(
            ErrorCodes::QUERY_NOT_ALLOWED,
            "Direct select is not allowed. To enable use setting `stream_like_engine_allow_direct_select`. Be aware that usually the read "
            "data is removed from the queue.");

    if (!DatabaseCatalog::instance().getDependentViews(getStorageID()).empty())
        throw Exception(ErrorCodes::QUERY_NOT_ALLOWED, "Cannot read from StorageNATS with attached materialized views");

    if (!getStreamName().empty() && getConsumerName().empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "To read from NATS jet stream, you must specify `nats_consumer_name` setting");

    auto sample_block = storage_snapshot->getSampleBlockForColumns(column_names);
    auto modified_context = addSettings(local_context);

    FailPointInjection::pauseFailPoint(FailPoints::nats_pause_before_checking_direct_select_connection);

    if (!consumers_connected)
        throw Exception(ErrorCodes::CANNOT_CONNECT_NATS, "No connection to {}", connectionInfoForLog());

    Pipes pipes;
    pipes.reserve(num_created_consumers);

    for (size_t i = 0; i < num_created_consumers; ++i)
    {
        auto nats_source = std::make_shared<NATSSource>(
            *this, storage_snapshot, modified_context, column_names, 1, (*nats_settings)[NATSSetting::nats_handle_error_mode]);
        nats_source->setCommitOnSelect((*nats_settings)[NATSSetting::nats_commit_on_select]);
        nats_source->setTimeLimit(modified_context->getSettingsRef()[Setting::rabbitmq_max_wait_ms]);
        nats_source->setWaitForFlushInterval(true);

        auto converting_dag = ActionsDAG::makeConvertingActions(
            nats_source->getPort().getHeader().getColumnsWithTypeAndName(),
            sample_block.getColumnsWithTypeAndName(),
            ActionsDAG::MatchColumnsMode::Name,
            local_context);

        auto converting = std::make_shared<ExpressionActions>(std::move(converting_dag));
        auto converting_transform = std::make_shared<ExpressionTransform>(nats_source->getPort().getSharedHeader(), std::move(converting));

        pipes.emplace_back(std::move(nats_source));
        pipes.back().addTransform(std::move(converting_transform));
    }

    LOG_DEBUG(log, "Starting reading {} streams", pipes.size());
    auto pipe = Pipe::unitePipes(std::move(pipes));

    if (pipe.empty())
    {
        auto header = storage_snapshot->getSampleBlockForColumns(column_names);
        InterpreterSelectQuery::addEmptySourceToQueryPlan(query_plan, header, query_info);
    }
    else
    {
        auto read_step = std::make_unique<ReadFromStorageStep>(std::move(pipe), shared_from_this(), local_context, query_info);
        query_plan.addStep(std::move(read_step));
        query_plan.addInterpreterContext(modified_context);
    }
}


SinkToStoragePtr
StorageNATS::write(const ASTPtr &, const StorageMetadataPtr & metadata_snapshot, ContextPtr local_context, bool /*async_insert*/)
{
    auto modified_context = addSettings(local_context);
    std::string subject = modified_context->getSettingsRef()[Setting::stream_like_engine_insert_queue].changed
        ? modified_context->getSettingsRef()[Setting::stream_like_engine_insert_queue].value
        : "";
    if (subject.empty())
    {
        if (subjects.size() > 1)
        {
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH,
                "This NATS engine reads from multiple subjects. "
                "You must specify `stream_like_engine_insert_queue` to choose the subject to write to");
        }
        if (subjects.empty() || subjects[0].empty())
        {
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "This NATS engine has no valid subject to write to, check the `nats_subjects` setting");
        }
        subject = subjects[0];
    }

    auto pos = subject.find('*');
    if (pos != std::string::npos || subject.back() == '>')
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Can not publish to wildcard subject");

    if (!isSubjectInSubscriptions(subject))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Selected subject is not among engine subjects");

    return std::make_shared<MessageQueueSink>(
        std::make_shared<const Block>(metadata_snapshot->getSampleBlock()),
        std::make_shared<const Block>(metadata_snapshot->getSampleBlockNonMaterialized()),
        getFormatName(),
        max_rows_per_message,
        createProducer(std::move(subject)),
        getName(),
        modified_context);
}


void StorageNATS::startup()
{
    /// Also keeps the connections of the streaming reads (`STREAM`) alive, which do not depend on the streaming to views.
    idle_consumers_task->activateAndSchedule();

    if (getContext()->getMessageQueueDisableInsertion())
    {
        LOG_INFO(log, "Streaming to views is disabled");
        return;
    }

    initialize_consumers_task->activateAndSchedule();
    reconnect_consumers_task->activateAndSchedule();
}

void StorageNATS::scheduleStreamingTasksImpl()
{
    streaming_task->schedule();
}

ActionLock StorageNATS::getActionLock(StorageActionBlockType action_type)
{
    auto lock = IStreamingStorage::getActionLock(action_type);
    if (action_type == ActionLocks::StreamConsume)
        subscription_stale.store(true);
    return lock;
}


void StorageNATS::stopBackgroundWrites()
{
    /// The consumers initialization task activates streaming, so it stops first.
    deactivateTask(initialize_consumers_task);
    /// Blocking lets the in-flight cycle finish instead of streaming until the time limit, and stopping the consumers
    /// closes its batch with the rows already read instead of waiting for the flush interval.
    auto lock = stream_control.block();
    consumers_stopped = true;
    deactivateTask(streaming_task);
    /// The stopped task cannot unsubscribe, and a subscribed consumer keeps taking messages away from its queue group.
    unsubscribeConsumers(/* discard_unread */ true);
}

void StorageNATS::shutdown(bool /* is_drop */)
{
    shutdown_called = true;
    consumers_stopped = true;

    deactivateTask(idle_consumers_task);
    deactivateTask(reconnect_consumers_task);

    /// The order of deactivating tasks is important: wait for streamingToViews() func to finish and
    /// then wait for background event loop to finish.
    deactivateTask(streaming_task);

    /// In case it has not yet been able to setup connection;
    deactivateTask(initialize_consumers_task);

    /// Just a paranoid try catch, it is not actually needed.
    try
    {
        /// Wait until direct `SELECT` queries give the consumers back. They are stopped, so it does not take long.
        std::vector<INATSConsumerPtr> all_consumers;
        for (size_t i = 0; i < num_created_consumers; ++i)
            all_consumers.push_back(popConsumer());

        for (auto & consumer : all_consumers)
        {
            auto consumer_lock = consumer->lockForUse();
            consumer->finishAndReturnUnprocessed(INATSConsumer::SkippedMessages::Acknowledge);
            consumer->unsubscribe();
            consumer->disconnect();
        }
        consumers_ready.store(false);
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }
}

void StorageNATS::pushConsumer(INATSConsumerPtr consumer)
{
    std::lock_guard lock(consumers_mutex);
    consumers.push_back(consumer);
    semaphore.set();
}

INATSConsumerPtr StorageNATS::popConsumer()
{
    return popConsumer(std::chrono::milliseconds::zero());
}


INATSConsumerPtr StorageNATS::popConsumer(std::chrono::milliseconds timeout)
{
    // Wait for the first free consumer
    if (timeout == std::chrono::milliseconds::zero())
        semaphore.wait();
    else
    {
        if (!semaphore.tryWait(timeout.count()))
            return nullptr;
    }

    // Take the first available consumer from the list
    std::lock_guard lock(consumers_mutex);
    auto consumer = consumers.back();
    consumers.pop_back();

    return consumer;
}


INATSConsumerPtr StorageNATS::createConsumer()
{
    auto stream_name = getStreamName();
    if (stream_name.empty())
    {
        auto queue_name = (*nats_settings)[NATSSetting::nats_queue_group].changed ? (*nats_settings)[NATSSetting::nats_queue_group].value
                                                                                  : getStorageID().getFullTableName();
        return std::make_shared<NATSCoreConsumer>(configuration, subjects, queue_name, log, consumers_stopped);
    }

    auto queue_name = (*nats_settings)[NATSSetting::nats_queue_group];

    return std::make_shared<NATSJetStreamConsumer>(
        configuration, std::move(stream_name), getConsumerName(), subjects, queue_name, log, consumers_stopped);
}

INATSProducerPtr StorageNATS::createProducer(String subject)
{
    auto connection = std::make_shared<NATSConnection>(configuration, log);
    connectWithRetries(*connection);

    if (!getStreamName().empty())
        return std::make_unique<NATSJetStreamProducer>(std::move(connection), std::move(subject), shutdown_called, log);
    else
        return std::make_unique<NATSCoreProducer>(std::move(connection), std::move(subject), shutdown_called, log);
}

bool StorageNATS::isSubjectInSubscriptions(const std::string & subject)
{
    /// With the wildcards of NATS, as the server matches them: `foo.>` does not match `foo`, `>` matches `foo.bar`.
    return std::any_of(subjects.begin(), subjects.end(), [&](const auto & pattern) { return NATSClient::subjectCovers(pattern, subject); });
}

bool StorageNATS::checkDependencies(const StorageID & table_id)
{
    return !DatabaseCatalog::instance().getReadyDependentViews(table_id, getContext()).empty();
}

void StorageNATS::threadFunc()
{
    auto table_id = getStorageID();

    /// Keep the connections of the consumers alive, also of a stopped table, so that `SYSTEM REFRESH` and `SYSTEM START`
    /// find it ready, and connect again the lost ones. A stopped or paused table must hold no subscription - with core NATS
    /// a message delivered to it is dropped, and in a queue group it is taken away from the members which are still running.
    if (!shutdown_called)
        maintainIdleConsumers();

    bool consumers_queues_are_empty = false;

    if (consumers_ready && subscription_stale.exchange(false))
        unsubscribeConsumers(/* discard_unread */ true);

    const size_t num_views = DatabaseCatalog::instance().getDependentViews(table_id).size();
    const bool is_connected = consumers_connected;
    const UInt64 cycle_epoch = stream_control.currentCancelEpoch();
    const UInt64 refresh_epoch = last_seen_refresh_epoch.load();
    const bool deps_ready = num_views == 0 || checkDependencies(table_id);
    const bool run_cycle = is_connected && deps_ready && stream_control.claimCycle(last_seen_refresh_epoch);

    try
    {
        if (num_views && run_cycle)
        {
            if (!consumers_ready && !subscribeConsumers())
            {
                /// Give back a REFRESH permit consumed by `claimCycle`, so the refresh still
                /// runs once subscribing succeeds, even if the table is stopped by then.
                last_seen_refresh_epoch.store(refresh_epoch);
                unsubscribeConsumers(/* discard_unread */ false);
                streaming_task->scheduleAfter(RESCHEDULE_MS);
                return;
            }

            auto start_time = std::chrono::steady_clock::now();

            // Keep streaming as long as there are attached views and streaming is not cancelled
            while (consumers_ready && !shutdown_called && num_created_consumers > 0)
            {
                if (!checkDependencies(table_id))
                {
                    consumers_queues_are_empty = true;
                    break;
                }

                LOG_DEBUG(log, "Started streaming to {} attached views", num_views);

                if (streamToViews(cycle_epoch))
                {
                    /// Reschedule with backoff.
                    consumers_queues_are_empty = true;
                    break;
                }

                if (stream_control.isBlocked() || stream_control.isCancelRequested(cycle_epoch))
                    break;

                auto end_time = std::chrono::steady_clock::now();
                auto duration = std::chrono::duration_cast<std::chrono::milliseconds>(end_time - start_time);
                if (duration.count() > MAX_THREAD_WORK_DURATION_MS)
                {
                    LOG_TRACE(log, "Reschedule streaming. Thread work duration limit exceeded");
                    consumers_queues_are_empty = false;
                    break;
                }
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
        /// A failed cycle is not repeated at once: a persistent error (e.g. the JetStream consumer was deleted) must not
        /// make a loop that floods the log.
        consumers_queues_are_empty = true;
        /// A consumer that the server refused for good subscribes again, which looks the JetStream consumer up again
        /// (it may have been created again meanwhile).
        if (getCurrentExceptionCode() == ErrorCodes::INVALID_STATE && consumers_ready)
            unsubscribeConsumers(/* discard_unread */ false);
    }

    if (shutdown_called)
        return;

    if (num_views != 0)
    {
        /// Evaluated again: a consumer may have lost its connection, or the last view may have gone, during the cycle.
        const bool is_connected_now = consumers_connected;
        const bool deps_ready_now = checkDependencies(table_id);

        if (stream_control.isBlocked())
        {
            /// Also if a consumer failed meanwhile: a stopped or paused table drops what was received but not read.
            unsubscribeConsumers(/* discard_unread */ true);
        }
        else if (!is_connected_now || !deps_ready_now)
        {
            /// Nothing streams until all consumers are connected and the views are ready: the consumers that are still
            /// subscribed would take messages (with core NATS, also from the other members of a queue group) meanwhile.
            /// They subscribe again together once the table can stream. What they received is kept.
            unsubscribeConsumers(/* discard_unread */ false);
        }

        /// While paused/stopped/views unready/disconnected the loop above does no work, so reschedule with a delay to avoid
        /// busy-looping; SYSTEM START reschedules it promptly via `scheduleStreamingTasks`.
        if (consumers_queues_are_empty || stream_control.isBlocked() || !deps_ready_now || !is_connected_now)
            streaming_task->scheduleAfter(RESCHEDULE_MS);
        else
            streaming_task->schedule();

        return;
    }
    else if (consumers_ready)
        unsubscribeConsumers(/* discard_unread */ true);

    initialize_consumers_task->schedule();
}


bool StorageNATS::streamToViews(UInt64 cycle_epoch)
{
    auto table_id = getStorageID();
    auto table = DatabaseCatalog::instance().getTable(table_id, getContext());
    if (!table)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Engine table {} doesn't exist", table_id.getNameForLogs());

    // Create an INSERT query for streaming data
    auto insert = make_intrusive<ASTInsertQuery>();
    insert->table_id = table_id;

    auto new_context = Context::createCopy(nats_context);

    /// Create a fresh query context from nats_context, discarding any caches attached to the previous context to
    /// ensure no stale state is reused.
    new_context->makeQueryContext();

    FailPointInjection::pauseFailPoint(FailPoints::nats_pause_before_building_insert_pipeline);

    // Only insert into dependent views and expect that input blocks contain virtual columns
    InterpreterInsertQuery interpreter(
        insert,
        new_context,
        /* allow_materialized */ false,
        /* no_squash */ true,
        /* no_destination */ true,
        /* async_isnert */ false);
    auto block_io = interpreter.execute();

    /// A `DROP VIEW` or `DETACH TABLE` after the check in `threadFunc` leaves the interpreter a
    /// pipeline that discards what it consumes, and acknowledging that would lose the messages.
    /// Repeat the same readiness check: the dependency metadata survives a plain `DETACH TABLE`,
    /// and a view with a `Null` target ends in the same discarding sink legitimately.
    if (!checkDependencies(table_id))
    {
        LOG_DEBUG(log, "The last materialized view was dropped or detached while the streaming cycle was being prepared, nothing to stream to");
        return true;
    }

    const auto metadata_snapshot = getInMemoryMetadataPtr(getContext(), false);
    auto storage_snapshot = getStorageSnapshot(metadata_snapshot, getContext());
    auto column_names = block_io.pipeline.getHeader().getNames();
    auto sample_block = storage_snapshot->getSampleBlockForColumns(column_names);

    auto block_size = getMaxBlockSize();

    /// Parse the messages with the rights of the table's `SQL SECURITY`; the insert into the views keeps using `new_context`.
    auto parsing_context = makeParsingContext(new_context, *metadata_snapshot);
    /// Pin the format settings to the engine context, so the definer's profile cannot change how the data is parsed.
    const auto parsing_format_settings = makeParsingFormatSettings(new_context, *metadata_snapshot);

    // Create a stream for each consumer and join them in a union stream
    std::vector<std::shared_ptr<NATSSource>> sources;
    Pipes pipes;
    sources.reserve(num_created_consumers);
    pipes.reserve(num_created_consumers);

    for (size_t i = 0; i < num_created_consumers; ++i)
    {
        auto source = std::make_shared<NATSSource>(
            *this,
            storage_snapshot,
            parsing_context,
            column_names,
            block_size,
            (*nats_settings)[NATSSetting::nats_handle_error_mode],
            cycle_epoch);
        source->setParsingFormatSettings(parsing_format_settings);
        sources.emplace_back(source);
        pipes.emplace_back(source);

        const bool flush_interval_set = (*nats_settings)[NATSSetting::nats_flush_interval_ms].changed;
        Poco::Timespan max_execution_time = flush_interval_set ? (*nats_settings)[NATSSetting::nats_flush_interval_ms]
                                                               : getContext()->getSettingsRef()[Setting::stream_flush_interval_ms];

        source->setTimeLimit(max_execution_time);
        /// Only hold blocks open for the whole flush interval when `nats_wait_for_flush_interval` is set.
        source->setWaitForFlushInterval(
            (*nats_settings)[NATSSetting::nats_wait_for_flush_interval] && max_execution_time.totalMicroseconds() > 0);
        source->setBackgroundStreaming(true);
    }

    block_io.pipeline.complete(Pipe::unitePipes(std::move(pipes)));
    /// Read all consumers in parallel when CPU slots are available, as Kafka and RabbitMQ do.
    /// Each NATSSource measures its flush deadline from when its own read begins in generateImpl,
    /// so consumers also make progress when concurrency control limits available slots.
    block_io.pipeline.setNumThreads(std::max(block_io.pipeline.getNumThreads(), sources.size()));

    {
        CompletedPipelineExecutor executor(block_io.pipeline);
        /// The pipeline runs in other threads, and this one keeps the connections of the consumers alive meanwhile: the
        /// tasks of the schedule pool that do it otherwise may have no thread while streaming tasks occupy all of them.
        executor.setCancelCallback(
            [this]
            {
                /// Also connects again the consumers that lost their connection (e.g. the server restarted during a slow
                /// insert): the task that does it otherwise may have no thread either.
                for (const auto & consumer : getCreatedConsumers())
                {
                    consumer->keepAlive();
                    if (!consumer->reconnectIfNeeded())
                        consumers_ready.store(false);
                }
                return false;
            },
            KEEPALIVE_DURING_STREAMING_MS);
        executor.execute();
    }

    for (auto & source : sources)
    {
        if (source->wasConsumptionAborted())
            continue;
        if (auto source_consumer = source->getConsumer())
        {
            auto consumer_lock = source_consumer->lockForUse();
            source_consumer->ackConsumed();
        }
    }

    if (!consumers_connected)
    {
        LOG_TRACE(log, "Reschedule streaming. Unable to restore connection");
        return true;
    }

    size_t queue_empty = 0;
    for (auto & source : sources)
    {
        if (source->queueEmpty())
            ++queue_empty;
    }

    if (queue_empty == num_created_consumers)
    {
        LOG_TRACE(log, "Reschedule streaming. Queues are empty");
        return true;
    }

    LOG_TRACE(log, "Reschedule streaming. Queues are not empty");

    return false;
}

String StorageNATS::getStreamName() const
{
    return getContext()->getMacros()->expand((*nats_settings)[NATSSetting::nats_stream]);
}
String StorageNATS::getConsumerName() const
{
    return getContext()->getMacros()->expand((*nats_settings)[NATSSetting::nats_consumer_name]);
}

namespace
{

constexpr std::string_view CREDENTIAL_FILE_ONLY_FROM_CONFIG_MESSAGE
    = "`nats_credential_file` can only be specified in a named collection defined in the server configuration file. "
      "Pass the contents of the file in `nats_credentials` instead";

/// The server opens these paths with its own privileges and presents the client certificate to the
/// table's destination, so they are taken only from a named collection defined in the server configuration.
void resolveCertificateSource(
    const NATSSettings & nats_settings,
    bool collection_defined_in_config,
    bool ca_file_assigned_by_query,
    bool client_cert_file_assigned_by_query,
    bool client_key_file_assigned_by_query,
    bool destination_assigned_by_query)
{
    const std::tuple<const char *, String, bool> paths[] = {
        {"nats_ca_file", nats_settings[NATSSetting::nats_ca_file].value, ca_file_assigned_by_query},
        {"nats_client_cert_file", nats_settings[NATSSetting::nats_client_cert_file].value, client_cert_file_assigned_by_query},
        {"nats_client_key_file", nats_settings[NATSSetting::nats_client_key_file].value, client_key_file_assigned_by_query},
    };

    bool has_certificates = false;
    for (const auto & [name, value, assigned_by_query] : paths)
    {
        /// Rejected on provenance: an assignment of the empty string carries no path of its own,
        /// but it drops the one the operator configured.
        if (assigned_by_query || (!value.empty() && !collection_defined_in_config))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "`{}` can only be specified in a named collection defined in the server configuration file",
                name);

        has_certificates |= !value.empty();
    }

    /// The operator's certificates must not be presented to a destination the query selected.
    if (has_certificates && destination_assigned_by_query)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The destination of a named collection which carries TLS certificates cannot be overridden by the query");
}

/// `nats_credential_file` and `nats_credentials` are two ways to provide the same credentials - a path to a
/// file on the server filesystem, and the contents of that file - so only one of them may be specified.
/// A source specified in the query (in the `SETTINGS` clause or as a named-collection override) is more
/// specific than one stored in the named collection, so it replaces it instead of conflicting with it -
/// otherwise a named collection with one of the sources could not be reused by a table which provides the
/// other one.
///
/// `credential_file_assigned_by_query` and `credentials_assigned_by_query` say whether the query assigned
/// the key, in either spelling: as a named-collection override, or in the `SETTINGS` clause, which is
/// applied on top of the collection values. They are about provenance rather than about the resulting
/// value: an assignment of the empty string is an assignment too, and dropping the credentials the
/// operator configured is exactly what has to be refused.
/// Returns whether the table definition decided its authentication itself, so the server-global
/// fallback must not be applied. This is provenance, not value: a query which clears the
/// authentication a named collection carries has decided it too, and resurrecting the global
/// account for the destination that query selected is exactly what has to be prevented.
bool resolveCredentialSource(
    NATSSettings & nats_settings,
    const NamedCollection * named_collection,
    bool collection_defined_in_config,
    bool credential_file_assigned_by_query,
    bool credentials_assigned_by_query,
    bool username_assigned_by_query,
    bool password_assigned_by_query,
    bool token_assigned_by_query,
    bool destination_assigned_by_query,
    bool loading_from_existing_metadata)
{
    /// The value the named collection defines itself, before a query override of the same key.
    auto value_in_collection = [&](const std::string & key) -> String
    {
        if (!named_collection)
            return {};
        if (named_collection->isQueryOverridden(key))
            return named_collection->getValueBeforeQueryOverride(key).value_or("");
        return named_collection->getOrDefault<String>(key, "");
    };

    const String credential_file_in_collection = value_in_collection("nats_credential_file");
    const String credentials_in_collection = value_in_collection("nats_credentials");
    const String username_in_collection = value_in_collection("nats_username");
    const String password_in_collection = value_in_collection("nats_password");
    const String token_in_collection = value_in_collection("nats_token");

    const bool credentials_set = !nats_settings[NATSSetting::nats_credentials].value.empty();

    const bool credential_file_from_collection = !credential_file_in_collection.empty() && !credential_file_assigned_by_query;
    const bool credentials_from_collection = !credentials_in_collection.empty() && !credentials_assigned_by_query;
    const bool username_from_collection = !username_in_collection.empty() && !username_assigned_by_query;
    const bool password_from_collection = !password_in_collection.empty() && !password_assigned_by_query;
    const bool token_from_collection = !token_in_collection.empty() && !token_assigned_by_query;
    /// Query-supplied inline credentials replace a configured credentials file before the client
    /// opens the connection. In that case the file is no longer a credential source that needs
    /// to stay bound to the collection's destination.
    const bool credential_file_remains_from_collection = credential_file_from_collection && !credentials_assigned_by_query;
    const bool trusted_credentials_from_collection = collection_defined_in_config
        && (credential_file_remains_from_collection || credentials_from_collection || username_from_collection || password_from_collection
            || token_from_collection);

    const bool credential_file_from_query
        = !nats_settings[NATSSetting::nats_credential_file].value.empty() && !credential_file_from_collection;
    const bool credentials_from_query = credentials_set && !credentials_from_collection;

    if (credential_file_from_query && credentials_from_query)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "You can specify only one of `nats_credential_file` and `nats_credentials`");

    if (!credential_file_in_collection.empty() && !credentials_in_collection.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS, "The named collection can specify only one of `nats_credential_file` and `nats_credentials`");

    /// The client sends all configured authentication fields in its `CONNECT` frame. The final
    /// effective settings must therefore select exactly one authentication family. This is checked
    /// independently of provenance: query overrides can otherwise combine methods on an auth-empty
    /// named collection, and a named collection itself can store the ambiguous configuration.
    /// A credentials file and inline credentials are the two representations of one family; their
    /// query-side replacement is handled below.
    const bool has_inline_credentials = !nats_settings[NATSSetting::nats_credential_file].value.empty() || credentials_set;
    const bool has_user_info = !nats_settings[NATSSetting::nats_username].value.empty()
        || !nats_settings[NATSSetting::nats_password].value.empty();
    const bool has_token = !nats_settings[NATSSetting::nats_token].value.empty();

    if ((has_inline_credentials && (has_user_info || has_token)) || (has_user_info && has_token))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Credentials from different authentication methods cannot be combined");

    /// Credentials read from a named collection in the server configuration are secrets selected
    /// by the operator. They must not be sent to an endpoint selected by the query.
    /// Loading an existing table definition is exempt so an upgrade does not make previously valid
    /// metadata unloadable.
    if (!loading_from_existing_metadata && trusted_credentials_from_collection && destination_assigned_by_query)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "`nats_url` and `nats_server_list` cannot be overridden when credentials come from the server configuration file");

    /// A path to a credentials file is only accepted from the server configuration file: the server opens
    /// the file with its own privileges, and during authentication the credentials are sent to `nats_url`,
    /// which comes from the same query. So taking a path from SQL would let anyone who can define a `NATS`
    /// source probe the local filesystem and exfiltrate files the server can read to a NATS server they
    /// control. Loading previously-validated metadata without a named collection, or with a collection
    /// defined in the server configuration, is exempt so those tables keep working after an upgrade.
    /// SQL named collections remain mutable, so their current contents must be validated on every reload.
    if (!loading_from_existing_metadata)
    {
        /// Checked on provenance, before the resulting value below: an override of a configured path with
        /// the empty string carries no path of its own, so it would pass a check on the value while
        /// silently dropping the credentials the operator configured.
        if (credential_file_assigned_by_query
            && (!nats_settings[NATSSetting::nats_credential_file].value.empty() || !credential_file_in_collection.empty()))
        {
            /// Outside the server configuration file the path key is not accepted at all, overridden or
            /// not, so the override rejection would name the wrong remedy.
            if (!collection_defined_in_config)
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", CREDENTIAL_FILE_ONLY_FROM_CONFIG_MESSAGE);

            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "`nats_credential_file` cannot be overridden in a query. "
                "Pass the contents of the file in `nats_credentials` instead");
        }

        /// An empty `nats_credentials` never replaces the credentials the collection carries with other
        /// ones - it can only silently drop them, whichever form they are stored in. When the collection
        /// carries no credentials at all there is nothing to drop, and the empty assignment stays the
        /// no-op it is for a table which uses no named collection.
        if (credentials_assigned_by_query && !credentials_set
            && (!credential_file_in_collection.empty() || !credentials_in_collection.empty()))
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS, "The credentials of the named collection cannot be dropped by an empty `nats_credentials`");
    }

    if (credential_file_from_query && credentials_from_collection)
        nats_settings[NATSSetting::nats_credentials] = String{};
    else if (credentials_from_query && credential_file_from_collection)
        nats_settings[NATSSetting::nats_credential_file] = String{};

    /// Whatever path is left is the one the collection defines, and it is accepted only when the
    /// collection itself comes from the server configuration file.
    if (!loading_from_existing_metadata && !nats_settings[NATSSetting::nats_credential_file].value.empty() && !collection_defined_in_config)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "{}", CREDENTIAL_FILE_ONLY_FROM_CONFIG_MESSAGE);

    const bool authentication_in_collection = !credential_file_in_collection.empty() || !credentials_in_collection.empty()
        || !username_in_collection.empty() || !password_in_collection.empty() || !token_in_collection.empty();
    const bool authentication_assigned_by_query = credential_file_assigned_by_query || credentials_assigned_by_query
        || username_assigned_by_query || password_assigned_by_query || token_assigned_by_query;

    return authentication_in_collection || authentication_assigned_by_query;
}

SecretArgumentsSpec natsSecretArguments()
{
    return {
        /// NATS(named_collection, nats_password = 'password', nats_credentials = '...', ...)
        .secret_settings = NATS::settingsToHide(),
        .settings_as_arguments = true,
        .custom = [](FunctionSecretArgumentsFinder & finder) { finder.maskPositionalsAfterCollectionName(); },
        .destination_keys = {"nats_url", "nats_server_list"},
    };
}

}

void registerStorageNATS(StorageFactory & factory);
void registerStorageNATS(StorageFactory & factory)
{
    auto creator_fn = [](const StorageFactory::Arguments & args)
    {
        auto nats_settings = std::make_unique<NATSSettings>();
        /// Whether the query assigned a credential source, in either spelling.
        bool credential_file_assigned_by_query = false;
        bool credentials_assigned_by_query = false;
        bool username_assigned_by_query = false;
        bool password_assigned_by_query = false;
        bool token_assigned_by_query = false;
        bool destination_assigned_by_query = false;
        bool ca_file_assigned_by_query = false;
        bool client_cert_file_assigned_by_query = false;
        bool client_key_file_assigned_by_query = false;
        /// Whether the named collection is defined in the server configuration file rather than created by SQL.
        bool collection_defined_in_config = false;
        auto named_collection = tryGetNamedCollectionWithOverrides(
            args.engine_args,
            args.getLocalContext(),
            natsSecretArguments(),
            /*throw_unknown_collection=*/ true,
            /*complex_args=*/ nullptr,
            &args.table_id,
            args.storage_def->settings);
        if (named_collection)
        {
            nats_settings->loadFromNamedCollection(named_collection);

            credential_file_assigned_by_query = named_collection->isQueryOverridden("nats_credential_file");
            credentials_assigned_by_query = named_collection->isQueryOverridden("nats_credentials");
            username_assigned_by_query = named_collection->isQueryOverridden("nats_username");
            password_assigned_by_query = named_collection->isQueryOverridden("nats_password");
            token_assigned_by_query = named_collection->isQueryOverridden("nats_token");
            destination_assigned_by_query
                = named_collection->isQueryOverridden("nats_url") || named_collection->isQueryOverridden("nats_server_list");
            ca_file_assigned_by_query = named_collection->isQueryOverridden("nats_ca_file");
            client_cert_file_assigned_by_query = named_collection->isQueryOverridden("nats_client_cert_file");
            client_key_file_assigned_by_query = named_collection->isQueryOverridden("nats_client_key_file");
            collection_defined_in_config = named_collection->getSourceId() == NamedCollection::SourceId::CONFIG;
        }
        else if (!args.storage_def->settings)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "NATS engine must have settings");

        if (args.storage_def->settings)
            nats_settings->loadFromQuery(*args.storage_def);

        /// A credential source assigned in the `SETTINGS` clause is query-level even when the named
        /// collection provides the same key: the clause is applied on top of the collection values,
        /// so the final value no longer comes from the collection.
        if (args.storage_def->settings)
        {
            for (const auto & change : args.storage_def->settings->changes)
            {
                if (change.name == "nats_credential_file")
                    credential_file_assigned_by_query = true;
                else if (change.name == "nats_credentials")
                    credentials_assigned_by_query = true;
                else if (change.name == "nats_username")
                    username_assigned_by_query = true;
                else if (change.name == "nats_password")
                    password_assigned_by_query = true;
                else if (change.name == "nats_token")
                    token_assigned_by_query = true;
                else if (change.name == "nats_url" || change.name == "nats_server_list")
                    destination_assigned_by_query = true;
                else if (change.name == "nats_ca_file")
                    ca_file_assigned_by_query = true;
                else if (change.name == "nats_client_cert_file")
                    client_cert_file_assigned_by_query = true;
                else if (change.name == "nats_client_key_file")
                    client_key_file_assigned_by_query = true;
            }
        }

        if (!(*nats_settings)[NATSSetting::nats_url].changed && !(*nats_settings)[NATSSetting::nats_server_list].changed)
            throw Exception(
                ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "You must specify either `nats_url` or `nats_server_list` settings");

        if (!(*nats_settings)[NATSSetting::nats_format].changed)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "You must specify `nats_format` setting");

        if (!(*nats_settings)[NATSSetting::nats_subjects].changed)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "You must specify `nats_subjects` setting");

        /// The `<nats>` credentials go only to a server that a named collection of the server configuration names,
        /// compared by value so that no spelling of an override changes the server unseen.
        bool destination_from_server_config = false;
        if (named_collection && collection_defined_in_config)
        {
            const auto stored = NamedCollectionFactory::instance().tryGet(named_collection->getName(), args.getLocalContext());
            destination_from_server_config = stored && stored->getSourceId() == NamedCollection::SourceId::CONFIG
                && stored->getOrDefault<String>("nats_url", "") == (*nats_settings)[NATSSetting::nats_url].value
                && stored->getOrDefault<String>("nats_server_list", "") == (*nats_settings)[NATSSetting::nats_server_list].value;
        }

        /// Credential validation makes decisions from the effective settings, so it must see the
        /// same macro-expanded values that `StorageNATS` passes to the client. In particular, an
        /// empty macro must not turn a non-empty query credential into an empty replacement after
        /// the check that prevents dropping credentials from a named collection.
        auto macros = args.getContext()->getMacros();
        (*nats_settings)[NATSSetting::nats_username] = macros->expand((*nats_settings)[NATSSetting::nats_username]);
        (*nats_settings)[NATSSetting::nats_password] = macros->expand(String((*nats_settings)[NATSSetting::nats_password].value));
        (*nats_settings)[NATSSetting::nats_token] = macros->expand(String((*nats_settings)[NATSSetting::nats_token].value));
        (*nats_settings)[NATSSetting::nats_credential_file] = macros->expand((*nats_settings)[NATSSetting::nats_credential_file]);
        (*nats_settings)[NATSSetting::nats_credentials] = macros->expand(String((*nats_settings)[NATSSetting::nats_credentials].value));
        (*nats_settings)[NATSSetting::nats_ca_file] = macros->expand((*nats_settings)[NATSSetting::nats_ca_file]);
        (*nats_settings)[NATSSetting::nats_client_cert_file] = macros->expand((*nats_settings)[NATSSetting::nats_client_cert_file]);
        (*nats_settings)[NATSSetting::nats_client_key_file] = macros->expand((*nats_settings)[NATSSetting::nats_client_key_file]);

        const bool authentication_determined_by_table = resolveCredentialSource(
            *nats_settings,
            named_collection.get(),
            collection_defined_in_config,
            credential_file_assigned_by_query,
            credentials_assigned_by_query,
            username_assigned_by_query,
            password_assigned_by_query,
            token_assigned_by_query,
            destination_assigned_by_query,
            (isLoadingFromExistingMetadata(args.mode) || args.query.attach_short_syntax)
                && (!named_collection || collection_defined_in_config));

        resolveCertificateSource(
            *nats_settings,
            collection_defined_in_config,
            ca_file_assigned_by_query,
            client_cert_file_assigned_by_query,
            client_key_file_assigned_by_query,
            destination_assigned_by_query);

        if ((*nats_settings)[NATSSetting::nats_consumer_name].changed && !(*nats_settings)[NATSSetting::nats_stream].changed)
            throw Exception(ErrorCodes::NUMBER_OF_ARGUMENTS_DOESNT_MATCH, "To use NATS jet stream, you must specify `nats_stream` setting");

        /// The consumer semaphore takes an `int`. A bigger value can wrap to a valid one, so it is rejected only for a new definition,
        /// to keep existing tables loadable.
        const bool is_fresh_definition = isFreshDefinition(args.mode);
        const UInt64 num_consumers = (*nats_settings)[NATSSetting::nats_num_consumers].value;
        if (is_fresh_definition && num_consumers > std::numeric_limits<int>::max())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Setting `nats_num_consumers` can not be bigger than {}, got {}",
                std::numeric_limits<int>::max(),
                num_consumers);

        const UInt64 reconnect_wait = (*nats_settings)[NATSSetting::nats_reconnect_wait].value;
        if (is_fresh_definition && reconnect_wait > std::numeric_limits<int>::max())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Setting `nats_reconnect_wait` can not be bigger than {}, got {}",
                std::numeric_limits<int>::max(),
                reconnect_wait);

        String definer_key_from_named_collection;
        if (named_collection)
        {
            /// The credentials select the NATS account, and subjects are separate per account.
            /// `nats_credential_file` is accepted only from a named collection in the server configuration, which SQL cannot alter.
            definer_key_from_named_collection = StreamingSQLSecurity::findKeyFromNamedCollection(
                *named_collection,
                *args.storage_def,
                {"nats_url",
                 "nats_server_list",
                 "nats_subjects",
                 "nats_stream",
                 "nats_format",
                 "nats_username",
                 "nats_password",
                 "nats_token",
                 "nats_credentials"});
            if (definer_key_from_named_collection.empty())
                definer_key_from_named_collection = StreamingSQLSecurity::findSchemaKeyFromNamedCollection(
                    *named_collection, *args.storage_def, "nats_schema");
            StreamingSQLSecurity::checkDefinerNotFromNamedCollection(
                args.query, args.mode, named_collection->getName(), definer_key_from_named_collection);
        }

        auto storage = std::make_shared<StorageNATS>(
            args.table_id,
            args.getContext(),
            args.columns,
            args.comment,
            std::move(nats_settings),
            args.mode,
            authentication_determined_by_table,
            destination_from_server_config,
            isFreshDefinition(args.mode));
        if (named_collection)
            storage->setDefinerKeyFromNamedCollection(named_collection->getName(), definer_key_from_named_collection);
        return storage;
    };

    factory.registerStorage(
        "NATS",
        creator_fn,
        natsSecretArguments(),
        StorageFactory::StorageFeatures{
            .supports_settings = true,
            .parses_background_data_as_definer = true,
            .source_access_type = AccessTypeObjects::Source::NATS,
            .named_collection_argument = true,
            .has_builtin_setting_fn = NATSSettings::hasBuiltin,
        },
        Documentation{
            .description = R"DOCS_MD(
This engine allows integrating ClickHouse with [NATS](https://nats.io/).

`NATS` lets you:

- Publish or subscribe to message subjects.
- Process new messages as they become available.

## Creating a table {#creating-a-table}

```sql
CREATE TABLE [IF NOT EXISTS] [db.]table_name [ON CLUSTER cluster]
(
    name1 [type1] [DEFAULT|MATERIALIZED|ALIAS expr1],
    name2 [type2] [DEFAULT|MATERIALIZED|ALIAS expr2],
    ...
) ENGINE = NATS SETTINGS
    nats_url = 'host:port',
    nats_subjects = 'subject1,subject2,...',
    nats_format = 'data_format'[,]
    [nats_schema = '',]
    [nats_num_consumers = N,]
    [nats_queue_group = 'group_name',]
    [nats_secure = false,]
    [nats_max_reconnect = N,]
    [nats_reconnect_wait = N,]
    [nats_server_list = 'host1:port1,host2:port2,...',]
    [nats_skip_broken_messages = N,]
    [nats_max_block_size = N,]
    [nats_flush_interval_ms = N,]
    [nats_username = 'user',]
    [nats_password = 'password',]
    [nats_token = 'clickhouse',]
    [nats_credentials = '-----BEGIN NATS USER JWT----- ...',]
    [nats_startup_connect_tries = 5,]
    [nats_max_rows_per_message = 1,]
    [nats_commit_on_select = false,]
    [nats_handle_error_mode = 'default']
```

Required parameters:

- `nats_url` – host:port (for example, `localhost:4222`)..
- `nats_subjects` – List of subject for NATS table to subscribe/publish to. Supports wildcard subjects like `foo.*.bar` or `baz.>`
- `nats_format` – Message format. Uses the same notation as the SQL `FORMAT` function, such as `JSONEachRow`. For more information, see the [Formats](/reference/formats/index) section.

Optional parameters:

- `nats_schema` – Parameter that must be used if the format requires a schema definition. For example, [Cap'n Proto](https://capnproto.org/) requires the path to the schema file and the name of the root `schema.capnp:Message` object.
- `nats_stream` – The name of an existing stream in NATS JetStream.
- `nats_consumer_name` – The name of an existing durable pull consumer in NATS JetStream.
- `nats_num_consumers` – The number of consumers per table. Default: `1`. Specify more consumers if the throughput of one consumer is insufficient for NATS core only.
- `nats_queue_group` – Name for queue group of NATS subscribers. Default is the table name.
- `nats_max_reconnect` – Deprecated and has no effect, reconnect is performed permanently with nats_reconnect_wait timeout.
- `nats_reconnect_wait` – Amount of time in milliseconds to sleep between each reconnect attempt. Default: `2000`.
- `nats_server_list` - Server list for connection. Can be specified to connect to NATS cluster.
- `nats_skip_broken_messages` - NATS message parser tolerance to schema-incompatible messages per block. Default: `0`. If `nats_skip_broken_messages = N` then the engine skips *N* NATS messages that cannot be parsed (a message equals a row of data).
- `nats_max_block_size` - Number of row collected by poll(s) for flushing data from NATS. Default: [max_insert_block_size](/reference/settings/session-settings/max-insert#max_insert_block_size).
- `nats_flush_interval_ms` - Timeout for flushing data read from NATS. Default: [stream_flush_interval_ms](/reference/settings/session-settings/stream#stream_flush_interval_ms).
- `nats_wait_for_flush_interval` - If `true`, a background streaming cycle stays open for the whole flush interval (`nats_flush_interval_ms`, or `stream_flush_interval_ms` otherwise) instead of finishing as soon as the consumer queue drains, letting more messages accumulate into a single block at the cost of up to one flush interval of extra ingestion latency. Default: `false` (low-latency drain-and-go behaviour).
- `nats_username` - NATS username. When it is stored in a named collection defined in the server configuration file, the query cannot override the collection's `nats_url` or `nats_server_list`.
- `nats_password` - NATS password. When it is stored in a named collection defined in the server configuration file, the query cannot override the collection's `nats_url` or `nats_server_list`.
- `nats_token` - NATS auth token. When it is stored in a named collection defined in the server configuration file, the query cannot override the collection's `nats_url` or `nats_server_list`.
- `nats_credential_file` - Path to a NATS credentials file. It is accepted only from a named collection defined in the server configuration file whose `nats_url` and `nats_server_list` are not overridden by the query, because the server opens the path with its own privileges. In a query, pass the contents of the file in `nats_credentials` instead.
- `nats_credentials` - NATS credentials content (the same payload as in a `.creds` file with user JWT and seed). Because it is the only spelling a query can use, it replaces a `nats_credential_file` inherited from a named collection instead of conflicting with it - unless the operator locked that path with `<nats_credential_file overridable="false">`. It cannot be assigned the empty string to drop the credentials a named collection carries.
- `nats_ca_file` - Path to a file with the trusted CA certificates used to verify the NATS server certificate. Requires `nats_secure`. Like `nats_credential_file`, it is accepted only from a named collection defined in the server configuration file whose `nats_url` and `nats_server_list` are not overridden by the query, because the server opens the path with its own privileges.
- `nats_client_cert_file` - Path to the client certificate presented to the NATS server. Requires `nats_secure` and `nats_client_key_file`. Accepted from the same sources as `nats_ca_file`.
- `nats_client_key_file` - Path to the private key of `nats_client_cert_file`. Accepted from the same sources as `nats_ca_file`.
- `nats_startup_connect_tries` - Number of connect tries at startup. Default: `5`.
- `nats_max_rows_per_message` — The maximum number of rows written in one NATS message for row-based formats. (default : `1`).
- `nats_commit_on_select` - Commit messages when query is made. Applies to JetStream only; core NATS has no acknowledgements. Default: `0`.
- `nats_handle_error_mode` — How to handle errors for NATS engine. Possible values: default (the exception will be thrown if we fail to parse a message), stream (the exception message and raw message will be saved in virtual columns `_error` and `_raw_message`).

SSL connection:

For secure connection use `nats_secure = 1`.
Certificate verification is controlled by the `CLICKHOUSE_NATS_TLS_SECURE` environment variable;
If the certificate is expired, self-signed, missing, or otherwise invalid, disable verification by setting `CLICKHOUSE_NATS_TLS_SECURE=0`.

A server certificate signed by a private CA is verified by pointing `nats_ca_file` at the CA certificate,
which is preferable to turning verification off. When the server requires client certificates,
supply them with `nats_client_cert_file` and `nats_client_key_file`. All three are operator settings:
they come from a named collection defined in the server configuration file. Every file is read when
the table connects, so an unreadable or malformed one fails the query instead of the handshake.

Writing to NATS table:

If table reads only from one subject, any insert will publish to the same subject.
However, if table reads from multiple subjects, we need to specify which subject we want to publish to.
That is why whenever inserting into table with multiple subjects, setting `stream_like_engine_insert_queue` is needed.
You can select one of the subjects the table reads from and publish your data there. For example:

```sql
CREATE TABLE queue (
    key UInt64,
    value UInt64
  ) ENGINE = NATS
    SETTINGS nats_url = 'localhost:4444',
             nats_subjects = 'subject1,subject2',
             nats_format = 'JSONEachRow';

INSERT INTO queue
SETTINGS stream_like_engine_insert_queue = 'subject2'
VALUES (1, 1);
```

Also format settings can be added along with nats-related settings.

Example:

```sql
CREATE TABLE queue (
    key UInt64,
    value UInt64,
    date DateTime
  ) ENGINE = NATS
    SETTINGS nats_url = 'localhost:4444',
             nats_subjects = 'subject1',
             nats_format = 'JSONEachRow',
             date_time_input_format = 'best_effort';
```

The NATS server configuration can be added using the ClickHouse config file.
More specifically you can add your password for the NATS engine:

```xml
<nats>
    <user>click</user>
    <password>house</password>
    <token>clickhouse</token>
</nats>
```

Since version 27.1, the `user`, `password`, `token` and `credential_file` of `<nats>` are used only by a table that:

- takes its NATS server from a named collection defined in the server configuration file, and does not change its `nats_url` or `nats_server_list`;
- sets no credentials of its own.

A table that names its own NATS server sets its own credentials: `nats_username` and `nats_password`, `nats_token`, or `nats_credentials`.

## Description {#description}

`SELECT` is not particularly useful for reading messages (except for debugging), because each message can be read only once. It is more practical to create real-time threads using [materialized views](/reference/statements/create/view). To do this:

1.  Use the engine to create a NATS consumer and consider it a data stream.
2.  Create a table with the desired structure.
3.  Create a materialized view that converts data from the engine and puts it into a previously created table.

When the `MATERIALIZED VIEW` joins the engine, it starts collecting data in the background. This allows you to continually receive messages from NATS and convert them to the required format using `SELECT`.
One NATS table can have as many materialized views as you like, they do not read data from the table directly, but receive new records (in blocks), this way you can write to several tables with different detail level (with grouping - aggregation and without).

Example:

```sql
CREATE TABLE queue (
    key UInt64,
    value UInt64
  ) ENGINE = NATS
    SETTINGS nats_url = 'localhost:4444',
             nats_subjects = 'subject1',
             nats_format = 'JSONEachRow',
             date_time_input_format = 'best_effort';

CREATE TABLE daily (key UInt64, value UInt64)
    ENGINE = MergeTree() ORDER BY key;

CREATE MATERIALIZED VIEW consumer TO daily
    AS SELECT key, value FROM queue;

SELECT key, value FROM daily ORDER BY key;
```

To stop receiving streams data or to change the conversion logic, detach the materialized view:

```sql
DETACH TABLE consumer;
ATTACH TABLE consumer;
```

If you want to change the target table by using `ALTER`, we recommend disabling the material view to avoid discrepancies between the target table and the data from the view.

## Streaming queries {#streaming-queries}

A streaming query (`SELECT ... FROM nats_table STREAM`, an experimental feature enabled by `enable_streaming_queries`) is supported for a table that reads a JetStream stream (`nats_stream`). It reads the subjects of the table with its own connection and ephemeral pull consumer without acknowledgements, so it does not affect the durable consumer of the table. A stream with the retention policy `WorkQueue` is not supported, because its messages can be read only by one consumer. The cursor is a map from the stream name to the stream sequence of the last read message:

```sql
SELECT * FROM nats_table STREAM CURSOR {'events_stream': 41}
```

Without the cursor, the stream is read from the beginning. A cursor after the last sequence of the stream is rejected: it belongs to a previous stream with the same name. `STREAM BOUNDED` finishes once it has read the messages pending at its start, so such a table can be the source of an incremental refresh of a refreshable materialized view (`APPEND INCREMENTAL`). The core NATS keeps no messages, so a table without `nats_stream` does not support `STREAM`. `WATERMARK` is not supported.

## Virtual columns {#virtual-columns}

- `_subject` - NATS message subject. Data type: `String`.

Additional virtual columns when `nats_handle_error_mode='stream'`:

- `_raw_message` - Raw message that couldn't be parsed successfully. Data type: `Nullable(String)`.
- `_error` - Exception message happened during failed parsing. Data type: `Nullable(String)`.

Note: `_raw_message` and `_error` virtual columns are filled only in case of exception during parsing, they are always `NULL` when message was parsed successfully.

## Data formats support {#data-formats-support}

NATS engine supports all [formats](/reference/formats/index) supported in ClickHouse.
The number of rows in one NATS message depends on whether the format is row-based or block-based:

- For row-based formats the number of rows in one NATS message can be controlled by setting `nats_max_rows_per_message`.
- For block-based formats we cannot divide block into smaller parts, but the number of rows in one block can be controlled by general setting [max_block_size](/reference/settings/session-settings/max#max_block_size).

## Using JetStream {#using-jetstream}

Before using NATS engine with NATS JetStream, you must create a NATS stream and a durable pull consumer. For this, you can use, for example, the nats utility from the [NATS CLI](https://github.com/nats-io/natscli) package:
<Accordion title="creating stream">
```bash
$ nats stream add
? Stream Name stream_name
? Subjects stream_subject
? Storage file
? Replication 1
? Retention Policy Limits
? Discard Policy Old
? Stream Messages Limit -1
? Per Subject Messages Limit -1
? Total Stream Size -1
? Message TTL -1
? Max Message Size -1
? Duplicate tracking time window 2m0s
? Allow message Roll-ups No
? Allow message deletion Yes
? Allow purging subjects or the entire stream Yes
Stream stream_name was created

Information for Stream stream_name created 2025-10-03 14:12:51

                Subjects: stream_subject
                Replicas: 1
                 Storage: File

Options:

               Retention: Limits
         Acknowledgments: true
          Discard Policy: Old
        Duplicate Window: 2m0s
              Direct Get: true
       Allows Msg Delete: true
            Allows Purge: true
Allows Per-Message TTL: false
          Allows Rollups: false

Limits:

        Maximum Messages: unlimited
     Maximum Per Subject: unlimited
           Maximum Bytes: unlimited
             Maximum Age: unlimited
    Maximum Message Size: unlimited
       Maximum Consumers: unlimited

State:

                Messages: 0
                   Bytes: 0 B
          First Sequence: 0
           Last Sequence: 0
        Active Consumers: 0
```
</Accordion>

<Accordion title="creating durable pull consumer">
```bash
$ nats consumer add
? Select a Stream stream_name
? Consumer name consumer_name
? Delivery target (empty for Pull Consumers)
? Start policy (all, new, last, subject, 1h, msg sequence) all
? Acknowledgment policy explicit
? Replay policy instant
? Filter Stream by subjects (blank for all)
? Maximum Allowed Deliveries -1
? Maximum Acknowledgments Pending 0
? Deliver headers only without bodies No
? Add a Retry Backoff Policy No
Information for Consumer stream_name > consumer_name created 2025-10-03T14:13:51+03:00

Configuration:

                    Name: consumer_name
               Pull Mode: true
          Deliver Policy: All
              Ack Policy: Explicit
                Ack Wait: 30.00s
           Replay Policy: Instant
         Max Ack Pending: 1,000
       Max Waiting Pulls: 512

State:

Last Delivered Message: Consumer sequence: 0 Stream sequence: 0
    Acknowledgment Floor: Consumer sequence: 0 Stream sequence: 0
        Outstanding Acks: 0 out of maximum 1,000
    Redelivered Messages: 0
    Unprocessed Messages: 0
           Waiting Pulls: 0 of maximum 512
```
</Accordion>

After creating stream and durable pull consumer, we can create a table with NATS engine. To do this, you need to initialize: nats_stream, nats_consumer_name, and nats_subjects:

```SQL
CREATE TABLE nats_jet_stream (
    key UInt64,
    value UInt64
  ) ENGINE NATS
    SETTINGS  nats_url = 'localhost:4222',
              nats_stream = 'stream_name',
              nats_consumer_name = 'consumer_name',
              nats_subjects = 'stream_subject',
              nats_format = 'JSONEachRow';
```

JetStream tables give at-least-once delivery: a message is acknowledged only after it has been inserted into the dependent materialized views, so a message whose insert fails or is interrupted stays unacknowledged and is redelivered. Core NATS (without JetStream) has no acknowledgement or replay, so it is at-most-once and an interrupted message is lost.

)DOCS_MD" + StreamingSQLSecurity::documentation("NATS(...)") + R"DOCS_MD(## Data durability {#data-durability}

This section applies to JetStream only. Core NATS has no acknowledgements and is at-most-once, as described above, so it has no window in which an acknowledged message can be lost.

A JetStream table can silently lose already-consumed rows if the OS page cache is discarded before the inserted data is written to disk. After a batch is pushed to the dependent materialized views, the consumer acknowledges those messages, which lets the stream advance past them. The inserted rows, however, are only durable once the target part is fsynced, which does not happen synchronously by default (`fsync_after_insert = 0`). If the page cache is lost after the acknowledgement but before the target part is fsynced, the messages are no longer redelivered, so the rows are lost with no error and `count()` is simply smaller. A plain process kill does not expose this, because the kernel keeps the page cache and eventually writes it back. A loss of the page cache does expose it; examples are a device-level power loss and an unclean host or kernel reset.

For the recommended materialized-view consumption path (the acknowledgement is sent only after the whole insert pipeline finishes), setting `fsync_after_insert = 1` (and `fsync_part_directory = 1`) on the target `MergeTree` tables makes the inserted parts durable before the acknowledgement is sent, which narrows this window substantially. The setting must be enabled on every `MergeTree` table the batch is inserted into, including cascaded materialized-view targets; any such table left at the default can still lose its part. Asynchronous intermediaries do not gain durability from this setting alone: for example a `Distributed` target inserts in the background when `distributed_foreground_insert = 0`, which is the default outside ClickHouse Cloud, so it needs its own durability settings or synchronous insertion. This mitigation also does not apply to a direct `INSERT ... SELECT ... FROM <nats_table>` with `nats_commit_on_select = 1`, where messages are acknowledged when the read reaches its end rather than after the destination has written a durable part.
)DOCS_MD",
            .syntax = "ENGINE = NATS() SETTINGS nats_url = 'host:port', nats_subjects = 'subject', nats_format = 'format', ...",
            .related = {"Kafka", "RabbitMQ", "FileLog"}});
}

}
