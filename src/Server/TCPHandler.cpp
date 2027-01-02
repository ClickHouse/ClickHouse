#include <algorithm>
#include <array>
#include <exception>
#include <memory>
#include <mutex>
#include <optional>
#include <string_view>
#include <Access/AccessControl.h>
#include <Access/ContextAccess.h>
#include <Access/Credentials.h>
#include <Client/SecondaryQuerySettings.h>
#include <Columns/ColumnBLOB.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/CompressionFactory.h>
#include <Compression/chooseNetworkCompressionCodec.h>
#include <Core/Block.h>
#include <Core/InterserverSecretHash.h>
#include <Core/NativeProtocolHandshake.h>
#include <Core/ProtocolDefines.h>
#include <Core/ParallelReplicasProtocolDefines.h>
#include <Core/QueryPlanProtocolDefines.h>
#include <Core/ServerSettings.h>
#include <Core/Settings.h>
#include <Common/StringUtils.h>
#include <Core/QueryProcessingStage.h>
#include <DataTypes/DataTypeLowCardinality.h>
#include <DataTypes/DataTypesBinaryEncoding.h>
#include <Formats/FormatFactory.h>
#include <Formats/NativeReader.h>
#include <Formats/NativeWriter.h>
#include <IO/BufferWithOwnMemory.h>
#include <IO/LimitReadBuffer.h>
#include <IO/Progress.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/AsynchronousInsertQueue.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Storages/StorageProxy.h>
#include <Interpreters/InternalTextLogsQueue.h>
#include <Interpreters/Session.h>
#include <Interpreters/Squashing.h>
#include <Interpreters/TablesStatus.h>
#include <Interpreters/executeQuery.h>
#include <Interpreters/Context.h>
#include <Parsers/ASTCreateQuery.h>
#include <Parsers/ASTInsertQuery.h>
#include <Parsers/ASTTablesInSelectQuery.h>
#include <Server/TCPServer.h>
#include <Storages/ObjectStorage/StorageObjectStorageCluster.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <base/defines.h>
#include <base/scope_guard.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Util/LayeredConfiguration.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/CurrentMetrics.h>
#include <Common/saturatedDuration.h>
#include <Common/CurrentThread.h>
#include <Common/MemoryTrackerSwitcher.h>
#include <Common/MemoryTrackerUtils.h>
#include <Common/QueryScope.h>
#include <Common/DateLUTImpl.h>
#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/NetException.h>
#include <Common/checkSSLReturnCode.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/quoteString.h>
#include <Common/SettingSource.h>
#include <Common/SettingsChanges.h>
#include <Common/Stopwatch.h>
#include <Common/VersionNumber.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/thread_local_rng.h>


#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <Processors/Executors/PullingAsyncPipelineExecutor.h>
#include <Processors/Executors/PushingAsyncPipelineExecutor.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <Processors/Formats/IOutputFormat.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Processors/QueryPlan/Optimizations/RuntimeDataflowStatistics.h>

#include <Poco/Net/SecureStreamSocket.h>
#include <Poco/Net/SecureStreamSocketImpl.h>
#include <Common/Crypto/X509Certificate.h>
#include <openssl/rand.h>

#include <Core/Protocol.h>
#include <Storages/MergeTree/RequestResponse.h>
#include <Interpreters/ClientInfo.h>

#include <Server/TCPHandler.h>
#include <Server/ConnectionRegistry.h>

#include <Common/config_version.h>

#include <fmt/format.h>


#include <Common/FailPoint.h>
#include <base/sleep.h>

using namespace std::literals;
using namespace DB;

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_experimental_codecs_in_received_data;
    extern const SettingsBool async_insert;
    extern const SettingsUInt64 async_insert_max_data_size;
    extern const SettingsBool calculate_text_stack_trace;
    extern const SettingsString cluster_for_parallel_replicas;
    extern const SettingsBool discard_query_data;
    extern const SettingsUInt64 idle_connection_timeout;
    extern const SettingsBool input_format_defaults_for_omitted_fields;
    extern const SettingsUInt64 interactive_delay;
    extern const SettingsBool low_cardinality_allow_in_native_format;
    extern const SettingsBool partial_result_on_first_cancel;
    extern const SettingsUInt64 poll_interval;
    extern const SettingsSeconds receive_timeout;
    extern const SettingsBool run_query_in_background;
    extern const SettingsLogsLevel send_logs_level;
    extern const SettingsBool send_profile_events;
    extern const SettingsString send_logs_source_regexp;
    extern const SettingsSeconds send_timeout;
    extern const SettingsTimezone session_timezone;
    extern const SettingsMilliseconds sleep_after_receiving_query_ms;
    extern const SettingsMilliseconds sleep_in_send_data_ms;
    extern const SettingsMilliseconds sleep_in_send_tables_status_ms;
    extern const SettingsBool throw_on_unsupported_query_inside_transaction;
    extern const SettingsUInt64 unknown_packet_in_send_data;
    extern const SettingsBool wait_for_async_insert;
    extern const SettingsSeconds wait_for_async_insert_timeout;
    extern const SettingsBool use_concurrency_control;
    extern const SettingsBool apply_settings_from_server;
    extern const SettingsChartOutput chart_output;
    extern const SettingsUInt64 chart_text_width;
    extern const SettingsUInt64 chart_text_height;
    extern const SettingsString output_format_image_terminal_mode;
    extern const SettingsUInt64Auto output_format_pretty_color;
    extern const SettingsUInt64Auto output_format_pretty_glue_chunks;
    extern const SettingsString output_format_pretty_grid_charset;
    extern const SettingsUInt64 output_format_pretty_max_rows;
    extern const SettingsUInt64 output_format_pretty_max_value_width;
}

namespace ServerSetting
{
    extern const ServerSettingsString default_session_user;
    extern const ServerSettingsBool interserver_tables_status_require_auth;
    extern const ServerSettingsBool process_query_plan_packet;
    extern const ServerSettingsUInt64 tcp_close_connection_after_queries_num;
    extern const ServerSettingsUInt64 tcp_close_connection_after_queries_seconds;
    extern const ServerSettingsUInt64 handshake_timeout_milliseconds;
    extern const ServerSettingsBool tcp_with_proxy_allow_interserver_mode;
}

namespace FailPoints
{
extern const char parallel_replicas_delay_announcement[];
extern const char parallel_replicas_reading_response_timeout[];
extern const char tcp_handler_fail_connection_setup[];
extern const char tcp_handler_pause_before_query_plan_deserialization[];
}
}

namespace CurrentMetrics
{
    extern const Metric QueryThread;
    extern const Metric ReadTaskRequestsSent;
    extern const Metric MergeTreeReadTaskRequestsSent;
    extern const Metric MergeTreeAllRangesAnnouncementsSent;
}

namespace ProfileEvents
{
    extern const Event NativeProtocolSend;
    extern const Event ReadTaskRequestsSent;
    extern const Event MergeTreeReadTaskRequestsSent;
    extern const Event MergeTreeAllRangesAnnouncementsSent;
    extern const Event ReadTaskRequestsSentElapsedMicroseconds;
    extern const Event MergeTreeReadTaskRequestsSentElapsedMicroseconds;
    extern const Event MergeTreeAllRangesAnnouncementsSentElapsedMicroseconds;
    extern const Event FileProgressCallbackInvocations;
    extern const Event AutoParallelReplicasStatisticsReceived;
}

namespace DB::ErrorCodes
{
    extern const int ABORTED;
    extern const int ATTEMPT_TO_READ_AFTER_EOF;
    extern const int AUTHENTICATION_FAILED;
    extern const int BAD_ARGUMENTS;
    extern const int CLIENT_HAS_CONNECTED_TO_WRONG_PORT;
    extern const int LOGICAL_ERROR;
    extern const int NETWORK_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int OPENSSL_ERROR;
    extern const int TOO_LARGE_STRING_SIZE;
    extern const int SOCKET_TIMEOUT;
    extern const int SUPPORT_IS_DISABLED;
    extern const int TIMEOUT_EXCEEDED;
    extern const int UNEXPECTED_PACKET_FROM_CLIENT;
    extern const int UNKNOWN_EXCEPTION;
    extern const int UNKNOWN_PACKET_FROM_CLIENT;
    extern const int UNSUPPORTED_METHOD;
    extern const int USER_EXPIRED;
    extern const int INCORRECT_DATA;
    extern const int TCP_CONNECTION_LIMIT_REACHED;
    extern const int MEMORY_LIMIT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;

    // We have to distinguish the case when query is killed by `KILL QUERY` statement
    // and when it is killed by `Protocol::Client::Cancel` packet.

    // When query is killed by `KILL QUERY` statement we have to end the execution
    // and send the exception to the actual client which initiated the TCP connection.

    // When query is killed by `Protocol::Client::Cancel` packet we just stop execution,
    // there is no need to send the exception which has been caused by the cancel packet.
    extern const int QUERY_WAS_CANCELLED_BY_CLIENT;
}

namespace
{
/// Reject a packet that cannot appear at this point of the protocol without reading its payload.
/// `UNEXPECTED_PACKET_FROM_CLIENT` closes the connection, so the payload is never needed - and
/// deserializing it would expose a large amount of code (data types, serializations and aggregate
/// function states in a `Data` packet) to a peer that, in interserver mode, has not authenticated yet.
/// The unread payload is also why the connection cannot be reused: the leftover input starts
/// mid-packet, so `runImpl` does not try to skip it for this error code.
[[noreturn]] void throwUnexpectedPacket(UInt64 packet_type)
{
    throw Exception(
        DB::ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
        "Unexpected packet {} received from client",
        Protocol::Client::toString(packet_type));
}

/// The settings whose automatic value depends on whether the output is a terminal (`FormatSettings::is_writing_to_terminal`),
/// and whether `settings` hold that automatic value. With `Protocol::DataEncoding::Formatted` the server does not see where
/// the client writes the result, so the client resolves these settings and sends the values in their own list of the `Query`
/// packet, apart from the settings of the query. They describe the display of the client, which formats the result itself
/// without `Formatted`, so they are not checked against the settings constraints (e.g. `readonly`), the query does not see
/// them, and they only replace a value that is still automatic.
/// `output_format_pretty_grid_charset` has no automatic value: the client sets it for a terminal without UTF-8 unless it is changed.
/// Neither have `output_format_pretty_max_rows` and `output_format_pretty_max_value_width`: unless they are changed, the client
/// lifts these limits for the output that does not go to a terminal or goes to a pager (see `ClientBase::adjustSettings`).
/// Besides these settings, the list may hold `output_format`: the format of the result that the client resolved.
using IsAutoSettingValue = bool (*)(const Settings &);

constexpr std::array<std::pair<std::string_view, IsAutoSettingValue>, 9> terminal_dependent_output_setting_checks
{{
    {"output_format_pretty_grid_charset", [](const Settings & s) { return !s[Setting::output_format_pretty_grid_charset].changed; }},
    {"output_format_pretty_max_rows", [](const Settings & s) { return !s[Setting::output_format_pretty_max_rows].changed; }},
    {"output_format_pretty_max_value_width", [](const Settings & s) { return !s[Setting::output_format_pretty_max_value_width].changed; }},
    {"output_format_pretty_color", [](const Settings & s) { return s[Setting::output_format_pretty_color].is_auto; }},
    {"output_format_pretty_glue_chunks", [](const Settings & s) { return s[Setting::output_format_pretty_glue_chunks].is_auto; }},
    {"chart_output", [](const Settings & s) { return s[Setting::chart_output].value == FormatSettings::ChartOutput::Auto; }},
    {"chart_text_width", [](const Settings & s) { return s[Setting::chart_text_width] == 0; }},
    {"chart_text_height", [](const Settings & s) { return s[Setting::chart_text_height] == 0; }},
    {"output_format_image_terminal_mode",
        [](const Settings & s) { return equalsCaseInsensitive(s[Setting::output_format_image_terminal_mode].value, "auto"); }},
}};

/// Returns true if any `ASTTableExpression` in the query tree carries a `STREAM` modifier.
bool hasStreamingTableExpression(const IAST & ast)
{
    if (const auto * table_expression = ast.as<ASTTableExpression>())
        if (table_expression->stream_settings)
            return true;

    for (const auto & child : ast.children)
        if (hasStreamingTableExpression(*child))
            return true;

    return false;
}

/// Hands the bytes written into it to a callback, in parts of at most `DBMS_DEFAULT_BUFFER_SIZE` bytes.
class WriteBufferToCallback final : public BufferWithOwnMemory<WriteBuffer>
{
public:
    using Callback = std::function<void(std::string_view)>;

    explicit WriteBufferToCallback(Callback callback_)
        : BufferWithOwnMemory<WriteBuffer>(DBMS_DEFAULT_BUFFER_SIZE)
        , callback(std::move(callback_))
    {
    }

private:
    void nextImpl() override
    {
        if (offset())
            callback(std::string_view(working_buffer.begin(), offset()));
    }

    Callback callback;
};

/// The data of a query sent by the client in `FormattedData` packets, for `Protocol::DataEncoding::Formatted`.
/// `receive` replaces the memory with the next part of the data and returns false at the end of the data.
/// The client is asked for the data on the first read, so a query that does not read data does not get it.
class ReadBufferFromFormattedData final : public ReadBuffer
{
public:
    using Receive = std::function<bool(Memory<> &)>;

    explicit ReadBufferFromFormattedData(Receive receive_)
        : ReadBuffer(nullptr, 0)
        , receive(std::move(receive_))
    {
    }

private:
    bool nextImpl() override
    {
        /// The end of the data is not always the end of the stream of packets (e.g. the first `Cancel` with
        /// `partial_result_on_first_cancel`), so the packets are not read again after it.
        if (finished)
            return false;

        if (!receive(memory))
        {
            finished = true;
            return false;
        }

        BufferBase::set(memory.data(), memory.size(), 0);
        return true;
    }

    Receive receive;
    Memory<> memory;
    bool finished = false;
};

/// The result of a query encoded in an output format on the server, for `Protocol::DataEncoding::Formatted`.
/// The bytes are handed to `send` as soon as they are produced. With parallel formatting, `send` is called from
/// another thread, also during the calls of `write`, `onProgress` and `finalize`.
/// If the object is destroyed before `finalize`, the rest of the result is dropped.
class FormattedQueryResult
{
public:
    /// `progress_before_format` is the progress of the query before the format is created (e.g. of scalar subqueries),
    /// which later calls of `onProgress` do not include.
    FormattedQueryResult(
        const String & format_name,
        const Block & header,
        const ContextPtr & context,
        const FormatSettings & format_settings,
        Progress progress_before_format,
        WriteBufferToCallback::Callback send)
        : buffer(std::move(send))
        , format(FormatFactory::instance().getOutputFormatParallelIfPossible(
              format_name, buffer, materializeBlock(header), context, format_settings))
    {
        /// Replaces the progress that the format takes from the process list element at creation, which overlaps with it,
        /// the same way as with the HTTP interface (see `OutputFormatForProgress`).
        format->setProgress(std::move(progress_before_format));

        /// Each block reaches the client as soon as it is formatted, as with the `Native` encoding.
        format->setAutoFlush();
    }

    ~FormattedQueryResult()
    {
        if (finalized)
            return;

        format->cancel();
        /// The threads of parallel formatting write into the buffer, so the format goes first.
        format.reset();
        buffer.cancel();
    }

    void write(const Block & block)
    {
        format->write(materializeBlock(block, !format->supportsSpecialSerializationKinds()));
    }

    /// Some formats write the progress of the query, e.g. the statistics of `JSON`.
    void onProgress(Progress progress)
    {
        if (!progress.empty())
            format->onProgress(progress);
    }

    void finalize(const Block & totals, const Block & extremes, const ProfileInfo & profile_info)
    {
        if (!totals.empty())
            format->setTotals(materializeBlock(totals, !format->supportsSpecialSerializationKinds()));
        if (!extremes.empty())
            format->setExtremes(materializeBlock(extremes, !format->supportsSpecialSerializationKinds()));
        if (profile_info.hasAppliedLimit())
            format->setRowsBeforeLimit(profile_info.getRowsBeforeLimit());
        if (profile_info.hasAppliedAggregation())
            format->setRowsBeforeAggregation(profile_info.getRowsBeforeAggregation());

        format->finalize();
        buffer.finalize();
        finalized = true;
    }

private:
    WriteBufferToCallback buffer;
    OutputFormatPtr format;
    bool finalized = false;
};

struct TurnOffBoolSettingTemporary
{
    bool & setting;
    bool prev_val;

    explicit TurnOffBoolSettingTemporary(bool & setting_)
        : setting(setting_)
        , prev_val(setting_)
    {
        if (prev_val)
            setting = false;
    }

    ~TurnOffBoolSettingTemporary()
    {
        if (prev_val)
            setting = true;
    }
};

Block convertColumnsToBLOBs(
    const Block & block, CompressionCodecPtr codec, UInt64 client_revision, const FormatSettings & format_settings, bool remove_low_cardinality)
{
    if (block.empty() || !codec || client_revision < DBMS_MIN_REVISON_WITH_PARALLEL_BLOCK_MARSHALLING)
        return block;

    /// Until parallel marshalling is supported for aggregation w/o key states, this safeguard should be there.
    if (block.rows() <= 1)
        return block;

    Block res;
    res.info = block.info;
    for (const auto & elem : block)
    {
        ColumnWithTypeAndName column = elem;
        if (!elem.column->isConst() && !isTuple(elem.type->getTypeId()))
        {
            /// NativeWriter will announce LowCardinality-stripped types on the wire,
            /// so the blob must contain data serialized with the stripped type as well.
            if (remove_low_cardinality)
            {
                column.column = recursiveRemoveLowCardinality(column.column);
                column.type = recursiveRemoveLowCardinality(column.type);
            }
            column.column = ColumnBLOB::create(column, codec, client_revision, format_settings);
        }
        res.insert(std::move(column));
    }
    return res;
}

/// For a query that fails with the exception being handled, `cancel` rethrows the exception of the cancelled execution.
/// `QUERY_WAS_CANCELLED` can be caused by this cancellation itself, so it must not replace the one being handled.
template <typename Executor>
void cancelExecutorOnException(Executor & executor, const LoggerPtr & log)
{
    try
    {
        executor.cancel();
    }
    catch (...)
    {
        if (getCurrentExceptionCode() != ErrorCodes::QUERY_WAS_CANCELLED)
            throw;
        LOG_DEBUG(log, "Exception of the cancelled query execution: {}", getCurrentExceptionMessage(/* with_stacktrace */ false));
    }
}
}

namespace DB
{

TCPHandler::TCPHandler(
    IServer & server_,
    TCPServer & tcp_server_,
    const Poco::Net::StreamSocket & socket_,
    bool parse_proxy_protocol_,
    std::string server_display_name_,
    std::string host_name_,
    std::optional<String> default_session_user_,
    const ProfileEvents::Event & read_event_,
    const ProfileEvents::Event & write_event_)
    : Poco::Net::TCPServerConnection(socket_)
    , server(server_)
    , tcp_server(tcp_server_)
    , parse_proxy_protocol(parse_proxy_protocol_)
    , log(getLogger("TCPHandler"))
    , read_event(read_event_)
    , write_event(write_event_)
    , server_display_name(std::move(server_display_name_))
    , host_name(std::move(host_name_))
    , default_session_user(std::move(default_session_user_))
{
}

TCPHandler::TCPHandler(
    IServer & server_,
    TCPServer & tcp_server_,
    const Poco::Net::StreamSocket & socket_,
    TCPProtocolStackData & stack_data,
    std::string server_display_name_,
    std::string host_name_,
    std::optional<String> default_session_user_,
    const ProfileEvents::Event & read_event_,
    const ProfileEvents::Event & write_event_)
    : Poco::Net::TCPServerConnection(socket_)
    , server(server_)
    , tcp_server(tcp_server_)
    , log(getLogger("TCPHandler"))
    , is_from_introspection_port(stack_data.is_introspection)
    , forwarded_for(stack_data.forwarded_for)
    , certificate(stack_data.certificate)
    , read_event(read_event_)
    , write_event(write_event_)
    , default_database(stack_data.default_database)
    , server_display_name(std::move(server_display_name_))
    , host_name(std::move(host_name_))
    , default_session_user(std::move(default_session_user_))
{
    if (!forwarded_for.empty())
        LOG_TRACE(log, "Forwarded client address: {}", forwarded_for);
}


TCPHandler::~TCPHandler() = default;


void TCPHandler::runImpl()
{
    DB::setThreadName(ThreadName::TCP_HANDLER);

    try
    {
        extractConnectionSettingsFromContext(server.context());

        socket().setReceiveTimeout(receive_timeout);
        socket().setSendTimeout(send_timeout);
        socket().setNoDelay(true);

        in = std::make_shared<ReadBufferFromPocoSocketChunked>(socket(), read_event);

        /// Simulates a connection setup failure: for example, the buffer allocation
        /// above fails when the server memory limit is reached.
        fiu_do_on(FailPoints::tcp_handler_fail_connection_setup, {
            throw Exception(ErrorCodes::MEMORY_LIMIT_EXCEEDED,
                "Fail point {} is triggered", FailPoints::tcp_handler_fail_connection_setup);
        });

        /// Limit the total wall-clock time for the handshake phase to prevent
        /// slowloris-style attacks from holding a thread indefinitely.
        UInt64 handshake_timeout_ms = server.context()->getServerSettings()[ServerSetting::handshake_timeout_milliseconds];
        in->setHandshakeTimeout(handshake_timeout_ms);

        /// Support for PROXY protocol
        if (parse_proxy_protocol && !receiveProxyHeader())
            return;

        if (in->eof())
        {
            LOG_INFO(log, "Client has not sent any data.");
            return;
        }

        out = std::make_shared<AutoCanceledWriteBuffer<TCPHandlerPocoChunkedWriter>>(
            socket(), write_event, ProfileEvents::NativeProtocolSend);
    }
    catch (const Exception & e)
    {
        /// The allocation of the connection buffers can fail when the server memory limit
        /// is reached. If the exception is left to propagate, the socket is closed with the
        /// client's 'Hello' packet still unread, which makes the kernel send RST, and the
        /// client observes 'Connection reset by peer' without any explanation. Send the
        /// exception into the socket directly instead.
        tryLogCurrentException(log, "Cannot initialize connection");
        /// Writing to a timed-out TLS handshake would start it over for another window.
        if (e.code() != ErrorCodes::SOCKET_TIMEOUT || !secureHandshakePending(socket().impl()))
            trySendExceptionWithoutConnectionBuffers(e);
        return;
    }

    /// User will be authenticated here. It will also set settings from user profile into connection_context.
    try
    {
        receiveHello();

        if (!default_database.empty())
            DatabaseCatalog::instance().assertDatabaseExists(default_database);

        /// In interserver mode queries are executed without a session context.
        if (!is_interserver_mode)
            session->makeSessionContext();

        sendHello();

        if (client_tcp_protocol_version >= DBMS_MIN_PROTOCOL_VERSION_WITH_ADDENDUM)
            receiveAddendum();

        in->clearHandshakeTimeout();

        {
            /// Server side of chunked protocol negotiation.
            /// Server advertises its protocol capabilities (separate for send and receive channels) by sending
            /// in its 'Hello' response one of four types - chunked, notchunked, chunked_optional, notchunked_optional.
            /// Not optional types are strict meaning that server only supports this type, optional means that
            /// server prefer this type but capable to work in opposite.
            /// Client selects which type it is going to communicate based on the settings from config or arguments,
            /// and sends either "chunked" or "notchunked" protocol request in addendum section of handshake.
            /// Client can detect if server's protocol capabilities are not compatible with client's settings (for example
            /// server strictly requires chunked protocol but client's settings only allows notchunked protocol) - in such case
            /// client should interrupt this connection. However if client continues with incompatible protocol type request, server
            /// will send appropriate exception and disconnect client.

            auto is_chunked = [](const String & chunked_srv_str, const String & chunked_cl_str, const String & direction)
            {
                bool chunked_srv = chunked_srv_str.starts_with("chunked");
                bool optional_srv = chunked_srv_str.ends_with("_optional");
                bool chunked_cl = chunked_cl_str.starts_with("chunked");

                if (optional_srv)
                    return chunked_cl;

                if (chunked_cl != chunked_srv)
                    throw NetException(
                        ErrorCodes::NETWORK_ERROR,
                        "Incompatible protocol: {} is {}, client requested {}",
                        direction,
                        chunked_srv ? "chunked" : "notchunked",
                        chunked_cl ? "chunked" : "notchunked");

                return chunked_srv;
            };

            const auto connection_config = server.context()->getServerConnectionConfig();
            bool out_chunked = is_chunked(connection_config->proto_caps_send, proto_recv_chunked_cl, "send");
            bool in_chunked = is_chunked(connection_config->proto_caps_recv, proto_send_chunked_cl, "recv");

            if (out_chunked)
                out->enableChunked();
            if (in_chunked)
                in->enableChunked();
        }

        if (!is_interserver_mode)
        {
            /// If session created, then settings in session context has been updated.
            /// So it's better to update the connection settings for flexibility.
            extractConnectionSettingsFromContext(session->sessionContext());

            /// When connecting, the default database could be specified.
            if (!default_database.empty())
            {
                /// `database` is a real setting, so enforce its constraints on the connect-time
                /// database too: a profile that makes `database` `const` or restricts its values
                /// must reject a database chosen in the connection handshake consistently with
                /// `USE`, `SET database = ...` and the HTTP `?database=...` parameter.
                SettingsChanges database_change;
                database_change.setSetting("database", default_database);
                session->sessionContext()->checkSettingsConstraints(database_change, SettingSource::QUERY);
                session->sessionContext()->setCurrentDatabase(default_database);
            }
        }
    }
    catch (const Exception & e) /// Typical for an incorrect username, password, or address.
    {
        if (e.code() == ErrorCodes::CLIENT_HAS_CONNECTED_TO_WRONG_PORT)
        {
            LOG_DEBUG(log, "Client has connected to wrong port.");
            return;
        }

        if (e.code() == ErrorCodes::ATTEMPT_TO_READ_AFTER_EOF)
        {
            LOG_INFO(log, "Client has gone away.");
            return;
        }

        /// An interserver peer that failed authentication has not proven knowledge of the
        /// cluster secret, so nothing is serialized back to it (an exception would disclose
        /// error details, including whether the named cluster exists); the connection is just
        /// closed. The failure is recorded in `system.session_log`.
        if (is_interserver_mode && e.code() == ErrorCodes::AUTHENTICATION_FAILED)
            throw;

        try
        {
            /// We try to send error information to the client.
            sendException(e, send_exception_with_stack_trace);
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }

        throw;
    }

    registerConnectionIfNeeded();

    while (tcp_server.isOpen())
    {
        /// We don't really have session in interserver mode, new one is created for each query. It's better to reset it now.
        if (is_interserver_mode)
            session.reset();

        /// We are waiting for a packet from the client. Thus, every `poll_interval` seconds check whether we need to shut down.
        {
            Stopwatch idle_time;
            UInt64 timeout_us = std::min(poll_interval, idle_connection_timeout) * 1000000;

            while (tcp_server.isOpen() && !in->poll(timeout_us))
            {
                const auto elapsed_seconds = idle_time.elapsedSeconds();

                if (elapsed_seconds > static_cast<double>(idle_connection_timeout))
                {
                    LOG_TRACE(log, "Closing idle connection");
                    return;
                }

                if (elapsed_seconds > static_cast<double>(poll_interval) && query_count > 0)
                {
                    LOG_TRACE(log, "Resetting query count for idle connection");
                    query_count = 0;
                }
            }

            /// If we need to shut down, or client disconnects.
            if (!tcp_server.isOpen() || in->isCanceled() || in->eof())
            {
                LOG_TEST(log, "Closing connection (open: {}, in_canceled: {})", tcp_server.isOpen(), in->isCanceled());
                return;
            }
        }

        /** An exception during the execution of request (it must be sent over the network to the client).
         *  The client will be able to accept it, if it did not happen while sending another packet and the client has not disconnected yet.
         */
        std::unique_ptr<DB::Exception> exception;

        SCOPE_EXIT({
            if (exception)
            {
                if (exception->code() == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT)
                    LOG_INFO(log, getExceptionMessageAndPattern(*exception, send_exception_with_stack_trace));
                else
                    LOG_ERROR(log, getExceptionMessageAndPattern(*exception, send_exception_with_stack_trace));
            }
        });

        OpenTelemetry::TracingContextHolderPtr thread_trace_context;
        /// Initialized later. It has to be destroyed after query_state is destroyed.
        std::optional<QueryScope> query_scope;
        /// QueryState should be cleared before QueryScope, since otherwise
        /// the MemoryTracker will be wrong for possible deallocations.
        /// (i.e. deallocations from the Aggregator with two-level aggregation)
        /// Also it resets socket's timeouts.
        std::shared_ptr<QueryState> query_state;

        try
        {
            /** If Query - process it.
            *  If Ping or Cancel - go back to the beginning of outer loop.
            *  There may come settings for a separate query that modify `query_context`.
            */
            while (!query_state && receivePacketsExpectQuery(query_state))
            {
            }

            if (!query_state)
            {
                continue;
            }

            chassert(query_state);

            if (connectionLimitReached())
            {
                throw Exception(ErrorCodes::TCP_CONNECTION_LIMIT_REACHED, "Connection limit reached");
            }

            /// Set up tracing context for this query on current thread
            thread_trace_context = std::make_unique<OpenTelemetry::TracingContextHolder>("TCPHandler",
                query_state->query_context->getClientInfo().client_trace_context,
                query_state->query_context->getSettingsRef(),
                query_state->query_context->getOpenTelemetrySpanLog());
            thread_trace_context->root_span.kind = OpenTelemetry::SpanKind::SERVER;
            thread_trace_context->root_span.addAttribute("client.version", query_state->query_context->getClientInfo().getVersionStr());

            /// Fatal error callback can be called at any time, including when we already destroyed TCPHandler object that created the callback.
            /// To avoid accessing invalid memory, we capture all needed fields by value.
            /// If TCPHandler object is already destroyed, we don't need to send logs so we capture shared_ptrs as weak_ptrs.
            query_scope = QueryScope::create(
                query_state->query_context,
                /* fatal_error_callback */
                [tcp_protocol_version = this->client_tcp_protocol_version,
                 out_weak = std::weak_ptr<TCPHandlerPocoChunkedWriter>(this->out),
                 query_state_weak = std::weak_ptr<QueryState>(query_state),
                 callback_mutex_weak = std::weak_ptr<std::mutex>(callback_mutex)]
                {
                    auto query_state_ptr = query_state_weak.lock();
                    if (!query_state_ptr)
                        return;

                    auto out_ptr = out_weak.lock();
                    if (!out_ptr)
                        return;

                    auto callback_mutex_ptr = callback_mutex_weak.lock();
                    if (!callback_mutex_ptr)
                        return;

                    std::lock_guard lock(*callback_mutex_ptr);
                    sendLogs(*query_state_ptr, out_ptr, tcp_protocol_version);
                    out_ptr->sync();
                });

            if (query_state->run_query_in_background && session->sessionContext()
                && session->sessionContext()->getCurrentTransaction()
                && query_state->query_context->getSettingsRef()[Setting::throw_on_unsupported_query_inside_transaction])
                throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Background queries inside transactions are not supported");

            /// If query received, then settings in query_context has been updated.
            /// So it's better to update the connection settings for flexibility.
            extractConnectionSettingsFromContext(query_state->query_context);

            /// Sync timeouts on client and server during current query to avoid dangling queries on server.
            /// It should be reset at the end of query.
            query_state->timeout_setter = std::make_unique<TimeoutSetter>(socket(), send_timeout, receive_timeout);

            SCOPE_EXIT(logQueryDuration(*query_state));

            /// Should we send internal logs to client?
            const auto client_logs_level = query_state->query_context->getSettingsRef()[Setting::send_logs_level];
            if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_SERVER_LOGS
                && client_logs_level != LogsLevel::none)
            {
                query_state->logs_queue = std::make_shared<InternalTextLogsQueue>();
                query_state->logs_queue->max_priority = Poco::Logger::parseLevel(client_logs_level.toString());
                query_state->logs_queue->setSourceRegexp(query_state->query_context->getSettingsRef()[Setting::send_logs_source_regexp]);
                CurrentThread::attachInternalTextLogsQueue(query_state->logs_queue, client_logs_level);
            }

            if (client_tcp_protocol_version >= DBMS_MIN_PROTOCOL_VERSION_WITH_INCREMENTAL_PROFILE_EVENTS && shouldSendProfileEvents(*query_state))
            {
                query_state->profile_queue = std::make_shared<InternalProfileEventsQueue>(std::numeric_limits<int>::max());
                CurrentThread::attachInternalProfileEventsQueue(query_state->profile_queue);
            }

            if (!is_interserver_mode)
                session->checkIfUserIsStillValid();

            if (query_state->stage == QueryProcessingStage::QueryPlan)
            {
                /// A plan from another server of a cluster, which has proven that it knows the cluster secret, is always
                /// accepted. A plan from a client is accepted only with `process_query_plan_packet`.
                if (!is_interserver_authenticated
                    && !session->globalContext()->getServerSettings()[ServerSetting::process_query_plan_packet])
                {
                    /// The cluster is the one the initiator used: a `Distributed` table or the `cluster` table function
                    /// puts its own cluster into `cluster_for_parallel_replicas` of the query it sends.
                    if (query_state->query_context->getClientInfo().collaborate_with_initiator)
                        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                            "A plan fragment of parallel replicas is accepted only from a server of a cluster with a `secret`. "
                            "Configure the same `secret` for the cluster `{}` on all its servers, "
                            "or enable process_query_plan_packet in server config.",
                            query_state->query_context->getSettingsRef()[Setting::cluster_for_parallel_replicas].value);
                    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                        "Reading of QueryPlan packet from a client is disabled. "
                        "Enable process_query_plan_packet in server config, configure a `secret` for the cluster "
                        "or disable serialize_query_plan setting.");
                }

                query_state->query_context->setQueryPlanDeserializationCallback([&query_state]()
                {
                    if (!query_state->plan_and_sets)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Expected query plan packet for QueryPlan stage");

                    return query_state->plan_and_sets;
                });
            }

            if (!query_state->run_query_in_background)
            {
                query_state->query_context->setExternalTablesInitializer([this, &query_state] (ContextPtr context)
                {
                    if (context != query_state->query_context)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected context in external tables initializer");

                    std::lock_guard lock(*callback_mutex);

                    checkIfQueryCanceled(*query_state);

                    try
                    {
                        /// Get blocks of temporary tables
                        readTemporaryTables(*query_state);

                        /// Reset the input stream, as we received an empty block while receiving external table data.
                        /// So, the stream has been marked as cancelled and we can't read from it anymore.
                        query_state->block_in.reset();
                        query_state->maybe_compressed_in.reset(); /// For more accurate accounting by MemoryTracker.
                    }
                    catch (...)
                    {
                        query_state->stop_query = true;
                        throw;
                    }
                });
            }

            /// With the formatted encoding, the `input` function reads the data the same way as with the HTTP interface,
            /// from the data of the query (see `executeQuery`), not from `Native` blocks received with these callbacks.
            if (!query_state->run_query_in_background && query_state->data_encoding == Protocol::DataEncoding::Native)
            {
                /// Send structure of columns to client for function input()
                query_state->query_context->setInputInitializer([this, &query_state] (ContextPtr context, const ColumnsDescription & columns, const Block & header)
                {

                    if (context != query_state->query_context)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected context in Input initializer");

                    std::lock_guard lock(*callback_mutex);

                    checkIfQueryCanceled(*query_state);

                    query_state->need_receive_data_for_input = true;

                    /// Send ColumnsDescription for input storage.
                    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_COLUMN_DEFAULTS_METADATA
                        && query_state->query_context->getSettingsRef()[Setting::input_format_defaults_for_omitted_fields])
                    {
                        sendTableColumns(*query_state, columns);
                    }

                    /// Send block to the client - input storage structure.
                    query_state->input_header = header;
                    sendData(*query_state, query_state->input_header);
                    sendTimezone(*query_state);
                    out->sync();

                    /// Update flag after reading external tables
                    query_state->read_all_data = false;
                });

                query_state->query_context->setInputBlocksReaderCallback([this, &query_state] (ContextPtr context) -> Block
                {
                    if (context != query_state->query_context)
                        throw Exception(ErrorCodes::LOGICAL_ERROR, "Unexpected context in InputBlocksReader");

                    try
                    {
                        std::lock_guard lock(*callback_mutex);

                        checkIfQueryCanceled(*query_state);

                        try
                        {
                            if (receivePacketsExpectData(*query_state))
                                return query_state->block_for_input;

                            query_state->block_in.reset();
                            query_state->maybe_compressed_in.reset();
                            query_state->received_all_data_for_input = true;
                            return {};
                        }
                        catch (...)
                        {
                            query_state->stop_query = true;
                            query_state->received_all_data_for_input = true;
                            throw;
                        }
                    }
                    catch (...)
                    {
                        killQueryIfStoppedByClient(*query_state);
                        throw;
                    }
                });
            }

            customizeContext(query_state->query_context);

            if (!query_state->run_query_in_background)
            {
                /// This callback is needed for requesting read tasks inside pipeline for distributed processing
                query_state->query_context->setClusterFunctionReadTaskCallback([this, &query_state]() -> ClusterFunctionReadTaskResponsePtr
                {
                    Stopwatch watch;
                    CurrentMetrics::Increment callback_metric_increment(CurrentMetrics::ReadTaskRequestsSent);

                    try
                    {
                        std::lock_guard lock(*callback_mutex);

                        checkIfQueryCanceled(*query_state);

                        try
                        {
                            sendReadTaskRequest();

                            ProfileEvents::increment(ProfileEvents::ReadTaskRequestsSent);

                            auto res = receiveClusterFunctionReadTaskResponse(*query_state);

                            ProfileEvents::increment(ProfileEvents::ReadTaskRequestsSentElapsedMicroseconds, watch.elapsedMicroseconds());

                            return res;
                        }
                        catch (...)
                        {
                            query_state->stop_query = true;
                            throw;
                        }
                    }
                    catch (...)
                    {
                        killQueryIfStoppedByClient(*query_state);
                        throw;
                    }
                });

                query_state->query_context->setMergeTreeAllRangesCallback(
                    [this, &query_state](InitialAllRangesAnnouncement announcement) -> std::optional<InitialAllRangesAnnouncementResponse>
                    {
                        Stopwatch watch;
                        CurrentMetrics::Increment callback_metric_increment(CurrentMetrics::MergeTreeAllRangesAnnouncementsSent);

                        /// Stands in for a follower that is still planning while the initiator gives up on it.
                        fiu_do_on(FailPoints::parallel_replicas_delay_announcement, { sleepForMilliseconds(3000); });

                        try
                        {
                            std::lock_guard lock(*callback_mutex);

                            /// A `Cancel` during the announcement exchange must stop this replica, not turn into
                            /// "return what you have": there is no partial result to return before the ranges have
                            /// even been handed out, and `processCancel` would otherwise return without setting
                            /// `stop_query`, letting the announcement go out to an initiator that has already
                            /// disconnected (`Broken pipe`). Secondary queries inherit
                            /// `partial_result_on_first_cancel` from the initiator, so this has to be turned off
                            /// explicitly, the same way `readTemporaryTables` does it.
                            auto off_setting_guard = TurnOffBoolSettingTemporary(query_state->allow_partial_result_on_first_cancel);

                            /// The initiator may have given up on this replica while it was planning, and it
                            /// stops waiting for this announcement when it does. Look for the `Cancel` packet
                            /// now rather than at the next interactive-delay tick, so the announcement is not
                            /// written into a socket nobody reads.
                            receivePacketsExpectCancel(*query_state, /* force= */ true);
                            checkIfQueryCanceled(*query_state);

                            try
                            {
                                const auto announcement_mode = announcement.mode;
                                const bool wants_analyzed_ranges = announcement.wants_analyzed_ranges;
                                sendMergeTreeAllRangesAnnouncement(*query_state, std::move(announcement));
                                ProfileEvents::increment(ProfileEvents::MergeTreeAllRangesAnnouncementsSent);
                                ProfileEvents::increment(
                                    ProfileEvents::MergeTreeAllRangesAnnouncementsSentElapsedMicroseconds, watch.elapsedMicroseconds());

                                /// Older initiators (protocol < ANNOUNCEMENT_RESPONSE) don't send a response.
                                if (client_parallel_replicas_protocol_version < DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_ANNOUNCEMENT_RESPONSE)
                                    return std::nullopt;

                                /// In `Default` mode the initiator sends the response only when it was asked for the
                                /// analyzed ranges (see `RemoteQueryExecutor::processMergeTreeInitialReadAnnouncement`),
                                /// which an initiator older than this field cannot have been.
                                /// Don't block on a packet that will never arrive.
                                if (announcement_mode == CoordinationMode::Default
                                    && (!wants_analyzed_ranges
                                        || client_parallel_replicas_protocol_version < DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_ANALYZED_RANGES_REQUEST))
                                    return std::nullopt;

                                return receiveAllRangesAnnouncementResponse(*query_state);
                            }
                            catch (...)
                            {
                                query_state->stop_query = true;
                                throw;
                            }
                        }
                        catch (...)
                        {
                            killQueryIfStoppedByClient(*query_state);
                            throw;
                        }
                    });

                query_state->query_context->setMergeTreeReadTaskCallback(
                    [this, &query_state](ParallelReadRequest request) -> std::optional<ParallelReadResponse>
                    {
                        Stopwatch watch;
                        CurrentMetrics::Increment callback_metric_increment(CurrentMetrics::MergeTreeReadTaskRequestsSent);

                        try
                        {
                            std::lock_guard lock(*callback_mutex);

                            checkIfQueryCanceled(*query_state);

                            try
                            {
                                sendMergeTreeReadTaskRequest(std::move(request));

                                fiu_do_on(FailPoints::parallel_replicas_reading_response_timeout, {
                                    throw NetException(
                                        ErrorCodes::SOCKET_TIMEOUT, "Simulated network error on the first attempt to get a task from the coordinator");
                                });

                                ProfileEvents::increment(ProfileEvents::MergeTreeReadTaskRequestsSent);
                                auto res = receivePartitionMergeTreeReadTaskResponse(*query_state);
                                ProfileEvents::increment(ProfileEvents::MergeTreeReadTaskRequestsSentElapsedMicroseconds, watch.elapsedMicroseconds());
                                return res;
                            }
                            catch (...)
                            {
                                query_state->stop_query = true;
                                throw;
                            }
                        }
                        catch (...)
                        {
                            killQueryIfStoppedByClient(*query_state);
                            throw;
                        }
                    });

                query_state->query_context->setBlockMarshallingCallback(
                    [this, &query_state](const Block & block)
                    {
                        const auto & query_settings = query_state->query_context->getSettingsRef();
                        return convertColumnsToBLOBs(
                            block,
                            getCompressionCodec(query_settings, query_state->compression),
                            client_tcp_protocol_version,
                            getNativeWireFormatSettings(query_state->query_context),
                            !query_settings[Setting::low_cardinality_allow_in_native_format]);
                    });

                query_state->query_context->setInteractiveCancelCallback(
                    [this, &query_state]()
                    {
                        try
                        {
                            std::lock_guard lock(*callback_mutex);

                            if (!query_state->need_receive_data_for_input && !query_state->need_receive_data_for_insert)
                                receivePacketsExpectCancel(*query_state);

                            if (query_state->stop_read_return_partial_result)
                                return true;

                            sendInteractiveUpdates(*query_state);
                            return false;
                        }
                        catch (...)
                        {
                            killQueryIfStoppedByClient(*query_state);
                            throw;
                        }
                    });
            }

            if (client_tcp_protocol_version < DBMS_MIN_REVISION_WITH_OUT_OF_ORDER_BUCKETS_IN_AGGREGATION)
                query_state->query_context->setSetting("enable_producing_buckets_out_of_order_in_aggregation", false);

            /// If `collect_connection_metrics` was `false` after authentication, register the connection now.
            registerConnectionIfNeeded();
            /// Set the connection to idle in `system.connections` at each exit from this scope. This includes exceptions.
            connection_handle.setActive(query_state->query_context->getCurrentQueryId());
            SCOPE_EXIT(connection_handle.setIdle());

            /// The data of an `INSERT` in the formatted encoding is read by the pipeline, as the body of an HTTP request is.
            /// A query run in the background outlives the connection, so it cannot read the data from it.
            ReadBufferUniquePtr formatted_input;
            if (query_state->data_encoding == Protocol::DataEncoding::Formatted && !query_state->run_query_in_background)
                formatted_input = std::make_unique<ReadBufferFromFormattedData>(
                    [this, &query_state](Memory<> & data) { return receiveFormattedInput(*query_state, data); });

            /// The result of `INSERT ... RETURNING` is sent while the data is received, so the data and the result would be
            /// read and written under the same `callback_mutex` by different threads, which would deadlock on full socket buffers.
            /// The query is rejected before its input format is created, so the client is not asked for the data.
            QueryFlags query_flags;
            query_flags.reject_insert_returning = query_state->data_encoding == Protocol::DataEncoding::Formatted;
            /// The client sends the data that follows the inline data of an `INSERT` only when the query asks for it, so a query
            /// run in the background, which cannot read it, does not know whether it has all the data and is rejected.
            query_flags.data_may_follow_query_text = query_state->data_encoding == Protocol::DataEncoding::Formatted;

            /// Processing Query
            std::tie(query_state->parsed_query, query_state->io) = executeQuery(
                query_state->query, query_state->query_context, query_flags, query_state->stage, /*result_details=*/ nullptr, std::move(formatted_input));

            after_check_cancelled.restart();
            after_send_progress.restart();

            if (query_state->io.pipeline.pushing())
            {
                /// The pipeline of an `INSERT` reads the formatted data itself, so it is completed.
                if (query_state->data_encoding == Protocol::DataEncoding::Formatted)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "The pipeline of a query with the formatted data encoding expects Native blocks");

                /// FIXME: check explicitly that insert query suggests to receive data via native protocol,
                query_state->need_receive_data_for_insert = true;
                processInsertQuery(*query_state);
                query_state->io.onFinish();

                /// `onFinish` increments some profile events yet (e.g. `QueryTimeMicroseconds`), so send what is
                /// left of them, for the initiator of a distributed query to charge them to its quotas over profile events.
                std::lock_guard lock(*callback_mutex);
                sendInsertProfileEvents(*query_state, /* final_report = */ true);
            }
            else if (query_state->io.pipeline.pulling())
            {
                processOrdinaryQuery(*query_state);
                query_state->io.onFinish();

                /// Send the remaining counters together with those added by `onFinish`. For short queries
                /// with no interactive updates this is the only `ProfileEvents` packet.
                std::lock_guard lock(*callback_mutex);
                sendSelectProfileEvents(*query_state);
            }
            else if (query_state->io.pipeline.completed())
            {
                {
                    CompletedPipelineExecutor executor(query_state->io.pipeline);

                    /// Should not check for cancel in case of input.
                    if (auto callback = query_state->query_context->getInteractiveCancelCallback();
                        !query_state->need_receive_data_for_input && callback)
                    {
                        executor.setCancelCallback(std::move(callback), interactive_delay / 1000);
                        /// The callback sends `ProfileEvents` packets periodically, so the client accepts them
                        /// at any moment, including right before an `Exception`.
                        query_state->sending_interactive_updates = true;
                    }

                    executor.execute();
                }

                query_state->io.onFinish();

                /// Send final progress after calling onFinish(), since it will update the progress.
                ///
                /// NOTE: we cannot send Progress for regular INSERT (with VALUES)
                /// without breaking protocol compatibility, but it can be done
                /// by increasing revision.
                {
                    std::lock_guard lock(*callback_mutex);
                    sendProgress(*query_state);
                    sendSelectProfileEvents(*query_state);
                }
            }
            else
            {
                query_state->io.onFinish();

                // Send final progress if query had completed pipeline which was executed separately
                // in a such case those completed pipeline uses cancellation callback for sending intermediate progress.
                if (auto * create_query = query_state->parsed_query->as<ASTCreateQuery>();
                    create_query && create_query->isCreateQueryWithImmediateInsertSelect())
                {
                    std::lock_guard lock(*callback_mutex);
                    sendProgress(*query_state);
                    sendSelectProfileEvents(*query_state);
                }
            }

            /// Do it before sending end of stream, to have a chance to show log message in client.
            query_scope->logPeakMemoryUsage();

            {
                std::lock_guard lock(*callback_mutex);
                sendLogs(*query_state);
                sendEndOfStream(*query_state);

                /// A detached query or an early-finished `input` (for example at `LIMIT`) leaves client `Data` packets unread,
                /// and so does a query that stops reading its formatted data before the end (`FormattedData` packets).
                if (!query_state->read_all_data
                    && (query_state->run_query_in_background || query_state->need_receive_data_for_input
                        || query_state->isReceivingFormattedInput()))
                {
                    /// This is an early flush specifically for the paths that drain the input.
                    /// `skipData` can block while waiting for the trailing client `Data` packet,
                    /// so `EndOfStream` must reach the client before entering it.
                    ///
                    /// Other successful paths proceed directly to `finalizeOut`, which finalizes
                    /// the compression wrapper and synchronizes `out`, so moving `sync` before
                    /// the condition would be redundant for them.
                    out->sync();

                    /// `EndOfStream` is already sent, so the client expects nothing more for this query,
                    /// and an `Exception` sent after it would break the protocol. A protocol violation
                    /// in the drain (an out-of-place packet, a malformed block) closes the connection silently.
                    try
                    {
                        skipData(*query_state);
                    }
                    catch (...)
                    {
                        query_state->cancelOut(out);
                        tryLogCurrentException(log, "Can't skip excessive input packets after the end of the query. Close connection.");
                        return;
                    }
                }
            }

            query_state->finalizeOut(out);
        }
        catch (const Exception & e)
        {
            exception.reset(e.clone());
        }
        catch (const Poco::Exception & e)
        {
            exception = std::make_unique<DB::Exception>(Exception::CreateFromPocoTag{}, e);
        }
// Server should die on std logic errors in debug, like with chassert()
// or ErrorCodes::LOGICAL_ERROR. This helps catch these errors in tests.
#ifdef DEBUG_OR_SANITIZER_BUILD
        catch (const std::logic_error & e)
        {
            tryLogCurrentException(log);
            if (query_state)
                query_state->io.onException();
            exception = std::make_unique<DB::Exception>(Exception::CreateFromSTDTag{}, e);
            sendException(*exception, send_exception_with_stack_trace);
            std::abort();
        }
#endif
        catch (const std::exception & e)
        {
            exception = std::make_unique<DB::Exception>(Exception::CreateFromSTDTag{}, e);
        }
        catch (...)
        {
            exception = std::make_unique<DB::Exception>(getCurrentExceptionMessageAndPattern(false), ErrorCodes::UNKNOWN_EXCEPTION);
        }

        if (exception)
        {
            auto exception_code = exception->code();

            if (!query_state)
                return;

            try
            {
                exception->rethrow();
            }
            catch (const Exception &)
            {
                query_state->io.onException(exception_code != ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT);
            }

             /// Authentication failure with interserver secret
            /// - early exit without trying to send the exception to the client.
            /// Because the server should not try to skip (parse, decompress) the remaining packets sent by the client,
            /// as it will lead to additional work and unneeded exposure to unauthenticated connections.

            /// Note that the exception AUTHENTICATION_FAILED can be here in two cases:
            /// 1. The authentication in receiveHello is skipped with "interserver secret",
            /// postponed to receiving the query, and then failed.
            /// 2. Receiving exception from a query using a table function to authenticate with another server.
            /// In this case, the user is already authenticated with this server,
            /// is_interserver_mode is false, and we can send the exception to the client normally.

            if (is_interserver_mode && !is_interserver_authenticated)
            {
                /// Interserver authentication is done only after we read the query.
                /// This fact can be abused by producing exception before or while we read the query.
                /// To avoid any potential exploits, we simply close connection on any exceptions
                /// that happen before the first query is authenticated with the cluster secret.
                query_state->cancelOut(out);
                return;
            }

            if (exception_code == ErrorCodes::UNKNOWN_PACKET_FROM_CLIENT)
            {
                query_state->cancelOut(out);
                return;
            }

            /// If the exception happened during initial query parsing (before
            /// `query_context` was created at the end of `processQuery`), the
            /// input buffer is in an unknown state: the failing read may have
            /// consumed only part of the packet, leaving trailing bytes that
            /// will be misinterpreted as the next packet on this connection.
            /// The only safe option is to close the connection.
            if (!query_state->query_context)
            {
                try
                {
                    std::lock_guard lock(*callback_mutex);
                    sendException(*exception, send_exception_with_stack_trace);
                }
                catch (...) // NOLINT(bugprone-empty-catch)
                {
                    /// Ok: failed to send the exception, but we're closing anyway.
                }
                query_state->cancelOut(out);
                return;
            }

            if (thread_trace_context)
                thread_trace_context->root_span.addAttribute(*exception);

            if (!out || out->isCanceled())
            {
                query_state->cancelOut(out);
                return;
            }

            try
            {
                std::lock_guard lock(*callback_mutex);

                /// Try to send logs to client, but it could be risky too
                /// Assume that we can't break output here
                sendLogs(*query_state);

                /// Flush the tail of the profile events accumulated since the last periodic report,
                /// so that the initiator of a distributed query charges them to the quotas over
                /// profile events even when this query fails. Only do it while streaming the result
                /// of a `SELECT` or executing a completed pipeline (e.g. a secondary `INSERT SELECT` of
                /// `parallel_distributed_insert_select`), where `ProfileEvents` packets are already sent
                /// periodically, or for a secondary `INSERT` that has received all its data: its initiator (`RemoteInserter`)
                /// is then waiting for the end of the query and accepts the final report, the same as
                /// on the success path (`sendInsertProfileEvents` checks the query kind and the protocol
                /// version). In other states the clients do not expect them before the `Exception`.
                if (query_scope && (query_state->streaming_select_result || query_state->sending_interactive_updates))
                    sendSelectProfileEvents(*query_state);
                else if (query_scope && query_state->need_receive_data_for_insert && query_state->read_all_data
                    && query_kind != ClientInfo::QueryKind::INITIAL_QUERY)
                    sendInsertProfileEvents(*query_state, /* final_report = */ true);
            }
            catch (const Exception & e)
            {
                if (e.code() == ErrorCodes::MEMORY_LIMIT_EXCEEDED)
                {
                    tryLogCurrentException(log, "Can't send logs to client. But we will try to send the exception.");
                }
                else
                {
                    query_state->cancelOut(out);
                    return;
                }
            }
            catch (...)
            {
                query_state->cancelOut(out);
                tryLogCurrentException(log, "Can't send logs to client. Close connection.");
                return;
            }

            try
            {
                std::lock_guard lock(*callback_mutex);

                if (exception_code == ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT)
                {
                    sendEndOfStream(*query_state);
                    out->sync();
                }
                else
                    sendException(*exception, send_exception_with_stack_trace);
            }
            catch (...)
            {
                query_state->cancelOut(out);
                tryLogCurrentException(log, "Can't send exception to client. Close connection.");
                return;
            }

            try
            {
                std::lock_guard lock(*callback_mutex);

                /// A query packet is always followed by one or more data packets.
                /// If some of those data packets are left, try to skip them - but only from a packet
                /// boundary. Skipping from inside a packet parses its remaining bytes as packets of
                /// their own, deserializing whatever they say and then blocking until `receive_timeout`.
                if (!query_state->read_all_data && query_state->at_packet_boundary
                    && exception_code != ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT)
                    skipData(*query_state);
            }
            catch (...)
            {
                query_state->cancelOut(out);
                tryLogCurrentException(log, "Can't skip excessive input packets after the exception. Close connection.");
                return;
            }

            /// We close the connection after an exception if there is something wrong with the connection,
            /// otherwise we try to preserve it and reuse for other queries. A half-read packet counts
            /// as wrong: the next query would read the rest of it as a packet of its own.
            if (!query_state->at_packet_boundary || exception_code == ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT
                || exception_code == ErrorCodes::USER_EXPIRED || exception_code == ErrorCodes::TCP_CONNECTION_LIMIT_REACHED)
            {
                LOG_DEBUG(log, "Going to close connection due to exception: {}", exception->message());
                query_state->finalizeOut(out);
                return;
            }

            if (in->isCanceled())
            {
                LOG_DEBUG(log, "Going to close connection because the input stream was canceled");
                query_state->finalizeOut(out);
                return;
            }

            LOG_TRACE(log, "Logs and exception has been sent. The connection is preserved.");
        }

        query_state->finalizeOut(out);
    }
}


void TCPHandler::logQueryDuration(QueryState & state)
{
    if (state.query_duration_already_logged)
        return;
    state.query_duration_already_logged = true;
    auto elapsed_sec = state.watch.elapsedSeconds();
    /// We already logged more detailed info if we read some rows
    if (elapsed_sec < 1.0 && state.progress.read_rows)
        return;
    LOG_DEBUG(log, "Processed in {:.3f} sec.", elapsed_sec);
}


void TCPHandler::extractConnectionSettingsFromContext(const ContextPtr & context)
{
    const auto & settings = context->getSettingsRef();
    send_exception_with_stack_trace = settings[Setting::calculate_text_stack_trace];
    send_timeout = settings[Setting::send_timeout];
    receive_timeout = settings[Setting::receive_timeout];
    poll_interval = settings[Setting::poll_interval];
    idle_connection_timeout = settings[Setting::idle_connection_timeout];
    interactive_delay = settings[Setting::interactive_delay];
    sleep_in_send_tables_status = settings[Setting::sleep_in_send_tables_status_ms];
    unknown_packet_in_send_data = settings[Setting::unknown_packet_in_send_data];
    sleep_after_receiving_query = settings[Setting::sleep_after_receiving_query_ms];
}


bool TCPHandler::receivePacketsExpectQuery(std::shared_ptr<QueryState> & state)
{
    UInt64 packet_type = 0;
    readVarUInt(packet_type, *in);

    switch (packet_type)
    {
        case Protocol::Client::Hello:
            throwUnexpectedPacket(packet_type);

        case Protocol::Client::Data:
        case Protocol::Client::Scalar:
            /// The payload is deliberately left unread: nothing consumes it here (the connection
            /// closes with no reply), and in interserver mode the connection is not authenticated
            /// until the Query packet, so reading it would deserialize a peer-chosen type.
            ///
            /// Name that case for what it is: an unauthenticated peer, so that `runImpl` answers it
            /// the way it answers every other interserver authentication failure.
            if (is_interserver_mode && !is_interserver_authenticated)
                throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
                    "Unexpected data packet received before interserver authentication");
            throwUnexpectedPacket(packet_type);

        case Protocol::Client::Ping:
            writeVarUInt(Protocol::Server::Pong, *out);
            out->finishChunk();
            out->sync();
            return false;

        case Protocol::Client::Cancel:
            return false;

        case Protocol::Client::TablesStatusRequest:
            processTablesStatusRequest();
            return false;

        case Protocol::Client::IgnoredPartUUIDs:
            processObsoleteIgnoredPartUUIDs();

        case Protocol::Client::Query:
            processQuery(state);
            return true;

        default:
            throw Exception(ErrorCodes::UNKNOWN_PACKET_FROM_CLIENT, "Unknown packet {} from client", toString(packet_type));
    }
}


bool TCPHandler::receivePacketsExpectDataConcurrentWithExecutor(QueryState & state, PushingPipelineExecutor * executor)
{
    std::lock_guard lock(*callback_mutex);
    try
    {
        return receivePacketsExpectData(state, executor);
    }
    catch (...)
    {
        state.stop_query = true;
        throw;
    }
}

bool TCPHandler::receivePacketsExpectData(QueryState & state, PushingPipelineExecutor * executor)
{
    /// Poll interval should not be greater than receive_timeout
    constexpr UInt64 min_timeout_us = 5000; // 5 ms
    UInt64 timeout_us = std::max(
            min_timeout_us,
            std::min(
                poll_interval * 1000000,
                static_cast<UInt64>(receive_timeout.totalMicroseconds())));

    Stopwatch watch;

    while (tcp_server.isOpen() || !server.isCancelled())
    {
        {
            if (executor && !in->poll(0))
                executor->parkCPUSlot();
            SCOPE_EXIT({
                if (executor)
                    executor->unparkCPUSlot();
            });

            while (!in->poll(timeout_us))
            {
                size_t elapsed = size_t(watch.elapsedSeconds());
                if (elapsed > size_t(receive_timeout.totalSeconds()))
                {
                    throw NetException(ErrorCodes::SOCKET_TIMEOUT,
                                    "Timeout exceeded while receiving data from client. Waited for {} seconds, timeout is {} seconds.",
                                    elapsed, receive_timeout.totalSeconds());
                }
            }
        }

        UInt64 packet_type = 0;
        /// The type is a varuint, so a client can leave the input mid-packet by truncating it.
        state.at_packet_boundary = false;
        readVarUInt(packet_type, *in);

        switch (packet_type)
        {
            case Protocol::Client::Query:
            case Protocol::Client::Hello:
            case Protocol::Client::TablesStatusRequest:
                throwUnexpectedPacket(packet_type);

            case Protocol::Client::IgnoredPartUUIDs:
                processObsoleteIgnoredPartUUIDs();

            case Protocol::Client::FormattedData:
            {
                /// Only after `FormattedDataRequest` and until the empty packet; otherwise the payload is not read.
                if (!state.isReceivingFormattedInput())
                    throwUnexpectedPacket(packet_type);

                const bool has_data = processFormattedData(state);
                if (!has_data)
                    state.read_all_data = true;
                return has_data;
            }

            case Protocol::Client::Data:
            case Protocol::Client::Scalar:
            {
                /// The client sends the data of the query in `FormattedData` packets.
                if (state.isReceivingFormattedInput())
                    throwUnexpectedPacket(packet_type);

                bool empty_block = false;
                if (state.skipping_data)
                    empty_block = !skipDataPacket(state);
                else
                    empty_block = !processData(state, packet_type == Protocol::Client::Scalar);
                if (empty_block)
                    state.read_all_data = true;
                return !empty_block;
            }

            case Protocol::Client::QueryPlan:
                return receiveQueryPlan(state);

            case Protocol::Client::DataflowStatistics:
                /// Not data: the caller must not take it for a block.
                receiveDataflowStatistics(state);
                continue;

            case Protocol::Client::Ping:
                /// The result is being sent concurrently by another thread, so we cannot write to `out` here.
                if (state.send_result_while_receiving_data_for_input)
                    throwUnexpectedPacket(packet_type);

                state.at_packet_boundary = true;  /// no body
                writeVarUInt(Protocol::Server::Pong, *out);
                out->finishChunk();
                out->sync();
                continue;

            case Protocol::Client::Cancel:
                state.at_packet_boundary = true;  /// no body, and `processCancel` throws
                processCancel(state);
                return false; // We return false from this function as if no more data received

            default:
                throw Exception(ErrorCodes::UNKNOWN_PACKET_FROM_CLIENT, "Unknown packet {} from client", toString(packet_type));
        }
    }

    chassert(!tcp_server.isOpen() && server.isCancelled());
    throw Exception(ErrorCodes::ABORTED, "Server shutdown is called");
}


void TCPHandler::readTemporaryTables(QueryState & state)
{
    sendLogs(state);
    out->sync();

    /// no sense in partial_result_on_first_cancel setting when temporary data is read.
    auto off_setting_guard = TurnOffBoolSettingTemporary(state.allow_partial_result_on_first_cancel);

    while (receivePacketsExpectData(state))
    {
        /// Data upload can take a long time, so send logs and profile events without waiting for it to finish.
        sendLogs(state);
        sendInsertProfileEvents(state);
        out->sync();
    }
}


void TCPHandler::skipData(QueryState & state)
{
    if (in->isCanceled())
        return;

    state.skipping_data = true;
    SCOPE_EXIT({ state.skipping_data = false; });

    size_t blocks = 0;
    while (receivePacketsExpectData(state))
        ++blocks;
    LOG_TRACE(log, "Discarded {} blocks", blocks);
}


void TCPHandler::startInsertQuery(QueryState & state)
{
    std::lock_guard lock(*callback_mutex);

    /// Send ColumnsDescription for insertion table
    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_COLUMN_DEFAULTS_METADATA)
    {
        if (state.query_context->getSettingsRef()[Setting::input_format_defaults_for_omitted_fields])
        {
            if (state.query_context->hasInsertionTableColumnsDescription())
                sendTableColumns(state, *state.query_context->getInsertionTableColumnsDescription());
        }
    }

    /// Send block to the client - table structure.
    sendData(state, state.io.pipeline.getHeader());
    sendLogs(state);
    out->sync();

    /// Update flag after reading external tables
    state.read_all_data = false;
}


AsynchronousInsertQueue::PushResult TCPHandler::processAsyncInsertQuery(QueryState & state, AsynchronousInsertQueue & insert_queue)
{
    using PushResult = AsynchronousInsertQueue::PushResult;

    startInsertQuery(state);
    Squashing squashing(std::make_shared<const Block>(state.input_header), 0, state.query_context->getSettingsRef()[Setting::async_insert_max_data_size]);

    /// The block outlives this query once queued, so it is charged to a tracker of its own from the start.
    auto queued_data_tracker = tryCreateMemoryTrackerUnderCurrentQuery(VariableContext::Process);
    if (queued_data_tracker)
        queued_data_tracker->setDriftExpected();

    /// The reader lives as long as the query, so it is not queued data.
    initBlockInput(state);

    std::optional<MemoryTrackerSwitcher> switcher;
    if (queued_data_tracker)
        switcher.emplace(queued_data_tracker.get());

    while (receivePacketsExpectDataConcurrentWithExecutor(state))
    {
        squashing.setHeader(state.block_for_insert.cloneEmpty());

        squashing.add({state.block_for_insert.getColumns(), state.block_for_insert.rows()});
        auto result_chunk = Squashing::squash(squashing.generate(/*flush_if_enough_size*/ true), squashing.getHeader());

        {
            /// Log rows and writers are the query's, not queued data.
            switcher.reset();
            std::lock_guard lock(*callback_mutex);
            /// Data upload can take a long time, so send logs and profile events without waiting for it to finish.
            sendLogs(state);
            sendInsertProfileEvents(state);
            out->sync();
            if (queued_data_tracker)
                switcher.emplace(queued_data_tracker.get());
        }

        if (result_chunk)
        {
            switcher.reset();
            auto result = squashing.getHeader()->cloneWithColumns(result_chunk.detachColumns());
            return PushResult
            {
                .status = PushResult::TOO_MUCH_DATA,
                .insert_block = std::move(result),
            };
        }
    }

    Chunk result_chunk = Squashing::squash(
        squashing.flush(),
        squashing.getHeader());
    if (!result_chunk)
    {
        switcher.reset();
        return insert_queue.pushQueryWithBlock(
            state.parsed_query, squashing.getHeader()->cloneWithoutColumns(), state.query_context, std::move(queued_data_tracker));
    }

    auto result = squashing.getHeader()->cloneWithColumns(result_chunk.detachColumns());
    switcher.reset();
    return insert_queue.pushQueryWithBlock(state.parsed_query, std::move(result), state.query_context, std::move(queued_data_tracker));
}


void TCPHandler::processInsertQuery(QueryState & state)
{
    size_t num_threads = state.io.pipeline.getNumThreads();

    auto run_executor = [&](auto & executor, Block processed_data)
    {
        PushingPipelineExecutor * single_thread_executor = nullptr;
        if constexpr (std::is_same_v<decltype(executor), PushingPipelineExecutor &>)
            single_thread_executor = &executor;

        try
        {
            /// Made above the rest of the lines,
            /// so that in case of `start` function throws an exception,
            /// client receive exception before sending data.
            executor.start();

            if (!processed_data.empty())
                executor.push(std::move(processed_data));
            else
                startInsertQuery(state);

            while (receivePacketsExpectDataConcurrentWithExecutor(state, single_thread_executor))
            {
                executor.push(std::move(state.block_for_insert));

                std::lock_guard lock(*callback_mutex);
                /// Data upload can take a long time, so send logs and profile events without waiting for it to finish.
                sendLogs(state);
                sendInsertProfileEvents(state);
                out->sync();
            }

            executor.finish();
        }
        catch (...)
        {
            killQueryIfStoppedByClient(state);
            cancelExecutorOnException(executor, log);
            throw;
        }
    };

    Block processed_block;
    const auto & settings = state.query_context->getSettingsRef();

    auto * insert_queue = state.query_context->tryGetAsynchronousInsertQueue();
    const auto & insert_query = assert_cast<const ASTInsertQuery &>(*state.parsed_query);

    bool async_insert_enabled = settings[Setting::async_insert];
    if (insert_query.table_id)
        if (auto table = DatabaseCatalog::instance().tryGetTable(insert_query.table_id, state.query_context))
            async_insert_enabled |= table->areAsynchronousInsertsEnabled();

    if (insert_queue && async_insert_enabled && !insert_query.select
        && !AsynchronousInsertQueue::checkInsideTransaction(state.query_context))
    {
        auto result = processAsyncInsertQuery(state, *insert_queue);
        if (result.status == AsynchronousInsertQueue::PushResult::OK)
        {
            /// Reset pipeline because it may hold write lock for some storages.
            state.io.resetPipeline(/*cancel=*/true);
            if (settings[Setting::wait_for_async_insert])
            {
                auto timeout = saturatedMilliseconds(settings[Setting::wait_for_async_insert_timeout].totalMilliseconds());
                size_t timeout_ms = timeout.count();
                auto wait_status = result.future.wait_for(timeout);

                if (wait_status == std::future_status::deferred)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "Got future in deferred state");

                if (wait_status == std::future_status::timeout)
                    throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Wait for async insert timeout ({} ms) exceeded", timeout_ms);

                auto progress_result = result.future.get();

                /// Report the written rows/bytes as progress so that the client
                /// and query_log reflect the actual insert stats.
                if (auto process_list_elem = state.query_context->getProcessListElement())
                {
                    process_list_elem->updateProgressOut(Progress(WriteProgress(progress_result.rows, progress_result.bytes)));
                    process_list_elem->updateProgressIn(Progress(ReadProgress(progress_result.rows, progress_result.bytes)));
                }
            }

            {
                std::lock_guard lock(*callback_mutex);
                if (client_tcp_protocol_version >= DBMS_MIN_PROTOCOL_VERSION_WITH_PROGRESS_IN_ASYNC_INSERT)
                    sendProgress(state);
                sendInsertProfileEvents(state, /* final_report = */ true);
            }
            return;
        }
        if (result.status == AsynchronousInsertQueue::PushResult::TOO_MUCH_DATA)
        {
            LOG_DEBUG(log, "Setting async_insert=1, but INSERT query will be executed synchronously because it has too much data");
            processed_block = std::move(result.insert_block);
        }
    }

    if (num_threads > 1)
    {
        PushingAsyncPipelineExecutor executor(state.io.pipeline);
        run_executor(executor, std::move(processed_block));
    }
    else
    {
        PushingPipelineExecutor executor(state.io.pipeline);
        run_executor(executor, std::move(processed_block));
    }

    std::lock_guard lock(*callback_mutex);
    sendInsertProfileEvents(state, /* final_report = */ true);
}


void TCPHandler::processOrdinaryQuery(QueryState & state)
{
    auto & pipeline = state.io.pipeline;

    const bool discard_query_data = state.query_context->getSettingsRef()[Setting::discard_query_data]
        && state.query_context->getClientInfo().query_kind == ClientInfo::QueryKind::INITIAL_QUERY;

    /// Declared before the executor: its threads may still push blocks into the format until the executor is destroyed.
    std::optional<FormattedQueryResult> formatted_result;

    if (state.data_encoding == Protocol::DataEncoding::Formatted)
    {
        /// The `SETTINGS` clause of the query is applied after the settings of the `Query` packet. An automatic value there
        /// means the choice of the client, which sees where the result is written.
        std::optional<UInt64> client_chart_text_height;
        for (const auto & [name, is_auto] : terminal_dependent_output_setting_checks)
        {
            const auto * value = state.terminal_dependent_output_settings.tryGet(name);
            if (!value || !is_auto(state.query_context->getSettingsRef()))
                continue;

            /// The height of the chart for the terminal of the client stays automatic: an explicit `chart_text_height`
            /// would change the layout of the chart (see `FormatSettings::Chart::auto_text_height`).
            if (name == "chart_text_height")
                client_chart_text_height = value->safeGet<UInt64>();
            else
                state.query_context->setSetting(name, *value);
        }

        /// The result of a streaming query is shown as soon as it arrives, and all of it, as the client does in `initOutputFormat`:
        /// a `Pretty` format would drop every row after `output_format_pretty_max_rows`, even an explicit one.
        if (state.parsed_query && hasStreamingTableExpression(*state.parsed_query))
        {
            state.query_context->setSetting("output_format_pretty_squash_consecutive_ms", Field(0));
            state.query_context->setSetting("output_format_pretty_squash_max_wait_ms", Field(0));
            state.query_context->setSetting("output_format_pretty_max_rows", Field(std::numeric_limits<UInt64>::max()));
        }

        /// The result is encoded in the same format as with the HTTP interface. Nothing is written with `discard_query_data`.
        String format_name;
        if (discard_query_data)
            format_name = "Null";
        else if (!state.client_output_format.empty())
            format_name = state.client_output_format;
        else
            format_name = getOutputFormatNameOfQueryResult(state.query_context, state.parsed_query);
        FormatSettings format_settings = getFormatSettings(state.query_context);
        const String content_type = FormatFactory::instance().getContentType(format_name, format_settings);
        if (client_chart_text_height)
            format_settings.chart.auto_text_height = *client_chart_text_height;

        formatted_result.emplace(
            format_name,
            pipeline.getHeader(),
            state.query_context,
            format_settings,
            state.progress_for_formatted_result.fetchAndResetPiecewiseAtomically(),
            [this, &state](std::string_view data)
            {
                std::lock_guard lock(*callback_mutex);
                sendFormattedData(state, data);
                out->sync();
            });

        std::lock_guard lock(*callback_mutex);
        sendResultFormat(format_name, content_type);
        out->sync();
    }
    else
    {
        /// Send header-block, to allow client to prepare output format for data to send.
        const auto & header = pipeline.getHeader();

        if (!header.empty())
        {
            sendData(state, header);
            out->sync();
        }
    }

    state.streaming_select_result = true;

    /// INSERT ... RETURNING with the data sent by the client: the pipeline reads the data with `input` callbacks,
    /// and the result is sent while the client is still sending the data - the client reads it between sending the blocks.
    /// The thread reading the data holds `callback_mutex` while waiting for the data. If we sent the result under this mutex,
    /// we would not read the data while blocked on sending the result, and the client would not read the result
    /// while blocked on sending the data. So, until all the data is received, only the result is sent, without the mutex.
    state.send_result_while_receiving_data_for_input = state.need_receive_data_for_input && !state.received_all_data_for_input;
    if (state.send_result_while_receiving_data_for_input && formatted_result)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The data of a query with the formatted data encoding cannot be received in Native blocks");

    {
        PullingAsyncPipelineExecutor executor(pipeline);
        pipeline.setConcurrencyControl(state.query_context->getSettingsRef()[Setting::use_concurrency_control]);
        CurrentMetrics::Increment query_thread_metric_increment{CurrentMetrics::QueryThread};

        try
        {
            Block block;
            while (executor.pull(block, interactive_delay / 1000))
            {
                if (state.send_result_while_receiving_data_for_input && !state.received_all_data_for_input)
                {
                    if (!block.empty() && !state.io.null_format && !discard_query_data)
                    {
                        sendData(state, block);
                        out->sync();
                    }
                    continue;
                }

                bool stop_read_return_partial_result = false;
                {
                    std::lock_guard lock(*callback_mutex);
                    receivePacketsExpectCancel(state);
                    stop_read_return_partial_result = state.stop_read_return_partial_result;
                }

                if (stop_read_return_partial_result)
                {
                    executor.cancelReading();
                }

                {
                    std::lock_guard lock(*callback_mutex);

                    if (after_send_progress.elapsed() / 1000 >= interactive_delay)
                    {
                        /// Some time passed and there is a progress.
                        after_send_progress.restart();
                        sendInteractiveUpdates(state);
                    }
                    else
                        sendLogs(state);

                    // Block might be empty in case of timeout, i.e. there is no data to process
                    if (!block.empty() && !state.io.null_format && !discard_query_data && !formatted_result)
                    {
                        /// An older initiator cannot receive the number of rows of a block with no columns, so the
                        /// rows of this part of the result would be lost there. Fail rather than return a wrong result.
                        /// No data was sent yet, so an initiator with `skip_unavailable_shards_mode` set to
                        /// `unavailable_or_exception_before_processing` skips this shard, which is what that mode asks for.
                        if (block.columns() == 0 && client_tcp_protocol_version < DBMS_MIN_REVISION_WITH_COLUMN_LESS_BLOCK_ROW_COUNT)
                            throw Exception(
                                ErrorCodes::NOT_IMPLEMENTED,
                                "Cannot send {} rows that carry no columns: the client speaks protocol revision {}, "
                                "and sending the number of rows of a block with no columns requires revision {}. "
                                "Upgrade the server that initiates the query",
                                block.rows(),
                                client_tcp_protocol_version,
                                DBMS_MIN_REVISION_WITH_COLUMN_LESS_BLOCK_ROW_COUNT);

                        sendData(state, block);
                    }

                    out->sync();
                }

                /// Outside of `callback_mutex`: the format sends the bytes itself, under the mutex.
                /// `null_format` is not checked: it comes from the format of the query, and the format that the client
                /// resolved replaces it. A `Null` format, chosen either way, writes nothing by itself.
                if (formatted_result)
                {
                    formatted_result->onProgress(state.progress_for_formatted_result.fetchAndResetPiecewiseAtomically());
                    if (!block.empty() && !discard_query_data)
                        formatted_result->write(block);
                }
            }
        }
        catch (...)
        {
            killQueryIfStoppedByClient(state);
            cancelExecutorOnException(executor, log);
            throw;
        }

        /** If data has run out, we will send the profiling data and total values to
          * the last zero block to be able to use
          * this information in the suffix output of stream.
          * If the request was interrupted, then `sendTotals` and other methods could not be called,
          *  because we have not read all the data yet,
          *  and there could be ongoing calculations in other threads at the same time.
          */


        if (formatted_result)
        {
            {
                std::lock_guard lock(*callback_mutex);
                /// An early-finished `input` leaves `Data` packets, which are not `Cancel`. `runImpl` reads them after `EndOfStream`.
                if (!state.need_receive_data_for_input || state.received_all_data_for_input)
                    receivePacketsExpectCancel(state);
            }

            /// Outside of `callback_mutex`, see above.
            formatted_result->onProgress(state.progress_for_formatted_result.fetchAndResetPiecewiseAtomically());
            formatted_result->finalize(executor.getTotalsBlock(), executor.getExtremesBlock(), executor.getProfileInfo());
        }

        std::lock_guard lock(*callback_mutex);

        if (!formatted_result)
        {
            if (!state.need_receive_data_for_input || state.received_all_data_for_input)
                receivePacketsExpectCancel(state);

            if (!discard_query_data)
            {
                sendTotals(state, executor.getTotalsBlock());
                sendExtremes(state, executor.getExtremesBlock());
            }
        }
        sendProfileInfo(state, executor.getProfileInfo());
        sendProgress(state);
        sendLogs(state);

        /// The empty block marks the end of the result in `Native` blocks. The end of the formatted result is `EndOfStream`.
        if (!formatted_result)
            sendData(state, {});

        sendProgress(state);
    }
}


void TCPHandler::processTablesStatusRequest()
{
    /// `TablesStatusRequest` is sent during connection establishment, before any query
    /// authenticates the connection with the cluster secret. In interserver mode the request
    /// is authenticated with a cluster-secret hash that also covers the request body (mirroring
    /// the per-query secret hash `processQuery` computes over the query text), so a relayed hash
    /// cannot be reused for a different set of tables. On that path the hash precedes the body on
    /// the wire, so the body is deserialized to recompute the digest — but the tables are only
    /// *resolved* (existence / readonly / replication-delay) after the hash has been validated.
    /// An unauthenticated request that will be rejected is refused *before* its body is read, so an
    /// unauthenticated peer cannot make the server deserialize an arbitrary request.
    TablesStatusRequest request;
    ContextPtr context_to_resolve_table_names;
    if (is_interserver_mode)
    {
        if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_TABLES_STATUS)
        {
            std::string received_hash;
            readStringBinary(received_hash, *in, 32);

            /// Deserialize the body so its digest can bind the hash (same as `processQuery` reading
            /// the query before validating the per-query secret hash). Tables are resolved only after
            /// the hash validates below.
            request.read(*in, client_tcp_protocol_version);

            SecretString cluster_secret;
            try
            {
                cluster_secret = server.context()->getCluster(cluster)->getSecret();
            }
            catch (const Exception & e)
            {
                throw Exception::createRuntime(ErrorCodes::AUTHENTICATION_FAILED, e.message());
            }

            if (salt.empty() || cluster_secret.empty())
                throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
                    "Interserver authentication failed for TablesStatusRequest (no salt/cluster secret)");

            /// Mirrors the per-query secret hash, reusing the salt/nonce from the Hello, and
            /// binds the requested tables so a relayed hash cannot be reused for another set.
            /// `StringWithMemoryTracking` routes the digest/hash duplicate of
            /// the potentially large request through the throwing memory-tracker path.
            StringWithMemoryTracking data(salt);
            data += std::to_string(nonce.value());
            data += cluster_secret;
            data += "TablesStatusRequest";
            data += request.getAuthDigest();

            if (encodeSHA256(data) != received_hash)
                throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
                    "Interserver authentication failed for TablesStatusRequest");
        }
        else if (server.context()->getServerSettings()[ServerSetting::interserver_tables_status_require_auth]
                 && !is_interserver_authenticated)
        {
            /// Older client that sends no hash: rejected by default
            /// (`interserver_tables_status_require_auth` defaults to true), *before* reading the
            /// body so an unauthenticated peer cannot make us deserialize its request. Operators can
            /// turn the setting off as a temporary opt-out for a mixed-version rolling upgrade.
            throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
                "TablesStatusRequest requires interserver authentication");
        }
        else
        {
            /// Old client authenticated by an earlier query on this connection, or auth not required:
            /// no hash to bind the body to, so just read it.
            request.read(*in, client_tcp_protocol_version);
        }

        /// In the interserver mode session context does not exist, because authentication is done for each query.
        /// We also cannot create query context earlier, because it cannot be created before authentication,
        /// but query is not received yet. So we have to do this trick.
        ContextMutablePtr fake_interserver_context = Context::createCopy(server.context());
        if (!default_database.empty())
            fake_interserver_context->setCurrentDatabase(default_database);
        context_to_resolve_table_names = fake_interserver_context;
    }
    else
    {
        chassert(session);
        context_to_resolve_table_names = session->sessionContext();
        request.read(*in, client_tcp_protocol_version);
    }

    TablesStatusResponse response;
    for (const QualifiedTableName & table_name: request.tables)
    {
        auto resolved_id = context_to_resolve_table_names->tryResolveStorageID({table_name.database, table_name.table});
        /// `ContextAccess::isGranted` would add every requested name to the session's `QueryPrivilegesInfo`,
        /// which is shared between all sessions and queries, so check the access rights directly.
        if (!is_interserver_mode
            && (!resolved_id || !resolved_id.hasDatabase()
                || !context_to_resolve_table_names->getAccess()->getAccessRightsWithImplicit()->isGranted(
                AccessType::SHOW_TABLES, resolved_id.getDatabaseName(), resolved_id.getTableName())))
            continue;

        StoragePtr table = DatabaseCatalog::instance().tryGetTable(resolved_id, context_to_resolve_table_names);
        if (!table)
            continue;

        TableStatus status;
        /// The initiator asks about this table by name, so a lazily loaded replica is loaded to report its delay.
        /// A table function is not executed for that: it can take as long as its remote source answers,
        /// and the initiator asks while it connects, before every query to the table.
        if (auto * replicated_table = castStorage<StorageReplicatedMergeTree>(resolveStorageProxyLoading(table), DeferredTable::Skip).get())
        {
            status.is_replicated = true;
            status.absolute_delay = static_cast<UInt32>(replicated_table->getAbsoluteDelay());
            status.is_readonly = replicated_table->isTableReadOnly();
        }
        else
            status.is_replicated = false;

        response.table_states_by_id.emplace(table_name, std::move(status));
    }

    writeVarUInt(Protocol::Server::TablesStatusResponse, *out);

    /// For testing hedged requests
    if (unlikely(sleep_in_send_tables_status.totalMilliseconds()))
    {
        out->sync();
        std::chrono::milliseconds ms(sleep_in_send_tables_status.totalMilliseconds());
        std::this_thread::sleep_for(ms);
    }

    response.write(*out, client_tcp_protocol_version);

    out->finishChunk();
    out->sync();
}


void TCPHandler::sendReadTaskRequest()
{
    writeVarUInt(Protocol::Server::ReadTaskRequest, *out);

    out->finishChunk();
    out->sync();
}


void TCPHandler::sendMergeTreeAllRangesAnnouncement(QueryState &, InitialAllRangesAnnouncement announcement)
{
    writeVarUInt(Protocol::Server::MergeTreeAllRangesAnnouncement, *out);
    announcement.serialize(*out, client_parallel_replicas_protocol_version, client_tcp_protocol_version);

    out->finishChunk();
    out->sync();
}


void TCPHandler::sendMergeTreeReadTaskRequest(ParallelReadRequest request)
{
    writeVarUInt(Protocol::Server::MergeTreeReadTaskRequest, *out);
    request.serialize(*out, client_parallel_replicas_protocol_version, client_tcp_protocol_version);

    out->finishChunk();
    out->sync();
}


void TCPHandler::sendProfileInfo(QueryState &, const ProfileInfo & info)
{
    writeVarUInt(Protocol::Server::ProfileInfo, *out);
    info.write(*out, client_tcp_protocol_version);

    out->finishChunk();
}


void TCPHandler::sendTotals(QueryState & state, const Block & totals)
{
    if (totals.empty())
        return;

    initBlockOutput(state, totals);

    writeVarUInt(Protocol::Server::Totals, *out);
    writeStringBinary("", *out);

    state.block_out->write(totals);
    if (state.maybe_compressed_out != out)
        state.maybe_compressed_out->next();
    out->finishChunk();
}


void TCPHandler::sendExtremes(QueryState & state, const Block & extremes)
{
    if (extremes.empty())
        return;

    initBlockOutput(state, extremes);

    writeVarUInt(Protocol::Server::Extremes, *out);
    writeStringBinary("", *out);

    state.block_out->write(extremes);
    if (state.maybe_compressed_out != out)
        state.maybe_compressed_out->next();
    out->finishChunk();
}


bool TCPHandler::shouldSendProfileEvents(const QueryState & state) const
{
    /// The initiator of a distributed query charges the profile events reported by the remote servers to
    /// the quotas over profile events of the initiating user, so a secondary query reports them regardless
    /// of `send_profile_events`: the setting could be turned off by the `SETTINGS` clause of the query
    /// (applied after the settings of the query packet), or by a constraint of the user on this server
    /// (to which the settings of a secondary query are clamped), and bypass the limits.
    return query_kind == ClientInfo::QueryKind::SECONDARY_QUERY
        || state.query_context->getSettingsRef()[Setting::send_profile_events];
}


void TCPHandler::sendProfileEvents(QueryState & state)
{
    if (!shouldSendProfileEvents(state))
        return;

    Stopwatch stopwatch;
    Block block = ProfileEvents::getProfileEvents(host_name, state.profile_queue, state.last_sent_snapshots);
    if (block.rows() != 0)
    {
        initProfileEventsBlockOutput(state, block);

        writeVarUInt(Protocol::Server::ProfileEvents, *out);
        writeStringBinary("", *out);

        state.profile_events_block_out->write(block);
        if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_COMPRESSED_LOGS_PROFILE_EVENTS_COLUMNS
            && state.maybe_compressed_out != out)
            state.profile_events_block_out->flush();
        out->finishChunk();

        auto elapsed_milliseconds = stopwatch.elapsedMilliseconds();
        if (elapsed_milliseconds > 100)
            LOG_DEBUG(log, "Sending profile events block with {} rows, {} bytes took {} milliseconds",
                block.rows(), block.bytes(), elapsed_milliseconds);
    }
}


void TCPHandler::sendSelectProfileEvents(QueryState & state)
{
    if (client_tcp_protocol_version < DBMS_MIN_PROTOCOL_VERSION_WITH_INCREMENTAL_PROFILE_EVENTS)
        return;

    sendProfileEvents(state);
}


void TCPHandler::sendInsertProfileEvents(QueryState & state, bool final_report)
{
    if (client_tcp_protocol_version < DBMS_MIN_PROTOCOL_VERSION_WITH_PROFILE_EVENTS_IN_INSERT)
        return;
    /// The initiator of a distributed `INSERT` (`RemoteInserter`) does not read the packets of the remote
    /// server while it sends the data, so the periodic reports could fill the socket buffers on both sides
    /// and deadlock. But it waits for the end of the query after sending all the data, and charges the
    /// final report to the quotas over profile events of the initiating user.
    /// Older initiators do not expect even the final report and fail on it.
    if (query_kind != ClientInfo::QueryKind::INITIAL_QUERY
        && (!final_report || client_tcp_protocol_version < DBMS_MIN_PROTOCOL_VERSION_WITH_PROFILE_EVENTS_IN_SECONDARY_INSERT))
        return;

    sendProfileEvents(state);
}


void TCPHandler::sendTimezone(QueryState & state)
{
    if (client_tcp_protocol_version < DBMS_MIN_PROTOCOL_VERSION_WITH_TIMEZONE_UPDATES)
        return;

    const String & tz = state.query_context->getSettingsRef()[Setting::session_timezone].value;

    LOG_DEBUG(log, "TCPHandler::sendTimezone(): {}", tz);
    writeVarUInt(Protocol::Server::TimezoneUpdate, *out);
    writeStringBinary(tz, *out);

    out->finishChunk();
}


bool TCPHandler::receiveProxyHeader()
{
    if (in->eof())
    {
        LOG_WARNING(log, "Client has not sent any data.");
        return false;
    }

    String forwarded_address;

    /// Only PROXYv1 is supported.
    /// Validation of protocol is not fully performed.

    /// No `expect_eof`: except for the `UNKNOWN` health check below, the client sends its handshake
    /// right after the header, so the connection does not end at the limit. An over-long header is
    /// rejected anyway, by carrying no `\r\n` within these 107 bytes.
    LimitReadBuffer limit_in(*in, {.read_no_more=107}); /// Maximum length from the specs.

    assertString("PROXY ", limit_in);

    if (limit_in.eof())
    {
        LOG_WARNING(log, "Incomplete PROXY header is received.");
        return false;
    }

    /// TCP4 / TCP6 / UNKNOWN
    if ('T' == *limit_in.position())
    {
        assertString("TCP", limit_in);

        if (limit_in.eof())
        {
            LOG_WARNING(log, "Incomplete PROXY header is received.");
            return false;
        }

        if ('4' != *limit_in.position() && '6' != *limit_in.position())
        {
            LOG_WARNING(log, "Unexpected protocol in PROXY header is received.");
            return false;
        }

        bool is_tcp6 = ('6' == *limit_in.position());

        ++limit_in.position();
        assertChar(' ', limit_in);

        /// Read the first field and ignore other.
        readStringUntilWhitespace(forwarded_address, limit_in);

        if (is_tcp6)
            forwarded_address = "[" + forwarded_address + "]";

        /// Skip second field (destination address)
        assertChar(' ', limit_in);
        skipStringUntilWhitespace(limit_in);
        assertChar(' ', limit_in);

        /// Read source port
        String port;
        readStringUntilWhitespace(port, limit_in);

        forwarded_address += ":" + port;

        /// Skip until \r\n
        while (!limit_in.eof() && *limit_in.position() != '\r')
            ++limit_in.position();
        assertString("\r\n", limit_in);
    }
    else if (checkString("UNKNOWN", limit_in))
    {
        /// This is just a health check, there is no subsequent data in this connection.

        while (!limit_in.eof() && *limit_in.position() != '\r')
            ++limit_in.position();
        assertString("\r\n", limit_in);
        return false;
    }
    else
    {
        LOG_WARNING(log, "Unexpected protocol in PROXY header is received.");
        return false;
    }

    LOG_TRACE(log, "Forwarded client address from PROXY header: {}", forwarded_address);
    forwarded_for = std::move(forwarded_address);
    return true;
}


namespace
{

std::string formatHTTPErrorResponseWhenUserIsConnectedToWrongPort(const Poco::Util::AbstractConfiguration & config, bool is_secure)
{
    std::string tcp_port_config = is_secure ? "tcp_port_secure" : "tcp_port";
    std::string http_port_config = is_secure ? "https_port" : "http_port";

    std::string result = fmt::format(
        "HTTP/1.0 400 Bad Request\r\n\r\n"
        "Port {} is for clickhouse-client program\r\n",
        config.getString(tcp_port_config));

    if (config.has(http_port_config))
    {
        result += fmt::format(
            "You must use port {} for HTTP.\r\n",
            config.getString(http_port_config));
    }

    result += "You can also use the /play endpoint for interactive queries\r\n"
              "and the /dashboard endpoint for the Dashboard.\r\n";

    return result;
}

}


std::unique_ptr<Session> TCPHandler::makeSession()
{
    auto interface = is_interserver_mode ? ClientInfo::Interface::TCP_INTERSERVER : ClientInfo::Interface::TCP;

    auto res = std::make_unique<Session>(server.context(), interface, socket().secure(), certificate);

    res->setForwardedFor(forwarded_for);
    res->setClientName(client_name);
    res->setClientVersion(client_version_major, client_version_minor, client_version_patch, client_tcp_protocol_version);
    res->setConnectionClientVersion(client_version_major, client_version_minor, client_version_patch, client_tcp_protocol_version);
    res->setClientInterface(interface);

    /// A session is made after the first packet of the connection is read, so the TLS handshake has been done.
    if (const auto * secure_socket = dynamic_cast<const Poco::Net::SecureStreamSocketImpl *>(socket().impl()))
    {
        res->setTLSServerNameIndication(secure_socket->getServerNameIndication());
        res->setTLSConnectionParameters(getTLSConnectionParameters(secure_socket->ssl()));
    }

    return res;
}


/// Maximum size of a string field during the Hello handshake.
/// Applied before authentication to prevent unauthenticated clients
/// from consuming excessive memory. See #52501.
static constexpr size_t MAX_HELLO_STRING_SIZE = NativeProtocolHandshake::MAX_STRING_SIZE;

/** The externally granted roles are a serialized list of role names. Both the size of the list and
  * the number of names in it come from the peer, and in interserver mode they are read before the
  * secret hash of the query is checked, so bound them.
  */
static constexpr size_t MAX_EXTRA_ROLES_SIZE = 1024 * 1024;
static constexpr size_t MAX_EXTRA_ROLES = 65536;
/// A role name is an identifier, and it is resized to its declared size before its value arrives.
static constexpr size_t MAX_EXTRA_ROLE_NAME_SIZE = 64 * 1024;

void TCPHandler::receiveHello()
{
    /// Receive `hello` packet.
    UInt64 packet_type = 0;
    String user;
    String password;

    readVarUInt(packet_type, *in);

    if (packet_type != Protocol::Client::Hello)
    {
        /** If you accidentally accessed the HTTP protocol for a port destined for an internal TCP protocol,
          * Then instead of the packet type, there will be G (GET) or P (POST), in most cases.
          */
        if (packet_type == 'G' || packet_type == 'P')
        {
            writeString(formatHTTPErrorResponseWhenUserIsConnectedToWrongPort(server.config(), socket().secure()), *out);
            out->sync();
            throw Exception(ErrorCodes::CLIENT_HAS_CONNECTED_TO_WRONG_PORT, "Client has connected to wrong port");
        }
        else
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
                               "Unexpected packet from client (expected Hello, got {})", packet_type);
    }

    NativeProtocolHandshake::readClientHello(
        *in, client_name, client_version_major, client_version_minor, client_tcp_protocol_version, default_database, user, password);

    /// An empty user name means the default session user: the `default_session_user`
    /// server setting, possibly overridden for this listener in the `protocols` section.
    /// The substitution is remembered to make sure that a connection with an empty user name
    /// can never be treated as an interserver or SSH-marked connection, even if the configured
    /// default session user is (mis)set to one of the marker values.
    bool user_substituted_by_default = false;
    if (user.empty())
    {
        user = default_session_user ? *default_session_user
                                    : String(server.context()->getServerSettings()[ServerSetting::default_session_user]);
        user_substituted_by_default = true;

        /// The default session user can be explicitly configured to be empty to prohibit
        /// connections without a user name. The reject is recorded in `system.session_log` as a
        /// login failure, so that prohibited anonymous attempts remain auditable.
        if (user.empty())
        {
            auto exception = Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT, "Unexpected packet from client (no user in Hello package)");
            session = makeSession();
            session->onAuthenticationFailure(user, getClientAddress(session->getClientInfo()), exception);
            throw exception; /// NOLINT
        }
    }

    auto users_to_ignore_early_memory_limit_check = server.context()->getUsersToIgnoreEarlyMemoryLimitCheck();
    if (!(users_to_ignore_early_memory_limit_check && users_to_ignore_early_memory_limit_check->contains(user)))
        CurrentMemoryTracker::check();

    LOG_DEBUG(log, "Connected {} version {}.{}.{}, revision: {}{}{}.",
        client_name,
        client_version_major, client_version_minor, client_version_patch,
        client_tcp_protocol_version,
        (!default_database.empty() ? ", database: " + default_database : ""),
        (!user.empty() ? ", user: " + user : "")
    );

    is_interserver_mode = !user_substituted_by_default && (user == EncodedUserInfo::USER_INTERSERVER_MARKER) && password.empty();
    if (is_interserver_mode)
    {
        if (parse_proxy_protocol && !server.context()->getServerSettings()[ServerSetting::tcp_with_proxy_allow_interserver_mode])
        {
            auto exception
                = Exception(ErrorCodes::AUTHENTICATION_FAILED, "Interserver mode is disabled for connections to tcp_with_proxy_port");
            session = makeSession();
            session->onAuthenticationFailure(/* user_name= */ std::nullopt, getClientAddressNoThrow(), exception);
            throw exception; /// NOLINT
        }

        if (client_tcp_protocol_version < DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V2)
        {
            auto exception = Exception(ErrorCodes::AUTHENTICATION_FAILED,
                "Interserver mode is not supported for client protocol revision {}, the minimum is {}",
                client_tcp_protocol_version, DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V2);
            session = makeSession();
            session->onAuthenticationFailure(/* user_name= */ std::nullopt, getClientAddressNoThrow(), exception);
            throw exception; /// NOLINT
        }

        processClusterNameAndSalt();

        /// Reject interserver mode unless the cluster has a `<secret>`; otherwise any client
        /// could enter interserver mode and exercise pre-auth protocol packets. An unknown
        /// cluster (`getCluster` throws) is rejected the same way, so an unauthenticated peer
        /// cannot distinguish the two cases. The failure is recorded in `system.session_log`
        /// via `onAuthenticationFailure`, and the connection is closed without serializing
        /// the exception back to the unauthenticated peer (see the handshake catch block).
        try
        {
            SecretString cluster_secret;
            try
            {
                cluster_secret = server.context()->getCluster(cluster)->getSecret();
            }
            catch (const Exception & e)
            {
                throw Exception::createRuntime(ErrorCodes::AUTHENTICATION_FAILED, e.message());
            }

            if (cluster_secret.empty())
                throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
                    "Interserver authentication failed: cluster '{}' is not configured with a secret", cluster);

            if (client_tcp_protocol_version < DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V3 && salt.starts_with(INTERSERVER_SALT_MARKER_V3))
                throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
                    "Interserver authentication failed: the initiator uses the secret hash of protocol revision {}, but declares revision {}",
                    DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V3, client_tcp_protocol_version);
        }
        catch (const Exception & e)
        {
            if (e.code() != ErrorCodes::AUTHENTICATION_FAILED)
                throw;

            session = makeSession();
            session->onAuthenticationFailure(/* user_name= */ std::nullopt, getClientAddressNoThrow(), e);
            throw;
        }

        return;
    }

    is_ssh_based_auth = !user_substituted_by_default && user.starts_with(EncodedUserInfo::SSH_KEY_AUTHENTICAION_MARKER) && password.empty();
    if (is_ssh_based_auth)
        user.erase(0, std::string_view(EncodedUserInfo::SSH_KEY_AUTHENTICAION_MARKER).size());

    session = makeSession();
    const auto & client_info = session->getClientInfo();

    /// Authentication with SSL user certificate
    if (dynamic_cast<Poco::Net::SecureStreamSocketImpl*>(socket().impl()))
    {
        Poco::Net::SecureStreamSocket secure_socket(socket());
        if (secure_socket.havePeerCertificate())
        {
            X509Certificate peer_certificate(secure_socket.peerCertificate());
            /// Remember the certificate for session_log regardless of whether certificate authentication
            /// succeeds: the connection may fall back to another method, but the certificate was presented.
            session->setClientCertificate(peer_certificate);
            try
            {
                session->authenticate(
                    SSLCertificateCredentials{user, peer_certificate.extractAllSubjects()},
                    getClientAddress(client_info), socket().peerAddress());
                return;
            }
            catch (const Exception & e)
            {
                if (e.code() != DB::ErrorCodes::AUTHENTICATION_FAILED)
                    throw;

                tryLogCurrentException(log, "SSL authentication failed, falling back to password authentication", LogsLevel::information);
                /// ^^ Log at debug level instead of default error level as authentication failures are not an unusual event.
            }
        }
    }

#if USE_SSH
    /// Perform handshake for SSH authentication
    if (is_ssh_based_auth)
    {
        if (client_tcp_protocol_version < DBMS_MIN_REVISION_WITH_SSH_AUTHENTICATION)
            throw Exception(ErrorCodes::UNSUPPORTED_METHOD, "Cannot authenticate user with SSH key, because client version is too old");

        readVarUInt(packet_type, *in);
        if (packet_type != Protocol::Client::SSHChallengeRequest)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT, "Server expected to receive a packet for requesting a challenge string");

        auto create_challenge = []()
        {
            String challenge(32, '\0');
            if (RAND_bytes(reinterpret_cast<unsigned char *>(challenge.data()), static_cast<int>(challenge.size())) != 1)
                throw Exception(ErrorCodes::OPENSSL_ERROR, "Cannot generate the challenge for SSH key authentication: {}", getOpenSSLErrors());
            return challenge;
        };

        String challenge = create_challenge();
        writeVarUInt(Protocol::Server::SSHChallenge, *out);
        writeStringBinary(challenge, *out);
        out->sync();

        String signature;
        readVarUInt(packet_type, *in);
        if (packet_type != Protocol::Client::SSHChallengeResponse)
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT, "Server expected to receive a packet with a response for a challenge");
        readStringBinary(signature, *in, MAX_HELLO_STRING_SIZE);

        auto prepare_string_for_ssh_validation = [&](const String & username, const String & challenge_)
        {
            String output;
            output.append(std::to_string(client_tcp_protocol_version));
            output.append(default_database);
            output.append(username);
            output.append(challenge_);
            return output;
        };

        auto cred = SshCredentials(user, signature, prepare_string_for_ssh_validation(user, challenge));
        session->authenticate(cred, getClientAddress(client_info), socket().peerAddress());
        return;
    }
#endif

    session->authenticate(user, password, getClientAddress(client_info), socket().peerAddress());
}


void TCPHandler::receiveAddendum()
{
    NativeProtocolHandshake::readClientAddendumQuotaKey(*in, client_tcp_protocol_version, quota_key);

    if (!is_interserver_mode)
        session->setQuotaClientKey(quota_key);

    NativeProtocolHandshake::readClientAddendumAfterQuotaKey(
        *in,
        client_tcp_protocol_version,
        proto_send_chunked_cl,
        proto_recv_chunked_cl,
        client_parallel_replicas_protocol_version,
        client_query_plan_serialization_capabilities);
}


void TCPHandler::sendHello()
{
    writeVarUInt(Protocol::Server::Hello, *out);
    writeStringBinary(VERSION_NAME, *out);
    writeVarUInt(VERSION_MAJOR, *out);
    writeVarUInt(VERSION_MINOR, *out);
    writeVarUInt(DBMS_TCP_PROTOCOL_VERSION, *out);
    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_VERSIONED_PARALLEL_REPLICAS_PROTOCOL)
        writeVarUInt(DBMS_PARALLEL_REPLICAS_PROTOCOL_VERSION, *out);
    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_SERVER_TIMEZONE)
        writeStringBinary(DateLUT::instance().getTimeZone(), *out);
    /// Reject oversized config-driven Hello fields at the server boundary so the
    /// operator sees which setting is misconfigured, rather than a downstream
    /// `UNEXPECTED_PACKET_FROM_SERVER` on the client.
    auto check_hello_field_size = [](const String & value, const String & setting_name)
    {
        if (value.size() > DBMS_MAX_HELLO_STRING_SIZE)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Server config setting <{}> is {} bytes, maximum allowed in Hello is {}. "
                "Shorten the value.",
                setting_name, value.size(), DBMS_MAX_HELLO_STRING_SIZE);
    };

    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_SERVER_DISPLAY_NAME)
    {
        check_hello_field_size(server_display_name, "display_name");
        writeStringBinary(server_display_name, *out);
    }
    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_VERSION_PATCH)
        writeVarUInt(VERSION_PATCH, *out);
    if (client_tcp_protocol_version >= DBMS_MIN_PROTOCOL_VERSION_WITH_CHUNKED_PACKETS)
    {
        const auto connection_config = server.context()->getServerConnectionConfig();
        const auto & proto_send = connection_config->proto_caps_send;
        const auto & proto_recv = connection_config->proto_caps_recv;
        check_hello_field_size(proto_send, "proto_caps.send");
        check_hello_field_size(proto_recv, "proto_caps.recv");
        writeStringBinary(proto_send, *out);
        writeStringBinary(proto_recv, *out);
    }
    if (client_tcp_protocol_version >= DBMS_MIN_PROTOCOL_VERSION_WITH_PASSWORD_COMPLEXITY_RULES)
    {
        auto rules = server.context()->getAccessControl().getPasswordComplexityRules();

        /// Mirror the client-side cap so a misconfiguration fails at the server's own
        /// boundary with a message pointing at the config, rather than producing an
        /// `UNEXPECTED_PACKET_FROM_SERVER` on the client.
        if (rules.size() > DBMS_MAX_PASSWORD_COMPLEXITY_RULES)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                "Configured {} password-complexity rules, maximum allowed is {}. "
                "Reduce the number of <password_complexity> entries in the server config.",
                rules.size(), DBMS_MAX_PASSWORD_COMPLEXITY_RULES);

        writeVarUInt(rules.size(), *out);
        for (const auto & [original_pattern, exception_message] : rules)
        {
            /// Same per-string cap the client enforces on receive; fail at the
            /// server boundary so the operator fixes the offending entry instead
            /// of seeing a downstream client-side rejection.
            if (original_pattern.size() > DBMS_MAX_HELLO_STRING_SIZE
                || exception_message.size() > DBMS_MAX_HELLO_STRING_SIZE)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                    "Password-complexity rule pattern or message exceeds the maximum "
                    "size of {} bytes. Shorten the offending <password_complexity> "
                    "entry in the server config.",
                    DBMS_MAX_HELLO_STRING_SIZE);
            writeStringBinary(original_pattern, *out);
            writeStringBinary(exception_message, *out);
        }
    }
    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V2)
    {
        chassert(!nonce.has_value());
        /// Contains lots of stuff (including time), so this should be enough for NONCE.
        nonce.emplace(thread_local_rng());
        writeIntBinary(nonce.value(), *out);
    }

    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_SERVER_SETTINGS)
    {
        if (is_interserver_mode ||
            !session->sessionContext()->getSettingsRef()[Setting::apply_settings_from_server])
            Settings::writeEmpty(*out); // send empty list of setting changes
        else
            session->sessionContext()->getSettingsRef().write(*out);
    }

    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION)
    {
        writeVarUInt(DBMS_QUERY_PLAN_SERIALIZATION_VERSION, *out);
    }

    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_VERSIONED_CLUSTER_FUNCTION_PROTOCOL)
    {
        writeVarUInt(DBMS_CLUSTER_PROCESSING_PROTOCOL_VERSION, *out);
    }

    /// The maximum version is already sent above.
    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION_RANGE)
    {
        const QueryPlanSerializationCapabilities own;
        writeVarUInt(own.min_version, *out);
        writeVarUInt(own.formats, *out);
    }

    out->sync();
}


ClusterFunctionReadTaskResponsePtr TCPHandler::receiveClusterFunctionReadTaskResponse(QueryState & state)
{
    UInt64 packet_type = 0;
    state.at_packet_boundary = false;
    readVarUInt(packet_type, *in);

    switch (packet_type)
    {
        case Protocol::Client::Cancel:
            state.at_packet_boundary = true;  /// no body, and `processCancel` throws
            processCancel(state);
            return {};

        case Protocol::Client::ReadTaskResponse:
        {
            auto task = std::make_shared<ClusterFunctionReadTaskResponse>();
            task->deserialize(*in, state.query_context);
            state.at_packet_boundary = true;
            return task;
        }

        default:
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT, "Received {} packet after requesting read task",
                    Protocol::Client::toString(packet_type));
    }
}


std::optional<ParallelReadResponse> TCPHandler::receivePartitionMergeTreeReadTaskResponse(QueryState & state)
{
    UInt64 packet_type = 0;
    state.at_packet_boundary = false;
    readVarUInt(packet_type, *in);

    switch (packet_type)
    {
        case Protocol::Client::Cancel:
            state.at_packet_boundary = true;  /// no body, and `processCancel` throws
            processCancel(state);
            return {};

        case Protocol::Client::MergeTreeReadTaskResponse:
        {
            ParallelReadResponse response;
            response.deserialize(*in, client_parallel_replicas_protocol_version);
            state.at_packet_boundary = true;
            return response;
        }

        default:
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
                "Received {} packet after requesting read task",
                Protocol::Client::toString(packet_type));
    }
}


InitialAllRangesAnnouncementResponse TCPHandler::receiveAllRangesAnnouncementResponse(QueryState & state)
{
    UInt64 packet_type = 0;
    state.at_packet_boundary = false;
    readVarUInt(packet_type, *in);

    switch (packet_type)
    {
        case Protocol::Client::Cancel:
            state.at_packet_boundary = true;  /// no body, and `processCancel` throws
            processCancel(state);
            return {};

        case Protocol::Client::MergeTreeAllRangesAnnouncementResponse:
        {
            auto response = InitialAllRangesAnnouncementResponse::deserialize(*in, client_parallel_replicas_protocol_version);
            state.at_packet_boundary = true;
            return response;
        }

        default:
            throw Exception(
                ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
                "Received {} packet after sending an initial parallel-replicas announcement",
                Protocol::Client::toString(packet_type));
    }
}


void TCPHandler::processClusterNameAndSalt()
{
    NativeProtocolHandshake::readInterserverClusterNameAndSalt(*in, cluster, salt);
}


void TCPHandler::processQuery(std::shared_ptr<QueryState> & state)
{
    UInt64 stage = 0;
    UInt64 compression = 0;

    chassert(!state);
    state = std::make_shared<QueryState>();

    readStringBinary(state->query_id, *in, MAX_HELLO_STRING_SIZE);

    /// In interserver mode,
    /// initial_user can be empty in case of Distributed INSERT via Buffer/Kafka,
    /// (i.e. when the INSERT is done with the global context without user),
    /// so it is better to reset session to avoid using old user.
    if (is_interserver_mode)
    {
        session = makeSession();
    }

    /// Read client info.
    ClientInfo client_info = session->getClientInfo();
    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_CLIENT_INFO)
    {
        client_info.read(*in, client_tcp_protocol_version);

        /// Validate query_kind: only INITIAL_QUERY and SECONDARY_QUERY are valid
        /// in a Query packet. NO_QUERY and any other value would bypass the
        /// INITIAL_QUERY check in settings constraint enforcement, falling into
        /// the lenient clamp path. NO_QUERY also causes ClientInfo::read to
        /// skip parsing the remaining fields, leaving them uninitialized.
        if (client_info.query_kind != ClientInfo::QueryKind::INITIAL_QUERY
            && client_info.query_kind != ClientInfo::QueryKind::SECONDARY_QUERY)
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Unexpected query kind in Query packet: {}",
                static_cast<int>(client_info.query_kind));

        /// An older peer can forward a server-initiated query whose context was never filled with
        /// a version, so `client_info.read` above overwrote the session seed with 0.0.0. Take the
        /// peer's version from the connection hello instead: otherwise the version-gated
        /// compatibility decisions below would wrongly downgrade, and a second distributed hop
        /// would trip the zero-version check in `RemoteQueryExecutor` during a rolling upgrade.
        client_info.setClientVersionFromConnectionIfUnknown();
        /// A client that reports 0.0.0 in `Hello` too has this server as its initiator.
        client_info.setInitiatorVersionIfUnset();

        /// `http_host` and `tls_sni` tell under which host name the initial query addressed the cluster.
        if (client_info.query_kind == ClientInfo::QueryKind::INITIAL_QUERY)
        {
            /// This server is the one that received the initial query, so it knows them itself,
            /// and what the client reported is not used.
            const auto & session_client_info = session->getClientInfo();
            client_info.http_host = session_client_info.http_host;
            client_info.tls_sni = session_client_info.tls_sni;
        }
        else if (client_tcp_protocol_version < DBMS_MIN_REVISION_WITH_HTTP_HOST_AND_TLS_SNI_IN_CLIENT_INFO)
        {
            /// The initiator is too old to forward them. The SNI of this connection is the one
            /// of the initiator, not of the client of the initial query.
            client_info.tls_sni.clear();
        }
    }

    /// Per query settings are also passed via TCP.
    /// We need to check them before applying due to they can violate the settings constraints.
    Settings passed_settings;
    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_SETTINGS_SERIALIZED_AS_STRINGS)
    {
        passed_settings.read(*in);
    }
    else
    {
        /// Older clients serialize settings in a binary format, which is no longer supported.
        /// They can still send queries without settings: an empty list is the same in both formats,
        /// a single empty name (its length is 0) that marks the end of settings.
        UInt64 first_setting_name_size = 0;
        readVarUInt(first_setting_name_size, *in);
        if (first_setting_name_size != 0)
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "Client with protocol revision {} sent settings in the binary format, which is no longer supported "
                "(the minimum revision to pass settings is {}). Update the client",
                client_tcp_protocol_version,
                DBMS_MIN_REVISION_WITH_SETTINGS_SERIALIZED_AS_STRINGS);
    }

    std::string received_extra_roles;
    // TODO: check if having `is_interserver_mode` doesn't break interoperability with the CH-client.
    if (client_tcp_protocol_version >= DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_EXTERNALLY_GRANTED_ROLES)
    {
        readStringBinary(received_extra_roles, *in, MAX_EXTRA_ROLES_SIZE);
    }

    /// Interserver secret.
    std::string received_hash;
    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET)
    {
        readStringBinary(received_hash, *in, 32);
    }

    readVarUInt(stage, *in);
    if (stage >= QueryProcessingStage::MAX && stage != QueryProcessingStage::QueryPlan)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Unknown query processing stage: {}",
            stage);
    state->stage = QueryProcessingStage::Enum(stage);

    readVarUInt(compression, *in);
    if (compression > 1)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Unknown compression state: {}",
            compression);
    state->compression = static_cast<Protocol::Compression>(compression);

    if (client_tcp_protocol_version >= DBMS_MIN_PROTOCOL_VERSION_WITH_FORMATTED_DATA)
    {
        UInt64 data_encoding = 0;
        readVarUInt(data_encoding, *in);
        if (data_encoding > static_cast<UInt64>(Protocol::DataEncoding::Formatted))
            throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown data encoding: {}", data_encoding);
        state->data_encoding = static_cast<Protocol::DataEncoding>(data_encoding);

        /// The values of the client for the settings that depend on its terminal. They are applied when the result is
        /// formatted, only in place of an automatic value, see `processOrdinaryQuery`. They are not settings of the query,
        /// so neither the query sees them nor the settings constraints restrict them: with the `Native` encoding the client
        /// formats the result itself.
        if (state->data_encoding == Protocol::DataEncoding::Formatted)
        {
            Settings terminal_output_settings;
            terminal_output_settings.read(*in);
            for (const auto & change : terminal_output_settings.changes())
            {
                /// The format of the result that the client resolved (from the `FORMAT` clause, the file of `INTO OUTFILE`,
                /// its own default and the `output_format` setting). It replaces the format resolved on the server.
                if (change.name == "output_format")
                {
                    state->client_output_format = change.value.safeGet<String>();
                    continue;
                }

                const auto check = std::ranges::find_if(terminal_dependent_output_setting_checks,
                    [&](const auto & item) { return item.first == change.name; });
                if (check == terminal_dependent_output_setting_checks.end())
                    throw Exception(ErrorCodes::INCORRECT_DATA,
                        "The setting {} does not depend on the terminal of the client and cannot be passed as its output setting",
                        change.name);
                if (!check->second(terminal_output_settings))
                    state->terminal_dependent_output_settings.push_back(change);
            }
        }
    }

    readStringBinary(state->query, *in);

    NameToNameMap passed_params;
    if (client_tcp_protocol_version >= DBMS_MIN_PROTOCOL_VERSION_WITH_PARAMETERS)
        passed_params = readQueryParameters(*in);

    /// The packet is read, so the data packets that always follow it are owed from here on, whether
    /// or not the rest of the query is set up successfully. Marking it any later would strand that
    /// data for the next query on this connection to read as its first packet.
    state->read_all_data = false;

    if (is_interserver_mode)
    {
        client_info.interface = ClientInfo::Interface::TCP_INTERSERVER;

        SecretString cluster_secret;
        try
        {
            cluster_secret = server.context()->getCluster(cluster)->getSecret();
        }
        catch (const Exception & e)
        {
            auto exception = Exception::createRuntime(ErrorCodes::AUTHENTICATION_FAILED, e.message());
            session->onAuthenticationFailure(/* user_name= */ std::nullopt, getClientAddressNoThrow(), exception);
            throw exception; /// NOLINT
        }

        if (salt.empty() || cluster_secret.empty())
        {
            auto exception = Exception(ErrorCodes::AUTHENTICATION_FAILED, "Interserver authentication failed (no salt/cluster secret)");
            session->onAuthenticationFailure(/* user_name= */ std::nullopt, getClientAddressNoThrow(), exception);
            throw exception; /// NOLINT
        }

        if (!nonce.has_value())
        {
            auto exception = Exception(ErrorCodes::AUTHENTICATION_FAILED, "Interserver authentication failed (no nonce)");
            session->onAuthenticationFailure(/* user_name= */ std::nullopt, getClientAddressNoThrow(), exception);
            throw exception; /// NOLINT
        }

        std::string calculated_hash = calculateInterserverQueryHash(
            client_tcp_protocol_version, salt, nonce.value(), cluster_secret, state->query, state->query_id,
            client_info.initial_user, received_extra_roles, client_info.current_roles);
        chassert(calculated_hash.size() == 32);

        /// TODO maybe also check that peer address actually belongs to the cluster?
        if (calculated_hash != received_hash)
        {
            auto exception = Exception(ErrorCodes::AUTHENTICATION_FAILED, "Interserver authentication failed");
            session->onAuthenticationFailure(/* user_name */ std::nullopt, getClientAddressNoThrow(), exception);
            throw exception; /// NOLINT
        }

        /// NOTE Usually we get some fields of client_info (including initial_address and initial_user) from user input,
        /// so we should not rely on that. However, in this particular case we got client_info from other clickhouse-server, so it's ok.
        if (client_info.initial_user.empty())
        {
            LOG_DEBUG(log, "User (no user, interserver mode) (client: {})", getClientAddress(client_info).toString());
        }
        else
        {
            // In a cluster, query originator may have an access to the external auth provider with role mapping (like LDAP server),
            // that grants specific roles to the user. We want these roles to be granted to the effective user on other nodes of cluster when
            // query is executed.
            Strings external_roles;
            if (!received_extra_roles.empty())
            {
                ReadBufferFromString buffer(received_extra_roles);

                readVectorBinary(external_roles, buffer, MAX_EXTRA_ROLES, MAX_EXTRA_ROLE_NAME_SIZE);
                LOG_DEBUG(log, "Parsed extra roles [{}]", fmt::join(external_roles, ", "));
            }

            LOG_DEBUG(log, "User (initial, interserver mode): {} (client: {})", client_info.initial_user, getClientAddress(client_info).toString());
            /// In case of inter-server mode authorization is done with the
            /// initial address of the client, not the real address from which
            /// the query was come, since the real address is the address of
            /// the initiator server, while we are interested in client's
            /// address.
            session->authenticate(AlwaysAllowCredentials{client_info.initial_user}, *client_info.initial_address, client_info.current_address, external_roles);
        }

        is_interserver_authenticated = true;
    }
    /// `TCP_INTERSERVER` passed with `ClientInfo` in a `Query` packet is not trusted:
    /// only a connection that uses the cluster secret is interserver.
    else if (client_info.interface == ClientInfo::Interface::TCP_INTERSERVER)
        client_info.interface = ClientInfo::Interface::TCP;

    /// `client_info` is what the upstream sent us about itself; the parallel-replicas protocol
    /// version, however, is negotiated at hello time per-connection — not over the wire as part of
    /// `ClientInfo`. Stamp it locally so downstream code (e.g. `ReadFromMergeTree`) can recognise
    /// when the upstream is too old to speak features added in newer protocol versions and degrade
    /// gracefully instead of triggering rolling-upgrade incompatibilities.
    client_info.connection_parallel_replicas_protocol_version = client_parallel_replicas_protocol_version;
    client_info.is_from_introspection_port = is_from_introspection_port;

    state->run_query_in_background = passed_settings[Setting::run_query_in_background].changed
        ? passed_settings[Setting::run_query_in_background].value
        : session->sessionOrGlobalContext()->getSettingsRef()[Setting::run_query_in_background].value;

    state->query_context = state->run_query_in_background
        ? session->makeDetachedQueryContext(client_info)
        : session->makeQueryContext(client_info);

    std::weak_ptr<QueryState> state_wptr = state;

    if (!state->run_query_in_background)
    {
        state->query_context->setProgressCallback(
            [this, state_wptr](const Progress & value)
            {
                auto current_state = state_wptr.lock();
                if (!current_state)
                    return;
                this->updateProgress(*current_state, value);
            });
        state->query_context->setFileProgressCallback(
            [this, state_wptr](const FileProgress & value)
            {
                auto current_state = state_wptr.lock();
                if (!current_state)
                    return;
                ProfileEvents::increment(ProfileEvents::FileProgressCallbackInvocations);
                this->updateProgress(*current_state, Progress(value));
            });

        state->query_context->setBlockMarshallingCallback(
            [this, &state_wptr](const Block & block)
            {
                auto current_state = state_wptr.lock();
                if (!current_state)
                    return block;
                const auto & query_settings = current_state->query_context->getSettingsRef();
                return convertColumnsToBLOBs(
                    block,
                    getCompressionCodec(query_settings, current_state->compression),
                    client_tcp_protocol_version,
                    getNativeWireFormatSettings(current_state->query_context),
                    !query_settings[Setting::low_cardinality_allow_in_native_format]);
            });
    }

    ///
    /// Settings
    ///

    /// Must be set before the version-gated compatibility decisions below read it: `query_kind` is a
    /// handler member that lives as long as the connection, so until it is assigned it still holds
    /// the *previous* query's kind on this connection (and `NO_QUERY` for the first one).
    query_kind = state->query_context->getClientInfo().query_kind;

    if (state->stage == QueryProcessingStage::WithMergeableState
        && VersionNumber(client_info.connection_client_version_major, client_info.connection_client_version_minor, client_info.connection_client_version_patch)
            < VersionNumber(25, 10, 0)
    )
        passed_settings.set("optimize_const_name_size", -1);

    auto settings_changes = passed_settings.changes();

    if (query_kind == ClientInfo::QueryKind::INITIAL_QUERY)
    {
        /// Throw an exception if the passed settings violate the constraints.
        state->query_context->checkSettingsConstraints(settings_changes, SettingSource::QUERY);
    }
    else
    {
        /// Quietly clamp to the constraints if it's not an initial query.
        state->query_context->clampToSettingsConstraints(settings_changes, SettingSource::QUERY);
    }
    state->query_context->applySettingsChanges(settings_changes);

    /// The clamp above may drop or change a value that the initiator passed for a setting that chooses the
    /// method of an aggregation key (see `markAggregationMethodSettingsChanged`). This server would then
    /// number two-level buckets differently from the initiator, which merges the buckets of all servers by
    /// their numbers. So it disables two-level aggregation, as for an initiator of an older revision (see
    /// `DBMS_MIN_REVISION_WITH_CURRENT_AGGREGATION_VARIANT_SELECTION_METHOD`): it sends single-level blocks,
    /// and the initiator splits them into buckets with its own method. It keeps the value that its
    /// constraints allow rather than the initiator's: any client may mark its query as secondary, so taking
    /// the passed value would let a user get around its own constraints.
    if (query_kind == ClientInfo::QueryKind::SECONDARY_QUERY
        && aggregationMethodSettingsDifferFromInitiator(passed_settings, state->query_context->getSettingsRef()))
    {
        LOG_DEBUG(
            log, "The settings constraints changed an aggregation method setting of the initiator, so two-level aggregation is disabled");
        state->query_context->setSetting("group_by_two_level_threshold", Field(0));
        state->query_context->setSetting("group_by_two_level_threshold_bytes", Field(0));
    }

    /// The clamp above drops a passed `group_by_overflow_mode` that is equal to the value of this server, so the
    /// explicit mode of the user would look like a default (see `explicitGroupByOverflowModeIsLost`). Mark it as
    /// changed again. The value stays the same, so this does not get around the constraints.
    if (query_kind == ClientInfo::QueryKind::SECONDARY_QUERY
        && explicitGroupByOverflowModeIsLost(passed_settings, state->query_context->getSettingsRef()))
        state->query_context->setSetting("group_by_overflow_mode", passed_settings.get("group_by_overflow_mode"));

    /// Sets the default database if it wasn't set earlier for the session context. This runs after
    /// the passed settings are applied, so the database explicitly carried by the query packet wins
    /// over a `database` setting that may have arrived with the passed settings; `setCurrentDatabase`
    /// mirrors it back into the setting, keeping the two in sync for `executeQuery`.
    if (is_interserver_mode && !default_database.empty())
        state->query_context->setCurrentDatabase(default_database);

    /// Use the received query id, or generate a random default. It is convenient
    /// to also generate the default OpenTelemetry trace id at the same time, and
    /// set the trace parent.
    /// Notes:
    /// 1) ClientInfo might contain upstream trace id, so we decide whether to use
    /// the default ids after we have received the ClientInfo.
    /// 2) There is the opentelemetry_start_trace_probability setting that
    /// controls when we start a new trace. It can be changed via Native protocol,
    /// so we have to apply the changes first.
    state->query_context->setCurrentQueryId(state->query_id);

    state->query_context->addQueryParameters(passed_params);

    /// `processCancel` reads the setting from the context, which also gets the `SETTINGS` clause of the query. This only
    /// turns it off for a phase that has no partial result.
    state->allow_partial_result_on_first_cancel = true;

    /// The servers of a cluster exchange the data in `Native` blocks: the formatted encoding is for the final result only.
    if (state->data_encoding == Protocol::DataEncoding::Formatted
        && (query_kind != ClientInfo::QueryKind::INITIAL_QUERY || is_interserver_mode || state->stage != QueryProcessingStage::Complete))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The formatted data encoding is supported only for an initial query executed up to the {} stage",
            QueryProcessingStage::toString(QueryProcessingStage::Complete));

    /// For testing hedged requests
    if (unlikely(sleep_after_receiving_query.totalMilliseconds()))
    {
        std::chrono::milliseconds ms(sleep_after_receiving_query.totalMilliseconds());
        std::this_thread::sleep_for(ms);
    }
}

void TCPHandler::processObsoleteIgnoredPartUUIDs()
{
    /// Reject before reading the peer-controlled payload. The error code has to be one that closes
    /// the connection, because the unread payload cannot be told apart from the next packet.
    throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_CLIENT,
        "Received IgnoredPartUUIDs packet, but query deduplication "
        "(allow_experimental_query_deduplication) is no longer supported. "
        "Disable the setting on the initiator or finish the cluster upgrade.");
}

bool TCPHandler::receiveQueryPlan(QueryState & state)
{
    /// Rejected while draining a failed query too: consuming it would only buy the reuse of a
    /// connection whose query is already lost, at the price of running the plan deserializer on a
    /// peer's bytes - which is what `process_query_plan_packet` exists to prevent, and a query
    /// rejected for having it off fails late enough that the drain runs.
    if (state.skipping_data || state.stage != QueryProcessingStage::QueryPlan || state.plan_and_sets
        || !state.query_context || state.read_all_data)
        throwUnexpectedPacket(Protocol::Client::QueryPlan);

    const auto & context = state.query_context;

    FailPointInjection::pauseFailPoint(FailPoints::tcp_handler_pause_before_query_plan_deserialization);

    /// Query plans can be sent by a client here, so guard type decoding with the effective input limit.
    /// Other servers send plans as secondary queries, also without a `secret`, so a step header mismatch in them stays
    /// `LOGICAL_ERROR`. `query_kind` is declared by the client and is used here only to choose the error code.
    auto plan_and_sets = QueryPlan::deserialize(*in, context, getBinaryTypeDecodingComplexityLimit(context),
        /* skip_data */ false,
        /* external_data */ !is_interserver_authenticated && query_kind != ClientInfo::QueryKind::SECONDARY_QUERY);
    state.at_packet_boundary = true;
    LOG_TRACE(log, "Received query plan from a client that supports {}", client_query_plan_serialization_capabilities.toString());

    state.plan_and_sets = std::make_shared<QueryPlanAndSets>(std::move(plan_and_sets));
    return true;
}

void TCPHandler::receiveDataflowStatistics(QueryState & state)
{
    /// Only the initiator of a parallel replicas query sends it, between the query and the end of the external tables.
    if (state.read_all_data || !state.query_context || !state.query_context->getClientInfo().collaborate_with_initiator
        || client_parallel_replicas_protocol_version < DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_DATAFLOW_STATISTICS)
        throwUnexpectedPacket(Protocol::Client::DataflowStatistics);

    ParallelReplicasDataflowStatistics statistics;
    statistics.deserialize(*in);
    state.at_packet_boundary = true;

    if (getRuntimeDataflowStatisticsCache().addReceived(statistics.key, statistics.statistics))
        ProfileEvents::increment(ProfileEvents::AutoParallelReplicasStatisticsReceived);
}

bool TCPHandler::processData(QueryState & state, bool scalar)
{
    initBlockInput(state);

    /// The name of the temporary table for writing data, default to empty string
    auto temporary_id = StorageID::createEmpty();
    readStringBinary(temporary_id.table_name, *in);

    /// Read one block from the network and write it down
    Block block = state.block_in->read();
    state.at_packet_boundary = true;

    if (block.empty())
        return false;

    if (scalar)
    {
        /// Scalar value received from the client over the wire. It must not be trusted as a
        /// server-computed scalar-subquery result (see Context::addClientScalar): otherwise a client
        /// could name it with a row policy's scalar-subquery hash and forge the policy's result.
        state.query_context->addClientScalar(temporary_id.table_name, block);
    }
    else if (!state.need_receive_data_for_insert && !state.need_receive_data_for_input)
    {
        /// Data for external tables

        auto resolved = state.query_context->tryResolveStorageID(temporary_id, Context::ResolveExternal);
        StoragePtr storage;
        /// If such a table does not exist, create it.
        if (resolved)
        {
            storage = DatabaseCatalog::instance().getTable(resolved, state.query_context);
        }
        else
        {
            NamesAndTypesList columns = block.getNamesAndTypesList();
            auto temporary_table = TemporaryTableHolder(state.query_context, ColumnsDescription(columns), {});
            storage = temporary_table.getTable();
            state.query_context->addExternalTable(temporary_id.table_name, std::move(temporary_table));
        }
        auto metadata_snapshot = storage->getInMemoryMetadataPtr(state.query_context, false);

        /// The block is self-describing and comes from the client, while the schema of an external table
        /// is bound once, by its first block (see the branch above). Every block after that one must match
        /// that schema: the columns are written to the table as a `Chunk`, which carries no types at all,
        /// and `MemorySink::consume` labels them with the table header again. A block declaring other
        /// types would therefore not be rejected anywhere, and its data would later be read as the type
        /// the header names - a type confusion on data the client controls, not a data error.
        if (resolved && !isCompatibleHeader(block, metadata_snapshot->getSampleBlock()))
            throw Exception(
                ErrorCodes::INCORRECT_DATA,
                "Structure of the block for external table {} does not match the structure of the table. "
                "Received:\n{}\nExpected:\n{}",
                backQuoteIfNeed(temporary_id.table_name),
                block.dumpStructure(),
                metadata_snapshot->getSampleBlock().dumpStructure());

        /// The data will be written directly to the table.
        QueryPipeline temporary_table_out(storage->write(ASTPtr(), metadata_snapshot, state.query_context, /*async_insert=*/false));
        PushingPipelineExecutor executor(temporary_table_out);
        executor.start();
        executor.push(block);
        executor.finish();
    }
    else if (state.need_receive_data_for_input)
    {
        /// 'input' table function.
        state.block_for_input = block;
    }
    else
    {
        /// INSERT query.
        state.block_for_insert = block;
    }

    return true;
}


bool TCPHandler::skipDataPacket(QueryState & state)
{
    /// The client keeps sending the data of a query that has already failed. The block is
    /// deserialized only to find where the packet ends, so that the rest of the data can be
    /// discarded and the connection reused for the next query.
    String skip_external_table_name;
    readStringBinary(skip_external_table_name, *in);

    std::shared_ptr<ReadBuffer> maybe_compressed_in;
    if (state.compression == Protocol::Compression::Enable)
    {
        auto compressed_in = std::make_shared<CompressedReadBuffer>(*in, /* allow_different_codecs */ true, /* external_data */ !is_interserver_authenticated);
        /// For every query kind: `query_kind` is declared by the client.
        if (!state.query_context->getSettingsRef()[Setting::allow_experimental_codecs_in_received_data])
            compressed_in->refuseGatedCodecs();
        maybe_compressed_in = std::move(compressed_in);
    }
    else
        maybe_compressed_in = in;

    /// Skipped data is held to the same serialization kinds as data that `initBlockInput` reads.
    NativeReader skip_block_in(
        *maybe_compressed_in,
        client_tcp_protocol_version,
        getNativeWireFormatSettings(state.query_context),
        ISerialization::KindSet{ISerialization::Kind::DEFAULT});
    bool has_rows = !skip_block_in.read().empty();

    state.at_packet_boundary = true;
    return has_rows;
}


bool TCPHandler::processFormattedData(QueryState & state)
{
    /// The compressed frames end with the packet, so each packet is decompressed on its own.
    std::unique_ptr<CompressedReadBuffer> decompressing_in;
    ReadBuffer * body = in.get();
    if (state.compression == Protocol::Compression::Enable)
    {
        decompressing_in = std::make_unique<CompressedReadBuffer>(*in, /* allow_different_codecs */ true, /* external_data */ true);
        body = decompressing_in.get();
    }

    UInt64 size = 0;
    readVarUInt(size, *body);
    if (size > DBMS_MAX_FORMATTED_DATA_PACKET_SIZE)
        throw Exception(ErrorCodes::TOO_LARGE_STRING_SIZE, "Too large FormattedData packet: {} bytes (maximum: {})",
            size, DBMS_MAX_FORMATTED_DATA_PACKET_SIZE);

    if (state.skipping_data)
    {
        body->ignore(size);
    }
    else
    {
        state.formatted_input.resize(size);
        body->readStrict(state.formatted_input.data(), size);
    }

    state.at_packet_boundary = true;
    return size != 0;
}


bool TCPHandler::receiveFormattedInput(QueryState & state, Memory<> & data)
{
    try
    {
        std::lock_guard lock(*callback_mutex);

        checkIfQueryCanceled(state);

        try
        {
            if (!state.formatted_input_requested)
            {
                /// The input of the query (external tables) is read before the data of the query.
                if (!state.read_all_data)
                    throw Exception(ErrorCodes::LOGICAL_ERROR, "The data of the query is read before the end of the input of the query");

                state.formatted_input_requested = true;
                state.read_all_data = false;

                writeVarUInt(Protocol::Server::FormattedDataRequest, *out);
                out->finishChunk();
                sendLogs(state);
                out->sync();
            }

            if (!receivePacketsExpectData(state))
                return false;

            std::swap(data, state.formatted_input);

            /// Data upload can take a long time, so send logs and profile events without waiting for it to finish.
            sendLogs(state);
            sendInsertProfileEvents(state);
            out->sync();
            return true;
        }
        catch (...)
        {
            state.stop_query = true;
            throw;
        }
    }
    catch (...)
    {
        killQueryIfStoppedByClient(state);
        throw;
    }
}


void TCPHandler::initBlockInput(QueryState & state)
{
    if (!state.block_in)
    {
        /// 'allow_different_codecs' is set to true, because some parts of compressed data can be precompressed in advance
        /// with another codec that the rest of the data. Example: data sent by Distributed tables.

        if (state.compression == Protocol::Compression::Enable)
        {
            auto compressed_in = std::make_shared<CompressedReadBuffer>(*in, /* allow_different_codecs */ true, /* external_data */ !is_interserver_authenticated);
            /// For every query kind: `query_kind` is declared by the client. Other servers send only generally available codecs.
            if (!state.query_context->getSettingsRef()[Setting::allow_experimental_codecs_in_received_data])
                compressed_in->refuseGatedCodecs();
            state.maybe_compressed_in = std::move(compressed_in);
        }
        else
            state.maybe_compressed_in = in;

        Block header;
        if (state.io.pipeline.pushing())
            header = state.io.pipeline.getHeader();
        else if (state.need_receive_data_for_input)
            header = state.input_header;

        /// Only the default kind: senders materialize, and the consumers `assert_cast` columns to the declared type.
        /// No peer is exempt: `query_kind` is declared by the client, and an initiator forwards client data to shards.
        state.block_in = std::make_unique<NativeReader>(
            *state.maybe_compressed_in,
            header,
            client_tcp_protocol_version,
            getNativeWireFormatSettings(state.query_context),
            /*block_missing_values_=*/ nullptr,
            /*type_cache_=*/ nullptr,
            ISerialization::KindSet{ISerialization::Kind::DEFAULT});
    }
}


CompressionCodecPtr TCPHandler::getCompressionCodec(const Settings & query_settings, Protocol::Compression compression)
{
    if (compression != Protocol::Compression::Enable)
        return nullptr;

    return chooseNetworkCompressionCodec(&query_settings);
}

void TCPHandler::initMaybeCompressedOut(QueryState & state)
{
    initMaybeCompressedOut(state, out);
}

void TCPHandler::initMaybeCompressedOut(QueryState & state, std::shared_ptr<TCPHandlerPocoChunkedWriter> out)
{
    const Settings & query_settings = state.query_context->getSettingsRef();
    if (!state.maybe_compressed_out)
    {
        if (auto codec = getCompressionCodec(query_settings, state.compression))
            state.maybe_compressed_out = std::make_shared<CompressedWriteBuffer>(*out, codec);
        else
            state.maybe_compressed_out = std::move(out);
    }
}

void TCPHandler::initBlockOutput(QueryState & state, const Block & block)
{
    if (!state.block_out)
    {
        initMaybeCompressedOut(state);

        const Settings & query_settings = state.query_context->getSettingsRef();
        state.block_out = std::make_unique<NativeWriter>(
            *state.maybe_compressed_out,
            client_tcp_protocol_version,
            std::make_shared<const Block>(block.cloneEmpty()),
            getNativeWireFormatSettings(state.query_context),
            !query_settings[Setting::low_cardinality_allow_in_native_format]);
    }
}


void TCPHandler::initLogsBlockOutput(
    QueryState & state, const Block & block, std::shared_ptr<TCPHandlerPocoChunkedWriter> out, UInt32 client_tcp_protocol_version)
{
    if (!state.logs_block_out)
    {
        WriteBuffer * logs_buf = out.get();
        if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_COMPRESSED_LOGS_PROFILE_EVENTS_COLUMNS)
        {
            initMaybeCompressedOut(state, std::move(out));
            logs_buf = state.maybe_compressed_out.get();
        }

        /// Use uncompressed stream since log blocks usually contain only one row
        const Settings & query_settings = state.query_context->getSettingsRef();
        state.logs_block_out = std::make_unique<NativeWriter>(
            *logs_buf,
            client_tcp_protocol_version,
            std::make_shared<const Block>(block.cloneEmpty()),
            getNativeWireFormatSettings(state.query_context),
            !query_settings[Setting::low_cardinality_allow_in_native_format]);
    }
}


void TCPHandler::initProfileEventsBlockOutput(QueryState & state, const Block & block)
{
    if (!state.profile_events_block_out)
    {
        WriteBuffer * profile_events_buf = out.get();
        if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_COMPRESSED_LOGS_PROFILE_EVENTS_COLUMNS)
        {
            initMaybeCompressedOut(state);
            profile_events_buf = state.maybe_compressed_out.get();
        }

        const Settings & query_settings = state.query_context->getSettingsRef();
        state.profile_events_block_out = std::make_unique<NativeWriter>(
            *profile_events_buf, client_tcp_protocol_version, std::make_shared<const Block>(block.cloneEmpty()), getNativeWireFormatSettings(state.query_context), !query_settings[Setting::low_cardinality_allow_in_native_format]);
    }
}

void TCPHandler::checkIfQueryCanceled(QueryState & state)
{
    if (state.stop_query)
        throw Exception(ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT, "Packet 'Cancel' has been received from the client, canceling the query.");
}

void TCPHandler::processCancel(QueryState & state)
{
    /// The context has the `SETTINGS` clause of the query once it is parsed, which is before the planning that can be canceled.
    /// A client that sends data for `input` or `INSERT ... RETURNING`, or the formatted data of a query (`FormattedData` packets),
    /// sends only one `Cancel`, which ends the upload.
    if (state.allow_partial_result_on_first_cancel && !state.need_receive_data_for_input && !state.isReceivingFormattedInput()
        && !state.stop_read_return_partial_result
        && state.query_context && state.query_context->getSettingsRef()[Setting::partial_result_on_first_cancel])
    {
        state.stop_read_return_partial_result = true;
        LOG_INFO(log, "Received 'Cancel' packet from the client, returning partial result.");
            return;
    }

    state.read_all_data = true;
    state.stop_query = true;

    throw Exception(ErrorCodes::QUERY_WAS_CANCELLED_BY_CLIENT, "Received 'Cancel' packet from the client, canceling the query.");
}

void TCPHandler::killQueryIfStoppedByClient(QueryState & state)
{
    {
        std::lock_guard lock(*callback_mutex);
        /// `out` is canceled when a write to the client fails.
        if (!state.stop_query && !out->isCanceled())
            return;
    }

    /// Cancelling the executor waits for its threads, and some code they run checks only the process list entry (e.g. `sleep`).
    /// The client's exception is passed, so that it is the one the query fails with.
    if (auto process_list_element = state.query_context->getProcessListElementSafe())
        process_list_element->cancelQuery(CancelReason::CANCELLED_BY_USER, std::current_exception());
}

void TCPHandler::receivePacketsExpectCancel(QueryState & state, bool force)
{
    if (!force && after_check_cancelled.elapsed() / 1000 < interactive_delay)
        return;

    /// The thread that reads the data handles `Cancel` among the data packets.
    if (state.isReceivingFormattedInput())
        return;

    after_check_cancelled.restart();

    /// During request execution the only packet that can come from the client is stopping the query.
    if (in->poll(0))
    {
        try
        {
            if (in->isCanceled() || in->eof())
                throw NetException(ErrorCodes::ABORTED, "Client has dropped the connection, cancel the query.");

            UInt64 packet_type = 0;
            state.at_packet_boundary = false;
            readVarUInt(packet_type, *in);

            switch (packet_type)
            {
                case Protocol::Client::Cancel:
                    state.at_packet_boundary = true;  /// no body, and `processCancel` throws
                    processCancel(state);
                    break;

                case Protocol::Client::IgnoredPartUUIDs:
                    processObsoleteIgnoredPartUUIDs();

                default:
                    throw NetException(ErrorCodes::UNKNOWN_PACKET_FROM_CLIENT, "Unknown packet from client {}", toString(packet_type));
            }
        }
        catch (...)
        {
            /// Mark the query as stopped so that other callbacks (e.g. ClusterFunctionReadTaskCallback)
            /// that are waiting on callback_mutex will see the cancellation via checkIfQueryCanceled()
            /// before attempting to read from the now-broken connection.
            /// Without this, a race condition exists: when this function throws while holding callback_mutex,
            /// the mutex is released during stack unwinding, and a pipeline worker thread can acquire it
            /// and attempt to read from the canceled ReadBuffer before the executor is canceled.
            state.stop_query = true;
            throw;
        }
    }
}

void TCPHandler::sendResultFormat(const String & format_name, const String & content_type)
{
    writeVarUInt(Protocol::Server::ResultFormat, *out);
    writeStringBinary(format_name, *out);
    writeStringBinary(content_type, *out);
    out->finishChunk();
}


void TCPHandler::sendFormattedData(QueryState & state, std::string_view data)
{
    chassert(!data.empty() && data.size() <= DBMS_MAX_FORMATTED_DATA_PACKET_SIZE);

    initMaybeCompressedOut(state);

    writeVarUInt(Protocol::Server::FormattedData, *out);
    writeStringBinary(data, *state.maybe_compressed_out);

    /// The compressed frames end with the packet, like those of a `Data` packet.
    if (state.maybe_compressed_out != out)
        state.maybe_compressed_out->next();

    out->finishChunk();
}


void TCPHandler::sendData(QueryState & state, const Block & block)
{
    OpenTelemetry::SpanHolder span{"TCPHandler::sendData"};

    initBlockOutput(state, block);

    size_t prev_bytes_written_out = out->count();
    size_t prev_bytes_written_compressed_out = state.maybe_compressed_out->count();

    try
    {
        /// For testing hedged requests
        if (unknown_packet_in_send_data)
        {
            constexpr UInt64 marker = (1ULL << 63) - 1;
            --unknown_packet_in_send_data;
            if (unknown_packet_in_send_data == 0)
                writeVarUInt(marker, *out);
        }

        writeVarUInt(Protocol::Server::Data, *out);

        /// For testing hedged requests
        if (block.rows() > 0 && state.query_context->getSettingsRef()[Setting::sleep_in_send_data_ms].totalMilliseconds())
        {
            /// This strange sequence is needed in case of chunked protocol is enabled, in order for client not to
            /// hang on receiving of at least packet type - chunk will not be processed unless either chunk footer
            /// or chunk continuation header is received - first 'next' is sending starting chunk containing packet type
            /// and second 'next' is sending chunk continuation header.
            out->sync();
            /// Send external table name (empty name is the main table)
            writeStringBinary("", *out);
            out->sync();
            std::chrono::milliseconds ms(state.query_context->getSettingsRef()[Setting::sleep_in_send_data_ms].totalMilliseconds());
            std::this_thread::sleep_for(ms);
        }
        else
        {
            /// Send external table name (empty name is the main table)
            writeStringBinary("", *out);
        }

        state.block_out->write(block);

        if (state.maybe_compressed_out != out)
            state.maybe_compressed_out->next();

        out->finishChunk();
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);

        /// In case of unsuccessful write, if the buffer with written data was not flushed,
        ///  we will rollback write to avoid breaking the protocol.
        /// (otherwise the client will not be able to receive exception after unfinished data
        ///  as it will expect the continuation of the data).
        /// It looks like hangs on client side or a message like "Data compressed with different methods".

        if (state.compression == Protocol::Compression::Enable)
        {
            auto extra_bytes_written_compressed = state.maybe_compressed_out->count() - prev_bytes_written_compressed_out;
            if (state.maybe_compressed_out->offset() >= extra_bytes_written_compressed)
                state.maybe_compressed_out->position() -= extra_bytes_written_compressed;
        }

        auto extra_bytes_written_out = out->count() - prev_bytes_written_out;
        if (out->offset() >= extra_bytes_written_out)
            out->position() -= extra_bytes_written_out;

        throw;
    }
}

void TCPHandler::sendLogData(
    QueryState & state, const Block & block, std::shared_ptr<TCPHandlerPocoChunkedWriter> out, UInt32 client_tcp_protocol_version)
{
    initLogsBlockOutput(state, block, out, client_tcp_protocol_version);

    if (out->isCanceled())
        return;

    writeVarUInt(Protocol::Server::Log, *out);
    /// Send log tag (empty tag is the default tag)
    writeStringBinary("", *out);

    state.logs_block_out->write(block);
    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_COMPRESSED_LOGS_PROFILE_EVENTS_COLUMNS
        && state.maybe_compressed_out != out)
        state.logs_block_out->flush();
    out->finishChunk();
}


void TCPHandler::sendTableColumns(QueryState & state, const ColumnsDescription & columns)
{
    writeVarUInt(Protocol::Server::TableColumns, *out);

    WriteBuffer * columns_buf = out.get();
    if (client_tcp_protocol_version >= DBMS_MIN_REVISION_WITH_COMPRESSED_LOGS_PROFILE_EVENTS_COLUMNS)
    {
        initMaybeCompressedOut(state);
        columns_buf = state.maybe_compressed_out.get();
    }

    /// Send external table name (empty name is the main table)
    writeStringBinary("", *columns_buf);
    /// The client needs only names, types and defaults.
    writeStringBinary(columns.toString(/* include_comments = */ false, /* include_codecs = */ false), *columns_buf);

    if (columns_buf != out.get())
        columns_buf->next();
    out->finishChunk();
}


void TCPHandler::sendException(const Exception & e, bool with_stack_trace)
{
    if (out->isCanceled())
        return;

    writeVarUInt(Protocol::Server::Exception, *out);
    writeException(e, *out, with_stack_trace);

    out->finishChunk();
    out->sync();
}


void TCPHandler::trySendExceptionWithoutConnectionBuffers(const Exception & e)
{
    try
    {
        /// The connection failed to initialize most likely because the server memory limit
        /// is reached. In this state every tracked allocation throws, so the error handling
        /// path must be exempt from the memory limit: it allocates a small bounded amount
        /// (the strings of the exception message).
        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);

        /// The client has not received 'Hello' yet, so the communication is not chunked,
        /// and the client is able to receive an exception packet instead of the 'Hello'
        /// response (this is also how authentication errors are delivered). The stack
        /// trace is not sent: it is of little use, while it noticeably grows the packet.
        char stack_memory[4096];
        WriteBufferFromPocoSocket socket_out(socket(), sizeof(stack_memory), stack_memory);
        writeVarUInt(Protocol::Server::Exception, socket_out);
        writeException(e, socket_out, false /*with_stack_trace*/);
        socket_out.finalize();

        /// The client's 'Hello' packet is still unread in the socket receive queue.
        /// Closing the socket with pending unread data makes the kernel send RST,
        /// which can discard the exception packet written above before the client
        /// reads it. Read the pending data out, so the connection is terminated
        /// gracefully with FIN. There is no need to wait for more data: the client
        /// sends 'Hello' in a single packet before reading the response.
        /// The amount of drained data is limited in case the client keeps sending:
        /// such a connection is closed with RST, and that is fine.
        ssize_t max_bytes_to_drain = 65536;
        if (socket().secure())
        {
            /// For secure sockets available is `SSL_pending`, which only reports decrypted
            /// data buffered inside OpenSSL and misses the data in the socket receive queue,
            /// so the readiness of the underlying fd is polled instead. receiveBytes can
            /// block on a partially received TLS record, so the receive timeout is limited.
            socket().setReceiveTimeout(Poco::Timespan(0, 100'000 /*microseconds*/));
            while (max_bytes_to_drain > 0 && socket().poll(Poco::Timespan(), Poco::Net::Socket::SELECT_READ))
            {
                int bytes_received = socket().receiveBytes(stack_memory, sizeof(stack_memory));
                if (bytes_received <= 0)
                    break;
                max_bytes_to_drain -= bytes_received;
            }
        }
        else
        {
            /// For plain sockets available reflects the socket receive queue,
            /// and receiveBytes never blocks.
            while (max_bytes_to_drain > 0 && socket().available() > 0)
            {
                int bytes_received = socket().receiveBytes(stack_memory, sizeof(stack_memory));
                if (bytes_received <= 0)
                    break;
                max_bytes_to_drain -= bytes_received;
            }
        }
    }
    catch (...)
    {
        tryLogCurrentException(log, "Cannot send exception to client");
    }
}


void TCPHandler::sendEndOfStream(QueryState & state)
{
    state.sent_all_data = true;
    state.io.setAllDataSent();

    writeVarUInt(Protocol::Server::EndOfStream, *out);

    out->finishChunk();
}


void TCPHandler::updateProgress(QueryState & state, const Progress & value)
{
    state.progress.incrementPiecewiseAtomically(value);
    if (state.data_encoding == Protocol::DataEncoding::Formatted)
        state.progress_for_formatted_result.incrementPiecewiseAtomically(value);
}


void TCPHandler::sendProgress(QueryState & state)
{
    writeVarUInt(Protocol::Server::Progress, *out);
    auto increment = state.progress.fetchValuesAndResetPiecewiseAtomically();
    UInt64 current_elapsed_ns = state.watch.elapsedNanoseconds();
    increment.elapsed_ns = current_elapsed_ns - state.prev_elapsed_ns;
    state.prev_elapsed_ns = current_elapsed_ns;
    increment.write(*out, client_tcp_protocol_version);

    out->finishChunk();
}


void TCPHandler::sendInteractiveUpdates(QueryState & state)
{
    sendProgress(state);
    sendSelectProfileEvents(state);
    sendLogs(state);
    out->sync();
}


void TCPHandler::sendLogs(QueryState & state)
{
    TCPHandler::sendLogs(state, out, client_tcp_protocol_version);
}

void TCPHandler::sendLogs(QueryState & state, std::shared_ptr<TCPHandlerPocoChunkedWriter> out, UInt32 client_tcp_protocol_version)
{
    if (!state.logs_queue)
        return;

    MutableColumns logs_columns;
    MutableColumns curr_logs_columns;
    size_t rows = 0;

    for (; state.logs_queue->tryPop(curr_logs_columns); ++rows)
    {
        if (rows == 0)
        {
            logs_columns = std::move(curr_logs_columns);
        }
        else
        {
            for (size_t j = 0; j < logs_columns.size(); ++j)
                logs_columns[j]->insertRangeFrom(*curr_logs_columns[j], 0, curr_logs_columns[j]->size());
        }
    }

    if (rows > 0)
    {
        Block block = InternalTextLogsQueue::getSampleBlock();
        block.setColumns(std::move(logs_columns));
        sendLogData(state, block, out, client_tcp_protocol_version);
    }
}


void TCPHandler::run()
{
    try
    {
        runImpl();
        LOG_DEBUG(log, "Done processing connection.");
    }
    catch (...)
    {
        tryLogCurrentException(log, "TCPHandler");
        throw;
    }
}

void TCPHandler::registerConnectionIfNeeded()
{
    /// Do not register interserver connections (connections with the cluster secret). These connections are internal.
    if (connection_handle || is_interserver_mode || !session || !ConnectionRegistry::instance().isEnabled())
        return;

    const auto & client_info = session->getClientInfo();
    /// Use `getClientAddress`. `session->authenticate` and `system.processes` use the same function.
    /// This function uses the PROXY protocol header and `auth_use_forwarded_address`.
    /// Thus, behind a proxy, the table shows the address of the client, not the address of the proxy.
    const auto client_addr = getClientAddress(client_info);
    ConnectionInfo info;
    info.protocol = "TCP";
    info.server_port = tcp_server.portNumber();
    info.client_version_major = client_version_major;
    info.client_version_minor = client_version_minor;
    info.client_version_patch = client_version_patch;
    info.connected_time = connected_time;
    ConnectionPeer peer;
    peer.user = client_info.current_user;
    peer.user_id = session->getUserID();
    peer.client_address = client_addr.host();
    peer.client_port = client_addr.port();
    peer.client_name = client_name;
    connection_handle = ConnectionRegistry::instance().add(std::move(info), std::move(peer));
}

bool TCPHandler::connectionLimitReached()
{
    ++query_count;

    const auto & server_settings = session->globalContext()->getServerSettings();
    UInt64 max_queries = server_settings[ServerSetting::tcp_close_connection_after_queries_num];
    UInt64 max_seconds = server_settings[ServerSetting::tcp_close_connection_after_queries_seconds];

    double elapsed_seconds = connection_timer.elapsedSeconds();

    bool max_queries_exceeded = max_queries > 0 && query_count > max_queries;
    bool max_seconds_exceeded = max_seconds > 0 && elapsed_seconds > static_cast<double>(max_seconds);

    bool limit_reached = max_queries_exceeded || max_seconds_exceeded;

    if (limit_reached)
    {
        std::string limit_info;

        if (max_queries_exceeded)
            limit_info += fmt::format("queries={}/{}", query_count, max_queries);
        if (max_seconds_exceeded)
        {
            if (!limit_info.empty())
                limit_info += ", ";
            limit_info += fmt::format("elapsed={:.1f}/{} seconds", elapsed_seconds, max_seconds);
        }

        LOG_INFO(log, "Closing connection due to limits: {}", limit_info);
    }

    return limit_reached;
}


Poco::Net::SocketAddress TCPHandler::getClientAddress(const ClientInfo & client_info)
{
    const bool use_forwarded_address = server.context()->getAuthUseForwardedAddress();
    if (!use_forwarded_address || client_info.forwarded_for.empty())
        return socket().peerAddress();

    /// Extract the last entry from the comma-separated list. Only the last proxy can be trusted (if any).
    auto forwarded_address = client_info.getLastForwardedFor();

    /// With `auth_use_forwarded_address` enabled, consider an invalid address an error
    /// instead of silently authenticating with the proxy's address.
    if (!forwarded_address)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Invalid forwarded client address: expected an IP literal with an optional numeric port");

    return *forwarded_address;
}

Poco::Net::SocketAddress TCPHandler::getClientAddressNoThrow()
{
    if (server.context()->getAuthUseForwardedAddress())
    {
        if (auto forwarded_address = session->getClientInfo().getLastForwardedFor())
            return *forwarded_address;
    }
    return socket().peerAddress();
}

}
