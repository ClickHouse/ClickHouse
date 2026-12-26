#pragma once

#include <atomic>
#include <memory>
#include <optional>
#include <Poco/Net/TCPServerConnection.h>

#include <Core/Protocol.h>
#include <Core/QueryProcessingStage.h>
#include <Formats/NativeReader.h>
#include <Formats/NativeWriter.h>
#include <IO/Progress.h>
#include <Processors/Executors/PushingPipelineExecutor.h>
#include <QueryPipeline/QueryPipeline.h>
#include <IO/ReadBufferFromPocoSocketChunked.h>
#include <IO/TimeoutSetter.h>
#include <IO/WriteBufferFromPocoSocketChunked.h>
#include <Interpreters/ClientInfo.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/InternalTextLogsQueue.h>
#include <Interpreters/ProfileEventsExt.h>
#include <QueryPipeline/BlockIO.h>
#include <base/getFQDNOrHostName.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>

#include <IO/WriteBuffer.h>
#include <Interpreters/AsynchronousInsertQueue.h>
#include <Server/TCPProtocolStackData.h>
#include <Storages/MergeTree/RequestResponse.h>

#include <Client/IServerConnection.h>
#include <Core/QueryPlanSerializationCapabilities.h>
#include <Server/IServer.h>
#include <Server/ConnectionRegistry.h>


namespace CurrentMetrics
{
    extern const Metric TCPConnection;
}

namespace Poco { class Logger; }

namespace DB
{

class ICompressionCodec;
using CompressionCodecPtr = std::shared_ptr<ICompressionCodec>;
class Session;
struct Settings;
struct QueryPlanAndSets;
class ColumnsDescription;
struct ProfileInfo;
class TCPServer;
class NativeWriter;
class NativeReader;
struct ClusterFunctionReadTaskResponse;
using ClusterFunctionReadTaskResponsePtr = std::shared_ptr<ClusterFunctionReadTaskResponse>;

/// TCPHandlerPocoChunkedWriter is used in TCPHandler
/// and it uses `sync` api for explicit protocol delivery.
/// Hide `next` api because it is used internally by the buffer.
class TCPHandlerPocoChunkedWriter : public WriteBufferFromPocoSocketChunked
{
public:
    using WriteBufferFromPocoSocketChunked::WriteBufferFromPocoSocketChunked;

private:
    using WriteBuffer::next;
};

/// State of query processing.
struct QueryState
{
    /// Identifier of the query.
    String query_id;

    ContextMutablePtr query_context;

    QueryProcessingStage::Enum stage = QueryProcessingStage::Complete;
    Protocol::Compression compression = Protocol::Compression::Disable;

    /// A queue with internal logs that will be passed to client. It must be
    /// destroyed after input/output blocks, because they may contain other
    /// threads that use this queue.
    InternalTextLogsQueuePtr logs_queue;
    std::unique_ptr<NativeWriter> logs_block_out;

    InternalProfileEventsQueuePtr profile_queue;
    std::unique_ptr<NativeWriter> profile_events_block_out;

    /// From where to read data for INSERT.
    std::shared_ptr<ReadBuffer> maybe_compressed_in;
    std::unique_ptr<NativeReader> block_in;

    /// Where to write result data.
    std::shared_ptr<WriteBuffer> maybe_compressed_out;
    std::unique_ptr<NativeWriter> block_out;
    Block block_for_insert;

    /// Query text. Uses `StringWithMemoryTracking` so that the resize on
    /// receive goes through the throwing memory-tracker path. A client
    /// sending an oversized query body trips `MEMORY_LIMIT_EXCEEDED`
    /// cleanly, rather than driving the server's RSS past
    /// `max_server_memory_usage` via `allocNoThrow` and getting
    /// cgroup-OOM-killed.
    StringWithMemoryTracking query;
    std::shared_ptr<QueryPlanAndSets> plan_and_sets;
    /// Parsed query
    ASTPtr parsed_query;
    /// Streams of blocks, that are processing the query.
    BlockIO io;

    /// Is request cancelled
    bool allow_partial_result_on_first_cancel = false;
    bool stop_read_return_partial_result = false;
    bool stop_query = false;

    /// Data was sent.
    bool sent_all_data = false;
    /// The result of a `SELECT` is being streamed to the client, so the client accepts `ProfileEvents`
    /// packets at any moment, including right before an `Exception`.
    bool streaming_select_result = false;
    /// A completed pipeline is being executed with the cancel callback, which sends `ProfileEvents` packets
    /// periodically, so the client accepts them at any moment, including right before an `Exception`.
    bool sending_interactive_updates = false;
    /// Request requires data from the client (INSERT, but not INSERT SELECT).
    bool need_receive_data_for_insert = false;
    /// Data was read.
    bool read_all_data = true;

    /// Request requires data from client for function input() or for INSERT ... RETURNING
    bool need_receive_data_for_input = false;
    /// The data for input() is received completely (or receiving failed). Set by the thread of the pipeline reading the data.
    std::atomic_bool received_all_data_for_input = false;
    /// The result of the query is sent while the data for input() is received (INSERT ... RETURNING).
    /// In this case the result is sent without `callback_mutex`, which is held by the thread reading the data.
    bool send_result_while_receiving_data_for_input = false;
    /// temporary place for incoming data block for input()
    Block block_for_input;
    /// sample block from StorageInput
    Block input_header;

    /// If true, the data packets will be skipped instead of reading. Used to recover after errors.
    bool skipping_data = false;
    /// Whether the input is positioned at the start of a packet. Cleared before the packet type is
    /// read and set again once the packet is fully consumed, so any throw in between leaves it
    /// cleared. Input starting mid-packet can only be discarded with the connection.
    bool at_packet_boundary = true;
    bool query_duration_already_logged = false;
    bool run_query_in_background = false;

    /// The pipelines writing the data of external tables, by the name of the table.
    /// A pipeline is created by the first block of its table and finished once all the external data is received:
    /// finishing a pipeline for every block makes a `Memory` table copy its list of blocks each time,
    /// which is quadratic in the number of blocks.
    struct ExternalTablePipeline
    {
        /// The structure of the table, which every block received for it must match.
        Block header;
        QueryPipeline pipeline;
        /// Refers to `pipeline`, so it is declared after it.
        std::unique_ptr<PushingPipelineExecutor> executor;
    };
    UnorderedMapWithMemoryTracking<String, std::unique_ptr<ExternalTablePipeline>> external_table_pipelines;

    /// Makes the received data visible in the tables.
    void finishExternalTablePipelines()
    {
        for (auto & [name, pipeline_holder] : external_table_pipelines)
            pipeline_holder->executor->finish();
        external_table_pipelines.clear();
    }

    /// Drops the received data. Does not throw.
    /// `PushingPipelineExecutor` has to be finished or cancelled explicitly before it is destroyed.
    void cancelExternalTablePipelines()
    {
        for (auto & [name, pipeline_holder] : external_table_pipelines)
        {
            try
            {
                pipeline_holder->executor->cancel();
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__);
            }
        }
        external_table_pipelines.clear();
    }

    /// Set while external tables are read with a time limit, which is `max_execution_time`.
    /// `receivePacketsExpectData` does not wait for the client past it.
    struct ExternalTablesTimeLimit
    {
        /// Since the start of reading, and not since the start of the query (see `watch`): the query can wait for admission
        /// (for a slot of its workload, or in the queue of `max_concurrent_queries`) before its external tables are read,
        /// and `max_execution_time` does not include that wait, see `QueryStatus::execution_watch`.
        Stopwatch watch;
        UInt64 limit_us;

        explicit ExternalTablesTimeLimit(UInt64 limit_us_) : limit_us(limit_us_) {}
    };
    std::optional<ExternalTablesTimeLimit> external_tables_time_limit;

    ~QueryState()
    {
        cancelExternalTablePipelines();
    }

    ProfileEvents::ThreadIdToCountersSnapshot last_sent_snapshots;

    /// To output progress, the difference after the previous sending of progress.
    Progress progress;
    Stopwatch watch;
    UInt64 prev_elapsed_ns = 0;

    /// Timeouts setter for current query
    std::unique_ptr<TimeoutSetter> timeout_setter;

    void finalizeOut(std::shared_ptr<TCPHandlerPocoChunkedWriter> & raw_out) const
    {
        if (maybe_compressed_out && maybe_compressed_out.get() != raw_out.get())
            maybe_compressed_out->finalize();
        if (raw_out)
            raw_out->sync();
    }

    void cancelOut(std::shared_ptr<TCPHandlerPocoChunkedWriter> & raw_out) const
    {
        if (maybe_compressed_out && maybe_compressed_out.get() != raw_out.get())
            maybe_compressed_out->cancel();
        if (raw_out)
            raw_out->cancel();
    }

    bool isEnanbledPartialResultOnFirstCancel() const;
};


class TCPHandler : public Poco::Net::TCPServerConnection
{
public:
    /** parse_proxy_protocol_ - if true, expect and parse the header of PROXY protocol in every connection
      * and set the information about forwarded address accordingly.
      * See https://github.com/wolfeidau/proxyv2/blob/master/docs/proxy-protocol.txt
      *
      * Note: immediate IP address is always used for access control (accept-list of IP networks),
      *  because it allows to check the IP ranges of the trusted proxy.
      * Proxy-forwarded (original client) IP address is used for quota accounting if quota is keyed by forwarded IP.
      */
    TCPHandler(
        IServer & server_,
        TCPServer & tcp_server_,
        const Poco::Net::StreamSocket & socket_,
        bool parse_proxy_protocol_,
        String server_display_name_,
        String host_name_,
        std::optional<String> default_session_user_,
        const ProfileEvents::Event & read_event_ = ProfileEvents::end(),
        const ProfileEvents::Event & write_event_ = ProfileEvents::end());
    TCPHandler(
        IServer & server_,
        TCPServer & tcp_server_,
        const Poco::Net::StreamSocket & socket_,
        TCPProtocolStackData & stack_data,
        String server_display_name_,
        String host_name_,
        std::optional<String> default_session_user_,
        const ProfileEvents::Event & read_event_ = ProfileEvents::end(),
        const ProfileEvents::Event & write_event_ = ProfileEvents::end());
    ~TCPHandler() override;

    void run() override;

    /// This method is called right before the query execution.
    virtual void customizeContext(ContextMutablePtr /*context*/) {}

private:
    IServer & server;
    TCPServer & tcp_server;
    bool parse_proxy_protocol = false;
    LoggerPtr log;
    bool is_from_introspection_port = false;

    String forwarded_for;
    String certificate;

    String client_name;
    UInt64 client_version_major = 0;
    UInt64 client_version_minor = 0;
    UInt64 client_version_patch = 0;
    UInt32 client_tcp_protocol_version = 0;
    UInt32 client_parallel_replicas_protocol_version = 0;
    /// What the client sent in the addendum. A client below `DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION_RANGE` sends
    /// nothing, and its maximum version is not known.
    QueryPlanSerializationCapabilities client_query_plan_serialization_capabilities = QueryPlanSerializationCapabilities::legacyPeer(0);
    String proto_send_chunked_cl = "notchunked";
    String proto_recv_chunked_cl = "notchunked";
    String quota_key;

    /// Connection settings, which are extracted from a context.
    bool send_exception_with_stack_trace = true;
    Poco::Timespan send_timeout = Poco::Timespan(DBMS_DEFAULT_SEND_TIMEOUT_SEC, 0);
    Poco::Timespan receive_timeout = Poco::Timespan(DBMS_DEFAULT_RECEIVE_TIMEOUT_SEC, 0);
    UInt64 poll_interval = DBMS_DEFAULT_POLL_INTERVAL;
    UInt64 idle_connection_timeout = 3600;
    UInt64 interactive_delay = 100000;
    Poco::Timespan sleep_in_send_tables_status;
    UInt64 unknown_packet_in_send_data = 0;
    Poco::Timespan sleep_after_receiving_query;

    std::unique_ptr<Session> session;
    ClientInfo::QueryKind query_kind = ClientInfo::QueryKind::NO_QUERY;

    /// Streams for reading/writing from/to client connection socket.
    std::shared_ptr<ReadBufferFromPocoSocketChunked> in;
    std::shared_ptr<TCPHandlerPocoChunkedWriter> out;

    ProfileEvents::Event read_event;
    ProfileEvents::Event write_event;

    /// Time after the last check to stop the request and send the progress.
    Stopwatch after_check_cancelled;
    Stopwatch after_send_progress;

    String default_database;

    bool is_ssh_based_auth = false; /// authentication is via SSH pub-key challenge
    /// For inter-server secret (remote_server.*.secret)
    bool is_interserver_mode = false;
    bool is_interserver_authenticated = false;
    /// For DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET
    String salt;
    /// For DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V2
    std::optional<UInt64> nonce;
    String cluster;

    /// For tracking connection lifetime and query count
    UInt64 query_count = 0;
    Stopwatch connection_timer;
    /// The time when the server accepted the socket. The server constructs the handler at that time.
    const time_t connected_time = std::time(nullptr);

    /// The registration in `ConnectionRegistry` (`system.connections`). `runImpl` makes it after a successful authentication.
    ConnectionHandle connection_handle;

    /// `callback_mutex` protects using `out` (WriteBuffer), `in` (ReadBuffer) and other members concurrent inside callbacks.
    /// All the methods which are run inside callbacks are marked with TSA_REQUIRES.
    std::shared_ptr<std::mutex> callback_mutex = std::make_shared<std::mutex>();

    CurrentMetrics::Increment metric_increment{CurrentMetrics::TCPConnection};

    /// It is the name of the server that will be sent to the client.
    String server_display_name;
    String host_name;

    /// If set, overrides the `default_session_user` server setting for this listener
    /// (composable protocols allow a per-endpoint default user).
    std::optional<String> default_session_user;

    void runImpl();

    void extractConnectionSettingsFromContext(const ContextPtr & context);

    std::unique_ptr<Session> makeSession();

    void checkIfQueryCanceled(QueryState & state) TSA_REQUIRES(callback_mutex);

    bool receiveProxyHeader();
    void receiveHello();
    bool receiveQueryPlan(QueryState & state);
    void receiveAddendum();
    bool receivePacketsExpectQuery(std::shared_ptr<QueryState> & state);
    bool receivePacketsExpectData(QueryState & state) TSA_REQUIRES(callback_mutex);
    bool receivePacketsExpectDataConcurrentWithExecutor(QueryState & state);
    /// `force` skips the interactive-delay rate limit, for callers that must know right now.
    void receivePacketsExpectCancel(QueryState & state, bool force = false) TSA_REQUIRES(callback_mutex);

    ClusterFunctionReadTaskResponsePtr receiveClusterFunctionReadTaskResponse(QueryState & state) TSA_REQUIRES(callback_mutex);

    std::optional<ParallelReadResponse> receivePartitionMergeTreeReadTaskResponse(QueryState & state) TSA_REQUIRES(callback_mutex);

    InitialAllRangesAnnouncementResponse receiveAllRangesAnnouncementResponse(QueryState & state) TSA_REQUIRES(callback_mutex);

    void processCancel(QueryState & state) TSA_REQUIRES(callback_mutex);
    void killQueryIfStoppedByClient(QueryState & state);
    void processQuery(std::shared_ptr<QueryState> & state);
    bool processData(QueryState & state, bool scalar) TSA_REQUIRES(callback_mutex);
    void processClusterNameAndSalt();

    void readTemporaryTables(QueryState & state) TSA_REQUIRES(callback_mutex);
    void skipData(QueryState & state) TSA_REQUIRES(callback_mutex);
    bool skipDataPacket(QueryState & state) TSA_REQUIRES(callback_mutex);

    /// Reject the obsolete IgnoredPartUUIDs packet (allow_experimental_query_deduplication was removed).
    [[noreturn]] void processObsoleteIgnoredPartUUIDs();

    /// Process INSERT query
    void startInsertQuery(QueryState & state);
    void processInsertQuery(QueryState & state);
    AsynchronousInsertQueue::PushResult processAsyncInsertQuery(QueryState & state, AsynchronousInsertQueue & insert_queue);

    /// Process a request that does not require the receiving of data blocks from the client
    void processOrdinaryQuery(QueryState & state);

    void processTablesStatusRequest();

    void sendHello();
    void sendData(QueryState & state, const Block & block); /// Write a block to the network.
    static void sendLogData(QueryState & state, const Block & block, std::shared_ptr<TCPHandlerPocoChunkedWriter> out, UInt32 client_tcp_protocol_version);
    void sendTableColumns(QueryState & state, const ColumnsDescription & columns);
    void sendException(const Exception & e, bool with_stack_trace);
    /// Send an exception when the connection buffers are not initialized yet
    /// (for example, when their allocation failed because the server memory limit is reached).
    void trySendExceptionWithoutConnectionBuffers(const Exception & e);
    void sendProgress(QueryState & state);
    void sendInteractiveUpdates(QueryState & state) TSA_REQUIRES(callback_mutex);
    static void sendLogs(QueryState & state, std::shared_ptr<TCPHandlerPocoChunkedWriter> out, UInt32 client_tcp_protocol_version);
    void sendLogs(QueryState & state) TSA_REQUIRES(callback_mutex);
    void sendEndOfStream(QueryState & state);
    void sendReadTaskRequest() TSA_REQUIRES(callback_mutex);
    void sendMergeTreeAllRangesAnnouncement(QueryState & state, InitialAllRangesAnnouncement announcement) TSA_REQUIRES(callback_mutex);
    void sendMergeTreeReadTaskRequest(ParallelReadRequest request) TSA_REQUIRES(callback_mutex);
    void sendProfileInfo(QueryState & state, const ProfileInfo & info);
    void sendTotals(QueryState & state, const Block & totals);
    void sendExtremes(QueryState & state, const Block & extremes);
    [[nodiscard]] bool shouldSendProfileEvents(const QueryState & state) const;
    void sendProfileEvents(QueryState & state) TSA_REQUIRES(callback_mutex) TSA_REQUIRES(callback_mutex);
    void sendSelectProfileEvents(QueryState & state) TSA_REQUIRES(callback_mutex);
    /// `final_report` is the report after all the data of the `INSERT` has been received.
    void sendInsertProfileEvents(QueryState & state, bool final_report = false) TSA_REQUIRES(callback_mutex);
    void sendTimezone(QueryState & state);

    /// Creates state.block_in/block_out for blocks read/write, depending on whether compression is enabled.
    static void initMaybeCompressedOut(QueryState & state, std::shared_ptr<TCPHandlerPocoChunkedWriter> out);
    void initMaybeCompressedOut(QueryState & state);
    void initBlockInput(QueryState & state);
    void initBlockOutput(QueryState & state, const Block & block);
    static void initLogsBlockOutput(QueryState & state, const Block & block, std::shared_ptr<TCPHandlerPocoChunkedWriter> out, UInt32 client_tcp_protocol_version);
    void initProfileEventsBlockOutput(QueryState & state, const Block & block);
    static CompressionCodecPtr getCompressionCodec(const Settings & query_settings, Protocol::Compression compression);

    /// This function is called from different threads.
    void updateProgress(QueryState & state, const Progress & value);
    void logQueryDuration(QueryState & state);

    bool connectionLimitReached();

    /// Registers the connection in `ConnectionRegistry` if it is not registered and `collect_connection_metrics` is `true`.
    /// The handler calls this function after authentication and before each query.
    /// Thus, if the setting changes to `true` at runtime, an open connection shows on its next query.
    void registerConnectionIfNeeded();

    Poco::Net::SocketAddress getClientAddress(const ClientInfo & client_info);
    /// `getClientAddress(session->getClientInfo())` that falls back to the peer address instead of throwing on a
    /// malformed forwarded address, so a rejected interserver connection stays `AUTHENTICATION_FAILED`.
    Poco::Net::SocketAddress getClientAddressNoThrow();
};

}
