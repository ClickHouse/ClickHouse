#include <algorithm>
#include <atomic>
#include <bit>
#include <chrono>
#include <cstring>
#include <exception>
#include <ranges>

#include <Common/OpenTelemetryTracingContext.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/ZooKeeper/KeeperFeatureFlags.h>
#include <Common/Stopwatch.h>
#include <Common/ZooKeeper/ZooKeeperConstants.h>
#include <Common/OSThreadNiceValue.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/CompressionFactory.h>
#include <Coordination/KeeperCommon.h>
#include <IO/NullWriteBuffer.h>
#include <IO/Operators.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <base/find_symbols.h>
#include <base/getThreadId.h>
#include <base/scope_guard.h>
#include <base/sleep.h>
#include <Common/CurrentThread.h>
#include <Common/DNSResolver.h>
#include <Common/EventNotifier.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/NetException.h>
#include <Common/ProfileEvents.h>
#include <Common/ZooKeeper/IKeeper.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ZooKeeper/ZooKeeperIO.h>
#include <Common/ZooKeeper/ZooKeeperImpl.h>
#if USE_SILK
#include <silk/util/tsc.h>
#endif
#include <Common/ZooKeeper/KeeperException.h>
#include <Common/logger_useful.h>
#include <Common/setThreadName.h>
#include <Common/thread_local_rng.h>
#include <Common/MemoryTrackerUntrackedAllocationsBlockerInThread.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Core/Settings.h>
#include <Core/ServerSettings.h>

#include <Poco/Net/NetException.h>
#include <Poco/Net/SocketDefs.h>
#include <Poco/Net/DNS.h>
#include <Poco/Util/AbstractConfiguration.h>

#include <Coordination/KeeperConstants.h>
#include <Interpreters/AggregatedZooKeeperLog.h>
#include <Common/ZooKeeper/KeeperSpans.h>
#include "config.h"

#include <Poco/Net/SecureStreamSocket.h>

#include <array>


namespace ProfileEvents
{
    extern const Event ZooKeeperInit;
    extern const Event ZooKeeperTransactions;
    extern const Event ZooKeeperCreate;
    extern const Event ZooKeeperRemove;
    extern const Event ZooKeeperExists;
    extern const Event ZooKeeperMulti;
    extern const Event ZooKeeperMultiRead;
    extern const Event ZooKeeperMultiWrite;
    extern const Event ZooKeeperReconfig;
    extern const Event ZooKeeperGet;
    extern const Event ZooKeeperSet;
    extern const Event ZooKeeperList;
    extern const Event ZooKeeperCheck;
    extern const Event ZooKeeperSync;
    extern const Event ZooKeeperClose;
    extern const Event ZooKeeperGetACL;
    extern const Event ZooKeeperListRecursive;
    extern const Event ZooKeeperListWithOptions;
    extern const Event ZooKeeperWaitMicroseconds;
    extern const Event ZooKeeperBytesSent;
    extern const Event ZooKeeperCoalescedRequests;
    extern const Event ZooKeeperBytesReceived;
    extern const Event ZooKeeperWatchResponse;
    extern const Event ZooKeeperWatchCallbackDurationMicroseconds;
    extern const Event ZooKeeperWatchCallbackErrors;
}

namespace CurrentMetrics
{
    extern const Metric ZooKeeperRequest;
    extern const Metric ZooKeeperWatch;
}

namespace DB
{

namespace ServerSetting
{
    extern const ServerSettingsInt32 os_threads_nice_value_zookeeper_client_send_receive;
}

namespace ErrorCodes
{
    extern const int CANNOT_SCHEDULE_TASK;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

namespace FailPoints
{
    extern const char zk_send_thread_request_window_throw[];
    extern const char zk_send_thread_operations_insert_throw[];
}

}

namespace HistogramMetrics
{
    extern MetricFamily & KeeperResponseTime;
    extern Metric & KeeperResponseTimeReadonly;
    extern Metric & KeeperResponseTimeWrite;
    extern Metric & KeeperResponseTimeMulti;
}

namespace
{
    template <typename Response>
    void instrumentResponseTimeMetric(std::function<void(const Response &)> & callback, HistogramMetrics::Metric & histogram)
    {
        callback = [&histogram, callback, timer = Stopwatch()](const Response & response)
        {
            const auto response_time = static_cast<HistogramMetrics::Value>(timer.elapsedMilliseconds());
            histogram.observe(response_time);
            return callback(response);
        };
    }
}

/** ZooKeeper wire protocol.

Debugging example:
strace -t -f -e trace=network -s1000 -x ./clickhouse-zookeeper-cli localhost:2181

All numbers are in network byte order (big endian). Sizes are 32 bit. Numbers are signed.

zxid - incremental transaction number at server side.
xid - unique request number at client side.

Client connects to one of the specified hosts.
Client sends:

int32_t sizeof_connect_req;   \x00\x00\x00\x2c (44 bytes)

struct connect_req
{
    int32_t protocolVersion;  \x00\x00\x00\x00 (Currently zero)
    int64_t lastZxidSeen;     \x00\x00\x00\x00\x00\x00\x00\x00 (Zero at first connect)
    int32_t timeOut;          \x00\x00\x75\x30 (Session timeout in milliseconds: 30000)
    int64_t sessionId;        \x00\x00\x00\x00\x00\x00\x00\x00 (Zero at first connect)
    int32_t passwd_len;       \x00\x00\x00\x10 (16)
    char passwd[16];          \x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00\x00 (Zero at first connect)
};

Server replies:

struct prime_struct
{
    int32_t len;              \x00\x00\x00\x24 (36 bytes)
    int32_t protocolVersion;  \x00\x00\x00\x00
    int32_t timeOut;          \x00\x00\x75\x30
    int64_t sessionId;        \x01\x62\x2c\x3d\x82\x43\x00\x27
    int32_t passwd_len;       \x00\x00\x00\x10
    char passwd[16];          \x3b\x8c\xe0\xd4\x1f\x34\xbc\x88\x9c\xa7\x68\x69\x78\x64\x98\xe9
};

Client remembers session id and session password.


Client may send authentication request (optional).


Each one third of timeout, client sends heartbeat:

int32_t length_of_heartbeat_request \x00\x00\x00\x08 (8)
int32_t ping_xid                    \xff\xff\xff\xfe (-2, constant)
int32_t ping_op                     \x00\x00\x00\x0b ZOO_PING_OP 11

Server replies:

int32_t length_of_heartbeat_response \x00\x00\x00\x10
int32_t ping_xid                     \xff\xff\xff\xfe
int64 zxid                           \x00\x00\x00\x00\x00\x01\x87\x98 (incremental server generated number)
int32_t err                          \x00\x00\x00\x00


Client sends requests. For example, create persistent node '/hello' with value 'world'.

int32_t request_length \x00\x00\x00\x3a
int32_t xid            \x5a\xad\x72\x3f      Arbitrary number. Used for identification of requests/responses.
                                         libzookeeper uses unix timestamp for first xid and then autoincrement to that value.
int32_t op_num         \x00\x00\x00\x01      ZOO_CREATE_OP 1
int32_t path_length    \x00\x00\x00\x06
path                   \x2f\x68\x65\x6c\x6c\x6f  /hello
int32_t data_length    \x00\x00\x00\x05
data                   \x77\x6f\x72\x6c\x64      world
ACLs:
    int32_t num_acls   \x00\x00\x00\x01
    ACL:
        int32_t permissions \x00\x00\x00\x1f
        string scheme   \x00\x00\x00\x05
                        \x77\x6f\x72\x6c\x64      world
        string id       \x00\x00\x00\x06
                        \x61\x6e\x79\x6f\x6e\x65  anyone
int32_t flags           \x00\x00\x00\x00

Server replies:

int32_t response_length \x00\x00\x00\x1a
int32_t xid             \x5a\xad\x72\x3f
int64 zxid              \x00\x00\x00\x00\x00\x01\x87\x99
int32_t err             \x00\x00\x00\x00
string path_created     \x00\x00\x00\x06
                        \x2f\x68\x65\x6c\x6c\x6f  /hello - may differ to original path in case of sequential nodes.


Client may place a watch in their request.

For example, client sends "exists" request with watch:

request length \x00\x00\x00\x12
xid            \x5a\xae\xb2\x0d
op_num         \x00\x00\x00\x03
path           \x00\x00\x00\x05
               \x2f\x74\x65\x73\x74     /test
bool watch     \x01

Server will send response as usual.
And later, server may send special watch event.

struct WatcherEvent
{
    int32_t type;
    int32_t state;
    char * path;
};

response length    \x00\x00\x00\x21
special watch xid  \xff\xff\xff\xff
special watch zxid \xff\xff\xff\xff\xff\xff\xff\xff
err                \x00\x00\x00\x00
type               \x00\x00\x00\x02     DELETED_EVENT_DEF 2
state              \x00\x00\x00\x03     CONNECTED_STATE_DEF 3
path               \x00\x00\x00\x05
                   \x2f\x74\x65\x73\x74  /test


Example of multi request:

request length     \x00\x00\x00\x82 130
xid                \x5a\xae\xd6\x16
op_num             \x00\x00\x00\x0e 14

for every command:

    int32_t type;  \x00\x00\x00\x01 create
    bool done;     \x00 false
    int32_t err;   \xff\xff\xff\xff -1

    path           \x00\x00\x00\x05
                   \x2f\x74\x65\x73\x74 /test
    data           \x00\x00\x00\x06
                   \x6d\x75\x6c\x74\x69\x31 multi1
    acl            \x00\x00\x00\x01
                   \x00\x00\x00\x1f
                   \x00\x00\x00\x05
                   \x77\x6f\x72\x6c\x64     world
                   \x00\x00\x00\x06
                   \x61\x6e\x79\x6f\x6e\x65 anyone
    flags          \x00\x00\x00\x00

    int32_t type;  \x00\x00\x00\x05 set
    bool done      \x00 false
    int32_t err;   \xff\xff\xff\xff -1

    path           \x00\x00\x00\x05
                   \x2f\x74\x65\x73\x74
    data           \x00\x00\x00\x06
                   \x6d\x75\x6c\x74\x69\x32 multi2
    version        \xff\xff\xff\xff

    int32_t type   \x00\x00\x00\x02 remove
    bool done      \x00
    int32_t err    \xff\xff\xff\xff -1

    path           \x00\x00\x00\x05
                   \x2f\x74\x65\x73\x74
    version        \xff\xff\xff\xff

after commands:

    int32_t type   \xff\xff\xff\xff -1
    bool done      \x01 true
    int32_t err    \xff\xff\xff\xff

Example of multi response:

response length    \x00\x00\x00\x81 129
xid                \x5a\xae\xd6\x16
zxid               \x00\x00\x00\x00\x00\x01\x87\xe1
err                \x00\x00\x00\x00

in a loop:

    type           \x00\x00\x00\x01 create
    done           \x00
    err            \x00\x00\x00\x00

    path_created   \x00\x00\x00\x05
                   \x2f\x74\x65\x73\x74

    type           \x00\x00\x00\x05 set
    done           \x00
    err            \x00\x00\x00\x00

    stat           \x00\x00\x00\x00\x00\x01\x87\xe1
                   \x00\x00\x00\x00\x00\x01\x87\xe1
                   \x00\x00\x01\x62\x3a\xf4\x35\x0c
                   \x00\x00\x01\x62\x3a\xf4\x35\x0c
                   \x00\x00\x00\x01
                   \x00\x00\x00\x00
                   \x00\x00\x00\x00
                   \x00\x00\x00\x00\x00\x00\x00\x00
                   \x00\x00\x00\x06
                   \x00\x00\x00\x00
                   \x00\x00\x00\x00\x00\x01\x87\xe1

    type           \x00\x00\x00\x02 remove
    done           \x00
    err            \x00\x00\x00\x00

after:

    type           \xff\xff\xff\xff
    done           \x01
    err            \xff\xff\xff\xff

  */


namespace Coordination
{

using namespace DB;

namespace
{

void triggerWatchCallback(
    const WatchCallbackPtrOrEventPtr & event_or_callback,
    const WatchResponse & response)
{
    ProfileEvents::increment(event_or_callback.getTriggeredEvent());

    DB::ProfileEventTimeIncrement<DB::Microseconds> watch_callback_duration(ProfileEvents::ZooKeeperWatchCallbackDurationMicroseconds);
    try
    {
        event_or_callback.invoke(response);
    }
    catch (...)
    {
        ProfileEvents::increment(ProfileEvents::ZooKeeperWatchCallbackErrors);
        throw;
    }
}

/// The host part of "<host>:<port>", split lexically at the same character Poco::Net::SocketAddress
/// splits it at, so that a port spelled as a service name still resolves. The result is matched
/// against a certificate, so an IPv6 literal loses its brackets; a shape naming no host is empty.
std::string peerHostName(const std::string & host_and_port)
{
    if (host_and_port.starts_with('/'))
        return {};

    if (host_and_port.starts_with('['))
    {
        size_t closing_bracket = host_and_port.find(']');
        return closing_bracket == std::string::npos ? std::string{} : host_and_port.substr(1, closing_bracket - 1);
    }

    return host_and_port.substr(0, host_and_port.find(':'));
}

Poco::Net::StreamSocket createSocket(const zkutil::ShuffleHost & node)
{
    if (node.secure)
    {
        auto secure_socket = Poco::Net::SecureStreamSocket();
        /// The certificate names the configured host while the socket connects to the
        /// address it resolved to, so the name has to be carried explicitly. This is
        /// also what puts the host into the SNI extension.
        if (const auto peer_host_name = peerHostName(node.host); !peer_host_name.empty())
            secure_socket.setPeerHostName(peer_host_name);
        return secure_socket;
    }

    return Poco::Net::StreamSocket();
}

}

template <typename T>
void ZooKeeper::write(const T & x)
{
    Coordination::write(x, getWriteBuffer());
}

template <typename T>
void ZooKeeper::read(T & x)
{
    Coordination::read(x, getReadBuffer());
}

WriteBuffer & ZooKeeper::getWriteBuffer()
{
    if (compressed_out)
        return *compressed_out;
    return *out;
}

void ZooKeeper::flushWriteBuffer()
{
    if (compressed_out)
         compressed_out->next();
    out->next();
}

void ZooKeeper::cancelWriteBuffer() noexcept
{
    if (compressed_out)
        compressed_out->cancel();
    if (out)
        out->cancel();
}

ReadBuffer & ZooKeeper::getReadBuffer()
{
    if (compressed_in)
        return *compressed_in;
    return *in;
}

ZooKeeper::~ZooKeeper()
{
    try
    {
        finalize(false, false, "Destructor called");

        send_thread.join();
        receive_thread.join();
    }
    catch (...)
    {
        tryLogCurrentException(log);
    }
}


ZooKeeper::ZooKeeper(
    const zkutil::ShuffleHosts & nodes,
    const zkutil::ZooKeeperArgs & args_,
    std::shared_ptr<ZooKeeperLog> zk_log_,
    std::shared_ptr<AggregatedZooKeeperLog> aggregated_zookeeper_log_,
    bool notify_session_expiry_)
    : send_receive_os_threads_nice_value(args_.send_receive_os_threads_nice_value)
    , path_acls(args_.path_acls)
    , args(args_)
    , notify_session_expiry(notify_session_expiry_)
    , last_zxid_seen(args_.last_zxid_seen)
{
    log = getLogger("ZooKeeperClient");
    zk_log = std::move(zk_log_);
    aggregated_zookeeper_log = std::move(aggregated_zookeeper_log_);

    if (!args.chroot.empty())
    {
        if (args.chroot.back() == '/')
            args.chroot.pop_back();
    }

    if (args.auth_scheme.empty())
    {
        ACL acl;
        acl.permissions = ACL::All;
        acl.scheme = "world";
        acl.id = "anyone";
        default_acls.emplace_back(std::move(acl));
    }
    else
    {
        ACL acl;
        acl.permissions = ACL::All;
        acl.scheme = "auth";
        acl.id = "";
        default_acls.emplace_back(std::move(acl));
    }

    if (args.enable_fault_injections_during_startup)
        setupFaultDistributions();

    try
    {
        use_compression = args.use_compression;
        if (args.use_xid_64)
        {
            use_xid_64 = true;
            close_xid = CLOSE_XID_64;
        }
        pass_opentelemetry_tracing_context = args.pass_opentelemetry_tracing_context;
        enforce_component_tracking = args.enforce_component_tracking;
        connect(nodes, static_cast<Poco::Timespan::TimeDiff>(args.connection_timeout_ms) * 1000);
    }
    catch (...)
    {
        /// If we get exception & compression is enabled, then its possible that keeper does not support compression,
        /// try without compression
        if (use_compression)
        {
            use_compression = false;
            connect(nodes, static_cast<Poco::Timespan::TimeDiff>(args.connection_timeout_ms) * 1000);
        }
        else
            throw;
    }

    if (!args.auth_scheme.empty())
    {
        try
        {
            sendAuth(args.auth_scheme, String(args.identity));
        }
        catch (const Exception &)
        {
            throw;
        }
        catch (...)
        {
            throw Exception(Error::ZCONNECTIONLOSS, "Cannot authenticate to ZooKeeper: {}", DB::getCurrentExceptionMessage(/* with_stacktrace */ false));
        }
    }

    /// From now on, one thread writes to the socket and another one reads from it.
    if (socket.secure())
        out->setWaitBeforeSend();

    /// Initialize progress tracker to "now" so the receive loop does not
    /// immediately trigger a timeout before any responses arrive.
    last_received_timestamp_us.store(
        std::chrono::duration_cast<std::chrono::microseconds>(
            clock::now().time_since_epoch()).count(),
        std::memory_order_relaxed);
#if USE_SILK
    last_received_cycles.store(silk::Tsc::getCycles(), std::memory_order_relaxed);
#endif

    try
    {
        send_thread = ThreadFromGlobalPool([this] { sendThread(); });
        receive_thread = ThreadFromGlobalPool([this] { receiveThread(); });

        initFeatureFlags();
        keeper_feature_flags.logFlags(log, DB::LogsLevel::debug);
        initMaxRequestSize();

        /// No other request is in flight here, as the contract of `EnablePipelinedRequests` requires. ZooKeeper has no
        /// feature flags, so it never gets the request.
        if (args.pipelined_requests && isFeatureEnabled(KeeperFeatureFlag::PIPELINED_REQUESTS))
            enablePipelinedRequests();

        ProfileEvents::increment(ProfileEvents::ZooKeeperInit);
    }
    catch (...)
    {
        tryLogCurrentException(log, "Failed to connect to ZooKeeper");

        try
        {
            requests_queue.finish();
            socket.shutdown();
        }
        catch (const Poco::Net::NetException & e)
        {
            /// On macOS, shutdown() on an already-disconnected socket returns ENOTCONN; this is benign here.
            if (e.code() == POCO_ENOTCONN)
                LOG_TRACE(log, "Socket already disconnected on shutdown: {}", e.message());
            else
                tryLogCurrentException(log);
        }
        catch (...)
        {
            tryLogCurrentException(log);
        }

        send_thread.join();
        receive_thread.join();

        /// Callers retry a session that could not start its threads like any other failed connection.
        if (DB::getCurrentExceptionCode() == DB::ErrorCodes::CANNOT_SCHEDULE_TASK)
            throw Exception(Error::ZCONNECTIONLOSS, "Cannot start the ZooKeeper client threads: {}", DB::getCurrentExceptionMessage(/* with_stacktrace */ false));
        throw;
    }
}


void ZooKeeper::connect(
    const zkutil::ShuffleHosts & nodes,
    Poco::Timespan connection_timeout)
{
    if (nodes.empty())
        throw Exception::fromMessage(Error::ZBADARGUMENTS, "No nodes passed to ZooKeeper constructor");

    /// We always have at least one attempt to connect.
    size_t num_tries = args.num_connection_retries + 1;

    bool connected = false;

    /// The nodes are resolved before every try, not once: a failed connection attempt below drops the
    /// host from the DNS cache, so the next try resolves it again and picks up an address it has moved
    /// to (a restarted container or pod), while the hosts that did not fail are taken from the cache.
    /// A node that cannot be resolved on a later try keeps the address of the previous one.
    auto resolve_nodes = [&]
    {
        bool dns_error = false;
        for (const auto & node : nodes)
        {
            try
            {
                /// Resolve through `DNSResolver` so that the lookup is counted in `system.events` and shared
                /// with the rest of the server through the DNS cache.
                const Poco::Net::SocketAddress host_socket_addr = DB::DNSResolver::instance().resolveAddress(node.host);
                LOG_TRACE(log, "Adding ZooKeeper host {} ({}), az: {}, priority: {}", node.host, host_socket_addr.toString(), node.az_info, node.priority.value);
                node.address = host_socket_addr;
            }
            catch (const DB::NetException & e)
            {
                /// Either DNS is not available now, or there is no such host name
                dns_error = true;
                LOG_ERROR(log, "Cannot use ZooKeeper host {} due to DNS error: {}", node.host, e.displayText());
            }
            catch (const DB::Exception & e)
            {
                /// Most likely it's misconfiguration and a malformed host and port was specified
                LOG_ERROR(log, "Cannot use ZooKeeper host {}, reason: {}", node.host, e.displayText());
            }
        }

        if (std::none_of(nodes.begin(), nodes.end(), [](const zkutil::ShuffleHost & node) { return node.address.has_value(); }))
        {
            /// For DNS errors we throw exception with ZCONNECTIONLOSS code, so it will be considered as hardware error, not user error
            if (dns_error)
                throw zkutil::KeeperException::fromMessage(
                    Coordination::Error::ZCONNECTIONLOSS, "Cannot resolve any of provided ZooKeeper hosts due to DNS error");
            throw zkutil::KeeperException::fromMessage(Coordination::Error::ZCONNECTIONLOSS, "Cannot use any of provided ZooKeeper nodes");
        }
    };

    WriteBufferFromOwnString fail_reasons;
    for (size_t try_no = 0; try_no < num_tries; ++try_no)
    {
        resolve_nodes();

        for (const auto & node : nodes)
        {
            try
            {
                if (!node.address)
                    continue;

                /// Reset the state of previous attempt.
                socket = createSocket(node);

                socket.connect(*node.address, connection_timeout);
                socket_address = socket.peerAddress();

                socket.setReceiveTimeout(static_cast<Poco::Timespan::TimeDiff>(args.operation_timeout_ms) * 1000);
                socket.setSendTimeout(static_cast<Poco::Timespan::TimeDiff>(args.operation_timeout_ms) * 1000);
                socket.setNoDelay(true);

                in.emplace(socket);
                out.emplace(socket);
                compressed_in.reset();
                compressed_out.reset();

                try
                {
                    sendHandshake();
                }
                catch (DB::Exception & e)
                {
                    e.addMessage("while sending handshake to ZooKeeper");
                    throw;
                }

                try
                {
                    receiveHandshake();
                }
                catch (DB::Exception & e)
                {
                    e.addMessage(
                        "while receiving handshake from ZooKeeper; if the server closed the connection "
                        "during session negotiation, check server logs for session-id allocation timeouts "
                        "(keeper_server.coordination_settings.operation_timeout_ms for ClickHouse Keeper)");
                    throw;
                }

                if (use_compression)
                {
                    compressed_in.emplace(*in);
                    compressed_out.emplace(*out, CompressionCodecFactory::instance().get("LZ4", {}));
                }

                original_index.store(node.original_index);

                connected = true;
                break;
            }
            catch (...)
            {
                fail_reasons << "\n" << getCurrentExceptionMessage(false) << ", " << node.address->toString();
                cancelWriteBuffer();

                /// Remove this possibly stale entry from the DNS cache, so that the next try (and the next
                /// connection) resolves this host again instead of retrying a dead address.
                /// `node.host` is well formed here - otherwise `node.address` would not have been set.
                DB::DNSResolver::instance().removeHostFromCache(DB::DNSResolver::splitHostAndPort(node.host).first);
            }
        }

        if (connected)
            break;
    }

    if (!connected)
    {
        WriteBufferFromOwnString message;
        bool first = true;
        for (const auto & node : nodes)
        {
            if (!node.address)
                continue;

            if (first)
                first = false;
            else
                message << ", ";

            if (node.secure)
                message << "secure://";

            message << node.address->toString();
        }

        message << fail_reasons.str() << "\n";
        throw Exception(Error::ZCONNECTIONLOSS, "All connection tries failed while connecting to ZooKeeper. nodes: {}", message.str());
    }

    LOG_INFO(log, "Connected to ZooKeeper at {} with session_id {}{}", socket.peerAddress().toString(), session_id, fail_reasons.str());
}

void ZooKeeper::sendHandshake()
{
    int32_t handshake_length = 45;
    int32_t timeout = args.session_timeout_ms;
    int64_t previous_session_id = 0;    /// We don't support session restore. So previous session_id is always zero.
    std::string password(args.password);
    password.resize(Coordination::PASSWORD_LENGTH, '\0');
    bool read_only = true;

    write(handshake_length);
    if (pass_opentelemetry_tracing_context)
    {
        write(ZOOKEEPER_PROTOCOL_VERSION_WITH_TRACING);
        write(use_xid_64);
        write(use_compression);
    }
    else if (use_xid_64)
    {
        write(ZOOKEEPER_PROTOCOL_VERSION_WITH_XID_64);
        write(use_compression);
    }
    else if (use_compression)
    {
        write(ZOOKEEPER_PROTOCOL_VERSION_WITH_COMPRESSION);
    }
    else
    {
        write(ZOOKEEPER_PROTOCOL_VERSION);
    }
    write(last_zxid_seen.load(std::memory_order_relaxed));
    write(timeout);
    write(previous_session_id);
    write(password);
    write(read_only);
    flushWriteBuffer();
}

void ZooKeeper::receiveHandshake()
{
    int32_t handshake_length = 0;
    int32_t protocol_version_read = 0;
    int32_t timeout = 0;
    std::array<char, PASSWORD_LENGTH> passwd{};
    bool read_only = false;

    read(handshake_length);
    if (handshake_length != SERVER_HANDSHAKE_LENGTH && handshake_length != SERVER_HANDSHAKE_LENGTH_WITH_READONLY)
        throw Exception(Error::ZMARSHALLINGERROR, "Unexpected handshake length received: {}", handshake_length);

    read(protocol_version_read);

    /// Special way to tell a client that server is not ready to serve it.
    /// It's better for faster failover than just connection drop.
    /// Implemented in clickhouse-keeper.
    if (protocol_version_read == KEEPER_PROTOCOL_VERSION_CONNECTION_REJECT)
        throw Exception::fromMessage(Error::ZCONNECTIONLOSS,
                                     "Keeper server rejected the connection during the handshake. "
                                     "Possibly it's overloaded, doesn't see leader or stale");

    if (pass_opentelemetry_tracing_context)
    {
        if (protocol_version_read < ZOOKEEPER_PROTOCOL_VERSION_WITH_TRACING)
            throw Exception(Error::ZMARSHALLINGERROR, "Unexpected protocol version with opentelemetry tracing: {}", protocol_version_read);
    }
    else if (use_xid_64)
    {
        if (protocol_version_read < ZOOKEEPER_PROTOCOL_VERSION_WITH_XID_64)
            throw Exception(Error::ZMARSHALLINGERROR, "Unexpected protocol version with 64bit XID: {}", protocol_version_read);
    }
    else if (use_compression)
    {
        if (protocol_version_read != ZOOKEEPER_PROTOCOL_VERSION_WITH_COMPRESSION)
            throw Exception(Error::ZMARSHALLINGERROR, "Unexpected protocol version with compression: {}", protocol_version_read);
    }
    else if (protocol_version_read != ZOOKEEPER_PROTOCOL_VERSION)
        throw Exception(Error::ZMARSHALLINGERROR, "Unexpected protocol version: {}", protocol_version_read);

    read(timeout);
    if (timeout != args.session_timeout_ms)
    {
        LOG_INFO(
            log,
            "Server adjusted requested session timeout from {} ms to {} ms; the effective value "
            "is bounded by server-side settings (keeper_server.coordination_settings "
            "min_session_timeout_ms/session_timeout_ms for ClickHouse Keeper, or "
            "minSessionTimeout/maxSessionTimeout for Apache ZooKeeper)",
            args.session_timeout_ms,
            timeout);
        /// Use timeout from server.
        args.session_timeout_ms = timeout;
    }

    read(session_id);
    read(passwd);
    if (handshake_length == SERVER_HANDSHAKE_LENGTH_WITH_READONLY)
        read(read_only);
}


void ZooKeeper::sendAuth(const String & scheme, const String & data)
{
    ZooKeeperAuthRequest request;
    request.scheme = scheme;
    request.data = data;
    request.xid = AUTH_XID;
    request.write(getWriteBuffer(), use_xid_64, pass_opentelemetry_tracing_context);
    flushWriteBuffer();

    int32_t length = 0;
    XID read_xid = 0;
    int64_t zxid = 0;
    Error err = {};

    read(length);
    size_t count_before_event = in->count();
    if (use_xid_64)
    {
        read(read_xid);
    }
    else
    {
        int32_t xid_32{0};
        read(xid_32);
        read_xid = xid_32;
    }

    read(zxid);
    read(err);

    if (read_xid != AUTH_XID)
        throw Exception(Error::ZMARSHALLINGERROR, "Unexpected event received in reply to auth request: {}", read_xid);

    if (!use_compression)
    {
        int32_t actual_length = static_cast<int32_t>(in->count() - count_before_event);
        if (length != actual_length)
        throw Exception(Error::ZMARSHALLINGERROR, "Response length doesn't match. Expected: {}, actual: {}", length, actual_length);

    }

    if (err != Error::ZOK)
        throw Exception(Error::ZMARSHALLINGERROR, "Error received in reply to auth request. Code: {}. Message: {}",
                        static_cast<int32_t>(err), err);
}

String ZooKeeper::formatRequestSizeExceeded(size_t request_size, const ZooKeeperRequest & request) const
{
    return fmt::format(
        "Request size {} exceeds limit {} (client max_request_size = {}, server max_request_size = {}), request: {}",
        request_size, getMaxRequestSize(), args.max_request_size, keeper_max_request_size,
        request.toString(/*short_format=*/true));
}

void ZooKeeper::sendThread()
{
    [[maybe_unused]] MemoryTrackerUntrackedAllocationsBlockerInThread blocker;

    DB::setThreadName(ThreadName::ZOOKEEPER_SEND);

    scope_guard os_thread_nice_value_guard;
    if (send_receive_os_threads_nice_value != 0)
    {
        os_thread_nice_value_guard = OSThreadNiceValue::scoped(send_receive_os_threads_nice_value);
    }

    auto prev_heartbeat_time = clock::now();

    /// With `coalesce_sends`, the requests that are already queued are written one after another and the socket is
    /// flushed once for all of them. Only an empty batch waits for the queue, so nothing waits for more requests.
    static constexpr size_t max_requests_per_flush = 64;
    static constexpr size_t max_bytes_per_flush = 64 * 1024;
    /// Requests written to the buffers, but not yet flushed to the socket.
    size_t requests_since_flush = 0;

    const auto account_flushed_requests = [&]
    {
        if (requests_since_flush > 1)
            ProfileEvents::increment(ProfileEvents::ZooKeeperCoalescedRequests, requests_since_flush - 1);
        requests_since_flush = 0;
    };

    const auto flush_pending_requests = [&]
    {
        if (requests_since_flush == 0)
            return;
        flushWriteBuffer();
        account_flushed_requests();
    };

    try
    {
        while (!requests_queue.isFinishedAndEmpty())
        {
            auto prev_bytes_sent = out->count();

            auto now = clock::now();
            auto next_heartbeat_time = prev_heartbeat_time + std::chrono::milliseconds(args.session_timeout_ms / 3);

            if (requests_since_flush == 0)
                maybeInjectSendSleep();

            if (next_heartbeat_time > now)
            {
                RequestInfo info;
                bool popped = false;
                if (requests_since_flush > 0)
                {
                    /// Take only the requests that are queued already. When there are none, or the batch is full, send it.
                    if (requests_since_flush < max_requests_per_flush && out->offset() < max_bytes_per_flush)
                        popped = requests_queue.tryPop(info);

                    if (!popped)
                    {
                        flush_pending_requests();
                        continue;
                    }
                }
                else
                {
                    /// Wait for the next request in queue. No more than operation timeout. No more than until next heartbeat time.
                    UInt64 max_wait = std::min(
                        static_cast<UInt64>(std::chrono::duration_cast<std::chrono::milliseconds>(next_heartbeat_time - now).count()),
                        static_cast<UInt64>(args.operation_timeout_ms));

                    popped = requests_queue.tryPop(info, max_wait);
                }

                if (popped)
                {
                    /// After we popped element from the queue, we must register callbacks (even in the case when expired == true right now),
                    ///  because they must not be lost (callbacks must be called because the user will wait for them).

                    /// Until the request is registered in `operations` below, the local `info` is the
                    /// only owner of its callback. If anything in between throws (span finalize,
                    /// addRootPath, the map insert), `info` is destroyed while unwinding and the
                    /// callback never runs. Async callers that capture a std::promise (e.g.
                    /// asyncTryExistsNoThrow) would then get a broken promise, and ~promise() throwing
                    /// future_error from a destructor aborts the server. Satisfy the callback with an
                    /// error in that window instead. The completion itself allocates, so block
                    /// MEMORY_LIMIT_EXCEEDED inside the guard rather than prebuilding the response.
                    bool callback_registered = false;
                    /// If set, reject the request with this error instead of sending it.
                    std::optional<Error> reject_error;
                    const auto assert_request_window_exit = [&]
                    {
#if defined(DEBUG_OR_SANITIZER_BUILD)
                        const bool unwinding = std::uncaught_exceptions() > 0;
                        chassert(unwinding == !reject_error.has_value());
#endif
                    };
                    SCOPE_EXIT({
                        if (callback_registered || !info.callback)
                            return;
                        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
                        assert_request_window_exit();
                        try
                        {
                            ZooKeeperResponsePtr response = info.request->makeResponse();
                            response->error = reject_error.value_or(
                                info.request->probably_sent ? Error::ZCONNECTIONLOSS : Error::ZSESSIONEXPIRED);
                            response->xid = info.request->xid;
                            info.callback(*response);
                        }
                        catch (...)
                        {
                            if (reject_error.has_value())
                                tryLogCurrentException(log);
                            else
                                deferException(std::current_exception(), "Exception in ZooKeeper sendThread request-window callback");
                        }
                    });

                    fiu_do_on(FailPoints::zk_send_thread_request_window_throw,
                        { throw Exception::fromMessage(Error::ZBADARGUMENTS, "Injected fault in sendThread request window"); });

                    info.request->spans.maybeFinalize(
                        KeeperSpan::ClientRequestsQueue,
                        [&]
                        {
                            return std::vector<OpenTelemetry::SpanAttribute>{
                                {"zookeeper_client.requests_queue.size", requests_queue.size()},
                            };
                        });

                    if (info.watch)
                        info.request->has_watch = true;

                    if (info.request->add_root_path)
                        info.request->addRootPath(args.chroot);

                    /// Final exact-size check: reject only this request, session intact (no alloc/IO here, so any exception would be a bug).
                    size_t wire_size = sizeof(int32_t) + info.request->requestSize(use_xid_64);
                    if (pass_opentelemetry_tracing_context)
                    {
                        ++wire_size;
                        if (info.request->tracing_context)
                        {
                            DB::NullWriteBuffer counter;
                            info.request->tracing_context->serialize(counter);
                            wire_size += counter.count();
                        }
                    }
                    if (!checkRequestSize(wire_size))
                    {
                        LOG_WARNING(log, "Rejecting request: {}", formatRequestSizeExceeded(wire_size, *info.request));
                        reject_error = Error::ZBADARGUMENTS;
                        /// The SCOPE_EXIT guard above completes the callback with reject_error.
                        continue;
                    }

                    /// Insert into operations AFTER mutating the request (has_watch, addRootPath)
                    /// to avoid a data race: receiveThread reads from operations concurrently,
                    /// and the request object is shared via shared_ptr.
                    ///
                    /// Register in `operations` before bumping the in-flight metric: if the insert
                    /// throws (e.g. allocation failure), the metric was never added, so finalize()'s
                    /// subtraction of operations.size() stays balanced and the request is not counted
                    /// forever. Each add corresponds 1:1 with an entry that lives in `operations`.
                    if (info.request->xid != close_xid)
                    {
                        std::lock_guard lock(operations_mutex);
                        fiu_do_on(FailPoints::zk_send_thread_operations_insert_throw,
                            { throw Exception::fromMessage(Error::ZBADARGUMENTS, "Injected fault at sendThread operations insert"); });
                        if (operations.insert_or_assign(info.request->xid, info).second)
                            CurrentMetrics::add(CurrentMetrics::ZooKeeperRequest);
                    }

                    /// Ownership of the callback is now with `operations` (or the request is a close
                    /// with no callback): receiveEvent() or finalize() will satisfy it. Disarm the guard.
                    callback_registered = true;

                    /// keeper could apply it after we reconnect, so only close still goes out
                    if (isExpired() && info.request->xid != close_xid)
                        continue;

                    info.request->probably_sent = true;
                    info.request->write(getWriteBuffer(), use_xid_64, pass_opentelemetry_tracing_context);
                    if (coalesce_sends.load(std::memory_order_relaxed))
                    {
                        /// Keeper reads every whole buffered request, and in a compressed session it checks for whole
                        /// blocks, so each request ends its own block.
                        if (compressed_out)
                            compressed_out->next();
                        ++requests_since_flush;
                        if (info.request->xid == close_xid)
                            flush_pending_requests();
                    }
                    else
                        flushWriteBuffer();

                    logOperationIfNeeded(info.request);

                    /// We sent close request, exit
                    if (info.request->xid == close_xid)
                        break;
                }
            }
            else
            {
                /// Send heartbeat.
                prev_heartbeat_time = clock::now();

                ZooKeeperHeartbeatRequest request;
                request.xid = PING_XID;
                request.write(getWriteBuffer(), use_xid_64, pass_opentelemetry_tracing_context);
                flushWriteBuffer();
                account_flushed_requests();
            }

            ProfileEvents::increment(ProfileEvents::ZooKeeperBytesSent, out->count() - prev_bytes_sent);
        }

        /// The queue is finished: send the requests that are written, as they would be without `coalesce_sends`.
        flush_pending_requests();
    }
    catch (...)
    {
        deferException(std::current_exception(), "Exception in sendThread");
        finalize(true, false, "Exception in sendThread");
    }
}


void ZooKeeper::receiveThread()
{
    [[maybe_unused]] MemoryTrackerUntrackedAllocationsBlockerInThread blocker;

    DB::setThreadName(ThreadName::ZOOKEEPER_RECV);

    scope_guard os_thread_nice_value_guard;
    if (send_receive_os_threads_nice_value != 0)
    {
        os_thread_nice_value_guard = OSThreadNiceValue::scoped(send_receive_os_threads_nice_value);
    }

    try
    {
        const auto session_timeout_us = std::chrono::microseconds(
            static_cast<Int64>(args.session_timeout_ms) * 1000);
        /// Hard cap per request. Mirrors `waitForFutureWithProgress` in the sync
        /// wrappers and protects async callers (those using bare `future.get()`):
        /// without this, a single request lost by the server while heartbeats and
        /// other responses keep arriving would let async callers hang forever.
        const auto request_hard_cap_us = 3 * session_timeout_us;

        while (!requests_queue.isFinished())
        {
            maybeInjectRecvSleep();
            auto prev_bytes_received = in->count();

            auto now = clock::now();

            Int64 last_received_timestamp_us_snapshot = last_received_timestamp_us.load(std::memory_order_relaxed);
            auto last_received_time = clock::time_point(std::chrono::microseconds(last_received_timestamp_us_snapshot));
            auto idle_deadline = last_received_time + session_timeout_us;

            /// If any operation is in flight, also bound how long it can wait. When the
            /// hard cap fires, finalize the session — a request stuck for that long on
            /// an otherwise alive connection indicates a real session-level problem.
            auto stuck_deadline = clock::time_point::max();
            ZooKeeperRequestPtr stuck_request;
            {
                std::lock_guard lock(operations_mutex);
                if (!operations.empty())
                {
                    const auto & earliest = operations.begin()->second;
                    stuck_deadline = earliest.request->create_ts + request_hard_cap_us;
                    stuck_request = earliest.request;
                }
            }

            auto deadline = std::min(idle_deadline, stuck_deadline);

            if (now >= deadline)
            {
                if (now >= idle_deadline)
                    throw Exception(Error::ZOPERATIONTIMEOUT,
                        "Nothing is received in session timeout of {} ms; note this is the value negotiated "
                        "with the server, which may have adjusted the client-requested session_timeout_ms",
                        args.session_timeout_ms);

                chassert(now >= stuck_deadline && stuck_request);
                throw Exception(Error::ZOPERATIONTIMEOUT,
                    "Request {} for path {} stuck for over {} ms despite global progress — finalizing session",
                    stuck_request->getOpNum(),
                    stuck_request->getPath(),
                    3 * args.session_timeout_ms);
            }

            /// Safe: the `now >= deadline` guard above guarantees `deadline - now > 0`.
            auto wait_us = static_cast<UInt64>(
                std::chrono::duration_cast<std::chrono::microseconds>(deadline - now).count());

            /// In a compressed session the decompressed buffer can already hold the next response.
            if (getReadBuffer().poll(wait_us))
            {
                if (finalization_started.test())
                    break;

                receiveEvent();

                /// Any received data — operation response, heartbeat, or watch event —
                /// proves the server is alive. Update the progress timestamp.
                /// Unlike the old per-type updates inside receiveEvent(), this single
                /// update point covers all data types including watch events.
                last_received_timestamp_us.store(
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        clock::now().time_since_epoch()).count(),
                    std::memory_order_relaxed);
#if USE_SILK
                last_received_cycles.store(silk::Tsc::getCycles(), std::memory_order_relaxed);
#endif
            }

            ProfileEvents::increment(ProfileEvents::ZooKeeperBytesReceived,
                in->count() - prev_bytes_received);
        }
    }
    catch (...)
    {
        deferException(std::current_exception(), "Exception in receiveThread");
        finalize(false, true, "Exception in receiveThread");
    }
}


void ZooKeeper::receiveEvent()
{
    int32_t length = 0;
    XID xid = 0;
    int64_t zxid = 0;
    Error err = {};

    read(length);
    size_t count_before_event = in->count();
    if (use_xid_64)
    {
        read(xid);
    }
    else
    {
        int32_t xid_32{0};
        read(xid_32);
        xid = xid_32;
    }
    read(zxid);
    read(err);

    /// Watches have zxid = -1, some errors have zxid = 0.
    if (zxid > 0)
    {
        last_zxid_seen.store(zxid, std::memory_order_relaxed);
    }

    RequestInfo request_info;
    ZooKeeperResponsePtr response;
    UInt64 elapsed_microseconds = 0;

    maybeInjectRecvFault();

    if (xid == PING_XID)
    {
        if (err != Error::ZOK)
            throw Exception(Error::ZRUNTIMEINCONSISTENCY, "Received error in heartbeat response: {}", err);

        response = std::make_shared<ZooKeeperHeartbeatResponse>();
    }
    else if (xid == WATCH_XID)
    {
        ProfileEvents::increment(ProfileEvents::ZooKeeperWatchResponse);
        response = std::make_shared<ZooKeeperWatchResponse>();
        request_info.component = "Watch";

        request_info.callback = [this](const Response & response_)
        {
            const WatchResponse & watch_response = dynamic_cast<const WatchResponse &>(response_);

            auto event_type = watch_response.type;
            auto trigger_watches = [&watch_response](auto & watches_container)
            {
                auto it = watches_container.find(watch_response.path);
                if (it == watches_container.end())
                {
                    /// This is Ok.
                    /// Because watches are identified by path.
                    /// And there may exist many watches for single path.
                    /// And watch is added to the list of watches on client side
                    ///  slightly before than it is registered by the server.
                    /// And that's why new watch may be already fired by old event,
                    ///  but then the server will actually register new watch
                    ///  and will send event again later.
                    return;
                }

                /// NOTE We may process callbacks not under mutex.
                for (const auto & [event_or_callback, _] : it->second)
                {
                    if (event_or_callback)
                        triggerWatchCallback(event_or_callback, watch_response);
                }

                CurrentMetrics::sub(CurrentMetrics::ZooKeeperWatch, it->second.size());
                watches_container.erase(it);
            };

            std::lock_guard lock(watches_mutex);

            switch (event_type)
            {
                case Coordination::Event::CREATED:
                case Coordination::Event::CHANGED:
                    trigger_watches(watches);
                    break;
                case Coordination::Event::DELETED:
                case Coordination::Event::SESSION:
                    /// client will handle disconnection but lets trigger callbacks as soon as possible
                    trigger_watches(watches);
                    trigger_watches(list_watches);
                    break;
                case Coordination::Event::CHILD:
                    trigger_watches(list_watches);
                    break;
                default:
                    throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Unexpected watch event type {}", event_type);
            }
        };
    }
    else
    {
        {
            std::lock_guard lock(operations_mutex);

            auto it = operations.find(xid);
            if (it == operations.end())
                throw Exception(Error::ZRUNTIMEINCONSISTENCY, "Received response for unknown xid {}", xid);

            /// After this point, we must invoke callback, that we've grabbed from 'operations'.
            /// Invariant: all callbacks are invoked either in case of success or in case of error.
            /// (all callbacks in 'operations' are guaranteed to be invoked)

            request_info = std::move(it->second);
            operations.erase(it);
            CurrentMetrics::sub(CurrentMetrics::ZooKeeperRequest);
        }

        auto receive_ts = clock::now();

        chassert(request_info.request->create_ts != std::chrono::steady_clock::time_point{});
        elapsed_microseconds = std::chrono::duration_cast<std::chrono::microseconds>(receive_ts - request_info.request->create_ts).count();
        ProfileEvents::increment(ProfileEvents::ZooKeeperWaitMicroseconds, elapsed_microseconds);
    }

    try
    {
        if (!response)
            response = request_info.request->makeResponse();

        response->xid = xid;
        response->zxid = zxid;

        if (err != Error::ZOK)
        {
            response->error = err;
        }
        else
        {
            response->readImpl(getReadBuffer());

            if (!request_info.request || request_info.request->add_root_path)
                response->removeRootPath(args.chroot);
        }

        /// Just helper for watch callbacks update. The main logic is below.
        const auto update_watch_callbacks = [this](
                                                const Coordination::ZooKeeperRequestPtr & req,
                                                const Coordination::ResponsePtr & resp,
                                                const Coordination::WatchCallbackPtrOrEventPtr & watch)
        {
            bool add_watch = false;
            auto op_num = req->getOpNum();
            /// 3 indicates the ZooKeeperExistsRequest.
            // For exists, we set the watch on both node exist and nonexist case.
            // For other case like getData, we only set the watch when node exists.
            if (op_num == OpNum::Exists)
                add_watch = (resp->error == Error::ZOK || resp->error == Error::ZNONODE);
            else
                add_watch = resp->error == Error::ZOK;

            if (!add_watch || !watch)
                return;

            bool is_list_request = false;

            switch (op_num)
            {
                case OpNum::SimpleList:
                case OpNum::List:
                case OpNum::FilteredList:
                case OpNum::FilteredListWithStatsAndData:
                case OpNum::ListWithOptions:
                    is_list_request = true;
                    break;
                default:
                    break;
            }

            /// The key of watches should exclude the args.chroot
            String req_path = req->getPath();
            removeRootPath(req_path, args.chroot);

            std::lock_guard lock(watches_mutex);
            auto & callbacks = is_list_request ? list_watches[req_path] : watches[req_path];

            if (!callbacks.emplace(watch, WatchCreateInfo{std::chrono::system_clock::now(), req->xid, op_num}).second)
                return;

            /// Warn only for debug or sanitizers builds (i.e. CI), since it is OK to have 100 replicas,
            /// but if we will log only if the number of watches > 1000..10000, then, CI will not capture anything.
            ///
            /// And we do have tests that create > 100 replicas, so we cannot assert for 100 watches here
            /// (since all replicas shares some paths in ZooKeeper)
#if defined(DEBUG_OR_SANITIZER_BUILD)
            static constexpr size_t WATCHES_CALLBACK_SANITY_LIMIT = 10000;
            chassert(callbacks.size() <= WATCHES_CALLBACK_SANITY_LIMIT);
            if (callbacks.size() > 100)
                LOG_WARNING(
                    log,
                    "Too many {} for path {}: {} (This is likely an error)",
                    is_list_request ? "list_watches" : "watches",
                    req_path,
                    callbacks.size());
#endif
            /// It is unlikely that 10K watches is OK, let's warn even in release builds.
            if (callbacks.size() > 10000)
                LOG_WARNING(
                    log,
                    "Too many {} for path {}: {} (This is likely an error)",
                    is_list_request ? "list_watches" : "watches",
                    req_path,
                    callbacks.size());

            CurrentMetrics::add(CurrentMetrics::ZooKeeperWatch);
        };

        /// Instead of setting the watch in sendEvent, set it in receiveEvent because need to check the response.
        /// The watch shouldn't be set if the node does not exist and it will never exist like sequential ephemeral nodes.
        /// By using getData() instead of exists(), a watch won't be set if the node doesn't exist.
        if (request_info.request && request_info.request->getOpNum() == OpNum::MultiRead)
        {
            const auto * multi_read_request = dynamic_cast<const Coordination::ZooKeeperMultiRequest *>(request_info.request.get());
            const auto * multi_read_response = dynamic_cast<const Coordination::ZooKeeperMultiReadResponse *>(response.get());
            chassert(multi_read_request != nullptr);
            chassert(multi_read_response != nullptr);

            for (const auto [subrequest, subresponse] : std::views::zip(multi_read_request->requests, multi_read_response->responses))
            {
                if (subrequest->watch_callback)
                {
                    chassert(isFeatureEnabled(KeeperFeatureFlag::MULTI_WATCHES));
                    update_watch_callbacks(subrequest, subresponse, subrequest->watch_callback);
                }
            }
        }
        else if (request_info.watch)
        {
            update_watch_callbacks(request_info.request, response, request_info.watch);
        }

        if (!use_compression)
        {
            int32_t actual_length = static_cast<int32_t>(in->count() - count_before_event);

            if (length != actual_length)
                throw Exception(Error::ZMARSHALLINGERROR, "Response length doesn't match. Expected: {}, actual: {}",
                                length, actual_length);
        }

        logOperationIfNeeded(request_info.request, response, /* finalize= */ false, elapsed_microseconds);
        observeOperation(request_info.request.get(), response.get(), elapsed_microseconds, request_info.component);
    }
    catch (...)
    {
        deferException(std::current_exception(), "Exception while processing ZooKeeper response");

        /// Unrecoverable. Don't leave incorrect state in memory.
        if (!response)
        {
            logDeferredExceptions();
            std::terminate();
        }

        /// In case we cannot read the response, we should indicate it as the error of that type
        ///  when the user cannot assume whether the request was processed or not.
        response->error = Error::ZCONNECTIONLOSS;

        try
        {
            if (request_info.callback)
                request_info.callback(*response);

            logOperationIfNeeded(request_info.request, response, /* finalize= */ false, elapsed_microseconds);
            observeOperation(request_info.request.get(), response.get(), elapsed_microseconds, request_info.component);
        }
        catch (...)
        {
            /// Throw initial exception, not exception from callback.
            deferException(std::current_exception(), "Exception in ZooKeeper response callback");
        }

        throw;
    }

    /// Exception in callback will propagate to receiveThread and will lead to session expiration. This is Ok.

    if (request_info.callback)
        request_info.callback(*response);

    /// Finalize current session if we receive a hardware error from ZooKeeper
    if (err != Error::ZOK && isHardwareError(err))
        finalize(/*error_send*/ false, /*error_receive*/ true, fmt::format("Hardware error: {}", err));
}


void ZooKeeper::deferException(std::exception_ptr exception, std::string_view context) noexcept
{
    LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);

    try
    {
        std::lock_guard lock(deferred_exceptions_mutex);
        deferred_exceptions.emplace_back(std::move(exception), context);
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
        /// Ok: failure to defer an exception must not prevent session cleanup.
    }
}


void ZooKeeper::logDeferredExceptions() noexcept
{
    std::vector<std::pair<std::exception_ptr, std::string_view>> exceptions;
    try
    {
        std::lock_guard lock(deferred_exceptions_mutex);
        exceptions.swap(deferred_exceptions);
    }
    catch (...) // NOLINT(bugprone-empty-catch)
    {
        /// Ok: failure to retrieve deferred exceptions must not prevent session cleanup.
        return;
    }

    for (auto & [exception, context] : exceptions)
    {
        try
        {
            LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
            tryLogException(std::move(exception), log, std::string(context));
        }
        catch (...) // NOLINT(bugprone-empty-catch)
        {
            /// Ok: failure to log an exception must not prevent session cleanup.
        }
    }
}


silk::FiberEvent & ZooKeeper::getExpiredEvent()
{
#if USE_SILK
    return expired_event;
#else
    throw DB::Exception(DB::ErrorCodes::NOT_IMPLEMENTED, "Waiting for the session to expire requires the silk runtime");
#endif
}

void ZooKeeper::finalize(bool error_send, bool error_receive, const String & reason)
{
    /// If some thread (send/receive) already finalizing session don't try to do it
    bool already_started = finalization_started.test_and_set();

    if (already_started)
    {
        LOG_INFO(log, "Session {} already finalized. Current reason: '{}'", session_id, reason);
        return;
    }

    LOG_INFO(
        log,
        "Finalizing session {}. finalization_started: {}, queue_finished: {}, reason: '{}'",
        session_id,
        already_started,
        requests_queue.isFinished(),
        reason);

    auto expire_session_if_not_expired = [&]
    {
        /// No new requests will appear in queue after finish()
        bool was_already_finished = requests_queue.finish();
        if (!was_already_finished)
        {
            active_session_metric_increment.destroy();
            /// Notify all subscribers (ReplicatedMergeTree tables) about expired session
            if (notify_session_expiry)
                EventNotifier::instance().notify(Error::ZSESSIONEXPIRED);
#if USE_SILK
            expired_event.set();
#endif
        }
    };

    try
    {
        if (!error_send)
        {
            /// Send close event. This also signals sending thread to stop.
            try
            {
                close();
            }
            catch (...)
            {
                /// This happens for example, when "Cannot push request to queue within operation timeout".
                deferException(std::current_exception(), "Exception while closing ZooKeeper session");
            }
        }

        /// notify before the join, the send thread can hang in a socket write for minutes, see #96601
        expire_session_if_not_expired();

        if (!error_send)
        {
            /// Send thread will exit because:
            /// 1. requests_queue is now finished and gets drained (checked in sendThread's while loop), or
            /// 2. The close request was sent and close_xid breaks the loop, or
            /// 3. The socket write fails with an error
            send_thread.join();
        }

        cancelWriteBuffer();

        try
        {
            /// This will also wakeup the receiving thread.
            socket.shutdown();
        }
        catch (const Poco::Net::NetException & e)
        {
            /// On macOS, shutdown() on an already-disconnected socket returns ENOTCONN; this is benign here.
            if (e.code() == POCO_ENOTCONN)
                LOG_TRACE(log, "Socket already disconnected on shutdown: {}", e.message());
            else
                deferException(std::current_exception(), "Exception while shutting down ZooKeeper socket");
        }
        catch (...)
        {
            /// We must continue to execute all callbacks, because the user is waiting for them.
            deferException(std::current_exception(), "Exception while shutting down ZooKeeper socket");
        }

        if (!error_receive)
            receive_thread.join();

        /// a watch gets registered on the response, so nobody else fires it for an unanswered request
        auto expire_watches_of_request = [this](const RequestInfo & request_info)
        {
            auto expire_watch = [this](const WatchCallbackPtrOrEventPtr & watch)
            {
                if (!watch)
                    return;

                WatchResponse response;
                response.type = SESSION;
                response.state = EXPIRED_SESSION;
                response.error = Error::ZSESSIONEXPIRED;
                try
                {
                    triggerWatchCallback(watch, response);
                }
                catch (...)
                {
                    deferException(std::current_exception(), "Exception in unanswered ZooKeeper watch callback during session finalization");
                }
            };

            expire_watch(request_info.watch);
            if (const auto * multi_request = dynamic_cast<const ZooKeeperMultiRequest *>(request_info.request.get()))
                for (const auto & subrequest : multi_request->requests)
                    expire_watch(subrequest->watch_callback);
        };

        {
            std::lock_guard lock(operations_mutex);

            for (auto & op : operations)
            {
                RequestInfo & request_info = op.second;
                try
                {
                    ZooKeeperResponsePtr response;
                    {
                        /// A memory-limit exception here would otherwise skip all remaining callbacks.
                        LockMemoryExceptionInThread lock_memory_exception(VariableContext::Global);
                        response = request_info.request->makeResponse();
                    }

                    response->error = request_info.request->probably_sent
                        ? Error::ZCONNECTIONLOSS
                        : Error::ZSESSIONEXPIRED;
                    response->xid = request_info.request->xid;

                    chassert(request_info.request->create_ts != std::chrono::steady_clock::time_point{});
                    UInt64 elapsed_microseconds = std::chrono::duration_cast<std::chrono::microseconds>(clock::now() - request_info.request->create_ts).count();

                    if (request_info.callback)
                    {
                        try
                        {
                            request_info.callback(*response);
                            logOperationIfNeeded(request_info.request, response, /* finalize = */ true, elapsed_microseconds);
                            observeOperation(request_info.request.get(), response.get(), elapsed_microseconds, request_info.component);
                        }
                        catch (...)
                        {
                            /// We must continue to all other callbacks, because the user is waiting for them.
                            deferException(std::current_exception(), "Exception in ZooKeeper operation callback during session finalization");
                        }
                    }
                }
                catch (...)
                {
                    /// We must continue to all other callbacks, because the user is waiting for them.
                    deferException(std::current_exception(), "Exception while preparing ZooKeeper operation callback during session finalization");
                }

                expire_watches_of_request(request_info);
            }

            CurrentMetrics::sub(CurrentMetrics::ZooKeeperRequest, operations.size());
            operations.clear();
        }

        {
            std::lock_guard lock(watches_mutex);

            auto trigger_watches = [this](auto & watches_container)
            {
                WatchResponse response;
                response.type = SESSION;
                response.state = EXPIRED_SESSION;
                response.error = Error::ZSESSIONEXPIRED;

                Int64 watch_callback_count = 0;
                for (auto & path_watches : watches_container)
                {
                    for (const auto & [event_or_callback, _] : path_watches.second)
                    {
                        watch_callback_count += 1;
                        // TODO: there is impossible to have watch which will be "nullptr"
                        if (event_or_callback)
                        {
                            try
                            {
                                triggerWatchCallback(event_or_callback, response);
                            }
                            catch (...)
                            {
                                /// We must continue to all other callbacks, because the user is waiting for them.
                                deferException(std::current_exception(), "Exception in ZooKeeper watch callback during session finalization");
                            }
                        }
                    }
                }

                return watch_callback_count;
            };

            auto watch_callback_count = trigger_watches(watches);
            watch_callback_count += trigger_watches(list_watches);

            CurrentMetrics::sub(CurrentMetrics::ZooKeeperWatch, watch_callback_count);
            watches.clear();
            list_watches.clear();
        }

        /// Drain queue
        RequestInfo info;
        while (requests_queue.tryPop(info))
        {
            if (info.callback)
            {
                ZooKeeperResponsePtr response = info.request->makeResponse();
                if (response)
                {
                    response->error = Error::ZSESSIONEXPIRED;
                    response->xid = info.request->xid;
                    try
                    {
                        info.callback(*response);
                        chassert(info.request->create_ts != std::chrono::steady_clock::time_point{});
                        UInt64 elapsed_microseconds = std::chrono::duration_cast<std::chrono::microseconds>(clock::now() - info.request->create_ts).count();
                        logOperationIfNeeded(info.request, response, true, elapsed_microseconds);
                        observeOperation(info.request.get(), response.get(), elapsed_microseconds, info.component);
                    }
                    catch (...)
                    {
                        deferException(std::current_exception(), "Exception in queued ZooKeeper operation callback during session finalization");
                    }
                }
            }
            expire_watches_of_request(info);
        }
    }
    catch (...)
    {
        deferException(std::current_exception(), "Exception during ZooKeeper session finalization");
    }

    logDeferredExceptions();
}


void ZooKeeper::pushRequest(RequestInfo && info)
{
    /// the queue itself stays open until close gets a place in it
    if (isExpired())
        throw Exception::fromMessage(Error::ZSESSIONEXPIRED, "Session expired");

    /// Lower-bound pre-check (chroot/tracing added later, exact check in `sendThread`); outside the try below so an oversize fails alone, not the session.
    if (const size_t request_size = info.request->requestSize(use_xid_64); !checkRequestSize(request_size))
    {
        String message = formatRequestSizeExceeded(request_size, *info.request);
        LOG_WARNING(log, "Rejecting request: {}", message);
        throw Exception::fromMessage(Error::ZBADARGUMENTS, message);
    }

    try
    {
        info.request->create_ts = clock::now();

        /// Capture component name from thread-local storage if not already set
        if (info.component.empty())
        {
            auto current_component = Coordination::getCurrentComponent();
            if (current_component.empty())
            {
                if (enforce_component_tracking)
                    throw DB::Exception(DB::ErrorCodes::LOGICAL_ERROR, "Current component is empty, please set it for your scope using Coordination::setCurrentComponent");
            }
            else
            {
                info.component = current_component;
            }
        }

        auto maybe_zk_log = getZooKeeperLog();
        if (maybe_zk_log)
        {
            info.request->thread_id = getThreadId();
            info.request->query_id = String(CurrentThread::getQueryId());
        }

        if (!info.request->xid)
        {
            info.request->xid = next_xid.fetch_add(1);
            if (!use_xid_64)
                info.request->xid = static_cast<int32_t>(info.request->xid);

            if (info.request->xid == close_xid)
                throw Exception::fromMessage(Error::ZSESSIONEXPIRED, "xid equal to close_xid");
            if (info.request->xid < 0)
                throw Exception::fromMessage(Error::ZSESSIONEXPIRED, "XID overflow");

            if (auto * multi_request = dynamic_cast<ZooKeeperMultiRequest *>(info.request.get()))
            {
                for (auto & request : multi_request->requests)
                    dynamic_cast<ZooKeeperRequest &>(*request).xid = multi_request->xid;
            }
        }

        maybeInjectSendFault();

        if (
            const auto & current_trace_context = OpenTelemetry::CurrentContext();
            current_trace_context.isTraceEnabled() && current_trace_context.trace_flags & DB::OpenTelemetry::TRACE_FLAG_KEEPER_SPANS
        )
        {
            info.request->tracing_context = std::make_shared<OpenTelemetry::TracingContext>(current_trace_context);
        }

        info.request->spans.maybeInitialize(KeeperSpan::ClientRequestsQueue, info.request->tracing_context.get());

        /// A failed push kills the session (the `catch` below calls `finalize`), so be patient here.
        const UInt64 push_timeout_ms = 3 * static_cast<UInt64>(args.session_timeout_ms);

        if (!requests_queue.tryPush(std::move(info), push_timeout_ms))
        {
            if (requests_queue.isFinished())
                throw Exception::fromMessage(Error::ZSESSIONEXPIRED, "Session expired");

            throw Exception(Error::ZOPERATIONTIMEOUT,
                "Cannot push request to queue within {} ms",
                push_timeout_ms);
        }
    }
    catch (...)
    {
        finalize(false, false, getCurrentExceptionMessage(false, false, false));
        throw;
    }

    ProfileEvents::increment(ProfileEvents::ZooKeeperTransactions);
}

bool ZooKeeper::isFeatureEnabled(KeeperFeatureFlag feature_flag) const
{
    return keeper_feature_flags.isEnabled(feature_flag);
}

std::optional<String> ZooKeeper::tryGetSystemZnode(std::string_view path, const std::string & description)
{
    auto promise = std::make_shared<std::promise<Coordination::GetResponse>>();
    auto future = promise->get_future();

    ZooKeeperGetRequest request;
    request.path = path;
    request.add_root_path = false;

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperGetRequest>(std::move(request));
    request_info.callback = [promise](const Response & response) { promise->set_value(dynamic_cast<const GetResponse &>(response)); };

    pushRequest(std::move(request_info));
    ProfileEvents::increment(ProfileEvents::ZooKeeperGet);

    if (future.wait_for(std::chrono::milliseconds(args.operation_timeout_ms)) != std::future_status::ready)
        throw Exception(Error::ZOPERATIONTIMEOUT, "Failed to get {}: timeout", description);

    auto response = future.get();

    if (response.error == Coordination::Error::ZNONODE)
    {
        LOG_TRACE(log, "Failed to get {}", description);
        return std::nullopt;
    }
    if (response.error != Coordination::Error::ZOK)
    {
        throw Exception(response.error, "Failed to get {}", description);
    }

    return std::move(response.data);
}

void ZooKeeper::initFeatureFlags()
{
    if (auto feature_flags = tryGetSystemZnode(keeper_api_feature_flags_path, "feature flags"); feature_flags.has_value())
    {
        keeper_feature_flags.setFeatureFlags(std::move(*feature_flags));
        return;
    }

    auto keeper_api_version_string = tryGetSystemZnode(keeper_api_version_path, "API version");

    DB::KeeperApiVersion keeper_api_version{DB::KeeperApiVersion::ZOOKEEPER_COMPATIBLE};

    if (!keeper_api_version_string.has_value())
    {
        LOG_TRACE(log, "API version not found, assuming {}", keeper_api_version);
        return;
    }

    DB::ReadBufferFromOwnString buf(*keeper_api_version_string);
    uint8_t keeper_version{0};
    DB::readIntText(keeper_version, buf);
    keeper_api_version = static_cast<DB::KeeperApiVersion>(keeper_version);
    LOG_TRACE(log, "Detected server's API version: {}", keeper_api_version);
    keeper_feature_flags.fromApiVersion(keeper_api_version);
}

void ZooKeeper::enablePipelinedRequests()
{
    auto promise = std::make_shared<std::promise<Error>>();
    auto future = promise->get_future();

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperEnablePipelinedRequestsRequest>();
    request_info.callback = [promise](const Response & response) { promise->set_value(response.error); };

    pushRequest(std::move(request_info));

    if (future.wait_for(std::chrono::milliseconds(args.operation_timeout_ms)) != std::future_status::ready)
        throw Exception(Error::ZOPERATIONTIMEOUT, "Failed to enable pipelined requests: timeout");

    const auto error = future.get();
    if (error != Error::ZOK)
        throw Exception(error, "Failed to enable pipelined requests");

    coalesce_sends.store(true, std::memory_order_relaxed);
    LOG_DEBUG(log, "Enabled pipelined requests");
}

void ZooKeeper::initMaxRequestSize()
{
    /// If server doesn't explicitly advertise it, we ignore the path
    if (!isFeatureEnabled(KeeperFeatureFlag::MAX_REQUEST_SIZE))
        return;

    /// Best-effort: an absent node keeps the default; a genuine read failure propagates and the connect path reconnects.
    auto value = tryGetSystemZnode(keeper_max_request_size_path, "max request size");
    if (!value.has_value())
        return;

    UInt64 parsed = 0;
    /// On third-party ZooKeeper this node is ordinary user data; never fail the session over it.
    if (!DB::tryParse(parsed, *value))
    {
        LOG_WARNING(log, "Cannot parse server-advertised max_request_size '{}', ignoring it", value->substr(0, 64));
        return;
    }
    if (parsed != 0 && (parsed < MIN_SANE_ADVERTISED_REQUEST_SIZE_LIMIT || parsed > MAX_REQUEST_SIZE_HARD_LIMIT))
    {
        LOG_WARNING(log, "Server-advertised max_request_size {} is out of sane bounds, ignoring it", parsed);
        return;
    }
    keeper_max_request_size = parsed;
    LOG_TRACE(log, "Server advertised max_request_size = {}", keeper_max_request_size);
}

String ZooKeeper::tryGetAvailabilityZone()
{
    auto res = tryGetSystemZnode(keeper_availability_zone_path, "availability zone");
    if (res)
    {
        LOG_TRACE(log, "Availability zone for ZooKeeper at {}: {}", getConnectedHostPort(), *res);
        return *res;
    }
    return "";
}

std::optional<String> ZooKeeper::tryGetClusterConfig(std::string_view path)
{
    return tryGetSystemZnode(path, "cluster configuration");
}

void ZooKeeper::enableSessionExpiryNotification()
{
    notify_session_expiry = true;
    /// The session may have expired while it was quiet.
    if (requests_queue.isFinished())
        EventNotifier::instance().notify(Error::ZSESSIONEXPIRED);
}


void ZooKeeper::executeGenericRequest(
    const ZooKeeperRequestPtr & request,
    ResponseCallback callback,
    WatchCallbackPtrOrEventPtr watch)
{
    RequestInfo request_info;
    request_info.request = request;
    request_info.callback = callback;
    request_info.watch = std::move(watch);

    pushRequest(std::move(request_info));
}

void ZooKeeper::create(
    const String & path,
    const String & data,
    bool is_ephemeral,
    bool is_sequential,
    const ACLs & acls,
    CreateCallback callback)
{
    ZooKeeperCreateRequest request;
    request.path = path;
    request.data = data;
    request.is_ephemeral = is_ephemeral;
    request.is_sequential = is_sequential;

    ACLs final_acls = acls.empty() ? default_acls : acls;

    if (!path_acls.empty())
    {
        // Append path-specific ACLs if configured for this path
        if (auto path_acls_it = path_acls.find(path); path_acls_it != path_acls.end())
            final_acls.push_back(path_acls_it->second.acl);

        if (auto path_acls_it = path_acls.find(parentNodePath(path)); path_acls_it != path_acls.end() && path_acls_it->second.apply_to_children)
            final_acls.push_back(path_acls_it->second.acl);
    }

    request.acls = std::move(final_acls);

    instrumentResponseTimeMetric(callback, HistogramMetrics::KeeperResponseTimeWrite);

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperCreateRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const CreateResponse &>(response)); };
    pushRequest(std::move(request_info));
    ProfileEvents::increment(ProfileEvents::ZooKeeperCreate);
}

void ZooKeeper::remove(
    const String & path,
    int32_t version,
    RemoveCallback callback)
{
    ZooKeeperRemoveRequest request;
    request.path = path;
    request.version = version;

    instrumentResponseTimeMetric(callback, HistogramMetrics::KeeperResponseTimeWrite);

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperRemoveRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const RemoveResponse &>(response)); };
    pushRequest(std::move(request_info));
    ProfileEvents::increment(ProfileEvents::ZooKeeperRemove);
}

void ZooKeeper::removeRecursive(
    const String &path,
    uint32_t remove_nodes_limit,
    RemoveRecursiveCallback callback)
{
    if (!isFeatureEnabled(KeeperFeatureFlag::REMOVE_RECURSIVE))
        throw Exception::fromMessage(Error::ZBADARGUMENTS, "RemoveRecursive request type cannot be used because it's not supported by the server");

    ZooKeeperRemoveRecursiveRequest request;
    request.path = path;
    request.remove_nodes_limit = remove_nodes_limit;

    instrumentResponseTimeMetric(callback, HistogramMetrics::KeeperResponseTimeWrite);

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperRemoveRecursiveRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const RemoveRecursiveResponse &>(response)); };
    pushRequest(std::move(request_info));
    ProfileEvents::increment(ProfileEvents::ZooKeeperRemove);
}

void ZooKeeper::listRecursive(
    const String & path,
    uint32_t get_children_recursive_nodes_limit,
    ListRecursiveCallback callback)
{
    if (!isFeatureEnabled(KeeperFeatureFlag::GET_CHILDREN_RECURSIVE))
        throw Exception::fromMessage(Error::ZBADARGUMENTS, "ListRecursive request type cannot be used because it's not supported by the server");

    ZooKeeperListRecursiveRequest request;
    request.path = path;
    request.children_nodes_limit = get_children_recursive_nodes_limit;

    instrumentResponseTimeMetric(callback, HistogramMetrics::KeeperResponseTimeReadonly);

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperListRecursiveRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const ListRecursiveResponse &>(response)); };
    pushRequest(std::move(request_info));
    ProfileEvents::increment(ProfileEvents::ZooKeeperListRecursive);
}

void ZooKeeper::listWithOptions(
    const String & path,
    const ListOptions & options,
    ListWithOptionsCallback callback,
    WatchCallbackPtrOrEventPtr watch)
{
    options.validate();
    if (options.recursive && watch)
        throw Exception::fromMessage(Error::ZBADARGUMENTS, "ListWithOptions does not support recursive watches");
    if (!isFeatureEnabled(KeeperFeatureFlag::LIST_WITH_OPTIONS))
        throw Exception::fromMessage(Error::ZBADARGUMENTS, "ListWithOptions request type cannot be used because it is not supported by the server");

    auto request = std::make_shared<ZooKeeperListWithOptionsRequest>();
    request->path = path;
    request->options_version = requiredListOptionsVersion(options);
    request->options = options;
    request->has_watch = static_cast<bool>(watch);

    instrumentResponseTimeMetric(callback, HistogramMetrics::KeeperResponseTimeReadonly);
    RequestInfo request_info;
    request_info.request = std::move(request);
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const ListWithOptionsResponse &>(response)); };
    request_info.watch = std::move(watch);
    pushRequest(std::move(request_info));
    ProfileEvents::increment(ProfileEvents::ZooKeeperListWithOptions);
}

void ZooKeeper::exists(
    const String & path,
    ExistsCallback callback,
    WatchCallbackPtrOrEventPtr watch)
{
    ZooKeeperExistsRequest request;
    request.path = path;

    instrumentResponseTimeMetric(callback, HistogramMetrics::KeeperResponseTimeReadonly);

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperExistsRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const ExistsResponse &>(response)); };
    request_info.watch = watch;
    pushRequest(std::move(request_info));
    ProfileEvents::increment(ProfileEvents::ZooKeeperExists);
}


void ZooKeeper::get(
    const String & path,
    GetCallback callback,
    WatchCallbackPtrOrEventPtr watch)
{
    ZooKeeperGetRequest request;
    request.path = path;

    instrumentResponseTimeMetric(callback, HistogramMetrics::KeeperResponseTimeReadonly);

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperGetRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const GetResponse &>(response)); };
    request_info.watch = watch;
    pushRequest(std::move(request_info));
    ProfileEvents::increment(ProfileEvents::ZooKeeperGet);
}


void ZooKeeper::set(
    const String & path,
    const String & data,
    int32_t version,
    SetCallback callback)
{
    ZooKeeperSetRequest request;
    request.path = path;
    request.data = data;
    request.version = version;

    instrumentResponseTimeMetric(callback, HistogramMetrics::KeeperResponseTimeWrite);

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperSetRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const SetResponse &>(response)); };
    pushRequest(std::move(request_info));
    ProfileEvents::increment(ProfileEvents::ZooKeeperSet);
}


void ZooKeeper::list(
    const String & path,
    ListRequestType list_request_type,
    ListCallback callback,
    WatchCallbackPtrOrEventPtr watch,
    bool with_stat,
    bool with_data)
{
    if (with_stat || with_data)
        if (!isFeatureEnabled(KeeperFeatureFlag::LIST_WITH_STAT_AND_DATA) || !isFeatureEnabled(KeeperFeatureFlag::FILTERED_LIST))
            throw Exception::fromMessage(Error::ZBADARGUMENTS, "List with stat/data cannot be used because it's not supported by the server");

    if (list_request_type != ListRequestType::ALL)
        if (!isFeatureEnabled(KeeperFeatureFlag::FILTERED_LIST))
            throw Exception::fromMessage(Error::ZBADARGUMENTS, "Filtered list request type cannot be used because it's not supported by the server");

    auto request = std::make_shared<ZooKeeperListRequest>();
    request->path = path;

    if (list_request_type != ListRequestType::ALL)
        request->list_request_type = list_request_type;

    if (with_stat || with_data)
    {
        request->list_request_type = list_request_type;
        request->with_stat = with_stat;
        request->with_data = with_data;
    }

    instrumentResponseTimeMetric(callback, HistogramMetrics::KeeperResponseTimeReadonly);

    RequestInfo request_info;
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const ListResponse &>(response)); };
    if (watch)
        request_info.watch = std::move(watch);
    request_info.request = std::move(request);
    pushRequest(std::move(request_info));
    ProfileEvents::increment(ProfileEvents::ZooKeeperList);
}


void ZooKeeper::check(
    const String & path,
    int32_t version,
    CheckCallback callback)
{
    ZooKeeperCheckRequest request;
    request.path = path;
    request.version = version;

    instrumentResponseTimeMetric(callback, HistogramMetrics::KeeperResponseTimeReadonly);

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperCheckRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const CheckResponse &>(response)); };
    pushRequest(std::move(request_info));
    ProfileEvents::increment(ProfileEvents::ZooKeeperCheck);
}

void ZooKeeper::sync(
     const String & path,
     SyncCallback callback)
{
    ZooKeeperSyncRequest request;
    request.path = path;

    instrumentResponseTimeMetric(callback, HistogramMetrics::KeeperResponseTimeWrite);

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperSyncRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const SyncResponse &>(response)); };
    pushRequest(std::move(request_info));
    ProfileEvents::increment(ProfileEvents::ZooKeeperSync);
}

void ZooKeeper::reconfig(
    std::string_view joining,
    std::string_view leaving,
    std::string_view new_members,
    int32_t version,
    ReconfigCallback callback)
{
    ZooKeeperReconfigRequest request;
    request.joining = joining;
    request.leaving = leaving;
    request.new_members = new_members;
    request.version = version;

    instrumentResponseTimeMetric(callback, HistogramMetrics::KeeperResponseTimeWrite);

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperReconfigRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const ReconfigResponse &>(response)); };
    pushRequest(std::move(request_info));
    ProfileEvents::increment(ProfileEvents::ZooKeeperReconfig);
}

void ZooKeeper::multi(
    const Requests & requests,
    MultiCallback callback)
{
    multi(std::span(requests), std::move(callback));
}

void ZooKeeper::getACL(const String & path, GetACLCallback callback)
{
    ZooKeeperGetACLRequest request;
    request.path = path;

    instrumentResponseTimeMetric(callback, HistogramMetrics::KeeperResponseTimeReadonly);

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperGetACLRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const GetACLResponse &>(response)); };
    pushRequest(std::move(request_info));
    ProfileEvents::increment(ProfileEvents::ZooKeeperGetACL);
}

void ZooKeeper::multi(
    std::span<const RequestPtr> requests,
    MultiCallback callback)
{
    // If path_acls is not empty, iterate through requests and apply path-specific ACLs to create requests
    if (!path_acls.empty())
    {
        for (const auto & generic_request : requests)
        {
            if (auto * create_request = dynamic_cast<CreateRequest *>(generic_request.get()))
            {
                const auto add_acl = [&](const auto & acl)
                {
                    // If ACLs are empty, use default_acls first
                    if (create_request->acls.empty())
                        create_request->acls = default_acls;

                    // Append the path-specific ACL
                    create_request->acls.push_back(acl);
                };

                if (auto path_acls_it = path_acls.find(create_request->path); path_acls_it != path_acls.end())
                    add_acl(path_acls_it->second.acl);

                if (auto path_acls_it = path_acls.find(parentNodePath(create_request->path));
                    path_acls_it != path_acls.end() && path_acls_it->second.apply_to_children)
                    add_acl(path_acls_it->second.acl);
            }
        }
    }

    ZooKeeperMultiRequest request(requests, default_acls);

    if (request.getOpNum() == OpNum::MultiRead)
    {
        if (!isFeatureEnabled(KeeperFeatureFlag::MULTI_READ))
            throw Exception::fromMessage(Error::ZBADARGUMENTS, "MultiRead request type cannot be used because it's not supported by the server");

        for (const auto & subrequest : request.requests)
        {
            if (const auto * list_with_options = dynamic_cast<const ListWithOptionsRequest *>(subrequest.get()))
            {
                if (!isFeatureEnabled(KeeperFeatureFlag::LIST_WITH_OPTIONS))
                    throw Exception::fromMessage(Error::ZBADARGUMENTS, "ListWithOptions in MultiRead is not supported by the server");
                if (list_with_options->options.recursive && subrequest->watch_callback)
                    throw Exception::fromMessage(Error::ZBADARGUMENTS, "ListWithOptions does not support recursive watches");
            }
            if (subrequest->watch_callback && !isFeatureEnabled(KeeperFeatureFlag::MULTI_WATCHES))
                throw Exception::fromMessage(Error::ZBADARGUMENTS, "Watches in multi query are not supported by the server");
        }
    }

    instrumentResponseTimeMetric(callback, HistogramMetrics::KeeperResponseTimeMulti);

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperMultiRequest>(std::move(request));
    request_info.callback = [callback](const Response & response) { callback(dynamic_cast<const MultiResponse &>(response)); };

    bool is_read_request = request_info.request->isReadRequest();
    pushRequest(std::move(request_info));

    ProfileEvents::increment(ProfileEvents::ZooKeeperMulti);
    if (is_read_request)
        ProfileEvents::increment(ProfileEvents::ZooKeeperMultiRead);
    else
        ProfileEvents::increment(ProfileEvents::ZooKeeperMultiWrite);
}


void ZooKeeper::close()
{
    ZooKeeperCloseRequest request;
    request.xid = close_xid;

    RequestInfo request_info;
    request_info.request = std::make_shared<ZooKeeperCloseRequest>(std::move(request));

    request_info.request->spans.maybeInitialize(KeeperSpan::ClientRequestsQueue, request_info.request->tracing_context.get());

    if (!requests_queue.tryPush(std::move(request_info), args.operation_timeout_ms))
        throw Exception(Error::ZOPERATIONTIMEOUT, "Cannot push close request to queue within operation timeout of {} ms", args.operation_timeout_ms);

    ProfileEvents::increment(ProfileEvents::ZooKeeperClose);
}


std::optional<int8_t> ZooKeeper::getConnectedNodeIdx() const
{
    int8_t res = original_index.load();
    if (res == -1)
        return std::nullopt;
    return res;
}

String ZooKeeper::getConnectedHostPort() const
{
    auto idx = getConnectedNodeIdx();
    if (idx)
        return args.hosts[*idx];
    return "";
}

int64_t ZooKeeper::getConnectionXid() const
{
    return next_xid.load();
}


bool ZooKeeper::resolveSystemLogs()
{
    while (true)
    {
        auto state = system_logs_state.load();
        if (state == SystemLogsState::Resolved)
            return true;
        if (state == SystemLogsState::Unresolved && system_logs_state.compare_exchange_strong(state, SystemLogsState::InProgress))
            break;
        system_logs_state.wait(SystemLogsState::InProgress);
    }

    auto set_state = [&](SystemLogsState state)
    {
        system_logs_state = state;
        system_logs_state.notify_all();
    };

    try
    {
        if (const auto global_context = Context::getGlobalContextInstance())
        {
            if (!global_context->hasSystemLogs())
            {
                set_state(SystemLogsState::Unresolved);
                return false;
            }

            if (!zk_log)
                zk_log = global_context->getZooKeeperLog();
            if (!aggregated_zookeeper_log)
                aggregated_zookeeper_log = global_context->getAggregatedZooKeeperLog();
        }
    }
    catch (...)
    {
        set_state(SystemLogsState::Unresolved);
        throw;
    }

    set_state(SystemLogsState::Resolved);
    return true;
}

std::shared_ptr<ZooKeeperLog> ZooKeeper::getZooKeeperLog()
{
    if (!resolveSystemLogs())
        return nullptr;

    return zk_log;
}

std::shared_ptr<AggregatedZooKeeperLog> ZooKeeper::getAggregatedZooKeeperLog()
{
    if (!resolveSystemLogs())
        return nullptr;

    return aggregated_zookeeper_log;
}

#ifdef ZOOKEEPER_LOG
void ZooKeeper::logOperationIfNeeded(const ZooKeeperRequestPtr & request, const ZooKeeperResponsePtr & response, bool finalize, UInt64 elapsed_microseconds)
{
    [[maybe_unused]] MemoryTrackerUntrackedAllocationsBlockerInThread blocker;

    auto maybe_zk_log = getZooKeeperLog();
    if (!maybe_zk_log)
        return;

    if (elapsed_microseconds < maybe_zk_log->getDurationMicrosecondsThreshold())
        return;

    ZooKeeperLogElement::Type log_type = ZooKeeperLogElement::UNKNOWN;
    Decimal64 event_time = std::chrono::duration_cast<std::chrono::microseconds>(
                               std::chrono::system_clock::now().time_since_epoch()
                               ).count();
    LogElements elems;
    if (request)
    {
        request->createLogElements(elems);
        log_type = ZooKeeperLogElement::REQUEST;
    }
    else
    {
        chassert(response);
        chassert(response->xid == PING_XID || response->xid == WATCH_XID);
        elems.emplace_back();
    }

    if (response)
    {
        response->fillLogElements(elems, 0);
        log_type = ZooKeeperLogElement::RESPONSE;
    }

    if (finalize)
        log_type = ZooKeeperLogElement::FINALIZE;

    for (auto & elem : elems)
    {
        elem.type = log_type;
        elem.event_time = event_time;
        elem.address = socket_address;
        elem.session_id = session_id;
        elem.duration_microseconds = elapsed_microseconds;
        if (request)
        {
            elem.thread_id = request->thread_id;
            elem.query_id = request->query_id;
        }
        maybe_zk_log->add([&](ZooKeeperLogElement & element)
        {
            element = elem;
        });
    }
}
#else
void ZooKeeper::logOperationIfNeeded(const ZooKeeperRequestPtr &, const ZooKeeperResponsePtr &, bool, UInt64)
{}
#endif

void ZooKeeper::observeOperation(const ZooKeeperRequest * request, const Response * response, UInt64 elapsed_microseconds, StaticString component, bool is_subrequest)
{
    chassert(response);

    auto current_aggregated_zookeeper_log = getAggregatedZooKeeperLog();
    if (!current_aggregated_zookeeper_log)
        return;

    if (!request)
    {
        if (const auto * watch_response = dynamic_cast<const ZooKeeperWatchResponse *>(response))
        {
            current_aggregated_zookeeper_log->observe(
                session_id, watch_response->tryGetOpNum(), watch_response->path, elapsed_microseconds, watch_response->error, component, is_subrequest);
        }
        else
        {
            chassert(dynamic_cast<const ZooKeeperResponse &>(*response).xid == PING_XID);
        }
        return;
    }

    current_aggregated_zookeeper_log->observe(session_id, request->tryGetOpNum(), request->getPath(), elapsed_microseconds, response->error, component, is_subrequest);

    const auto * multi_response = dynamic_cast<const ZooKeeperMultiResponse *>(response);

    if (!multi_response)
        return;

    const auto & multi_request = static_cast<const ZooKeeperMultiRequest &>(*request);
    chassert(
        (request->getOpNum() == OpNum::Multi || request->getOpNum() == OpNum::MultiRead)
        && multi_request.requests.size() == multi_response->responses.size());

    for (const auto [subrequest, subresponse] : std::views::zip(multi_request.requests, multi_response->responses))
    {
        observeOperation(subrequest.get(), subresponse.get(), /*elapsed_microseconds=*/0, component, /*is_subrequest=*/true);
    }
}

void ZooKeeper::setServerCompletelyStarted()
{
    if (!args.enable_fault_injections_during_startup)
        setupFaultDistributions();
}

void ZooKeeper::setupFaultDistributions()
{
    /// It makes sense (especially, for async requests) to inject a fault in two places:
    /// pushRequest (before request is sent) and receiveEvent (after request was executed).
    if (0 < args.send_fault_probability && args.send_fault_probability <= 1)
    {
        LOG_INFO(log, "ZK send fault: {:.3f}%", args.send_fault_probability * 100);
        send_inject_fault.emplace(args.send_fault_probability);
    }
    if (0 < args.recv_fault_probability && args.recv_fault_probability <= 1)
    {
        LOG_INFO(log, "ZK recv fault: {:.3f}%", args.recv_fault_probability * 100);
        recv_inject_fault.emplace(args.recv_fault_probability);
    }
    if (0 < args.send_sleep_probability && args.send_sleep_probability <= 1)
    {
        LOG_INFO(log, "ZK send sleep: {:.3f}% -> {}ms", args.send_sleep_probability * 100, args.send_sleep_ms);
        send_inject_sleep.emplace(args.send_sleep_probability);
    }
    if (0 < args.recv_sleep_probability && args.recv_sleep_probability <= 1)
    {
        LOG_INFO(log, "ZK recv sleep: {:.3f}% -> {}ms", args.recv_sleep_probability * 100, args.recv_sleep_ms);
        recv_inject_sleep.emplace(args.recv_sleep_probability);
    }
    inject_setup.test_and_set();
}

void ZooKeeper::maybeInjectSendFault()
{
    if (unlikely(inject_setup.test() && send_inject_fault && send_inject_fault.value()(thread_local_rng)))
        throw Exception::fromMessage(Error::ZSESSIONEXPIRED, "Session expired (fault injected on send)");
}

void ZooKeeper::maybeInjectRecvFault()
{
    if (unlikely(inject_setup.test() && recv_inject_fault && recv_inject_fault.value()(thread_local_rng)))
        throw Exception::fromMessage(Error::ZSESSIONEXPIRED, "Session expired (fault injected on recv)");
}

void ZooKeeper::maybeInjectSendSleep()
{
    if (unlikely(inject_setup.test() && send_inject_sleep && send_inject_sleep.value()(thread_local_rng)))
        sleepForMilliseconds(args.send_sleep_ms);
}

void ZooKeeper::maybeInjectRecvSleep()
{
    if (unlikely(inject_setup.test() && recv_inject_sleep && recv_inject_sleep.value()(thread_local_rng)))
        sleepForMilliseconds(args.recv_sleep_ms);
}

ZooKeeper::WatchesSnapshot ZooKeeper::getWatchesSnapshot() const
{
    WatchesSnapshot result;
    std::lock_guard lock(watches_mutex);

    for (const auto & [path, callbacks] : watches)
        for (const auto & [_, create_info] : callbacks)
            result[path].push_back(create_info);

    for (const auto & [path, callbacks] : list_watches)
        for (const auto & [_, create_info] : callbacks)
            result[path].push_back(create_info);

    return result;
}

String sendFourLetterWordCommand(
    const zkutil::ShuffleHost & node, std::string_view command, Poco::Timespan connection_timeout, Poco::Timespan operation_timeout)
{
    const auto host_and_port = DNSResolver::splitHostAndPort(node.host);

    /// Remove this possibly stale entry from the DNS cache, so that the next try resolves the host again.
    bool succeeded = false;
    SCOPE_EXIT({
        if (!succeeded)
            DNSResolver::instance().removeHostFromCache(host_and_port.first);
    });

    Poco::Net::StreamSocket socket = createSocket(node);
    socket.connect(DNSResolver::instance().resolveAddress(host_and_port.first, host_and_port.second), connection_timeout);
    socket.setReceiveTimeout(operation_timeout);
    socket.setSendTimeout(operation_timeout);
    socket.setNoDelay(true);

    ReadBufferFromPocoSocket in(socket);
    AutoCanceledWriteBuffer<WriteBufferFromPocoSocket> out(socket);

    int32_t res = 0;
    std::memcpy(&res, command.data(), sizeof(int32_t));
    /// keep consistent with Coordination::read method by changing big endian to little endian.
    int32_t cmd_int = std::byteswap(res);

    Coordination::write(cmd_int, out);
    out.next();

    String response;
    readStringUntilEOF(response, in);
    succeeded = true;
    return response;
}

std::map<std::string_view, std::string_view> parseFourLetterWordResponse(std::string_view response, std::string_view separator)
{
    std::vector<std::string_view> result_split;
    splitInto<'\n'>(result_split, response);

    std::map<std::string_view, std::string_view> responses_map;
    for (auto line : result_split)
    {
        auto pos = line.rfind(separator);
        if (pos != std::string_view::npos)
        {
            std::string_view key = line.substr(0, pos);
            std::string_view value = line.substr(pos + separator.size());
            responses_map[key] = value;
        }
    }
    return responses_map;
}

}
