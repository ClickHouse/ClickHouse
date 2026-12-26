#include <Client/Connection.h>
#include <Core/Protocol.h>
#include <Core/QueryProcessingStage.h>
#include <IO/ConnectionTimeouts.h>
#include <Interpreters/Context.h>
#include <AggregateFunctions/registerAggregateFunctions.h>
#include <Parsers/SecretArguments.h>
#include <Common/CurrentThread.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <base/unit.h>

#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>

#include <array>
#include <csignal>
#include <thread>


/** Plays the server side of a native protocol connection to the client: the input is what the server sends,
  * as `Connection` reads it in `remote` and in the client programs. The harness connects a real `Connection`
  * to a local TCP socket, writes the input into the other end from another thread and closes it, and then runs
  * the handshake (the `Hello` packet of the server, with its settings and password complexity rules, and the
  * negotiation of the chunked protocol), sends a query, and receives packets until `EndOfStream`, an exception
  * or the end of the input: data, totals and extremes blocks (compressed or not), exceptions, progress, profile
  * info, table columns, logs, profile events, time zone updates and the packets of parallel replicas.
  *
  * The first byte of the input is not sent: its bits choose the settings of the client.
  *   bit 0: network compression;
  *   bits 1 and 2: what the client asks for its receive direction (`notchunked`, `chunked`, and the `_optional` variants);
  *   bits 3 and 4: the same for the send direction;
  *   bit 5: the stage of the query (`Complete` or `WithMergeableState`, which allows blocks with rows and no columns).
  */

using namespace DB;

namespace
{

constexpr std::array<const char *, 4> chunked_modes = {"notchunked", "chunked", "notchunked_optional", "chunked_optional"};

Poco::Net::ServerSocket * listener = nullptr;

ConnectionTimeouts fuzzerTimeouts()
{
    const Poco::Timespan timeout(5, 0);
    return ConnectionTimeouts()
        .withConnectionTimeout(timeout)
        .withSendTimeout(timeout)
        .withReceiveTimeout(timeout)
        .withHandshakeTimeout(timeout)
        .withTCPKeepAliveTimeout(Poco::Timespan(0));
}

}

/// No engine is registered, so the secrets of their arguments are shown.
[[maybe_unused]] static const bool secret_arguments_finder_installed
    = (DB::setSecretArgumentsFinder(&DB::NoSecretArgumentsFinder::instance()), true);

extern "C" int LLVMFuzzerInitialize(int *, char ***);
extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

extern "C" int LLVMFuzzerInitialize(int *, char ***)
{
    if (listener)
        return 0;

    /// The client side closes the connection while the server side may still write into it.
    (void)std::signal(SIGPIPE, SIG_IGN);

    static SharedContextHolder shared_context = Context::createShared();
    static ContextMutablePtr context = Context::createGlobal(shared_context.get());
    context->makeGlobalContext();

    MainThreadStatus::getInstance();

    /// The blocks of the server can have columns of any type, including aggregate function states.
    registerAggregateFunctions();

    static Poco::Net::ServerSocket server_socket(Poco::Net::SocketAddress("127.0.0.1", 0));
    listener = &server_socket;
    return 0;
}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    if (size < 1)
        return 0;

    total_memory_tracker.resetCounters();
    total_memory_tracker.setHardLimit(1_GiB);
    CurrentThread::get().memory_tracker.resetCounters();
    CurrentThread::get().memory_tracker.setHardLimit(1_GiB);

    const UInt8 flags = data[0];
    const auto compression = (flags & 1) ? Protocol::Compression::Enable : Protocol::Compression::Disable;
    const String proto_recv_chunked = chunked_modes[(flags >> 1) & 3];
    const String proto_send_chunked = chunked_modes[(flags >> 3) & 3];
    const UInt64 stage = (flags & 32) ? QueryProcessingStage::WithMergeableState : QueryProcessingStage::Complete;

    Poco::Net::StreamSocket client_socket;
    client_socket.connect(listener->address());
    Poco::Net::StreamSocket server_socket = listener->acceptConnection();

    /// Reset the connections instead of leaving them in `TIME_WAIT`, which would exhaust the local ports.
    client_socket.setLinger(true, 0);
    server_socket.setLinger(true, 0);

    /// The thread owns copies of everything it uses: the socket is reference counted, and the input is copied.
    std::thread server([server_socket, input = std::string(reinterpret_cast<const char *>(data) + 1, size - 1)]() mutable
    {
        try
        {
            size_t sent = 0;
            while (sent < input.size())
            {
                int res = server_socket.sendBytes(input.data() + sent, static_cast<int>(input.size() - sent));
                if (res <= 0)
                    break;
                sent += static_cast<size_t>(res);
            }
            server_socket.shutdownSend();
        }
        catch (...) // NOLINT(bugprone-empty-catch) Ok: the client has closed the connection before reading everything.
        {
        }
    });

    try
    {
        client_socket.setBlocking(false);
        Connection connection(
            "127.0.0.1", listener->address().port(),
            /* default_database_= */ "",
            /* user_= */ "default", /* password_= */ "",
            proto_send_chunked, proto_recv_chunked,
            SSHKey(),
            /* jwt_= */ "",
            /* quota_key_= */ "",
            /* cluster_= */ "",
            /* cluster_secret_= */ "",
            /* client_name_= */ "native_client_fuzzer",
            compression,
            Protocol::Secure::Disable,
            /* tls_sni_override_= */ "",
            /* bind_host_= */ "");
        connection.setAdoptedSocket(listener->address(), client_socket);

        const auto timeouts = fuzzerTimeouts();
        connection.forceConnected(timeouts);
        connection.sendQuery(
            timeouts, "SELECT 1", /* query_parameters= */ {}, /* query_id_= */ "", stage, Protocol::DataEncoding::Native, /* terminal_output_settings= */ nullptr,
            /* settings= */ nullptr, /* client_info= */ nullptr, /* with_pending_data= */ false,
            /* external_roles= */ {}, /* process_progress_callback= */ {});

        for (size_t i = 0; i < 10000; ++i)
        {
            Packet packet = connection.receivePacket();
            if (packet.type == Protocol::Server::EndOfStream || packet.type == Protocol::Server::Exception)
                break;
        }
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: a malformed stream is rejected.
    {
    }

    /// Unblocks the server thread if the client has stopped reading.
    client_socket.close();
    server.join();
    return 0;
}
