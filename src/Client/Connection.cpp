#include <algorithm>
#include <cstddef>
#include <iterator>
#include <memory>
#include <optional>
#include <Poco/Net/NetException.h>
#include <Core/Defines.h>
#include <Core/Settings.h>
#include <Compression/CompressedReadBuffer.h>
#include <Compression/CompressedWriteBuffer.h>
#include <Compression/chooseNetworkCompressionCodec.h>
#include <IO/LimitReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/SocketPeerClosed.h>
#include <IO/WriteHelpers.h>
#include <IO/copyData.h>
#include <IO/TimeoutSetter.h>
#include <DataTypes/Serializations/ISerialization.h>
#include <Formats/NativeReader.h>
#include <Formats/NativeWriter.h>
#include <Client/ClientApplicationBase.h>
#include <Client/Connection.h>
#include <Formats/FormatSettings.h>
#include <Client/ConnectionParameters.h>
#include <Client/sanitizeUntrustedServerString.h>
#include <Common/Socket.h>
#include <Common/AsyncTaskExecutor.h>
#include <Common/logger_useful.h>
#include <Common/ClickHouseRevision.h>
#include <Common/Exception.h>
#include <Common/NetException.h>
#include <Common/CurrentMetrics.h>
#include <Common/ServerOwnedMemory.h>
#include <Common/DNSResolver.h>
#include <Common/makeSocketAddress.h>
#include <Common/StringUtils.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/formatReadable.h>
#include <Common/randomSeed.h>
#include <Core/Block.h>
#include <Core/InterserverSecretHash.h>
#include <Core/ProtocolDefines.h>
#include <Core/ParallelReplicasProtocolDefines.h>
#include <Core/QueryProcessingStage.h>
#include <Interpreters/ClientInfo.h>
#include <Interpreters/OpenTelemetrySpanLog.h>
#include <Interpreters/ClusterFunctionReadTask.h>
#include <Interpreters/ProfileEventsExt.h>
#include <QueryPipeline/Pipe.h>
#include <QueryPipeline/QueryPipelineBuilder.h>
#include <Processors/ISink.h>
#include <Processors/Executors/CompletedPipelineExecutor.h>
#include <QueryPipeline/QueryPipeline.h>
#include <Processors/QueryPlan/QueryPlan.h>
#include <Common/FailPoint.h>
#include <Client/JWTProvider.h>

#include <Common/config_version.h>
#include <Core/Types.h>
#include "config.h"

#include <base/scope_guard.h>
#include <base/sleep.h>
#include <fmt/ranges.h>

#if USE_SSL
#    include <Poco/Net/SecureStreamSocket.h>
#endif

namespace CurrentMetrics
{
    extern const Metric SendScalars;
    extern const Metric SendExternalTables;
}

namespace ProfileEvents
{
    extern const Event DistributedConnectionReconnectCount;
    extern const Event DistributedConnectionConnectCount;
}

namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_experimental_codecs_in_received_data;
}

namespace FailPoints
{
    extern const char receive_timeout_on_table_status_response[];
    extern const char unexpected_packet_in_table_status_response[];
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int AUTHENTICATION_FAILED;
    extern const int NETWORK_ERROR;
    extern const int SOCKET_TIMEOUT;
    extern const int UNEXPECTED_PACKET_FROM_SERVER;
    extern const int UNKNOWN_PACKET_FROM_SERVER;
    extern const int SUPPORT_IS_DISABLED;
    extern const int BAD_ARGUMENTS;
    extern const int EMPTY_DATA_PASSED;
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int INCORRECT_DATA;
}

Connection::~Connection()
{
    if (Connection::isConnected())
        Connection::disconnect();
}

Connection::Connection(const String & host_, UInt16 port_,
    const String & default_database_,
    const String & user_, std::string_view password_,
    const String & proto_send_chunked_, const String & proto_recv_chunked_,
    [[maybe_unused]] const SSHKey & ssh_private_key_,
    [[maybe_unused]] const String & jwt_,
    const String & quota_key_,
    const String & cluster_,
    std::string_view cluster_secret_,
    const String & client_name_,
    Protocol::Compression compression_,
    Protocol::Secure secure_,
    const String & tls_sni_override_,
    const String & bind_host_
#if USE_JWT_CPP && USE_SSL
    , std::shared_ptr<JWTProvider> jwt_provider_
#endif
    , SocketFactory socket_factory_
)
    : host(host_), port(port_), default_database(default_database_)
    , user(user_), password(password_)
    , proto_send_chunked(proto_send_chunked_), proto_recv_chunked(proto_recv_chunked_)
#if USE_SSH
    , ssh_private_key(ssh_private_key_)
#endif
    , quota_key(quota_key_)
#if USE_JWT_CPP && USE_SSL
    , jwt(jwt_)
    , jwt_provider(jwt_provider_)
#endif
    , cluster(cluster_)
    , cluster_secret(cluster_secret_)
    , client_name(client_name_)
    , compression(compression_)
    , secure(secure_)
    , tls_sni_override(tls_sni_override_)
    , bind_host(bind_host_)
    , socket_factory(std::move(socket_factory_))
    , log_wrapper(*this)
{
    /// Don't connect immediately, only on first need.

    if (user.empty())
        user = "default";

    setDescription();
}

std::unique_ptr<Poco::Net::StreamSocket> Connection::defaultSocketFactory(bool secure)
{
    if (secure)
    {
#if USE_SSL
        return std::make_unique<Poco::Net::SecureStreamSocket>();
#else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "tcp_secure protocol is disabled because poco library was built without NetSSL support.");
#endif
    }
    return std::make_unique<Poco::Net::StreamSocket>();
}


void Connection::adoptSocket(Poco::Net::StreamSocket connected_socket)
{
    LOG_TRACE(log_wrapper.get(), "Reusing the connection to {}:{} (address {}) that has already been established",
        host, port, adopted_address ? adopted_address->toString() : "unknown");

    if (static_cast<bool>(secure))
    {
#if USE_SSL
        /// `SecureStreamSocket::attach` starts the TLS handshake right away, unless the socket it attaches
        /// to is non-blocking. Keep it non-blocking, so that the handshake is postponed until the first
        /// read or write operation, exactly as for a socket this class connects itself: the errors of the
        /// negotiation are then reported by the same code, and under the handshake timeout `connect` sets.
        connected_socket.setBlocking(false);

        /// The IP is already resolved, so the host name has to be passed separately for Server Name
        /// Indication (SNI) to work, the same way as for a connection this class establishes itself.
        socket = std::make_unique<Poco::Net::SecureStreamSocket>(
            Poco::Net::SecureStreamSocket::attach(connected_socket, tls_sni_override.empty() ? host : tls_sni_override));
#else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "tcp_secure protocol is disabled because poco library was built without NetSSL support.");
#endif
    }
    else
    {
        socket = std::make_unique<Poco::Net::StreamSocket>(connected_socket);
    }

    socket->setBlocking(true);
    current_resolved_address = adopted_address;
    have_more_addresses_to_connect = false;
}


void Connection::connectToAnyAddress(const ConnectionTimeouts & timeouts)
{
    auto addresses = DNSResolver::instance().resolveAddressList(host, port);
    const auto & connection_timeout = static_cast<bool>(secure) ? timeouts.secure_connection_timeout : timeouts.connection_timeout;

    /// The local address to bind to is resolved once, before the loop over the peer addresses: it
    /// does not change between the attempts.
    std::optional<Poco::Net::SocketAddress> bind_address;
    if (!bind_host.empty())
        bind_address = makeBindAddress(bind_host, 0);

    /// An address that is already known to accept connections goes first: the addresses are tried
    /// one by one, and every unresponsive one in front of it costs a whole connection timeout.
    if (preferred_address)
    {
        auto it = std::find(addresses.begin(), addresses.end(), *preferred_address);
        if (it != addresses.end())
            std::rotate(addresses.begin(), it, std::next(it));
    }

    for (auto it = addresses.begin(); it != addresses.end();)
    {
        have_more_addresses_to_connect = it != std::prev(addresses.end());

        LOG_TRACE(log_wrapper.get(), "Connecting to {}:{} (using address {}, {}/{})", host, port, it->toString(), std::distance(addresses.begin(), it) + 1, addresses.size());

        if (isConnected())
            disconnect();

        socket = socket_factory(static_cast<bool>(secure));

        if (static_cast<bool>(secure))
        {
#if USE_SSL
            /// we resolve the ip when we open SecureStreamSocket, so to make Server Name Indication (SNI)
            /// work we need to pass host name separately. It will be send into TLS Hello packet to let
            /// the server know which host we want to talk with (single IP can process requests for multiple hosts using SNI).
            static_cast<Poco::Net::SecureStreamSocket *>(socket.get())
                ->setPeerHostName(tls_sni_override.empty() ? host : tls_sni_override);
            /// we want to postpone SSL handshake until first read or write operation
            /// so any errors during negotiation would be properly processed
            static_cast<Poco::Net::SecureStreamSocket*>(socket.get())->setLazyHandshake(true);

            if (bind_address)
                static_cast<Poco::Net::SecureStreamSocket *>(socket.get())->bind(*bind_address, true);
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "tcp_secure protocol is disabled because poco library was built without NetSSL support.");
#endif
        }
        else
        {
            if (bind_address)
                static_cast<Poco::Net::StreamSocket *>(socket.get())->bind(*bind_address, true);
        }

        try
        {
            /// Set only now, so a failure in the local setup above is not reported as this peer's.
            current_resolved_address = *it;
            if (async_callback)
            {
                address_connect_timeout_expired = false;
                socket->connectNB(*it);
                while (!socket->poll(0, Poco::Net::Socket::SELECT_READ | Poco::Net::Socket::SELECT_WRITE | Poco::Net::Socket::SELECT_ERROR))
                {
                    async_callback(Socket(socket->impl()->sockfd()).toDescriptor(), connection_timeout, AsyncEventTimeoutType::CONNECT, description, AsyncEvent::READ | AsyncEvent::WRITE | AsyncEvent::ERROR);
                    if (address_connect_timeout_expired)
                        throw Poco::TimeoutException("Connection timeout expired for address: " + it->toString());
                }

                if (auto err = socket->impl()->socketError())
                    Poco::Net::SocketImpl::error(err, it->toString());

                socket->setBlocking(true);
            }
            else
            {
                socket->connect(*it, connection_timeout);
            }

            have_more_addresses_to_connect = false;
            break;
        }
        catch (DB::NetException & e)
        {
            LOG_TRACE(log_wrapper.get(), "Failed to connect to {}:{}, address: {}, error: {}", host, port, it->toString(), e.displayText());
            if (++it == addresses.end())
                throw;
            continue;
        }
        catch (Poco::Net::NetException & e)
        {
            LOG_TRACE(log_wrapper.get(), "Failed to connect to {}:{}, address: {}, error: {}", host, port, it->toString(), e.displayText());
            if (++it == addresses.end())
                throw;
            continue;
        }
        catch (Poco::TimeoutException & e)
        {
            LOG_TRACE(log_wrapper.get(), "Failed to connect to {}:{}, address: {}, error: {}", host, port, it->toString(), e.displayText());
            if (++it == addresses.end())
                throw;
            continue;
        }
    }
}


void Connection::connect(const ConnectionTimeouts & timeouts)
{
    /// if connection was broken it is necessary to cancel it before reconnecting
    disconnect();
    current_resolved_address.reset();
    setDescription();

    /// The socket error names the dialled address in its canonical form (IPv6 literals are bracketed).
    /// Suppress the duplicate only when the configured host is that very address, not a name resolving to it.
    const auto endpoint_already_named = [this](const String & message)
    {
        if (!current_resolved_address || port != current_resolved_address->port())
            return false;
        const auto address = current_resolved_address->host().toString();
        return (host == address || host == "[" + address + "]")
            && message.contains(current_resolved_address->toString());
    };

    ProfileEvents::increment(ProfileEvents::DistributedConnectionConnectCount);

    /// Remove the possibly stale entries from the DNS cache. The local `bind_host` too: a client
    /// program has no `DNSCacheUpdater`, so a cached source address that is no longer assigned to
    /// this host would otherwise fail every bind until the process is restarted.
    auto remove_stale_entries_from_dns_cache = [this]
    {
        DNSResolver::instance().removeHostFromCache(host);
        if (!bind_host.empty())
            DNSResolver::instance().removeHostFromCache(bind_host);
    };

    try
    {
        LOG_TRACE(log_wrapper.get(), "Connecting. Database: {}. User: {}{}{}. Bind_Host: {}",
            default_database.empty() ? "(not specified)" : default_database,
            user,
            static_cast<bool>(secure) ? ". Secure" : "",
            static_cast<bool>(compression) ? "" : ". Uncompressed",
            bind_host.empty() ? "(not specified)" : bind_host);

        /// A connection that has already been established elsewhere is used only once, by the first
        /// connect: a reconnect has to establish a connection of its own.
        auto socket_to_adopt = std::exchange(adopted_socket, std::nullopt);
        if (socket_to_adopt)
            adoptSocket(*socket_to_adopt);
        else
            connectToAnyAddress(timeouts);

        /// Use handshake timeout as send and receive timeout. Note that in the case of secure sockets,
        /// these timeouts also apply to the TLS handshake. The TLS handshake is deferred until the
        /// first send/receive operation (sendHello in our case).
        socket->setReceiveTimeout(timeouts.handshake_timeout);
        socket->setSendTimeout(timeouts.handshake_timeout);
        socket->setNoDelay(true);
        int tcp_keep_alive_timeout_in_sec = timeouts.tcp_keep_alive_timeout.totalSeconds();
        if (tcp_keep_alive_timeout_in_sec)
        {
            socket->setKeepAlive(true);
#if defined(TCP_KEEPIDLE)
            // TCP_KEEPIDLE: Linux, illumos
            // Note: Check TCP_KEEPIDLE first because illumos defines TCP_KEEPALIVE
            // but doesn't implement it.
            socket->setOption(IPPROTO_TCP, TCP_KEEPIDLE, tcp_keep_alive_timeout_in_sec);
#elif defined(TCP_KEEPALIVE)
            // TCP_KEEPALIVE: macOS
            socket->setOption(IPPROTO_TCP, TCP_KEEPALIVE, tcp_keep_alive_timeout_in_sec);
#endif
        }

        {
            /// The buffers live as long as the connection, which outlives the query that connects it. Only here: the
            /// I/O around can suspend the coroutine that connects, and a blocker left active would block its thread.
            ServerOwnedMemoryScope connection_buffers_not_charged_to_the_query;
            in = std::make_shared<ReadBufferFromPocoSocketChunked>(*socket);
            in->setAsyncCallback(async_callback);

            out = std::make_shared<WriteBufferFromPocoSocketChunked>(*socket);
            out->setAsyncCallback(async_callback);
        }
        connected = true;
        ++number_of_established_connections;
        setDescription();

        sendHello();
        receiveHello();

        if (server_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_CHUNKED_PACKETS)
        {
            /// Client side of chunked protocol negotiation.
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
                bool optional_cl = chunked_cl_str.ends_with("_optional");

                if (optional_srv)
                    return chunked_cl;
                if (optional_cl)
                    return chunked_srv;
                if (chunked_cl != chunked_srv)
                    throw NetException(
                        ErrorCodes::NETWORK_ERROR,
                        "Incompatible protocol: {} set to {}, server requires {}",
                        direction,
                        chunked_cl ? "chunked" : "notchunked",
                        chunked_srv ? "chunked" : "notchunked");

                return chunked_srv;
            };

            proto_send_chunked = is_chunked(proto_recv_chunked_srv, proto_send_chunked, "send") ? "chunked" : "notchunked";
            proto_recv_chunked = is_chunked(proto_send_chunked_srv, proto_recv_chunked, "recv") ? "chunked" : "notchunked";
        }
        else
        {
            if (proto_send_chunked == "chunked" || proto_recv_chunked == "chunked")
                throw NetException(
                        ErrorCodes::NETWORK_ERROR,
                        "Incompatible protocol: server's version is too old and doesn't support chunked protocol while client settings require it.");
        }

        if (server_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_ADDENDUM)
            sendAddendum();

        if (proto_send_chunked == "chunked")
            out->enableChunked();
        if (proto_recv_chunked == "chunked")
            in->enableChunked();

        LOG_TRACE(log_wrapper.get(), "Connected to {} server version {}.{}.{}.",
            server_name, server_version_major, server_version_minor, server_version_patch);

        /// Now that the handshake is complete, use the regular timeouts
        socket->setReceiveTimeout(timeouts.receive_timeout);
        socket->setSendTimeout(timeouts.send_timeout);
    }
    catch (DB::NetException & e)
    {
        disconnect();

        remove_stale_entries_from_dns_cache();

        /// Add server address to exception unless the error already names it. Exception will preserve stack trace.
        if (!endpoint_already_named(e.displayText()))
            e.addMessage("({})", getDescription(/*with_extra*/ true));
        throw;
    }
    catch (Poco::Net::NetException & e)
    {
        disconnect();

        remove_stale_entries_from_dns_cache();

        /// Add server address to exception unless the error already names it. Exception will remember new stack trace.
        /// It's a pity that more precise exception type is lost.
        if (endpoint_already_named(e.displayText()))
            throw NetException(ErrorCodes::NETWORK_ERROR, "{}", e.displayText());
        throw NetException(ErrorCodes::NETWORK_ERROR, "{} ({})", e.displayText(), getDescription(/*with_extra*/ true));
    }
    catch (Poco::TimeoutException & e)
    {
        disconnect();

        remove_stale_entries_from_dns_cache();

        /// This exception can only be thrown from socket->connect(), so add the connection timeout.
        const auto & connection_timeout = static_cast<bool>(secure) ? timeouts.secure_connection_timeout : timeouts.connection_timeout;
        if (endpoint_already_named(e.displayText()))
            throw NetException(
                ErrorCodes::SOCKET_TIMEOUT, "{} (connection timeout {} ms)", e.displayText(), connection_timeout.totalMilliseconds());
        throw NetException(
            ErrorCodes::SOCKET_TIMEOUT,
            "{} ({}, connection timeout {} ms)",
            e.displayText(),
            getDescription(/*with_extra*/ true),
            connection_timeout.totalMilliseconds());
    }
    catch (...)
    {
        disconnect();
        throw;
    }
}

void Connection::cancel() noexcept
{
    if (maybe_compressed_out)
        maybe_compressed_out->cancel();

    if (out)
        out->cancel();

    if (socket)
        socket->close();

    reset();
}

void Connection::reset() noexcept
{
    maybe_compressed_out.reset();
    {
        /// Allocated by `connect`, not charged to any query.
        ServerOwnedMemoryScope connection_buffers_not_charged_to_the_query;
        out.reset();
    }
    socket.reset();
    nonce.reset();

    connected = false;
}


void Connection::disconnect()
{
    {
        /// Allocated by `connect`, not charged to any query.
        ServerOwnedMemoryScope connection_buffers_not_charged_to_the_query;
        in.reset();
    }
    last_input_packet_type.reset();

    // no point to finalize tcp connections
    cancel();
}


void Connection::sendHello()
{
    /** Disallow control characters in user controlled parameters
      *  to mitigate the possibility of SSRF.
      * The user may do server side requests with 'remote' table function.
      * Malicious user with full r/w access to ClickHouse
      *  may use 'remote' table function to forge requests
      *  to another services in the network other than ClickHouse (examples: SMTP).
      * Limiting number of possible characters in user-controlled part of handshake
      *  will mitigate this possibility but doesn't solve it completely.
      */
    auto has_control_character = [](std::string_view s)
    {
        for (auto c : s)
            if (isControlASCII(c))
                return true;
        return false;
    };

    if (has_control_character(default_database)
        || has_control_character(user)
        || has_control_character(password))
        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Parameters 'default_database', 'user' and 'password' must not contain ASCII control characters");

    writeVarUInt(Protocol::Client::Hello, *out);
    writeStringBinary(std::string(VERSION_NAME) + " " + client_name, *out);
    writeVarUInt(VERSION_MAJOR, *out);
    writeVarUInt(VERSION_MINOR, *out);
    // NOTE For backward compatibility of the protocol, client cannot send its version_patch.
    writeVarUInt(DBMS_TCP_PROTOCOL_VERSION, *out);
    writeStringBinary(default_database, *out);
    /// If interserver-secret is used, one do not need password
    /// (NOTE we do not check for DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET, since we cannot ignore inter-server secret if it was requested)
    if (!cluster_secret.empty())
    {
        writeStringBinary(EncodedUserInfo::USER_INTERSERVER_MARKER, *out);
        writeStringBinary("" /* password */, *out);

#if USE_SSL
        sendClusterNameAndSalt();
#else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                        "Inter-server secret support is disabled, because ClickHouse was built without SSL library");
#endif
    }
#if USE_SSH
    else if (!ssh_private_key.isEmpty())
    {
        /// Inform server that we will authenticate using SSH keys.
        writeStringBinary(String(EncodedUserInfo::SSH_KEY_AUTHENTICAION_MARKER) + user, *out);
        writeStringBinary(password, *out);

        performHandshakeForSSHAuth();
    }
#endif
#if USE_JWT_CPP && USE_SSL
    else if (!jwt.empty())
    {
        writeStringBinary(EncodedUserInfo::JWT_AUTHENTICAION_MARKER, *out);
        writeStringBinary(jwt, *out);
    }
#endif
    else
    {
        writeStringBinary(user, *out);
        writeStringBinary(password, *out);
    }

    out->next();
}


void Connection::sendAddendum()
{
    if (server_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_QUOTA_KEY)
        writeStringBinary(quota_key, *out);

    if (server_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_CHUNKED_PACKETS)
    {
        writeStringBinary(proto_send_chunked, *out);
        writeStringBinary(proto_recv_chunked, *out);
    }

    if (server_revision >= DBMS_MIN_REVISION_WITH_VERSIONED_PARALLEL_REPLICAS_PROTOCOL)
        writeVarUInt(DBMS_PARALLEL_REPLICAS_PROTOCOL_VERSION, *out);

    if (server_revision >= DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION_RANGE)
    {
        const QueryPlanSerializationCapabilities own;
        writeVarUInt(own.min_version, *out);
        writeVarUInt(own.max_version, *out);
        writeVarUInt(own.formats, *out);
    }

    out->next();
}


#if USE_SSH
void Connection::performHandshakeForSSHAuth()
{
    String challenge;
    {
        writeVarUInt(Protocol::Client::SSHChallengeRequest, *out);
        out->next();
        UInt64 packet_type = 0;
        if (in->eof())
            throw Poco::Net::NetException("Connection reset by peer");

        readVarUInt(packet_type, *in);
        if (packet_type == Protocol::Server::SSHChallenge)
        {
            readStringBinary(challenge, *in);
        }
        else if (packet_type == Protocol::Server::Exception)
            receiveException()->rethrow();
        else
            throwUnexpectedPacket(packet_type, "SSHChallenge or Exception");
    }

    writeVarUInt(Protocol::Client::SSHChallengeResponse, *out);

    auto pack_string_for_ssh_sign = [&](const String & challenge_)
    {
        String message;
        message.append(std::to_string(DBMS_TCP_PROTOCOL_VERSION));
        message.append(default_database);
        message.append(user);
        message.append(challenge_);
        return message;
    };

    String to_sign = pack_string_for_ssh_sign(challenge);
    String signature = ssh_private_key.signString(to_sign);
    writeStringBinary(signature, *out);
    out->next();
}
#endif


void Connection::receiveHello()
{
    /// Receive hello packet.
    UInt64 packet_type = 0;

    /// Prevent read after eof in readVarUInt in case of reset connection
    /// (Poco should throw such exception while reading from socket but
    /// sometimes it doesn't for unknown reason)
    if (in->eof())
        throw Poco::Net::NetException("Connection reset by peer");

    readVarUInt(packet_type, *in);
    if (packet_type == Protocol::Server::Hello)
    {
        readStringBinary(server_name, *in, DBMS_MAX_HELLO_STRING_SIZE);
        sanitizeUntrustedServerString(server_name);
        readVarUInt(server_version_major, *in);
        readVarUInt(server_version_minor, *in);
        readVarUInt(server_revision, *in);
        if (server_revision >= DBMS_MIN_REVISION_WITH_VERSIONED_PARALLEL_REPLICAS_PROTOCOL)
            readVarUInt(server_parallel_replicas_protocol_version, *in);
        if (server_revision >= DBMS_MIN_REVISION_WITH_SERVER_TIMEZONE)
        {
            readStringBinary(server_timezone, *in, DBMS_MAX_HELLO_STRING_SIZE);
            sanitizeUntrustedServerString(server_timezone);
        }
        if (server_revision >= DBMS_MIN_REVISION_WITH_SERVER_DISPLAY_NAME)
        {
            readStringBinary(server_display_name, *in, DBMS_MAX_HELLO_STRING_SIZE);
            sanitizeUntrustedServerString(server_display_name);
        }
        if (server_revision >= DBMS_MIN_REVISION_WITH_VERSION_PATCH)
            readVarUInt(server_version_patch, *in);
        else
            server_version_patch = server_revision;

        if (server_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_CHUNKED_PACKETS)
        {
            /// These are tiny protocol tokens ("chunked" / "notchunked") compared in
            /// `is_chunked`; cap them so a hostile server cannot force a large allocation.
            readStringBinary(proto_send_chunked_srv, *in, DBMS_MAX_HELLO_STRING_SIZE);
            readStringBinary(proto_recv_chunked_srv, *in, DBMS_MAX_HELLO_STRING_SIZE);
        }

        if (server_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_PASSWORD_COMPLEXITY_RULES)
        {
            UInt64 rules_size = 0;
            readVarUInt(rules_size, *in);
            /// `rules_size` is server-controlled and feeds a `reserve`; reject absurd
            /// values so a hostile server cannot force a huge allocation. The server
            /// enforces the same cap at construction time (see TCPHandler::sendHello).
            if (rules_size > DBMS_MAX_PASSWORD_COMPLEXITY_RULES)
                throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
                    "Server declared {} password-complexity rules, maximum allowed is {}",
                    rules_size, DBMS_MAX_PASSWORD_COMPLEXITY_RULES);
            password_complexity_rules.reserve(rules_size);

            for (size_t i = 0; i < rules_size; ++i)
            {
                String original_pattern;
                String exception_message;
                readStringBinary(original_pattern, *in, DBMS_MAX_HELLO_STRING_SIZE);
                readStringBinary(exception_message, *in, DBMS_MAX_HELLO_STRING_SIZE);
                sanitizeUntrustedServerString(original_pattern);
                sanitizeUntrustedServerString(exception_message);
                password_complexity_rules.push_back({std::move(original_pattern), std::move(exception_message)});
            }
        }
        if (server_revision >= DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V2)
        {
            chassert(!nonce.has_value());

            UInt64 read_nonce = 0;
            readIntBinary(read_nonce, *in);
            nonce.emplace(read_nonce);
        }

        if (server_revision >= DBMS_MIN_REVISION_WITH_SERVER_SETTINGS)
        {
            Settings settings;
            /// A server of another version may send values that this version rejects.
            settings.read(*in, /* skip_invalid_values= */ true);
            settings_from_server = settings.changes();
        }

        server_query_plan_serialization_capabilities = QueryPlanSerializationCapabilities::legacyPeer(0);
        if (server_revision >= DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION)
        {
            readVarUInt(server_query_plan_serialization_capabilities.max_version, *in);
        }

        worker_cluster_function_protocol_version = DBMS_CLUSTER_INITIAL_PROCESSING_PROTOCOL_VERSION;
        if (server_revision >= DBMS_MIN_REVISION_WITH_VERSIONED_CLUSTER_FUNCTION_PROTOCOL)
        {
            readVarUInt(worker_cluster_function_protocol_version, *in);
        }

        /// The maximum version is read above.
        if (server_revision >= DBMS_MIN_REVISION_WITH_QUERY_PLAN_SERIALIZATION_RANGE)
        {
            readVarUInt(server_query_plan_serialization_capabilities.min_version, *in);
            readVarUInt(server_query_plan_serialization_capabilities.formats, *in);
        }
    }
    else if (packet_type == Protocol::Server::Exception)
        receiveException()->rethrow();
    else
        throwUnexpectedPacket(packet_type, "Hello or Exception");
}

void Connection::setDefaultDatabase(const String & database)
{
    default_database = database;
}

const String & Connection::getDefaultDatabase() const
{
    return default_database;
}

const SettingsChanges & Connection::settingsFromServer() const
{
    chassert(isConnected());
    return settings_from_server;
}

const String & Connection::getDescription(bool with_extra) const /// NOLINT
{
    if (with_extra)
        return full_description;
    return description;
}

const String & Connection::getHost() const
{
    return host;
}

UInt16 Connection::getPort() const
{
    return port;
}

void Connection::getServerVersion(const ConnectionTimeouts & timeouts,
                                  String & name,
                                  UInt64 & version_major,
                                  UInt64 & version_minor,
                                  UInt64 & version_patch,
                                  UInt64 & revision)
{
    if (!isConnected())
        connect(timeouts);

    name = server_name;
    version_major = server_version_major;
    version_minor = server_version_minor;
    version_patch = server_version_patch;
    revision = server_revision;
}

UInt64 Connection::getServerRevision(const ConnectionTimeouts & timeouts)
{
    if (!isConnected())
        connect(timeouts);

    return server_revision;
}

const String & Connection::getServerTimezone(const ConnectionTimeouts & timeouts)
{
    if (!isConnected())
        connect(timeouts);

    return server_timezone;
}

const String & Connection::getServerDisplayName(const ConnectionTimeouts & timeouts)
{
    if (!isConnected())
        connect(timeouts);

    return server_display_name;
}

void Connection::forceConnected(const ConnectionTimeouts & timeouts)
{
    /// Ensure the connection is established, but do not ping an already-established one.
    /// Pinging a pooled connection before every use adds a Ping-Pong round trip that doubles the
    /// latency of small queries.
    if (!isConnected())
    {
        connect(timeouts);
        return;
    }

    /// A pooled connection must be idle: a stale one cannot serve the next request. A server that
    /// went away without closing the connection is not detected here - such a failure is detected
    /// when the connection is first used (see ConnectionEstablisher::run, which reconnects and
    /// retries once).
    if (isStale())
    {
        ProfileEvents::increment(ProfileEvents::DistributedConnectionReconnectCount);
        LOG_TRACE(log_wrapper.get(), "Connection was closed by the server or is out of sync, will reconnect.");
        connect(timeouts);
    }
}

bool Connection::isStale()
{
    /// Anything readable on an otherwise idle connection means it cannot serve the next request:
    /// the server has closed it (EOF), the socket is in an error state, or the connection is out of
    /// sync with the protocol (leftovers of a previous request). This is a single non-blocking
    /// system call: unlike a `Ping`-`Pong` exchange it does not add a round trip, and it cannot
    /// mistake a slow answer for a closed connection. The `Ping` protocol command remains available
    /// as a convenience (see Connection::ping).
    ///
    /// The check is TLS-aware (see `getSocketState`): a plain readability probe would report a live
    /// secure session as unusable when a post-handshake record - a session ticket or a `KeyUpdate` -
    /// is waiting to be read.
    ///
    /// It only sees a close that has already arrived: a connection closed by the server microseconds
    /// ago still looks usable, and that failure is reported by the request that runs into it. There is
    /// no way around it without a round trip - the answer to a ping is equally out of date the moment
    /// it arrives. Recovering from a protocol desynchronization is different: there the client knows
    /// that the server is about to close the connection and has to wait for it, so `checkConnected`
    /// (which does ping) is used instead.
    try
    {
        return hasReadPendingData() || getSocketState(*socket) != SocketState::Idle;
    }
    catch (const Poco::Exception & e)
    {
        LOG_TRACE(log_wrapper.get(), "Cannot check the connection: {}", e.displayText());
        return true;
    }
}

#if USE_SSL
void Connection::sendClusterNameAndSalt()
{
    pcg64_fast rng(randomSeed());
    UInt64 rand = rng();

    salt = String(INTERSERVER_SALT_MARKER_V3) + encodeSHA256(&rand, sizeof(rand)).substr(0, 32 - INTERSERVER_SALT_MARKER_V3.size());

    writeStringBinary(cluster, *out);
    writeStringBinary(salt, *out);
}
#endif

bool Connection::ping(const ConnectionTimeouts & timeouts)
{
    try
    {
        TimeoutSetter timeout_setter(*socket, timeouts.sync_request_timeout, true);

        UInt64 pong = 0;
        writeVarUInt(Protocol::Client::Ping, *out);
        out->finishChunk();
        out->next();

        if (in->eof())
            return false;

        readVarUInt(pong, *in);

        /// Could receive late packets with progress. TODO: Maybe possible to fix.
        while (pong == Protocol::Server::Progress)
        {
            receiveProgress();

            if (in->eof())
                return false;

            readVarUInt(pong, *in);
        }

        if (pong != Protocol::Server::Pong)
            throwUnexpectedPacket(pong, "Pong", &timeout_setter);
    }
    catch (const Poco::Exception & e)
    {
        /// Explicitly disconnect since ping() can receive EndOfStream,
        /// and in this case this ping() will return false,
        /// while next ping() may return true.
        disconnect();
        LOG_TRACE(log_wrapper.get(), fmt::runtime(e.displayText()));
        return false;
    }

    return true;
}

TablesStatusResponse Connection::getTablesStatus(const ConnectionTimeouts & timeouts,
                                                 const TablesStatusRequest & request)
{
    if (!isConnected())
        connect(timeouts);

    fiu_do_on(FailPoints::receive_timeout_on_table_status_response, {
        sleepForSeconds(5);
        throw NetException(ErrorCodes::SOCKET_TIMEOUT, "Injected timeout exceeded while reading from socket ({}:{})", host, port);
    });

    /// Simulate a connection that was returned to the pool out of sync by a previous query, so that
    /// reading the table status here sees a stale packet instead of the expected response.
    fiu_do_on(FailPoints::unexpected_packet_in_table_status_response, {
        throw NetException(
            ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "Injected unexpected packet while reading table status from {}:{}", host, port);
    });

    TimeoutSetter timeout_setter(*socket, timeouts.sync_request_timeout, true);

    writeVarUInt(Protocol::Client::TablesStatusRequest, *out);

    /// Interserver secret: prove cluster-secret knowledge for this request, since
    /// `TablesStatusRequest` is sent before any query is authenticated. Mirrors the
    /// per-query hash; reuses the `salt`/`nonce` already exchanged during the Hello.
    if (server_revision >= DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_TABLES_STATUS && !cluster_secret.empty())
    {
#if USE_SSL
        std::string data(salt);
        data += std::to_string(nonce.value());
        data += cluster_secret;
        data += "TablesStatusRequest";
        /// Bind the hash to the request body so a relayed hash cannot be reused for a
        /// different set of tables (mirrors how the per-query secret hash covers the query).
        data += request.getAuthDigest();

        std::string hash = encodeSHA256(data);
        writeStringBinary(hash, *out);
#else
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                        "Inter-server secret support is disabled, because ClickHouse was built without SSL library");
#endif
    }

    request.write(*out, server_revision);
    out->finishChunk();
    out->next();

    UInt64 response_type = 0;
    readVarUInt(response_type, *in);

    if (response_type == Protocol::Server::Exception)
        receiveException()->rethrow();
    else if (response_type != Protocol::Server::TablesStatusResponse)
        throwUnexpectedPacket(response_type, "TablesStatusResponse", &timeout_setter);

    TablesStatusResponse response;
    response.read(*in, server_revision);
    return response;
}


void Connection::reconnectIfNeeded(const ConnectionTimeouts & timeouts)
{
    reconnectIfNeededImpl(timeouts, /*reconnect_allowed=*/ true);
}

void Connection::reconnectIfNeededImpl(const ConnectionTimeouts & timeouts, bool reconnect_allowed)
{
#if USE_JWT_CPP && USE_SSL
    if (jwt_provider && !jwt.empty())
    {
        if (JWTProvider::getJwtExpiry(jwt) < (Poco::Timestamp() + Poco::Timespan(30, 0)))
        {
            String new_jwt = jwt_provider->getJWT();
            if (!new_jwt.empty())
            {
                jwt = new_jwt;
                // We have a new token, so we need to reconnect.
                // The current connection is still using the old token.
                disconnect();
            }
        }
    }
#endif

    if (connected)
        return;

    /// The caller checked the query against the session of the connection that is gone now (it was
    /// closed, or the renewed token above closed it), and a new connection is another session,
    /// possibly on another server. It stays closed, for the owner to connect again and to see it.
    if (!reconnect_allowed)
        throw Exception(
            ErrorCodes::NETWORK_ERROR,
            "The connection to {} has to be established again before the query can be sent, "
            "and the query was to be sent only on the connection that already existed",
            getDescription());

    connect(timeouts);
}

void Connection::checkCanSendOverClusterSecret(const ClientInfo & client_info)
{
    if (client_info.is_restricted_replay && client_info.initial_user.empty())
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "A query replayed without its user (`ON CLUSTER`, a `Replicated` database, `BACKUP` or `RESTORE` `ON CLUSTER`) "
            "cannot be sent over the interserver secret of a cluster: it would run with full access on the receiving server");
}

void Connection::sendQuery(
    const ConnectionTimeouts & timeouts,
    const String & query,
    const NameToNameMap & query_parameters,
    const String & query_id_,
    UInt64 stage,
    Protocol::DataEncoding data_encoding_,
    const Settings * terminal_output_settings,
    const Settings * settings,
    const ClientInfo * client_info,
    bool with_pending_data,
    const std::vector<String> & external_roles,
    std::function<void(const Progress &)>)
{
    OpenTelemetry::SpanHolder span("Connection::sendQuery()", OpenTelemetry::SpanKind::CLIENT);

    /// Only an intermediate result can have rows that carry no columns: at `Complete` a result always has
    /// columns. A block of this kind in answer to any other query is malformed data.
    rows_without_columns_expected = stage != QueryProcessingStage::Complete;

    span.addAttribute("clickhouse.query_id", query_id_);
    span.addAttribute("clickhouse.query", query);
    span.addAttribute("target", [this] () { return this->getHost() + ":" + std::to_string(this->getPort()); });

    ClientInfo new_client_info;
    const auto &current_trace_context = OpenTelemetry::CurrentContext();
    if (client_info && current_trace_context.isTraceEnabled())
    {
        // use current span as the parent of remote span
        new_client_info = *client_info;
        new_client_info.client_trace_context = current_trace_context;

        client_info = &new_client_info;
    }

    reconnectIfNeededImpl(timeouts, reconnect_in_send_query_allowed);

    /// Checked before anything is sent: an older server would return the result in `Native` blocks.
    if (data_encoding_ == Protocol::DataEncoding::Formatted && server_revision < DBMS_MIN_PROTOCOL_VERSION_WITH_FORMATTED_DATA)
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Server {} with protocol revision {} does not support the formatted data encoding (the minimum revision is {})",
            getDescription(), server_revision, DBMS_MIN_PROTOCOL_VERSION_WITH_FORMATTED_DATA);
    if (terminal_output_settings && data_encoding_ != Protocol::DataEncoding::Formatted)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The terminal output settings are sent only with the formatted data encoding");
    data_encoding = data_encoding_;

    /// Query is not executed within sendQuery() function.
    ///
    /// And what this means that temporary timeout (via TimeoutSetter) is not
    /// enough, since next query can use timeout from the previous query in this case.
    socket->setReceiveTimeout(timeouts.receive_timeout);
    socket->setSendTimeout(timeouts.send_timeout);

    compression_codec = chooseNetworkCompressionCodec(settings);
    allow_gated_codecs_in_received_data = settings && (*settings)[Setting::allow_experimental_codecs_in_received_data];

    query_id = query_id_;

    /// Avoid reusing connections that had been left in the intermediate state
    /// (i.e. not all packets had been sent).
    bool completed = false;
    SCOPE_EXIT({
        if (!completed)
            disconnect();
    });

    /// Over the cluster secret a shard authenticates as `initial_user` without a password, so forward
    /// only an `initial_user` equal to the authenticated `current_user`. Skip the check when
    /// `current_user` is empty -- server-internal paths (async `Distributed` insert, buffer flush) have none.
    if (!cluster_secret.empty() && client_info && !client_info->current_user.empty()
        && client_info->initial_user != client_info->current_user)
    {
        /// A mismatch means a forged SECONDARY_QUERY impersonating another user -- including an empty
        /// initial_user, which the shard would otherwise run with full access -- so refuse it.
        throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
            "Refusing to forward a query over the cluster secret: its initial_user '{}' differs "
            "from the authenticated user '{}'.",
            client_info->initial_user, client_info->current_user);
    }

    if (!cluster_secret.empty() && client_info)
        checkCanSendOverClusterSecret(*client_info);

    writeVarUInt(Protocol::Client::Query, *out);
    writeStringBinary(query_id, *out);

    /// Client info.
    if (server_revision >= DBMS_MIN_REVISION_WITH_CLIENT_INFO)
    {
        if (client_info && !client_info->empty())
            client_info->write(*out, server_revision);
        else
            ClientInfo().write(*out, server_revision);
    }

    /// Per query settings.
    if (settings)
    {
        std::optional<Settings> modified_settings;
        const Settings * settings_to_send = settings;
        if (!settings_from_server.empty())
        {
            /// Don't send settings that we got from the server in the first place.
            modified_settings.emplace(*settings);
            for (const SettingChange & change : settings_from_server)
            {
                /// The caller relies on this value being in force for the query, and the session
                /// may hold another one by now - see `setSettingsAlwaysSent`.
                if (settings_always_sent.contains(change.name))
                    continue;

                Field value;
                if (settings->tryGet(change.name, value) && value == change.value)
                {
                    // Mark as unchanged so it's not sent.
                    modified_settings->setDefaultValue(change.name);
                    chassert(!modified_settings->isChanged(change.name));
                }
            }
            settings_to_send = &*modified_settings;
        }

        if (server_revision >= DBMS_MIN_REVISION_WITH_SETTINGS_SERIALIZED_AS_STRINGS)
        {
            settings_to_send->write(*out);
        }
        else
        {
            /// Older servers expect settings in a binary format, which is no longer supported.
            /// Only an empty list of settings can be sent: it is the same in both formats.
            if (!settings_to_send->changes().empty())
                throw Exception(
                    ErrorCodes::NOT_IMPLEMENTED,
                    "Server with protocol revision {} expects settings in the binary format, which is no longer supported "
                    "(the minimum revision to pass settings is {})",
                    server_revision,
                    DBMS_MIN_REVISION_WITH_SETTINGS_SERIALIZED_AS_STRINGS);
            Settings::writeEmpty(*out);
        }
    }
    else
        writeStringBinary("" /* empty string is a marker of the end of settings */, *out);

    String external_roles_str;
    if (server_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_EXTERNALLY_GRANTED_ROLES)
    {
        WriteBufferFromString buffer(external_roles_str);
        writeVectorBinary(external_roles, buffer);
        buffer.finalize();

        LOG_TRACE(log_wrapper.get(), "Sending external_roles with query: [{}] ({})", fmt::join(external_roles, ", "), external_roles.size());

        writeStringBinary(external_roles_str, *out);
    }

    /// Interserver secret
    if (server_revision >= DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET)
    {
        /// Hash
        if (client_info && !cluster_secret.empty())
        {
#if USE_SSL
            if (!nonce.has_value())
                throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
                    "Server {} with protocol revision {} is too old for interserver secret, the minimum is {}",
                    getDescription(), server_revision, DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V2);

            std::string hash = calculateInterserverQueryHash(
                server_revision, salt, nonce.value(), cluster_secret, query, query_id,
                client_info->initial_user, external_roles_str, client_info->current_roles);
            writeStringBinary(hash, *out);
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                            "Inter-server secret support is disabled, because ClickHouse was built without SSL library");
#endif
        }
        else
            writeStringBinary("", *out);
    }

    writeVarUInt(stage, *out);
    writeVarUInt(static_cast<bool>(compression), *out);

    if (server_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_FORMATTED_DATA)
    {
        writeVarUInt(static_cast<UInt64>(data_encoding), *out);
        /// The list is present only with the `Formatted` encoding, in the same encoding as the settings of the query.
        if (data_encoding == Protocol::DataEncoding::Formatted)
        {
            if (terminal_output_settings)
                terminal_output_settings->write(*out);
            else
                Settings::writeEmpty(*out);
        }
    }

    writeStringBinary(query, *out);

    if (server_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_PARAMETERS)
        /// Query parameters are written as custom (string-valued) fields, so a parameter whose
        /// name collides with a built-in setting (e.g. `page`, now a `Double` setting) is not
        /// parsed as that setting's type — which would throw for a non-numeric value
        /// (`--param_page=foo`) or normalize a numeric-looking string. The server reads them back
        /// with `readQueryParameters`, which SQL-unquotes the value so the original string
        /// round-trips intact.
        writeQueryParameters(query_parameters, *out);

    resetQueryBuffers();

    out->finishChunk();

    /// Send empty block which means end of data.
    if (!with_pending_data)
    {
        sendData(Block(), "", false);
        out->next();
    }

    completed = true;
}


void Connection::resetQueryBuffers()
{
    maybe_compressed_in.reset();
    if (maybe_compressed_out && maybe_compressed_out != out)
        maybe_compressed_out->finalize();
    maybe_compressed_out.reset();
    block_in.reset();
    block_logs_in.reset();
    block_profile_events_in.reset();
    block_out.reset();
}


void Connection::releaseQueryBuffers() noexcept
{
    /// Data still buffered is flushed by the next `sendQuery`.
    if (maybe_compressed_out && maybe_compressed_out != out && maybe_compressed_out->offset())
        return;
    resetQueryBuffers();
}


void Connection::sendQueryPlan(const QueryPlan & query_plan)
{
    /// Check before anything is written, so that an error does not leave a part of a packet in the buffer.
    if (query_plan.isSerialized())
    {
        /// The parallel replicas that cannot read the cached data are excluded before the query is sent (see
        /// `RemoteQueryExecutor`), so this is for any other path that sends a cached plan.
        const auto choice = query_plan.getSerializedChoice();
        if (!server_query_plan_serialization_capabilities.supports(choice))
            throw Exception(ErrorCodes::NOT_IMPLEMENTED,
                "The query plan is serialized with version {} and format {}, but the server {} supports {}",
                choice.version, static_cast<UInt64>(choice.format), getDescription(),
                server_query_plan_serialization_capabilities.toString());

        writeVarUInt(Protocol::Client::QueryPlan, *out);
        auto serialized_data = query_plan.getSerializedData();
        out->write(serialized_data.data(), serialized_data.size());
    }
    else
    {
        const auto choice = chooseQueryPlanSerialization(server_query_plan_serialization_capabilities);
        writeVarUInt(Protocol::Client::QueryPlan, *out);
        query_plan.serialize(*out, choice);
    }
}

void Connection::sendCancel()
{
    /// If we already disconnected.
    if (!out)
        throw Exception(ErrorCodes::NETWORK_ERROR, "Connection to {} terminated", getDescription());

    writeVarUInt(Protocol::Client::Cancel, *out);
    out->finishChunk();
    out->next();
}

void Connection::sendCancelNoWait()
{
    if (!out || !socket)
        return;

    if (!socket->poll(0, Poco::Net::Socket::SELECT_WRITE))
    {
        LOG_DEBUG(log_wrapper.get(), "Did not send Cancel to {}: the socket is not writable", getDescription());
        return;
    }

    /// A few bytes written to a writable socket do not wait.
    out->setAsyncCallback({});
    SCOPE_EXIT(out->setAsyncCallback(async_callback));
    sendCancel();
}


void Connection::initMaybeCompressedOutput()
{
    if (!maybe_compressed_out)
    {
        if (compression == Protocol::Compression::Enable)
            maybe_compressed_out = std::make_unique<CompressedWriteBuffer>(*out, compression_codec);
        else
            maybe_compressed_out = out;
    }
}

void Connection::sendFormattedData(std::string_view data)
{
    while (!data.empty())
    {
        const size_t size = std::min<size_t>(data.size(), DBMS_MAX_FORMATTED_DATA_PACKET_SIZE);
        sendFormattedDataPacket(data.substr(0, size));
        data.remove_prefix(size);
    }
}

void Connection::sendEndOfFormattedData()
{
    sendFormattedDataPacket({});
}

void Connection::sendFormattedDataPacket(std::string_view data)
{
    initMaybeCompressedOutput();

    writeVarUInt(Protocol::Client::FormattedData, *out);

    size_t prev_bytes = out->count();

    /// The compressed frames end with the packet, like those of a `Data` packet.
    writeStringBinary(data, *maybe_compressed_out);
    if (maybe_compressed_out != out)
        maybe_compressed_out->next();
    /// Like the `Data` packets of an `INSERT`, the packets of the data are one chunk, ended by the empty packet.
    if (data.empty())
        out->finishChunk();
    out->next();

    if (throttler)
        throttler->throttle(out->count() - prev_bytes);
}

void Connection::sendData(const Block & block, const String & name, bool scalar)
{
    if (!block_out)
    {
        initMaybeCompressedOutput();

        block_out = std::make_unique<NativeWriter>(*maybe_compressed_out, server_revision, std::make_shared<const Block>(block.cloneEmpty()), optionalFormatSettings());
    }

    if (scalar)
        writeVarUInt(Protocol::Client::Scalar, *out);
    else
        writeVarUInt(Protocol::Client::Data, *out);
    writeStringBinary(name, *out);

    size_t prev_bytes = out->count();

    block_out->write(block);
    if (maybe_compressed_out != out)
        maybe_compressed_out->next();
    if (block.empty())
        out->finishChunk();
    out->next();

    if (throttler)
        throttler->throttle(out->count() - prev_bytes);
}

void Connection::sendClusterFunctionReadTaskResponse(const ClusterFunctionReadTaskResponse & response)
{
    writeVarUInt(Protocol::Client::ReadTaskResponse, *out);
    response.serialize(*out, worker_cluster_function_protocol_version);
    out->finishChunk();
    out->next();
}


void Connection::sendMergeTreeReadTaskResponse(const ParallelReadResponse & response)
{
    writeVarUInt(Protocol::Client::MergeTreeReadTaskResponse, *out);
    response.serialize(*out, server_parallel_replicas_protocol_version, server_revision);
    out->finishChunk();
    out->next();
}

void Connection::sendMergeTreeAllRangesAnnouncementResponse(const InitialAllRangesAnnouncementResponse & response)
{
    /// Skip if the remote replica doesn't speak the new protocol.
    if (server_parallel_replicas_protocol_version < DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_ANNOUNCEMENT_RESPONSE)
        return;

    writeVarUInt(Protocol::Client::MergeTreeAllRangesAnnouncementResponse, *out);
    response.serialize(*out, server_parallel_replicas_protocol_version, server_revision);
    out->finishChunk();
    out->next();
}

void Connection::sendDataflowStatistics(const ParallelReplicasDataflowStatistics & statistics)
{
    if (server_parallel_replicas_protocol_version < DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_DATAFLOW_STATISTICS)
        return;

    writeVarUInt(Protocol::Client::DataflowStatistics, *out);
    statistics.serialize(*out);
    /// Flushed with the external tables that follow.
    out->finishChunk();
}

void Connection::sendPreparedData(ReadBuffer & input, size_t size, const String & name)
{
    /// NOTE 'Throttler' is not used in this method (could use, but it's not important right now).

    if (input.eof())
        throw Exception(ErrorCodes::EMPTY_DATA_PASSED, "Buffer is empty (some kind of corruption)");

    writeVarUInt(Protocol::Client::Data, *out);
    writeStringBinary(name, *out);

    if (0 == size)
        copyData(input, *out);
    else
        copyData(input, *out, size);

    out->finishChunk();
    out->next();
}


void Connection::sendScalarsData(Scalars & data)
{
    /// Avoid sending scalars to old servers. Note that this isn't a full fix. We didn't introduce a
    /// dedicated revision after introducing scalars, so this will still break some versions with
    /// revision 54428.
    if (server_revision < DBMS_MIN_REVISION_WITH_SCALARS)
        return;

    if (data.empty())
        return;

    Stopwatch watch;
    size_t out_bytes = out ? out->count() : 0;
    size_t maybe_compressed_out_bytes = maybe_compressed_out ? maybe_compressed_out->count() : 0;
    size_t rows = 0;

    CurrentMetrics::Increment metric_increment{CurrentMetrics::SendScalars};

    for (auto & elem : data)
    {
        rows += elem.second.rows();
        sendData(elem.second, elem.first, true /* scalar */);
    }

    out->finishChunk();

    out_bytes = out->count() - out_bytes;
    maybe_compressed_out_bytes = maybe_compressed_out->count() - maybe_compressed_out_bytes;
    double elapsed = watch.elapsedSeconds();

    if (compression == Protocol::Compression::Enable)
        LOG_DEBUG(log_wrapper.get(),
            "Sent data for {} scalars, total {} rows in {:.3f} sec., {} rows/sec., {} ({}/sec.), compressed {:.3f} times to {} ({}/sec.)",
            data.size(), rows, elapsed,
            static_cast<size_t>(static_cast<double>(rows) / watch.elapsedSeconds()),
            ReadableSize(maybe_compressed_out_bytes),
            ReadableSize(static_cast<double>(maybe_compressed_out_bytes) / watch.elapsedSeconds()),
            static_cast<double>(maybe_compressed_out_bytes) / static_cast<double>(out_bytes),
            ReadableSize(out_bytes),
            ReadableSize(static_cast<double>(out_bytes) / watch.elapsedSeconds()));
    else
        LOG_DEBUG(log_wrapper.get(),
            "Sent data for {} scalars, total {} rows in {:.3f} sec., {} rows/sec., {} ({}/sec.), no compression.",
            data.size(), rows, elapsed,
            static_cast<size_t>(static_cast<double>(rows) / watch.elapsedSeconds()),
            ReadableSize(maybe_compressed_out_bytes),
            ReadableSize(static_cast<double>(maybe_compressed_out_bytes) / watch.elapsedSeconds()));
}

namespace
{
/// Sink which sends data for external table.
class ExternalTableDataSink : public ISink
{
public:
    using OnCancell = std::function<void()>;

    ExternalTableDataSink(SharedHeader header, Connection & connection_, ExternalTableData & table_data_, OnCancell callback)
            : ISink(std::move(header)), connection(connection_), table_data(table_data_),
              on_cancell(std::move(callback))
    {}

    String getName() const override { return "ExternalTableSink"; }

    size_t getNumReadRows() const { return num_rows; }

protected:
    void consume(Chunk chunk) override
    {
        if (table_data.is_cancelled)
        {
            on_cancell();
            return;
        }

        num_rows += chunk.getNumRows();

        auto block = getPort().getHeader().cloneWithColumns(chunk.detachColumns());
        connection.sendData(block, table_data.table_name, /*scalar=*/ false);
    }

private:
    Connection & connection;
    ExternalTableData & table_data;
    OnCancell on_cancell;
    size_t num_rows = 0;
};
}

void Connection::sendExternalTablesData(ExternalTablesData & data)
{
    if (data.empty())
    {
        /// Send empty block, which means end of data transfer.
        sendData(Block(), "", false);
        return;
    }

    Stopwatch watch;
    size_t out_bytes = out ? out->count() : 0;
    size_t maybe_compressed_out_bytes = maybe_compressed_out ? maybe_compressed_out->count() : 0;
    size_t rows = 0;

    CurrentMetrics::Increment metric_increment{CurrentMetrics::SendExternalTables};

    for (auto & elem : data)
    {
        CompletedPipelineExecutor * executor = nullptr;
        auto on_cancel = [& executor]() { executor->cancel(); };

        if (!elem->pipe)
            elem->pipe = elem->creating_pipe_callback();

        QueryPipelineBuilder pipeline = std::move(*elem->pipe);
        elem->pipe = nullptr;
        pipeline.resize(1);
        auto sink = std::make_shared<ExternalTableDataSink>(pipeline.getSharedHeader(), *this, *elem, std::move(on_cancel));
        pipeline.setSinks([&](const SharedHeader &, QueryPipelineBuilder::StreamType type) -> ProcessorPtr
        {
            if (type != QueryPipelineBuilder::StreamType::Main)
                return nullptr;
            return sink;
        });
        auto query_pipeline = QueryPipelineBuilder::getPipeline(std::move(pipeline));
        query_pipeline.setNumThreads(1);
        query_pipeline.setConcurrencyControl(false);
        query_pipeline.disableReadProgress();
        CompletedPipelineExecutor completed_executor(query_pipeline);
        executor = &completed_executor;
        completed_executor.execute();

        auto read_rows = sink->getNumReadRows();
        rows += read_rows;

        /// If table is empty, send empty block with name.
        if (read_rows == 0)
            sendData(sink->getPort().getHeader(), elem->table_name, false);
    }

    /// Send empty block, which means end of data transfer.
    sendData(Block(), "", false);

    out_bytes = out->count() - out_bytes;
    maybe_compressed_out_bytes = maybe_compressed_out->count() - maybe_compressed_out_bytes;
    double elapsed = watch.elapsedSeconds();

    if (compression == Protocol::Compression::Enable)
        LOG_DEBUG(log_wrapper.get(),
            "Sent data for {} external tables, total {} rows in {:.3f} sec., {} rows/sec., {} ({}/sec.), compressed {:.3f} times to {} ({}/sec.)",
            data.size(), rows, elapsed,
            static_cast<size_t>(static_cast<double>(rows) / watch.elapsedSeconds()),
            ReadableSize(maybe_compressed_out_bytes),
            ReadableSize(static_cast<double>(maybe_compressed_out_bytes) / watch.elapsedSeconds()),
            static_cast<double>(maybe_compressed_out_bytes) / static_cast<double>(out_bytes),
            ReadableSize(out_bytes),
            ReadableSize(static_cast<double>(out_bytes) / watch.elapsedSeconds()));
    else
        LOG_DEBUG(log_wrapper.get(),
            "Sent data for {} external tables, total {} rows in {:.3f} sec., {} rows/sec., {} ({}/sec.), no compression.",
            data.size(), rows, elapsed,
            static_cast<size_t>(static_cast<double>(rows) / watch.elapsedSeconds()),
            ReadableSize(maybe_compressed_out_bytes),
            ReadableSize(static_cast<double>(maybe_compressed_out_bytes) / watch.elapsedSeconds()));
}

std::optional<Poco::Net::SocketAddress> Connection::getResolvedAddress() const
{
    return current_resolved_address;
}


bool Connection::poll(size_t timeout_microseconds)
{
    /// The type of the next packet is already read by `checkPacket`. Its body may be empty (e.g. `EndOfStream`),
    /// so the socket may have nothing more to read, but the packet is there to be received.
    if (last_input_packet_type.has_value())
        return true;

    ensureConnected();
    return in->poll(timeout_microseconds);
}


bool Connection::hasReadPendingData() const
{
    if (!in)
        return false;
    return last_input_packet_type.has_value() || in->hasBufferedData();
}


std::optional<UInt64> Connection::checkPacket(size_t timeout_microseconds)
{
    if (last_input_packet_type.has_value())
        return last_input_packet_type;

    if (hasReadPendingData() || poll(timeout_microseconds))
    {
        UInt64 packet_type = 0;
        readVarUInt(packet_type, *in);

        last_input_packet_type.emplace(packet_type);
        return last_input_packet_type;
    }

    return {};
}


UInt64 Connection::receivePacketType()
{
    /// Have we already read packet type?
    if (last_input_packet_type)
        return *last_input_packet_type;

    ensureConnected();

    UInt64 type = 0;
    readVarUInt(type, *in);
    return last_input_packet_type.emplace(type);
}

void Connection::ensureConnected() const
{
    /// We are trying to send something to already disconnected connection,
    /// this means that we continue using Connection after exception.
    if (!in)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Connection to {} is terminated", getDescription());
}

Packet Connection::receivePacket()
{
    try
    {
        ensureConnected();

        Packet res;

        /// Have we already read packet type?
        if (last_input_packet_type)
        {
            res.type = *last_input_packet_type;
            last_input_packet_type.reset();
        }
        else
        {
            readVarUInt(res.type, *in);
        }

        /// A packet of the other encoding is a violation of the protocol: the packets are not read as something they are not.
        const bool formatted_packet = res.type == Protocol::Server::ResultFormat || res.type == Protocol::Server::FormattedData
            || res.type == Protocol::Server::FormattedDataRequest;
        const bool native_result_packet
            = res.type == Protocol::Server::Data || res.type == Protocol::Server::Totals || res.type == Protocol::Server::Extremes;
        if ((formatted_packet && data_encoding != Protocol::DataEncoding::Formatted)
            || (native_result_packet && data_encoding != Protocol::DataEncoding::Native))
            throw Exception(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER, "Unexpected packet {} from server {} for a query with the {} data encoding",
                Protocol::Server::toString(res.type), getDescription(),
                data_encoding == Protocol::DataEncoding::Formatted ? "Formatted" : "Native");

        switch (res.type)
        {
            case Protocol::Server::Data:
            case Protocol::Server::Totals:
            case Protocol::Server::Extremes:
                res.block = receiveData();
                return res;

            case Protocol::Server::ResultFormat:
                /// Capped and sanitized like the other strings of the server: the client shows them in the terminal.
                readStringBinary(res.result_format, *in, DBMS_MAX_HELLO_STRING_SIZE);
                sanitizeUntrustedServerString(res.result_format);
                readStringBinary(res.result_content_type, *in, DBMS_MAX_HELLO_STRING_SIZE);
                sanitizeUntrustedServerString(res.result_content_type);
                return res;

            case Protocol::Server::FormattedData:
                res.formatted_data = receiveFormattedData();
                return res;

            case Protocol::Server::FormattedDataRequest:
                return res;

            case Protocol::Server::Exception:
                res.exception = receiveException();
                return res;

            case Protocol::Server::Progress:
                res.progress = receiveProgress();
                return res;

            case Protocol::Server::ProfileInfo:
                res.profile_info = receiveProfileInfo();
                return res;

            case Protocol::Server::Log:
                res.block = receiveLogData();
                return res;

            case Protocol::Server::TableColumns:
                res.columns_description = receiveTableColumns();
                return res;

            case Protocol::Server::EndOfStream:
                return res;

            case Protocol::Server::PartUUIDs:
            {
                // allow_experimental_query_deduplication is no longer supported, but an old server
                // may still send this packet. Skip the obsolete, peer-controlled payload without
                // materializing it (do not resize a vector to a peer-chosen size).
                UInt64 num_part_uuids = 0;
                readVarUInt(num_part_uuids, *in);
                /// The count comes from the server and is only used to skip the payload, but it
                /// still decides how much the client reads from the socket, so keep it realistic.
                static constexpr UInt64 max_part_uuids = 1000000;
                if (num_part_uuids > max_part_uuids)
                    throw Exception(ErrorCodes::TOO_LARGE_ARRAY_SIZE, "Too large array size (maximum: {})", max_part_uuids);
                in->ignore(num_part_uuids * sizeof(UUID));
                return res;
            }
            case Protocol::Server::ReadTaskRequest:
                return res;

            case Protocol::Server::MergeTreeAllRangesAnnouncement:
                res.announcement = receiveInitialParallelReadAnnouncement();
                return res;

            case Protocol::Server::MergeTreeReadTaskRequest:
                res.request = receiveParallelReadRequest();
                return res;

            case Protocol::Server::ProfileEvents:
                res.block = receiveProfileEvents();
                return res;

            case Protocol::Server::TimezoneUpdate:
                /// Same cap + control-char sanitization as the handshake read; the field
                /// reaches the client's terminal via the time-zone warning path.
                readStringBinary(server_timezone, *in, DBMS_MAX_HELLO_STRING_SIZE);
                sanitizeUntrustedServerString(server_timezone);
                res.server_timezone = server_timezone;
                return res;

            default:
                /// In unknown state, disconnect - to not leave unsynchronised connection.
                throw Exception(ErrorCodes::UNKNOWN_PACKET_FROM_SERVER, "Unknown packet {} from server {}",
                    toString(res.type), getDescription());
        }
    }
    catch (Exception & e)
    {
        disconnect();

        /// This is to consider ATTEMPT_TO_READ_AFTER_EOF as a remote exception.
        e.setRemoteException();

        /// Add server address to exception message, if need.
        if (e.code() != ErrorCodes::UNKNOWN_PACKET_FROM_SERVER)
            e.addMessage("while receiving packet from " + getDescription(true));

        throw;
    }
    catch (...)
    {
        disconnect();
        throw;
    }
}


Block Connection::receiveData()
{
    initBlockInput();
    return receiveDataImpl(*block_in);
}


StringWithMemoryTracking Connection::receiveFormattedData()
{
    initMaybeCompressedInput();

    size_t prev_bytes = in->count();

    UInt64 size = 0;
    readVarUInt(size, *maybe_compressed_in);
    if (size == 0 || size > DBMS_MAX_FORMATTED_DATA_PACKET_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Invalid size of a FormattedData packet: {} (expected from 1 to {})",
            size, DBMS_MAX_FORMATTED_DATA_PACKET_SIZE);

    StringWithMemoryTracking data;
    data.resize(size);
    maybe_compressed_in->readStrict(data.data(), size);

    if (throttler)
        throttler->throttle(in->count() - prev_bytes);

    return data;
}


Block Connection::receiveLogData()
{
    initBlockLogsInput();
    return receiveDataImpl(*block_logs_in);
}


Block Connection::receiveDataImpl(NativeReader & reader)
{
    String external_table_name;
    readStringBinary(external_table_name, *in);

    size_t prev_bytes = in->count();

    /// Read one block from network.
    Block res = reader.read();

    if (throttler)
        throttler->throttle(in->count() - prev_bytes);

    return res;
}


Block Connection::receiveProfileEvents()
{
    initBlockProfileEventsInput();
    Block block = receiveDataImpl(*block_profile_events_in);

    /// The servers before this revision report the counters in another form (total values instead of
    /// increments, in a block of another structure), which nothing reads: what they have sent is skipped.
    if (server_revision < DBMS_MIN_PROTOCOL_VERSION_WITH_INCREMENTAL_PROFILE_EVENTS)
        return ProfileEvents::getSampleBlock();

    /// The structure of the block is chosen by the server, and the consumers of the packet rely on it.
    ProfileEvents::checkBlockStructure(block);
    return block;
}


void Connection::initInputBuffers()
{
}


void Connection::initMaybeCompressedInput()
{
    if (!maybe_compressed_in)
    {
        if (compression == Protocol::Compression::Enable)
        {
            // Different codecs in this case are the default (e.g. LZ4) and codec NONE to skip compression in case of ColumnBLOB.
            auto compressed_in = std::make_shared<CompressedReadBuffer>(*in, /*allow_different_codec=*/true);
            /// A server sends only generally available codecs, see `chooseNetworkCompressionCodec`.
            if (!allow_gated_codecs_in_received_data)
                compressed_in->refuseGatedCodecs();
            maybe_compressed_in = std::move(compressed_in);
        }
        else
            maybe_compressed_in = in;
    }
}


void Connection::initBlockInput()
{
    if (!block_in)
    {
        initMaybeCompressedInput();
        /// The server may send marshalled result blocks; their consumers convert them back.
        block_in = std::make_unique<NativeReader>(
            *maybe_compressed_in, server_revision, optionalFormatSettings(), ISerialization::KindSet::all());
        block_in->setAllowRowsWithoutColumns(rows_without_columns_expected);
    }
}


void Connection::initBlockLogsInput()
{
    if (!block_logs_in)
    {
        ReadBuffer * logs_buf = in.get();
        if (server_revision >= DBMS_MIN_REVISION_WITH_COMPRESSED_LOGS_PROFILE_EVENTS_COLUMNS)
        {
            initMaybeCompressedInput();
            logs_buf = maybe_compressed_in.get();
        }

        /// Have to return superset of SystemLogsQueue::getSampleBlock() columns
        block_logs_in = std::make_unique<NativeReader>(*logs_buf, server_revision, optionalFormatSettings());
    }
}


void Connection::initBlockProfileEventsInput()
{
    if (!block_profile_events_in)
    {
        ReadBuffer * profile_events_buf = in.get();
        if (server_revision >= DBMS_MIN_REVISION_WITH_COMPRESSED_LOGS_PROFILE_EVENTS_COLUMNS)
        {
            initMaybeCompressedInput();
            profile_events_buf = maybe_compressed_in.get();
        }

        block_profile_events_in = std::make_unique<NativeReader>(*profile_events_buf, server_revision, optionalFormatSettings());
    }
}


void Connection::setDescription()
{
    auto resolved_address = getResolvedAddress();
    description = host + ":" + toString(port);

    full_description = description;

    if (resolved_address)
    {
        auto ip_address = resolved_address->host().toString();
        if (host != ip_address)
            full_description += ", " + ip_address;
    }

    if (const auto * socket_ = getSocket())
    {
        full_description += ", local address: ";
        full_description += socket_->address().toString();
    }
}


std::unique_ptr<Exception> Connection::receiveException() const
{
    return std::make_unique<Exception>(readException(*in, "Received from " + getDescription(), true /* remote */));
}


String Connection::receiveTableColumns()
{
    ReadBuffer * columns_buf = in.get();
    if (server_revision >= DBMS_MIN_REVISION_WITH_COMPRESSED_LOGS_PROFILE_EVENTS_COLUMNS)
    {
        initMaybeCompressedInput();
        columns_buf = maybe_compressed_in.get();
    }

    String table_name_ignored;
    readStringBinary(table_name_ignored, *columns_buf);

    String columns;
    readStringBinary(columns, *columns_buf);
    return columns;
}


Progress Connection::receiveProgress() const
{
    Progress progress;
    progress.read(*in, server_revision);
    return progress;
}


ProfileInfo Connection::receiveProfileInfo() const
{
    ProfileInfo profile_info;
    profile_info.read(*in, server_revision);
    return profile_info;
}

ParallelReadRequest Connection::receiveParallelReadRequest() const
{
    auto request = ParallelReadRequest::deserialize(*in, server_parallel_replicas_protocol_version);
    /// `server_*` here is the FOLLOWER as seen from the initiator (we are the client of that
    /// connection). Stash it on the request so the coordinator can recognise old followers and
    /// degrade gracefully (instead of throwing on an unknown stream).
    request.replica_protocol_version = server_parallel_replicas_protocol_version;
    return request;
}

InitialAllRangesAnnouncement Connection::receiveInitialParallelReadAnnouncement() const
{
    auto announcement = InitialAllRangesAnnouncement::deserialize(*in, server_parallel_replicas_protocol_version);
    announcement.replica_protocol_version = server_parallel_replicas_protocol_version;
    return announcement;
}


void Connection::throwUnexpectedPacket(UInt64 packet_type, const char * expected, TimeoutSetter * timeout_setter)
{
    /// Reset timeout_setter before disconnect, because after disconnect socket will be invalid.
    if (timeout_setter)
        timeout_setter->reset();

    /// Close connection, to avoid leaving it in an unsynchronised state.
    disconnect();

    throw NetException(ErrorCodes::UNEXPECTED_PACKET_FROM_SERVER,
            "Unexpected packet from server {} (expected {}, got {})",
                       getDescription(), expected, Protocol::Server::toString(packet_type));
}

ServerConnectionPtr Connection::createConnection(const ConnectionParameters & parameters, ContextPtr)
{
    auto connection = std::make_unique<Connection>(
        parameters.host,
        parameters.port,
        parameters.default_database,
        parameters.user,
        parameters.password,
        parameters.proto_send_chunked,
        parameters.proto_recv_chunked,
        parameters.ssh_private_key,
        parameters.jwt,
        parameters.quota_key,
        "", /* cluster */
        "", /* cluster_secret */
        std::string(DEFAULT_CLIENT_NAME),
        parameters.compression,
        parameters.security,
        parameters.tls_sni_override,
        parameters.bind_host
#if USE_JWT_CPP && USE_SSL
        , parameters.jwt_provider
#endif
        );

    if (parameters.preferred_address)
        connection->setPreferredAddress(*parameters.preferred_address);

    if (parameters.adopted_socket)
    {
        chassert(parameters.preferred_address.has_value());
        connection->setAdoptedSocket(*parameters.preferred_address, *parameters.adopted_socket);
    }

    return connection;
}

void Connection::setFormatSettings(const FormatSettings & settings)
{
    format_settings = std::make_shared<const FormatSettings>(settings);
}

std::optional<FormatSettings> Connection::optionalFormatSettings() const
{
    if (format_settings)
        return *format_settings;
    return std::nullopt;
}

}
