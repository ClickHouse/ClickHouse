#include <Storages/ObjectStorage/HDFS/Client/RPC.h>
#include <Storages/ObjectStorage/HDFS/Client/DataTransfer.h>

#include <Common/Base64.h>
#include <Common/DNSResolver.h>
#include <Common/Hex.h>
#include <Common/MD5.h>
#include <Common/NetException.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/thread_local_rng.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/ReadHelpers.h>
#include <IO/SocketPeerClosed.h>
#include <IO/WriteBufferFromPocoSocket.h>
#include <IO/WriteHelpers.h>
#include <base/sleep.h>
#include <base/unaligned.h>

#include <Poco/Net/DNS.h>
#include <Poco/Net/HTTPAuthenticationParams.h>
#include <Poco/RandomStream.h>
#include <Poco/Net/StreamSocket.h>
#include <Poco/String.h>

#include <boost/algorithm/string/replace.hpp>
#include <boost/algorithm/string/split.hpp>

#include <atomic>
#include <functional>
#include <random>
#include <utility>

#include "config.h"

#if USE_SSL
#    include <Storages/ObjectStorage/HDFS/Client/KerberosSASL.h>
#    include <Common/Kerberos/GSSKerberosContext.h>
#endif


/// Hadoop IPC: `org.apache.hadoop.ipc.Client`, `ProtobufRpcEngine2` and `SaslRpcClient` in Hadoop.
/// The messages: `RpcHeader.proto`, `IpcConnectionContext.proto`, `ProtobufRpcEngine2.proto` and `Security.proto`.
namespace DB
{

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int HDFS_ERROR;
    extern const int NETWORK_ERROR;
    extern const int INCORRECT_DATA;
    extern const int KERBEROS_ERROR;
    extern const int SUPPORT_IS_DISABLED;
}

namespace HDFS
{

RemoteException::RemoteException(const String & class_name_, const String & server_message, const String & context)
    : Exception(ErrorCodes::HDFS_ERROR, "{}: {}: {}", context, class_name_, server_message)
    , class_name(class_name_)
{
}

bool RemoteException::is(std::string_view simple_name) const
{
    std::string_view name = class_name;
    if (auto pos = name.rfind('.'); pos != std::string_view::npos)
        name = name.substr(pos + 1);
    return name == simple_name;
}

ConnectionException::ConnectionException(const String & message)
    : Exception(ErrorCodes::NETWORK_ERROR, "{}", message)
{
}


namespace
{

/// The magic bytes, the version of the protocol and the service class of the connection header.
/// The same as `RpcConstants.HEADER`, `RpcConstants.CURRENT_VERSION` and `Server.AuthProtocol` in Hadoop.
constexpr char RPC_HEADER_MAGIC[] = {'h', 'r', 'p', 'c'};
constexpr UInt8 RPC_VERSION = 9;
constexpr UInt8 AUTH_PROTOCOL_NONE = 0;
constexpr UInt8 AUTH_PROTOCOL_SASL = 0xDF;

/// The special call ids.
/// The same as `RpcConstants.CONNECTION_CONTEXT_CALL_ID` and `Server.AuthProtocol.SASL` in Hadoop.
constexpr Int32 CONNECTION_CONTEXT_CALL_ID = -3;
constexpr Int32 SASL_CALL_ID = -33;

/// `RpcKindProto.RPC_PROTOCOL_BUFFER` of `RpcHeader.proto`.
constexpr UInt64 RPC_PROTOCOL_BUFFER = 2;

/// The limit of `ipc.maximum.response.length` in Hadoop.
constexpr size_t MAX_RESPONSE_SIZE = 128 * 1024 * 1024;

/// The most SASL methods accepted in one negotiation message.
constexpr size_t MAX_SASL_AUTHS = 16;

/// `RpcSaslProto.SaslState` of `RpcHeader.proto`.
enum class SaslState : UInt8
{
    Success = 0,
    Negotiate = 1,
    Initiate = 2,
    Challenge = 3,
    Response = 4,
    Wrap = 5,
};

/// `RpcSaslProto.SaslAuth`. The server compares the method chosen by the client with the offered ones as messages,
/// so the optional fields are sent back as they were received, even if they are empty.
/// The message is in `RpcHeader.proto`.
struct SaslAuth
{
    String method;
    String mechanism;
    std::optional<String> protocol;
    std::optional<String> server_id;
    std::optional<String> challenge;

    void parse(std::string_view data)
    {
        MessageReader reader(data);
        while (reader.next())
        {
            switch (reader.field())
            {
                case 1: method = reader.string(); break; /// method
                case 2: mechanism = reader.string(); break; /// mechanism
                case 3: protocol = reader.string(); break; /// protocol
                case 4: server_id = reader.string(); break; /// serverId
                case 5: challenge = reader.string(); break; /// challenge
                default: reader.skip();
            }
        }
    }

    void serialize(ProtobufWireWriter & writer) const
    {
        writer.writeBytes(1, method); /// method
        writer.writeBytes(2, mechanism); /// mechanism
        if (protocol)
            writer.writeBytes(3, *protocol); /// protocol
        if (server_id)
            writer.writeBytes(4, *server_id); /// serverId
    }
};

/// `RpcSaslProto` of `RpcHeader.proto`.
struct SaslMessage
{
    SaslState state = SaslState::Negotiate;
    std::optional<String> token;
    VectorWithMemoryTracking<SaslAuth> auths;

    void parse(std::string_view data)
    {
        MessageReader reader(data);
        while (reader.next())
        {
            switch (reader.field())
            {
                case 2: /// state
                {
                    UInt64 value = reader.varint();
                    if (value > 5)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "Unknown SASL state {} from HDFS", value);
                    state = static_cast<SaslState>(value);
                    break;
                }
                case 3: token = reader.string(); break; /// token
                case 4: /// auths: SaslAuth
                {
                    /// Hadoop offers a few methods (`TOKEN`, `KERBEROS`, `SIMPLE`); a frame of many tiny entries must
                    /// not make millions of objects.
                    if (auths.size() >= MAX_SASL_AUTHS)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "HDFS offered more than {} SASL authentication methods", MAX_SASL_AUTHS);
                    auths.emplace_back().parse(reader.bytes());
                    break;
                }
                default: reader.skip();
            }
        }
    }

    [[nodiscard]] String serialize() const
    {
        String result;
        ProtobufWireWriter writer(result);
        writer.writeVarint(2, static_cast<UInt64>(state)); /// state
        if (token)
            writer.writeBytes(3, *token); /// token
        for (const auto & auth : auths)
            writeMessage(writer, 4, [&](ProtobufWireWriter & w) { auth.serialize(w); }); /// auths: SaslAuth
        return result;
    }
};

/// The id of the process for the servers, and the ids of the calls. The servers keep the responses of some
/// non-idempotent calls by these ids to detect the retries, so the ids are never reused in a process.
/// Random bytes from the random device of the system.
String randomBytes(size_t size)
{
    String result(size, '\0');
    Poco::RandomInputStream random;
    random.read(result.data(), static_cast<std::streamsize>(size));
    return result;
}

/// The same as `ClientId.getClientId` in Hadoop: 16 random bytes.
const String & getClientId()
{
    static const String client_id = randomBytes(16);
    return client_id;
}

/// `RpcRequestHeaderProto` of `RpcHeader.proto`.
String serializeRequestHeader(Int32 call_id, Int32 retry_count = -1)
{
    String result;
    ProtobufWireWriter writer(result);
    writer.writeVarint(1, RPC_PROTOCOL_BUFFER); /// rpcKind
    writer.writeVarint(2, 0); /// rpcOp: RPC_FINAL_PACKET
    writer.writeSignedVarint(3, call_id); /// callId
    writer.writeBytes(4, getClientId()); /// clientId
    writer.writeSignedVarint(5, retry_count); /// retryCount
    return result;
}

/// A mechanism of SASL on the client side.
class SaslMechanism
{
public:
    virtual ~SaslMechanism() = default;
    /// Processes a challenge from the server and returns the response.
    virtual String evaluate(std::string_view challenge) = 0;
    /// Whether the exchange is finished and the server is authenticated.
    [[nodiscard]] virtual bool isComplete() const = 0;
};

/// `DIGEST-MD5` with the `auth` quality of protection: https://www.rfc-editor.org/rfc/rfc2831
/// The user name and the password are the encoded identifier and password of a token, as in Hadoop.
/// See `SaslRpcClient.SaslClientCallbackHandler` and `SaslRpcServer.encodeIdentifier` in Hadoop.
class DigestMD5Mechanism : public SaslMechanism
{
public:
    DigestMD5Mechanism(const Token & token, const String & protocol, const String & server_id)
        : user(base64Encode(token.identifier))
        , password(base64Encode(token.password))
        , digest_uri(protocol + "/" + server_id)
    {
    }

    String evaluate(std::string_view challenge) override
    {
        /// The second challenge is `rspauth=...`, the proof that the server knows the password, which needs no response.
        if (responded)
        {
            if (challenge != "rspauth=" + expected_rspauth)
                throw Exception(ErrorCodes::HDFS_ERROR, "The HDFS server failed the DIGEST-MD5 authentication: invalid rspauth");
            complete = true;
            return {};
        }
        responded = true;

        /// The same syntax of the directives as in the HTTP digest authentication.
        const Poco::Net::HTTPAuthenticationParams directives{String(challenge)};
        const String realm = directives.get("realm", "");
        const String nonce = directives.get("nonce", "");
        const String qop = directives.get("qop", "auth");
        if (nonce.empty())
            throw Exception(ErrorCodes::INCORRECT_DATA, "The DIGEST-MD5 challenge from HDFS has no nonce");
        VectorWithMemoryTracking<String> qops;
        boost::split(qops, qop, [](char c) { return c == ','; });
        if (std::find(qops.begin(), qops.end(), "auth") == qops.end())
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                "The HDFS server requires the quality of protection '{}' of DIGEST-MD5, but only 'auth' is supported", qop);

        const String cnonce = base64Encode(randomBytes(16));
        const String nc = "00000001";

        String a1 = encodeMD5(user + ":" + realm + ":" + password);
        a1 += ":" + nonce + ":" + cnonce;
        const String ha1 = md5Hex(a1);
        const String ha2 = md5Hex("AUTHENTICATE:" + digest_uri);
        const String response = md5Hex(ha1 + ":" + nonce + ":" + nc + ":" + cnonce + ":auth:" + ha2);
        /// The same with the A2 without `AUTHENTICATE`, RFC 2831, 2.1.3.
        expected_rspauth = md5Hex(ha1 + ":" + nonce + ":" + nc + ":" + cnonce + ":auth:" + md5Hex(":" + digest_uri));

        String result = fmt::format("charset=utf-8,username=\"{}\",", user);
        if (!realm.empty())
            result += fmt::format("realm=\"{}\",", realm);
        result += fmt::format(R"(nonce="{}",nc={},cnonce="{}",digest-uri="{}",maxbuf=65536,response={},qop=auth)",
            nonce, nc, cnonce, digest_uri, response);
        return result;
    }

    [[nodiscard]] bool isComplete() const override { return complete; }

private:
    static String md5Hex(const String & data)
    {
        const String digest = encodeMD5(data);
        return hexString(digest.data(), digest.size());
    }

    const String user;
    const String password;
    const String digest_uri;
    bool responded = false;
    String expected_rspauth;
    bool complete = false;
};

#if USE_SSL

/// `GSSAPI` with Kerberos: https://www.rfc-editor.org/rfc/rfc4752
class GSSAPIMechanism : public SaslMechanism
{
public:
    /// `context` is from `createGSSAPIInitiator`, for the configured `expected_principal`, so Kerberos authenticates exactly it.
    explicit GSSAPIMechanism(std::unique_ptr<Kerberos::GSSKerberosInitiator> context)
        : client(std::move(context))
    {
    }

    String evaluate(std::string_view challenge) override { return client.evaluate(challenge); }
    [[nodiscard]] bool isComplete() const override { return client.isComplete(); }
    [[nodiscard]] bool isServerAuthenticated() const { return client.isServerAuthenticated(); }

private:
    GSSAPIClient client;
};

#endif

}


String readRPCResponseFrame(ReadBuffer & in, const String & server_address)
{
    UInt32 size = 0;
    readBinaryBigEndian(size, in);
    if (size > MAX_RESPONSE_SIZE)
        throw Exception(ErrorCodes::INCORRECT_DATA, "Too large response of size {} from HDFS {}", size, server_address);
    return readReceivedSize(in, size);
}

RPCResponse parseRPCResponseFrame(std::string_view frame)
{
    ProtobufWireReader rest(frame);
    RPCResponse response;
    /// `RpcResponseHeaderProto` of `RpcHeader.proto`.
    MessageReader header(rest.readBytes());
    UInt64 status = 0;
    while (header.next())
    {
        switch (header.field())
        {
            case 1: response.call_id = static_cast<Int32>(static_cast<UInt32>(header.varint())); break; /// callId
            case 2: status = header.varint(); break; /// status
            case 4: response.exception_class = header.string(); break; /// exceptionClassName
            case 5: response.error_message = header.string(); break; /// errorMsg
            default: header.skip();
        }
    }

    /// `RpcStatusProto`: SUCCESS = 0, ERROR = 1, FATAL = 2.
    if (status == 0)
    {
        if (!rest.atEnd())
            response.body = String(rest.readBytes());
    }
    else
    {
        response.error = true;
        response.fatal = status != 1;
        if (response.exception_class.empty())
            response.exception_class = "UnknownError";
    }
    return response;
}


/// One connection to the server.
class RPCClient::Connection
{
public:
    /// `refused_tickets`: the service tickets that servers refused in the earlier attempts of this connection, which
    /// are not presented again. `rejected_ticket` gets the service ticket that the server rejected: it answered the
    /// ticket with an error before the client authenticated the server. Errors of the later steps do not concern the
    /// ticket and do not set it.
    Connection(
        const Poco::Net::SocketAddress & address_,
        const RPCClient & client_,
        const VectorWithMemoryTracking<String> & refused_tickets = {},
        String * rejected_ticket = nullptr)
        : address(address_)
        , client(client_)
    {
        open();
        handshake(refused_tickets, rejected_ticket);
        last_used = std::chrono::steady_clock::now();
    }

    ~Connection()
    {
        /// Nothing is buffered between the calls.
        out->cancel();
    }

    /// Returns the response, or throws `RemoteException`. If the server returned an error, but not a fatal one,
    /// `reusable` stays true: the connection is fine.
    String call(const String & method, std::string_view request, Int32 call_id, Int32 retry_count, bool & reusable)
    {
        reusable = false;

        /// `RequestHeaderProto` of `ProtobufRpcEngine2.proto`.
        String request_header;
        ProtobufWireWriter writer(request_header);
        writer.writeBytes(1, method); /// methodName
        writer.writeBytes(2, client.protocol); /// declaringClassProtocolName
        writer.writeVarint(3, 1); /// clientProtocolVersion

        /// The frame of `Client.Connection.sendRpcRequest` and `ProtobufRpcEngine2.RpcProtobufRequest` in Hadoop.
        String frame;
        ProtobufWireWriter::appendDelimited(frame, serializeRequestHeader(call_id, retry_count));
        ProtobufWireWriter::appendDelimited(frame, request_header);
        ProtobufWireWriter::appendDelimited(frame, request);
        sendFrame(frame);

        Response response = receiveResponse();
        if (response.call_id != call_id)
            throw Exception(ErrorCodes::INCORRECT_DATA, "Response to the call {} from HDFS {}, expected {}", response.call_id, client.getAddress(), call_id);
        reusable = !response.fatal;
        last_used = std::chrono::steady_clock::now();
        if (response.error)
            throw RemoteException(response.exception_class, response.error_message, fmt::format("HDFS {} {}", client.getAddress(), method));
        return std::move(response.body);
    }

    [[nodiscard]] bool isReusable() const { return getSocketState(socket) == SocketState::Idle; }

    std::chrono::steady_clock::time_point last_used;

private:
    using Response = RPCResponse;

    void open()
    {
        if (out)
            out->cancel();
        in.reset();
        out.reset();
        socket = Poco::Net::StreamSocket();

        const auto & client_settings = *client.settings;
        connectSocket(socket, address, client_settings.rpc_connect_timeout);
        socket.setReceiveTimeout(client_settings.rpc_read_timeout);
        socket.setSendTimeout(client_settings.rpc_write_timeout);
        socket.setNoDelay(client_settings.rpc_tcp_nodelay);
        if (client_settings.rpc_socket_linger_timeout_seconds >= 0)
            socket.setLinger(true, static_cast<int>(client_settings.rpc_socket_linger_timeout_seconds));
        in = std::make_unique<ReadBufferFromPocoSocket>(socket);
        out = std::make_unique<WriteBufferFromPocoSocket>(socket);
    }

    /// The same order as in `Client.Connection.setupIOstreams` in Hadoop.
    void handshake(const VectorWithMemoryTracking<String> & refused_tickets, String * rejected_ticket)
    {
        if (client.credentials.use_kerberos || (client.token && !client.token->identifier.empty()))
        {
            sendConnectionHeader(AUTH_PROTOCOL_SASL);
            const String method = authenticate(refused_tickets, rejected_ticket);
            if (method != "SIMPLE")
            {
                /// With a token, the server takes the user from it.
                sendConnectionContext(/* with_user= */ method != "TOKEN");
                return;
            }
            /// The server does not use security: connect again without SASL. The same as `Client.Connection.setupIOstreams` in Hadoop.
            if (client.credentials.use_kerberos && !client.settings->fallback_to_simple_auth_allowed)
                throw Exception(ErrorCodes::ACCESS_DENIED,
                    "HDFS {} asks to fall back to the simple authentication, but Kerberos is configured. "
                    "Set ipc.client.fallback-to-simple-auth-allowed to allow it", client.getAddress());
            LOG_DEBUG(client.log, "HDFS {} uses the simple authentication, connecting again without SASL", client.getAddress());
            open();
        }
        sendConnectionHeader(AUTH_PROTOCOL_NONE);
        sendConnectionContext(/* with_user= */ true);
    }

    /// The same as `Client.Connection.writeConnectionHeader` in Hadoop.
    void sendConnectionHeader(UInt8 auth_protocol)
    {
        out->write(RPC_HEADER_MAGIC, sizeof(RPC_HEADER_MAGIC));
        writeBinary(RPC_VERSION, *out);
        writeBinary(UInt8(0), *out); /// service class
        writeBinary(auth_protocol, *out);
        out->next();
    }

    /// The same as `Client.Connection.writeConnectionContext` in Hadoop.
    void sendConnectionContext(bool with_user)
    {
        /// `IpcConnectionContextProto` of `IpcConnectionContext.proto`.
        String context;
        ProtobufWireWriter writer(context);
        /// `userInfo` is `UserInformationProto` with the field 1 `effectiveUser`.
        if (with_user)
            writeMessage(writer, 2, [&](ProtobufWireWriter & w) { w.writeBytes(1, client.credentials.user); }); /// userInfo
        writer.writeBytes(3, client.protocol); /// protocol

        String frame;
        ProtobufWireWriter::appendDelimited(frame, serializeRequestHeader(CONNECTION_CONTEXT_CALL_ID));
        ProtobufWireWriter::appendDelimited(frame, context);
        sendFrame(frame);
    }

    /// The same as `SaslRpcClient.sendSaslMessage` in Hadoop.
    void sendSasl(const SaslMessage & message)
    {
        String frame;
        ProtobufWireWriter::appendDelimited(frame, serializeRequestHeader(SASL_CALL_ID));
        ProtobufWireWriter::appendDelimited(frame, message.serialize());
        sendFrame(frame);
    }

    /// Returns the method of the authentication: `TOKEN`, `KERBEROS`, or `SIMPLE` if the server allows it.
    /// The same as `SaslRpcClient.saslConnect` in Hadoop.
    /// The tickets are only used by Kerberos, which needs SSL.
    String authenticate([[maybe_unused]] const VectorWithMemoryTracking<String> & refused_tickets, [[maybe_unused]] String * rejected_ticket)
    {
        const bool has_token = client.token && !client.token->identifier.empty();

        sendSasl(SaslMessage{.state = SaslState::Negotiate, .token = {}, .auths = {}});
        std::unique_ptr<SaslMechanism> mechanism;
        String chosen_method;
#if USE_SSL
        /// The mechanism and the ticket of the Kerberos authentication, once the ticket is presented.
        const GSSAPIMechanism * kerberos_mechanism = nullptr;
        String presented_ticket;
        /// A new ticket for a retry is stored once the reply of the server authenticated it, not before.
        std::function<void()> store_after_acceptance;
#endif
        auto store_if_accepted = [&]
        {
#if USE_SSL
            if (store_after_acceptance && kerberos_mechanism->isServerAuthenticated())
                std::exchange(store_after_acceptance, nullptr)();
#endif
        };
        /// A server that keeps talking without finishing is refused; `GSSAPI` and `DIGEST-MD5` need a few rounds.
        constexpr size_t max_rounds = 16;
        for (size_t round = 0;; ++round)
        {
            if (round >= max_rounds)
                throw Exception(ErrorCodes::INCORRECT_DATA, "HDFS {} did not finish the SASL authentication in {} rounds",
                    client.getAddress(), max_rounds);
            Response response = receiveResponse();
            if (response.error)
            {
#if USE_SSL
                /// The server rejected the ticket only if it fails before its reply authenticated it to the client.
                if (kerberos_mechanism && !kerberos_mechanism->isServerAuthenticated() && rejected_ticket)
                    *rejected_ticket = presented_ticket;
#endif
                throw RemoteException(response.exception_class, response.error_message, fmt::format("HDFS {} authentication", client.getAddress()));
            }
            SaslMessage message;
            message.parse(response.body);

            switch (message.state)
            {
                case SaslState::Negotiate:
                {
                    /// Each negotiation would ask the KDC for a ticket again.
                    if (mechanism)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "HDFS {} sent the SASL negotiation twice", client.getAddress());
                    /// The first method offered by the server that the client can use, the same as in Hadoop.
                    /// See `SaslRpcClient.selectSaslClient`.
                    const SaslAuth * chosen = nullptr;
                    String offered;
                    for (const auto & auth : message.auths)
                    {
                        offered += (offered.empty() ? "" : ", ") + auth.method;
                        if (chosen)
                            continue;
                        if ((auth.method == "TOKEN" && has_token) || (auth.method == "KERBEROS" && client.credentials.use_kerberos))
                            chosen = &auth;
                        else if (auth.method == "SIMPLE")
                            return "SIMPLE";
                    }
                    if (!chosen)
                        throw Exception(ErrorCodes::HDFS_ERROR, "HDFS {} offers the authentication methods [{}], and the client can use none of them (Kerberos: {}, token: {})",
                            client.getAddress(), offered, client.credentials.use_kerberos, has_token);
                    LOG_TEST(client.log, "HDFS {} offers the authentication methods [{}], using {}", client.getAddress(), offered, chosen->method);

                    if (chosen->method == "TOKEN")
                    {
                        mechanism = std::make_unique<DigestMD5Mechanism>(*client.token, chosen->protocol.value_or(""), chosen->server_id.value_or(""));
                    }
                    else
                    {
#if USE_SSL
                        auto initiator = createGSSAPIInitiator(chosen->protocol.value_or(""), chosen->server_id.value_or(""),
                            client.credentials, client.getExpectedServerPrincipal(address.host()), refused_tickets);
                        presented_ticket = initiator.context->getTicket();
                        store_after_acceptance = std::move(initiator.store_after_acceptance);
                        mechanism = std::make_unique<GSSAPIMechanism>(std::move(initiator.context));
                        kerberos_mechanism = static_cast<const GSSAPIMechanism *>(mechanism.get());
#else
                        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Kerberos authentication to HDFS is disabled, because ClickHouse was built without SSL");
#endif
                    }

                    chosen_method = chosen->method;
                    SaslMessage reply{.state = SaslState::Initiate, .token = {}, .auths = {}};
                    SaslAuth auth = *chosen;
                    auth.challenge.reset();
                    reply.token = mechanism->evaluate(chosen->challenge.value_or(""));
                    reply.auths.push_back(std::move(auth));
                    sendSasl(reply);
                    break;
                }
                case SaslState::Challenge:
                {
                    if (!mechanism)
                        throw Exception(ErrorCodes::INCORRECT_DATA, "HDFS {} sent a SASL challenge before the negotiation", client.getAddress());
                    String response_token = mechanism->evaluate(message.token.value_or(""));
                    store_if_accepted();
                    sendSasl(SaslMessage{.state = SaslState::Response, .token = std::move(response_token), .auths = {}});
                    break;
                }
                case SaslState::Success:
                {
                    if (!mechanism)
                        return "SIMPLE";
                    if (message.token)
                        mechanism->evaluate(*message.token);
                    store_if_accepted();
                    if (!mechanism->isComplete())
                        throw Exception(ErrorCodes::HDFS_ERROR, "HDFS {} finished the {} authentication before the client authenticated the server",
                            client.getAddress(), chosen_method);
                    return chosen_method;
                }
                default:
                    throw Exception(ErrorCodes::INCORRECT_DATA, "Unexpected SASL state {} from HDFS {}", static_cast<int>(message.state), client.getAddress());
            }
        }
    }

    void sendFrame(std::string_view frame)
    {
        writeBinaryBigEndian(static_cast<UInt32>(frame.size()), *out);
        out->write(frame.data(), frame.size());
        out->next();
    }

    /// The same as `Client.Connection.receiveRpcResponse` and `Client.IpcStreams.readResponse` in Hadoop.
    Response receiveResponse()
    {
        const String frame = readRPCResponseFrame(*in, client.getAddress());
        return parseRPCResponseFrame(frame);
    }

    Poco::Net::SocketAddress address;
    const RPCClient & client;
    Poco::Net::StreamSocket socket;
    std::unique_ptr<ReadBuffer> in;
    std::unique_ptr<WriteBuffer> out;
};


/// The same limit as for the idle connections of the Cassandra client.
constexpr size_t MAX_IDLE_CONNECTIONS = 16;
/// The same as `Client.Connection.handleSaslConnectionFailure` in Hadoop.
constexpr size_t MAX_AUTHENTICATION_RETRIES = 5;

RPCClient::RPCClient(
    String host_,
    UInt16 port_,
    String protocol_,
    Credentials credentials_,
    std::shared_ptr<const ClientSettings> settings_,
    std::optional<Token> token_,
    size_t connect_attempts_)
    : host(std::move(host_))
    , port(port_)
    , protocol(std::move(protocol_))
    , credentials(std::move(credentials_))
    , settings(std::move(settings_))
    , token(std::move(token_))
    , connect_attempts(connect_attempts_ ? connect_attempts_ : settings->rpc_connect_attempts)
    , log(getLogger("HDFSRPCClient"))
{
    /// So `release` does not allocate after a successful call.
    idle_connections.reserve(MAX_IDLE_CONNECTIONS);
}

RPCClient::~RPCClient() = default;

String RPCClient::getAddress() const
{
    return fmt::format("{}:{}", host, port);
}

/// The keys of the principals are the `KerberosInfo` of the protocols in Hadoop. `_HOST` is the canonical name
/// of the server, the same as in `SecurityUtil.getServerPrincipal`: the name of its address, or the address itself
/// if it has no name, as in `InetAddress.getCanonicalHostName`.
String RPCClient::getExpectedServerPrincipal(const Poco::Net::IPAddress & server_address) const
{
    const bool datanode = protocol == "org.apache.hadoop.hdfs.protocol.ClientDatanodeProtocol";
    String principal = datanode ? settings->datanode_kerberos_principal : settings->namenode_kerberos_principal;
    /// The same as in Hadoop: without it, any service of the realm could authenticate as the server.
    if (principal.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The Kerberos principal of HDFS {} is not configured: set {}",
            getAddress(), datanode ? "dfs.datanode.kerberos.principal" : "dfs.namenode.kerberos.principal");
    if (!principal.contains("_HOST"))
        return principal;

    String canonical_host = server_address.toString();
    try
    {
        canonical_host = Poco::Net::DNS::hostByAddress(server_address).name();
    }
    catch (...)
    {
        LOG_DEBUG(log, "Cannot resolve the name of HDFS {}: {}", server_address.toString(), getCurrentExceptionMessage(false));
    }
    boost::replace_all(principal, "_HOST", Poco::toLower(canonical_host));
    return principal;
}

/// The same as `Client.nextCallId` in Hadoop.
Int32 nextRPCCallId()
{
    static std::atomic<UInt32> counter = 0;
    /// The ids are non-negative, the negative ones are special.
    return static_cast<Int32>(++counter & 0x7FFFFFFF);
}

String RPCClient::call(const String & method, std::string_view request, bool idempotent, std::optional<Int32> call_id, Int32 retry_count)
{
    if (!call_id)
        call_id = nextRPCCallId();
    for (Int32 attempt = 0;; ++attempt)
    {
        ConnectionPtr connection = acquire();
        bool reusable = false;
        try
        {
            String response = connection->call(method, request, *call_id, retry_count + attempt, reusable);
            release(std::move(connection));
            return response;
        }
        catch (const RemoteException &)
        {
            if (reusable)
                release(std::move(connection));
            throw;
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::INCORRECT_DATA)
                throw;
            if (idempotent && attempt == 0)
            {
                LOG_DEBUG(log, "The call {} to HDFS {} failed, retrying: {}", method, getAddress(), e.message());
                continue;
            }
            throw ConnectionException(fmt::format("The call {} to HDFS {} failed: {}", method, getAddress(), e.message()));
        }
        catch (const Poco::Exception & e)
        {
            if (idempotent && attempt == 0)
            {
                LOG_DEBUG(log, "The call {} to HDFS {} failed, retrying: {}", method, getAddress(), e.displayText());
                continue;
            }
            throw ConnectionException(fmt::format("The call {} to HDFS {} failed: {}", method, getAddress(), e.displayText()));
        }
    }
}

RPCClient::ConnectionPtr RPCClient::acquire()
{
    {
        std::lock_guard lock(mutex);
        const auto now = std::chrono::steady_clock::now();
        while (!idle_connections.empty())
        {
            ConnectionPtr connection = std::move(idle_connections.back());
            idle_connections.pop_back();
            /// The server closes idle connections, and the client closes the ones it did not use for `rpc.client.max.idle`.
            if (now - connection->last_used < std::chrono::microseconds(settings->rpc_max_idle.totalMicroseconds())
                && connection->isReusable())
                return connection;
        }
    }
    return connect();
}

void RPCClient::release(ConnectionPtr connection)
{
    {
        std::lock_guard lock(mutex);
        if (idle_connections.size() >= MAX_IDLE_CONNECTIONS)
            return;
        idle_connections.push_back(std::move(connection));
    }
    if (on_idle_connection)
        on_idle_connection();
}

bool RPCClient::closeIdleConnections()
{
    const auto max_idle = std::chrono::microseconds(settings->rpc_max_idle.totalMicroseconds());
    const auto now = std::chrono::steady_clock::now();
    std::lock_guard lock(mutex);
    std::erase_if(idle_connections, [&](const ConnectionPtr & connection) { return now - connection->last_used >= max_idle; });
    return !idle_connections.empty();
}

RPCClient::ConnectionPtr RPCClient::connect()
{
    String last_error;
    bool refreshed_ticket = false;
    for (size_t attempt = 0; attempt < connect_attempts; ++attempt)
    {
        if (attempt > 0)
            sleepForSeconds(1);

        std::vector<Poco::Net::SocketAddress> addresses; /// STYLE_CHECK_ALLOW_STD_CONTAINERS: the type returned by `DNSResolver`
        try
        {
            addresses = DNSResolver::instance().resolveAddressList(host, port);
        }
        catch (...)
        {
            last_error = getCurrentExceptionMessage(false);
            LOG_DEBUG(log, "Cannot resolve HDFS {}: {}", getAddress(), last_error);
            continue;
        }

        /// The service tickets that servers refused in this connection, also at another address: they are not presented
        /// again here, but nothing else changes, because the refusal is not authenticated (see `Kerberos::getServiceTicketForRetry`).
        VectorWithMemoryTracking<String> refused_tickets;
        for (const auto & address : addresses)
        {
            for (size_t authentication_attempt = 0;; ++authentication_attempt)
            {
                String rejected_ticket;
                try
                {
                    /// A retry after a refused authentication does not use the ticket that was refused: the server may have
                    /// refused it after a change of its key. A ticket that a concurrent retry got meanwhile, or a new one,
                    /// is used instead.
                    return std::make_unique<Connection>(address, *this, refused_tickets, &rejected_ticket);
                }
                catch (const Exception & e)
                {
                    /// The server refused the credentials, or the Kerberos handshake failed. It may be transient, for example,
                    /// "Request is a replay", or the ticket expired. The same as `Client.Connection.handleSaslConnectionFailure`
                    /// in Hadoop: it is retried with a random pause, after renewing the ticket.
                    const bool authentication_error = dynamic_cast<const RemoteException *>(&e) || e.code() == ErrorCodes::KERBEROS_ERROR;
                    if (authentication_error && credentials.use_kerberos && authentication_attempt < MAX_AUTHENTICATION_RETRIES)
                    {
                        LOG_DEBUG(log, "Authentication to HDFS {} failed, retrying: {}", getAddress(), e.message());
                        /// A ticket the server answered with an error is skipped by the next attempt, which may ask the KDC
                        /// for a new one. An attempt that failed before a server saw a ticket (the KDC cannot be reached,
                        /// no ticket granting ticket) presents the cached tickets again.
                        if (!rejected_ticket.empty())
                            refused_tickets.push_back(std::move(rejected_ticket));
                        else
                            refused_tickets.clear();
                        if (credentials.refresh_kerberos_ticket && !refreshed_ticket)
                        {
                            refreshed_ticket = true;
                            credentials.refresh_kerberos_ticket();
                        }
                        else
                        {
                            sleepForMilliseconds(std::uniform_int_distribution<UInt64>(1, 5000)(thread_local_rng));
                        }
                        continue;
                    }
                    /// These errors do not depend on the network, another attempt would fail the same.
                    if (authentication_error || e.code() == ErrorCodes::SUPPORT_IS_DISABLED || e.code() == ErrorCodes::INCORRECT_DATA
                        || e.code() == ErrorCodes::ACCESS_DENIED || e.code() == ErrorCodes::BAD_ARGUMENTS)
                        throw;
                    last_error = fmt::format("{}: {}", address.toString(), e.message());
                }
                catch (const Poco::Exception & e)
                {
                    last_error = fmt::format("{}: {}", address.toString(), e.displayText());
                }
                break;
            }
            LOG_DEBUG(log, "Cannot connect to HDFS {}: {}", getAddress(), last_error);
        }
    }
    throw ConnectionException(fmt::format("Unable to connect to HDFS {} after {} attempts: {}", getAddress(), connect_attempts, last_error));
}

}

}
