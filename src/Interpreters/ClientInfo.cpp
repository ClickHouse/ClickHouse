#include <base/clickhouseGetEnv.h>
#include <base/getOSUserName.h>
#include <Core/ProtocolDefines.h>
#include <DataTypes/DataTypeEnum.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ClientInfo.h>
#include <base/EnumReflection.h>
#include <base/getFQDNOrHostName.h>
#include <base/sanitizer_defs.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/StringUtils.h>
#include <Common/StringWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/IPAddress.h>
#include <Poco/Net/SocketAddress.h>

#include <Common/config_version.h>

#if USE_SSL
#    include <Poco/Net/StreamSocket.h>
#    include <Poco/Net/SecureStreamSocketImpl.h>
#    include <openssl/ssl.h>
#endif

#include <boost/algorithm/string/trim.hpp>
#include <fmt/format.h>
#include <unistd.h>

#include <array>
#include <cstdlib>
#include <cstring>
#include <optional>
#include <string_view>
#include <utility>


namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int INCORRECT_DATA;
    extern const int AUTHENTICATION_FAILED;
}

namespace
{

/// Parse a numeric IP endpoint with a numeric port without hostname or service-name resolution.
/// Expected forms are "ipv4:port" and "[ipv6]:port". A hostname or symbolic port can appear in the
/// same syntax, but is rejected. Constructing `Poco::Net::SocketAddress` from a string would resolve
/// these through DNS or `getservbyname`; instead, split the endpoint, parse the host as
/// `Poco::Net::IPAddress`, and require a numeric port not exceeding 65535.
///
/// This helper is shared by `ClientInfo::read`, for untrusted `initial_address` values received over
/// the native protocol, and `ClientInfo::getLastForwardedFor`, for `X-Forwarded-For` elements that
/// contain a port. `ClientInfo::write` produces only the accepted numeric forms. Empty input,
/// UNIX-local paths, malformed or out-of-range ports, and non-IP hosts return `nullopt`.
std::optional<Poco::Net::SocketAddress> tryParseIpEndpoint(const String & host_and_port)
{
    /// A leading '/' makes Poco build a UNIX_LOCAL address, whose host()/port() throw later.
    if (host_and_port.empty() || host_and_port.front() == '/')
        return {};

    std::string_view host;
    size_t port_pos = String::npos;
    if (host_and_port.front() == '[')
    {
        /// "[ipv6]:port" - Poco requires ':' immediately after the closing ']'. The host token
        /// for IPAddress::tryParse is the address between the brackets (unbracketed).
        const auto closing_bracket = host_and_port.find(']');
        if (closing_bracket == String::npos)
            return {};
        host = std::string_view(host_and_port).substr(1, closing_bracket - 1);
        if (closing_bracket + 1 < host_and_port.size() && host_and_port[closing_bracket + 1] == ':')
            port_pos = closing_bracket + 2;
    }
    else
    {
        /// "host:port" - Poco splits on the first ':'.
        const auto colon = host_and_port.find(':');
        if (colon != String::npos)
        {
            host = std::string_view(host_and_port).substr(0, colon);
            port_pos = colon + 1;
        }
    }

    const std::string_view port
        = port_pos == String::npos ? std::string_view{} : std::string_view(host_and_port).substr(port_pos);
    if (port.empty())
        return {};

    UInt32 port_number = 0;
    for (const char c : port)
    {
        if (!isNumericASCII(c))
            return {};
        port_number = port_number * 10 + static_cast<UInt32>(c - '0');
        if (port_number > 0xFFFF)
            return {};
    }

    Poco::Net::IPAddress ip;
    if (!Poco::Net::IPAddress::tryParse(std::string(host), ip))
        return {};

    return Poco::Net::SocketAddress(ip, static_cast<UInt16>(port_number));
}

/// Detect whether the client (clickhouse-client or clickhouse-local) is being invoked under a known
/// AI coding agent, by inspecting environment variables that these agents set for the processes they
/// spawn. Returns the canonical agent id, or an empty string when no agent is detected.
/// Only environment variables are inspected; no filesystem probing is performed.
String detectClientAgent()
{
    /// The presence of a specific marker variable maps to a canonical agent id.
    static constexpr std::pair<const char *, std::string_view> agent_env_markers[] =
    {
        {"CLAUDECODE", "claude-code"},
        {"CLAUDE_CODE", "claude-code"},
        {"CURSOR_TRACE_ID", "cursor"},
        {"CURSOR_AGENT", "cursor-cli"},
        {"GEMINI_CLI", "gemini-cli"},
        {"CODEX_SANDBOX", "codex"},
        {"CODEX_CI", "codex"},
        {"CODEX_THREAD_ID", "codex"},
        {"ANTIGRAVITY_AGENT", "antigravity"},
        {"AUGMENT_AGENT", "augment"},
        {"CLINE_ACTIVE", "cline"},
        {"OPENCODE_CLIENT", "opencode"},
        {"TRAE_AI_SHELL_ID", "trae"},
        {"GOOSE_TERMINAL", "goose"},
        {"REPL_ID", "replit"},
        {"COPILOT_MODEL", "github-copilot"},
        {"COPILOT_ALLOW_ALL", "github-copilot"},
        {"COPILOT_GITHUB_TOKEN", "github-copilot"},
    };

    for (const auto & [env_name, agent_id] : agent_env_markers)
        if (nullptr != clickhouseGetEnv(env_name))
            return String(agent_id);

    /// Cursor CLI also identifies itself via a role marker that must have a specific value.
    if (const char * cursor_role = clickhouseGetEnv("CURSOR_EXTENSION_HOST_ROLE");
        cursor_role != nullptr && 0 == std::strcmp(cursor_role, "agent-exec"))
        return "cursor-cli";

    /// Generic convention: any tool may advertise itself via the standard AGENT environment variable.
    if (const char * generic_agent = clickhouseGetEnv("AGENT");
        generic_agent != nullptr && generic_agent[0] != '\0')
        return String(generic_agent);

    return {};
}

}

/// `source` identifies the `forwarded_for` value that was parsed, so direct changes to the public field
/// invalidate the cache. `address` stores either the parsed endpoint or `nullopt` for rejected input,
/// allowing repeated calls to reuse successful and failed results and log an invalid value only once
/// while the source is unchanged.
struct ClientInfo::ForwardedForCache
{
    String source;
    std::optional<Poco::Net::SocketAddress> address;
};

ClientInfo::ClientInfo()
{
    connection_address = Poco::Net::SocketAddress();
    current_address = Poco::Net::SocketAddress();
    initial_address = Poco::Net::SocketAddress();
}

NO_SANITIZE_UNSIGNED_OVERFLOW
std::optional<Poco::Net::SocketAddress> ClientInfo::getLastForwardedFor() const
{
    if (forwarded_for.empty())
        return {};

    /// Reuse successful and rejected results while the source value is unchanged.
    if (last_forwarded_for_cache && last_forwarded_for_cache->source == forwarded_for)
        return last_forwarded_for_cache->address;

    /// Proxies append addresses to the comma-separated chain. Use the last element because it was added
    /// by the proxy closest to ClickHouse; earlier elements may come from the client or other intermediaries.
    String last = forwarded_for.substr(forwarded_for.find_last_of(',') + 1);
    boost::trim(last);

    /// The element is one of four shapes, distinguished exactly as before by the leading bracket and the
    /// number of colons. Only the two shapes that carry a port need the endpoint splitting of
    /// `tryParseIpEndpoint`; the other two are a bare address. Neither path resolves anything: a hostname
    /// is a valid shape in every case (`example.com`, `example.com:80`) and is rejected, not looked up.
    std::optional<Poco::Net::SocketAddress> address;
    if (!last.empty())
    {
        const auto colons = std::count(last.begin(), last.end(), ':');

        /// IPv6 address with a port ("[ipv6]:port"), or IPv4 address (or a hostname) with a port.
        if (last.front() == '[' || colons == 1)
        {
            address = tryParseIpEndpoint(last);
        }
        /// IPv6 address without a port (unbracketed, hence more than one colon),
        /// or IPv4 address (or a hostname) without a port.
        else
        {
            Poco::Net::IPAddress ip;
            if (Poco::Net::IPAddress::tryParse(last, ip))
                address.emplace(ip, 0);
        }
    }

    last_forwarded_for_cache = std::make_shared<const ForwardedForCache>(ForwardedForCache{forwarded_for, address});

    if (!address)
        LOG_DEBUG(getLogger("ClientInfo"), "Invalid address in `X-Forwarded-For` HTTP header: '{}'", last);

    return address;
}

String ClientInfo::getLastForwardedForHost() const
{
    auto addr = getLastForwardedFor();
    return addr ? addr->host().toString() : "";
}


void ClientInfo::checkViewDefinerCaller() const
{
    /// Session authentication supplies current_address. A client can submit a secondary
    /// query, so its initial_address alone cannot authorize a delegated read.
    if (has_unverified_interserver_address || initial_user.empty() || current_user.empty()
        || !initial_address || !current_address || initial_address->host() != current_address->host())
        throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "A delegated view read requires the authenticated caller and original address");
}

#if USE_SSL
String ClientInfo::getInterserverQueryHash(const Poco::Net::StreamSocket & socket, std::string_view secret, std::string_view salt, UInt64 nonce, std::string_view query,
    std::string_view query_id, std::string_view external_roles, UInt64 protocol_revision) const
{
    if (!interserver_view_definer.empty())
    {
        /// Delegated reads use a separate MAC with framed fields. A proof for an ordinary
        /// query cannot authorize a definer, and removing the definer invalidates the proof.
        const auto * impl = dynamic_cast<const Poco::Net::SecureStreamSocketImpl *>(socket.impl());
        auto * ssl = impl ? impl->ssl() : nullptr;
        std::array<unsigned char, 32> binding{};
        constexpr std::string_view label = "EXPORTER-ClickHouse-view-definer";
        if (!ssl || SSL_export_keying_material(ssl, binding.data(), binding.size(), label.data(), label.size(), nullptr, 0, 0) != 1)
            throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "A view definer requires an end-to-end TLS connection");

        WriteBufferFromOwnString message;
        writeStringBinary("ClickHouse interserver view definer", message);
        message.write(reinterpret_cast<const char *>(binding.data()), binding.size());
        writeStringBinary(salt, message);
        writeBinaryLittleEndian(nonce, message);
        writeStringBinary(encodeSHA256(query), message);
        writeStringBinary(query_id, message);
        writeStringBinary(initial_user, message);
        writeStringBinary(initial_address->toString(), message);
        writeStringBinary(interserver_view_definer, message);
        writeStringBinary(external_roles, message);
        writeBinary(UInt8(current_roles.has_value()), message);
        if (current_roles)
            writeVectorBinary(*current_roles, message);
        auto mac = hmacSHA256({reinterpret_cast<const uint8_t *>(secret.data()), secret.size()}, message.str());
        return String(reinterpret_cast<const char *>(mac.data()), mac.size());
    }

    /// Charge the duplicate of the query text to the memory tracker on the receiving server.
    StringWithMemoryTracking data(salt);
    data += std::to_string(nonce);
    data += secret;
    data += query;
    data += query_id;
    data += initial_user;
    data += external_roles;
    if (protocol_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_CURRENT_ROLES && current_roles)
    {
        WriteBufferFromOwnString roles;
        writeVectorBinary(*current_roles, roles);
        data += roles.str();
    }
    return encodeSHA256(data);
}
#endif

void ClientInfo::write(WriteBuffer & out, UInt64 server_protocol_revision, bool with_trailing_fields) const
{
    if (server_protocol_revision < DBMS_MIN_REVISION_WITH_CLIENT_INFO)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Method ClientInfo::write is called for unsupported server revision");

    writeBinary(static_cast<UInt8>(query_kind), out);
    if (empty())
        return;

    writeBinary(initial_user, out);
    writeBinary(initial_query_id, out);
    writeBinary(initial_address->toString(), out);

    if (server_protocol_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_INITIAL_QUERY_START_TIME)
        writeBinary(initial_query_start_time_microseconds, out);

    writeBinary(static_cast<UInt8>(interface), out);

    if (interface == Interface::TCP)
    {
        writeBinary(os_user, out);
        writeBinary(getClientHostName(), out);
        writeBinary(client_name, out);
        writeVarUInt(client_version_major, out);
        writeVarUInt(client_version_minor, out);
        writeVarUInt(client_tcp_protocol_version, out);
    }
    else if (interface == Interface::HTTP)
    {
        writeBinary(static_cast<UInt8>(http_method), out);
        writeBinary(http_user_agent, out);

        if (server_protocol_revision >= DBMS_MIN_REVISION_WITH_X_FORWARDED_FOR_IN_CLIENT_INFO)
            writeBinary(forwarded_for, out);

        if (server_protocol_revision >= DBMS_MIN_REVISION_WITH_REFERER_IN_CLIENT_INFO)
            writeBinary(http_referer, out);

        /// Suppressed when `with_trailing_fields = false`: the embedded `ClientInfo` of the persisted async
        /// `Distributed` insert header must keep the pre-existing layout, or older binaries draining newer
        /// queue files would misinterpret the rest of the header. There these are stored as trailing header
        /// fields instead (see `DistributedSink`).
        if (with_trailing_fields && server_protocol_revision >= DBMS_MIN_REVISION_WITH_HTTP_HANDLER_IN_CLIENT_INFO)
        {
            writeBinary(http_handler_name, out);
            writeBinary(http_request_url, out);
        }
    }

    if (server_protocol_revision >= DBMS_MIN_REVISION_WITH_QUOTA_KEY_IN_CLIENT_INFO)
        writeBinary(quota_key, out);

    if (server_protocol_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_DISTRIBUTED_DEPTH)
        writeVarUInt(distributed_depth, out);

    if (interface == Interface::TCP)
    {
        if (server_protocol_revision >= DBMS_MIN_REVISION_WITH_VERSION_PATCH)
            writeVarUInt(client_version_patch, out);
    }

    if (server_protocol_revision >= DBMS_MIN_REVISION_WITH_OPENTELEMETRY)
    {
        if (client_trace_context.trace_id != UUID())
        {
            // Have OpenTelemetry header.
            writeBinary(uint8_t(1), out);
            // No point writing these numbers with variable length, because they
            // are random and will probably require the full length anyway.
            writeBinary(client_trace_context.trace_id, out);
            writeBinary(client_trace_context.span_id, out);
            writeBinary(client_trace_context.tracestate, out);
            writeBinary(client_trace_context.trace_flags, out);
        }
        else
        {
            // Don't have OpenTelemetry header.
            writeBinary(static_cast<UInt8>(0), out);
        }
    }

    if (server_protocol_revision >= DBMS_MIN_REVISION_WITH_PARALLEL_REPLICAS)
    {
        writeVarUInt(static_cast<UInt64>(collaborate_with_initiator), out);
        writeVarUInt(obsolete_count_participating_replicas, out);
        writeVarUInt(number_of_current_replica, out);
    }

    if (server_protocol_revision >= DBMS_MIN_REVISION_WITH_QUERY_AND_LINE_NUMBERS)
    {
        writeVarUInt(script_query_number, out);
        writeVarUInt(script_line_number, out);
    }

    if (server_protocol_revision >= DBMS_MIN_REVISON_WITH_JWT_IN_INTERSERVER)
    {
        if (!jwt.empty())
        {
            writeBinary(static_cast<UInt8>(1), out);
            writeBinary(jwt, out);
        }
        else
            writeBinary(static_cast<UInt8>(0), out);
    }

    /// Sent for all interfaces (not only TCP): the detected client agent must also be preserved
    /// when a clickhouse-local query (LOCAL interface) is forwarded to remote shards.
    /// Skipped for the embedded `ClientInfo` of the persisted async `Distributed` insert header
    /// (see `with_trailing_fields` in the declaration), where it is stored as a trailing header field.
    if (with_trailing_fields && server_protocol_revision >= DBMS_MIN_REVISION_WITH_CLIENT_AGENT_IN_CLIENT_INFO)
        writeBinary(client_agent, out);

    if (with_trailing_fields && server_protocol_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_INTERNAL_QUERY_FLAG)
        writeBinary(is_internal, out);

    if (with_trailing_fields && server_protocol_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_CURRENT_ROLES)
    {
        if (current_roles.has_value())
        {
            writeBinary(static_cast<UInt8>(1), out);
            writeVectorBinary(*current_roles, out);
        }
        else
            writeBinary(static_cast<UInt8>(0), out);
    }

    /// Both are sent for all interfaces, `http_host` too: the interface of a query that came over HTTP
    /// does not stay `HTTP` on every hop (a server that got the query through a cluster with a secret
    /// forwards it as `TCP_INTERSERVER`, the web terminal runs it as `LOCAL`), and the host name
    /// under which the client addressed the cluster has to survive that.
    if (with_trailing_fields && server_protocol_revision >= DBMS_MIN_REVISION_WITH_HTTP_HOST_AND_TLS_SNI_IN_CLIENT_INFO)
    {
        writeBinary(http_host, out);
        writeBinary(tls_sni, out);
    }
}


/** The strings of `ClientInfo` come from the peer, and in interserver mode `ClientInfo` is read before
  * the secret hash of the query is checked, so they are read growing as the bytes arrive instead of
  * being resized to the declared size first: a declared size does not become an allocation on its
  * own. Their size keeps the generic bound, because `ClientInfo` is also forwarded from the other
  * interfaces (an HTTP query id or quota key can be long) to the shards of a `Distributed` table and
  * persisted in the queue files of an async `Distributed` insert, so a tighter bound would make the
  * server reject what it wrote itself. The number of current roles is bounded, and a role name is an
  * identifier, so it is bounded as well.
  */
static constexpr size_t MAX_CLIENT_INFO_ROLE_NAME_SIZE = 64 * 1024;
static constexpr size_t MAX_CLIENT_INFO_ROLES = 65536;

void ClientInfo::read(ReadBuffer & in, UInt64 client_protocol_revision, bool with_trailing_fields)
{
    if (client_protocol_revision < DBMS_MIN_REVISION_WITH_CLIENT_INFO)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Method ClientInfo::read is called for unsupported client revision");

    UInt8 read_query_kind = 0;
    readBinary(read_query_kind, in);
    query_kind = QueryKind(read_query_kind);
    if (empty())
        return;

    resolve_client_hostname_on_demand = false;

    readStringBinaryGrowing(initial_user, in);
    readStringBinaryGrowing(initial_query_id, in);

    String initial_address_string;
    readStringBinaryGrowing(initial_address_string, in);
    /// The wire address must never reach Poco's resolver (getservbyname/DNS, trapped to SIGILL). For a
    /// SECONDARY_QUERY the value is consumed verbatim (system.query_log, interserver authenticate), so a
    /// non-"ip:port" form is corrupted input and is rejected as INCORRECT_DATA. For an INITIAL_QUERY the
    /// server overwrites initial_address with the real peer address in Session::makeQueryContextImpl, so
    /// the wire value is discarded; to stay compatible with the pre-validation native protocol (which
    /// documented a generic host:port) we accept it leniently and fall back to a default endpoint when it
    /// is not a plain IP literal, instead of rejecting otherwise-valid initiating clients.
    auto parsed_address = tryParseIpEndpoint(initial_address_string);
    if (!parsed_address && query_kind == QueryKind::SECONDARY_QUERY)
        throw Exception(ErrorCodes::INCORRECT_DATA,
            "Malformed initial_address received over the network: expected an IP literal with a numeric port");
    initial_address = Poco::Net::SocketAddress(parsed_address.value_or(Poco::Net::SocketAddress{}));

    if (client_protocol_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_INITIAL_QUERY_START_TIME)
    {
        readBinary(initial_query_start_time_microseconds, in);
        initial_query_start_time = initial_query_start_time_microseconds / 1000000;
    }

    UInt8 read_interface = 0;
    readBinary(read_interface, in);
    interface = Interface(read_interface);

    if (interface == Interface::TCP)
    {
        readStringBinaryGrowing(os_user, in);
        readStringBinaryGrowing(client_hostname, in);
        readStringBinaryGrowing(client_name, in);
        readVarUInt(client_version_major, in);
        readVarUInt(client_version_minor, in);
        readVarUInt(client_tcp_protocol_version, in);
    }
    else if (interface == Interface::HTTP)
    {
        UInt8 read_http_method = 0;
        readBinary(read_http_method, in);
        http_method = HTTPMethod(read_http_method);

        readStringBinaryGrowing(http_user_agent, in);

        if (client_protocol_revision >= DBMS_MIN_REVISION_WITH_X_FORWARDED_FOR_IN_CLIENT_INFO)
            readStringBinaryGrowing(forwarded_for, in);

        if (client_protocol_revision >= DBMS_MIN_REVISION_WITH_REFERER_IN_CLIENT_INFO)
            readStringBinaryGrowing(http_referer, in);

        /// See the note in `write`: absent from the embedded `ClientInfo` of the persisted async
        /// `Distributed` insert header, where they are stored as trailing header fields instead.
        if (with_trailing_fields && client_protocol_revision >= DBMS_MIN_REVISION_WITH_HTTP_HANDLER_IN_CLIENT_INFO)
        {
            readStringBinaryGrowing(http_handler_name, in);
            readStringBinaryGrowing(http_request_url, in);
        }
    }

    if (client_protocol_revision >= DBMS_MIN_REVISION_WITH_QUOTA_KEY_IN_CLIENT_INFO)
        readStringBinaryGrowing(quota_key, in);

    if (client_protocol_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_DISTRIBUTED_DEPTH)
        readVarUInt(distributed_depth, in);

    if (interface == Interface::TCP)
    {
        if (client_protocol_revision >= DBMS_MIN_REVISION_WITH_VERSION_PATCH)
            readVarUInt(client_version_patch, in);
        else
            client_version_patch = client_tcp_protocol_version;
    }

    if (client_protocol_revision >= DBMS_MIN_REVISION_WITH_OPENTELEMETRY)
    {
        uint8_t have_trace_id = 0;
        readBinary(have_trace_id, in);
        if (have_trace_id)
        {
            readBinary(client_trace_context.trace_id, in);
            readBinary(client_trace_context.span_id, in);
            readStringBinaryGrowing(client_trace_context.tracestate, in);
            readBinary(client_trace_context.trace_flags, in);
        }
    }

    if (client_protocol_revision >= DBMS_MIN_REVISION_WITH_PARALLEL_REPLICAS)
    {
        readVarUInt(collaborate_with_initiator, in);
        readVarUInt(obsolete_count_participating_replicas, in);
        readVarUInt(number_of_current_replica, in);
    }

    if (client_protocol_revision >= DBMS_MIN_REVISION_WITH_QUERY_AND_LINE_NUMBERS)
    {
        readVarUInt(script_query_number, in);
        readVarUInt(script_line_number, in);
    }

    if (client_protocol_revision >= DBMS_MIN_REVISON_WITH_JWT_IN_INTERSERVER)
    {
        UInt8 have_jwt = 0;
        readBinary(have_jwt, in);
        if (have_jwt)
            readStringBinaryGrowing(jwt, in);
    }

    if (with_trailing_fields && client_protocol_revision >= DBMS_MIN_REVISION_WITH_CLIENT_AGENT_IN_CLIENT_INFO)
        readStringBinaryGrowing(client_agent, in);

    if (with_trailing_fields && client_protocol_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_INTERNAL_QUERY_FLAG)
        readBinary(is_internal, in);

    if (with_trailing_fields && client_protocol_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_CURRENT_ROLES)
    {
        UInt8 have_current_roles = 0;
        readBinary(have_current_roles, in);
        if (have_current_roles)
        {
            std::vector<String> roles;
            readVectorBinary(roles, in, MAX_CLIENT_INFO_ROLES, MAX_CLIENT_INFO_ROLE_NAME_SIZE);
            current_roles = std::move(roles);
        }
        else
            current_roles.reset();
    }

    if (with_trailing_fields && client_protocol_revision >= DBMS_MIN_REVISION_WITH_HTTP_HOST_AND_TLS_SNI_IN_CLIENT_INFO)
    {
        readStringBinaryGrowing(http_host, in);
        readStringBinaryGrowing(tls_sni, in);
    }
}


void ClientInfo::setInitialQuery()
{
    query_kind = QueryKind::INITIAL_QUERY;
    fillOSUserHostNameAndVersionInfo();
    if (client_name.empty())
        client_name = VERSION_NAME;
    else
        client_name = std::string(VERSION_NAME) + " " + client_name;
}

void ClientInfo::setClientVersionFromConnectionIfUnknown()
{
    if (client_version_major != 0 || client_version_minor != 0 || client_version_patch != 0)
        return;

    if (connection_client_version_major == 0 && connection_client_version_minor == 0 && connection_client_version_patch == 0)
        return;

    client_version_major = connection_client_version_major;
    client_version_minor = connection_client_version_minor;
    client_version_patch = connection_client_version_patch;
    if (client_tcp_protocol_version == 0)
        client_tcp_protocol_version = connection_tcp_protocol_version;
}

void ClientInfo::setClientVersion(UInt64 client_version_major_, UInt64 client_version_minor_, UInt64 client_version_patch_, unsigned client_tcp_protocol_version_)
{
    client_version_major = client_version_major_;
    client_version_minor = client_version_minor_;
    client_version_patch = client_version_patch_;
    client_tcp_protocol_version = client_tcp_protocol_version_;
}

void ClientInfo::setInitiatorVersionIfUnset()
{
    if (client_version_major != 0 || client_version_minor != 0 || client_version_patch != 0)
        return;

    setClientVersion(VERSION_MAJOR, VERSION_MINOR, VERSION_PATCH, DBMS_TCP_PROTOCOL_VERSION);
}

const String & ClientInfo::getClientHostName() const
{
    if (resolve_client_hostname_on_demand)
        return getFQDNOrHostName();
    return client_hostname;
}

String ClientInfo::getVersionStr() const
{
    return fmt::format("{}.{}.{} ({})", client_version_major, client_version_minor, client_version_patch, client_tcp_protocol_version);
}

void ClientInfo::fillOSUserHostNameAndVersionInfo()
{
    os_user = getOSUserName();

    resolve_client_hostname_on_demand = true;
    client_hostname.clear();

    client_agent = detectClientAgent();

    client_version_major = VERSION_MAJOR;
    client_version_minor = VERSION_MINOR;
    client_version_patch = VERSION_PATCH;
    client_tcp_protocol_version = DBMS_TCP_PROTOCOL_VERSION;
}

String toString(ClientInfo::Interface interface)
{
    switch (interface)
    {
        case ClientInfo::Interface::TCP:
            return "TCP";
        case ClientInfo::Interface::HTTP:
            return "HTTP";
        case ClientInfo::Interface::GRPC:
            return "GRPC";
        case ClientInfo::Interface::MYSQL:
            return "MYSQL";
        case ClientInfo::Interface::POSTGRESQL:
            return "POSTGRESQL";
        case ClientInfo::Interface::LOCAL:
            return "LOCAL";
        case ClientInfo::Interface::TCP_INTERSERVER:
            return "TCP_INTERSERVER";
        case ClientInfo::Interface::PROMETHEUS:
            return "PROMETHEUS";
        case ClientInfo::Interface::BACKGROUND:
            return "BACKGROUND";
        case ClientInfo::Interface::ARROW_FLIGHT:
            return "ARROWFLIGHT";
        case ClientInfo::Interface::ICEBERG_REST_CATALOG:
            return "ICEBERG_REST_CATALOG";
    }

    return fmt::format("Unknown server interface ({}).", static_cast<int>(interface));
}

void ClientInfo::setFromHTTPRequest(const Poco::Net::HTTPRequest & request)
{
    http_method = ClientInfo::HTTPMethod::UNKNOWN;
    if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_GET)
        http_method = ClientInfo::HTTPMethod::GET;
    else if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_POST)
        http_method = ClientInfo::HTTPMethod::POST;
    else if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_PUT)
        http_method = ClientInfo::HTTPMethod::PUT;
    else if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_DELETE)
        http_method = ClientInfo::HTTPMethod::DELETE;
    else if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_HEAD)
        http_method = ClientInfo::HTTPMethod::HEAD;

    http_host = request.get("Host", "");
    http_user_agent = request.get("User-Agent", "");
    http_referer = request.get("Referer", "");
    forwarded_for.clear();

    for (const auto & header : request)
    {
        if (Poco::icompare(header.first, "X-Forwarded-For") == 0)
        {
            if (!forwarded_for.empty())
                forwarded_for += ", ";
            forwarded_for += header.second;
        }

        /// These headers can contain authentication info and shouldn't be accessible by the user.
        String key_lowercase = Poco::toLower(header.first);
        if (key_lowercase.starts_with("x-clickhouse") || key_lowercase == "authentication" || key_lowercase == "authorization")
            continue;
        http_headers[header.first] = header.second;
    }
}

String toString(ClientInfo::HTTPMethod method)
{
    switch (method)
    {
        case ClientInfo::HTTPMethod::UNKNOWN:
            return "UNKNOWN";
        case ClientInfo::HTTPMethod::GET:
            return "GET";
        case ClientInfo::HTTPMethod::POST:
            return "POST";
        case ClientInfo::HTTPMethod::OPTIONS:
            return "OPTIONS";
        case ClientInfo::HTTPMethod::PUT:
            return "PUT";
        case ClientInfo::HTTPMethod::DELETE:
            return "DELETE";
        case ClientInfo::HTTPMethod::HEAD:
            return "HEAD";
    }
}

namespace
{

template <typename Mapping, typename Values>
constexpr bool everyValueIsNamed(const Mapping & mapping, const Values & values)
{
    for (const auto & value : values)
    {
        bool named = false;
        for (const auto & entry : mapping)
            named = named || entry.second == value;
        if (!named)
            return false;
    }
    return true;
}

template <typename Mapping>
constexpr bool everyNameIsNonEmptyAndUnique(const Mapping & mapping)
{
    for (size_t i = 0; i < mapping.size(); ++i)
    {
        if (mapping[i].first.empty())
            return false;
        for (size_t j = i + 1; j < mapping.size(); ++j)
            if (mapping[i].first == mapping[j].first)
                return false;
    }
    return true;
}

/// The names `system.session_log.interface` publishes; renaming one changes a published value.
constexpr std::array interface_names
{
    std::pair{std::string_view{"TCP"}, ClientInfo::Interface::TCP},
    std::pair{std::string_view{"HTTP"}, ClientInfo::Interface::HTTP},
    std::pair{std::string_view{"gRPC"}, ClientInfo::Interface::GRPC},
    std::pair{std::string_view{"MySQL"}, ClientInfo::Interface::MYSQL},
    std::pair{std::string_view{"PostgreSQL"}, ClientInfo::Interface::POSTGRESQL},
    std::pair{std::string_view{"Local"}, ClientInfo::Interface::LOCAL},
    std::pair{std::string_view{"TCP_Interserver"}, ClientInfo::Interface::TCP_INTERSERVER},
    std::pair{std::string_view{"Prometheus"}, ClientInfo::Interface::PROMETHEUS},
    std::pair{std::string_view{"Background"}, ClientInfo::Interface::BACKGROUND},
    std::pair{std::string_view{"ArrowFlight"}, ClientInfo::Interface::ARROW_FLIGHT},
    std::pair{std::string_view{"IcebergRESTCatalog"}, ClientInfo::Interface::ICEBERG_REST_CATALOG},
};

constexpr std::array http_method_names
{
    std::pair{std::string_view{"UNKNOWN"}, ClientInfo::HTTPMethod::UNKNOWN},
    std::pair{std::string_view{"GET"}, ClientInfo::HTTPMethod::GET},
    std::pair{std::string_view{"POST"}, ClientInfo::HTTPMethod::POST},
    std::pair{std::string_view{"OPTIONS"}, ClientInfo::HTTPMethod::OPTIONS},
    std::pair{std::string_view{"PUT"}, ClientInfo::HTTPMethod::PUT},
    std::pair{std::string_view{"DELETE"}, ClientInfo::HTTPMethod::DELETE},
    std::pair{std::string_view{"HEAD"}, ClientInfo::HTTPMethod::HEAD},
};

/// Assert that the mapping covers the enum rather than that it has some size: a count is satisfiable by editing the count.
static_assert(interface_names.size() == magic_enum::enum_count<ClientInfo::Interface>());
static_assert(everyValueIsNamed(interface_names, magic_enum::enum_values<ClientInfo::Interface>()));
static_assert(everyNameIsNonEmptyAndUnique(interface_names));

static_assert(http_method_names.size() == magic_enum::enum_count<ClientInfo::HTTPMethod>());
static_assert(everyValueIsNamed(http_method_names, magic_enum::enum_values<ClientInfo::HTTPMethod>()));
static_assert(everyNameIsNonEmptyAndUnique(http_method_names));

template <typename Mapping>
DataTypeEnum8::Values enumValues(const Mapping & mapping)
{
    DataTypeEnum8::Values values;
    values.reserve(mapping.size());
    for (const auto & [name, value] : mapping)
        values.emplace_back(std::string{name}, static_cast<Int8>(value));
    return values;
}

template <typename Mapping, typename Enum>
constexpr bool isNamed(const Mapping & mapping, Enum value)
{
    for (const auto & entry : mapping)
        if (entry.second == value)
            return true;
    return false;
}

}

DataTypePtr getClientInterfaceEnum()
{
    return make_intrusive<DataTypeEnum8>(enumValues(interface_names));
}

DataTypePtr getReportedClientInterfaceEnum()
{
    auto values = enumValues(interface_names);
    values.emplace_back("Unknown", 0);
    return make_intrusive<DataTypeEnum8>(std::move(values));
}

Int8 reportedClientInterfaceEnumValue(ClientInfo::Interface interface)
{
    /// `Interface` starts at 1, so 0 is free for `Unknown`.
    return isNamed(interface_names, interface) ? static_cast<Int8>(interface) : 0;
}

DataTypePtr getClientHTTPMethodEnum()
{
    return make_intrusive<DataTypeEnum8>(enumValues(http_method_names));
}

Int8 reportedClientHTTPMethodEnumValue(ClientInfo::HTTPMethod method)
{
    return isNamed(http_method_names, method) ? static_cast<Int8>(method) : static_cast<Int8>(ClientInfo::HTTPMethod::UNKNOWN);
}

}
