#pragma once

#include <map>
#include <memory>
#include <optional>
#include <time.h>
#include <vector>

#include <base/types.h>
#include <Common/HTTPFieldLess.h>
#include <Common/OpenTelemetryTracingContext.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/UUID.h>
#include <DataTypes/IDataType_fwd.h>
#include <Poco/Net/SocketAddress.h>
#include <base/sanitizer_defs.h>

/// On ppc64le, Poco's socket headers transitively include <termios.h>, which defines the CR1/CR2/CR3
/// macros. They collide with parameter names in LLVM's ConstantRange.h in translation units that include
/// this header (e.g. via Context.h) before the LLVM headers. Undef them at the source of the inclusion.
#if defined(__powerpc64__)
#    undef CR1
#    undef CR2
#    undef CR3
#endif

namespace Poco::Net
{
    class HTTPRequest;
}

namespace DB
{

class WriteBuffer;
class ReadBuffer;


/** Information about client for query.
  * Some fields are passed explicitly from client and some are calculated automatically.
  *
  * Contains info about initial query source, for tracing distributed queries
  *  (where one query initiates many other queries).
  */
class ClientInfo
{
public:
    enum class Interface : uint8_t
    {
        TCP = 1,
        HTTP = 2,
        GRPC = 3,
        MYSQL = 4,
        POSTGRESQL = 5,
        LOCAL = 6,
        TCP_INTERSERVER = 7,
        PROMETHEUS = 8,
        BACKGROUND = 9, // e.g. queries from refreshable materialized views
        ARROW_FLIGHT = 10,
        ICEBERG_REST_CATALOG = 11,
    };

    enum class HTTPMethod : uint8_t
    {
        UNKNOWN = 0,
        GET     = 1,
        POST    = 2,
        OPTIONS = 3,
        PUT     = 4,
        DELETE  = 5,
        HEAD    = 6
    };

    enum class QueryKind : uint8_t
    {
        NO_QUERY = 0,            /// Uninitialized object.
        INITIAL_QUERY = 1,
        SECONDARY_QUERY = 2,    /// Query that was initiated by another query for distributed query execution.
    };

    ClientInfo();

    QueryKind query_kind = QueryKind::NO_QUERY;

    std::optional<Poco::Net::SocketAddress> connection_address;

    /// Current values are not serialized, because it is passed separately.
    String current_user;
    String current_query_id;
    std::optional<Poco::Net::SocketAddress> current_address;

    /// For IMPERSONATEd session, stores the original authenticated user
    String authenticated_user;

    /// When query_kind == INITIAL_QUERY, these values are equal to current.
    String initial_user;
    String initial_query_id;
    std::optional<Poco::Net::SocketAddress> initial_address;
    time_t initial_query_start_time{};
    Decimal64 initial_query_start_time_microseconds{};

    /// OpenTelemetry trace context we received from client, or which we are going to send to server.
    OpenTelemetry::TracingContext client_trace_context;

    /// All below are parameters related to initial query.

    Interface interface = Interface::TCP;
    bool is_secure = false;
    /// The connection was accepted on the introspection port.
    bool is_from_introspection_port = false;
    String certificate;
    /// The server name that the client asked for in the Server Name Indication (SNI) extension of the TLS
    /// handshake, on the connection that the initial query came through. Empty if that connection is not
    /// secure or the client sent no SNI. It tells under which of its host names the server was addressed.
    String tls_sni;

    /// For tcp
    String os_user;
    String client_name;
    /// Canonical id of the AI coding agent that invoked the client (e.g. `claude-code`, `cursor`),
    /// detected from environment variables. Empty when no agent is detected.
    String client_agent;
    UInt64 client_version_major = 0;
    UInt64 client_version_minor = 0;
    UInt64 client_version_patch = 0;
    UInt32 client_tcp_protocol_version = 0;

    /// Numbers are starting from 1. Zero means unset.
    UInt32 script_query_number = 0;
    UInt32 script_line_number = 0;

    /// In case of distributed query, client info for query is actually a client info of client.
    /// In order to get a version of server-initiator, use connection_ values.
    /// Also for tcp only.
    UInt64 connection_client_version_major = 0;
    UInt64 connection_client_version_minor = 0;
    UInt64 connection_client_version_patch = 0;
    UInt32 connection_tcp_protocol_version = 0;
    /// Parallel-replicas protocol version negotiated with the immediate upstream connection on
    /// hello. Populated locally by `TCPHandler` from its own `client_parallel_replicas_protocol_version`
    /// member — NOT serialized to the wire. A follower uses this to recognise whether its
    /// initiator can speak features bumped in newer parallel-replicas protocol versions
    /// (e.g. announcement-response in `DBMS_PARALLEL_REPLICAS_MIN_VERSION_WITH_ANNOUNCEMENT_RESPONSE`)
    /// and degrade gracefully when it can't. 0 means "unknown / pre-versioning".
    UInt32 connection_parallel_replicas_protocol_version = 0;

    /// For http
    HTTPMethod http_method = HTTPMethod::UNKNOWN;
    /// The `Host` header of the HTTP request, as the client sent it (it can include a port).
    /// Like `tls_sni`, it tells under which of its host names the server was addressed.
    String http_host;
    String http_user_agent;
    String http_referer;
    std::map<String, String, HTTPFieldLess> http_headers;
    /// Name of the SQL-defined HTTP handler (CREATE HANDLER) that invoked the query (empty otherwise). Kept in
    /// ClientInfo so that `currentHandler()` and the query_log report it on remote shards of a distributed query.
    String http_handler_name;
    /// The HTTP request URL (path and query string) that invoked the query (empty for non-HTTP). Kept in
    /// ClientInfo so that `currentRequestURL()` and the query_log report it on remote shards.
    String http_request_url;

    /// For mysql and postgresql
    UInt64 connection_id = 0;

    /// For interserver in case initial query transport was authenticated via JWT.
    String jwt;

    /// Initiator's current roles for secondary queries; nullopt = not sent (remote uses default roles).
    std::optional<std::vector<String>> current_roles;

    /// Comma separated list of forwarded IP addresses (from X-Forwarded-For for HTTP interface).
    /// It's expected that proxy appends the forwarded address to the end of the list.
    /// The element can be trusted only if you trust the corresponding proxy.
    /// NOTE This field can also be reused in future for TCP interface with PROXY v1/v2 protocols.
    String forwarded_for;
    NO_SANITIZE_UNSIGNED_OVERFLOW
    std::optional<Poco::Net::SocketAddress> getLastForwardedFor() const;
    String getLastForwardedForHost() const;

    /// Common
    String quota_key;

    UInt64 distributed_depth = 0;

    bool is_replicated_database_internal = false;
    bool is_shared_catalog_internal = false;
    /// Server-internal query (not user-issued), propagated to remote queries.
    /// Independent of `query_kind == SECONDARY_QUERY`: either can hold without the other.
    bool is_internal = false;
    /// The `ServerUUID` of the server that sent the query over the native protocol. Nil if the sender is
    /// not a server (a client application), or is too old to send it. It describes the last hop only:
    /// every server puts its own UUID there instead of forwarding the one it received.
    UUID sender_server_uuid{};

    /// Filled only while the query travels over connections of a server to itself (the receiving server
    /// sees its own `sender_server_uuid`): the addresses that the clients of the previous hops of this
    /// chain were authenticated from, as the server itself saw them. The first one is the address of
    /// the client that is outside of the server.
    ///
    /// A connection of a server to itself comes from an address of that server (often the loopback one),
    /// which says nothing about where the client is. So the allowed hosts of the user of such a connection
    /// are checked against these addresses as well, see `TCPHandler::checkClientAddressesOfSelfConnection`.
    ///
    /// Unlike `initial_address`, which a client is free to set in a query that it marks as secondary,
    /// these come from `current_address` that the server sets, and a hop only adds to them. A client
    /// that sends them itself therefore gets more addresses to pass, never fewer.
    VectorWithMemoryTracking<Poco::Net::IPAddress> self_connection_client_addresses;

    /// `self_connection_client_addresses` for the next hop: with `current_address` of this hop added.
    VectorWithMemoryTracking<Poco::Net::IPAddress> getClientAddressesForNextHop() const;

    /// Not sent. A replay (`Context::setReplayNamedCollectionRights`) forwards an empty `initial_user`, which runs with full
    /// access on the next server over an interserver secret, so `Connection::sendQuery` refuses that.
    bool is_restricted_replay = false;

    /// For parallel processing on replicas
    bool collaborate_with_initiator{false};
    UInt64 obsolete_count_participating_replicas{0};
    UInt64 number_of_current_replica{0};

    bool empty() const { return query_kind == QueryKind::NO_QUERY; }

    /** Serialization and deserialization.
      * Only values that are not calculated automatically or passed separately are serialized.
      * Revisions are passed to use format that server will understand or client was used.
      */
    /// `with_trailing_fields` controls whether the fields added after the async `Distributed` insert header layout
    /// was frozen — `client_agent`, `is_internal`, `current_roles`, `http_handler_name`, `http_request_url`,
    /// `http_host` and `tls_sni` — are (de)serialized as part of `ClientInfo`. It must be `false` for the embedded
    /// `ClientInfo` of the persisted async `Distributed` insert header, where these are stored as trailing header
    /// fields instead, so that older binaries draining newer queue files can read the header without
    /// misinterpreting it.
    void write(WriteBuffer & out, UInt64 server_protocol_revision, bool with_trailing_fields = true) const;
    void read(ReadBuffer & in, UInt64 client_protocol_revision, bool with_trailing_fields = true);

    /// Initialize parameters on client initiating query.
    void setInitialQuery();

    /// An older peer can forward a server-initiated query whose context was never filled with a
    /// version, so `client_version_*` arrives as 0.0.0 over the wire. Take the immediate peer's
    /// version from the connection hello instead (a real server always reports it there), so that
    /// version-gated compatibility decisions and the zero-version check in `RemoteQueryExecutor`
    /// on the next hop do not misfire during a rolling upgrade. No-op when the client version is
    /// already known or the connection version is not.
    void setClientVersionFromConnectionIfUnknown();

    void setClientVersion(UInt64 client_version_major_, UInt64 client_version_minor_, UInt64 client_version_patch_, unsigned client_tcp_protocol_version_);

    /// A query without a client-reported version (server-initiated, or from an interface such as HTTP
    /// that does not send one) has this server as its initiator: fill in this server's version.
    void setInitiatorVersionIfUnset();

    /// Initialize parameters related to HTTP request.
    void setFromHTTPRequest(const Poco::Net::HTTPRequest & request);

    String getVersionStr() const;

    /// Hostname of the machine this `ClientInfo` describes.
    const String & getClientHostName() const;

private:
    struct ForwardedForCache;

    /// `ClientInfo::getLastForwardedFor` can be called several times while processing one HTTP request.
    /// Cache successful and rejected parses so the header is parsed once and an invalid value is logged once.
    mutable std::shared_ptr<const ForwardedForCache> last_forwarded_for_cache;

    void fillOSUserHostNameAndVersionInfo();

    String client_hostname;
    bool resolve_client_hostname_on_demand = false;
};

String toString(ClientInfo::Interface interface);
String toString(ClientInfo::HTTPMethod method);

/// Exactly the values of `ClientInfo::Interface`, for a column whose value this server sets itself.
DataTypePtr getClientInterfaceEnum();
/// The same values plus `Unknown`, for a column carrying the interface a client reported: `ClientInfo::read`
/// accepts any byte off the wire, and an `Enum8` cannot render a value outside its own domain.
DataTypePtr getReportedClientInterfaceEnum();
/// Maps a reported interface into the domain of `getReportedClientInterfaceEnum`.
Int8 reportedClientInterfaceEnumValue(ClientInfo::Interface interface);

/// One type is enough here: `HTTPMethod::UNKNOWN` is an enumerator, so it is both the non-HTTP value and the fallback.
DataTypePtr getClientHTTPMethodEnum();
Int8 reportedClientHTTPMethodEnumValue(ClientInfo::HTTPMethod method);
}
