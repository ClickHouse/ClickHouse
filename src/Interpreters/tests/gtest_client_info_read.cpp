#include <Core/ProtocolDefines.h>
#include <IO/ReadBufferFromString.h>
#include <IO/VarInt.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/ClientInfo.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Poco/AutoPtr.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/StreamChannel.h>
#include <fmt/format.h>
#include <gtest/gtest.h>

#include <sstream>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int INCORRECT_DATA;
    extern const int TOO_LARGE_ARRAY_SIZE;
    extern const int TOO_LARGE_STRING_SIZE;
}

namespace
{

/// Serialize the prefix of a ClientInfo wire payload up to and including the initial_address string,
/// using the given query_kind and address bytes verbatim. ClientInfo::read consumes: query_kind
/// (1 byte), initial_user (string), initial_query_id (string), initial_address (string).
/// For a SECONDARY_QUERY a malformed initial_address is rejected at this point, so the truncated
/// remainder is never read; that is what the reject tests rely on.
/// Callers must feed the result to ReadBufferFromOwnString: ReadBufferFromString is non-owning, so
/// reading from a temporary returned here would dangle.
String makeClientInfoPrefix(ClientInfo::QueryKind query_kind, const String & address_string)
{
    WriteBufferFromOwnString buf;
    writeBinary(static_cast<UInt8>(query_kind), buf);
    writeBinary(String("default"), buf);   /// initial_user
    writeBinary(String("query-id"), buf);  /// initial_query_id
    writeBinary(address_string, buf);       /// initial_address
    buf.finalize();
    return buf.str();
}

/// Serialize a COMPLETE, well-formed ClientInfo wire payload at DBMS_TCP_PROTOCOL_VERSION with the
/// given query_kind and a verbatim initial_address string (interface = TCP). Unlike the prefix
/// helper this emits every field ClientInfo::read expects, so read() runs to completion even when it
/// does not reject the address. Used to prove that an INITIAL_QUERY accepts a non-IP initial_address
/// leniently (the server overwrites it later) instead of throwing.
String makeFullClientInfoWire(
    ClientInfo::QueryKind query_kind,
    const String & address_string,
    UInt64 client_version_major = 1,
    UInt64 client_version_minor = 1,
    UInt64 client_version_patch = DBMS_TCP_PROTOCOL_VERSION,
    UInt64 client_tcp_protocol_version = DBMS_TCP_PROTOCOL_VERSION)
{
    WriteBufferFromOwnString buf;
    writeBinary(static_cast<UInt8>(query_kind), buf);
    writeBinary(String("default"), buf);                       /// initial_user
    writeBinary(String("query-id"), buf);                      /// initial_query_id
    writeBinary(address_string, buf);                          /// initial_address (verbatim)
    writeBinary(static_cast<Int64>(0), buf);                   /// initial_query_start_time (>= 54449)
    writeBinary(static_cast<UInt8>(ClientInfo::Interface::TCP), buf); /// interface
    /// interface == TCP block
    writeBinary(String("os-user"), buf);                       /// os_user
    writeBinary(String("client-host"), buf);                   /// client_hostname
    writeBinary(String("ClickHouse client"), buf);             /// client_name
    writeVarUInt(client_version_major, buf);                   /// client_version_major
    writeVarUInt(client_version_minor, buf);                   /// client_version_minor
    writeVarUInt(client_tcp_protocol_version, buf);            /// client_tcp_protocol_version
    writeBinary(String(""), buf);                              /// quota_key (>= 54060)
    writeVarUInt(static_cast<UInt64>(0), buf);                 /// distributed_depth (>= 54448)
    writeVarUInt(client_version_patch, buf);                   /// client_version_patch (TCP, >= 54401)
    writeBinary(static_cast<UInt8>(0), buf);                   /// have OpenTelemetry trace id = no (>= 54442)
    writeVarUInt(static_cast<UInt64>(0), buf);                 /// collaborate_with_initiator (>= 54453)
    writeVarUInt(static_cast<UInt64>(0), buf);                 /// count_participating_replicas
    writeVarUInt(static_cast<UInt64>(0), buf);                 /// number_of_current_replica
    writeVarUInt(static_cast<UInt64>(0), buf);                 /// script_query_number (>= 54475)
    writeVarUInt(static_cast<UInt64>(0), buf);                 /// script_line_number
    writeBinary(static_cast<UInt8>(0), buf);                   /// have_jwt = no (>= 54476)
    writeBinary(String(""), buf);                              /// client_agent (>= 54485)
    writeBinary(false, buf);                                   /// is_internal (>= 54486)
    writeBinary(static_cast<UInt8>(0), buf);                   /// have_current_roles = no (>= 54488)
    writeBinary(String(""), buf);                              /// http_host (>= 54499)
    writeBinary(String(""), buf);                              /// tls_sni (>= 54499)
    buf.finalize();
    return buf.str();
}

class LoggerStateGuard final
{
public:
    explicit LoggerStateGuard(const LoggerPtr & logger_)
        : logger(logger_)
        , channel(logger_->getChannel(), true)
        , level(logger_->getLevel())
    {
    }

    ~LoggerStateGuard()
    {
        logger->setChannel(channel.get());
        logger->setLevel(level);
    }

private:
    LoggerPtr logger;
    Poco::AutoPtr<Poco::Channel> channel;
    int level;
};

}

/// A non-numeric port arriving over the wire must NOT reach the lookup of a service by name
/// in Poco (`SocketAddress::resolveService`). For a SECONDARY_QUERY (where the wire
/// initial_address is consumed verbatim) it must be a catchable error instead.
TEST(ClientInfoRead, MalformedAddressNonNumericPortThrows)
{
    for (const String & bad : {"host:http", "127.0.0.1:notaport", "example.com:80x", "[::1]:abc"})
    {
        ClientInfo info;
        ReadBufferFromOwnString in(makeClientInfoPrefix(ClientInfo::QueryKind::SECONDARY_QUERY, bad));
        try
        {
            info.read(in, DBMS_TCP_PROTOCOL_VERSION);
            FAIL() << "Expected an exception for address: " << bad;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA) << "address: " << bad;
        }
    }
}

TEST(ClientInfoRead, MalformedAddressMissingPortThrows)
{
    for (const String & bad : {"hostonly", "127.0.0.1:", "[::1]"})
    {
        ClientInfo info;
        ReadBufferFromOwnString in(makeClientInfoPrefix(ClientInfo::QueryKind::SECONDARY_QUERY, bad));
        EXPECT_THROW(info.read(in, DBMS_TCP_PROTOCOL_VERSION), Exception) << "address: " << bad;
    }
}

TEST(ClientInfoRead, PortOutOfRangeThrows)
{
    ClientInfo info;
    ReadBufferFromOwnString in(makeClientInfoPrefix(ClientInfo::QueryKind::SECONDARY_QUERY, "127.0.0.1:70000"));
    try
    {
        info.read(in, DBMS_TCP_PROTOCOL_VERSION);
        FAIL() << "Expected an exception for out-of-range port";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA);
    }
}

/// A numeric port is not enough: a non-IP host (e.g. "host:9000" or ":9000") must NOT reach
/// Poco's DNS::hostByName() / gethostbyname() family (also trapped to SIGILL). ClientInfo::write
/// only ever emits an IP literal, so for a SECONDARY_QUERY a non-IP host is corrupted input and
/// must be a catchable error.
TEST(ClientInfoRead, NonIpHostThrows)
{
    for (const String & bad : {"host:9000", ":9000", "example.com:80", "localhost:9000", "[notipv6]:9000"})
    {
        ClientInfo info;
        ReadBufferFromOwnString in(makeClientInfoPrefix(ClientInfo::QueryKind::SECONDARY_QUERY, bad));
        try
        {
            info.read(in, DBMS_TCP_PROTOCOL_VERSION);
            FAIL() << "Expected an exception for address: " << bad;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA) << "address: " << bad;
        }
    }
}

/// A leading-'/' value makes Poco build a UNIX_LOCAL SocketAddress whose host()/port() throw later.
/// ClientInfo::write never emits this form, and every consumer of a SECONDARY_QUERY initial_address
/// calls host()/port(), so it must be rejected here as INCORRECT_DATA rather than parsed into a
/// UNIX_LOCAL address.
TEST(ClientInfoRead, UnixLocalPathThrows)
{
    for (const String & bad : {"/tmp/ch.sock", "/", "/var/run/clickhouse-server/clickhouse-server.sock"})
    {
        ClientInfo info;
        ReadBufferFromOwnString in(makeClientInfoPrefix(ClientInfo::QueryKind::SECONDARY_QUERY, bad));
        try
        {
            info.read(in, DBMS_TCP_PROTOCOL_VERSION);
            FAIL() << "Expected an exception for address: " << bad;
        }
        catch (const Exception & e)
        {
            EXPECT_EQ(e.code(), ErrorCodes::INCORRECT_DATA) << "address: " << bad;
        }
    }
}

/// For an INITIAL_QUERY the server overwrites initial_address with the real peer address
/// (Session::makeQueryContextImpl), so the wire value is discarded. To preserve compatibility with
/// the pre-validation native protocol (which documented a generic host:port), a non-IP / malformed
/// initial_address from an initiating client must be accepted leniently - never resolved, never
/// throwing - and fall back to a default endpoint. The SIGILL guard still holds: the parser never
/// calls a resolver, so the forms below cannot reach getservbyname()/DNS.
TEST(ClientInfoRead, InitialQueryAcceptsNonIpAddressLeniently)
{
    for (const String & value : {"localhost:9000", "host:http", ":9000", "/tmp/ch.sock", "garbage"})
    {
        ClientInfo info;
        ReadBufferFromOwnString in(makeFullClientInfoWire(ClientInfo::QueryKind::INITIAL_QUERY, value));
        ASSERT_NO_THROW(info.read(in, DBMS_TCP_PROTOCOL_VERSION)) << "address: " << value;
        /// Not a valid "ip:port", so it falls back to the default endpoint instead of being resolved.
        EXPECT_EQ(info.initial_address->toString(), Poco::Net::SocketAddress{}.toString()) << "address: " << value;
    }
}

/// A well-formed IP literal plus numeric port (the only form ClientInfo::write ever produces) must
/// still parse for any query kind: a full write -> read round-trip preserves the initial address.
TEST(ClientInfoRead, ValidNumericAddressRoundTrips)
{
    for (const String & good : {"127.0.0.1:9000", "[::1]:9000", "8.8.8.8:0", "0.0.0.0:65535", "[2001:db8::1]:443"})
    {
        ClientInfo out;
        out.query_kind = ClientInfo::QueryKind::INITIAL_QUERY;
        out.initial_user = "default";
        out.initial_query_id = "query-id";
        out.initial_address = Poco::Net::SocketAddress(good);
        out.interface = ClientInfo::Interface::TCP;

        WriteBufferFromOwnString buf;
        out.write(buf, DBMS_TCP_PROTOCOL_VERSION);
        buf.finalize();

        ClientInfo in_info;
        ReadBufferFromString in(buf.str());
        ASSERT_NO_THROW(in_info.read(in, DBMS_TCP_PROTOCOL_VERSION)) << "address: " << good;
        EXPECT_EQ(in_info.initial_address->toString(), good);
    }
}

/// The same valid round-trip must hold for a SECONDARY_QUERY, where the wire initial_address is
/// kept and consumed verbatim (system.query_log, interserver authenticate).
TEST(ClientInfoRead, ValidNumericAddressRoundTripsSecondaryQuery)
{
    for (const String & good : {"10.0.0.1:9000", "[2001:db8::1]:9440"})
    {
        ClientInfo info;
        ReadBufferFromOwnString in(makeFullClientInfoWire(ClientInfo::QueryKind::SECONDARY_QUERY, good));
        ASSERT_NO_THROW(info.read(in, DBMS_TCP_PROTOCOL_VERSION)) << "address: " << good;
        EXPECT_EQ(info.initial_address->toString(), good);
    }
}

/// Numeric IPv4 and IPv6 addresses, with or without numeric ports, must be accepted. For a
/// comma-separated `X-Forwarded-For` chain, the last proxy-appended element is used after trimming.
TEST(ClientInfoForwardedFor, ParsesNumericAddresses)
{
    const auto check_address = [](const String & value, const String & expected_host, UInt16 expected_port)
    {
        ClientInfo info;
        info.forwarded_for = value;

        const auto address = info.getLastForwardedFor();
        ASSERT_TRUE(address) << "address: " << value;
        EXPECT_EQ(address->host().toString(), expected_host) << "address: " << value;
        EXPECT_EQ(address->port(), expected_port) << "address: " << value;
    };

    check_address("123.124.125.126", "123.124.125.126", 0);
    check_address("123.124.125.126:80", "123.124.125.126", 80);
    check_address("2001:db8::1", "2001:db8::1", 0);
    check_address("[2001:db8::1]:443", "2001:db8::1", 443);
    check_address("not-used.example," + String(2, ' ') + "203.0.113.7:65535" + String(2, ' '), "203.0.113.7", 65535);
}

/// Hostnames and malformed endpoints must be rejected without resolver calls. Empty input and an empty
/// last chain element are also rejected, and `getLastForwardedForHost` returns an empty string.
TEST(ClientInfoForwardedFor, RejectsNonNumericAndMalformedAddresses)
{
    for (const String & bad : {
        "localhost",
        "localhost:80",
        "attacker.example:443",
        "127.0.0.1:http",
        "[not-an-ip]:80",
        "[2001:db8::1]",
        "127.0.0.1:65536",
        "127.0.0.1:"})
    {
        ClientInfo info;
        info.forwarded_for = bad;

        std::optional<Poco::Net::SocketAddress> address;
        EXPECT_NO_THROW(address = info.getLastForwardedFor()) << "address: " << bad;
        EXPECT_FALSE(address) << "address: " << bad;
    }

    ClientInfo trailing_whitespace;
    trailing_whitespace.forwarded_for = "127.0.0.1," + String(3, ' ');
    EXPECT_FALSE(trailing_whitespace.getLastForwardedFor());

    ClientInfo empty;
    EXPECT_FALSE(empty.getLastForwardedFor());

    ClientInfo hostname;
    hostname.forwarded_for = "localhost";
    EXPECT_EQ(hostname.getLastForwardedForHost(), "");
}

    /// Successful and rejected results are reused while `forwarded_for` is unchanged,
    /// including by copies sharing the cache, so repeated access logs an invalid value once.
TEST(ClientInfoForwardedFor, LogsEachRejectedAddressOnlyOnce)
{
    std::ostringstream log_output; // STYLE_CHECK_ALLOW_STD_STRING_STREAM
    auto stream_channel = Poco::AutoPtr<Poco::StreamChannel>(new Poco::StreamChannel(log_output));
    auto log = getLogger("ClientInfo");
    LoggerStateGuard logger_state_guard(log);
    log->setChannel(stream_channel.get());
    log->setLevel("debug");

    ClientInfo info;
    info.forwarded_for = "attacker.example";
    EXPECT_FALSE(info.getLastForwardedFor());
    EXPECT_EQ(info.getLastForwardedForHost(), "");
    EXPECT_FALSE(info.getLastForwardedFor());

    /// Copies initially share the cached result. Changing `forwarded_for` on a copy causes its next lookup
    /// to install a new cache entry without affecting the entry used by the original object.
    ClientInfo copied_info = info;
    EXPECT_FALSE(copied_info.getLastForwardedFor());
    copied_info.forwarded_for = "second-attacker.example";
    EXPECT_FALSE(copied_info.getLastForwardedFor());
    EXPECT_EQ(copied_info.getLastForwardedForHost(), "");
    EXPECT_FALSE(info.getLastForwardedFor());

    const String log_text = log_output.str();
    for (const String & rejected : {"attacker.example", "second-attacker.example"})
    {
        const String message = fmt::format("Invalid address in `X-Forwarded-For` HTTP header: '{}'", rejected);
        const auto first_position = log_text.find(message);
        ASSERT_NE(first_position, std::string::npos);
        EXPECT_EQ(log_text.find(message, first_position + message.size()), std::string::npos);
    }
}

/// `current_roles` is tri-state: nullopt = not sent (remote keeps defaults), empty = SET ROLE NONE (remote
/// drops defaults), non-empty = active roles. Empty must round-trip as empty, not collapse to nullopt.
TEST(ClientInfoRead, CurrentRolesRoundTripsTriState)
{
    auto round_trip = [](const std::optional<std::vector<String>> & roles)
    {
        ClientInfo out;
        out.query_kind = ClientInfo::QueryKind::INITIAL_QUERY;
        out.initial_user = "default";
        out.initial_query_id = "query-id";
        out.initial_address = std::make_optional<Poco::Net::SocketAddress>("127.0.0.1:9000");
        out.interface = ClientInfo::Interface::TCP;
        out.current_roles = roles;

        WriteBufferFromOwnString buf;
        out.write(buf, DBMS_TCP_PROTOCOL_VERSION);
        buf.finalize();

        ClientInfo in_info;
        ReadBufferFromString in(buf.str());
        in_info.read(in, DBMS_TCP_PROTOCOL_VERSION);
        return in_info.current_roles;
    };

    /// Not sent stays not sent.
    EXPECT_FALSE(round_trip(std::nullopt).has_value());

    /// SET ROLE NONE: empty-but-present survives as an empty list, not nullopt.
    auto none = round_trip(std::vector<String>{});
    ASSERT_TRUE(none.has_value());
    EXPECT_TRUE(none->empty());

    /// Active roles round-trip verbatim.
    auto some = round_trip(std::vector<String>{"role_a", "role_b"});
    ASSERT_TRUE(some.has_value());
    EXPECT_EQ(*some, (std::vector<String>{"role_a", "role_b"}));
}

/// `http_host` and `tls_sni` are forwarded from revision 54499: an older peer is not sent them and sends none.
/// They do not depend on the interface: the interface of a query that came over HTTP changes on the way
/// (to `TCP_INTERSERVER` on a server that got it through a cluster with a secret, to `LOCAL` in the web terminal).
TEST(ClientInfoRead, HTTPHostAndTLSSNIAreGatedByRevision)
{
    for (auto interface : {ClientInfo::Interface::HTTP, ClientInfo::Interface::TCP, ClientInfo::Interface::TCP_INTERSERVER, ClientInfo::Interface::LOCAL})
    {
        ClientInfo out;
        out.query_kind = ClientInfo::QueryKind::SECONDARY_QUERY;
        out.initial_user = "default";
        out.initial_query_id = "query-id";
        out.initial_address = std::make_optional<Poco::Net::SocketAddress>("127.0.0.1:9000");
        out.interface = interface;
        out.http_host = "some.host:8443";
        out.tls_sni = "some.host";

        auto round_trip = [&](UInt64 revision)
        {
            WriteBufferFromOwnString buf;
            out.write(buf, revision);
            buf.finalize();

            ClientInfo in_info;
            ReadBufferFromString in(buf.str());
            in_info.read(in, revision);
            EXPECT_TRUE(in.eof()) << "revision: " << revision << ", interface: " << static_cast<int>(interface);
            return in_info;
        };

        const auto current = round_trip(DBMS_MIN_REVISION_WITH_HTTP_HOST_AND_TLS_SNI_IN_CLIENT_INFO);
        EXPECT_EQ(current.http_host, "some.host:8443") << "interface: " << static_cast<int>(interface);
        EXPECT_EQ(current.tls_sni, "some.host") << "interface: " << static_cast<int>(interface);

        const auto older = round_trip(DBMS_MIN_REVISION_WITH_HTTP_HOST_AND_TLS_SNI_IN_CLIENT_INFO - 1);
        EXPECT_TRUE(older.http_host.empty()) << "interface: " << static_cast<int>(interface);
        EXPECT_TRUE(older.tls_sni.empty()) << "interface: " << static_cast<int>(interface);
    }
}

/// `count_participating_replicas` says from revision 54500 that the initiator coordinates a parallel replicas read: an older peer
/// is not sent it, and what it sends is not taken.
TEST(ClientInfoRead, CountParticipatingReplicasIsGatedByRevision)
{
    ClientInfo out;
    out.query_kind = ClientInfo::QueryKind::SECONDARY_QUERY;
    out.initial_user = "default";
    out.initial_query_id = "query-id";
    out.initial_address = std::make_optional<Poco::Net::SocketAddress>("127.0.0.1:9000");
    out.interface = ClientInfo::Interface::TCP;
    out.collaborate_with_initiator = true;
    out.count_participating_replicas = 3;
    out.number_of_current_replica = 1;

    auto round_trip = [&](UInt64 write_revision, UInt64 read_revision)
    {
        WriteBufferFromOwnString buf;
        out.write(buf, write_revision);
        buf.finalize();

        ClientInfo in_info;
        ReadBufferFromString in(buf.str());
        in_info.read(in, read_revision);
        EXPECT_TRUE(in.eof()) << "write revision: " << write_revision << ", read revision: " << read_revision;
        EXPECT_TRUE(in_info.collaborate_with_initiator);
        EXPECT_EQ(in_info.number_of_current_replica, 1);
        return in_info.count_participating_replicas;
    };

    constexpr UInt64 revision = DBMS_MIN_REVISION_WITH_PARALLEL_REPLICAS_COORDINATOR_IN_CLIENT_INFO;
    EXPECT_EQ(round_trip(revision, revision), 3);
    EXPECT_EQ(round_trip(revision - 1, revision - 1), 0);
    /// The layout is the same at both revisions, so each side is checked alone: the value is not sent to an older peer,
    /// and it is not taken from an older peer, which may forward a value that it received.
    EXPECT_EQ(round_trip(revision - 1, revision), 0);
    EXPECT_EQ(round_trip(revision, revision - 1), 0);
}

/// A full `ClientInfo` wire payload whose `current_roles` declares `declared_roles` names, the first of
/// which declares `declared_name_size` bytes, with no role bytes following: the declared sizes come
/// from the peer, and in interserver mode they are read before the secret hash of the query is checked.
static String makeClientInfoWireWithOversizedRoles(UInt64 declared_roles, UInt64 declared_name_size)
{
    String wire = makeFullClientInfoWire(ClientInfo::QueryKind::SECONDARY_QUERY, "127.0.0.1:9000");
    /// Drop the trailing `have_current_roles = no` and the empty `http_host` and `tls_sni` that follow it.
    wire.resize(wire.size() - 3);

    WriteBufferFromString buf(wire, AppendModeTag{});
    writeBinary(static_cast<UInt8>(1), buf);
    writeVarUInt(declared_roles, buf);
    if (declared_roles)
        writeVarUInt(declared_name_size, buf);
    buf.finalize();
    return wire;
}

TEST(ClientInfoRead, CurrentRolesCountIsBounded)
{
    /// The vector would be resized to the declared count before any role name arrives.
    ClientInfo info;
    ReadBufferFromOwnString in(makeClientInfoWireWithOversizedRoles(1ULL << 30, 0));
    try
    {
        info.read(in, DBMS_TCP_PROTOCOL_VERSION);
        FAIL() << "a current roles count of a gigabyte was accepted";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::TOO_LARGE_ARRAY_SIZE) << e.displayText();
    }
}

TEST(ClientInfoRead, CurrentRoleNameSizeIsBounded)
{
    /// A role name would be resized to its declared size before its value arrives.
    ClientInfo info;
    ReadBufferFromOwnString in(makeClientInfoWireWithOversizedRoles(1, 1ULL << 30));
    try
    {
        info.read(in, DBMS_TCP_PROTOCOL_VERSION);
        FAIL() << "a role name of a gigabyte was accepted";
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), ErrorCodes::TOO_LARGE_STRING_SIZE) << e.displayText();
    }
}

/// An older peer can forward a server-initiated query whose context was never filled with a
/// version, so `client_version_*` arrives as 0.0.0 over the wire and `read` overwrites the seed
/// taken from the session. `setClientVersionFromConnectionIfUnknown` must then restore the peer's
/// version from the connection hello, so that version-gated compatibility logic and the
/// zero-version check in `RemoteQueryExecutor` on the next hop do not misfire during a rolling
/// upgrade. This mirrors the exact `TCPHandler::receiveQuery` sequence: seed, read, normalize.
TEST(ClientInfoVersionFromConnection, ZeroWireVersionFilledFromConnectionHello)
{
    ClientInfo info;
    info.connection_client_version_major = 26;
    info.connection_client_version_minor = 7;
    info.connection_client_version_patch = 1;
    info.connection_tcp_protocol_version = DBMS_TCP_PROTOCOL_VERSION;

    ReadBufferFromOwnString in(makeFullClientInfoWire(ClientInfo::QueryKind::SECONDARY_QUERY, "127.0.0.1:9000", 0, 0, 0, 0));
    ASSERT_NO_THROW(info.read(in, DBMS_TCP_PROTOCOL_VERSION));
    ASSERT_EQ(info.client_version_major, 0u);

    info.setClientVersionFromConnectionIfUnknown();

    EXPECT_EQ(info.client_version_major, 26u);
    EXPECT_EQ(info.client_version_minor, 7u);
    EXPECT_EQ(info.client_version_patch, 1u);
    EXPECT_EQ(info.client_tcp_protocol_version, DBMS_TCP_PROTOCOL_VERSION);
}

/// A known (non-zero) wire version is authoritative: it identifies the initial client, which may
/// differ from the immediate peer, and must never be replaced by the connection hello version.
TEST(ClientInfoVersionFromConnection, KnownWireVersionIsKept)
{
    ClientInfo info;
    info.connection_client_version_major = 26;
    info.connection_client_version_minor = 7;
    info.connection_client_version_patch = 1;
    info.connection_tcp_protocol_version = DBMS_TCP_PROTOCOL_VERSION;

    ReadBufferFromOwnString in(makeFullClientInfoWire(ClientInfo::QueryKind::SECONDARY_QUERY, "127.0.0.1:9000", 25, 3, 2, 54467));
    ASSERT_NO_THROW(info.read(in, DBMS_TCP_PROTOCOL_VERSION));

    info.setClientVersionFromConnectionIfUnknown();

    EXPECT_EQ(info.client_version_major, 25u);
    EXPECT_EQ(info.client_version_minor, 3u);
    EXPECT_EQ(info.client_version_patch, 2u);
    EXPECT_EQ(info.client_tcp_protocol_version, 54467u);
}

/// Without a connection hello version (e.g. a synthesized local context, not a TCP connection)
/// there is nothing trustworthy to fill from, so the zero version must stay zero - the sender-side
/// check in `RemoteQueryExecutor` is what reports such a context as a logical error.
TEST(ClientInfoVersionFromConnection, NoConnectionVersionIsNoop)
{
    ClientInfo info;
    info.setClientVersionFromConnectionIfUnknown();

    EXPECT_EQ(info.client_version_major, 0u);
    EXPECT_EQ(info.client_version_minor, 0u);
    EXPECT_EQ(info.client_version_patch, 0u);
    EXPECT_EQ(info.client_tcp_protocol_version, 0u);
}
