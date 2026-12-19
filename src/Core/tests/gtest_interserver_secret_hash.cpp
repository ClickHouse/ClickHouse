#include "config.h"

#if USE_SSL

#include <gtest/gtest.h>

#include <Client/Connection.h>
#include <Core/InterserverSecretHash.h>
#include <Core/ProtocolDefines.h>
#include <Common/Exception.h>
#include <Common/OpenSSLHelpers.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteBufferFromString.h>
#include <Interpreters/ClientInfo.h>

#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>

#include <thread>

using namespace DB;
using namespace std::string_literals;

namespace
{

constexpr UInt64 legacy = DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V3 - 1;
constexpr UInt64 framed = DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V3;
constexpr UInt64 with_address = DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V4;

struct Fields
{
    std::string salt = "salt";
    UInt64 nonce = 7;
    std::string query = "SELECT 1";
    std::string query_id = "qid";
    std::string initial_user = "alice";
    std::string external_roles = "\x00"s;
    std::optional<std::vector<String>> current_roles;
    std::string initial_address = "10.0.0.1:9000";
};

std::string hash(UInt64 revision, const Fields & f)
{
    return calculateInterserverQueryHash(
        revision, f.salt, f.nonce, "secret", f.query, f.query_id, f.initial_user, f.external_roles, f.current_roles,
        f.initial_address);
}

/// Pairs of field values whose concatenation is the same, so only a framed hash tells them apart.
std::vector<std::pair<Fields, Fields>> resplitPairs()
{
    std::vector<std::pair<Fields, Fields>> pairs;
    auto add = [&](auto modify_first, auto modify_second)
    {
        Fields first;
        Fields second;
        modify_first(first);
        modify_second(second);
        pairs.emplace_back(std::move(first), std::move(second));
    };

    /// `initial_user` moved into `query_id`, which leaves an empty user.
    add([](Fields & f) { f.query_id = "q1"; f.initial_user = "alice"; },
        [](Fields & f) { f.query_id = "q1alice"; f.initial_user = ""; });
    add([](Fields & f) { f.query = "SELECT 1"; f.query_id = "q"; },
        [](Fields & f) { f.query = "SELECT "; f.query_id = "1q"; });
    add([](Fields & f) { f.initial_user = "alice"; f.external_roles = "\x00"s; },
        [](Fields & f) { f.initial_user = "alic"; f.external_roles = "e\x00"s; });
    /// The current roles moved into the external roles.
    add([](Fields & f) { f.external_roles = "\x01\x01" "a"s; f.current_roles = std::vector<String>{"b"}; },
        [](Fields & f) { f.external_roles = "\x01\x01" "a" "\x01\x01" "b"s; f.current_roles.reset(); });
    /// An empty list of current roles against an absent one, with its byte moved into the external roles.
    add([](Fields & f) { f.external_roles = ""; f.current_roles = std::vector<String>{}; },
        [](Fields & f) { f.external_roles = "\x00"s; f.current_roles.reset(); });
    add([](Fields & f) { f.salt = "s1"; f.nonce = 2; },
        [](Fields & f) { f.salt = "s"; f.nonce = 12; });
    return pairs;
}

}

/// Peers older than `DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V3` compute this hash, so it must not change.
TEST(InterserverSecretHash, LegacyHashIsUnchanged)
{
    Fields f;
    f.external_roles = "\x01\x01" "x"s;
    const std::string prefix = "salt" "7" "secret" "SELECT 1" "qid" "alice";

    EXPECT_EQ(hash(legacy, f), encodeSHA256(prefix + f.external_roles));

    f.current_roles = std::vector<String>{"r"};
    EXPECT_EQ(hash(legacy, f), encodeSHA256(prefix + f.external_roles + "\x01\x01" "r"s));

    /// Below these revisions the external and the current roles were not part of the hash.
    EXPECT_EQ(hash(DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_CURRENT_ROLES - 1, f), encodeSHA256(prefix + f.external_roles));
    EXPECT_EQ(hash(DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_EXTERNALLY_GRANTED_ROLES - 1, f), encodeSHA256(prefix));
}

TEST(InterserverSecretHash, LegacyHashDoesNotSeparateFields)
{
    for (const auto & [first, second] : resplitPairs())
        EXPECT_EQ(hash(legacy, first), hash(legacy, second));
}

TEST(InterserverSecretHash, FramedHashSeparatesFields)
{
    for (const auto revision : {framed, with_address})
        for (const auto & [first, second] : resplitPairs())
            EXPECT_NE(hash(revision, first), hash(revision, second));
}

/// Each field is prefixed with its size in decimal and `:`, and the current roles are always a field.
TEST(InterserverSecretHash, FramedHashLayout)
{
    Fields f;
    EXPECT_EQ(
        hash(framed, f),
        encodeSHA256("4:salt" "1:7" "6:secret" "8:SELECT 1" "3:qid" "5:alice" "1:\x00" "0:"s));

    f.current_roles = std::vector<String>{"r"};
    EXPECT_EQ(
        hash(framed, f),
        encodeSHA256("4:salt" "1:7" "6:secret" "8:SELECT 1" "3:qid" "5:alice" "1:\x00" "3:\x01\x01r"s));
}

/// From `DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V4` the initial address is the last field.
TEST(InterserverSecretHash, HashWithAddressLayout)
{
    Fields f;
    EXPECT_EQ(
        hash(with_address, f),
        encodeSHA256("4:salt" "1:7" "6:secret" "8:SELECT 1" "3:qid" "5:alice" "1:\x00" "0:" "13:10.0.0.1:9000"s));
}

/// The shard checks the `HOST` restriction of the initial user against the initial address, so a relay must not
/// be able to change it, and must not move bytes between it and the current roles.
TEST(InterserverSecretHash, HashWithAddressBindsAddress)
{
    Fields first;
    Fields second;
    second.initial_address = "192.0.2.123:2222";
    EXPECT_NE(hash(with_address, first), hash(with_address, second));

    first.current_roles = std::vector<String>{"1"};
    first.initial_address = "0.0.0.1:9000";
    second.current_roles.reset();
    second.initial_address = "\x01\x01" "10.0.0.1:9000"s;
    EXPECT_NE(hash(with_address, first), hash(with_address, second));
}

/// Both sides hash the text form of the address: the initiator the one it sends, the shard the one it parsed.
TEST(InterserverSecretHash, InitialAddressTextSurvivesTheWire)
{
    for (const auto * address : {"10.9.8.7:12345", "0.0.0.0:0", "[2001:db8::1]:9000", "[::ffff:10.0.0.1]:9000"})
    {
        ClientInfo sent;
        sent.query_kind = ClientInfo::QueryKind::SECONDARY_QUERY;
        sent.initial_user = "alice";
        sent.initial_address = Poco::Net::SocketAddress(address);

        WriteBufferFromOwnString out;
        sent.write(out, DBMS_TCP_PROTOCOL_VERSION);
        out.finalize();

        ClientInfo received;
        ReadBufferFromString in(out.str());
        received.read(in, DBMS_TCP_PROTOCOL_VERSION);

        ASSERT_TRUE(received.initial_address.has_value()) << address;
        EXPECT_EQ(received.initial_address->toString(), sent.initial_address->toString()) << address;
    }
}

/// A real initiator declares a revision that uses the framed hash, and marks its salt so that a lowered revision
/// is refused.
TEST(InterserverSecretHash, InitiatorHelloDeclaresV4AndMarksTheSalt)
{
    Poco::Net::ServerSocket listener(Poco::Net::SocketAddress("127.0.0.1", 0));
    const Poco::Timespan timeout(10, 0);
    Connection connection(
        "127.0.0.1", listener.address().port(), "", "default", "", "notchunked", "notchunked",
        SSHKey(), /*jwt*/ "", /*quota_key*/ "", /*cluster*/ "test_cluster", /*cluster_secret*/ "secret", "client",
        Protocol::Compression::Disable, Protocol::Secure::Disable, /*tls_sni_override*/ "", /*bind_host*/ "");

    UInt64 revision = 0;
    String user;
    String salt;
    String peer_error;
    std::thread peer([&]
    {
        try
        {
            if (!listener.poll(timeout, Poco::Net::Socket::SELECT_READ))
            {
                peer_error = "no connection";
                return;
            }
            Poco::Net::StreamSocket socket = listener.acceptConnection();
            socket.setReceiveTimeout(timeout);
            ReadBufferFromPocoSocket in(socket);

            UInt64 packet_type = 0;
            UInt64 version = 0;
            String value;
            readVarUInt(packet_type, in); /// Client::Hello
            readStringBinary(value, in); /// client name
            readVarUInt(version, in); /// major
            readVarUInt(version, in); /// minor
            readVarUInt(revision, in);
            readStringBinary(value, in); /// default database
            readStringBinary(user, in);
            readStringBinary(value, in); /// password
            readStringBinary(value, in); /// cluster
            readStringBinary(salt, in);
            socket.close();
        }
        catch (...)
        {
            peer_error = getCurrentExceptionMessage(false);
        }
    });

    /// The listener closes the connection instead of answering the Hello.
    EXPECT_ANY_THROW(connection.forceConnected(
        ConnectionTimeouts().withConnectionTimeout(timeout).withSendTimeout(timeout).withReceiveTimeout(timeout)
            .withHandshakeTimeout(timeout)));
    peer.join();

    ASSERT_EQ(peer_error, "");
    EXPECT_EQ(user, EncodedUserInfo::USER_INTERSERVER_MARKER);
    EXPECT_EQ(revision, DBMS_TCP_PROTOCOL_VERSION);
    EXPECT_GE(revision, DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V4);
    EXPECT_EQ(salt.size(), 32);
    EXPECT_TRUE(salt.starts_with(INTERSERVER_SALT_MARKER_V3));
    EXPECT_TRUE(salt.starts_with(INTERSERVER_SALT_MARKER_V4));
}

#endif
