#include "config.h"

#if USE_HDFS && USE_SSL

#include <gtest/gtest.h>
#include <Common/tests/gtest_unset_environment_variable.h>

#include <Access/KerberosInit.h>
#include <Storages/ObjectStorage/HDFS/Client/Client.h>
#include <Storages/ObjectStorage/HDFS/Client/ClientConfig.h>
#include <Storages/ObjectStorage/HDFS/Client/KerberosSASL.h>
#include <Storages/ObjectStorage/HDFS/Client/Protocol.h>
#include <Storages/ObjectStorage/HDFS/Client/RPC.h>
#include <Storages/ObjectStorage/HDFS/HDFSCommon.h>

#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/KDCClient.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Messages.h>
#include <Common/Kerberos/tests/KerberosFakeKDC.h>
#include <Common/Kerberos/tests/KerberosTemporaryReplayCache.h>
#include <Common/tests/gtest_global_context.h>
#include <Interpreters/Context.h>
#include <IO/ProtobufWire.h>
#include <base/clickhouseGetEnv.h>
#include <base/scope_guard.h>
#include <base/unaligned.h>

#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/StreamSocket.h>
#include <Poco/Util/MapConfiguration.h>
#include <Poco/Util/XMLConfiguration.h>

#include <filesystem>
#include <fstream>
#include <optional>
#include <thread>

using namespace DB;
using namespace DB::Kerberos;

namespace DB::ErrorCodes
{
extern const int ACCESS_DENIED;
extern const int INCORRECT_DATA;
extern const int KERBEROS_ERROR;
extern const int SUPPORT_IS_DISABLED;
}

namespace
{

/// The replay caches of the test acceptors, in a temporary directory removed at exit.
TemporaryReplayCache & temporaryReplayCaches()
{
    static TemporaryReplayCache caches;
    return caches;
}

void put16(String & out, UInt16 value)
{
    char bytes[2];
    unalignedStoreBigEndian<UInt16>(bytes, value);
    out.append(bytes, 2);
}

void put32(String & out, UInt32 value)
{
    char bytes[4];
    unalignedStoreBigEndian<UInt32>(bytes, value);
    out.append(bytes, 4);
}

void putCounted(String & out, std::string_view value)
{
    put16(out, static_cast<UInt16>(value.size()));
    out.append(value);
}

/// A keytab file of format `0x0502` with one key.
std::shared_ptr<const Keytab> makeKeytab(const PrincipalName & principal, const EncryptionKey & key, UInt32 kvno)
{
    String entry;
    put16(entry, static_cast<UInt16>(principal.components.size()));
    putCounted(entry, principal.realm);
    for (const auto & component : principal.components)
        putCounted(entry, component);
    put32(entry, static_cast<UInt32>(principal.type));
    put32(entry, 1700000000);
    entry.push_back(static_cast<char>(kvno));
    put16(entry, static_cast<UInt16>(key.type));
    putCounted(entry, key.value);
    put32(entry, kvno);

    String bytes("\x05\x02", 2);
    put32(bytes, static_cast<UInt32>(entry.size()));
    bytes += entry;
    return std::make_shared<const Keytab>(Keytab::parse(bytes));
}

void writePrincipalName(ASN1::Writer & writer, const PrincipalName & name)
{
    writer.writeSequence([&](ASN1::Writer & sequence)
    {
        sequence.writeContext(0, [&](ASN1::Writer & field) { field.writeInteger(name.type); });
        sequence.writeContext(1, [&](ASN1::Writer & field)
        {
            field.writeSequence([&](ASN1::Writer & components)
            {
                for (const auto & component : name.components)
                    components.writeGeneralString(component);
            });
        });
    });
}

/// The KDC side of `EncTicketPart`, for tests only.
String encodeEncTicketPart(const EncTicketPart & part)
{
    ASN1::Writer writer;
    writer.writeApplication(MessageType::ENC_TICKET_PART, [&](ASN1::Writer & application)
    {
        application.writeSequence([&](ASN1::Writer & sequence)
        {
            sequence.writeContext(0, [&](ASN1::Writer & field) { field.writeFlags(part.flags); });
            sequence.writeContext(1, [&](ASN1::Writer & field)
            {
                field.writeSequence([&](ASN1::Writer & key)
                {
                    key.writeContext(0, [&](ASN1::Writer & value) { value.writeInteger(part.key.type); });
                    key.writeContext(1, [&](ASN1::Writer & value) { value.writeOctetString(part.key.value); });
                });
            });
            sequence.writeContext(2, [&](ASN1::Writer & field) { field.writeGeneralString(part.client.realm); });
            sequence.writeContext(3, [&](ASN1::Writer & field) { writePrincipalName(field, part.client); });
            sequence.writeContext(4, [&](ASN1::Writer & field)
            {
                field.writeSequence([&](ASN1::Writer & transited)
                {
                    transited.writeContext(0, [&](ASN1::Writer & value) { value.writeInteger(1); });
                    transited.writeContext(1, [&](ASN1::Writer & value) { value.writeOctetString(""); });
                });
            });
            sequence.writeContext(5, [&](ASN1::Writer & field) { field.writeGeneralizedTime(part.auth_time); });
            if (part.start_time)
                sequence.writeContext(6, [&](ASN1::Writer & field) { field.writeGeneralizedTime(*part.start_time); });
            sequence.writeContext(7, [&](ASN1::Writer & field) { field.writeGeneralizedTime(part.end_time); });
        });
    });
    return writer.release();
}

/// The KDC of a test: the key of the namenode and service tickets of `alice` for it.
struct TestKDC
{
    PrincipalName client = PrincipalName::parse("alice@TEST.REALM");
    PrincipalName server;
    EncryptionKey service_key = generateRandomKey(static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96));
    UInt32 kvno = 2;

    explicit TestKDC(const String & server_principal = "nn/localhost@TEST.REALM")
        : server(PrincipalName::parse(server_principal))
    {
    }

    std::shared_ptr<const Keytab> keytab() const { return makeKeytab(server, service_key, kvno); }

    Credential issue(Int64 lifetime = 3600) const
    {
        const Int64 now = currentTime().seconds;
        EncTicketPart part;
        part.flags = TicketFlag::PRE_AUTHENT;
        part.key = generateRandomKey(static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96));
        part.client = client;
        part.auth_time = now - 60;
        part.start_time = now - 60;
        part.end_time = now + lifetime;

        Ticket ticket;
        ticket.server = server;
        ticket.encrypted_part.encryption_type = service_key.type;
        ticket.encrypted_part.key_version = kvno;
        ticket.encrypted_part.cipher = encrypt(service_key, KeyUsage::TICKET, encodeEncTicketPart(part));

        Credential credential;
        credential.client = client;
        credential.server = server;
        credential.session_key = part.key;
        credential.auth_time = now - 60;
        credential.start_time = now - 60;
        credential.end_time = now + lifetime;
        credential.ticket_flags = part.flags;
        credential.ticket = encodeTicket(ticket);
        return credential;
    }

    std::unique_ptr<GSSKerberosAcceptor> makeAcceptor() const
    {
        return std::make_unique<GSSKerberosAcceptor>(
            keytab(), std::nullopt, GSSKerberosAcceptor::DEFAULT_CLOCK_SKEW, temporaryReplayCaches().fresh());
    }
};

template <typename F>
void expectError(F && function, int code, std::string_view text)
{
    try
    {
        function();
        ADD_FAILURE() << "no exception, expected: " << text;
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), code) << e.message();
        EXPECT_NE(e.message().find(text), String::npos) << e.message();
    }
}

String offer(UInt8 layers, UInt32 max_size = 0x10000)
{
    String result(1, static_cast<char>(layers));
    result.push_back(static_cast<char>((max_size >> 16) & 0xFF));
    result.push_back(static_cast<char>((max_size >> 8) & 0xFF));
    result.push_back(static_cast<char>(max_size & 0xFF));
    return result;
}

/// The steps of `GssKrb5Server` of Java up to the offer: returns the client and the acceptor, ready for the offer.
struct Session
{
    std::unique_ptr<GSSKerberosAcceptor> acceptor;
    std::unique_ptr<HDFS::GSSAPIClient> client;
};

Session establish(const TestKDC & kdc)
{
    Session session;
    session.acceptor = kdc.makeAcceptor();
    session.client = std::make_unique<HDFS::GSSAPIClient>(std::make_unique<GSSKerberosInitiator>(kdc.issue(), HDFS::getGSSAPIRequestFlags()));
    const String request = session.client->evaluate("");
    const String reply = session.acceptor->step(request);
    EXPECT_TRUE(session.acceptor->isComplete());
    EXPECT_FALSE(reply.empty());
    EXPECT_EQ(session.client->evaluate(reply), "");
    EXPECT_FALSE(session.client->isComplete());
    return session;
}

struct EnvironmentGuard
{
    EnvironmentGuard(const char * name_, const String & value) : name(name_)
    {
        if (const char * old = clickhouseGetEnv(name_))
            saved = old;
        ::setenv(name_, value.c_str(), 1); // NOLINT(concurrency-mt-unsafe)
    }

    ~EnvironmentGuard()
    {
        if (saved)
            ::setenv(name, saved->c_str(), 1); // NOLINT(concurrency-mt-unsafe)
        else
            unsetEnvironmentVariable(name);
    }

    const char * name;
    std::optional<String> saved;
};

/// A directory with `krb5.conf` (default realm `TEST.REALM`, selected with `KRB5_CONFIG`) and a credential cache of `alice`.
class KerberosEnvironment
{
public:
    explicit KerberosEnvironment(const VectorWithMemoryTracking<Credential> & credentials)
        : directory(makeDirectory())
        , krb5_config("KRB5_CONFIG", (directory / "krb5.conf").string())
    {
        std::ofstream(directory / "krb5.conf") << "[libdefaults]\n    default_realm = TEST.REALM\n";
        CredentialCacheContents contents;
        contents.default_principal = PrincipalName::parse("alice@TEST.REALM");
        contents.credentials = credentials;
        storeCredentialCache(getCacheName(), contents);
    }

    ~KerberosEnvironment()
    {
        std::error_code error;
        std::filesystem::remove_all(directory, error);
    }

    String getCacheName() const { return "FILE:" + (directory / "ccache").string(); }
    String getMissingCacheName() const { return (directory / "missing").string(); }

private:
    static std::filesystem::path makeDirectory()
    {
        String pattern = (std::filesystem::temp_directory_path() / "hdfs_kerberos_test_XXXXXX").string();
        if (::mkdtemp(pattern.data()) == nullptr)
            throw std::runtime_error("mkdtemp failed");
        return pattern;
    }

    std::filesystem::path directory;
    EnvironmentGuard krb5_config;
};

}


TEST(HDFSKerberosSASL, SecurityLayerNone)
{
    TestKDC kdc;
    /// What Hadoop offers with `hadoop.rpc.protection` `authentication`, and with all three values.
    for (UInt8 layers : {UInt8{0x01}, UInt8{0x07}, UInt8{0x03}, UInt8{0x05}})
    {
        Session session = establish(kdc);
        const String selection = session.client->evaluate(session.acceptor->wrap(offer(layers), /* confidential= */ false));
        ASSERT_TRUE(session.client->isComplete());
        const auto unwrapped = session.acceptor->unwrap(selection);
        EXPECT_EQ(unwrapped.message, String("\x01\x00\x00\x00", 4));
        EXPECT_FALSE(unwrapped.confidential);
        /// `SUCCESS` without a token, or with an empty one.
        EXPECT_EQ(session.client->evaluate(""), "");
        expectError([&] { session.client->evaluate("x"); }, ErrorCodes::INCORRECT_DATA, "after the security layer negotiation");
    }
}

TEST(HDFSKerberosSASL, ConfidentialOfferAndFlags)
{
    TestKDC kdc;
    Session session = establish(kdc);
    const String selection = session.client->evaluate(session.acceptor->wrap(offer(0x01), /* confidential= */ true));
    EXPECT_TRUE(session.client->isComplete());
    EXPECT_EQ(session.acceptor->unwrap(selection).message, String("\x01\x00\x00\x00", 4));
    const UInt32 flags = session.acceptor->getFlags();
    EXPECT_TRUE(flags & GSSFlag::MUTUAL);
    EXPECT_TRUE(flags & GSSFlag::SEQUENCE);
    EXPECT_TRUE(flags & GSSFlag::INTEGRITY);
    EXPECT_TRUE(flags & GSSFlag::CONFIDENTIALITY);
    EXPECT_EQ(session.acceptor->getClientPrincipal().toString(), "alice@TEST.REALM");
}

TEST(HDFSKerberosSASL, EmptyChallengeBeforeOffer)
{
    TestKDC kdc;
    Session session = establish(kdc);
    EXPECT_EQ(session.client->evaluate(""), "");
    EXPECT_FALSE(session.client->isComplete());
    session.client->evaluate(session.acceptor->wrap(offer(0x01), false));
    EXPECT_TRUE(session.client->isComplete());
}

TEST(HDFSKerberosSASL, ProtectionRequired)
{
    TestKDC kdc;
    /// `hadoop.rpc.protection` `integrity` or `privacy`: the layer "none" is not offered.
    for (UInt8 layers : {UInt8{0x00}, UInt8{0x02}, UInt8{0x04}, UInt8{0x06}})
    {
        Session session = establish(kdc);
        expectError([&] { session.client->evaluate(session.acceptor->wrap(offer(layers), false)); },
            ErrorCodes::SUPPORT_IS_DISABLED, "requires a signed or encrypted connection");
        EXPECT_FALSE(session.client->isComplete());
    }
}

TEST(HDFSKerberosSASL, MalformedOffer)
{
    TestKDC kdc;
    for (const String & bad : {String(), String("\x01\x00\x00", 3), String("\x01\x00\x00\x00\x00", 5)})
    {
        Session session = establish(kdc);
        expectError([&] { session.client->evaluate(session.acceptor->wrap(bad, false)); },
            ErrorCodes::KERBEROS_ERROR, fmt::format("Invalid security layer offer of size {} from HDFS", bad.size()));
    }

    /// A modified token, and a token that is not wrapped at all.
    {
        Session session = establish(kdc);
        String token = session.acceptor->wrap(offer(0x01), false);
        token.back() ^= 1;
        EXPECT_THROW(session.client->evaluate(token), DB::Exception);
    }
    {
        Session session = establish(kdc);
        EXPECT_THROW(session.client->evaluate(offer(0x01)), DB::Exception);
    }
}

TEST(HDFSKerberosSASL, NoMutualAuthentication)
{
    TestKDC kdc;
    HDFS::GSSAPIClient client(std::make_unique<GSSKerberosInitiator>(kdc.issue(), GSSFlag::SEQUENCE));
    expectError([&] { client.evaluate(""); }, ErrorCodes::KERBEROS_ERROR, "no mutual authentication");
}

TEST(HDFSKerberosSASL, ReplyOfAnotherServer)
{
    TestKDC kdc;
    TestKDC other_kdc("nn/other@TEST.REALM");
    HDFS::GSSAPIClient client(std::make_unique<GSSKerberosInitiator>(kdc.issue(), HDFS::getGSSAPIRequestFlags()));
    client.evaluate("");
    HDFS::GSSAPIClient other(std::make_unique<GSSKerberosInitiator>(other_kdc.issue(), HDFS::getGSSAPIRequestFlags()));
    const String other_reply = other_kdc.makeAcceptor()->step(other.evaluate(""));
    EXPECT_THROW(client.evaluate(other_reply), DB::Exception);
}

TEST(HDFSKerberosSASL, InitiatorFromCache)
{
    TestKDC kdc;
    KerberosEnvironment environment({kdc.issue()});
    HDFS::Credentials credentials;
    credentials.kerberos_ticket_cache_path = environment.getCacheName();

    /// The configured principal with and without the realm, and the client principal with and without it.
    for (const String & expected : {"nn/localhost@TEST.REALM", "nn/localhost"})
    {
        for (const String & client_principal : {"", "alice", "alice@TEST.REALM"})
        {
            credentials.kerberos_principal = client_principal;
            auto initiator = std::move(HDFS::createGSSAPIInitiator("nn", "localhost", credentials, expected).context);
            EXPECT_EQ(initiator->getServerPrincipal().toString(), "nn/localhost@TEST.REALM");
            auto acceptor = kdc.makeAcceptor();
            acceptor->step(initiator->step(""));
            EXPECT_EQ(acceptor->getClientPrincipal().toString(), "alice@TEST.REALM");
        }
    }

    credentials.kerberos_principal = "";
    /// The same as `SaslRpcClient.getServerPrincipal`: the advertised principal must be the configured one.
    expectError([&] { HDFS::createGSSAPIInitiator("nn", "otherhost", credentials, "nn/localhost@TEST.REALM"); },
        ErrorCodes::ACCESS_DENIED, "HDFS has the Kerberos principal nn/otherhost, expected nn/localhost@TEST.REALM");
    expectError([&] { HDFS::createGSSAPIInitiator("hdfs", "localhost", credentials, "nn/localhost@TEST.REALM"); },
        ErrorCodes::ACCESS_DENIED, "HDFS has the Kerberos principal hdfs/localhost");
    expectError([&] { HDFS::createGSSAPIInitiator("nn", "localhost", credentials, "nn@TEST.REALM"); },
        ErrorCodes::ACCESS_DENIED, "HDFS has the Kerberos principal nn/localhost");

    credentials.kerberos_principal = "bob";
    expectError([&] { HDFS::createGSSAPIInitiator("nn", "localhost", credentials, "nn/localhost@TEST.REALM"); },
        ErrorCodes::KERBEROS_ERROR, "Principal in credential cache does not match desired name");

    /// No ticket for the server and no ticket granting ticket: the KDC is not asked.
    credentials.kerberos_principal = "";
    expectError([&] { HDFS::createGSSAPIInitiator("dn", "localhost", credentials, "dn/localhost@TEST.REALM"); },
        ErrorCodes::KERBEROS_ERROR, "has no ticket granting ticket");

    credentials.kerberos_ticket_cache_path = environment.getMissingCacheName();
    expectError([&] { HDFS::createGSSAPIInitiator("nn", "localhost", credentials, "nn/localhost@TEST.REALM"); },
        ErrorCodes::KERBEROS_ERROR, "No credentials cache found");

    /// The server principal is in a concrete realm: an empty realm, or none without `default_realm`, would make the
    /// client follow referrals to any realm.
    credentials.kerberos_ticket_cache_path = environment.getCacheName();
    expectError([&] { HDFS::createGSSAPIInitiator("nn", "localhost", credentials, "nn/localhost@"); },
        ErrorCodes::KERBEROS_ERROR, "has an empty realm");
    const char * krb5_config = clickhouseGetEnv("KRB5_CONFIG");
    ASSERT_NE(krb5_config, nullptr);
    std::ofstream(krb5_config) << "[libdefaults]\n    dns_lookup_kdc = false\n";
    expectError([&] { HDFS::createGSSAPIInitiator("nn", "localhost", credentials, "nn/localhost"); },
        ErrorCodes::KERBEROS_ERROR, "The default Kerberos realm is not configured");
}

TEST(HDFSKerberosSASL, PrincipalFromCache)
{
    TestKDC kdc;
    KerberosEnvironment environment({kdc.issue()});
    EXPECT_EQ(HDFS::getKerberosPrincipalFromCache("", environment.getCacheName()), "alice@TEST.REALM");
    EXPECT_EQ(HDFS::getKerberosPrincipalFromCache("alice", environment.getCacheName()), "alice@TEST.REALM");
    EXPECT_EQ(HDFS::getKerberosPrincipalFromCache("alice@TEST.REALM", environment.getCacheName()), "alice@TEST.REALM");
    expectError([&] { HDFS::getKerberosPrincipalFromCache("bob", environment.getCacheName()); },
        ErrorCodes::KERBEROS_ERROR, "is for alice@TEST.REALM, expected bob@TEST.REALM");
    expectError([&] { HDFS::getKerberosPrincipalFromCache("", environment.getMissingCacheName()); },
        ErrorCodes::KERBEROS_ERROR, "Cannot get the Kerberos principal for HDFS: no credentials cache found");
}


namespace
{

/// A namenode of Hadoop RPC on a loopback port that serves one connection with the SASL `GSSAPI` handshake of
/// `Server.Connection` and `SaslRpcServer` in Hadoop, then one call.
class FakeNamenode
{
public:
    struct Options
    {
        String protocol = "nn";
        String server_id = "localhost";
        UInt8 layers = 0x01;
        /// Empty methods offered before `KERBEROS`.
        size_t empty_auths = 0;
        /// Connections served until one succeeds. A ticket the acceptor refuses gets a SASL error, as in Hadoop.
        size_t connections = 1;
        /// How the first connection fails after the acceptor accepted the ticket.
        enum class FailureAfterAcceptance : UInt8
        {
            None,
            MalformedOffer,
            RemoteError,
        };
        FailureAfterAcceptance failure_after_acceptance = FailureAfterAcceptance::None;
        /// A peer that is not the server: every ticket gets this error before any reply, as "Server busy".
        std::optional<String> refuse_with = {};
    };

    FakeNamenode(const TestKDC & kdc_, Options options_)
        : kdc(kdc_)
        , options(std::move(options_))
        , socket(Poco::Net::SocketAddress("127.0.0.1", 0))
    {
        port = socket.address().port();
        thread = std::thread([this] { run(); });
    }

    ~FakeNamenode()
    {
        if (thread.joinable())
            thread.join();
    }

    UInt16 getPort() const { return port; }

    /// Waits for the end of the connection.
    void join() { thread.join(); }

    String error;
    /// The client principal of the last ticket the acceptor accepted.
    String authenticated_client;
    size_t refused = 0;
    size_t failed_after_acceptance = 0;
    String effective_user;
    String selection;
    String call_request;

private:
    static constexpr Int32 SASL_CALL_ID = -33;

    void run()
    {
        serveConnections();
        /// Another connection is refused at once instead of waiting in the backlog until the read timeout of the client.
        socket.close();
    }

    void serveConnections()
    {
        for (size_t connection_number = 0; connection_number < options.connections; ++connection_number)
        {
            try
            {
                if (!socket.poll(Poco::Timespan(30, 0), Poco::Net::Socket::SELECT_READ))
                {
                    error = "no connection";
                    return;
                }
                Poco::Net::StreamSocket connection = socket.acceptConnection();
                connection.setReceiveTimeout(Poco::Timespan(30, 0));
                /// A context that failed cannot be used again, each connection has its own.
                acceptor = kdc.makeAcceptor();
                serve(connection, connection_number);
                error.clear();
                return;
            }
            catch (const std::exception & e)
            {
                error = e.what();
                if (const auto * exception = dynamic_cast<const DB::Exception *>(&e))
                    error = exception->message();
            }
        }
    }

    static String receive(Poco::Net::StreamSocket & connection, size_t size)
    {
        String result(size, '\0');
        size_t received = 0;
        while (received < size)
        {
            int count = connection.receiveBytes(result.data() + received, static_cast<int>(size - received));
            if (count <= 0)
                throw std::runtime_error("closed");
            received += static_cast<size_t>(count);
        }
        return result;
    }

    /// The call id of the request header and the first message after the header. `rest` is the next message, if any.
    static std::pair<Int32, String> receiveFrame(Poco::Net::StreamSocket & connection, String & rest)
    {
        const String size = receive(connection, 4);
        const String frame = receive(connection, unalignedLoadBigEndian<UInt32>(size.data()));
        ProtobufWireReader reader(frame);
        HDFS::MessageReader header(reader.readBytes());
        Int32 call_id = 0;
        while (header.next())
        {
            if (header.field() == 3) /// callId
                call_id = static_cast<Int32>(header.signedVarint());
            else
                header.skip();
        }
        String message(reader.readBytes());
        rest = reader.atEnd() ? String() : String(reader.readBytes());
        return {call_id, std::move(message)};
    }

    static void sendResponse(Poco::Net::StreamSocket & connection, Int32 call_id, std::string_view body)
    {
        String header;
        ProtobufWireWriter writer(header);
        writer.writeVarint(1, static_cast<UInt32>(call_id)); /// callId
        writer.writeVarint(2, 0); /// status: SUCCESS
        String frame;
        ProtobufWireWriter::appendDelimited(frame, header);
        ProtobufWireWriter::appendDelimited(frame, body);
        String bytes;
        put32(bytes, static_cast<UInt32>(frame.size()));
        bytes += frame;
        connection.sendBytes(bytes.data(), static_cast<int>(bytes.size()));
    }

    static void sendSasl(Poco::Net::StreamSocket & connection, UInt64 state, std::optional<String> token, bool with_auth, const Options & options)
    {
        String message;
        ProtobufWireWriter writer(message);
        writer.writeVarint(2, state); /// state
        if (token)
            writer.writeBytes(3, *token); /// token
        if (with_auth)
        {
            for (size_t i = 0; i < options.empty_auths; ++i)
                HDFS::writeMessage(writer, 4, [](ProtobufWireWriter &) {}); /// auths
            HDFS::writeMessage(writer, 4, [&](ProtobufWireWriter & auth) /// auths
            {
                auth.writeBytes(1, "KERBEROS");
                auth.writeBytes(2, "GSSAPI");
                auth.writeBytes(3, options.protocol);
                auth.writeBytes(4, options.server_id);
            });
        }
        sendResponse(connection, SASL_CALL_ID, message);
    }

    static void sendFatalError(Poco::Net::StreamSocket & connection, Int32 call_id, std::string_view exception_class, std::string_view message)
    {
        String header;
        ProtobufWireWriter writer(header);
        writer.writeVarint(1, static_cast<UInt32>(call_id)); /// callId
        writer.writeVarint(2, 2); /// status: FATAL
        writer.writeBytes(4, exception_class); /// exceptionClassName
        writer.writeBytes(5, message); /// errorMsg
        String frame;
        ProtobufWireWriter::appendDelimited(frame, header);
        String bytes;
        put32(bytes, static_cast<UInt32>(frame.size()));
        bytes += frame;
        connection.sendBytes(bytes.data(), static_cast<int>(bytes.size()));
    }

    struct Sasl
    {
        UInt64 state = 0;
        String token;
        String method;
    };

    static Sasl receiveSasl(Poco::Net::StreamSocket & connection)
    {
        String rest;
        auto [call_id, message] = receiveFrame(connection, rest);
        if (call_id != SASL_CALL_ID)
            throw std::runtime_error("not a SASL message");
        Sasl result;
        HDFS::MessageReader reader(message);
        while (reader.next())
        {
            switch (reader.field())
            {
                case 2: result.state = reader.varint(); break;
                case 3: result.token = reader.string(); break;
                case 4: /// auths
                {
                    const String auth = reader.string();
                    result.method = String(HDFS::getField(auth, 1).value_or(""));
                    break;
                }
                default: reader.skip();
            }
        }
        return result;
    }

    void serve(Poco::Net::StreamSocket & connection, size_t connection_number)
    {
        if (receive(connection, 7) != String("hrpc\x09\x00\xDF", 7))
            throw std::runtime_error("unexpected connection header");

        if (receiveSasl(connection).state != 1)
            throw std::runtime_error("expected NEGOTIATE");
        sendSasl(connection, 1, {}, true, options);

        Sasl initiate = receiveSasl(connection);
        if (initiate.state != 2 || initiate.method != "KERBEROS")
            throw std::runtime_error("expected INITIATE with KERBEROS");
        if (options.refuse_with)
        {
            ++refused;
            sendFatalError(connection, SASL_CALL_ID, "org.apache.hadoop.ipc.RetriableException", *options.refuse_with);
            throw std::runtime_error("refused");
        }
        String reply;
        try
        {
            reply = acceptor->step(initiate.token);
            authenticated_client = acceptor->getClientPrincipal().toString();
        }
        catch (const DB::Exception & e)
        {
            ++refused;
            sendFatalError(connection, SASL_CALL_ID, "javax.security.sasl.SaslException", e.message());
            throw;
        }
        sendSasl(connection, 3, reply, false, options); /// CHALLENGE with the AP-REP

        Sasl response = receiveSasl(connection);
        if (response.state != 4 || !response.token.empty())
            throw std::runtime_error("expected an empty RESPONSE");
        if (0 == connection_number && options.failure_after_acceptance != Options::FailureAfterAcceptance::None)
        {
            ++failed_after_acceptance;
            if (options.failure_after_acceptance == Options::FailureAfterAcceptance::MalformedOffer)
                sendSasl(connection, 3, acceptor->wrap(String(2, '\x01'), false), false, options);
            else
                sendFatalError(connection, SASL_CALL_ID, "javax.security.sasl.SaslException", "Problem with callback handler");
            throw std::runtime_error("failed after the acceptance");
        }
        sendSasl(connection, 3, acceptor->wrap(offer(options.layers), false), false, options);

        response = receiveSasl(connection);
        if (response.state != 4)
            throw std::runtime_error("expected RESPONSE with the selection");
        selection = acceptor->unwrap(response.token).message;
        sendSasl(connection, 0, {}, false, options); /// SUCCESS

        String rest;
        auto [context_call_id, context] = receiveFrame(connection, rest);
        if (context_call_id != -3)
            throw std::runtime_error("expected the connection context");
        const String user_info(HDFS::getField(context, 2).value_or(""));
        effective_user = String(HDFS::getField(user_info, 1).value_or(""));

        auto [call_id, request_header] = receiveFrame(connection, rest);
        call_request = rest;
        sendResponse(connection, call_id, "pong");
    }

    const TestKDC kdc;
    std::unique_ptr<GSSKerberosAcceptor> acceptor;
    const Options options;
    Poco::Net::ServerSocket socket;
    UInt16 port = 0;
    std::thread thread;
};

HDFS::RPCClient makeRPCClient(UInt16 port, const String & cache, const String & namenode_principal)
{
    HDFS::Configuration configuration;
    configuration.set("hadoop.security.authentication", "kerberos");
    configuration.set("dfs.namenode.kerberos.principal", namenode_principal);
    HDFS::Credentials credentials;
    credentials.use_kerberos = true;
    credentials.kerberos_ticket_cache_path = cache;
    credentials.user = "alice@TEST.REALM";
    return HDFS::RPCClient("127.0.0.1", port, "org.apache.hadoop.hdfs.protocol.ClientProtocol", std::move(credentials),
        std::make_shared<const HDFS::ClientSettings>(configuration), {}, /* connect_attempts_= */ 1);
}

}

TEST(HDFSKerberosSASL, RPCHandshake)
{
    /// `_HOST` is the name of the address of the server.
    const String host = []
    {
        KerberosEnvironment environment({});
        auto rpc = makeRPCClient(1, environment.getCacheName(), "nn/_HOST@TEST.REALM");
        return PrincipalName::parse(rpc.getExpectedServerPrincipal(Poco::Net::IPAddress("127.0.0.1"))).components.at(1);
    }();
    ASSERT_FALSE(host.contains("_HOST"));

    TestKDC kdc("nn/" + host + "@TEST.REALM");
    KerberosEnvironment environment({kdc.issue()});
    FakeNamenode namenode(kdc, {.protocol = "nn", .server_id = host, .layers = 0x07});
    auto rpc = makeRPCClient(namenode.getPort(), environment.getCacheName(), "nn/_HOST@TEST.REALM");
    EXPECT_EQ(rpc.call("getServerDefaults", "ping", /* idempotent= */ false), "pong");
    namenode.join();
    EXPECT_EQ(namenode.error, "");
    EXPECT_EQ(namenode.selection, String("\x01\x00\x00\x00", 4));
    EXPECT_EQ(namenode.effective_user, "alice@TEST.REALM");
    EXPECT_EQ(namenode.call_request, "ping");
}

TEST(HDFSKerberosSASL, RPCHandshakeFailures)
{
    TestKDC kdc;
    KerberosEnvironment environment({kdc.issue()});
    {
        FakeNamenode namenode(kdc, {.protocol = "nn", .server_id = "otherhost", .layers = 0x01});
        auto rpc = makeRPCClient(namenode.getPort(), environment.getCacheName(), "nn/localhost@TEST.REALM");
        expectError([&] { rpc.call("getServerDefaults", "ping", false); }, ErrorCodes::ACCESS_DENIED,
            "HDFS has the Kerberos principal nn/otherhost, expected nn/localhost@TEST.REALM");
        namenode.join();
        EXPECT_NE(namenode.error, "");
    }
    {
        FakeNamenode namenode(kdc, {.protocol = "nn", .server_id = "localhost", .layers = 0x06});
        auto rpc = makeRPCClient(namenode.getPort(), environment.getCacheName(), "nn/localhost@TEST.REALM");
        expectError([&] { rpc.call("getServerDefaults", "ping", false); }, ErrorCodes::SUPPORT_IS_DISABLED,
            "requires a signed or encrypted connection");
        namenode.join();
        EXPECT_NE(namenode.error, "");
    }
    {
        FakeNamenode namenode(kdc, {.protocol = "nn", .server_id = "localhost", .layers = 0x01, .empty_auths = 16});
        auto rpc = makeRPCClient(namenode.getPort(), environment.getCacheName(), "nn/localhost@TEST.REALM");
        expectError([&] { rpc.call("getServerDefaults", "ping", false); }, ErrorCodes::INCORRECT_DATA,
            "more than 16 SASL authentication methods");
        namenode.join();
        EXPECT_NE(namenode.error, "");
    }
}

TEST(HDFSKerberosSASL, RPCRetriesDoNotReuseARefusedTicket)
{
    /// The namenode has a new key. The cache has one ticket of the new key and, stored after it, two of the old key,
    /// which are selected first (issued at the same time, the entry stored last wins).
    TestKDC old_kdc;
    TestKDC kdc;
    KerberosEnvironment environment({kdc.issue(3600), old_kdc.issue(3 * 3600), old_kdc.issue(2 * 3600)});
    FakeNamenode namenode(kdc, {.protocol = "nn", .server_id = "localhost", .layers = 0x01, .connections = 6});
    auto rpc = makeRPCClient(namenode.getPort(), environment.getCacheName(), "nn/localhost@TEST.REALM");
    /// Every retry presents a ticket that was not refused yet, so the third connection succeeds.
    EXPECT_EQ(rpc.call("getServerDefaults", "ping", /* idempotent= */ false), "pong");
    namenode.join();
    EXPECT_EQ(namenode.error, "");
    EXPECT_EQ(namenode.refused, 2);
}

TEST(HDFSKerberosSASL, RPCFailureAfterAcceptanceKeepsTheTicket)
{
    /// The cache has only the service ticket, no ticket granting ticket: a retry that did not present it again would fail.
    /// A ticket that the server rejects is not presented again: see `RPCRetriesDoNotReuseARefusedTicket`.
    for (const auto failure : {FakeNamenode::Options::FailureAfterAcceptance::MalformedOffer, FakeNamenode::Options::FailureAfterAcceptance::RemoteError})
    {
        TestKDC kdc;
        KerberosEnvironment environment({kdc.issue()});
        FakeNamenode namenode(kdc, {.protocol = "nn", .server_id = "localhost", .layers = 0x01, .connections = 2, .failure_after_acceptance = failure});
        auto rpc = makeRPCClient(namenode.getPort(), environment.getCacheName(), "nn/localhost@TEST.REALM");
        EXPECT_EQ(rpc.call("getServerDefaults", "ping", /* idempotent= */ false), "pong");
        namenode.join();
        EXPECT_EQ(namenode.error, "");
        EXPECT_EQ(namenode.failed_after_acceptance, 1);
        EXPECT_EQ(namenode.refused, 0);
    }
}

TEST(HDFSKerberosSASL, RefusalOfAnUnauthenticatedPeerHasNoLastingEffect)
{
    /// The cache has only the service ticket. A peer that answers it with an error before it authenticated itself
    /// (anybody who can intercept the connection) must not make it unusable for the real server.
    TestKDC kdc;
    KerberosEnvironment environment({kdc.issue()});
    {
        FakeNamenode peer(kdc, {.protocol = "nn", .server_id = "localhost", .layers = 0x01, .connections = 2, .refuse_with = "Server busy"});
        auto rpc = makeRPCClient(peer.getPort(), environment.getCacheName(), "nn/localhost@TEST.REALM");
        EXPECT_THROW(rpc.call("getServerDefaults", "ping", /* idempotent= */ false), DB::Exception);
        peer.join();
        EXPECT_GE(peer.refused, 1);
    }
    FakeNamenode namenode(kdc, {.protocol = "nn", .server_id = "localhost", .layers = 0x01});
    auto rpc = makeRPCClient(namenode.getPort(), environment.getCacheName(), "nn/localhost@TEST.REALM");
    EXPECT_EQ(rpc.call("getServerDefaults", "ping", /* idempotent= */ false), "pong");
    namenode.join();
    EXPECT_EQ(namenode.error, "");
    EXPECT_EQ(namenode.refused, 0);
    EXPECT_EQ(namenode.authenticated_client, "alice@TEST.REALM");
}

namespace
{

/// A realm with `alice` and `bob`, a namenode with its key, and `libhdfs3_conf` naming the shared cache `cache`, which
/// does not exist. The principals have names of their own, so that the caches of keytab logins in memory, which live
/// as long as the process, are not shared with other tests.
class HDFSIdentityTest
{
public:
    HDFSIdentityTest()
        : directory(makeDirectory())
        , krb5_config("KRB5_CONFIG", (directory / "krb5.conf").string())
    {
        realm.addClientKey(alice, alice_key);
        realm.addClientKey(bob, bob_key);
        kdc.kvno = 1;
        realm.addServiceKey(kdc.server, kdc.service_key);
        std::ofstream(directory / "krb5.conf") << FakeKDC::makeConfig({{"TEST.REALM", {server.getPort()}}});
        std::ofstream(directory / "alice.keytab", std::ios::binary) << FakeKDC::makeKeytab({{alice, {alice_key, 1}}});
        std::ofstream(directory / "bob.keytab", std::ios::binary) << FakeKDC::makeKeytab({{bob, {bob_key, 1}}});
        std::ofstream(directory / "libhdfs3.xml") << "<configuration>"
            "<property><name>hadoop.security.authentication</name><value>kerberos</value></property>"
            "<property><name>hadoop.security.kerberos.ticket.cache.path</name><value>" << cache << "</value></property>"
            "<property><name>dfs.namenode.kerberos.principal</name><value>nn/localhost@TEST.REALM</value></property>"
            "</configuration>";

        /// `libhdfs3_conf` is read from the configuration of the server.
        Poco::AutoPtr<Poco::Util::MapConfiguration> server_config = new Poco::Util::MapConfiguration;
        server_config->setString("hdfs.libhdfs3_conf", (directory / "libhdfs3.xml").string());
        getMutableContext().context->setConfig(server_config);
    }

    ~HDFSIdentityTest()
    {
        getMutableContext().context->setConfig(new Poco::Util::MapConfiguration);
        std::error_code error;
        std::filesystem::remove_all(directory, error);
    }

    /// The external `kinit` of alice into the shared cache.
    void storeAliceInSharedCache() const
    {
        const auto config = Kerberos::Config::load();
        const Keytab alice_keytab = Keytab::parse(FakeKDC::makeKeytab({{alice, {alice_key, 1}}}));
        CredentialCacheContents contents;
        contents.default_principal = alice;
        contents.credentials.push_back(KDCClient(config).getInitialCredential(alice_keytab, alice));
        storeCredentialCache("FILE:" + cache, contents);
    }

    /// A configuration with the principal and the keytab of `name` in `section`. An XML one: a section of a user is
    /// found with `has`, which `MapConfiguration` answers only for leaves.
    Poco::AutoPtr<Poco::Util::XMLConfiguration> makeLoginConfig(const String & section, const PrincipalName & principal, const String & name) const
    {
        const auto path = directory / (section + ".xml");
        std::ofstream(path) << fmt::format(
            "<clickhouse><{0}><hadoop_kerberos_principal>{1}</hadoop_kerberos_principal>"
            "<hadoop_kerberos_keytab>{2}</hadoop_kerberos_keytab></{0}></clickhouse>",
            section, principal.toString(), (directory / (name + ".keytab")).string());
        return new Poco::Util::XMLConfiguration(path.string());
    }

    /// Returns the principal that the namenode authenticated for a query of `user` with `config`.
    String query(const Poco::Util::AbstractConfiguration & config, const String & user = "") const
    {
        FakeNamenode namenode(kdc, {.protocol = "nn", .server_id = "localhost", .layers = 0x01});
        HDFS::ClientPtr client;
        try
        {
            const String user_info = user.empty() ? "" : user + "@";
            client = createHDFSClient(fmt::format("hdfs://{}127.0.0.1:{}/data", user_info, namenode.getPort()), config);
        }
        catch (...)
        {
            /// The client connects at the first request: one connection ends the wait of the namenode.
            Poco::Net::StreamSocket(Poco::Net::SocketAddress("127.0.0.1", namenode.getPort())).close();
            namenode.join();
            throw;
        }
        try
        {
            client->getFileInfo("/data");
        }
        catch (const DB::Exception &) // NOLINT(bugprone-empty-catch)
        {
            /// The namenode answers the call with junk; only the authentication matters here.
        }
        namenode.join();
        return namenode.authenticated_client;
    }

    bool sharedCacheExists() const { return std::filesystem::exists(cache); }
    const String & getSharedCachePath() const { return cache; }

    const PrincipalName alice = PrincipalName::parse("hdfs-identity-alice@TEST.REALM");
    const PrincipalName bob = PrincipalName::parse("hdfs-identity-bob@TEST.REALM");
    FakeKDC::FakeRealm realm{"TEST.REALM"};

private:
    static std::filesystem::path makeDirectory()
    {
        String pattern = (std::filesystem::temp_directory_path() / "hdfs_kerberos_identity_XXXXXX").string();
        if (::mkdtemp(pattern.data()) == nullptr)
            throw std::runtime_error("mkdtemp failed");
        return pattern;
    }

    const EncryptionKey alice_key = generateRandomKey(FakeKDC::AES256);
    const EncryptionKey bob_key = generateRandomKey(FakeKDC::AES256);
    TestKDC kdc;
    FakeKDC::FakeKDCServer server{[this](std::string_view request) { return realm.handle(request); }};
    std::filesystem::path directory;
    EnvironmentGuard krb5_config;
    String cache = (directory / "shared_ccache").string();
};

}

TEST(HDFSKerberosSASL, LoginOfAnotherPrincipalDoesNotChangeTheIdentityOfOtherQueries)
{
    /// The cache of `libhdfs3_conf` belongs to alice (an external `kinit`), and the tables have no principal of their own.
    /// A query of the administrator with the principal and keytab of bob authenticates as bob, from a cache of bob's
    /// own, and never changes the shared cache, so the next query of the reader still authenticates as alice.
    HDFSIdentityTest test;
    test.storeAliceInSharedCache();

    Poco::AutoPtr<Poco::Util::MapConfiguration> reader_config = new Poco::Util::MapConfiguration;
    auto administrator_config = test.makeLoginConfig("hdfs", test.bob, "bob");

    EXPECT_EQ(test.query(*reader_config), test.alice.toString());
    EXPECT_EQ(test.query(*administrator_config), test.bob.toString());
    EXPECT_EQ(test.query(*reader_config), test.alice.toString());

    /// Also with a cache path in the same section as the principal: the login does not write that file either.
    administrator_config->setString("hdfs.hadoop_security_kerberos_ticket_cache_path", test.getSharedCachePath());
    EXPECT_EQ(test.query(*administrator_config), test.bob.toString());
    EXPECT_EQ(test.query(*reader_config), test.alice.toString());
    EXPECT_EQ(loadCredentialCache("FILE:" + test.getSharedCachePath())->default_principal, test.alice);
}

TEST(HDFSKerberosSASL, CachePathCannotNameTheCacheOfAKeytabLogin)
{
    /// Alice logs in with her keytab; a connection without a principal that names the cache of her login in
    /// `hadoop_security_kerberos_ticket_cache_path` is refused instead of authenticating as alice.
    HDFSIdentityTest test;
    auto config = test.makeLoginConfig("hdfs_alice", test.alice, "alice");
    EXPECT_EQ(test.query(*config, "alice"), test.alice.toString());
    const String login_cache = getKeytabLoginCacheName(test.alice.toString());
    /// The login cache lives in the process: empty it for the next tests, which use other KDC keys.
    SCOPE_EXIT({
        CredentialCacheContents empty;
        empty.default_principal = test.alice;
        storeCredentialCache(login_cache, empty);
    });
    config->setString("hdfs.hadoop_security_kerberos_ticket_cache_path", login_cache);
    expectError([&] { test.query(*config, "reader"); }, ErrorCodes::KERBEROS_ERROR, "is reserved for the keytab logins");
    expectError([&] { HDFS::getKerberosPrincipalFromCache("", login_cache); }, ErrorCodes::KERBEROS_ERROR,
        "is reserved for the keytab logins");
    /// The connection of alice still uses her login.
    EXPECT_EQ(test.query(*config, "alice"), test.alice.toString());
    EXPECT_EQ(HDFS::getKerberosPrincipalFromCache(test.alice.toString(), login_cache, /* is_login_cache= */ true), test.alice.toString());
}

TEST(HDFSKerberosSASL, KeytabLoginDoesNotCreateTheSharedCache)
{
    /// The sequence of the second review: the cache of `libhdfs3_conf` does not exist, alice has a keytab in her user
    /// section, the reader has no credentials. The login of alice must not create the shared cache, or the reader
    /// would authenticate as alice. Under MIT the reader had no credentials either.
    HDFSIdentityTest test;
    auto config = test.makeLoginConfig("hdfs_alice", test.alice, "alice");

    EXPECT_EQ(test.query(*config, "alice"), test.alice.toString());
    EXPECT_FALSE(test.sharedCacheExists());
    expectError([&] { test.query(*config, "reader"); }, ErrorCodes::KERBEROS_ERROR, "no credentials cache found");
    EXPECT_FALSE(test.sharedCacheExists());

    /// The next query of alice uses the ticket in her cache in memory.
    EXPECT_EQ(test.query(*config, "alice"), test.alice.toString());
    EXPECT_FALSE(test.sharedCacheExists());
}

/// An empty cache path is an error, not the default cache, which may be of another principal (`KRB5CCNAME`, `krb5.conf`).
TEST(HDFSKerberosSASL, EmptyTicketCachePathIsAnError)
{
    HDFS::Configuration configuration;
    configuration.set("hadoop.security.authentication", "kerberos");
    configuration.set("hadoop.security.kerberos.ticket.cache.path", "");
    EXPECT_THROW(HDFS::ClientSettings{configuration}, Exception);
    configuration.set("hadoop.security.kerberos.ticket.cache.path", "/tmp/hdfs_empty_cache_path_test");
    EXPECT_EQ(HDFS::ClientSettings{configuration}.kerberos_ticket_cache_path, "/tmp/hdfs_empty_cache_path_test");
    /// Without Kerberos the path is not used.
    configuration.set("hadoop.security.authentication", "simple");
    configuration.set("hadoop.security.kerberos.ticket.cache.path", "");
    EXPECT_NO_THROW(HDFS::ClientSettings{configuration});
}

#endif
