#include <Common/Kerberos/KDCClient.h>

#include <Access/KerberosInit.h>
#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Messages.h>
#include <Common/Kerberos/tests/KerberosFakeKDC.h>
#include <Common/NetException.h>
#include <Common/Stopwatch.h>
#include <base/clickhouseGetEnv.h>

#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/Net/StreamSocket.h>

#include <gtest/gtest.h>
#include <Common/tests/gtest_unset_environment_variable.h>

#include <algorithm>
#include <atomic>
#include <filesystem>
#include <fstream>
#include <limits>
#include <map>
#include <mutex>
#include <optional>
#include <thread>

#include <fcntl.h>
#include <sys/resource.h>
#include <unistd.h>

#if defined(OS_LINUX)
#include <sched.h>
#include <sys/mount.h>
#include <sys/wait.h>
#endif

/// Offline tests of the KDC client against a fake KDC in this process, on loopback TCP ports.
/// The fake KDC builds its replies with test-only encoders (`Messages.h` has no KDC side encoders).

using namespace DB;
using namespace DB::Kerberos;
using namespace DB::Kerberos::ASN1;

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
    extern const int NETWORK_ERROR;
}

using namespace DB::Kerberos::FakeKDC;

namespace
{

template <typename F>
String expectKerberosError(F && f, int code = ErrorCodes::KERBEROS_ERROR)
{
    try
    {
        f();
    }
    catch (const Exception & e)
    {
        EXPECT_EQ(e.code(), code) << e.message();
        return e.message();
    }
    ADD_FAILURE() << "no exception";
    return {};
}

/// One realm `TEST.LOCAL` with a fake KDC, a client `alice` with AES keys and a service `svc/host`.
class KerberosKDCClientTest : public ::testing::Test
{
protected:
    void SetUp() override
    {
        alice = PrincipalName::parse("alice@TEST.LOCAL");
        service = PrincipalName::parse("svc/host@TEST.LOCAL");
        service.type = NameType::SRV_HST;
        alice_aes256 = generateRandomKey(AES256);
        alice_aes128 = generateRandomKey(AES128);
        realm.addClientKey(alice, alice_aes256);
        realm.addClientKey(alice, alice_aes128);
        realm.addServiceKey(service, generateRandomKey(AES128_SHA2));
        keytab = Keytab::parse(makeKeytab({{alice, {alice_aes256, 1}}, {alice, {alice_aes128, 1}}}));
        server = std::make_unique<FakeKDCServer>([this](std::string_view request) { return realm.handle(request); });
        config = Config::parse(makeConfig({{"TEST.LOCAL", {server->getPort()}}}));
    }

    KDCClient makeClient(KDCTransportSettings settings = {}) const
    {
        return KDCClient(config, std::make_shared<KDCTCPTransport>(config, settings));
    }

    FakeRealm realm{"TEST.LOCAL"};
    PrincipalName alice;
    PrincipalName service;
    EncryptionKey alice_aes256;
    EncryptionKey alice_aes128;
    Keytab keytab;
    std::unique_ptr<FakeKDCServer> server;
    std::shared_ptr<const Config> config;
};

}

TEST_F(KerberosKDCClientTest, PreauthenticationRequiredThenSuccess)
{
    realm.etype_info_types = {AES128, AES256};
    Credential tgt = makeClient().getInitialCredential(keytab, alice);
    EXPECT_EQ(realm.requests.size(), 2);
    EXPECT_EQ(realm.preauthentication_type_used, AES128);
    EXPECT_EQ(tgt.client, alice);
    EXPECT_EQ(tgt.server, PrincipalName::ticketGrantingService("TEST.LOCAL", "TEST.LOCAL"));
    EXPECT_TRUE(tgt.ticket_flags & TicketFlag::PRE_AUTHENT);
    EXPECT_TRUE(tgt.ticket_flags & TicketFlag::RENEWABLE);
    EXPECT_GT(tgt.renew_till, tgt.end_time);
    EXPECT_GT(tgt.end_time, currentTime().seconds);
    EXPECT_EQ(tgt.session_key.type, AES256);
    EXPECT_FALSE(tgt.ticket.empty());

    DecodedRequest first = decodeKDCRequest(realm.requests.at(0));
    EXPECT_TRUE(first.preauthentication_data.empty());
    EXPECT_EQ(first.body.encryption_types, (VectorWithMemoryTracking<Int32>{AES256, AES128, AES256_SHA2, AES128_SHA2}));
    EXPECT_NE(first.body.nonce, decodeKDCRequest(realm.requests.at(1)).body.nonce);
    EXPECT_LT(first.body.nonce, 0x80000000U);
}

TEST_F(KerberosKDCClientTest, PreauthenticationWithoutETypeInfo)
{
    realm.etype_info_types.clear();
    makeClient().getInitialCredential(keytab, alice);
    EXPECT_EQ(realm.preauthentication_type_used, AES256);
}

TEST_F(KerberosKDCClientTest, DirectSuccess)
{
    realm.require_preauthentication = false;
    InitialCredentialOptions options;
    options.lifetime = 600;
    options.renew_lifetime = 0;
    Credential tgt = makeClient().getInitialCredential(keytab, alice, options);
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_FALSE(tgt.ticket_flags & TicketFlag::RENEWABLE);
    EXPECT_LE(tgt.end_time, currentTime().seconds + 600);
    EXPECT_FALSE(decodeKDCRequest(realm.requests.at(0)).body.options & KDCOption::RENEWABLE);
}

TEST_F(KerberosKDCClientTest, KeytabOrderAndOnlyKeyTypes)
{
    /// The keytab has only aes128: it comes first in the request.
    Keytab only_aes128 = Keytab::parse(makeKeytab({{alice, {alice_aes128, 1}}}));
    realm.etype_info_types = {AES256, AES128};
    Credential tgt = makeClient().getInitialCredential(only_aes128, alice);
    EXPECT_EQ(realm.preauthentication_type_used, AES128);
    EXPECT_EQ(decodeKDCRequest(realm.requests.at(0)).body.encryption_types.front(), AES128);
    EXPECT_EQ(tgt.session_key.type, AES128);
}

TEST_F(KerberosKDCClientTest, NoSuitableKey)
{
    EncryptionKey rc4{23, String(16, 'x')};
    Keytab rc4_keytab = Keytab::parse(makeKeytab({{alice, {rc4, 1}}}));
    String message = expectKerberosError([&] { makeClient().getInitialCredential(rc4_keytab, alice); });
    EXPECT_NE(message.find("Keytab contains no suitable keys for alice@TEST.LOCAL"), String::npos) << message;
    EXPECT_NE(message.find("arcfour-hmac"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());
}

TEST_F(KerberosKDCClientTest, WrongKey)
{
    Keytab wrong = Keytab::parse(makeKeytab({{alice, {generateRandomKey(AES256), 1}}}));
    String message = expectKerberosError([&] { makeClient().getInitialCredential(wrong, alice); });
    EXPECT_NE(message.find("Preauthentication failed"), String::npos) << message;
    EXPECT_EQ(realm.requests.size(), 2);
}

TEST_F(KerberosKDCClientTest, WrongKeyWithoutPreauthentication)
{
    realm.require_preauthentication = false;
    Keytab wrong = Keytab::parse(makeKeytab({{alice, {generateRandomKey(AES256), 1}}}));
    String message = expectKerberosError([&] { makeClient().getInitialCredential(wrong, alice); });
    EXPECT_NE(message.find("Decrypt integrity check failed"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, UnknownClient)
{
    PrincipalName bob = PrincipalName::parse("bob@TEST.LOCAL");
    Keytab bob_keytab = Keytab::parse(makeKeytab({{bob, {generateRandomKey(AES256), 1}}}));
    String message = expectKerberosError([&] { makeClient().getInitialCredential(bob_keytab, bob); });
    EXPECT_NE(message.find("Client not found in Kerberos database"), String::npos) << message;
    EXPECT_NE(message.find("error code 6"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, ErrorMapping)
{
    realm.force_error = ErrorCode::KRB_AP_ERR_SKEW;
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("Clock skew too great"), String::npos) << message;

    /// PREAUTH_REQUIRED twice: only one retry.
    realm.force_error = ErrorCode::KDC_ERR_PREAUTH_REQUIRED;
    realm.requests.clear();
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_EQ(realm.requests.size(), 1) << message;
}

TEST_F(KerberosKDCClientTest, PreauthenticationRequiredWithoutMethodData)
{
    realm.raw_response = [&](std::string_view) { return Response{frame(encodeKRBError(ErrorCode::KDC_ERR_PREAUTH_REQUIRED, service)), false}; };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("no METHOD-DATA"), String::npos) << message;

    realm.raw_response = [&](std::string_view)
    {
        return Response{frame(encodeKRBError(ErrorCode::KDC_ERR_PREAUTH_REQUIRED, service, encodeMethodData({{136, "x"}}))), false};
    };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("does not offer encrypted timestamp"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, WrongNonce)
{
    realm.tamper = [](ReplyParts & parts) { parts.part.nonce ^= 1; };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("nonce"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, WrongClientName)
{
    realm.tamper = [](ReplyParts & parts) { parts.client = PrincipalName::parse("mallory@TEST.LOCAL"); };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("mallory"), String::npos) << message;

    realm.tamper = [](ReplyParts & parts) { parts.client.realm = "EVIL.LOCAL"; };
    expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
}

TEST_F(KerberosKDCClientTest, WrongServerName)
{
    realm.tamper = [](ReplyParts & parts)
    {
        parts.part.server = PrincipalName::ticketGrantingService("EVIL.LOCAL", "TEST.LOCAL");
        parts.ticket_server = parts.part.server;
    };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("instead of krbtgt/TEST.LOCAL@TEST.LOCAL"), String::npos) << message;

    /// The ticket and the encrypted part disagree.
    realm.tamper = [](ReplyParts & parts) { parts.ticket_server = PrincipalName::parse("other/x@TEST.LOCAL"); };
    expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
}

TEST_F(KerberosKDCClientTest, UnsupportedSessionKey)
{
    realm.tamper = [](ReplyParts & parts) { parts.part.key = EncryptionKey{23, String(16, 'k')}; };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("arcfour-hmac"), String::npos) << message;

    /// A supported type that was not requested.
    config = Config::parse(makeConfig({{"TEST.LOCAL", {server->getPort()}}}, " permitted_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96\n"));
    realm.tamper = [](ReplyParts & parts) { parts.part.key = generateRandomKey(AES128_SHA2); };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("was not requested"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, BadTimes)
{
    realm.tamper = [](ReplyParts & parts) { parts.part.start_time = currentTime().seconds + 3600; };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("Clock skew too great"), String::npos) << message;

    realm.tamper = [](ReplyParts & parts) { parts.part.end_time = currentTime().seconds - 10; };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("already ended"), String::npos) << message;

    realm.tamper = [](ReplyParts & parts) { parts.part.end_time += 100000; };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("later than requested"), String::npos) << message;

    realm.tamper = [](ReplyParts & parts) { parts.part.flags |= TicketFlag::INVALID; };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("invalid"), String::npos) << message;

    realm.tamper = [](ReplyParts & parts) { parts.part.addresses.push_back(HostAddress{2, String("\x7f\x00\x00\x01", 4)}); };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("bound to client addresses"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, GarbageReplies)
{
    realm.raw_response = [](std::string_view) { return Response{frame("\x30\x03\x02\x01"), false}; };
    expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });

    realm.raw_response = [](std::string_view) { return Response{frame(String(100, '\x6b')), false}; };
    expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });

    /// A valid DER message of the wrong type.
    realm.raw_response = [](std::string_view) { return Response{frame(encodeAPReply(EncryptedData{AES256, {}, "x"})), false}; };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("instead of AS-REP"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, BadFraming)
{
    /// Truncated: the length says 100, 10 bytes come.
    realm.raw_response = [](std::string_view) { return Response{frame(String(100, 'x')).substr(0, 14), false}; };
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("Cannot contact any KDC for realm 'TEST.LOCAL'"), String::npos) << message;
    EXPECT_NE(message.find("closed the connection"), String::npos) << message;

    /// Oversized: refused before reading or allocating.
    realm.raw_response = [](std::string_view) { return Response{String("\x00\x20\x00\x00", 4), false}; };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("more than the limit"), String::npos) << message;

    realm.raw_response = [](std::string_view) { return Response{String("\x80\x00\x00\x01x", 5), false}; };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("reserved high bit"), String::npos) << message;

    realm.raw_response = [](std::string_view) { return Response{String("\x00\x00\x00\x00", 4), false}; };
    message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("empty reply"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, ConnectionRefusedThenSecondKDC)
{
    config = Config::parse(makeConfig({{"TEST.LOCAL", {closedPort(), server->getPort()}}}));
    Credential tgt = makeClient().getInitialCredential(keytab, alice);
    EXPECT_EQ(tgt.client, alice);

    config = Config::parse(makeConfig({{"TEST.LOCAL", {closedPort()}}}));
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("Cannot contact any KDC for realm 'TEST.LOCAL'"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, Timeout)
{
    realm.raw_response = [](std::string_view) { return Response{{}, true}; };
    KDCTransportSettings settings;
    settings.exchange_timeout = Poco::Timespan(0, 300000);
    Stopwatch watch;
    String message = expectKerberosError([&] { makeClient(settings).getInitialCredential(keytab, alice); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("Timeout"), String::npos) << message;
    EXPECT_LT(watch.elapsedSeconds(), 5);
}

TEST_F(KerberosKDCClientTest, NoKDCForRealm)
{
    config = Config::parse("[libdefaults]\n default_realm = TEST.LOCAL\n");
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("Cannot find KDC for realm \"TEST.LOCAL\""), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, ServiceTicket)
{
    KDCClient client = makeClient();
    Credential tgt = client.getInitialCredential(keytab, alice);
    ServiceTicket result = client.getServiceTicket(tgt, service);
    EXPECT_TRUE(result.cross_realm_tickets.empty());
    EXPECT_EQ(result.ticket.server, service);
    EXPECT_EQ(result.ticket.client, alice);
    EXPECT_LE(result.ticket.end_time, tgt.end_time);
    DecodedRequest request = decodeKDCRequest(realm.requests.back());
    EXPECT_EQ(request.message_type, MessageType::TGS_REQ);
    EXPECT_FALSE(request.body.options & KDCOption::CANONICALIZE);
    EXPECT_EQ(request.body.till, tgt.end_time);

    /// Unknown service and expired ticket map to the MIT texts.
    String message = expectKerberosError([&] { client.getServiceTicket(tgt, PrincipalName::parse("nosuch/host@TEST.LOCAL")); });
    EXPECT_NE(message.find("Server not found in Kerberos database"), String::npos) << message;
    realm.force_error = ErrorCode::KRB_AP_ERR_TKT_EXPIRED;
    message = expectKerberosError([&] { client.getServiceTicket(tgt, service); });
    EXPECT_NE(message.find("Ticket expired"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, ServiceTicketTampered)
{
    KDCClient client = makeClient();
    Credential tgt = client.getInitialCredential(keytab, alice);

    realm.tamper = [](ReplyParts & parts) { parts.part.nonce += 1; };
    expectKerberosError([&] { client.getServiceTicket(tgt, service); });

    realm.tamper = [](ReplyParts & parts)
    {
        parts.part.server = PrincipalName::parse("svc/other@TEST.LOCAL");
        parts.ticket_server = parts.part.server;
    };
    String message = expectKerberosError([&] { client.getServiceTicket(tgt, service); });
    EXPECT_NE(message.find("not the requested"), String::npos) << message;

    /// A referral when the realm is explicit is not followed.
    realm.tamper = [](ReplyParts & parts)
    {
        parts.part.server = PrincipalName::ticketGrantingService("OTHER.LOCAL", "TEST.LOCAL");
        parts.ticket_server = parts.part.server;
    };
    message = expectKerberosError([&] { client.getServiceTicket(tgt, service); });
    EXPECT_NE(message.find("not the requested"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, Renewal)
{
    KDCClient client = makeClient();
    Credential tgt = client.getInitialCredential(keytab, alice);
    Credential renewed = client.renewCredential(tgt);
    EXPECT_EQ(renewed.server, tgt.server);
    EXPECT_EQ(renewed.client, alice);
    EXPECT_EQ(renewed.renew_till, tgt.renew_till);
    EXPECT_NE(renewed.session_key.value, tgt.session_key.value);
    DecodedRequest request = decodeKDCRequest(realm.requests.back());
    EXPECT_TRUE(request.body.options & KDCOption::RENEW);
    EXPECT_TRUE(request.body.options & KDCOption::RENEWABLE);
    EXPECT_EQ(request.body.till, tgt.renew_till);
    EXPECT_TRUE(renewed.ticket_flags & TicketFlag::RENEWABLE);

    InitialCredentialOptions options;
    options.renew_lifetime = 0;
    Credential not_renewable = client.getInitialCredential(keytab, alice, options);
    String message = expectKerberosError([&] { client.renewCredential(not_renewable); });
    EXPECT_NE(message.find("not renewable"), String::npos) << message;

    Credential past = tgt;
    past.renew_till = currentTime().seconds - 1;
    message = expectKerberosError([&] { client.renewCredential(past); });
    EXPECT_NE(message.find("Ticket expired"), String::npos) << message;

    realm.tamper = [](ReplyParts & parts) { parts.part.renew_till = *parts.part.renew_till + 1000; };
    message = expectKerberosError([&] { client.renewCredential(tgt); });
    EXPECT_NE(message.find("renewable for longer"), String::npos) << message;
}

namespace
{

/// Several realms, each with its own fake KDC; `R0` is the realm of `alice`.
class KerberosKDCReferralTest : public ::testing::Test
{
protected:
    void createRealms(size_t count)
    {
        for (size_t i = 0; i < count; ++i)
        {
            realms.push_back(std::make_unique<FakeRealm>("R" + std::to_string(i)));
            FakeRealm * realm = realms.back().get();
            servers.push_back(std::make_unique<FakeKDCServer>([realm](std::string_view request) { return realm->handle(request); }));
        }
        VectorWithMemoryTracking<std::pair<String, VectorWithMemoryTracking<UInt16>>> entries;
        for (size_t i = 0; i < count; ++i)
            entries.emplace_back(realms[i]->realm, VectorWithMemoryTracking<UInt16>{servers[i]->getPort()});
        config = Config::parse(makeConfig(entries));
        alice = PrincipalName::parse("alice@R0");
        EncryptionKey key = generateRandomKey(AES256);
        realms[0]->addClientKey(alice, key);
        keytab = Keytab::parse(makeKeytab({{alice, {key, 1}}}));
    }

    /// `from` trusts `to`: the KDC of `from` can issue `krbtgt/to@from`.
    void trust(size_t from, size_t to)
    {
        PrincipalName name = PrincipalName::ticketGrantingService(realms[to]->realm, realms[from]->realm);
        EncryptionKey key = generateRandomKey(AES256_SHA2);
        realms[from]->addServiceKey(name, key);
        realms[to]->addServiceKey(name, key);
    }

    PrincipalName addService(size_t index)
    {
        PrincipalName name = PrincipalName::parse("svc/host@" + realms[index]->realm);
        name.type = NameType::SRV_HST;
        realms[index]->addServiceKey(name, generateRandomKey(AES128));
        return name;
    }

    Credential getTGT() const { return KDCClient(config).getInitialCredential(keytab, alice); }

    VectorWithMemoryTracking<std::unique_ptr<FakeRealm>> realms;
    VectorWithMemoryTracking<std::unique_ptr<FakeKDCServer>> servers;
    std::shared_ptr<const Config> config;
    PrincipalName alice;
    Keytab keytab;
};

PrincipalName withoutRealm(PrincipalName name)
{
    name.realm.clear();
    return name;
}

}

TEST_F(KerberosKDCReferralTest, ReferralChain)
{
    createRealms(3);
    trust(0, 1);
    trust(1, 2);
    PrincipalName service = addService(2);
    realms[0]->addReferral("svc/host", "R1");
    realms[1]->addReferral("svc/host", "R2");

    ServiceTicket result = KDCClient(config).getServiceTicket(getTGT(), withoutRealm(service));
    EXPECT_EQ(result.ticket.server, service);
    ASSERT_EQ(result.cross_realm_tickets.size(), 2);
    EXPECT_EQ(result.cross_realm_tickets[0].server, PrincipalName::ticketGrantingService("R1", "R0"));
    EXPECT_EQ(result.cross_realm_tickets[1].server, PrincipalName::ticketGrantingService("R2", "R1"));
    DecodedRequest last = decodeKDCRequest(realms[2]->requests.back());
    EXPECT_TRUE(last.body.options & KDCOption::CANONICALIZE);
    EXPECT_EQ(last.body.realm, "R2");
}

TEST_F(KerberosKDCReferralTest, ExplicitRealmWithPath)
{
    createRealms(3);
    trust(0, 1);
    trust(1, 2);
    PrincipalName service = addService(2);
    /// R0 does not trust R2 directly: it sends the client to R1 on the way.
    realms[0]->addReferral("krbtgt/R2", "R1");

    ServiceTicket result = KDCClient(config).getServiceTicket(getTGT(), service);
    EXPECT_EQ(result.ticket.server, service);
    ASSERT_EQ(result.cross_realm_tickets.size(), 2);
    EXPECT_EQ(result.cross_realm_tickets[1].server, PrincipalName::ticketGrantingService("R2", "R1"));
    DecodedRequest first = decodeKDCRequest(realms[1]->requests.front());
    EXPECT_EQ(*first.body.server, PrincipalName::ticketGrantingService("R2", "R1"));
    EXPECT_FALSE(first.body.options & KDCOption::CANONICALIZE);
}

TEST_F(KerberosKDCReferralTest, ReferralLoop)
{
    createRealms(2);
    trust(0, 1);
    trust(1, 0);
    realms[0]->addReferral("svc/host", "R1");
    realms[1]->addReferral("svc/host", "R0");
    PrincipalName service = PrincipalName::parse("svc/host");
    service.realm.clear();
    String message = expectKerberosError([&] { KDCClient(config).getServiceTicket(getTGT(), service); });
    EXPECT_NE(message.find("Referral loop"), String::npos) << message;
}

TEST_F(KerberosKDCReferralTest, HopLimit)
{
    size_t count = KDCClient::MAX_REALM_HOPS + 2;
    createRealms(count);
    for (size_t i = 0; i + 1 < count; ++i)
    {
        trust(i, i + 1);
        realms[i]->addReferral("svc/host", realms[i + 1]->realm);
    }
    addService(count - 1);
    PrincipalName service = PrincipalName::parse("svc/host");
    service.realm.clear();
    String message = expectKerberosError([&] { KDCClient(config).getServiceTicket(getTGT(), service); });
    EXPECT_NE(message.find("Too many referrals"), String::npos) << message;
    EXPECT_TRUE(realms[count - 1]->requests.empty());

    /// One realm less is within the limit.
    PrincipalName reachable = addService(count - 2);
    ServiceTicket result = KDCClient(config).getServiceTicket(getTGT(), withoutRealm(reachable));
    EXPECT_EQ(result.ticket.server, reachable);
    EXPECT_EQ(result.cross_realm_tickets.size(), KDCClient::MAX_REALM_HOPS);
}

TEST_F(KerberosKDCReferralTest, OkAsDelegateOfAnotherRealmNeedsEveryCrossRealmTicketToHaveIt)
{
    createRealms(3);
    trust(0, 1);
    trust(1, 2);
    PrincipalName local_service = addService(0);
    PrincipalName service = addService(2);
    realms[0]->addIssuedFlags(local_service, TicketFlag::OK_AS_DELEGATE);
    realms[2]->addIssuedFlags(service, TicketFlag::OK_AS_DELEGATE);
    realms[0]->addReferral("krbtgt/R2", "R1");
    Credential tgt = getTGT();

    /// The KDC of the realm of the client is trusted with the flag.
    EXPECT_TRUE(KDCClient(config).getServiceTicket(tgt, local_service).ticket.ticket_flags & TicketFlag::OK_AS_DELEGATE);

    /// The cross-realm tickets do not have it: the flag that the foreign KDC set does not count.
    ServiceTicket result = KDCClient(config).getServiceTicket(tgt, service);
    ASSERT_EQ(result.cross_realm_tickets.size(), 2);
    EXPECT_FALSE(result.ticket.ticket_flags & TicketFlag::OK_AS_DELEGATE);
}

TEST_F(KerberosKDCReferralTest, OkAsDelegateIsDroppedWhenOneCrossRealmTicketOnThePathLacksIt)
{
    createRealms(3);
    trust(0, 1);
    trust(1, 2);
    PrincipalName service = addService(2);
    realms[2]->addIssuedFlags(service, TicketFlag::OK_AS_DELEGATE);
    realms[0]->addIssuedFlags(PrincipalName::ticketGrantingService("R1", "R0"), TicketFlag::OK_AS_DELEGATE);
    realms[0]->addReferral("krbtgt/R2", "R1");

    /// Only `krbtgt/R1@R0` has the flag. `krbtgt/R2@R1` lacks it, so the flag of the service ticket from R2 does not count.
    ServiceTicket result = KDCClient(config).getServiceTicket(getTGT(), service);
    ASSERT_EQ(result.cross_realm_tickets.size(), 2);
    EXPECT_TRUE(result.cross_realm_tickets[0].ticket_flags & TicketFlag::OK_AS_DELEGATE);
    EXPECT_FALSE(result.cross_realm_tickets[1].ticket_flags & TicketFlag::OK_AS_DELEGATE);
    EXPECT_FALSE(result.ticket.ticket_flags & TicketFlag::OK_AS_DELEGATE);

    /// Every cross-realm ticket has it: the flag of the service ticket counts.
    realms[1]->addIssuedFlags(PrincipalName::ticketGrantingService("R2", "R1"), TicketFlag::OK_AS_DELEGATE);
    result = KDCClient(config).getServiceTicket(getTGT(), service);
    EXPECT_TRUE(result.cross_realm_tickets[1].ticket_flags & TicketFlag::OK_AS_DELEGATE);
    EXPECT_TRUE(result.ticket.ticket_flags & TicketFlag::OK_AS_DELEGATE);
}

TEST_F(KerberosKDCReferralTest, ForwardableTicketGrantingTicketGivesForwardableTickets)
{
    createRealms(2);
    trust(0, 1);
    PrincipalName service = addService(1);

    /// Not forwardable: the requests do not ask for it.
    ServiceTicket result = KDCClient(config).getServiceTicket(getTGT(), service);
    EXPECT_FALSE(decodeKDCRequest(realms[1]->requests.back()).body.options & KDCOption::FORWARDABLE);
    EXPECT_FALSE(result.ticket.ticket_flags & TicketFlag::FORWARDABLE);

    /// As MIT: a forwardable ticket granting ticket (`kinit -f`) asks for forwardable tickets on every hop.
    realms[0]->initial_ticket_flags = TicketFlag::FORWARDABLE | TicketFlag::PROXIABLE;
    Credential tgt = getTGT();
    ASSERT_TRUE(tgt.ticket_flags & TicketFlag::FORWARDABLE);
    result = KDCClient(config).getServiceTicket(tgt, service);
    for (const auto * requests : {&realms[0]->requests, &realms[1]->requests})
    {
        UInt32 options = decodeKDCRequest(requests->back()).body.options;
        EXPECT_TRUE(options & KDCOption::FORWARDABLE);
        EXPECT_TRUE(options & KDCOption::PROXIABLE);
        EXPECT_TRUE(options & KDCOption::RENEWABLE);
        EXPECT_FALSE(options & KDCOption::ALLOW_POSTDATE);
    }
    ASSERT_EQ(result.cross_realm_tickets.size(), 1);
    EXPECT_TRUE(result.cross_realm_tickets[0].ticket_flags & TicketFlag::FORWARDABLE);
    EXPECT_TRUE(result.ticket.ticket_flags & TicketFlag::FORWARDABLE);

    /// A renewal keeps it too.
    Credential renewed = KDCClient(config).renewCredential(tgt);
    EXPECT_TRUE(decodeKDCRequest(realms[0]->requests.back()).body.options & KDCOption::FORWARDABLE);
    EXPECT_TRUE(renewed.ticket_flags & TicketFlag::FORWARDABLE);
}

TEST_F(KerberosKDCReferralTest, HostBasedServicePrincipal)
{
    auto mapping = Config::parse("[libdefaults]\n default_realm = R0\n[domain_realm]\n .other.example = R1\n");
    PrincipalName name = makeHostBasedServicePrincipal(*mapping, "kafka", "Broker.Other.Example");
    EXPECT_EQ(name.toString(), "kafka/broker.other.example@R1");
    EXPECT_EQ(name.type, NameType::SRV_HST);
    EXPECT_EQ(makeHostBasedServicePrincipal(*mapping, "kafka", "broker").realm, "");
}

namespace
{

class KerberosKDCCacheTest : public KerberosKDCClientTest
{
protected:
    void SetUp() override
    {
        KerberosKDCClientTest::SetUp();
        directory = std::filesystem::temp_directory_path() / ("kerberos_kdc_cache_test_" + std::to_string(getpid()) + "_"
            + ::testing::UnitTest::GetInstance()->current_test_info()->name());
        std::filesystem::create_directories(directory);
        cache_name = "FILE:" + (directory / "ccache").string();
        CredentialCacheContents contents;
        contents.default_principal = alice;
        contents.credentials.push_back(makeClient().getInitialCredential(keytab, alice));
        storeCredentialCache(cache_name, contents);
        realm.requests.clear();
    }

    void TearDown() override { std::filesystem::remove_all(directory); }

    std::filesystem::path directory;
    String cache_name;
};

}

TEST_F(KerberosKDCCacheTest, MissThenHit)
{
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    EXPECT_EQ(first.server, service);
    EXPECT_EQ(realm.requests.size(), 1);

    auto contents = loadCredentialCache(cache_name);
    ASSERT_TRUE(contents);
    EXPECT_EQ(contents->credentials.size(), 2);
    ASSERT_TRUE(contents->findCredential(service));

    Credential second = getServiceTicketUsingCache(client, cache_name, service);
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_EQ(second.session_key.value, first.session_key.value);

    /// Without realm, the cached ticket of the realm of the client is found.
    getServiceTicketUsingCache(client, cache_name, withoutRealm(service));
    EXPECT_EQ(realm.requests.size(), 1);
}

TEST_F(KerberosKDCCacheTest, ExpiredServiceTicket)
{
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    auto contents = loadCredentialCache(cache_name);
    for (auto & credential : contents->credentials)
        if (credential.server == service)
            credential.end_time = currentTime().seconds - 1;
    storeCredentialCache(cache_name, *contents);

    Credential second = getServiceTicketUsingCache(client, cache_name, service);
    EXPECT_EQ(realm.requests.size(), 2);
    EXPECT_NE(second.session_key.value, first.session_key.value);
    /// Appended, as MIT does: the expired ticket stays until the next initialization.
    EXPECT_EQ(loadCredentialCache(cache_name)->credentials.size(), 3);
    EXPECT_EQ(getServiceTicketUsingCache(client, cache_name, service).session_key.value, second.session_key.value);
    EXPECT_EQ(realm.requests.size(), 2);
}

TEST_F(KerberosKDCCacheTest, ExpiredTicketGrantingTicket)
{
    auto contents = loadCredentialCache(cache_name);
    contents->credentials.front().end_time = currentTime().seconds - 1;
    storeCredentialCache(cache_name, *contents);
    String message = expectKerberosError([&] { getServiceTicketUsingCache(makeClient(), cache_name, service); });
    EXPECT_NE(message.find("Ticket expired"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());
}

TEST_F(KerberosKDCCacheTest, Errors)
{
    PrincipalName bob = PrincipalName::parse("bob@TEST.LOCAL");
    String message = expectKerberosError([&] { getServiceTicketUsingCache(makeClient(), cache_name, service, &bob); });
    EXPECT_NE(message.find("Principal in credential cache does not match desired name"), String::npos) << message;

    message = expectKerberosError([&] { getServiceTicketUsingCache(makeClient(), "FILE:" + (directory / "none").string(), service); });
    EXPECT_NE(message.find("No credentials cache found"), String::npos) << message;

    CredentialCacheContents empty;
    empty.default_principal = alice;
    storeCredentialCache(cache_name, empty);
    message = expectKerberosError([&] { getServiceTicketUsingCache(makeClient(), cache_name, service); });
    EXPECT_NE(message.find("Matching credential not found"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());
}

namespace
{

/// Makes a directory and the cache file in it read only for the test, and writable again at the end.
class ReadOnlyCacheDirectory
{
public:
    explicit ReadOnlyCacheDirectory(std::filesystem::path directory_) : directory(std::move(directory_)) { makeReadOnly(); }
    ~ReadOnlyCacheDirectory() { makeWritable(); }

    void makeReadOnly()
    {
        /// The cache may be updated in place, so the file itself is made read only too.
        std::filesystem::permissions(directory / "ccache", std::filesystem::perms::owner_read);
        std::filesystem::permissions(directory, std::filesystem::perms::owner_read | std::filesystem::perms::owner_exec);
    }

    void makeWritable()
    {
        std::filesystem::permissions(directory, std::filesystem::perms::owner_all);
        std::filesystem::permissions(directory / "ccache", std::filesystem::perms::owner_read | std::filesystem::perms::owner_write);
    }

private:
    std::filesystem::path directory;
};

}

TEST_F(KerberosKDCCacheTest, NotWritableCacheAsksTheKDCEveryTime)
{
    if (::geteuid() == 0)
        GTEST_SKIP() << "root ignores directory permissions";
    String file_cache = "FILE:" + (directory / "sub" / "ccache").string();
    std::filesystem::create_directories(directory / "sub");
    storeCredentialCache(file_cache, *loadCredentialCache(cache_name));
    ReadOnlyCacheDirectory read_only(directory / "sub");
    /// As MIT: the ticket is used, nothing is kept, so the next request asks the KDC again.
    Credential first = getServiceTicketUsingCache(makeClient(), file_cache, service);
    EXPECT_EQ(realm.requests.size(), 1);
    Credential second = getServiceTicketUsingCache(makeClient(), file_cache, service);
    EXPECT_EQ(realm.requests.size(), 2);
    EXPECT_NE(second.session_key.value, first.session_key.value);
    EXPECT_EQ(loadCredentialCache(file_cache)->credentials.size(), 1);
}

TEST_F(KerberosKDCCacheTest, ReplacedNotWritableCacheGivesOnlyItsOwnTickets)
{
    if (::geteuid() == 0)
        GTEST_SKIP() << "root ignores directory permissions";
    PrincipalName other_service = PrincipalName::parse("svc/other@TEST.LOCAL");
    other_service.type = NameType::SRV_HST;
    realm.addServiceKey(other_service, generateRandomKey(AES128_SHA2));
    String file_cache = "FILE:" + (directory / "sub" / "ccache").string();
    std::filesystem::create_directories(directory / "sub");
    storeCredentialCache(file_cache, *loadCredentialCache(cache_name));
    ReadOnlyCacheDirectory read_only(directory / "sub");
    Credential first = getServiceTicketUsingCache(makeClient(), file_cache, service);
    EXPECT_EQ(first.server, service);

    /// The owner of the cache replaces it by one of the same principal that has only a ticket for another service.
    CredentialCacheContents restricted;
    restricted.default_principal = alice;
    restricted.credentials.push_back(
        makeClient().getServiceTicket(*loadCredentialCache(cache_name)->findTicketGrantingTicket(), other_service).ticket);
    read_only.makeWritable();
    storeCredentialCache(file_cache, restricted);
    read_only.makeReadOnly();
    realm.requests.clear();

    /// The ticket obtained with the old cache is gone with it.
    String message = expectKerberosError([&] { getServiceTicketUsingCache(makeClient(), file_cache, service); });
    EXPECT_NE(message.find("Matching credential not found"), String::npos) << message;
    message = expectKerberosError([&] { getServiceTicketForRetry(makeClient(), file_cache, service, nullptr, {}); });
    EXPECT_NE(message.find("Matching credential not found"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());
    EXPECT_EQ(getServiceTicketUsingCache(makeClient(), file_cache, other_service).server, other_service);
}

TEST_F(KerberosKDCCacheTest, NotWritableCacheDoesNotKeepTheAcceptedReplacement)
{
    if (::geteuid() == 0)
        GTEST_SKIP() << "root ignores directory permissions";
    String file_cache = "FILE:" + (directory / "sub" / "ccache").string();
    std::filesystem::create_directories(directory / "sub");
    storeCredentialCache(file_cache, *loadCredentialCache(cache_name));
    Credential on_disk = getServiceTicketUsingCache(makeClient(), file_cache, service);
    ReadOnlyCacheDirectory read_only(directory / "sub");
    realm.requests.clear();

    /// The server refused the ticket of the cache: a new one, which is not stored until a server accepts it.
    auto replaced = getServiceTicketForRetry(makeClient(), file_cache, service, nullptr, {on_disk.ticket});
    EXPECT_NE(replaced.ticket.session_key.value, on_disk.session_key.value);
    ASSERT_TRUE(replaced.new_tickets);
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_EQ(getServiceTicketUsingCache(makeClient(), file_cache, service).session_key.value, on_disk.session_key.value);

    /// Accepted, but the cache cannot be written: the ticket of the cache is used again, as MIT has only that one.
    storeServiceTicket(makeClient().getConfig(), file_cache, service, *replaced.new_tickets);
    EXPECT_EQ(getServiceTicketUsingCache(makeClient(), file_cache, service).session_key.value, on_disk.session_key.value);
    EXPECT_EQ(realm.requests.size(), 1);

    /// When the cache can be written again, an accepted replacement is appended and selected instead of the old ticket.
    read_only.makeWritable();
    auto fresh = getServiceTicketForRetry(makeClient(), file_cache, service, nullptr, {on_disk.ticket});
    ASSERT_TRUE(fresh.new_tickets);
    storeServiceTicket(makeClient().getConfig(), file_cache, service, *fresh.new_tickets);
    EXPECT_EQ(realm.requests.size(), 2);
    auto contents = loadCredentialCache(file_cache);
    ASSERT_TRUE(contents);
    EXPECT_EQ(std::count_if(contents->credentials.begin(), contents->credentials.end(),
        [&](const Credential & credential) { return credential.server == service; }), 2);
    EXPECT_EQ(contents->findCredential(service)->session_key.value, fresh.ticket.session_key.value);
    EXPECT_EQ(getServiceTicketUsingCache(makeClient(), file_cache, service).session_key.value, fresh.ticket.session_key.value);
    EXPECT_EQ(realm.requests.size(), 2);
}

TEST_F(KerberosKDCCacheTest, RetrySkipsOnlyTheRefusedTicketsAndChangesNothing)
{
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    /// MIT appends, so the cache may have another ticket for the service, here one that lasts longer than a new one.
    Credential duplicate = client.getServiceTicket(*loadCredentialCache(cache_name)->findTicketGrantingTicket(), service).ticket;
    duplicate.end_time += 3600;
    updateCredentialCache(cache_name, [&](std::optional<CredentialCacheContents> & current)
    {
        current->credentials.push_back(duplicate);
        return true;
    });
    EXPECT_EQ(getServiceTicketUsingCache(client, cache_name, service).session_key.value, duplicate.session_key.value);
    realm.requests.clear();

    /// The server refused it: the other ticket, which this connection did not present, is used without asking the KDC.
    auto other = getServiceTicketForRetry(client, cache_name, service, nullptr, {duplicate.ticket});
    EXPECT_EQ(other.ticket.session_key.value, first.session_key.value);
    EXPECT_FALSE(other.new_tickets);
    EXPECT_TRUE(realm.requests.empty());

    /// That one is refused too: a new ticket, which changes nothing until it is stored.
    auto replaced = getServiceTicketForRetry(client, cache_name, service, nullptr, {duplicate.ticket, first.ticket});
    ASSERT_TRUE(replaced.new_tickets);
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_EQ(getServiceTicketUsingCache(client, cache_name, service).session_key.value, duplicate.session_key.value);
    EXPECT_EQ(loadCredentialCache(cache_name)->credentials.size(), 3);

    /// Stored after a server accepted it: it is appended and selected instead of both old tickets of the service, also
    /// of the one that lasts longer.
    storeServiceTicket(makeClient().getConfig(), cache_name, service, *replaced.new_tickets);
    auto contents = loadCredentialCache(cache_name);
    ASSERT_TRUE(contents);
    EXPECT_EQ(std::count_if(contents->credentials.begin(), contents->credentials.end(),
        [&](const Credential & credential) { return credential.server == service; }), 3);
    EXPECT_EQ(getServiceTicketUsingCache(client, cache_name, service).session_key.value, replaced.ticket.session_key.value);
    EXPECT_EQ(realm.requests.size(), 1);
}
TEST_F(KerberosKDCCacheTest, ConcurrentRetryReusesTheAcceptedReplacement)
{
    KDCClient client = makeClient();
    Credential refused = getServiceTicketUsingCache(client, cache_name, service);
    realm.requests.clear();
    /// Two connections were refused the same ticket. The first retry gets a new one, which a server accepted; the
    /// second one finds it and uses it, because this connection never presented it.
    auto first_retry = getServiceTicketForRetry(client, cache_name, service, nullptr, {refused.ticket});
    ASSERT_TRUE(first_retry.new_tickets);
    storeServiceTicket(makeClient().getConfig(), cache_name, service, *first_retry.new_tickets);
    EXPECT_EQ(realm.requests.size(), 1);
    auto second_retry = getServiceTicketForRetry(client, cache_name, service, nullptr, {refused.ticket});
    EXPECT_FALSE(second_retry.new_tickets);
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_EQ(second_retry.ticket.session_key.value, first_retry.ticket.session_key.value);
    EXPECT_EQ(getServiceTicketUsingCache(client, cache_name, service).session_key.value, first_retry.ticket.session_key.value);
    EXPECT_EQ(realm.requests.size(), 1);
}

TEST_F(KerberosKDCCacheTest, RefusalWithoutReplacementKeepsTheTicket)
{
    /// A cache with only the service ticket: a peer that refused it before authenticating itself cannot make it unusable.
    KDCClient client = makeClient();
    Credential ticket = getServiceTicketUsingCache(client, cache_name, service);
    /// A store never removes entries: the cache without its TGT is written as a whole.
    auto without_ticket_granting_ticket = *loadCredentialCache(cache_name);
    std::erase_if(without_ticket_granting_ticket.credentials, [](const Credential & credential) { return credential.server.isTicketGrantingService(); });
    storeCredentialCache(cache_name, without_ticket_granting_ticket);
    realm.requests.clear();
    expectKerberosError([&] { getServiceTicketForRetry(client, cache_name, service, nullptr, {ticket.ticket}); });
    EXPECT_TRUE(realm.requests.empty());
    EXPECT_EQ(getServiceTicketUsingCache(client, cache_name, service).session_key.value, ticket.session_key.value);
    EXPECT_EQ(getServiceTicketForRetry(client, cache_name, service, nullptr, {}).ticket.session_key.value, ticket.session_key.value);
}
TEST_F(KerberosKDCCacheTest, UserToUserEntryIsKept)
{
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    /// Another reader of the cache has a user to user ticket for the same names, issued later than ours.
    {
        auto replaced = *loadCredentialCache(cache_name);
        Credential user_to_user = first;
        user_to_user.is_user_to_user = true;
        user_to_user.start_time += 100;
        user_to_user.ticket += "u2u";
        std::erase_if(replaced.credentials, [&](const Credential & credential) { return credential.server == service; });
        replaced.credentials.push_back(user_to_user);
        storeCredentialCache(cache_name, replaced);
    }
    realm.requests.clear();

    /// It is not used, and neither the new ticket nor a stored replacement overwrites or removes it.
    Credential ordinary = getServiceTicketUsingCache(client, cache_name, service);
    EXPECT_EQ(realm.requests.size(), 1);
    auto replacement = getServiceTicketForRetry(client, cache_name, service, nullptr, {ordinary.ticket});
    ASSERT_TRUE(replacement.new_tickets);
    storeServiceTicket(makeClient().getConfig(), cache_name, service, *replacement.new_tickets);
    EXPECT_EQ(realm.requests.size(), 2);
    auto contents = loadCredentialCache(cache_name);
    ASSERT_TRUE(contents);
    EXPECT_EQ(std::count_if(contents->credentials.begin(), contents->credentials.end(),
        [&](const Credential & credential) { return credential.server == service && credential.is_user_to_user; }), 1);
    /// Both ordinary tickets are appended; the replacement is the one selected.
    EXPECT_EQ(std::count_if(contents->credentials.begin(), contents->credentials.end(),
        [&](const Credential & credential) { return credential.server == service && !credential.is_user_to_user; }), 2);
    EXPECT_EQ(getServiceTicketUsingCache(client, cache_name, service).session_key.value, replacement.ticket.session_key.value);
    EXPECT_EQ(realm.requests.size(), 2);
}

TEST_F(KerberosKDCClientTest, MixedKeyVersionsAskForTheTypesOfTheNewestKeyFirst)
{
    /// A partly rotated keytab: the AES256 key is of the old version 1, the KDC has version 2 of both types.
    PrincipalName bob = PrincipalName::parse("bob@TEST.LOCAL");
    EncryptionKey new_aes256 = generateRandomKey(AES256);
    EncryptionKey new_aes128 = generateRandomKey(AES128);
    realm.addClientKey(bob, new_aes256, 2);
    realm.addClientKey(bob, new_aes128, 2);
    realm.require_preauthentication = false;
    Keytab rotated = Keytab::parse(makeKeytab({{bob, {generateRandomKey(AES256), 1}}, {bob, {new_aes128, 2}}}));

    /// As MIT, the type of the key of the highest version comes first, so the KDC answers with a key we have.
    Credential tgt = makeClient().getInitialCredential(rotated, bob);
    EXPECT_EQ(tgt.client, bob);
    DecodedRequest request = decodeKDCRequest(realm.requests.at(0));
    EXPECT_EQ(request.body.encryption_types, (VectorWithMemoryTracking<Int32>{AES128, AES256, AES256_SHA2, AES128_SHA2}));
}

namespace
{

/// Sets an environment variable for the lifetime of the object.
struct ScopedEnvironmentVariable
{
    ScopedEnvironmentVariable(const char * name_, const String & value) : name(name_)
    {
        if (const char * old = clickhouseGetEnv(name_))
            saved = old;
        ::setenv(name_, value.c_str(), 1); // NOLINT(concurrency-mt-unsafe)
    }

    ~ScopedEnvironmentVariable()
    {
        if (saved)
            ::setenv(name, saved->c_str(), 1); // NOLINT(concurrency-mt-unsafe)
        else
            unsetEnvironmentVariable(name);
    }

    const char * name;
    std::optional<String> saved;
};

}

TEST_F(KerberosKDCCacheTest, KerberosInitReplacesPostdatedTicketGrantingTicket)
{
    /// `kinit -s` left a postdated ticket granting ticket that is not valid yet; it must not win over a usable new one.
    const Int64 now = currentTime().seconds;
    updateCredentialCache(cache_name, [&](std::optional<CredentialCacheContents> & current)
    {
        Credential & postdated = current->credentials.front();
        postdated.start_time = now + 3600;
        postdated.end_time = now + 7200;
        postdated.ticket_flags = TicketFlag::INVALID;
        return true;
    });
    const auto config_path = directory / "krb5.conf";
    const auto keytab_path = directory / "keytab";
    {
        std::ofstream config_file(config_path);
        config_file << makeConfig({{"TEST.LOCAL", {server->getPort()}}});
        std::ofstream keytab_file(keytab_path, std::ios::binary);
        keytab_file << makeKeytab({{alice, {alice_aes256, 1}}, {alice, {alice_aes128, 1}}});
    }
    ScopedEnvironmentVariable environment("KRB5_CONFIG", config_path.string());

    kerberosInit(keytab_path.string(), "alice@TEST.LOCAL", cache_name);
    EXPECT_EQ(realm.requests.size(), 2);
    auto contents = loadCredentialCache(cache_name);
    ASSERT_TRUE(contents);
    const Credential * tgt = contents->findTicketGrantingTicket();
    ASSERT_TRUE(tgt);
    EXPECT_LE(tgt->start_time, currentTime().seconds);
    EXPECT_TRUE(isCredentialUsable(*tgt, currentTime().seconds, 300));
    /// The service ticket is obtained with it.
    getServiceTicketUsingCache(makeClient(), cache_name, service);
}

TEST_F(KerberosKDCCacheTest, TicketOfAnotherRealmDoesNotMatchUnknownRealm)
{
    /// A ticket with the name of the service, but of another realm than that of the client.
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    auto contents = loadCredentialCache(cache_name);
    for (auto & credential : contents->credentials)
        if (credential.server == service)
            credential.server.realm = "OTHER.REALM";
    storeCredentialCache(cache_name, *contents);
    realm.requests.clear();

    Credential second = getServiceTicketUsingCache(client, cache_name, withoutRealm(service));
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_EQ(second.server, service);
    /// The ticket of the realm of the client is found by the name without realm.
    getServiceTicketUsingCache(client, cache_name, withoutRealm(service));
    EXPECT_EQ(realm.requests.size(), 1);
}

/// A request that started from the cache with one ticket granting ticket stores its ticket only into a cache that
/// still has that ticket granting ticket: a cache replaced meanwhile, also by a cache of the same principal (another
/// `kinit`), gets nothing, so that a restricted replacement is not filled with tickets obtained through the old one.
TEST_F(KerberosKDCCacheTest, StoreIntoAReplacedCacheOfTheSamePrincipalIsSkipped)
{
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    auto retry = getServiceTicketForRetry(client, cache_name, service, nullptr, {first.ticket});
    ASSERT_TRUE(retry.new_tickets);
    ASSERT_TRUE(retry.new_tickets->ticket_granting_ticket);

    /// The cache is initialized again for alice with a new ticket granting ticket, before the server accepted ours.
    CredentialCacheContents replacement;
    replacement.default_principal = alice;
    replacement.credentials.push_back(client.getInitialCredential(keytab, alice));
    storeCredentialCache(cache_name, replacement);

    storeServiceTicket(makeClient().getConfig(), cache_name, service, *retry.new_tickets);
    auto contents = loadCredentialCache(cache_name);
    ASSERT_TRUE(contents);
    ASSERT_EQ(contents->credentials.size(), 1);
    EXPECT_TRUE(contents->credentials.front().server.isTicketGrantingService());

    /// The same in-flight store into the cache it came from is kept.
    auto again = getServiceTicketForRetry(client, cache_name, service, nullptr, {});
    ASSERT_TRUE(again.new_tickets);
    storeServiceTicket(makeClient().getConfig(), cache_name, service, *again.new_tickets);
    EXPECT_EQ(loadCredentialCache(cache_name)->credentials.size(), 2);
}

/// The tombstone that MIT `krb5_cc_remove_cred` leaves (no start time, end time 0, authentication time -1) is never
/// selected, and it does not stop the store of the new ticket either, although its authentication time is the latest.
TEST_F(KerberosKDCCacheTest, TombstoneDoesNotStopTheStoreOfANewTicket)
{
    KDCClient client = makeClient();
    Credential tombstone = getServiceTicketUsingCache(client, cache_name, service);
    tombstone.auth_time = 0xFFFFFFFF;
    tombstone.start_time = 0;
    tombstone.end_time = 0;
    tombstone.renew_till = 0;
    {
        auto contents = *loadCredentialCache(cache_name);
        std::erase_if(contents.credentials, [&](const Credential & credential) { return credential.server == service; });
        contents.credentials.push_back(tombstone);
        storeCredentialCache(cache_name, contents);
    }
    realm.requests.clear();

    Credential fresh = getServiceTicketUsingCache(client, cache_name, service);
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_EQ(getServiceTicketUsingCache(client, cache_name, service).session_key.value, fresh.session_key.value);
    EXPECT_EQ(realm.requests.size(), 1);
}

/// A store into a cache that was removed meanwhile (`kdestroy`) creates nothing at the path.
TEST_F(KerberosKDCCacheTest, StoreIntoARemovedCacheCreatesNothing)
{
    KDCClient client = makeClient();
    auto retry = getServiceTicketForRetry(client, cache_name, service, nullptr, {});
    ASSERT_TRUE(retry.new_tickets);
    const std::filesystem::path path = directory / "ccache";
    std::filesystem::remove(path);
    storeServiceTicket(client.getConfig(), cache_name, service, *retry.new_tickets);
    EXPECT_FALSE(std::filesystem::exists(path));
    EXPECT_TRUE(std::filesystem::is_empty(directory));
}

TEST_F(KerberosKDCCacheTest, ReplaceCachedTicket)
{
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    auto retry = getServiceTicketForRetry(client, cache_name, service, nullptr, {first.ticket});
    ASSERT_TRUE(retry.new_tickets);
    storeServiceTicket(makeClient().getConfig(), cache_name, service, *retry.new_tickets);
    const Credential & second = retry.ticket;
    EXPECT_EQ(realm.requests.size(), 2);
    EXPECT_NE(second.session_key.value, first.session_key.value);
    auto contents = loadCredentialCache(cache_name);
    ASSERT_TRUE(contents);
    /// Appended: the old ticket stays, the new one is selected.
    EXPECT_EQ(contents->credentials.size(), 3);
    EXPECT_EQ(contents->findCredential(service)->session_key.value, second.session_key.value);
    /// The next call uses the new ticket.
    EXPECT_EQ(getServiceTicketUsingCache(client, cache_name, service).session_key.value, second.session_key.value);
    EXPECT_EQ(realm.requests.size(), 2);
}

TEST_F(KerberosKDCCacheTest, UnusableCachedTickets)
{
    KDCClient client = makeClient();
    Credential first = getServiceTicketUsingCache(client, cache_name, service);
    auto contents = loadCredentialCache(cache_name);
    for (auto & credential : contents->credentials)
        if (credential.server == service)
            credential.is_user_to_user = true;
    storeCredentialCache(cache_name, *contents);
    realm.requests.clear();
    /// A user to user ticket is not used, a new one is obtained.
    getServiceTicketUsingCache(client, cache_name, service);
    EXPECT_EQ(realm.requests.size(), 1);

    Int64 now = currentTime().seconds;
    EXPECT_TRUE(isCredentialUsable(first, now, 300));
    EXPECT_FALSE(isCredentialUsable(first, now, 300, {first.session_key.type == AES256 ? AES128 : AES256}));
    Credential user_to_user = first;
    user_to_user.is_user_to_user = true;
    EXPECT_FALSE(isCredentialUsable(user_to_user, now, 300));
}

TEST_F(KerberosKDCClientTest, FastCookieIsEchoed)
{
    /// Shared with the thread of the fake KDC, which may outlive the locals of the test body.
    auto second_request_holder = std::make_shared<String>();
    realm.raw_response = [this, second_request_holder](std::string_view request) -> Response
    {
        if (realm.requests.size() == 1)
        {
            String methods = encodeMethodData({{PreauthenticationType::ENC_TIMESTAMP, ""}, {PreauthenticationType::FX_COOKIE, "kdc-state"}});
            return Response{frame(encodeKRBError(ErrorCode::KDC_ERR_PREAUTH_REQUIRED, PrincipalName::ticketGrantingService("TEST.LOCAL", "TEST.LOCAL"), methods)), false};
        }
        *second_request_holder = String(request);
        return Response{frame(encodeKRBError(ErrorCode::KDC_ERR_PREAUTH_FAILED, PrincipalName::ticketGrantingService("TEST.LOCAL", "TEST.LOCAL"))), false};
    };
    expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); });
    DecodedRequest decoded = decodeKDCRequest(*second_request_holder);
    bool cookie_found = false;
    for (const auto & data : decoded.preauthentication_data)
        if (data.type == PreauthenticationType::FX_COOKIE && data.value == "kdc-state")
            cookie_found = true;
    EXPECT_TRUE(cookie_found);
}

TEST_F(KerberosKDCClientTest, UnavailableKDCIsSkipped)
{
    FakeKDCServer unavailable([](std::string_view)
    {
        return Response{frame(encodeKRBError(ErrorCode::KDC_ERR_SVC_UNAVAILABLE, PrincipalName::ticketGrantingService("TEST.LOCAL", "TEST.LOCAL"))), false};
    });
    config = Config::parse(makeConfig({{"TEST.LOCAL", {unavailable.getPort(), server->getPort()}}}));
    Credential tgt = makeClient().getInitialCredential(keytab, alice);
    EXPECT_EQ(tgt.client, alice);

    config = Config::parse(makeConfig({{"TEST.LOCAL", {unavailable.getPort()}}}));
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("the service is unavailable"), String::npos) << message;
}

TEST_F(KerberosKDCClientTest, PassedDeadline)
{
    KDCTCPTransport transport(config);
    /// A passed deadline is an unreachable KDC, as a refused connection, so that callers tolerate both alike.
    String message = expectKerberosError([&] { transport.exchangeBefore("TEST.LOCAL", "request", clock_gettime_ns() - 1); }, ErrorCodes::NETWORK_ERROR);
    EXPECT_NE(message.find("timeout exceeded"), String::npos) << message;
    try
    {
        transport.exchangeBefore("TEST.LOCAL", "request", clock_gettime_ns() - 1);
        ADD_FAILURE() << "No exception";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_TRUE(isKDCUnreachableError(e));
    }
    EXPECT_TRUE(realm.requests.empty());
}

TEST_F(KerberosKDCClientTest, LocalSocketErrorFailsTheAddress)
{
    KDCTCPTransport transport(config);
    /// No descriptor is left, so the socket of the connection gets `EMFILE`, which Poco throws as `Poco::IOException`
    /// rather than `Poco::Net::NetException`. It must be the failure of this address, as a refused connection.
    int lowest_free = ::open("/dev/null", O_RDONLY | O_CLOEXEC);
    ASSERT_GE(lowest_free, 0);
    ::close(lowest_free);
    struct rlimit saved;
    ASSERT_EQ(::getrlimit(RLIMIT_NOFILE, &saved), 0);
    struct rlimit lowered = saved;
    lowered.rlim_cur = static_cast<rlim_t>(lowest_free);
    ASSERT_EQ(::setrlimit(RLIMIT_NOFILE, &lowered), 0);
    std::optional<String> message;
    bool unreachable = false;
    try
    {
        transport.exchangeBefore("TEST.LOCAL", "request", clock_gettime_ns() + 5'000'000'000);
    }
    catch (const DB::Exception & e)
    {
        message = e.message();
        unreachable = isKDCUnreachableError(e);
    }
    catch (...)
    {
        message = "other exception";
    }
    ASSERT_EQ(::setrlimit(RLIMIT_NOFILE, &saved), 0);
    ASSERT_TRUE(message);
    EXPECT_TRUE(unreachable) << *message;
    EXPECT_NE(message->find("Cannot contact any KDC for realm 'TEST.LOCAL'"), String::npos) << *message;
    EXPECT_NE(message->find("Too many open files"), String::npos) << *message;
    EXPECT_TRUE(realm.requests.empty());
}

TEST_F(KerberosKDCClientTest, LifetimeOverflow)
{
    InitialCredentialOptions options;
    options.lifetime = std::numeric_limits<Int64>::max();
    String message = expectKerberosError([&] { makeClient().getInitialCredential(keytab, alice, options); });
    EXPECT_NE(message.find("too long"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());
}

TEST(KerberosKDCClient, HostWithTrailingDot)
{
    auto config = Config::parse("[domain_realm]\n .example.com = EXAMPLE.COM\n");
    PrincipalName name = makeHostBasedServicePrincipal(*config, "kafka", "Broker.Example.Com.");
    EXPECT_EQ(name.toString(), "kafka/broker.example.com@EXAMPLE.COM");
}

TEST_F(KerberosKDCReferralTest, ReferralTicketIsCachedUnderRequestedName)
{
    createRealms(2);
    trust(0, 1);
    PrincipalName service = addService(1);
    realms[0]->addReferral("svc/host", "R1");

    std::filesystem::path directory = std::filesystem::temp_directory_path() / ("kerberos_referral_cache_test_" + std::to_string(getpid()));
    std::filesystem::create_directories(directory);
    String cache_name = "FILE:" + (directory / "ccache").string();
    CredentialCacheContents contents;
    contents.default_principal = alice;
    contents.credentials.push_back(getTGT());
    storeCredentialCache(cache_name, contents);

    KDCClient client(config);
    Credential first = getServiceTicketUsingCache(client, cache_name, withoutRealm(service));
    EXPECT_EQ(first.server, service);
    size_t requests = realms[0]->requests.size() + realms[1]->requests.size();

    /// As MIT: the ticket of R1 is also stored as `svc/host@`, and found by that name.
    auto stored = loadCredentialCache(cache_name);
    ASSERT_TRUE(stored);
    EXPECT_TRUE(stored->findCredential(withoutRealm(service)));
    Credential second = getServiceTicketUsingCache(client, cache_name, withoutRealm(service));
    EXPECT_EQ(second.session_key.value, first.session_key.value);
    EXPECT_EQ(realms[0]->requests.size() + realms[1]->requests.size(), requests);
    std::filesystem::remove_all(directory);
}

TEST_F(KerberosKDCReferralTest, ForeignRealmWithoutHomeTicketGrantingTicket)
{
    createRealms(2);
    trust(0, 1);
    PrincipalName service = addService(1);
    Credential cross_realm = KDCClient(config).getServiceTicket(getTGT(), service).cross_realm_tickets.at(0);

    std::filesystem::path directory = std::filesystem::temp_directory_path() / ("kerberos_foreign_realm_test_" + std::to_string(getpid()));
    std::filesystem::create_directories(directory);
    String cache_name = "FILE:" + (directory / "ccache").string();
    /// The cache has the ticket granting ticket of the realm of the service, but not the one of the home realm.
    CredentialCacheContents contents;
    contents.default_principal = alice;
    contents.credentials.push_back(cross_realm);
    storeCredentialCache(cache_name, contents);
    realms[0]->requests.clear();
    realms[1]->requests.clear();

    Credential ticket = getServiceTicketUsingCache(KDCClient(config), cache_name, service);
    EXPECT_EQ(ticket.server, service);
    EXPECT_TRUE(realms[0]->requests.empty());
    EXPECT_EQ(realms[1]->requests.size(), 1);
    /// The cached service ticket is returned without any ticket granting ticket.
    updateCredentialCache(cache_name, [&](std::optional<CredentialCacheContents> & current)
    {
        std::erase_if(current->credentials, [](const Credential & credential) { return credential.server.isTicketGrantingService(); });
        return true;
    });
    EXPECT_EQ(getServiceTicketUsingCache(KDCClient(config), cache_name, service).session_key.value, ticket.session_key.value);
    EXPECT_EQ(realms[1]->requests.size(), 1);
    std::filesystem::remove_all(directory);
}

TEST_F(KerberosKDCClientTest, KeyOfAnUnrequestedTypeDoesNotHideTheNewestRequestedKey)
{
    /// The newest key of the keytab, version 3, is of a type that is not requested. Of the requested types, AES128 has
    /// the newest key, version 2, which the KDC has too.
    PrincipalName bob = PrincipalName::parse("bob@TEST.LOCAL");
    EncryptionKey new_aes128 = generateRandomKey(AES128);
    realm.addClientKey(bob, generateRandomKey(AES256), 2);
    realm.addClientKey(bob, new_aes128, 2);
    realm.require_preauthentication = false;
    config = Config::parse(makeConfig({{"TEST.LOCAL", {server->getPort()}}},
        " default_tkt_enctypes = aes128-cts-hmac-sha256-128 aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96\n"));
    Keytab rotated = Keytab::parse(makeKeytab(
        {{bob, {generateRandomKey(AES256), 1}}, {bob, {new_aes128, 2}}, {bob, {generateRandomKey(AES256_SHA2), 3}}}));

    Credential tgt = makeClient().getInitialCredential(rotated, bob);
    EXPECT_EQ(tgt.client, bob);
    /// The type of the newest requested key first, then the type of an older key, then the type without a key.
    EXPECT_EQ(decodeKDCRequest(realm.requests.at(0)).body.encryption_types, (VectorWithMemoryTracking<Int32>{AES128, AES256, AES128_SHA2}));
}

#if defined(OS_LINUX)
TEST_F(KerberosKDCCacheTest, CacheThatIsAMountPointIsWrittenInPlace)
{
    /// A cache file mounted into a container is a mount point, which `rename` could not replace; it is written in place.
    /// The mount is made in a child process with its own user and mount namespaces; the fake KDC of this process serves it.
    const auto mounted = directory / "mounted";
    const auto source = directory / "source";
    std::filesystem::copy_file(directory / "ccache", source);
    std::filesystem::copy_file(directory / "ccache", mounted);
    const String mounted_cache = "FILE:" + mounted.string();
    const String uid_map = fmt::format("{} {} 1", ::geteuid(), ::geteuid());
    const String gid_map = fmt::format("{} {} 1", ::getegid(), ::getegid());
    constexpr int skipped = 77;

    const pid_t pid = ::fork();
    ASSERT_GE(pid, 0);
    if (pid == 0)
    {
        auto write_file = [](const char * path, const String & text)
        {
            int fd = ::open(path, O_WRONLY | O_CLOEXEC);
            bool written = fd >= 0 && ::write(fd, text.data(), text.size()) == static_cast<ssize_t>(text.size());
            if (fd >= 0)
                ::close(fd);
            return written;
        };
        if (::unshare(CLONE_NEWUSER | CLONE_NEWNS) != 0 || !write_file("/proc/self/setgroups", "deny")
            || !write_file("/proc/self/uid_map", uid_map) || !write_file("/proc/self/gid_map", gid_map)
            || ::mount(source.c_str(), mounted.c_str(), nullptr, MS_BIND, nullptr) != 0)
            ::_exit(skipped);
        try
        {
            Credential first = getServiceTicketUsingCache(makeClient(), mounted_cache, service);
            Credential second = getServiceTicketUsingCache(makeClient(), mounted_cache, service);
            ::_exit(first.session_key.value == second.session_key.value ? 0 : 1);
        }
        catch (...)
        {
            ::fprintf(stderr, "%s\n", getCurrentExceptionMessage(false).c_str()); // NOLINT(cert-err33-c)
            ::_exit(2);
        }
    }

    int status = 0;
    ASSERT_EQ(::waitpid(pid, &status, 0), pid);
    ASSERT_TRUE(WIFEXITED(status));
    if (WEXITSTATUS(status) == skipped)
        GTEST_SKIP() << "user and mount namespaces are not available";
    EXPECT_EQ(WEXITSTATUS(status), 0);
    /// The KDC was asked once, and the ticket went into the file behind the mount.
    EXPECT_EQ(realm.requests.size(), 1);
    auto contents = loadCredentialCache("FILE:" + source.string());
    ASSERT_TRUE(contents);
    EXPECT_TRUE(contents->findCredential(service));
}
#endif

TEST_F(KerberosKDCReferralTest, UnusableForeignTicketGrantingTicketDoesNotHideAUsableOne)
{
    createRealms(2);
    trust(0, 1);
    PrincipalName service = addService(1);
    Credential cross_realm = KDCClient(config).getServiceTicket(getTGT(), service).cross_realm_tickets.at(0);
    /// A postdated duplicate that ends later, without the ticket granting ticket of the home realm.
    Credential postdated = cross_realm;
    postdated.ticket_flags |= TicketFlag::INVALID;
    postdated.end_time += 3600;

    std::filesystem::path directory = std::filesystem::temp_directory_path() / ("kerberos_unusable_foreign_test_" + std::to_string(getpid()));
    std::filesystem::create_directories(directory);
    String cache_name = "FILE:" + (directory / "ccache").string();
    CredentialCacheContents contents;
    contents.default_principal = alice;
    contents.credentials.push_back(postdated);
    contents.credentials.push_back(cross_realm);
    storeCredentialCache(cache_name, contents);
    realms[0]->requests.clear();
    realms[1]->requests.clear();

    Credential ticket = getServiceTicketUsingCache(KDCClient(config), cache_name, service);
    EXPECT_EQ(ticket.server, service);
    EXPECT_TRUE(realms[0]->requests.empty());
    EXPECT_EQ(realms[1]->requests.size(), 1);
    std::filesystem::remove_all(directory);
}

TEST_F(KerberosKDCCacheTest, KerberosInitReplacesPostdatedDuplicateTicketGrantingTicket)
{
    /// Before the usable ticket granting ticket, the cache has a postdated duplicate (`kinit -s`) issued later.
    const Int64 now = currentTime().seconds;
    const Credential usable = loadCredentialCache(cache_name)->credentials.front();
    Credential postdated = usable;
    postdated.start_time = now + 3600;
    postdated.end_time = now + 7200;
    postdated.ticket_flags = TicketFlag::INVALID;
    postdated.ticket += "postdated";
    updateCredentialCache(cache_name, [&](std::optional<CredentialCacheContents> & current)
    {
        current->credentials.insert(current->credentials.begin(), postdated);
        return true;
    });
    const auto config_path = directory / "krb5.conf";
    const auto keytab_path = directory / "keytab";
    {
        std::ofstream config_file(config_path);
        config_file << makeConfig({{"TEST.LOCAL", {server->getPort()}}});
        std::ofstream keytab_file(keytab_path, std::ios::binary);
        keytab_file << makeKeytab({{alice, {alice_aes256, 1}}, {alice, {alice_aes128, 1}}});
    }
    ScopedEnvironmentVariable environment("KRB5_CONFIG", config_path.string());

    /// The new ticket granting ticket replaces both.
    kerberosInit(keytab_path.string(), "alice@TEST.LOCAL", cache_name, /* force= */ true);
    auto contents = loadCredentialCache(cache_name);
    ASSERT_TRUE(contents);
    VectorWithMemoryTracking<const Credential *> ticket_granting_tickets;
    for (const auto & credential : contents->credentials)
    {
        if (credential.server.isTicketGrantingService())
            ticket_granting_tickets.push_back(&credential);
    }
    ASSERT_EQ(ticket_granting_tickets.size(), 1);
    EXPECT_NE(ticket_granting_tickets.front()->ticket, postdated.ticket);
    EXPECT_NE(ticket_granting_tickets.front()->ticket, usable.ticket);
    EXPECT_TRUE(isCredentialUsable(*ticket_granting_tickets.front(), currentTime().seconds, 300));
}

namespace
{

/// The restrictions of `krb5.conf` on the AS exchange: honoured, or a clear error before anything is sent.
class KerberosKDCClientPolicyTest : public KerberosKDCClientTest
{
protected:
    /// `libdefaults` goes into `[libdefaults]`, `rest` after the sections of `makeConfig` (sections of the same name merge).
    KDCClient makeClientWithConfig(const String & libdefaults, const String & rest = "")
    {
        config = Config::parse(makeConfig({{"TEST.LOCAL", {server->getPort()}}}, libdefaults) + rest);
        return makeClient();
    }

    bool anyRequestHasEncryptedTimestamp() const
    {
        return std::any_of(realm.requests.begin(), realm.requests.end(), [](const String & bytes)
        {
            const auto & data = decodeKDCRequest(bytes).preauthentication_data;
            return std::any_of(data.begin(), data.end(),
                [](const PreauthenticationData & element) { return element.type == PreauthenticationType::ENC_TIMESTAMP; });
        });
    }

    void expectEncryptedTimestampRefused(const KDCClient & client, std::string_view relation)
    {
        String message = expectKerberosError([&] { client.getInitialCredential(keytab, alice); });
        EXPECT_NE(message.find(relation), String::npos) << message;
        EXPECT_NE(message.find("requires pre-authentication"), String::npos) << message;
        EXPECT_EQ(realm.requests.size(), 1);
        EXPECT_FALSE(anyRequestHasEncryptedTimestamp());
        EXPECT_FALSE(realm.preauthentication_type_used);
    }
};

}

TEST_F(KerberosKDCClientPolicyTest, DisableEncryptedTimestampInRealmsWithPreauthenticationRequired)
{
    /// Where MIT reads it.
    auto client = makeClientWithConfig("", "[realms]\n TEST.LOCAL = {\n  disable_encrypted_timestamp = true\n }\n");
    expectEncryptedTimestampRefused(client, "disable_encrypted_timestamp = true` in `[realms] TEST.LOCAL`");
}

TEST_F(KerberosKDCClientPolicyTest, DisableEncryptedTimestampInLibdefaultsWithPreauthenticationRequired)
{
    auto client = makeClientWithConfig(" disable_encrypted_timestamp = true\n");
    expectEncryptedTimestampRefused(client, "disable_encrypted_timestamp = true` in `[libdefaults]`");
}

TEST_F(KerberosKDCClientPolicyTest, DisableEncryptedTimestampInLibdefaultsRealmWithPreauthenticationRequired)
{
    auto client = makeClientWithConfig(" TEST.LOCAL = {\n  disable_encrypted_timestamp = true\n }\n");
    expectEncryptedTimestampRefused(client, "disable_encrypted_timestamp = true` in `[libdefaults] TEST.LOCAL`");
}

TEST_F(KerberosKDCClientPolicyTest, ClientPreauthenticationPluginDisabled)
{
    auto client = makeClientWithConfig("", "[plugins]\n clpreauth = {\n  disable = encrypted_timestamp\n }\n");
    expectEncryptedTimestampRefused(client, "disable = encrypted_timestamp` in `[plugins] clpreauth`");
}

TEST_F(KerberosKDCClientPolicyTest, ClientPreauthenticationPluginEnableOnlyOther)
{
    auto client = makeClientWithConfig("", "[plugins]\n clpreauth = {\n  enable_only = pkinit\n }\n");
    expectEncryptedTimestampRefused(client, "enable_only` of `[plugins] clpreauth`");
}

TEST_F(KerberosKDCClientPolicyTest, DisableEncryptedTimestampWithoutPreauthenticationRequired)
{
    /// As MIT: the relation only forbids the encrypted timestamp, a KDC that does not ask for it gives the ticket.
    realm.require_preauthentication = false;
    auto client = makeClientWithConfig("", "[realms]\n TEST.LOCAL = {\n  disable_encrypted_timestamp = true\n }\n");
    Credential ticket_granting_ticket = client.getInitialCredential(keytab, alice);
    EXPECT_EQ(ticket_granting_ticket.client, alice);
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_FALSE(anyRequestHasEncryptedTimestamp());
}

TEST_F(KerberosKDCClientPolicyTest, EncryptedTimestampAllowed)
{
    auto client = makeClientWithConfig(" disable_encrypted_timestamp = false\n",
        "[realms]\n TEST.LOCAL = {\n  disable_encrypted_timestamp = false\n }\n"
        "[plugins]\n clpreauth = {\n  disable = pkinit\n  enable_only = encrypted_timestamp\n }\n");
    client.getInitialCredential(keytab, alice);
    EXPECT_EQ(realm.requests.size(), 2);
    EXPECT_TRUE(anyRequestHasEncryptedTimestamp());
}

TEST_F(KerberosKDCClientPolicyTest, DisableEncryptedTimestampInvalidBoolean)
{
    auto client = makeClientWithConfig("", "[realms]\n TEST.LOCAL = {\n  disable_encrypted_timestamp = maybe\n }\n");
    String message = expectKerberosError([&] { client.getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("boolean"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());
}

TEST_F(KerberosKDCClientPolicyTest, AddressBoundTicketsRefused)
{
    const Credential ticket_granting_ticket = makeClient().getInitialCredential(keytab, alice);
    realm.requests.clear();
    auto client = makeClientWithConfig(" noaddresses = false\n");
    String message = expectKerberosError([&] { client.getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("`noaddresses = false` in `[libdefaults]`"), String::npos) << message;
    EXPECT_NE(message.find("set it to true"), String::npos) << message;
    /// Service tickets and renewals with a ticket granting ticket of an external `kinit` too.
    message = expectKerberosError([&] { client.getServiceTicket(ticket_granting_ticket, service); });
    EXPECT_NE(message.find("`noaddresses = false` in `[libdefaults]`"), String::npos) << message;
    message = expectKerberosError([&] { client.renewCredential(ticket_granting_ticket); });
    EXPECT_NE(message.find("`noaddresses = false` in `[libdefaults]`"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());
}

TEST_F(KerberosKDCClientPolicyTest, AddressBoundTicketsRefusedForRealm)
{
    /// As MIT, `[libdefaults] REALM` wins over `[libdefaults]`.
    auto client = makeClientWithConfig(" noaddresses = true\n TEST.LOCAL = {\n  noaddresses = no\n }\n");
    String message = expectKerberosError([&] { client.getInitialCredential(keytab, alice); });
    EXPECT_NE(message.find("`noaddresses = no` in `[libdefaults] TEST.LOCAL`"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());

    auto other_realm_client = makeClientWithConfig(" noaddresses = false\n TEST.LOCAL = {\n  noaddresses = true\n }\n");
    other_realm_client.getInitialCredential(keytab, alice);
}

TEST_F(KerberosKDCClientPolicyTest, IgnoredRelationsDoNotChangeTheExchange)
{
    /// Relations that only loosen, or that are irrelevant to what this implementation does, see `KRB5_CONF_POLICY.md`.
    auto client = makeClientWithConfig(
        " noaddresses = true\n extra_addresses = 10.0.0.1\n forwardable = true\n proxiable = true\n canonicalize = true\n"
        " allow_weak_crypto = true\n allow_rc4 = true\n allow_des3 = true\n rdns = true\n dns_canonicalize_hostname = fallback\n"
        " dns_lookup_kdc = true\n dns_lookup_realm = true\n dns_uri_lookup = true\n verify_ap_req_nofail = true\n kdc_timesync = 1\n"
        " ccache_type = 3\n preferred_preauth_types = 17, 16, 15, 14\n spake_preauth_groups = P-256\n udp_preference_limit = 1\n"
        " enforce_ok_as_delegate = true\n ignore_acceptor_hostname = true\n client_aware_channel_bindings = true\n"
        " kdc_default_options = 0x40000010\n qualify_shortname = example.com\n realm_try_domains = 1\n err_fmt = %M\n"
        " k5login_authoritative = true\n k5login_directory = /nonexistent\n plugin_base_dir = /nonexistent\n"
        " default_rcache_name = dfl:\n request_timeout = 1h\n kdc_req_checksum_type = 2\n ap_req_checksum_type = 2\n"
        " safe_checksum_type = 2\n pkinit_anchors = FILE:/nonexistent\n pkinit_require_crl_checking = true\n",
        "[realms]\n TEST.LOCAL = {\n  admin_server = 127.0.0.1\n  primary_kdc = 127.0.0.1\n  master_kdc = 127.0.0.1\n"
        "  auth_to_local = RULE:[1:$1@$0](.*@OTHER)s/.*/nobody/\n  auth_to_local = DEFAULT\n  default_domain = example.com\n"
        "  http_anchors = FILE:/nonexistent\n  sitename = site\n  v4_realm = V4\n  pkinit_identities = FILE:/nonexistent\n }\n"
        "[capaths]\n TEST.LOCAL = {\n  OTHER.LOCAL = .\n }\n"
        "[appdefaults]\n kinit = {\n  forwardable = true\n }\n"
        "[plugins]\n localauth = {\n  disable = an2ln\n }\n clpreauth = {\n  disable = pkinit\n }\n");
    Credential ticket_granting_ticket = client.getInitialCredential(keytab, alice);
    EXPECT_EQ(realm.requests.size(), 2);
    EXPECT_TRUE(anyRequestHasEncryptedTimestamp());
    DecodedRequest first = decodeKDCRequest(realm.requests.at(0));
    EXPECT_EQ(first.body.options & ~KDCOption::RENEWABLE, 0U);
    EXPECT_TRUE(ticket_granting_ticket.ticket_flags & TicketFlag::PRE_AUTHENT);
}

TEST_F(KerberosKDCCacheTest, CachedTicketWithASessionKeyTypeThatIsNotRequestedIsNotUsed)
{
    /// As MIT: a cached ticket is used only if its session key has a type of `default_tgs_enctypes` that is permitted.
    /// The ticket granting ticket of the fixture has an `aes256-cts-hmac-sha1-96` session key.
    const auto aes128_config = Config::parse(makeConfig({{"TEST.LOCAL", {server->getPort()}}}, " default_tgs_enctypes = aes128-cts-hmac-sha1-96 aes256-cts-hmac-sha1-96\n"));
    const Credential aes128_ticket = getServiceTicketUsingCache(KDCClient(aes128_config), cache_name, service);
    EXPECT_EQ(aes128_ticket.session_key.type, AES128);
    realm.requests.clear();

    const auto aes256_config = Config::parse(makeConfig({{"TEST.LOCAL", {server->getPort()}}}, " default_tgs_enctypes = aes256-cts-hmac-sha1-96\n"));
    const Credential ticket = getServiceTicketUsingCache(KDCClient(aes256_config), cache_name, service);
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_EQ(ticket.session_key.type, AES256);
    EXPECT_EQ(getServiceTicketUsingCache(KDCClient(aes256_config), cache_name, service).session_key.value, ticket.session_key.value);
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_FALSE(isCredentialUsable(aes128_ticket, currentTime().seconds, 300, getUsableSessionKeyTypes(*aes256_config)));
    EXPECT_EQ(getUsableSessionKeyTypes(*Config::parse(makeConfig({{"TEST.LOCAL", {server->getPort()}}},
        " default_tgs_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96\n permitted_enctypes = aes128-cts-hmac-sha1-96\n"))),
        VectorWithMemoryTracking<Int32>{AES128});

    /// The ticket granting ticket too: with only a type that it does not have, there is no usable one.
    ASSERT_EQ(loadCredentialCache(cache_name)->findTicketGrantingTicket()->session_key.type, AES256);
    const auto other_config = Config::parse(makeConfig({{"TEST.LOCAL", {server->getPort()}}}, " default_tgs_enctypes = aes128-cts-hmac-sha1-96\n"));
    PrincipalName other_service = PrincipalName::parse("svc/other@TEST.LOCAL");
    other_service.type = NameType::SRV_HST;
    realm.addServiceKey(other_service, generateRandomKey(AES256));
    realm.requests.clear();
    String message = expectKerberosError([&] { getServiceTicketUsingCache(KDCClient(other_config), cache_name, other_service); });
    EXPECT_NE(message.find("cannot be used"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());
}

TEST_F(KerberosKDCCacheTest, KerberosInitDoesNotReplaceTheCacheOfAnotherPrincipal)
{
    /// Connections that use the cache without a principal of their own would authenticate as bob after a replacement.
    const PrincipalName bob = PrincipalName::parse("bob@TEST.LOCAL");
    const EncryptionKey bob_key = generateRandomKey(AES256);
    realm.addClientKey(bob, bob_key);
    const auto config_path = directory / "krb5.conf";
    const auto keytab_path = directory / "bob.keytab";
    std::ofstream(config_path) << makeConfig({{"TEST.LOCAL", {server->getPort()}}});
    std::ofstream(keytab_path, std::ios::binary) << makeKeytab({{bob, {bob_key, 1}}});
    ScopedEnvironmentVariable environment("KRB5_CONFIG", config_path.string());

    String message = expectKerberosError([&] { kerberosInit(keytab_path.string(), "bob@TEST.LOCAL", cache_name); });
    EXPECT_NE(message.find("is initialized for alice@TEST.LOCAL"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());
    EXPECT_EQ(loadCredentialCache(cache_name)->default_principal, alice);
    EXPECT_EQ(getServiceTicketUsingCache(makeClient(), cache_name, service).client, alice);

    /// The own cache of the caller is initialized for the principal, as `kinit` does.
    kerberosInit(keytab_path.string(), "bob@TEST.LOCAL", cache_name, false, KerberosInitCacheOfOtherPrincipal::Reinitialize);
    EXPECT_EQ(loadCredentialCache(cache_name)->default_principal, bob);

    /// A login into a cache of its own (Kafka) leaves the others alone.
    const String login_cache = getKeytabLoginCacheName("bob@TEST.LOCAL");
    kerberosInit(keytab_path.string(), "bob@TEST.LOCAL", login_cache);
    EXPECT_EQ(loadCredentialCache(login_cache)->default_principal, bob);
    EXPECT_NE(getKeytabLoginCacheName("alice@TEST.LOCAL"), login_cache);
    /// The name of a principal is not expanded as a cache name. It is the full name, with the default realm.
    EXPECT_EQ(getKeytabLoginCacheName("a%{uid}"), "MEMORY:clickhouse-keytab-login:61257b7569647d40544553542e4c4f43414c");
    EXPECT_NE(getKeytabLoginCacheName("a%{uid}"), getKeytabLoginCacheName("a%{euid}"));
    EXPECT_EQ(getKeytabLoginCacheName("bob"), login_cache);
    /// An empty realm is not the default realm, as in MIT.
    expectKerberosError([&] { getKeytabLoginCacheName("bob@"); });
    expectKerberosError([&] { kerberosInit(keytab_path.string(), "bob@", login_cache); });
}

TEST_F(KerberosKDCCacheTest, NoAddressesFalseIsRefusedAlsoWithACachedTicket)
{
    getServiceTicketUsingCache(makeClient(), cache_name, service);
    realm.requests.clear();
    const auto no_addresses = Config::parse(makeConfig({{"TEST.LOCAL", {server->getPort()}}}, " noaddresses = false\n"));
    String message = expectKerberosError([&] { getServiceTicketUsingCache(KDCClient(no_addresses), cache_name, service); });
    EXPECT_NE(message.find("`noaddresses = false`"), String::npos) << message;
    EXPECT_TRUE(realm.requests.empty());
}

TEST_F(KerberosKDCCacheTest, ExpiredEntriesOfOtherClientsAreKept)
{
    /// An expired ticket of another client in the cache is not ours to remove when our tickets are stored.
    Credential foreign = loadCredentialCache(cache_name)->credentials.front();
    foreign.client = PrincipalName::parse("bob@TEST.LOCAL");
    foreign.end_time = currentTime().seconds - 10;
    updateCredentialCache(cache_name, [&](std::optional<CredentialCacheContents> & current)
    {
        current->credentials.push_back(foreign);
        return true;
    });
    getServiceTicketUsingCache(makeClient(), cache_name, service);
    auto contents = loadCredentialCache(cache_name);
    ASSERT_TRUE(contents);
    EXPECT_TRUE(std::any_of(contents->credentials.begin(), contents->credentials.end(),
        [&](const Credential & credential) { return credential.client == foreign.client && credential.ticket == foreign.ticket; }));
}

/// Two logins of one principal at the same time: the later one to finish gets a ticket granting ticket issued in the
/// same second as the one the other login stored. It keeps the stored one, so the service tickets obtained with it
/// meanwhile stay too, and the next connection does not need the KDC.
TEST_F(KerberosKDCCacheTest, ConcurrentLoginKeepsTheTicketGrantingTicketIssuedInTheSameSecond)
{
    getServiceTicketUsingCache(makeClient(), cache_name, service);
    const auto before = loadCredentialCache(cache_name);
    ASSERT_TRUE(before);
    ASSERT_EQ(before->credentials.size(), 2);
    const Credential * stored = before->findTicketGrantingTicket();
    ASSERT_TRUE(stored);
    const Int64 stored_issued = stored->start_time;

    const auto config_path = directory / "krb5.conf";
    const auto keytab_path = directory / "keytab";
    {
        std::ofstream config_file(config_path);
        config_file << makeConfig({{"TEST.LOCAL", {server->getPort()}}});
        std::ofstream keytab_file(keytab_path, std::ios::binary);
        keytab_file << makeKeytab({{alice, {alice_aes256, 1}}, {alice, {alice_aes128, 1}}});
    }
    ScopedEnvironmentVariable environment("KRB5_CONFIG", config_path.string());

    /// The login that started before the other one stored its ticket granting ticket, so it asks the KDC anyway.
    realm.tamper = [&](ReplyParts & parts) { parts.part.start_time = stored_issued; };
    kerberosInit(keytab_path.string(), "alice@TEST.LOCAL", cache_name, /* force= */ true);
    realm.tamper = {};

    const auto after = loadCredentialCache(cache_name);
    ASSERT_TRUE(after);
    ASSERT_EQ(after->credentials.size(), 2);
    EXPECT_EQ(after->findTicketGrantingTicket()->ticket, stored->ticket);
    const size_t requests = realm.requests.size();
    getServiceTicketUsingCache(makeClient(), cache_name, service);
    EXPECT_EQ(realm.requests.size(), requests);
}

/// A cached ticket of a type that `permitted_enctypes` no longer allows is never selected, so it must not stop the store
/// of its usable replacement either, although it was issued later: else every connection would ask the KDC.
TEST_F(KerberosKDCCacheTest, TicketOfATypeThatIsNotPermittedDoesNotStopTheStoreOfItsReplacement)
{
    realm.addServiceKey(service, generateRandomKey(AES256_SHA2));
    const auto sha2_config = Config::parse(makeConfig({{"TEST.LOCAL", {server->getPort()}}}, " default_tgs_enctypes = aes256-cts-hmac-sha1-96\n"));
    Credential cached = getServiceTicketUsingCache(KDCClient(sha2_config), cache_name, service);
    ASSERT_EQ(decodeTicket(cached.ticket).encrypted_part.encryption_type, AES256_SHA2);
    /// Issued after the replacement will be, still within the clock skew.
    cached.start_time = currentTime().seconds + 60;
    updateCredentialCache(cache_name, [&](std::optional<CredentialCacheContents> & current)
    {
        current->credentials.push_back(cached);
        return true;
    });

    realm.addServiceKey(service, generateRandomKey(AES256));
    const auto sha1_config = Config::parse(makeConfig({{"TEST.LOCAL", {server->getPort()}}},
        " default_tgs_enctypes = aes256-cts-hmac-sha1-96\n permitted_enctypes = aes256-cts-hmac-sha1-96 aes128-cts-hmac-sha1-96\n"));
    realm.requests.clear();
    const Credential replacement = getServiceTicketUsingCache(KDCClient(sha1_config), cache_name, service);
    EXPECT_EQ(decodeTicket(replacement.ticket).encrypted_part.encryption_type, AES256);
    EXPECT_EQ(realm.requests.size(), 1);
    EXPECT_EQ(getServiceTicketUsingCache(KDCClient(sha1_config), cache_name, service).session_key.value, replacement.session_key.value);
    EXPECT_EQ(realm.requests.size(), 1);
}
