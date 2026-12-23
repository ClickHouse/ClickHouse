#include "config.h"

#if USE_SSL

#include <Storages/Kafka/Clients/Error.h>
#include <Storages/Kafka/Clients/SASLAuthentication.h>

#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/GSSContext.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Messages.h>
#include <Common/Kerberos/tests/KerberosTemporaryReplayCache.h>
#include <base/clickhouseGetEnv.h>
#include <base/unaligned.h>

#include <gtest/gtest.h>
#include <Common/tests/gtest_unset_environment_variable.h>

#include <memory>
#include <optional>

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

using namespace DB::Kerberos;
using DB::Kafka::Bytes;
using DB::Kafka::ErrorKind;
using DB::Kafka::SASLConfig;
using DB::Kafka::SASLGSSAPIConfig;
using DB::Kafka::SASLMechanism;

namespace
{

/// The replay caches of the test acceptors, in a temporary directory removed at exit.
TemporaryReplayCache & temporaryReplayCaches()
{
    static TemporaryReplayCache caches;
    return caches;
}

constexpr Int64 NOW = 1800000000;
constexpr Int32 TYPE = static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96);
constexpr UInt32 KVNO = 2;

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
std::shared_ptr<const Keytab> makeKeytab(const PrincipalName & principal, const EncryptionKey & key)
{
    String entry;
    put16(entry, static_cast<UInt16>(principal.components.size()));
    putCounted(entry, principal.realm);
    for (const auto & component : principal.components)
        putCounted(entry, component);
    put32(entry, static_cast<UInt32>(principal.type));
    put32(entry, 1700000000);
    entry.push_back(static_cast<char>(KVNO));
    put16(entry, static_cast<UInt16>(key.type));
    putCounted(entry, key.value);
    put32(entry, KVNO);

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

/// The KDC side of `decodeEncTicketPart`, with the fields a ticket needs.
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

/// The broker `kafka/broker.test@TEST.REALM` with its key, and a KDC that issues tickets for it to `alice@TEST.REALM`.
struct TestBroker
{
    PrincipalName client = PrincipalName::parse("alice@TEST.REALM");
    PrincipalName server = PrincipalName::parse("kafka/broker.test@TEST.REALM");
    EncryptionKey service_key = generateRandomKey(TYPE);

    TestBroker() { server.type = NameType::SRV_HST; }

    Credential issue() const
    {
        EncTicketPart part;
        part.flags = TicketFlag::INITIAL | TicketFlag::PRE_AUTHENT;
        part.key = generateRandomKey(TYPE);
        part.client = client;
        part.auth_time = NOW - 3600;
        part.start_time = NOW - 3600;
        part.end_time = NOW + 3600;

        Ticket ticket;
        ticket.server = server;
        ticket.encrypted_part.encryption_type = TYPE;
        ticket.encrypted_part.key_version = KVNO;
        ticket.encrypted_part.cipher = encrypt(service_key, KeyUsage::TICKET, encodeEncTicketPart(part));

        Credential credential;
        credential.client = part.client;
        credential.server = server;
        credential.session_key = part.key;
        credential.auth_time = part.auth_time;
        credential.start_time = *part.start_time;
        credential.end_time = part.end_time;
        credential.ticket_flags = part.flags;
        credential.ticket = encodeTicket(ticket);
        return credential;
    }

    /// The acceptor of the broker, as the Java `SaslServer` of Kafka has it.
    std::unique_ptr<GSSKerberosAcceptor> makeAcceptor() const
    {
        return std::make_unique<GSSKerberosAcceptor>(
            makeKeytab(server, service_key), server, GSSKerberosAcceptor::DEFAULT_CLOCK_SKEW, temporaryReplayCaches().fresh());
    }
};

/// Sets an environment variable for the time of a test.
class EnvironmentGuard
{
public:
    EnvironmentGuard(const char * name_, const char * value) : name(name_)
    {
        if (const char * old = clickhouseGetEnv(name))
            saved = old;
        ::setenv(name, value, 1); // NOLINT(concurrency-mt-unsafe)
    }

    ~EnvironmentGuard()
    {
        if (saved)
            ::setenv(name, saved->c_str(), 1); // NOLINT(concurrency-mt-unsafe)
        else
            unsetEnvironmentVariable(name);
    }

private:
    const char * name;
    std::optional<String> saved;
};

class KafkaClientSASLGSSAPI : public ::testing::Test
{
protected:
    void SetUp() override
    {
        setTimeSourceForTests([] { return Time{NOW, 0}; });
    }

    void TearDown() override { setTimeSourceForTests({}); }

    std::unique_ptr<SASLMechanism> makeMechanism(const String & host = "broker.test")
    {
        return DB::Kafka::createGSSAPIMechanism(SASLGSSAPIConfig{}, host, [this] { return DB::Kafka::GSSAPITicket{broker.issue(), supportedEncryptionTypes()}; });
    }

    /// Runs the context establishment between the client and the broker.
    static void establish(SASLMechanism & mechanism, GSSKerberosAcceptor & acceptor)
    {
        const Bytes request = mechanism.firstMessage();
        const String reply = acceptor.step(request);
        EXPECT_TRUE(acceptor.isComplete());
        EXPECT_FALSE(reply.empty());
        /// The context is complete after the AP-REP: an empty message asks the broker for its offer.
        const std::optional<Bytes> empty = mechanism.nextMessage(reply);
        EXPECT_TRUE(empty.has_value() && empty->empty());
    }

    TestBroker broker;
};

#define EXPECT_KAFKA_ERROR(statement, expected_kind, text) \
    do \
    { \
        try \
        { \
            statement; \
            ADD_FAILURE() << "no exception"; \
        } \
        catch (const DB::Kafka::Exception & e) \
        { \
            EXPECT_EQ(e.getKind(), expected_kind) << e.message(); \
            EXPECT_NE(e.message().find(text), String::npos) << e.message(); \
        } \
    } while (false)

}

TEST_F(KafkaClientSASLGSSAPI, FullExchange)
{
    for (const bool confidential_offer : {false, true})
    {
        auto acceptor = broker.makeAcceptor();
        auto mechanism = makeMechanism();
        EXPECT_STREQ(mechanism->name(), "GSSAPI");
        establish(*mechanism, *acceptor);
        EXPECT_EQ(acceptor->getClientPrincipal().toString(), "alice@TEST.REALM");
        EXPECT_TRUE(acceptor->getFlags() & GSSFlag::MUTUAL);
        EXPECT_TRUE(acceptor->getFlags() & GSSFlag::SEQUENCE);

        /// Kafka offers every layer, up to 64 KiB messages.
        const String offer = acceptor->wrap(String("\x07\x01\x00\x00", 4), confidential_offer);
        const std::optional<Bytes> choice = mechanism->nextMessage(offer);
        ASSERT_TRUE(choice.has_value());
        const auto unwrapped = acceptor->unwrap(*choice);
        EXPECT_EQ(unwrapped.message, String("\x01\x00\x00\x00", 4));
        EXPECT_FALSE(unwrapped.confidential);

        /// The broker ends the exchange with an empty message.
        EXPECT_EQ(mechanism->nextMessage(""), std::nullopt);
        EXPECT_KAFKA_ERROR(mechanism->nextMessage("x"), ErrorKind::Protocol, "after the security-layer exchange");
    }
}

TEST_F(KafkaClientSASLGSSAPI, SecurityLayerOffer)
{
    const auto offer_answer = [&](const String & offer_text, std::optional<String> raw = {})
    {
        auto acceptor = broker.makeAcceptor();
        auto mechanism = makeMechanism();
        establish(*mechanism, *acceptor);
        return mechanism->nextMessage(raw ? *raw : acceptor->wrap(offer_text, false));
    };

    /// Only integrity or confidentiality offered: the client has no security layer.
    EXPECT_KAFKA_ERROR(offer_answer(String("\x06\x01\x00\x00", 4)), ErrorKind::NotSupported, "requires a SASL security layer");
    EXPECT_KAFKA_ERROR(offer_answer(String("\x01\x01\x00", 3)), ErrorKind::Protocol, "must have 4 bytes, got 3");
    EXPECT_KAFKA_ERROR(offer_answer(String("\x01\x01\x00\x00\x00", 5)), ErrorKind::Protocol, "must have 4 bytes, got 5");
    EXPECT_KAFKA_ERROR(offer_answer("", String()), ErrorKind::Protocol, "got an empty message");
    EXPECT_KAFKA_ERROR(offer_answer("", String("not a wrap token")), ErrorKind::Connection, "GSSAPI security-layer negotiation for kafka@broker.test failed");
}

TEST_F(KafkaClientSASLGSSAPI, OfferOfAnotherContextIsRefused)
{
    auto acceptor = broker.makeAcceptor();
    auto mechanism = makeMechanism();
    establish(*mechanism, *acceptor);

    auto other_acceptor = broker.makeAcceptor();
    auto other_mechanism = makeMechanism();
    establish(*other_mechanism, *other_acceptor);

    EXPECT_KAFKA_ERROR(
        mechanism->nextMessage(other_acceptor->wrap(String("\x01\x00\x00\x00", 4), false)),
        ErrorKind::Connection,
        "security-layer negotiation");
}

TEST_F(KafkaClientSASLGSSAPI, HandshakeErrors)
{
    /// The errors of the ticket acquisition name the broker and keep the Kerberos text.
    auto expired = DB::Kafka::createGSSAPIMechanism(
        SASLGSSAPIConfig{}, "broker.test", []() -> DB::Kafka::GSSAPITicket { throw DB::Exception(DB::ErrorCodes::KERBEROS_ERROR, "Ticket expired (test)"); });
    EXPECT_KAFKA_ERROR(expired->firstMessage(), ErrorKind::Connection, "GSSAPI handshake for kafka@broker.test failed: Ticket expired (test)");

    EXPECT_KAFKA_ERROR(makeMechanism("")->firstMessage(), ErrorKind::Config, "requires the broker host name");
    EXPECT_KAFKA_ERROR(makeMechanism()->nextMessage("x"), ErrorKind::Protocol, "has not started");

    /// An AP-REP of another session does not complete the context.
    auto acceptor = broker.makeAcceptor();
    auto mechanism = makeMechanism();
    auto other = makeMechanism();
    mechanism->firstMessage();
    const String reply = acceptor->step(other->firstMessage());
    EXPECT_KAFKA_ERROR(mechanism->nextMessage(reply), ErrorKind::Connection, "GSSAPI handshake for kafka@broker.test failed");
}

/// The default way of getting the ticket: from the default credential cache, with the service principal of the host.
TEST_F(KafkaClientSASLGSSAPI, TicketFromCredentialCache)
{
    EnvironmentGuard config_guard("KRB5_CONFIG", "/dev/null");
    EnvironmentGuard cache_guard("KRB5CCNAME", "MEMORY:gtest_kafka_client_sasl_gssapi");

    /// No `[domain_realm]` in the configuration: the service principal has no realm, and a ticket of any realm matches.
    CredentialCacheContents contents;
    contents.default_principal = broker.client;
    contents.credentials.push_back(broker.issue());
    storeCredentialCache("MEMORY:gtest_kafka_client_sasl_gssapi", contents);

    for (const String principal : {"", "alice@TEST.REALM"})
    {
        auto acceptor = broker.makeAcceptor();
        /// The host is lowercased, as MIT does.
        auto mechanism = DB::Kafka::createSASLMechanism(SASLConfig{SASLGSSAPIConfig{.service_name = "kafka", .principal = principal}}, "Broker.TEST");
        establish(*mechanism, *acceptor);
        EXPECT_EQ(acceptor->getClientPrincipal().toString(), "alice@TEST.REALM");
    }

    auto other_principal = DB::Kafka::createSASLMechanism(
        SASLConfig{SASLGSSAPIConfig{.service_name = "kafka", .principal = "bob@TEST.REALM"}}, "broker.test");
    EXPECT_KAFKA_ERROR(other_principal->firstMessage(), ErrorKind::Connection, "does not match desired name");

    /// No ticket for another service and no ticket granting ticket in the cache: the KDC is never asked.
    auto other_service = DB::Kafka::createSASLMechanism(SASLConfig{SASLGSSAPIConfig{.service_name = "other", .principal = {}}}, "broker.test");
    EXPECT_KAFKA_ERROR(other_service->firstMessage(), ErrorKind::Connection, "GSSAPI handshake for other@broker.test failed: Matching credential not found");

    contents.credentials.clear();
    storeCredentialCache("MEMORY:gtest_kafka_client_sasl_gssapi", contents);
}

#endif
