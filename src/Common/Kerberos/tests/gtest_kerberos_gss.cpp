#include <Common/Exception.h>
#include <Common/Base64.h>
#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/GSSContext.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/GSSMessageProtection.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/GSSToken.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Messages.h>
#include <Common/ShellCommand.h>
#include <IO/ReadHelpers.h>
#include <base/clickhouseGetEnv.h>
#include <base/unaligned.h>

#include <gtest/gtest.h>

#include <boost/algorithm/hex.hpp>

#include <algorithm>
#include <optional>
#include <vector>

using namespace DB;
using namespace DB::Kerberos;

namespace
{

constexpr Int64 NOW = 1800000000;
constexpr Int32 NOW_MICROSECONDS = 123456;

const std::vector<Int32> ALL_TYPES = {
    static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96),
    static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96),
    static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA256_128),
    static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA384_192),
};

String unhex(std::string_view hex)
{
    return boost::algorithm::unhex(String(hex));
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

/// A keytab file of format `0x0502` with one entry per key.
String makeKeytabBytes(const std::vector<std::pair<PrincipalName, EncryptionKey>> & keys, UInt32 kvno)
{
    String out("\x05\x02", 2);
    for (const auto & [principal, key] : keys)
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
        put32(out, static_cast<UInt32>(entry.size()));
        out += entry;
    }
    return out;
}

std::shared_ptr<const Keytab> makeKeytab(const PrincipalName & principal, const EncryptionKey & key, UInt32 kvno = 1)
{
    return std::make_shared<const Keytab>(Keytab::parse(makeKeytabBytes({{principal, key}}, kvno)));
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

/// Test only encoder of `EncTicketPart`, the KDC side of what `decodeEncTicketPart` reads.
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

/// A KDC in a test: a service key and a ticket for a client.
struct TestKDC
{
    Int32 ticket_type;
    Int32 session_type;
    PrincipalName client = PrincipalName::parse("alice@TEST.REALM");
    PrincipalName server = PrincipalName::parse("HTTP/host.test@TEST.REALM");
    EncryptionKey service_key;
    /// Not 1: a flipped low bit would give 0, which matches any key version.
    UInt32 kvno = 2;

    explicit TestKDC(Int32 ticket_type_, std::optional<Int32> session_type_ = {})
        : ticket_type(ticket_type_), session_type(session_type_.value_or(ticket_type_)), service_key(generateRandomKey(ticket_type_))
    {
        server.type = NameType::SRV_HST;
    }

    std::shared_ptr<const Keytab> keytab() const { return makeKeytab(server, service_key, kvno); }

    /// A ticket with the given times and flags, and the credential an initiator gets with it.
    Credential issue(Int64 start = NOW - 3600, Int64 end = NOW + 3600, UInt32 flags = TicketFlag::INITIAL | TicketFlag::PRE_AUTHENT) const
    {
        EncTicketPart part;
        part.flags = flags;
        part.key = generateRandomKey(session_type);
        part.client = client;
        part.auth_time = start;
        part.start_time = start;
        part.end_time = end;

        Ticket ticket;
        ticket.server = server;
        ticket.encrypted_part.encryption_type = ticket_type;
        ticket.encrypted_part.key_version = kvno;
        ticket.encrypted_part.cipher = encrypt(service_key, KeyUsage::TICKET, encodeEncTicketPart(part));

        Credential credential;
        credential.client = client;
        credential.server = server;
        credential.session_key = part.key;
        credential.auth_time = start;
        credential.start_time = start;
        credential.end_time = end;
        credential.ticket_flags = flags;
        credential.ticket = encodeTicket(ticket);
        return credential;
    }
};

class KerberosGSS : public ::testing::Test
{
protected:
    void SetUp() override { setTime(NOW, NOW_MICROSECONDS); }
    void TearDown() override { setTimeSourceForTests({}); }

    static void setTime(Int64 seconds, Int32 microseconds = 0)
    {
        setTimeSourceForTests([seconds, microseconds] { return Kerberos::Time{seconds, microseconds}; });
    }

    std::unique_ptr<GSSKerberosAcceptor> makeAcceptor(const TestKDC & kdc, std::optional<PrincipalName> principal = {})
    {
        return std::make_unique<GSSKerberosAcceptor>(kdc.keytab(), std::move(principal), GSSKerberosAcceptor::DEFAULT_CLOCK_SKEW, replay_cache);
    }

    std::shared_ptr<GSSReplayCache> replay_cache = std::make_shared<GSSReplayCache>();
};

#define EXPECT_KERBEROS_ERROR(statement, text) \
    do \
    { \
        try \
        { \
            statement; \
            ADD_FAILURE() << "no exception"; \
        } \
        catch (const DB::Exception & e) \
        { \
            EXPECT_NE(e.message().find(text), String::npos) << e.message(); \
        } \
    } while (false)

struct Pair
{
    std::unique_ptr<GSSKerberosInitiator> initiator;
    std::unique_ptr<GSSKerberosAcceptor> acceptor;
};

/// Runs the context establishment between our initiator and our acceptor.
void establish(GSSKerberosInitiator & initiator, GSSKerberosAcceptor & acceptor)
{
    const bool mutual = initiator.getFlags() & GSSFlag::MUTUAL;
    String request = initiator.step("");
    EXPECT_EQ(initiator.isComplete(), !mutual);
    String reply = acceptor.step(request);
    ASSERT_TRUE(acceptor.isComplete());
    EXPECT_EQ(reply.empty(), !mutual);
    if (mutual)
    {
        EXPECT_EQ(initiator.step(reply), "");
    }
    ASSERT_TRUE(initiator.isComplete());
}

void checkMessages(GSSKerberosContext & sender, GSSKerberosContext & receiver)
{
    for (const String & message : {String(), String("x"), String("hello world"), String(1000, 'q')})
    {
        for (bool confidential : {false, true})
        {
            String token = sender.wrap(message, confidential);
            if (confidential && message.size() > 8)
            {
                EXPECT_EQ(token.find(message), String::npos);
            }
            auto unwrapped = receiver.unwrap(token);
            EXPECT_EQ(unwrapped.message, message);
            EXPECT_EQ(unwrapped.confidential, confidential);
        }
        String mic = sender.getMIC(message);
        /// A failed check does not advance the sequence state.
        EXPECT_ANY_THROW(receiver.verifyMIC(message + "!", mic));
        receiver.verifyMIC(message, mic);
    }
}

}

TEST_F(KerberosGSS, Loopback)
{
    for (Int32 type : ALL_TYPES)
    {
        for (bool mutual : {false, true})
        {
            SCOPED_TRACE(fmt::format("{} mutual {}", encryptionTypeName(type), mutual));
            TestKDC kdc(type);
            const UInt32 requested = (mutual ? GSSFlag::MUTUAL : 0) | GSSFlag::REPLAY | GSSFlag::SEQUENCE;
            GSSKerberosInitiator initiator(kdc.issue(), requested);
            auto acceptor = makeAcceptor(kdc);
            establish(initiator, *acceptor);

            EXPECT_EQ(acceptor->getClientPrincipal().toString(), "alice@TEST.REALM");
            EXPECT_EQ(acceptor->getServerPrincipal().toString(), "HTTP/host.test@TEST.REALM");
            EXPECT_EQ(acceptor->getMechanism(), ASN1::ObjectIdentifier::KERBEROS_5);
            EXPECT_EQ(acceptor->getTicketEndTime(), NOW + 3600);
            const UInt32 expected_flags = requested | GSSFlag::INTEGRITY | GSSFlag::CONFIDENTIALITY | GSSFlag::TRANSFER
                | GSSFlag::PROTECTION_READY;
            EXPECT_EQ(acceptor->getFlags(), expected_flags) << gssFlagsToString(acceptor->getFlags());
            EXPECT_EQ(initiator.getFlags(), expected_flags) << gssFlagsToString(initiator.getFlags());

            checkMessages(initiator, *acceptor);
            checkMessages(*acceptor, initiator);
            checkMessages(initiator, *acceptor);
        }
    }
}

TEST_F(KerberosGSS, SessionKeyTypeDiffersFromTicketType)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA384_192), static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96));
    GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL);
    auto acceptor = makeAcceptor(kdc);
    establish(initiator, *acceptor);
    checkMessages(initiator, *acceptor);
    checkMessages(*acceptor, initiator);
}

TEST_F(KerberosGSS, InterfaceAndFlags)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96));
    GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL);
    auto acceptor = makeAcceptor(kdc);
    IGSSContext & interface = *acceptor;
    EXPECT_FALSE(interface.isComplete());
    EXPECT_ANY_THROW(interface.getClientPrincipal());
    EXPECT_ANY_THROW(interface.getMIC("x"));
    String reply = interface.step(initiator.step(""));
    EXPECT_TRUE(interface.isComplete());
    EXPECT_EQ(interface.getClientPrincipal().toString(), "alice@TEST.REALM");
    EXPECT_KERBEROS_ERROR(interface.step(""), "already established");
    initiator.step(reply);
    EXPECT_KERBEROS_ERROR(initiator.step(reply), "already established");
    interface.verifyMIC("abc", initiator.getMIC("abc"));
    initiator.verifyMIC("abc", interface.getMIC("abc"));

    /// The flags without replay and sequence: tokens may come in any order, any number of times.
    String first = initiator.wrap("1", false);
    String second = initiator.wrap("2", false);
    EXPECT_EQ(acceptor->unwrap(second).message, "2");
    EXPECT_EQ(acceptor->unwrap(first).message, "1");
    EXPECT_EQ(acceptor->unwrap(first).message, "1");

    EXPECT_EQ(gssFlagsToString(GSSFlag::MUTUAL | GSSFlag::SEQUENCE), "mutual, sequence");
    EXPECT_EQ(gssFlagsToString(0), "none");
    EXPECT_THROW(GSSKerberosInitiator(kdc.issue(), GSSFlag::DELEGATION), DB::Exception);
    EXPECT_THROW(GSSKerberosInitiator(kdc.issue(), GSSFlag::ANONYMOUS), DB::Exception);
}

TEST_F(KerberosGSS, SequenceAndReplayOfMessages)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA256_128));
    {
        /// Sequence: only the next token is accepted.
        GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL | GSSFlag::SEQUENCE);
        auto acceptor = makeAcceptor(kdc);
        establish(initiator, *acceptor);
        String first = initiator.wrap("1", true);
        String second = initiator.wrap("2", true);
        String third = initiator.getMIC("3");
        EXPECT_KERBEROS_ERROR(acceptor->unwrap(second), "a token is missing");
        EXPECT_EQ(acceptor->unwrap(first).message, "1");
        EXPECT_KERBEROS_ERROR(acceptor->unwrap(first), "out of order or a replay");
        EXPECT_EQ(acceptor->unwrap(second).message, "2");
        acceptor->verifyMIC("3", third);
        EXPECT_KERBEROS_ERROR(acceptor->verifyMIC("3", third), "out of order or a replay");
    }
    {
        /// Replay only: late and skipped tokens are fine, duplicates are not.
        GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL | GSSFlag::REPLAY);
        auto acceptor = makeAcceptor(kdc);
        establish(initiator, *acceptor);
        std::vector<String> tokens;
        for (size_t i = 0; i < 70; ++i)
            tokens.push_back(initiator.wrap(std::to_string(i), false));
        EXPECT_EQ(acceptor->unwrap(tokens[5]).message, "5");
        EXPECT_EQ(acceptor->unwrap(tokens[2]).message, "2");
        EXPECT_KERBEROS_ERROR(acceptor->unwrap(tokens[2]), "is a replay");
        EXPECT_KERBEROS_ERROR(acceptor->unwrap(tokens[5]), "is a replay");
        EXPECT_EQ(acceptor->unwrap(tokens[69]).message, "69");
        EXPECT_KERBEROS_ERROR(acceptor->unwrap(tokens[3]), "too old");
        EXPECT_EQ(acceptor->unwrap(tokens[6]).message, "6");
        EXPECT_KERBEROS_ERROR(acceptor->unwrap(tokens[6]), "is a replay");
    }
}

TEST_F(KerberosGSS, SequenceStateWrapsAround)
{
    GSSSequenceState state(0xFFFFFFFFFFFFFFFEULL, false, true);
    state.accept(0xFFFFFFFFFFFFFFFEULL);
    state.accept(0xFFFFFFFFFFFFFFFFULL);
    state.accept(0);
    EXPECT_ANY_THROW(state.accept(2));
    state.accept(1);

    GSSSequenceState replay(10, true, false);
    replay.accept(200);
    replay.accept(137);
    EXPECT_ANY_THROW(replay.accept(136));
    EXPECT_ANY_THROW(replay.accept(137));
    /// 9 is before the initial number 10, not far in the future of 200 (MIT takes it as the future).
    EXPECT_ANY_THROW(replay.accept(9));
    replay.accept(201);

    GSSSequenceState none(10, false, false);
    none.accept(10);
    none.accept(10);
    none.accept(3);
}

TEST_F(KerberosGSS, SequenceStateWindowRelativeToBase)
{
    /// A number just below the initial one does not move the window: before, `next` wrapped to zero and every
    /// number seen before was accepted again.
    {
        GSSSequenceState state(1000, true, false);
        state.accept(1000);
        state.accept(1001);
        state.accept(1002);
        EXPECT_KERBEROS_ERROR(state.accept(999), "before the initial sequence number");
        EXPECT_KERBEROS_ERROR(state.accept(1000), "is a replay");
        EXPECT_KERBEROS_ERROR(state.accept(1001), "is a replay");
        EXPECT_KERBEROS_ERROR(state.accept(1002), "is a replay");
        state.accept(1003);
    }

    /// The same at the start of the session and across the wrap of the 64 bit numbers.
    {
        GSSSequenceState state(0, true, false);
        EXPECT_KERBEROS_ERROR(state.accept(0xFFFFFFFFFFFFFFFFULL), "before the initial sequence number");
        state.accept(0);
        EXPECT_KERBEROS_ERROR(state.accept(0), "is a replay");
    }
    {
        GSSSequenceState state(0xFFFFFFFFFFFFFFFFULL, true, false);
        state.accept(0xFFFFFFFFFFFFFFFFULL);
        state.accept(0);
        state.accept(1);
        EXPECT_KERBEROS_ERROR(state.accept(0xFFFFFFFFFFFFFFFEULL), "before the initial sequence number");
        EXPECT_KERBEROS_ERROR(state.accept(0xFFFFFFFFFFFFFFFFULL), "is a replay");
        EXPECT_KERBEROS_ERROR(state.accept(0), "is a replay");
    }

    /// Far above: up to half the range ahead is the future, with only replay detection.
    {
        GSSSequenceState state(5, true, false);
        state.accept(5);
        const UInt64 far = 5 + (UInt64(1) << 62);
        state.accept(far);
        EXPECT_KERBEROS_ERROR(state.accept(far), "is a replay");
        EXPECT_KERBEROS_ERROR(state.accept(5), "too old");
        state.accept(far - 3);
        EXPECT_KERBEROS_ERROR(state.accept(far - 3), "is a replay");
        /// More than half the range ahead of the expected number counts as before the initial one.
        EXPECT_KERBEROS_ERROR(state.accept(far + 1 + (UInt64(1) << 63)), "before the initial sequence number");
        state.accept(far + 1);
    }

    /// Old numbers outside the window of 64.
    {
        GSSSequenceState state(0, true, false);
        for (UInt64 i = 0; i < 100; ++i)
            state.accept(i);
        EXPECT_KERBEROS_ERROR(state.accept(35), "too old");
        EXPECT_KERBEROS_ERROR(state.accept(36), "is a replay");
        EXPECT_KERBEROS_ERROR(state.accept(99), "is a replay");
    }

    /// With sequence detection a number below the initial one is refused too.
    {
        GSSSequenceState state(1000, false, true);
        state.accept(1000);
        EXPECT_KERBEROS_ERROR(state.accept(999), "before the initial sequence number");
        state.accept(1001);
    }
}

TEST_F(KerberosGSS, AuthenticatorReplayRefused)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96));
    GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL);
    String request = initiator.step("");
    makeAcceptor(kdc)->step(request);
    EXPECT_EQ(replay_cache->size(), 1);
    EXPECT_KERBEROS_ERROR(makeAcceptor(kdc)->step(request), "Request is a replay");

    /// A new authenticator for the same ticket at the same microsecond is not a replay.
    GSSKerberosInitiator another(kdc.issue(), GSSFlag::MUTUAL);
    makeAcceptor(kdc)->step(another.step(""));

    /// Without a shared cache the replay is not seen: the cache is what refuses it.
    GSSKerberosAcceptor fresh(kdc.keytab(), {}, 300, std::make_shared<GSSReplayCache>());
    fresh.step(request);
}

TEST_F(KerberosGSS, ReplayCacheExpiryAndLimit)
{
    GSSReplayCache cache(3);
    cache.record("a", NOW, 300, NOW);
    cache.record("b", NOW, 300, NOW);
    cache.record("c", NOW + 10, 300, NOW);
    EXPECT_KERBEROS_ERROR(cache.record("a", NOW, 300, NOW + 100), "Request is a replay");
    EXPECT_KERBEROS_ERROR(cache.record("d", NOW, 300, NOW + 300), "replay cache is full");
    /// After the skew window of `a` and `b` they are removed.
    cache.record("d", NOW + 301, 300, NOW + 301);
    EXPECT_EQ(cache.size(), 2);
    cache.record("a", NOW + 301, 300, NOW + 301);
    EXPECT_KERBEROS_ERROR(cache.record("c", NOW + 10, 300, NOW + 301), "Request is a replay");
    EXPECT_THROW(GSSReplayCache(0), DB::Exception);
    EXPECT_EQ(GSSReplayCache::getProcessWide(), GSSReplayCache::getProcessWide());
}

TEST_F(KerberosGSS, ClockSkew)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96));
    for (Int64 offset : {-301, 301})
    {
        GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL);
        String request = initiator.step("");
        setTime(NOW + offset);
        EXPECT_KERBEROS_ERROR(makeAcceptor(kdc)->step(request), "Clock skew too great");
        setTime(NOW);
    }
    for (Int64 offset : {-300, 300})
    {
        GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL);
        String request = initiator.step("");
        setTime(NOW + offset);
        makeAcceptor(kdc)->step(request);
        setTime(NOW);
    }
}

TEST_F(KerberosGSS, TicketTimes)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA384_192));
    auto request_with = [&](const Credential & credential)
    {
        /// The initiator refuses expired credentials itself, so present it as valid to the initiator.
        Credential copy = credential;
        copy.end_time = 0;
        return GSSKerberosInitiator(copy, GSSFlag::MUTUAL).step("");
    };
    EXPECT_KERBEROS_ERROR(makeAcceptor(kdc)->step(request_with(kdc.issue(NOW - 7200, NOW - 301))), "Ticket expired");
    EXPECT_KERBEROS_ERROR(makeAcceptor(kdc)->step(request_with(kdc.issue(NOW + 301, NOW + 7200))), "Ticket not yet valid");
    EXPECT_KERBEROS_ERROR(
        makeAcceptor(kdc)->step(request_with(kdc.issue(NOW - 10, NOW + 10, TicketFlag::INVALID))), "the ticket has the `INVALID` flag");
    /// Within the skew both are fine.
    makeAcceptor(kdc)->step(request_with(kdc.issue(NOW - 7200, NOW - 300)));
    makeAcceptor(kdc)->step(request_with(kdc.issue(NOW + 300, NOW + 7200)));

    /// The initiator does not use an expired credential.
    EXPECT_KERBEROS_ERROR(GSSKerberosInitiator(kdc.issue(NOW - 7200, NOW), GSSFlag::MUTUAL).step(""), "Ticket expired");
}

TEST_F(KerberosGSS, WrongKeyAndPrincipals)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96));
    const String request = GSSKerberosInitiator(kdc.issue(), GSSFlag::MUTUAL).step("");

    /// Same principal, another key.
    TestKDC other = kdc;
    other.service_key = generateRandomKey(kdc.ticket_type);
    EXPECT_ANY_THROW(makeAcceptor(other)->step(request));

    /// Another key version.
    other = kdc;
    other.kvno = 3;
    EXPECT_KERBEROS_ERROR(makeAcceptor(other)->step(request), "No key table entry found matching HTTP/host.test@TEST.REALM");

    /// Another principal in the keytab.
    other = kdc;
    other.server = PrincipalName::parse("HTTP/other.test@TEST.REALM");
    EXPECT_KERBEROS_ERROR(makeAcceptor(other)->step(request), "No key table entry found");

    /// Only an aes128 key in the keytab.
    other = kdc;
    other.service_key = generateRandomKey(static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96));
    EXPECT_KERBEROS_ERROR(makeAcceptor(other)->step(request), "keys of the principal: aes128-cts-hmac-sha1-96");

    /// The acceptor principal must match the ticket, with or without realm.
    EXPECT_KERBEROS_ERROR(
        makeAcceptor(kdc, PrincipalName::parse("HTTP/other.test@TEST.REALM"))->step(request), "The ticket isn't for us");
    EXPECT_KERBEROS_ERROR(
        makeAcceptor(kdc, PrincipalName::parse("HTTP/host.test@OTHER.REALM"))->step(request), "The ticket isn't for us");
    GSSKerberosAcceptor named(kdc.keytab(), PrincipalName::parse("HTTP/host.test", ""), 300, std::make_shared<GSSReplayCache>());
    named.step(request);
    GSSKerberosAcceptor full(kdc.keytab(), PrincipalName::parse("HTTP/host.test@TEST.REALM"), 300, std::make_shared<GSSReplayCache>());
    full.step(request);
}

TEST_F(KerberosGSS, ClientMismatch)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96));
    for (const char * name : {"bob@TEST.REALM", "alice@OTHER.REALM", "alice/admin@TEST.REALM"})
    {
        Credential credential = kdc.issue();
        credential.client = PrincipalName::parse(name);
        EXPECT_KERBEROS_ERROR(makeAcceptor(kdc)->step(GSSKerberosInitiator(credential, GSSFlag::MUTUAL).step("")), "Ticket/authenticator don't match");
    }
}

TEST_F(KerberosGSS, UnsupportedEncryptionTypes)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96));
    for (Int32 type : {23, 26, 16, 1})
    {
        Ticket ticket;
        ticket.server = kdc.server;
        ticket.encrypted_part.encryption_type = type;
        ticket.encrypted_part.cipher = String(64, 'x');
        Credential credential = kdc.issue();
        credential.ticket = encodeTicket(ticket);
        EXPECT_KERBEROS_ERROR(GSSKerberosInitiator(credential, 0).step(""), "unsupported encryption type " + encryptionTypeName(type));

        /// The acceptor sees the same ticket in an AP-REQ.
        EncryptedData authenticator{static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96), {}, String(64, 'y')};
        String token = frameKerberosToken(ASN1::ObjectIdentifier::KERBEROS_5, GSSTokenId::AP_REQ, encodeAPRequest(0, credential.ticket, authenticator));
        EXPECT_KERBEROS_ERROR(makeAcceptor(kdc)->step(token), "is encrypted with the unsupported encryption type " + encryptionTypeName(type));

        /// A session key of that type.
        credential = kdc.issue();
        credential.session_key.type = type;
        EXPECT_KERBEROS_ERROR(GSSKerberosInitiator(credential, 0).step(""), "unsupported encryption type " + encryptionTypeName(type));
    }
}

TEST_F(KerberosGSS, ErrorTokenFromAcceptor)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96));
    GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL);
    initiator.step("");

    ASN1::Writer writer;
    writer.writeApplication(MessageType::KRB_ERROR, [&](ASN1::Writer & application)
    {
        application.writeSequence([&](ASN1::Writer & sequence)
        {
            sequence.writeContext(0, [&](ASN1::Writer & field) { field.writeInteger(5); });
            sequence.writeContext(1, [&](ASN1::Writer & field) { field.writeInteger(30); });
            sequence.writeContext(4, [&](ASN1::Writer & field) { field.writeGeneralizedTime(NOW); });
            sequence.writeContext(5, [&](ASN1::Writer & field) { field.writeInteger(0); });
            sequence.writeContext(6, [&](ASN1::Writer & field) { field.writeInteger(ErrorCode::KRB_AP_ERR_SKEW); });
            sequence.writeContext(9, [&](ASN1::Writer & field) { field.writeGeneralString("TEST.REALM"); });
            sequence.writeContext(10, [&](ASN1::Writer & field) { writePrincipalName(field, kdc.server); });
            sequence.writeContext(11, [&](ASN1::Writer & field) { field.writeGeneralString("try again"); });
        });
    });
    String token = frameKerberosToken(ASN1::ObjectIdentifier::KERBEROS_5, GSSTokenId::KRB_ERROR, writer.data());
    EXPECT_KERBEROS_ERROR(initiator.step(token), "refused the authentication: Clock skew too great (error 37): try again");
    EXPECT_KERBEROS_ERROR(initiator.step(token), "failed before");
}

TEST_F(KerberosGSS, MutualAuthenticationChecks)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96));
    Credential credential = kdc.issue();

    /// An AP-REP that does not echo our time.
    {
        GSSKerberosInitiator initiator(credential, GSSFlag::MUTUAL);
        initiator.step("");
        EncAPReplyPart part;
        part.time = NOW;
        part.microseconds = NOW_MICROSECONDS + 1;
        part.sequence_number = 5;
        EncryptedData data{credential.session_key.type, {}, encrypt(credential.session_key, KeyUsage::AP_REP_ENCRYPTED_PART, encodeEncAPReplyPart(part))};
        EXPECT_KERBEROS_ERROR(
            initiator.step(frameKerberosToken(ASN1::ObjectIdentifier::KERBEROS_5, GSSTokenId::AP_REP, encodeAPReply(data))),
            "Mutual authentication failed");
    }
    /// An AP-REP without a sequence number, and one with an unsupported subkey.
    for (bool bad_subkey : {false, true})
    {
        /// Resets the uniqueness of the authenticator time, so that the authenticator has exactly the time of the clock.
        setTime(NOW, NOW_MICROSECONDS);
        GSSKerberosInitiator initiator(credential, GSSFlag::MUTUAL);
        initiator.step("");
        EncAPReplyPart part;
        part.time = NOW;
        part.microseconds = NOW_MICROSECONDS;
        if (bad_subkey)
        {
            part.sequence_number = 5;
            part.subkey = EncryptionKey{23, String(16, 'k')};
        }
        EncryptedData data{credential.session_key.type, {}, encrypt(credential.session_key, KeyUsage::AP_REP_ENCRYPTED_PART, encodeEncAPReplyPart(part))};
        EXPECT_KERBEROS_ERROR(
            initiator.step(frameKerberosToken(ASN1::ObjectIdentifier::KERBEROS_5, GSSTokenId::AP_REP, encodeAPReply(data))),
            bad_subkey ? "acceptor subkey has the unsupported encryption type arcfour-hmac" : "no sequence number");
    }
    /// The AP-REP of an acceptor that was given another authenticator.
    {
        setTime(NOW, NOW_MICROSECONDS);
        GSSKerberosInitiator first(credential, GSSFlag::MUTUAL);
        first.step("");
        setTime(NOW, NOW_MICROSECONDS + 1);
        GSSKerberosInitiator second(credential, GSSFlag::MUTUAL);
        String reply = makeAcceptor(kdc)->step(second.step(""));
        EXPECT_KERBEROS_ERROR(first.step(reply), "Mutual authentication failed");
    }
}

TEST_F(KerberosGSS, AcceptorTokenChecks)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96));
    const String request = GSSKerberosInitiator(kdc.issue(), GSSFlag::MUTUAL).step("");
    const KerberosToken parsed = parseKerberosToken(request);
    EXPECT_EQ(parsed.token_id, GSSTokenId::AP_REQ);

    /// The Microsoft OID is accepted, and the reply uses it too.
    {
        auto acceptor = makeAcceptor(kdc);
        String reply = acceptor->step(frameKerberosToken(ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT, GSSTokenId::AP_REQ, parsed.message));
        EXPECT_EQ(acceptor->getMechanism(), ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT);
        EXPECT_EQ(parseKerberosToken(reply).mechanism, ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT);
    }
    /// Other mechanisms, token identifiers and an unframed AP-REQ are refused.
    EXPECT_KERBEROS_ERROR(makeAcceptor(kdc)->step(frameKerberosToken(ASN1::ObjectIdentifier::SPNEGO, GSSTokenId::AP_REQ, parsed.message)), "1.3.6.1.5.5.2");
    EXPECT_KERBEROS_ERROR(makeAcceptor(kdc)->step(frameKerberosToken(ASN1::ObjectIdentifier::KERBEROS_5, GSSTokenId::AP_REP, parsed.message)), "Expected an AP-REQ");
    EXPECT_ANY_THROW(makeAcceptor(kdc)->step(parsed.message));
    EXPECT_ANY_THROW(makeAcceptor(kdc)->step(""));
    EXPECT_ANY_THROW(makeAcceptor(kdc)->step(request + "x"));

    /// A failed acceptor stays failed.
    auto acceptor = makeAcceptor(kdc);
    EXPECT_ANY_THROW(acceptor->step("garbage"));
    EXPECT_KERBEROS_ERROR(acceptor->step(request), "failed before");
}

TEST_F(KerberosGSS, AuthenticatorChecksum)
{
    EXPECT_EQ(makeAuthenticatorChecksum(GSSFlag::MUTUAL | GSSFlag::SEQUENCE), unhex("10000000" "00000000000000000000000000000000" "0a000000"));
    EXPECT_ANY_THROW(makeAuthenticatorChecksum(GSSFlag::DELEGATION));
    const String base = unhex("10000000" "00000000000000000000000000000000");
    EXPECT_EQ(parseAuthenticatorChecksum(base + unhex("3e000000")), 0x3e);
    /// Channel bindings of the initiator are not checked, as MIT does without acceptor bindings.
    EXPECT_EQ(parseAuthenticatorChecksum(unhex("10000000" "0102030405060708090a0b0c0d0e0f10" "02000000")), 2);
    /// A delegated credential is skipped, and so are extensions.
    EXPECT_EQ(parseAuthenticatorChecksum(base + unhex("03000000" "0100" "0300" "aabbcc")), 3);
    EXPECT_EQ(parseAuthenticatorChecksum(base + unhex("03000000" "0100" "0000" "00000002" "00000001" "ff")), 3);
    EXPECT_EQ(parseAuthenticatorChecksum(base + unhex("02000000" "00000002" "00000000")), 2);
    EXPECT_ANY_THROW(parseAuthenticatorChecksum(base + unhex("03000000" "0200" "0000")));
    EXPECT_ANY_THROW(parseAuthenticatorChecksum(base + unhex("03000000" "0100" "0400" "aabbcc")));
    EXPECT_ANY_THROW(parseAuthenticatorChecksum(base + unhex("02000000" "00000002" "00000001")));
    EXPECT_ANY_THROW(parseAuthenticatorChecksum(base + unhex("02000000" "000000")));
    EXPECT_ANY_THROW(parseAuthenticatorChecksum(base));
    EXPECT_ANY_THROW(parseAuthenticatorChecksum(unhex("08000000" "0000000000000000" "02000000" "0000000000000000")));
}

TEST_F(KerberosGSS, Framing)
{
    EXPECT_EQ(
        frameKerberosToken(ASN1::ObjectIdentifier::KERBEROS_5, GSSTokenId::AP_REP, "abc"),
        unhex("6010" "06092a864886f712010202" "0200") + "abc");
    String long_message(300, 'm');
    String token = frameKerberosToken(ASN1::ObjectIdentifier::KERBEROS_5, GSSTokenId::AP_REQ, long_message);
    EXPECT_EQ(token.substr(0, 4), unhex("60820139"));
    KerberosToken parsed = parseKerberosToken(token);
    EXPECT_EQ(parsed.message, long_message);
    EXPECT_EQ(parsed.token_id, GSSTokenId::AP_REQ);
    for (size_t size = 0; size < token.size(); ++size)
        EXPECT_ANY_THROW(parseKerberosToken(token.substr(0, size))) << size;
    /// Non-minimal DER length.
    EXPECT_ANY_THROW(parseKerberosToken(unhex("608110" "06092a864886f712010202" "0200") + "abc"));
    /// No token identifier.
    EXPECT_ANY_THROW(parseKerberosToken(unhex("600c" "06092a864886f712010202" "02")));
    EXPECT_ANY_THROW(parseKerberosToken(unhex("6110" "06092a864886f712010202" "0200") + "abc"));
}

TEST_F(KerberosGSS, TamperedContextTokens)
{
    for (Int32 type : ALL_TYPES)
    {
        SCOPED_TRACE(encryptionTypeName(type));
        TestKDC kdc(type);
        const Credential credential = kdc.issue();

        /// Every change of the AP-REQ is refused, except in the AP options and the name type of the service in the ticket,
        /// which Kerberos does not protect and which do not change the result.
        const String request = GSSKerberosInitiator(credential, GSSFlag::MUTUAL).step("");
        const size_t options_position = request.find(unhex("a20703050020000000"));
        ASSERT_NE(options_position, String::npos);
        const size_t name_type_position = request.find(unhex("a003020103"));
        ASSERT_NE(name_type_position, String::npos);
        for (size_t i = 0; i < request.size(); ++i)
        {
            if ((i >= options_position + 4 && i < options_position + 9) || i == name_type_position + 4)
                continue;
            for (int mask : {0x01, 0x80})
            {
                String tampered = request;
                tampered[i] = static_cast<char>(tampered[i] ^ mask);
                EXPECT_ANY_THROW(makeAcceptor(kdc)->step(tampered)) << i;
            }
        }
        for (size_t size = 0; size < request.size(); ++size)
            EXPECT_ANY_THROW(makeAcceptor(kdc)->step(request.substr(0, size))) << size;

        /// Every change of the AP-REP is refused.
        size_t reply_size = 0;
        for (size_t i = 0;; ++i)
        {
            GSSKerberosInitiator initiator(credential, GSSFlag::MUTUAL);
            String reply = makeAcceptor(kdc)->step(initiator.step(""));
            reply_size = reply.size();
            if (i >= reply_size)
                break;
            reply[i] = static_cast<char>(reply[i] ^ 0x01);
            EXPECT_ANY_THROW(initiator.step(reply)) << i;
        }
        for (size_t size = 0; size < reply_size; ++size)
        {
            GSSKerberosInitiator initiator(credential, GSSFlag::MUTUAL);
            String reply = makeAcceptor(kdc)->step(initiator.step(""));
            /// The length varies with the random sequence number.
            if (size >= reply.size())
                continue;
            EXPECT_ANY_THROW(initiator.step(reply.substr(0, size))) << size;
        }
    }
}

TEST_F(KerberosGSS, TamperedMessageTokens)
{
    for (Int32 type : ALL_TYPES)
    {
        SCOPED_TRACE(encryptionTypeName(type));
        TestKDC kdc(type);
        GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL | GSSFlag::REPLAY | GSSFlag::SEQUENCE);
        auto acceptor = makeAcceptor(kdc);
        establish(initiator, *acceptor);

        for (bool confidential : {false, true})
        {
            String token = initiator.wrap("some message", confidential);
            for (size_t i = 0; i < token.size(); ++i)
            {
                for (int mask : {0x01, 0x80})
                {
                    String tampered = token;
                    tampered[i] = static_cast<char>(tampered[i] ^ mask);
                    EXPECT_ANY_THROW(acceptor->unwrap(tampered)) << i;
                }
            }
            for (size_t size = 0; size < token.size(); ++size)
                EXPECT_ANY_THROW(acceptor->unwrap(token.substr(0, size))) << size;
            EXPECT_ANY_THROW(acceptor->unwrap(token + "x"));
            /// Our own token back to us has the wrong direction.
            EXPECT_KERBEROS_ERROR(initiator.unwrap(token), "wrong direction");
            EXPECT_EQ(acceptor->unwrap(token).message, "some message");
        }

        String mic = initiator.getMIC("some message");
        for (size_t i = 0; i < mic.size(); ++i)
        {
            String tampered = mic;
            tampered[i] = static_cast<char>(tampered[i] ^ 0x01);
            EXPECT_ANY_THROW(acceptor->verifyMIC("some message", tampered)) << i;
        }
        for (size_t size = 0; size < mic.size(); ++size)
            EXPECT_ANY_THROW(acceptor->verifyMIC("some message", mic.substr(0, size))) << size;
        EXPECT_ANY_THROW(acceptor->verifyMIC("some message", mic + "x"));
        EXPECT_ANY_THROW(acceptor->verifyMIC("some messagE", mic));
        EXPECT_KERBEROS_ERROR(initiator.verifyMIC("some message", mic), "wrong direction");
        acceptor->verifyMIC("some message", mic);

        /// A Wrap token is not a MIC token and the reverse.
        EXPECT_ANY_THROW(acceptor->verifyMIC("x", initiator.wrap("x", false)));
        EXPECT_ANY_THROW(acceptor->unwrap(initiator.getMIC("x")));
    }
}

/// Tokens of other implementations: rotated (`RRC`), with filler (`EC`), without the acceptor subkey.
TEST_F(KerberosGSS, MessageTokenVariants)
{
    for (Int32 type : ALL_TYPES)
    {
        SCOPED_TRACE(encryptionTypeName(type));
        const EncryptionKey key = generateRandomKey(type);
        GSSMessageProtection::Parameters sender_parameters;
        sender_parameters.is_initiator = false;
        sender_parameters.key = key;
        sender_parameters.key_is_acceptor_subkey = true;
        sender_parameters.send_sequence_number = 1000;
        GSSMessageProtection sender(sender_parameters);

        GSSMessageProtection::Parameters receiver_parameters;
        receiver_parameters.is_initiator = true;
        receiver_parameters.key = key;
        receiver_parameters.key_is_acceptor_subkey = true;
        receiver_parameters.receive_sequence_number = 1000;
        receiver_parameters.sequence_detection = true;
        GSSMessageProtection receiver(receiver_parameters);

        UInt64 sequence_number = 1000;
        for (bool confidential : {false, true})
        {
            for (UInt16 rotation : std::initializer_list<UInt16>{0, 1, 12, 16, 28, 60, 1000, 65535})
            {
                String token = sender.wrap("rotate me", confidential);
                ++sequence_number;
                String payload = token.substr(16);
                const size_t shift = rotation % payload.size();
                std::rotate(payload.rbegin(), payload.rbegin() + shift, payload.rend());
                String rotated = token.substr(0, 16) + payload;
                unalignedStoreBigEndian<UInt16>(rotated.data() + 6, rotation);
                auto unwrapped = receiver.unwrap(rotated);
                EXPECT_EQ(unwrapped.message, "rotate me");
                EXPECT_EQ(unwrapped.confidential, confidential);
            }
        }

        /// A sealed token with filler bytes, as Heimdal may send. The filler is in the plaintext before the header copy.
        for (UInt16 filler : std::initializer_list<UInt16>{1, 15, 300})
        {
            String header = unhex("050407ff0000000000000000000003e8");
            unalignedStoreBigEndian<UInt16>(header.data() + 4, filler);
            unalignedStoreBigEndian<UInt64>(header.data() + 8, sequence_number);
            String plaintext = "padded" + String(filler, 'x') + header;
            String token = header + encrypt(key, KeyUsage::GSS_ACCEPTOR_SEAL, plaintext);
            EXPECT_EQ(receiver.unwrap(token).message, "padded");
            ++sequence_number;

            /// A filler count larger than the plaintext.
            String bad = header;
            unalignedStoreBigEndian<UInt16>(bad.data() + 4, 60000);
            unalignedStoreBigEndian<UInt64>(bad.data() + 8, sequence_number);
            String bad_plaintext = "padded" + String(filler, 'x') + bad;
            EXPECT_ANY_THROW(receiver.unwrap(bad + encrypt(key, KeyUsage::GSS_ACCEPTOR_SEAL, bad_plaintext)));
        }

        /// The receiver expects the acceptor subkey flag: a token without it is refused, as is one with the wrong usage.
        GSSMessageProtection::Parameters no_subkey = sender_parameters;
        no_subkey.key = key;
        no_subkey.key_is_acceptor_subkey = false;
        no_subkey.send_sequence_number = sequence_number;
        GSSMessageProtection other_sender(no_subkey);
        EXPECT_KERBEROS_ERROR(receiver.unwrap(other_sender.wrap("x", true)), "not protected with the acceptor subkey");
        EXPECT_KERBEROS_ERROR(receiver.verifyMIC("x", other_sender.getMIC("x")), "not protected with the acceptor subkey");
        String header = unhex("050407ff0000000000000000000003e8");
        unalignedStoreBigEndian<UInt64>(header.data() + 8, sequence_number);
        EXPECT_ANY_THROW(receiver.unwrap(header + encrypt(key, KeyUsage::GSS_INITIATOR_SEAL, "x" + header)));
    }
}

/// Fixed vectors of our own tokens with a fixed key: the layout of RFC 4121 section 4.2.6.
TEST_F(KerberosGSS, MessageTokenLayout)
{
    const EncryptionKey key{static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96), unhex("000102030405060708090a0b0c0d0e0f")};
    GSSMessageProtection::Parameters parameters;
    parameters.is_initiator = true;
    parameters.key = key;
    parameters.send_sequence_number = 0x0102030405060708ULL;
    GSSMessageProtection protection(parameters);

    String mic = protection.getMIC("abc");
    EXPECT_EQ(mic.substr(0, 16), unhex("0404" "00" "ffffffffff" "0102030405060708"));
    EXPECT_EQ(mic.substr(16), checksum(key, KeyUsage::GSS_INITIATOR_SIGN, "abc" + mic.substr(0, 16)));

    String wrapped = protection.wrap("abc", false);
    EXPECT_EQ(wrapped.substr(0, 16), unhex("0504" "00" "ff" "000c" "0000" "0102030405060709"));
    EXPECT_EQ(wrapped.substr(16, 3), "abc");
    EXPECT_EQ(wrapped.substr(19), checksum(key, KeyUsage::GSS_INITIATOR_SEAL, "abc" + unhex("050400ff000000000102030405060709")));

    String sealed = protection.wrap("abc", true);
    EXPECT_EQ(sealed.substr(0, 16), unhex("0504" "02" "ff" "0000" "0000" "010203040506070a"));
    EXPECT_EQ(decrypt(key, KeyUsage::GSS_INITIATOR_SEAL, sealed.substr(16)), "abc" + sealed.substr(0, 16));
}

namespace
{

/// A session between an MIT initiator and an MIT acceptor (krb5 1.19.2) of the test bed, with mutual authentication,
/// replay and sequence detection, made by `tmp/own-kerberos/gss/capture.py`. Client `alice@TEST.CLICKHOUSE.LOCAL`,
/// service `HTTP-<type>/localhost`, whose throwaway keytab is included. The session key has the type of the ticket.
struct MITSession
{
    std::string_view type;
    std::string_view keytab;
    std::string_view ap_req;
    std::string_view ap_rep;
    /// Tokens of the initiator: Wrap with and without confidentiality, then a MIC, in this order.
    std::string_view initiator_sealed;
    std::string_view initiator_signed;
    std::string_view initiator_mic;
    /// The same from the acceptor.
    std::string_view acceptor_sealed;
    std::string_view acceptor_signed;
    std::string_view acceptor_mic;
};

const MITSession MIT_SESSIONS[] = {
    MITSession{
        "aes128",
        "05020000005200020015544553542e434c49434b484f5553452e4c4f43414c000b485454502d61657331323800096c6f6361"
        "6c686f7374000000016b2b0ec601001100104a9f4089bd1ac81f6763bf2250af9f5f00000001",
        "6082027706092a864886f71201020201006e82026630820262a003020105a10302010ea20703050020000000a382015b6182"
        "015730820153a003020105a1171b15544553542e434c49434b484f5553452e4c4f43414ca2233021a003020101a11a30181b"
        "0b485454502d6165733132381b096c6f63616c686f7374a382010c30820108a003020111a103020101a281fb0481f801ee71"
        "5181676975873a78eab36a5de3eccb1d6cbe752eacbbb9792a827cf31b4def55efe9eebaa6b0b4af83207c0db919a66220d4"
        "68d65665f4e702d9abdbe493f0ff88561301ab7d7dd80057673a0ec3d471e8d00c06f4cf4784050c29b340ac9542b24dd5da"
        "cf6d85482d19c1c8ee20b1a8ae1a2d035190eab6f721065200c2d91227bef214184f88df282040722f5f7a5487a705bc1da6"
        "4f7967d89d46d29178f5c5afa2ca80a5351778b59811af622cec52a4b14d97b7eba5e49fcc5fa70fe22aa2604aa36cfca7d0"
        "eda17557fd21de8d84ba92fd004e46f35a4500637a197c709142dadafe729a913f2f1b5c389e52da0c0fd1e21aa481ed3081"
        "eaa003020111a281e20481dfca6ef766b1e4105e97d30a27d27c32ef389d9f5077a79acdd3f9217afa4584eccddbe2e50210"
        "723d1570cd0911ba383ac7a896bb15df8b3054370753a784720084d0a75884274f79eaa2ff8c0c43a9cb7aaeb32593cc539c"
        "bca5e4d8bcb084984ddb2565eb673235ea3c933f7639e2f4ddfe0d8bb73ce0bc4fcbbf1aecd44dc2a32095615a09141b3c96"
        "10926253fb1f93f9de6c8365e77edd51811f44cc995383c5dd7b2870d24f78dd704edb4d920b51cc29fcca662768de44896c"
        "f3f4212d805e3bd6e2984e5437ac7d7c45264a84f5cd1df5d22364f4d03492eabfc4c3",
        "60819906092a864886f71201020202006f8189308186a003020105a10302010fa27a3078a003020111a271046f059e06546c"
        "941bc63aa215502eafa15769e6368af2550530898d2cd6807a97ce8a56223f18012211726c5088f6401e4e74b46bc5127bdc"
        "146e5cbad847404ede0471ea5f20891ef0057d64451692a46aec893b5f939fd28f8283df36dd6ebbb82ab96bb692c6cad7d1"
        "281048aae027",
        "050406ff0000000000000000296ab104b2db56a81dc450831239dfe6d61d907ccb348e3e228e0702fd90a13d85fe1c1b5553"
        "707053aeda8dbf3c5a631dd964a3377b8d99d692b73a9b204ad54678a8c3f73a34f3919ed2",
        "050404ff000c000000000000296ab1057369676e656420627920746865204d495420696e69746961746f725edc1de7c86615"
        "453939b487",
        "040404ffffffffff00000000296ab106c090300619cff6ce0606ecf4",
        "050407ff00000000000000000678f0d5abd04bb164118ad70b7e0770eb845799c7280340f36bf97b91a733908c8f69ae8461"
        "2b240f490689bed2e7dfddb1926a3858c31a4392e742e4a5fba294095cd767b14b61623a",
        "050405ff000c0000000000000678f0d67369676e656420627920746865204d4954206163636570746f7240d6edea09475c1e"
        "e93e3566",
        "040405ffffffffff000000000678f0d7fd3348d10be5b816feb26923",
    },
    MITSession{
        "aes256",
        "05020000006200020015544553542e434c49434b484f5553452e4c4f43414c000b485454502d61657332353600096c6f6361"
        "6c686f7374000000016b2b0ec6010012002095bd70af50e6100f6ce78dbef1492729da6c8bdab23e8dc7341766f207d2e5ad"
        "00000001",
        "6082027406092a864886f71201020201006e8202633082025fa003020105a10302010ea20703050020000000a382016d6182"
        "016930820165a003020105a1171b15544553542e434c49434b484f5553452e4c4f43414ca2233021a003020101a11a30181b"
        "0b485454502d6165733235361b096c6f63616c686f7374a382011e3082011aa003020112a103020101a282010c0482010863"
        "960c87f2c2fd6c9f7b1bc2568aae1b328ae947c66998ebd2f326055b2e4e8755a53cff20ff1af9efd662012142758d83df68"
        "37be8feea590ffd76b71663ac3ea1b27dd456ce9beb4d4dd935f731740e7db976cc6cafd0d0b3a42536e9682c3bb1bf014c0"
        "15d9488c3b6b223cf247bed99dd40161cead92f14f635fada15d02485800278cc3b1a93a01c29e13b286e07a37d50f35e393"
        "4005ea7c018d15a2301463d0a8f8366706c6c50ec92dffbd1c1b2cbf39eaf58c4ad8745b6974b0351cb64555121f52ec5cdd"
        "ae98f2eb7238b3029030b644c32b877711fc960f203f3871a17626072b27d8cf19e60b76b56581df3229f824fc365a43d3e9"
        "db61e04c4d63dffc1b8aa19731a481d83081d5a003020112a281cd0481ca3470787e5bbb19fd1a17c73b13e85af083ba9d80"
        "6e35f0269e597376adb6ca780d5de9947bcb759bfdfbfaf0cc9fb8c486c6bde268991929e02bf070009b392f4ae46da72242"
        "9470c0ab1c9900da1f2221dd8ca0dc6f84970adfb3eaadc3ab4338780c444892b7a2eb4ca4fbdf8868fb8f155b1479cdb65f"
        "96ca60dbaa94bc67565cda5be804fa2c1a24eb2ddd318b894b3d74be00b1a252f7615d5d4bb42ff7644cc594a6ef6a890193"
        "8c42769758a5158d2cd7ed76d5566424774faac3246f691bcc811a64dafec262",
        "60819906092a864886f71201020202006f8189308186a003020105a10302010fa27a3078a003020112a271046f00de9244c4"
        "d40e94bcdc15a13f8d804b15ae7a6ce6a8e605397699dfac8ba6da2205fd16dc04fd51910a38c585fc4d6c4a3229b36ba203"
        "9a0348ea3acb557c29ebb2c977cc47528221fe8054f6df3bc67a71347e6c730bc95724dca2791495e37dad451bec486ccbf9"
        "be42270d2559",
        "050406ff000000000000000017be030440ad87a187308012f3c221bfb3a336a0af2fa114f924b54cf414722d7ffb327b13fe"
        "89715acfa16ac5e1f499d39f0246f1c71c48fc2c5b8de840365afebd2723c692676febddf5",
        "050404ff000c00000000000017be03057369676e656420627920746865204d495420696e69746961746f72f1bd01bceecc8c"
        "b6eec49a8e",
        "040404ffffffffff0000000017be03065866cd229817e6112d67817a",
        "050407ff000000000000000025c555ff47683f83da7cc39cbb9d815f1a5275c6557414c07b5847652479aa64d3ca77447976"
        "c7350d2ab5808cf2770ed01ea4e8a6d66ca315694a68899232c5beb24990fbc82451e0df",
        "050405ff000c00000000000025c556007369676e656420627920746865204d4954206163636570746f72d3e585ce7979692b"
        "e2d30e44",
        "040405ffffffffff0000000025c5560193e0978c79cc2bb40e1280f5",
    },
    MITSession{
        "aes128-sha2",
        "05020000005700020015544553542e434c49434b484f5553452e4c4f43414c0010485454502d6165733132382d7368613200"
        "096c6f63616c686f7374000000016b2b0ec7010013001005992a2b1657988ec50272926dbc087900000001",
        "6082028a06092a864886f71201020201006e82027930820275a003020105a10302010ea20703050020000000a38201646182"
        "01603082015ca003020105a1171b15544553542e434c49434b484f5553452e4c4f43414ca2283026a003020101a11f301d1b"
        "10485454502d6165733132382d736861321b096c6f63616c686f7374a38201103082010ca003020113a103020101a281ff04"
        "81fc65ef72d821d59dfcfffa606da29a06afd751dc5da953910c54cc2131ef3ccc7951695f19b9b94ab68b0c336d4e673783"
        "e4afcf7bb4690725ae2e93353b7a38af5475ed1331827ace6cd8982beae253a807fe211d29b79ff5038d5b860ef74c2df5f7"
        "223e0c4cfc39fde14e82ca02a5472656b894b8954033938e46fd8c1bae6c1e79280da95f1afe4ebdf6e8869eb5993d432fde"
        "b2f0aac706f39acf0f03a3770251c2426347378588a63389fdc0fde262ad53140a74313d70a8bff21a49017790aad6e148d2"
        "8b94398565b6e4bd365162f9b0fbeb598d496519dd009d41fad12a94ad7f0d3544ce282202b6cf256f08e4ebf4399aad82d1"
        "f61cb22ca481f73081f4a003020113a281ec0481e9898ea27cb3a5db14216d93776ff5f7963084d5cbc8950336e15cdf6595"
        "5de3744e20534b5311b3490ffb06c001bba3940ea1f895659eff375e0d26b427b43399b6512540d1dfd9147026809bd4e149"
        "7ad5ee2d29f95ae95faa6bba1bad7793c33347d7d29b897ba9a1b9a9bbb92921e167cefb676d4e9073da7b6e90611f5da5b4"
        "9fb5e72233817160131243584b75b2f28d99bf85a1abf04fcd804be80be52f5b68ef070c1c16dee61d8f7a62a15b931d5831"
        "0d4734af33f89270170bdae220d9af7e9f396ee10c472835bc2a308f0eeec19e421b5586dc83d053d725685645cfc260c537"
        "e8d41850",
        "60819d06092a864886f71201020202006f818d30818aa003020105a10302010fa27e307ca003020113a2750473582755d137"
        "8fb966dd45d0c64121ea6a0d0f4a56be28f80f54af46e0857e6060507150a325df0a91869fb7bfc8818f96051830116cb991"
        "db47fe5eb9cef6c57316c2b8a115b894c76ad8f9eecf981627669f489e9ebf76e0f38427f7b97a2b681978f908d1aa16ef89"
        "ae22fba374ffccf18538",
        "050406ff000000000000000036c7edda106edc507e590183f750a6bca0c950c03035fa9aa6c5bbf4564dd0e4fafa5f8616f0"
        "93a4546f9adf167d530d268926f8ac23744b8043955c5c42d373eedaa7ebaef5c4b7b9e7e3",
        "050404ff000c00000000000036c7eddb7369676e656420627920746865204d495420696e69746961746f72ce4fe795e174f0"
        "24d56d5acc",
        "040404ffffffffff0000000036c7eddcbb0b357f323fcafde25dc43b",
        "050407ff00000000000000002551b547f0d6a1d3845364dafbf7675312b23954d11493a0a43524a67a1689de5460d9c29308"
        "705bcc09105ec46464aa46087f802441b5e90cd91b38ade243556ac94a199eb83c72f86d",
        "050405ff000c0000000000002551b5487369676e656420627920746865204d4954206163636570746f722923ef5c051ed776"
        "7c361bbc",
        "040405ffffffffff000000002551b549aac15cb47a80bbd4c3084f08",
    },
    MITSession{
        "aes256-sha2",
        "05020000006700020015544553542e434c49434b484f5553452e4c4f43414c0010485454502d6165733235362d7368613200"
        "096c6f63616c686f7374000000016b2b0ec60100140020fc50bbd8f15abeec15a614ebd45164320274432e46fac79d66932f"
        "3a1a727a1000000001",
        "608202bc06092a864886f71201020201006e8202ab308202a7a003020105a10302010ea20703050020000000a382017e6182"
        "017a30820176a003020105a1171b15544553542e434c49434b484f5553452e4c4f43414ca2283026a003020101a11f301d1b"
        "10485454502d6165733235362d736861321b096c6f63616c686f7374a382012a30820126a003020114a103020101a2820118"
        "0482011415d952a8270e4c1fb178f3de6573900d3db63fb3826f47a9797ba7efa376c873cb09a41accab5e3b7f79148fb007"
        "bf98c2e4393a4d4937d2fa3134da82e39e85a2c783ee1022d454b79875ccded896e5957c91a7f8c8d23a32d962310b163412"
        "cc50be4cb75118c4bfab3ebb562b8b0c9f58fecf26162f8b524815549b0f5c61f61f41c01e4d8b281550ab91fac202035f1a"
        "c44a9447e2ba6256989d1a75420f93b2bcf65af746a9eb58e9f2eba3c8724010240c60cc80e785601eaae5f8e569f951405a"
        "6a952afa5c584030be53fbc5e077d2eb0eeea9a0089cc547b4f7717810f257024db327f3804a553b0048609e7ea3665c4e7a"
        "32e81f6e5921e70d9a380117c047a991b6552acdfd12f5b41a5af707b250a482010e3082010aa003020114a28201010481fe"
        "ae31c434ac3c57ad1947ace34212ebd2fe54938acdbfc40077bfa49aaba37ae79f2d6774581b0f0535aeced4ba79da69a2f0"
        "9dcca8c9bb1b040f6d11a25f36d67b1c6caa64aebde355f264102e5bf6c7558a307dd24fd3c04fa2f08f47786328018d3df5"
        "cbd9a787df27787f8a38b1a41adf073e4a8860233c8c5564cd71cba4565dedf2aba53a3b2c39dfe6bb7dff3ec1c4102c39b7"
        "280b97019eafa8650ad956e83622bf0c2c46bf61975f1f77caaa6cd9bd8f65db2a9ac36b1929bbd5b84c79106efa3ba7b4b3"
        "c2ad87dae16c054260e4206146829e49e252f38057a0a66b07a5ca1e2706136da02745fe98dfdaa5a24addbf9b8b49ce8e7f"
        "4ba04c8a",
        "6081a706092a864886f71201020202006f8197308194a003020105a10302010fa28187308184a003020114a27d047b7a3c02"
        "dbc5a7e2b11b656625a3bde89ae72756cb71131c3659e4657546bbbd2b2a717fbd4f4b2d93713529e80981f8024f200be60d"
        "5b90f23686b2b7fb5938045b92c04d0e1a767099af06bac4c2556b53f29f4285f525ff82d5e33e475a7ad6b166f9c1c0d81b"
        "cdcbfcd880f7e95a3558c8855823a2f4172e3ad8",
        "050406ff000000000000000013063bb8ab0deb6b6bb0c3e7a5250ab9551ea7c988d1170c9a165723f362c8d867ddb1e064f4"
        "7acffbf99556882060c98973ee0536d9fe4046f3f751bec17119d54851d071b70bc760b360",
        "050404ff000c00000000000013063bb97369676e656420627920746865204d495420696e69746961746f728892e095c50f0d"
        "ee2c500661",
        "040404ffffffffff0000000013063bba8669bcbda60a95459f5e39ee",
        "050407ff0000000000000000057499df194d431d54697fc91b726b38458e8721bf2c7c2299c611f1e4a70dfe49a97a4c4e08"
        "c4b76a16207563ff82dc00451333cdedf0afb4709a83fe5251592696f27a1f54e00d3519",
        "050405ff000c000000000000057499e07369676e656420627920746865204d4954206163636570746f72cbb4ce98ccf81de8"
        "a0929a7d",
        "040405ffffffffff00000000057499e129fc6ade66e5227336d1301d",
    },
};

/// MIT initiator tokens (no mutual authentication) for services whose only key is `arcfour-hmac` and `camellia256-cts-cmac`.
const std::string_view MIT_REFUSED_REQUESTS[] = {
    /// HTTP-rc4/localhost
    "6082026d06092a864886f71201020201006e82025c30820258a003020105a10302010ea20703050020000000a38201666182"
    "01623082015ea003020105a1171b15544553542e434c49434b484f5553452e4c4f43414ca220301ea003020101a11730151b"
    "08485454502d7263341b096c6f63616c686f7374a382011a30820116a003020117a103020101a282010804820104e0d6297f"
    "8fd391ef8605cb9d5d9f084096ab7fbcd7a504653d98de47eced1d9b241eb8d65fa9605269329691d204e601da3b1f8db032"
    "d85606a1b18c9f9c3c19a36104f36288125dbb716c1ccb1eefa99b39c501a2191df078cf2504af945fac3b9e5a02c8dbfcbf"
    "437b4be9de1f57b4fff7448780ffa21241063016fa2b95d6fc9cb316a00d23d3f2a7004e468b1097577c2e0c994a8bdeb9b5"
    "ce213d2beb48576e0bb390142b96b96b9c161ef1dbe3021c078b383468f1f17ebbaca8ce284844a35756cb4eca546bbcbb0d"
    "69006a6af3fcb7703e4cce95abc1f4c7ab085fc0c31d82579497b0e9932f3355e5531efc23a0ce5695cf6c243229e6e39e79"
    "d23cc07ea371a481d83081d5a003020112a281cd0481ca8aa7a99cb09dcc67499a6e429783e6b7069beec610e8653902a0b8"
    "3dccca506b7b99233b65caacd40ca494dffba1faa7b7fe08381e5e58a1a424f5cf61c28489dabc47bc3e81d851794e35c831"
    "48e3e0834838320959177f4ed26c18fbafee74acd2439c0b6d48478aad846187379100f1d5085fcc727179851998e051be3e"
    "b5a969730cfd7867cf5cbe6b4120c377bea20b2f8fb6e3d3999578c367fdd31cba9eabd9ecffca91867a158f0cbd074698b1"
    "7df2b09b28cbfc26a034debb8136c0545ca8b97ec6fa78003f",
    /// HTTP-camellia256/localhost
    "6082027d06092a864886f71201020201006e82026c30820268a003020105a10302010ea20703050020000000a38201766182"
    "01723082016ea003020105a1171b15544553542e434c49434b484f5553452e4c4f43414ca2283026a003020101a11f301d1b"
    "10485454502d63616d656c6c69613235361b096c6f63616c686f7374a38201223082011ea00302011aa103020101a2820110"
    "0482010c087ae7f4199f589f0ff5433cf1105c8abf762d7fdd76ff4be5dd2e4a39af8f5c8287c245e10cb259c1cb996028eb"
    "3796fd0f63363e06361855adfbfa86fdb931e95baa0629af590bccb273b4a7e7cf1e78a2819c7290cb804876f0b6d8aae39d"
    "bcf576c9f7af757a33276e3c994e2446d0e899e8585e13b06297b37e9dff14e81148e1c29b313dadba080c21f205de301e10"
    "4c5e38f0bc13c1b8681b8c2fe414007f57787bf64ce2c0582ad88b675b820324f3dcf0029f8643a7de8d1766d35e09ad2c49"
    "bfa4db95e20e86040f319d670fbf86fa6978f5d14956255fce967988489f742d0bcc888323085b81e692827d7787b755c1af"
    "587554df6f01e0c12ca160d6a68ef4d25fe8e0f09f0ca481d83081d5a003020112a281cd0481cae221e3b1f98580ddfdc8c4"
    "de5be76941f2df883216f9edfbd58a57091ea5dd0f66dd017866d464fe9632c3761dd552e603f6c4bf1bab7595f72f2942e1"
    "432be607fbbfdf7042d060190ef329aa23a580762d353a96ae785a38eb7ac20765f1b2133d9251e5d08080425e3203b2d1ff"
    "f17e753cfc3373e28afe0622ff0783f5e4d1aea0b878f7fa8db062189202920063d72634a6043802a14855583dea4f6ecbad"
    "23f22064c02cf3eaa176aa40a0a115973a937b8ee5746f6714a0a64fb505f657c547ae64d0a61137a1",
};

/// What the test can learn from a captured session with the keytab: the keys and sequence numbers of both sides.
struct MITSessionKeys
{
    Credential credential;
    Kerberos::Time authenticator_time;
    EncryptionKey acceptor_subkey;
    UInt32 initiator_sequence_number = 0;
    UInt32 acceptor_sequence_number = 0;
};

MITSessionKeys decryptSession(const MITSession & session)
{
    const Keytab keytab = Keytab::parse(unhex(session.keytab));
    const String request_bytes = unhex(session.ap_req);
    const KerberosToken request_token = parseKerberosToken(request_bytes);
    const APRequest request = decodeAPRequest(request_token.message);
    const auto keys = keytab.findKeys(request.ticket.server, request.ticket.encrypted_part.encryption_type);
    EXPECT_EQ(keys.size(), 1);
    const EncTicketPart ticket = decodeEncTicketPart(decrypt(keys.front()->key, KeyUsage::TICKET, request.ticket.encrypted_part.cipher));
    const Authenticator authenticator = decodeAuthenticator(decrypt(ticket.key, KeyUsage::AP_REQ_AUTHENTICATOR, request.authenticator.cipher));

    const String reply_bytes = unhex(session.ap_rep);
    const KerberosToken reply_token = parseKerberosToken(reply_bytes);
    const EncAPReplyPart reply = decodeEncAPReplyPart(decrypt(ticket.key, KeyUsage::AP_REP_ENCRYPTED_PART, decodeAPReply(reply_token.message).cipher));

    MITSessionKeys result;
    result.credential.client = ticket.client;
    result.credential.server = request.ticket.server;
    result.credential.session_key = ticket.key;
    result.credential.auth_time = ticket.auth_time;
    result.credential.start_time = ticket.start_time.value_or(0);
    result.credential.end_time = ticket.end_time;
    result.credential.ticket = request.ticket_der;
    result.authenticator_time = Kerberos::Time{authenticator.time, authenticator.microseconds};
    result.acceptor_subkey = reply.subkey.value();
    result.initiator_sequence_number = authenticator.sequence_number.value();
    result.acceptor_sequence_number = reply.sequence_number.value();

    /// What MIT does: an initiator subkey of the type of the session key, and the flags in the checksum.
    /// Its acceptor subkey is `aes256-cts-hmac-sha1-96`, the first type of the RFC 4537 list of the initiator,
    /// while ours has the type of the initiator subkey, which RFC 4537 allows.
    EXPECT_EQ(authenticator.subkey->type, ticket.key.type);
    EXPECT_EQ(reply.subkey->type, static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96));
    EXPECT_EQ(authenticator.checksum->type, GSS_CHECKSUM_TYPE);
    EXPECT_EQ(
        parseAuthenticatorChecksum(authenticator.checksum->value),
        GSSFlag::MUTUAL | GSSFlag::REPLAY | GSSFlag::SEQUENCE | GSSFlag::INTEGRITY | GSSFlag::CONFIDENTIALITY | GSSFlag::TRANSFER);
    EXPECT_EQ(request.options, APOption::MUTUAL_REQUIRED);
    return result;
}

GSSMessageProtection makeProtection(const MITSessionKeys & keys, bool is_initiator, UInt64 send_offset = 0)
{
    GSSMessageProtection::Parameters parameters;
    parameters.is_initiator = is_initiator;
    parameters.key = keys.acceptor_subkey;
    parameters.key_is_acceptor_subkey = true;
    const UInt64 own = is_initiator ? keys.initiator_sequence_number : keys.acceptor_sequence_number;
    const UInt64 peer = is_initiator ? keys.acceptor_sequence_number : keys.initiator_sequence_number;
    parameters.send_sequence_number = own + send_offset;
    parameters.receive_sequence_number = peer;
    parameters.replay_detection = true;
    parameters.sequence_detection = true;
    return GSSMessageProtection(parameters);
}

}

/// Our acceptor accepts the AP-REQ of the MIT initiator with the real keytab.
TEST_F(KerberosGSS, MITInitiatorRequest)
{
    for (const auto & session : MIT_SESSIONS)
    {
        SCOPED_TRACE(session.type);
        const MITSessionKeys keys = decryptSession(session);
        setTime(keys.authenticator_time.seconds, keys.authenticator_time.microseconds);
        auto keytab = std::make_shared<const Keytab>(Keytab::parse(unhex(session.keytab)));
        const String request = unhex(session.ap_req);

        GSSKerberosAcceptor acceptor(keytab, {}, 300, replay_cache);
        String reply = acceptor.step(request);
        EXPECT_TRUE(acceptor.isComplete());
        EXPECT_EQ(acceptor.getClientPrincipal().toString(), "alice@TEST.CLICKHOUSE.LOCAL");
        EXPECT_EQ(acceptor.getServerPrincipal().toString(), fmt::format("HTTP-{}/localhost@TEST.CLICKHOUSE.LOCAL", session.type));
        EXPECT_EQ(
            acceptor.getFlags(),
            GSSFlag::MUTUAL | GSSFlag::REPLAY | GSSFlag::SEQUENCE | GSSFlag::INTEGRITY | GSSFlag::CONFIDENTIALITY | GSSFlag::TRANSFER
                | GSSFlag::PROTECTION_READY);
        EXPECT_EQ(parseKerberosToken(reply).token_id, GSSTokenId::AP_REP);

        /// With the acceptor principal, with a host based name without realm, and with a wrong one.
        GSSKerberosAcceptor named(keytab, PrincipalName::parse(fmt::format("HTTP-{}/localhost@TEST.CLICKHOUSE.LOCAL", session.type)), 300, std::make_shared<GSSReplayCache>());
        named.step(request);
        GSSKerberosAcceptor without_realm(keytab, PrincipalName::parse(fmt::format("HTTP-{}/localhost", session.type), ""), 300, std::make_shared<GSSReplayCache>());
        without_realm.step(request);
        EXPECT_KERBEROS_ERROR(
            GSSKerberosAcceptor(keytab, PrincipalName::parse("HTTP/localhost@TEST.CLICKHOUSE.LOCAL"), 300, std::make_shared<GSSReplayCache>()).step(request),
            "The ticket isn't for us");

        EXPECT_KERBEROS_ERROR(GSSKerberosAcceptor(keytab, {}, 300, replay_cache).step(request), "Request is a replay");
        setTime(keys.authenticator_time.seconds + 301);
        EXPECT_KERBEROS_ERROR(GSSKerberosAcceptor(keytab, {}, 300, std::make_shared<GSSReplayCache>()).step(request), "Clock skew too great");
        setTime(keys.credential.end_time + 301);
        EXPECT_KERBEROS_ERROR(GSSKerberosAcceptor(keytab, {}, 300, std::make_shared<GSSReplayCache>()).step(request), "Ticket expired");
    }
}

/// Our initiator, replaying the time of the MIT initiator, takes the AP-REP of the MIT acceptor and then reads its messages.
TEST_F(KerberosGSS, MITAcceptorReply)
{
    for (const auto & session : MIT_SESSIONS)
    {
        SCOPED_TRACE(session.type);
        const MITSessionKeys keys = decryptSession(session);
        setTime(keys.authenticator_time.seconds, keys.authenticator_time.microseconds);
        GSSKerberosInitiator initiator(keys.credential, GSSFlag::MUTUAL | GSSFlag::REPLAY | GSSFlag::SEQUENCE);
        initiator.step("");
        EXPECT_EQ(initiator.step(unhex(session.ap_rep)), "");
        ASSERT_TRUE(initiator.isComplete());

        auto sealed = initiator.unwrap(unhex(session.acceptor_sealed));
        EXPECT_EQ(sealed.message, "sealed by the MIT acceptor");
        EXPECT_TRUE(sealed.confidential);
        auto signed_message = initiator.unwrap(unhex(session.acceptor_signed));
        EXPECT_EQ(signed_message.message, "signed by the MIT acceptor");
        EXPECT_FALSE(signed_message.confidential);
        initiator.verifyMIC("MIC of the MIT acceptor", unhex(session.acceptor_mic));
        EXPECT_ANY_THROW(initiator.verifyMIC("MIC of the MIT acceptor", unhex(session.acceptor_mic)));

        /// Another time than the one of the authenticator: the AP-REP is not for us.
        setTime(keys.authenticator_time.seconds, keys.authenticator_time.microseconds + 1);
        GSSKerberosInitiator other(keys.credential, GSSFlag::MUTUAL);
        other.step("");
        EXPECT_KERBEROS_ERROR(other.step(unhex(session.ap_rep)), "Mutual authentication failed");
    }
}

/// The per-message tokens of both MIT sides, read by us; our tokens without confidentiality are the same bytes as MIT's.
TEST_F(KerberosGSS, MITMessageTokens)
{
    for (const auto & session : MIT_SESSIONS)
    {
        SCOPED_TRACE(session.type);
        const MITSessionKeys keys = decryptSession(session);

        GSSMessageProtection acceptor = makeProtection(keys, false);
        auto sealed = acceptor.unwrap(unhex(session.initiator_sealed));
        EXPECT_EQ(sealed.message, "sealed by the MIT initiator");
        EXPECT_TRUE(sealed.confidential);
        EXPECT_EQ(acceptor.unwrap(unhex(session.initiator_signed)).message, "signed by the MIT initiator");
        acceptor.verifyMIC("MIC of the MIT initiator", unhex(session.initiator_mic));

        GSSMessageProtection initiator = makeProtection(keys, true);
        EXPECT_EQ(initiator.unwrap(unhex(session.acceptor_sealed)).message, "sealed by the MIT acceptor");
        EXPECT_EQ(initiator.unwrap(unhex(session.acceptor_signed)).message, "signed by the MIT acceptor");
        initiator.verifyMIC("MIC of the MIT acceptor", unhex(session.acceptor_mic));

        /// Integrity tokens are deterministic: with the same sequence numbers we produce exactly what MIT produced.
        EXPECT_EQ(makeProtection(keys, true, 1).wrap("signed by the MIT initiator", false), unhex(session.initiator_signed));
        EXPECT_EQ(makeProtection(keys, true, 2).getMIC("MIC of the MIT initiator"), unhex(session.initiator_mic));
        EXPECT_EQ(makeProtection(keys, false, 1).wrap("signed by the MIT acceptor", false), unhex(session.acceptor_signed));
        EXPECT_EQ(makeProtection(keys, false, 2).getMIC("MIC of the MIT acceptor"), unhex(session.acceptor_mic));
        /// Sealed tokens have a random confounder, but the same header and length.
        String ours = makeProtection(keys, true, 0).wrap("sealed by the MIT initiator", true);
        EXPECT_EQ(ours.size(), unhex(session.initiator_sealed).size());
        EXPECT_EQ(ours.substr(0, 16), unhex(session.initiator_sealed).substr(0, 16));

        /// Out of order and replayed MIT tokens are refused.
        GSSMessageProtection strict = makeProtection(keys, false);
        EXPECT_KERBEROS_ERROR(strict.unwrap(unhex(session.initiator_signed)), "a token is missing");
        strict.unwrap(unhex(session.initiator_sealed));
        EXPECT_KERBEROS_ERROR(strict.unwrap(unhex(session.initiator_sealed)), "out of order or a replay");
    }
}

/// Tickets of the test bed with enctypes we do not support are refused with a clear message.
TEST_F(KerberosGSS, MITUnsupportedTickets)
{
    auto keytab = std::make_shared<const Keytab>(Keytab::parse(unhex(MIT_SESSIONS[0].keytab)));
    const std::pair<std::string_view, std::string_view> expected[] = {
        {MIT_REFUSED_REQUESTS[0], "The ticket for HTTP-rc4/localhost@TEST.CLICKHOUSE.LOCAL is encrypted with the unsupported encryption type arcfour-hmac"},
        {MIT_REFUSED_REQUESTS[1], "The ticket for HTTP-camellia256/localhost@TEST.CLICKHOUSE.LOCAL is encrypted with the unsupported encryption type camellia256-cts-cmac"},
    };
    for (const auto & [request, message] : expected)
        EXPECT_KERBEROS_ERROR(GSSKerberosAcceptor(keytab, {}, 300, replay_cache).step(unhex(request)), message);
}

namespace
{

/// Drives `gss_tool.py` of the local MIT test bed (`tmp/own-kerberos/kdc`).
class MITTestBed
{
public:
    explicit MITTestBed(String directory_) : directory(std::move(directory_)) {}

    /// Runs a shell command in the test bed directory with its `krb5.conf` and the given cache, returns the output.
    String shell(const String & cache, const String & command) const
    {
        const String full = fmt::format(
            "cd '{0}' && export KRB5_CONFIG='{0}/conf/krb5.conf' KRB5CCNAME='FILE:{1}' KRB5RCACHEDIR='{0}/rcache' && {2}", directory, cache, command);
        auto process = ShellCommand::execute(full);
        String output;
        readStringUntilEOF(output, process->out);
        process->wait();
        return output;
    }

    /// Runs `gss_tool.py` with arguments that contain no quotes, returns its JSON line.
    String tool(const String & cache, const std::vector<String> & arguments) const
    {
        String command = "python3 gss_tool.py";
        for (const auto & argument : arguments)
            command += " '" + argument + "'";
        String output = shell(cache, command);
        EXPECT_NE(output.find("\"ok\": true"), String::npos) << output;
        return output;
    }

    /// A string field of the JSON output.
    static String field(const String & json, const String & name)
    {
        const String key = "\"" + name + "\": \"";
        const size_t begin = json.find(key);
        if (begin == String::npos)
            return {};
        const size_t end = json.find('"', begin + key.size());
        return json.substr(begin + key.size(), end - begin - key.size());
    }

    /// `-` means no token.
    static String token(const String & json)
    {
        const String value = field(json, "token");
        return value == "-" ? String() : base64Decode(value);
    }

    String cachePath(const String & tag) const { return directory + "/ccache/gss_interop_" + tag; }
    String socketPath(const String & name) const { return directory + "/run/gss_interop_" + name + ".sock"; }
    String keytabPath(const String & tag) const { return directory + "/keytabs/HTTP-" + tag + ".keytab"; }

private:
    String directory;
};

struct InteropType
{
    String tag;
    String name;
};

const std::vector<InteropType> INTEROP_TYPES = {
    {"aes128", "aes128-cts-hmac-sha1-96"},
    {"aes256", "aes256-cts-hmac-sha1-96"},
    {"aes128-sha2", "aes128-cts-hmac-sha256-128"},
    {"aes256-sha2", "aes256-cts-hmac-sha384-192"},
};

const PrincipalName ALICE = PrincipalName::parse("alice@TEST.CLICKHOUSE.LOCAL");

}

/// Runs only with `KERBEROS_GSS_TEST_BED` set to the directory of the MIT test bed with running KDCs.
/// See `tmp/own-kerberos/gss/INTEROP.md`.
TEST_F(KerberosGSS, InteropWithMITTestBed)
{
    const char * directory = clickhouseGetEnv("KERBEROS_GSS_TEST_BED");
    if (!directory || !*directory)
        GTEST_SKIP() << "KERBEROS_GSS_TEST_BED is not set";
    setTimeSourceForTests({});
    const MITTestBed bed(directory);

    for (const auto & type : INTEROP_TYPES)
    {
        SCOPED_TRACE(type.tag);
        const String cache = bed.cachePath(type.tag);
        const String service = "HTTP-" + type.tag + "/localhost";
        bed.shell(cache, "kinit -kt keytabs/alice.keytab alice@TEST.CLICKHOUSE.LOCAL && kvno -q -e " + type.name + " " + service);
        auto keytab = std::make_shared<const Keytab>(Keytab::loadFromFile("FILE:" + bed.keytabPath(type.tag)));

        /// (a) MIT initiator, our acceptor, with and without mutual authentication.
        for (bool mutual : {true, false})
        {
            SCOPED_TRACE(fmt::format("MIT initiator, mutual {}", mutual));
            const String initiator_socket = bed.socketPath("i_" + type.tag);
            std::vector<String> arguments = {"init", "--target", service, "--krb5", "--integ", "--conf", "--sequence", "--replay", "--state", initiator_socket};
            if (!mutual)
                arguments.push_back("--no-mutual");
            const String started = bed.tool(cache, arguments);
            GSSKerberosAcceptor acceptor(keytab, {}, GSSKerberosAcceptor::DEFAULT_CLOCK_SKEW, GSSReplayCache::getProcessWide());
            const String reply = acceptor.step(MITTestBed::token(started));
            ASSERT_TRUE(acceptor.isComplete());
            EXPECT_EQ(acceptor.getClientPrincipal(), ALICE);
            EXPECT_EQ(reply.empty(), !mutual);
            EXPECT_EQ(acceptor.getFlags() & (GSSFlag::MUTUAL | GSSFlag::SEQUENCE | GSSFlag::REPLAY),
                (mutual ? GSSFlag::MUTUAL : 0) | GSSFlag::SEQUENCE | GSSFlag::REPLAY);
            if (mutual)
            {
                const String completed = bed.tool(cache, {"send", "--state", initiator_socket, "token", base64Encode(reply)});
                EXPECT_NE(completed.find("\"complete\": true"), String::npos) << completed;
            }

            for (bool confidential : {true, false})
            {
                std::vector<String> wrap = {"send", "--state", initiator_socket, "wrap"};
                if (confidential)
                    wrap.push_back("-c");
                wrap.push_back("from MIT");
                auto unwrapped = acceptor.unwrap(MITTestBed::token(bed.tool(cache, wrap)));
                EXPECT_EQ(unwrapped.message, "from MIT");
                EXPECT_EQ(unwrapped.confidential, confidential);

                const String ours = acceptor.wrap("from ClickHouse", confidential);
                const String result = bed.tool(cache, {"send", "--state", initiator_socket, "unwrap", base64Encode(ours)});
                EXPECT_EQ(MITTestBed::field(result, "text"), "from ClickHouse") << result;
                EXPECT_NE(result.find(confidential ? "\"encrypted\": true" : "\"encrypted\": false"), String::npos) << result;
            }
            const String mic = bed.tool(cache, {"send", "--state", initiator_socket, "mic", "signed text"});
            acceptor.verifyMIC("signed text", base64Decode(MITTestBed::field(mic, "mic")));
            const String verified = bed.tool(cache, {"send", "--state", initiator_socket, "verify", base64Encode("our text"), base64Encode(acceptor.getMIC("our text"))});
            EXPECT_EQ(verified.find("error"), String::npos) << verified;
            bed.tool(cache, {"send", "--state", initiator_socket, "close"});
        }

        /// (b) Our initiator with the ticket from the cache written by `kvno`, MIT acceptor.
        for (bool mutual : {true, false})
        {
            SCOPED_TRACE(fmt::format("MIT acceptor, mutual {}", mutual));
            const auto contents = loadCredentialCache("FILE:" + cache);
            ASSERT_TRUE(contents.has_value());
            const Credential * credential = contents->findCredential(PrincipalName::parse(service + "@TEST.CLICKHOUSE.LOCAL"));
            ASSERT_NE(credential, nullptr);
            EXPECT_EQ(credential->session_key.type, encryptionTypeFromName(type.name));

            const UInt32 requested = (mutual ? GSSFlag::MUTUAL : 0) | GSSFlag::SEQUENCE | GSSFlag::REPLAY;
            GSSKerberosInitiator initiator(*credential, requested);
            const String request = initiator.step("");
            const String acceptor_socket = bed.socketPath("a_" + type.tag);
            const String accepted = bed.tool(
                cache, {"accept", "--keytab", bed.keytabPath(type.tag), "--token", base64Encode(request), "--state", acceptor_socket});
            EXPECT_EQ(MITTestBed::field(accepted, "initiator"), "alice@TEST.CLICKHOUSE.LOCAL") << accepted;
            EXPECT_NE(accepted.find("\"complete\": true"), String::npos) << accepted;
            EXPECT_EQ(accepted.find("mutual_authentication") != String::npos, mutual) << accepted;
            const String reply = MITTestBed::token(accepted);
            EXPECT_EQ(reply.empty(), !mutual);
            if (mutual)
                EXPECT_EQ(initiator.step(reply), "");
            ASSERT_TRUE(initiator.isComplete());

            for (bool confidential : {true, false})
            {
                const String ours = initiator.wrap("from ClickHouse", confidential);
                const String result = bed.tool(cache, {"send", "--state", acceptor_socket, "unwrap", base64Encode(ours)});
                EXPECT_EQ(MITTestBed::field(result, "text"), "from ClickHouse") << result;

                std::vector<String> wrap = {"send", "--state", acceptor_socket, "wrap"};
                if (confidential)
                    wrap.push_back("-c");
                wrap.push_back("from MIT");
                auto unwrapped = initiator.unwrap(MITTestBed::token(bed.tool(cache, wrap)));
                EXPECT_EQ(unwrapped.message, "from MIT");
                EXPECT_EQ(unwrapped.confidential, confidential);
            }
            const String mic = bed.tool(cache, {"send", "--state", acceptor_socket, "mic", "signed text"});
            initiator.verifyMIC("signed text", base64Decode(MITTestBed::field(mic, "mic")));
            const String verified = bed.tool(cache, {"send", "--state", acceptor_socket, "verify", base64Encode("our text"), base64Encode(initiator.getMIC("our text"))});
            EXPECT_EQ(verified.find("error"), String::npos) << verified;
            bed.tool(cache, {"send", "--state", acceptor_socket, "close"});
        }
    }

    /// (c) RC4 and Camellia tickets are refused on both sides.
    for (const String tag : {"rc4", "camellia256"})
    {
        SCOPED_TRACE(tag);
        const String cache = bed.cachePath(tag);
        const String service = "HTTP-" + tag + "/localhost";
        bed.shell(cache, "kinit -kt keytabs/alice.keytab alice@TEST.CLICKHOUSE.LOCAL && kvno -q " + service);
        const String expected = encryptionTypeName(tag == "rc4" ? 23 : 26);

        auto keytab = std::make_shared<const Keytab>(Keytab::loadFromFile(bed.keytabPath(tag)));
        EXPECT_FALSE(keytab->hasAnySupportedKey());
        const String started = bed.tool(cache, {"init", "--target", service, "--krb5", "--no-mutual"});
        EXPECT_KERBEROS_ERROR(
            GSSKerberosAcceptor(keytab, {}, 300, GSSReplayCache::getProcessWide()).step(MITTestBed::token(started)),
            "is encrypted with the unsupported encryption type " + expected);

        const auto contents = loadCredentialCache("FILE:" + cache);
        ASSERT_TRUE(contents.has_value());
        const Credential * credential = contents->findCredential(PrincipalName::parse(service + "@TEST.CLICKHOUSE.LOCAL"));
        ASSERT_NE(credential, nullptr);
        EXPECT_KERBEROS_ERROR(GSSKerberosInitiator(*credential, GSSFlag::MUTUAL).step(""), "unsupported encryption type " + expected);
    }
}

TEST_F(KerberosGSS, PermittedEncryptionTypes)
{
    const Int32 aes128 = static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96);
    const Int32 aes256_sha384 = static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA384_192);
    const VectorWithMemoryTracking<Int32> only_sha384{aes256_sha384};
    auto acceptor_permitting = [&](const TestKDC & kdc, const VectorWithMemoryTracking<Int32> & permitted)
    {
        return GSSKerberosAcceptor(kdc.keytab(), {}, GSSKerberosAcceptor::DEFAULT_CLOCK_SKEW, replay_cache, permitted);
    };

    /// A ticket of a type that is not permitted.
    {
        TestKDC kdc(aes128);
        String request = GSSKerberosInitiator(kdc.issue(), GSSFlag::MUTUAL).step("");
        auto acceptor = acceptor_permitting(kdc, only_sha384);
        EXPECT_KERBEROS_ERROR(acceptor.step(request), "is encrypted with aes128-cts-hmac-sha1-96, which `permitted_enctypes` does not permit");
    }
    /// A permitted ticket with a session key of a type that is not permitted.
    {
        TestKDC kdc(aes256_sha384, aes128);
        String request = GSSKerberosInitiator(kdc.issue(), GSSFlag::MUTUAL).step("");
        auto acceptor = acceptor_permitting(kdc, only_sha384);
        EXPECT_KERBEROS_ERROR(acceptor.step(request), "session key of the ticket for HTTP/host.test@TEST.REALM has the encryption type aes128");
    }
    /// The same for the initiator: the session key, and the ticket.
    {
        TestKDC kdc(aes256_sha384, aes128);
        EXPECT_KERBEROS_ERROR(GSSKerberosInitiator(kdc.issue(), GSSFlag::MUTUAL, only_sha384).step(""), "`permitted_enctypes` does not permit");
        TestKDC other(aes128, aes256_sha384);
        EXPECT_KERBEROS_ERROR(GSSKerberosInitiator(other.issue(), GSSFlag::MUTUAL, only_sha384).step(""), "`permitted_enctypes` does not permit");
    }
    /// All of the same permitted type works.
    {
        TestKDC kdc(aes256_sha384);
        GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL, only_sha384);
        auto acceptor = acceptor_permitting(kdc, only_sha384);
        establish(initiator, acceptor);
    }
}

TEST_F(KerberosGSS, UserToUserTicketRefusedByInitiator)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96));
    Credential credential = kdc.issue();
    credential.is_user_to_user = true;
    EXPECT_KERBEROS_ERROR(GSSKerberosInitiator(credential, GSSFlag::MUTUAL).step(""), "user to user ticket");
}

TEST_F(KerberosGSS, ContextsOfOneTicketDoNotShareReplies)
{
    /// The clock does not move: the authenticators still get different times.
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96));
    Credential credential = kdc.issue();
    GSSKerberosInitiator first(credential, GSSFlag::MUTUAL);
    GSSKerberosInitiator second(credential, GSSFlag::MUTUAL);
    String first_request = first.step("");
    String second_request = second.step("");
    String second_reply = makeAcceptor(kdc)->step(second_request);
    EXPECT_KERBEROS_ERROR(first.step(second_reply), "Mutual authentication failed");
    String first_reply = makeAcceptor(kdc)->step(first_request);
    EXPECT_KERBEROS_ERROR(second.step(first_reply), "Mutual authentication failed");
}

TEST_F(KerberosGSS, TicketEndingBeforeItStarts)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96));
    Credential credential = kdc.issue(NOW + 200, NOW - 200);
    /// The initiator refuses an ended credential itself, so present it as valid to the initiator.
    credential.end_time = 0;
    String request = GSSKerberosInitiator(credential, GSSFlag::MUTUAL).step("");
    EXPECT_KERBEROS_ERROR(makeAcceptor(kdc)->step(request), "before it starts");
}

TEST_F(KerberosGSS, ReplyWithAnotherMechanismOID)
{
    TestKDC kdc(static_cast<Int32>(EncryptionType::AES128_CTS_HMAC_SHA1_96));
    GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL);
    String reply = makeAcceptor(kdc)->step(initiator.step(""));
    const KerberosToken parsed = parseKerberosToken(reply);
    String reframed = frameKerberosToken(ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT, parsed.token_id, parsed.message);
    EXPECT_KERBEROS_ERROR(initiator.step(reframed), "another mechanism OID");
}

TEST_F(KerberosGSS, ReplayCacheRemovesInExpiryOrder)
{
    GSSReplayCache cache(4);
    /// Recorded out of the order of their expiry.
    cache.record("late", NOW + 100, 300, NOW);
    cache.record("early", NOW - 100, 300, NOW);
    cache.record("middle", NOW, 300, NOW);
    cache.record("last", NOW + 200, 300, NOW);
    EXPECT_KERBEROS_ERROR(cache.record("full", NOW, 300, NOW), "replay cache is full");
    /// Only `early` (ends at NOW + 200) has expired at NOW + 201.
    cache.record("new", NOW + 201, 300, NOW + 201);
    EXPECT_EQ(cache.size(), 4u);
    EXPECT_KERBEROS_ERROR(cache.record("middle", NOW, 300, NOW + 201), "Request is a replay");
    /// At NOW + 501 only `new`, which ends then, is left of the old entries.
    cache.record("newer", NOW + 501, 300, NOW + 501);
    EXPECT_EQ(cache.size(), 2u);
}

TEST_F(KerberosGSS, ReplayCacheRefusesWhatItCannotCheck)
{
    GSSReplayCache cache;
    cache.record("a", NOW, 300, NOW);
    /// A later call removed `a`, which ended at NOW + 300.
    cache.record("b", NOW + 301, 300, NOW + 301);
    EXPECT_EQ(cache.size(), 1u);
    /// A caller that checked the skew of `a` at NOW + 300 and stalled must not get it accepted again.
    EXPECT_KERBEROS_ERROR(cache.record("a", NOW, 300, NOW + 300), "too old to check for a replay");
    /// Also after the clock went back.
    EXPECT_KERBEROS_ERROR(cache.record("c", NOW, 300, NOW), "too old to check for a replay");
}
