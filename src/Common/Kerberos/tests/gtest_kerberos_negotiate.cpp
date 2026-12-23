#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/GSSContext.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/tests/KerberosTemporaryReplayCache.h>
#include <Common/Kerberos/GSSSPNEGOAdapter.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Messages.h>
#include <base/unaligned.h>

#include <gtest/gtest.h>

#include <functional>
#include <optional>
#include <vector>

using namespace DB;
using namespace DB::Kerberos;

/// `NegotiateAcceptor` (SPNEGO over our Kerberos acceptor through `GSSSPNEGOMechanism`) with our initiator on the other
/// side, and the checks of the acceptor on what the ticket carries: addresses, transited realms, authorization data.

namespace
{

constexpr Int64 NOW = 1800000000;

/// 1.3.6.1.4.1.311.2.2.10, NTLM: an offered mechanism we do not support.
constexpr std::string_view NTLM_OID{"\x2b\x06\x01\x04\x01\x82\x37\x02\x02\x0a", 10};

constexpr UInt32 TRANSITED_POLICY_CHECKED = 0x00080000;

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

/// The KDC side of `decodeEncTicketPart`, with the fields the acceptor policy looks at.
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
                    transited.writeContext(0, [&](ASN1::Writer & value) { value.writeInteger(part.transited.type); });
                    transited.writeContext(1, [&](ASN1::Writer & value) { value.writeOctetString(part.transited.contents); });
                });
            });
            sequence.writeContext(5, [&](ASN1::Writer & field) { field.writeGeneralizedTime(part.auth_time); });
            if (part.start_time)
                sequence.writeContext(6, [&](ASN1::Writer & field) { field.writeGeneralizedTime(*part.start_time); });
            sequence.writeContext(7, [&](ASN1::Writer & field) { field.writeGeneralizedTime(part.end_time); });
            if (!part.addresses.empty())
            {
                sequence.writeContext(9, [&](ASN1::Writer & field)
                {
                    field.writeSequence([&](ASN1::Writer & addresses)
                    {
                        for (const auto & address : part.addresses)
                        {
                            addresses.writeSequence([&](ASN1::Writer & entry)
                            {
                                entry.writeContext(0, [&](ASN1::Writer & value) { value.writeInteger(address.type); });
                                entry.writeContext(1, [&](ASN1::Writer & value) { value.writeOctetString(address.address); });
                            });
                        }
                    });
                });
            }
            if (!part.authorization_data.empty())
            {
                sequence.writeContext(10, [&](ASN1::Writer & field)
                {
                    field.writeSequence([&](ASN1::Writer & elements)
                    {
                        for (const auto & element : part.authorization_data)
                        {
                            elements.writeSequence([&](ASN1::Writer & entry)
                            {
                                entry.writeContext(0, [&](ASN1::Writer & value) { value.writeInteger(element.type); });
                                entry.writeContext(1, [&](ASN1::Writer & value) { value.writeOctetString(element.data); });
                            });
                        }
                    });
                });
            }
        });
    });
    return writer.release();
}

/// A service key and tickets for a client.
struct TestKDC
{
    static constexpr Int32 TYPE = static_cast<Int32>(EncryptionType::AES256_CTS_HMAC_SHA1_96);
    static constexpr UInt32 KVNO = 3;

    PrincipalName client = PrincipalName::parse("alice@TEST.REALM");
    PrincipalName server = PrincipalName::parse("HTTP/host.test@TEST.REALM");
    EncryptionKey service_key = generateRandomKey(TYPE);

    std::shared_ptr<const Keytab> keytab() const { return makeKeytab(server, service_key, KVNO); }

    /// `change` may set the fields of the ticket that the policy checks.
    Credential issue(const std::function<void(EncTicketPart &)> & change = {}) const
    {
        EncTicketPart part;
        part.flags = TicketFlag::INITIAL | TicketFlag::PRE_AUTHENT;
        part.key = generateRandomKey(TYPE);
        part.client = client;
        part.auth_time = NOW - 3600;
        part.start_time = NOW - 3600;
        part.end_time = NOW + 3600;
        part.transited.type = 1;
        if (change)
            change(part);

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
};

String mechTypeList(const std::vector<std::string_view> & mechanisms)
{
    ASN1::Writer writer;
    writer.writeSequence([&](ASN1::Writer & list)
    {
        for (auto mechanism : mechanisms)
            list.writeObjectIdentifier(mechanism);
    });
    return writer.release();
}

/// RFC 2743 framing with the SPNEGO OID around `NegTokenInit`.
String negTokenInit(const String & mech_types, const std::optional<String> & mech_token)
{
    ASN1::Writer writer;
    writer.writeApplication(0, [&](ASN1::Writer & application)
    {
        application.writeObjectIdentifier(ASN1::ObjectIdentifier::SPNEGO);
        application.writeContext(0, [&](ASN1::Writer & choice)
        {
            choice.writeSequence([&](ASN1::Writer & init)
            {
                init.writeContext(0, [&](ASN1::Writer & field) { field.writeEncoded(mech_types); });
                if (mech_token)
                    init.writeContext(2, [&](ASN1::Writer & field) { field.writeOctetString(*mech_token); });
            });
        });
    });
    return writer.release();
}

String negTokenResp(const std::optional<String> & response_token, const std::optional<String> & mic)
{
    ASN1::Writer writer;
    writer.writeContext(1, [&](ASN1::Writer & choice)
    {
        choice.writeSequence([&](ASN1::Writer & resp)
        {
            if (response_token)
                resp.writeContext(2, [&](ASN1::Writer & field) { field.writeOctetString(*response_token); });
            if (mic)
                resp.writeContext(3, [&](ASN1::Writer & field) { field.writeOctetString(*mic); });
        });
    });
    return writer.release();
}

struct Reply
{
    std::optional<Int64> state;
    std::optional<String> mechanism;
    std::optional<String> response_token;
    std::optional<String> mic;
};

Reply decodeReply(std::string_view token)
{
    ASN1::Reader reader(token);
    ASN1::Reader choice = reader.readContext(1, "NegotiationToken");
    reader.expectEnd("NegotiationToken");
    ASN1::FieldReader fields(choice.readSequence("NegTokenResp"), "NegTokenResp");
    Reply reply;
    reply.state = fields.optional(0, "negState", &ASN1::Reader::readEnumerated);
    if (auto mechanism = fields.optional(1, "supportedMech", &ASN1::Reader::readObjectIdentifier))
        reply.mechanism = String(*mechanism);
    reply.response_token = fields.optional(2, "responseToken", &ASN1::Reader::readOctetString);
    reply.mic = fields.optional(3, "mechListMIC", &ASN1::Reader::readOctetString);
    fields.finish();
    return reply;
}

constexpr Int64 ACCEPT_COMPLETED = 0;
constexpr Int64 ACCEPT_INCOMPLETE = 1;
constexpr Int64 REQUEST_MIC = 3;

class KerberosNegotiate : public ::testing::Test
{
protected:
    void SetUp() override
    {
        setTimeSourceForTests([] { return Kerberos::Time{NOW, 0}; });
    }

    void TearDown() override { setTimeSourceForTests({}); }

    std::unique_ptr<NegotiateAcceptor> makeAcceptor(std::optional<PrincipalName> principal = {}) const
    {
        return std::make_unique<NegotiateAcceptor>(kdc.keytab(), std::move(principal), GSSKerberosAcceptor::DEFAULT_CLOCK_SKEW, replay_cache);
    }

    TestKDC kdc;
    TemporaryReplayCache temporary_replay_cache;
    std::shared_ptr<GSSReplayCache> replay_cache = temporary_replay_cache.get();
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

}

TEST_F(KerberosNegotiate, MechanismAdapter)
{
    GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL | GSSFlag::SEQUENCE);
    GSSKerberosAcceptor context(kdc.keytab(), {}, GSSKerberosAcceptor::DEFAULT_CLOCK_SKEW, replay_cache);
    GSSSPNEGOMechanism mechanism(context);

    EXPECT_FALSE(mechanism.isEstablished());
    EXPECT_FALSE(mechanism.integrityAvailable());

    const String reply = mechanism.acceptToken(initiator.step(""));
    EXPECT_FALSE(reply.empty());
    EXPECT_TRUE(mechanism.isEstablished());
    /// `INTEGRITY` is always set by our initiator, as by MIT.
    EXPECT_TRUE(mechanism.integrityAvailable());
    EXPECT_EQ(initiator.step(reply), "");

    mechanism.verifyMIC("message", initiator.getMIC("message"));
    initiator.verifyMIC("reply", mechanism.getMIC("reply"));
    EXPECT_ANY_THROW(mechanism.verifyMIC("message", initiator.getMIC("other")));
}

TEST_F(KerberosNegotiate, RawKerberosToken)
{
    GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL);
    auto acceptor = makeAcceptor();
    const String reply = acceptor->processToken(initiator.step(""));
    ASSERT_TRUE(acceptor->isEstablished());
    EXPECT_FALSE(acceptor->usesSPNEGO());
    EXPECT_EQ(acceptor->getMechanism(), ASN1::ObjectIdentifier::KERBEROS_5);
    EXPECT_EQ(acceptor->getClientPrincipal().toString(), "alice@TEST.REALM");
    EXPECT_EQ(acceptor->getServerPrincipal().toString(), "HTTP/host.test@TEST.REALM");
    EXPECT_EQ(initiator.step(reply), "");
    EXPECT_TRUE(initiator.isComplete());
    EXPECT_ANY_THROW(acceptor->processToken(initiator.step("")));
}

TEST_F(KerberosNegotiate, SPNEGOOneRound)
{
    for (auto first : {ASN1::ObjectIdentifier::KERBEROS_5, ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT})
    {
        for (bool mutual : {false, true})
        {
            SCOPED_TRACE(fmt::format("{} mutual {}", ASN1::objectIdentifierToString(first), mutual));
            GSSKerberosInitiator initiator(kdc.issue(), mutual ? GSSFlag::MUTUAL : 0);
            auto acceptor = makeAcceptor();
            EXPECT_KERBEROS_ERROR(acceptor->getClientPrincipal(), "not complete");

            const auto second = first == ASN1::ObjectIdentifier::KERBEROS_5 ? ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT
                                                                            : ASN1::ObjectIdentifier::KERBEROS_5;
            const String mech_types = mechTypeList({first, second});
            const Reply reply = decodeReply(acceptor->processToken(negTokenInit(mech_types, initiator.step(""))));
            ASSERT_TRUE(acceptor->isEstablished());
            EXPECT_TRUE(acceptor->usesSPNEGO());
            /// The answer names the entry of the list that was chosen, as MIT does.
            EXPECT_EQ(acceptor->getMechanism(), first);
            EXPECT_EQ(reply.mechanism, String(first));
            EXPECT_EQ(reply.state, ACCEPT_COMPLETED);
            EXPECT_FALSE(reply.mic);
            EXPECT_EQ(acceptor->getClientPrincipal().toString(), "alice@TEST.REALM");
            EXPECT_EQ(reply.response_token.has_value(), mutual);
            if (mutual)
            {
                EXPECT_EQ(initiator.step(*reply.response_token), "");
            }
            EXPECT_TRUE(initiator.isComplete());
        }
    }
}

TEST_F(KerberosNegotiate, SPNEGOWithMechanismListMIC)
{
    /// Kerberos is not the first mechanism of the initiator, so the mechanism list is protected by MICs both ways.
    GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL | GSSFlag::SEQUENCE);
    auto acceptor = makeAcceptor();
    const String mech_types = mechTypeList({NTLM_OID, ASN1::ObjectIdentifier::KERBEROS_5});

    const Reply first = decodeReply(acceptor->processToken(negTokenInit(mech_types, {})));
    EXPECT_EQ(first.state, REQUEST_MIC);
    EXPECT_EQ(first.mechanism, String(ASN1::ObjectIdentifier::KERBEROS_5));
    EXPECT_FALSE(first.response_token);
    EXPECT_FALSE(acceptor->isEstablished());

    const Reply second = decodeReply(acceptor->processToken(negTokenResp(initiator.step(""), {})));
    EXPECT_EQ(second.state, ACCEPT_INCOMPLETE);
    ASSERT_TRUE(second.response_token);
    ASSERT_TRUE(second.mic);
    EXPECT_FALSE(acceptor->isEstablished());

    EXPECT_EQ(initiator.step(*second.response_token), "");
    initiator.verifyMIC(mech_types, *second.mic);

    const String last = acceptor->processToken(negTokenResp({}, initiator.getMIC(mech_types)));
    EXPECT_EQ(last, "");
    ASSERT_TRUE(acceptor->isEstablished());
    EXPECT_EQ(acceptor->getClientPrincipal().toString(), "alice@TEST.REALM");
}

TEST_F(KerberosNegotiate, SPNEGOWrongMechanismListMIC)
{
    GSSKerberosInitiator initiator(kdc.issue(), GSSFlag::MUTUAL);
    auto acceptor = makeAcceptor();
    const String mech_types = mechTypeList({NTLM_OID, ASN1::ObjectIdentifier::KERBEROS_5});
    acceptor->processToken(negTokenInit(mech_types, {}));
    const Reply second = decodeReply(acceptor->processToken(negTokenResp(initiator.step(""), {})));
    ASSERT_TRUE(second.response_token);
    initiator.step(*second.response_token);
    /// A MIC over another list: a downgrade attempt.
    EXPECT_ANY_THROW(acceptor->processToken(negTokenResp({}, initiator.getMIC(mechTypeList({ASN1::ObjectIdentifier::KERBEROS_5})))));
    EXPECT_FALSE(acceptor->isEstablished());
    EXPECT_ANY_THROW(acceptor->processToken(negTokenResp({}, initiator.getMIC(mech_types))));
}

TEST_F(KerberosNegotiate, AcceptorPrincipal)
{
    {
        auto acceptor = makeAcceptor(PrincipalName::parse("HTTP/host.test"));
        acceptor->processToken(GSSKerberosInitiator(kdc.issue(), 0).step(""));
        EXPECT_TRUE(acceptor->isEstablished());
    }
    {
        auto acceptor = makeAcceptor(PrincipalName::parse("HTTP/other.test@TEST.REALM"));
        EXPECT_KERBEROS_ERROR(acceptor->processToken(GSSKerberosInitiator(kdc.issue(), 0).step("")), "the acceptor is HTTP/other.test@TEST.REALM");
        EXPECT_FALSE(acceptor->isEstablished());
    }
}

TEST_F(KerberosNegotiate, TicketAddressesRefused)
{
    const Credential credential = kdc.issue([](EncTicketPart & part)
    {
        part.addresses.push_back(HostAddress{2, String("\x7f\x00\x00\x01", 4)});
    });
    EXPECT_KERBEROS_ERROR(makeAcceptor()->processToken(GSSKerberosInitiator(credential, 0).step("")), "address");
}

TEST_F(KerberosNegotiate, TicketTransitedRealms)
{
    const auto with_path = [](UInt32 flags)
    {
        return [flags](EncTicketPart & part)
        {
            part.client = PrincipalName::parse("bob@FAR.REALM");
            part.transited.contents = "MIDDLE.REALM";
            part.flags |= flags;
        };
    };

    /// A path that no KDC has checked is refused, as we do not evaluate it.
    const Credential unchecked = kdc.issue(with_path(0));
    EXPECT_KERBEROS_ERROR(makeAcceptor()->processToken(GSSKerberosInitiator(unchecked, 0).step("")), "transited");

    /// A path checked by the KDC (`TRANSITED-POLICY-CHECKED`) is accepted, as MIT does.
    const Credential checked = kdc.issue(with_path(TRANSITED_POLICY_CHECKED));
    auto acceptor = makeAcceptor();
    acceptor->processToken(GSSKerberosInitiator(checked, 0).step(""));
    ASSERT_TRUE(acceptor->isEstablished());
    EXPECT_EQ(acceptor->getClientPrincipal().toString(), "bob@FAR.REALM");

    /// A direct cross-realm trust has an empty path.
    const Credential direct = kdc.issue([](EncTicketPart & part) { part.client = PrincipalName::parse("carol@NEAR.REALM"); });
    acceptor = makeAcceptor();
    acceptor->processToken(GSSKerberosInitiator(direct, 0).step(""));
    ASSERT_TRUE(acceptor->isEstablished());
    EXPECT_EQ(acceptor->getClientPrincipal().toString(), "carol@NEAR.REALM");
}

TEST_F(KerberosNegotiate, TicketAuthorizationData)
{
    /// A PAC (type 128) wrapped in `AD-IF-RELEVANT`, as Active Directory sends it, may be ignored.
    ASN1::Writer wrapped;
    wrapped.writeSequence([](ASN1::Writer & elements)
    {
        elements.writeSequence([](ASN1::Writer & entry)
        {
            entry.writeContext(0, [](ASN1::Writer & value) { value.writeInteger(128); });
            entry.writeContext(1, [](ASN1::Writer & value) { value.writeOctetString("pac"); });
        });
    });
    const String if_relevant = wrapped.release();

    const Credential ignorable = kdc.issue([&](EncTicketPart & part)
    {
        part.authorization_data.push_back(AuthorizationDataEntry{AuthorizationDataType::IF_RELEVANT, if_relevant});
    });
    auto acceptor = makeAcceptor();
    acceptor->processToken(GSSKerberosInitiator(ignorable, 0).step(""));
    EXPECT_TRUE(acceptor->isEstablished());

    /// Any other top-level element is critical.
    for (Int32 type : {128, AuthorizationDataType::KDC_ISSUED})
    {
        SCOPED_TRACE(type);
        const Credential critical = kdc.issue([&](EncTicketPart & part)
        {
            part.authorization_data.push_back(AuthorizationDataEntry{type, "data"});
        });
        acceptor = makeAcceptor();
        EXPECT_ANY_THROW(acceptor->processToken(GSSKerberosInitiator(critical, 0).step("")));
        EXPECT_FALSE(acceptor->isEstablished());
    }
}
