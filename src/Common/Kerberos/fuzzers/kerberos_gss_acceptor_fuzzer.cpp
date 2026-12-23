#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/GSSContext.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerReplayCache.h>
#include <Common/Kerberos/GSSToken.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Messages.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerHelpers.h>

#include <cstdlib>

/// The GSS-API Kerberos acceptor with a fixed keytab, and the initiator processing the reply of an acceptor.
/// The first byte of the input selects the mode:
/// 0. The input is the initiator token.
/// 1. The input is the plaintext of the authenticator, in a valid AP-REQ with a valid ticket.
/// 2. The input is the plaintext of the ticket, in a valid AP-REQ with a valid authenticator.
/// 3. The input chooses the fields of the ticket and of the authenticator, which are encrypted with the right keys.
/// 4. The initiator gets the input as the reply token, raw, as the plaintext of `EncAPRepPart`, or as its fields.
/// With the keys known, the fuzzer reaches the checks behind the decryption.

using namespace DB;
using namespace DB::Kerberos;

namespace
{

constexpr UInt32 SERVICE_KEY_VERSION = 2;

PrincipalName servicePrincipal()
{
    PrincipalName name = PrincipalName::parse("HTTP/host.test@TEST.REALM");
    name.type = NameType::SRV_HST;
    return name;
}

PrincipalName clientPrincipal()
{
    return PrincipalName::parse("alice@TEST.REALM");
}

/// The service key of each supported type is in the keytab.
EncryptionKey serviceKey(Int32 type)
{
    return Fuzzing::fixedKey(type, static_cast<char>('A' + type));
}

EncryptionKey sessionKey(Int32 type)
{
    return Fuzzing::fixedKey(type, 's');
}

std::shared_ptr<const Keytab> getKeytab()
{
    static const std::shared_ptr<const Keytab> keytab = []
    {
        VectorWithMemoryTracking<std::pair<PrincipalName, EncryptionKey>> keys;
        for (Int32 type : {17, 18, 19, 20})
            keys.emplace_back(servicePrincipal(), serviceKey(type));
        return std::make_shared<const Keytab>(Keytab::parse(Fuzzing::makeKeytabBytes(keys, SERVICE_KEY_VERSION)));
    }();
    return keytab;
}

EncTicketPart validTicketPart(Int32 session_type)
{
    EncTicketPart part;
    part.flags = TicketFlag::INITIAL | TicketFlag::PRE_AUTHENT;
    part.key = sessionKey(session_type);
    part.client = clientPrincipal();
    part.transited.type = 1;
    part.auth_time = Fuzzing::NOW - 3600;
    part.start_time = Fuzzing::NOW - 3600;
    part.end_time = Fuzzing::NOW + 3600;
    return part;
}

Authenticator validAuthenticator(UInt32 gss_flags)
{
    Authenticator authenticator;
    authenticator.client = clientPrincipal();
    authenticator.checksum = Checksum{GSS_CHECKSUM_TYPE, makeAuthenticatorChecksum(gss_flags)};
    authenticator.time = Fuzzing::NOW;
    authenticator.microseconds = 1000;
    authenticator.sequence_number = 12345;
    return authenticator;
}

/// The DER of a ticket for the service with this plaintext.
String makeTicket(Int32 ticket_type, std::optional<UInt32> key_version, std::string_view plaintext)
{
    Ticket ticket;
    ticket.server = servicePrincipal();
    ticket.encrypted_part.encryption_type = ticket_type;
    ticket.encrypted_part.key_version = key_version;
    ticket.encrypted_part.cipher = encrypt(serviceKey(ticket_type), KeyUsage::TICKET, plaintext);
    return encodeTicket(ticket);
}

String makeToken(std::string_view mechanism, UInt32 options, std::string_view ticket_der, Int32 authenticator_type, std::string_view authenticator_plaintext)
{
    EncryptedData authenticator;
    authenticator.encryption_type = authenticator_type;
    authenticator.cipher = encrypt(sessionKey(authenticator_type), KeyUsage::AP_REQ_AUTHENTICATOR, authenticator_plaintext);
    return frameKerberosToken(mechanism, GSSTokenId::AP_REQ, encodeAPRequest(options, ticket_der, authenticator));
}

PrincipalName readPrincipal(Fuzzing::Input & input, const PrincipalName & usual)
{
    if (!input.flag())
        return usual;
    PrincipalName name;
    name.type = static_cast<Int8>(input.byte());
    size_t count = input.byte() % 4;
    for (size_t i = 0; i < count; ++i)
        name.components.push_back(input.shortString());
    name.realm = input.flag() ? usual.realm : input.shortString();
    return name;
}

/// An offset of up to about 9 hours around now.
Int64 readTime(Fuzzing::Input & input)
{
    return Fuzzing::NOW + static_cast<Int16>(input.uint16());
}

EncryptionKey readKey(Fuzzing::Input & input, Int32 usual_type)
{
    switch (input.byte() % 4)
    {
        case 0: return sessionKey(usual_type);
        case 1: return Fuzzing::fixedKey(Fuzzing::supportedType(input.byte()), 'k');
        case 2: return EncryptionKey{static_cast<Int32>(static_cast<Int8>(input.byte())), input.shortString()};
        default: return EncryptionKey{usual_type, input.shortString()};
    }
}

AuthorizationData readAuthorizationData(Fuzzing::Input & input)
{
    AuthorizationData result;
    size_t count = input.byte() % 4;
    for (size_t i = 0; i < count; ++i)
    {
        AuthorizationDataEntry entry;
        entry.type = static_cast<Int32>(input.byte() % 10);
        entry.data = input.shortString();
        result.push_back(std::move(entry));
    }
    return result;
}

void useEstablished(GSSKerberosContext & context, Fuzzing::Input & input)
{
    context.getClientPrincipal().toString();
    gssFlagsToString(context.getFlags());
    /// The initiator may not ask for confidentiality.
    context.wrap("message", input.flag() && (context.getFlags() & GSSFlag::CONFIDENTIALITY));
    context.getMIC("message");
    const String token = input.string();
    Fuzzing::runCatchingExpected([&] { context.unwrap(token); });
    Fuzzing::runCatchingExpected([&] { context.verifyMIC("message", token); });
}

void runAcceptor(std::string_view token, std::optional<PrincipalName> acceptor_principal, Fuzzing::Input & rest)
{
    GSSKerberosAcceptor acceptor(getKeytab(), std::move(acceptor_principal), GSSKerberosAcceptor::DEFAULT_CLOCK_SKEW,
        Fuzzing::makeEmptyReplayCache());
    String reply;
    Fuzzing::runCatchingExpected([&] { reply = acceptor.step(token); });
    if (!acceptor.isComplete())
        return;
    /// What the acceptor accepted must make sense.
    if (!(acceptor.getServerPrincipal() == servicePrincipal()))
        abort();
    acceptor.getTicketEndTime();
    if (!reply.empty())
        parseKerberosToken(reply);
    useEstablished(acceptor, rest);
}

void fuzzStructured(Fuzzing::Input & input)
{
    const Int32 ticket_type = Fuzzing::supportedType(input.byte());
    const Int32 session_type = Fuzzing::supportedType(input.byte());

    EncTicketPart part = validTicketPart(session_type);
    if (input.flag())
        part.flags = input.uint32();
    if (input.flag())
        part.key = readKey(input, session_type);
    part.client = readPrincipal(input, part.client);
    if (input.flag())
    {
        part.auth_time = readTime(input);
        part.start_time = input.flag() ? std::optional<Int64>(readTime(input)) : std::nullopt;
        part.end_time = readTime(input);
        part.renew_till = input.flag() ? std::optional<Int64>(readTime(input)) : std::nullopt;
    }
    if (input.flag())
        part.transited.contents = input.shortString();
    if (input.flag())
        part.addresses.push_back(HostAddress{2, input.shortString()});
    if (input.flag())
        part.authorization_data = readAuthorizationData(input);

    /// Our encoder refuses delegation; the raw checksum below can still carry it.
    const UInt32 gss_flags = input.uint32() & ~GSSFlag::DELEGATION;
    Authenticator authenticator = validAuthenticator(gss_flags);
    authenticator.client = readPrincipal(input, part.client);
    switch (input.byte() % 4)
    {
        case 0: break;
        case 1: authenticator.checksum.reset(); break;
        case 2: authenticator.checksum = Checksum{GSS_CHECKSUM_TYPE, input.string()}; break;
        default: authenticator.checksum = Checksum{static_cast<Int32>(input.uint16()), input.shortString()}; break;
    }
    if (input.flag())
    {
        authenticator.time = readTime(input);
        authenticator.microseconds = static_cast<Int32>(input.uint32());
    }
    if (input.flag())
        authenticator.subkey = readKey(input, session_type);
    if (input.flag())
        authenticator.sequence_number.reset();
    else if (input.flag())
        authenticator.sequence_number = input.uint32();
    if (input.flag())
        authenticator.authorization_data = readAuthorizationData(input);

    const UInt32 options = input.flag() ? input.uint32() : 0;
    const std::string_view mechanism = input.flag() ? ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT : ASN1::ObjectIdentifier::KERBEROS_5;
    std::optional<UInt32> key_version = SERVICE_KEY_VERSION;
    if (input.flag())
        key_version = input.flag() ? std::nullopt : std::optional<UInt32>(input.uint32());
    std::optional<PrincipalName> acceptor_principal;
    switch (input.byte() % 4)
    {
        case 0: break;
        case 1: acceptor_principal = servicePrincipal(); break;
        case 2: acceptor_principal = PrincipalName::parse("HTTP/host.test"); break;
        default: acceptor_principal = PrincipalName::parse("HTTP/other.test@TEST.REALM"); break;
    }

    String token;
    Fuzzing::runCatchingExpected([&]
    {
        const Int32 authenticator_type = Fuzzing::supportedType(static_cast<UInt8>(part.key.type + 3));
        token = makeToken(mechanism, options, makeTicket(ticket_type, key_version, Fuzzing::encodeEncTicketPart(part)),
            isSupportedEncryptionType(part.key.type) ? part.key.type : authenticator_type, encodeAuthenticator(authenticator));
    });
    if (token.empty())
        return;
    runAcceptor(token, std::move(acceptor_principal), input);
}

Credential initiatorCredential(Int32 session_type)
{
    Credential credential;
    credential.client = clientPrincipal();
    credential.server = servicePrincipal();
    credential.session_key = sessionKey(session_type);
    credential.auth_time = Fuzzing::NOW - 3600;
    credential.start_time = Fuzzing::NOW - 3600;
    credential.end_time = Fuzzing::NOW + 3600;
    credential.ticket = makeTicket(session_type, SERVICE_KEY_VERSION, Fuzzing::encodeEncTicketPart(validTicketPart(session_type)));
    return credential;
}

void fuzzInitiator(Fuzzing::Input & input)
{
    const Int32 session_type = Fuzzing::supportedType(input.byte());
    const UInt32 requested = GSSFlag::MUTUAL | (input.byte() & (GSSFlag::REPLAY | GSSFlag::SEQUENCE));
    GSSKerberosInitiator initiator(initiatorCredential(session_type), requested);
    initiator.step("");

    String reply;
    const UInt8 kind = input.byte() % 4;
    Fuzzing::runCatchingExpected([&]
    {
        if (kind == 0)
        {
            reply = String(input.remaining());
            return;
        }
        if (kind == 3)
        {
            reply = frameKerberosToken(ASN1::ObjectIdentifier::KERBEROS_5, GSSTokenId::KRB_ERROR, input.remaining());
            return;
        }
        String plaintext;
        if (kind == 1)
        {
            plaintext = String(input.remaining());
        }
        else
        {
            EncAPReplyPart part;
            const Time now = currentTime();
            part.time = input.flag() ? readTime(input) : now.seconds;
            part.microseconds = input.flag() ? static_cast<Int32>(input.uint32()) : now.microseconds;
            if (input.flag())
                part.subkey = readKey(input, session_type);
            if (!input.flag())
                part.sequence_number = input.uint32();
            plaintext = encodeEncAPReplyPart(part);
        }
        EncryptedData encrypted;
        encrypted.encryption_type = session_type;
        encrypted.cipher = encrypt(sessionKey(session_type), KeyUsage::AP_REP_ENCRYPTED_PART, plaintext);
        reply = frameKerberosToken(ASN1::ObjectIdentifier::KERBEROS_5, GSSTokenId::AP_REP, encodeAPReply(encrypted));
    });

    Fuzzing::runCatchingExpected([&] { initiator.step(reply); });
    if (initiator.isComplete())
        useEstablished(initiator, input);
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    Fuzzing::fixTime();
    if (size == 0)
        return 0;
    Fuzzing::Input input(std::string_view(reinterpret_cast<const char *>(data) + 1, size - 1));

    switch (data[0] % 5)
    {
        case 0:
        {
            const std::string_view token = input.remaining();
            Fuzzing::Input none({});
            runAcceptor(token, std::nullopt, none);
            break;
        }
        case 1:
        case 2:
        {
            const Int32 type = Fuzzing::supportedType(input.byte());
            String token;
            Fuzzing::runCatchingExpected([&]
            {
                const String ticket_plaintext = data[0] % 5 == 1 ? Fuzzing::encodeEncTicketPart(validTicketPart(type)) : String(input.remaining());
                const String authenticator_plaintext
                    = data[0] % 5 == 2 ? encodeAuthenticator(validAuthenticator(GSSFlag::MUTUAL)) : String(input.remaining());
                token = makeToken(ASN1::ObjectIdentifier::KERBEROS_5, APOption::MUTUAL_REQUIRED, makeTicket(type, SERVICE_KEY_VERSION, ticket_plaintext),
                    type, authenticator_plaintext);
            });
            Fuzzing::Input none({});
            runAcceptor(token, std::nullopt, none);
            break;
        }
        case 3:
            fuzzStructured(input);
            break;
        default:
            fuzzInitiator(input);
            break;
    }
    return 0;
}
