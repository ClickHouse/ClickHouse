#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/Messages.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerReplayCache.h>
#include <Common/Kerberos/GSSSPNEGOAdapter.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/SPNEGO.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerHelpers.h>

#include <cstdlib>

/// The SPNEGO acceptor, one negotiation per input. The first byte selects the mode:
/// 0. A stub mechanism, whose behaviour the second byte chooses; then the tokens of the initiator, each with
///    a length prefix of two bytes.
/// 1. The real Kerberos acceptor of HTTP `Negotiate` with a fixed keytab, and tokens as in mode 0.
/// 2. The same acceptor, and a real Kerberos initiator with a valid ticket. The input chooses the SPNEGO tokens around
///    the Kerberos tokens: the mechanism list, the optional fields, correct or wrong MICs, and changed bytes.
/// Every reply must be one DER element when SPNEGO is used, and the result must agree with the mechanism.

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

using namespace DB;
using namespace DB::Kerberos;

namespace
{

/// The MIC the stub makes and accepts: `mic` and the size of the message.
String stubMIC(std::string_view message)
{
    return "mic" + std::to_string(message.size());
}

class StubMechanism final : public SPNEGOMechanism
{
public:
    explicit StubMechanism(UInt8 behaviour_) : behaviour(behaviour_) {}

    String acceptToken(std::string_view token) override
    {
        ++calls;
        /// The stub refuses tokens that are not one DER element, like a real mechanism refuses bad tokens.
        if (behaviour & 0x80)
        {
            ASN1::Reader reader(token);
            reader.readElement("token");
        }
        if (calls >= (behaviour & 0x03) + 1)
            established = true;
        /// Echo a part of the token so the replies vary.
        return (behaviour & 0x04) ? String(token.substr(0, 8)) : String();
    }

    bool isEstablished() const override { return established; }
    bool integrityAvailable() const override { return behaviour & 0x08; }

    String getMIC(std::string_view message) override
    {
        if (!established)
            abort();
        return stubMIC(message);
    }

    void verifyMIC(std::string_view message, std::string_view mic) override
    {
        if (!established)
            abort();
        if (mic != stubMIC(message) && !((behaviour & 0x10) && mic == "good"))
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Wrong MIC");
    }

private:
    UInt8 behaviour;
    size_t calls = 0;
    bool established = false;
};

/// Splits the input into tokens, each with a length prefix of two bytes.
VectorWithMemoryTracking<std::string_view> readTokens(Fuzzing::Input & input)
{
    VectorWithMemoryTracking<std::string_view> tokens;
    while (!input.empty() && tokens.size() < 12)
        tokens.push_back(input.bytes(input.uint16()));
    return tokens;
}

void checkReply(const String & reply, bool uses_spnego)
{
    if (reply.empty() || !uses_spnego)
        return;
    ASN1::Reader reader(reply);
    reader.readElement("reply");
    reader.expectEnd("reply");
}

void fuzzStub(Fuzzing::Input & input)
{
    const UInt8 behaviour = input.byte();
    StubMechanism mechanism(behaviour);
    SPNEGOAcceptor acceptor(mechanism);
    for (std::string_view token : readTokens(input))
    {
        String reply;
        bool failed = true;
        Fuzzing::runCatchingExpected([&]
        {
            reply = acceptor.processToken(token);
            failed = false;
        });
        if (failed)
        {
            /// After an exception every call is refused.
            bool accepted = false;
            Fuzzing::runCatchingExpected([&]
            {
                acceptor.processToken(token);
                accepted = true;
            });
            if (accepted)
                abort();
            break;
        }
        checkReply(reply, acceptor.usesSPNEGO());
        if (acceptor.isEstablished())
        {
            if (!mechanism.isEstablished() || acceptor.negotiatedMechanism().empty())
                abort();
            break;
        }
    }
}

PrincipalName servicePrincipal()
{
    PrincipalName server = PrincipalName::parse("HTTP/host.test@TEST.REALM");
    server.type = NameType::SRV_HST;
    return server;
}

EncryptionKey serviceKey(Int32 type)
{
    return Fuzzing::fixedKey(type, static_cast<char>('A' + type));
}

/// A valid service ticket for the keytab.
Credential makeCredential(Int32 type)
{
    EncTicketPart part;
    part.flags = TicketFlag::INITIAL;
    part.key = Fuzzing::fixedKey(type, 's');
    part.client = PrincipalName::parse("alice@TEST.REALM");
    part.transited.type = 1;
    part.auth_time = Fuzzing::NOW - 60;
    part.end_time = Fuzzing::NOW + 3600;
    Ticket ticket;
    ticket.server = servicePrincipal();
    ticket.encrypted_part.encryption_type = type;
    ticket.encrypted_part.key_version = 2;
    ticket.encrypted_part.cipher = encrypt(serviceKey(type), KeyUsage::TICKET, Fuzzing::encodeEncTicketPart(part));

    Credential credential;
    credential.client = part.client;
    credential.server = ticket.server;
    credential.session_key = part.key;
    credential.end_time = part.end_time;
    credential.ticket = encodeTicket(ticket);
    return credential;
}


std::shared_ptr<const Keytab> getKeytab()
{
    static const std::shared_ptr<const Keytab> keytab = []
    {
        VectorWithMemoryTracking<std::pair<PrincipalName, EncryptionKey>> keys;
        for (Int32 type : {17, 18, 19, 20})
            keys.emplace_back(servicePrincipal(), serviceKey(type));
        return std::make_shared<const Keytab>(Keytab::parse(Fuzzing::makeKeytabBytes(keys, 2)));
    }();
    return keytab;
}

void fuzzNegotiate(Fuzzing::Input & input)
{
    NegotiateAcceptor acceptor(getKeytab(), std::nullopt, 300, Fuzzing::makeEmptyReplayCache());
    for (std::string_view token : readTokens(input))
    {
        String reply;
        bool failed = true;
        Fuzzing::runCatchingExpected([&]
        {
            reply = acceptor.processToken(token);
            failed = false;
        });
        if (failed)
            break;
        checkReply(reply, acceptor.usesSPNEGO());
        if (acceptor.isEstablished())
        {
            acceptor.getClientPrincipal();
            acceptor.getServerPrincipal();
            acceptor.getFlags();
            acceptor.getMechanism();
            break;
        }
    }
}

String readMechanism(Fuzzing::Input & input)
{
    switch (input.byte() % 6)
    {
        case 0:
        case 1: return String(ASN1::ObjectIdentifier::KERBEROS_5);
        case 2: return String(ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT);
        case 3: return String("\x2b\x06\x01\x04\x01\x82\x37\x02\x02\x0a", 10);
        case 4: return String(ASN1::ObjectIdentifier::SPNEGO);
        default: return input.shortString();
    }
}

/// What the initiator sends in a field: nothing, the right value, or bytes from the input.
std::optional<String> readField(Fuzzing::Input & input, const std::optional<String> & right)
{
    switch (input.byte() % 4)
    {
        case 0: return std::nullopt;
        case 1: return input.shortString();
        default: return right;
    }
}

void changeByte(Fuzzing::Input & input, String & token)
{
    if (!input.flag() || token.empty())
        return;
    const size_t position = input.uint16() % token.size();
    token[position] = static_cast<char>(input.byte());
}

struct Reply
{
    std::optional<String> response_token;
    std::optional<String> mic;
};

/// Our acceptor must always send a well formed `NegTokenResp`.
Reply parseReply(std::string_view reply)
{
    Reply result;
    ASN1::Reader reader(reply);
    ASN1::Reader choice = reader.readContext(1, "NegotiationToken");
    reader.expectEnd("NegotiationToken");
    ASN1::FieldReader fields(choice.readSequence("NegTokenResp"), "NegTokenResp");
    choice.expectEnd("NegTokenResp");
    fields.optional(0, "negState", &ASN1::Reader::readEnumerated);
    fields.optional(1, "supportedMech", &ASN1::Reader::readObjectIdentifier);
    result.response_token = fields.optional(2, "responseToken", &ASN1::Reader::readOctetString);
    result.mic = fields.optional(3, "mechListMIC", &ASN1::Reader::readOctetString);
    fields.finish();
    return result;
}

void fuzzExchange(Fuzzing::Input & input)
{
    const Int32 type = Fuzzing::supportedType(input.byte());
    const UInt32 requested = input.byte() & (GSSFlag::MUTUAL | GSSFlag::REPLAY | GSSFlag::SEQUENCE);
    GSSKerberosInitiator initiator(makeCredential(type), requested);
    const String ap_request = initiator.step("");

    VectorWithMemoryTracking<String> mechanisms;
    for (size_t count = input.byte() % 4 + 1; count > 0; --count)
        mechanisms.push_back(readMechanism(input));

    String token;
    String mech_types;
    Fuzzing::runCatchingExpected([&]
    {
        ASN1::Writer list;
        list.writeSequence([&](ASN1::Writer & sequence)
        {
            for (const auto & mechanism : mechanisms)
                sequence.writeObjectIdentifier(mechanism);
        });
        mech_types = list.release();

        const std::optional<String> mech_token = readField(input, ap_request);
        const std::optional<String> mic
            = readField(input, initiator.isComplete() ? std::optional<String>(initiator.getMIC(mech_types)) : std::nullopt);
        const bool with_flags = input.flag();
        const bool init2 = input.flag();

        ASN1::Writer writer;
        writer.writeApplication(0, [&](ASN1::Writer & framing)
        {
            framing.writeObjectIdentifier(ASN1::ObjectIdentifier::SPNEGO);
            framing.writeContext(0, [&](ASN1::Writer & choice)
            {
                choice.writeSequence([&](ASN1::Writer & fields)
                {
                    fields.writeContext(0, [&](ASN1::Writer & field) { field.writeEncoded(mech_types); });
                    if (with_flags)
                        fields.writeContext(1, [&](ASN1::Writer & field) { field.writeFlags(0); });
                    if (mech_token)
                        fields.writeContext(2, [&](ASN1::Writer & field) { field.writeOctetString(*mech_token); });
                    if (init2)
                    {
                        fields.writeContext(3, [&](ASN1::Writer & field)
                        {
                            field.writeSequence([&](ASN1::Writer & hints)
                            {
                                hints.writeContext(0, [&](ASN1::Writer & name) { name.writeGeneralString("not_defined_in_RFC4178@please_ignore"); });
                            });
                        });
                        if (mic)
                            fields.writeContext(4, [&](ASN1::Writer & field) { field.writeOctetString(*mic); });
                    }
                    else if (mic)
                    {
                        fields.writeContext(3, [&](ASN1::Writer & field) { field.writeOctetString(*mic); });
                    }
                });
            });
        });
        token = writer.release();
    });
    if (token.empty())
        return;
    changeByte(input, token);

    NegotiateAcceptor acceptor(getKeytab(), std::nullopt, 300, Fuzzing::makeEmptyReplayCache());
    for (size_t round = 0; round < 6; ++round)
    {
        String reply;
        bool failed = true;
        Fuzzing::runCatchingExpected([&]
        {
            reply = acceptor.processToken(token);
            failed = false;
        });
        if (failed)
            return;
        if (acceptor.isEstablished())
        {
            if (!(acceptor.getClientPrincipal() == PrincipalName::parse("alice@TEST.REALM")) || !(acceptor.getServerPrincipal() == servicePrincipal()))
                abort();
            acceptor.getFlags();
            acceptor.getMechanism();
            return;
        }
        if (!acceptor.usesSPNEGO())
            return;

        const Reply parsed = reply.empty() ? Reply{} : parseReply(reply);
        if (parsed.response_token && !initiator.isComplete())
            Fuzzing::runCatchingExpected([&] { initiator.step(*parsed.response_token); });

        token.clear();
        Fuzzing::runCatchingExpected([&]
        {
            const std::optional<String> response_token = readField(input, std::nullopt);
            const std::optional<String> mic
                = readField(input, initiator.isComplete() ? std::optional<String>(initiator.getMIC(mech_types)) : std::nullopt);
            const bool with_state = input.flag();
            ASN1::Writer writer;
            writer.writeContext(1, [&](ASN1::Writer & choice)
            {
                choice.writeSequence([&](ASN1::Writer & fields)
                {
                    if (with_state)
                        fields.writeContext(0, [&](ASN1::Writer & field) { field.writeEnumerated(input.byte() % 5); });
                    if (response_token)
                        fields.writeContext(2, [&](ASN1::Writer & field) { field.writeOctetString(*response_token); });
                    if (mic)
                        fields.writeContext(3, [&](ASN1::Writer & field) { field.writeOctetString(*mic); });
                });
            });
            token = writer.release();
        });
        changeByte(input, token);
    }
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    Fuzzing::fixTime();
    if (size == 0)
        return 0;
    Fuzzing::Input input(std::string_view(reinterpret_cast<const char *>(data) + 1, size - 1));
    switch (data[0] % 3)
    {
        case 0: fuzzStub(input); break;
        case 1: fuzzNegotiate(input); break;
        default: fuzzExchange(input); break;
    }
    return 0;
}
