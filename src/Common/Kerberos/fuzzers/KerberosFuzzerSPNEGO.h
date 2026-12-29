#pragma once

#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/GSSSPNEGOAdapter.h>
#include <Common/Kerberos/SPNEGO.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerHelpers.h>

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

namespace DB::Kerberos::Fuzzing
{

inline String stubMIC(std::string_view message)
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
        if (behaviour & 0x80)
        {
            ASN1::Reader reader(token);
            reader.readElement("token");
        }
        if (calls >= (behaviour & 0x03) + 1)
            established = true;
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

/// Up to 12 tokens of the initiator, each with a length prefix of two bytes.
inline VectorWithMemoryTracking<std::string_view> readTokens(Input & input)
{
    VectorWithMemoryTracking<std::string_view> tokens;
    while (!input.empty() && tokens.size() < 12)
        tokens.push_back(input.bytes(input.uint16()));
    return tokens;
}

/// Every reply must be one DER element when SPNEGO is used.
inline void checkReply(const String & reply, bool uses_spnego)
{
    if (reply.empty() || !uses_spnego)
        return;
    ASN1::Reader reader(reply);
    reader.readElement("reply");
    reader.expectEnd("reply");
}

/// A stub mechanism whose behaviour the input chooses. After an exception every call must be refused.
inline void fuzzSPNEGOStub(Input & input)
{
    StubMechanism mechanism(input.byte());
    SPNEGOAcceptor acceptor(mechanism);
    for (std::string_view token : readTokens(input))
    {
        String reply;
        bool failed = true;
        runCatchingExpected([&]
        {
            reply = acceptor.processToken(token);
            failed = false;
        });
        if (failed)
        {
            bool accepted = false;
            runCatchingExpected([&]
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

/// The real Kerberos acceptor of HTTP `Negotiate` with the tokens of the input.
inline void fuzzNegotiateTokens(Input & input)
{
    NegotiateAcceptor acceptor(serviceKeytab(), std::nullopt, 300, makeEmptyReplayCache());
    for (std::string_view token : readTokens(input))
    {
        String reply;
        bool failed = true;
        runCatchingExpected([&]
        {
            reply = acceptor.processToken(token);
            failed = false;
        });
        if (failed)
            break;
        checkReply(reply, acceptor.usesSPNEGO());
        if (acceptor.isEstablished())
        {
            (void)acceptor.getClientPrincipal();
            (void)acceptor.getServerPrincipal();
            (void)acceptor.getFlags();
            (void)acceptor.getMechanism();
            break;
        }
    }
}

inline String readMechanism(Input & input)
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
inline std::optional<String> readField(Input & input, const std::optional<String> & right)
{
    switch (input.byte() % 4)
    {
        case 0: return std::nullopt;
        case 1: return input.shortString();
        default: return right;
    }
}

inline void changeByte(Input & input, String & token)
{
    if (!input.flag() || token.empty())
        return;
    const size_t position = input.uint16() % token.size();
    token[position] = static_cast<char>(input.byte());
}

/// Our acceptor must always send a well formed `NegTokenResp`. Returns its `responseToken`.
inline std::optional<String> parseResponseToken(std::string_view reply)
{
    ASN1::Reader reader(reply);
    ASN1::Reader choice = reader.readContext(1, "NegotiationToken");
    reader.expectEnd("NegotiationToken");
    ASN1::FieldReader fields(choice.readSequence("NegTokenResp"), "NegTokenResp");
    choice.expectEnd("NegTokenResp");
    fields.optional(0, "negState", &ASN1::Reader::readEnumerated);
    fields.optional(1, "supportedMech", &ASN1::Reader::readObjectIdentifier);
    std::optional<String> response_token = fields.optional(2, "responseToken", &ASN1::Reader::readOctetString);
    fields.optional(3, "mechListMIC", &ASN1::Reader::readOctetString);
    fields.finish();
    return response_token;
}

/// The same acceptor and a real Kerberos initiator with a valid ticket. The input chooses the SPNEGO tokens around the
/// Kerberos tokens: the mechanism list, the optional fields, correct or wrong MICs, and changed bytes.
inline void fuzzSPNEGOExchange(Input & input)
{
    const Int32 type = supportedType(input.byte());
    const UInt32 requested = input.byte() & (GSSFlag::MUTUAL | GSSFlag::REPLAY | GSSFlag::SEQUENCE);
    GSSKerberosInitiator initiator(serviceCredential(type, type), requested);
    const String ap_request = initiator.step("");
    auto initiator_mic = [&](const String & message)
    {
        return initiator.isComplete() ? std::optional<String>(initiator.getMIC(message)) : std::nullopt;
    };

    VectorWithMemoryTracking<String> mechanisms;
    for (size_t count = input.byte() % 4 + 1; count > 0; --count)
        mechanisms.push_back(readMechanism(input));

    String token;
    String mech_types;
    runCatchingExpected([&]
    {
        ASN1::Writer list;
        list.writeSequence([&](ASN1::Writer & sequence)
        {
            for (const auto & mechanism : mechanisms)
                sequence.writeObjectIdentifier(mechanism);
        });
        mech_types = list.release();

        const std::optional<String> mech_token = readField(input, ap_request);
        const std::optional<String> mic = readField(input, initiator_mic(mech_types));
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
                    }
                    if (mic)
                        fields.writeContext(init2 ? 4 : 3, [&](ASN1::Writer & field) { field.writeOctetString(*mic); });
                });
            });
        });
        token = writer.release();
    });
    if (token.empty())
        return;
    changeByte(input, token);

    NegotiateAcceptor acceptor(serviceKeytab(), std::nullopt, 300, makeEmptyReplayCache());
    for (size_t round = 0; round < 6; ++round)
    {
        String reply;
        bool failed = true;
        runCatchingExpected([&]
        {
            reply = acceptor.processToken(token);
            failed = false;
        });
        if (failed)
            return;
        if (acceptor.isEstablished())
        {
            if (!(acceptor.getClientPrincipal() == clientPrincipal()) || !(acceptor.getServerPrincipal() == servicePrincipal()))
                abort();
            (void)acceptor.getFlags();
            (void)acceptor.getMechanism();
            return;
        }
        if (!acceptor.usesSPNEGO())
            return;

        const std::optional<String> response_token = reply.empty() ? std::nullopt : parseResponseToken(reply);
        if (response_token && !initiator.isComplete())
            runCatchingExpected([&] { initiator.step(*response_token); });

        token.clear();
        runCatchingExpected([&]
        {
            const std::optional<String> next_token = readField(input, std::nullopt);
            const std::optional<String> mic = readField(input, initiator_mic(mech_types));
            const bool with_state = input.flag();
            ASN1::Writer writer;
            writer.writeContext(1, [&](ASN1::Writer & choice)
            {
                choice.writeSequence([&](ASN1::Writer & fields)
                {
                    if (with_state)
                        fields.writeContext(0, [&](ASN1::Writer & field) { field.writeEnumerated(input.byte() % 5); });
                    if (next_token)
                        fields.writeContext(2, [&](ASN1::Writer & field) { field.writeOctetString(*next_token); });
                    if (mic)
                        fields.writeContext(3, [&](ASN1::Writer & field) { field.writeOctetString(*mic); });
                });
            });
            token = writer.release();
        });
        changeByte(input, token);
    }
}

/// The SPNEGO acceptor, one negotiation per input. The first byte selects the mode: a stub mechanism, the `Negotiate`
/// acceptor on raw tokens, or a full exchange with our initiator.
inline void fuzzSPNEGO(std::string_view data)
{
    Input input(data);
    switch (input.byte() % 3)
    {
        case 0: fuzzSPNEGOStub(input); break;
        case 1: fuzzNegotiateTokens(input); break;
        default: fuzzSPNEGOExchange(input); break;
    }
}

}
