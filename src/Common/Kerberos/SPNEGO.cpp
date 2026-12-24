#include <Common/Kerberos/SPNEGO.h>

#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int KERBEROS_ERROR;
}

namespace Kerberos
{

namespace
{

/// Values of `negState` (RFC 4178, section 4.2.2).
constexpr UInt8 ACCEPT_COMPLETED = 0;
constexpr UInt8 ACCEPT_INCOMPLETE = 1;
constexpr UInt8 REQUEST_MIC = 3;

/// The start of every NTLM message, which browsers send without SPNEGO when Kerberos is not available.
constexpr std::string_view NTLMSSP_SIGNATURE{"NTLMSSP\0", 8};

/// Mechanisms we do not support, named in messages.
/// 1.3.6.1.4.1.311.2.2.10
constexpr std::string_view NTLM_OID{"\x2b\x06\x01\x04\x01\x82\x37\x02\x02\x0a", 10};
/// 1.3.6.1.4.1.311.2.2.30
constexpr std::string_view NEGOEX_OID{"\x2b\x06\x01\x04\x01\x82\x37\x02\x02\x1e", 10};
/// 1.3.6.1.5.2.5
constexpr std::string_view IAKERB_OID{"\x2b\x06\x01\x05\x02\x05", 6};
/// 1.3.5.1.5.2, the Kerberos 5 OID before RFC 1964.
constexpr std::string_view KERBEROS_5_OLD_OID{"\x2b\x05\x01\x05\x02", 5};

bool isKerberosMechanism(std::string_view oid)
{
    return oid == ASN1::ObjectIdentifier::KERBEROS_5 || oid == ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT;
}

String describeMechanism(std::string_view oid)
{
    String dotted = ASN1::objectIdentifierToString(oid);
    std::string_view name;
    if (oid == ASN1::ObjectIdentifier::KERBEROS_5)
        name = "Kerberos 5";
    else if (oid == ASN1::ObjectIdentifier::KERBEROS_5_MICROSOFT)
        name = "Kerberos 5 (Microsoft)";
    else if (oid == ASN1::ObjectIdentifier::SPNEGO)
        name = "SPNEGO";
    else if (oid == NTLM_OID)
        name = "NTLM";
    else if (oid == NEGOEX_OID)
        name = "NegoEx";
    else if (oid == IAKERB_OID)
        name = "IAKERB";
    else if (oid == KERBEROS_5_OLD_OID)
        name = "Kerberos 5 (old OID)";
    if (name.empty())
        return dotted;
    return fmt::format("{} ({})", name, dotted);
}

[[noreturn]] void throwNTLMNotSupported()
{
    throw Exception(ErrorCodes::KERBEROS_ERROR,
        "SPNEGO: the initiator sent an NTLM token, but NTLM is not supported, only Kerberos 5 is");
}

/// The framing of an initial context token (RFC 2743, section 3.1):
/// `[APPLICATION 0] IMPLICIT SEQUENCE { thisMech MechType, innerContextToken ANY }`.
struct Framing
{
    std::string_view mechanism;
    std::string_view inner_token;
};

Framing parseFraming(std::string_view token, std::string_view what)
{
    ASN1::Reader reader(token);
    ASN1::Element element = reader.readElement(ASN1::Tag{ASN1::TagClass::Application, true, 0}, what);
    reader.expectEnd(what);
    ASN1::Reader contents = reader.enter(element, what);
    Framing framing;
    framing.mechanism = contents.readObjectIdentifier(what);
    framing.inner_token = contents.readRemaining();
    return framing;
}

/// An OCTET STRING that must not be empty: an empty mechanism token or MIC can never be valid.
String readNonEmptyOctetString(ASN1::Reader & field, std::string_view what)
{
    String value = field.readOctetString(what);
    field.expectEnd(what);
    if (value.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: the {} is empty", what);
    return value;
}

/// `NegHints ::= SEQUENCE { hintName [0] GeneralString OPTIONAL, hintAddress [1] OCTET STRING OPTIONAL }` (MS-SPNG).
/// Checked and ignored.
void skipNegHints(ASN1::Reader & field)
{
    ASN1::Reader hints = field.readSequence("SPNEGO negHints");
    field.expectEnd("SPNEGO negHints");
    if (hints.nextIs(ASN1::TagClass::Context, 0, "SPNEGO negHints"))
    {
        ASN1::Reader name = hints.readContext(0, "SPNEGO hintName");
        name.readGeneralString("SPNEGO hintName");
        name.expectEnd("SPNEGO hintName");
    }
    if (hints.nextIs(ASN1::TagClass::Context, 1, "SPNEGO negHints"))
    {
        ASN1::Reader address = hints.readContext(1, "SPNEGO hintAddress");
        address.readOctetString("SPNEGO hintAddress");
        address.expectEnd("SPNEGO hintAddress");
    }
    hints.expectEnd("SPNEGO negHints");
}

/// `[1] NegTokenResp ::= SEQUENCE { negState [0], supportedMech [1], responseToken [2], mechListMIC [3] }`.
String buildNegTokenResp(
    UInt8 negotiation_state,
    std::string_view supported_mechanism,
    std::string_view response_token,
    const std::optional<String> & mic)
{
    ASN1::Writer writer;
    writer.writeContext(1, [&](ASN1::Writer & choice)
    {
        choice.writeSequence([&](ASN1::Writer & fields)
        {
            fields.writeContext(0, [&](ASN1::Writer & field) { field.writeEnumerated(negotiation_state); });
            if (!supported_mechanism.empty())
                fields.writeContext(1, [&](ASN1::Writer & field) { field.writeObjectIdentifier(supported_mechanism); });
            if (!response_token.empty())
                fields.writeContext(2, [&](ASN1::Writer & field) { field.writeOctetString(response_token); });
            if (mic)
                fields.writeContext(3, [&](ASN1::Writer & field) { field.writeOctetString(*mic); });
        });
    });
    return writer.release();
}

}

String SPNEGOAcceptor::processToken(std::string_view token)
{
    if (state == State::Failed)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: the negotiation has already failed");
    if (state == State::Established)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: the negotiation is already complete");

    State previous_state = state;
    /// Stays so if anything below throws. Each branch sets the next state when it succeeds.
    state = State::Failed;

    ++rounds;
    if (rounds > MAX_ROUNDS)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: too many rounds of negotiation");

    switch (previous_state)
    {
        case State::Initial:
            return processInitialToken(token);
        case State::RawKerberos:
        {
            String reply = mechanism.acceptToken(token);
            state = mechanism.isEstablished() ? State::Established : State::RawKerberos;
            return reply;
        }
        case State::Negotiating:
            return processNegTokenResp(token);
        case State::Established:
        case State::Failed:
            break;
    }
    throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: unexpected state");
}

void checkInitialNegotiateToken(std::string_view token)
{
    if (token.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: the initial token is empty");
    if (token.starts_with(NTLMSSP_SIGNATURE))
        throwNTLMNotSupported();

    Framing framing = parseFraming(token, "the initial GSS-API token");
    if (!isKerberosMechanism(framing.mechanism) && framing.mechanism != ASN1::ObjectIdentifier::SPNEGO)
        throw Exception(ErrorCodes::KERBEROS_ERROR,
            "The initial GSS-API token is for the mechanism {}, but only SPNEGO and Kerberos 5 are supported",
            describeMechanism(framing.mechanism));
    /// Nothing can follow from an empty token of a supported mechanism, so the keytab is not loaded for it.
    if (framing.inner_token.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: the initial GSS-API token has no mechanism token after the OID");
}

String SPNEGOAcceptor::processInitialToken(std::string_view token)
{
    if (token.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: the initial token is empty");
    if (token.starts_with(NTLMSSP_SIGNATURE))
        throwNTLMNotSupported();

    Framing framing = parseFraming(token, "the initial GSS-API token");

    if (isKerberosMechanism(framing.mechanism))
    {
        /// A plain Kerberos token without SPNEGO: the mechanism does everything.
        uses_spnego = false;
        selected_mechanism = String(framing.mechanism);
        mechanism_called = true;
        String reply = mechanism.acceptToken(token);
        state = mechanism.isEstablished() ? State::Established : State::RawKerberos;
        return reply;
    }

    if (framing.mechanism != ASN1::ObjectIdentifier::SPNEGO)
        throw Exception(ErrorCodes::KERBEROS_ERROR,
            "The initial GSS-API token is for the mechanism {}, but only SPNEGO and Kerberos 5 are supported",
            describeMechanism(framing.mechanism));

    uses_spnego = true;
    return processNegTokenInit(framing.inner_token);
}

String SPNEGOAcceptor::processNegTokenInit(std::string_view negotiation_token)
{
    /// `NegotiationToken ::= CHOICE { negTokenInit [0] NegTokenInit, negTokenResp [1] NegTokenResp }`
    ASN1::Reader reader(negotiation_token);
    if (reader.nextIs(ASN1::TagClass::Context, 1, "SPNEGO NegotiationToken"))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: the initial token is a NegTokenResp, expected a NegTokenInit");
    ASN1::Reader choice = reader.readContext(0, "SPNEGO NegotiationToken");
    reader.expectEnd("SPNEGO NegotiationToken");
    ASN1::Reader fields = choice.readSequence("SPNEGO NegTokenInit");
    choice.expectEnd("SPNEGO NegTokenInit");

    /// mechTypes [0] MechTypeList, `MechTypeList ::= SEQUENCE OF MechType`.
    ASN1::Reader mech_types_field = fields.readContext(0, "SPNEGO mechTypes");
    ASN1::Element mech_types = mech_types_field.readElement(
        ASN1::Tag{ASN1::TagClass::Universal, true, ASN1::UniversalTag::SEQUENCE}, "SPNEGO mechTypes");
    mech_types_field.expectEnd("SPNEGO mechTypes");
    if (mech_types.encoding.size() > MAX_MECHANISM_TYPES_SIZE)
        throw Exception(ErrorCodes::KERBEROS_ERROR,
            "SPNEGO: the list of mechanisms is too large ({} bytes)", mech_types.encoding.size());

    std::optional<size_t> selected_index;
    size_t count = 0;
    {
        ASN1::Reader list = mech_types_field.enter(mech_types, "SPNEGO mechTypes");
        while (!list.empty())
        {
            if (count == MAX_MECHANISM_TYPES)
                throw Exception(ErrorCodes::KERBEROS_ERROR,
                    "SPNEGO: the initiator offers more than {} mechanisms", MAX_MECHANISM_TYPES);
            std::string_view oid = list.readObjectIdentifier("SPNEGO mechTypes");
            if (!selected_index && isKerberosMechanism(oid))
            {
                selected_index = count;
                selected_mechanism = String(oid);
            }
            ++count;
        }
    }
    if (count == 0)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: the list of mechanisms is empty");
    if (!selected_index)
    {
        String offered;
        ASN1::Reader list = mech_types_field.enter(mech_types, "SPNEGO mechTypes");
        while (!list.empty())
            offered += (offered.empty() ? "" : ", ") + describeMechanism(list.readObjectIdentifier("SPNEGO mechTypes"));
        throw Exception(ErrorCodes::KERBEROS_ERROR,
            "SPNEGO: none of the mechanisms the initiator offers is supported, only Kerberos 5 is (offered: {})", offered);
    }

    /// reqFlags [1] ContextFlags OPTIONAL: a BIT STRING, ignored as MIT krb5 does.
    if (fields.nextIs(ASN1::TagClass::Context, 1, "SPNEGO NegTokenInit"))
    {
        ASN1::Reader field = fields.readContext(1, "SPNEGO reqFlags");
        field.readElement(ASN1::Tag{ASN1::TagClass::Universal, false, ASN1::UniversalTag::BIT_STRING}, "SPNEGO reqFlags");
        field.expectEnd("SPNEGO reqFlags");
    }

    /// mechToken [2] OCTET STRING OPTIONAL
    std::optional<String> mech_token;
    if (fields.nextIs(ASN1::TagClass::Context, 2, "SPNEGO NegTokenInit"))
    {
        ASN1::Reader field = fields.readContext(2, "SPNEGO mechToken");
        mech_token = readNonEmptyOctetString(field, "SPNEGO mechToken");
    }

    /// mechListMIC [3] OCTET STRING OPTIONAL, or in `NegTokenInit2`: negHints [3] NegHints OPTIONAL, mechListMIC [4].
    std::optional<String> mic;
    if (fields.nextIs(ASN1::TagClass::Context, 3, "SPNEGO NegTokenInit"))
    {
        ASN1::Reader field = fields.readContext(3, "SPNEGO mechListMIC");
        if (field.nextIs(ASN1::TagClass::Universal, ASN1::UniversalTag::OCTET_STRING, "SPNEGO mechListMIC"))
        {
            mic = readNonEmptyOctetString(field, "SPNEGO mechListMIC");
        }
        else
        {
            skipNegHints(field);
            if (fields.nextIs(ASN1::TagClass::Context, 4, "SPNEGO NegTokenInit2"))
            {
                ASN1::Reader mic_field = fields.readContext(4, "SPNEGO mechListMIC");
                mic = readNonEmptyOctetString(mic_field, "SPNEGO mechListMIC");
            }
        }
    }
    fields.expectEnd("SPNEGO NegTokenInit");

    mech_types_encoding = String(mech_types.encoding);

    /// If the preferred mechanism of the initiator is not ours, its optimistic token is for another mechanism:
    /// drop it, and require the MIC exchange that protects the list from being changed (RFC 4178, section 5).
    String response_token;
    if (*selected_index == 0)
    {
        negotiation_state = ACCEPT_INCOMPLETE;
        if (mech_token)
            response_token = callMechanism(*mech_token);
    }
    else
    {
        negotiation_state = REQUEST_MIC;
        mic_required = true;
    }

    /// A MIC that comes before the mechanism is established cannot be checked and is ignored, as MIT krb5 does.
    std::optional<String> mic_to_send;
    if (mechanism.isEstablished() && mechanism.integrityAvailable())
        mic_to_send = processMIC(mic, !response_token.empty());

    /// `supportedMech` is sent in the first reply only.
    String reply = buildNegTokenResp(negotiation_state, selected_mechanism, response_token, mic_to_send);
    state = negotiation_state == ACCEPT_COMPLETED ? State::Established : State::Negotiating;
    return reply;
}

String SPNEGOAcceptor::processNegTokenResp(std::string_view token)
{
    /// Old Sun initiators put the RFC 2743 framing around later tokens too, as MIT krb5 accepts.
    std::string_view negotiation_token = token;
    if (!token.empty() && static_cast<UInt8>(token[0]) == 0x60)
    {
        Framing framing = parseFraming(token, "the SPNEGO token");
        if (framing.mechanism != ASN1::ObjectIdentifier::SPNEGO)
            throw Exception(ErrorCodes::KERBEROS_ERROR,
                "SPNEGO: a later token is framed for the mechanism {}", describeMechanism(framing.mechanism));
        negotiation_token = framing.inner_token;
    }

    ASN1::Reader reader(negotiation_token);
    if (reader.nextIs(ASN1::TagClass::Context, 0, "SPNEGO NegotiationToken"))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: a later token is a NegTokenInit, expected a NegTokenResp");
    ASN1::Reader choice = reader.readContext(1, "SPNEGO NegotiationToken");
    reader.expectEnd("SPNEGO NegotiationToken");
    ASN1::Reader fields = choice.readSequence("SPNEGO NegTokenResp");
    choice.expectEnd("SPNEGO NegTokenResp");

    /// negState [0] ENUMERATED OPTIONAL: checked, not used.
    if (fields.nextIs(ASN1::TagClass::Context, 0, "SPNEGO NegTokenResp"))
    {
        ASN1::Reader field = fields.readContext(0, "SPNEGO negState");
        Int64 value = field.readEnumerated("SPNEGO negState");
        field.expectEnd("SPNEGO negState");
        if (value < 0 || value > REQUEST_MIC)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: invalid negState {}", value);
    }

    /// supportedMech [1] is for the acceptor to send.
    if (fields.nextIs(ASN1::TagClass::Context, 1, "SPNEGO NegTokenResp"))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: the initiator sent a supportedMech");

    std::optional<String> response_token;
    if (fields.nextIs(ASN1::TagClass::Context, 2, "SPNEGO NegTokenResp"))
    {
        ASN1::Reader field = fields.readContext(2, "SPNEGO responseToken");
        response_token = readNonEmptyOctetString(field, "SPNEGO responseToken");
    }

    std::optional<String> mic;
    if (fields.nextIs(ASN1::TagClass::Context, 3, "SPNEGO NegTokenResp"))
    {
        ASN1::Reader field = fields.readContext(3, "SPNEGO mechListMIC");
        mic = readNonEmptyOctetString(field, "SPNEGO mechListMIC");
    }
    fields.expectEnd("SPNEGO NegTokenResp");

    /// Windows 2000 repeats the response token in the mechListMIC field.
    if (response_token && mic && *response_token == *mic)
        mic.reset();

    if (!response_token && !mic)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: the token has neither a responseToken nor a mechListMIC");

    negotiation_state = ACCEPT_INCOMPLETE;

    String reply_token;
    if (response_token)
    {
        if (mechanism.isEstablished())
            throw Exception(ErrorCodes::KERBEROS_ERROR,
                "SPNEGO: a mechanism token came after the mechanism context was established");
        reply_token = callMechanism(*response_token);
    }

    std::optional<String> mic_to_send;
    bool send_reply = true;
    if (mechanism.isEstablished() && mechanism.integrityAvailable())
    {
        mic_to_send = processMIC(mic, !reply_token.empty());
        /// Both MICs are exchanged and ours went out earlier: nothing is left to say (MIT krb5 sends no token).
        if (mic_sent && mic_received && !mic_to_send && reply_token.empty())
            send_reply = false;
    }

    String reply;
    if (send_reply)
        reply = buildNegTokenResp(negotiation_state, {}, reply_token, mic_to_send);
    state = negotiation_state == ACCEPT_COMPLETED ? State::Established : State::Negotiating;
    return reply;
}

String SPNEGOAcceptor::callMechanism(std::string_view token)
{
    /// The first token must be framed with an OID of the negotiated mechanism. Windows lists the Microsoft OID
    /// but frames its token with the right one, so both are accepted.
    if (!mechanism_called)
    {
        if (token.starts_with(NTLMSSP_SIGNATURE))
            throwNTLMNotSupported();
        Framing framing = parseFraming(token, "the SPNEGO mechanism token");
        if (!isKerberosMechanism(framing.mechanism))
            throw Exception(ErrorCodes::KERBEROS_ERROR,
                "SPNEGO: the mechanism token is for {}, but Kerberos 5 was negotiated", describeMechanism(framing.mechanism));
        mechanism_called = true;
    }

    String reply = mechanism.acceptToken(token);
    if (mechanism.isEstablished() && (!mic_required || !mechanism.integrityAvailable()))
        negotiation_state = ACCEPT_COMPLETED;
    return reply;
}

std::optional<String> SPNEGOAcceptor::processMIC(const std::optional<String> & mic, bool sending_token)
{
    if (mic)
    {
        if (mic_received)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: the initiator sent a second mechListMIC");
    }
    else if (mic_required && !sending_token)
    {
        /// The initiator sent its last mechanism token, so its MIC had to come with it.
        throw Exception(ErrorCodes::KERBEROS_ERROR, "SPNEGO: the initiator did not send the required mechListMIC");
    }

    if (mic)
    {
        try
        {
            mechanism.verifyMIC(mech_types_encoding, *mic);
        }
        catch (Exception & e)
        {
            e.addMessage("while verifying the SPNEGO mechListMIC");
            throw;
        }
        /// If the initiator sent a MIC, we must send one too.
        mic_required = true;
        mic_received = true;
    }

    std::optional<String> mic_to_send;
    if (mic_required && !mic_sent)
    {
        mic_to_send = mechanism.getMIC(mech_types_encoding);
        mic_sent = true;
    }

    if (mic_sent && mic_received)
        negotiation_state = ACCEPT_COMPLETED;
    else if (mic_required)
        negotiation_state = ACCEPT_INCOMPLETE;
    return mic_to_send;
}

}

}
