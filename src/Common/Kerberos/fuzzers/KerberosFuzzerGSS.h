#pragma once

#include <Common/Kerberos/GSSContext.h>
#include <Common/Kerberos/GSSKerberosContext.h>
#include <Common/Kerberos/GSSMessageProtection.h>
#include <Common/Kerberos/GSSToken.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerHelpers.h>

#include <algorithm>

namespace DB::Kerberos::Fuzzing
{

inline Authenticator validAuthenticator(UInt32 gss_flags)
{
    Authenticator authenticator;
    authenticator.client = clientPrincipal();
    authenticator.checksum = Checksum{GSS_CHECKSUM_TYPE, makeAuthenticatorChecksum(gss_flags)};
    authenticator.time = NOW;
    authenticator.microseconds = 1000;
    authenticator.sequence_number = 12345;
    return authenticator;
}

inline String makeAPRequestToken(
    std::string_view mechanism, UInt32 options, std::string_view ticket_der, Int32 authenticator_type, std::string_view authenticator_plaintext)
{
    EncryptedData authenticator;
    authenticator.encryption_type = authenticator_type;
    authenticator.cipher = encrypt(sessionKey(authenticator_type), KeyUsage::AP_REQ_AUTHENTICATOR, authenticator_plaintext);
    return frameKerberosToken(mechanism, GSSTokenId::AP_REQ, encodeAPRequest(options, ticket_der, authenticator));
}

inline PrincipalName readPrincipal(Input & input, const PrincipalName & usual)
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
inline Int64 readTime(Input & input)
{
    return NOW + static_cast<Int16>(input.uint16());
}

inline EncryptionKey readKey(Input & input, Int32 usual_type)
{
    switch (input.byte() % 4)
    {
        case 0: return sessionKey(usual_type);
        case 1: return fixedKey(supportedType(input.byte()), 'k');
        case 2: return EncryptionKey{static_cast<Int32>(static_cast<Int8>(input.byte())), input.shortString()};
        default: return EncryptionKey{usual_type, input.shortString()};
    }
}

inline AuthorizationData readAuthorizationData(Input & input)
{
    AuthorizationData result;
    for (size_t count = input.byte() % 4; count > 0; --count)
        result.push_back(AuthorizationDataEntry{static_cast<Int32>(input.byte() % 10), input.shortString()});
    return result;
}

inline void useEstablished(GSSKerberosContext & context, Input & input)
{
    (void)context.getClientPrincipal().toString();
    gssFlagsToString(context.getFlags());
    context.wrap("message", input.flag() && (context.getFlags() & GSSFlag::CONFIDENTIALITY));
    context.getMIC("message");
    const String token = input.string();
    runCatchingExpected([&] { context.unwrap(token); });
    runCatchingExpected([&] { context.verifyMIC("message", token); });
}

inline void runAcceptor(std::string_view token, std::optional<PrincipalName> acceptor_principal, Input & rest)
{
    GSSKerberosAcceptor acceptor(serviceKeytab(), std::move(acceptor_principal), GSSKerberosAcceptor::DEFAULT_CLOCK_SKEW, makeEmptyReplayCache());
    String reply;
    runCatchingExpected([&] { reply = acceptor.step(token); });
    if (!acceptor.isComplete())
        return;
    if (!(acceptor.getServerPrincipal() == servicePrincipal()))
        abort();
    (void)acceptor.getTicketEndTime();
    if (!reply.empty())
        parseKerberosToken(reply);
    useEstablished(acceptor, rest);
}

/// The input chooses the fields of the ticket and of the authenticator, which are encrypted with the right keys.
inline void fuzzStructuredAPRequest(Input & input)
{
    const Int32 ticket_type = supportedType(input.byte());
    const Int32 session_type = supportedType(input.byte());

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
    Authenticator authenticator = validAuthenticator(input.uint32() & ~GSSFlag::DELEGATION);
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
    runCatchingExpected([&]
    {
        const Int32 authenticator_type = isSupportedEncryptionType(part.key.type) ? part.key.type : supportedType(static_cast<UInt8>(part.key.type + 3));
        token = makeAPRequestToken(mechanism, options, makeServiceTicket(ticket_type, key_version, encodeEncTicketPart(part)),
            authenticator_type, encodeAuthenticator(authenticator));
    });
    if (!token.empty())
        runAcceptor(token, std::move(acceptor_principal), input);
}

/// The initiator gets the input as the reply token: raw, as the plaintext of `EncAPRepPart`, or as its fields.
inline void fuzzInitiatorReply(Input & input)
{
    const Int32 session_type = supportedType(input.byte());
    const UInt32 requested = GSSFlag::MUTUAL | (input.byte() & (GSSFlag::REPLAY | GSSFlag::SEQUENCE));
    GSSKerberosInitiator initiator(serviceCredential(session_type, session_type), requested);
    initiator.step("");

    String reply;
    const UInt8 kind = input.byte() % 4;
    runCatchingExpected([&]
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

    runCatchingExpected([&] { initiator.step(reply); });
    if (initiator.isComplete())
        useEstablished(initiator, input);
}

/// The GSS-API Kerberos acceptor with a fixed keytab, and the initiator processing the reply of an acceptor.
/// The first byte selects the mode: the input is the initiator token (0), the plaintext of the authenticator (1)
/// or of the ticket (2) in an otherwise valid AP-REQ, the fields of both (3), or the reply to the initiator (4).
inline void fuzzGSSAcceptor(std::string_view data)
{
    Input input(data);
    Input none({});
    const UInt8 mode = input.byte() % 5;
    switch (mode)
    {
        case 0:
            runAcceptor(input.remaining(), std::nullopt, none);
            break;
        case 1:
        case 2:
        {
            const Int32 type = supportedType(input.byte());
            String token;
            runCatchingExpected([&]
            {
                const String ticket_plaintext = mode == 1 ? encodeEncTicketPart(validTicketPart(type)) : String(input.remaining());
                const String authenticator_plaintext = mode == 2 ? encodeAuthenticator(validAuthenticator(GSSFlag::MUTUAL)) : String(input.remaining());
                token = makeAPRequestToken(ASN1::ObjectIdentifier::KERBEROS_5, APOption::MUTUAL_REQUIRED,
                    makeServiceTicket(type, SERVICE_KEY_VERSION, ticket_plaintext), type, authenticator_plaintext);
            });
            runAcceptor(token, std::nullopt, none);
            break;
        }
        case 3:
            fuzzStructuredAPRequest(input);
            break;
        default:
            fuzzInitiatorReply(input);
            break;
    }
}

inline constexpr size_t TOKEN_HEADER_SIZE = 16;

/// A header of a Wrap or MIC token with fuzzer-chosen fields.
inline String readTokenHeader(Input & input, UInt16 token_id)
{
    String header(TOKEN_HEADER_SIZE, '\xFF');
    unalignedStoreBigEndian<UInt16>(header.data(), input.flag() ? token_id : input.uint16());
    header[2] = static_cast<char>(input.byte() & 0x07);
    if (input.flag())
    {
        const std::string_view filler = input.bytes(5);
        std::copy(filler.begin(), filler.end(), header.begin() + 3);
    }
    unalignedStoreBigEndian<UInt64>(header.data() + 8, input.byte());
    return header;
}

/// Unwraps or verifies a token that the side with `key` would accept if the fields are right.
template <typename Context>
void receiveForgedToken(Input & input, Context & receiver, const EncryptionKey & key, bool initiator_sends)
{
    const UInt8 kind = input.byte() % 3;
    String header = readTokenHeader(input, kind == 2 ? 0x0404 : 0x0504);
    if (kind == 2)
    {
        const String message = input.shortString();
        const Int32 usage = initiator_sends ? KeyUsage::GSS_INITIATOR_SIGN : KeyUsage::GSS_ACCEPTOR_SIGN;
        const String token = header + checksum(key, usage, message + header);
        runCatchingExpected([&] { receiver.verifyMIC(message, token); });
        return;
    }

    const bool sealed = kind == 0;
    header[2] = static_cast<char>(sealed ? header[2] | 0x02 : header[2] & ~0x02);
    UInt16 extra_count;
    if (sealed)
        extra_count = input.byte() % 32;
    else
        extra_count = input.flag() ? static_cast<UInt16>(checksumSize(key.type)) : input.uint16();
    unalignedStoreBigEndian<UInt16>(header.data() + 4, extra_count);
    const UInt16 rotation = input.uint16();
    unalignedStoreBigEndian<UInt16>(header.data() + 6, rotation);
    const Int32 usage = initiator_sends ? KeyUsage::GSS_INITIATOR_SEAL : KeyUsage::GSS_ACCEPTOR_SEAL;
    String payload;
    if (sealed)
    {
        String plaintext = input.shortString();
        plaintext.append(input.byte() % 32, '\xFF');
        plaintext += input.flag() ? String(input.bytes(TOKEN_HEADER_SIZE)) : header;
        payload = encrypt(key, usage, plaintext);
    }
    else
    {
        const String message = input.shortString();
        String signed_header = header;
        unalignedStoreBigEndian<UInt32>(signed_header.data() + 4, 0);
        payload = message + checksum(key, usage, message + signed_header);
    }
    std::rotate(payload.begin(), payload.end() - (rotation % payload.size()), payload.end());
    const String token = header + payload;
    runCatchingExpected([&] { receiver.unwrap(token); });
}

/// Changes the byte that the input chooses. Returns its position if the token changed.
inline std::optional<size_t> changeTokenByte(Input & input, String & token)
{
    const UInt16 position = input.uint16();
    const UInt8 value = input.byte();
    if (position >= token.size() || static_cast<UInt8>(token[position]) == value)
        return std::nullopt;
    token[position] = static_cast<char>(value);
    return position;
}

/// Up to 32 operations on both sides. A token that the receiver accepts must give back what the sender wrapped,
/// and must not be accepted twice when replays are detected.
template <typename Context>
void runMessageOperations(Context & initiator, Context & acceptor, const EncryptionKey * known_key, bool replay_protected, Input & input)
{
    for (size_t operation = 0; operation < 32 && !input.empty(); ++operation)
    {
        const UInt8 code = input.byte();
        const bool initiator_receives = code & 1;
        Context & sender = initiator_receives ? acceptor : initiator;
        Context & receiver = initiator_receives ? initiator : acceptor;
        switch ((code >> 1) % 6)
        {
            case 0:
            {
                const String token = input.string();
                runCatchingExpected([&] { receiver.unwrap(token); });
                break;
            }
            case 1:
            {
                const String message = input.shortString();
                const String token = input.shortString();
                runCatchingExpected([&] { receiver.verifyMIC(message, token); });
                break;
            }
            case 2:
            {
                const String message = input.shortString();
                const bool confidential = input.flag();
                String token = sender.wrap(message, confidential);
                const std::optional<size_t> changed = changeTokenByte(input, token);
                std::optional<GSSMessageProtection::Unwrapped> result;
                runCatchingExpected([&] { result = receiver.unwrap(token); });
                /// Only the rotation count is not protected; any other change must be detected.
                if (result && changed && (*changed < 6 || *changed > 7))
                    abort();
                if (result && (result->message != message || result->confidential != confidential))
                    abort();
                if (input.flag())
                {
                    bool accepted_again = false;
                    runCatchingExpected([&]
                    {
                        receiver.unwrap(token);
                        accepted_again = true;
                    });
                    if (result && accepted_again && replay_protected)
                        abort();
                }
                break;
            }
            case 3:
            {
                const String message = input.shortString();
                String token = sender.getMIC(message);
                const bool changed = changeTokenByte(input, token).has_value();
                bool accepted = false;
                runCatchingExpected([&]
                {
                    receiver.verifyMIC(message, token);
                    accepted = true;
                });
                if (accepted && changed)
                    abort();
                if (input.flag())
                {
                    bool accepted_again = false;
                    runCatchingExpected([&]
                    {
                        receiver.verifyMIC(message, token);
                        accepted_again = true;
                    });
                    if (accepted && accepted_again && replay_protected)
                        abort();
                }
                break;
            }
            case 4:
            {
                for (size_t i = input.byte() % 80; i > 0; --i)
                    sender.getMIC("");
                break;
            }
            default:
            {
                if (known_key)
                    receiveForgedToken(input, receiver, *known_key, !initiator_receives);
                break;
            }
        }
    }
}

/// Per-message tokens (Wrap and MIC of RFC 4121) on both sides of a context. The first byte selects the context:
/// an established pair of our initiator and acceptor, or a pair of `GSSMessageProtection` with a known key, for which
/// the harness forges tokens with fuzzer-chosen plaintext and headers.
inline void fuzzGSSMessage(std::string_view data)
{
    Input input(data);
    if (input.byte() & 1)
    {
        const Int32 ticket_type = supportedType(input.byte());
        const Int32 session_type = supportedType(input.byte());
        const UInt32 requested = input.byte() & (GSSFlag::MUTUAL | GSSFlag::REPLAY | GSSFlag::SEQUENCE);
        GSSKerberosInitiator initiator(serviceCredential(ticket_type, session_type), requested);
        GSSKerberosAcceptor acceptor(serviceKeytab(), std::nullopt, GSSKerberosAcceptor::DEFAULT_CLOCK_SKEW, makeEmptyReplayCache());
        const String reply = acceptor.step(initiator.step(""));
        if (!initiator.isComplete())
            initiator.step(reply);
        if (!initiator.isComplete() || !acceptor.isComplete())
            abort();
        runMessageOperations<GSSKerberosContext>(
            initiator, acceptor, nullptr, (requested & (GSSFlag::REPLAY | GSSFlag::SEQUENCE)) != 0, input);
        return;
    }

    const Int32 type = supportedType(input.byte());
    const UInt8 options = input.byte();
    const EncryptionKey key = fixedKey(type, 'k');
    const UInt64 initiator_sequence_number = input.flag() ? input.byte() : (UInt64(input.uint32()) << 32) | input.uint32();
    const UInt64 acceptor_sequence_number = input.flag() ? input.byte() : (UInt64(input.uint32()) << 32) | input.uint32();

    GSSMessageProtection::Parameters parameters;
    parameters.key = key;
    parameters.key_is_acceptor_subkey = options & 1;
    parameters.replay_detection = options & 2;
    parameters.sequence_detection = options & 4;
    parameters.is_initiator = true;
    parameters.send_sequence_number = initiator_sequence_number;
    parameters.receive_sequence_number = acceptor_sequence_number;
    GSSMessageProtection initiator(parameters);
    parameters.is_initiator = false;
    parameters.send_sequence_number = acceptor_sequence_number;
    parameters.receive_sequence_number = initiator_sequence_number;
    GSSMessageProtection acceptor(parameters);
    runMessageOperations(initiator, acceptor, &key, (options & 6) != 0, input);
}

}
