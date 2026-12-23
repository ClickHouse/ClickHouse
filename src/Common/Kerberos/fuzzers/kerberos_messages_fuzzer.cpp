#include <Common/Kerberos/Messages.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerHelpers.h>

#include <cstdlib>

/// The decoders of Kerberos messages. The first byte of the input selects the decoder, the rest is the DER.
/// When a message decodes and an encoder exists, the encoding of the decoded message must decode again and encode to
/// the same bytes. Principal names must survive printing and parsing.

using namespace DB;
using namespace DB::Kerberos;

namespace
{

void checkPrincipal(const PrincipalName & name)
{
    if (name.components.empty())
        return;
    String text = name.toString();
    std::optional<PrincipalName> parsed;
    Fuzzing::runCatchingExpected([&] { parsed = PrincipalName::parse(text); });
    if (parsed && !(*parsed == name))
        abort();
}

void checkAuthorizationData(const AuthorizationData & authorization_data)
{
    Fuzzing::runCatchingExpected([&] { checkAuthorizationDataIsIgnorable(authorization_data, "fuzzed message"); });
}

/// `decode(encode(decode(x)))` encodes to the same bytes as `decode(x)`. Exceptions from encoding are findings.
template <typename Value, typename Decode, typename Encode>
void checkRoundTrip(const Value & value, Decode && decode, Encode && encode)
{
    String first = encode(value);
    String second = encode(decode(first));
    if (first != second)
        abort();
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    if (size == 0)
        return 0;
    const UInt8 selector = data[0];
    const std::string_view der(reinterpret_cast<const char *>(data) + 1, size - 1);

    Fuzzing::runCatchingExpected([&] { peekMessageType(der); });

    switch (selector % 12)
    {
        case 0:
        {
            std::optional<Ticket> ticket;
            Fuzzing::runCatchingExpected([&] { ticket = decodeTicket(der); });
            if (ticket)
            {
                checkPrincipal(ticket->server);
                checkRoundTrip(*ticket, decodeTicket, encodeTicket);
            }
            break;
        }
        case 1:
        {
            std::optional<EncTicketPart> part;
            Fuzzing::runCatchingExpected([&] { part = decodeEncTicketPart(der); });
            if (part)
            {
                checkPrincipal(part->client);
                checkAuthorizationData(part->authorization_data);
                checkRoundTrip(*part, decodeEncTicketPart, Fuzzing::encodeEncTicketPart);
            }
            break;
        }
        case 2:
        case 3:
        {
            const Int32 type = selector % 12 == 2 ? MessageType::AS_REP : MessageType::TGS_REP;
            std::optional<KDCReply> reply;
            Fuzzing::runCatchingExpected([&] { reply = decodeKDCReply(der, type); });
            if (reply)
            {
                checkPrincipal(reply->client);
                checkPrincipal(reply->ticket.server);
                if (encodeTicket(decodeTicket(reply->ticket_der)) != encodeTicket(reply->ticket))
                    abort();
                checkRoundTrip(*reply,
                    [type](std::string_view bytes) { return decodeKDCReply(bytes, type); },
                    [type](const KDCReply & value) { return Fuzzing::encodeKDCReply(type, value.client, value.ticket_der, value.encrypted_part); });
            }
            break;
        }
        case 4:
        {
            std::optional<EncKDCReplyPart> part;
            Fuzzing::runCatchingExpected([&] { part = decodeEncKDCReplyPart(der); });
            if (part)
            {
                checkPrincipal(part->server);
                checkRoundTrip(*part, decodeEncKDCReplyPart,
                    [](const EncKDCReplyPart & value) { return Fuzzing::encodeEncKDCReplyPart(value, MessageType::ENC_AS_REP_PART); });
            }
            break;
        }
        case 5:
        {
            std::optional<KRBError> error;
            Fuzzing::runCatchingExpected([&] { error = decodeKRBError(der); });
            if (error)
            {
                errorCodeText(error->error_code);
                checkPrincipal(error->server);
                if (error->client)
                    checkPrincipal(*error->client);
            }
            break;
        }
        case 6:
        {
            std::optional<PreauthenticationDataList> methods;
            Fuzzing::runCatchingExpected([&] { methods = decodeMethodData(der); });
            if (methods)
                checkRoundTrip(*methods, decodeMethodData, Fuzzing::encodeMethodData);
            break;
        }
        case 7:
            Fuzzing::runCatchingExpected([&] { decodeETypeInfo2(der); });
            break;
        case 8:
        {
            std::optional<APRequest> request;
            Fuzzing::runCatchingExpected([&] { request = decodeAPRequest(der); });
            if (request)
            {
                checkPrincipal(request->ticket.server);
                checkRoundTrip(*request, decodeAPRequest,
                    [](const APRequest & value) { return encodeAPRequest(value.options, value.ticket_der, value.authenticator); });
            }
            break;
        }
        case 9:
        {
            std::optional<Authenticator> authenticator;
            Fuzzing::runCatchingExpected([&] { authenticator = decodeAuthenticator(der); });
            if (authenticator)
            {
                checkPrincipal(authenticator->client);
                checkAuthorizationData(authenticator->authorization_data);
                checkRoundTrip(*authenticator, decodeAuthenticator, encodeAuthenticator);
            }
            break;
        }
        case 10:
        {
            std::optional<EncryptedData> reply;
            Fuzzing::runCatchingExpected([&] { reply = decodeAPReply(der); });
            if (reply)
                checkRoundTrip(*reply, decodeAPReply, encodeAPReply);
            break;
        }
        case 11:
        {
            std::optional<EncAPReplyPart> part;
            Fuzzing::runCatchingExpected([&] { part = decodeEncAPReplyPart(der); });
            if (part)
                checkRoundTrip(*part, decodeEncAPReplyPart, encodeEncAPReplyPart);
            break;
        }
        default:
            break;
    }
    return 0;
}
