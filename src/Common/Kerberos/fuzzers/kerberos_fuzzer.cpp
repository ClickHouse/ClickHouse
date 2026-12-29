#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerGSS.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerHelpers.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerKDC.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerSPNEGO.h>

#include <algorithm>
#include <cstdlib>
#include <iterator>

/// All fuzzers of our Kerberos implementation. The first byte of the input selects the entry point, the rest is its input.

using namespace DB;
using namespace DB::Kerberos;
using namespace DB::Kerberos::Fuzzing;

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size);

namespace
{

template <typename Read, typename Write>
void checkPrimitive(const ASN1::Element & element, Read && read, Write && write)
{
    runCatchingExpected([&]
    {
        ASN1::Reader reader(element.encoding);
        auto value = read(reader);
        reader.expectEnd("element");
        ASN1::Writer writer;
        write(writer, value);
        if (writer.data() != element.encoding)
            abort();
    });
}

void walkASN1(ASN1::Reader & reader)
{
    using ASN1::Reader;
    using ASN1::Writer;
    namespace UniversalTag = ASN1::UniversalTag;
    while (!reader.empty())
    {
        ASN1::Element element = reader.readElement("element");
        if (element.tag.constructed)
        {
            Reader inner = reader.enter(element, "element");
            walkASN1(inner);
            continue;
        }

        if (element.tag.tag_class != ASN1::TagClass::Universal)
            continue;
        switch (element.tag.number)
        {
            case UniversalTag::INTEGER:
                checkPrimitive(element, [](Reader & r) { return r.readInteger("INTEGER"); }, [](Writer & w, Int64 v) { w.writeInteger(v); });
                runCatchingExpected([&] { Reader(element.encoding).readInt32("Int32"); });
                runCatchingExpected([&] { Reader(element.encoding).readUInt32("UInt32"); });
                runCatchingExpected([&] { Reader(element.encoding).readUInt32AllowingNegative("UInt32"); });
                break;
            case UniversalTag::ENUMERATED:
                checkPrimitive(element, [](Reader & r) { return r.readEnumerated("ENUMERATED"); }, [](Writer & w, Int64 v) { w.writeEnumerated(v); });
                break;
            case UniversalTag::OCTET_STRING:
                checkPrimitive(element, [](Reader & r) { return r.readOctetString("OCTET STRING"); },
                    [](Writer & w, const String & v) { w.writeOctetString(v); });
                break;
            case UniversalTag::GENERAL_STRING:
                checkPrimitive(element, [](Reader & r) { return r.readGeneralString("GeneralString"); },
                    [](Writer & w, const String & v) { w.writeGeneralString(v); });
                break;
            case UniversalTag::GENERALIZED_TIME:
                checkPrimitive(element, [](Reader & r) { return r.readGeneralizedTime("GeneralizedTime"); },
                    [](Writer & w, Int64 v) { w.writeGeneralizedTime(v); });
                break;
            case UniversalTag::OBJECT_IDENTIFIER:
                checkPrimitive(element, [](Reader & r) { return String(r.readObjectIdentifier("OBJECT IDENTIFIER")); },
                    [](Writer & w, const String & v)
                    {
                        ASN1::objectIdentifierToString(v);
                        w.writeObjectIdentifier(v);
                    });
                break;
            case UniversalTag::BIT_STRING:
                runCatchingExpected([&]
                {
                    const UInt32 flags = Reader(element.encoding).readFlags("BIT STRING");
                    Writer writer;
                    writer.writeFlags(flags);
                    if (Reader(writer.data()).readFlags("BIT STRING") != flags)
                        abort();
                });
                break;
            default:
                break;
        }
    }
}

/// Walks any DER structure and reads each primitive element with every typed reader.
/// What a reader accepts must encode back to the same bytes.
void fuzzASN1(std::string_view data)
{
    runCatchingExpected([&]
    {
        ASN1::Reader reader(data);
        walkASN1(reader);
    });
    runCatchingExpected([&]
    {
        ASN1::Reader reader(data);
        const ASN1::Element element = reader.readElement("element");
        ASN1::Writer writer;
        writer.writeElement(element.tag, element.contents);
        ASN1::Writer encoded;
        encoded.writeEncoded(element.encoding);
        if (writer.data() != element.encoding || encoded.data() != element.encoding)
            abort();
    });
}

void checkPrincipal(const PrincipalName & name)
{
    if (name.components.empty())
        return;
    std::optional<PrincipalName> parsed;
    runCatchingExpected([&] { parsed = PrincipalName::parse(name.toString()); });
    if (parsed && !(*parsed == name))
        abort();
}

/// Decodes with `decode`, then `decode(encode(value))` must encode to the same bytes. Exceptions from encoding are findings.
template <typename Decode, typename Encode, typename Check>
void checkMessage(std::string_view der, Decode && decode, Encode && encode, Check && check)
{
    std::optional<decltype(decode(der))> value;
    runCatchingExpected([&] { value = decode(der); });
    if (!value)
        return;
    check(*value);
    const String first = encode(*value);
    if (encode(decode(first)) != first)
        abort();
}

void checkAuthorizationData(const AuthorizationData & authorization_data)
{
    runCatchingExpected([&] { checkAuthorizationDataIsIgnorable(authorization_data, "fuzzed message"); });
}

/// The first byte selects the decoder of a Kerberos message, the rest is the DER.
void fuzzMessages(std::string_view data)
{
    Input input(data);
    const UInt8 selector = input.byte() % 12;
    const std::string_view der = input.remaining();
    runCatchingExpected([&] { peekMessageType(der); });

    auto no_check = [](const auto &) {};
    switch (selector)
    {
        case 0:
            checkMessage(der, decodeTicket, encodeTicket, [](const Ticket & ticket) { checkPrincipal(ticket.server); });
            break;
        case 1:
            checkMessage(der, decodeEncTicketPart, encodeEncTicketPart, [](const EncTicketPart & part)
            {
                checkPrincipal(part.client);
                checkAuthorizationData(part.authorization_data);
            });
            break;
        case 2:
        case 3:
        {
            const Int32 type = selector == 2 ? MessageType::AS_REP : MessageType::TGS_REP;
            checkMessage(der, [type](std::string_view bytes) { return decodeKDCReply(bytes, type); },
                [type](const KDCReply & reply) { return encodeKDCReply(type, reply.client, reply.ticket_der, reply.encrypted_part); },
                [](const KDCReply & reply)
                {
                    checkPrincipal(reply.client);
                    checkPrincipal(reply.ticket.server);
                    if (encodeTicket(decodeTicket(reply.ticket_der)) != encodeTicket(reply.ticket))
                        abort();
                });
            break;
        }
        case 4:
            checkMessage(der, decodeEncKDCReplyPart,
                [](const EncKDCReplyPart & part) { return encodeEncKDCReplyPart(part, MessageType::ENC_AS_REP_PART); },
                [](const EncKDCReplyPart & part) { checkPrincipal(part.server); });
            break;
        case 5:
        {
            std::optional<KRBError> error;
            runCatchingExpected([&] { error = decodeKRBError(der); });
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
            checkMessage(der, decodeMethodData, encodeMethodData, no_check);
            break;
        case 7:
            runCatchingExpected([&] { decodeETypeInfo2(der); });
            break;
        case 8:
            checkMessage(der, decodeAPRequest,
                [](const APRequest & request) { return encodeAPRequest(request.options, request.ticket_der, request.authenticator); },
                [](const APRequest & request) { checkPrincipal(request.ticket.server); });
            break;
        case 9:
            checkMessage(der, decodeAuthenticator, encodeAuthenticator, [](const Authenticator & authenticator)
            {
                checkPrincipal(authenticator.client);
                checkAuthorizationData(authenticator.authorization_data);
            });
            break;
        case 10:
            checkMessage(der, decodeAPReply, encodeAPReply, no_check);
            break;
        default:
            checkMessage(der, decodeEncAPReplyPart, encodeEncAPReplyPart, no_check);
            break;
    }
}

/// Parses a keytab file and runs every lookup on the result.
void fuzzKeytab(std::string_view data)
{
    std::optional<Keytab> keytab;
    runCatchingExpected([&] { keytab = Keytab::parse(data); });
    if (!keytab)
        return;

    (void)keytab->hasAnySupportedKey();
    (void)keytab->findAllKeys();
    const auto principals = keytab->getPrincipals();
    for (size_t i = 0; i < std::min<size_t>(principals.size(), 16); ++i)
    {
        const PrincipalName & principal = principals[i];
        (void)principal.toString();
        (void)keytab->hasSupportedKey(principal);
        (void)keytab->getEncryptionTypes(principal);
        for (const KeytabEntry * entry : keytab->findKeys(principal))
        {
            if (!isSupportedEncryptionType(entry->key.type) || !(entry->principal == principal))
                abort();
        }
    }
    for (size_t i = 0; i < std::min<size_t>(keytab->getEntries().size(), 16); ++i)
    {
        const KeytabEntry & entry = keytab->getEntries()[i];
        for (const KeytabEntry * found : keytab->findKeys(entry.principal, entry.key.type, entry.kvno))
        {
            if (entry.key.type != 0 && found->key.type != entry.key.type)
                abort();
        }
        (void)keytab->findAllKeys(entry.key.type, entry.kvno);
    }
}

/// Parses a credential cache. On success the serialized contents must parse again to the same contents.
void fuzzCredentialCache(std::string_view data)
{
    std::optional<CredentialCacheContents> contents;
    runCatchingExpected([&] { contents = parseCredentialCache(data); });
    if (!contents)
        return;

    const String serialized = serializeCredentialCache(*contents);
    const CredentialCacheContents reparsed = parseCredentialCache(serialized);
    if (reparsed.credentials.size() != contents->credentials.size() || !(reparsed.default_principal == contents->default_principal)
        || serializeCredentialCache(reparsed) != serialized)
        abort();

    (void)contents->findTicketGrantingTicket();
    CredentialCacheContents updated = *contents;
    for (size_t i = 0; i < std::min<size_t>(contents->credentials.size(), 16); ++i)
    {
        const Credential & credential = contents->credentials[i];
        const Credential * found = contents->findCredential(credential.server, &credential.client);
        if (found && (found->is_user_to_user || !(found->server == credential.server)))
            abort();
        contents->findCredential(credential.server);
        if (credential.server.components.size() == 2)
            (void)contents->findTicketGrantingTicket(credential.server.components[1]);
        updated.addOrReplace(credential);
        updated.addOrReplaceIfNotOlder(credential);
    }
    updated.removeExpired(NOW);
}

using EntryPoint = void (*)(std::string_view);

constexpr EntryPoint ENTRY_POINTS[] = {
    fuzzASN1, fuzzMessages, fuzzKeytab, fuzzCredentialCache, fuzzKDCReply, fuzzGSSAcceptor, fuzzGSSMessage, fuzzSPNEGO};

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    static const bool time_is_fixed = []
    {
        setTimeSourceForTests([] { return Time{NOW, 123456}; });
        return true;
    }();
    (void)time_is_fixed;

    if (size == 0)
        return 0;
    ENTRY_POINTS[data[0] % std::size(ENTRY_POINTS)](std::string_view(reinterpret_cast<const char *>(data) + 1, size - 1));
    return 0;
}
