#include <Common/Kerberos/Messages.h>

#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>

#include <limits>
#include <tuple>

namespace DB
{

namespace ErrorCodes
{
    extern const int KERBEROS_ERROR;
    extern const int LOGICAL_ERROR;
}

namespace Kerberos
{

namespace
{

using ASN1::Element;
using ASN1::FieldReader;
using ASN1::Reader;
using ASN1::Tag;
using ASN1::TagClass;
using ASN1::Writer;

constexpr Int64 PROTOCOL_VERSION = 5;
constexpr Int32 MAX_MICROSECONDS = 999999;

[[noreturn]] void throwInvalid(std::string_view what, std::string_view reason)
{
    throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid {}: {}", what, reason);
}

Int32 readMicroseconds(Reader & reader, std::string_view what)
{
    Int32 value = reader.readInt32(what);
    if (value < 0 || value > MAX_MICROSECONDS)
        throwInvalid(what, fmt::format("microseconds {} out of range", value));
    return value;
}

/// Called before an element is appended to a decoded list that already has `size` elements.
void checkListSize(size_t size, std::string_view what)
{
    if (size >= MAX_DECODED_LIST_SIZE)
        throwInvalid(what, fmt::format("more than {} elements", MAX_DECODED_LIST_SIZE));
}

void writeMicroseconds(Writer & writer, Int32 value)
{
    if (value < 0 || value > MAX_MICROSECONDS)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot encode microseconds {}: out of range", value);
    writer.writeInteger(value);
}

/// `[n] pvno INTEGER (5)`.
void readProtocolVersion(FieldReader & fields, UInt32 number, std::string_view what)
{
    Int64 version = fields.required(number, what, &Reader::readInteger);
    if (version != PROTOCOL_VERSION)
        throwInvalid(what, fmt::format("protocol version {}, expected 5", version));
}

/// `[n] msg-type INTEGER`.
void readMessageTypeField(FieldReader & fields, UInt32 number, Int32 expected, std::string_view what)
{
    Int64 type = fields.required(number, what, &Reader::readInteger);
    if (type != expected)
        throwInvalid(what, fmt::format("message type {}, expected {}", type, expected));
}

/// Opens the outer `APPLICATION n` of a message and the SEQUENCE in it, checking that nothing follows either.
FieldReader openMessage(Reader & top, Int32 application_number, std::string_view what)
{
    Reader application = top.readApplication(application_number, what);
    top.expectEnd(what);
    Reader sequence = application.readSequence(what);
    application.expectEnd(what);
    return FieldReader(sequence, what);
}

FieldReader openSequence(Reader & reader, std::string_view what)
{
    return FieldReader(reader.readSequence(what), what);
}

/// `PrincipalName ::= SEQUENCE { name-type [0] Int32, name-string [1] SEQUENCE OF KerberosString }`.
PrincipalName readPrincipalName(Reader & reader, std::string_view what)
{
    FieldReader fields = openSequence(reader, what);
    PrincipalName name;
    name.type = fields.required(0, "PrincipalName.name-type", &Reader::readInt32);
    name.components = fields.required(1, "PrincipalName.name-string", [](Reader & field)
    {
        Reader components = field.readSequence("PrincipalName.name-string");
        VectorWithMemoryTracking<String> result;
        while (!components.empty())
        {
            checkListSize(result.size(), "PrincipalName.name-string");
            result.push_back(components.readGeneralString("PrincipalName.name-string"));
        }
        return result;
    });
    fields.finish();
    if (name.components.empty())
        throwInvalid(what, "principal name without components");
    return name;
}

void writePrincipalName(Writer & writer, const PrincipalName & name)
{
    if (name.components.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Cannot encode a principal name without components");
    writer.writeSequence([&](Writer & sequence)
    {
        sequence.writeContext(0, [&](Writer & field) { field.writeInteger(name.type); });
        sequence.writeContext(1, [&](Writer & field)
        {
            field.writeSequence([&](Writer & components)
            {
                for (const auto & component : name.components)
                    components.writeGeneralString(component);
            });
        });
    });
}

/// `EncryptionKey ::= SEQUENCE { keytype [0] Int32, keyvalue [1] OCTET STRING }`.
EncryptionKey readEncryptionKey(Reader & reader)
{
    FieldReader fields = openSequence(reader, "EncryptionKey");
    EncryptionKey key;
    key.type = fields.required(0, "EncryptionKey.keytype", &Reader::readInt32);
    key.value = fields.required(1, "EncryptionKey.keyvalue", &Reader::readOctetString);
    fields.finish();
    return key;
}

void writeEncryptionKey(Writer & writer, const EncryptionKey & key)
{
    writer.writeSequence([&](Writer & sequence)
    {
        sequence.writeContext(0, [&](Writer & field) { field.writeInteger(key.type); });
        sequence.writeContext(1, [&](Writer & field) { field.writeOctetString(key.value); });
    });
}

/// `EncryptedData ::= SEQUENCE { etype [0] Int32, kvno [1] UInt32 OPTIONAL, cipher [2] OCTET STRING }`.
EncryptedData readEncryptedData(Reader & reader)
{
    FieldReader fields = openSequence(reader, "EncryptedData");
    EncryptedData data;
    data.encryption_type = fields.required(0, "EncryptedData.etype", &Reader::readInt32);
    data.key_version = fields.optional(1, "EncryptedData.kvno", &Reader::readUInt32AllowingNegative);
    data.cipher = fields.required(2, "EncryptedData.cipher", &Reader::readOctetString);
    fields.finish();
    return data;
}

void writeEncryptedData(Writer & writer, const EncryptedData & data)
{
    writer.writeSequence([&](Writer & sequence)
    {
        sequence.writeContext(0, [&](Writer & field) { field.writeInteger(data.encryption_type); });
        if (data.key_version)
        {
            /// Written as `Int32` like MIT does, because MIT decodes the key version as `Int32`.
            Int32 key_version = static_cast<Int32>(*data.key_version);
            sequence.writeContext(1, [&](Writer & field) { field.writeInteger(key_version); });
        }
        sequence.writeContext(2, [&](Writer & field) { field.writeOctetString(data.cipher); });
    });
}

/// `Checksum ::= SEQUENCE { cksumtype [0] Int32, checksum [1] OCTET STRING }`.
Checksum readChecksum(Reader & reader)
{
    FieldReader fields = openSequence(reader, "Checksum");
    Checksum checksum;
    checksum.type = fields.required(0, "Checksum.cksumtype", &Reader::readInt32);
    checksum.value = fields.required(1, "Checksum.checksum", &Reader::readOctetString);
    fields.finish();
    return checksum;
}

void writeChecksum(Writer & writer, const Checksum & checksum)
{
    writer.writeSequence([&](Writer & sequence)
    {
        sequence.writeContext(0, [&](Writer & field) { field.writeInteger(checksum.type); });
        sequence.writeContext(1, [&](Writer & field) { field.writeOctetString(checksum.value); });
    });
}

/// `PA-DATA ::= SEQUENCE { padata-type [1] Int32, padata-value [2] OCTET STRING }` (the first tag is 1).
PreauthenticationDataList readPreauthenticationDataList(Reader & reader, std::string_view what)
{
    Reader list = reader.readSequence(what);
    PreauthenticationDataList result;
    while (!list.empty())
    {
        checkListSize(result.size(), what);
        FieldReader fields = openSequence(list, "PA-DATA");
        PreauthenticationData data;
        data.type = fields.required(1, "PA-DATA.padata-type", &Reader::readInt32);
        data.value = fields.required(2, "PA-DATA.padata-value", &Reader::readOctetString);
        fields.finish();
        result.push_back(std::move(data));
    }
    return result;
}

void writePreauthenticationDataList(Writer & writer, const PreauthenticationDataList & list)
{
    writer.writeSequence([&](Writer & sequence)
    {
        for (const auto & data : list)
        {
            sequence.writeSequence([&](Writer & element)
            {
                element.writeContext(1, [&](Writer & field) { field.writeInteger(data.type); });
                element.writeContext(2, [&](Writer & field) { field.writeOctetString(data.value); });
            });
        }
    });
}

/// A SEQUENCE OF `SEQUENCE { [0] Int32, [1] OCTET STRING }`, the shape of `HostAddresses` and `AuthorizationData`.
template <typename Entry>
VectorWithMemoryTracking<Entry> readTypedValueList(Reader & reader, std::string_view what)
{
    Reader list = reader.readSequence(what);
    VectorWithMemoryTracking<Entry> result;
    while (!list.empty())
    {
        checkListSize(result.size(), what);
        FieldReader fields = openSequence(list, what);
        Int32 type = fields.required(0, what, &Reader::readInt32);
        String value = fields.required(1, what, &Reader::readOctetString);
        fields.finish();
        result.push_back(Entry{type, std::move(value)});
    }
    return result;
}

HostAddresses readHostAddresses(Reader & reader)
{
    return readTypedValueList<HostAddress>(reader, "HostAddresses");
}

AuthorizationData readAuthorizationData(Reader & reader)
{
    return readTypedValueList<AuthorizationDataEntry>(reader, "AuthorizationData");
}

void writeAuthorizationData(Writer & writer, const AuthorizationData & authorization_data)
{
    writer.writeSequence([&](Writer & list)
    {
        for (const auto & entry : authorization_data)
        {
            list.writeSequence([&](Writer & element)
            {
                element.writeContext(0, [&](Writer & field) { field.writeInteger(entry.type); });
                element.writeContext(1, [&](Writer & field) { field.writeOctetString(entry.data); });
            });
        }
    });
}

TransitedEncoding readTransited(Reader & reader)
{
    FieldReader fields = openSequence(reader, "TransitedEncoding");
    TransitedEncoding transited;
    transited.type = fields.required(0, "TransitedEncoding.tr-type", &Reader::readInt32);
    transited.contents = fields.required(1, "TransitedEncoding.contents", &Reader::readOctetString);
    fields.finish();
    return transited;
}

/// `LastReq ::= SEQUENCE OF SEQUENCE { lr-type [0] Int32, lr-value [1] KerberosTime }`.
bool validateLastRequest(Reader & reader)
{
    Reader list = reader.readSequence("LastReq");
    for (size_t count = 0; !list.empty(); ++count)
    {
        checkListSize(count, "LastReq");
        FieldReader fields = openSequence(list, "LastReq");
        fields.required(0, "LastReq.lr-type", &Reader::readInt32);
        fields.required(1, "LastReq.lr-value", &Reader::readGeneralizedTime);
        fields.finish();
    }
    return true;
}

bool validateMethodData(Reader & reader)
{
    readPreauthenticationDataList(reader, "METHOD-DATA");
    return true;
}

/// The fields of a `Ticket` inside its `APPLICATION 1`.
Ticket readTicketContents(Reader & application)
{
    Reader sequence = application.readSequence("Ticket");
    application.expectEnd("Ticket");
    FieldReader fields(sequence, "Ticket");
    readProtocolVersion(fields, 0, "Ticket.tkt-vno");
    Ticket ticket;
    String realm = fields.required(1, "Ticket.realm", &Reader::readGeneralString);
    ticket.server = fields.required(2, "Ticket.sname", readPrincipalName);
    ticket.server.realm = std::move(realm);
    ticket.encrypted_part = fields.required(3, "Ticket.enc-part", readEncryptedData);
    fields.finish();
    return ticket;
}

/// Reads a `Ticket` element and keeps its exact encoding.
std::pair<Ticket, String> readTicketWithEncoding(Reader & reader)
{
    Element element = reader.readElement(Tag{TagClass::Application, true, MessageType::TICKET}, "Ticket");
    Reader application = reader.enter(element, "Ticket");
    Ticket ticket = readTicketContents(application);
    return {std::move(ticket), String(element.encoding)};
}

void writeTicket(Writer & writer, const Ticket & ticket)
{
    writer.writeApplication(MessageType::TICKET, [&](Writer & application)
    {
        application.writeSequence([&](Writer & sequence)
        {
            sequence.writeContext(0, [&](Writer & field) { field.writeInteger(PROTOCOL_VERSION); });
            sequence.writeContext(1, [&](Writer & field) { field.writeGeneralString(ticket.server.realm); });
            sequence.writeContext(2, [&](Writer & field) { writePrincipalName(field, ticket.server); });
            sequence.writeContext(3, [&](Writer & field) { writeEncryptedData(field, ticket.encrypted_part); });
        });
    });
}

String encodeKDCRequest(Int32 message_type, const KDCRequest & request)
{
    String body = encodeKDCRequestBody(request.body);
    Writer writer;
    writer.writeApplication(message_type, [&](Writer & application)
    {
        application.writeSequence([&](Writer & sequence)
        {
            sequence.writeContext(1, [&](Writer & field) { field.writeInteger(PROTOCOL_VERSION); });
            sequence.writeContext(2, [&](Writer & field) { field.writeInteger(message_type); });
            if (!request.preauthentication_data.empty())
                sequence.writeContext(3, [&](Writer & field) { writePreauthenticationDataList(field, request.preauthentication_data); });
            sequence.writeContext(4, [&](Writer & field) { field.writeEncoded(body); });
        });
    });
    return writer.release();
}

}

Int32 peekMessageType(std::string_view der)
{
    Reader reader(der);
    auto tag = reader.peekTag("Kerberos message");
    if (!tag || tag->tag_class != TagClass::Application || !tag->constructed)
        throwInvalid("Kerberos message", "the outer element is not a constructed APPLICATION element");
    return static_cast<Int32>(tag->number);
}

String errorCodeText(Int32 error_code)
{
    switch (error_code)
    {
        case 0: return "No error";
        case 1: return "Client's entry in database has expired";
        case 2: return "Server's entry in database has expired";
        case 3: return "Requested protocol version not supported";
        case 4: return "Client's key is encrypted in an old master key";
        case 5: return "Server's key is encrypted in an old master key";
        case 6: return "Client not found in Kerberos database";
        case 7: return "Server not found in Kerberos database";
        case 8: return "Principal has multiple entries in Kerberos database";
        case 9: return "Client or server has a null key";
        case 10: return "Ticket is ineligible for postdating";
        case 11: return "Requested effective lifetime is negative or too short";
        case 12: return "KDC policy rejects request";
        case 13: return "KDC can't fulfill requested option";
        case 14: return "KDC has no support for encryption type";
        case 15: return "KDC has no support for checksum type";
        case 16: return "KDC has no support for padata type";
        case 17: return "KDC has no support for transited type";
        case 18: return "Client's credentials have been revoked";
        case 19: return "Credentials for server have been revoked";
        case 20: return "TGT has been revoked";
        case 21: return "Client not yet valid - try again later";
        case 22: return "Server not yet valid - try again later";
        case 23: return "Password has expired";
        case 24: return "Preauthentication failed";
        case 25: return "Additional pre-authentication required";
        case 26: return "Requested server and ticket don't match";
        case 27: return "Server principal valid for user2user only";
        case 28: return "KDC policy rejects transited path";
        case 29: return "A service is not available that is required to process the request";
        case 31: return "Decrypt integrity check failed";
        case 32: return "Ticket expired";
        case 33: return "Ticket not yet valid";
        case 34: return "Request is a replay";
        case 35: return "The ticket isn't for us";
        case 36: return "Ticket/authenticator don't match";
        case 37: return "Clock skew too great";
        case 38: return "Incorrect net address";
        case 39: return "Protocol version mismatch";
        case 40: return "Invalid message type";
        case 41: return "Message stream modified";
        case 42: return "Message out of order";
        case 43: return "Illegal cross-realm ticket";
        case 44: return "Key version is not available";
        case 45: return "Service key not available";
        case 46: return "Mutual authentication failed";
        case 47: return "Incorrect message direction";
        case 48: return "Alternative authentication method required";
        case 49: return "Incorrect sequence number in message";
        case 50: return "Inappropriate type of checksum in message";
        case 51: return "Policy rejects transited path";
        case 52: return "Response too big for UDP, retry with TCP";
        case 60: return "Generic error (see e-text)";
        case 61: return "Field is too long for this implementation";
        case 67: return "No ticket granting ticket";
        case 68: return "Realm not local to KDC";
        case 69: return "User to user required";
        case 90: return "Preauthentication expired";
        case 91: return "More preauthentication data is required";
        case 93: return "An unsupported critical FAST option was requested";
        default: return fmt::format("KRB5 error code {}", error_code);
    }
}

void checkAuthorizationDataIsIgnorable(const AuthorizationData & authorization_data, std::string_view what)
{
    for (const auto & entry : authorization_data)
    {
        if (entry.type != AuthorizationDataType::IF_RELEVANT)
            throw Exception(
                ErrorCodes::KERBEROS_ERROR,
                "The {} has authorization data of type {} that is not understood and not wrapped in AD-IF-RELEVANT",
                what,
                entry.type);
    }
}

Ticket decodeTicket(std::string_view der)
{
    Reader top(der);
    auto [ticket, encoding] = readTicketWithEncoding(top);
    top.expectEnd("Ticket");
    return ticket;
}

String encodeTicket(const Ticket & ticket)
{
    Writer writer;
    writeTicket(writer, ticket);
    return writer.release();
}

EncTicketPart decodeEncTicketPart(std::string_view der)
{
    Reader top(der);
    FieldReader fields = openMessage(top, MessageType::ENC_TICKET_PART, "EncTicketPart");
    EncTicketPart part;
    part.flags = fields.required(0, "EncTicketPart.flags", &Reader::readFlags);
    part.key = fields.required(1, "EncTicketPart.key", readEncryptionKey);
    String realm = fields.required(2, "EncTicketPart.crealm", &Reader::readGeneralString);
    part.client = fields.required(3, "EncTicketPart.cname", readPrincipalName);
    part.client.realm = std::move(realm);
    part.transited = fields.required(4, "EncTicketPart.transited", readTransited);
    part.auth_time = fields.required(5, "EncTicketPart.authtime", &Reader::readGeneralizedTime);
    part.start_time = fields.optional(6, "EncTicketPart.starttime", &Reader::readGeneralizedTime);
    part.end_time = fields.required(7, "EncTicketPart.endtime", &Reader::readGeneralizedTime);
    part.renew_till = fields.optional(8, "EncTicketPart.renew-till", &Reader::readGeneralizedTime);
    if (auto addresses = fields.optional(9, "EncTicketPart.caddr", readHostAddresses))
        part.addresses = std::move(*addresses);
    if (auto authorization_data = fields.optional(10, "EncTicketPart.authorization-data", readAuthorizationData))
        part.authorization_data = std::move(*authorization_data);
    fields.finish();
    return part;
}

String encodeKDCRequestBody(const KDCRequestBody & body)
{
    if (body.nonce > static_cast<UInt32>(std::numeric_limits<Int32>::max()))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Kerberos nonce {} does not fit into Int32", body.nonce);

    Writer writer;
    writer.writeSequence([&](Writer & sequence)
    {
        sequence.writeContext(0, [&](Writer & field) { field.writeFlags(body.options); });
        if (body.client)
            sequence.writeContext(1, [&](Writer & field) { writePrincipalName(field, *body.client); });
        sequence.writeContext(2, [&](Writer & field) { field.writeGeneralString(body.realm); });
        if (body.server)
            sequence.writeContext(3, [&](Writer & field) { writePrincipalName(field, *body.server); });
        if (body.from)
            sequence.writeContext(4, [&](Writer & field) { field.writeGeneralizedTime(*body.from); });
        sequence.writeContext(5, [&](Writer & field) { field.writeGeneralizedTime(body.till); });
        if (body.renew_till)
            sequence.writeContext(6, [&](Writer & field) { field.writeGeneralizedTime(*body.renew_till); });
        sequence.writeContext(7, [&](Writer & field) { field.writeUInt32(body.nonce); });
        sequence.writeContext(8, [&](Writer & field)
        {
            field.writeSequence([&](Writer & types)
            {
                for (Int32 type : body.encryption_types)
                    types.writeInteger(type);
            });
        });
    });
    return writer.release();
}

String encodeASRequest(const KDCRequest & request)
{
    return encodeKDCRequest(MessageType::AS_REQ, request);
}

String encodeTGSRequest(const KDCRequest & request)
{
    return encodeKDCRequest(MessageType::TGS_REQ, request);
}

KDCReply decodeKDCReply(std::string_view der, Int32 expected_message_type)
{
    if (expected_message_type != MessageType::AS_REP && expected_message_type != MessageType::TGS_REP)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Message type {} is not a KDC reply", expected_message_type);
    std::string_view what = expected_message_type == MessageType::AS_REP ? "AS-REP" : "TGS-REP";

    Reader top(der);
    FieldReader fields = openMessage(top, expected_message_type, what);
    readProtocolVersion(fields, 0, "KDC-REP.pvno");
    readMessageTypeField(fields, 1, expected_message_type, "KDC-REP.msg-type");
    KDCReply reply;
    if (auto padata = fields.optional(2, "KDC-REP.padata", [](Reader & field) { return readPreauthenticationDataList(field, "KDC-REP.padata"); }))
        reply.preauthentication_data = std::move(*padata);
    String realm = fields.required(3, "KDC-REP.crealm", &Reader::readGeneralString);
    reply.client = fields.required(4, "KDC-REP.cname", readPrincipalName);
    reply.client.realm = std::move(realm);
    std::tie(reply.ticket, reply.ticket_der) = fields.required(5, "KDC-REP.ticket", readTicketWithEncoding);
    reply.encrypted_part = fields.required(6, "KDC-REP.enc-part", readEncryptedData);
    fields.finish();
    return reply;
}

EncKDCReplyPart decodeEncKDCReplyPart(std::string_view der)
{
    constexpr std::string_view what = "EncKDCRepPart";
    Reader top(der);
    Element element = top.readElement(what);
    top.expectEnd(what);
    if (element.tag.tag_class != TagClass::Application
        || (element.tag.number != MessageType::ENC_AS_REP_PART && element.tag.number != MessageType::ENC_TGS_REP_PART))
        throwInvalid(what, "expected APPLICATION 25 or 26");
    Reader application = top.enter(element, what);
    Reader sequence = application.readSequence(what);
    application.expectEnd(what);
    FieldReader fields(sequence, what);

    EncKDCReplyPart part;
    part.key = fields.required(0, "EncKDCRepPart.key", readEncryptionKey);
    fields.required(1, "EncKDCRepPart.last-req", validateLastRequest);
    part.nonce = fields.required(2, "EncKDCRepPart.nonce", &Reader::readUInt32AllowingNegative);
    fields.optional(3, "EncKDCRepPart.key-expiration", &Reader::readGeneralizedTime);
    part.flags = fields.required(4, "EncKDCRepPart.flags", &Reader::readFlags);
    part.auth_time = fields.required(5, "EncKDCRepPart.authtime", &Reader::readGeneralizedTime);
    part.start_time = fields.optional(6, "EncKDCRepPart.starttime", &Reader::readGeneralizedTime);
    part.end_time = fields.required(7, "EncKDCRepPart.endtime", &Reader::readGeneralizedTime);
    part.renew_till = fields.optional(8, "EncKDCRepPart.renew-till", &Reader::readGeneralizedTime);
    String realm = fields.required(9, "EncKDCRepPart.srealm", &Reader::readGeneralString);
    part.server = fields.required(10, "EncKDCRepPart.sname", readPrincipalName);
    part.server.realm = std::move(realm);
    if (auto addresses = fields.optional(11, "EncKDCRepPart.caddr", readHostAddresses))
        part.addresses = std::move(*addresses);
    fields.optional(12, "EncKDCRepPart.encrypted-pa-data", validateMethodData);
    fields.finish();
    return part;
}

KRBError decodeKRBError(std::string_view der)
{
    Reader top(der);
    FieldReader fields = openMessage(top, MessageType::KRB_ERROR, "KRB-ERROR");
    readProtocolVersion(fields, 0, "KRB-ERROR.pvno");
    readMessageTypeField(fields, 1, MessageType::KRB_ERROR, "KRB-ERROR.msg-type");
    KRBError error;
    error.client_time = fields.optional(2, "KRB-ERROR.ctime", &Reader::readGeneralizedTime);
    error.client_microseconds = fields.optional(3, "KRB-ERROR.cusec", readMicroseconds);
    error.server_time = fields.required(4, "KRB-ERROR.stime", &Reader::readGeneralizedTime);
    error.server_microseconds = fields.required(5, "KRB-ERROR.susec", readMicroseconds);
    error.error_code = fields.required(6, "KRB-ERROR.error-code", &Reader::readInt32);
    std::optional<String> client_realm = fields.optional(7, "KRB-ERROR.crealm", &Reader::readGeneralString);
    error.client = fields.optional(8, "KRB-ERROR.cname", readPrincipalName);
    if (error.client && client_realm)
        error.client->realm = std::move(*client_realm);
    String realm = fields.required(9, "KRB-ERROR.realm", &Reader::readGeneralString);
    error.server = fields.required(10, "KRB-ERROR.sname", readPrincipalName);
    error.server.realm = std::move(realm);
    error.text = fields.optional(11, "KRB-ERROR.e-text", &Reader::readGeneralString);
    error.data = fields.optional(12, "KRB-ERROR.e-data", &Reader::readOctetString);
    fields.finish();
    return error;
}

PreauthenticationDataList decodeMethodData(std::string_view der)
{
    Reader top(der);
    PreauthenticationDataList result = readPreauthenticationDataList(top, "METHOD-DATA");
    top.expectEnd("METHOD-DATA");
    return result;
}

String encodePAEncTimestamp(Int64 seconds, std::optional<Int32> microseconds)
{
    Writer writer;
    writer.writeSequence([&](Writer & sequence)
    {
        sequence.writeContext(0, [&](Writer & field) { field.writeGeneralizedTime(seconds); });
        if (microseconds)
            sequence.writeContext(1, [&](Writer & field) { writeMicroseconds(field, *microseconds); });
    });
    return writer.release();
}

VectorWithMemoryTracking<ETypeInfo2Entry> decodeETypeInfo2(std::string_view der)
{
    Reader top(der);
    Reader list = top.readSequence("ETYPE-INFO2");
    top.expectEnd("ETYPE-INFO2");
    VectorWithMemoryTracking<ETypeInfo2Entry> result;
    while (!list.empty())
    {
        checkListSize(result.size(), "ETYPE-INFO2");
        FieldReader fields = openSequence(list, "ETYPE-INFO2-ENTRY");
        ETypeInfo2Entry entry;
        entry.encryption_type = fields.required(0, "ETYPE-INFO2-ENTRY.etype", &Reader::readInt32);
        entry.salt = fields.optional(1, "ETYPE-INFO2-ENTRY.salt", &Reader::readGeneralString);
        entry.s2k_parameters = fields.optional(2, "ETYPE-INFO2-ENTRY.s2kparams", &Reader::readOctetString);
        fields.finish();
        result.push_back(std::move(entry));
    }
    if (result.empty())
        throwInvalid("ETYPE-INFO2", "empty sequence");
    return result;
}

String encodeAPRequest(UInt32 options, std::string_view ticket_der, const EncryptedData & authenticator)
{
    Writer writer;
    writer.writeApplication(MessageType::AP_REQ, [&](Writer & application)
    {
        application.writeSequence([&](Writer & sequence)
        {
            sequence.writeContext(0, [&](Writer & field) { field.writeInteger(PROTOCOL_VERSION); });
            sequence.writeContext(1, [&](Writer & field) { field.writeInteger(MessageType::AP_REQ); });
            sequence.writeContext(2, [&](Writer & field) { field.writeFlags(options); });
            sequence.writeContext(3, [&](Writer & field) { field.writeEncoded(ticket_der); });
            sequence.writeContext(4, [&](Writer & field) { writeEncryptedData(field, authenticator); });
        });
    });
    return writer.release();
}

APRequest decodeAPRequest(std::string_view der)
{
    Reader top(der);
    FieldReader fields = openMessage(top, MessageType::AP_REQ, "AP-REQ");
    readProtocolVersion(fields, 0, "AP-REQ.pvno");
    readMessageTypeField(fields, 1, MessageType::AP_REQ, "AP-REQ.msg-type");
    APRequest request;
    request.options = fields.required(2, "AP-REQ.ap-options", &Reader::readFlags);
    std::tie(request.ticket, request.ticket_der) = fields.required(3, "AP-REQ.ticket", readTicketWithEncoding);
    request.authenticator = fields.required(4, "AP-REQ.authenticator", readEncryptedData);
    fields.finish();
    return request;
}

String encodeAuthenticator(const Authenticator & authenticator)
{
    Writer writer;
    writer.writeApplication(MessageType::AUTHENTICATOR, [&](Writer & application)
    {
        application.writeSequence([&](Writer & sequence)
        {
            sequence.writeContext(0, [&](Writer & field) { field.writeInteger(PROTOCOL_VERSION); });
            sequence.writeContext(1, [&](Writer & field) { field.writeGeneralString(authenticator.client.realm); });
            sequence.writeContext(2, [&](Writer & field) { writePrincipalName(field, authenticator.client); });
            if (authenticator.checksum)
                sequence.writeContext(3, [&](Writer & field) { writeChecksum(field, *authenticator.checksum); });
            sequence.writeContext(4, [&](Writer & field) { writeMicroseconds(field, authenticator.microseconds); });
            sequence.writeContext(5, [&](Writer & field) { field.writeGeneralizedTime(authenticator.time); });
            if (authenticator.subkey)
                sequence.writeContext(6, [&](Writer & field) { writeEncryptionKey(field, *authenticator.subkey); });
            if (authenticator.sequence_number)
                sequence.writeContext(7, [&](Writer & field) { field.writeUInt32(*authenticator.sequence_number); });
            if (!authenticator.authorization_data.empty())
                sequence.writeContext(8, [&](Writer & field) { writeAuthorizationData(field, authenticator.authorization_data); });
        });
    });
    return writer.release();
}

Authenticator decodeAuthenticator(std::string_view der)
{
    Reader top(der);
    FieldReader fields = openMessage(top, MessageType::AUTHENTICATOR, "Authenticator");
    readProtocolVersion(fields, 0, "Authenticator.authenticator-vno");
    Authenticator authenticator;
    String realm = fields.required(1, "Authenticator.crealm", &Reader::readGeneralString);
    authenticator.client = fields.required(2, "Authenticator.cname", readPrincipalName);
    authenticator.client.realm = std::move(realm);
    authenticator.checksum = fields.optional(3, "Authenticator.cksum", readChecksum);
    authenticator.microseconds = fields.required(4, "Authenticator.cusec", readMicroseconds);
    authenticator.time = fields.required(5, "Authenticator.ctime", &Reader::readGeneralizedTime);
    authenticator.subkey = fields.optional(6, "Authenticator.subkey", readEncryptionKey);
    authenticator.sequence_number = fields.optional(7, "Authenticator.seq-number", &Reader::readUInt32AllowingNegative);
    if (auto authorization_data = fields.optional(8, "Authenticator.authorization-data", readAuthorizationData))
        authenticator.authorization_data = std::move(*authorization_data);
    fields.finish();
    return authenticator;
}

String encodeAPReply(const EncryptedData & encrypted_part)
{
    Writer writer;
    writer.writeApplication(MessageType::AP_REP, [&](Writer & application)
    {
        application.writeSequence([&](Writer & sequence)
        {
            sequence.writeContext(0, [&](Writer & field) { field.writeInteger(PROTOCOL_VERSION); });
            sequence.writeContext(1, [&](Writer & field) { field.writeInteger(MessageType::AP_REP); });
            sequence.writeContext(2, [&](Writer & field) { writeEncryptedData(field, encrypted_part); });
        });
    });
    return writer.release();
}

EncryptedData decodeAPReply(std::string_view der)
{
    Reader top(der);
    FieldReader fields = openMessage(top, MessageType::AP_REP, "AP-REP");
    readProtocolVersion(fields, 0, "AP-REP.pvno");
    readMessageTypeField(fields, 1, MessageType::AP_REP, "AP-REP.msg-type");
    EncryptedData encrypted_part = fields.required(2, "AP-REP.enc-part", readEncryptedData);
    fields.finish();
    return encrypted_part;
}

String encodeEncAPReplyPart(const EncAPReplyPart & part)
{
    Writer writer;
    writer.writeApplication(MessageType::ENC_AP_REP_PART, [&](Writer & application)
    {
        application.writeSequence([&](Writer & sequence)
        {
            sequence.writeContext(0, [&](Writer & field) { field.writeGeneralizedTime(part.time); });
            sequence.writeContext(1, [&](Writer & field) { writeMicroseconds(field, part.microseconds); });
            if (part.subkey)
                sequence.writeContext(2, [&](Writer & field) { writeEncryptionKey(field, *part.subkey); });
            if (part.sequence_number)
                sequence.writeContext(3, [&](Writer & field) { field.writeUInt32(*part.sequence_number); });
        });
    });
    return writer.release();
}

EncAPReplyPart decodeEncAPReplyPart(std::string_view der)
{
    Reader top(der);
    FieldReader fields = openMessage(top, MessageType::ENC_AP_REP_PART, "EncAPRepPart");
    EncAPReplyPart part;
    part.time = fields.required(0, "EncAPRepPart.ctime", &Reader::readGeneralizedTime);
    part.microseconds = fields.required(1, "EncAPRepPart.cusec", readMicroseconds);
    part.subkey = fields.optional(2, "EncAPRepPart.subkey", readEncryptionKey);
    part.sequence_number = fields.optional(3, "EncAPRepPart.seq-number", &Reader::readUInt32AllowingNegative);
    fields.finish();
    return part;
}

}

}
