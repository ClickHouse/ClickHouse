#pragma once

#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/KDCClient.h>
#include <Common/Kerberos/KDCTransport.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerHelpers.h>
#include <Common/Kerberos/tests/KerberosTestConfig.h>

#include <algorithm>
#include <iterator>

/// The KDC client with a fake transport whose replies come from the input. The first byte selects the exchange:
/// an initial ticket from a keytab, a renewal, or a service ticket with referrals. For each request the input then
/// chooses raw bytes, a `KRB-ERROR`, a reply with fuzzer-chosen encrypted plaintext, or a reply with fuzzer-chosen fields.
namespace DB::Kerberos::Fuzzing
{

inline constexpr UInt32 KDC_CLIENT_KEY_VERSION = 3;
inline constexpr std::string_view KDC_REALMS[] = {"TEST.REALM", "A.REALM", "B.REALM", "C.REALM"};

inline EncryptionKey kdcClientKey(Int32 type)
{
    return fixedKey(type, 'c');
}

inline EncryptionKey ticketGrantingTicketKey(Int32 type)
{
    return fixedKey(type, 't');
}

inline String encodeKRBError(Int32 error_code, const PrincipalName & server, const std::optional<String> & data)
{
    ASN1::Writer writer;
    writer.writeApplication(MessageType::KRB_ERROR, [&](ASN1::Writer & application)
    {
        application.writeSequence([&](ASN1::Writer & sequence)
        {
            sequence.writeContext(0, [&](ASN1::Writer & field) { field.writeInteger(5); });
            sequence.writeContext(1, [&](ASN1::Writer & field) { field.writeInteger(MessageType::KRB_ERROR); });
            sequence.writeContext(4, [&](ASN1::Writer & field) { field.writeGeneralizedTime(NOW); });
            sequence.writeContext(5, [&](ASN1::Writer & field) { field.writeInteger(0); });
            sequence.writeContext(6, [&](ASN1::Writer & field) { field.writeInteger(error_code); });
            sequence.writeContext(9, [&](ASN1::Writer & field) { field.writeGeneralString(server.realm); });
            sequence.writeContext(10, [&](ASN1::Writer & field) { writePrincipalName(field, server); });
            if (data)
                sequence.writeContext(12, [&](ASN1::Writer & field) { field.writeOctetString(*data); });
        });
    });
    return writer.release();
}

inline String encodeETypeInfo2(const VectorWithMemoryTracking<Int32> & types)
{
    ASN1::Writer writer;
    writer.writeSequence([&](ASN1::Writer & list)
    {
        for (Int32 type : types)
        {
            list.writeSequence([&](ASN1::Writer & entry)
            {
                entry.writeContext(0, [&](ASN1::Writer & field) { field.writeInteger(type); });
                entry.writeContext(1, [&](ASN1::Writer & field) { field.writeGeneralString("SALT"); });
            });
        }
    });
    return writer.release();
}

/// The fields of a `KDC-REQ` that the fake KDC needs.
struct RequestSummary
{
    Int32 message_type = 0;
    String realm;
    std::optional<PrincipalName> server;
    Int64 till = 0;
    std::optional<Int64> renew_till;
    UInt32 nonce = 0;
    VectorWithMemoryTracking<Int32> encryption_types;
    std::optional<Int32> authenticator_type;
};

inline PrincipalName readPrincipalName(ASN1::Reader & reader)
{
    ASN1::FieldReader fields(reader.readSequence("PrincipalName"), "PrincipalName");
    PrincipalName name;
    name.type = fields.required(0, "name-type", &ASN1::Reader::readInt32);
    name.components = fields.required(1, "name-string", [](ASN1::Reader & field)
    {
        ASN1::Reader list = field.readSequence("name-string");
        VectorWithMemoryTracking<String> result;
        while (!list.empty())
            result.push_back(list.readGeneralString("name-string"));
        return result;
    });
    fields.finish();
    return name;
}

inline RequestSummary decodeRequestSummary(std::string_view der)
{
    RequestSummary result;
    result.message_type = peekMessageType(der);
    ASN1::Reader top(der);
    ASN1::Reader application = top.readApplication(static_cast<UInt32>(result.message_type), "KDC-REQ");
    ASN1::FieldReader fields(application.readSequence("KDC-REQ"), "KDC-REQ");
    fields.required(1, "pvno", &ASN1::Reader::readInt32);
    fields.required(2, "msg-type", &ASN1::Reader::readInt32);
    if (auto padata = fields.optionalField(3))
    {
        ASN1::Reader list = padata->readSequence("padata");
        while (!list.empty())
        {
            ASN1::FieldReader element(list.readSequence("PA-DATA"), "PA-DATA");
            Int32 type = element.required(1, "padata-type", &ASN1::Reader::readInt32);
            String value = element.required(2, "padata-value", &ASN1::Reader::readOctetString);
            element.finish();
            if (type == PreauthenticationType::TGS_REQ)
                result.authenticator_type = decodeAPRequest(value).authenticator.encryption_type;
        }
    }
    ASN1::Reader body_field = fields.requiredField(4);
    fields.finish();

    ASN1::FieldReader body(body_field.readSequence("KDC-REQ-BODY"), "KDC-REQ-BODY");
    body.required(0, "kdc-options", &ASN1::Reader::readFlags);
    body.optional(1, "cname", readPrincipalName);
    result.realm = body.required(2, "realm", &ASN1::Reader::readGeneralString);
    result.server = body.optional(3, "sname", readPrincipalName);
    body.optional(4, "from", &ASN1::Reader::readGeneralizedTime);
    result.till = body.required(5, "till", &ASN1::Reader::readGeneralizedTime);
    result.renew_till = body.optional(6, "rtime", &ASN1::Reader::readGeneralizedTime);
    result.nonce = body.required(7, "nonce", &ASN1::Reader::readUInt32);
    result.encryption_types = body.required(8, "etype", [](ASN1::Reader & field)
    {
        ASN1::Reader list = field.readSequence("etype");
        VectorWithMemoryTracking<Int32> types;
        while (!list.empty())
            types.push_back(list.readInt32("etype"));
        return types;
    });
    body.finish();
    if (result.server)
        result.server->realm = result.realm;
    return result;
}

inline String opaqueTicket(const PrincipalName & server)
{
    Ticket ticket;
    ticket.server = server;
    ticket.encrypted_part.encryption_type = 18;
    ticket.encrypted_part.key_version = 1;
    ticket.encrypted_part.cipher = "opaque";
    return encodeTicket(ticket);
}

inline Int64 readKDCTime(Input & input)
{
    return NOW + static_cast<Int16>(input.uint16()) * 8;
}

inline PrincipalName readKDCServer(Input & input, const PrincipalName & requested, std::string_view realm)
{
    switch (input.byte() % 4)
    {
        case 0:
        case 1:
            return requested;
        case 2:
            return PrincipalName::ticketGrantingService(KDC_REALMS[input.byte() % std::size(KDC_REALMS)], realm);
        default:
        {
            PrincipalName name;
            size_t count = input.byte() % 3;
            for (size_t i = 0; i < count; ++i)
                name.components.push_back(input.shortString());
            name.realm = input.flag() ? String(realm) : input.shortString();
            return name;
        }
    }
}

class FakeKDCTransport final : public IKDCTransport
{
public:
    FakeKDCTransport(Input & input_, const Credential & ticket_granting_ticket_)
        : input(input_), ticket_granting_ticket(ticket_granting_ticket_)
    {
    }

    String exchange(std::string_view realm, std::string_view request) override
    {
        ++exchanges;
        if (exchanges > 10)
            abort();

        RequestSummary summary;
        try
        {
            summary = decodeRequestSummary(request);
        }
        catch (const DB::Exception &)
        {
            abort();
        }
        if (summary.realm != realm || summary.encryption_types.empty() || !summary.server)
            abort();
        if (summary.message_type == MessageType::TGS_REQ && !summary.authenticator_type)
            abort();

        const bool is_as = summary.message_type == MessageType::AS_REQ;
        switch (input.byte() % 4)
        {
            case 0:
                return input.string();
            case 1:
                return makeError(*summary.server);
            default:
                break;
        }

        const Int32 key_type = summary.encryption_types[input.byte() % summary.encryption_types.size()];
        /// TGS replies are encrypted in the session key of the ticket granting ticket, a fixed key of its type.
        const EncryptionKey key = is_as ? kdcClientKey(key_type) : ticketGrantingTicketKey(*summary.authenticator_type);

        String plaintext;
        PrincipalName ticket_server = *summary.server;
        if (input.byte() % 4 == 0)
        {
            plaintext = input.string();
        }
        else
        {
            EncKDCReplyPart part;
            part.key = input.flag() ? EncryptionKey{static_cast<Int32>(static_cast<Int8>(input.byte())), input.shortString()}
                                    : ticketGrantingTicketKey(summary.encryption_types[input.byte() % summary.encryption_types.size()]);
            part.nonce = input.flag() ? input.uint32() : summary.nonce;
            part.flags = input.flag() ? input.uint32() : TicketFlag::INITIAL;
            part.auth_time = NOW;
            part.end_time = std::min(summary.till, NOW + 3600);
            if (input.flag())
            {
                part.auth_time = readKDCTime(input);
                if (input.flag())
                    part.start_time = readKDCTime(input);
                part.end_time = readKDCTime(input);
                if (input.flag())
                    part.renew_till = readKDCTime(input);
            }
            else if (summary.renew_till)
            {
                part.renew_till = summary.renew_till;
            }
            part.server = readKDCServer(input, *summary.server, realm);
            if (input.flag())
                part.addresses.push_back(HostAddress{2, "1234"});
            ticket_server = input.flag() ? part.server : readKDCServer(input, *summary.server, realm);
            plaintext = encodeEncKDCReplyPart(part, input.flag() ? MessageType::ENC_TGS_REP_PART : MessageType::ENC_AS_REP_PART);
        }

        EncryptedData encrypted;
        encrypted.encryption_type = input.flag() ? static_cast<Int32>(input.byte() % 24) : key.type;
        if (is_as)
            encrypted.key_version = input.flag() ? input.uint32() : KDC_CLIENT_KEY_VERSION;
        encrypted.cipher = encrypt(key, is_as ? KeyUsage::AS_REP_ENCRYPTED_PART : KeyUsage::TGS_REP_ENCRYPTED_PART_SESSION_KEY, plaintext);

        PrincipalName client = is_as ? clientPrincipal() : ticket_granting_ticket.client;
        if (input.flag())
            client = readKDCServer(input, client, realm);
        Int32 message_type = is_as ? MessageType::AS_REP : MessageType::TGS_REP;
        if (input.flag())
            message_type = is_as ? MessageType::TGS_REP : MessageType::AS_REP;
        return encodeKDCReply(message_type, client, opaqueTicket(ticket_server), encrypted);
    }

private:
    String makeError(const PrincipalName & server)
    {
        const UInt8 code = input.byte();
        const Int32 error_code = code < 200 ? ErrorCode::KDC_ERR_PREAUTH_REQUIRED : static_cast<Int32>(code - 200);
        std::optional<String> data;
        switch (input.byte() % 3)
        {
            case 0:
                break;
            case 1:
                data = input.string();
                break;
            default:
            {
                PreauthenticationDataList methods;
                for (size_t count = input.byte() % 4; count > 0; --count)
                {
                    const UInt8 kind = input.byte() % 4;
                    if (kind == 0)
                    {
                        methods.push_back(PreauthenticationData{PreauthenticationType::ENC_TIMESTAMP, ""});
                    }
                    else if (kind == 1)
                    {
                        VectorWithMemoryTracking<Int32> types;
                        for (size_t i = input.byte() % 4; i > 0; --i)
                            types.push_back(static_cast<Int32>(input.byte() % 24));
                        methods.push_back(PreauthenticationData{PreauthenticationType::ETYPE_INFO2, encodeETypeInfo2(types)});
                    }
                    else
                    {
                        methods.push_back(PreauthenticationData{static_cast<Int32>(input.byte()), input.shortString()});
                    }
                }
                data = encodeMethodData(methods);
                break;
            }
        }
        return encodeKRBError(error_code, server, data);
    }

    Input & input;
    const Credential & ticket_granting_ticket;
    size_t exchanges = 0;
};

inline void fuzzKDCReply(std::string_view data)
{
    static const Keytab keytab = makeKeytab(clientPrincipal(), [](Int32) { return 'c'; }, KDC_CLIENT_KEY_VERSION);
    static const std::shared_ptr<const Config> config = makeKerberosConfig(
        "<default_realm>TEST.REALM</default_realm><renew_lifetime_seconds>604800</renew_lifetime_seconds>"
        "<realms><realm><name>TEST.REALM</name><kdc>kdc.test.realm</kdc></realm></realms>");

    Input input(data);
    const UInt8 mode = input.byte();
    Credential ticket_granting_ticket;
    ticket_granting_ticket.client = clientPrincipal();
    ticket_granting_ticket.server = PrincipalName::ticketGrantingService("TEST.REALM", "TEST.REALM");
    ticket_granting_ticket.session_key = ticketGrantingTicketKey(supportedType(input.byte()));
    ticket_granting_ticket.auth_time = NOW - 3600;
    ticket_granting_ticket.start_time = NOW - 3600;
    ticket_granting_ticket.end_time = NOW + 3600;
    ticket_granting_ticket.renew_till = NOW + 86400;
    ticket_granting_ticket.ticket_flags = TicketFlag::INITIAL | TicketFlag::RENEWABLE;
    ticket_granting_ticket.ticket = opaqueTicket(ticket_granting_ticket.server);
    const KDCClient client(config, std::make_shared<FakeKDCTransport>(input, ticket_granting_ticket));

    switch (mode % 4)
    {
        case 0:
        case 1:
        {
            InitialCredentialOptions options;
            if (input.flag())
                options.renew_lifetime = 0;
            std::optional<Credential> credential;
            runCatchingExpected([&] { credential = client.getInitialCredential(keytab, clientPrincipal(), options); });
            if (credential
                && (!(credential->client == clientPrincipal()) || !credential->server.isTicketGrantingService()
                    || !isSupportedEncryptionType(credential->session_key.type)))
                abort();
            break;
        }
        case 2:
        {
            std::optional<Credential> credential;
            runCatchingExpected([&] { credential = client.renewCredential(ticket_granting_ticket); });
            if (credential && !(credential->server == ticket_granting_ticket.server))
                abort();
            break;
        }
        default:
        {
            PrincipalName service = PrincipalName::parse("HTTP/host.test", "");
            const UInt8 realm = input.byte() % 3;
            if (realm != 0)
                service.realm = KDC_REALMS[realm];
            std::optional<ServiceTicket> ticket;
            runCatchingExpected([&] { ticket = client.getServiceTicket(ticket_granting_ticket, service); });
            if (ticket
                && (ticket->ticket.server.components != service.components || ticket->cross_realm_tickets.size() > KDCClient::MAX_REALM_HOPS
                    || (!service.realm.empty() && ticket->ticket.server.realm != service.realm)))
                abort();
            break;
        }
    }
}

}
