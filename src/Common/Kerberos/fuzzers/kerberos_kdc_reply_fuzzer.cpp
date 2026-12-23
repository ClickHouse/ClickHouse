#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/KDCClient.h>
#include <Common/Kerberos/KDCTransport.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Messages.h>
#include <Common/Kerberos/fuzzers/KerberosFuzzerHelpers.h>
#include <Common/Kerberos/tests/KerberosTestConfig.h>

#include <algorithm>
#include <cstdlib>
#include <iterator>

/// The KDC client with a fake transport: the replies of the KDC come from the input.
/// The first byte selects the exchange: an initial ticket from a keytab, a renewal, or a service ticket with referrals.
/// For each request the input then chooses a reply: raw bytes, a `KRB-ERROR`, a reply whose encrypted part has
/// fuzzer-chosen plaintext, or a reply with fuzzer-chosen fields. The harness knows the keys, so the replies decrypt.

using namespace DB;
using namespace DB::Kerberos;

namespace
{

constexpr UInt32 CLIENT_KEY_VERSION = 3;

const char * const CONFIG = "<default_realm>TEST.REALM</default_realm><renew_lifetime_seconds>604800</renew_lifetime_seconds>"
    "<realms><realm><name>TEST.REALM</name><kdc>kdc.test.realm</kdc></realm></realms>";

/// Realms of referrals and cross-realm paths.
constexpr std::string_view REALMS[] = {"TEST.REALM", "A.REALM", "B.REALM", "C.REALM"};

PrincipalName clientPrincipal()
{
    return PrincipalName::parse("alice@TEST.REALM");
}

EncryptionKey clientKey(Int32 type)
{
    return Fuzzing::fixedKey(type, 'c');
}

EncryptionKey ticketGrantingTicketKey(Int32 type)
{
    return Fuzzing::fixedKey(type, 't');
}

const Keytab & getKeytab()
{
    static const Keytab keytab = []
    {
        VectorWithMemoryTracking<std::pair<PrincipalName, EncryptionKey>> keys;
        for (Int32 type : {17, 18, 19, 20})
            keys.emplace_back(clientPrincipal(), clientKey(type));
        return Keytab::parse(Fuzzing::makeKeytabBytes(keys, CLIENT_KEY_VERSION));
    }();
    return keytab;
}

std::shared_ptr<const Config> getConfig()
{
    static const std::shared_ptr<const Config> config = makeKerberosConfig(CONFIG);
    return config;
}

/// A ticket the client does not look into: it cannot decrypt it.
String opaqueTicket(const PrincipalName & server)
{
    Ticket ticket;
    ticket.server = server;
    ticket.encrypted_part.encryption_type = 18;
    ticket.encrypted_part.key_version = 1;
    ticket.encrypted_part.cipher = "opaque";
    return encodeTicket(ticket);
}

Int64 readTime(Fuzzing::Input & input)
{
    return Fuzzing::NOW + static_cast<Int16>(input.uint16()) * 8;
}

PrincipalName readServer(Fuzzing::Input & input, const PrincipalName & requested, std::string_view realm)
{
    switch (input.byte() % 4)
    {
        case 0:
        case 1:
            return requested;
        case 2:
            /// A ticket granting ticket of another realm: a referral or the next hop of a cross-realm path.
            return PrincipalName::ticketGrantingService(REALMS[input.byte() % std::size(REALMS)], realm);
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

class FakeTransport final : public IKDCTransport
{
public:
    FakeTransport(Fuzzing::Input & input_, const Credential & ticket_granting_ticket_)
        : input(input_), ticket_granting_ticket(ticket_granting_ticket_)
    {
    }

    String exchange(std::string_view realm, std::string_view request) override
    {
        if (++exchanges > 10)
            abort();

        /// The requests are ours, so they must decode.
        Fuzzing::RequestSummary summary;
        try
        {
            summary = Fuzzing::decodeRequestSummary(request);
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
        /// TGS replies are encrypted in the session key of the ticket granting ticket. The harness gives every ticket
        /// granting ticket the fixed key of its type, so the type of the authenticator tells the key.
        const EncryptionKey key = is_as ? clientKey(key_type) : ticketGrantingTicketKey(*summary.authenticator_type);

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
            part.auth_time = Fuzzing::NOW;
            part.end_time = std::min(summary.till, Fuzzing::NOW + 3600);
            if (input.flag())
            {
                part.auth_time = readTime(input);
                if (input.flag())
                    part.start_time = readTime(input);
                part.end_time = readTime(input);
                if (input.flag())
                    part.renew_till = readTime(input);
            }
            else if (summary.renew_till)
            {
                part.renew_till = summary.renew_till;
            }
            part.server = readServer(input, *summary.server, realm);
            if (input.flag())
                part.addresses.push_back(HostAddress{2, "1234"});
            ticket_server = input.flag() ? part.server : readServer(input, *summary.server, realm);
            plaintext = Fuzzing::encodeEncKDCReplyPart(part, input.flag() ? MessageType::ENC_TGS_REP_PART : MessageType::ENC_AS_REP_PART);
        }

        EncryptedData encrypted;
        encrypted.encryption_type = input.flag() ? static_cast<Int32>(input.byte() % 24) : key.type;
        if (is_as)
            encrypted.key_version = input.flag() ? input.uint32() : CLIENT_KEY_VERSION;
        encrypted.cipher = encrypt(key, is_as ? KeyUsage::AS_REP_ENCRYPTED_PART : KeyUsage::TGS_REP_ENCRYPTED_PART_SESSION_KEY, plaintext);

        PrincipalName client = is_as ? clientPrincipal() : ticket_granting_ticket.client;
        if (input.flag())
            client = readServer(input, client, realm);
        Int32 message_type = is_as ? MessageType::AS_REP : MessageType::TGS_REP;
        if (input.flag())
            message_type = is_as ? MessageType::TGS_REP : MessageType::AS_REP;
        return Fuzzing::encodeKDCReply(message_type, client, opaqueTicket(ticket_server), encrypted);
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
                        methods.push_back(PreauthenticationData{PreauthenticationType::ETYPE_INFO2, Fuzzing::encodeETypeInfo2(types)});
                    }
                    else
                    {
                        methods.push_back(PreauthenticationData{static_cast<Int32>(input.byte()), input.shortString()});
                    }
                }
                data = Fuzzing::encodeMethodData(methods);
                break;
            }
        }
        return Fuzzing::encodeKRBError(error_code, server, data);
    }

    Fuzzing::Input & input;
    const Credential & ticket_granting_ticket;
    size_t exchanges = 0;
};

Credential makeTicketGrantingTicket(Fuzzing::Input & input)
{
    const Int32 type = Fuzzing::supportedType(input.byte());
    Credential credential;
    credential.client = clientPrincipal();
    credential.server = PrincipalName::ticketGrantingService("TEST.REALM", "TEST.REALM");
    credential.session_key = ticketGrantingTicketKey(type);
    credential.auth_time = Fuzzing::NOW - 3600;
    credential.start_time = Fuzzing::NOW - 3600;
    credential.end_time = Fuzzing::NOW + 3600;
    credential.renew_till = Fuzzing::NOW + 86400;
    credential.ticket_flags = TicketFlag::INITIAL | TicketFlag::RENEWABLE;
    credential.ticket = opaqueTicket(credential.server);
    return credential;
}

}

extern "C" int LLVMFuzzerTestOneInput(const uint8_t * data, size_t size)
{
    Fuzzing::fixTime();
    if (size == 0)
        return 0;
    Fuzzing::Input input(std::string_view(reinterpret_cast<const char *>(data) + 1, size - 1));
    const Credential ticket_granting_ticket = makeTicketGrantingTicket(input);
    auto transport = std::make_shared<FakeTransport>(input, ticket_granting_ticket);
    const KDCClient client(getConfig(), transport);

    switch (data[0] % 4)
    {
        case 0:
        case 1:
        {
            InitialCredentialOptions options;
            if (input.flag())
                options.renew_lifetime = 0;
            std::optional<Credential> credential;
            Fuzzing::runCatchingExpected([&] { credential = client.getInitialCredential(getKeytab(), clientPrincipal(), options); });
            if (credential)
            {
                if (!(credential->client == clientPrincipal()) || !credential->server.isTicketGrantingService()
                    || !isSupportedEncryptionType(credential->session_key.type))
                    abort();
            }
            break;
        }
        case 2:
        {
            std::optional<Credential> credential;
            Fuzzing::runCatchingExpected([&] { credential = client.renewCredential(ticket_granting_ticket); });
            if (credential && !(credential->server == ticket_granting_ticket.server))
                abort();
            break;
        }
        default:
        {
            PrincipalName service = PrincipalName::parse("HTTP/host.test", "");
            const UInt8 realm = input.byte() % 3;
            if (realm != 0)
                service.realm = REALMS[realm];
            std::optional<ServiceTicket> ticket;
            Fuzzing::runCatchingExpected([&] { ticket = client.getServiceTicket(ticket_granting_ticket, service); });
            if (ticket)
            {
                if (ticket->ticket.server.components != service.components || ticket->cross_realm_tickets.size() > KDCClient::MAX_REALM_HOPS)
                    abort();
                if (!service.realm.empty() && ticket->ticket.server.realm != service.realm)
                    abort();
            }
            break;
        }
    }
    return 0;
}
