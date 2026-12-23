#include <Common/Kerberos/KDCClient.h>

#include <Common/ErrnoException.h>
#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/Config.h>
#include <Common/Kerberos/CredentialCache.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Messages.h>
#include <Common/Stopwatch.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>

#include <openssl/crypto.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <limits>

namespace DB::ErrorCodes
{
    extern const int KERBEROS_ERROR;
    extern const int LOGICAL_ERROR;
}

namespace DB::Kerberos
{

namespace
{

LoggerPtr getKerberosLogger()
{
    return getLogger("Kerberos");
}

bool contains(const VectorWithMemoryTracking<Int32> & list, Int32 value)
{
    return std::find(list.begin(), list.end(), value) != list.end();
}

/// The types of `wanted` that are also permitted, in the order of `wanted`.
VectorWithMemoryTracking<Int32> filterPermitted(const VectorWithMemoryTracking<Int32> & wanted, const VectorWithMemoryTracking<Int32> & permitted)
{
    VectorWithMemoryTracking<Int32> result;
    for (Int32 type : wanted)
        if (contains(permitted, type) && isSupportedEncryptionType(type) && !contains(result, type))
            result.push_back(type);
    if (result.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "No supported encryption type is permitted by the configuration");
    return result;
}

/// A random nonce below 2^31, because MIT KDCs decode the nonce as `Int32`.
UInt32 generateNonce()
{
    String bytes = randomBytes(sizeof(UInt32));
    UInt32 value = 0;
    memcpy(&value, bytes.data(), sizeof(value));
    return value & 0x7FFFFFFF;
}

/// `EncryptedData ::= SEQUENCE { etype [0] Int32, kvno [1] UInt32 OPTIONAL, cipher [2] OCTET STRING }`, without `kvno`.
String encodeEncryptedDataWithoutKeyVersion(Int32 encryption_type, std::string_view cipher)
{
    ASN1::Writer writer;
    writer.writeSequence([&](ASN1::Writer & sequence)
    {
        sequence.writeContext(0, [&](ASN1::Writer & field) { field.writeInteger(encryption_type); });
        sequence.writeContext(2, [&](ASN1::Writer & field) { field.writeOctetString(cipher); });
    });
    return writer.release();
}

/// The error code of a `KRB-ERROR` is not authenticated: it only selects the text of the exception.
[[noreturn]] void throwKDCError(const KRBError & error, std::string_view realm, const PrincipalName & client, const PrincipalName & server)
{
    throw Exception(ErrorCodes::KERBEROS_ERROR, "{} (the KDC of realm {} answered with error code {} to the request of {} for {})",
        errorCodeText(error.error_code), realm, error.error_code, client.toString(), server.toString());
}

[[noreturn]] void throwInvalidReply(std::string_view realm, std::string_view what)
{
    throw Exception(ErrorCodes::KERBEROS_ERROR, "Invalid reply from the KDC of realm {}: {}", realm, what);
}

/// What a reply must match, beyond the server name, which every caller checks in its own way.
struct ExpectedReply
{
    std::string_view realm;
    UInt32 nonce = 0;
    const PrincipalName * client = nullptr;
    Int64 till = 0;
    std::optional<Int64> renew_till;
    const VectorWithMemoryTracking<Int32> * encryption_types = nullptr;
};

/// Decrypts the encrypted part of a reply and checks everything that does not depend on the kind of request.
EncKDCReplyPart decryptAndVerifyReply(
    const KDCReply & reply, const EncryptionKey & key, Int32 usage, const ExpectedReply & expected, Int64 clock_skew)
{
    if (reply.encrypted_part.encryption_type != key.type)
        throwInvalidReply(expected.realm, fmt::format("the reply is encrypted with {} instead of {}",
            encryptionTypeName(reply.encrypted_part.encryption_type), encryptionTypeName(key.type)));

    String plaintext;
    try
    {
        plaintext = decrypt(key, usage, reply.encrypted_part.cipher);
    }
    catch (const Exception &)
    {
        /// The same text as MIT; `decrypt` says the same for every kind of bad ciphertext.
        throw Exception(ErrorCodes::KERBEROS_ERROR,
            "{}: the reply of the KDC of realm {} for {} does not decrypt with our key (wrong key or key version in the keytab?)",
            errorCodeText(ErrorCode::KRB_AP_ERR_BAD_INTEGRITY), expected.realm, expected.client->toString());
    }
    SCOPE_EXIT({ OPENSSL_cleanse(plaintext.data(), plaintext.size()); });
    EncKDCReplyPart part = decodeEncKDCReplyPart(plaintext);

    if (part.nonce != expected.nonce)
        throwInvalidReply(expected.realm, "the nonce does not match the request");
    if (!(reply.client == *expected.client))
        throwInvalidReply(expected.realm, fmt::format("the reply is for the client {} instead of {}", reply.client.toString(), expected.client->toString()));
    if (!(part.server == reply.ticket.server))
        throwInvalidReply(expected.realm, fmt::format("the ticket is for {}, the encrypted part names {}",
            reply.ticket.server.toString(), part.server.toString()));
    if (!isSupportedEncryptionType(part.key.type) || !contains(*expected.encryption_types, part.key.type))
        throwInvalidReply(expected.realm, fmt::format("the session key has the encryption type {}, which was not requested",
            encryptionTypeName(part.key.type)));
    checkKey(part.key);

    if (part.flags & TicketFlag::INVALID)
        throwInvalidReply(expected.realm, "the ticket is marked invalid (postdated tickets are not supported)");
    /// Requests carry no addresses, so a ticket bound to addresses was not asked for, and acceptors refuse it.
    if (!part.addresses.empty())
        throwInvalidReply(expected.realm, "the ticket is bound to client addresses, which were not requested");

    Int64 now = currentTime().seconds;
    Int64 start_time = part.start_time.value_or(part.auth_time);
    if (start_time > now + clock_skew || start_time < now - clock_skew)
        throw Exception(ErrorCodes::KERBEROS_ERROR,
            "Clock skew too great: the ticket from the KDC of realm {} starts at {}, the local time is {}, the allowed skew is {} seconds",
            expected.realm, start_time, now, clock_skew);
    if (part.end_time <= now)
        throwInvalidReply(expected.realm, "the ticket has already ended");
    if (part.end_time > expected.till)
        throwInvalidReply(expected.realm, "the ticket ends later than requested");
    if (expected.renew_till && part.renew_till && *part.renew_till > *expected.renew_till)
        throwInvalidReply(expected.realm, "the ticket is renewable for longer than requested");
    return part;
}

Credential makeCredential(const KDCReply & reply, EncKDCReplyPart part)
{
    Credential credential;
    credential.client = reply.client;
    credential.server = std::move(part.server);
    credential.session_key = std::move(part.key);
    credential.auth_time = part.auth_time;
    credential.start_time = part.start_time.value_or(part.auth_time);
    credential.end_time = part.end_time;
    credential.renew_till = part.renew_till.value_or(0);
    credential.ticket_flags = part.flags;
    credential.ticket = reply.ticket_der;
    return credential;
}

/// The realm whose KDC accepts the ticket granting ticket `krbtgt/REALM@ISSUER`.
const String & getTicketGrantingServiceRealm(const Credential & ticket_granting_ticket)
{
    if (!ticket_granting_ticket.server.isTicketGrantingService())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The credential for {} is not a ticket granting ticket",
            ticket_granting_ticket.server.toString());
    return ticket_granting_ticket.server.components[1];
}

/// `krbtgt/HOME@HOME`, where `HOME` is the realm of the client (MIT `tgt_is_local_realm`).
bool isLocalTicketGrantingTicket(const Credential & ticket)
{
    const PrincipalName & server = ticket.server;
    return server.isTicketGrantingService() && server.components[1] == ticket.client.realm && server.realm == ticket.client.realm;
}

struct TGSRequestParameters
{
    /// The realm of the KDC that gets the request, which is also the realm of `server`.
    String realm;
    PrincipalName server;
    UInt32 options = 0;
    Int64 till = 0;
};

/// The deadline of one high level operation, see `KDC_OPERATION_TIMEOUT_SECONDS`.
UInt64 operationDeadline()
{
    return clock_gettime_ns() + static_cast<UInt64>(KDC_OPERATION_TIMEOUT_SECONDS) * 1000000000;
}

/// `now + duration` for a time of a request, refused if it does not fit.
Int64 addToTime(Int64 now, Int64 duration, std::string_view what)
{
    Int64 result = 0;
    if (__builtin_add_overflow(now, duration, &result))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The {} of {} seconds is too long", what, duration);
    return result;
}

/// One TGS exchange with `ticket` in the `PA-TGS-REQ`. Checks everything but the server name of the reply.
Credential exchangeTGS(
    IKDCTransport & transport, const Config & config, const Credential & ticket, const TGSRequestParameters & parameters, UInt64 deadline_ns)
{
    checkKey(ticket.session_key);
    if (ticket.ticket.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The credential for {} has no ticket", ticket.server.toString());

    auto encryption_types = filterPermitted(config.getDefaultTGSEncryptionTypes(), config.getPermittedEncryptionTypes());
    Time now = currentTime();

    KDCRequest request;
    request.body.options = parameters.options;
    request.body.realm = parameters.realm;
    request.body.server = parameters.server;
    request.body.till = parameters.till;
    /// As MIT (`FLAGS2OPTS`): the new ticket is asked to inherit these flags of the ticket used for the request.
    /// The bits of these ticket flags and KDC options are the same.
    constexpr UInt32 inherited_options = KDCOption::FORWARDABLE | KDCOption::PROXIABLE | KDCOption::ALLOW_POSTDATE;
    request.body.options |= ticket.ticket_flags & inherited_options;
    /// Like MIT, a renewable ticket granting ticket gives renewable tickets, until the same time.
    if ((ticket.ticket_flags & TicketFlag::RENEWABLE) && ticket.renew_till)
    {
        request.body.options |= KDCOption::RENEWABLE;
        request.body.renew_till = ticket.renew_till;
    }
    request.body.nonce = generateNonce();
    request.body.encryption_types = encryption_types;

    String body = encodeKDCRequestBody(request.body);
    Authenticator authenticator;
    authenticator.client = ticket.client;
    authenticator.checksum = Checksum{
        checksumType(ticket.session_key.type), checksum(ticket.session_key, KeyUsage::TGS_REQ_AUTHENTICATOR_CHECKSUM, body)};
    authenticator.time = now.seconds;
    authenticator.microseconds = now.microseconds;
    EncryptedData encrypted_authenticator;
    encrypted_authenticator.encryption_type = ticket.session_key.type;
    encrypted_authenticator.cipher = encrypt(ticket.session_key, KeyUsage::TGS_REQ_AUTHENTICATOR, encodeAuthenticator(authenticator));
    request.preauthentication_data.push_back(
        PreauthenticationData{PreauthenticationType::TGS_REQ, encodeAPRequest(0, ticket.ticket, encrypted_authenticator)});

    String reply_bytes = transport.exchangeBefore(parameters.realm, encodeTGSRequest(request), deadline_ns);
    Int32 message_type = peekMessageType(reply_bytes);
    if (message_type == MessageType::KRB_ERROR)
        throwKDCError(decodeKRBError(reply_bytes), parameters.realm, ticket.client, parameters.server);
    if (message_type != MessageType::TGS_REP)
        throwInvalidReply(parameters.realm, fmt::format("message type {} instead of TGS-REP", message_type));

    KDCReply reply = decodeKDCReply(reply_bytes, MessageType::TGS_REP);
    ExpectedReply expected;
    expected.realm = parameters.realm;
    expected.nonce = request.body.nonce;
    expected.client = &ticket.client;
    expected.till = parameters.till;
    expected.encryption_types = &encryption_types;
    if (ticket.renew_till)
        expected.renew_till = ticket.renew_till;
    EncKDCReplyPart part = decryptAndVerifyReply(
        reply, ticket.session_key, KeyUsage::TGS_REP_ENCRYPTED_PART_SESSION_KEY, expected, config.getClockSkew());
    /// As MIT: `OK-AS-DELEGATE` from the KDC of another realm counts only if the cross-realm ticket granting ticket had
    /// it too (RFC 5896, section 5), so on a path it stays only if every cross-realm ticket had it. Other readers of the
    /// cache (MIT GSS-API initiators) delegate credentials by this flag.
    if (!isLocalTicketGrantingTicket(ticket) && !(ticket.ticket_flags & TicketFlag::OK_AS_DELEGATE))
        part.flags &= ~TicketFlag::OK_AS_DELEGATE;
    return makeCredential(reply, std::move(part));
}

bool sameComponents(const PrincipalName & left, const PrincipalName & right)
{
    return left.components == right.components;
}

}

KDCClient::KDCClient(std::shared_ptr<const Config> config_, std::shared_ptr<IKDCTransport> transport_)
    : config(std::move(config_)), transport(std::move(transport_))
{
    if (!config)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "KDCClient needs a configuration");
    if (!transport)
        transport = std::make_shared<KDCTCPTransport>(config);
}

Credential KDCClient::getInitialCredential(const Keytab & keytab, const PrincipalName & client, const InitialCredentialOptions & options) const
{
    if (client.realm.empty() || client.components.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The client principal '{}' has no realm", client.toString());

    const String & realm = client.realm;
    const String encrypted_timestamp_disabled_by = config->getEncryptedTimestampDisabledBy(realm);
    Int64 lifetime = options.lifetime.value_or(config->getTicketLifetime(realm));
    Int64 renew_lifetime = options.renew_lifetime.value_or(config->getRenewLifetime(realm));
    if (lifetime <= 0)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The ticket lifetime must be positive, got {}", lifetime);

    /// Like MIT, the types of the keys with the highest key version of the client come first, so the KDC picks one of
    /// them for the reply; a key of an older version is not asked for first, the KDC may have a newer key of its type.
    /// Only the keys of requested types count. The types without a key come last.
    auto permitted = config->getPermittedEncryptionTypes();
    auto wanted = filterPermitted(config->getDefaultTicketEncryptionTypes(), permitted);
    UInt32 highest_key_version = 0;
    VectorWithMemoryTracking<Int32> types_with_key;
    for (Int32 type : wanted)
    {
        auto keys = keytab.findKeys(client, type);
        if (!keys.empty())
        {
            types_with_key.push_back(type);
            highest_key_version = std::max(highest_key_version, keys.front()->kvno);
        }
    }
    VectorWithMemoryTracking<Int32> encryption_types;
    VectorWithMemoryTracking<Int32> types_with_older_key;
    VectorWithMemoryTracking<Int32> types_without_key;
    for (Int32 type : wanted)
    {
        if (!contains(types_with_key, type))
            types_without_key.push_back(type);
        else if (keytab.findKeys(client, type).front()->kvno == highest_key_version)
            encryption_types.push_back(type);
        else
            types_with_older_key.push_back(type);
    }
    if (types_with_key.empty())
    {
        String present;
        for (Int32 type : keytab.getEncryptionTypes(client))
            present += (present.empty() ? "" : ", ") + encryptionTypeName(type);
        throw Exception(ErrorCodes::KERBEROS_ERROR,
            "Keytab contains no suitable keys for {} (the keytab has keys of types: {}; permitted types are AES only)",
            client.toString(), present.empty() ? "none" : present);
    }
    encryption_types.insert(encryption_types.end(), types_with_older_key.begin(), types_with_older_key.end());
    encryption_types.insert(encryption_types.end(), types_without_key.begin(), types_without_key.end());

    auto key_for_type = [&](Int32 type, UInt32 key_version) -> const KeytabEntry *
    {
        if (!contains(types_with_key, type))
            return nullptr;
        auto keys = keytab.findKeys(client, type, key_version);
        return keys.empty() ? nullptr : keys.front();
    };

    PrincipalName server = PrincipalName::ticketGrantingService(realm, realm);
    PrincipalName request_client = client;
    request_client.type = NameType::PRINCIPAL;
    LoggerPtr log = getKerberosLogger();

    PreauthenticationDataList preauthentication_data;
    const UInt64 deadline_ns = operationDeadline();
    /// The first request goes without pre-authentication; at most one retry with an encrypted timestamp.
    for (size_t attempt = 0; attempt < 2; ++attempt)
    {
        Int64 now = currentTime().seconds;
        KDCRequest request;
        request.preauthentication_data = preauthentication_data;
        request.body.client = request_client;
        request.body.realm = realm;
        request.body.server = server;
        request.body.till = addToTime(now, lifetime, "ticket lifetime");
        if (renew_lifetime > 0)
        {
            request.body.options |= KDCOption::RENEWABLE;
            request.body.renew_till = addToTime(now, renew_lifetime, "renew lifetime");
        }
        request.body.nonce = generateNonce();
        request.body.encryption_types = encryption_types;

        String reply_bytes = transport->exchangeBefore(realm, encodeASRequest(request), deadline_ns);
        Int32 message_type = peekMessageType(reply_bytes);
        if (message_type == MessageType::KRB_ERROR)
        {
            KRBError error = decodeKRBError(reply_bytes);
            if (error.error_code != ErrorCode::KDC_ERR_PREAUTH_REQUIRED || attempt > 0)
                throwKDCError(error, realm, client, server);
            /// As MIT: the configuration forbids the only mechanism we have, so the login fails without a timestamp.
            if (!encrypted_timestamp_disabled_by.empty())
                throw Exception(ErrorCodes::KERBEROS_ERROR,
                    "The KDC of realm {} requires pre-authentication of {}, but encrypted timestamp, the only pre-authentication "
                    "of this implementation, is disabled by {}, or let the KDC not require "
                    "pre-authentication of the principal",
                    realm, client.toString(), encrypted_timestamp_disabled_by);

            /// The e-data is not authenticated: it only chooses the key for the encrypted timestamp.
            if (!error.data)
                throwInvalidReply(realm, "pre-authentication is required, but the KDC sent no METHOD-DATA");
            PreauthenticationDataList methods = decodeMethodData(*error.data);
            bool timestamp_offered = false;
            const KeytabEntry * key = nullptr;
            std::optional<String> cookie;
            for (const auto & method : methods)
            {
                if (method.type == PreauthenticationType::ENC_TIMESTAMP)
                    timestamp_offered = true;
                if (method.type == PreauthenticationType::FX_COOKIE && !cookie)
                    cookie = method.value;
                if (method.type == PreauthenticationType::ETYPE_INFO2 && !key)
                {
                    for (const auto & entry : decodeETypeInfo2(method.value))
                    {
                        key = key_for_type(entry.encryption_type, 0);
                        if (key)
                            break;
                    }
                    if (!key)
                        throw Exception(ErrorCodes::KERBEROS_ERROR,
                            "The KDC of realm {} wants pre-authentication of {} with an encryption type for which the keytab has no key",
                            realm, client.toString());
                }
            }
            if (!timestamp_offered)
                throw Exception(ErrorCodes::KERBEROS_ERROR,
                    "The KDC of realm {} does not offer encrypted timestamp pre-authentication for {}, the only supported method",
                    realm, client.toString());
            /// Without `ETYPE-INFO2`, the first requested type that has a key.
            for (size_t i = 0; !key && i < encryption_types.size(); ++i)
                key = key_for_type(encryption_types[i], 0);
            chassert(key);

            Time timestamp = currentTime();
            String cipher = encrypt(key->key, KeyUsage::AS_REQ_PA_ENC_TIMESTAMP, encodePAEncTimestamp(timestamp.seconds, timestamp.microseconds));
            preauthentication_data.clear();
            /// As MIT: the cookie of the KDC goes back unchanged, so that a KDC that keeps state can find it.
            if (cookie)
                preauthentication_data.push_back(PreauthenticationData{PreauthenticationType::FX_COOKIE, std::move(*cookie)});
            preauthentication_data.push_back(PreauthenticationData{
                PreauthenticationType::ENC_TIMESTAMP, encodeEncryptedDataWithoutKeyVersion(key->key.type, cipher)});
            LOG_TRACE(log, "The KDC of realm {} requires pre-authentication of {}, using an encrypted timestamp with {}",
                realm, client.toString(), encryptionTypeName(key->key.type));
            continue;
        }
        if (message_type != MessageType::AS_REP)
            throwInvalidReply(realm, fmt::format("message type {} instead of AS-REP", message_type));

        KDCReply reply = decodeKDCReply(reply_bytes, MessageType::AS_REP);
        const KeytabEntry * key = key_for_type(reply.encrypted_part.encryption_type, reply.encrypted_part.key_version.value_or(0));
        if (!key)
            throwInvalidReply(realm, fmt::format("the reply is encrypted with {} and key version {}, the keytab has no such key of {}",
                encryptionTypeName(reply.encrypted_part.encryption_type), reply.encrypted_part.key_version.value_or(0), client.toString()));

        ExpectedReply expected;
        expected.realm = realm;
        expected.nonce = request.body.nonce;
        expected.client = &client;
        expected.till = request.body.till;
        expected.renew_till = request.body.renew_till;
        expected.encryption_types = &encryption_types;
        EncKDCReplyPart part = decryptAndVerifyReply(reply, key->key, KeyUsage::AS_REP_ENCRYPTED_PART, expected, config->getClockSkew());
        if (!(part.server == server))
            throwInvalidReply(realm, fmt::format("the ticket is for {} instead of {}", part.server.toString(), server.toString()));

        LOG_DEBUG(log, "Got initial credentials for {}", client.toString());
        return makeCredential(reply, std::move(part));
    }
    throw Exception(ErrorCodes::KERBEROS_ERROR, "Pre-authentication of {} with the KDC of realm {} failed", client.toString(), realm);
}

Credential KDCClient::renewCredential(const Credential & ticket) const
{
    Int64 now = currentTime().seconds;
    if (!(ticket.ticket_flags & TicketFlag::RENEWABLE) || ticket.renew_till == 0)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The ticket of {} for {} is not renewable", ticket.client.toString(), ticket.server.toString());
    if (ticket.renew_till <= now)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Ticket expired (the ticket of {} for {} was renewable until {})",
            ticket.client.toString(), ticket.server.toString(), ticket.renew_till);

    TGSRequestParameters parameters;
    parameters.realm = ticket.server.realm;
    parameters.server = ticket.server;
    parameters.options = KDCOption::RENEW | KDCOption::RENEWABLE;
    parameters.till = ticket.renew_till;
    Credential renewed = exchangeTGS(*transport, *config, ticket, parameters, operationDeadline());
    if (!(renewed.server == ticket.server))
        throwInvalidReply(parameters.realm, fmt::format("the renewed ticket is for {} instead of {}", renewed.server.toString(), ticket.server.toString()));
    LOG_DEBUG(getKerberosLogger(), "Renewed the ticket of {} for {}", ticket.client.toString(), ticket.server.toString());
    return renewed;
}

ServiceTicket KDCClient::getServiceTicket(const Credential & ticket_granting_ticket, const PrincipalName & service) const
{
    if (service.components.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The service principal has no components");
    const bool follow_referrals = service.realm.empty();
    const Credential * current = &ticket_granting_ticket;
    ServiceTicket result;
    VectorWithMemoryTracking<String> visited_realms{getTicketGrantingServiceRealm(ticket_granting_ticket)};
    /// One deadline for all hops.
    const UInt64 deadline_ns = operationDeadline();

    for (size_t hop = 0; hop <= MAX_REALM_HOPS; ++hop)
    {
        String realm = getTicketGrantingServiceRealm(*current);
        bool ask_for_service = follow_referrals || realm == service.realm;

        TGSRequestParameters parameters;
        parameters.realm = realm;
        if (ask_for_service)
        {
            parameters.server = service;
            parameters.server.realm = realm;
            if (follow_referrals)
                parameters.options = KDCOption::CANONICALIZE;
        }
        else
        {
            parameters.server = PrincipalName::ticketGrantingService(service.realm, realm);
        }
        parameters.till = current->end_time;

        Credential credential = exchangeTGS(*transport, *config, *current, parameters, deadline_ns);
        if (ask_for_service && sameComponents(credential.server, service) && credential.server.realm == realm)
        {
            result.ticket = std::move(credential);
            LOG_DEBUG(getKerberosLogger(), "Got a service ticket of {} for {}", result.ticket.client.toString(), result.ticket.server.toString());
            return result;
        }

        /// Otherwise the KDC must have sent a ticket granting ticket of another realm: a referral (RFC 6806) when we asked
        /// for the service, or the next realm of the cross-realm path when we asked for `krbtgt/TARGET@realm`.
        bool is_next_realm = credential.server.isTicketGrantingService() && credential.server.realm == realm
            && credential.server.components[1] != realm && (!ask_for_service || follow_referrals);
        if (!is_next_realm)
            throwInvalidReply(realm, fmt::format("the ticket is for {}, which is not the requested {}",
                credential.server.toString(), parameters.server.toString()));

        const String & next_realm = credential.server.components[1];
        if (std::find(visited_realms.begin(), visited_realms.end(), next_realm) != visited_realms.end())
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Referral loop: the KDC of realm {} sends {} back to the realm {}",
                realm, service.toString(), next_realm);
        visited_realms.push_back(next_realm);
        LOG_TRACE(getKerberosLogger(), "The KDC of realm {} sent a ticket granting ticket for realm {} on the way to {}",
            realm, next_realm, service.toString());
        result.cross_realm_tickets.push_back(std::move(credential));
        current = &result.cross_realm_tickets.back();
    }
    throw Exception(ErrorCodes::KERBEROS_ERROR, "Too many referrals: more than {} realms on the way to {}", MAX_REALM_HOPS, service.toString());
}

PrincipalName parseConfiguredPrincipal(const Config & config, std::string_view text)
{
    /// Parsed with two different default realms: they differ only if the text has no `@`.
    PrincipalName principal = PrincipalName::parse(text, "A");
    if (PrincipalName::parse(text, "B").realm != principal.realm)
        principal.realm = config.getDefaultRealm();
    else if (principal.realm.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The Kerberos principal {} has an empty realm", text);
    return principal;
}

PrincipalName makeHostBasedServicePrincipal(const Config & config, std::string_view service, std::string_view host)
{
    if (service.empty() || host.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Empty service or host name in the host based service name '{}@{}'", service, host);
    PrincipalName name;
    name.type = NameType::SRV_HST;
    name.components.emplace_back(service);
    /// As MIT: `host.example.com.` is the same host as `host.example.com`.
    if (host.size() > 1 && host.ends_with('.'))
        host.remove_suffix(1);
    String lowercase_host(host);
    std::transform(lowercase_host.begin(), lowercase_host.end(), lowercase_host.begin(),
        [](char c) { return (c >= 'A' && c <= 'Z') ? static_cast<char>(c - 'A' + 'a') : c; });
    name.components.push_back(std::move(lowercase_host));
    name.realm = config.getRealmForHost(host);
    return name;
}

/// The invariants of the ticket selection of `getServiceTicketUsingCache`, `getServiceTicketForRetry` and
/// `findUsableTicketGrantingTicket`:
/// 1. Usable means `isCredentialUsable` with the session key types of `getUsableSessionKeyTypes` (not ended, started
///    within the clock skew, not postdated, a session key of a permitted type of `default_tgs_encryption_types`,
///    not user to user), as MIT selects cached tickets. Every selection, of service tickets and of ticket granting
///    tickets alike, is `selectUsable`: it keeps the usable tickets of the full name first, then takes the one issued
///    last (start time, else authentication time), on a tie the later entry of the cache, so an unusable ticket never
///    hides a usable one, and a replacement that was appended wins over the old ticket of the same name even if that
///    one lasts longer (MIT `krb5_cc_retrieve_cred` returns the first match instead; our stores append and never
///    replace, see 5). A service ticket must also be encrypted with a permitted type and have no authorization data
///    (MIT `KRB5_TC_MATCH_AUTHDATA`: our requests have none). All of it is `findRefusal`.
/// 2. Every ticket that is selected or stored is one of the client principal of the request: the configured principal,
///    which must be the default principal of the cache. Tickets of other clients are never returned, and a cache that
///    was initialized for another principal meanwhile gets none of ours.
/// 3. The candidates are only the tickets of the cache as read for the request. The process keeps no tickets of its
///    own, so no ticket outlives the cache it came from: a cache that was replaced or emptied gives only what it has.
/// 4. A usable service ticket is returned without asking the KDC and without a write. Otherwise a usable ticket granting
///    ticket of the realm of the service, else of the home realm, gets a new one from the KDC.
/// 5. A new ticket that `findRefusal` refuses is an error before anything is stored or returned (`checkNewTickets`),
///    so a failing request never grows the cache. A new ticket is checked with the time after the reply, and again with
///    the time under the lock of the store. Only then is the cache written, under its lock on contents read again, and
///    only if it still has the ticket granting ticket the request used: the new tickets are appended, as MIT `krb5_cc_store_cred` does, unless a ticket
///    of the same name issued later is there. Nothing is removed; expired tickets go at the next initialization.
/// 6. Nothing that a server sends before it authenticated itself has a lasting effect. A ticket that a server refused is
///    skipped only by the retries of the same connection (`getServiceTicketForRetry`), and a new ticket obtained for
///    such a retry is stored only after a server accepted it (`storeServiceTicket`), so it replaces the old one only then.
/// 7. As MIT, a cache that cannot be written (`isCacheNotWritable`) still gives the new ticket to the caller, which is
///    not kept anywhere, so each request with such a cache asks the KDC again.
namespace
{

/// Why `credential` is not usable (`isCredentialUsable`), null if it is.
const char * findUnusableReason(
    const Credential & credential, Int64 now, Int64 clock_skew, const VectorWithMemoryTracking<Int32> & session_key_types)
{
    Int64 start_time = credential.start_time ? credential.start_time : credential.auth_time;
    if (credential.end_time <= now)
        return "it has ended";
    if (start_time > now + clock_skew)
        return "it starts later than the clock skew allows";
    if (credential.ticket_flags & TicketFlag::INVALID)
        return "it is marked invalid";
    if (credential.is_user_to_user)
        return "it is a user to user ticket";
    if (!isPermittedEncryptionType(credential.session_key.type, session_key_types))
        return "its session key is not of a permitted type of `default_tgs_encryption_types`";
    if (credential.ticket.empty())
        return "it has no ticket";
    return nullptr;
}

}

bool isCredentialUsable(const Credential & credential, Int64 now, Int64 clock_skew, const VectorWithMemoryTracking<Int32> & session_key_types)
{
    return !findUnusableReason(credential, now, clock_skew, session_key_types);
}

VectorWithMemoryTracking<Int32> getUsableSessionKeyTypes(const Config & config)
{
    return filterPermitted(config.getDefaultTGSEncryptionTypes(), config.getPermittedEncryptionTypes());
}

namespace
{

/// The errors of a cache that is read only for us, for example a file of another process mode `0400`, a directory
/// we cannot create files in, or a read-only mount. Other errors, also malformed data, propagate.
bool isCacheNotWritable(const ErrnoException & e)
{
    return e.getErrno() == EACCES || e.getErrno() == EPERM || e.getErrno() == EROFS;
}

/// A ticket of `client` cached under exactly the name `server`: the components and the realm, not the name type, as MIT
/// `princs_match` compares. A user to user ticket never matches, it is not ours to use or replace.
bool isCachedTicketNamed(const Credential & credential, const PrincipalName & client, const PrincipalName & server)
{
    return !credential.is_user_to_user && credential.client == client && credential.server.components == server.components
        && credential.server.realm == server.realm;
}

/// The ticket granting ticket `krbtgt/realm@HOME` of `client`, where `HOME` is the realm of `client`.
bool isTicketGrantingTicketFor(const Credential & credential, const PrincipalName & client, const PrincipalName & ticket_granting_service)
{
    return !credential.is_user_to_user && credential.client == client && credential.server == ticket_granting_service;
}

/// When a ticket is usable, see the invariants above.
struct Usability
{
    Int64 now = 0;
    Int64 clock_skew = 0;
    /// `getUsableSessionKeyTypes`.
    VectorWithMemoryTracking<Int32> session_key_types;
    /// `permitted_encryption_types`, for the encryption type of a service ticket.
    VectorWithMemoryTracking<Int32> permitted;

    explicit Usability(const Config & config)
        : now(currentTime().seconds)
        , clock_skew(config.getClockSkew())
        , session_key_types(getUsableSessionKeyTypes(config))
        , permitted(config.getPermittedEncryptionTypes())
    {
    }

    Usability(Int64 now_, Int64 clock_skew_, VectorWithMemoryTracking<Int32> session_key_types_)
        : now(now_), clock_skew(clock_skew_), session_key_types(std::move(session_key_types_))
    {
    }
};

/// Why a usable service ticket cannot be selected, null if it can: authorization data, which our requests never have
/// (MIT `KRB5_TC_MATCH_AUTHDATA`), or a ticket encryption type that the initiator refuses. A malformed ticket is an error.
const char * findServiceTicketRefusal(const Credential & credential, const Usability & usability)
{
    if (credential.has_authorization_data)
        return "it has authorization data, which is never requested";
    if (!isPermittedEncryptionType(decodeTicket(credential.ticket).encrypted_part.encryption_type, usability.permitted))
        return "it is encrypted with a type that `permitted_encryption_types` does not permit";
    return nullptr;
}

/// Why the selection refuses `credential`, null if it does not, see the invariants above.
const char * findRefusal(const Credential & credential, const Usability & usability, bool is_service_ticket)
{
    if (const char * reason = findUnusableReason(credential, usability.now, usability.clock_skew, usability.session_key_types))
        return reason;
    return is_service_ticket ? findServiceTicketRefusal(credential, usability) : nullptr;
}

/// The one selection of a ticket, see the invariants above: of the tickets in `contents` that `matches` accepts and
/// `findRefusal` does not refuse, the one issued last, on a tie the later entry, which was stored last. A malformed
/// service ticket is an error only if it would be selected.
template <typename Matches>
const Credential * selectUsable(const CredentialCacheContents & contents, Matches && matches, const Usability & usability, bool is_service_ticket)
{
    VectorWithMemoryTracking<const Credential *> candidates;
    for (const auto & credential : contents.credentials)
    {
        if (matches(credential) && isCredentialUsable(credential, usability.now, usability.clock_skew, usability.session_key_types))
            candidates.push_back(&credential);
    }
    auto issued = [](const Credential * credential) { return credential->start_time ? credential->start_time : credential->auth_time; };
    /// Reversed first, so that the stable sort keeps the later entry first on a tie.
    std::reverse(candidates.begin(), candidates.end());
    std::stable_sort(candidates.begin(), candidates.end(),
        [&](const Credential * left, const Credential * right) { return issued(left) > issued(right); });
    for (const Credential * candidate : candidates)
    {
        if (!is_service_ticket || !findServiceTicketRefusal(*candidate, usability))
            return candidate;
    }
    return nullptr;
}

/// Whether the cache has a usable entry of the same names as `credential` that was issued later, which a store keeps
/// selected instead of appending an older ticket. An entry that `findRefusal` refuses, such as the tombstone of MIT
/// `krb5_cc_remove_cred` (no start time, end time 0, authentication time -1), a service ticket of a type that is not
/// permitted or one with authorization data, never stops the store of a usable ticket.
bool hasLaterTicket(const CredentialCacheContents & contents, const Credential & credential, const Usability & usability)
{
    auto issued = [](const Credential & entry) { return entry.start_time ? entry.start_time : entry.auth_time; };
    const bool is_service_ticket = !credential.server.isTicketGrantingService();
    return std::ranges::any_of(contents.credentials, [&](const Credential & entry)
    {
        return entry.is_user_to_user == credential.is_user_to_user && entry.client == credential.client
            && entry.server == credential.server && issued(entry) > issued(credential)
            && !findRefusal(entry, usability, is_service_ticket);
    });
}

/// See `findUsableTicketGrantingTicket`.
const Credential * selectTicketGrantingTicket(const CredentialCacheContents & contents, std::string_view realm, const Usability & usability)
{
    const PrincipalName & client = contents.default_principal;
    const PrincipalName server = PrincipalName::ticketGrantingService(realm.empty() ? std::string_view(client.realm) : realm, client.realm);
    return selectUsable(contents,
        [&](const Credential & credential) { return isTicketGrantingTicketFor(credential, client, server); }, usability, false);
}

/// The cache and its default principal, which must be `client` if it is given.
CredentialCacheContents loadCacheOfClient(const String & cache_name, const PrincipalName * client)
{
    auto contents = loadCredentialCache(cache_name);
    if (!contents)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "No credentials cache found (cache {})", cache_name);
    const PrincipalName & principal = contents->default_principal;
    if (client && !(*client == principal))
        throw Exception(ErrorCodes::KERBEROS_ERROR,
            "Principal in credential cache does not match desired name (the cache {} is for {}, wanted {})",
            cache_name, principal.toString(), client->toString());
    if (principal.realm.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The default principal {} of the cache {} has no realm", principal.toString(), cache_name);
    return std::move(*contents);
}

/// A usable cached service ticket of the default principal of `contents` that is not one of `skipped`, or nullopt.
/// As MIT `check_cache` and `krb5_cc_retrieve_cred`: the requested name first, which for a service without a realm is
/// `service@` (the empty realm), under which a ticket that came through referrals is stored. Only if no usable ticket
/// has that name, also none that is skipped, `service@CLIENT_REALM` is looked up, so a ticket of the home realm never
/// wins over the referral alias. MIT also stops at an alias whose session key type is not permitted; we do not, because
/// our referral-free tickets of the home realm are stored without the alias, and the KDC would be asked every time.
std::optional<Credential> findCachedServiceTicket(
    const CredentialCacheContents & contents, const PrincipalName & service, const Usability & usability,
    const VectorWithMemoryTracking<String> & skipped)
{
    const PrincipalName & principal = contents.default_principal;
    auto select = [&](const PrincipalName & name, bool skip)
    {
        return selectUsable(contents,
            [&](const Credential & credential)
            {
                return isCachedTicketNamed(credential, principal, name)
                    && !(skip && std::find(skipped.begin(), skipped.end(), credential.ticket) != skipped.end());
            },
            usability, true);
    };
    const Credential * selected = select(service, true);
    if (!selected && service.realm.empty() && !select(service, false))
    {
        PrincipalName in_client_realm = service;
        in_client_realm.realm = principal.realm;
        selected = select(in_client_realm, true);
    }
    if (!selected)
        return std::nullopt;
    return *selected;
}

/// Refuses new tickets that the selection would refuse, before anything is stored or returned, so that unusable tickets
/// never fill the cache: every ticket must be of `principal`, the cross-realm ticket granting tickets usable, and the
/// service ticket for `service` (in any realm if `service` has none) and not refused by `findRefusal`.
void checkNewTickets(const ServiceTicket & tickets, const PrincipalName & principal, const PrincipalName & service, const Usability & usability)
{
    auto check = [&](const Credential & credential, bool is_service_ticket)
    {
        const char * reason = nullptr;
        if (!(credential.client == principal))
            reason = "it is of another client";
        else if (is_service_ticket != !credential.server.isTicketGrantingService())
            reason = is_service_ticket ? "it is a ticket granting ticket" : "it is not a ticket granting ticket";
        else if (is_service_ticket && (credential.server.components != service.components
            || (!service.realm.empty() && credential.server.realm != service.realm)))
            reason = "it is for another service";
        else
            reason = findRefusal(credential, usability, is_service_ticket);
        if (reason)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "The new ticket of {} for {} cannot be used and is not stored: {}",
                credential.client.toString(), credential.server.toString(), reason);
    };
    for (const auto & cross_realm_ticket : tickets.cross_realm_tickets)
        check(cross_realm_ticket, false);
    check(tickets.ticket, true);
}

/// A new service ticket from the KDC with a usable ticket granting ticket of the cache, checked by `checkNewTickets`.
/// Nothing is stored.
ServiceTicket getServiceTicketFromKDC(
    const KDCClient & kdc_client, const String & cache_name, const CredentialCacheContents & contents, const PrincipalName & service,
    const Usability & usability)
{
    const PrincipalName & principal = contents.default_principal;
    /// A ticket granting ticket of the realm of the service is used directly, the one of the home realm is not needed then.
    const Credential * ticket_granting_ticket = nullptr;
    if (!service.realm.empty() && service.realm != principal.realm)
        ticket_granting_ticket = selectTicketGrantingTicket(contents, service.realm, usability);
    if (!ticket_granting_ticket)
        ticket_granting_ticket = selectTicketGrantingTicket(contents, {}, usability);

    if (!ticket_granting_ticket)
    {
        /// Only for the message: why no ticket granting ticket of the home realm is usable.
        const Credential * unusable = contents.findTicketGrantingTicket();
        if (!unusable)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Matching credential not found: the cache {} has no ticket granting ticket for {}",
                cache_name, principal.toString());
        if (unusable->end_time <= usability.now)
            throw Exception(ErrorCodes::KERBEROS_ERROR, "Ticket expired (the ticket granting ticket of {} in the cache {})",
                principal.toString(), cache_name);
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The ticket granting ticket of {} in the cache {} cannot be used",
            principal.toString(), cache_name);
    }
    ServiceTicket result = kdc_client.getServiceTicket(*ticket_granting_ticket, service);
    /// The time after the reply, as its validation uses: a ticket that the KDC started when it answered is not refused
    /// as starting later than the clock skew allows.
    Usability after_reply = usability;
    after_reply.now = currentTime().seconds;
    checkNewTickets(result, principal, service, after_reply);
    result.ticket_granting_ticket = *ticket_granting_ticket;
    return result;
}

}

const Credential * findUsableTicketGrantingTicket(
    const CredentialCacheContents & contents, std::string_view realm, Int64 now, Int64 clock_skew,
    const VectorWithMemoryTracking<Int32> & session_key_types)
{
    return selectTicketGrantingTicket(contents, realm, Usability(now, clock_skew, session_key_types));
}

void storeServiceTicket(const Config & config, const String & cache_name, const PrincipalName & service, const ServiceTicket & tickets)
{
    if (!tickets.ticket_granting_ticket)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "The service ticket for {} has no ticket granting ticket to store it with", service.toString());
    const PrincipalName & principal = tickets.ticket.client;
    VectorWithMemoryTracking<Credential> to_store = tickets.cross_realm_tickets;
    to_store.push_back(tickets.ticket);
    if (service.realm.empty() && tickets.ticket.server.realm != principal.realm)
    {
        Credential under_requested_name = tickets.ticket;
        under_requested_name.server = service;
        to_store.push_back(std::move(under_requested_name));
    }

    const Usability usability(config);
    checkNewTickets(tickets, principal, service, usability);
    /// The cache is read again under its lock, so that a cache initialized meanwhile (by `kerberosInit` or `kinit`)
    /// is recognized and nothing that others stored is lost. A cache that is gone is not created again.
    try
    {
        appendToCredentialCache(
            cache_name,
            [&](const CredentialCacheContents & current)
            {
                /// The wait for the lock may have taken long enough for the new tickets to end: checked again with the
                /// time under the lock, and an exception leaves the cache as it was.
                const Usability under_lock(config);
                checkNewTickets(tickets, principal, service, under_lock);
                VectorWithMemoryTracking<Credential> appended;
                /// A cache that was initialized meanwhile, also for the same principal, does not get our tickets: they
                /// came from a ticket granting ticket that it does not have.
                if (!(current.default_principal == principal) || !current.containsExactly(*tickets.ticket_granting_ticket))
                    return appended;
                /// A ticket of the same names that was issued later stays the one selected.
                for (const auto & credential : to_store)
                {
                    if (!hasLaterTicket(current, credential, under_lock))
                        appended.push_back(credential);
                }
                return appended;
            });
    }
    catch (const ErrnoException & e)
    {
        if (!isCacheNotWritable(e))
            throw;
        /// As MIT: the ticket is used once, the next request asks the KDC again.
        LOG_DEBUG(getKerberosLogger(), "Cannot store service tickets in the credential cache {}, the KDC is asked again next time: {}",
            cache_name, e.message());
    }
}

Credential getServiceTicketUsingCache(
    const KDCClient & kdc_client, const String & cache_name, const PrincipalName & service, const PrincipalName * client)
{
    const CredentialCacheContents contents = loadCacheOfClient(cache_name, client);
    const Usability usability(kdc_client.getConfig());
    if (auto cached = findCachedServiceTicket(contents, service, usability, {}))
        return std::move(*cached);
    ServiceTicket result = getServiceTicketFromKDC(kdc_client, cache_name, contents, service, usability);
    storeServiceTicket(kdc_client.getConfig(), cache_name, service, result);
    return std::move(result.ticket);
}

ServiceTicketForRetry getServiceTicketForRetry(
    const KDCClient & kdc_client,
    const String & cache_name,
    const PrincipalName & service,
    const PrincipalName * client,
    const VectorWithMemoryTracking<String> & refused_tickets)
{
    const CredentialCacheContents contents = loadCacheOfClient(cache_name, client);
    const Usability usability(kdc_client.getConfig());
    if (auto cached = findCachedServiceTicket(contents, service, usability, refused_tickets))
        return ServiceTicketForRetry{.ticket = std::move(*cached), .new_tickets = {}};
    ServiceTicket result = getServiceTicketFromKDC(kdc_client, cache_name, contents, service, usability);
    Credential ticket = result.ticket;
    return ServiceTicketForRetry{.ticket = std::move(ticket), .new_tickets = std::move(result)};
}

}
