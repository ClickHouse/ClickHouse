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
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>

#include <openssl/crypto.h>

#include <algorithm>
#include <cerrno>
#include <cstring>
#include <limits>
#include <mutex>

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
    Int64 lifetime = options.lifetime.value_or(config->getTicketLifetime(realm));
    Int64 renew_lifetime = options.renew_lifetime.value_or(config->getRenewLifetime(realm));
    if (lifetime <= 0)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The ticket lifetime must be positive, got {}", lifetime);

    /// Like MIT, the types for which the keytab has a key come first, so the KDC picks one of them for the reply.
    auto permitted = config->getPermittedEncryptionTypes();
    auto wanted = filterPermitted(config->getDefaultTicketEncryptionTypes(), permitted);
    VectorWithMemoryTracking<Int32> encryption_types;
    VectorWithMemoryTracking<Int32> types_without_key;
    for (Int32 type : wanted)
    {
        if (keytab.findKeys(client, type).empty())
            types_without_key.push_back(type);
        else
            encryption_types.push_back(type);
    }
    if (encryption_types.empty())
    {
        String present;
        for (Int32 type : keytab.getEncryptionTypes(client))
            present += (present.empty() ? "" : ", ") + encryptionTypeName(type);
        throw Exception(ErrorCodes::KERBEROS_ERROR,
            "Keytab contains no suitable keys for {} (the keytab has keys of types: {}; permitted types are AES only)",
            client.toString(), present.empty() ? "none" : present);
    }
    size_t types_with_key = encryption_types.size();
    encryption_types.insert(encryption_types.end(), types_without_key.begin(), types_without_key.end());

    auto key_for_type = [&](Int32 type, UInt32 key_version) -> const KeytabEntry *
    {
        if (std::find(encryption_types.begin(), encryption_types.begin() + types_with_key, type) == encryption_types.begin() + types_with_key)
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
            if (!key)
                key = key_for_type(encryption_types.front(), 0);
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

bool isCredentialUsable(const Credential & credential, Int64 now, Int64 clock_skew, const VectorWithMemoryTracking<Int32> & permitted)
{
    Int64 start_time = credential.start_time ? credential.start_time : credential.auth_time;
    return credential.end_time > now && start_time <= now + clock_skew && !(credential.ticket_flags & TicketFlag::INVALID)
        && !credential.is_user_to_user && isPermittedEncryptionType(credential.session_key.type, permitted) && !credential.ticket.empty();
}

namespace
{

/// Service tickets of caches that cannot be written (a read-only file made by an external `kinit`), kept in the process
/// so that the KDC is not asked again for every connection. MIT ignores the failure to store a service ticket too.
struct UnstoredTickets
{
    /// Bounds per cache and on the number of caches; real use has a few caches and a few services.
    static constexpr size_t MAX_TICKETS_PER_CACHE = 1024;
    static constexpr size_t MAX_REJECTED_PER_CACHE = 64;
    static constexpr size_t MAX_CACHES = 64;

    struct Entry
    {
        CredentialCacheContents contents;
        /// The ticket granting ticket of the cache when the copy was made: when the cache gets another one (an operator
        /// ran `kinit` again), the copy belongs to an older cache and is dropped.
        String ticket_granting_ticket;
        /// Tickets of the cache that a server refused, which the cache keeps because it cannot be written.
        VectorWithMemoryTracking<String> rejected;
        UInt64 last_used = 0;
    };

    std::mutex mutex;
    UnorderedMapWithMemoryTracking<String, Entry> caches;
    UInt64 use_counter = 0;
};

UnstoredTickets & unstoredTickets()
{
    static UnstoredTickets instance;
    return instance;
}

/// The errors of a cache that is read only for us, for example a file of another process mode `0400`, a directory
/// we cannot create files in, or a read-only mount. Other errors, also malformed data, propagate.
bool isCacheNotWritable(const ErrnoException & e)
{
    return e.getErrno() == EACCES || e.getErrno() == EPERM || e.getErrno() == EROFS;
}

/// How a cached ticket must be named. A service without a realm (no `[domain_realm]` entry) is first asked from the
/// realm of the client, so the ticket is for `service@CLIENT_REALM`; a ticket that came through referrals from another
/// realm is stored also under the requested name with the empty realm, as MIT does, and is found by that name.
/// A ticket of some other realm never matches.
bool isCachedTicketFor(const Credential & credential, const PrincipalName & client, const PrincipalName & service)
{
    if (!(credential.client == client) || credential.server.components != service.components)
        return false;
    if (!service.realm.empty())
        return credential.server.realm == service.realm;
    return credential.server.realm.empty() || credential.server.realm == client.realm;
}

/// The usable ticket for `service` with the latest end time, skipping the tickets in `rejected`.
/// The ticket itself must be encrypted with a permitted type too, as the initiator checks.
const Credential * findCachedTicket(
    const CredentialCacheContents & contents,
    const PrincipalName & service,
    Int64 now,
    Int64 clock_skew,
    const VectorWithMemoryTracking<Int32> & permitted,
    const VectorWithMemoryTracking<String> * rejected = nullptr)
{
    const Credential * cached = nullptr;
    for (const auto & credential : contents.credentials)
    {
        if (isCachedTicketFor(credential, contents.default_principal, service) && isCredentialUsable(credential, now, clock_skew, permitted)
            && (!cached || credential.end_time > cached->end_time)
            && (!rejected || std::find(rejected->begin(), rejected->end(), credential.ticket) == rejected->end())
            && isPermittedEncryptionType(decodeTicket(credential.ticket).encrypted_part.encryption_type, permitted))
            cached = &credential;
    }
    return cached;
}

/// The copy of the cache `cache_name` kept in the process, if it belongs to the current contents of the cache.
/// A copy of another principal or of an older ticket granting ticket is dropped. Called with the mutex held.
UnstoredTickets::Entry * findUnstoredCopy(UnstoredTickets & unstored, const String & cache_name, const CredentialCacheContents & contents)
{
    auto it = unstored.caches.find(cache_name);
    if (it == unstored.caches.end())
        return nullptr;
    const Credential * ticket_granting_ticket = contents.findTicketGrantingTicket();
    if (!(it->second.contents.default_principal == contents.default_principal) || !ticket_granting_ticket
        || it->second.ticket_granting_ticket != ticket_granting_ticket->ticket)
    {
        unstored.caches.erase(it);
        return nullptr;
    }
    it->second.last_used = ++unstored.use_counter;
    return &it->second;
}

}

Credential getServiceTicketUsingCache(
    const KDCClient & kdc_client,
    const String & cache_name,
    const PrincipalName & service,
    const PrincipalName * client,
    CachedServiceTicket cached_service_ticket)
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

    Int64 now = currentTime().seconds;
    Int64 clock_skew = kdc_client.getConfig().getClockSkew();
    const auto permitted = kdc_client.getConfig().getPermittedEncryptionTypes();
    auto & unstored = unstoredTickets();

    if (cached_service_ticket == CachedServiceTicket::Reuse)
    {
        std::lock_guard lock(unstored.mutex);
        /// The copy in the process wins over a ticket of the cache that is not newer: it was obtained after the cache
        /// was read last time, often because the server refused the ticket of the cache.
        const UnstoredTickets::Entry * copy = findUnstoredCopy(unstored, cache_name, *contents);
        const Credential * in_process = copy ? findCachedTicket(copy->contents, service, now, clock_skew, permitted) : nullptr;
        const Credential * in_cache = findCachedTicket(*contents, service, now, clock_skew, permitted, copy ? &copy->rejected : nullptr);
        if (in_cache && (!in_process || in_cache->end_time > in_process->end_time))
            return *in_cache;
        if (in_process)
            return *in_process;
    }

    const Credential * ticket_granting_ticket = contents->findTicketGrantingTicket();
    if (!ticket_granting_ticket)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Matching credential not found: the cache {} has no ticket granting ticket for {}",
            cache_name, principal.toString());
    if (ticket_granting_ticket->end_time <= now)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Ticket expired (the ticket granting ticket of {} in the cache {})",
            principal.toString(), cache_name);
    if (!isCredentialUsable(*ticket_granting_ticket, now, clock_skew, permitted))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The ticket granting ticket of {} in the cache {} cannot be used",
            principal.toString(), cache_name);

    const Credential * start = ticket_granting_ticket;
    if (!service.realm.empty() && service.realm != principal.realm)
    {
        const Credential * cross_realm = contents->findTicketGrantingTicket(service.realm);
        if (cross_realm && isCredentialUsable(*cross_realm, now, clock_skew, permitted))
            start = cross_realm;
    }

    ServiceTicket result = kdc_client.getServiceTicket(*start, service);

    VectorWithMemoryTracking<Credential> to_store = result.cross_realm_tickets;
    to_store.push_back(result.ticket);
    if (service.realm.empty() && result.ticket.server.realm != principal.realm)
    {
        Credential under_requested_name = result.ticket;
        under_requested_name.server = service;
        to_store.push_back(std::move(under_requested_name));
    }
    auto add_tickets = [&](CredentialCacheContents & current)
    {
        current.removeExpired(now);
        for (const auto & credential : to_store)
        {
            /// A ticket the server refused is replaced even if the cache has a newer one of the same name.
            if (cached_service_ticket == CachedServiceTicket::Replace && credential.server.components == service.components)
                current.addOrReplace(credential);
            else
                current.addOrReplaceIfNotOlder(credential);
        }
    };

    /// The cache is read again under its lock, so that a ticket granting ticket stored meanwhile (by `kerberosInit`)
    /// is not overwritten by the contents read above.
    try
    {
        updateCredentialCache(
            cache_name,
            [&](std::optional<CredentialCacheContents> & current)
            {
                /// A cache that was removed or initialized for another principal meanwhile does not get our tickets.
                if (!current || !(current->default_principal == principal))
                    return false;
                add_tickets(*current);
                return true;
            });
    }
    catch (const ErrnoException & e)
    {
        if (!isCacheNotWritable(e))
            throw;
        std::lock_guard lock(unstored.mutex);
        UnstoredTickets::Entry * copy = findUnstoredCopy(unstored, cache_name, *contents);
        if (!copy)
        {
            LOG_WARNING(getKerberosLogger(), "Cannot store service tickets in the credential cache {}, keeping them in memory: {}",
                cache_name, e.message());
            /// The least recently used copy makes room; its tickets are asked from the KDC again when needed.
            if (unstored.caches.size() >= UnstoredTickets::MAX_CACHES)
                unstored.caches.erase(std::min_element(unstored.caches.begin(), unstored.caches.end(),
                    [](const auto & left, const auto & right) { return left.second.last_used < right.second.last_used; }));
            copy = &unstored.caches[cache_name];
            copy->contents.default_principal = principal;
            copy->ticket_granting_ticket = ticket_granting_ticket->ticket;
            copy->last_used = ++unstored.use_counter;
        }
        add_tickets(copy->contents);
        auto & credentials = copy->contents.credentials;
        if (credentials.size() > UnstoredTickets::MAX_TICKETS_PER_CACHE)
            credentials.erase(credentials.begin(), credentials.end() - UnstoredTickets::MAX_TICKETS_PER_CACHE);
        /// The tickets of the cache for this service were refused by the server, and the cache keeps them.
        if (cached_service_ticket == CachedServiceTicket::Replace)
        {
            for (const auto & credential : contents->credentials)
                if (isCachedTicketFor(credential, principal, service)
                    && std::find(copy->rejected.begin(), copy->rejected.end(), credential.ticket) == copy->rejected.end())
                    copy->rejected.push_back(credential.ticket);
            if (copy->rejected.size() > UnstoredTickets::MAX_REJECTED_PER_CACHE)
                copy->rejected.erase(copy->rejected.begin(), copy->rejected.end() - UnstoredTickets::MAX_REJECTED_PER_CACHE);
        }
    }
    return std::move(result.ticket);
}

}
