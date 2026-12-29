#include <Common/Kerberos/GSSKerberosContext.h>

#include <Common/Exception.h>
#include <Common/Kerberos/ASN1.h>
#include <Common/Kerberos/Crypto.h>
#include <Common/Kerberos/GSSReplayCache.h>
#include <Common/Kerberos/GSSToken.h>
#include <Common/Kerberos/Keytab.h>
#include <Common/Kerberos/Messages.h>
#include <base/scope_guard.h>
#include <base/unaligned.h>

#include <openssl/crypto.h>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int KERBEROS_ERROR;
}

namespace Kerberos
{

namespace
{

/// Flags of the authenticator checksum that become context flags of the acceptor, like `INITIATOR_FLAGS` of MIT krb5
/// without `DCE_STYLE`, which is refused.
constexpr UInt32 ACCEPTED_INITIATOR_FLAGS = GSSFlag::MUTUAL | GSSFlag::REPLAY | GSSFlag::SEQUENCE | GSSFlag::INTEGRITY
    | GSSFlag::CONFIDENTIALITY | GSSFlag::IDENTIFY | GSSFlag::EXTENDED_ERROR;

void wipe(String & data)
{
    OPENSSL_cleanse(data.data(), data.size());
}

/// A random initial sequence number. MIT krb5 keeps the top two bits zero, for peers that treat it as signed.
UInt32 randomSequenceNumber()
{
    String bytes = randomBytes(4);
    return unalignedLoadBigEndian<UInt32>(bytes.data()) & 0x3FFFFFFF;
}

/// Throws with a message that names the type if the key is of an unsupported or not permitted type or has the wrong length.
void checkKeyOf(const EncryptionKey & key, std::string_view what, const VectorWithMemoryTracking<Int32> & permitted)
{
    if (!isSupportedEncryptionType(key.type))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The {} has the unsupported encryption type {}", what, encryptionTypeName(key.type));
    if (!isPermittedEncryptionType(key.type, permitted))
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The {} has the encryption type {}, which `kerberos_settings.permitted_encryption_types` does not permit",
            what,
            encryptionTypeName(key.type));
    checkKey(key);
}

void checkTicketEncryptionType(Int32 type, const String & server_name, const VectorWithMemoryTracking<Int32> & permitted)
{
    if (!isSupportedEncryptionType(type))
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The ticket for {} is encrypted with the unsupported encryption type {}",
            server_name,
            encryptionTypeName(type));
    if (!isPermittedEncryptionType(type, permitted))
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The ticket for {} is encrypted with {}, which `kerberos_settings.permitted_encryption_types` does not permit",
            server_name,
            encryptionTypeName(type));
}

/// The text of a `KRB-ERROR` comes from the peer; a long one is cut for the message.
String peerText(const std::optional<String> & text)
{
    constexpr size_t max_size = 256;
    if (!text)
        return {};
    if (text->size() <= max_size)
        return fmt::format(": {}", *text);
    return fmt::format(": {}... ({} bytes)", std::string_view(*text).substr(0, max_size), text->size());
}

}

GSSKerberosContext::GSSKerberosContext() = default;
GSSKerberosContext::~GSSKerberosContext() = default;

String GSSKerberosContext::step(std::string_view input_token)
{
    if (failed)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The GSS-API context failed before and cannot be used");
    if (complete)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The GSS-API context is already established, it takes no more tokens");
    /// Stays set if `stepImpl` throws.
    failed = true;
    String output = stepImpl(input_token);
    failed = false;
    return output;
}

const PrincipalName & GSSKerberosContext::getClientPrincipal() const
{
    if (!complete)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The GSS-API context is not established, the client is not known");
    return client;
}

GSSMessageProtection & GSSKerberosContext::getProtection()
{
    if (!complete || failed)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The GSS-API context is not established, it cannot protect messages");
    return *protection;
}

String GSSKerberosContext::getMIC(std::string_view message)
{
    return getProtection().getMIC(message);
}

void GSSKerberosContext::verifyMIC(std::string_view message, std::string_view token)
{
    getProtection().verifyMIC(message, token);
}

String GSSKerberosContext::wrap(std::string_view message, bool confidential)
{
    GSSMessageProtection & message_protection = getProtection();
    if (confidential && !(flags & GSSFlag::CONFIDENTIALITY))
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The GSS-API context has no confidentiality");
    return message_protection.wrap(message, confidential);
}

GSSMessageProtection::Unwrapped GSSKerberosContext::unwrap(std::string_view token)
{
    return getProtection().unwrap(token);
}

void GSSKerberosContext::establish(GSSMessageProtection::Parameters parameters)
{
    protection = std::make_unique<GSSMessageProtection>(std::move(parameters));
    flags |= GSSFlag::PROTECTION_READY;
    complete = true;
}

GSSKerberosInitiator::GSSKerberosInitiator(
    Credential credential_, UInt32 requested_flags, VectorWithMemoryTracking<Int32> permitted_encryption_types_)
    : credential(std::move(credential_))
    , permitted_encryption_types(std::move(permitted_encryption_types_))
{
    if (requested_flags & ~ALLOWED_REQUEST_FLAGS)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "GSS-API flags {} cannot be requested from a Kerberos initiator",
            gssFlagsToString(requested_flags & ~ALLOWED_REQUEST_FLAGS));
    flags = requested_flags | GSSFlag::INTEGRITY | GSSFlag::CONFIDENTIALITY | GSSFlag::TRANSFER;
    mechanism = ASN1::ObjectIdentifier::KERBEROS_5;
    client = credential.client;
}

GSSKerberosInitiator::~GSSKerberosInitiator()
{
    wipe(credential.session_key.value);
    wipe(subkey.value);
}

String GSSKerberosInitiator::stepImpl(std::string_view input_token)
{
    if (!request_sent)
        return makeRequest(input_token);
    processReply(input_token);
    return {};
}

String GSSKerberosInitiator::makeRequest(std::string_view input_token)
{
    if (!input_token.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The first step of a GSS-API initiator takes no token");

    const String server_name = credential.server.toString();
    if (credential.is_user_to_user)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The ticket for {} is a user to user ticket, which is not supported", server_name);
    checkKeyOf(credential.session_key, fmt::format("session key of the ticket for {}", server_name), permitted_encryption_types);
    const Ticket ticket = decodeTicket(credential.ticket);
    checkTicketEncryptionType(ticket.encrypted_part.encryption_type, server_name, permitted_encryption_types);

    authenticator_time = uniqueCurrentTime();
    if (credential.end_time != 0 && authenticator_time.seconds >= credential.end_time)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "{}: the ticket for {} ended at {}",
            errorCodeText(ErrorCode::KRB_AP_ERR_TKT_EXPIRED),
            server_name,
            ASN1::formatGeneralizedTime(credential.end_time));

    /// MIT krb5 always sends a subkey of the type of the session key, and so do we.
    subkey = generateRandomKey(credential.session_key.type);
    initial_sequence_number = randomSequenceNumber();

    Authenticator authenticator;
    authenticator.client = credential.client;
    authenticator.checksum = Checksum{GSS_CHECKSUM_TYPE, makeAuthenticatorChecksum(flags)};
    authenticator.time = authenticator_time.seconds;
    authenticator.microseconds = authenticator_time.microseconds;
    authenticator.subkey = subkey;
    authenticator.sequence_number = initial_sequence_number;
    SCOPE_EXIT(wipe(authenticator.subkey->value));

    String plaintext = encodeAuthenticator(authenticator);
    SCOPE_EXIT(wipe(plaintext));
    EncryptedData encrypted_authenticator;
    encrypted_authenticator.encryption_type = credential.session_key.type;
    encrypted_authenticator.cipher = encrypt(credential.session_key, KeyUsage::AP_REQ_AUTHENTICATOR, plaintext);

    const UInt32 options = (flags & GSSFlag::MUTUAL) ? APOption::MUTUAL_REQUIRED : 0;
    String token = frameKerberosToken(mechanism, GSSTokenId::AP_REQ, encodeAPRequest(options, credential.ticket, encrypted_authenticator));
    request_sent = true;

    if (!(flags & GSSFlag::MUTUAL))
    {
        /// No reply comes: both directions start at our sequence number, and our subkey protects the messages.
        GSSMessageProtection::Parameters parameters;
        parameters.is_initiator = true;
        parameters.key = subkey;
        parameters.send_sequence_number = initial_sequence_number;
        parameters.receive_sequence_number = initial_sequence_number;
        parameters.replay_detection = (flags & GSSFlag::REPLAY) != 0;
        parameters.sequence_detection = (flags & GSSFlag::SEQUENCE) != 0;
        establish(std::move(parameters));
    }
    return token;
}

void GSSKerberosInitiator::processReply(std::string_view input_token)
{
    const KerberosToken token = parseKerberosToken(input_token);
    /// As MIT krb5 does: the reply has the OID of our request.
    if (token.mechanism != mechanism)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The reply of the Kerberos acceptor has another mechanism OID than the request");
    if (token.token_id == GSSTokenId::KRB_ERROR)
    {
        const KRBError error = decodeKRBError(token.message);
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The Kerberos acceptor {} refused the authentication: {} (error {}){}",
            credential.server.toString(),
            errorCodeText(error.error_code),
            error.error_code,
            peerText(error.text));
    }
    if (token.token_id != GSSTokenId::AP_REP)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Expected an AP-REP token from the Kerberos acceptor, got token identifier 0x{:04x}", token.token_id);

    const EncryptedData encrypted_part = decodeAPReply(token.message);
    if (encrypted_part.encryption_type != credential.session_key.type)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The AP-REP is encrypted with {}, but the session key is {}",
            encryptionTypeName(encrypted_part.encryption_type),
            encryptionTypeName(credential.session_key.type));
    String plaintext = decrypt(credential.session_key, KeyUsage::AP_REP_ENCRYPTED_PART, encrypted_part.cipher);
    SCOPE_EXIT(wipe(plaintext));
    EncAPReplyPart reply = decodeEncAPReplyPart(plaintext);
    SCOPE_EXIT({
        if (reply.subkey)
            wipe(reply.subkey->value);
    });

    if (reply.time != authenticator_time.seconds || reply.microseconds != authenticator_time.microseconds)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "{}: the AP-REP does not echo the time of the authenticator",
            errorCodeText(ErrorCode::KRB_AP_ERR_MUT_FAIL));
    if (!reply.sequence_number)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The AP-REP has no sequence number");

    GSSMessageProtection::Parameters parameters;
    parameters.is_initiator = true;
    if (reply.subkey)
    {
        checkKeyOf(*reply.subkey, "acceptor subkey", permitted_encryption_types);
        parameters.key = *reply.subkey;
        parameters.key_is_acceptor_subkey = true;
    }
    else
    {
        parameters.key = subkey;
    }
    parameters.send_sequence_number = initial_sequence_number;
    parameters.receive_sequence_number = *reply.sequence_number;
    parameters.replay_detection = (flags & GSSFlag::REPLAY) != 0;
    parameters.sequence_detection = (flags & GSSFlag::SEQUENCE) != 0;
    establish(std::move(parameters));
}

GSSKerberosAcceptor::GSSKerberosAcceptor(
    std::shared_ptr<const Keytab> keytab_,
    std::optional<PrincipalName> acceptor_principal_,
    UInt32 clock_skew_,
    std::shared_ptr<GSSReplayCache> replay_cache_,
    VectorWithMemoryTracking<Int32> permitted_encryption_types_)
    : keytab(std::move(keytab_))
    , acceptor_principal(std::move(acceptor_principal_))
    , clock_skew(clock_skew_)
    , replay_cache(std::move(replay_cache_))
    , permitted_encryption_types(std::move(permitted_encryption_types_))
{
    if (!keytab)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A Kerberos acceptor needs a keytab");
    if (!replay_cache)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "A Kerberos acceptor needs a replay cache");
    if (acceptor_principal && acceptor_principal->components.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The Kerberos acceptor principal has no name");
}

GSSKerberosAcceptor::~GSSKerberosAcceptor() = default;

const PrincipalName & GSSKerberosAcceptor::getServerPrincipal() const
{
    if (!isComplete())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The GSS-API context is not established, the server is not known");
    return server;
}

Int64 GSSKerberosAcceptor::getTicketEndTime() const
{
    if (!isComplete())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The GSS-API context is not established, the ticket is not known");
    return ticket_end_time;
}

/// The order of checks follows RFC 4120 section 3.2.3 and `rd_req_decoded_opt` of MIT krb5. The replay cache is written last,
/// after every check passed, so that refused authenticators do not fill it.
String GSSKerberosAcceptor::stepImpl(std::string_view input_token)
{
    const KerberosToken token = parseKerberosToken(input_token);
    if (token.token_id != GSSTokenId::AP_REQ)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "Expected an AP-REQ token from the Kerberos initiator, got token identifier 0x{:04x}", token.token_id);
    mechanism = token.mechanism;

    const APRequest request = decodeAPRequest(token.message);
    if (request.options & APOption::USE_SESSION_KEY)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "User to user authentication is not supported");

    /// Find the service key by the name in the ticket, its encryption type and its key version.
    const PrincipalName & ticket_server = request.ticket.server;
    const Int32 ticket_type = request.ticket.encrypted_part.encryption_type;
    checkTicketEncryptionType(ticket_type, ticket_server.toString(), permitted_encryption_types);

    PrincipalName key_principal = ticket_server;
    if (acceptor_principal)
    {
        const auto & components = acceptor_principal->components;
        const bool realm_matches = acceptor_principal->realm.empty() || acceptor_principal->realm == ticket_server.realm;
        /// An empty host matches any host: `service/` is the service name `service` of `GSSAcceptorContext`.
        const bool any_host_matches = components.size() == 2 && components[1].empty() && ticket_server.components.size() == 2
            && components[0] == ticket_server.components[0];
        if (!realm_matches || (components != ticket_server.components && !any_host_matches))
            throw Exception(
                ErrorCodes::KERBEROS_ERROR,
                "{}: the ticket is for {}, the acceptor is {}",
                errorCodeText(ErrorCode::KRB_AP_ERR_NOT_US),
                ticket_server.toString(),
                acceptor_principal->toString());
    }
    const UInt32 key_version = request.ticket.encrypted_part.key_version.value_or(0);
    const auto keys = keytab->findKeys(key_principal, ticket_type, key_version);
    if (keys.empty())
    {
        String types;
        for (Int32 type : keytab->getEncryptionTypes(key_principal))
            types += (types.empty() ? "" : ", ") + encryptionTypeName(type);
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "No key table entry found matching {} with encryption type {} and key version {} (keys of the principal: {})",
            key_principal.toString(),
            encryptionTypeName(ticket_type),
            key_version,
            types.empty() ? String("none") : types);
    }
    /// The newest version first; MIT krb5 also takes the first match.
    const KeytabEntry & service_key = *keys.front();

    String ticket_plaintext = decrypt(service_key.key, KeyUsage::TICKET, request.ticket.encrypted_part.cipher);
    SCOPE_EXIT(wipe(ticket_plaintext));
    EncTicketPart ticket = decodeEncTicketPart(ticket_plaintext);
    SCOPE_EXIT(wipe(ticket.key.value));
    checkKeyOf(ticket.key, fmt::format("session key of the ticket for {}", ticket_server.toString()), permitted_encryption_types);

    /// We never know the address of the peer, so address-bound tickets are refused rather than accepted unchecked.
    if (!ticket.addresses.empty())
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The ticket of {} is bound to client addresses, which is not supported", ticket.client.toString());
    /// We do not evaluate cross-realm paths: a path is accepted only if the KDC checked it. A direct trust has an empty path.
    if (!ticket.transited.contents.empty() && !(ticket.flags & TicketFlag::TRANSITED_POLICY_CHECKED))
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The ticket of {} has transited realms that the KDC did not check (`TRANSITED-POLICY-CHECKED` is not set)",
            ticket.client.toString());
    checkAuthorizationDataIsIgnorable(ticket.authorization_data, "ticket");

    if (request.authenticator.encryption_type != ticket.key.type)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "The authenticator is encrypted with {}, but the session key is {}",
            encryptionTypeName(request.authenticator.encryption_type),
            encryptionTypeName(ticket.key.type));
    String authenticator_plaintext = decrypt(ticket.key, KeyUsage::AP_REQ_AUTHENTICATOR, request.authenticator.cipher);
    SCOPE_EXIT(wipe(authenticator_plaintext));
    Authenticator authenticator = decodeAuthenticator(authenticator_plaintext);
    SCOPE_EXIT({
        if (authenticator.subkey)
            wipe(authenticator.subkey->value);
    });
    checkAuthorizationDataIsIgnorable(authenticator.authorization_data, "authenticator");

    if (!(authenticator.client == ticket.client))
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "{}: the authenticator is from {}, the ticket is for {}",
            errorCodeText(ErrorCode::KRB_AP_ERR_BADMATCH),
            authenticator.client.toString(),
            ticket.client.toString());

    /// `KerberosTime` values are years 0 to 9999, so this arithmetic cannot overflow.
    const Time now = currentTime();
    const Int64 skew = clock_skew;
    const Int64 start_time = ticket.start_time.value_or(ticket.auth_time);
    /// The skew below would otherwise give a ticket that ends before it starts a window of validity.
    if (ticket.end_time < start_time)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "{}: the ticket ends at {}, before it starts at {}",
            errorCodeText(ErrorCode::KRB_AP_ERR_TKT_NYV),
            ASN1::formatGeneralizedTime(ticket.end_time),
            ASN1::formatGeneralizedTime(start_time));
    if (start_time - skew > now.seconds)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "{}: the ticket starts at {}",
            errorCodeText(ErrorCode::KRB_AP_ERR_TKT_NYV),
            ASN1::formatGeneralizedTime(start_time));
    if (ticket.flags & TicketFlag::INVALID)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "{}: the ticket has the `INVALID` flag", errorCodeText(ErrorCode::KRB_AP_ERR_TKT_NYV));
    if (now.seconds - skew > ticket.end_time)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "{}: the ticket ended at {}",
            errorCodeText(ErrorCode::KRB_AP_ERR_TKT_EXPIRED),
            ASN1::formatGeneralizedTime(ticket.end_time));
    if (authenticator.time - now.seconds > skew || now.seconds - authenticator.time > skew)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "{}: the authenticator time is {}, the time here is {}, the allowed skew is {} seconds",
            errorCodeText(ErrorCode::KRB_AP_ERR_SKEW),
            ASN1::formatGeneralizedTime(authenticator.time),
            ASN1::formatGeneralizedTime(now.seconds),
            clock_skew);

    /// MIT krb5 also accepts a missing checksum and regular checksums (Samba); every GSS-API initiator we know sends this one.
    if (!authenticator.checksum)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The authenticator has no GSS-API checksum");
    if (authenticator.checksum->type != GSS_CHECKSUM_TYPE)
        throw Exception(
            ErrorCodes::KERBEROS_ERROR,
            "{}: the authenticator checksum has type {}, expected 0x8003",
            errorCodeText(ErrorCode::KRB_AP_ERR_INAPP_CKSUM),
            authenticator.checksum->type);
    const UInt32 initiator_flags = parseAuthenticatorChecksum(authenticator.checksum->value);
    if (initiator_flags & GSSFlag::DCE_STYLE)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "DCE style GSS-API contexts are not supported");

    if (authenticator.subkey)
        checkKeyOf(*authenticator.subkey, "initiator subkey", permitted_encryption_types);
    if (!authenticator.sequence_number)
        throw Exception(ErrorCodes::KERBEROS_ERROR, "The authenticator has no sequence number");
    const UInt32 initiator_sequence_number = *authenticator.sequence_number;

    replay_cache->record(request.authenticator.cipher, Time{authenticator.time, authenticator.microseconds}, clock_skew, now);

    /// The initiator subkey protects messages if there is no acceptor subkey, else the session key.
    const EncryptionKey & initiator_key = authenticator.subkey ? *authenticator.subkey : ticket.key;
    GSSMessageProtection::Parameters parameters;
    parameters.is_initiator = false;
    parameters.receive_sequence_number = initiator_sequence_number;
    parameters.replay_detection = (initiator_flags & GSSFlag::REPLAY) != 0;
    parameters.sequence_detection = (initiator_flags & GSSFlag::SEQUENCE) != 0;

    String output;
    if (initiator_flags & GSSFlag::MUTUAL)
    {
        /// Like MIT krb5 for these encryption types: a new acceptor subkey of the type of the initiator key, a new sequence number.
        EncAPReplyPart reply;
        reply.time = authenticator.time;
        reply.microseconds = authenticator.microseconds;
        reply.subkey = generateRandomKey(initiator_key.type);
        reply.sequence_number = randomSequenceNumber();
        SCOPE_EXIT(wipe(reply.subkey->value));

        String reply_plaintext = encodeEncAPReplyPart(reply);
        SCOPE_EXIT(wipe(reply_plaintext));
        EncryptedData encrypted_reply;
        encrypted_reply.encryption_type = ticket.key.type;
        encrypted_reply.cipher = encrypt(ticket.key, KeyUsage::AP_REP_ENCRYPTED_PART, reply_plaintext);
        output = frameKerberosToken(mechanism, GSSTokenId::AP_REP, encodeAPReply(encrypted_reply));

        parameters.key = *reply.subkey;
        parameters.key_is_acceptor_subkey = true;
        parameters.send_sequence_number = *reply.sequence_number;
    }
    else
    {
        /// No reply: both directions start at the sequence number of the initiator.
        parameters.key = initiator_key;
        parameters.send_sequence_number = initiator_sequence_number;
    }

    client = ticket.client;
    server = service_key.principal;
    ticket_end_time = ticket.end_time;
    flags = (initiator_flags & ACCEPTED_INITIATOR_FLAGS) | GSSFlag::TRANSFER;
    establish(std::move(parameters));
    return output;
}

}

}
