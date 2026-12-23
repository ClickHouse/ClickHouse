#pragma once

#include <Common/Kerberos/Types.h>

#include <optional>
#include <string_view>

/// Kerberos messages of RFC 4120 section 5, the subset a client, a KDC client and a GSS-API acceptor need.
/// Decoders check `pvno`, the message type, mandatory fields and canonical DER, refuse trailing bytes,
/// and skip unknown fields with higher context tags. All errors throw `ErrorCodes::KERBEROS_ERROR`.
/// Principal names in requests and replies: the realm is carried in `PrincipalName::realm`.
namespace DB::Kerberos
{

/// The APPLICATION tag numbers of messages, also the values of their `msg-type` fields.
namespace MessageType
{
    constexpr Int32 TICKET = 1;
    constexpr Int32 AUTHENTICATOR = 2;
    constexpr Int32 ENC_TICKET_PART = 3;
    constexpr Int32 AS_REQ = 10;
    constexpr Int32 AS_REP = 11;
    constexpr Int32 TGS_REQ = 12;
    constexpr Int32 TGS_REP = 13;
    constexpr Int32 AP_REQ = 14;
    constexpr Int32 AP_REP = 15;
    constexpr Int32 ENC_AS_REP_PART = 25;
    constexpr Int32 ENC_TGS_REP_PART = 26;
    constexpr Int32 ENC_AP_REP_PART = 27;
    constexpr Int32 KRB_ERROR = 30;
}

/// The APPLICATION tag number of the outer element, to tell a reply from a `KRB-ERROR`. Throws if it is not one.
Int32 peekMessageType(std::string_view der);

/// Pre-authentication data types (RFC 4120, section 7.5.2).
namespace PreauthenticationType
{
    constexpr Int32 TGS_REQ = 1;
    constexpr Int32 ENC_TIMESTAMP = 2;
    constexpr Int32 ETYPE_INFO2 = 19;
    /// RFC 6113: an opaque value of the KDC that the client returns in its next request.
    constexpr Int32 FX_COOKIE = 133;
}

/// KDC options (RFC 4120, section 5.4.1) as a 32-bit value, bit 0 is the most significant bit.
namespace KDCOption
{
    constexpr UInt32 FORWARDABLE = 0x40000000;
    constexpr UInt32 FORWARDED = 0x20000000;
    constexpr UInt32 PROXIABLE = 0x10000000;
    constexpr UInt32 PROXY = 0x08000000;
    constexpr UInt32 ALLOW_POSTDATE = 0x04000000;
    constexpr UInt32 RENEWABLE = 0x00800000;
    constexpr UInt32 CANONICALIZE = 0x00010000;
    constexpr UInt32 RENEWABLE_OK = 0x00000010;
    constexpr UInt32 RENEW = 0x00000002;
}

/// AP options (RFC 4120, section 5.5.1).
namespace APOption
{
    constexpr UInt32 USE_SESSION_KEY = 0x40000000;
    constexpr UInt32 MUTUAL_REQUIRED = 0x20000000;
}

/// Error codes of `KRB-ERROR` (RFC 4120, section 7.5.9).
namespace ErrorCode
{
    constexpr Int32 KDC_ERR_NONE = 0;
    constexpr Int32 KDC_ERR_NAME_EXP = 1;
    constexpr Int32 KDC_ERR_SERVICE_EXP = 2;
    constexpr Int32 KDC_ERR_BAD_PVNO = 3;
    constexpr Int32 KDC_ERR_C_PRINCIPAL_UNKNOWN = 6;
    constexpr Int32 KDC_ERR_S_PRINCIPAL_UNKNOWN = 7;
    constexpr Int32 KDC_ERR_PRINCIPAL_NOT_UNIQUE = 8;
    constexpr Int32 KDC_ERR_NULL_KEY = 9;
    constexpr Int32 KDC_ERR_NEVER_VALID = 11;
    constexpr Int32 KDC_ERR_POLICY = 12;
    constexpr Int32 KDC_ERR_BADOPTION = 13;
    constexpr Int32 KDC_ERR_ETYPE_NOSUPP = 14;
    constexpr Int32 KDC_ERR_SUMTYPE_NOSUPP = 15;
    constexpr Int32 KDC_ERR_PADATA_TYPE_NOSUPP = 16;
    constexpr Int32 KDC_ERR_CLIENT_REVOKED = 18;
    constexpr Int32 KDC_ERR_SERVICE_REVOKED = 19;
    constexpr Int32 KDC_ERR_TGT_REVOKED = 20;
    constexpr Int32 KDC_ERR_CLIENT_NOTYET = 21;
    constexpr Int32 KDC_ERR_SERVICE_NOTYET = 22;
    constexpr Int32 KDC_ERR_KEY_EXPIRED = 23;
    constexpr Int32 KDC_ERR_PREAUTH_FAILED = 24;
    constexpr Int32 KDC_ERR_PREAUTH_REQUIRED = 25;
    constexpr Int32 KDC_ERR_SERVER_NOMATCH = 26;
    constexpr Int32 KDC_ERR_SVC_UNAVAILABLE = 29;
    constexpr Int32 KRB_AP_ERR_BAD_INTEGRITY = 31;
    constexpr Int32 KRB_AP_ERR_TKT_EXPIRED = 32;
    constexpr Int32 KRB_AP_ERR_TKT_NYV = 33;
    constexpr Int32 KRB_AP_ERR_REPEAT = 34;
    constexpr Int32 KRB_AP_ERR_NOT_US = 35;
    constexpr Int32 KRB_AP_ERR_BADMATCH = 36;
    constexpr Int32 KRB_AP_ERR_SKEW = 37;
    constexpr Int32 KRB_AP_ERR_BADVERSION = 39;
    constexpr Int32 KRB_AP_ERR_MSG_TYPE = 40;
    constexpr Int32 KRB_AP_ERR_MODIFIED = 41;
    constexpr Int32 KRB_AP_ERR_BADKEYVER = 44;
    constexpr Int32 KRB_AP_ERR_NOKEY = 45;
    constexpr Int32 KRB_AP_ERR_MUT_FAIL = 46;
    constexpr Int32 KRB_AP_ERR_INAPP_CKSUM = 50;
    constexpr Int32 KRB_ERR_RESPONSE_TOO_BIG = 52;
    constexpr Int32 KRB_ERR_GENERIC = 60;
    constexpr Int32 KRB_AP_ERR_NO_TGT = 67;
    constexpr Int32 KDC_ERR_WRONG_REALM = 68;
    constexpr Int32 KDC_ERR_PREAUTH_EXPIRED = 90;
    constexpr Int32 KDC_ERR_MORE_PREAUTH_DATA_REQUIRED = 91;
}

/// The text MIT krb5 prints for an error code, `KRB5 error code N` for unknown ones.
String errorCodeText(Int32 error_code);

struct EncryptedData
{
    Int32 encryption_type = 0;
    std::optional<UInt32> key_version;
    String cipher;
};

struct Checksum
{
    Int32 type = 0;
    String value;
};

struct PreauthenticationData
{
    Int32 type = 0;
    String value;
};

using PreauthenticationDataList = VectorWithMemoryTracking<PreauthenticationData>;

/// Decoders refuse lists with more elements than this: principal name components, `PA-DATA`, `ETYPE-INFO2`,
/// `LastReq`, host addresses and authorization data. Real messages have a few elements.
constexpr size_t MAX_DECODED_LIST_SIZE = 256;

/// Authorization data types (RFC 4120, section 7.5.4).
namespace AuthorizationDataType
{
    constexpr Int32 IF_RELEVANT = 1;
    constexpr Int32 KDC_ISSUED = 4;
    constexpr Int32 AND_OR = 5;
    constexpr Int32 MANDATORY_FOR_KDC = 8;
}

/// One element of `AuthorizationData`: `ad-type` and the undecoded `ad-data`.
struct AuthorizationDataEntry
{
    Int32 type = 0;
    String data;
};

using AuthorizationData = VectorWithMemoryTracking<AuthorizationDataEntry>;

/// Throws `KERBEROS_ERROR` unless every top-level element may be ignored by a server that understands none of them.
/// By RFC 4120, section 5.2.6, only the contents of `AD-IF-RELEVANT` may be ignored; any other type is critical.
/// `what` names the message for the error, for example `ticket` or `authenticator`.
void checkAuthorizationDataIsIgnorable(const AuthorizationData & authorization_data, std::string_view what);

/// `HostAddress ::= SEQUENCE { addr-type [0] Int32, address [1] OCTET STRING }`.
struct HostAddress
{
    Int32 type = 0;
    String address;
};

using HostAddresses = VectorWithMemoryTracking<HostAddress>;

/// `TransitedEncoding ::= SEQUENCE { tr-type [0] Int32, contents [1] OCTET STRING }`.
/// Empty `contents` means the ticket was issued by the realm of the client without intermediate realms.
struct TransitedEncoding
{
    Int32 type = 0;
    String contents;
};

/// `Ticket` (`APPLICATION 1`). The realm of the service is `server.realm`.
struct Ticket
{
    PrincipalName server;
    EncryptedData encrypted_part;
};

Ticket decodeTicket(std::string_view der);
String encodeTicket(const Ticket & ticket);

/// `EncTicketPart` (`APPLICATION 3`), decrypted from `Ticket::encrypted_part`.
/// Transited, client addresses and authorization data are decoded but not interpreted: the acceptor decides.
struct EncTicketPart
{
    UInt32 flags = 0;
    EncryptionKey key;
    PrincipalName client;
    Int64 auth_time = 0;
    std::optional<Int64> start_time;
    Int64 end_time = 0;
    std::optional<Int64> renew_till;
    TransitedEncoding transited;
    /// Empty if `caddr` is absent or an empty list.
    HostAddresses addresses;
    /// Empty if absent. Check with `checkAuthorizationDataIsIgnorable`.
    AuthorizationData authorization_data;
};

EncTicketPart decodeEncTicketPart(std::string_view der);

/// `KDC-REQ-BODY` without addresses, enc-authorization-data and additional tickets.
struct KDCRequestBody
{
    UInt32 options = 0;
    /// AS requests only. Its realm is not encoded, `realm` is.
    std::optional<PrincipalName> client;
    /// The realm of the server, which is also the realm of the client in AS requests.
    String realm;
    /// Its realm is not encoded, `realm` is.
    std::optional<PrincipalName> server;
    std::optional<Int64> from;
    Int64 till = 0;
    std::optional<Int64> renew_till;
    /// At most 2^31 - 1: MIT KDCs decode the nonce as `Int32`. Larger values throw.
    UInt32 nonce = 0;
    /// In order of preference.
    VectorWithMemoryTracking<Int32> encryption_types;
};

struct KDCRequest
{
    PreauthenticationDataList preauthentication_data;
    KDCRequestBody body;
};

/// The encoding is deterministic: the body inside a request is exactly `encodeKDCRequestBody(request.body)`,
/// which is what the checksum of a TGS request authenticator covers.
String encodeKDCRequestBody(const KDCRequestBody & body);
String encodeASRequest(const KDCRequest & request);
String encodeTGSRequest(const KDCRequest & request);

/// `AS-REP` or `TGS-REP`.
struct KDCReply
{
    PreauthenticationDataList preauthentication_data;
    PrincipalName client;
    Ticket ticket;
    /// The exact DER of `ticket` as the KDC sent it, for `Credential::ticket`.
    String ticket_der;
    EncryptedData encrypted_part;
};

/// `expected_message_type` is `MessageType::AS_REP` or `MessageType::TGS_REP`.
KDCReply decodeKDCReply(std::string_view der, Int32 expected_message_type);

/// `EncASRepPart` or `EncTGSRepPart`: both tags are accepted for both replies, because some KDCs use 26 in AS replies.
/// Last request, key expiration and encrypted pre-authentication data are checked, then ignored.
struct EncKDCReplyPart
{
    EncryptionKey key;
    UInt32 nonce = 0;
    UInt32 flags = 0;
    Int64 auth_time = 0;
    /// If absent, the ticket is valid from `auth_time`.
    std::optional<Int64> start_time;
    Int64 end_time = 0;
    std::optional<Int64> renew_till;
    PrincipalName server;
    /// `caddr`, empty if absent.
    HostAddresses addresses;
};

EncKDCReplyPart decodeEncKDCReplyPart(std::string_view der);

/// `KRB-ERROR` (`APPLICATION 30`).
struct KRBError
{
    std::optional<Int64> client_time;
    std::optional<Int32> client_microseconds;
    Int64 server_time = 0;
    Int32 server_microseconds = 0;
    Int32 error_code = 0;
    /// Present if `cname` is. Its realm is `crealm`, empty if the KDC did not send it.
    std::optional<PrincipalName> client;
    PrincipalName server;
    std::optional<String> text;
    std::optional<String> data;
};

KRBError decodeKRBError(std::string_view der);

/// `METHOD-DATA`, the e-data of `KDC_ERR_PREAUTH_REQUIRED`. May be empty.
PreauthenticationDataList decodeMethodData(std::string_view der);

/// `PA-ENC-TS-ENC`, to be encrypted into the value of `PA-ENC-TIMESTAMP`.
String encodePAEncTimestamp(Int64 seconds, std::optional<Int32> microseconds);

struct ETypeInfo2Entry
{
    Int32 encryption_type = 0;
    std::optional<String> salt;
    std::optional<String> s2k_parameters;
};

/// `ETYPE-INFO2`, the value of padata type 19. Never empty.
VectorWithMemoryTracking<ETypeInfo2Entry> decodeETypeInfo2(std::string_view der);

/// `AP-REQ` (`APPLICATION 14`).
struct APRequest
{
    UInt32 options = 0;
    Ticket ticket;
    /// The exact DER of `ticket`.
    String ticket_der;
    EncryptedData authenticator;
};

/// `ticket_der` is copied verbatim, it must be one DER element.
String encodeAPRequest(UInt32 options, std::string_view ticket_der, const EncryptedData & authenticator);
APRequest decodeAPRequest(std::string_view der);

/// `Authenticator` (`APPLICATION 2`).
struct Authenticator
{
    PrincipalName client;
    std::optional<Checksum> checksum;
    Int32 microseconds = 0;
    Int64 time = 0;
    std::optional<EncryptionKey> subkey;
    std::optional<UInt32> sequence_number;
    /// Written only if not empty. Check with `checkAuthorizationDataIsIgnorable`.
    AuthorizationData authorization_data;
};

String encodeAuthenticator(const Authenticator & authenticator);
Authenticator decodeAuthenticator(std::string_view der);

/// `AP-REP` (`APPLICATION 15`): only the encrypted part.
String encodeAPReply(const EncryptedData & encrypted_part);
EncryptedData decodeAPReply(std::string_view der);

/// `EncAPRepPart` (`APPLICATION 27`).
struct EncAPReplyPart
{
    Int64 time = 0;
    Int32 microseconds = 0;
    std::optional<EncryptionKey> subkey;
    std::optional<UInt32> sequence_number;
};

String encodeEncAPReplyPart(const EncAPReplyPart & part);
EncAPReplyPart decodeEncAPReplyPart(std::string_view der);

}
