#pragma once

#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <functional>
#include <string_view>

/// Our own implementation of the part of Kerberos 5 that ClickHouse uses (RFC 4120, RFC 4121).
namespace DB::Kerberos
{

/// The encryption types we support (RFC 3962 and RFC 8009). Everything else is refused.
enum class EncryptionType : Int32
{
    AES128_CTS_HMAC_SHA1_96 = 17,
    AES256_CTS_HMAC_SHA1_96 = 18,
    AES128_CTS_HMAC_SHA256_128 = 19,
    AES256_CTS_HMAC_SHA384_192 = 20,
};

bool isSupportedEncryptionType(Int32 type);

/// All supported types, in the order of `DEFAULT` of MIT: 18, 17, 20, 19. The permitted types when nothing restricts them.
VectorWithMemoryTracking<Int32> supportedEncryptionTypes();

/// Whether `type` is supported and in `permitted` (`kerberos_settings.permitted_encryption_types`).
bool isPermittedEncryptionType(Int32 type, const VectorWithMemoryTracking<Int32> & permitted);

/// The MIT name, also for the types we refuse; `etype N` for unknown ones.
String encryptionTypeName(Int32 type);

/// Parses an MIT name or alias (`aes256-cts`, `aes256-cts-hmac-sha1-96`, `rc4-hmac`, ...). Returns 0 if unknown.
Int32 encryptionTypeFromName(std::string_view name);

/// Principal name types (RFC 4120, section 6.2).
namespace NameType
{
    constexpr Int32 UNKNOWN = 0;
    constexpr Int32 PRINCIPAL = 1;
    constexpr Int32 SRV_INST = 2;
    constexpr Int32 SRV_HST = 3;
}

struct PrincipalName
{
    Int32 type = NameType::PRINCIPAL;
    VectorWithMemoryTracking<String> components;
    String realm;

    /// Parses `name/instance@REALM` with the backslash escapes of `krb5_parse_name`. Without `@` the realm is `default_realm`.
    static PrincipalName parse(std::string_view text, std::string_view default_realm = {});

    /// The reverse of `parse`.
    String toString() const;
    String toStringWithoutRealm() const;

    /// Name types are not compared (RFC 4120, section 6.2).
    bool operator==(const PrincipalName & other) const { return realm == other.realm && components == other.components; }

    /// True for `krbtgt/X@Y`.
    bool isTicketGrantingService() const;

    /// `krbtgt/target_realm@issuing_realm`
    static PrincipalName ticketGrantingService(std::string_view target_realm, std::string_view issuing_realm);
};

struct EncryptionKey
{
    Int32 type = 0;
    String value;
};

/// Ticket flags (RFC 4120, section 5.3) as the 32-bit value stored in credential caches.
namespace TicketFlag
{
    constexpr UInt32 FORWARDABLE = 0x40000000;
    constexpr UInt32 FORWARDED = 0x20000000;
    constexpr UInt32 PROXIABLE = 0x10000000;
    constexpr UInt32 PROXY = 0x08000000;
    constexpr UInt32 MAY_POSTDATE = 0x04000000;
    constexpr UInt32 INVALID = 0x01000000;
    constexpr UInt32 RENEWABLE = 0x00800000;
    constexpr UInt32 INITIAL = 0x00400000;
    constexpr UInt32 PRE_AUTHENT = 0x00200000;
    /// The KDC checked the `transited` field of the ticket against its policy.
    constexpr UInt32 TRANSITED_POLICY_CHECKED = 0x00080000;
    /// The realm of the service trusts it with delegated credentials (RFC 5896).
    constexpr UInt32 OK_AS_DELEGATE = 0x00040000;
}

/// A ticket together with what its owner needs to use it.
struct Credential
{
    PrincipalName client;
    PrincipalName server;
    EncryptionKey session_key;

    /// Seconds since the epoch, 0 if absent.
    Int64 auth_time = 0;
    Int64 start_time = 0;
    Int64 end_time = 0;
    Int64 renew_till = 0;

    UInt32 ticket_flags = 0;

    /// DER encoding of the `Ticket`.
    String ticket;

    /// `is_skey` of the `FILE:` cache: a user-to-user ticket encrypted in the session key of another ticket.
    /// Such credentials are kept on rewrite but never returned by `CredentialCacheContents::findCredential`.
    bool is_user_to_user = false;
    /// The `is_skey` byte as it was read, which MIT keeps as any nonzero value; written back while `is_user_to_user` is set.
    UInt8 cache_is_skey = 0;

    /// Fields of a `FILE:` cache entry that are not used, as they were read, so that a rewrite keeps them byte for byte:
    /// the addresses and the authorization data, each with its count, and the second ticket with its length.
    /// Empty for a credential that did not come from a cache file, which is written without them.
    String cache_addresses_and_authorization_data;
    String cache_second_ticket;
    /// The cache entry has authorization data that its client asked for. We never ask for any, so such a service ticket
    /// is never selected (MIT `KRB5_TC_MATCH_AUTHDATA` with the empty authorization data of the request).
    bool has_authorization_data = false;
};

struct Time
{
    Int64 seconds = 0;
    Int32 microseconds = 0;
};

/// The time all Kerberos code uses for clock skew and lifetime checks.
Time currentTime();

/// `currentTime`, but later than every result before it, as MIT makes the time of authenticators: when the clock gives the
/// same or a slightly earlier time (less than a second), one microsecond after the last result. A larger step back is
/// taken as it is. Two contexts with the same ticket then never accept each other's AP-REP, which echoes only the time.
Time uniqueCurrentTime();

/// For tests: replaces the time source. An empty function restores the system clock. Resets `uniqueCurrentTime`.
void setTimeSourceForTests(std::function<Time()> source);

}
