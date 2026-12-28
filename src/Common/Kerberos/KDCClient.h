#pragma once

#include <Common/Kerberos/KDCTransport.h>
#include <Common/Kerberos/Types.h>

#include <memory>
#include <optional>
#include <string_view>

/// The client side of the AS and TGS exchanges (RFC 4120, sections 3.1 and 3.3): initial tickets from a keytab with
/// encrypted timestamp pre-authentication, service tickets, renewal and cross-realm referrals.
/// Not supported: passwords, FAST, PKINIT, forwarding, S4U, user to user, postdated tickets, name canonicalization.
namespace DB::Kerberos
{

class Config;
class Keytab;
struct CredentialCacheContents;

struct InitialCredentialOptions
{
    /// Seconds. Unset means `ticket_lifetime_seconds` and `renew_lifetime_seconds` of `kerberos_settings`.
    /// A renew lifetime above 0 asks for a renewable ticket.
    std::optional<Int64> lifetime;
    std::optional<Int64> renew_lifetime;
};

/// A service ticket and the cross-realm ticket granting tickets obtained on the way, in order.
struct ServiceTicket
{
    Credential ticket;
    VectorWithMemoryTracking<Credential> cross_realm_tickets;
    /// The ticket granting ticket that the request started from. `storeServiceTicket` stores only into a cache that still has it.
    std::optional<Credential> ticket_granting_ticket;
};

/// Every reply is validated before it is used (key, nonce, names, session key type, times).
/// Each operation gives up after `KDC_OPERATION_TIMEOUT_SECONDS` in total. Thread safe: holds no mutable state.
class KDCClient
{
public:
    /// Referral and cross-realm path hops of one `getServiceTicket` call.
    static constexpr size_t MAX_REALM_HOPS = 5;

    /// Without a transport, `KDCTCPTransport` with the default settings is used.
    explicit KDCClient(std::shared_ptr<const Config> config_, std::shared_ptr<IKDCTransport> transport_ = nullptr);

    /// The AS exchange: a ticket granting ticket `krbtgt/REALM@REALM` for `client` with a key of the keytab.
    /// Uses the key with the highest key version of the encryption type the KDC asks for.
    [[nodiscard]] Credential getInitialCredential(const Keytab & keytab, const PrincipalName & client, const InitialCredentialOptions & options = {}) const;

    /// A TGS exchange with the `RENEW` option. Throws if the ticket is not renewable or its renew time has passed.
    [[nodiscard]] Credential renewCredential(const Credential & ticket) const;

    /// Service ticket for `service` with `ticket_granting_ticket`. If `service.realm` is empty, referrals are followed;
    /// otherwise the ticket comes from that realm through the cross-realm path the KDCs give.
    /// Hops are limited by `MAX_REALM_HOPS`, a realm visited twice is an error.
    [[nodiscard]] ServiceTicket getServiceTicket(const Credential & ticket_granting_ticket, const PrincipalName & service) const;

    [[nodiscard]] const Config & getConfig() const { return *config; }

private:
    std::shared_ptr<const Config> config;
    std::shared_ptr<IKDCTransport> transport;
};

/// `service/host` for a host based service name (`service@host` of GSS-API), with the realm from
/// `kerberos_settings.domain_realm`, or an empty realm (follow referrals). The host is lowercased, not canonicalized.
PrincipalName makeHostBasedServicePrincipal(const Config & config, std::string_view service, std::string_view host);

/// A principal named in the configuration, as `krb5_parse_name` of MIT krb5 gives it: without `@` the `default_realm`,
/// which must be configured; an empty realm after `@` is an error.
PrincipalName parseConfiguredPrincipal(const Config & config, std::string_view text);

/// A service ticket through a credential cache, as a GSS-API initiator gets it: the usable ticket that was issued last
/// is returned as is; otherwise the ticket granting ticket of the default principal of the cache is used for a TGS
/// exchange and the new tickets are stored with `storeServiceTicket`. The process keeps no tickets of its own.
/// If `client` is given, it must be the default principal of the cache. User to user tickets are never touched.
/// An expired ticket granting ticket throws without contacting the KDC. Errors of reading the cache propagate.
/// A service without a realm is looked up as MIT krb5 does: first `service@`, then `service@CLIENT_REALM`.
Credential getServiceTicketUsingCache(
    const KDCClient & kdc_client, const String & cache_name, const PrincipalName & service, const PrincipalName * client = nullptr);

/// What `getServiceTicketForRetry` returns.
struct ServiceTicketForRetry
{
    Credential ticket;
    /// Set if `ticket` is new from the KDC. It is not stored yet: `storeServiceTicket` stores it once a server accepted it.
    std::optional<ServiceTicket> new_tickets;
};

/// The same as `getServiceTicketUsingCache` for a retry after a server refused `refused_tickets` (DER `Ticket`s)
/// before it authenticated itself, which anybody on the network can do. Returns another usable cached ticket, else a
/// new one that is not stored. The refused tickets stay usable for other connections.
ServiceTicketForRetry getServiceTicketForRetry(
    const KDCClient & kdc_client,
    const String & cache_name,
    const PrincipalName & service,
    const PrincipalName * client,
    const VectorWithMemoryTracking<String> & refused_tickets);

/// Stores the tickets of a TGS exchange for `service` (the requested name) in the cache, if it still has
/// `ServiceTicket::ticket_granting_ticket` byte for byte. A missing cache is not created. A usable ticket issued later
/// stops the store. As MIT krb5, a cache that cannot be written is left as it is. Other errors propagate.
void storeServiceTicket(const Config & config, const String & cache_name, const PrincipalName & service, const ServiceTicket & tickets);

/// The session key types of usable cached tickets: `default_tgs_encryption_types` that `permitted_encryption_types`
/// allows, in the order of `default_tgs_encryption_types` (`KRB5_TC_SUPPORTED_KTYPES` of MIT krb5).
VectorWithMemoryTracking<Int32> getUsableSessionKeyTypes(const Config & config);

/// A credential that has started (within the clock skew), has not ended, is not marked invalid, is not a user to user
/// ticket, and has a session key of a type of `session_key_types`.
bool isCredentialUsable(
    const Credential & credential, Int64 now, Int64 clock_skew,
    const VectorWithMemoryTracking<Int32> & session_key_types = supportedEncryptionTypes());

/// The usable ticket granting ticket of the default principal with the latest end time: `krbtgt/HOME@HOME` if `realm`
/// is empty, else `krbtgt/realm@HOME`, encrypted with a type of `permitted`. Null if there is none.
const Credential * findUsableTicketGrantingTicket(
    const CredentialCacheContents & contents, std::string_view realm, Int64 now, Int64 clock_skew,
    const VectorWithMemoryTracking<Int32> & session_key_types, const VectorWithMemoryTracking<Int32> & permitted);

}
