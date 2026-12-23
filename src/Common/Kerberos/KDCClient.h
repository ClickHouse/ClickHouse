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
    /// Seconds. Unset means `ticket_lifetime_seconds` and `renew_lifetime_seconds` of `kerberos_settings` for the realm
    /// of the client.
    /// A renew lifetime above 0 asks for a renewable ticket.
    std::optional<Int64> lifetime;
    std::optional<Int64> renew_lifetime;
};

/// A service ticket and the cross-realm ticket granting tickets obtained on the way, in order.
struct ServiceTicket
{
    Credential ticket;
    VectorWithMemoryTracking<Credential> cross_realm_tickets;
    /// The ticket granting ticket of the cache that the request started from, set by the functions that read a cache.
    /// `storeServiceTicket` stores only into a cache that still has it.
    std::optional<Credential> ticket_granting_ticket;
};

/// Every reply is checked before it is used: it must decrypt with our key, its nonce, client and server must be the
/// ones of the request, the session key must be of a requested and supported type, and its times must be sane.
/// Each of `getInitialCredential`, `renewCredential` and `getServiceTicket` gives up after
/// `KDC_OPERATION_TIMEOUT_SECONDS` in total, over all its requests, KDCs and addresses.
/// Thread safe: holds no mutable state.
class KDCClient
{
public:
    /// Referral and cross-realm path hops of one `getServiceTicket` call.
    static constexpr size_t MAX_REALM_HOPS = 5;

    /// Without a transport, `KDCTCPTransport` with the default settings is used.
    explicit KDCClient(std::shared_ptr<const Config> config_, std::shared_ptr<IKDCTransport> transport_ = nullptr);

    /// The AS exchange: a ticket granting ticket `krbtgt/REALM@REALM` for `client` with a key of the keytab.
    /// The key is the one with the highest key version of the encryption type the KDC asks for. As MIT, the request
    /// lists the types of the keys of the highest key version of the client first.
    Credential getInitialCredential(const Keytab & keytab, const PrincipalName & client, const InitialCredentialOptions & options = {}) const;

    /// A TGS exchange with the `RENEW` option. Throws if the ticket is not renewable or its renew time has passed.
    Credential renewCredential(const Credential & ticket) const;

    /// Service ticket for `service` with the ticket granting ticket `ticket_granting_ticket` (`krbtgt/R@C` of the client).
    /// If `service.realm` is empty, the request goes to the realm of the ticket granting ticket and referrals
    /// (`krbtgt/OTHER@R` in the reply) are followed. Otherwise the ticket comes from that realm, through the
    /// cross-realm path the KDCs give. Hops are limited by `MAX_REALM_HOPS`, a realm visited twice is an error.
    ServiceTicket getServiceTicket(const Credential & ticket_granting_ticket, const PrincipalName & service) const;

    const Config & getConfig() const { return *config; }

private:
    std::shared_ptr<const Config> config;
    std::shared_ptr<IKDCTransport> transport;
};

/// `service/host`, the principal of a host based service name (`service@host` of GSS-API), with the realm of the host
/// in `kerberos_settings.domain_realm`, or an empty realm (follow referrals) if there is none. The host is lowercased,
/// not canonicalized; a trailing dot is removed.
PrincipalName makeHostBasedServicePrincipal(const Config & config, std::string_view service, std::string_view host);

/// A principal named in the configuration, in a concrete realm as MIT `krb5_parse_name` gives it: without `@` the
/// `default_realm`, which must be configured; an empty realm after `@` is an error instead of the default realm.
PrincipalName parseConfiguredPrincipal(const Config & config, std::string_view text);

/// A service ticket through a credential cache, as a GSS-API initiator gets it:
/// a valid ticket for `service` in the cache is returned as is; otherwise the ticket granting ticket of the default
/// principal of the cache is used for a TGS exchange, and the new tickets are stored in the cache (`storeServiceTicket`).
/// Only the tickets in the cache are candidates: the process keeps none of its own.
/// A service without a realm is asked from the realm of the client, and referrals are followed. A cached ticket matches
/// by the full name: `service@REALM` for a service with a realm; for one without, as MIT, first `service@` (the empty
/// realm), under which a ticket that came through referrals from another realm is stored too, and only if no usable
/// ticket has that name, `service@CLIENT_REALM`.
/// If `client` is given, it must be the default principal of the cache. Only tickets of the default principal are used.
/// An expired ticket granting ticket throws `Ticket expired` without contacting the KDC. Errors of reading the cache propagate.
/// For a service of another realm, a usable ticket granting ticket of that realm in the cache is used without the one
/// of the home realm. User to user tickets of the cache are never returned, replaced or removed.
/// Of the usable tickets (`isCredentialUsable` with `getUsableSessionKeyTypes`), service tickets and ticket granting
/// tickets alike, the one issued last is used; a service ticket must be encrypted with a permitted type and have no
/// authorization data, and a malformed ticket that would be returned is an error. A new ticket from the KDC that this
/// selection would refuse is an error, and nothing of that request is stored.
Credential getServiceTicketUsingCache(
    const KDCClient & kdc_client, const String & cache_name, const PrincipalName & service, const PrincipalName * client = nullptr);

/// What `getServiceTicketForRetry` returns.
struct ServiceTicketForRetry
{
    Credential ticket;
    /// Set if `ticket` is new from the KDC. It is not stored yet: `storeServiceTicket` stores it once a server accepted it.
    std::optional<ServiceTicket> new_tickets;
};

/// The same as `getServiceTicketUsingCache` for a retry of one connection whose server refused `refused_tickets`
/// (DER `Ticket`s) before it authenticated itself, which anybody on the network can do: another usable cached ticket
/// that is not refused, else a new one from the KDC, which is not stored. Nothing is changed: the refused tickets stay
/// usable for other connections, and the new ticket replaces them only when it is stored after a server accepted it.
ServiceTicketForRetry getServiceTicketForRetry(
    const KDCClient & kdc_client,
    const String & cache_name,
    const PrincipalName & service,
    const PrincipalName * client,
    const VectorWithMemoryTracking<String> & refused_tickets);

/// Stores the tickets of a TGS exchange for `service` (the requested name) in the cache, if it still has the ticket
/// granting ticket that the request started from (`ServiceTicket::ticket_granting_ticket`, byte for byte): a cache
/// that was replaced meanwhile, also by a cache of the same principal, gets nothing. The tickets are appended; the
/// selection prefers the one issued later. As MIT, a cache that cannot be written (no
/// permission, read-only file system) is left as it is and the tickets are not kept anywhere, so the next request asks
/// the KDC again. Other errors of writing the cache propagate.
/// `config` gives the usability rules: only a usable ticket issued later stops the store. A missing cache is not created.
/// Tickets that the selection would refuse are an error, and nothing is stored then.
void storeServiceTicket(const Config & config, const String & cache_name, const PrincipalName & service, const ServiceTicket & tickets);

/// The session key types of usable cached tickets: `default_tgs_encryption_types` that `permitted_encryption_types`
/// allows, in the order of `default_tgs_encryption_types`, as MIT matches cached credentials (`KRB5_TC_SUPPORTED_KTYPES`).
VectorWithMemoryTracking<Int32> getUsableSessionKeyTypes(const Config & config);

/// A credential that can be used now: it has started (within the clock skew) and has not ended, it is not marked
/// invalid, it is not a user to user ticket, and its session key is of a type of `session_key_types`
/// (`getUsableSessionKeyTypes`).
bool isCredentialUsable(
    const Credential & credential, Int64 now, Int64 clock_skew,
    const VectorWithMemoryTracking<Int32> & session_key_types = supportedEncryptionTypes());

/// The usable (`isCredentialUsable`) ticket granting ticket of the default principal of `contents` with the latest end
/// time, the same selection as in `getServiceTicketUsingCache`: `krbtgt/HOME@HOME` if `realm` is empty, else
/// `krbtgt/realm@HOME`, where `HOME` is the realm of the default principal. Null if there is none.
const Credential * findUsableTicketGrantingTicket(
    const CredentialCacheContents & contents, std::string_view realm, Int64 now, Int64 clock_skew,
    const VectorWithMemoryTracking<Int32> & session_key_types);

}
