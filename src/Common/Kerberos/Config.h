#pragma once

#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <chrono>
#include <memory>
#include <optional>
#include <string_view>

namespace Poco::Util
{
class AbstractConfiguration;
}

namespace DB::Kerberos
{

/// A host and a TCP port of a KDC.
struct HostAndPort
{
    String host;
    UInt16 port = 88;

    bool operator==(const HostAndPort &) const = default;
};

/// The Kerberos settings of ClickHouse: the section `kerberos_settings` of the server configuration, with the lookups
/// that the Kerberos code needs. Nothing is read from `krb5.conf` or from the environment.
///
/// Immutable after construction, so it can be shared between threads as `std::shared_ptr<const Config>`.
/// The lookups keep the semantics of the `krb5.conf` relations of MIT krb5 that they replace. Every value is validated when the section is read.
class Config
{
public:
    /// Reads and validates the section `prefix`. A missing section gives an empty configuration (no realms).
    /// Throws `KERBEROS_ERROR` naming the setting for an unknown key, a repeated key or an invalid value.
    static std::shared_ptr<const Config> fromConfiguration(
        const Poco::Util::AbstractConfiguration & configuration, const String & prefix = "kerberos_settings");

    /// The configuration of the process, set by the server at startup and at each configuration reload.
    /// An empty configuration until it is set.
    static std::shared_ptr<const Config> getCurrent();
    static void setCurrent(std::shared_ptr<const Config> config);

    /// `default_realm`. Throws `KERBEROS_ERROR` with advice if it is not configured.
    [[nodiscard]] String getDefaultRealm() const;

    /// The `kdc` addresses of the realm, empty if the realm is not configured.
    [[nodiscard]] VectorWithMemoryTracking<HostAndPort> getKDCs(std::string_view realm) const;

    /// The realm of `domain_realm` for a host, or an empty string if there is none (then referrals are tried).
    /// The host is lowercased, a trailing dot is removed, IP addresses never match, then the host and each
    /// suffix (`a.b.c`, `.b.c`, `b.c`, `.c`, `c`) is looked up in the exact spelling of the configuration.
    [[nodiscard]] String getRealmForHost(std::string_view host) const;

    /// The guess of MIT krb5 when `getRealmForHost` found nothing: the uppercased parent domain of the host, or the
    /// default realm if the host has no dot or is an IP address.
    [[nodiscard]] String getFallbackRealmForHost(std::string_view host) const;

    /// `clock_skew_seconds`, default 300.
    [[nodiscard]] Int64 getClockSkew() const;

    /// `request_timeout_seconds`: the longest time of one request to the KDCs of a realm over all of them.
    /// Zero (the default) is no limit beyond ours, see `KDCTCPTransport`.
    [[nodiscard]] std::chrono::milliseconds getRequestTimeout() const;

    /// `ticket_lifetime_seconds` (default 24 hours) and `renew_lifetime_seconds` (default 0, not renewable).
    /// The setting of the realm has priority over the global one.
    [[nodiscard]] Int64 getTicketLifetime(std::string_view realm = {}) const;
    [[nodiscard]] Int64 getRenewLifetime(std::string_view realm = {}) const;

    /// `permitted_encryption_types` (default: all supported, 18, 17, 20, 19), `default_ticket_encryption_types` and
    /// `default_tgs_encryption_types` (default: the permitted ones).
    [[nodiscard]] const VectorWithMemoryTracking<Int32> & getPermittedEncryptionTypes() const { return permitted_encryption_types; }
    [[nodiscard]] const VectorWithMemoryTracking<Int32> & getDefaultTicketEncryptionTypes() const { return default_ticket_encryption_types; }
    [[nodiscard]] const VectorWithMemoryTracking<Int32> & getDefaultTGSEncryptionTypes() const { return default_tgs_encryption_types; }

    /// What forbids encrypted timestamp pre-authentication for clients of `realm`, for the error message, or an empty
    /// string if nothing does: `disable_encrypted_timestamp` of the realm or the global one. Any true value is enough.
    [[nodiscard]] String getEncryptedTimestampDisabledBy(std::string_view realm) const;

private:
    struct Realm
    {
        String name;
        VectorWithMemoryTracking<HostAndPort> kdcs;
        std::optional<Int64> ticket_lifetime;
        std::optional<Int64> renew_lifetime;
        bool disable_encrypted_timestamp = false;
    };

    struct DomainMapping
    {
        String domain;
        String realm;
    };

    Config() = default;

    [[nodiscard]] const Realm * findRealm(std::string_view name) const;

    /// For error messages.
    String prefix = "kerberos_settings";
    String default_realm;
    Int64 clock_skew = 300;
    std::chrono::milliseconds request_timeout{0};
    Int64 ticket_lifetime = 24 * 3600;
    Int64 renew_lifetime = 0;
    bool disable_encrypted_timestamp = false;
    VectorWithMemoryTracking<Int32> permitted_encryption_types;
    VectorWithMemoryTracking<Int32> default_ticket_encryption_types;
    VectorWithMemoryTracking<Int32> default_tgs_encryption_types;
    VectorWithMemoryTracking<Realm> realms;
    VectorWithMemoryTracking<DomainMapping> domain_realm;
};

}
