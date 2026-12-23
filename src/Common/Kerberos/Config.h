#pragma once

#include <base/types.h>
#include <Common/VectorWithMemoryTracking.h>

#include <initializer_list>
#include <memory>
#include <optional>
#include <span>
#include <string_view>

namespace DB::Kerberos
{

/// A host and a TCP port of a KDC.
struct HostAndPort
{
    String host;
    UInt16 port = 88;

    bool operator==(const HostAndPort &) const = default;
};

/// Parses a duration the way MIT `krb5_string_to_deltat` does, in seconds: `3600`, `10h`, `1d 2h 3m 4s`, `1:30`,
/// `1:02:03`, `2-12:00:00`. The result must fit in 32 bits. Unlike MIT, any unknown character is an error.
/// Throws `KERBEROS_ERROR` for an invalid string.
Int64 parseDuration(std::string_view text);

/// Parses the boolean spellings of MIT: `y`, `yes`, `true`, `t`, `1`, `on` and `n`, `no`, `false`, `nil`, `0`, `off`,
/// in any case. Throws `KERBEROS_ERROR` for anything else.
bool parseBoolean(std::string_view text);

/// A node of the parsed configuration: a relation `name = value` or a section with children.
/// An implementation detail of `Config`, public only so that the parser can build it.
struct ConfigNode
{
    String name;
    String value;
    bool is_relation = false;
    /// The name was marked with `*`: later files and later relations of the same name are ignored.
    bool is_final = false;
    VectorWithMemoryTracking<std::unique_ptr<ConfigNode>> children;
};

/// The contents of `krb5.conf` and the lookups that the Kerberos code needs, with the semantics and the defaults of MIT krb5.
///
/// Immutable after loading, so it can be shared between threads as `std::shared_ptr<const Config>`.
/// Relations that this implementation does not use are parsed and ignored, but only those that loosen what we do or
/// that configure something we do not have, for example `udp_preference_limit`, `rdns`, `dns_canonicalize_hostname`,
/// `dns_lookup_realm`, `forwardable`, `proxiable`, `allow_weak_crypto`, `[capaths]`, `[appdefaults]` and `[logging]`.
/// A restricting value that cannot be honoured is an error where it would matter, see `checkInitialCredentialPolicy`.
class Config
{
public:
    /// A path of section names ending with a relation name, for example `{"realms", "EXAMPLE.COM", "kdc"}`.
    using Path = std::span<const std::string_view>;

    /// Limits that protect from huge or cyclic configuration. Exceeding one throws `KERBEROS_ERROR`.
    static constexpr size_t max_file_size = 1 << 20;
    static constexpr size_t max_include_depth = 8;
    static constexpr size_t max_total_files = 256;
    static constexpr size_t max_total_size = 4 << 20;
    static constexpr size_t max_nesting = 16;
    static constexpr size_t max_line_length = 2046;
    /// Entries of all `includedir` directories of one load, also those whose names are skipped.
    static constexpr size_t max_directory_entries = 4096;

    /// Reads the files of the environment variable `KRB5_CONFIG` (a colon separated list), or `/etc/krb5.conf:/usr/local/etc/krb5.conf`.
    /// Files that do not exist are skipped. If none exists, the configuration is empty. As MIT, an entry that is a directory
    /// reads the files in it as `includedir` does.
    static std::shared_ptr<const Config> load();

    /// The same for an explicit list. Later files add to the earlier ones, they do not replace them.
    static std::shared_ptr<const Config> loadFromFiles(const VectorWithMemoryTracking<String> & paths);

    /// Parses the text of one file. `include` and `includedir` still read the file system. For tests.
    static std::shared_ptr<const Config> parse(std::string_view text);

    /// All values of a relation, in file order, files in the given order. Empty if there is none.
    VectorWithMemoryTracking<String> getValues(Path path) const;
    VectorWithMemoryTracking<String> getValues(std::initializer_list<std::string_view> path) const;

    /// The first value of a relation.
    std::optional<String> getString(Path path) const;
    std::optional<String> getString(std::initializer_list<std::string_view> path) const;

    /// Throws `KERBEROS_ERROR` if the value is not a boolean spelling of MIT.
    bool getBoolean(Path path, bool default_value) const;
    bool getBoolean(std::initializer_list<std::string_view> path, bool default_value) const;

    /// A duration in seconds, see `parseDuration`. Throws `KERBEROS_ERROR` for an invalid value.
    Int64 getDuration(Path path, Int64 default_value) const;
    Int64 getDuration(std::initializer_list<std::string_view> path, Int64 default_value) const;

    /// `[libdefaults] default_realm`. Throws `KERBEROS_ERROR` with advice if it is not configured.
    String getDefaultRealm() const;

    /// The `kdc` values of `[realms] REALM`, default port 88. A `tcp/` prefix is accepted. Entries that need another
    /// transport (`udp/`, `https://`, a socket path) are skipped. Throws `KERBEROS_ERROR` for a malformed entry.
    VectorWithMemoryTracking<HostAndPort> getKDCs(std::string_view realm) const;

    /// `dns_lookup_kdc`, else `dns_fallback`, else true (the default of MIT).
    bool shouldLookupKDCInDNS() const;

    /// The realm of `[domain_realm]` for a host, or an empty string if there is none (then MIT tries referrals).
    /// The host is lowercased, a trailing dot is removed, IP addresses never match, then the host and each
    /// suffix (`a.b.c`, `.b.c`, `b.c`, `.c`, `c`) is looked up in the exact spelling of the file.
    String getRealmForHost(std::string_view host) const;

    /// The guess of MIT when `getRealmForHost` found nothing: the uppercased parent domain of the host, or the
    /// default realm if the host has no dot or is an IP address.
    String getFallbackRealmForHost(std::string_view host) const;

    /// `[libdefaults] clockskew`, in seconds, default 300.
    Int64 getClockSkew() const;

    /// `[libdefaults] request_timeout`, in seconds: the longest time of one request to the KDCs of a realm over all of
    /// them, as MIT `k5_sendto` (1.22). Zero (the default) is no limit beyond ours, see `KDCTCPTransport`.
    Int64 getRequestTimeout() const;

    /// `ticket_lifetime` (default 24 hours) and `renew_lifetime` (default 0, not renewable), in seconds. As in MIT,
    /// `[libdefaults] REALM = { ticket_lifetime = ... }` has priority over `[libdefaults] ticket_lifetime`.
    Int64 getTicketLifetime(std::string_view realm = {}) const;
    Int64 getRenewLifetime(std::string_view realm = {}) const;

    /// The enctypes of `permitted_enctypes`, `default_tkt_enctypes` and `default_tgs_enctypes`. The syntax is that of
    /// MIT (`DEFAULT`, `aes`, `+name`, `-name`, unknown names ignored), only supported types are kept. The two
    /// defaults fall back to `permitted_enctypes`, which falls back to `DEFAULT` = 18, 17, 20, 19.
    /// Throws `KERBEROS_ERROR` if the list leaves no supported type.
    VectorWithMemoryTracking<Int32> getPermittedEncryptionTypes() const;
    VectorWithMemoryTracking<Int32> getDefaultTicketEncryptionTypes() const;
    VectorWithMemoryTracking<Int32> getDefaultTGSEncryptionTypes() const;

    /// `default_ccache_name` and `default_keytab_name` with the Unix tokens of MIT expanded: `%{uid}` and `%{USERID}`
    /// (real uid), `%{euid}`, `%{username}` (of the effective uid), `%{TEMP}` and `%{null}`. Empty if absent. Throws
    /// `KERBEROS_ERROR` for an unknown token and for `%{LIBDIR}`, `%{BINDIR}`, `%{SBINDIR}` (no MIT installation here).
    String getDefaultCredentialCacheName() const;
    String getDefaultKeytabName() const;

    /// `[libdefaults] default_rcache_name` with the same tokens expanded, or nothing if absent (MIT `k5_rc_default`).
    std::optional<String> getDefaultReplayCacheName() const;

    /// `[libdefaults] ignore_acceptor_hostname`, default false.
    bool getIgnoreAcceptorHostname() const;

    /// What forbids encrypted timestamp pre-authentication for clients of `realm`, for the error message, or an empty
    /// string if nothing does: `disable_encrypted_timestamp = true` in `[realms] REALM` (where MIT reads it), in
    /// `[libdefaults] REALM` or in `[libdefaults]`, or `[plugins] clpreauth` with `disable = encrypted_timestamp` or with
    /// `enable_only` values that do not name it. Any of them is enough. Throws `KERBEROS_ERROR` for an invalid boolean.
    String getEncryptedTimestampDisabledBy(std::string_view realm) const;

    /// Throws `KERBEROS_ERROR` if a relation asks for a restriction of the initial ticket requests of `realm` that this
    /// implementation cannot honour, for example `noaddresses = false`. The rules are in a table in `Config.cpp`;
    /// the reasons for every other relation are in the documentation of the Kerberos support.
    void checkInitialCredentialPolicy(std::string_view realm) const;

private:
    Config(VectorWithMemoryTracking<std::unique_ptr<ConfigNode>> roots_, String sources_);

    VectorWithMemoryTracking<Int32> getEncryptionTypes(std::string_view key) const;
    String getExpandedName(std::string_view key) const;
    std::optional<String> getLibdefaultsString(std::string_view realm, std::string_view option) const;

    /// The root of every file that was read, in order.
    VectorWithMemoryTracking<std::unique_ptr<ConfigNode>> roots;
    /// For error messages: the files that were read.
    String sources;
};

}
