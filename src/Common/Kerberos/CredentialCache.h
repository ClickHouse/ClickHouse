#pragma once

#include <Common/Kerberos/Types.h>

#include <functional>
#include <optional>
#include <string_view>

namespace DB::Kerberos
{

/// The contents of a credential cache: the default principal and its tickets.
/// Fields of the `FILE:` format that we do not use are kept as raw bytes and written back unchanged.
struct CredentialCacheContents
{
    PrincipalName default_principal;
    VectorWithMemoryTracking<Credential> credentials;
    /// The tagged header fields of version 4.
    String header_fields;
    VectorWithMemoryTracking<String> configuration_entries;

    /// The credential issued last for the server (and client, if given). Usability is not checked.
    const Credential * findCredential(const PrincipalName & server, const PrincipalName * client = nullptr) const;

    /// `krbtgt/realm@default_realm`; with an empty `realm`, the ticket granting ticket of the home realm.
    [[nodiscard]] const Credential * findTicketGrantingTicket(std::string_view realm = {}) const;

    /// Replaces the credentials with the same client and server, or appends.
    void addOrReplace(Credential credential);

    /// The same, but keeps a credential that was issued later. Returns whether `credential` was stored.
    bool addOrReplaceIfNotOlder(Credential credential);

    /// Whether the cache has a credential with the same bytes in the `FILE:` format.
    [[nodiscard]] bool containsExactly(const Credential & credential) const;

    void removeExpired(Int64 now);
};

/// The `FILE:` format, versions 3 and 4. Throws on malformed data.
CredentialCacheContents parseCredentialCache(std::string_view bytes);

/// Writes the version 4.
String serializeCredentialCache(const CredentialCacheContents & contents);

/// The private caches of keytab logins live in memory under this prefix.
constexpr std::string_view KEYTAB_LOGIN_CACHE_PREFIX = "MEMORY:clickhouse-keytab-login:";

bool isKeytabLoginCacheName(std::string_view name);

enum class KeytabLoginCache
{
    /// The name comes from the configuration or the user.
    REFUSE,
    /// The name was made by the code for the principal of the login.
    ALLOW,
};

/// The name of a configured cache; a name without a type is a file path. An empty `name` is an error that names
/// `setting`: there is no default cache.
String resolveCredentialCacheName(
    std::string_view name, std::string_view setting, KeytabLoginCache keytab_login_cache = KeytabLoginCache::REFUSE);

/// Reads a cache: a `FILE:` cache from the file under a shared lock, any other type from the memory of the process.
/// Returns `nullopt` if there is none.
std::optional<CredentialCacheContents> loadCredentialCache(const String & name);

/// Changes the current contents (`nullopt` if there is no cache) and returns whether to write them.
/// It runs under the lock of the cache: no access to caches and no network calls.
using CredentialCacheUpdate = std::function<bool(std::optional<CredentialCacheContents> & contents)>;

/// Reads, modifies and writes a cache under its exclusive lock, as MIT krb5 does:
/// - a new cache, another default principal or a new ticket granting ticket of the home realm is an initialization:
///   a new file with the mode `0600` replaces the old one, and only the entries the update added are written;
/// - anything else is a store: the new credentials are appended to the file, which keeps its owner, mode and ACL.
void updateCredentialCache(const String & name, const CredentialCacheUpdate & update);

/// Returns the credentials to append to an existing cache. It runs under the lock, as `CredentialCacheUpdate`.
using CredentialCacheAppend = std::function<VectorWithMemoryTracking<Credential>(const CredentialCacheContents & contents)>;

/// Appends tickets to an existing cache. A missing cache is not created. Returns whether it appended.
bool appendToCredentialCache(const String & name, const CredentialCacheAppend & select);

/// Replaces the whole cache with `contents` (an initialization).
void storeCredentialCache(const String & name, const CredentialCacheContents & contents);

}
