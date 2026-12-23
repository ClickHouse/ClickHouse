#pragma once

#include <Common/Kerberos/Types.h>

#include <optional>
#include <string_view>

namespace DB::Kerberos
{

/// What a credential cache holds: the default principal and the credentials (tickets).
/// Configuration entries (server realm `X-CACHECONF:`), header fields (such as the KDC time offset), addresses,
/// authorization data and second tickets of the `FILE:` format are dropped when reading and written empty.
struct CredentialCacheContents
{
    PrincipalName default_principal;
    VectorWithMemoryTracking<Credential> credentials;

    /// The credential with the latest end time for the server, and for the client if it is given.
    /// User-to-user credentials (`Credential::is_user_to_user`) are never returned.
    const Credential * findCredential(const PrincipalName & server, const PrincipalName * client = nullptr) const;

    /// The ticket granting ticket `krbtgt/REALM@REALM` of the default principal, where `REALM` is its realm.
    /// If `realm` is not empty, the ticket granting ticket of that realm `krbtgt/realm@default_realm` is returned instead.
    const Credential * findTicketGrantingTicket(std::string_view realm = {}) const;

    /// Replaces the credential with the same client and server, or appends a new one.
    void addOrReplace(Credential credential);

    /// Removes the credentials whose end time is not after `now` (seconds since the epoch).
    void removeExpired(Int64 now);
};

/// Parses the `FILE:` format, versions 3 and 4. Throws on any other version and on malformed data.
CredentialCacheContents parseCredentialCache(std::string_view bytes);

/// Writes the version 4.
String serializeCredentialCache(const CredentialCacheContents & contents);

/// The name of the cache: `explicit_name` if not empty, else `KRB5CCNAME` from the environment, else
/// `configured_default` (`default_ccache_name` of `krb5.conf`), else `FILE:/tmp/krb5cc_%{uid}`.
/// Expands `%{uid}`, `%{euid}` and `%{username}`. A name without a type is a file path.
String resolveCredentialCacheName(std::string_view explicit_name, std::string_view configured_default);

/// Reads a cache. `FILE:` names are read from the file under a shared lock; `nullopt` if the file does not exist.
/// The file must be a regular file owned by the effective user or root and not writable by the group or by others.
/// All other types (`KCM:`, `KEYRING:`, `DIR:`, `MEMORY:`, `API:`) are not talked to: they live in a process-wide
/// map keyed by the full name, and `nullopt` means nothing was stored under the name.
std::optional<CredentialCacheContents> loadCredentialCache(const String & name);

/// Writes a cache. A `FILE:` cache is written to a temporary file with the mode `0600` that replaces the target by `rename`,
/// then the directory is synced. Throws if the cache would be larger than the reader accepts (16 MiB).
void storeCredentialCache(const String & name, const CredentialCacheContents & contents);

}
