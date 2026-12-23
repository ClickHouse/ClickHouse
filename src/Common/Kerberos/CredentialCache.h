#pragma once

#include <Common/Kerberos/Types.h>

#include <functional>
#include <optional>
#include <string_view>

namespace DB::Kerberos
{

class Config;

/// What a credential cache holds: the default principal and the credentials (tickets).
/// Header fields (such as the KDC time offset) and configuration entries (server realm `X-CACHECONF:`, such as
/// `fast_avail` of MIT) of the `FILE:` format version 4 are not used, but kept as raw bytes and written back unchanged,
/// so that MIT tools sharing the cache keep them. The addresses, authorization data and second tickets of credentials
/// are kept the same way (`Credential::cache_second_ticket`), so a credential that is not replaced is written byte for byte.
struct CredentialCacheContents
{
    PrincipalName default_principal;
    VectorWithMemoryTracking<Credential> credentials;
    /// The tagged header fields, without their total length.
    String header_fields;
    /// Each configuration entry as it was in the file.
    VectorWithMemoryTracking<String> configuration_entries;

    /// The credential with the latest end time for the server, and for the client if it is given.
    /// User-to-user credentials (`Credential::is_user_to_user`) are never returned.
    const Credential * findCredential(const PrincipalName & server, const PrincipalName * client = nullptr) const;

    /// The ticket granting ticket `krbtgt/REALM@REALM` of the default principal, where `REALM` is its realm.
    /// If `realm` is not empty, the ticket granting ticket of that realm `krbtgt/realm@default_realm` is returned instead.
    const Credential * findTicketGrantingTicket(std::string_view realm = {}) const;

    /// Replaces the credentials with the same client and server (all of them, a cache may have duplicates), or appends.
    /// A user to user credential only replaces user to user ones, and an ordinary one only ordinary ones.
    void addOrReplace(Credential credential);

    /// The same, but a credential with the same client and server that was issued later (by its start time, else its
    /// authentication time) is kept. Returns whether `credential` was stored. Writers that obtained a ticket from the KDC
    /// use it, so that a newer ticket stored by another writer meanwhile is not replaced by an older one.
    bool addOrReplaceIfNotOlder(Credential credential);

    /// Removes the credentials whose end time is not after `now` (seconds since the epoch), but not user to user ones.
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

/// The same with `default_ccache_name` of `config`, which is read (and its tokens expanded) only if nothing before it is set.
String resolveCredentialCacheName(std::string_view explicit_name, const Config & config);

/// Reads a cache. `FILE:` names are read from the file under a shared lock; `nullopt` if the file does not exist or is
/// empty (the placeholder of a writer that died, or a rewrite that crashed). Symbolic links are resolved first. The file must be a regular file
/// owned by the effective user or root and not writable by the group or by others.
/// A file that was replaced or removed while waiting for the lock is opened again.
/// All other types (`KCM:`, `KEYRING:`, `DIR:`, `MEMORY:`, `API:`) are not talked to: they live in a process-wide
/// map keyed by the full name, and `nullopt` means nothing was stored under the name.
std::optional<CredentialCacheContents> loadCredentialCache(const String & name);

/// Gets the current contents (`nullopt` if there is no cache) and changes them. Returns whether to write them; if it
/// returns true the contents must be set. It must not access credential caches itself and must not do network calls,
/// because it runs under the lock. If it throws, nothing is written.
using CredentialCacheUpdate = std::function<bool(std::optional<CredentialCacheContents> & contents)>;

/// The read, modify and write of a cache as one step, so that concurrent writers do not lose each other's updates.
/// Every writer uses it. A `FILE:` path is resolved through symbolic links, and the target is locked exclusively with
/// `fcntl` (an OFD lock on Linux, a POSIX lock elsewhere, as MIT does, so that it excludes MIT processes too), plus a
/// mutex of this process for the path. It is read again under the lock and written in place, as MIT does, so that the
/// file keeps its inode, owner, mode and ACL: new tickets are appended, other changes truncate the file and write it
/// from the start, then the file is synced. A crash in the middle of a rewrite leaves an empty file (a missing cache) or
/// a prefix of the new cache, never a mix with the old one. If the write fails, the old bytes are put back.
/// An update that changes the default principal (a re-initialization, as `kinit` does) or that writes into an existing
/// empty file writes a new file with the mode `0600` and no ACL, syncs it and renames it over the path under the lock of
/// the old file, then syncs the directory (opened first, so that a failure to open it changes nothing),
/// as MIT `kinit` makes a new file: descriptors of the old file never see the new tickets. A missing file is created
/// with the mode `0600` as a locked empty placeholder first. If the file was replaced or removed meanwhile (`kinit` of
/// MIT removes and recreates it without waiting for our lock), the update is done again on the new file.
/// Throws if the cache would be larger than the reader accepts (16 MiB, 65536 entries). Other types are updated under
/// the mutex of the process-wide map.
void updateCredentialCache(const String & name, const CredentialCacheUpdate & update);

/// Replaces the whole cache with `contents`, through `updateCredentialCache`.
void storeCredentialCache(const String & name, const CredentialCacheContents & contents);

}
