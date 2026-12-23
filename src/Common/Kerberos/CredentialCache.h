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

    /// The credential issued last (start time, else authentication time) for the server, and for the client if it is
    /// given; on a tie the later entry, which was stored last. Usability is not checked.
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

    /// Whether the cache has a credential with the same bytes in the `FILE:` format, all fields compared.
    bool containsExactly(const Credential & credential) const;

    /// Removes the credentials whose end time is not after `now` (seconds since the epoch), but not user to user ones.
    void removeExpired(Int64 now);
};

/// Parses the `FILE:` format, versions 3 and 4. Throws on any other version and on malformed data.
CredentialCacheContents parseCredentialCache(std::string_view bytes);

/// Writes the version 4.
String serializeCredentialCache(const CredentialCacheContents & contents);

/// The prefix of the names of the private caches of keytab logins (`getKeytabLoginCacheName`), in memory.
constexpr std::string_view KEYTAB_LOGIN_CACHE_PREFIX = "MEMORY:clickhouse-keytab-login:";

/// Whether `name` is the cache of a keytab login.
bool isKeytabLoginCacheName(std::string_view name);

/// Whether the explicit name may be the cache of a keytab login.
enum class KeytabLoginCache
{
    /// The name comes from the configuration or the user.
    REFUSE,
    /// The name was made by the code for a connection configured with the principal of the login.
    ALLOW,
};

/// The name of the cache: `explicit_name` if not empty, else `KRB5CCNAME` from the environment, else
/// `configured_default` (`default_ccache_name` of `krb5.conf`), else `FILE:/tmp/krb5cc_%{uid}`.
/// As in MIT, only the value of `default_ccache_name` and the built-in default have their tokens (`%{uid}`, `%{euid}`,
/// `%{username}`) expanded, once; `explicit_name` and `KRB5CCNAME` are used literally. A name without a type is a file
/// path. A `KRB5CCNAME` that is set but empty is an error, as in MIT, which uses it as the name. A name of a keytab
/// login cache is refused.
String resolveCredentialCacheName(std::string_view explicit_name, std::string_view configured_default);

/// The same with `default_ccache_name` of `config`, which is read (and its tokens expanded) only if nothing before it
/// is set; set but empty, or empty after the expansion, it is an error. `keytab_login_cache` applies to
/// `explicit_name` only: the environment and `krb5.conf` never name a keytab login cache.
String resolveCredentialCacheName(
    std::string_view explicit_name, const Config & config, KeytabLoginCache keytab_login_cache = KeytabLoginCache::REFUSE);

/// Reads a cache. `FILE:` names are read from the file under a shared lock, waited for until a deadline as by writers;
/// `nullopt` if the file does not exist or is empty (the placeholder of a writer that died, or a rewrite that crashed).
/// Symbolic links are resolved first. The file must be a regular file owned by the effective user or root and not
/// writable by the group or by others.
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
/// mutex of this process for the path. Every wait for a lock ends at one deadline (`DEFAULT_FILE_LOCK_TIMEOUT`) with
/// `KERBEROS_ERROR`. The file is read again under the lock, and what is written decides how, as in MIT:
/// - An initialization (`krb5_cc_initialize` of MIT, done by `kinit`, a keytab login and a renewal): the update makes
///   a new cache, changes the default principal, or stores a ticket granting ticket of the home realm of the default
///   principal that the cache did not have. Nothing of the old cache survives it: only the entries the update added are
///   written, into a new file with the mode `0600` and no ACL, synced and renamed over the path under the lock of the
///   old file, then the directory is synced (opened first, so that a failure to open it changes nothing). Descriptors
///   of the old file, opened when its mode allowed it, never see the new tickets. MIT removes the file and creates it
///   again; the rename leaves no moment without a cache. A missing file is created with the mode `0600` as a locked
///   empty placeholder first, which is written in place.
/// - Anything else is a store (`krb5_cc_store_cred` of MIT, such as a new service ticket): the credentials of the
///   update that the old cache does not have byte for byte are appended to the file in its own format version (3 or
///   4), so that the file keeps its inode, owner, mode and ACL and every old byte stays. Removals and replacements made
///   by the update are not written: old entries, also expired ones and older duplicates, go only at the next
///   initialization, as in MIT. A crash in the middle of an append leaves a partial last entry, which the reader
///   refuses; if the write fails, the tail is cut off again.
/// If the file was replaced or removed meanwhile (`kinit` of MIT removes and recreates it without waiting for our
/// lock), the update is done again on the new file.
/// Throws if the cache would be larger than the reader accepts (16 MiB, 65536 entries). Other types are updated under
/// the mutex of the process-wide map, with the same rule of what an initialization keeps.
void updateCredentialCache(const String & name, const CredentialCacheUpdate & update);

/// Gets the current contents of an existing cache and returns the credentials to append to it. It runs under the lock,
/// so the same rules as for `CredentialCacheUpdate` apply.
using CredentialCacheAppend = std::function<VectorWithMemoryTracking<Credential>(const CredentialCacheContents & contents)>;

/// Stores tickets into an existing cache, as `krb5_cc_store_cred` of MIT does, for service tickets. A missing or empty
/// cache is left alone, nothing is created, and the path is not touched: returns false then, and also if there is
/// nothing to append. A `FILE:` cache gets the credentials appended under its exclusive lock in its own format version,
/// every old byte stays. A cache in memory, which only this process reads, drops expired tickets and the entries of the
/// same names that were not issued after the new ones, so that it does not grow. Returns whether it appended.
bool appendToCredentialCache(const String & name, const CredentialCacheAppend & select);

/// Replaces the whole cache with `contents`: always an initialization (a new file), which writes all of `contents`,
/// also the entries that the old cache had.
void storeCredentialCache(const String & name, const CredentialCacheContents & contents);

}
