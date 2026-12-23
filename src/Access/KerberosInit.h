#pragma once

#include "config.h"

#include <base/types.h>

#if USE_SSL

/// What `kerberosInit` does with a cache that is initialized for another principal.
enum class KerberosInitCacheOfOtherPrincipal : UInt8
{
    /// Throws: other connections that use the cache must not start to authenticate as this principal.
    Refuse,
    /// Initializes it for the principal, as `kinit` does. Only for a cache that the caller configured as its own.
    Reinitialize,
};

/// Obtains a ticket-granting ticket for `principal` from `keytab_file` into the credentials cache, or renews
/// the one there. Does nothing if the cache already has one with more than a fifth of its lifetime left,
/// unless `force` is set. `cache_name` is required: there is no default cache. A new ticket granting ticket
/// initializes the cache. A keytab login cache must be the one of `principal` (`getKeytabLoginCacheName`).
void kerberosInit(
    const String & keytab_file,
    const String & principal,
    const String & cache_name,
    bool force = false,
    KerberosInitCacheOfOtherPrincipal other_principal = KerberosInitCacheOfOtherPrincipal::Refuse);

/// The principal with its realm, `default_realm` if it has none. Callers resolve it once and use the result for
/// `getKeytabLoginCacheName` and `kerberosInit`, so that a reload of `default_realm` does not change the cache.
String resolveKeytabLoginPrincipal(const String & principal);

/// The in-memory cache of the keytab logins of `principal` (Kafka and HDFS), used only by the connections configured
/// with this principal. Pass the result of `resolveKeytabLoginPrincipal`.
String getKeytabLoginCacheName(const String & principal);

#endif // USE_SSL
