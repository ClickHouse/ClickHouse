#pragma once

#include "config.h"

#include <base/types.h>

#if USE_SSL

/// What `kerberosInit` does with a cache that is initialized for another principal.
enum class KerberosInitCacheOfOtherPrincipal : UInt8
{
    /// Throws: connections that use the cache without a configured principal must not start to authenticate as this one.
    Refuse,
    /// Initializes it for the principal, as `kinit` does. Only for a cache that the caller configured as its own.
    Reinitialize,
};

/// Obtains a ticket-granting ticket for `principal` from `keytab_file` into the credentials cache, or renews
/// the one there. Does nothing if the cache already has one with more than a fifth of its lifetime left,
/// unless `force` is set. An empty `cache_name` means the default cache (`KRB5CCNAME`, `default_ccache_name`
/// of `krb5.conf`, `FILE:/tmp/krb5cc_<uid>`). A new ticket granting ticket initializes the cache.
/// Throws on any failure, also when the cache cannot be written.
void kerberosInit(
    const String & keytab_file,
    const String & principal,
    const String & cache_name = "",
    bool force = false,
    KerberosInitCacheOfOtherPrincipal other_principal = KerberosInitCacheOfOtherPrincipal::Refuse);

/// The in-process cache of the logins of `principal` with a keytab (Kafka and HDFS): one per principal, used only by the
/// connections configured with this principal, so that a login never creates or changes credentials that other
/// connections or processes use. The name has the principal in hex, so it has no characters that cache names expand.
String getKeytabLoginCacheName(const String & principal);

#endif // USE_SSL
