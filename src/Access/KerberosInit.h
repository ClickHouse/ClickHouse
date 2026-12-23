#pragma once

#include "config.h"

#include <base/types.h>

#if USE_SSL

/// Obtains a ticket-granting ticket for `principal` from `keytab_file` into the credentials cache, or renews
/// the one there. Does nothing if the cache already has one with more than a fifth of its lifetime left,
/// unless `force` is set. An empty `cache_name` means the default cache (`KRB5CCNAME`, `default_ccache_name`
/// of `krb5.conf`, `FILE:/tmp/krb5cc_<uid>`). Other credentials of the same principal in the cache are kept.
/// Throws on any failure, also when the cache cannot be written.
void kerberosInit(const String & keytab_file, const String & principal, const String & cache_name = "", bool force = false);

#endif // USE_SSL
