#pragma once

#include "config.h"

#include <base/types.h>

#include <optional>
#include <string_view>
#include <vector>

namespace DB
{

/// The salt of an initiator that uses the hash of `DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V3` starts with it.
/// Every hash covers the salt, so a server refuses it from a peer that declares an older revision (a downgrade).
inline constexpr std::string_view INTERSERVER_SALT_MARKER_V3 = "hash_v3:";

/// The salt of an initiator that uses the hash of `DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V4` starts with it.
/// It starts with `INTERSERVER_SALT_MARKER_V3`, so a server of revision V3 still refuses a downgrade below V3.
inline constexpr std::string_view INTERSERVER_SALT_MARKER_V4 = "hash_v3:hash_v4:";
static_assert(INTERSERVER_SALT_MARKER_V4.starts_with(INTERSERVER_SALT_MARKER_V3));

#if USE_SSL
/// The interserver secret hash of a `Query` packet, computed with the protocol revision of the other side.
/// `initial_address` is the text form of `ClientInfo::initial_address`, as `ClientInfo::write` sends it.
std::string calculateInterserverQueryHash(
    UInt64 peer_revision,
    std::string_view salt,
    UInt64 nonce,
    std::string_view cluster_secret,
    std::string_view query,
    std::string_view query_id,
    std::string_view initial_user,
    std::string_view external_roles,
    const std::optional<std::vector<String>> & current_roles,
    std::string_view initial_address);
#endif

}
