#include <Core/InterserverSecretHash.h>

#if USE_SSL

#include <Core/ProtocolDefines.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <Common/OpenSSLHelpers.h>

namespace DB
{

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
    std::string_view initial_address)
{
    const bool framed = peer_revision >= DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V3;

    MessageDigest digest(EVP_sha256());
    auto add = [&](std::string_view field)
    {
        if (framed)
        {
            digest.update(std::to_string(field.size()));
            digest.update(":");
        }
        digest.update(field);
    };

    add(salt);
    add(std::to_string(nonce));
    add(cluster_secret);
    add(query);
    add(query_id);
    add(initial_user);

    if (peer_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_EXTERNALLY_GRANTED_ROLES)
        add(external_roles);

    String current_roles_str;
    if (peer_revision >= DBMS_MIN_PROTOCOL_VERSION_WITH_INTERSERVER_CURRENT_ROLES && current_roles.has_value())
    {
        WriteBufferFromString buffer(current_roles_str);
        writeVectorBinary(*current_roles, buffer);
        buffer.finalize();
    }
    /// An absent list adds nothing to the legacy hash and an empty field to the framed one.
    add(current_roles_str);

    /// The shard checks the `HOST` restriction of the initial user against this address.
    if (peer_revision >= DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_V4)
        add(initial_address);

    /// TODO: add the addresses of the initiator and of the target server
    return digest.finalize();
}

}

#endif
