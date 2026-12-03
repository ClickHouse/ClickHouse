#pragma once

#include <Access/IAccessEntity.h>
#include <Common/Logger_fwd.h>
#include <Core/UUID.h>
#include <vector>
#include <memory>
#include <unordered_set>

namespace Poco::Util
{
    class AbstractConfiguration;
}

namespace DB
{
class AccessControl;
class AuthenticationData;
struct IAccessEntity;


class UsersConfigParser
{
public:
    explicit UsersConfigParser(AccessControl & access_control_);

    [[nodiscard]] std::vector<AccessEntityPtr> parseUsers(
        const Poco::Util::AbstractConfiguration & config,
        const std::unordered_set<UUID> & allowed_profile_ids,
        const std::unordered_set<UUID> & role_ids_from_users_config) const;

    [[nodiscard]] std::vector<AccessEntityPtr> parseRoles(
        const Poco::Util::AbstractConfiguration & config,
        const std::unordered_set<UUID> & role_ids_from_users_config) const;

    [[nodiscard]] std::vector<AccessEntityPtr> parseQuotas(const Poco::Util::AbstractConfiguration & config) const;
    [[nodiscard]] std::vector<AccessEntityPtr> parseRowPolicies(const Poco::Util::AbstractConfiguration & config) const;

    [[nodiscard]] std::vector<AccessEntityPtr> parseSettingsProfiles(
        const Poco::Util::AbstractConfiguration & config,
        const std::unordered_set<UUID> & allowed_parent_profile_ids) const;

    /// The authentication methods of the user with the given name, as `parseUsers` reads them from the users
    /// configuration; none if there is no such user. It does not need the access control, so a tool can use it to look
    /// at the users of a server that is not running. Every authentication type is allowed here.
    [[nodiscard]] static std::vector<AuthenticationData> parseUserAuthenticationMethods(
        const Poco::Util::AbstractConfiguration & config, const String & user_name);

    static UUID generateID(AccessEntityType type, const String & name);
    static UUID generateID(const IAccessEntity & entity);

    static std::unordered_set<UUID> getAllowedIDs(
        const Poco::Util::AbstractConfiguration & config,
        const String & configuration_key,
        AccessEntityType type);

private:
    AccessControl & access_control;
    LoggerPtr log;
};

}
