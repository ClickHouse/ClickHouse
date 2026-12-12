#pragma once

#include <Access/IAccessEntity.h>
#include <Common/Logger_fwd.h>
#include <Core/UUID.h>
#include <vector>
#include <memory>
#include <optional>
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

    /// Roles, quotas, and settings profiles from `users.xml` used to be stored under their config keys as
    /// `Poco::Util::AbstractConfiguration::keys` returned them at that time: with a backslash before every dot
    /// and with nothing else changed (e.g. `my\.role`). Now they are stored under the names themselves (`my.role`).
    /// The old names are still what the existing configurations may refer to, and the IDs of these entities,
    /// which other access storages refer to, are generated from the old names (see `generateID`).
    /// So this is a fixed legacy format, not the escaping of config keys: the latter has been corrected since
    /// (see `Poco::Util::XMLConfiguration::escapeKey`), while this one has to stay as it was.
    ///
    /// Returns the old name of the entity with the name `name`.
    static String getLegacyName(const String & name);

    /// If `legacy_name` is the old name of an entity with another name, returns that name.
    /// Only the exact old name is recognized: e.g. `a\.b.c` is not the old name of `a.b.c`, while `a\.b\.c` is.
    static std::optional<String> tryGetNameFromLegacyName(const String & legacy_name);

    static std::unordered_set<UUID> getAllowedIDs(
        const Poco::Util::AbstractConfiguration & config,
        const String & configuration_key,
        AccessEntityType type);

private:
    AccessControl & access_control;
    LoggerPtr log;
};

}
