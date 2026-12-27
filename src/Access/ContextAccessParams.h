#pragma once

#include <Interpreters/ClientInfo.h>
#include <Core/UUID.h>
#include <optional>
#include <string_view>
#include <vector>


namespace Poco::Net
{
    class IPAddress;
}

namespace DB
{
struct Settings;
class AccessRightsElements;

/// Parameters which are used to calculate access rights and some related stuff like roles or constraints.
class ContextAccessParams
{
public:
    ContextAccessParams(
        std::optional<UUID> user_id_,
        bool full_access_,
        bool use_default_roles_,
        const std::shared_ptr<const std::vector<UUID>> & current_roles_,
        const std::shared_ptr<const std::vector<UUID>> & external_roles_,
        const std::shared_ptr<const AccessRightsElements> & authentication_grants_,
        const Settings & settings_,
        const String & current_database_,
        const ClientInfo & client_info_,
        const std::optional<UUID> & initial_user_id_,
        const std::shared_ptr<const AccessRightsElements> & replay_named_collection_rights_ = nullptr);

    const std::optional<UUID> user_id;

    /// Full access to everything without any limitations.
    /// This is used for the global context.
    const bool full_access;

    const bool use_default_roles;
    const std::shared_ptr<const std::vector<UUID>> current_roles;
    const std::shared_ptr<const std::vector<UUID>> external_roles;

    /// If not null, the access rights are limited to the intersection with these elements.
    /// This comes from the GRANTS clause of the authentication method the user logged in with.
    const std::shared_ptr<const AccessRightsElements> authentication_grants;

    /// If not null, `full_access` does not include the rights to use and to see named collections, but only these
    /// elements of them. Set for a query that a host replays without its user (`ON CLUSTER`, a `Replicated` database),
    /// see `Context::setReplayNamedCollectionRights`.
    const std::shared_ptr<const AccessRightsElements> replay_named_collection_rights;

    const UInt64 readonly;
    const bool allow_ddl;
    const bool allow_introspection;

    const String current_database;

    const ClientInfo::Interface interface;
    const ClientInfo::HTTPMethod http_method;
    const std::shared_ptr<Poco::Net::IPAddress> address;

    /// The last entry from comma separated list of X-Forwarded-For addresses.
    /// Only the last proxy can be trusted (if any).
    const String forwarded_address;

    const String quota_key;

    /// Initial user is used to combine row policies with.
    const std::optional<UUID> initial_user_id;

    /// Names of the roles the initial query was running with (set by `SET ROLE`), as forwarded by the initiator.
    /// If not null, the row policies of the initial user are taken for these roles instead of the default roles.
    const std::optional<std::vector<String>> initial_user_current_roles;

    /// Outputs `ContextAccessParams` to string for logging.
    [[nodiscard]] String toString() const;

    friend bool operator <(const ContextAccessParams & left, const ContextAccessParams & right);
    friend bool operator ==(const ContextAccessParams & left, const ContextAccessParams & right);
    friend bool operator !=(const ContextAccessParams & left, const ContextAccessParams & right) { return !(left == right); }
    friend bool operator >(const ContextAccessParams & left, const ContextAccessParams & right) { return right < left; }
    friend bool operator <=(const ContextAccessParams & left, const ContextAccessParams & right) { return !(right < left); }
    friend bool operator >=(const ContextAccessParams & left, const ContextAccessParams & right) { return !(left < right); }

    /// The settings that the access rights depend on.
    static constexpr std::string_view setting_names[] = {"readonly", "allow_ddl", "allow_introspection_functions"};

    static bool dependsOnSettingName(std::string_view setting_name);
};

}
