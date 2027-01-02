#pragma once

#include <Access/AccessChangesNotifier.h>
#include <Access/MemoryAccessStorage.h>
#include <Access/LDAPClient.h>
#include <Access/Credentials.h>
#include <Common/MapWithMemoryTracking.h>
#include <base/types.h>
#include <base/scope_guard.h>
#include <chrono>
#include <map>
#include <mutex>
#include <optional>
#include <set>
#include <unordered_set>
#include <vector>


namespace Poco
{
    namespace Util
    {
        class AbstractConfiguration;
    }
}


namespace DB
{
class AccessControl;

/// Implementation of IAccessStorage which allows attaching users from a remote LDAP server.
/// Currently, any user name will be treated as a name of an existing remote user,
/// a user info entity will be created, with LDAP authentication type.
class LDAPAccessStorage : public IAccessStorage
{
public:
    static constexpr char STORAGE_TYPE[] = "ldap";

    explicit LDAPAccessStorage(const String & storage_name_, AccessControl & access_control_, const Poco::Util::AbstractConfiguration & config, const String & prefix);
    ~LDAPAccessStorage() override = default;

    String getLDAPServerName() const;

    // IAccessStorage implementations.
    const char * getStorageType() const override;
    String getStorageParamsJSON() const override;
    bool isReadOnly() const override { return true; }

    [[nodiscard]] size_t getGranteeCountHint() const override { return memory_storage.getGranteeCountHint(); }

    bool exists(const UUID & id) const override;

private: // IAccessStorage implementations.
    std::optional<UUID> findImpl(AccessEntityType type, const String & name) const override;
    std::optional<UUID> findImpl(AccessEntityType type, const String & name, bool force_external_lookup) const override;
    std::vector<UUID> findAllImpl(AccessEntityType type) const override;
    AccessEntityPtr readImpl(const UUID & id, bool throw_if_not_exists) const override;
    std::optional<std::pair<String, AccessEntityType>> readNameWithTypeImpl(const UUID & id, bool throw_if_not_exists) const override;
    std::optional<AuthResult> authenticateImpl(const Credentials & credentials, const Poco::Net::IPAddress & address, const ExternalAuthenticators & external_authenticators, const ClientInfo & client_info, bool throw_if_user_not_exists, bool allow_no_password, bool allow_plaintext_password) const override;

    void setConfiguration(const Poco::Util::AbstractConfiguration & config, const String & prefix);
    void processRoleChanges(const std::vector<AccessChangesNotifier::Change> & changes);

    void assignRolesNoLock(User & user, const LDAPClient::SearchResultsList & external_roles) const;
    void updateAssignedRolesNoLock(const UUID & id, const String & user_name, const LDAPClient::SearchResultsList & external_roles) const;
    std::set<String> mapExternalRolesNoLock(const LDAPClient::SearchResultsList & external_roles) const;
    bool areLDAPCredentialsValidNoLock(const User & user, const Credentials & credentials,
        const ExternalAuthenticators & external_authenticators, LDAPClient::SearchResultsList & role_search_results,
        std::optional<std::chrono::steady_clock::time_point> & check_timestamp) const;

    mutable std::recursive_mutex mutex; // Note: Reentrace possible by internal role lookup via access_control
    AccessControl & access_control;
    String ldap_server_name;
    LDAPClient::RoleSearchParamsList role_search_params;
    std::set<String> common_role_names;                         // role name that should be granted to all users at all times
    mutable std::map<String, LDAPClient::SearchResultsList> users_external_roles; // user name -> LDAPClient::SearchResultsList (most recently retrieved and processed)
    mutable MapWithMemoryTracking<String, std::chrono::steady_clock::time_point> users_external_roles_timestamps; // user name -> when the LDAP check which retrieved users_external_roles finished
    mutable std::map<String, std::set<String>> users_per_roles; // role name -> user names (...it should be granted to; may but don't have to exist for common roles)
    mutable std::map<String, std::set<String>> roles_per_users; // user name -> role names (...that should be granted to it; may but don't have to include common roles)
    mutable std::map<String, UUID> granted_role_ids;            // (currently granted) configured or mapped role name -> id of the role it is resolved to
    std::unordered_set<UUID> pending_role_ids;                  // ids of the changed roles which are not reconciled with the users yet (see processRoleChanges)
    mutable std::map<String, std::set<UUID>> unreconciled_role_ids; // role name -> ids of the roles which failed reconciliations, or logins while the changes were pending, may have granted to a part of the users of this name
    bool pending_role_may_exist = false;                        // whether any of the pending changes is an addition or an update of a role (not a removal)
    scope_guard role_change_subscription;
    mutable MemoryAccessStorage memory_storage;
};
}
