#pragma once

#include <Access/MemoryAccessStorage.h>
#include <Access/Common/AllowedClientHosts.h>
#include <base/types.h>

#include <map>
#include <mutex>
#include <set>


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
struct User;

/// Implementation of `IAccessStorage` that provisions ephemeral users from validated
/// bearer tokens (the `<token>` user directory).
///
/// Composes an internal `MemoryAccessStorage` that holds the actual user entities, so provisioned
/// users are visible to the rest of the system by UUID (`ContextAccess`, `SHOW USERS`, …).
class TokenAccessStorage : public IAccessStorage
{
public:
    static constexpr char STORAGE_TYPE[] = "token";

    explicit TokenAccessStorage(const String & storage_name_, AccessControl & access_control_, const Poco::Util::AbstractConfiguration & config, const String & prefix);
    ~TokenAccessStorage() override = default;

    const char * getStorageType() const override { return STORAGE_TYPE; }
    String getStorageParamsJSON() const override;
    bool isReadOnly() const override { return true; }
    bool exists(const UUID & id) const override;

private:
    std::optional<UUID> findImpl(AccessEntityType type, const String & name) const override;
    std::vector<UUID> findAllImpl(AccessEntityType type) const override;
    AccessEntityPtr readImpl(const UUID & id, bool throw_if_not_exists) const override;
    std::optional<std::pair<String, AccessEntityType>> readNameWithTypeImpl(const UUID & id, bool throw_if_not_exists) const override;
    std::optional<AuthResult> authenticateImpl(const Credentials & credentials, const Poco::Net::IPAddress & address, const ExternalAuthenticators & external_authenticators, const ClientInfo & client_info, bool throw_if_user_not_exists, bool allow_no_password, bool allow_plaintext_password) const override;

    void setConfiguration(const Poco::Util::AbstractConfiguration & config, const String & prefix);

    /// Maps the token's role names through `roles_mapping` (unmapped names pass through),
    /// adds `common_roles`, resolves them to role UUIDs, and grants the ones that exist as
    /// ClickHouse roles to `user` (plus the settings profile). Runs at create and re-login.
    void provisionRolesAndProfileNoLock(User & user, const std::set<String> & token_role_names) const;

    mutable std::recursive_mutex mutex;
    AccessControl & access_control;

    /// This directory accepts only tokens validated by the processor of this name.
    String processor_name;
    /// Roles granted to every provisioned user.
    std::set<String> common_role_names;
    /// Optional renaming of names from the token's roles claim: from -> to.
    std::map<String, String> roles_mapping;
    /// Settings profile applied to provisioned users (empty = none).
    String default_profile;
    /// IP allowlist for provisioned users; defaults to any host.
    AllowedClientHosts networks{AllowedClientHosts::AnyHostTag{}};
    /// Internal storage of ephemeral users provisioned from tokens.
    mutable MemoryAccessStorage memory_storage;
};
}
