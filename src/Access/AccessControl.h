#pragma once

#include <memory>
#include <mutex>

#include <Access/AccessChangesNotifier.h>
#include <Access/ImplicitExpansionSettings.h>
#include <Access/MultipleAccessStorage.h>
#include <Access/Common/AuthenticationType.h>
#include <Common/SettingsChanges.h>
#include <base/scope_guard.h>
#include <boost/container/flat_set.hpp>


namespace Poco
{
    namespace Net
    {
        class IPAddress;
    }
    namespace Util
    {
        class AbstractConfiguration;
    }
}

namespace zkutil
{
    class ZooKeeper;

    using ZooKeeperPtr = std::shared_ptr<ZooKeeper>;
    using GetZooKeeper = std::function<ZooKeeperPtr()>;
}

namespace DB
{
class ContextAccess;
class ContextAccessParams;
struct User;
using UserPtr = std::shared_ptr<const User>;
class EnabledRoles;
struct EnabledRolesInfo;
class RoleCache;
class EnabledRowPolicies;
class RowPolicyCache;
class EnabledQuota;
class QuotaCache;
struct QuotaUsage;
struct SettingsProfilesInfo;
class EnabledSettings;
class SettingsProfilesCache;
class SettingsProfileElements;
class ClientInfo;
class ExternalAuthenticators;
class OneTimePasswordUsageTracker;
class UsersWithoutPassword;
struct Settings;


/// Manages access control entities.
class AccessControl : public MultipleAccessStorage
{
public:
    AccessControl();
    ~AccessControl() override;

    /// Shutdown the access control and stops all background activity.
    void shutdown() override;

    /// Initializes access storage (user directories).
    void setupFromMainConfig(const Poco::Util::AbstractConfiguration & config_, const String & config_path_,
                             const zkutil::GetZooKeeper & get_zookeeper_function_);

    /// Parses access entities from a configuration loaded from users.xml.
    /// This function add UsersConfigAccessStorage if it wasn't added before.
    void setUsersConfig(const Poco::Util::AbstractConfiguration & users_config_);

    /// Adds UsersConfigAccessStorage.
    void addUsersConfigStorage(const String & storage_name_,
                               const Poco::Util::AbstractConfiguration & users_config_,
                               bool allow_backup_);

    void addUsersConfigStorage(const String & storage_name_,
                               const String & users_config_path_,
                               const String & include_from_path_,
                               const String & preprocessed_dir_,
                               const zkutil::GetZooKeeper & get_zookeeper_function_,
                               bool allow_backup_);

    /// Loads access entities from the directory on the local disk.
    /// Use that directory to keep created users/roles/etc.
    void addDiskStorage(const String & storage_name_, const String & directory_, bool readonly_, bool allow_backup_);

    /// Adds MemoryAccessStorage which keeps access entities in memory.
    void addMemoryStorage(const String & storage_name_, bool allow_backup_);

    /// Adds LDAPAccessStorage which allows querying remote LDAP server for user info.
    void addLDAPStorage(const String & storage_name_, const Poco::Util::AbstractConfiguration & config_, const String & prefix_);

    void addReplicatedStorage(const String & storage_name,
                              const String & zookeeper_path,
                              const zkutil::GetZooKeeper & get_zookeeper_function,
                              bool allow_backup);

    /// Adds storages from <users_directories> config.
    void addStoragesFromUserDirectoriesConfig(const Poco::Util::AbstractConfiguration & config,
                                              const String & key,
                                              const String & config_dir,
                                              const String & dbms_dir,
                                              const String & include_from_path,
                                              const zkutil::GetZooKeeper & get_zookeeper_function);

    /// Adds storages from the main config.
    void addStoragesFromMainConfig(const Poco::Util::AbstractConfiguration & config,
                                   const String & config_path,
                                   const zkutil::GetZooKeeper & get_zookeeper_function);

    /// Checks that the roles, quotas, and settings profiles with dots in their names from the `users.xml` storages
    /// do not have the same names as the entities in other storages
    /// (see `UsersConfigAccessStorage::checkNoDottedNameCollisionsWithOtherStorages`).
    /// A `users.xml` storage is loaded before it is added, so the storages added after it were not checked
    /// at loading time. This method has to be called once all the storages are added
    /// (`addStoragesFromMainConfig` does it).
    void checkNoDottedNameCollisionsOfUsersConfig() const;

    /// Reloads and updates all access entities.
    void reload(ReloadMode reload_mode) override;

    using OnChangedHandler = AccessChangesNotifier::OnChangedHandler;

    /// Subscribes for all changes of entities of a given type (see AccessChangesNotifier::subscribeForChanges).
    scope_guard subscribeForChanges(AccessEntityType type, const OnChangedHandler & handler) const;

    template <typename EntityClassT>
    scope_guard subscribeForChanges(OnChangedHandler handler) const { return subscribeForChanges(EntityClassT::TYPE, handler); }

    /// Subscribes for changes of a specific entry.
    scope_guard subscribeForChanges(const UUID & id, const OnChangedHandler & handler) const;

    AuthResult authenticate(const Credentials & credentials, const Poco::Net::IPAddress & address, const ClientInfo & client_info) const;

    /// The message of the exception `authenticate` throws for every failure; it never tells the reason.
    static String getAuthenticationFailedMessage(const String & user_name);

    /// Makes a backup of access entities.
    void restoreFromBackup(RestorerFromBackup & restorer, const String & data_path_in_backup) override;

    /// Returns the storage `restoreFromBackup` restores access entities into.
    StoragePtr getStorageForRestore();

    void setExternalAuthenticatorsConfig(const Poco::Util::AbstractConfiguration & config);

    /// Sets the default profile's name.
    /// The default profile's settings are always applied before any other profile's.
    void setDefaultProfileName(const String & default_profile_name);

    /// The profile every user gets, named by `default_profile` in the server configuration.
    std::optional<UUID> getDefaultProfileId() const;

    /// Sets prefixes which should be used for custom settings.
    /// This function also enables custom prefixes to be used.
    void setCustomSettingsPrefixes(const Strings & prefixes);
    void setCustomSettingsPrefixes(const String & comma_separated_prefixes);
    bool isSettingNameAllowed(std::string_view name) const;
    void checkSettingNameIsAllowed(std::string_view name) const;

    /// Allows implicit user creation without password (by default it's allowed).
    /// In other words, allow 'CREATE USER' queries without 'IDENTIFIED WITH' clause.
    void setImplicitNoPasswordAllowed(bool allow_implicit_no_password_);
    bool isImplicitNoPasswordAllowed() const;

    /// Allows users without password (by default it's allowed).
    void setNoPasswordAllowed(bool allow_no_password_);
    bool isNoPasswordAllowed() const;

    /// Allows users with plaintext password (by default it's allowed).
    void setPlaintextPasswordAllowed(bool allow_plaintext_password_);
    bool isPlaintextPasswordAllowed() const;

    /// Default password type when the user does not specify it.
    void setDefaultPasswordTypeFromConfig(const String & type_);
    AuthenticationType getDefaultPasswordType() const;

    /// Check complexity requirements for passwords
    void setPasswordComplexityRulesFromConfig(const Poco::Util::AbstractConfiguration & config_);
    void setPasswordComplexityRules(const std::vector<std::pair<String, String>> & rules_);
    void checkPasswordComplexityRules(const String & password_) const;
    std::vector<std::pair<String, String>> getPasswordComplexityRules() const;

    /// Workfactor for bcrypt encoded passwords
    void setBcryptWorkfactor(int workfactor_);
    int getBcryptWorkfactor() const;

    /// The maximum work factor of bcrypt hashes in `CREATE USER` and `ALTER USER`, given as `bcrypt_hash` or computed from
    /// `bcrypt_password` with `bcrypt_workfactor`. Checking a password costs `2^workfactor` iterations, so it bounds the cost
    /// of an authentication attempt. Users that are already stored are not checked, so they still load.
    void setMaxBcryptWorkfactor(int max_workfactor_);
    int getMaxBcryptWorkfactor() const;
    void checkBcryptWorkfactor(int workfactor_) const;

    /// Compatibility setting
    void setEnableUserNameAccessType(bool enable_user_name_access_type_);
    bool isEnabledUserNameAccessType() const;
    void setEnableReadWriteGrants(bool enable_read_write_grants_);
    bool isEnabledReadWriteGrants() const;

    /// Sets whether reading from a table should throw an exception if the table has row policies,
    /// but none of them are for the current user.
    void setThrowOnUnmatchedRowPolicies(bool enable) { throw_on_unmatched_row_policies = enable; }
    bool shouldThrowOnUnmatchedRowPolicies() const { return throw_on_unmatched_row_policies; }

    /// Enables logic that users without permissive row policies can still read rows using a SELECT query.
    /// For example, if there are two users A, B and a row policy is defined only for A, then
    /// if this setting is true the user B will see all rows, and if this setting is false the user B will see no rows.
    void setEnabledUsersWithoutRowPoliciesCanReadRows(bool enable) { users_without_row_policies_can_read_rows = enable; }
    bool isEnabledUsersWithoutRowPoliciesCanReadRows() const { return users_without_row_policies_can_read_rows; }

    /// Require CLUSTER grant for ON CLUSTER queries.
    void setOnClusterQueriesRequireClusterGrant(bool enable) { on_cluster_queries_require_cluster_grant = enable; }
    bool doesOnClusterQueriesRequireClusterGrant() const { return on_cluster_queries_require_cluster_grant; }

    void setSelectFromSystemDatabaseRequiresGrant(bool enable) { select_from_system_db_requires_grant = enable; }
    bool doesSelectFromSystemDatabaseRequireGrant() const { return select_from_system_db_requires_grant; }

    /// Whether `system.user_query_log` is enabled (attached as `StorageSystemUserQueryLog`). Only then is it safe
    /// to grant SELECT on it implicitly to everyone: the storage filters the rows to the current user. When the
    /// feature is disabled the name can back a regular table, which must not become world-readable.
    void setUserQueryLogEnabled(bool enable) { user_query_log_enabled = enable; }
    bool isUserQueryLogEnabled() const { return user_query_log_enabled; }

    void setSelectFromInformationSchemaRequiresGrant(bool enable) { select_from_information_schema_requires_grant = enable; }
    bool doesSelectFromInformationSchemaRequireGrant() const { return select_from_information_schema_requires_grant; }

    void setSettingsConstraintsReplacePrevious(bool enable) { settings_constraints_replace_previous = enable; }
    bool doesSettingsConstraintsReplacePrevious() const { return settings_constraints_replace_previous; }

    void setTableEnginesRequireGrant(bool enable) { table_engines_require_grant = enable; }
    bool doesTableEnginesRequireGrant() const { return table_engines_require_grant; }

    /// Read each setting once per expansion. The four atomic reads are independent.
    [[nodiscard]] ImplicitExpansionSettings getImplicitExpansionSettings() const
    {
        return {
            .select_from_system_db_requires_grant = doesSelectFromSystemDatabaseRequireGrant(),
            .select_from_information_schema_requires_grant = doesSelectFromInformationSchemaRequireGrant(),
            .user_query_log_enabled = isUserQueryLogEnabled(),
            .table_engines_require_grant = doesTableEnginesRequireGrant(),
        };
    }

    /// Whether `CREATE TABLE ... AS` requires the `INHERIT TABLE SECRETS` privilege on a source table with secrets
    /// in its definition. Otherwise it requires `SELECT` on the source table and no row policies on it.
    void setInheritTableSecretsRequiresGrant(bool enable) { inherit_table_secrets_requires_grant = enable; }
    bool doesInheritTableSecretsRequireGrant() const { return inherit_table_secrets_requires_grant; }

    /// Enable/disable the IMPERSONATE feature (EXECUTE AS target_user).
    void setImpersonateUserAllowed(bool allow) { allow_impersonate_user = allow; }
    bool isImpersonateUserAllowed() const { return allow_impersonate_user; }

    void setThrowOnInvalidReplicatedAccessEntities(bool enable) { throw_on_invalid_replicated_access_entities = enable; }
    bool shouldThrowOnInvalidReplicatedAccessEntities() const { return throw_on_invalid_replicated_access_entities; }

    /// Sets whether a name that may denote either a user or a role throws when both exist, instead of meaning the user.
    void setThrowOnAmbiguousUserOrRoleNames(bool enable) { throw_on_ambiguous_user_or_role_names = enable; }
    bool shouldThrowOnAmbiguousUserOrRoleNames() const { return throw_on_ambiguous_user_or_role_names; }

    /// Sets whether `SET ROLE` is refused when the session or the query is readonly.
    void setReadonlyRestrictsSetRole(bool enable) { readonly_restricts_set_role = enable; }
    bool doesReadonlyRestrictSetRole() const { return readonly_restricts_set_role; }

    /// Forbid SQL-created quotas/row policies/masking policies/settings profiles from targeting users.xml users.
    void setForbidSQLAccessEntitiesTargetingUsersConfig(bool enable) { forbid_sql_access_entities_targeting_users_config = enable; }
    bool doesForbidSQLAccessEntitiesTargetingUsersConfig() const { return forbid_sql_access_entities_targeting_users_config; }

    /// A remote source (a table function, a table engine, or anything else that makes the server connect to a network address)
    /// can be pointed back at this server through the loopback interface, where the connection comes from a trusted address.
    /// If a connection to this server can be made without credentials, a user with access to a remote source
    /// can then act with the rights of another user, or read the data that the unprotected interface gives out.
    /// So while that is the case, remote sources are available only to the user `default`
    /// (see `ContextAccess::checkRemoteSourcesAllowed`). This setting enables the restriction.
    void setRemoteSourcesRequireAuthenticatedLocalAccess(bool enable) { remote_sources_require_authenticated_local_access = enable; }
    bool doRemoteSourcesRequireAuthenticatedLocalAccess() const { return remote_sources_require_authenticated_local_access; }

    /// Set by the server: whether its interserver interface and its Keeper interface accept connections without credentials.
    void setInterserverInterfaceAcceptsNoCredentials(bool value) { interserver_interface_accepts_no_credentials = value; }
    void setKeeperInterfaceAcceptsNoCredentials(bool value) { keeper_interface_accepts_no_credentials = value; }

    /// Why remote sources are restricted at the moment, as a text for an exception message:
    /// some user can log in without a password, or the interserver or the Keeper interface accepts connections
    /// without credentials. Empty if they are not restricted.
    String getReasonsRemoteSourcesAreRestricted() const;

    /// Sets whether a dictionary with the `ClickHouse` source of this server and without credentials runs
    /// with the privileges set by its SQL SECURITY clause instead of authenticating as the `default` user.
    void setDictionariesWithoutCredentialsUseSQLSecurity(bool enable) { dictionaries_without_credentials_use_sql_security = enable; }
    bool doDictionariesWithoutCredentialsUseSQLSecurity() const { return dictionaries_without_credentials_use_sql_security; }

    bool isEntityFromUsersConfig(const UUID & id) const;

    /// True when a SQL-created access entity is about to be applied to a users.xml user and the setting is on.
    bool shouldSkipSQLAccessEntityForUser(const UUID & policy_id, const UUID & user_id) const;

    std::shared_ptr<const ContextAccess> getContextAccess(const ContextAccessParams & params) const;

    std::shared_ptr<const EnabledRoles> getEnabledRoles(
        const std::vector<UUID> & current_roles,
        const std::vector<UUID> & current_roles_with_admin_option) const;

    std::shared_ptr<const EnabledRolesInfo> getEnabledRolesInfo(
        const std::vector<UUID> & current_roles,
        const std::vector<UUID> & current_roles_with_admin_option) const;

    std::shared_ptr<const EnabledRowPolicies> getEnabledRowPolicies(
        const UUID & user_id,
        const boost::container::flat_set<UUID> & enabled_roles) const;

    std::shared_ptr<const EnabledRowPolicies> tryGetDefaultRowPolicies(const UUID & user_id) const;

    std::shared_ptr<const EnabledQuota> getEnabledQuota(
        const UUID & user_id,
        const String & user_name,
        const boost::container::flat_set<UUID> & enabled_roles,
        const std::shared_ptr<Poco::Net::IPAddress> & address,
        const String & forwarded_address,
        const String & custom_quota_key) const;

    std::shared_ptr<const EnabledQuota> getAuthenticationQuota(
        const String & user_name,
        const Poco::Net::IPAddress & address,
        const std::string & forwarded_address) const;

    std::vector<QuotaUsage> getAllQuotasUsage() const;

    std::shared_ptr<const EnabledSettings> getEnabledSettings(
        const UUID & user_id,
        const SettingsProfileElements & settings_from_user,
        const boost::container::flat_set<UUID> & enabled_roles,
        const SettingsProfileElements & settings_from_enabled_roles) const;

    std::shared_ptr<const SettingsProfilesInfo> getEnabledSettingsInfo(
        const UUID & user_id,
        const SettingsProfileElements & settings_from_user,
        const boost::container::flat_set<UUID> & enabled_roles,
        const SettingsProfileElements & settings_from_enabled_roles) const;

    std::shared_ptr<const SettingsProfilesInfo> getSettingsProfileInfo(const UUID & profile_id);

    /// Inserts into a specific nested access storage while applying the same validation as a regular insert.
    std::vector<UUID> insertInto(
        const String & storage_name,
        const std::vector<AccessEntityPtr> & entities,
        bool replace_if_exists = false,
        bool throw_if_exists = true);

    void moveAccessEntities(const std::vector<UUID> & ids, const String & source_storage_name, const String & destination_storage_name);

    const ExternalAuthenticators & getExternalAuthenticators() const;

    /// Gets manager of notifications.
    AccessChangesNotifier & getChangesNotifier();

    /// Allow all setting names - this can be used in clients to pass-through unknown settings to the server.
    void allowAllSettings();

    void setAllowTierSettings(UInt32 value);
    UInt32 getAllowTierSettings() const;
    bool getAllowExperimentalTierSettings() const;
    bool getAllowPrivatePreviewTierSettings() const;
    bool getAllowBetaTierSettings() const;

private:
    class ContextAccessCache;
    class CustomSettingsPrefixes;
    class PasswordComplexityRules;
    class RestoreAccessStorage;

    bool insertImpl(const UUID & id, const AccessEntityPtr & entity, bool replace_if_exists, bool throw_if_exists, UUID * conflicting_id) override;
    /// Inserts into `storage`, or into the storage a regular insert picks when it is null.
    bool insertImpl(
        const StoragePtr & storage,
        const UUID & id,
        const AccessEntityPtr & entity,
        bool replace_if_exists,
        bool throw_if_exists,
        UUID * conflicting_id);
    bool insertUnlocked(
        const StoragePtr & storage,
        const UUID & id,
        const AccessEntityPtr & entity,
        bool replace_if_exists,
        bool throw_if_exists,
        UUID * conflicting_id) TSA_REQUIRES(access_entities_mutex);
    bool isShadowedInsertionUnlocked(const IAccessStorage & destination, const IAccessEntity & entity) const
        TSA_REQUIRES(access_entities_mutex);
    bool checkNameCollisionInOtherStorage(
        IAccessStorage & storage, const AccessEntityPtr & entity, bool throw_if_exists, UUID * conflicting_id) const;
    void checkFeatureTierForMoveUnlocked(
        const std::vector<UUID> & ids,
        const String & source_storage_name,
        const String & destination_storage_name) TSA_REQUIRES(access_entities_mutex);
    bool removeImpl(const UUID & id, bool throw_if_not_exists) override;
    bool updateImpl(const UUID & id, const UpdateFunc & update_func, bool throw_if_not_exists) override;
    void removeReferencesToRemovedIDs(const std::unordered_set<UUID> & removed_ids) override;

    mutable std::mutex access_entities_mutex;

    std::unique_ptr<ContextAccessCache> context_access_cache;
    std::unique_ptr<RoleCache> role_cache;
    std::unique_ptr<RowPolicyCache> row_policy_cache;
    std::unique_ptr<QuotaCache> quota_cache;
    std::unique_ptr<SettingsProfilesCache> settings_profiles_cache;
    std::unique_ptr<ExternalAuthenticators> external_authenticators;
    std::unique_ptr<OneTimePasswordUsageTracker> one_time_password_usage_tracker;
    std::unique_ptr<CustomSettingsPrefixes> custom_settings_prefixes;
    std::unique_ptr<AccessChangesNotifier> changes_notifier;
    std::unique_ptr<PasswordComplexityRules> password_rules;
    std::unique_ptr<UsersWithoutPassword> users_without_password;
    std::atomic_bool allow_plaintext_password = true;
    std::atomic_bool allow_no_password = true;
    std::atomic_bool allow_implicit_no_password = true;
    std::atomic_bool throw_on_unmatched_row_policies = false;
    std::atomic_bool users_without_row_policies_can_read_rows = false;
    std::atomic_bool on_cluster_queries_require_cluster_grant = false;
    std::atomic_bool select_from_system_db_requires_grant = false;
    std::atomic_bool user_query_log_enabled = false;
    std::atomic_bool select_from_information_schema_requires_grant = false;
    std::atomic_bool settings_constraints_replace_previous = false;
    std::atomic_bool table_engines_require_grant = false;
    std::atomic_bool inherit_table_secrets_requires_grant = false;
    std::atomic_bool throw_on_invalid_replicated_access_entities = false;
    std::atomic_bool throw_on_ambiguous_user_or_role_names = false;
    std::atomic_bool forbid_sql_access_entities_targeting_users_config = false;
    std::atomic_bool dictionaries_without_credentials_use_sql_security = false;
    std::atomic_int bcrypt_workfactor = 12;
    std::atomic_int max_bcrypt_workfactor = 16;
    std::atomic<AuthenticationType> default_password_type = AuthenticationType::SHA256_PASSWORD;
    std::atomic_bool allow_experimental_tier_settings = true;
    std::atomic_bool allow_private_preview_tier_settings = true;
    std::atomic_bool allow_beta_tier_settings = true;
    std::atomic_bool enable_user_name_access_type = true;
    std::atomic_bool enable_read_write_grants = false;
    std::atomic_bool allow_impersonate_user = false;
    std::atomic_bool readonly_restricts_set_role = false;
    std::atomic_bool remote_sources_require_authenticated_local_access = false;
    std::atomic_bool interserver_interface_accepts_no_credentials = false;
    std::atomic_bool keeper_interface_accepts_no_credentials = false;
};

}
