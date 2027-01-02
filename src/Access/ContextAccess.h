#pragma once

#include "config.h"

#include <memory>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <Access/AccessRights.h>
#include <Access/ContextAccessParams.h>
#include <Access/EnabledRowPolicies.h>
#include <Access/QuotaUsage.h>
#include <Core/UUID.h>
#include <base/scope_guard.h>
#include <Common/SettingsChanges.h>
#include <Parsers/IAST_fwd.h>


namespace Poco { class Logger; }

namespace DB
{
struct User;
using UserPtr = std::shared_ptr<const User>;
struct EnabledRolesInfo;
class EnabledRoles;
class EnabledRowPolicies;
class EnabledQuota;
class EnabledSettings;
struct QuotaUsage;
struct Settings;
struct SettingsProfilesInfo;
class SettingsChanges;
class AccessControl;
struct ImplicitExpansionSettings;
struct IAccessEntity;
class Context;
struct QueryPrivilegesInfo;
using ContextPtr = std::shared_ptr<const Context>;

class ContextAccess : public std::enable_shared_from_this<ContextAccess>
{
public:
    static std::shared_ptr<const ContextAccess> fromContext(const ContextPtr & context);

    using Params = ContextAccessParams;
    const Params & getParams() const { return params; }

    /// Returns the current user. Throws if user is nullptr.
    UserPtr getUser() const;
    /// Same as above, but can return nullptr.
    UserPtr tryGetUser() const;
    String getUserName() const;
    std::optional<UUID> getUserID() const { return getParams().user_id; }

    /// Returns information about current and enabled roles.
    std::shared_ptr<const EnabledRolesInfo> getRolesInfo() const;

    /// Returns the row policy filter for a specified table.
    /// The function returns nullptr if there is no filter to apply.
    RowPolicyFilterPtr getRowPolicyFilter(const String & database, const String & table_name, RowPolicyFilterType filter_type) const;

    /// Whether a row policy filter of the specified type restricts the rows of some table.
    bool hasRestrictingRowPolicyFilter(RowPolicyFilterType filter_type) const;

#if CLICKHOUSE_CLOUD
    std::shared_ptr<const EnabledMaskingPolicies> getEnabledMaskingPolicies() const;
#endif
    /// Returns the quota to track resource consumption.
    std::shared_ptr<const EnabledQuota> getQuota() const;
    std::vector<QuotaUsage> getQuotaUsages() const;

    /// Returns the default settings, i.e. the settings which should be applied on user's login.
    SettingsChanges getDefaultSettings() const;
    std::shared_ptr<const SettingsProfilesInfo> getDefaultProfileInfo() const;

    /// Returns the current access rights.
    std::shared_ptr<const AccessRights> getAccessRights() const;
    std::shared_ptr<const AccessRights> getAccessRightsWithImplicit() const;
    /// The rights that may be granted. Full access may grant everything, also a replay that has only some of the rights on
    /// named collections (`ContextAccessParams::replay_named_collection_rights`), as its checks of the grant option do.
    AccessRights getGrantableRights() const;

    /// Checks if a specified access is granted, and throws an exception if not.
    /// Empty database means the current database.
    void checkAccess(const ContextPtr & context, const AccessFlags & flags) const;
    void checkAccess(const ContextPtr & context, const AccessFlags & flags, std::string_view database) const;
    void checkAccess(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table) const;
    void checkAccess(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const;
    void checkAccess(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const;
    void checkAccess(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const;
    void checkAccess(const ContextPtr & context, const AccessRightsElement & element) const;
    void checkAccess(const ContextPtr & context, const AccessRightsElements & elements) const;

    /// Same as above, but records the checked privileges in `privileges_info` instead of the query context,
    /// for the checks which are done when the context is not available, e.g. when a function is built.
    void checkAccess(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags) const;
    void checkAccess(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags, std::string_view database) const;
    void checkAccess(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags, std::string_view database, std::string_view table) const;
    void checkAccess(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const;
    void checkAccess(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const;
    void checkAccess(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const;
    void checkAccess(QueryPrivilegesInfo & privileges_info, const AccessRightsElement & element) const;
    void checkAccess(QueryPrivilegesInfo & privileges_info, const AccessRightsElements & elements) const;

    void checkGrantOption(const ContextPtr & context, const AccessFlags & flags) const;
    void checkGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database) const;
    void checkGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table) const;
    void checkGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const;
    void checkGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const;
    void checkGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const;
    void checkGrantOption(const ContextPtr & context, const AccessRightsElement & element) const;
    void checkGrantOption(const ContextPtr & context, const AccessRightsElements & elements) const;

    /// Checks if a specified access is granted, and returns false if not.
    /// Empty database means the current database.
    bool isGranted(const ContextPtr & context, const AccessFlags & flags) const;
    bool isGranted(const ContextPtr & context, const AccessFlags & flags, std::string_view database) const;
    bool isGranted(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table) const;
    bool isGranted(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const;
    bool isGranted(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const;
    bool isGranted(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const;
    bool isGranted(const ContextPtr & context, const AccessRightsElement & element) const;
    bool isGranted(const ContextPtr & context, const AccessRightsElements & elements) const;

    bool hasGrantOption(const ContextPtr & context, const AccessFlags & flags) const;
    bool hasGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database) const;
    bool hasGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table) const;
    bool hasGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const;
    bool hasGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const;
    bool hasGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const;
    bool hasGrantOption(const ContextPtr & context, const AccessRightsElement & element) const;
    bool hasGrantOption(const ContextPtr & context, const AccessRightsElements & elements) const;

    /// Checks if a specified role is granted with admin option, and throws an exception if not.
    void checkAdminOption(const ContextPtr & context, const UUID & role_id) const;
    void checkAdminOption(const ContextPtr & context, const UUID & role_id, const String & role_name) const;
    void checkAdminOption(const ContextPtr & context, const UUID & role_id, const std::unordered_map<UUID, String> & names_of_roles) const;
    void checkAdminOption(const ContextPtr & context, const std::vector<UUID> & role_ids) const;
    void checkAdminOption(const ContextPtr & context, const std::vector<UUID> & role_ids, const Strings & names_of_roles) const;
    void checkAdminOption(const ContextPtr & context, const std::vector<UUID> & role_ids, const std::unordered_map<UUID, String> & names_of_roles) const;

    /// Checks if a specified role is granted with admin option, and returns false if not.
    bool hasAdminOption(const ContextPtr & context, const UUID & role_id) const;
    bool hasAdminOption(const ContextPtr & context, const UUID & role_id, const String & role_name) const;
    bool hasAdminOption(const ContextPtr & context, const UUID & role_id, const std::unordered_map<UUID, String> & names_of_roles) const;
    bool hasAdminOption(const ContextPtr & context, const std::vector<UUID> & role_ids) const;
    bool hasAdminOption(const ContextPtr & context, const std::vector<UUID> & role_ids, const Strings & names_of_roles) const;
    bool hasAdminOption(const ContextPtr & context, const std::vector<UUID> & role_ids, const std::unordered_map<UUID, String> & names_of_roles) const;

    /// Checks if a grantee is allowed for the current user, throws an exception if not.
    void checkGranteeIsAllowed(const UUID & grantee_id, const IAccessEntity & grantee) const;
    /// Checks if grantees are allowed for the current user, throws an exception if not.
    void checkGranteesAreAllowed(const std::vector<UUID> & grantee_ids) const;

    /// A session whose access rights are limited by the GRANTS clause of an authentication method cannot
    /// administer roles. Besides the role DDL guarded in checkAccessImplHelper, this includes changing which
    /// roles are activated by default for a user (SET DEFAULT ROLE / ALTER USER ... DEFAULT ROLE), which is
    /// authorized with plain ALTER_USER and is therefore not caught by that flag-based guard. Throws if the
    /// current session is limited by such a clause.
    void checkCanAdministerDefaultRoles() const;

    /// Throws READONLY if the current session is in readonly mode and so cannot change grants.
    void checkCanChangeGrants() const;

    /// Checks access of grants with parameter where a filter can be applied.
    /// For example, for `GRANT READ ON S3('s3://foo.*') TO user` calling `checkAccess(READ, "S3")` will throw an error
    /// because we are checking for `READ` permissions for all possible URLs.
    ///
    /// But calling `checkAccessWithFilter(READ, "S3", "s3://foo/bar.csv")` will succeed, because we have just enough rights.
    void checkAccessWithFilter(const ContextPtr & context, const AccessFlags & flags, std::string_view parameter, std::string_view filter) const;

    /// The non-throwing counterpart of `checkAccessWithFilter`, for callers that have to observe the
    /// decision instead of failing the query (e.g. to decide whether an operation may look at the data
    /// at all, without disclosing through the error message what it would have seen).
    bool isGrantedWithFilter(const ContextPtr & context, const AccessFlags & flags, std::string_view parameter, std::string_view filter) const;

    /// Throws if the current user may not use remote sources: the features which make the server connect to a network address.
    /// That is the case for every user except `default` while a connection to this server can be made without credentials,
    /// see `AccessControl::setRemoteSourcesRequireAuthenticatedLocalAccess`.
    /// The checks of the access to a remote source (`READ` and `WRITE` on it, `TABLE ENGINE` on its engines) already include this.
    /// It is for the features that are not controlled by a source grant, such as the source of a dictionary.
    void checkRemoteSourcesAllowed() const;

    /// The same, but only if one of the elements is an access to a remote source: `READ` or `WRITE` on a remote source,
    /// or `TABLE ENGINE` on an engine that uses one. The grants themselves are not checked.
    /// It is for a definition that was checked when it was created and is used again, such as the one of a short `ATTACH`.
    void checkRemoteSourcesAllowed(const AccessRightsElements & elements) const;

    /// Whether the source makes the server connect to a network address taken from the query or from the configuration of a cluster.
    /// The other sources are local: files, SQLite databases, and the disks from the server configuration.
    /// A new source counts as a remote one unless it is listed here.
    static bool isRemoteSource(AccessTypeObjects::Source source);

    /// Whether SELECT on the columns of a table of the `system` database is granted other than by `always_accessible_tables`.
    /// For a table that everyone can read but that shows some rows only to the users granted it.
    bool isSelectGrantedWithoutPublicSystemTables(std::string_view table, const Strings & columns) const;

    static AccessRights addImplicitAccessRights(
        const AccessRights & access, const ImplicitExpansionSettings & settings, bool limited_by_authentication_grants = false);

    ContextAccess(const AccessControl & access_control_, const Params & params_);
    ~ContextAccess();

private:
    friend class AccessControl;

    void initialize();
    void setUser(const UserPtr & user_) const TSA_REQUIRES(mutex);
    void setRolesInfo(const std::shared_ptr<const EnabledRolesInfo> & roles_info_) const TSA_REQUIRES(mutex);
    void findRowPoliciesOfInitialUser() const TSA_REQUIRES(mutex);
    void findRowPoliciesOfInitialUserImpl(
        std::shared_ptr<const EnabledRowPolicies> & row_policies, std::vector<String> & unknown_current_roles) const TSA_REQUIRES(mutex);
    void calculateAccessRights() const TSA_REQUIRES(mutex);
    /// Throws if the row policies of the initial user of a distributed query are not known on this node.
    void checkRowPoliciesAreKnown() const TSA_REQUIRES(mutex);

    template <bool throw_if_denied, bool grant_option, bool wildcard>
    bool checkAccessImpl(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags) const;

    template <bool throw_if_denied, bool grant_option, bool wildcard, typename... Args>
    bool checkAccessImpl(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags, std::string_view database, const Args &... args) const;

    template <bool throw_if_denied, bool grant_option, bool wildcard>
    bool checkAccessImpl(QueryPrivilegesInfo & privileges_info, const AccessRightsElement & element) const;

    template <bool throw_if_denied, bool grant_option, bool wildcard>
    bool checkAccessImpl(QueryPrivilegesInfo & privileges_info, const AccessRightsElements & elements) const;

    template <bool throw_if_denied, bool grant_option, bool wildcard, typename... Args>
    bool checkAccessImplHelper(QueryPrivilegesInfo & privileges_info, AccessFlags flags, const Args &... args) const;

    template <bool throw_if_denied, bool grant_option, bool wildcard>
    bool checkAccessImplHelper(QueryPrivilegesInfo & privileges_info, const AccessRightsElement & element) const;

    template <bool throw_if_denied>
    bool checkAdminOptionImpl(const ContextPtr & context, const UUID & role_id) const;

    template <bool throw_if_denied>
    bool checkAdminOptionImpl(const ContextPtr & context, const UUID & role_id, const String & role_name) const;

    template <bool throw_if_denied>
    bool checkAdminOptionImpl(const ContextPtr & context, const UUID & role_id, const std::unordered_map<UUID, String> & names_of_roles) const;

    template <bool throw_if_denied>
    bool checkAdminOptionImpl(const ContextPtr & context, const std::vector<UUID> & role_ids) const;

    template <bool throw_if_denied>
    bool checkAdminOptionImpl(const ContextPtr & context, const std::vector<UUID> & role_ids, const Strings & names_of_roles) const;

    template <bool throw_if_denied>
    bool checkAdminOptionImpl(const ContextPtr & context, const std::vector<UUID> & role_ids, const std::unordered_map<UUID, String> & names_of_roles) const;

    template <bool throw_if_denied, typename Container, typename GetNameFunction>
    bool checkAdminOptionImplHelper(const ContextPtr & context, const Container & role_ids, const GetNameFunction & get_name_function) const;

    /// Why the current user may not use remote sources at the moment, as a text for an exception message.
    /// Empty if the user may. See `checkRemoteSourcesAllowed`.
    String getReasonsRemoteSourcesAreRestricted() const;

    /// Whether `to_check_by_filter` matches a filter of a grant of `flags` on `parameter`, e.g. of `READ ON S3('s3://foo/.*')`.
    bool isGrantedByFilter(const AccessFlags & flags, std::string_view parameter, std::string_view to_check_by_filter) const;

    const AccessControl * access_control = nullptr;
    const Params params;

    mutable std::atomic<bool> initialized = false; // can be removed after Bug 5504 is resolved
    mutable std::atomic<bool> user_was_dropped = false;

    mutable std::mutex mutex;
    /// TODO: Fix race
    mutable LoggerPtr trace_log;
    mutable UserPtr user TSA_GUARDED_BY(mutex);
    mutable String user_name TSA_GUARDED_BY(mutex);
    mutable scope_guard subscription_for_user_change TSA_GUARDED_BY(mutex);
    mutable scope_guard subscription_for_initial_user_change TSA_GUARDED_BY(mutex);
    mutable std::shared_ptr<const EnabledRoles> enabled_roles TSA_GUARDED_BY(mutex);
    mutable scope_guard subscription_for_roles_changes TSA_GUARDED_BY(mutex);
    mutable std::shared_ptr<const EnabledRolesInfo> roles_info TSA_GUARDED_BY(mutex);
    mutable std::shared_ptr<const AccessRights> access TSA_GUARDED_BY(mutex);
    mutable std::shared_ptr<const AccessRights> access_with_implicit TSA_GUARDED_BY(mutex);
    mutable std::shared_ptr<const EnabledRowPolicies> enabled_row_policies TSA_GUARDED_BY(mutex);
    mutable std::shared_ptr<const EnabledRowPolicies> row_policies_of_initial_user TSA_GUARDED_BY(mutex);
    /// The subscription for changes of roles, which change the forwarded current roles of the initial user.
    mutable scope_guard subscription_for_roles_of_initial_user_changes TSA_GUARDED_BY(mutex);
    /// Forwarded current roles of the initial user which do not exist on this node. If not empty, reading tables is denied.
    mutable std::vector<String> unknown_current_roles_of_initial_user TSA_GUARDED_BY(mutex);
    /// Whether the last attempt to find the row policies of the initial user threw. If true, reading tables is denied.
    mutable bool failed_to_find_row_policies_of_initial_user TSA_GUARDED_BY(mutex) = false;
#if CLICKHOUSE_CLOUD
    mutable std::shared_ptr<const EnabledMaskingPolicies> enabled_masking_policies TSA_GUARDED_BY(mutex);
#endif
    mutable std::shared_ptr<const EnabledQuota> enabled_quota TSA_GUARDED_BY(mutex);
    mutable std::shared_ptr<const EnabledSettings> enabled_settings TSA_GUARDED_BY(mutex);
};

/// This wrapper was added to be able to pass the current context to the access
/// without the need to change the signature and all calls to the ContextAccess itself.
/// Right now a context is used to store privileges that are checked for a query,
/// and might be useful for something else in the future as well.
class ContextAccessWrapper : public std::enable_shared_from_this<ContextAccessWrapper>
{
public:
    using ContextAccessPtr = std::shared_ptr<const ContextAccess>;

    ContextAccessWrapper(const ContextAccessPtr & access_, const ContextPtr & context_): access(access_), context(context_) {}
    ~ContextAccessWrapper() = default;

    static std::shared_ptr<const ContextAccessWrapper> fromContext(const ContextPtr & context);

    const ContextAccess::Params & getParams() const { return access->getParams(); }

    const ContextAccessPtr & getAccess() const { return access; }

    /// Returns the current user. Throws if user is nullptr.
    ALWAYS_INLINE UserPtr getUser() const { return access->getUser(); }
    /// Same as above, but can return nullptr.
    ALWAYS_INLINE UserPtr tryGetUser() const { return access->tryGetUser(); }
    ALWAYS_INLINE String getUserName() const { return access->getUserName(); }
    ALWAYS_INLINE std::optional<UUID> getUserID() const { return access->getUserID(); }

    /// Returns information about current and enabled roles.
    ALWAYS_INLINE std::shared_ptr<const EnabledRolesInfo> getRolesInfo() const { return access->getRolesInfo(); }

    /// Returns the row policy filter for a specified table.
    /// The function returns nullptr if there is no filter to apply.
    ALWAYS_INLINE RowPolicyFilterPtr getRowPolicyFilter(const String & database, const String & table_name, RowPolicyFilterType filter_type) const { return access->getRowPolicyFilter(database, table_name, filter_type); }
    ALWAYS_INLINE bool hasRestrictingRowPolicyFilter(RowPolicyFilterType filter_type) const { return access->hasRestrictingRowPolicyFilter(filter_type); }

#if CLICKHOUSE_CLOUD
    ALWAYS_INLINE std::shared_ptr<const EnabledMaskingPolicies> getEnabledMaskingPolicies() const { return access->getEnabledMaskingPolicies(); }
#endif
    /// Returns the quota to track resource consumption.
    ALWAYS_INLINE std::shared_ptr<const EnabledQuota> getQuota() const { return access->getQuota(); }
    ALWAYS_INLINE std::vector<QuotaUsage> getQuotaUsages() const { return access->getQuotaUsages(); }

    /// Returns the default settings, i.e. the settings which should be applied on user's login.
    ALWAYS_INLINE SettingsChanges getDefaultSettings() const { return access->getDefaultSettings(); }
    ALWAYS_INLINE std::shared_ptr<const SettingsProfilesInfo> getDefaultProfileInfo() const { return access->getDefaultProfileInfo(); }

    /// Returns the current access rights.
    ALWAYS_INLINE std::shared_ptr<const AccessRights> getAccessRights() const { return access->getAccessRights(); }
    ALWAYS_INLINE std::shared_ptr<const AccessRights> getAccessRightsWithImplicit() const { return access->getAccessRightsWithImplicit(); }
    ALWAYS_INLINE AccessRights getGrantableRights() const { return access->getGrantableRights(); }

    /// Checks if a specified access is granted, and throws an exception if not.
    /// Empty database means the current database.
    ALWAYS_INLINE void checkAccess(const AccessFlags & flags) const { access->checkAccess(context, flags); }
    ALWAYS_INLINE void checkAccess(const AccessFlags & flags, std::string_view database) const { access->checkAccess(context, flags, database); }
    ALWAYS_INLINE void checkAccess(const AccessFlags & flags, std::string_view database, std::string_view table) const { access->checkAccess(context, flags, database, table); }
    ALWAYS_INLINE void checkAccess(const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const { access->checkAccess(context, flags, database, table, column); }
    ALWAYS_INLINE void checkAccess(const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const { access->checkAccess(context, flags, database, table, columns); }
    ALWAYS_INLINE void checkAccess(const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const { access->checkAccess(context, flags, database, table, columns); }
    ALWAYS_INLINE void checkAccess(const AccessRightsElement & element) const { access->checkAccess(context, element); }
    ALWAYS_INLINE void checkAccess(const AccessRightsElements & elements) const { access->checkAccess(context, elements); }

    /// Throws the `SELECT` denial unless there is a grant on the table or on one of its columns (any of them implies `SHOW TABLES`).
    /// Needs no table structure, so it can run before the table is resolved. Adds nothing to `used_privileges`.
    void checkAnyAccessToTable(std::string_view database, std::string_view table) const;

    ALWAYS_INLINE void checkGrantOption(const AccessFlags & flags) const { access->checkGrantOption(context, flags); }
    ALWAYS_INLINE void checkGrantOption(const AccessFlags & flags, std::string_view database) const { access->checkGrantOption(context, flags, database); }
    ALWAYS_INLINE void checkGrantOption(const AccessFlags & flags, std::string_view database, std::string_view table) const { access->checkGrantOption(context, flags, database, table); }
    ALWAYS_INLINE void checkGrantOption(const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const { access->checkGrantOption(context, flags, database, table, column); }
    ALWAYS_INLINE void checkGrantOption(const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const { access->checkGrantOption(context, flags, database, table, columns); }
    ALWAYS_INLINE void checkGrantOption(const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const { access->checkGrantOption(context, flags, database, table, columns); }
    ALWAYS_INLINE void checkGrantOption(const AccessRightsElement & element) const { access->checkGrantOption(context, element); }
    ALWAYS_INLINE void checkGrantOption(const AccessRightsElements & elements) const { access->checkGrantOption(context, elements); }

    /// Checks if a specified access is granted, and returns false if not.
    /// Empty database means the current database.
    ALWAYS_INLINE bool isGranted(const AccessFlags & flags) const { return access->isGranted(context, flags); }
    ALWAYS_INLINE bool isGranted(const AccessFlags & flags, std::string_view database) const { return access->isGranted(context, flags, database); }
    ALWAYS_INLINE bool isGranted(const AccessFlags & flags, std::string_view database, std::string_view table) const { return access->isGranted(context, flags, database, table); }
    ALWAYS_INLINE bool isGranted(const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const { return access->isGranted(context, flags, database, table, column); }
    ALWAYS_INLINE bool isGranted(const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const { return access->isGranted(context, flags, database, table, columns); }
    ALWAYS_INLINE bool isGranted(const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const { return access->isGranted(context, flags, database, table, columns); }
    ALWAYS_INLINE bool isGranted(const AccessRightsElement & element) const { return access->isGranted(context, element); }
    ALWAYS_INLINE bool isGranted(const AccessRightsElements & elements) const { return access->isGranted(context, elements); }

    ALWAYS_INLINE bool hasGrantOption(const AccessFlags & flags) const { return access->hasGrantOption(context, flags); }
    ALWAYS_INLINE bool hasGrantOption(const AccessFlags & flags, std::string_view database) const { return access->hasGrantOption(context, flags, database); }
    ALWAYS_INLINE bool hasGrantOption(const AccessFlags & flags, std::string_view database, std::string_view table) const { return access->hasGrantOption(context, flags, database, table); }
    ALWAYS_INLINE bool hasGrantOption(const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const { return access->hasGrantOption(context, flags, database, table, column); }
    ALWAYS_INLINE bool hasGrantOption(const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const { return access->hasGrantOption(context, flags, database, table, columns); }
    ALWAYS_INLINE bool hasGrantOption(const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const { return access->hasGrantOption(context, flags, database, table, columns); }
    ALWAYS_INLINE bool hasGrantOption(const AccessRightsElement & element) const { return access->hasGrantOption(context, element); }
    ALWAYS_INLINE bool hasGrantOption(const AccessRightsElements & elements) const { return access->hasGrantOption(context, elements); }

    /// Checks if a specified role is granted with admin option, and throws an exception if not.
    ALWAYS_INLINE void checkAdminOption(const UUID & role_id) const { access->checkAdminOption(context, role_id); }
    ALWAYS_INLINE void checkAdminOption(const UUID & role_id, const String & role_name) const { access->checkAdminOption(context, role_id, role_name); }
    ALWAYS_INLINE void checkAdminOption(const UUID & role_id, const std::unordered_map<UUID, String> & names_of_roles) const { access->checkAdminOption(context, role_id, names_of_roles); }
    ALWAYS_INLINE void checkAdminOption(const std::vector<UUID> & role_ids) const { access->checkAdminOption(context, role_ids); }
    ALWAYS_INLINE void checkAdminOption(const std::vector<UUID> & role_ids, const Strings & names_of_roles) const { access->checkAdminOption(context, role_ids, names_of_roles); }
    ALWAYS_INLINE void checkAdminOption(const std::vector<UUID> & role_ids, const std::unordered_map<UUID, String> & names_of_roles) const { access->checkAdminOption(context, role_ids, names_of_roles); }

    /// Checks if a specified role is granted with admin option, and returns false if not.
    ALWAYS_INLINE bool hasAdminOption(const UUID & role_id) const { return access->hasAdminOption(context, role_id); }
    ALWAYS_INLINE bool hasAdminOption(const UUID & role_id, const String & role_name) const { return access->hasAdminOption(context, role_id, role_name); }
    ALWAYS_INLINE bool hasAdminOption(const UUID & role_id, const std::unordered_map<UUID, String> & names_of_roles) const { return access->hasAdminOption(context, role_id, names_of_roles); }
    ALWAYS_INLINE bool hasAdminOption(const std::vector<UUID> & role_ids) const { return access->hasAdminOption(context, role_ids); }
    ALWAYS_INLINE bool hasAdminOption(const std::vector<UUID> & role_ids, const Strings & names_of_roles) const { return access->hasAdminOption(context, role_ids, names_of_roles); }
    ALWAYS_INLINE bool hasAdminOption(const std::vector<UUID> & role_ids, const std::unordered_map<UUID, String> & names_of_roles) const { return access->hasAdminOption(context, role_ids, names_of_roles); }

    /// Checks if a grantee is allowed for the current user, throws an exception if not.
    ALWAYS_INLINE void checkGranteeIsAllowed(const UUID & grantee_id, const IAccessEntity & grantee) const { access->checkGranteeIsAllowed(grantee_id, grantee); }
    /// Checks if grantees are allowed for the current user, throws an exception if not.
    ALWAYS_INLINE void checkGranteesAreAllowed(const std::vector<UUID> & grantee_ids) const { access->checkGranteesAreAllowed(grantee_ids); }

    /// Rejects changing users' default roles when the current session is limited by an authentication method's GRANTS clause.
    ALWAYS_INLINE void checkCanAdministerDefaultRoles() const { access->checkCanAdministerDefaultRoles(); }

    ALWAYS_INLINE void checkCanChangeGrants() const { access->checkCanChangeGrants(); }

    /// Checks access of grants with parameter where a filter can be applied.
    ALWAYS_INLINE void checkAccessWithFilter(const AccessFlags & flags, std::string_view parameter, std::string_view filter) const { access->checkAccessWithFilter(context, flags, parameter, filter); }

    /// Checks access of grants with parameter where a filter can be applied, without throwing.
    ALWAYS_INLINE bool isGrantedWithFilter(const AccessFlags & flags, std::string_view parameter, std::string_view filter) const { return access->isGrantedWithFilter(context, flags, parameter, filter); }
    ALWAYS_INLINE bool isSelectGrantedWithoutPublicSystemTables(std::string_view table, const Strings & columns) const { return access->isSelectGrantedWithoutPublicSystemTables(table, columns); }

    /// Throws if the current user may not use remote sources.
    ALWAYS_INLINE void checkRemoteSourcesAllowed() const { access->checkRemoteSourcesAllowed(); }
    ALWAYS_INLINE void checkRemoteSourcesAllowed(const AccessRightsElements & elements) const { access->checkRemoteSourcesAllowed(elements); }

private:
    ContextAccessPtr access;
    ContextPtr context;
};


}
