#include <Access/ContextAccess.h>
#include <Access/AccessControl.h>
#include <Access/EnabledRoles.h>
#include <Access/EnabledRowPolicies.h>
#include <Access/EnabledQuota.h>
#include <Access/QuotaUsage.h>
#include <Access/User.h>
#include <Access/Role.h>
#include <Access/EnabledRolesInfo.h>
#include <Access/EnabledSettings.h>
#include <Access/SettingsProfilesInfo.h>
#include <Databases/DatabaseFactory.h>
#include <Storages/StorageFactory.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/Context.h>
#include <Common/Exception.h>
#include <Common/quoteString.h>
#include <Common/re2.h>
#include <Core/Settings.h>
#include <IO/WriteHelpers.h>
#include <Poco/Logger.h>
#include <Common/logger_useful.h>
#include <boost/algorithm/string/join.hpp>
#include <algorithm>
#include <unordered_set>


namespace DB
{
namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int READONLY;
    extern const int QUERY_IS_PROHIBITED;
    extern const int FUNCTION_NOT_ALLOWED;
    extern const int UNKNOWN_USER;
    extern const int LOGICAL_ERROR;
}


namespace
{
    AccessRights mixAccessRightsFromUserAndRoles(const User & user, const EnabledRolesInfo & roles_info)
    {
        AccessRights res = user.access;
        res.makeUnion(roles_info.access);
        return res;
    }


    std::array<UUID, 1> to_array(const UUID & id)
    {
        std::array<UUID, 1> ids;
        ids[0] = id;
        return ids;
    }

    /// Filter access-denied hint output (the "required grant"/"missing permissions" text in ACCESS_DENIED errors).
    /// Column names from implicit expansion (e.g. SELECT *) require SHOW_COLUMNS to be shown in hints.
    AccessRightsElement filterAccessElementForHints(const AccessRightsElement & element, const AccessRights & access)
    {
        if (element.columns.empty())
            return element;

        // Columns imply a resolved table and database (current DB is already substituted upstream).
        chassert(!element.table.empty());
        chassert(!element.database.empty());

        if (access.isGranted(AccessType::SHOW_COLUMNS, element.database, element.table, element.columns))
            return element;

        // Hide column names unless SHOW_COLUMNS covers all required columns.
        AccessRightsElement res = element;
        res.columns.clear();
        return res;
    }

    AccessRightsElements filterAccessElementsForHints(const AccessRightsElements & elements, const AccessRights & access)
    {
        AccessRightsElements filtered;
        filtered.reserve(elements.size());
        for (const auto & element : elements)
            filtered.push_back(filterAccessElementForHints(element, access));
        return filtered;
    }

    /// Helper for using in templates.
    std::string_view getDatabase() { return {}; }

    template <typename... OtherArgs>
    std::string_view getDatabase(std::string_view arg1, const OtherArgs &...) { return arg1; }

    /// The user who may use remote sources whatever the state of the server, see `ContextAccess::checkRemoteSourcesAllowed`.
    /// It is the user of a new installation, usually the administrator, and the one who usually has no password.
    constexpr std::string_view user_always_allowed_to_use_remote_sources = "default";

    constexpr auto remote_sources_are_restricted_message
        = "{}: Not enough privileges. Remote sources (table functions, table engines, dictionary sources and other features "
          "that connect to a network address) are available only to the user `default`, "
          "because a connection to this server can be made without credentials: {}. "
          "A remote source could connect back to this server through the loopback interface and bypass the access control. "
          "To allow remote sources for other users, set passwords for all users (or forbid them to connect with `HOST NONE`), "
          "configure `interserver_http_credentials`, and set `keeper_server.client_password` if this server runs ClickHouse Keeper. "
          "The check can be disabled with `access_control_improvements.remote_sources_require_authenticated_local_access` "
          "in the server configuration";

    /// Whether the access with a parameter is the access to a remote source: `READ` or `WRITE` on such a source,
    /// or `TABLE ENGINE` on a table engine or a database engine that reads or writes such a source.
    /// An empty `parameter` is the access to all sources or to all engines.
    bool isAccessToRemoteSource(AccessFlags::ParameterType parameter_type, std::string_view parameter)
    {
        if (parameter_type == AccessFlags::SOURCE)
        {
            /// `READ` or `WRITE` without a source does not use one: it is required as a whole set of grants, e.g. for a disk
            /// defined in a query of `ON CLUSTER` or `RESTORE`, even if the disk is local. Every use of a source is checked
            /// with its name, and the remote disks defined in queries are checked separately, see `DiskFromAST::definesRemoteDisk`.
            if (parameter.empty())
                return false;
            const auto & sources = AccessTypeObjects::getAliasesMapSource();
            const auto it = sources.find(String(parameter));
            /// A name that is not known as a source cannot be known as a local one.
            return it == sources.end() || ContextAccess::isRemoteSource(it->second);
        }

        if (parameter_type == AccessFlags::TABLE_ENGINE)
        {
            if (parameter.empty())
                return true;
            const String engine_name(parameter);

            const auto & storages = StorageFactory::instance().getAllStorages();
            if (const auto it = storages.find(engine_name); it != storages.end())
            {
                const auto & source = it->second.features.source_access_type;
                if (source && ContextAccess::isRemoteSource(*source))
                    return true;
            }

            const auto & database_engines = DatabaseFactory::instance().getDatabaseEngines();
            if (const auto it = database_engines.find(engine_name); it != database_engines.end())
            {
                const auto & features = it->second.features;
                if (features.connects_to_network || (features.source_access_type && ContextAccess::isRemoteSource(*features.source_access_type)))
                    return true;
            }
        }

        return false;
    }
}


AccessRights ContextAccess::addImplicitAccessRights(
    const AccessRights & access, const AccessControl & access_control, bool limited_by_authentication_grants)
{
    AccessFlags max_flags;

    auto modifier = [&](const AccessFlags & flags,
                        const AccessFlags & min_flags_with_children,
                        const AccessFlags & max_flags_with_children,
                        const size_t level,
                        bool /* grant_option */,
                        bool leaf_or_wildcard) -> AccessFlags
    {
        AccessFlags res = flags;

        /// CREATE_TABLE => CREATE_VIEW, DROP_TABLE => DROP_VIEW, ALTER_TABLE => ALTER_VIEW
        static const AccessFlags create_table = AccessType::CREATE_TABLE;
        static const AccessFlags create_view = AccessType::CREATE_VIEW;
        static const AccessFlags drop_table = AccessType::DROP_TABLE;
        static const AccessFlags drop_view = AccessType::DROP_VIEW;
        static const AccessFlags alter_table = AccessType::ALTER_TABLE;
        static const AccessFlags alter_view = AccessType::ALTER_VIEW;

        if (res & create_table)
            res |= create_view;

        if (res & drop_table)
            res |= drop_view;

        if (res.contains(alter_table))
            res |= alter_view;

        /// CREATE TABLE (on any database/table) => CREATE_TEMPORARY_TABLE (global)
        static const AccessFlags create_temporary_table = AccessType::CREATE_TEMPORARY_TABLE;
        if ((level == 0) && (max_flags_with_children & create_table))
            res |= create_temporary_table;

        /// CREATE TABLE (on any database/table) => CREATE_ARBITRARY_TEMPORARY_TABLE (global)
        static const AccessFlags create_arbitrary_temporary_table = AccessType::CREATE_ARBITRARY_TEMPORARY_TABLE;
        if ((level == 0) && (max_flags_with_children & create_table))
            res |= create_arbitrary_temporary_table;

        /// CREATE VIEW (on any database/table) => CREATE_TEMPORARY_VIEW (global)
        static const AccessFlags create_temporary_view = AccessType::CREATE_TEMPORARY_VIEW;
        if ((level == 0) && (max_flags_with_children & create_view))
            res |= create_temporary_view;

        /// ALTER_TTL => ALTER_MATERIALIZE_TTL
        static const AccessFlags alter_ttl = AccessType::ALTER_TTL;
        static const AccessFlags alter_materialize_ttl = AccessType::ALTER_MATERIALIZE_TTL;
        if (res & alter_ttl)
            res |= alter_materialize_ttl;

        /// RELOAD_DICTIONARY (global) => RELOAD_EMBEDDED_DICTIONARIES (global)
        static const AccessFlags reload_dictionary = AccessType::SYSTEM_RELOAD_DICTIONARY;
        static const AccessFlags reload_embedded_dictionaries = AccessType::SYSTEM_RELOAD_EMBEDDED_DICTIONARIES;
        if ((level == 0) && (min_flags_with_children & reload_dictionary))
            res |= reload_embedded_dictionaries;

        /// any column flag => SHOW_COLUMNS => SHOW_TABLES => SHOW_DATABASES
        ///                  any table flag => SHOW_TABLES => SHOW_DATABASES
        ///       any dictionary flag => SHOW_DICTIONARIES => SHOW_DATABASES
        ///                              any database flag => SHOW_DATABASES
        static const AccessFlags show_columns = AccessType::SHOW_COLUMNS;
        static const AccessFlags show_tables = AccessType::SHOW_TABLES;
        static const AccessFlags show_dictionaries = AccessType::SHOW_DICTIONARIES;
        static const AccessFlags show_tables_or_dictionaries = show_tables | show_dictionaries;
        static const AccessFlags show_databases = AccessType::SHOW_DATABASES;

        if (res & AccessFlags::allColumnFlags())
            res |= show_columns;

        if ((res & AccessFlags::allTableFlags())
            || (level <= 2 && (res & show_columns))
            /// GRANT SELECT(x) ON y => GRANT SELECT(x) ON y, GRANT SHOW_TABLES ON y
            || (leaf_or_wildcard && level == 2 && (max_flags_with_children & show_columns)))
        {
            res |= show_tables;
        }

        if (res & AccessFlags::allDictionaryFlags())
            res |= show_dictionaries;

        if ((res & AccessFlags::allDatabaseFlags())
            || (level <= 1 && (res & show_tables_or_dictionaries))
            || (leaf_or_wildcard && level == 1 && (max_flags_with_children & show_tables_or_dictionaries)))
        {
            res |= show_databases;
        }

        static const AccessFlags alter_delete = AccessType::ALTER_DELETE;
        static const AccessFlags select = AccessType::SELECT;
        static const AccessFlags move_partition = AccessType::ALTER_MOVE_PARTITION;
        if ((res & alter_delete) && (res & select) && level <= 2)
            res |= move_partition;

        /// READ, WRITE ON * => the deprecated source privileges, which a stored grant list does not keep.
        static const AccessFlags read_write = AccessType::READ | AccessType::WRITE;
        if ((level == 0) && res.contains(read_write))
            res |= AccessFlags::allDeprecatedSourceFlags();

        max_flags |= res;

        return res;
    };

    AccessRights res = access;
    res.modifyFlags(modifier);

    /// If "select_from_system_db_requires_grant" is enabled we provide implicit grants only for a few tables in the system database.
    /// So does a session limited by the GRANTS clause: the query logs there show the queries made with the user's other credentials.
    if (access_control.doesSelectFromSystemDatabaseRequireGrant() || limited_by_authentication_grants)
    {
        static constexpr std::string_view always_accessible_tables[] = {
            /// Constant tables
            "one",

            /// "numbers", "numbers_mt", "zeros", "zeros_mt" were excluded because they can generate lots of values and
            /// that can decrease performance in some cases.

            "contributors",
            "licenses",
            "time_zones",
            "collations",

            "formats",
            "privileges",
            "data_type_families",
            "database_engines",
            "table_engines",
            "table_functions",
            "disk_types",
            "dictionary_layouts",
            "aggregate_function_combinators",
            "completions",

            "functions", /// Can contain user-defined functions

            /// The settings and limits of the server, which hold no secrets.
            "server_settings",
            "merge_tree_settings",
            "replicated_merge_tree_settings",

            /// Shows only the macros of the server setting `public_macros` to a user without the grant on it.
            "macros",

            /// The following tables hide some rows if the current user doesn't have corresponding SHOW privileges.
            "databases",
            "tables",
            "columns",

            /// Specific to the current session
            "settings",
            "current_roles",
            "enabled_roles",
            "quota_usage"
        };

        for (const std::string_view table_name : always_accessible_tables)
            res.grant(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE, table_name);

        /// `system.user_query_log` shows each user only their own query log records, so SELECT on it is
        /// granted implicitly to everyone - but only while the feature is enabled and the name is actually
        /// backed by `StorageSystemUserQueryLog`. When it is disabled, the name can back a regular table
        /// (or the raw query log via `query_log.table = user_query_log`), which must not become world-readable.
        /// A session limited by the GRANTS clause does not get it: the records include the queries
        /// made with the other authentication methods of the user.
        if (access_control.isUserQueryLogEnabled() && !limited_by_authentication_grants)
            res.grant(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE, "user_query_log");

        if (max_flags.contains(AccessType::SHOW_USERS))
            res.grant(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE, "users");

        if (max_flags.contains(AccessType::SHOW_ROLES))
            res.grant(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE, "roles");

        if (max_flags.contains(AccessType::SHOW_ROW_POLICIES))
            res.grant(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE, "row_policies");

        if (max_flags.contains(AccessType::SHOW_SETTINGS_PROFILES))
            res.grant(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE, "settings_profiles");

        if (max_flags.contains(AccessType::SHOW_QUOTAS))
            res.grant(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE, "quotas");

        if (max_flags.contains(AccessType::SHOW_MASKING_POLICIES))
            res.grant(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE, "masking_policies");

        if (max_flags.contains(AccessType::SYSTEM_JEMALLOC))
        {
            static constexpr std::string_view jemalloc_tables[] = {
                "jemalloc_bins",
                "jemalloc_arena_bins",
                "jemalloc_stats",
                "jemalloc_profile_text",
                "jemalloc_sampled_allocations",
            };

            for (const std::string_view table_name : jemalloc_tables)
                res.grant(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE, table_name);
        }
    }
    else
    {
        res.grant(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE);
    }

    /// If "select_from_information_schema_requires_grant" is enabled we don't provide implicit grants for the information_schema database.
    if (!access_control.doesSelectFromInformationSchemaRequireGrant())
    {
        res.grant(AccessType::SELECT, DatabaseCatalog::INFORMATION_SCHEMA);
        res.grant(AccessType::SELECT, DatabaseCatalog::INFORMATION_SCHEMA_UPPERCASE);
    }

    /// Sync SOURCE_READ/WRITE and TABLE_ENGINE, so only need to check TABLE_ENGINE later.
    /// Source engine list is derived from StorageFactory — each engine declares its source_access_type
    /// during registration, so this is always in sync without manual maintenance.
    ///
    /// We use grant() only (never revoke()) to avoid corrupting root_with_grant_option.
    /// AccessRights::revoke() removes from BOTH root and root_with_grant_option, which would
    /// break explicit GRANT TABLE ENGINE ... WITH GRANT OPTION for source engines. See #71544.
    for (const auto & [engine_name, creator] : StorageFactory::instance().getAllStorages())
    {
        if (!creator.features.source_access_type)
        {
            if (!access_control.doesTableEnginesRequireGrant())
                res.grant(AccessType::TABLE_ENGINE, engine_name);
        }
        else
        {
            auto source_name = AccessTypeObjects::toStringSource(*creator.features.source_access_type);
            if (res.isGranted(AccessType::READ | AccessType::WRITE, source_name))
                res.grant(AccessType::TABLE_ENGINE, engine_name);
        }
    }

    /// Database engines are registered in DatabaseFactory, not StorageFactory, but
    /// CREATE DATABASE checks TABLE_ENGINE in InterpreterCreateQuery. Apply the same
    /// source_access_type logic as the StorageFactory loop above.
    ///
    /// Engines that share names with StorageFactory (PostgreSQL, MySQL, SQLite, S3, etc.)
    /// are processed by both loops with the same source_access_type — grant() is idempotent,
    /// so duplicates are harmless.
    for (const auto & [name, creator] : DatabaseFactory::instance().getDatabaseEngines())
    {
        if (!creator.features.source_access_type)
        {
            if (!access_control.doesTableEnginesRequireGrant())
                res.grant(AccessType::TABLE_ENGINE, name);
        }
        else
        {
            auto source_name = AccessTypeObjects::toStringSource(*creator.features.source_access_type);
            if (res.isGranted(AccessType::READ | AccessType::WRITE, source_name))
                res.grant(AccessType::TABLE_ENGINE, name);
        }
    }

    return res;
}


std::shared_ptr<const ContextAccess> ContextAccess::fromContext(const ContextPtr & context)
{
    return ContextAccessWrapper::fromContext(context)->getAccess();
}


ContextAccess::ContextAccess(const AccessControl & access_control_, const Params & params_)
    : access_control(&access_control_)
    , params(params_)
{
}


ContextAccess::~ContextAccess() = default;


namespace
{
    /// The rights that a replay has only as `ContextAccessParams::replay_named_collection_rights` list them.
    const AccessFlags replay_named_collection_flags
        = AccessFlags{AccessType::NAMED_COLLECTION} | AccessType::SHOW_NAMED_COLLECTIONS | AccessType::SHOW_NAMED_COLLECTIONS_SECRETS;
}


void ContextAccess::initialize()
{
    std::lock_guard lock{mutex};

    if (params.full_access)
    {
        auto rights = AccessRights::getFullAccess();
        if (params.replay_named_collection_rights)
        {
            rights.revoke(replay_named_collection_flags);
            rights.grant(*params.replay_named_collection_rights);
        }
        access = std::make_shared<AccessRights>(std::move(rights));
        access_with_implicit = access;
        return;
    }

    if (!params.user_id)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "No user in current context, it's a bug");

    subscription_for_user_change = access_control->subscribeForChanges(
        *params.user_id,
        [weak_ptr = weak_from_this()](const std::vector<AccessChangesNotifier::Change> & changes)
        {
            auto ptr = weak_ptr.lock();
            if (!ptr)
                return;
            /// All changes are for the same user id; the last one reflects its current state.
            const auto & entity = changes.back().entity;
            UserPtr changed_user = entity ? typeid_cast<UserPtr>(entity) : nullptr;
            std::lock_guard lock2{ptr->mutex};
            ptr->setUser(changed_user);
            if (!ptr->user && !ptr->user_was_dropped)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "ContextAccess is inconsistent (bug 55041, a)");
        });

    setUser(access_control->read<User>(*params.user_id));

    if (!user && !user_was_dropped)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ContextAccess is inconsistent (bug 55041, b)");

    initialized = true;
}


void ContextAccess::setUser(const UserPtr & user_) const
{
    user = user_;

    if (!user_)
    {
        /// User has been dropped.
        user_was_dropped = true;
        subscription_for_user_change = {};
        subscription_for_initial_user_change = {};
        subscription_for_roles_changes = {};
        subscription_for_roles_of_initial_user_changes = {};
        access = nullptr;
        access_with_implicit = nullptr;
        enabled_roles = nullptr;
        roles_info = nullptr;
        enabled_row_policies = nullptr;
        row_policies_of_initial_user = nullptr;
        unknown_current_roles_of_initial_user.clear();
        failed_to_find_row_policies_of_initial_user = false;
        enabled_quota = nullptr;
        enabled_settings = nullptr;
        return;
    }

    user_name = user->getName();
    trace_log = getLogger("ContextAccess (" + user_name + ")");

    std::vector<UUID> current_roles;
    std::vector<UUID> current_roles_with_admin_option;
    if (params.use_default_roles)
    {
        current_roles = user->granted_roles.findGranted(user->default_roles);
        current_roles_with_admin_option = user->granted_roles.findGrantedWithAdminOption(user->default_roles);
    }
    else if (params.current_roles)
    {
        current_roles = user->granted_roles.findGranted(*params.current_roles);
        current_roles_with_admin_option = user->granted_roles.findGrantedWithAdminOption(*params.current_roles);
    }

    if (params.external_roles && !params.external_roles->empty())
    {
        current_roles.insert(current_roles.end(), params.external_roles->begin(), params.external_roles->end());
        auto new_granted_with_admin_option = user->granted_roles.findGrantedWithAdminOption(*params.external_roles);
        current_roles_with_admin_option.insert(current_roles_with_admin_option.end(), new_granted_with_admin_option.begin(), new_granted_with_admin_option.end());
    }

    auto new_enabled_roles = access_control->getEnabledRoles(current_roles, current_roles_with_admin_option);
    if (new_enabled_roles != enabled_roles)
    {
        subscription_for_roles_changes = new_enabled_roles->subscribeForChanges(
            [weak_ptr = weak_from_this()](const std::shared_ptr<const EnabledRolesInfo> & roles_info_)
            {
                auto ptr = weak_ptr.lock();
                if (!ptr)
                    return;
                std::lock_guard lock{ptr->mutex};
                ptr->setRolesInfo(roles_info_);
            });
        enabled_roles = std::move(new_enabled_roles);
    }

    /// The user's direct grants and settings can change even when the enabled roles stay the same.
    setRolesInfo(enabled_roles->getRolesInfo());

    if (params.initial_user_id)
    {
        subscription_for_initial_user_change = access_control->subscribeForChanges(
            *params.initial_user_id,
            [weak_ptr = weak_from_this()](const std::vector<AccessChangesNotifier::Change> &)
            {
                if (auto ptr = weak_ptr.lock())
                {
                    std::lock_guard lock2{ptr->mutex};
                    ptr->findRowPoliciesOfInitialUser();
                }
            });

        /// The forwarded current roles of the initial user are found by name, and their row policies depend on the
        /// roles granted to them. Both change with the roles, not with the users: a role can be created, dropped,
        /// or granted another role. So the forwarded names are found again on any change of roles.
        if (params.initial_user_current_roles)
        {
            subscription_for_roles_of_initial_user_changes = access_control->subscribeForChanges(
                AccessEntityType::ROLE,
                [weak_ptr = weak_from_this()](const std::vector<AccessChangesNotifier::Change> & changes)
                {
                    if (auto ptr = weak_ptr.lock())
                    {
                        std::lock_guard lock2{ptr->mutex};
                        /// Handlers by type are called also without changes, which retries a failed attempt.
                        if (changes.empty() && !ptr->failed_to_find_row_policies_of_initial_user)
                            return;
                        ptr->findRowPoliciesOfInitialUser();
                    }
                });
        }
        findRowPoliciesOfInitialUser();
    }
}


void ContextAccess::setRolesInfo(const std::shared_ptr<const EnabledRolesInfo> & roles_info_) const
{
    chassert(roles_info_);
    roles_info = roles_info_;

    enabled_row_policies = access_control->getEnabledRowPolicies(*params.user_id, roles_info->enabled_roles);
#if CLICKHOUSE_CLOUD
    enabled_masking_policies = access_control->getEnabledMaskingPolicies(*params.user_id, roles_info->enabled_roles);
#endif

    enabled_settings = access_control->getEnabledSettings(
        *params.user_id, user->settings, roles_info->enabled_roles, roles_info->settings_from_enabled_roles);

    calculateAccessRights();
}


void ContextAccess::calculateAccessRights() const
{
    auto mixed_access = mixAccessRightsFromUserAndRoles(*user, *roles_info);

    /// The GRANTS clause of the authentication method the user logged in with limits the access rights
    /// of the session to the intersection with the specified elements. Note that the intersection also erases
    /// all the grant options, because the elements of the GRANTS clause never have them.
    if (params.authentication_grants)
        mixed_access.makeIntersection(AccessRights{*params.authentication_grants});

    access = std::make_shared<AccessRights>(std::move(mixed_access));
    access_with_implicit
        = std::make_shared<AccessRights>(addImplicitAccessRights(*access, *access_control, params.authentication_grants != nullptr));

    if (trace_log)
    {
        if (roles_info && !roles_info->getCurrentRolesNames().empty())
        {
            LOG_TRACE(trace_log, "Current_roles: {}, enabled_roles: {}",
                boost::algorithm::join(roles_info->getCurrentRolesNames(), ", "),
                boost::algorithm::join(roles_info->getEnabledRolesNames(), ", "));
        }
        LOG_TRACE(trace_log, "Settings: readonly = {}, allow_ddl = {}, allow_introspection_functions = {}", params.readonly, params.allow_ddl, params.allow_introspection);
        if (params.authentication_grants)
            LOG_TRACE(trace_log, "Access rights are limited to the intersection with: {}", params.authentication_grants->toStringWithoutOptions());
        LOG_TRACE(trace_log, "List of all grants: {}", access->toString());
        LOG_TRACE(trace_log, "List of all grants including implicit: {}", access_with_implicit->toString());
    }
}


void ContextAccess::findRowPoliciesOfInitialUser() const
{
    /// This also runs on changes of users and roles, where an exception is only logged. Until the new row policies are
    /// published, reading tables is denied (see `getRowPolicyFilter`), so a failure cannot leave the old or no policies.
    failed_to_find_row_policies_of_initial_user = true;
    std::shared_ptr<const EnabledRowPolicies> new_row_policies;
    std::vector<String> new_unknown_current_roles;
    findRowPoliciesOfInitialUserImpl(new_row_policies, new_unknown_current_roles);
    row_policies_of_initial_user = std::move(new_row_policies);
    unknown_current_roles_of_initial_user = std::move(new_unknown_current_roles);
    failed_to_find_row_policies_of_initial_user = false;
}


void ContextAccess::findRowPoliciesOfInitialUserImpl(
    std::shared_ptr<const EnabledRowPolicies> & row_policies, std::vector<String> & unknown_current_roles) const
{
    if (!params.initial_user_id)
        return;

    if (!params.initial_user_current_roles)
    {
        row_policies = access_control->tryGetDefaultRowPolicies(*params.initial_user_id);
        return;
    }

    /// The initiator forwarded the roles its query runs with (after `SET ROLE`), so take the row policies of these roles
    /// instead of the default roles. The roles are used as is, the same way as with the interserver secret
    /// (see `Session::makeQueryContextImpl`): the initiator has already checked that they are granted to the user.
    if (!access_control->tryRead<User>(*params.initial_user_id))
        return;

    std::vector<UUID> current_roles;
    for (const auto & role_name : *params.initial_user_current_roles)
    {
        if (auto role_id = access_control->find<Role>(role_name))
            current_roles.push_back(*role_id);
        else
            unknown_current_roles.push_back(role_name);
    }

    /// Fail closed: a role unknown here cannot be honored, and dropping it could drop a restrictive policy.
    /// `getRowPolicyFilter` throws in this case.
    if (!unknown_current_roles.empty())
        return;

    auto initial_user_enabled_roles = access_control->getEnabledRolesInfo(current_roles, {})->enabled_roles;
    row_policies = access_control->getEnabledRowPolicies(*params.initial_user_id, initial_user_enabled_roles);
}


UserPtr ContextAccess::getUser() const
{
    auto res = tryGetUser();

    if (likely(res))
        return res;

    if (user_was_dropped)
        throw Exception(ErrorCodes::UNKNOWN_USER, "User has been dropped");

    throw Exception(ErrorCodes::LOGICAL_ERROR, "No user in current context, it's a bug");
}


UserPtr ContextAccess::tryGetUser() const
{
    std::lock_guard lock{mutex};
    return user;
}

String ContextAccess::getUserName() const
{
    std::lock_guard lock{mutex};
    if (initialized && !user && !user_was_dropped)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ContextAccess is inconsistent (bug 55041)");
    return user_name;
}

std::shared_ptr<const EnabledRolesInfo> ContextAccess::getRolesInfo() const
{
    std::lock_guard lock{mutex};
    if (initialized && !user && !user_was_dropped)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ContextAccess is inconsistent (bug 55041)");
    if (roles_info)
        return roles_info;
    static const auto no_roles = std::make_shared<EnabledRolesInfo>();
    return no_roles;
}
#if CLICKHOUSE_CLOUD
std::shared_ptr<const EnabledMaskingPolicies> ContextAccess::getEnabledMaskingPolicies() const
{
    std::lock_guard lock{mutex};
    return enabled_masking_policies;
}
#endif

void ContextAccess::checkRowPoliciesAreKnown() const
{
    if (initialized && !user && !user_was_dropped)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ContextAccess is inconsistent (bug 55041)");

    if (failed_to_find_row_policies_of_initial_user)
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "The row policies of the initial user could not be found on this node, see the log for the error");

    if (!unknown_current_roles_of_initial_user.empty())
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Not all of the current roles of the initial user are known on this node: [{}]",
            boost::algorithm::join(unknown_current_roles_of_initial_user, ", "));
}

bool ContextAccess::hasRestrictingRowPolicyFilter(RowPolicyFilterType filter_type) const
{
    std::lock_guard lock{mutex};
    checkRowPoliciesAreKnown();
    return (enabled_row_policies && enabled_row_policies->hasRestrictingFilter(filter_type))
        || (row_policies_of_initial_user && row_policies_of_initial_user->hasRestrictingFilter(filter_type));
}

RowPolicyFilterPtr ContextAccess::getRowPolicyFilter(const String & database, const String & table_name, RowPolicyFilterType filter_type) const
{
    RowPolicyFilterPtr filter;

    {
        std::lock_guard lock{mutex};
        checkRowPoliciesAreKnown();

        if (enabled_row_policies)
            filter = enabled_row_policies->getFilter(database, table_name, filter_type);

        if (row_policies_of_initial_user)
        {
            /// Find and set extra row policies to be used based on `client_info.initial_user`, if the initial user exists.
            /// TODO: we need a better solution here. It seems we should pass the initial row policy
            /// because a shard is allowed to not have the initial user or it might be another user
            /// with the same name.
            filter = row_policies_of_initial_user->getFilter(database, table_name, filter_type, filter);
        }
    }

    if (filter)
        checkRowPolicyFilterExpression(filter->expression);

    if (filter && filter->policies.empty())
    {
        if (access_control->shouldThrowOnUnmatchedRowPolicies())
        {
            throw Exception(ErrorCodes::ACCESS_DENIED,
                            "{}: Table {}.{} has row policies, but none of them are for the current user",
                            getUserName(), backQuoteIfNeed(database), backQuoteIfNeed(table_name));
        }
        else
        {
            chassert(filter->isAlwaysTrue() || filter->isAlwaysFalse());
            std::string_view filter_info =
                filter->isAlwaysTrue() ? ", no filters will be used" :
                (filter->isAlwaysFalse() ? ", no rows will be shown" : "");

            LOG_TRACE(trace_log, "{}: Table {}.{} has row policies, but none of them are for the current user{}",
                      getUserName(), backQuoteIfNeed(database), backQuoteIfNeed(table_name), filter_info);
        }
    }

    return filter;
}

std::shared_ptr<const EnabledQuota> ContextAccess::getQuota() const
{
    std::lock_guard lock{mutex};

    if (initialized && !user && !user_was_dropped)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ContextAccess is inconsistent (bug 55041)");

    if (!enabled_quota)
    {
        if (roles_info)
        {
            enabled_quota = access_control->getEnabledQuota(*params.user_id,
                                                            user_name,
                                                            roles_info->enabled_roles,
                                                            params.address,
                                                            params.forwarded_address,
                                                            params.quota_key);
        }
        else
        {
            return nullptr;
        }
    }

    /// Outside the branch above on purpose: `QuotaCache` refreshes the quota set in place, so an already
    /// memoised object has to be re-checked on every call.
    enabled_quota->checkClientKeySupplied();

    return enabled_quota;
}


std::vector<QuotaUsage> ContextAccess::getQuotaUsages() const
{
    auto quota = getQuota();
    if (!quota)
        return {};
    return quota->getAllUsage();
}

SettingsChanges ContextAccess::getDefaultSettings() const
{
    std::lock_guard lock{mutex};
    if (initialized && !user && !user_was_dropped)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ContextAccess is inconsistent (bug 55041)");
    if (enabled_settings)
    {
        if (auto info = enabled_settings->getInfo())
            return info->settings;
    }
    return {};
}


std::shared_ptr<const SettingsProfilesInfo> ContextAccess::getDefaultProfileInfo() const
{
    std::lock_guard lock{mutex};
    if (initialized && !user && !user_was_dropped)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ContextAccess is inconsistent (bug 55041)");
    if (enabled_settings)
        return enabled_settings->getInfo();
    static const auto everything_by_default = std::make_shared<SettingsProfilesInfo>(*access_control);
    return everything_by_default;
}


std::shared_ptr<const AccessRights> ContextAccess::getAccessRights() const
{
    std::lock_guard lock{mutex};
    if (initialized && !user && !user_was_dropped)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ContextAccess is inconsistent (bug 55041)");
    if (access)
        return access;
    static const auto nothing_granted = std::make_shared<AccessRights>();
    return nothing_granted;
}


AccessRights ContextAccess::getGrantableRights() const
{
    if (params.full_access)
        return AccessRights::getFullAccess();
    return getAccessRights()->getGrantableRights();
}


std::shared_ptr<const AccessRights> ContextAccess::getAccessRightsWithImplicit() const
{
    std::lock_guard lock{mutex};
    if (initialized && !user && !user_was_dropped)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "ContextAccess is inconsistent (bug 55041)");
    if (access_with_implicit)
        return access_with_implicit;
    static const auto nothing_granted = std::make_shared<AccessRights>();
    return nothing_granted;
}


template <bool throw_if_denied, bool grant_option, bool wildcard, typename... Args>
bool ContextAccess::checkAccessImplHelper(QueryPrivilegesInfo & privileges_info, AccessFlags flags, const Args &... args) const
{
    if (user_was_dropped)
    {
        /// If the current user has been dropped we always throw an exception (even if `throw_if_denied` is false)
        /// because dropping of the current user is considered as a situation which is exceptional enough to stop
        /// query execution.
        throw Exception(ErrorCodes::UNKNOWN_USER, "{}: User has been dropped", getUserName());
    }

    if (params.full_access)
    {
        /// The other rights of a replay are not checked, as for any full access: the settings that restrict a user
        /// (`readonly`, `allow_introspection_functions`) do not apply. Nor is the grant option: the initiator checks the
        /// grants it gives (`GRANT ... ON CLUSTER`).
        if (!params.replay_named_collection_rights || grant_option || !(flags & replay_named_collection_flags))
            return true;
        flags &= replay_named_collection_flags;
    }

    auto access_granted = [&]
    {
        /// Record every granted access, regardless of whether the caller is the throwing entry point
        /// (`checkAccess` / `checkGrantOption`) or the non-throwing one (`isGranted`, used internally by
        /// `checkAccessWithFilter`). Without this, an `isGranted`-driven success leaves no trace in
        /// system.query_log.used_privileges even though the privilege was effectively required by the query.
        privileges_info.add(AccessRightsElement{flags, args...}.toStringWithoutOptions(), true);
        return true;
    };

    auto access_denied = [&]<typename... FmtArgs>(int error_code [[maybe_unused]],
                                               FormatStringHelper<String, FmtArgs...> fmt_string [[maybe_unused]],
                                               FmtArgs && ...fmt_args [[maybe_unused]])
    {
        if constexpr (throw_if_denied)
        {
            privileges_info.add(AccessRightsElement{flags, args...}.toStringWithoutOptions(), false);
            throw Exception(error_code, std::move(fmt_string), getUserName(), std::forward<FmtArgs>(fmt_args)...);
        }
        return false;
    };

    if (flags & AccessType::CLUSTER && !access_control->doesOnClusterQueriesRequireClusterGrant())
        flags &= ~AccessType::CLUSTER;

    if (!flags)
        return true;

    const auto parameter_type = flags.getParameterType();
    if (parameter_type == AccessFlags::NONE)
    {
        /// Access to temporary tables is controlled in an unusual way, not like normal tables.
        /// Creating of temporary tables is controlled by AccessType::CREATE_TEMPORARY_TABLES grant,
        /// and other grants are considered as always given.
        /// The DatabaseCatalog class won't resolve StorageID for temporary tables
        /// which shouldn't be accessed.
        if (getDatabase(args...) == DatabaseCatalog::TEMPORARY_DATABASE)
            return access_granted();
    }

    auto acs = getAccessRightsWithImplicit();
    bool granted = false;
    if constexpr (wildcard)
    {
        if constexpr (grant_option)
            granted = acs->hasGrantOptionWildcard(flags, args...);
        else
            granted = acs->isGrantedWildcard(flags, args...);
    }
    else
    {
        if constexpr (grant_option)
            granted = acs->hasGrantOption(flags, args...);
        else
            granted = acs->isGranted(flags, args...);
    }

    if (!granted)
    {
        auto format_required_access = [&](AccessFlags access_flags, const auto & ... fmt_args)
        {
            AccessRightsElement required_access{access_flags, fmt_args...};
            return filterAccessElementForHints(required_access, *acs).toStringWithoutOptions();
        };

        auto format_missing_permissions = [&](const AccessRights & difference)
        {
            return filterAccessElementsForHints(difference.getElements(), *acs).toStringWithoutOptions();
        };

        auto access_denied_no_grant = [&]<typename... FmtArgs>(AccessFlags access_flags, FmtArgs && ...fmt_args)
        {
            if (grant_option && acs->isGranted(access_flags, fmt_args...))
            {
                return access_denied(ErrorCodes::ACCESS_DENIED,
                    "{}: Not enough privileges. "
                    "The required privileges have been granted, but without grant option. "
                    "To execute this query, it's necessary to have the grant {} WITH GRANT OPTION",
                    format_required_access(access_flags, fmt_args...));
            }

            if constexpr (!throw_if_denied)
                return false;
            else
            {
                AccessRights difference;
                difference.grant(flags, fmt_args...);
                AccessRights original_rights = difference;
                difference.makeDifference(*getAccessRights());

                if (difference == original_rights)
                {
                    return access_denied(ErrorCodes::ACCESS_DENIED,
                        "{}: Not enough privileges. To execute this query, it's necessary to have the grant {}",
                        format_required_access(access_flags, fmt_args...) + (grant_option ? " WITH GRANT OPTION" : ""));
                }

                return access_denied(ErrorCodes::ACCESS_DENIED,
                    "{}: Not enough privileges. To execute this query, it's necessary to have the grant {}. "
                    "(Missing permissions: {}){}",
                    format_required_access(access_flags, fmt_args...) + (grant_option ? " WITH GRANT OPTION" : ""),
                    format_missing_permissions(difference),
                    grant_option ? ". You can try to use the `GRANT CURRENT GRANTS(...)` statement" : "");
            }
        };

        return access_denied_no_grant(flags, args...);
    }

    struct PrecalculatedFlags
    {
        const AccessFlags table_ddl = AccessType::CREATE_DATABASE | AccessType::CREATE_TABLE | AccessType::CREATE_VIEW
            | AccessType::ALTER_TABLE | AccessType::ALTER_VIEW | AccessType::ALTER_DATABASE | AccessType::DROP_DATABASE | AccessType::DROP_TABLE
            | AccessType::DROP_VIEW | AccessType::TRUNCATE | AccessType::UNDROP_TABLE;

        const AccessFlags dictionary_ddl = AccessType::CREATE_DICTIONARY | AccessType::DROP_DICTIONARY;
        const AccessFlags function_ddl = AccessType::CREATE_FUNCTION | AccessType::DROP_FUNCTION;
        const AccessFlags workload_ddl = AccessType::CREATE_WORKLOAD | AccessType::DROP_WORKLOAD;
        const AccessFlags resource_ddl = AccessType::CREATE_RESOURCE | AccessType::DROP_RESOURCE;
        const AccessFlags named_collection_ddl = AccessType::CREATE_NAMED_COLLECTION | AccessType::DROP_NAMED_COLLECTION | AccessType::ALTER_NAMED_COLLECTION;
        const AccessFlags handler_ddl = AccessType::CREATE_HANDLER | AccessType::ALTER_HANDLER | AccessType::DROP_HANDLER;
        const AccessFlags iceberg_warehouse_ddl = AccessType::CREATE_ICEBERG_WAREHOUSE | AccessType::ALTER_ICEBERG_WAREHOUSE | AccessType::DROP_ICEBERG_WAREHOUSE;
        const AccessFlags table_and_dictionary_ddl = table_ddl | dictionary_ddl;
        const AccessFlags table_and_dictionary_and_function_ddl = table_ddl | dictionary_ddl | function_ddl;
        const AccessFlags write_table_access = AccessType::INSERT | AccessType::OPTIMIZE;
        /// `IMPERSONATE` is not a part of `ACCESS MANAGEMENT`, and it is not for `readonly` as well:
        /// a query that is executed as another user gets the settings of that user.
        const AccessFlags write_dcl_access = (AccessType::ACCESS_MANAGEMENT - AccessType::SHOW_ACCESS) | AccessType::IMPERSONATE;
        /// A temporary table with an engine other than `Memory`, without the child `CREATE_TEMPORARY_TABLE` that `readonly = 2` allows.
        const AccessFlags arbitrary_temporary_table = AccessType::CREATE_ARBITRARY_TEMPORARY_TABLE - AccessType::CREATE_TEMPORARY_TABLE;

        const AccessFlags not_readonly_flags = write_table_access | table_and_dictionary_and_function_ddl | workload_ddl | resource_ddl | named_collection_ddl | handler_ddl | iceberg_warehouse_ddl | write_dcl_access | AccessType::SYSTEM | AccessType::KILL_QUERY | AccessType::KILL_TRANSACTION | arbitrary_temporary_table;
        const AccessFlags not_readonly_1_flags = AccessType::CREATE_TEMPORARY_TABLE | AccessType::CREATE_TEMPORARY_VIEW;

        const AccessFlags ddl_flags = table_ddl | dictionary_ddl | function_ddl | workload_ddl | resource_ddl | named_collection_ddl | handler_ddl | iceberg_warehouse_ddl;
        const AccessFlags introspection_flags = AccessType::INTROSPECTION;

        const AccessFlags role_management_flags
            = AccessType::CREATE_ROLE | AccessType::ALTER_ROLE | AccessType::DROP_ROLE | AccessType::ROLE_ADMIN;
    };
    static const PrecalculatedFlags precalc;

    /// A session with the access rights limited by the GRANTS clause of an authentication method
    /// is not allowed to administer roles at all, following the fail-close principle: the clause
    /// cannot express the admin option (see checkAdminOptionImplHelper), and the role DDL
    /// entrypoints (CREATE ROLE, ALTER ROLE, DROP ROLE, moving roles between access storages)
    /// are authorized with plain access types, so they must be rejected here as well,
    /// even if these access types are listed in the clause and granted to the user.
    if (params.authentication_grants && (flags & precalc.role_management_flags))
    {
        return access_denied(ErrorCodes::ACCESS_DENIED,
            "{}: Not enough privileges. "
            "The current session is authenticated with a method which limits the access rights with the GRANTS clause, "
            "and such sessions cannot administer roles");
    }

    if (params.readonly)
    {
        if constexpr (grant_option)
            return access_denied(ErrorCodes::READONLY, "{}: Cannot change grants in readonly mode.");
        if ((flags & precalc.not_readonly_flags) ||
            ((params.readonly == 1) && (flags & precalc.not_readonly_1_flags)))
        {
            if (params.interface == ClientInfo::Interface::HTTP && params.http_method == ClientInfo::HTTPMethod::GET)
            {
                return access_denied(ErrorCodes::READONLY,
                    "{}: Cannot execute query in readonly mode. "
                    "For queries over HTTP, method GET implies readonly. "
                    "You should use method POST for modifying queries");
            }
            return access_denied(ErrorCodes::READONLY, "{}: Cannot execute query in readonly mode");
        }
    }

    if (!params.allow_ddl && !grant_option)
    {
        if (flags & precalc.ddl_flags)
            return access_denied(ErrorCodes::QUERY_IS_PROHIBITED,
                                 "Cannot execute query. DDL queries are prohibited for the user {}");
    }

    if (!params.allow_introspection && !grant_option)
    {
        if (flags & precalc.introspection_flags)
            return access_denied(ErrorCodes::FUNCTION_NOT_ALLOWED, "{}: Introspection functions are disabled, "
                                 "because setting 'allow_introspection_functions' is set to 0");
    }

    /// Using a remote source is refused, while granting the access to it to someone else is not:
    /// the grantee is subject to the same check.
    if (!grant_option && isAccessToRemoteSource(parameter_type, getDatabase(args...)))
    {
        if (const String reasons = getReasonsRemoteSourcesAreRestricted(); !reasons.empty())
            return access_denied(ErrorCodes::ACCESS_DENIED, remote_sources_are_restricted_message, reasons);
    }

    return access_granted();
}

template <bool throw_if_denied, bool grant_option, bool wildcard>
bool ContextAccess::checkAccessImpl(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags) const
{
    return checkAccessImplHelper<throw_if_denied, grant_option, wildcard>(privileges_info, flags);
}

template <bool throw_if_denied, bool grant_option, bool wildcard, typename... Args>
bool ContextAccess::checkAccessImpl(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags, std::string_view database, const Args &... args) const
{
    return checkAccessImplHelper<throw_if_denied, grant_option, wildcard>(privileges_info, flags, database.empty() ? params.current_database : database, args...);
}

template <bool throw_if_denied, bool grant_option, bool wildcard>
bool ContextAccess::checkAccessImplHelper(QueryPrivilegesInfo & privileges_info, const AccessRightsElement & element) const
{
    chassert(!element.grant_option || grant_option);
    if (element.isGlobalWithParameter())
    {
        if (element.anyParameter())
            return checkAccessImpl<throw_if_denied, grant_option, wildcard>(privileges_info, element.access_flags);

        return checkAccessImpl<throw_if_denied, grant_option, wildcard>(privileges_info, element.access_flags, element.parameter);
    }
    if (element.anyDatabase())
        return checkAccessImpl<throw_if_denied, grant_option, wildcard>(privileges_info, element.access_flags);
    if (element.anyTable())
        return checkAccessImpl<throw_if_denied, grant_option, wildcard>(privileges_info, element.access_flags, element.database);
    if (element.anyColumn())
        return checkAccessImpl<throw_if_denied, grant_option, wildcard>(privileges_info, element.access_flags, element.database, element.table);

    return checkAccessImpl<throw_if_denied, grant_option, wildcard>(privileges_info, element.access_flags, element.database, element.table, element.columns);
}

template <bool throw_if_denied, bool grant_option, bool wildcard>
bool ContextAccess::checkAccessImpl(QueryPrivilegesInfo & privileges_info, const AccessRightsElement & element) const
{
    if (element.wildcard)
    {
        if (element.grant_option)
            return checkAccessImplHelper<throw_if_denied, true, true>(privileges_info, element);

        return checkAccessImplHelper<throw_if_denied, grant_option, true>(privileges_info, element);
    }

    if (element.grant_option)
        return checkAccessImplHelper<throw_if_denied, true, wildcard>(privileges_info, element);

    return checkAccessImplHelper<throw_if_denied, grant_option, wildcard>(privileges_info, element);
}

template <bool throw_if_denied, bool grant_option, bool wildcard>
bool ContextAccess::checkAccessImpl(QueryPrivilegesInfo & privileges_info, const AccessRightsElements & elements) const
{
    for (const auto & element : elements)
    {
        if (!checkAccessImpl<throw_if_denied, grant_option, wildcard>(privileges_info, element))
            return false;
    }
    return true;
}

bool ContextAccess::isGranted(const ContextPtr & context, const AccessFlags & flags) const { return checkAccessImpl<false, false, false>(*context->getQueryPrivilegesInfoPtr(), flags); }
bool ContextAccess::isGranted(const ContextPtr & context, const AccessFlags & flags, std::string_view database) const { return checkAccessImpl<false, false, false>(*context->getQueryPrivilegesInfoPtr(), flags, database); }
bool ContextAccess::isGranted(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table) const { return checkAccessImpl<false, false, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table); }
bool ContextAccess::isGranted(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const { return checkAccessImpl<false, false, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table, column); }
bool ContextAccess::isGranted(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const { return checkAccessImpl<false, false, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table, columns); }
bool ContextAccess::isGranted(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const { return checkAccessImpl<false, false, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table, columns); }
bool ContextAccess::isGranted(const ContextPtr & context, const AccessRightsElement & element) const { return checkAccessImpl<false, false, false>(*context->getQueryPrivilegesInfoPtr(), element); }
bool ContextAccess::isGranted(const ContextPtr & context, const AccessRightsElements & elements) const { return checkAccessImpl<false, false, false>(*context->getQueryPrivilegesInfoPtr(), elements); }

bool ContextAccess::hasGrantOption(const ContextPtr & context, const AccessFlags & flags) const { return checkAccessImpl<false, true, false>(*context->getQueryPrivilegesInfoPtr(), flags); }
bool ContextAccess::hasGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database) const { return checkAccessImpl<false, true, false>(*context->getQueryPrivilegesInfoPtr(), flags, database); }
bool ContextAccess::hasGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table) const { return checkAccessImpl<false, true, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table); }
bool ContextAccess::hasGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const { return checkAccessImpl<false, true, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table, column); }
bool ContextAccess::hasGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const { return checkAccessImpl<false, true, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table, columns); }
bool ContextAccess::hasGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const { return checkAccessImpl<false, true, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table, columns); }
bool ContextAccess::hasGrantOption(const ContextPtr & context, const AccessRightsElement & element) const { return checkAccessImpl<false, true, false>(*context->getQueryPrivilegesInfoPtr(), element); }
bool ContextAccess::hasGrantOption(const ContextPtr & context, const AccessRightsElements & elements) const { return checkAccessImpl<false, true, false>(*context->getQueryPrivilegesInfoPtr(), elements); }

void ContextAccess::checkAccess(const ContextPtr & context, const AccessFlags & flags) const { checkAccessImpl<true, false, false>(*context->getQueryPrivilegesInfoPtr(), flags); }
void ContextAccess::checkAccess(const ContextPtr & context, const AccessFlags & flags, std::string_view database) const { checkAccessImpl<true, false, false>(*context->getQueryPrivilegesInfoPtr(), flags, database); }
void ContextAccess::checkAccess(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table) const { checkAccessImpl<true, false, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table); }
void ContextAccess::checkAccess(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const { checkAccessImpl<true, false, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table, column); }
void ContextAccess::checkAccess(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const { checkAccessImpl<true, false, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table, columns); }
void ContextAccess::checkAccess(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const { checkAccessImpl<true, false, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table, columns); }
void ContextAccess::checkAccess(const ContextPtr & context, const AccessRightsElement & element) const { checkAccessImpl<true, false, false>(*context->getQueryPrivilegesInfoPtr(), element); }
void ContextAccess::checkAccess(const ContextPtr & context, const AccessRightsElements & elements) const { checkAccessImpl<true, false, false>(*context->getQueryPrivilegesInfoPtr(), elements); }

void ContextAccess::checkAccess(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags) const { checkAccessImpl<true, false, false>(privileges_info, flags); }
void ContextAccess::checkAccess(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags, std::string_view database) const { checkAccessImpl<true, false, false>(privileges_info, flags, database); }
void ContextAccess::checkAccess(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags, std::string_view database, std::string_view table) const { checkAccessImpl<true, false, false>(privileges_info, flags, database, table); }
void ContextAccess::checkAccess(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const { checkAccessImpl<true, false, false>(privileges_info, flags, database, table, column); }
void ContextAccess::checkAccess(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const { checkAccessImpl<true, false, false>(privileges_info, flags, database, table, columns); }
void ContextAccess::checkAccess(QueryPrivilegesInfo & privileges_info, const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const { checkAccessImpl<true, false, false>(privileges_info, flags, database, table, columns); }
void ContextAccess::checkAccess(QueryPrivilegesInfo & privileges_info, const AccessRightsElement & element) const { checkAccessImpl<true, false, false>(privileges_info, element); }
void ContextAccess::checkAccess(QueryPrivilegesInfo & privileges_info, const AccessRightsElements & elements) const { checkAccessImpl<true, false, false>(privileges_info, elements); }

void ContextAccess::checkGrantOption(const ContextPtr & context, const AccessFlags & flags) const { checkAccessImpl<true, true, false>(*context->getQueryPrivilegesInfoPtr(), flags); }
void ContextAccess::checkGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database) const { checkAccessImpl<true, true, false>(*context->getQueryPrivilegesInfoPtr(), flags, database); }
void ContextAccess::checkGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table) const { checkAccessImpl<true, true, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table); }
void ContextAccess::checkGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, std::string_view column) const { checkAccessImpl<true, true, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table, column); }
void ContextAccess::checkGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const std::vector<std::string_view> & columns) const { checkAccessImpl<true, true, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table, columns); }
void ContextAccess::checkGrantOption(const ContextPtr & context, const AccessFlags & flags, std::string_view database, std::string_view table, const Strings & columns) const { checkAccessImpl<true, true, false>(*context->getQueryPrivilegesInfoPtr(), flags, database, table, columns); }
void ContextAccess::checkGrantOption(const ContextPtr & context, const AccessRightsElement & element) const { checkAccessImpl<true, true, false>(*context->getQueryPrivilegesInfoPtr(), element); }
void ContextAccess::checkGrantOption(const ContextPtr & context, const AccessRightsElements & elements) const { checkAccessImpl<true, true, false>(*context->getQueryPrivilegesInfoPtr(), elements); }


template <bool throw_if_denied, typename Container, typename GetNameFunction>
bool ContextAccess::checkAdminOptionImplHelper(const ContextPtr & context, const Container & role_ids, const GetNameFunction & get_name_function) const
{
    auto show_error = []<typename... FmtArgs>(int error_code [[maybe_unused]],
                                                  FormatStringHelper<FmtArgs...> fmt_string [[maybe_unused]],
                                                  FmtArgs && ...fmt_args [[maybe_unused]])
    {
        if constexpr (throw_if_denied)
            throw Exception(error_code, std::move(fmt_string), std::forward<FmtArgs>(fmt_args)...);
        return false;
    };

    if (params.full_access)
        return true;

    if (user_was_dropped)
    {
        show_error(ErrorCodes::UNKNOWN_USER, "User has been dropped");
        return false;
    }

    if (!std::size(role_ids))
        return true;

    /// A session with the access rights limited by the GRANTS clause of an authentication method
    /// is not allowed to administer roles at all: the clause cannot express the admin option,
    /// so we follow the fail-close principle here.
    if (params.authentication_grants)
    {
        show_error(ErrorCodes::ACCESS_DENIED,
                   "Not enough privileges. "
                   "The current session is authenticated with a method which limits the access rights with the GRANTS clause, "
                   "and such sessions cannot administer roles");
        return false;
    }

    if (params.readonly)
    {
        show_error(ErrorCodes::READONLY, "{}: Cannot change grants in readonly mode.", getUserName());
        return false;
    }

    if (isGranted(context, AccessType::ROLE_ADMIN))
        return true;

    auto info = getRolesInfo();
    size_t i = 0;
    for (auto it = std::begin(role_ids); it != std::end(role_ids); ++it, ++i)
    {
        const UUID & role_id = *it;
        if (info->enabled_roles_with_admin_option.count(role_id))
            continue;

        if (throw_if_denied)
        {
            auto role_name = get_name_function(role_id, i);
            if (!role_name)
                role_name = "ID {" + toString(role_id) + "}";

            if (info->enabled_roles.count(role_id))
                show_error(ErrorCodes::ACCESS_DENIED,
                           "Not enough privileges. "
                           "Role {} is granted, but without ADMIN option. "
                           "To execute this query, it's necessary to have the role {} granted with ADMIN option.",
                           backQuote(*role_name), backQuoteIfNeed(*role_name));
            else
                show_error(ErrorCodes::ACCESS_DENIED, "Not enough privileges. "
                           "To execute this query, it's necessary to have the role {} granted with ADMIN option.",
                           backQuoteIfNeed(*role_name));
        }

        return false;
    }

    return true;
}

template <bool throw_if_denied>
bool ContextAccess::checkAdminOptionImpl(const ContextPtr & context, const UUID & role_id) const
{
    return checkAdminOptionImplHelper<throw_if_denied>(context, to_array(role_id), [this](const UUID & id, size_t) { return access_control->tryReadName(id); });
}

template <bool throw_if_denied>
bool ContextAccess::checkAdminOptionImpl(const ContextPtr & context, const UUID & role_id, const String & role_name) const
{
    return checkAdminOptionImplHelper<throw_if_denied>(context, to_array(role_id), [&role_name](const UUID &, size_t) { return std::optional<String>{role_name}; });
}

template <bool throw_if_denied>
bool ContextAccess::checkAdminOptionImpl(const ContextPtr & context, const UUID & role_id, const std::unordered_map<UUID, String> & names_of_roles) const
{
    return checkAdminOptionImplHelper<throw_if_denied>(context, to_array(role_id), [&names_of_roles](const UUID & id, size_t) { auto it = names_of_roles.find(id); return (it != names_of_roles.end()) ? it->second : std::optional<String>{}; });
}

template <bool throw_if_denied>
bool ContextAccess::checkAdminOptionImpl(const ContextPtr & context, const std::vector<UUID> & role_ids) const
{
    return checkAdminOptionImplHelper<throw_if_denied>(context, role_ids, [this](const UUID & id, size_t) { return access_control->tryReadName(id); });
}

template <bool throw_if_denied>
bool ContextAccess::checkAdminOptionImpl(const ContextPtr & context, const std::vector<UUID> & role_ids, const Strings & names_of_roles) const
{
    return checkAdminOptionImplHelper<throw_if_denied>(context, role_ids, [&names_of_roles](const UUID &, size_t i) { return std::optional<String>{names_of_roles[i]}; });
}

template <bool throw_if_denied>
bool ContextAccess::checkAdminOptionImpl(const ContextPtr & context, const std::vector<UUID> & role_ids, const std::unordered_map<UUID, String> & names_of_roles) const
{
    return checkAdminOptionImplHelper<throw_if_denied>(context, role_ids, [&names_of_roles](const UUID & id, size_t) { auto it = names_of_roles.find(id); return (it != names_of_roles.end()) ? it->second : std::optional<String>{}; });
}

bool ContextAccess::hasAdminOption(const ContextPtr & context, const UUID & role_id) const { return checkAdminOptionImpl<false>(context, role_id); }
bool ContextAccess::hasAdminOption(const ContextPtr & context, const UUID & role_id, const String & role_name) const { return checkAdminOptionImpl<false>(context, role_id, role_name); }
bool ContextAccess::hasAdminOption(const ContextPtr & context, const UUID & role_id, const std::unordered_map<UUID, String> & names_of_roles) const { return checkAdminOptionImpl<false>(context, role_id, names_of_roles); }
bool ContextAccess::hasAdminOption(const ContextPtr & context, const std::vector<UUID> & role_ids) const { return checkAdminOptionImpl<false>(context, role_ids); }
bool ContextAccess::hasAdminOption(const ContextPtr & context, const std::vector<UUID> & role_ids, const Strings & names_of_roles) const { return checkAdminOptionImpl<false>(context, role_ids, names_of_roles); }
bool ContextAccess::hasAdminOption(const ContextPtr & context, const std::vector<UUID> & role_ids, const std::unordered_map<UUID, String> & names_of_roles) const { return checkAdminOptionImpl<false>(context, role_ids, names_of_roles); }

void ContextAccess::checkAdminOption(const ContextPtr & context, const UUID & role_id) const { checkAdminOptionImpl<true>(context, role_id); }
void ContextAccess::checkAdminOption(const ContextPtr & context, const UUID & role_id, const String & role_name) const { checkAdminOptionImpl<true>(context, role_id, role_name); }
void ContextAccess::checkAdminOption(const ContextPtr & context, const UUID & role_id, const std::unordered_map<UUID, String> & names_of_roles) const { checkAdminOptionImpl<true>(context, role_id, names_of_roles); }
void ContextAccess::checkAdminOption(const ContextPtr & context, const std::vector<UUID> & role_ids) const { checkAdminOptionImpl<true>(context, role_ids); }
void ContextAccess::checkAdminOption(const ContextPtr & context, const std::vector<UUID> & role_ids, const Strings & names_of_roles) const { checkAdminOptionImpl<true>(context, role_ids, names_of_roles); }
void ContextAccess::checkAdminOption(const ContextPtr & context, const std::vector<UUID> & role_ids, const std::unordered_map<UUID, String> & names_of_roles) const { checkAdminOptionImpl<true>(context, role_ids, names_of_roles); }


void ContextAccess::checkGranteeIsAllowed(const UUID & grantee_id, const IAccessEntity & grantee) const
{
    if (params.full_access)
        return;

    auto current_user = getUser();
    if (!current_user->grantees.match(grantee_id))
        throw Exception(ErrorCodes::ACCESS_DENIED, "{} is not allowed as grantee", grantee.formatTypeWithName());
}

void ContextAccess::checkGranteesAreAllowed(const std::vector<UUID> & grantee_ids) const
{
    if (params.full_access)
        return;

    auto current_user = getUser();
    if (current_user->grantees == RolesOrUsersSet::AllTag{})
        return;

    for (const auto & id : grantee_ids)
    {
        auto entity = access_control->tryRead(id);
        if (auto role_entity = typeid_cast<RolePtr>(entity))
            checkGranteeIsAllowed(id, *role_entity);
        else if (auto user_entity = typeid_cast<UserPtr>(entity))
            checkGranteeIsAllowed(id, *user_entity);
    }
}

void ContextAccess::checkCanAdministerDefaultRoles() const
{
    /// A session whose access rights are limited by the GRANTS clause of an authentication method cannot
    /// administer roles (see the fail-close guard in checkAccessImplHelper). Changing which roles are
    /// activated by default for a user (SET DEFAULT ROLE / ALTER USER ... DEFAULT ROLE) is role
    /// administration, but it is authorized with plain ALTER_USER and so is not covered by that guard,
    /// so it has to be rejected here explicitly.
    if (params.authentication_grants)
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "The current session is authenticated with a method which limits the access rights with the GRANTS clause, "
            "and such sessions cannot administer roles");
}

void ContextAccess::checkCanChangeGrants() const
{
    if (params.full_access)
        return;
    if (params.readonly)
        throw Exception(ErrorCodes::READONLY, "{}: Cannot change grants in readonly mode.", getUserName());
}

bool ContextAccess::isRemoteSource(AccessTypeObjects::Source source)
{
    using Source = AccessTypeObjects::Source;
    return source != Source::FILE && source != Source::SQLITE && source != Source::DISK;
}

String ContextAccess::getReasonsRemoteSourcesAreRestricted() const
{
    if (params.full_access || !access_control->doRemoteSourcesRequireAuthenticatedLocalAccess())
        return {};
    if (getUserName() == user_always_allowed_to_use_remote_sources)
        return {};
    return access_control->getReasonsRemoteSourcesAreRestricted();
}

void ContextAccess::checkRemoteSourcesAllowed() const
{
    if (const String reasons = getReasonsRemoteSourcesAreRestricted(); !reasons.empty())
        throw Exception(ErrorCodes::ACCESS_DENIED, remote_sources_are_restricted_message, getUserName(), reasons);
}

void ContextAccess::checkRemoteSourcesAllowed(const AccessRightsElements & elements) const
{
    for (const auto & element : elements)
    {
        /// Only a global element with a parameter names a source or a table engine.
        if (!element.isGlobalWithParameter())
            continue;
        for (const auto & [parameter_type, flags] : element.access_flags.splitIntoParameterTypes())
        {
            if (isAccessToRemoteSource(parameter_type, element.parameter))
            {
                checkRemoteSourcesAllowed();
                return;
            }
        }
    }
}

bool ContextAccess::isGrantedByFilter(const AccessFlags & flags, std::string_view parameter, std::string_view to_check_by_filter) const
{
    if (to_check_by_filter.empty())
        return false;

    auto access_rights = getAccessRights();
    auto filters = access_rights->getFilters(parameter);
    for (const auto & filter : filters)
    {
        if (re2::RE2::FullMatch(to_check_by_filter, filter.path) && filter.access_flags.contains(flags))
            return true;
    }
    return false;
}

bool ContextAccess::isSelectGrantedWithoutPublicSystemTables(std::string_view table, const Strings & columns) const
{
    if (params.full_access)
        return true;

    /// Then `addImplicitAccessRights` grants the whole `system` database, not only `always_accessible_tables`.
    if (!access_control->doesSelectFromSystemDatabaseRequireGrant() && !params.authentication_grants)
        return true;

    return getAccessRights()->isGranted(AccessType::SELECT, DatabaseCatalog::SYSTEM_DATABASE, table, columns);
}

bool ContextAccess::isGrantedWithFilter(const ContextPtr & context, const AccessFlags & flags, std::string_view parameter, std::string_view to_check_by_filter) const
{
    if (isGranted(context, flags, parameter))
        return true;

    /// A grant with a filter is not seen by `isGranted`, so the restriction of remote sources is applied here.
    return isGrantedByFilter(flags, parameter, to_check_by_filter)
        && !(isAccessToRemoteSource(flags.getParameterType(), parameter) && !getReasonsRemoteSourcesAreRestricted().empty());
}

void ContextAccess::checkAccessWithFilter(const ContextPtr & context, const AccessFlags & flags, std::string_view parameter, std::string_view to_check_by_filter) const
{
    if (isGranted(context, flags, parameter))
        return;

    if (isGrantedByFilter(flags, parameter, to_check_by_filter))
    {
        /// The same as in `isGrantedWithFilter`.
        if (isAccessToRemoteSource(flags.getParameterType(), parameter))
            checkRemoteSourcesAllowed();
        return;
    }

    /// Not granted: let the regular check produce the exception with a proper message.
    checkAccess(context, flags, parameter);
}


std::shared_ptr<const ContextAccessWrapper> ContextAccessWrapper::fromContext(const ContextPtr & context)
{
    return context->getAccess();
}

void ContextAccessWrapper::checkAnyAccessToTable(std::string_view database, std::string_view table) const
{
    if (!getAccessRightsWithImplicit()->isGranted(AccessType::SHOW_TABLES, database, table))
        checkAccess(AccessType::SELECT, database, table);
}


}
