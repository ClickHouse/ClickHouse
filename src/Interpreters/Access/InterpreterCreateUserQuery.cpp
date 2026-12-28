#include "config.h"

#include <Access/AuthenticationData.h>
#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/Access/InterpreterCreateUserQuery.h>

#include <Access/AccessControl.h>
#include <Access/Common/AccessFlags.h>
#include <Access/ContextAccess.h>
#include <Access/ReplicatedAccessStorage.h>
#include <Access/Role.h>
#include <Access/User.h>
#include <Common/logger_useful.h>
#include <Core/ServerSettings.h>
#include <Interpreters/Access/InterpreterSetRoleQuery.h>
#include <Interpreters/Access/getValidUntilFromAST.h>
#include <Interpreters/Context.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Interpreters/removeOnClusterClauseIfNeeded.h>
#include <Parsers/ASTDatabaseOrNone.h>
#include <Parsers/ASTLiteral.h>
#include <Parsers/Access/ASTAuthenticationData.h>
#include <Parsers/Access/ASTCreateUserQuery.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <Parsers/Access/ASTUserNameWithHost.h>
#include <algorithm>


namespace DB
{
namespace ServerSetting
{
    extern const ServerSettingsUInt64 max_authentication_methods_per_user;
}

namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
}
namespace
{
    void updateUserFromQueryImpl(
        User & user,
        const ASTCreateUserQuery & query,
        const std::vector<AuthenticationData> & authentication_methods,
        const boost::intrusive_ptr<ASTUserNameWithHost> & override_name,
        const std::optional<RolesOrUsersSet> & override_roles,
        const std::optional<RolesOrUsersSet> & override_default_roles,
        const std::optional<AlterSettingsProfileElements> & override_settings,
        const std::optional<RolesOrUsersSet> & override_grantees,
        const std::optional<time_t> & global_valid_until,
        bool reset_authentication_methods,
        bool replace_authentication_methods,
        time_t current_time,
        bool allow_implicit_no_password,
        bool allow_no_password,
        bool allow_plaintext_password,
        std::size_t max_number_of_authentication_methods)
    {
        if (override_name)
            user.setName(override_name->toString());
        else if (query.new_name)
            user.setName(query.new_name->toString());
        else if (query.names->size() == 1)
            user.setName(query.names->toStrings().at(0));

        if (!query.attach && !query.alter && authentication_methods.empty() && !allow_implicit_no_password)
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Authentication type NO_PASSWORD must "
                            "be explicitly specified, check the setting allow_implicit_no_password "
                            "in the server configuration");

        // if user does not have an authentication method and it has not been specified in the query,
        // add a default one
        if (user.authentication_methods.empty() && authentication_methods.empty())
        {
            user.authentication_methods.emplace_back();
        }

        // 1. an IDENTIFIED WITH will drop existing authentication methods in favor of new ones.
        if (replace_authentication_methods)
        {
            user.authentication_methods.clear();
        }

        // drop existing ones and keep the most recent
        if (reset_authentication_methods)
        {
            auto backup_authentication_method = user.authentication_methods.back();
            user.authentication_methods.clear();
            user.authentication_methods.emplace_back(backup_authentication_method);
        }

        /// A user-level `VALID UNTIL`/`VALID FOR` clause applies to every method the user already has, and
        /// it is applied here, before the expired methods are dropped below: extending the deadline of a
        /// user whose credentials have already lapsed keeps working, and only the methods that are still
        /// expired afterwards are removed. The methods added by this statement are not in the list yet;
        /// they get the deadline in the loop further down, which has to skip those carrying their own
        /// more specific clause.
        if (global_valid_until)
        {
            for (auto & authentication_method : user.authentication_methods)
                authentication_method.setValidUntil(*global_valid_until);
        }

        /// An expired authentication method can never accept a credential again - the deadline is in the
        /// past and time only moves forward - so holding on to it serves no purpose: it just occupies a
        /// slot in `max_authentication_methods_per_user` and clutters `SHOW CREATE USER`. Every write to
        /// the user therefore drops the expired methods, which is what makes rotating short-lived
        /// credentials work: `ALTER USER ... ADD IDENTIFIED WITH ... VALID UNTIL ...` can be issued
        /// indefinitely without the dead credentials piling up against the limit, and without arranging a
        /// window in which only one credential is valid so that `IDENTIFIED WITH` or `RESET AUTHENTICATION
        /// METHODS TO NEW` would not drop one that is still in use.
        ///
        /// Two deliberate restrictions:
        ///
        /// - Only the methods the user already had are considered. `CREATE`/`ALTER USER ... VALID UNTIL
        ///   <past date>` (and `VALID FOR` a negative interval) is a documented way to write a credential
        ///   that is already expired, so a method this very statement adds is kept.
        /// - The list is never emptied. An empty `authentication_methods` is formatted as an `ATTACH USER`
        ///   query with no `IDENTIFIED` clause (see `InterpreterShowCreateAccessEntityQuery`), which this
        ///   function reads back as the default `no_password` - so pruning a user whose every method is
        ///   expired would silently turn it into a password-less user on the next reload. Such a user keeps
        ///   its expired methods and simply cannot authenticate, which is the fail-closed state it is
        ///   already in.
        ///
        /// Loading a stored definition (`ATTACH USER`, from `AccessEntityIO::deserializeAccessEntity` - local
        /// disk, replicated storage, backups) never prunes: only a real write decides what is dropped, so the
        /// same stored definition always materializes the same way on every node and after every restart.
        /// The stored methods arrive there as the statement's own methods, which the first restriction
        /// already keeps, but the explicit check does not depend on that.
        auto is_expired = [current_time](const AuthenticationData & authentication_method)
        {
            const time_t valid_until = authentication_method.getValidUntil();
            return (valid_until != 0) && (current_time > valid_until);
        };

        size_t num_authentication_methods_left = authentication_methods.size();
        for (const auto & authentication_method : user.authentication_methods)
            num_authentication_methods_left += !is_expired(authentication_method);

        if (!query.attach && num_authentication_methods_left != 0)
            std::erase_if(user.authentication_methods, is_expired);

        for (size_t i = 0; i < authentication_methods.size(); ++i)
        {
            auto authentication_method = authentication_methods[i];

            /// A method's own `VALID UNTIL`/`VALID FOR` clause takes precedence over the user-level one.
            if (global_valid_until && !query.authentication_methods[i]->valid_until)
                authentication_method.setValidUntil(*global_valid_until);

            /// Replace a method the user already has instead of adding a copy, moving it to the end of the list:
            /// `RESET AUTHENTICATION METHODS TO NEW` keeps the last one.
            std::erase(user.authentication_methods, authentication_method);
            user.authentication_methods.emplace_back(std::move(authentication_method));
        }

        // max_number_of_authentication_methods == 0 means unlimited
        if (!authentication_methods.empty() && max_number_of_authentication_methods != 0)
        {
            // we only check if user exceeds the allowed quantity of authentication methods in case the create/alter query includes
            // authentication information. Otherwise, we can bypass this check to avoid blocking non-authentication related alters.

            // Count each SSH key individually toward the limit, so the same set of keys counts equally whether
            // written as one `ssh_key` method with several keys (`ssh_key BY KEY k1 TYPE t1, KEY k2 TYPE t2`)
            // or as several `ssh_key` methods (`ssh_key BY KEY k1 TYPE t1, ssh_key BY KEY k2 TYPE t2`).
            auto count_methods = [](const std::vector<AuthenticationData> & methods)
            {
#if USE_SSH
                size_t count = 0;
                for (const auto & method : methods)
                    count += method.getType() == AuthenticationType::SSH_KEY ? method.getSSHKeys().size() : 1;
                return count;
#else
                return methods.size();
#endif
            };

            auto number_of_authentication_methods = count_methods(user.authentication_methods);
            if (number_of_authentication_methods > max_number_of_authentication_methods)
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "User can not be created/updated because it exceeds the allowed quantity of authentication methods per user. "
                                "Check the `max_authentication_methods_per_user` setting");
            }
        }

        bool has_no_password_authentication_method = false;

        for (const auto & authentication_method : user.authentication_methods)
        {
            if (authentication_method.getType() == AuthenticationType::NO_PASSWORD)
            {
                has_no_password_authentication_method = true;
            }
        }

        if (has_no_password_authentication_method && user.authentication_methods.size() > 1)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "Authentication method 'no_password' cannot co-exist with other authentication methods");
        }

        /// `CREATE` validates all the methods the user ends up with, including the implicit default one.
        /// `ALTER` validates only the methods introduced by the query: methods the user already has may have been
        /// set up while their type was still allowed, and must not block unrelated alters.
        const auto & authentication_methods_to_check = query.alter ? authentication_methods : user.authentication_methods;
        for (const auto & authentication_method : authentication_methods_to_check)
        {
            auto auth_type = authentication_method.getType();
            if (((auth_type == AuthenticationType::NO_PASSWORD) && !allow_no_password) ||
                ((auth_type == AuthenticationType::PLAINTEXT_PASSWORD)  && !allow_plaintext_password))
            {
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Authentication type {} is not allowed, check the setting allow_{} in the server configuration",
                                toString(auth_type),
                                AuthenticationTypeInfo::get(auth_type).name);
            }
        }

        if (override_name && !override_name->getHostPattern().empty())
        {
            user.allowed_client_hosts = AllowedClientHosts{};
            user.allowed_client_hosts.addLikePattern(override_name->getHostPattern());
        }
        else if (query.hosts)
            user.allowed_client_hosts = *query.hosts;

        if (query.remove_hosts)
            user.allowed_client_hosts.remove(*query.remove_hosts);
        if (query.add_hosts)
            user.allowed_client_hosts.add(*query.add_hosts);

        auto grant_roles = [&](const RolesOrUsersSet & roles_, bool as_default_role_)
        {
            if (as_default_role_ && (query.alter || roles_.all))
                return;
            chassert(!query.alter && !roles_.all);
            user.granted_roles.grant(roles_.getMatchingIDs());
        };

        if (override_roles)
            grant_roles(*override_roles, /* as_default_role = */ false);
        else if (query.roles)
            grant_roles(*query.roles, /* as_default_role = */ false);
        else if (override_default_roles)
            grant_roles(*override_default_roles, /* as_default_role = */ true);
        else if (query.default_roles)
            grant_roles(*query.default_roles, /* as_default_role = */ true);

        auto set_default_roles = [&](const RolesOrUsersSet & roles_)
        {
            InterpreterSetRoleQuery::updateUserSetDefaultRoles(user, roles_);
        };

        if (override_default_roles)
            set_default_roles(*override_default_roles);
        else if (query.default_roles)
            set_default_roles(*query.default_roles);

        if (query.default_database)
            user.default_database = query.default_database->database_name;

        if (override_settings)
            user.settings.applyChanges(*override_settings);
        else if (query.alter_settings)
            user.settings.applyChanges(AlterSettingsProfileElements{*query.alter_settings});
        else if (query.settings)
            user.settings.applyChanges(AlterSettingsProfileElements{*query.settings});

        if (override_grantees)
            user.grantees = *override_grantees;
        else if (query.grantees)
            user.grantees = *query.grantees;
    }

    /// Whether the statement does nothing but add authentication methods to the user who runs it, which is
    /// what `CREATE TOKEN` desugars to. Such a statement is authorized by the `CREATE TOKEN` privilege in
    /// addition to `ALTER USER` on the user itself, so that a user can issue tokens for its own account
    /// without being able to administer accounts. Every other clause of `ALTER USER` - renaming, hosts,
    /// roles, settings, grantees, dropping or replacing the existing authentication methods - keeps
    /// requiring `ALTER USER`, so the privilege cannot be used to reconfigure the account in any other way.
    bool isSelfServiceAuthenticationMethodAddition(const ASTCreateUserQuery & query, const String & current_user_name)
    {
        if (!query.alter || !query.add_identified_with || query.authentication_methods.empty())
            return false;

        /// `ADD IDENTIFIED` never replaces or resets the existing methods, but check it explicitly:
        /// dropping the credentials of an account is account administration, not token issuing.
        if (query.replace_authentication_methods || query.reset_authentication_methods_to_new)
            return false;

        /// The user-level `VALID UNTIL` (`global_valid_until`) is rejected because it re-dates the
        /// pre-existing authentication methods of the account too. A deadline which belongs to the added
        /// method itself lives in `ASTAuthenticationData::valid_until` and is what `CREATE TOKEN` uses.
        if (query.new_name || query.hosts || query.add_hosts || query.remove_hosts || query.roles || query.default_roles
            || query.settings || query.alter_settings || query.grantees || query.default_database || query.global_valid_until)
            return false;

        const auto names = query.names->toStrings();
        return (names.size() == 1) && (names.front() == current_user_name);
    }
}

BlockIO InterpreterCreateUserQuery::execute()
{
    const auto updated_query_ptr = removeOnClusterClauseIfNeeded(query_ptr, getContext());
    const auto & query = updated_query_ptr->as<const ASTCreateUserQuery &>();

    auto & access_control = getContext()->getAccessControl();
    auto access = getContext()->getAccess();

    /// A session whose access rights are limited by the GRANTS clause of an authentication method must not
    /// mint credentials for an existing user. The GRANTS clause of a new authentication method is intersected
    /// at login with the *user's* full access rights, not with the limit of the session which created the
    /// method, so such a session could otherwise issue itself a token wider than itself. Deny it (fail-close),
    /// as with role administration. `CREATE USER` is not affected: a newly created user has no access rights,
    /// so a limit placed on its authentication methods cannot hand out more than nothing.
    if (query.alter && !query.authentication_methods.empty() && access->getParams().authentication_grants)
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Not enough privileges. "
            "The current session is authenticated with a method which limits the access rights with the GRANTS clause, "
            "and such sessions cannot add authentication methods to an existing user");

    const bool self_service_authentication_method_addition
        = isSelfServiceAuthenticationMethodAddition(query, getContext()->getUserName());

    /// `CREATE USER OR REPLACE` overwrites an existing user - its authentication methods, its granted
    /// roles and its settings - so it is a drop followed by a create and requires the privileges of both.
    /// With `CREATE USER` alone its holder could reset the password of any user, including a privileged
    /// one, and then log in as that user. `DROP USER` is required whether or not the user currently
    /// exists, mirroring `REPLACE TABLE`, so that the check does not reveal which users exist either.
    AccessFlags required_access = query.alter ? AccessType::ALTER_USER : AccessType::CREATE_USER;
    if (query.or_replace)
        required_access |= AccessType::DROP_USER;

    for (const auto & name : query.names->toStrings())
    {
        /// `CREATE TOKEN` is an alternative to `ALTER USER` here, not an addition to it: check it only when
        /// `ALTER USER` is missing, so that the error message of an unprivileged user names the privilege
        /// which is actually meant for this statement.
        if (self_service_authentication_method_addition && !access->isGranted(AccessType::ALTER_USER, name))
            access->checkAccess(AccessType::CREATE_TOKEN);
        else
            access->checkAccess(required_access, name);
    }

    if (query.new_name && !query.alter)
        access->checkAccess(AccessType::CREATE_USER, query.new_name->toString());

    bool implicit_no_password_allowed = access_control.isImplicitNoPasswordAllowed();
    bool no_password_allowed = access_control.isNoPasswordAllowed();
    bool plaintext_password_allowed = access_control.isPlaintextPasswordAllowed();

    /// Capture one reference time for the whole statement, so every `VALID FOR <interval>` clause (the
    /// global one and each per-authentication one) resolves against the same `now`. Otherwise each
    /// clause would take its own `CLOCK_REALTIME` sample while methods are built one by one (interleaved
    /// with e.g. bcrypt hashing), and two identical `VALID FOR INTERVAL 1 DAY` clauses could end up with
    /// slightly different deadlines.
    const time_t valid_for_base_time = getCurrentTime();

    /// An attach query holds the stable storage representation emitted by
    /// `AuthenticationData::toAST(true)`, e.g. a numeric Unix timestamp for dates past 2286, which must
    /// use the same no-context parsing path as access-entity deserialization. `ATTACH USER` is not part
    /// of the client SQL grammar (only `ParserAttachAccessEntity` parses it, and its result goes through
    /// `updateUserFromQuery`, not here), so this only matters for an internally constructed attach AST;
    /// still, both paths must agree. Ordinary `CREATE`/`ALTER USER` statements evaluate their
    /// expressions against the query context.
    const ContextPtr valid_until_context = query.attach ? nullptr : getContext();

    std::vector<AuthenticationData> authentication_methods;
    if (!query.authentication_methods.empty())
    {
        for (const auto & authentication_method_ast : query.authentication_methods)
        {
            authentication_methods.push_back(AuthenticationData::fromAST(*authentication_method_ast, valid_until_context, !query.attach, valid_for_base_time));
        }
    }

    std::optional<time_t> global_valid_until;
    if (query.global_valid_until)
        global_valid_until = getValidUntilFromAST(query.global_valid_until, valid_until_context, query.global_valid_until_is_interval, valid_for_base_time);

    /// Checks the admin option before the names are resolved if some of the roles are not visible to the current user,
    /// so that the error does not tell whether they exist.
    auto check_admin_option_for_hidden_roles = [&](const ASTRolesOrUsersSet & roles)
    {
        if (!std::ranges::all_of(roles.getNamesToResolve(), [&](const String & name) { return access->isRoleVisible(name); }))
            access->checkAdminOptionByNames(roles.getNamesWithoutExcept());
    };

    std::optional<RolesOrUsersSet> roles_from_query;
    if (query.roles)
    {
        check_admin_option_for_hidden_roles(*query.roles);
        roles_from_query = RolesOrUsersSet{*query.roles, access_control};
        chassert(!query.alter && !roles_from_query->all);
        for (const UUID & role : roles_from_query->getMatchingIDs())
            access->checkAdminOption(role);
    }

    std::optional<RolesOrUsersSet> default_roles_from_query;
    if (query.default_roles)
    {
        /// Changing which roles activate by default for a user is role administration, which a session
        /// limited by an authentication method's GRANTS clause must not do (the ALTER path is otherwise
        /// authorized with plain ALTER_USER and does not go through the admin-option check below).
        access->checkCanAdministerDefaultRoles();
        if (!query.alter && !query.default_roles->all)
            check_admin_option_for_hidden_roles(*query.default_roles);
        default_roles_from_query = RolesOrUsersSet{*query.default_roles, access_control};
        if (!query.alter && !default_roles_from_query->all)
        {
            for (const UUID & role : default_roles_from_query->getMatchingIDs())
                access->checkAdminOption(role);
        }
    }

    std::optional<AlterSettingsProfileElements> settings_from_query;
    if (query.alter_settings)
        settings_from_query = AlterSettingsProfileElements{*query.alter_settings, access_control};
    else if (query.settings)
        settings_from_query = AlterSettingsProfileElements{*query.settings, access_control};

    if (settings_from_query && !query.attach)
        getContext()->checkSettingsConstraints(*settings_from_query, SettingSource::USER);

    if (!query.cluster.empty())
    {
        /// The deadline of a `VALID FOR <interval>` or `VALID UNTIL <datetime>` clause is resolved on the
        /// initiator, but when the query is distributed `ON CLUSTER` the AST *text* is what reaches every
        /// replica. A `VALID FOR <interval>` clause would be re-evaluated as `now + interval` against each
        /// replica's own clock; a `VALID UNTIL` clause with a bare, time-zone-less literal (for example
        /// `'2035-01-01 00:00:00'`) would be parsed in each replica's own default time zone. Either way the
        /// stored `valid_until` could diverge across a cluster whose nodes run in different time zones. To
        /// keep the deadline identical everywhere, we resolve every deadline once here (on the initiator)
        /// and rewrite the AST to an absolute, explicit-`UTC` `VALID UNTIL` literal before distributing it.
        auto cluster_query_ptr = updated_query_ptr->clone();
        auto & cluster_query = cluster_query_ptr->as<ASTCreateUserQuery &>();

        /// Bind bare-table grants of the authentication methods (e.g. `GRANTS (SELECT ON t1)`) to the current
        /// database of the initiator before shipping the query, so that every node persists the same limit.
        /// `AddDefaultDatabaseVisitor` does not rewrite `ASTAuthenticationData::grants` (they are stored outside
        /// the AST children), and the current database of a DDL worker is not the initiator's, so otherwise each
        /// node would rebind bare-table grants to a different database.
        for (auto & authentication_method_ast : cluster_query.authentication_methods)
            authentication_method_ast->grants.replaceEmptyDatabase(getContext()->getCurrentDatabase());

        auto rewrite_deadline = [](IAST & owner, ASTPtr & valid_until, bool & is_interval, time_t deadline)
        {
            /// No clause to canonicalize, or the deadline is the `VALID UNTIL 'infinity'` sentinel
            /// (`0` == "no expiration"), which is time-zone independent and is left untouched.
            if (!valid_until || deadline == 0)
                return;

            /// The explicit `UTC` suffix in the literal makes every replica parse the resulting
            /// `VALID UNTIL` string to the same instant. Without the zone, a bare `'2026-07-14 12:00:00'`
            /// would be interpreted in each replica's own default time zone and the stored `valid_until`
            /// would diverge on mixed-time-zone clusters. The clause subtree is registered in the owner's
            /// `children`, so it is replaced there too (not just the member pointer).
            owner.setOrReplace(valid_until, make_intrusive<ASTLiteral>(formatValidUntilInUTC(deadline)));
            is_interval = false;
        };

        rewrite_deadline(cluster_query, cluster_query.global_valid_until, cluster_query.global_valid_until_is_interval, global_valid_until.value_or(0));

        for (size_t i = 0; i < cluster_query.authentication_methods.size(); ++i)
        {
            auto & method = *cluster_query.authentication_methods[i];
            rewrite_deadline(method, method.valid_until, method.valid_until_is_interval, authentication_methods[i].getValidUntil());
        }

        if (cluster_query.grantees)
            cluster_query.grantees->replaceCurrentUserTag(getContext()->getUserName());

        return executeDDLQueryOnCluster(cluster_query_ptr, getContext());
    }

    /// A DDL worker executes a distributed query without a user unless `distributed_ddl_use_initial_user_and_roles` is set.
    if (query.grantees && (query.grantees->current_user || query.grantees->except_current_user) && !getContext()->getUserID())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "GRANTEES CURRENT_USER requires a user in the current context");

    IAccessStorage * storage = &access_control;
    MultipleAccessStorage::StoragePtr storage_ptr;

    if (!query.storage_name.empty())
    {
        storage_ptr = access_control.getStorageByName(query.storage_name);
        storage = storage_ptr.get();
    }

    Strings names = query.names->toStrings();
    if (query.alter)
    {
        std::optional<RolesOrUsersSet> grantees_from_query;
        if (query.grantees)
            grantees_from_query = RolesOrUsersSet{*query.grantees, access_control, getContext()->getUserID()};

        auto update_func = [&](const AccessEntityPtr & entity, const UUID &) -> AccessEntityPtr
        {
            auto updated_user = typeid_cast<std::shared_ptr<User>>(entity->clone());
            updateUserFromQueryImpl(
                *updated_user, query, authentication_methods, {}, roles_from_query, default_roles_from_query, settings_from_query, grantees_from_query,
                global_valid_until, query.reset_authentication_methods_to_new, query.replace_authentication_methods,
                valid_for_base_time,
                implicit_no_password_allowed, no_password_allowed,
                plaintext_password_allowed, getContext()->getServerSettings()[ServerSetting::max_authentication_methods_per_user]);
            return updated_user;
        };

        auto ids = query.if_exists ? storage->find<User>(names) : storage->getIDs<User>(names);
        getContext()->checkSettingsConstraintsForOverwrite(ids, update_func);
        if (query.if_exists)
            access_control.tryUpdate(ids, update_func);
        else
            access_control.update(ids, update_func);
    }
    else
    {
        std::vector<AccessEntityPtr> new_users;
        for (const auto & name : *query.names)
        {
            auto new_user = std::make_shared<User>();
            const auto & name_with_host = boost::static_pointer_cast<ASTUserNameWithHost>(name);
            updateUserFromQueryImpl(
                *new_user, query, authentication_methods, name_with_host, roles_from_query, default_roles_from_query, settings_from_query, RolesOrUsersSet::AllTag{},
                global_valid_until, query.reset_authentication_methods_to_new, query.replace_authentication_methods,
                valid_for_base_time,
                implicit_no_password_allowed, no_password_allowed,
                plaintext_password_allowed, getContext()->getServerSettings()[ServerSetting::max_authentication_methods_per_user]);
            new_users.emplace_back(std::move(new_user));
        }

        if (query.grantees)
            RolesOrUsersSet::throwIfAmbiguousNames(*query.grantees, access_control, names);

        /// `GRANTEES` can name the users being created, so it is resolved after the insertion.
        /// Check the other names here, otherwise an unknown name leaves the users created.
        if (query.grantees && !query.grantees->id_mode)
        {
            for (const auto & grantee_names : {query.grantees->names, query.grantees->except_names})
            {
                if (!grantee_names)
                    continue;
                for (const auto & grantee_name : grantee_names->toStrings())
                {
                    if (std::find(names.begin(), names.end(), grantee_name) == names.end() && !access_control.find<User>(grantee_name))
                        access_control.getID<Role>(grantee_name);
                }
            }
        }

        std::vector<UUID> ids;
        if (query.or_replace)
            getContext()->checkSettingsConstraintsForOverwrite(new_users, query.storage_name);

        if (!query.storage_name.empty())
            ids = access_control.insertInto(query.storage_name, new_users, query.or_replace, !query.if_not_exists);
        else if (query.if_not_exists)
            ids = access_control.tryInsert(new_users);
        else if (query.or_replace)
            ids = access_control.insertOrReplace(new_users);
        else
            ids = access_control.insert(new_users);

        if (query.grantees)
        {
            RolesOrUsersSet grantees_from_query = RolesOrUsersSet{*query.grantees, access_control, getContext()->getUserID()};
            access_control.update(ids, [&](const AccessEntityPtr & entity, const UUID &) -> AccessEntityPtr
            {
                auto updated_user = typeid_cast<std::shared_ptr<User>>(entity->clone());
                updated_user->grantees = grantees_from_query;
                return updated_user;
            });
        }
    }

    return {};
}


void InterpreterCreateUserQuery::updateUserFromQuery(
    User & user,
    const ASTCreateUserQuery & query,
    bool allow_no_password,
    bool allow_plaintext_password,
    std::size_t max_number_of_authentication_methods)
{
    std::vector<AuthenticationData> authentication_methods;
    if (!query.authentication_methods.empty())
    {
        for (const auto & authentication_method_ast : query.authentication_methods)
        {
            authentication_methods.emplace_back(AuthenticationData::fromAST(*authentication_method_ast, {}, !query.attach));
        }
    }

    std::optional<time_t> global_valid_until;
    if (query.global_valid_until)
        global_valid_until = getValidUntilFromAST(query.global_valid_until, {}, query.global_valid_until_is_interval);

    updateUserFromQueryImpl(
        user,
        query,
        authentication_methods,
        {},
        {},
        {},
        {},
        {},
        global_valid_until,
        query.reset_authentication_methods_to_new,
        query.replace_authentication_methods,
        getCurrentTime(),
        allow_no_password,
        allow_plaintext_password,
        true,
        max_number_of_authentication_methods);
}

void registerInterpreterCreateUserQuery(InterpreterFactory & factory);
void registerInterpreterCreateUserQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterCreateUserQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterCreateUserQuery", create_fn);
}

}
