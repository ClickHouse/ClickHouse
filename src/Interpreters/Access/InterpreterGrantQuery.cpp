#include <Interpreters/InterpreterFactory.h>
#include <Interpreters/Access/InterpreterGrantQuery.h>
#include <Parsers/Access/ASTGrantQuery.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <Access/AccessControl.h>
#include <Access/ContextAccess.h>
#include <Access/Role.h>
#include <Access/RolesOrUsersSet.h>
#include <Access/User.h>
#include <Interpreters/Context.h>
#include <Interpreters/removeOnClusterClauseIfNeeded.h>
#include <Interpreters/QueryLog.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <Common/MapWithMemoryTracking.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/quoteString.h>
#include <algorithm>
#include <iterator>
#include <mutex>
#include <Storages/StorageFactory.h>

namespace DB
{
namespace ErrorCodes
{
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
    extern const int INVALID_GRANT;
    extern const int LOGICAL_ERROR;
}

namespace
{
    /// Extracts access rights elements which are going to be granted or revoked from a query.
    void collectAccessRightsElementsToGrantOrRevoke(
        const ASTGrantQuery & query,
        AccessRightsElements & elements_to_grant,
        AccessRightsElements & elements_to_revoke)
    {
        elements_to_grant.clear();
        elements_to_revoke.clear();

        if (query.is_revoke)
        {
            /// REVOKE
            elements_to_revoke = query.access_rights_elements;
        }
        else if (query.replace_access)
        {
            /// GRANT WITH REPLACE OPTION
            elements_to_grant = query.access_rights_elements;
            elements_to_revoke.emplace_back(AccessType::ALL);
        }
        else
        {
            /// GRANT
            elements_to_grant = query.access_rights_elements;
        }
    }

    /// Extracts roles which are going to be granted or revoked from a query.
    void collectRolesToGrantOrRevoke(
        const AccessControl & access_control,
        const ASTGrantQuery & query,
        std::vector<UUID> & roles_to_grant,
        RolesOrUsersSet & roles_to_revoke)
    {
        roles_to_grant.clear();
        roles_to_revoke.clear();

        RolesOrUsersSet roles_to_grant_or_revoke;
        if (query.roles)
            roles_to_grant_or_revoke = RolesOrUsersSet{*query.roles, access_control};

        if (query.is_revoke)
        {
            /// REVOKE
            roles_to_revoke = std::move(roles_to_grant_or_revoke);
        }
        else if (query.replace_granted_roles)
        {
            /// GRANT WITH REPLACE OPTION
            roles_to_grant = roles_to_grant_or_revoke.getMatchingIDs(access_control);
            roles_to_revoke = RolesOrUsersSet::AllTag{};
        }
        else
        {
            /// GRANT
            roles_to_grant = roles_to_grant_or_revoke.getMatchingIDs(access_control);
        }
    }

    /// Extracts roles which are going to be granted or revoked from a query.
    void collectRolesToGrantOrRevoke(
        const ASTGrantQuery & query,
        std::vector<UUID> & roles_to_grant,
        RolesOrUsersSet & roles_to_revoke)
    {
        roles_to_grant.clear();
        roles_to_revoke.clear();

        RolesOrUsersSet roles_to_grant_or_revoke;
        if (query.roles)
            roles_to_grant_or_revoke = RolesOrUsersSet{*query.roles};

        if (query.is_revoke)
        {
            /// REVOKE
            roles_to_revoke = std::move(roles_to_grant_or_revoke);
        }
        else if (query.replace_granted_roles)
        {
            /// GRANT WITH REPLACE OPTION
            roles_to_grant = roles_to_grant_or_revoke.getMatchingIDs();
            roles_to_revoke = RolesOrUsersSet::AllTag{};
        }
        else
        {
            /// GRANT
            roles_to_grant = roles_to_grant_or_revoke.getMatchingIDs();
        }
    }

    /// Checks what does not need the ids of the roles and the grantees, so that a name that the current user cannot see gets the same
    /// error whether it exists or not.
    void checkAccessBeforeResolvingNames(
        const ContextAccessWrapper & current_user_access,
        const ASTGrantQuery & query,
        const AccessRightsElements & elements_to_grant,
        const AccessRightsElements & elements_to_revoke)
    {
        /// `ALL` is every user and every role, and the checks after the names are resolved can name any of them.
        const bool can_see_all_grantees = !query.grantees->all
            || current_user_access.getAccessRightsWithImplicit()->isGranted(AccessType::SHOW_USERS | AccessType::SHOW_ROLES);

        const Strings roles_to_resolve = query.roles ? query.roles->getNamesToResolve() : Strings{};
        if (can_see_all_grantees
            && std::ranges::all_of(roles_to_resolve, [&](const String & name) { return current_user_access.isRoleVisible(name); })
            && std::ranges::all_of(query.grantees->getNamesToResolve(), [&](const String & name) { return current_user_access.isUserOrRoleVisible(name); }))
            return;

        const Strings role_names = query.roles ? query.roles->getNamesWithoutExcept() : Strings{};

        if (!query.current_grants)
            current_user_access.checkGrantOption(elements_to_grant);
        if (!query.is_revoke)
            current_user_access.checkAdminOptionByNames(role_names);

        /// Whoever can grant to anyone can find out if a user or a role exists by granting to that name, but a user with a list of
        /// `GRANTEES` cannot find out about the names outside it. `REVOKE` does not require the grant option for a right that the
        /// grantee does not have, so it is decided later, when the grantees are known.
        if (current_user_access.hasAnyGrantOrAdminOption())
        {
            if (!current_user_access.canGrantToAnyName())
            {
                /// `ALL` always throws here, see `can_see_all_grantees`.
                if (query.grantees->all)
                    current_user_access.checkAccess(AccessType::SHOW_USERS | AccessType::SHOW_ROLES);
                current_user_access.checkGranteesAreAllowedByNames(query.grantees->getNamesToResolve());

                Strings hidden_roles;
                std::ranges::copy_if(roles_to_resolve, std::back_inserter(hidden_roles), [&](const String & name) { return !current_user_access.isRoleVisible(name); });
                current_user_access.checkAdminOptionByNames(hidden_roles);
            }
            return;
        }

        current_user_access.checkCanChangeGrants();
        current_user_access.checkGrantOption(elements_to_revoke);
        current_user_access.checkAdminOptionByNames(role_names);

        /// The query requires nothing else, for example `GRANT USAGE` or `REVOKE ALL`. This always throws: with both rights every name is visible.
        current_user_access.checkAccess(AccessType::SHOW_USERS | AccessType::SHOW_ROLES);
    }

    /// Checks if the current user has enough access rights granted with grant option to grant or revoke specified access rights.
    void checkGrantOption(
        const AccessControl & access_control,
        const ContextAccessWrapper & current_user_access,
        const std::vector<UUID> & grantees_from_query,
        bool & need_check_grantees_are_allowed,
        const AccessRightsElements & elements_to_grant,
        AccessRightsElements & elements_to_revoke)
    {
        /// Check access rights which are going to be granted.
        /// To execute the command GRANT the current user needs to have the access granted with GRANT OPTION.
        current_user_access.checkGrantOption(elements_to_grant);

        if (current_user_access.hasGrantOption(elements_to_revoke))
        {
            /// Simple case: the current user has the grant option for all the access rights specified for REVOKE.
            return;
        }

        /// Special case for the command REVOKE: it's possible that the current user doesn't have
        /// the access granted with GRANT OPTION but it's still ok because the roles or users
        /// from whom the access rights will be revoked don't have the specified access granted either.
        ///
        /// For example, to execute
        /// GRANT ALL ON mydb.* TO role1
        /// REVOKE ALL ON *.* FROM role1
        /// the current user needs to have the grants only on the 'mydb' database.
        AccessRights all_granted_access;
        for (const auto & id : grantees_from_query)
        {
            auto entity = access_control.tryRead(id);
            if (auto role = typeid_cast<RolePtr>(entity))
            {
                if (need_check_grantees_are_allowed)
                    current_user_access.checkGranteeIsAllowed(id, *role);
                all_granted_access.makeUnion(role->access);
            }
            else if (auto user = typeid_cast<UserPtr>(entity))
            {
                if (need_check_grantees_are_allowed)
                    current_user_access.checkGranteeIsAllowed(id, *user);
                all_granted_access.makeUnion(user->access);
            }
        }

        need_check_grantees_are_allowed = false; /// already checked

        if (!elements_to_revoke.empty() && elements_to_revoke[0].is_partial_revoke)
            std::for_each(elements_to_revoke.begin(), elements_to_revoke.end(), [&](AccessRightsElement & element) { element.is_partial_revoke = false; });
        AccessRights access_to_revoke;
        access_to_revoke.grant(elements_to_revoke);
        access_to_revoke.makeIntersection(all_granted_access);

        /// Build more accurate list of elements to revoke, now we use an intersection of the initial list of elements to revoke
        /// and all the granted access rights to these grantees.
        bool grant_option = !elements_to_revoke.empty() && elements_to_revoke[0].grant_option;
        elements_to_revoke.clear();
        for (auto & element_to_revoke : access_to_revoke.getElements())
        {
            if (!element_to_revoke.is_partial_revoke && (element_to_revoke.grant_option || !grant_option))
                elements_to_revoke.emplace_back(std::move(element_to_revoke));
        }

        /// Additional check for REVOKE
        ///
        /// If user1 has the rights
        /// GRANT SELECT ON *.* TO user1;
        /// REVOKE SELECT ON system.* FROM user1;
        /// REVOKE SELECT ON mydb.* FROM user1;
        ///
        /// And user2 has the rights
        /// GRANT SELECT ON *.* TO user2;
        /// REVOKE SELECT ON system.* FROM user2;
        ///
        /// the query `REVOKE SELECT ON *.* FROM user1` executed by user2 should succeed.
        if (current_user_access.getAccessRightsWithImplicit()->containsWithGrantOption(access_to_revoke))
            return;

        /// Technically, this check always fails if `containsWithGrantOption` returns `false`. But we still call it to get a nice exception message.
        current_user_access.checkGrantOption(elements_to_revoke);
    }

    /// Checks if the current user has enough roles granted with admin option to grant or revoke specified roles.
    void checkAdminOption(
        const AccessControl & access_control,
        const ContextAccessWrapper & current_user_access,
        const std::vector<UUID> & grantees_from_query,
        bool & need_check_grantees_are_allowed,
        const std::vector<UUID> & roles_to_grant,
        RolesOrUsersSet & roles_to_revoke,
        bool admin_option)
    {
        /// Check roles which are going to be granted.
        /// To execute the command GRANT the current user needs to have the roles granted with ADMIN OPTION.
        current_user_access.checkAdminOption(roles_to_grant);

        /// Check roles which are going to be revoked.
        std::vector<UUID> roles_to_revoke_ids;
        if (!roles_to_revoke.all)
        {
            roles_to_revoke_ids = roles_to_revoke.getMatchingIDs();
            if (current_user_access.hasAdminOption(roles_to_revoke_ids))
            {
                /// Simple case: the current user has the admin option for all the roles specified for REVOKE.
                return;
            }
        }

        /// Special case for the command REVOKE: it's possible that the current user doesn't have the admin option
        /// for some of the specified roles but it's still ok because the roles or users from whom the roles will be
        /// revoked from don't have the specified roles granted either.
        ///
        /// For example, to execute
        /// GRANT role2 TO role1
        /// REVOKE ALL FROM role1
        /// the current user needs to have only 'role2' to be granted with admin option (not all the roles).
        GrantedRoles all_granted_roles;
        for (const auto & id : grantees_from_query)
        {
            auto entity = access_control.tryRead(id);
            if (auto role = typeid_cast<RolePtr>(entity))
            {
                if (need_check_grantees_are_allowed)
                    current_user_access.checkGranteeIsAllowed(id, *role);
                all_granted_roles.makeUnion(role->granted_roles);
            }
            else if (auto user = typeid_cast<UserPtr>(entity))
            {
                if (need_check_grantees_are_allowed)
                    current_user_access.checkGranteeIsAllowed(id, *user);
                all_granted_roles.makeUnion(user->granted_roles);
            }
        }

        need_check_grantees_are_allowed = false; /// already checked

        const auto & all_granted_roles_set = admin_option ? all_granted_roles.getGrantedWithAdminOption() : all_granted_roles.getGranted();
        if (roles_to_revoke.all)
            std::ranges::set_difference(all_granted_roles_set, roles_to_revoke.except_ids, std::back_inserter(roles_to_revoke_ids), std::less{});
        else
            std::erase_if(roles_to_revoke_ids, [&](const UUID & id) { return !all_granted_roles_set.count(id); });

        roles_to_revoke = roles_to_revoke_ids;
        current_user_access.checkAdminOption(roles_to_revoke_ids);
    }

    /// Returns access rights which should be checked for executing GRANT/REVOKE on cluster.
    /// This function is less accurate than checkGrantOption() because it cannot use any information about
    /// access rights the grantees currently have (due to those grantees are located on multiple nodes,
    /// we just don't have the full information about them).
    AccessRightsElements getRequiredAccessForExecutingOnCluster(const AccessRightsElements & elements_to_grant, const AccessRightsElements & elements_to_revoke)
    {
        auto required_access = elements_to_grant;
        required_access.insert(required_access.end(), elements_to_revoke.begin(), elements_to_revoke.end());
        std::for_each(required_access.begin(), required_access.end(), [&](AccessRightsElement & element) { element.grant_option = true; });
        return required_access;
    }

    /// Checks if the current user has enough roles granted with admin option to grant or revoke specified roles on cluster.
    /// This function is less accurate than checkAdminOption() because it cannot use any information about
    /// granted roles the grantees currently have (due to those grantees are located on multiple nodes,
    /// we just don't have the full information about them).
    void checkAdminOptionForExecutingOnCluster(const ContextAccessWrapper & current_user_access,
                                               const std::vector<UUID> & roles_to_grant,
                                               const RolesOrUsersSet & roles_to_revoke)
    {
        /// A session whose access rights are limited by the GRANTS clause of an authentication method cannot
        /// administer roles at all (the clause cannot express the admin option), so we deny it here following
        /// the fail-close principle. The ON CLUSTER role path below authorizes role DDL through plain `ROLE_ADMIN`
        /// checks, bypassing `ContextAccess::checkAdminOption` where the same guard lives, so it must be repeated here.
        if (current_user_access.getParams().authentication_grants)
            throw Exception(ErrorCodes::ACCESS_DENIED,
                "Not enough privileges. "
                "The current session is authenticated with a method which limits the access rights with the GRANTS clause, "
                "and such sessions cannot administer roles");

        if (roles_to_revoke.all)
        {
            /// Revoking all the roles on cluster always requires ROLE_ADMIN privilege
            /// because when we send the query REVOKE ALL to each shard we don't know at this point
            /// which roles exactly this is going to revoke on each shard.
            /// However ROLE_ADMIN just allows to revoke every role, that's why we check it here.
            current_user_access.checkAccess(AccessType::ROLE_ADMIN);
            return;
        }

        if (current_user_access.isGranted(AccessType::ROLE_ADMIN))
            return;

        for (const auto & role_id : roles_to_grant)
            current_user_access.checkAdminOption(role_id);


        for (const auto & role_id : roles_to_revoke.getMatchingIDs())
            current_user_access.checkAdminOption(role_id);
    }

    template <typename T>
    void updateGrantedAccessRightsAndRolesTemplate(
        T & grantee,
        const AccessRightsElements & elements_to_grant,
        const AccessRightsElements & elements_to_revoke,
        const std::vector<UUID> & roles_to_grant,
        const RolesOrUsersSet & roles_to_revoke,
        bool admin_option)
    {
        if (!elements_to_revoke.empty())
            grantee.access.revoke(elements_to_revoke);

        if (!elements_to_grant.empty())
            grantee.access.grant(elements_to_grant);

        if (!roles_to_revoke.empty())
        {
            if (admin_option)
            {
                grantee.granted_roles.revokeAdminOption(grantee.granted_roles.findGrantedWithAdminOption(roles_to_revoke));
            }
            else
            {
                auto found_roles_to_revoke = grantee.granted_roles.findGranted(roles_to_revoke);
                grantee.granted_roles.revoke(found_roles_to_revoke);

                if constexpr (std::is_same_v<T, User>)
                {
                    for (const auto & id : found_roles_to_revoke)
                        grantee.default_roles.ids.erase(id);
                }
            }
        }

        if (!roles_to_grant.empty())
        {
            if (admin_option)
                grantee.granted_roles.grantWithAdminOption(roles_to_grant);
            else
                grantee.granted_roles.grant(roles_to_grant);
        }
    }

    /// Updates grants of a specified user or role.
    void updateGrantedAccessRightsAndRoles(
        IAccessEntity & grantee,
        const AccessRightsElements & elements_to_grant,
        const AccessRightsElements & elements_to_revoke,
        const std::vector<UUID> & roles_to_grant,
        const RolesOrUsersSet & roles_to_revoke,
        bool admin_option)
    {
        if (auto * user = typeid_cast<User *>(&grantee))
            updateGrantedAccessRightsAndRolesTemplate(*user, elements_to_grant, elements_to_revoke, roles_to_grant, roles_to_revoke, admin_option);
        else if (auto * role = typeid_cast<Role *>(&grantee))
            updateGrantedAccessRightsAndRolesTemplate(*role, elements_to_grant, elements_to_revoke, roles_to_grant, roles_to_revoke, admin_option);
    }

    template <typename T>
    void grantCurrentGrantsTemplate(
        T & grantee,
        const AccessRights & rights_to_grant,
        const AccessRightsElements & elements_to_revoke)
    {
        if (!elements_to_revoke.empty())
            grantee.access.revoke(elements_to_revoke);

        grantee.access.makeUnion(rights_to_grant);
    }

    /// Grants current user's grants with grant options to specified user.
    void grantCurrentGrants(
        IAccessEntity & grantee,
        const AccessRights & new_rights,
        const AccessRightsElements & elements_to_revoke)
    {
        if (auto * user = typeid_cast<User *>(&grantee))
            grantCurrentGrantsTemplate(*user, new_rights, elements_to_revoke);
        else if (auto * role = typeid_cast<Role *>(&grantee))
            grantCurrentGrantsTemplate(*role, new_rights, elements_to_revoke);
    }

    /// Calculates all available rights to grant with current user intersection.
    void calculateCurrentGrantRightsWithIntersection(
        AccessRights & rights,
        std::shared_ptr<const ContextAccessWrapper> current_user_access,
        const AccessRightsElements & elements_to_grant)
    {
        auto current_user_grantable_rights = current_user_access->getGrantableRights();
        rights.grant(elements_to_grant);
        rights.makeIntersection(current_user_grantable_rights);
    }

    /// Serializes the checks and the updates of `GRANT` and `REVOKE` queries, see `InterpreterGrantQuery::execute`.
    std::mutex grant_query_mutex;

    using TableNames = SetWithMemoryTracking<std::pair<String, String>>;

    /// A user who may rename a column that it may not read, in a table where it may read other columns, can give
    /// the hidden column the name of a readable one and read it. Returns the tables in which `access` allows that.
    /// The columns of a table have different rights only if a grant or a partial revoke names the table with
    /// a list of columns, so only such tables are looked at.
    TableNames getTablesWithRenameOfUnreadableColumn(const AccessRights & access)
    {
        MapWithMemoryTracking<std::pair<String, String>, SetWithMemoryTracking<String>> named_columns;
        for (const auto & element : access.getElements())
            if (!element.anyColumn() && !element.anyTable())
                named_columns[{element.database, element.table}].insert(element.columns.begin(), element.columns.end());

        TableNames res;
        for (const auto & [table, columns] : named_columns)
        {
            const auto & [database_name, table_name] = table;

            /// What a column gets if no grant and no revoke names it.
            const auto & any_named_column = *columns.begin();
            bool can_read_some_column = access.isGrantedInherited(AccessType::SELECT, database_name, table_name, any_named_column);
            bool can_rename_unreadable_column = !can_read_some_column
                && access.isGrantedInherited(AccessType::ALTER_RENAME_COLUMN, database_name, table_name, any_named_column);

            for (const auto & column : columns)
            {
                bool can_read = access.isGranted(AccessType::SELECT, database_name, table_name, column);
                can_read_some_column |= can_read;
                can_rename_unreadable_column |= !can_read
                    && access.isGranted(AccessType::ALTER_RENAME_COLUMN, database_name, table_name, column);
            }

            if (can_read_some_column && can_rename_unreadable_column)
                res.emplace(table);
        }
        return res;
    }

    const AccessRights * tryGetAccessRights(const IAccessEntity & entity)
    {
        if (const auto * user = typeid_cast<const User *>(&entity))
            return &user->access;
        if (const auto * role = typeid_cast<const Role *>(&entity))
            return &role->access;
        return nullptr;
    }

    const GrantedRoles * tryGetGrantedRoles(const IAccessEntity & entity)
    {
        if (const auto * user = typeid_cast<const User *>(&entity))
            return &user->granted_roles;
        if (const auto * role = typeid_cast<const Role *>(&entity))
            return &role->granted_roles;
        return nullptr;
    }

    [[noreturn]] void throwRenameColumnIsCombinedWithRestrictedSelect(
        const IAccessEntity & grantee, const std::pair<String, String> & table, bool with_granted_roles)
    {
        throw Exception(ErrorCodes::INVALID_GRANT,
            "{} would have the privilege ALTER RENAME COLUMN on a column of table {}.{} that it has no SELECT on, "
            "while it has SELECT on other columns of this table{}. Renaming the columns would let it read "
            "the columns that it must not read. Revoke ALTER RENAME COLUMN on this table first, "
            "or grant SELECT on the whole table",
            grantee.formatTypeWithName(), backQuoteIfNeed(table.first), backQuoteIfNeed(table.second),
            with_granted_roles ? " (with the roles that are granted to it)" : "");
    }

    /// `ALTER RENAME COLUMN` on a table and `SELECT` on a part of its columns do not go together: the first one makes
    /// the restriction of the second one void. A query that brings a grantee to this state is refused,
    /// in whichever order the two are granted, and also when `SELECT` on a column is revoked from a grantee who
    /// may rename the columns. The grants that are already there, e.g. made by an older version, keep working.
    void checkRenameColumnIsNotCombinedWithRestrictedSelect(const IAccessEntity & old_grantee, const IAccessEntity & new_grantee)
    {
        const auto * old_access = tryGetAccessRights(old_grantee);
        const auto * new_access = tryGetAccessRights(new_grantee);
        if (!old_access || !new_access)
            return;

        auto new_tables = getTablesWithRenameOfUnreadableColumn(*new_access);
        if (new_tables.empty())
            return;

        auto old_tables = getTablesWithRenameOfUnreadableColumn(*old_access);
        for (const auto & table : new_tables)
            if (!old_tables.contains(table))
                throwRenameColumnIsCombinedWithRestrictedSelect(new_grantee, table, /*with_granted_roles=*/ false);
    }

    /// The entities as the query is going to leave them.
    using UpdatedEntities = UnorderedMapWithMemoryTracking<UUID, AccessEntityPtr>;

    /// With `updated`, the entity is taken as the query is going to leave it.
    AccessEntityPtr readEntity(const AccessControl & access_control, const UUID & id, const UpdatedEntities * updated)
    {
        if (updated)
            if (auto it = updated->find(id); it != updated->end())
                return it->second;
        return access_control.tryRead(id);
    }

    /// Calls `func` for the entity and for the roles that are granted to it, directly or through other roles.
    /// With `updated`, the entities are taken as the query is going to leave them. Stops when `func` returns true.
    template <typename Func>
    void forEachEntityWithGrantedRoles(const AccessControl & access_control, const UUID & id, const UpdatedEntities * updated, Func && func)
    {
        SetWithMemoryTracking<UUID> visited;
        VectorWithMemoryTracking<UUID> to_visit{id};
        while (!to_visit.empty())
        {
            UUID current_id = to_visit.back();
            to_visit.pop_back();
            if (!visited.insert(current_id).second)
                continue;

            auto entity = readEntity(access_control, current_id, updated);
            if (!entity)
                continue;

            if (func(current_id, *entity))
                return;

            if (const auto * granted_roles = tryGetGrantedRoles(*entity))
                to_visit.insert(to_visit.end(), granted_roles->getGranted().begin(), granted_roles->getGranted().end());
        }
    }

    /// The rights of the role together with the roles that are granted to it, directly or through other roles.
    /// A role is always used with all of them.
    AccessRights getAccessRightsWithGrantedRoles(const AccessControl & access_control, const UUID & id, const UpdatedEntities * updated)
    {
        AccessRights res;
        forEachEntityWithGrantedRoles(access_control, id, updated, [&](const UUID &, const IAccessEntity & entity)
        {
            if (const auto * access = tryGetAccessRights(entity))
                res.makeUnion(*access);
            return false;
        });
        return res;
    }

    /// The tables in which some combination of the rights that the entity can use allows to rename a column
    /// that cannot be read, while other columns can be read, together with this combination.
    /// A role is always used with all the roles that are granted to it, so it has one combination.
    /// A user chooses which of the roles that are granted to it are active (`SET ROLE`), so it can use its own rights
    /// together with the rights of any subset of its roles. More active roles give more columns to read and more
    /// columns to rename, so if a subset of roles allows to read a column and to rename an unreadable column,
    /// the subset of at most two roles that give these two rights allows that too. Thus it is enough to look at
    /// the own rights together with each role and with each pair of roles.
    /// A combination is identified by the roles that it activates; `{nil, nil}` is the combination of all the roles
    /// of a role, or of none of the roles of a user.
    using RoleCombination = std::pair<UUID, UUID>;
    using TablesByRoleCombination = MapWithMemoryTracking<RoleCombination, TableNames>;

    TablesByRoleCombination getTablesWithRenameOfUnreadableColumnThroughRoles(
        const AccessControl & access_control, const UUID & id, const UpdatedEntities * updated)
    {
        TablesByRoleCombination res;
        auto entity = readEntity(access_control, id, updated);
        if (!entity)
            return res;

        const auto * user = typeid_cast<const User *>(entity.get());
        if (!user)
        {
            auto tables = getTablesWithRenameOfUnreadableColumn(getAccessRightsWithGrantedRoles(access_control, id, updated));
            if (!tables.empty())
                res.emplace(RoleCombination{}, std::move(tables));
            return res;
        }

        VectorWithMemoryTracking<UUID> roles;
        VectorWithMemoryTracking<AccessRights> roles_access;
        for (const auto & role_id : user->granted_roles.getGranted())
        {
            roles.push_back(role_id);
            roles_access.push_back(getAccessRightsWithGrantedRoles(access_control, role_id, updated));
        }

        auto add = [&](const RoleCombination & combination, const AccessRights & access)
        {
            auto tables = getTablesWithRenameOfUnreadableColumn(access);
            if (!tables.empty())
                res.emplace(combination, std::move(tables));
        };

        add(RoleCombination{}, user->access);
        for (size_t i = 0; i < roles.size(); ++i)
        {
            AccessRights with_one_role = user->access;
            with_one_role.makeUnion(roles_access[i]);
            add(RoleCombination{roles[i], UUIDHelpers::Nil}, with_one_role);

            for (size_t j = i + 1; j < roles.size(); ++j)
            {
                AccessRights with_two_roles = with_one_role;
                with_two_roles.makeUnion(roles_access[j]);
                add(RoleCombination{roles[i], roles[j]}, with_two_roles);
            }
        }
        return res;
    }

    /// The same rule for the rights that an entity can use together with its roles: the query can grant or revoke a role,
    /// or change the rights of a role that somebody has. `check_holders_of_updated_roles` tells to look also at the users
    /// and the roles that have a role that the query updates.
    void checkRenameColumnIsNotCombinedWithRestrictedSelectThroughRoles(
        const AccessControl & access_control, const UpdatedEntities & updated, bool check_holders_of_updated_roles)
    {
        VectorWithMemoryTracking<UUID> ids;
        for (const auto & [id, _] : updated)
            ids.push_back(id);

        bool some_role_is_updated = std::ranges::any_of(updated, [](const auto & id_and_entity) { return id_and_entity.second->isTypeOf(AccessEntityType::ROLE); });
        if (check_holders_of_updated_roles && some_role_is_updated)
        {
            for (auto type : {AccessEntityType::USER, AccessEntityType::ROLE})
            {
                for (const auto & id : access_control.findAll(type))
                {
                    if (updated.contains(id))
                        continue;

                    bool has_updated_role = false;
                    forEachEntityWithGrantedRoles(access_control, id, &updated, [&](const UUID & current_id, const IAccessEntity &)
                    {
                        has_updated_role = updated.contains(current_id);
                        return has_updated_role;
                    });

                    if (has_updated_role)
                        ids.push_back(id);
                }
            }
        }

        for (const auto & id : ids)
        {
            auto new_tables = getTablesWithRenameOfUnreadableColumnThroughRoles(access_control, id, &updated);
            if (new_tables.empty())
                continue;

            /// A combination of roles that the entity did not have before the query has no old tables.
            auto old_tables = getTablesWithRenameOfUnreadableColumnThroughRoles(access_control, id, nullptr);
            for (const auto & [combination, tables] : new_tables)
            {
                auto old_it = old_tables.find(combination);
                for (const auto & table : tables)
                {
                    if (old_it != old_tables.end() && old_it->second.contains(table))
                        continue;

                    if (auto entity = readEntity(access_control, id, &updated))
                        throwRenameColumnIsCombinedWithRestrictedSelect(*entity, table, /*with_granted_roles=*/ true);
                }
            }
        }
    }

    /// Updates grants of a specified user or role.
    void updateFromQuery(IAccessEntity & grantee, const ASTGrantQuery & query)
    {
        query.access_rights_elements.throwIfFilterIsNotCompilable();

        AccessRightsElements elements_to_grant;
        AccessRightsElements elements_to_revoke;
        collectAccessRightsElementsToGrantOrRevoke(query, elements_to_grant, elements_to_revoke);

        std::vector<UUID> roles_to_grant;
        RolesOrUsersSet roles_to_revoke;
        collectRolesToGrantOrRevoke(query, roles_to_grant, roles_to_revoke);

        updateGrantedAccessRightsAndRoles(grantee, elements_to_grant, elements_to_revoke, roles_to_grant, roles_to_revoke, query.admin_option);
    }
}


BlockIO InterpreterGrantQuery::execute()
{
    const auto updated_query = removeOnClusterClauseIfNeeded(query_ptr, getContext());
    auto & query = updated_query->as<ASTGrantQuery &>();

    if (!getContext()->getUserID() && query.grantees && (query.grantees->current_user || query.grantees->except_current_user))
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "CURRENT_USER requires a user in the current context");

    query.access_rights_elements.eraseNotGrantable();

    if (!query.access_rights_elements.sameOptions())
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Elements of an ASTGrantQuery are expected to have the same options");
    if (!query.access_rights_elements.empty() && query.access_rights_elements[0].is_partial_revoke && !query.is_revoke)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "A partial revoke should be revoked, not granted");

    auto & access_control = getContext()->getAccessControl();
    auto current_user_access = getContext()->getAccess();

    /// Validate TABLE ENGINE parameter names if explicitly specified
    for (const auto & element : query.access_rights_elements)
    {
        if (element.isGlobalWithParameter()
            && (element.access_flags.getParameterType() == AccessFlags::TABLE_ENGINE)
            && !element.anyParameter())
        {
            /// Will throw UNKNOWN_STORAGE if engine is unknown
            (void)StorageFactory::instance().getStorageFeatures(element.parameter);
        }
    }

    /// The parser does not compile the pattern of `GRANT READ ON S3('s3://foo/.*')` - that would
    /// put a regex engine in it - so it is validated here, and on every other path that turns an
    /// `ASTGrantQuery` into access rights.
    query.access_rights_elements.throwIfFilterIsNotCompilable();

    /// Collect access rights and roles we're going to grant or revoke.
    AccessRightsElements elements_to_grant;
    AccessRightsElements elements_to_revoke;
    collectAccessRightsElementsToGrantOrRevoke(query, elements_to_grant, elements_to_revoke);

    /// Replacing empty database with the default. This step must be done before replication to avoid privilege escalation.
    String current_database = getContext()->getCurrentDatabase();
    elements_to_grant.replaceEmptyDatabase(current_database);
    elements_to_revoke.replaceEmptyDatabase(current_database);
    query.access_rights_elements.replaceEmptyDatabase(current_database);

    checkAccessBeforeResolvingNames(*current_user_access, query, elements_to_grant, elements_to_revoke);

    std::vector<UUID> grantees = RolesOrUsersSet{*query.grantees, access_control, getContext()->getUserID()}.getMatchingIDs(access_control);

    std::vector<UUID> roles_to_grant;
    RolesOrUsersSet roles_to_revoke;
    collectRolesToGrantOrRevoke(access_control, query, roles_to_grant, roles_to_revoke);

    /// A role cannot be granted to itself.
    for (const auto & grantee_id : grantees)
    {
        if (std::find(roles_to_grant.begin(), roles_to_grant.end(), grantee_id) != roles_to_grant.end())
        {
            auto entity = access_control.tryRead(grantee_id);
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "Cannot grant role '{}' to itself",
                entity ? entity->getName() : String{});
        }
    }

    /// Executing on cluster.
    if (!query.cluster.empty())
    {
        /// Other hosts receive the query text, so `CURRENT_USER` is sent as a name.
        query.replaceCurrentUserTag(getContext()->getUserName());

        if (query.current_grants)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "GRANT CURRENT GRANTS can't be executed on cluster.");

        auto required_access = getRequiredAccessForExecutingOnCluster(elements_to_grant, elements_to_revoke);
        checkAdminOptionForExecutingOnCluster(*current_user_access, roles_to_grant, roles_to_revoke);
        current_user_access->checkGranteesAreAllowed(grantees);
        /// executeDDLQueryOnCluster's access check grants some elements (e.g. the temporary database) before checking readonly.
        if (!elements_to_grant.empty() || !elements_to_revoke.empty())
            current_user_access->checkCanChangeGrants();
        DDLQueryOnClusterParams params;
        params.access_to_check = std::move(required_access);
        return executeDDLQueryOnCluster(updated_query, getContext(), params);
    }

    /// Check if the current user has corresponding access rights granted with grant option.
    bool need_check_grantees_are_allowed = true;
    if (!query.current_grants)
    {
        checkGrantOption(access_control, *current_user_access, grantees, need_check_grantees_are_allowed, elements_to_grant, elements_to_revoke);
    }
    else if (!elements_to_revoke.empty())
    {
        /// GRANT CURRENT GRANTS ... WITH REPLACE OPTION still revokes (implicit REVOKE ALL), which must be
        /// authorized; the granted side is clamped to grantable rights and needs no grant-option check (#60304).
        AccessRightsElements no_elements_to_grant;
        checkGrantOption(access_control, *current_user_access, grantees, need_check_grantees_are_allowed, no_elements_to_grant, elements_to_revoke);
    }

    /// The REVOKE fallback in checkGrantOption and GRANT CURRENT GRANTS bypass the readonly check of ContextAccess.
    if (!elements_to_grant.empty() || !elements_to_revoke.empty())
        current_user_access->checkCanChangeGrants();

    /// Check if the current user has corresponding roles granted with admin option.
    checkAdminOption(access_control, *current_user_access, grantees, need_check_grantees_are_allowed, roles_to_grant, roles_to_revoke, query.admin_option);

    if (need_check_grantees_are_allowed)
        current_user_access->checkGranteesAreAllowed(grantees);

    AccessRights new_rights;
    if (query.current_grants)
        calculateCurrentGrantRightsWithIntersection(new_rights, current_user_access, elements_to_grant);

    /// Update roles and users listed in `grantees`.
    auto update_func = [&](const AccessEntityPtr & entity, const UUID &) -> AccessEntityPtr
    {
        auto clone = entity->clone();
        if (query.current_grants)
            grantCurrentGrants(*clone, new_rights, elements_to_revoke);
        else
            updateGrantedAccessRightsAndRoles(*clone, elements_to_grant, elements_to_revoke, roles_to_grant, roles_to_revoke, query.admin_option);
        checkRenameColumnIsNotCombinedWithRestrictedSelect(*entity, *clone);
        return clone;
    };

    /// The check of the rights that come with roles reads other users and roles, so a concurrent `GRANT` to another role
    /// of the same user could make the combination together with this one while each of them passes the check.
    /// `GRANT` and `REVOKE` queries are serialized from the check to the update to prevent that.
    std::lock_guard lock(grant_query_mutex);

    /// Check all the grantees before any of them is updated, so that a query that is refused changes nothing.
    UpdatedEntities updated_grantees;
    for (const auto & grantee_id : grantees)
        if (auto grantee = access_control.tryRead(grantee_id))
            updated_grantees.emplace(grantee_id, update_func(grantee, grantee_id));

    /// The users and the roles that have an updated role get other rights too. It can bring them to the refused state
    /// only if the role gets `ALTER RENAME COLUMN`, gets `SELECT` on a list of columns, loses `SELECT`, or gets
    /// or loses a role. Other queries, like `GRANT SELECT ON db.* TO role`, do not need to look at all the users.
    bool may_restrict_holders_of_updated_roles = query.current_grants || query.replace_access || query.replace_granted_roles
        || !roles_to_grant.empty() || !roles_to_revoke.empty()
        || std::ranges::any_of(elements_to_grant, [](const auto & element)
            {
                return element.access_flags.contains(AccessType::ALTER_RENAME_COLUMN)
                    || (element.access_flags.contains(AccessType::SELECT) && !element.anyColumn());
            })
        || std::ranges::any_of(elements_to_revoke, [](const auto & element) { return element.access_flags.contains(AccessType::SELECT); });

    checkRenameColumnIsNotCombinedWithRestrictedSelectThroughRoles(access_control, updated_grantees, may_restrict_holders_of_updated_roles);

    access_control.update(grantees, update_func);

    return {};
}


void InterpreterGrantQuery::updateUserFromQuery(User & user, const ASTGrantQuery & query)
{
    updateFromQuery(user, query);
}

void InterpreterGrantQuery::updateRoleFromQuery(Role & role, const ASTGrantQuery & query)
{
    updateFromQuery(role, query);
}

void registerInterpreterGrantQuery(InterpreterFactory & factory);
void registerInterpreterGrantQuery(InterpreterFactory & factory)
{
    auto create_fn = [] (const InterpreterFactory::Arguments & args)
    {
        return std::make_unique<InterpreterGrantQuery>(args.query, args.context);
    };
    factory.registerInterpreter("InterpreterGrantQuery", create_fn);
}

}
