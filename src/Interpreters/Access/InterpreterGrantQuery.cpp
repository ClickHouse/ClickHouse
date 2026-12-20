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
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/removeOnClusterClauseIfNeeded.h>
#include <Interpreters/QueryLog.h>
#include <Interpreters/executeDDLQueryOnCluster.h>
#include <boost/range/algorithm/copy.hpp>
#include <boost/range/algorithm/set_algorithm.hpp>
#include <Storages/IStorage.h>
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
            boost::range::set_difference(all_granted_roles_set, roles_to_revoke.except_ids, std::back_inserter(roles_to_revoke_ids));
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
                                               const std::vector<UUID> roles_to_grant,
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

    /// Metadata of the tables of subcolumn `SELECT` revokes, keyed by database and table name.
    using RevokedSubcolumnTables = std::map<std::pair<String, String>, StorageMetadataHandle>;

    const AccessRights * tryGetAccessRights(const IAccessEntity & entity)
    {
        if (const auto * user = typeid_cast<const User *>(&entity))
            return &user->access;
        if (const auto * role = typeid_cast<const Role *>(&entity))
            return &role->access;
        return nullptr;
    }

    bool isSelectRevokeOfColumns(const AccessRightsElement & element)
    {
        return !element.grant_option && !element.wildcard && !element.anyTable() && !element.anyColumn()
            && element.access_flags.contains(AccessType::SELECT);
    }

    /// Whether the revoke of `column` left no stored revoke while a granted prefix of the name or a granted name under its
    /// first part may read it.
    bool isUnstoredRevokeThatMayBeRead(const AccessRights & access, const AccessRightsElement & element, const String & column)
    {
        /// A stored revoke makes the name differ from what it inherits.
        if (access.isGranted(AccessType::SELECT, element.database, element.table, column)
            != access.isGrantedInherited(AccessType::SELECT, element.database, element.table, column))
            return false;

        const size_t first_dot = column.find('.', 1);
        if (first_dot == String::npos)
            return false;

        for (size_t pos = first_dot; pos != String::npos; pos = column.find('.', pos + 1))
            if (access.isGranted(AccessType::SELECT, element.database, element.table, std::string_view(column.data(), pos)))
                return true;
        return !access.getColumnsWithExplicitGrantAndPrefix(
            AccessType::SELECT, element.database, element.table, std::string_view(column.data(), first_dot + 1)).empty();
    }

    /// Looks up the tables that `checkRevokedSubcolumnsAreStored` needs for `grantee` after the revoke. Must run outside the
    /// access storages: a lookup can wait on a remote server.
    void resolveTablesOfRevokedSubcolumns(
        const IAccessEntity & grantee, const AccessRightsElements & revoked_elements, const ContextPtr & context, RevokedSubcolumnTables & tables)
    {
        const AccessRights * access = tryGetAccessRights(grantee);
        if (!access)
            return;

        for (const auto & element : revoked_elements)
        {
            if (!isSelectRevokeOfColumns(element))
                continue;
            auto key = std::make_pair(element.database, element.table);
            if (tables.contains(key))
                continue;
            for (const auto & column : element.columns)
            {
                if (!isUnstoredRevokeThatMayBeRead(*access, element, column))
                    continue;
                StorageMetadataHandle metadata;
                if (auto table = DatabaseCatalog::instance().tryGetTable({element.database, element.table}, context))
                    metadata = table->getInMemoryMetadataPtr(context, false);
                tables.emplace(std::move(key), std::move(metadata));
                break;
            }
        }
    }

    /// A revoke of `SELECT` on a subcolumn (e.g. `c.x`) is stored only if the subcolumn inherits `SELECT` from the table
    /// or above. After `GRANT SELECT(c)` it does not, so the revoke would be dropped while `c` still reads `c.x`: such a
    /// revoke is refused. A granted name blocks it only if a read of that name may return data of the subcolumn, by the
    /// rule of `ColumnsDescription::getColumnNamesForSelectAccessCheck`.
    /// `revoked_elements` are the elements left by `checkGrantOption`: without the grant option a caller revokes only what
    /// the grantee has, so nothing about the grantee's other grants is checked or reported.
    /// The tables are resolved before the access storages are locked, by resolveTablesOfRevokedSubcolumns.
    void checkRevokedSubcolumnsAreStored(const IAccessEntity & grantee, const AccessRightsElements & revoked_elements, const RevokedSubcolumnTables & tables)
    {
        const AccessRights * access = tryGetAccessRights(grantee);
        if (!access)
            return;

        for (const auto & element : revoked_elements)
        {
            if (!isSelectRevokeOfColumns(element))
                continue;

            StorageMetadataHandle metadata;
            if (auto it = tables.find(std::make_pair(element.database, element.table)); it != tables.end())
                metadata = it->second;
            for (const auto & column : element.columns)
            {
                if (!isUnstoredRevokeThatMayBeRead(*access, element, column))
                    continue;

                std::optional<NameAndTypePair> resolved;
                if (metadata)
                    resolved = metadata->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::All, column);

                std::optional<String> reader;
                if (!resolved)
                {
                    for (size_t pos = column.find('.', 1); pos != String::npos; pos = column.find('.', pos + 1))
                    {
                        String prefix = column.substr(0, pos);
                        if (access->isGranted(AccessType::SELECT, element.database, element.table, prefix))
                        {
                            reader = std::move(prefix);
                            break;
                        }
                    }
                }
                else if (!resolved->isSubcolumn())
                {
                    /// A real column with a dot in its name is not a part of another column.
                    continue;
                }
                else
                {
                    const String storage_column = resolved->getNameInStorage();
                    if (access->isGranted(AccessType::SELECT, element.database, element.table, storage_column))
                    {
                        reader = storage_column;
                    }
                    else
                    {
                        for (const auto & granted : access->getColumnsWithExplicitGrantAndPrefix(
                                 AccessType::SELECT, element.database, element.table, storage_column + '.'))
                        {
                            auto other = metadata->getColumns().tryGetColumnOrSubcolumn(GetColumnsOptions::All, granted);
                            if (other && other->isSubcolumn() && other->getNameInStorage() == storage_column
                                && subcolumnsMayReadSameData(*other, *resolved))
                            {
                                reader = granted;
                                break;
                            }
                        }
                    }
                }

                if (reader)
                    throw Exception(ErrorCodes::INVALID_GRANT,
                        "Cannot revoke {} from {}: it has {}, which may read data of this subcolumn, and the revoke would not "
                        "be stored. Grant SELECT on the table and revoke the subcolumn, or grant SELECT only on the subcolumns "
                        "that stay readable",
                        AccessRightsElement(AccessType::SELECT, element.database, element.table, column).toStringWithoutOptions(),
                        grantee.formatTypeWithName(),
                        AccessRightsElement(AccessType::SELECT, element.database, element.table, *reader).toStringWithoutOptions());
            }
        }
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

    std::vector<UUID> grantees = RolesOrUsersSet{*query.grantees, access_control, getContext()->getUserID()}.getMatchingIDs(access_control);

    /// Collect access rights and roles we're going to grant or revoke.
    AccessRightsElements elements_to_grant;
    AccessRightsElements elements_to_revoke;
    collectAccessRightsElementsToGrantOrRevoke(query, elements_to_grant, elements_to_revoke);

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

    /// Replacing empty database with the default. This step must be done before replication to avoid privilege escalation.
    String current_database = getContext()->getCurrentDatabase();
    elements_to_grant.replaceEmptyDatabase(current_database);
    elements_to_revoke.replaceEmptyDatabase(current_database);
    query.access_rights_elements.replaceEmptyDatabase(current_database);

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

    auto apply_update = [&](IAccessEntity & grantee)
    {
        if (query.current_grants)
            grantCurrentGrants(grantee, new_rights, elements_to_revoke);
        else
            updateGrantedAccessRightsAndRoles(grantee, elements_to_grant, elements_to_revoke, roles_to_grant, roles_to_revoke, query.admin_option);
    };

    /// The tables a subcolumn revoke needs are looked up here, outside the access storages, on the state after the update.
    RevokedSubcolumnTables revoked_subcolumn_tables;
    if (query.is_revoke)
    {
        for (const auto & grantee_id : grantees)
        {
            auto entity = access_control.tryRead(grantee_id);
            if (!entity)
                continue;
            auto updated = entity->clone();
            apply_update(*updated);
            resolveTablesOfRevokedSubcolumns(*updated, elements_to_revoke, getContext(), revoked_subcolumn_tables);
        }
    }

    /// Update roles and users listed in `grantees`.
    auto update_func = [&](const AccessEntityPtr & entity, const UUID &) -> AccessEntityPtr
    {
        auto clone = entity->clone();
        apply_update(*clone);
        if (query.is_revoke)
            checkRevokedSubcolumnsAreStored(*clone, elements_to_revoke, revoked_subcolumn_tables);
        return clone;
    };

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
