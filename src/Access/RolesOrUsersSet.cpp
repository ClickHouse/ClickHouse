#include <Access/RolesOrUsersSet.h>
#include <Parsers/Access/ASTRolesOrUsersSet.h>
#include <Parsers/Access/ASTUserNameWithHost.h>
#include <Access/AccessControl.h>
#include <Access/User.h>
#include <Access/Role.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Common/quoteString.h>
#include <algorithm>
#include <base/sort.h>


namespace DB
{
namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int ACCESS_DENIED;
    extern const int BAD_ARGUMENTS;
}

namespace
{
    [[noreturn]] void throwAmbiguousName(const String & name)
    {
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Name {} is ambiguous because both a user and a role with this name exist", backQuote(name));
    }
}


RolesOrUsersSet::RolesOrUsersSet() = default;
RolesOrUsersSet::RolesOrUsersSet(const RolesOrUsersSet & src) = default;
RolesOrUsersSet & RolesOrUsersSet::operator =(const RolesOrUsersSet & src) = default;
RolesOrUsersSet::RolesOrUsersSet(RolesOrUsersSet && src) noexcept = default;
RolesOrUsersSet & RolesOrUsersSet::operator =(RolesOrUsersSet && src) noexcept = default;


RolesOrUsersSet::RolesOrUsersSet(AllTag)
{
    all = true;
}

RolesOrUsersSet::RolesOrUsersSet(const UUID & id)
{
    add(id);
}


RolesOrUsersSet::RolesOrUsersSet(const std::vector<UUID> & ids_)
{
    add(ids_);
}


RolesOrUsersSet::RolesOrUsersSet(const ASTRolesOrUsersSet & ast)
{
    init(ast, nullptr);
}

RolesOrUsersSet::RolesOrUsersSet(const ASTRolesOrUsersSet & ast, const std::optional<UUID> & current_user_id)
{
    init(ast, nullptr, current_user_id);
}

RolesOrUsersSet::RolesOrUsersSet(const ASTRolesOrUsersSet & ast, const AccessControl & access_control)
{
    init(ast, &access_control);
}

RolesOrUsersSet::RolesOrUsersSet(const ASTRolesOrUsersSet & ast, const AccessControl & access_control, const std::optional<UUID> & current_user_id)
{
    init(ast, &access_control, current_user_id);
}

void RolesOrUsersSet::init(const ASTRolesOrUsersSet & ast, const AccessControl * access_control, const std::optional<UUID> & current_user_id)
{
    all = ast.all;

    auto name_to_id = [&ast, access_control](const String & name) -> UUID
    {
        if (ast.id_mode)
            return parse<UUID>(name);
        chassert(access_control);
        if (ast.allow_users && ast.allow_roles)
        {
            auto id = access_control->find<User>(name);
            if (id)
            {
                if (access_control->shouldThrowOnAmbiguousUserOrRoleNames() && access_control->find<Role>(name))
                    throwAmbiguousName(name);
                return *id;
            }
            return access_control->getID<Role>(name);
        }
        if (ast.allow_users)
        {
            return access_control->getID<User>(name);
        }

        chassert(ast.allow_roles);
        return access_control->getID<Role>(name);
    };

    if (const auto all_names = ast.names ? ast.names->toStrings() : Strings{}; !all_names.empty() && !all)
    {
        auto ids_container = std::move(ids).extract();
        ids_container.reserve(all_names.size());
        ids.replace(std::move(ids_container));
        for (const String & name : all_names)
            ids.insert(name_to_id(name));
    }

    if (ast.current_user && !all)
    {
        if (!current_user_id)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "CURRENT_USER requires a user in the current context");
        ids.insert(*current_user_id);
    }

    if (const auto all_except_names = ast.except_names ? ast.except_names->toStrings() : Strings{}; !all_except_names.empty())
    {
        auto except_ids_container = std::move(except_ids).extract();
        except_ids_container.reserve(all_except_names.size());
        except_ids.replace(std::move(except_ids_container));
        for (const String & name : all_except_names)
            except_ids.insert(name_to_id(name));
    }

    if (ast.except_current_user)
    {
        if (!current_user_id)
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "CURRENT_USER requires a user in the current context");
        except_ids.insert(*current_user_id);
    }

    for (const UUID & id : except_ids)
        ids.erase(id);
}


boost::intrusive_ptr<ASTRolesOrUsersSet> RolesOrUsersSet::toAST() const
{
    auto ast = make_intrusive<ASTRolesOrUsersSet>();
    ast->id_mode = true;
    ast->all = all;

    if (!ids.empty() && !all)
    {
        Strings names;
        names.reserve(ids.size());
        for (const UUID & id : ids)
            names.emplace_back(::DB::toString(id));
        ::sort(names.begin(), names.end());
        ast->names = make_intrusive<ASTUserNamesWithHost>();
        for (const auto & name : names)
            ast->names->children.push_back(make_intrusive<ASTUserNameWithHost>(name));
    }

    if (!except_ids.empty())
    {
        Strings except_names;
        except_names.reserve(except_ids.size());
        for (const UUID & except_id : except_ids)
            except_names.emplace_back(::DB::toString(except_id));
        ::sort(except_names.begin(), except_names.end());
        ast->except_names = make_intrusive<ASTUserNamesWithHost>();
        for (const auto & name : except_names)
            ast->except_names->children.push_back(make_intrusive<ASTUserNameWithHost>(name));
    }

    return ast;
}


boost::intrusive_ptr<ASTRolesOrUsersSet> RolesOrUsersSet::toASTWithNames(const AccessControl & access_control) const
{
    auto ast = make_intrusive<ASTRolesOrUsersSet>();
    ast->all = all;

    if (!ids.empty() && !all)
    {
        Strings names;
        names.reserve(ids.size());
        for (const UUID & id : ids)
        {
            auto name = access_control.tryReadName(id);
            if (name)
                names.emplace_back(std::move(*name));
        }
        ::sort(names.begin(), names.end());
        ast->names = make_intrusive<ASTUserNamesWithHost>();
        for (const auto & name : names)
            ast->names->children.push_back(make_intrusive<ASTUserNameWithHost>(name));
    }

    if (!except_ids.empty())
    {
        Strings except_names;
        except_names.reserve(except_ids.size());
        for (const UUID & except_id : except_ids)
        {
            auto except_name = access_control.tryReadName(except_id);
            if (except_name)
                except_names.emplace_back(std::move(*except_name));
        }
        ::sort(except_names.begin(), except_names.end());
        ast->except_names = make_intrusive<ASTUserNamesWithHost>();
        for (const auto & name : except_names)
            ast->except_names->children.push_back(make_intrusive<ASTUserNameWithHost>(name));
    }

    return ast;
}


String RolesOrUsersSet::toString() const
{
    auto ast = toAST();
    return ast->formatWithSecretsOneLine();
}


String RolesOrUsersSet::toStringWithNames(const AccessControl & access_control) const
{
    auto ast = toASTWithNames(access_control);
    return ast->formatWithSecretsOneLine();
}


bool RolesOrUsersSet::empty() const
{
    return ids.empty() && !all;
}


void RolesOrUsersSet::clear()
{
    ids.clear();
    all = false;
    except_ids.clear();
}


void RolesOrUsersSet::add(const UUID & id)
{
    if (!all)
        ids.insert(id);
    except_ids.erase(id);
}


void RolesOrUsersSet::add(const std::vector<UUID> & ids_)
{
    if (!all)
        ids.insert(ids_.begin(), ids_.end());
    for (const auto & id : ids_)
        except_ids.erase(id);
}


bool RolesOrUsersSet::match(const UUID & id) const
{
    return (all || ids.contains(id)) && !except_ids.contains(id);
}


bool RolesOrUsersSet::match(const UUID & user_id, const std::flat_set<UUID> & enabled_roles) const
{
    if (!all && !ids.contains(user_id))
    {
        bool found_enabled_role = std::any_of(
            enabled_roles.begin(), enabled_roles.end(), [this](const UUID & enabled_role) { return ids.contains(enabled_role); });
        if (!found_enabled_role)
            return false;
    }

    if (except_ids.contains(user_id))
        return false;

    bool in_except_list = std::any_of(
        enabled_roles.begin(), enabled_roles.end(), [this](const UUID & enabled_role) { return except_ids.contains(enabled_role); });
    return !in_except_list;
}


void RolesOrUsersSet::throwIfTargetingUsersFromUsersConfig(const AccessControl & access_control) const
{
    /// `TO ALL` is handled at match time by the access-entity caches. Only explicit IDs are checked here.
    if (all)
        return;

    for (const auto & id : ids)
    {
        /// Only User IDs are checked here. Roles may be defined in users.xml and granted to SQL users,
        /// in which case a SQL policy targeting such a role is legitimate.
        auto name_and_type = access_control.tryReadNameWithType(id);
        if (!name_and_type || name_and_type->second != AccessEntityType::USER)
            continue;

        if (access_control.isEntityFromUsersConfig(id))
        {
            throw Exception(
                ErrorCodes::ACCESS_DENIED,
                "Cannot target user {} which is defined in the users.xml configuration. "
                "Quotas, row policies, masking policies, and settings profiles for users "
                "defined in configuration files must also be defined in configuration files",
                backQuote(name_and_type->first));
        }
    }
}


void RolesOrUsersSet::throwIfAmbiguousNames(const ASTRolesOrUsersSet & ast, const AccessControl & access_control, const Strings & new_user_names)
{
    if (ast.id_mode || !ast.allow_users || !ast.allow_roles || !access_control.shouldThrowOnAmbiguousUserOrRoleNames())
        return;

    auto check = [&](const String & name)
    {
        bool is_user = access_control.find<User>(name) || std::ranges::find(new_user_names, name) != new_user_names.end();
        if (is_user && access_control.find<Role>(name))
            throwAmbiguousName(name);
    };

    if (ast.names)
        for (const String & name : ast.names->toStrings())
            check(name);

    if (ast.except_names)
        for (const String & name : ast.except_names->toStrings())
            check(name);
}


std::vector<UUID> RolesOrUsersSet::getMatchingIDs() const
{
    if (all)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "getAllMatchingIDs() can't get ALL ids without access_control");
    std::vector<UUID> res;
    std::ranges::set_difference(ids, except_ids, std::back_inserter(res), std::less{});
    return res;
}


std::vector<UUID> RolesOrUsersSet::getMatchingIDs(const AccessControl & access_control) const
{
    if (!all)
        return getMatchingIDs();

    std::vector<UUID> res;
    for (const UUID & id : access_control.findAll<User>())
    {
        if (match(id))
            res.push_back(id);
    }
    for (const UUID & id : access_control.findAll<Role>())
    {
        if (match(id))
            res.push_back(id);
    }

    return res;
}


bool operator ==(const RolesOrUsersSet & lhs, const RolesOrUsersSet & rhs)
{
    return (lhs.all == rhs.all) && (lhs.ids == rhs.ids) && (lhs.except_ids == rhs.except_ids);
}

std::vector<UUID> RolesOrUsersSet::findDependencies() const
{
    std::vector<UUID> res;
    std::ranges::copy(ids, std::back_inserter(res));
    std::ranges::copy(except_ids, std::back_inserter(res));
    return res;
}

bool RolesOrUsersSet::hasDependencies(const std::unordered_set<UUID> & dependencies_ids) const
{
    for (const auto & id : ids)
    {
        if (dependencies_ids.contains(id))
            return true;
    }

    for (const auto & id : except_ids)
    {
        if (dependencies_ids.contains(id))
            return true;
    }

    return false;
}

void RolesOrUsersSet::replaceDependencies(const std::unordered_map<UUID, UUID> & old_to_new_ids)
{
    std::vector<UUID> new_ids;

    for (auto it = ids.begin(); it != ids.end();)
    {
        auto id = *it;
        auto it_new_id = old_to_new_ids.find(id);
        if (it_new_id != old_to_new_ids.end())
        {
            auto new_id = it_new_id->second;
            new_ids.push_back(new_id);
            it = ids.erase(it);
        }
        else
        {
            ++it;
        }
    }

    std::ranges::copy(new_ids, std::inserter(ids, ids.end()));
    new_ids.clear();

    for (auto it = except_ids.begin(); it != except_ids.end();)
    {
        auto id = *it;
        auto it_new_id = old_to_new_ids.find(id);
        if (it_new_id != old_to_new_ids.end())
        {
            auto new_id = it_new_id->second;
            new_ids.push_back(new_id);
            it = except_ids.erase(it);
        }
        else
        {
            ++it;
        }
    }

    std::ranges::copy(new_ids, std::inserter(except_ids, except_ids.end()));
}

void RolesOrUsersSet::copyDependenciesFrom(const RolesOrUsersSet & src, const std::unordered_set<UUID> & dependencies_ids)
{
    if (all != src.all)
        return;

    for (const auto & id : src.ids)
    {
        if (dependencies_ids.contains(id))
            ids.emplace(id);
    }

    for (const auto & id : src.except_ids)
    {
        if (dependencies_ids.contains(id))
            except_ids.emplace(id);
    }
}

void RolesOrUsersSet::removeDependencies(const std::unordered_set<UUID> & dependencies_ids)
{
    for (auto it = ids.begin(); it != ids.end();)
    {
        if (dependencies_ids.contains(*it))
            it = ids.erase(it);
        else
            ++it;
    }

    for (auto it = except_ids.begin(); it != except_ids.end();)
    {
        if (dependencies_ids.contains(*it))
            except_ids.erase(it);
        else
            ++it;
    }
}

}
