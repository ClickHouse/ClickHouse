#pragma once

#include <Access/User.h>

#include <optional>
#include <string_view>


namespace DB
{

/// An ephemeral user, for example a user of a `memory` access storage, disappears at restart, so it cannot be
/// the stored definer of a view, a materialized view or a handler.
/// `processSQLSecurityOption` stores a persistent clone of such a user instead, named after the user with
/// `DEFINER_CLONE_SUFFIX` and without a way to log in, and the object refers to the clone by that name.
///
/// The name is what identifies a clone, wherever it is stored and after a `RESTORE`, which gives it a new ID.
/// So a user cannot be renamed to or from such a name, see `InterpreterCreateUserQuery`.
/// `DefinerDependencies` removes a clone when no object uses it, and `processSQLSecurityOption` replaces a clone when
/// its user creates another object. Neither touches a user that only has such a name, see `isDefinerClone`.
constexpr std::string_view DEFINER_CLONE_SUFFIX = ":definer";

inline String makeDefinerCloneName(const String & user_name)
{
    return user_name + String{DEFINER_CLONE_SUFFIX};
}

inline bool isDefinerCloneName(std::string_view name)
{
    return name.ends_with(DEFINER_CLONE_SUFFIX);
}

/// Returns the name of the user that the definer clone with the specified name was made of.
inline std::optional<String> tryGetUserNameOfDefinerClone(std::string_view clone_name)
{
    if (!isDefinerCloneName(clone_name))
        return {};
    return String{clone_name.substr(0, clone_name.size() - DEFINER_CLONE_SUFFIX.size())};
}

/// Whether the user has the name and the only authentication method that `processSQLSecurityOption` gives a clone.
/// A user created with SQL with such a name, `NOT IDENTIFIED` or with a password, is a regular user.
inline bool isDefinerClone(const User & user)
{
    return isDefinerCloneName(user.getName()) && (user.authentication_methods.size() == 1)
        && (user.authentication_methods.front().getType() == AuthenticationType::NO_AUTHENTICATION);
}

}
