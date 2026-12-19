#pragma once

#include <base/scope_guard.h>

#include <ctime>
#include <memory>


namespace DB
{
class AccessControl;

/// Keeps the set of users who can log in without a password, so that `exist` stays cheap however many users there are.
///
/// A user counts if an empty password is accepted for them (see `IAccessStorage::acceptsEmptyPassword`: there is no password,
/// or the password is empty) and they can connect from at least one address: a `HOST NONE` user, such as the definer of a view,
/// cannot log in. An empty password stored as `scram_sha256_password` costs a computation of its hash once per change
/// of the user; `bcrypt_password`, which is much slower, never accepts an empty password, so nothing is computed for it.
///
/// All users are read on the first call of `exist`. After that the set follows the changes of users:
/// `CREATE`, `ALTER` and `DROP USER`, a reload of `users.xml`, changes in a replicated storage.
class UsersWithoutPassword
{
public:
    explicit UsersWithoutPassword(const AccessControl & access_control_);
    ~UsersWithoutPassword();

    UsersWithoutPassword(const UsersWithoutPassword &) = delete;
    UsersWithoutPassword & operator=(const UsersWithoutPassword &) = delete;

    /// Whether some user can log in at `now` without a password.
    bool exist(time_t now);

private:
    struct State;

    const AccessControl & access_control;
    const std::shared_ptr<State> state;
};

}
