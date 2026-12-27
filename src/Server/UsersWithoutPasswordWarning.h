#pragma once

#include <Interpreters/Context_fwd.h>
#include <base/scope_guard.h>
#include <base/types.h>

#include <memory>
#include <vector>


namespace DB
{

/// Maintains the warning in `system.warnings` about users without a password, while the server authenticates users on
/// a non-loopback address. All users are checked except those with `HOST NONE`. A host restriction (`networks` / `HOST`)
/// does not protect a user: a query can connect to this server or another server of its clusters as any user (e.g. with
/// `remote`), and the connection comes from a server address.
/// A `bcrypt_password` is not probed, because verifying its hash is expensive by design.
/// The warning reports only the number of such users, not their names.
///
/// The warning is re-checked asynchronously when a user changes (users.xml reload, `ALTER USER`, ...), when the listeners change
/// (`setListeners`), and when the `VALID UNTIL` of a reported login passes. A user that cannot be checked is logged and not
/// counted, without stopping the check of the others. A failed check is retried on the next access change.
/// After `TRUNCATE TABLE system.warnings` the warning stays hidden until its text changes, i.e. until the listen addresses or
/// the reported users change, or until the server restarts.
class UsersWithoutPasswordWarning
{
public:
    /// A listening socket that authenticates the users of its connections (not one that only exposes metrics, for example).
    struct Listener
    {
        String host;
    };

    /// Subscribes to the changes of users. Nothing is reported until `setListeners` is called.
    explicit UsersWithoutPasswordWarning(ContextPtr global_context);

    /// Unsubscribes and stops the scheduled re-check. Must be destroyed before the global context is shut down.
    ~UsersWithoutPasswordWarning();

    UsersWithoutPasswordWarning(const UsersWithoutPasswordWarning &) = delete;
    UsersWithoutPasswordWarning & operator=(const UsersWithoutPasswordWarning &) = delete;

    /// Replaces the listeners and schedules a re-check. Loopback listeners are ignored. Never throws.
    void setListeners(const std::vector<Listener> & listeners);

    /// Whether the address a server listens on is a loopback one. A host name other than `localhost` is not resolved and
    /// counts as non-loopback.
    static bool isLoopbackHost(const String & host);

private:
    struct State;
    std::shared_ptr<State> state;
    scope_guard subscription;
};

}
