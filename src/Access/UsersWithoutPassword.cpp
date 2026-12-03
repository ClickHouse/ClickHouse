#include <Access/UsersWithoutPassword.h>

#include <Access/AccessControl.h>
#include <Access/IAccessStorage.h>
#include <Access/User.h>
#include <Common/SetWithMemoryTracking.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/typeid_cast.h>
#include <Core/UUID.h>
#include <base/defines.h>

#include <chrono>
#include <mutex>


namespace DB
{

struct UsersWithoutPassword::State
{
    std::mutex mutex;

    /// Set after the subscription and the first read of all users succeeded.
    bool all_users_read TSA_GUARDED_BY(mutex) = false;
    scope_guard subscription TSA_GUARDED_BY(mutex);

    /// The server settings the users were checked with: they decide which authentication methods are in effect.
    bool allow_no_password TSA_GUARDED_BY(mutex) = false;
    bool allow_plaintext_password TSA_GUARDED_BY(mutex) = false;

    /// The users who could log in without a password when they were last checked,
    /// with the time when that login expires (`VALID UNTIL`), or 0 if it does not expire.
    UnorderedMapWithMemoryTracking<UUID, time_t> users TSA_GUARDED_BY(mutex);
    size_t num_users_without_expiry TSA_GUARDED_BY(mutex) = 0;
    MultiSetWithMemoryTracking<time_t> expiries TSA_GUARDED_BY(mutex);

    void clear() TSA_REQUIRES(mutex)
    {
        users.clear();
        num_users_without_expiry = 0;
        expiries.clear();
    }

    void remove(const UUID & id) TSA_REQUIRES(mutex)
    {
        auto it = users.find(id);
        if (it == users.end())
            return;

        if (it->second == 0)
            --num_users_without_expiry;
        else
            expiries.erase(expiries.find(it->second));
        users.erase(it);
    }

    /// `entity` is the current state of the user, or null if the user was dropped.
    /// If it throws, the set is left incomplete, and the caller has to make all users be read again.
    void update(const UUID & id, const AccessEntityPtr & entity) TSA_REQUIRES(mutex)
    {
        remove(id);

        const auto user = entity ? typeid_cast<UserPtr>(entity) : nullptr;
        if (!user || user->allowed_client_hosts.empty())
            return;

        const time_t now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
        time_t valid_until = 0;
        if (!IAccessStorage::acceptsEmptyPassword(
                *user, allow_no_password, allow_plaintext_password, now, &valid_until, /* probe_slow_hashes = */ false))
            return;

        users.emplace(id, valid_until);
        if (valid_until == 0)
            ++num_users_without_expiry;
        else
            expiries.insert(valid_until);
    }
};


UsersWithoutPassword::UsersWithoutPassword(const AccessControl & access_control_)
    : access_control(access_control_)
    , state(std::make_shared<State>())
{
}


UsersWithoutPassword::~UsersWithoutPassword()
{
    std::lock_guard lock(state->mutex);
    state->subscription.reset();
}


bool UsersWithoutPassword::exist(time_t now)
{
    std::lock_guard lock(state->mutex);

    const bool allow_no_password = access_control.isNoPasswordAllowed();
    const bool allow_plaintext_password = access_control.isPlaintextPasswordAllowed();

    if (!state->all_users_read || state->allow_no_password != allow_no_password
        || state->allow_plaintext_password != allow_plaintext_password)
    {
        state->all_users_read = false;

        /// The handler can still be called after the unsubscription (`AccessChangesNotifier::sendNotifications` calls
        /// the handlers outside of its lock), so it holds the state through a `weak_ptr`.
        /// A change made while the users are being read waits for `mutex` and is applied after them, so nothing is lost.
        if (!state->subscription)
        {
            state->subscription = access_control.subscribeForChanges<User>(
                [weak_state = std::weak_ptr<State>(state)](const std::vector<AccessChangesNotifier::Change> & changes)
                {
                    auto locked_state = weak_state.lock();
                    if (!locked_state)
                        return;

                    std::lock_guard handler_lock(locked_state->mutex);
                    /// Until the users are read, there is nothing to keep up to date: reading them picks up these changes.
                    if (!locked_state->all_users_read)
                        return;

                    try
                    {
                        for (const auto & change : changes)
                            locked_state->update(change.id, change.entity);
                    }
                    catch (...)
                    {
                        /// The set is incomplete now: the next check reads all users again.
                        locked_state->all_users_read = false;
                        throw;
                    }
                });
        }

        /// Start clean: a previous attempt may have thrown in the middle.
        state->clear();
        state->allow_no_password = allow_no_password;
        state->allow_plaintext_password = allow_plaintext_password;
        for (const UUID & id : access_control.findAll<User>())
            state->update(id, access_control.tryRead<User>(id));

        state->all_users_read = true;
    }

    /// A login is accepted while `now <= valid_until`.
    return state->num_users_without_expiry > 0 || (!state->expiries.empty() && now <= *state->expiries.rbegin());
}

}
