#include <Server/UsersWithoutPasswordWarning.h>

#include <Access/AccessControl.h>
#include <Access/IAccessStorage.h>
#include <Access/User.h>
#include <Core/BackgroundSchedulePool.h>
#include <Interpreters/Context.h>
#include <Parsers/StorageID.h>
#include <Common/Exception.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <IO/WriteHelpers.h>

#include <Poco/Net/IPAddress.h>

#include <fmt/format.h>

#include <algorithm>
#include <chrono>
#include <mutex>
#include <optional>
#include <unordered_map>


namespace DB
{

namespace
{

/// The longest delay of the re-check at the expiry of a reported login. A later expiry is re-scheduled from there,
/// which also copes with a changed system clock.
constexpr time_t max_expiry_recheck_delay_seconds = 24 * 60 * 60;

}

struct UsersWithoutPasswordWarning::State : public std::enable_shared_from_this<State>
{
    explicit State(ContextPtr global_context_)
        : global_context(global_context_)
    {
    }

    /// Re-checks if `changed`, or if the previous check failed. Never throws: a failed check is retried on the next call.
    void recheck(bool changed) TSA_REQUIRES(mutex);

    void scheduleRecheck(const Context & context, time_t at, time_t now) TSA_REQUIRES(mutex);

    const ContextWeakPtr global_context;
    const LoggerPtr log = getLogger("UsersWithoutPasswordWarning");

    std::mutex mutex;
    bool shut_down TSA_GUARDED_BY(mutex) = false;

    /// The non-loopback listeners.
    std::vector<Listener> listeners TSA_GUARDED_BY(mutex);

    /// The text of the warning that was passed to the context last; nullopt if it was removed.
    /// The warning is only touched when this text changes, so a `TRUNCATE TABLE system.warnings` lasts until then.
    std::optional<String> published_text TSA_GUARDED_BY(mutex);

    /// Whether the previous check failed, as a whole or for some users.
    bool pending TSA_GUARDED_BY(mutex) = false;

    /// The results of the previous check by user name. User entities are immutable, so the result for the same entity
    /// and settings is reused: a check runs on every change of any user.
    struct CheckedUser
    {
        UserPtr user;
        bool allow_no_password = false;
        bool allow_plaintext_password = false;
        bool accepts_empty_password = false;
        /// When the login with an empty password expires, 0 if never.
        time_t valid_until = 0;
    };
    std::unordered_map<String, CheckedUser> checked_users TSA_GUARDED_BY(mutex);

    /// Re-checks at the expiry of a reported login. Created on first use.
    BackgroundSchedulePoolTaskHolder expiry_task TSA_GUARDED_BY(mutex);

    /// Re-checks after a change of users. The check runs in the background, not in the thread of the query that changed a user:
    /// a warning logged there would also be sent to the client of that query.
    BackgroundSchedulePoolTaskHolder recheck_task TSA_GUARDED_BY(mutex);
};


void UsersWithoutPasswordWarning::State::recheck(bool changed)
{
    if (shut_down || (!changed && !pending))
        return;

    auto context = global_context.lock();
    if (!context)
        return;

    try
    {
        const time_t now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());
        std::optional<PreformattedMessage> warning;
        std::unordered_map<String, CheckedUser> new_checked_users;
        bool user_check_failed = false;
        time_t next_expiry = 0;

        if (!listeners.empty())
        {
            const auto & access_control = context->getAccessControl();
            const bool allow_no_password = access_control.isNoPasswordAllowed();
            const bool allow_plaintext_password = access_control.isPlaintextPasswordAllowed();

            size_t num_reported_users = 0;
            for (const auto & id : access_control.findAll<User>())
            {
                /// A user that cannot be checked is logged and not counted, so that it does not stop the check of the others.
                UserPtr user;
                try
                {
                    user = access_control.tryRead<User>(id);
                    /// A host restriction does not protect the user (see the header), only `HOST NONE` does.
                    if (!user || user->allowed_client_hosts.empty())
                        continue;

                    /// A user name in several access storages is counted once.
                    const String & user_name = user->getName();
                    if (new_checked_users.contains(user_name))
                        continue;

                    CheckedUser checked;
                    auto it = checked_users.find(user_name);
                    if (it != checked_users.end() && it->second.user == user && it->second.allow_no_password == allow_no_password
                        && it->second.allow_plaintext_password == allow_plaintext_password)
                    {
                        checked = it->second;
                    }
                    else
                    {
                        checked.user = user;
                        checked.allow_no_password = allow_no_password;
                        checked.allow_plaintext_password = allow_plaintext_password;
                        /// A `bcrypt_password` is not probed: each one costs a full verification of its hash.
                        /// An empty one is a deliberate setup anyway.
                        checked.accepts_empty_password = IAccessStorage::acceptsEmptyPassword(
                            *user, allow_no_password, allow_plaintext_password, now, &checked.valid_until, /* skip_bcrypt = */ true);
                    }
                    new_checked_users.emplace(user_name, checked);

                    /// Time only makes authentication methods expire: a login that has failed keeps failing for the same entity.
                    if (!checked.accepts_empty_password || (checked.valid_until && now > checked.valid_until))
                        continue;

                    ++num_reported_users;
                    if (checked.valid_until && (!next_expiry || checked.valid_until < next_expiry))
                        next_expiry = checked.valid_until;
                }
                catch (...)
                {
                    /// Logged once per series of failures, like a failure of the whole check.
                    if (!pending && !user_check_failed)
                        tryLogCurrentException(
                            log,
                            fmt::format(
                                "Cannot check whether user {} can connect without a password, will retry on the next change of access entities",
                                user ? backQuote(user->getName()) : toString(id)));
                    user_check_failed = true;
                }
            }

            /// Only the number of users: the warning is visible to those who can read `system.warnings` without the privilege
            /// to see the users, and the name of a user without a password is enough to log in.
            if (num_reported_users)
            {
                warning = PreformattedMessage::create(
                    "The server listens on {}, and {} {} can connect without a password. "
                    "Set a password for them. Restricting the hosts they can connect from (`<networks>` in users.xml, `HOST` in SQL) "
                    "is not enough: a query can make the server connect to itself or to the other servers of its clusters as any user, "
                    "for example with the `remote` table function.",
                    quoteString(listeners.front().host),
                    num_reported_users,
                    num_reported_users == 1 ? "user" : "users");
            }
        }

        std::optional<String> text;
        if (warning)
            text = warning->text;
        if (text != published_text)
        {
            context->addOrUpdateWarningMessage(Context::WarningType::USERS_WITHOUT_PASSWORD, warning);
            published_text = std::move(text);
        }

        checked_users = std::move(new_checked_users);
        if (next_expiry)
            scheduleRecheck(*context, next_expiry, now);
        pending = user_check_failed;
    }
    catch (...)
    {
        /// Keep the previous state of the warning. Logged once per series of failures.
        if (!pending)
            tryLogCurrentException(log, "Cannot check for users without a password, will retry on the next change of access entities");
        pending = true;
    }
}


void UsersWithoutPasswordWarning::State::scheduleRecheck(const Context & context, time_t at, time_t now)
{
    if (!expiry_task)
    {
        expiry_task = context.getSchedulePool()->createTask(
            StorageID::createEmpty(),
            "UsersWithoutPasswordWarning",
            [weak_state = weak_from_this()]
            {
                if (auto locked_state = weak_state.lock())
                {
                    std::lock_guard lock(locked_state->mutex);
                    locked_state->recheck(/* changed = */ true);
                }
            });
    }

    /// A login is accepted while `now <= valid_until`.
    const time_t delay_seconds = std::clamp<time_t>(at + 1 - now, 1, max_expiry_recheck_delay_seconds);
    expiry_task->scheduleAfter(static_cast<size_t>(delay_seconds) * 1000);
}


UsersWithoutPasswordWarning::UsersWithoutPasswordWarning(ContextPtr global_context)
    : state(std::make_shared<State>(global_context))
{
    {
        std::lock_guard lock(state->mutex);
        state->recheck_task = global_context->getSchedulePool()->createTask(
            StorageID::createEmpty(),
            "UsersWithoutPasswordWarning",
            [weak_state = std::weak_ptr<State>(state)]
            {
                if (auto locked_state = weak_state.lock())
                {
                    std::lock_guard task_lock(locked_state->mutex);
                    locked_state->recheck(/* changed = */ true);
                }
            });
    }

    /// `AccessChangesNotifier::sendNotifications` calls the handlers outside of its lock, so the handler can still be called
    /// after the unsubscription: it holds the state through a `weak_ptr`.
    subscription = global_context->getAccessControl().subscribeForChanges<User>(
        [weak_state = std::weak_ptr<State>(state)](const std::vector<AccessChangesNotifier::Change> & changes)
        {
            if (auto locked_state = weak_state.lock())
            {
                std::lock_guard lock(locked_state->mutex);
                /// By-type handlers are also called with an empty batch, which only retries a failed check.
                if (!locked_state->shut_down && (!changes.empty() || locked_state->pending))
                    locked_state->recheck_task->schedule();
            }
        });
}


UsersWithoutPasswordWarning::~UsersWithoutPasswordWarning()
{
    subscription.reset();

    BackgroundSchedulePoolTaskHolder expiry_task;
    BackgroundSchedulePoolTaskHolder recheck_task;
    {
        std::lock_guard lock(state->mutex);
        state->shut_down = true;
        expiry_task = std::move(state->expiry_task);
        recheck_task = std::move(state->recheck_task);
    }
    /// The task holders wait for a running re-check, which takes the lock, so they are destroyed after the lock is released.
}


void UsersWithoutPasswordWarning::setListeners(const std::vector<Listener> & listeners)
{
    try
    {
        std::vector<Listener> non_loopback_listeners;
        for (const auto & listener : listeners)
        {
            if (!isLoopbackHost(listener.host))
                non_loopback_listeners.push_back(listener);
        }

        std::lock_guard lock(state->mutex);
        state->listeners = std::move(non_loopback_listeners);
        /// A check can read every user and verify expensive password hashes. Use the same
        /// background task as access changes so opening listeners does not wait for the scan.
        state->recheck_task->schedule();
    }
    catch (...)
    {
        tryLogCurrentException(state->log, "Cannot update the listeners");
    }
}


bool UsersWithoutPasswordWarning::isLoopbackHost(const String & host)
{
    Poco::Net::IPAddress address;
    if (!Poco::Net::IPAddress::tryParse(host, address))
        return equalsCaseInsensitive(host, "localhost");

    /// `::ffff:127.0.0.1` is the IPv4 loopback address of a dual-stack socket.
    if (address.family() == Poco::Net::IPAddress::IPv6 && address.isIPv4Mapped())
        address = Poco::Net::IPAddress(reinterpret_cast<const char *>(address.addr()) + 12, 4);

    return address.isLoopback();
}

}
