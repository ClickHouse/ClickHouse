#include <Interpreters/Session.h>

#include <base/isSharedPtrUnique.h>
#include <Access/AccessControl.h>
#include <Access/Common/AccessRightsElement.h>
#include <Access/Credentials.h>
#include <Access/ContextAccess.h>
#include <Access/User.h>
#include <Access/Role.h>
#include <Common/logger_useful.h>
#include <Common/Exception.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/ThreadPool.h>
#include <Common/setThreadName.h>
#include <Common/SipHash.h>
#include <Common/scope_guard_safe.h>
#include <Common/Crypto/X509Certificate.h>
#include <IO/WriteHelpers.h>
#include <Core/Settings.h>
#include <Core/UUID.h>
#include <Interpreters/SessionTracker.h>
#include <Interpreters/Context.h>
#include <Interpreters/SessionLog.h>
#include <Interpreters/Cluster.h>


#include <condition_variable>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <vector>

#include <fmt/ranges.h>


namespace DB
{
namespace Setting
{
    extern const SettingsBool allow_ddl;
    extern const SettingsUInt64 max_sessions_for_user;
    extern const SettingsBool push_external_roles_in_interserver_queries;
    extern const SettingsUInt64 readonly;
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int SESSION_NOT_FOUND;
    extern const int SESSION_IS_LOCKED;
    extern const int USER_EXPIRED;
    extern const int ACCESS_DENIED;
    extern const int INVALID_TRANSACTION;
}


class NamedSessionsStorage;

/// Named sessions are local to users and to the `GRANTS` limit of the authentication method,
/// because the retained state, e.g. temporary tables, is not checked against that limit.
struct NamedSessionKey
{
    UUID user_id;
    String session_id;
    std::optional<String> authentication_grants;

    bool operator==(const NamedSessionKey &) const = default;
};

static NamedSessionKey makeNamedSessionKey(
    const UUID & user_id, const String & session_id, const std::shared_ptr<const AccessRightsElements> & authentication_grants)
{
    return {user_id, session_id, authentication_grants ? std::optional<String>(authentication_grants->toStringPrecise()) : std::nullopt};
}

/// Named sessions. The user could specify session identifier to reuse settings and temporary tables in subsequent requests.
struct NamedSessionData
{
    NamedSessionKey key;
    ContextMutablePtr context;
    std::chrono::steady_clock::duration timeout;
    std::chrono::steady_clock::time_point close_time_bucket{};
    NamedSessionsStorage & parent;

    NamedSessionData(NamedSessionKey key_, ContextPtr context_, std::chrono::steady_clock::duration timeout_, NamedSessionsStorage & parent_)
        : key(std::move(key_)), context(Context::createCopy(context_)), timeout(timeout_), parent(parent_)
    {}

    void release();
};

class NamedSessionsStorage
{
public:
    using Key = NamedSessionKey;

    static NamedSessionsStorage & instance()
    {
        static NamedSessionsStorage the_instance;
        return the_instance;
    }

    ~NamedSessionsStorage()
    {
        try
        {
            shutdown();
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }

    void shutdown()
    {
        {
            std::lock_guard lock{mutex};
            sessions.clear();
            if (!thread.joinable())
                return;
            quit = true;
        }

        cond.notify_one();
        thread.join();
    }

    /// Find existing session or create a new.
    std::pair<std::shared_ptr<NamedSessionData>, bool> acquireSession(
        const ContextPtr & global_context,
        const Key & key,
        std::chrono::steady_clock::duration timeout,
        bool throw_if_not_found)
    {
        std::unique_lock lock(mutex);

        auto it = sessions.find(key);
        if (it == sessions.end())
        {
            if (throw_if_not_found)
                throw Exception(ErrorCodes::SESSION_NOT_FOUND, "Session {} not found", key.session_id);

            /// Create a new session from current context.
            it = sessions.insert(std::make_pair(key, std::make_shared<NamedSessionData>(key, global_context, timeout, *this))).first;
            const auto & session = it->second;

            if (!thread.joinable())
                thread = ThreadFromGlobalPool{&NamedSessionsStorage::cleanThread, this};

            LOG_TRACE(log, "Create new session with session_id: {}, user_id: {}", key.session_id, key.user_id);

            return {session, true};
        }

        /// Use existing session.
        const auto & session = it->second;

        LOG_TRACE(log, "Reuse session from storage with session_id: {}, user_id: {}", key.session_id, key.user_id);

        if (!isSharedPtrUnique(session))
            throw Exception(ErrorCodes::SESSION_IS_LOCKED, "Session {} is locked by a concurrent client", key.session_id);

        if (session->close_time_bucket != std::chrono::steady_clock::time_point{})
        {
            auto bucket_it = close_time_buckets.find(session->close_time_bucket);
            auto & bucket_sessions = bucket_it->second;
            bucket_sessions.erase(key);
            if (bucket_sessions.empty())
                close_time_buckets.erase(bucket_it);

            session->close_time_bucket = std::chrono::steady_clock::time_point{};
        }

        return {session, false};
    }

    void releaseSession(NamedSessionData & session)
    {
        std::unique_lock lock(mutex);
        scheduleCloseSession(session, lock);
    }

    void releaseAndCloseSession(const Key & key, std::shared_ptr<NamedSessionData> & session_data)
    {
        std::unique_lock lock(mutex);
        session_data = nullptr;

        auto it = sessions.find(key);
        if (it == sessions.end())
        {
            LOG_INFO(log, "Session {} not found for user {}, probably it's already closed", key.session_id, key.user_id);
            return;
        }

        if (!isSharedPtrUnique(it->second))
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Cannot close session {} with refcount {}", key.session_id, it->second.use_count());

        sessions.erase(it);
    }

private:
    class SessionKeyHash
    {
    public:
        size_t operator()(const Key & key) const
        {
            SipHash hash;
            hash.update(key.user_id);
            hash.update(key.session_id.size());
            hash.update(key.session_id);
            hash.update(key.authentication_grants.has_value());
            if (key.authentication_grants)
            {
                hash.update(key.authentication_grants->size());
                hash.update(*key.authentication_grants);
            }
            return hash.get64();
        }
    };

    using Container = std::unordered_map<Key, std::shared_ptr<NamedSessionData>, SessionKeyHash>;
    Container sessions;

    // Ordered map of close times for sessions, grouped by the next multiple of close_interval
    using CloseTimes = std::map<std::chrono::steady_clock::time_point, std::unordered_set<Key, SessionKeyHash>>;
    CloseTimes close_time_buckets;

    constexpr static std::chrono::steady_clock::duration close_interval = std::chrono::milliseconds(1000);
    constexpr static std::chrono::nanoseconds::rep close_interval_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(close_interval).count();

    void scheduleCloseSession(NamedSessionData & session, std::unique_lock<std::mutex> &)
    {
        chassert(session.close_time_bucket == std::chrono::steady_clock::time_point{});

        const auto session_close_time = std::chrono::steady_clock::now() + session.timeout;
        const auto session_close_time_ns = std::chrono::duration_cast<std::chrono::nanoseconds>(session_close_time.time_since_epoch()).count();
        const auto bucket_padding = close_interval - std::chrono::nanoseconds(session_close_time_ns % close_interval_ns);
        const auto close_time_bucket = session_close_time + bucket_padding;

        session.close_time_bucket = close_time_bucket;
        auto & bucket_sessions = close_time_buckets[close_time_bucket];
        bucket_sessions.insert(session.key);

        LOG_TEST(log, "Schedule closing session with session_id: {}, user_id: {}",
            session.key.session_id, session.key.user_id);
    }

    void cleanThread()
    {
        DB::setThreadName(ThreadName::SESSION_CLEANUP);
        std::unique_lock lock{mutex};
        while (!quit)
        {
            auto closed_sessions = closeSessions(lock);
            lock.unlock();
            closed_sessions.clear();
            lock.lock();
            if (cond.wait_for(lock, close_interval, [this]() -> bool { return quit; }))
                break;
        }
    }

    std::vector<std::shared_ptr<NamedSessionData>> closeSessions(std::unique_lock<std::mutex> & lock)
    {
        std::vector<std::shared_ptr<NamedSessionData>> closed_sessions;
        const auto now = std::chrono::steady_clock::now();

        for (auto bucket_it = close_time_buckets.begin(); bucket_it != close_time_buckets.end(); bucket_it = close_time_buckets.erase(bucket_it))
        {
            const auto & [time_bucket, session_keys] = *bucket_it;
            if (time_bucket > now)
                break;

            for (const auto & key : session_keys)
            {
                const auto & session_it = sessions.find(key);

                if (session_it == sessions.end())
                    continue;

                const auto & session = session_it->second;

                if (session.use_count() != 1)
                {
                    /// We can get here only if the session is still in use somehow. But since we don't allow concurrent usage
                    /// of the same session, the only way we can get here is when the session was released, but the pointer
                    /// wasn't reset yet. And since the pointer is reset without a lock, it's technically possible to get
                    /// into a situation when refcount > 1. In this case, we want to delay closing the session, but set the
                    /// timeout to 0 explicitly. This should be a very rare situation, since in order for it to happen, we should
                    /// have a session timeout less than close_interval, and also be able to reach this code before
                    /// resetting a pointer.
                    LOG_TEST(log, "Delay closing session with session_id: {}, user_id: {}, refcount: {}",
                        key.session_id, key.user_id, session.use_count());

                    session->timeout = std::chrono::steady_clock::duration{0};
                    session->close_time_bucket = std::chrono::steady_clock::time_point{};
                    scheduleCloseSession(*session, lock);
                    continue;
                }

                LOG_TRACE(log, "Close session with session_id: {}, user_id: {}", key.session_id, key.user_id);
                closed_sessions.push_back(session);
                sessions.erase(session_it);
            }
        }

        return closed_sessions;
    }

    std::mutex mutex;
    std::condition_variable cond;
    ThreadFromGlobalPool thread;
    bool quit = false;

    LoggerPtr log = getLogger("NamedSessionsStorage");
};


void NamedSessionData::release()
{
    parent.releaseSession(*this);
}

void Session::shutdownNamedSessions()
{
    NamedSessionsStorage::instance().shutdown();
}

Session::Session(const ContextPtr & global_context_, ClientInfo::Interface interface_, bool is_secure, const std::string & certificate)
    : auth_id(UUIDHelpers::generateV4()),
      global_context(global_context_),
      log(getLogger(String{magic_enum::enum_name(interface_)} + "-Session-" + toString(auth_id)))
{
    prepared_client_info.emplace();
    prepared_client_info->interface = interface_;
    prepared_client_info->is_secure = is_secure;
    prepared_client_info->certificate = certificate;
}

Session::~Session()
{
    /// Early release a NamedSessionData.
    if (named_session)
        named_session->release();

    if (notified_session_log_about_login)
    {
        LOG_DEBUG(log, "{} Logout, user_id: {}", toString(auth_id), toString(user_id.value_or(UUID{})));
        if (auto session_log = getSessionLog())
        {
            session_log->addLogOut(auth_id, user, user_authenticated_with, getClientInfo(), certificate_info);
        }
    }
}

std::unordered_set<AuthenticationType> Session::getAuthenticationTypes(const String & user_name) const
{
    std::unordered_set<AuthenticationType> authentication_types;

    const auto user_to_query = global_context->getAccessControl().read<User>(user_name);

    for (const auto & authentication_method : user_to_query->authentication_methods)
    {
        authentication_types.insert(authentication_method.getType());
    }

    return authentication_types;
}

std::unordered_set<AuthenticationType> Session::getAuthenticationTypesOrLogInFailure(const String & user_name) const
{
    try
    {
        return getAuthenticationTypes(user_name);
    }
    catch (const Exception & e)
    {
        LOG_ERROR(log, "{} Authentication failed with error: {}", toString(auth_id), e.what());
        if (auto session_log = getSessionLog())
            session_log->addLoginFailure(auth_id, getClientInfo(), user_name, e, certificate_info);

        throw;
    }
}

void Session::authenticate(const String & user_name, const String & password, const Poco::Net::SocketAddress & address, const std::optional<Poco::Net::SocketAddress> & connection_address, const Strings & external_roles_)
{
    authenticate(BasicCredentials{user_name, password}, address, connection_address, external_roles_);
}

void Session::authenticate(const Credentials & credentials_, const Poco::Net::SocketAddress & address_, const std::optional<Poco::Net::SocketAddress> & connection_address, const Strings & external_roles_)
{
    if (session_context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "If there is a session context it must be created after authentication");

    if (session_tracker_handle)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Session tracker handle was created before authentication finish");

    auto address = address_;
    if ((address == Poco::Net::SocketAddress{}) && (prepared_client_info->interface == ClientInfo::Interface::LOCAL))
        address = Poco::Net::SocketAddress{"127.0.0.1", 0};

    LOG_DEBUG(log, "Authenticating user '{}' from {}",
            credentials_.getUserName(), address.toString());

    AuthResult auth_result;
    try
    {
        auth_result = global_context->getAccessControl().authenticate(credentials_, address.host(), getClientInfo());
        user_id = auth_result.user_id;
        user_authenticated_with = auth_result.authentication_data;
        settings_from_auth_server = auth_result.settings;
        LOG_DEBUG(log, "{} Authenticated with global context as user {}",
                toString(auth_id), toString(*user_id));

        if (!external_roles_.empty() && global_context->getSettingsRef()[Setting::push_external_roles_in_interserver_queries])
        {
            external_roles = global_context->getAccessControl().find<Role>(external_roles_);

            LOG_DEBUG(log, "User {} has external_roles applied: [{}] ({})",
                      toString(*user_id), fmt::join(external_roles_, ", "), external_roles_.size());
        }
    }
    catch (const Exception & e)
    {
        onAuthenticationFailure(credentials_.getUserName(), address, e);
        throw;
    }

    chassert(!auth_result.user_name.empty());
    prepared_client_info->current_user = auth_result.user_name;
    prepared_client_info->authenticated_user = auth_result.user_name;
    prepared_client_info->current_address = Poco::Net::SocketAddress(address);
    prepared_client_info->connection_address = Poco::Net::SocketAddress(connection_address ? *connection_address : address);
}

void Session::checkIfUserIsStillValid() const
{
    if (const auto valid_until = user_authenticated_with.getValidUntil())
    {
        const time_t now = std::chrono::system_clock::to_time_t(std::chrono::system_clock::now());

        if (now > valid_until)
            throw Exception(ErrorCodes::USER_EXPIRED, "Authentication method used has expired");
    }
}

std::shared_ptr<const AccessRightsElements> Session::getAuthenticationGrants() const
{
    const auto & grants = user_authenticated_with.getGrants();
    if (grants.structurallyEmpty())
        return nullptr;
    return std::make_shared<const AccessRightsElements>(grants);
}

time_t Session::getAuthenticationValidUntil() const
{
    return user_authenticated_with.getValidUntil();
}

void Session::onAuthenticationFailure(const std::optional<String> & user_name, const Poco::Net::SocketAddress & address_, const Exception & e)
{
    LOG_DEBUG(log, "Authentication failed with error: {}", e.what());
    if (auto session_log = getSessionLog())
    {
        /// Add source address to the log
        auto info_for_log = *prepared_client_info;
        info_for_log.current_address = Poco::Net::SocketAddress(address_);
        session_log->addLoginFailure(auth_id, info_for_log, user_name, e, certificate_info);
    }
}

void Session::setClientCertificate(const X509Certificate & certificate)
{
    ClientCertificateInfo info;

    auto subjects = certificate.extractAllSubjects();
    for (auto type : {X509Certificate::Subjects::Type::CN, X509Certificate::Subjects::Type::SAN})
        for (const auto & subject : subjects.at(type))
            info.subjects.push_back(subjects.toString(type) + ":" + subject);

    info.serial = certificate.serialNumber();
    info.issuer = certificate.issuerName();
    info.not_before = certificate.notBefore();
    info.not_after = certificate.notAfter();

    certificate_info = std::move(info);
}

const ClientInfo & Session::getClientInfo() const
{
    return session_context ? session_context->getClientInfo() : *prepared_client_info;
}

void Session::setClientInfo(const ClientInfo & client_info)
{
    if (session_context)
        session_context->setClientInfo(client_info);
    else
        prepared_client_info = client_info;
}

void Session::setClientName(const String & client_name)
{
    if (session_context)
        session_context->setClientName(client_name);
    else
        prepared_client_info->client_name = client_name;
}

void Session::setClientInterface(ClientInfo::Interface interface)
{
    if (session_context)
        session_context->setClientInterface(interface);
    else
        prepared_client_info->interface = interface;
}

void Session::setClientVersion(UInt64 client_version_major, UInt64 client_version_minor, UInt64 client_version_patch, unsigned client_tcp_protocol_version)
{
    if (session_context)
    {
        session_context->setClientVersion(client_version_major, client_version_minor, client_version_patch, client_tcp_protocol_version);
    }
    else
    {
        prepared_client_info->client_version_major = client_version_major;
        prepared_client_info->client_version_minor = client_version_minor;
        prepared_client_info->client_version_patch = client_version_patch;
        prepared_client_info->client_tcp_protocol_version = client_tcp_protocol_version;
    }
}

void Session::setClientConnectionId(uint32_t connection_id)
{
    if (session_context)
        session_context->setClientConnectionId(connection_id);
    else
        prepared_client_info->connection_id = connection_id;
}

void Session::setHTTPClientInfo(const Poco::Net::HTTPRequest & request)
{
    if (session_context)
        session_context->setHTTPClientInfo(request);
    else
        prepared_client_info->setFromHTTPRequest(request);
}

void Session::setTLSServerNameIndication(const String & tls_sni)
{
    if (session_context)
        session_context->setTLSServerNameIndication(tls_sni);
    else
        prepared_client_info->tls_sni = tls_sni;
}

void Session::setTLSConnectionParameters(const TLSConnectionParameters & tls)
{
    if (session_context)
    {
        session_context->setTLSConnectionParameters(tls);
    }
    else
    {
        prepared_client_info->tls_version = tls.version;
        prepared_client_info->tls_cipher = tls.cipher;
        prepared_client_info->tls_group = tls.group;
    }
}

void Session::setForwardedFor(const String & forwarded_for)
{
    if (session_context)
        session_context->setForwardedFor(forwarded_for);
    else
        prepared_client_info->forwarded_for = forwarded_for;
}

void Session::setQuotaClientKey(const String & quota_key)
{
    if (session_context)
        session_context->setQuotaClientKey(quota_key);
    else
        prepared_client_info->quota_key = quota_key;
}

void Session::setConnectionClientVersion(UInt64 client_version_major, UInt64 client_version_minor, UInt64 client_version_patch, unsigned client_tcp_protocol_version)
{
    if (session_context)
    {
        session_context->setConnectionClientVersion(client_version_major, client_version_minor, client_version_patch, client_tcp_protocol_version);
    }
    else
    {
        prepared_client_info->connection_client_version_major = client_version_major;
        prepared_client_info->connection_client_version_minor = client_version_minor;
        prepared_client_info->connection_client_version_patch = client_version_patch;
        prepared_client_info->connection_tcp_protocol_version = client_tcp_protocol_version;
    }
}

const OpenTelemetry::TracingContext & Session::getClientTraceContext() const
{
    if (session_context)
        return session_context->getClientTraceContext();
    return prepared_client_info->client_trace_context;
}

OpenTelemetry::TracingContext & Session::getClientTraceContext()
{
    if (session_context)
        return session_context->getClientTraceContext();
    return prepared_client_info->client_trace_context;
}

ContextMutablePtr Session::makeSessionContext()
{
    if (session_context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Session context already exists");
    if (query_context_created)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Session context must be created before any query context");
    if (!user_id)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Session context must be created after authentication");
    if (session_tracker_handle)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Session tracker handle was created before making session");

    LOG_DEBUG(log, "Creating session context with user_id: {}",
            toString(*user_id));

    /// Make a new session context with the prepared client info.
    ContextMutablePtr new_session_context = createSessionContextForUser(*prepared_client_info);
    prepared_client_info.reset();

    /// Session context is ready.
    session_context = new_session_context;
    user = session_context->getUser();

    session_tracker_handle = session_context->getSessionTracker().trackSession(
        *user_id,
        {},
        session_context->getSettingsRef()[Setting::max_sessions_for_user]);

    applySettingsFromAuthServer(session_context);

    recordLoginSuccess(session_context);

    return session_context;
}

void Session::resetSessionContext(const String & handshake_database)
{
    if (!session_context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Session context must exist to be reset");
    if (named_session)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Named session context cannot be reset");
    if (!user_id)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Session context must be reset after authentication");

    /// The caller must end the transaction first, so that it is not rolled back without notice.
    if (session_context->getCurrentTransaction())
        throw Exception(ErrorCodes::INVALID_TRANSACTION,
            "Cannot reset the session inside a transaction. Run `COMMIT` or `ROLLBACK` first");

    checkIfUserIsStillValid();

    /// SQL cannot undo `EXECUTE AS`, `readonly` and `allow_ddl = 0`. A session can use them to drop rights
    /// before it runs less trusted SQL, so a reset must not give these rights back.
    if (session_context->getUserID() != user_id)
    {
        const auto & current_client_info = session_context->getClientInfo();
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Cannot reset the session while it runs as user {} after `EXECUTE AS`. "
            "Only a session that runs as the authenticated user {} can be reset. Open a new connection",
            current_client_info.current_user, current_client_info.authenticated_user);
    }

    LOG_DEBUG(log, "{} Resetting session context, user_id: {}", toString(auth_id), toString(*user_id));

    ContextMutablePtr new_session_context = createSessionContextForUser(session_context->getClientInfo());
    applySettingsFromAuthServer(new_session_context);

    const auto & old_settings = session_context->getSettingsRef();
    const auto & new_settings = new_session_context->getSettingsRef();
    const UInt64 old_readonly = old_settings[Setting::readonly].value;
    const UInt64 new_readonly = new_settings[Setting::readonly].value;
    if (old_readonly && old_readonly != new_readonly)
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Cannot reset the session, because it would change `readonly` from {} to {}. Open a new connection",
            old_readonly, new_readonly);
    if (!old_settings[Setting::allow_ddl].value && new_settings[Setting::allow_ddl].value)
        throw Exception(ErrorCodes::ACCESS_DENIED,
            "Cannot reset the session, because it would change `allow_ddl` from 0 to 1. Open a new connection");

    applyHandshakeDatabase(new_session_context, handshake_database);

    /// Everything that can throw is done before the new context replaces the current one.
    auto new_user = new_session_context->getUser();
    if (auto session_log = getSessionLog())
        session_log->addReset(auth_id,
                              new_session_context->getSettingsRef(),
                              new_session_context->getAccess()->getAccess(),
                              new_session_context->getClientInfo(),
                              new_user,
                              user_authenticated_with,
                              certificate_info);

    /// The user ID does not change, so the session tracker handle stays valid.
    /// The old context is destroyed at the end of the scope, together with its temporary tables.
    session_context.swap(new_session_context);
    user.swap(new_user);
}

void Session::applyHandshakeDatabase(const ContextMutablePtr & context, const String & database)
{
    if (database.empty())
        return;

    /// `database` is a real setting, so enforce its constraints on the connect-time
    /// database too: a profile that makes `database` `const` or restricts its values
    /// must reject a database chosen in the connection handshake consistently with
    /// `USE`, `SET database = ...` and the HTTP `?database=...` parameter.
    SettingsChanges database_change;
    database_change.setSetting("database", database);
    context->checkSettingsConstraints(database_change, SettingSource::QUERY);
    context->setCurrentDatabase(database);
}

ContextMutablePtr Session::createSessionContextForUser(const ClientInfo & client_info) const
{
    ContextMutablePtr new_session_context = Context::createCopy(global_context);
    new_session_context->makeSessionContext();
    new_session_context->setClientInfo(client_info);

    /// Set user information for the new context: current profiles, roles, access rights.
    new_session_context->setUser(*user_id, external_roles, getAuthenticationGrants(), getAuthenticationValidUntil());

    return new_session_context;
}

void Session::applySettingsFromAuthServer(const ContextMutablePtr & context) const
{
    /// The check removes the settings that keep their current value from the list. A reset needs the full list,
    /// because the profile of the user can have other values by then.
    SettingsChanges changes = settings_from_auth_server;
    // Use QUERY source as for SET query for a session
    context->checkSettingsConstraints(changes, SettingSource::QUERY);
    context->applySettingsChanges(changes);
}

ContextMutablePtr Session::makeSessionContext(const String & session_name_, std::chrono::steady_clock::duration timeout_, bool session_check_)
{
    if (session_context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Session context already exists");
    if (query_context_created)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Session context must be created before any query context");
    if (!user_id)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Session context must be created after authentication");
    if (session_tracker_handle)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Session tracker handle was created before making session");

    LOG_DEBUG(log, "Creating named session context with name: {}, user_id: {}",
            session_name_, toString(*user_id));

    /// Make a new session context OR
    /// if the same key was used before then just get a previously created session context.
    const auto key = makeNamedSessionKey(*user_id, session_name_, getAuthenticationGrants());
    std::shared_ptr<NamedSessionData> new_named_session;
    bool new_named_session_created = false;
    std::tie(new_named_session, new_named_session_created)
        = NamedSessionsStorage::instance().acquireSession(global_context, key, timeout_, session_check_);

    /// `acquireSession` unschedules the expiry of the session and only `release` schedules it again.
    SCOPE_EXIT_SAFE({
        if (!named_session)
            new_named_session->release();
    });

    auto new_session_context = new_named_session->context;
    new_session_context->makeSessionContext();

    /// Copy prepared client info to the session context, no matter it's been just created or not.
    /// If we continue using a previously created session context found by session ID
    /// it's necessary to replace the client info in it anyway, because it contains actual connection information (client address, etc.)
    new_session_context->setClientInfo(*prepared_client_info);
    prepared_client_info.reset();

    auto access = new_session_context->getAccess();
    UInt64 max_sessions_for_user = 0;
    /// Set user information for the new context: current profiles, roles, access rights.
    /// A reused context keeps its own user, which `EXECUTE AS` may have switched.
    if (!access->tryGetUser())
    {
        const UUID session_user_id = new_session_context->getUserID().value_or(*user_id);
        /// External roles belong to the credential, so the user switched to by `EXECUTE AS` does not get them.
        new_session_context->setUser(
            session_user_id,
            session_user_id == *user_id ? external_roles : std::vector<UUID>{},
            getAuthenticationGrants(),
            getAuthenticationValidUntil());
        max_sessions_for_user = new_session_context->getSettingsRef()[Setting::max_sessions_for_user];
    }
    else
    {
        /// The session context is reused, but the current connection could be authenticated with
        /// a different authentication method than the one which created the session. The access rights
        /// limit must correspond to the method used by this connection: otherwise reattaching to a named session
        /// would allow a credential with the GRANTS clause to use the full access rights of the user.
        new_session_context->setAuthenticationGrants(getAuthenticationGrants());
        /// The per-method expiry follows the same reasoning: the reused context must fail closed on the
        /// expiry of the method used by this connection, not the one that originally created the session.
        new_session_context->setAuthenticationValidUntil(getAuthenticationValidUntil());

        // Always get setting from profile
        // profile can be changed by ALTER PROFILE during single session
        auto settings = access->getDefaultSettings();
        const Field * max_session_for_user_field = settings.tryGet("max_sessions_for_user");
        if (max_session_for_user_field)
            max_sessions_for_user = max_session_for_user_field->safeGet<UInt64>();
    }

    /// Session context is ready.
    session_context = std::move(new_session_context);
    named_session = new_named_session;
    named_session_created = new_named_session_created;
    user = session_context->getUser();

    session_tracker_handle = session_context->getSessionTracker().trackSession(
        *user_id,
        { session_name_ },
        max_sessions_for_user);

    recordLoginSuccess(session_context);

    return session_context;
}

ContextMutablePtr Session::makeQueryContext(const ClientInfo & query_client_info) const
{
    return makeQueryContextImpl(&query_client_info, nullptr);
}

ContextMutablePtr Session::makeQueryContext(ClientInfo && query_client_info) const
{
    return makeQueryContextImpl(nullptr, &query_client_info);
}

ContextMutablePtr Session::makeDetachedQueryContext(const ClientInfo & query_client_info) const
{
    return makeQueryContextImpl(&query_client_info, nullptr, /* detached= */ true);
}

std::shared_ptr<SessionLog> Session::getSessionLog() const
{
    // take it from global context, since it outlives the Session and always available.
    // please note that server may have session_log disabled, hence this may return nullptr.
    return global_context->getSessionLog();
}

ContextMutablePtr Session::makeQueryContextImpl(const ClientInfo * client_info_to_copy, ClientInfo * client_info_to_move, bool detached) const
{
    if (!user_id && getClientInfo().interface != ClientInfo::Interface::TCP_INTERSERVER)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Query context must be created after authentication");

    /// The authentication method's `VALID UNTIL` must be enforced per query, not only at login:
    /// stateful protocols (MySQL, PostgreSQL, native TCP, gRPC, Arrow Flight) authenticate once and
    /// then create a query context per command, so an expired credential must stop working here.
    /// Interserver connections replay an already-checked initiator identity, so they are exempt.
    if (getClientInfo().interface != ClientInfo::Interface::TCP_INTERSERVER)
        checkIfUserIsStillValid();

    /// We can create a query context either from a session context or from a global context.
    const bool from_session_context = static_cast<bool>(session_context) && !detached;

    /// Create a new query context.
    ContextMutablePtr query_context = Context::createCopy(from_session_context ? session_context : global_context);
    query_context->makeQueryContext();

    if (auto query_context_user = query_context->getAccess()->tryGetUser())
    {
        LOG_TRACE(log, "{} Creating query context from {} context, user_id: {}, parent context user: {}",
                  toString(auth_id),
                  from_session_context ? "session" : "global",
                  toString(*user_id),
                  query_context_user->getName());
    }

    /// Copy the specified client info to the new query context.
    if (client_info_to_move)
        query_context->setClientInfo(*client_info_to_move);
    else if (client_info_to_copy && (client_info_to_copy != &getClientInfo()))
        query_context->setClientInfo(*client_info_to_copy);
    else if (detached && session_context)
        query_context->setClientInfo(getClientInfo());

    /// Copy current user's name and address if it was authenticated after query_client_info was initialized.
    if (prepared_client_info && !prepared_client_info->current_user.empty())
    {
        query_context->setCurrentUserName(prepared_client_info->current_user);
        query_context->setCurrentAddress(*prepared_client_info->current_address);
    }

    /// The session's client info has the names from the login, and the user may have been renamed since.
    if (session_context && user_id)
    {
        if (auto user_name = global_context->getAccessControl().tryReadName(*user_id))
        {
            query_context->setCurrentUserName(*user_name);
            query_context->setAuthenticatedUserName(*user_name);
        }
    }

    /// The client info names the authenticated user, while `EXECUTE AS` may have switched the session context's user.
    if (const auto session_user_id = session_context ? session_context->getUserID() : std::nullopt;
        session_user_id && session_user_id != user_id)
        query_context->setCurrentUserName(global_context->getAccessControl().read<User>(*session_user_id)->getName());

    /// Set parameters of initial query.
    if (query_context->getClientInfo().query_kind == ClientInfo::QueryKind::NO_QUERY)
    {
        query_context->setQueryKind(ClientInfo::QueryKind::INITIAL_QUERY);

        /// A query initiated at this server through an interface that does not report a client
        /// version (e.g. a raw HTTP request via `curl`, or a MySQL/PostgreSQL client) leaves the
        /// version at 0.0.0.
        query_context->setInitiatorVersionIfUnset();
    }

    if (query_context->getClientInfo().query_kind == ClientInfo::QueryKind::INITIAL_QUERY ||
        /// Some places can send SECONDARY_QUERY with initial_user empty (e.g. dictionaries), and this is OK,
        /// it should not block subsequent queries over TCP_INTERSERVER in this session
        /// (Connection::sendQuery() forbids forwarding if initial_user != current_user)
        (query_context->getClientInfo().initial_user.empty() && !query_context->getClientInfo().current_user.empty()))
    {
        query_context->setInitialUserName(query_context->getClientInfo().current_user);
        query_context->setInitialAddress(*query_context->getClientInfo().current_address);
    }

    /// On a secret interserver query, enable the initiator's current roles (external, bypassing the grant check)
    /// and drop defaults so row policies match. Gate on the session interface, not the client-controlled per-query one.
    std::vector<UUID> effective_external_roles = external_roles;
    const bool apply_initiator_roles = getClientInfo().interface == ClientInfo::Interface::TCP_INTERSERVER
        && query_context->getClientInfo().current_roles.has_value()
        && global_context->getSettingsRef()[Setting::push_external_roles_in_interserver_queries];
    if (apply_initiator_roles)
    {
        const auto & role_names = *query_context->getClientInfo().current_roles;
        effective_external_roles = global_context->getAccessControl().find<Role>(role_names);
        /// Fail closed: a role unknown here cannot be honored; dropping it could drop a restrictive policy.
        if (effective_external_roles.size() != role_names.size())
            throw Exception(ErrorCodes::ACCESS_DENIED,
                "Not all of the initiator's current roles are known on this node: [{}]", fmt::join(role_names, ", "));
    }

    /// Set user information for the new context: current profiles, roles, access rights.
    if (user_id && !query_context->getAccess()->tryGetUser())
    {
        const UUID context_user_id = session_context ? session_context->getUserID().value_or(*user_id) : *user_id;
        /// External roles belong to the credential, so the user switched to by `EXECUTE AS` does not get them.
        query_context->setUser(
            context_user_id,
            context_user_id == *user_id ? effective_external_roles : std::vector<UUID>{},
            getAuthenticationGrants(),
            getAuthenticationValidUntil());
    }

    if (apply_initiator_roles && user_id)
        query_context->setCurrentRoles(std::vector<UUID>{}, /* check_grants= */ false);

    if (detached && session_context)
    {
        query_context->setCurrentRoles(session_context->getCurrentRoles());
        query_context->setSettingsConstraintsAndCurrentProfiles(session_context->getSettingsConstraintsAndCurrentProfiles());
        query_context->setSettings(session_context->getSettingsRef());
        if (const String database = session_context->getCurrentDatabase(); !database.empty())
            query_context->setCurrentDatabase(database);
        query_context->addQueryParameters(session_context->getQueryParametersCopy());
    }

    /// Query context is ready.
    query_context_created = true;
    if (user_id)
        user = query_context->getUser();

    /// Interserver does not create session context
    recordLoginSuccess(query_context);

    return query_context;
}


void Session::recordLoginSuccess(ContextPtr login_context) const
{
    if (notified_session_log_about_login)
        return;

    if (!login_context)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Session or query context must be created");

    if (auto session_log = getSessionLog())
    {
        const auto & settings   = login_context->getSettingsRef();
        const auto access       = login_context->getAccess();

        session_log->addLoginSuccess(auth_id,
                                     named_session ? named_session->key.session_id : "",
                                     settings,
                                     access->getAccess(),
                                     getClientInfo(),
                                     user,
                                     user_authenticated_with,
                                     certificate_info);
    }

    notified_session_log_about_login = true;
}


void Session::releaseSessionID()
{
    if (!named_session)
        return;

    prepared_client_info = getClientInfo();
    session_context.reset();

    named_session->release();
    named_session = nullptr;
}

void Session::closeSession(const String & session_id)
{
    if (!user_id)   /// User was not authenticated
        return;

    /// named_session may be not set due to an early exception
    if (!named_session)
        return;

    NamedSessionsStorage::instance().releaseAndCloseSession(
        makeNamedSessionKey(*user_id, session_id, getAuthenticationGrants()), named_session);
}

}
