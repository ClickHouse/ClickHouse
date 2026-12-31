#pragma once

#include <Common/SettingsChanges.h>
#include <Access/AuthenticationData.h>
#include <Interpreters/ClientCertificateInfo.h>
#include <Interpreters/ClientInfo.h>
#include <Interpreters/Context_fwd.h>
#include <Interpreters/SessionTracker.h>
#include <Poco/Net/SocketAddress.h>

#include <chrono>
#include <memory>
#include <mutex>
#include <optional>
#include <vector>

namespace Poco::Net { class SocketAddress; }

namespace DB
{
class Credentials;
class AuthenticationData;
struct NamedSessionData;
class NamedSessionsStorage;
struct User;
using UserPtr = std::shared_ptr<const User>;
class SessionLog;
class X509Certificate;
struct TLSConnectionParameters;

/** Represents user-session from the server perspective,
 *  basically it is just a smaller subset of Context API, simplifies Context management.
 *
 * Holds session context, facilitates acquisition of NamedSession and proper creation of query contexts.
 */
class Session
{
public:
    /// Stops using named sessions. The method must be called at the server shutdown.
    static void shutdownNamedSessions();

    Session(const ContextPtr & global_context_, ClientInfo::Interface interface_, bool is_secure = false, const std::string & certificate = "");
    ~Session();

    Session(const Session &&) = delete;
    Session & operator=(const Session &&) = delete;
    Session(const Session &) = delete;
    Session & operator=(const Session &) = delete;

    /// Provides information about the authentication type of a specified user.
    std::unordered_set<AuthenticationType> getAuthenticationTypes(const String & user_name) const;

    /// Same as getAuthenticationType, but adds LoginFailure event in case of error.
    std::unordered_set<AuthenticationType> getAuthenticationTypesOrLogInFailure(const String & user_name) const;

    /// Sets the current user, checks the credentials and that the specified address is allowed to connect from.
    /// The function throws an exception if there is no such user or password is wrong.
    void authenticate(const String & user_name, const String & password, const Poco::Net::SocketAddress & address, const std::optional<Poco::Net::SocketAddress> & connection_address = {}, const Strings & external_roles_ = {});

    /// `external_roles_` names of the additional roles (over what is granted via local access control mechanisms) that would be granted to user during this session.
    /// Role is not granted if it can't be found by name via AccessControl (i.e. doesn't exist on this instance).
    void authenticate(const Credentials & credentials_, const Poco::Net::SocketAddress & address_, const std::optional<Poco::Net::SocketAddress> & connection_address = {}, const Strings & external_roles_ = {});

    // Verifies whether the user's validity extends beyond the current time.
    // Throws an exception if the user's validity has expired.
    void checkIfUserIsStillValid() const;

    /// Writes a row about login failure into session log (if enabled)
    void onAuthenticationFailure(const std::optional<String> & user_name, const Poco::Net::SocketAddress & address_, const Exception & e);

    /// Remembers the TLS client certificate presented on this connection (if any), so that
    /// session_log records it for the login/logout events of this session.
    void setClientCertificate(const X509Certificate & certificate);

    /// Returns a reference to the session's ClientInfo.
    const ClientInfo & getClientInfo() const;

    /// Returns the ID of the authenticated user, or `std::nullopt` before the authentication.
    std::optional<UUID> getUserID() const { return user_id; }

    /// Modify the session's ClientInfo.
    void setClientInfo(const ClientInfo & client_info);
    void setClientName(const String & client_name);
    void setClientInterface(ClientInfo::Interface interface);
    void setClientVersion(UInt64 client_version_major, UInt64 client_version_minor, UInt64 client_version_patch, unsigned client_tcp_protocol_version);
    void setClientConnectionId(uint32_t connection_id);
    void setHTTPClientInfo(const Poco::Net::HTTPRequest & request);
    /// The server name that the client asked for in the SNI extension of the TLS handshake of this connection.
    void setTLSServerNameIndication(const String & tls_sni);
    /// The TLS protocol version, cipher suite and key exchange group negotiated on this connection.
    void setTLSConnectionParameters(const TLSConnectionParameters & tls);
    void setForwardedFor(const String & forwarded_for);
    void setQuotaClientKey(const String & quota_key);
    void setConnectionClientVersion(UInt64 client_version_major, UInt64 client_version_minor, UInt64 client_version_patch, unsigned client_tcp_protocol_version);

    const OpenTelemetry::TracingContext & getClientTraceContext() const;
    OpenTelemetry::TracingContext & getClientTraceContext();

    /// Makes a session context, can be used one or zero times.
    /// The function also assigns a user to this context.
    ContextMutablePtr makeSessionContext();
    ContextMutablePtr makeSessionContext(const String & session_name_, std::chrono::steady_clock::duration timeout_, bool session_check_);
    ContextMutablePtr sessionContext() { return session_context; }
    ContextPtr sessionContext() const { return session_context; }

    /// Replaces the session context with a new one, made the same way as at login: the authenticated
    /// user, the external roles, and the settings from the authentication server. Settings changed
    /// during the session, the current roles and database, temporary tables and query parameters
    /// are not kept. The client info of the connection is kept.
    /// `handshake_database` is the database that the client chose when it connected, or an empty string.
    /// If an exception is thrown, the current context stays unchanged.
    /// Throws `INVALID_TRANSACTION` if the session is inside a transaction, and `ACCESS_DENIED` if the reset
    /// would undo `EXECUTE AS`, `readonly` or `allow_ddl = 0`, which SQL cannot undo.
    void resetSessionContext(const String & handshake_database);

    /// Sets the database that the client chose when it connected as the current database of `context`.
    /// Does nothing if `database` is empty.
    static void applyHandshakeDatabase(const ContextMutablePtr & context, const String & database);

    ContextPtr  sessionOrGlobalContext() const { return session_context ? session_context : global_context; }
    ContextPtr  globalContext() const { return global_context; }

    /// Makes a query context, can be used multiple times, with or without makeSession() called earlier.
    /// The query context will be created from a copy of a session context if it exists, or from a copy of
    /// a global context otherwise. In the latter case the function also assigns a user to this context.
    ContextMutablePtr makeQueryContext() const { return makeQueryContext(getClientInfo()); }
    ContextMutablePtr makeQueryContext(const ClientInfo & query_client_info) const;
    ContextMutablePtr makeQueryContext(ClientInfo && query_client_info) const;

    /// Makes a query context for a query that outlives the session. It is always created from a copy of
    /// a global context, so it does not share the session state (temporary tables, transaction), but the
    /// function assigns the session's user, current roles, settings, current database and query parameters
    /// to this context.
    ContextMutablePtr makeDetachedQueryContext() const { return makeDetachedQueryContext(getClientInfo()); }
    ContextMutablePtr makeDetachedQueryContext(const ClientInfo & query_client_info) const;

    /// Releases the currently used session ID so it becomes available for reuse by another session.
    void releaseSessionID();

    /// Closes and removes session
    void closeSession(const String & session_id);
private:
    std::shared_ptr<SessionLog> getSessionLog() const;
    ContextMutablePtr makeQueryContextImpl(const ClientInfo * client_info_to_copy, ClientInfo * client_info_to_move, bool detached = false) const;
    void recordLoginSuccess(ContextPtr login_context) const;

    /// Makes a new session context for the authenticated user: current profiles, roles, access rights.
    ContextMutablePtr createSessionContextForUser(const ClientInfo & client_info) const;

    /// Applies the settings returned by the authentication server, with the constraints of the context.
    void applySettingsFromAuthServer(const ContextMutablePtr & context) const;

    /// Returns the GRANTS clause of the authentication method the user logged in with
    /// (the access rights of the session are limited to the intersection with it), or null if there is no limit.
    std::shared_ptr<const AccessRightsElements> getAuthenticationGrants() const;

    /// Returns the expiry (VALID UNTIL) of the authentication method the user logged in with, or 0 if none.
    /// Carried into the session/query context so deferred-execution paths can fail closed after expiry.
    time_t getAuthenticationValidUntil() const;

    mutable bool notified_session_log_about_login = false;
    const UUID auth_id;
    const ContextPtr global_context;

    /// ClientInfo that will be copied to a session context when it's created.
    std::optional<ClientInfo> prepared_client_info;

    mutable UserPtr user;
    std::optional<UUID> user_id;
    std::vector<UUID> external_roles;
    AuthenticationData user_authenticated_with;

    /// TLS client certificate presented on this connection, if any.
    std::optional<ClientCertificateInfo> certificate_info;

    ContextMutablePtr session_context;
    mutable bool query_context_created = false;

    std::shared_ptr<NamedSessionData> named_session;
    bool named_session_created = false;

    SessionTracker::SessionTrackerHandle session_tracker_handle;

    /// Settings received from authentication server during authentication process
    /// to set when creating a session context
    SettingsChanges settings_from_auth_server;

    LoggerPtr log = nullptr;
};

}
