#include <Access/Authentication.h>
#include <Access/Credentials.h>
#include <Access/ExternalAuthenticators.h>
#include <Common/Base64.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/OpenSSLHelpers.h>
#include <Server/HTTPHandler.h>
#include <Server/HTTP/HTTPServerRequest.h>
#include <Server/HTTP/HTMLForm.h>
#include <Server/HTTP/HTTPServerResponse.h>
#include <Core/ServerSettings.h>
#include <Interpreters/Context.h>
#include <Interpreters/Session.h>

#include <Poco/Base64.h>
#include <Poco/Exception.h>
#include <Poco/Net/HTTPBasicCredentials.h>

#include <optional>

#if USE_SSL
#    include <Common/Crypto/X509Certificate.h>
#    include <Common/re2.h>

#    include <mutex>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int AUTHENTICATION_FAILED;
    extern const int BAD_ARGUMENTS;
    extern const int INCORRECT_DATA;
    extern const int SUPPORT_IS_DISABLED;
}

namespace ServerSetting
{
    extern const ServerSettingsString default_session_user;
    extern const ServerSettingsString ssl_certificate_username_field;
    extern const ServerSettingsString ssl_certificate_username_regexp;
}


namespace
{
    /// Throws an exception that multiple authorization schemes are used simultaneously.
    [[noreturn]] void throwMultipleAuthenticationMethods(std::string_view method1, std::string_view method2)
    {
        throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
                        "Invalid authentication: it is not allowed to use {} and {} simultaneously", method1, method2);
    }

    /// Checks that a specified user name is not empty, and throws an exception if it's empty.
    /// An empty user name means that the request carried no user name and the default session
    /// user is configured to be empty (i.e. requests without a user name are prohibited), so the
    /// reject is recorded in `system.session_log` as a login failure to keep it auditable.
    void checkUserNameNotEmptyAndServerHasEnoughMemory(
        const String & user_name,
        std::string_view method,
        const ContextPtr & context,
        Session & session,
        const Poco::Net::SocketAddress & address)
    {
        /// The empty-user reject must come before the memory check: the request is rejected
        /// either way, and rejecting it as an anonymous login keeps the `LoginFailure` row in
        /// `system.session_log` that the `default_session_user` setting promises for every
        /// prohibited anonymous connection, even when the server is over the memory limit.
        if (user_name.empty())
        {
            auto exception = Exception(ErrorCodes::AUTHENTICATION_FAILED, "Got an empty user name from {}", method);
            session.onAuthenticationFailure(user_name, address, exception);
            throw exception; /// NOLINT
        }

        auto users_to_ignore_early_memory_limit_check = context->getUsersToIgnoreEarlyMemoryLimitCheck();
        if (!(users_to_ignore_early_memory_limit_check && users_to_ignore_early_memory_limit_check->contains(user_name)))
        {
            LOG_TEST(getLogger("authenticateUserByHTTP"), "Checking memory limit for user: {}", user_name);
            CurrentMemoryTracker::check();
        }
        else
            LOG_TEST(getLogger("authenticateUserByHTTP"), "Skipping memory limit check for user: {}", user_name);
    }

#if USE_SSL
    /// Derives the user name from the subjects of the TLS client certificate according to the
    /// `ssl_certificate_username_field` server setting. Returns an empty string when the certificate
    /// has no subject of the requested kind; the caller rejects the empty user name.
    String extractUserNameFromCertificateSubjects(const X509Certificate::Subjects & subjects, const String & field)
    {
        if (field == "CN")
        {
            const auto & common_names = subjects.at(X509Certificate::Subjects::Type::CN);
            return common_names.empty() ? "" : *common_names.begin();
        }

        if (field == "SAN:DNS" || field == "SAN:URI")
        {
            /// SAN subjects are stored with the "DNS:" or "URI:" prefix, see X509Certificate::extractAllSubjects.
            const std::string_view prefix = (field == "SAN:DNS") ? "DNS:" : "URI:";
            String user_name;
            for (const auto & subject : subjects.at(X509Certificate::Subjects::Type::SAN))
            {
                if (!subject.starts_with(prefix))
                    continue;
                if (!user_name.empty())
                    throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
                                    "Invalid authentication: the TLS client certificate contains multiple Subject Alternative Name "
                                    "entries of the type requested by the `ssl_certificate_username_field` server setting ('{}'), "
                                    "so the user name cannot be derived unambiguously", field);
                user_name = subject.substr(prefix.size());
            }
            return user_name;
        }

        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                        "Invalid value '{}' of the `ssl_certificate_username_field` server setting: "
                        "must be 'CN', 'SAN:DNS' or 'SAN:URI'", field);
    }

    /// Returns the compiled `ssl_certificate_username_regexp` server setting. The setting is the
    /// same for every request, so the regular expression is compiled once, not on every request.
    std::shared_ptr<const re2::RE2> getUserNameRegexp(const String & pattern)
    {
        static std::mutex mutex;
        static std::shared_ptr<const re2::RE2> cached_regexp;

        std::lock_guard lock(mutex);
        if (!cached_regexp || cached_regexp->pattern() != pattern)
        {
            auto regexp = std::make_shared<const re2::RE2>(pattern, re2::RE2::Quiet);
            if (!regexp->ok())
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Invalid value '{}' of the `ssl_certificate_username_regexp` server setting: {}",
                                pattern, regexp->error());
            if (regexp->NumberOfCapturingGroups() != 1)
                throw Exception(ErrorCodes::BAD_ARGUMENTS,
                                "Invalid value '{}' of the `ssl_certificate_username_regexp` server setting: "
                                "it must contain exactly one capturing group, which captures the user name", pattern);
            cached_regexp = std::move(regexp);
        }
        return cached_regexp;
    }

    /// Extracts the user name from the value of a certificate field with the regular expression
    /// from the `ssl_certificate_username_regexp` server setting: the whole value must match, and
    /// the user name is the capturing group. It is for the certificates whose field holds more
    /// than the user name, e.g. the Common Name 'uid=alice,ou=Engineering'. Returns an empty
    /// string when the value does not match; the caller rejects the empty user name.
    String extractUserNameWithRegexp(const String & field_value, const String & pattern)
    {
        String user_name;
        if (!re2::RE2::FullMatch(field_value, *getUserNameRegexp(pattern), &user_name))
            return {};
        return user_name;
    }

    /// Whether the browser marked the request as initiated by another origin.
    ///
    /// A TLS client certificate is an ambient credential: a browser that has it presents it on
    /// every connection to the server, including the requests that another site makes the browser
    /// send, such as a cross-site form submission. The explicit certificate authentication is not
    /// affected: a form cannot add the `X-ClickHouse-SSL-Certificate-Auth` header, and a scripted
    /// request that adds it needs a CORS preflight. Authentication by the certificate alone has no
    /// such protection, so it must not be applied to cross-origin requests (CSRF).
    ///
    /// Browsers describe the initiator in the `Sec-Fetch-Site` header (sent with every request to
    /// an HTTPS endpoint; a script can neither set nor remove it) and, in browsers that predate it,
    /// in the `Origin` header (sent with every request that is not `GET` or `HEAD`, and those two
    /// methods imply `readonly`). Other clients send neither header and are not affected.
    bool isCrossOriginBrowserRequest(const HTTPServerRequest & request)
    {
        if (request.has("Sec-Fetch-Site"))
        {
            /// `none` is a navigation initiated by the user, e.g. an address typed in or a bookmark.
            const auto & site = request.get("Sec-Fetch-Site");
            return site != "same-origin" && site != "none";
        }

        /// A client certificate is only available when the server itself terminates TLS, so the
        /// scheme of the request is always `https`. An absent `Host` never matches.
        if (request.has("Origin"))
            return Poco::icompare(request.get("Origin"), "https://" + request.get("Host", "")) != 0;

        return false;
    }
#endif
}


bool authenticateUserByHTTP(
    const HTTPServerRequest & request,
    const HTMLForm & params,
    HTTPServerResponse & response,
    Session & session,
    std::unique_ptr<Credentials> & request_credentials,
    const HTTPHandlerConnectionConfig & connection_config,
    ContextPtr global_context,
    LoggerPtr log);
bool authenticateUserByHTTP(
    const HTTPServerRequest & request,
    const HTMLForm & params,
    HTTPServerResponse & response,
    Session & session,
    std::unique_ptr<Credentials> & request_credentials,
    const HTTPHandlerConnectionConfig & connection_config,
    ContextPtr global_context,
    LoggerPtr log)
{
    /// Get the credentials created by the previous call of authenticateUserByHTTP() while handling the previous HTTP request.
    auto current_credentials = std::move(request_credentials);
    const auto & config_credentials = connection_config.credentials;

    /// The user name assumed when the client passed an empty user name (or none at all):
    /// the `default_session_user` server setting, possibly overridden for this handler
    /// (composable protocols allow a per-endpoint default user). It can be explicitly
    /// configured to be empty to prohibit requests without a user name. Interserver HTTP
    /// connections do not pass through this function (see `InterserverIOHTTPHandler`),
    /// so the default session user is never applied to them.
    const String default_session_user = connection_config.default_session_user
        ? *connection_config.default_session_user
        : String(global_context->getServerSettings()[ServerSetting::default_session_user]);

    /// The user and password can be passed by headers (similar to X-Auth-*),
    /// which is used by load balancers to pass authentication information.
    std::string user = request.get("X-ClickHouse-User", "");
    std::string password = request.get("X-ClickHouse-Key", "");
    std::string quota_key = request.get("X-ClickHouse-Quota", "");
    bool has_auth_headers = !user.empty() || !password.empty();

    /// The header 'X-ClickHouse-SSL-Certificate-Auth: on' enables checking the common name
    /// extracted from the SSL certificate used for this connection instead of checking password.
    bool has_ssl_certificate_auth = (request.get("X-ClickHouse-SSL-Certificate-Auth", "") == "on");
    bool has_config_credentials = config_credentials.has_value();

    /// User name and password can be passed using HTTP Basic auth or query parameters
    /// (both methods are insecure).
    bool has_credentials_in_query_params = params.has("user") || params.has("password");

    /// Whether the request carries an `Authorization` header that should be treated as
    /// credentials. The sentinel value `never` (which `play.html` sets on the requests it can
    /// add headers to) disables it.
    bool has_authorization_header = request.hasCredentials() && request.get("Authorization") != "never";

    /// Credentials passed in the URL query parameters take precedence over the HTTP
    /// `Authorization` header: when both are present, the header is ignored instead of
    /// rejecting the request for mixing authentication methods.
    ///
    /// This is needed because once a browser has remembered HTTP Basic credentials for an
    /// origin, it attaches the `Authorization` header to every subsequent request to that
    /// origin automatically - including requests that the application has no way to add or
    /// remove headers from, such as a form submission or a download navigation. The Web UI
    /// (`play.html`) authenticates by putting the user name and password into the URL query
    /// parameters, so without this precedence such a request would carry both the remembered
    /// header and the parameters and be rejected. (The special value `Authorization: never`
    /// also suppresses the header, but it can only be set from a scripted request such as
    /// `fetch` or `XHR`, not from a plain navigation.)
    ///
    /// This precedence applies only to the default authentication path. When the handler has
    /// its own configured credentials, an `Authorization` header is still rejected as a mix of
    /// authentication methods, regardless of the query parameters (see below).
    bool has_http_credentials = has_authorization_header && !has_credentials_in_query_params;

#if USE_SSL
    std::string spnego_token;
    X509Certificate::Subjects certificate_subjects;

    /// When nonempty, a TLS client certificate that passed the handshake verification authenticates
    /// the request by itself (the user name is derived from the configured certificate field), with
    /// no `X-ClickHouse-SSL-Certificate-Auth` header required.
    const String ssl_certificate_username_field = String(global_context->getServerSettings()[ServerSetting::ssl_certificate_username_field]);

    /// Capture the TLS client certificate (if the client presented one) regardless of the selected
    /// authentication method, so that session_log records it even when the connection authenticates
    /// by another method (headers, basic, query parameters, config) or the login fails.
    /// Mirrors the native protocol path in TCPHandler::receiveHello.
    std::optional<X509Certificate> peer_certificate;
    if (request.havePeerCertificate())
    {
        peer_certificate = request.peerCertificate();
        session.setClientCertificate(*peer_certificate);
    }
#endif

    /// Client info and its effective address must be ready before the early empty-user
    /// rejection below, so its session-log record has the same address as regular HTTP
    /// authentication failures.
    session.setHTTPClientInfo(request);
    session.setTLSServerNameIndication(request.getTLSServerNameIndication());
    session.setTLSConnectionParameters(request.getTLSConnectionParameters());
    const auto & client_info = session.getClientInfo();
    auto forwarded_address = client_info.getLastForwardedFor();
    const bool use_forwarded_address = global_context->getAuthUseForwardedAddress();
    if (use_forwarded_address && !client_info.forwarded_for.empty() && !forwarded_address)
        throw Exception(
            ErrorCodes::INCORRECT_DATA,
            "Invalid address in `X-Forwarded-For` HTTP header: expected an IP literal with an optional numeric port");

    const auto client_address = forwarded_address && use_forwarded_address
        ? *forwarded_address
        : request.clientAddress();

    if (config_credentials)
    {
        checkUserNameNotEmptyAndServerHasEnoughMemory(
            config_credentials->getUserName(), "config authentication", global_context, session, client_address);
    }
    if (has_ssl_certificate_auth)
    {
#if USE_SSL
        /// It is prohibited to mix different authorization schemes. The mix is rejected before
        /// the empty user name is resolved through the default session user: a handler with
        /// fixed credentials ignores the setting, so a stray incomplete authentication header
        /// must produce the mixed-authentication error, not an anonymous-login reject.
        if (has_config_credentials)
            throwMultipleAuthenticationMethods("SSL certificate authentication", "authentication set in config");
        if (!password.empty())
            throwMultipleAuthenticationMethods("SSL certificate authentication", "authentication via password");
        if (has_http_credentials)
            throwMultipleAuthenticationMethods("SSL certificate authentication", "Authorization HTTP header");
        if (has_credentials_in_query_params)
            throwMultipleAuthenticationMethods("SSL certificate authentication", "authentication via parameters");

        /// For SSL certificate authentication we extract the user name from the "X-ClickHouse-User" HTTP header.
        /// If the header is not set (or empty), the certificate must authenticate the default session user.
        if (user.empty())
            user = default_session_user;
        checkUserNameNotEmptyAndServerHasEnoughMemory(user, "X-ClickHouse HTTP headers", global_context, session, client_address);

        if (peer_certificate)
            certificate_subjects = peer_certificate->extractAllSubjects();

        if (certificate_subjects.empty())
            throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
                            "Invalid authentication: SSL certificate authentication requires nonempty certificate's Common Name or Subject Alternative Name");
#else
        UNUSED(log);
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
                        "SSL certificate authentication disabled because ClickHouse was built without SSL library");
#endif
    }
    else if (has_auth_headers)
    {
        /// It is prohibited to mix different authorization schemes. The mix is rejected before
        /// the empty user name is resolved through the default session user (see above).
        if (has_config_credentials)
            throwMultipleAuthenticationMethods("X-ClickHouse HTTP headers", "authentication set in config");
        if (has_http_credentials)
            throwMultipleAuthenticationMethods("X-ClickHouse HTTP headers", "Authorization HTTP header");
        if (has_credentials_in_query_params)
            throwMultipleAuthenticationMethods("X-ClickHouse HTTP headers", "authentication via parameters");

        /// The client passed "X-ClickHouse-Key" without "X-ClickHouse-User" (or with an empty one):
        /// the password is checked against the default session user.
        if (user.empty())
            user = default_session_user;
        checkUserNameNotEmptyAndServerHasEnoughMemory(user, "X-ClickHouse HTTP headers", global_context, session, client_address);
    }
    else if (has_http_credentials)
    {
        /// It is prohibited to mix different authorization schemes.
        /// (Authentication via query parameters takes precedence over the `Authorization`
        /// header and is handled above by excluding it from `has_http_credentials`.)
        if (has_config_credentials)
            throwMultipleAuthenticationMethods("Authorization HTTP header", "authentication set in config");

        std::string scheme;
        std::string auth_info;
        request.getCredentials(scheme, auth_info);

        if (Poco::icompare(scheme, "Basic") == 0)
        {
            try
            {
                Poco::Net::HTTPBasicCredentials credentials(auth_info);
                user = credentials.getUsername();
                password = credentials.getPassword();
            }
            catch (const Poco::DataFormatException &)
            {
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Malformed credentials in the `Authorization` HTTP header for the `Basic` scheme");
            }
            /// An empty user name in Basic credentials means the default session user.
            if (user.empty())
                user = default_session_user;
            checkUserNameNotEmptyAndServerHasEnoughMemory(user, "Authorization HTTP header", global_context, session, client_address);
        }
        else if (Poco::icompare(scheme, "Negotiate") == 0)
        {
#if USE_SSL
            if (auth_info.empty())
                throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "Invalid authentication: SPNEGO challenge is empty");

            auto decoded = Poco::tryBase64Decode(auth_info, Poco::BASE64_STRICT);
            if (!decoded)
                throw Exception(
                    ErrorCodes::BAD_ARGUMENTS,
                    "Malformed token in the `Authorization` HTTP header for the `Negotiate` scheme");
            spnego_token = std::move(*decoded);
#else
            throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "HTTP `Negotiate` authentication is disabled because ClickHouse was built without SSL library");
#endif
        }
        else
        {
            throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "Invalid authentication: '{}' HTTP Authorization scheme is not supported", scheme);
        }
    }
#if USE_SSL
    else if (peer_certificate && !ssl_certificate_username_field.empty()
             && !has_config_credentials && !has_credentials_in_query_params && !has_authorization_header)
    {
        /// The client presented a TLS certificate that passed the handshake verification and the
        /// request carries no credentials of any other kind (they all take precedence over the
        /// certificate and are handled above or excluded by this condition): authenticate by the
        /// certificate alone, deriving the user name from the certificate field configured in the
        /// `ssl_certificate_username_field` server setting. The derived user is still subject to
        /// the `ssl_certificate` authentication method: its configured subjects must match the
        /// certificate, as if the user name arrived in the `X-ClickHouse-User` header.
        ///
        /// A cross-origin request from a browser is rejected instead of being authenticated as
        /// the default session user: the client did present a certificate, and silently running
        /// the request as another user would be worse than refusing it.
        if (isCrossOriginBrowserRequest(request))
        {
            auto exception = Exception(ErrorCodes::AUTHENTICATION_FAILED,
                "Invalid authentication: a cross-origin request cannot be authenticated by the TLS client certificate alone. "
                "Pass the `X-ClickHouse-SSL-Certificate-Auth: on` HTTP header or other credentials explicitly");
            session.onAuthenticationFailure(std::nullopt, client_address, exception);
            throw exception; /// NOLINT
        }

        certificate_subjects = peer_certificate->extractAllSubjects();
        user = extractUserNameFromCertificateSubjects(certificate_subjects, ssl_certificate_username_field);

        /// The field can hold more than the user name: the `ssl_certificate_username_regexp`
        /// server setting, if set, extracts the user name from it.
        const String ssl_certificate_username_regexp = String(global_context->getServerSettings()[ServerSetting::ssl_certificate_username_regexp]);
        if (!user.empty() && !ssl_certificate_username_regexp.empty())
            user = extractUserNameWithRegexp(user, ssl_certificate_username_regexp);

        checkUserNameNotEmptyAndServerHasEnoughMemory(user, "TLS client certificate", global_context, session, client_address);
    }
#endif
    else
    {
        /// Authentication via the URL query parameters (or, if absent, the default session user).
        /// The query parameters take precedence over the `Authorization` header (which was
        /// excluded from `has_http_credentials` above), but mixing the header with credentials
        /// configured for the handler is still rejected, as for every other method.
        if (has_config_credentials && has_authorization_header)
            throwMultipleAuthenticationMethods("Authorization HTTP header", "authentication set in config");

        user = params.get("user", "");
        password = params.get("password", "");

        /// When the handler has credentials configured (`handler.user` of an `http_handlers`
        /// rule or `user` of a `prometheus` protocol), they are applied below regardless of
        /// the request, so an absent user name is not resolved through the default session
        /// user: an empty `default_session_user` (which prohibits requests without a user
        /// name) must not reject handlers with a fixed user. The configured user name has
        /// already been checked above.
        if (!has_config_credentials)
        {
            /// If the user name is not set (or set to an empty string), the default session user is assumed.
            if (user.empty())
                user = default_session_user;
            checkUserNameNotEmptyAndServerHasEnoughMemory(user, "authentication via parameters", global_context, session, client_address);
        }
    }

    if (has_config_credentials)
    {
        current_credentials = std::make_unique<AlwaysAllowCredentials>(*config_credentials);
    }
#if USE_SSL
    else if (!certificate_subjects.empty())
    {
        chassert(!user.empty());
        if (!current_credentials)
            current_credentials = std::make_unique<SSLCertificateCredentials>(user, std::move(certificate_subjects));

        auto * certificate_credentials = dynamic_cast<SSLCertificateCredentials *>(current_credentials.get());
        if (!certificate_credentials)
            throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "Invalid authentication: expected SSL certificate authorization scheme");
    }
    else if (!spnego_token.empty())
    {
        if (!current_credentials)
            current_credentials = global_context->makeGSSAcceptorContext();

        auto * gss_acceptor_context = dynamic_cast<GSSAcceptorContext *>(current_credentials.get());
        if (!gss_acceptor_context)
            throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "Invalid authentication: unexpected 'Negotiate' HTTP Authorization scheme expected");

#pragma clang diagnostic push
#pragma clang diagnostic ignored "-Wunreachable-code"
        const auto spnego_response = base64Encode(gss_acceptor_context->processToken(spnego_token, log));
#pragma clang diagnostic pop
        if (!spnego_response.empty())
            response.set("WWW-Authenticate", "Negotiate " + spnego_response);

        if (!gss_acceptor_context->isFailed() && !gss_acceptor_context->isReady())
        {
            if (spnego_response.empty())
                throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "Invalid authentication: 'Negotiate' HTTP Authorization failure");

            response.setStatusAndReason(HTTPResponse::HTTP_UNAUTHORIZED);
            response.send();
            /// Keep the credentials for next HTTP request. A client can handle HTTP_UNAUTHORIZED and send us more credentials with the next HTTP request.
            request_credentials = std::move(current_credentials);
            return false;
        }
    }
#endif
    else // I.e., now using user name and password strings ("Basic").
    {
        if (!current_credentials)
            current_credentials = std::make_unique<BasicCredentials>();

        auto * basic_credentials = dynamic_cast<BasicCredentials *>(current_credentials.get());
        if (!basic_credentials)
            throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "Invalid authentication: expected 'Basic' HTTP Authorization scheme");

        if (request.get("Authorization", "") != "never")
            basic_credentials->enableInteractiveBasicAuthenticationInTheBrowser();

        chassert(!user.empty());
        basic_credentials->setUserName(user);
        basic_credentials->setPassword(password);
    }

    if (params.has("quota_key"))
    {
        if (!quota_key.empty())
            throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Invalid authentication: it is not allowed "
                            "to use quota key as HTTP header and as parameter simultaneously");

        quota_key = params.get("quota_key");
    }

    /// Client info is already set above; the quota key is used for accounting parameters in `setUser`.
    session.setQuotaClientKey(quota_key);

    try
    {
        if (forwarded_address && use_forwarded_address)
            session.authenticate(*current_credentials, *forwarded_address, request.clientAddress());
        else
            session.authenticate(*current_credentials, request.clientAddress());
    }
    catch (const Authentication::Require<BasicCredentials> & required_credentials)
    {
        current_credentials = std::make_unique<BasicCredentials>();

        if (required_credentials.getRealm().empty())
            response.set("WWW-Authenticate", "Basic");
        else
            response.set("WWW-Authenticate", "Basic realm=\"" + required_credentials.getRealm() + "\"");

        response.setStatusAndReason(HTTPResponse::HTTP_UNAUTHORIZED);
        response.send();
        /// Keep the credentials for next HTTP request. A client can handle HTTP_UNAUTHORIZED and send us more credentials with the next HTTP request.
        request_credentials = std::move(current_credentials);
        return false;
    }
    catch (const Authentication::Require<GSSAcceptorContext> & required_credentials)
    {
        current_credentials = global_context->makeGSSAcceptorContext();

        if (required_credentials.getRealm().empty())
            response.set("WWW-Authenticate", "Negotiate");
        else
            response.set("WWW-Authenticate", "Negotiate realm=\"" + required_credentials.getRealm() + "\"");

        response.setStatusAndReason(HTTPResponse::HTTP_UNAUTHORIZED);
        response.send();
        /// Keep the credentials for next HTTP request. A client can handle HTTP_UNAUTHORIZED and send us more credentials with the next HTTP request.
        request_credentials = std::move(current_credentials);
        return false;
    }

    return true;
}

}
