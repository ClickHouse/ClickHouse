#include <config.h>

#if USE_JWT_CPP && USE_SSL
#include <Client/JWTProvider.h>
#include <Client/NonInteractiveAuthentication.h>
#include <Client/OAuthDeviceFlow.h>
#include <Common/Exception.h>

#include <Client/CloudJWTProvider.h>
#include <Common/StringUtils.h>
#include <Common/ErrorCodes.h>
#include <Client/ClientBaseHelpers.h>

#include <Poco/Net/HTTPBasicCredentials.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <IO/Operators.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/HTTPCommon.h>
#include <Poco/URI.h>
#include <Poco/JSON/Parser.h>
#include <Poco/JSON/Object.h>
#include <Poco/Net/Context.h>
#include <Poco/Net/HTTPSClientSession.h>
#include <Poco/Net/SSLManager.h>

#include <jwt-cpp/jwt.h>

#include <chrono>
#include <cstdlib>
#include <thread>
#if defined(OS_DARWIN) || defined(OS_LINUX)
#include <fcntl.h>
#include <spawn.h>
#include <sys/wait.h>
#include <unistd.h>

extern char ** environ;
#elif defined(OS_WINDOWS)
#include <windows.h>
#include <shellapi.h>
#endif


namespace DB
{

namespace ErrorCodes
{
    extern const int SUPPORT_IS_DISABLED;
    extern const int BAD_ARGUMENTS;
    extern const int NETWORK_ERROR;
    extern const int AUTHENTICATION_FAILED;
    extern const int TIMEOUT_EXCEEDED;
}

namespace
{
#if defined(OS_DARWIN) || defined(OS_LINUX)
void closeFD([[maybe_unused]] int fd)
{
    [[maybe_unused]] int err = close(fd);
}
#endif
}

void JWTProvider::storeAccessTokenFromResponse(const Poco::JSON::Object::Ptr & token_object)
{
    idp_access_token = token_object->getValue<std::string>("access_token");

    if (token_object->has("expires_in"))
    {
        idp_access_token_expires_at = Poco::Timestamp() + Poco::Timespan(token_object->getValue<int>("expires_in"), 0);
    }
    else
    {
        idp_access_token_expires_at = getJwtExpiry(idp_access_token);
    }

    if (token_object->has("refresh_token"))
        idp_refresh_token = token_object->getValue<std::string>("refresh_token");
}

JWTProvider::JWTProvider(
    JWTProviderOptions options,
    WriteBuffer & out,
    WriteBuffer & err)
    : oauth_url(normalizeOAuthIssuerURL(std::move(options.auth_url)))
    , oauth_client_id(std::move(options.client_id))
    , oauth_client_secret(std::move(options.client_secret))
    , oauth_audience(std::move(options.audience))
    , oauth_scope(std::move(options.scope))
    , oauth_client_auth_method(std::move(options.client_auth_method))
    , oauth_device_authorization_endpoint_override(std::move(options.device_authorization_endpoint))
    , oauth_token_endpoint_override(std::move(options.token_endpoint))
    , output_stream(out)
    , error_stream(err)
{
}

std::string JWTProvider::getJWT()
{
    std::lock_guard lock(token_mutex);
    return fetchJWT();
}

std::string JWTProvider::fetchJWT()
{
    Poco::Timestamp now;
    Poco::Timestamp expiration_buffer = 15 * Poco::Timespan::SECONDS;

    if (!idp_access_token.empty() && now < idp_access_token_expires_at - expiration_buffer)
        return idp_access_token;

    if (!idp_refresh_token.empty())
    {
        refreshIdPAccessToken();
        return idp_access_token;
    }

    deviceCodeLogin();
    return idp_access_token;
}

OAuthClientAuthMethod JWTProvider::resolveClientAuthMethod() const
{
    return parseOAuthClientAuthMethod(oauth_client_secret, oauth_client_auth_method);
}

void JWTProvider::applyClientAuthentication(Poco::Net::HTTPRequest & request, std::string & body) const
{
    switch (resolveClientAuthMethod())
    {
        case OAuthClientAuthMethod::None:
            break;
        case OAuthClientAuthMethod::Basic:
        {
            Poco::Net::HTTPBasicCredentials credentials(oauth_client_id, oauth_client_secret);
            credentials.authenticate(request);
            break;
        }
        case OAuthClientAuthMethod::Post:
        {
            body = appendClientSecretPost(std::move(body), oauth_client_secret);
            break;
        }
    }
}

void JWTProvider::ensureOAuthEndpointsResolved()
{
    if (oauth_endpoints_resolved)
        return;

    validateOAuthEndpointOverridePair(
        oauth_device_authorization_endpoint_override,
        oauth_token_endpoint_override);

    const bool has_device_override = !oauth_device_authorization_endpoint_override.empty();
    const bool has_token_override = !oauth_token_endpoint_override.empty();

    if (has_device_override && has_token_override)
    {
        resolved_device_authorization_endpoint = oauth_device_authorization_endpoint_override;
        resolved_token_endpoint = oauth_token_endpoint_override;
        oauth_endpoints_resolved = true;
        return;
    }

    if (oauth_url.empty())
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Error: --oauth-url is required for --login unless both --oauth-device-uri and --oauth-token-uri are set.");
    }

    std::optional<OAuthDeviceFlowEndpoints> discovered;
    std::string last_error;

    for (const auto & discovery_url : buildOAuthDiscoveryURLs(oauth_url))
    {
        try
        {
            Poco::URI uri(discovery_url);
            const std::string body = httpGet(uri);
            if (!discoverySupportsDeviceCodeGrant(body))
            {
                last_error = "discovery document at " + discovery_url
                    + " does not list urn:ietf:params:oauth:grant-type:device_code in grant_types_supported";
                continue;
            }
            discovered = parseOAuthDiscoveryDocument(body);
            if (discovered)
                break;
            last_error = "discovery document at " + discovery_url
                + " is missing device_authorization_endpoint or token_endpoint";
        }
        catch (const Exception & e)
        {
            last_error = discovery_url + ": " + e.message();
        }
        catch (...)
        {
            last_error = discovery_url + ": " + getCurrentExceptionMessage(false);
        }
    }

    if (!discovered)
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "OAuth discovery failed for issuer '{}'{}. "
            "Check --oauth-url, or set both --oauth-device-uri and --oauth-token-uri explicitly.",
            oauth_url,
            last_error.empty() ? "" : ": " + last_error);
    }

    OAuthDeviceFlowEndpoints endpoints = applyOAuthEndpointOverrides(
        std::move(*discovered),
        oauth_device_authorization_endpoint_override,
        oauth_token_endpoint_override);

    resolved_device_authorization_endpoint = endpoints.device_authorization_endpoint;
    resolved_token_endpoint = endpoints.token_endpoint;
    oauth_endpoints_resolved = true;
}

void JWTProvider::deviceCodeLogin()
{
    /// The login prints instructions to the terminal and polls until the user authorizes, ignoring cancellation,
    /// while the token mutex is held. Only the main thread may start it.
    if (NonInteractiveAuthenticationScope::isActive())
        throw Exception(
            ErrorCodes::AUTHENTICATION_FAILED,
            "The access token has expired and cannot be renewed without logging in again, which a background job "
            "cannot do. Run a query at the prompt to log in again, then retry");

    if (oauth_client_id.empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Error: --oauth-client-id is required for --login.");

    ensureOAuthEndpointsResolved();

    Poco::URI device_code_url(resolved_device_authorization_endpoint);
    Poco::URI token_url(resolved_token_endpoint);

    const std::string scope = effectiveOAuthDeviceCodeScope(oauth_scope);
    const std::string audience = getAudience();

    auto device_code_session = createHTTPSession(device_code_url);
    Poco::Net::HTTPRequest device_code_request(
        Poco::Net::HTTPRequest::HTTP_POST, device_code_url.getPathAndQuery(), Poco::Net::HTTPMessage::HTTP_1_1);
    device_code_request.setContentType("application/x-www-form-urlencoded");

    std::string device_code_request_body = buildFormUrlEncodedBody({
        {"client_id", oauth_client_id},
        {"scope", scope},
        {"audience", audience},
    });
    applyClientAuthentication(device_code_request, device_code_request_body);

    device_code_request.setContentLength(device_code_request_body.length());
    auto device_code_out = sendHTTPRequest(*device_code_session, device_code_request);
    writeString(device_code_request_body, *device_code_out);
    device_code_out->finalize();

    Poco::Net::HTTPResponse device_code_response;
    auto device_code_rs = receiveHTTPResponse(*device_code_session, device_code_response);
    std::string device_code_response_body;
    readStringUntilEOF(device_code_response_body, *device_code_rs);

    if (device_code_response.getStatus() != Poco::Net::HTTPResponse::HTTP_OK)
    {
        throw Exception(
            ErrorCodes::NETWORK_ERROR,
            "Error requesting device code: {}",
            formatOAuthError(
                device_code_response_body,
                device_code_response.getStatus(),
                device_code_response.getReason()));
    }

    Poco::JSON::Object::Ptr device_code_object
        = Poco::JSON::Parser().parse(device_code_response_body).extract<Poco::JSON::Object::Ptr>();
    const std::string device_code = device_code_object->getValue<std::string>("device_code");
    const std::string user_code = device_code_object->getValue<std::string>("user_code");
    const std::string verification_uri = device_code_object->optValue<std::string>("verification_uri", "");
    const std::string verification_uri_complete
        = device_code_object->optValue<std::string>("verification_uri_complete", "");
    int interval_seconds = normalizeDevicePollingInterval(device_code_object->optValue<int>("interval", 5));
    const Poco::Timestamp::TimeVal expires_at_ts
        = Poco::Timestamp().epochTime() + device_code_object->getValue<int>("expires_in");

    output_stream << formatDeviceLoginInstructions(
        verification_uri, user_code, verification_uri_complete, preferCompleteVerificationURI()) << flush;

    const std::string open_url = browserVerificationURL(verification_uri_complete, verification_uri);
    if (!verification_uri_complete.empty())
        tryPrintQRCode(verification_uri_complete, output_stream);
    tryOpenURLInBrowser(open_url);

    int consecutive_transport_failures = 0;

    /// Cap consecutive transport failures so a hard network outage does not wait until
    /// device-code expiry. `interval_seconds` must already be updated by the caller.
    auto handle_transport_failure = [&](const std::string & failure_message)
    {
        if (noteConsecutiveTransportFailure(consecutive_transport_failures))
        {
            throw Exception(
                ErrorCodes::NETWORK_ERROR,
                "Token polling failed {} times consecutively (last error: {}). "
                "Check network connectivity to the identity provider and try again.",
                consecutive_transport_failures,
                failure_message);
        }

        error_stream << "Warning: token polling failed (" << failure_message << "); retrying in "
                     << interval_seconds << "s\n" << flush;
    };

    while (Poco::Timestamp().epochTime() < expires_at_ts)
    {
        std::this_thread::sleep_for(std::chrono::seconds(interval_seconds));

        try
        {
            auto token_session = createHTTPSession(token_url);
            Poco::Net::HTTPRequest token_request(
                Poco::Net::HTTPRequest::HTTP_POST, token_url.getPathAndQuery(), Poco::Net::HTTPMessage::HTTP_1_1);
            token_request.setContentType("application/x-www-form-urlencoded");

            std::string token_request_body = buildFormUrlEncodedBody({
                {"grant_type", oauth_device_code_grant_type},
                {"device_code", device_code},
                {"client_id", oauth_client_id},
            });
            applyClientAuthentication(token_request, token_request_body);

            token_request.setContentLength(token_request_body.length());
            auto token_out = sendHTTPRequest(*token_session, token_request);
            writeString(token_request_body, *token_out);
            token_out->finalize();

            Poco::Net::HTTPResponse token_response;
            auto token_rs = receiveHTTPResponse(*token_session, token_response);
            std::string response_body;
            readStringUntilEOF(response_body, *token_rs);

            if (token_response.getStatus() == Poco::Net::HTTPResponse::HTTP_OK)
            {
                Poco::JSON::Object::Ptr token_object
                    = Poco::JSON::Parser().parse(response_body).extract<Poco::JSON::Object::Ptr>();
                storeAccessTokenFromResponse(token_object);
                return;
            }

            const auto decision = evaluateDeviceTokenPollFailure(
                response_body,
                token_response.getStatus(),
                token_response.getReason(),
                interval_seconds);

            switch (decision.action)
            {
                case DeviceTokenPollAction::ContinuePending:
                    clearConsecutiveTransportFailures(consecutive_transport_failures);
                    continue;
                case DeviceTokenPollAction::ContinueSlowDown:
                    clearConsecutiveTransportFailures(consecutive_transport_failures);
                    interval_seconds = decision.interval_seconds;
                    continue;
                case DeviceTokenPollAction::ContinueTransientFailure:
                    interval_seconds = decision.interval_seconds;
                    handle_transport_failure(decision.message);
                    continue;
                case DeviceTokenPollAction::FailAccessDenied:
                    throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "IdP login denied: {}", decision.message);
                case DeviceTokenPollAction::FailExpiredToken:
                    throw Exception(
                        ErrorCodes::TIMEOUT_EXCEEDED,
                        "Device code expired before authorization completed: {}",
                        decision.message);
                case DeviceTokenPollAction::FailOther:
                    throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "IdP login failed: {}", decision.message);
            }
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::AUTHENTICATION_FAILED || e.code() == ErrorCodes::TIMEOUT_EXCEEDED
                || e.code() == ErrorCodes::BAD_ARGUMENTS || e.code() == ErrorCodes::NETWORK_ERROR)
                throw;

            /// RFC 8628 Section 3.5: on connection timeout/failure, reduce polling frequency and retry.
            interval_seconds = nextPollingIntervalAfterConnectionFailure(interval_seconds);
            handle_transport_failure(e.message());
        }
        catch (const Poco::Exception & e)
        {
            interval_seconds = nextPollingIntervalAfterConnectionFailure(interval_seconds);
            handle_transport_failure(e.displayText());
        }
        catch (...)
        {
            interval_seconds = nextPollingIntervalAfterConnectionFailure(interval_seconds);
            handle_transport_failure(getCurrentExceptionMessage(false));
        }
    }

    throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "Device login timed out.");
}

void JWTProvider::refreshIdPAccessToken()
{
    ensureOAuthEndpointsResolved();

    Poco::URI token_url(resolved_token_endpoint);

    auto session = createHTTPSession(token_url);
    Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_POST, token_url.getPathAndQuery(), Poco::Net::HTTPMessage::HTTP_1_1);
    request.setContentType("application/x-www-form-urlencoded");

    std::string request_body = buildFormUrlEncodedBody({
        {"grant_type", "refresh_token"},
        {"client_id", oauth_client_id},
        {"refresh_token", idp_refresh_token},
    });
    applyClientAuthentication(request, request_body);

    request.setContentLength(request_body.length());
    auto request_out = sendHTTPRequest(*session, request);
    writeString(request_body, *request_out);
    request_out->finalize();

    Poco::Net::HTTPResponse response;
    auto rs = receiveHTTPResponse(*session, response);
    std::string response_body;
    readStringUntilEOF(response_body, *rs);

    if (response.getStatus() != Poco::Net::HTTPResponse::HTTP_OK)
    {
        idp_refresh_token.clear();
        throw Exception(
            ErrorCodes::NETWORK_ERROR,
            "Error refreshing token: {}",
            formatOAuthError(response_body, response.getStatus(), response.getReason()));
    }

    Poco::JSON::Object::Ptr object = Poco::JSON::Parser().parse(response_body).extract<Poco::JSON::Object::Ptr>();
    storeAccessTokenFromResponse(object);
}

std::string JWTProvider::httpGet(const Poco::URI & uri)
{
    auto session = createHTTPSession(uri);
    Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, uri.getPathAndQuery(), Poco::Net::HTTPMessage::HTTP_1_1);
    request.set("Accept", "application/json");
    sendHTTPRequest(*session, request)->finalize();

    Poco::Net::HTTPResponse response;
    auto rs = receiveHTTPResponse(*session, response);
    std::string body;
    readStringUntilEOF(body, *rs);

    if (response.getStatus() != Poco::Net::HTTPResponse::HTTP_OK)
    {
        throw Exception(
            ErrorCodes::NETWORK_ERROR,
            "HTTP GET {} failed: {}",
            uri.toString(),
            formatOAuthError(body, response.getStatus(), response.getReason()));
    }

    return body;
}

std::unique_ptr<Poco::Net::HTTPSClientSession> JWTProvider::createHTTPSession(const Poco::URI & uri)
{
    if (uri.getScheme() == "https")
    {
        Poco::Net::Context::Ptr context = Poco::Net::SSLManager::instance().defaultClientContext();
        return std::make_unique<Poco::Net::HTTPSClientSession>(uri.getHost(), uri.getPort(), context);
    }
    throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "Built without SSL, ClickHouse cannot use JWT authentication without SSL support.");
}

void JWTProvider::tryOpenURLInBrowser(const std::string & url)
{
    if (url.empty())
        return;

#if defined(OS_DARWIN) || defined(OS_LINUX)
    std::string command;
#if defined(OS_DARWIN)
    command = "open";
#elif defined(OS_LINUX)
    command = "xdg-open";
#endif

    if (command.empty())
        return;

    pid_t pid = 0;
    const char * argv[] = {command.c_str(), url.c_str(), nullptr};
    int status = posix_spawnp(&pid, command.c_str(), nullptr, nullptr, const_cast<char * const *>(argv), environ);

    if (status == 0)
    {
        int wait_status = 0;
        waitpid(pid, &wait_status, 0);
    }
#elif defined(OS_WINDOWS)
    ShellExecuteA(NULL, "open", url.c_str(), NULL, NULL, SW_SHOWNORMAL);
#endif
}

void JWTProvider::tryPrintQRCode(const std::string & url, WriteBuffer & out)
{
    if (url.empty())
        return;

#if defined(OS_DARWIN) || defined(OS_LINUX)
    /// Optional: render a terminal QR via `qrencode` when available (RFC 8628 Section 3.3.1).
    /// Do not probe PATH with getenv (mt-unsafe); let posix_spawnp fail if the tool is missing.
    int pipefd[2] = {-1, -1};
    if (pipe(pipefd) != 0)
        return;

    pid_t pid = 0;
    const char * argv[] = {"qrencode", "-t", "ANSIUTF8", "-o", "-", url.c_str(), nullptr};
    posix_spawn_file_actions_t actions{};
    if (posix_spawn_file_actions_init(&actions) != 0)
    {
        closeFD(pipefd[0]);
        closeFD(pipefd[1]);
        return;
    }
    posix_spawn_file_actions_adddup2(&actions, pipefd[1], STDOUT_FILENO);
    posix_spawn_file_actions_addclose(&actions, pipefd[0]);
    posix_spawn_file_actions_addclose(&actions, pipefd[1]);

    const int status = posix_spawnp(&pid, "qrencode", &actions, nullptr, const_cast<char * const *>(argv), nullptr);
    posix_spawn_file_actions_destroy(&actions);
    closeFD(pipefd[1]);

    if (status != 0)
    {
        closeFD(pipefd[0]);
        return;
    }

    /// Flushed here: the code is read from another process, which is a wait.
    out << "\nQR code for the shortcut URL (scan with another device):\n" << flush;
    char buffer[4096];
    ssize_t n = 0;
    while ((n = read(pipefd[0], buffer, sizeof(buffer))) > 0) /// NOLINT(clang-analyzer-unix.BlockInCriticalSection)
        out.write(buffer, static_cast<size_t>(n));
    out << flush;
    closeFD(pipefd[0]);

    int wait_status = 0;
    waitpid(pid, &wait_status, 0);
    if (WIFEXITED(wait_status) && WEXITSTATUS(wait_status) == 0)
        out << "\n" << flush;
#else
    (void)url;
    (void)out;
#endif
}

Poco::Timestamp JWTProvider::getJwtExpiry(const std::string & token)
{
    if (token.empty())
        return 0;

    try
    {
        auto decoded_token = jwt::decode(token);
        return Poco::Timestamp::fromEpochTime(decoded_token.get_payload_claim("exp").as_integer());
    }
    catch (const std::exception &)
    {
        return 0;
    }
}

bool JWTProviderOptions::empty() const
{
    return auth_url.empty() && client_id.empty() && client_secret.empty() && audience.empty() && scope.empty()
        && device_authorization_endpoint.empty() && token_endpoint.empty() && client_auth_method.empty();
}

std::unique_ptr<JWTProvider> createJwtProvider(
    JWTProviderOptions options,
    const std::string & host,
    WriteBuffer & out,
    WriteBuffer & err)
{
    /// Explicit OAuth options mean that the user authenticates against their own IdP, so the generic
    /// device flow is used even for ClickHouse Cloud hosts (for example, a Cloud service with JWT
    /// authentication through an external IdP), and the IdP token is sent as the JWT. The Cloud flow
    /// fills in its own IdP and client ID, hardcodes the audience, and swaps the token through the
    /// Cloud API, which only works with the Cloud IdP itself.
    if (isCloudEndpoint(host) && options.empty())
        return std::make_unique<CloudJWTProvider>(std::move(options), host, out, err);

    const bool has_explicit_endpoints = !options.device_authorization_endpoint.empty() && !options.token_endpoint.empty();
    const bool has_issuer_config = !options.auth_url.empty() && !options.client_id.empty();

    if (!has_issuer_config && !(has_explicit_endpoints && !options.client_id.empty()))
    {
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Could not retrieve authentication endpoints for host '{}'. "
            "Specify --oauth-url and --oauth-client-id (OIDC discovery), "
            "or --oauth-client-id with both --oauth-device-uri and --oauth-token-uri. "
            "OAuth settings are inferred only for ClickHouse Cloud hosts, and only when no --oauth-* options are passed.",
            host);
    }

    return std::make_unique<JWTProvider>(std::move(options), out, err);
}

}

#endif
