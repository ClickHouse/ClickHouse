#pragma once

#if USE_JWT_CPP && USE_SSL
#include <config.h>

#include <Client/OAuthDeviceFlow.h>

#include <Poco/JSON/Object.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPSClientSession.h>
#include <Poco/Timestamp.h>
#include <Poco/URI.h>

#include <memory>
#include <mutex>
#include <ostream>
#include <string>


namespace DB
{

class WriteBuffer;

/// Configuration for interactive OAuth device-code login (`clickhouse-client --login`).
struct JWTProviderOptions
{
    std::string auth_url; /// OAuth / OIDC issuer base URL (`--oauth-url`)
    std::string client_id;
    std::string client_secret; /// Optional confidential client secret (`--oauth-client-secret`)
    std::string audience;
    std::string scope; /// Empty => default Auth0 / Cloud compatible scope
    std::string device_authorization_endpoint; /// Optional explicit override (`--oauth-device-uri`)
    std::string token_endpoint; /// Optional explicit override (`--oauth-token-uri`)
    /// `basic` (default when secret is set) or `post`. Ignored when secret is empty.
    std::string client_auth_method;

    /// No option is set explicitly. Only then does a ClickHouse Cloud host use the Cloud login flow.
    [[nodiscard]] bool empty() const;
};

class JWTProvider
{
public:
    JWTProvider(
        JWTProviderOptions options,
        WriteBuffer & out,
        WriteBuffer & err);
    virtual ~JWTProvider() = default;

    /// Returns a valid JWT for authenticating to ClickHouse.
    /// A provider is shared by the foreground and every background job, so calls are serialized:
    /// the token state is updated without any other synchronization and a rotating refresh token
    /// must be used only once.
    std::string getJWT();
    static Poco::Timestamp getJwtExpiry(const std::string & token);

protected:
    /// Implementations are responsible for handling the entire lifecycle,
    /// including initial login and subsequent refreshes. Called with `token_mutex` held.
    virtual std::string fetchJWT();
    [[nodiscard]] virtual std::string getAudience() const { return oauth_audience; }
    /// Show only `verification_uri_complete` (the URL with the code embedded) in the login prompt,
    /// instead of the short `verification_uri` followed by the shortcut URL.
    [[nodiscard]] virtual bool preferCompleteVerificationURI() const { return false; }
    void deviceCodeLogin();
    void refreshIdPAccessToken();

    /// Resolve device + token endpoints via explicit overrides or OIDC/OAuth discovery.
    void ensureOAuthEndpointsResolved();

    [[nodiscard]] OAuthClientAuthMethod resolveClientAuthMethod() const;
    void applyClientAuthentication(Poco::Net::HTTPRequest & request, std::string & body) const;

    static std::unique_ptr<Poco::Net::HTTPSClientSession> createHTTPSession(const Poco::URI & uri);
    static void tryOpenURLInBrowser(const std::string & url);
    static void tryPrintQRCode(const std::string & url, WriteBuffer & out);
    static std::string httpGet(const Poco::URI & uri);
    void storeAccessTokenFromResponse(const Poco::JSON::Object::Ptr & token_object);

    // Configuration
    std::string oauth_url;
    std::string oauth_client_id;
    std::string oauth_client_secret;
    std::string oauth_audience;
    std::string oauth_scope;
    std::string oauth_client_auth_method;
    std::string oauth_device_authorization_endpoint_override;
    std::string oauth_token_endpoint_override;
    std::string resolved_device_authorization_endpoint;
    std::string resolved_token_endpoint;
    bool oauth_endpoints_resolved = false;
    WriteBuffer & output_stream;
    WriteBuffer & error_stream;

    // Token State
    std::string idp_access_token;
    std::string idp_refresh_token;
    Poco::Timestamp idp_access_token_expires_at{0};

private:
    std::mutex token_mutex;
};

/// Creates the appropriate JWT provider based on the application configuration.
/// Throws if the options are not enough to log in to a user-configured IdP.
std::unique_ptr<JWTProvider> createJwtProvider(
    JWTProviderOptions options,
    const std::string & host,
    WriteBuffer & out,
    WriteBuffer & err);

}

#endif
