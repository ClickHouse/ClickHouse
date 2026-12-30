#pragma once

#include <config.h>

#if USE_JWT_CPP

#include <Client/JWTProvider.h>
#include <Poco/Timestamp.h>
#include <string>
#include <map>

namespace DB
{

/// JWT Provider for the ClickHouse managed service flow, which involves a token swap.
class CloudJWTProvider : public JWTProvider
{
public:
    CloudJWTProvider(
        JWTProviderOptions options,
        std::string host,
        WriteBuffer & out,
        WriteBuffer & err);

private:
    std::string fetchJWT() override;
    [[nodiscard]] std::string getAudience() const override;
    [[nodiscard]] bool preferCompleteVerificationURI() const override;

    struct AuthEndpoints
    {
        std::string auth_url;
        std::string client_id;
        std::string api_host;
    };

    void exchangeIdPTokenForClickHouseJWT(bool show_messages = true);

    static const AuthEndpoints * getAuthEndpoints(const std::string & host);

    // Configuration
    std::string host_str;

    // Token State
    std::string clickhouse_jwt;
    Poco::Timestamp clickhouse_jwt_expires_at{0};

    static const std::map<std::string, AuthEndpoints> managed_service_endpoints;
};

}

#endif
