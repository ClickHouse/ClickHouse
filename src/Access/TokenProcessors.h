#pragma once

#include "config.h"

#include <Access/Credentials.h>

#include <map>
#include <memory>

#if USE_JWT_CPP
#include <Access/Common/JWKSProvider.h>
#endif

namespace DB
{

/// A token processor validates a bearer token and, on success, fills the
/// `TokenCredentials` with the resolved identity (username, role names, expiry).
///
/// Processors are declared under `<token_processors>` in the server config and are
/// tried in config-declaration order by. First one to accept the token wins.
class ITokenProcessor
{
public:
    ITokenProcessor(const String & processor_name_, UInt64 token_cache_lifetime_)
        : processor_name(processor_name_), token_cache_lifetime(token_cache_lifetime_)
    {
    }

    virtual ~ITokenProcessor() = default;

    /// Validates the token carried by `credentials`. On success, returns true and
    /// populates the credential (username, role names, expiry). Returns false if this
    /// processor does not accept the token.
    virtual bool resolveAndValidate(TokenCredentials & credentials) const = 0;

    const String & getProcessorName() const { return processor_name; }

    /// Caps the lifetime of the validated-token cache entry this processor produces.
    UInt64 getTokenCacheLifetime() const { return token_cache_lifetime; }

protected:
    const String processor_name;
    const UInt64 token_cache_lifetime;
};

using TokenProcessorPtr = std::shared_ptr<ITokenProcessor>;

#if USE_JWT_CPP

using JWTTraits = jwt::traits::kazuho_picojson;

/// Validates a JWT locally against a JSON Web Key Set
class JwksJwtProcessor : public ITokenProcessor
{
public:
    struct Options
    {
        /// Payload claim used as the ClickHouse username.
        String username_claim = "sub";
        /// Payload claim holding one role name or an array of role names.
        String roles_claim = "clickhouse:roles";
        /// Required `iss` (must be present and match). Mandatory.
        String expected_issuer;
        /// Required `aud` (must be present and match). Mandatory.
        String expected_audience;
        /// Required JOSE `typ` header (RFC 8725 §3.11); empty disables the check.
        String expected_typ;
        /// Allowed clock skew, in seconds.
        UInt64 verifier_leeway = 60;
        /// Extra required claims each token must have
        std::map<String, String> required_claims;
    };

    JwksJwtProcessor(
        const String & processor_name_,
        UInt64 token_cache_lifetime_,
        Options options_,
        std::shared_ptr<IJWKSProvider> provider_);

    bool resolveAndValidate(TokenCredentials & credentials) const override;

private:
    const Options options;
    const std::shared_ptr<IJWKSProvider> provider;
    std::map<String, jwt::basic_claim<JWTTraits>> parsed_claims;
};

#endif

}
