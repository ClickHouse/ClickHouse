#include <Access/TokenProcessors.h>

#if USE_JWT_CPP

#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>

#include <Poco/String.h>

#include <jwt-cpp/jwt.h>
#include <jwt-cpp/traits/kazuho-picojson/traits.h>
#include <picojson/picojson.h>

#include <set>

namespace DB
{

namespace ErrorCodes
{
    extern const int INVALID_CONFIG_PARAMETER;
}

namespace
{

LoggerPtr tokenLog()
{
    return getLogger("TokenAuthentication");
}

/// Parses one `<claims>` entry (raw native-XML text) as a single, complete JSON value.
/// Throws `INVALID_CONFIG_PARAMETER` on malformed input.
jwt::basic_claim<JWTTraits> parseClaimValue(const String & processor_name, const String & claim_name, const String & text)
{
    picojson::value value;
    std::string err;
    const char * end = text.data() + text.size();
    const char * rest = picojson::parse(value, text.data(), end, &err);

    /// Syntax error
    if (!err.empty())
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                        "Token processor '{}': claim '{}' value '{}' is not valid JSON ({}). "
                        "If you meant a literal string, quote it, e.g. \"{}\".",
                        processor_name, claim_name, text, err, text);

    /// A valid first value but junk after it.
    if (rest != end)
        throw Exception(ErrorCodes::INVALID_CONFIG_PARAMETER,
                        "Token processor '{}': claim '{}' value '{}' must be a single JSON value; "
                        "it has unexpected trailing content.",
                        processor_name, claim_name, text);

    return jwt::basic_claim<JWTTraits>(std::move(value));
}

/// Extracts the PEM public key for a decoded JWT from its matching JWK. Prefers an
/// embedded `x5c` certificate; otherwise builds the key from its RSA (`n`/`e`) or EC
/// (`crv`/`x`/`y`) components.
/// Returns an empty string (with a TRACE log) when the key cannot be built, so the
/// caller treats the token as belonging to a different processor rather than erroring.
std::string extractPublicKey(
    const String & processor_name,
    const jwt::jwk<JWTTraits> & jwk,
    const String & algo)
{
    try
    {
        const auto x5c = jwk.get_x5c_key_value();
        if (!x5c.empty())
            return jwt::helper::convert_base64_der_to_pem(x5c);
    }
    catch (const std::exception &)
    {
        /// No usable `x5c` (absent or malformed); fall through to raw key components.
        /// Broad catch because the exact jwt-cpp exception type for an absent claim
        /// varies across versions — see NOTES.md.
    }

    const auto key_type = jwk.get_key_type();
    if (key_type == "RSA")
    {
        if (!(jwk.has_jwk_claim("n") && jwk.has_jwk_claim("e")))
        {
            LOG_TRACE(tokenLog(), "{}: JWK is missing 'n'/'e' for RSA key; rejecting.", processor_name);
            return {};
        }
        return jwt::helper::create_public_key_from_rsa_components(
            jwk.get_jwk_claim("n").as_string(), jwk.get_jwk_claim("e").as_string());
    }

    if (key_type == "EC")
    {
        if (!(jwk.has_jwk_claim("crv") && jwk.has_jwk_claim("x") && jwk.has_jwk_claim("y")))
        {
            LOG_TRACE(tokenLog(), "{}: JWK is missing 'crv'/'x'/'y' for EC key; rejecting.", processor_name);
            return {};
        }

        /// Pin the token's ES* algorithm to the curve it implies (RFC 7518 §3.1) and require
        /// the JWK's own `crv` to agree.
        String expected_crv;
        if (algo == "es256") expected_crv = "P-256";
        else if (algo == "es384") expected_crv = "P-384";
        else if (algo == "es512") expected_crv = "P-521";
        else
        {
            LOG_TRACE(tokenLog(), "{}: Unknown algorithm {} for EC key; rejecting.", processor_name, quoteString(algo));
            return {};
        }

        const auto crv = jwk.get_jwk_claim("crv").as_string();
        if (crv != expected_crv)
        {
            LOG_TRACE(tokenLog(), "{}: JWK 'crv' {} does not match JWT algorithm {}; rejecting.",
                      processor_name, quoteString(crv), quoteString(algo));
            return {};
        }
        return jwt::helper::create_public_key_from_ec_components(
            crv, jwk.get_jwk_claim("x").as_string(), jwk.get_jwk_claim("y").as_string());
    }

    LOG_TRACE(tokenLog(), "{}: Unsupported JWK key type {}; rejecting.", processor_name, quoteString(key_type));
    return {};
}

/// Applies the token's algorithm to a fresh verifier using `public_key`. Returns false
/// (with a TRACE log) for algorithms this processor does not support.
bool applyAlgorithm(
    const String & processor_name,
    jwt::verifier<jwt::default_clock, JWTTraits> & verifier,
    const String & algo,
    const std::string & public_key)
{
    if (algo == "rs256")      verifier = verifier.allow_algorithm(jwt::algorithm::rs256(public_key, "", "", ""));
    else if (algo == "rs384") verifier = verifier.allow_algorithm(jwt::algorithm::rs384(public_key, "", "", ""));
    else if (algo == "rs512") verifier = verifier.allow_algorithm(jwt::algorithm::rs512(public_key, "", "", ""));
    else if (algo == "es256") verifier = verifier.allow_algorithm(jwt::algorithm::es256(public_key, "", "", ""));
    else if (algo == "es384") verifier = verifier.allow_algorithm(jwt::algorithm::es384(public_key, "", "", ""));
    else if (algo == "es512") verifier = verifier.allow_algorithm(jwt::algorithm::es512(public_key, "", "", ""));
    else
    {
        LOG_TRACE(tokenLog(), "{}: Unsupported JWT algorithm {}; rejecting.", processor_name, quoteString(algo));
        return false;
    }
    return true;
}

}

JwksJwtProcessor::JwksJwtProcessor(
    const String & processor_name_,
    UInt64 token_cache_lifetime_,
    Options options_,
    std::shared_ptr<IJWKSProvider> provider_)
    : ITokenProcessor(processor_name_, token_cache_lifetime_)
    , options(std::move(options_))
    , provider(std::move(provider_))
{
    if (options.expected_typ.empty())
        LOG_WARNING(tokenLog(),
            "{}: 'expected_typ' is not configured: the JWT 'typ' header will not be enforced, so an "
            "ID token or refresh JWT from the same IdP can be presented as an access token. RFC 8725 "
            "§3.11 recommends setting 'expected_typ' (commonly 'at+jwt').", processor_name);

    /// Parse the <claims> expected claim values
    for (const auto & [claim_name, raw_value] : options.required_claims)
        parsed_claims.emplace(claim_name, parseClaimValue(processor_name, claim_name, raw_value));
}

bool JwksJwtProcessor::resolveAndValidate(TokenCredentials & credentials) const
{
    try
    {
        const auto decoded = jwt::decode(credentials.getToken());

        /// RFC 7515 §4.1.11: an unrecognized `crit` header extension MUST be rejected.
        if (decoded.has_header_claim("crit"))
        {
            LOG_TRACE(tokenLog(), "{}: Token carries a 'crit' header extension; rejecting.", processor_name);
            return false;
        }

        /// JOSE `typ` header (RFC 8725 §3.11). Case-insensitive per RFC 7519 §5.1.
        if (!options.expected_typ.empty())
        {
            if (!decoded.has_type() || Poco::toLower(decoded.get_type()) != Poco::toLower(options.expected_typ))
            {
                LOG_TRACE(tokenLog(), "{}: Token 'typ' header does not match 'expected_typ' {}; rejecting.",
                          processor_name, quoteString(options.expected_typ));
                return false;
            }
        }

        if (!decoded.has_expires_at())
        {
            LOG_TRACE(tokenLog(), "{}: Token is missing the required 'exp' claim; rejecting.", processor_name);
            return false;
        }

        if (!decoded.has_payload_claim(options.username_claim))
        {
            LOG_TRACE(tokenLog(), "{}: username_claim {} not found in token; rejecting.",
                      processor_name, quoteString(options.username_claim));
            return false;
        }

        if (!decoded.has_key_id())
        {
            LOG_TRACE(tokenLog(), "{}: 'kid' (key ID) header not found in token; rejecting.", processor_name);
            return false;
        }

        if (!decoded.has_algorithm())
        {
            LOG_TRACE(tokenLog(), "{}: algorithm not specified in token; rejecting.", processor_name);
            return false;
        }

        const auto jwks = provider->getJWKS();
        const auto key_id = decoded.get_key_id();
        if (!jwks.has_jwk(key_id))
        {
            LOG_TRACE(tokenLog(),
                      "{}: no JWK matching token 'kid' {} in this processor's JWKS; rejecting "
                      "(a sibling processor may still accept it).", processor_name, quoteString(key_id));
            return false;
        }

        const auto jwk = jwks.get_jwk(key_id);
        const auto algo = Poco::toLower(decoded.get_algorithm());

        /// If the JWK pins an algorithm, it must match the token's.
        if (jwk.has_algorithm() && Poco::toLower(jwk.get_algorithm()) != algo)
        {
            LOG_TRACE(tokenLog(), "{}: JWK 'alg' does not match JWT algorithm {}; rejecting.",
                      processor_name, quoteString(algo));
            return false;
        }

        const auto public_key = extractPublicKey(processor_name, jwk, algo);
        if (public_key.empty())
            return false;

        auto verifier = jwt::verify();
        if (!applyAlgorithm(processor_name, verifier, algo, public_key))
            return false;

        verifier = verifier.leeway(options.verifier_leeway);
        verifier = verifier.with_issuer(options.expected_issuer);
        verifier = verifier.with_audience(options.expected_audience);

        /// Extra required claims (<claims>).
        for (const auto & [claim_name, expected] : parsed_claims)
            verifier = verifier.with_claim(claim_name, expected);

        verifier.verify(decoded);

        const auto user_name = decoded.get_payload_claim(options.username_claim).as_string();
        /// A present-but-empty username would set `is_ready = false` yet still be cached,
        /// collapsing every such token onto one empty-named user; reject it.
        if (user_name.empty())
        {
            LOG_TRACE(tokenLog(), "{}: resolved username from claim {} is empty; rejecting.",
                      processor_name, quoteString(options.username_claim));
            return false;
        }
        credentials.setUserName(user_name);

        /// Some identity providers emit a single role as a string instead of a one-element array.
        if (decoded.has_payload_claim(options.roles_claim))
        {
            const auto claim = decoded.get_payload_claim(options.roles_claim);
            std::set<String> roles;
            if (claim.get_type() == jwt::json::type::string)
            {
                const auto role = claim.as_string();
                if (!role.empty())
                    roles.insert(role);
            }
            else
            {
                for (const auto & role : claim.as_array())
                {
                    if (role.is<std::string>())
                        roles.insert(role.get<std::string>());
                }
            }
            credentials.setGroups(roles);
        }
        else
        {
            LOG_TRACE(tokenLog(), "{}: roles_claim {} not found in token; only common roles will be granted.",
                      processor_name, quoteString(options.roles_claim));
        }
        credentials.setExpiresAt(decoded.get_expires_at());

        return true;
    }
    catch (const std::exception & ex)
    {
        LOG_TRACE(tokenLog(), "{}: failed to validate JWT: {}", processor_name, ex.what());
        return false;
    }
}

}

#endif
