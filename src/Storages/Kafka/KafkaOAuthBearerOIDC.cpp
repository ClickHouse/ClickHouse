#include <Storages/Kafka/KafkaOAuthBearerOIDC.h>

#include "config.h"

#include <Common/Base64.h>
#include <Common/Exception.h>
#include <Common/RemoteHostFilter.h>
#include <Common/StringUtils.h>
#include <Common/logger_useful.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/HTTP/HTTPClientIO.h>
#include <IO/HTTPCommon.h>
#include <IO/LimitReadBuffer.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <Interpreters/Context.h>
#include <base/arithmeticOverflow.h>
#include <base/defines.h>

#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/URI.h>

#if USE_SSL
#    include <Common/Crypto/X509Certificate.h>
#    include <Poco/Net/Context.h>
#    include <Poco/Net/HTTPSClientSession.h>
#    include <openssl/ssl.h>
#    include <openssl/x509.h>
#endif

#include <algorithm>
#include <chrono>
#include <limits>
#include <memory>
#include <mutex>
#include <optional>

namespace DB
{

namespace ErrorCodes
{
    extern const int AUTHENTICATION_FAILED;
    extern const int BAD_ARGUMENTS;
    extern const int RECEIVED_ERROR_FROM_REMOTE_IO_SERVER;
    extern const int SUPPORT_IS_DISABLED;
}

namespace
{

using SystemClock = std::chrono::system_clock;

/// The response of a token endpoint is a small JSON document.
constexpr size_t max_response_size = 1UL << 20;

/// The token is requested again when this part of its lifetime has passed, so that there is time
/// to repeat a request that fails.
constexpr double refresh_at_lifetime_fraction = 0.8;

/// The pause between the requests while the endpoint fails and the previous token is still valid.
constexpr std::chrono::seconds retry_interval{10};

/// The moment that is this many seconds after the epoch of the clock.
///
/// `exp` and `expires_in` are numbers of seconds that nothing limits, and the clock counts in 64 bits
/// (microseconds in libc++, so its last moment is in the year 294247; with nanoseconds it is in 2262).
/// A token that is valid until later than the last moment of the clock is valid until that moment. The
/// conversion must not overflow: its result would be a moment in the past, so a valid token would not
/// be kept, every connection would request one, and none would be left to use while the endpoint does
/// not answer.
SystemClock::time_point timePointOfSeconds(Int64 seconds_since_epoch)
{
    static constexpr Int64 min_seconds
        = std::chrono::ceil<std::chrono::seconds>(SystemClock::time_point::min()).time_since_epoch().count();
    static constexpr Int64 max_seconds
        = std::chrono::floor<std::chrono::seconds>(SystemClock::time_point::max()).time_since_epoch().count();
    return SystemClock::time_point(std::chrono::seconds(std::clamp(seconds_since_epoch, min_seconds, max_seconds)));
}

/// The `exp` claim, if the token is a JWT that has it.
std::optional<SystemClock::time_point> tryGetJWTExpiration(const String & token)
{
    const auto first_dot = token.find('.');
    if (first_dot == String::npos)
        return {};
    const auto second_dot = token.find('.', first_dot + 1);
    if (second_dot == String::npos)
        return {};

    try
    {
        const String payload
            = base64Decode(token.substr(first_dot + 1, second_dot - first_dot - 1), /*url_encoding=*/ true, /*no_padding=*/ true);
        Poco::JSON::Parser parser;
        const auto claims = parser.parse(payload).extract<Poco::JSON::Object::Ptr>();
        if (!claims || !claims->has("exp"))
            return {};
        const auto expiration = claims->get("exp");
        if (!expiration.isNumeric())
            return {};
        return timePointOfSeconds(expiration.convert<Int64>());
    }
    catch (const Poco::Exception &)
    {
        /// An access token is opaque to the client: it does not have to be a JWT. The lifetime of
        /// such a token is the `expires_in` of the response.
        return {};
    }
}

/// The token is put between `\x01` separators of the `OAUTHBEARER` message, and it is a `b64token`
/// of RFC 6750: visible ASCII characters only.
bool isValidBearerToken(std::string_view token)
{
    if (token.empty())
        return false;
    for (const char c : token)
        if (!isPrintableASCII(c) || c == ' ')
            return false;
    return true;
}

/// The scope is sent in the way librdkafka sent it, which is as it is written in the configuration:
/// an existing configuration can have it already encoded. Only the characters that cannot be in
/// a body of the type `application/x-www-form-urlencoded` at all are encoded.
String encodeScope(std::string_view scope)
{
    static constexpr char hex_digits[] = "0123456789ABCDEF";
    String res;
    res.reserve(scope.size());
    for (const char c : scope)
    {
        if (isPrintableASCII(c) && c != ' ')
        {
            res += c;
        }
        else
        {
            const auto byte = static_cast<unsigned char>(c);
            res += '%';
            res += hex_digits[byte >> 4];
            res += hex_digits[byte & 0x0F];
        }
    }
    return res;
}

String getStringField(const Poco::JSON::Object::Ptr & object, const String & name)
{
    if (!object || !object->has(name))
        return {};
    const auto value = object->get(name);
    return value.isString() ? value.extract<String>() : String{};
}

class OIDCTokenSource
{
public:
    explicit OIDCTokenSource(KafkaOAuthBearerOIDCConfig config_);

    Kafka::OAuthToken get();

private:
    struct Token
    {
        Kafka::OAuthToken token;
        /// Without it the token is not kept.
        bool has_expiry = false;
    };

    [[nodiscard]] HTTPSessionPtr makeSession(const ConnectionTimeouts & timeouts) const;
    [[nodiscard]] Token request() const;

    const KafkaOAuthBearerOIDCConfig config;
    Poco::URI uri;
#if USE_SSL
    /// Set when the endpoint is verified with the certificates of `https.ca.location` or `https.ca.pem`.
    Poco::Net::Context::Ptr tls_context;
#endif

    std::mutex mutex;
    std::optional<Kafka::OAuthToken> cached TSA_GUARDED_BY(mutex);
    SystemClock::time_point refresh_after TSA_GUARDED_BY(mutex);
};

OIDCTokenSource::OIDCTokenSource(KafkaOAuthBearerOIDCConfig config_) : config(std::move(config_))
{
    /// The URL is not printed: it can carry credentials.
    bool valid_url = !config.token_endpoint_url.contains('\0');
    if (valid_url)
    {
        try
        {
            uri = Poco::URI(config.token_endpoint_url);
        }
        catch (const Poco::SyntaxException &)
        {
            valid_url = false;
        }
    }
    if (!valid_url || (uri.getScheme() != "http" && uri.getScheme() != "https") || uri.getHost().empty())
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Kafka property `sasl.oauthbearer.token.endpoint.url` must be an HTTP or HTTPS URL");

    if (config.client_id.empty() || config.client_secret.empty())
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Kafka properties `sasl.oauthbearer.client.id` and `sasl.oauthbearer.client.secret` are required "
            "when `sasl.oauthbearer.method` is `oidc`");

    Context::getGlobalContextInstance()->getRemoteHostFilter().checkURL(uri);

    const bool has_ca_location = !config.ca_location.empty() && config.ca_location != "probe";
    if (uri.getScheme() == "https" && (has_ca_location || !config.ca_pem.empty()))
    {
#if USE_SSL
        /// Only the configured certificates are trusted, not the ones of the system as well:
        /// this is what the properties meant in librdkafka, and it allows to pin the certificate authority.
        tls_context = new Poco::Net::Context(
            Poco::Net::Context::TLSV1_2_CLIENT_USE,
            /*privateKeyFile=*/ "",
            /*certificateFile=*/ "",
            has_ca_location ? config.ca_location : String{},
            Poco::Net::Context::VERIFY_STRICT,
            /*verificationDepth=*/ 9,
            /*loadDefaultCAs=*/ false);

        if (!config.ca_pem.empty())
        {
            const auto certificates = X509Certificate::fromBuffer(config.ca_pem);
            if (certificates.empty())
                throw Exception(ErrorCodes::BAD_ARGUMENTS, "Kafka property `https.ca.pem` has no certificates");
            X509_STORE * store = SSL_CTX_get_cert_store(tls_context->sslContext());
            for (const auto & certificate : certificates)
                if (X509_STORE_add_cert(store, static_cast<X509 *>(certificate)) != 1)
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Cannot use a certificate of the Kafka property `https.ca.pem`");
        }
#else
        throw Exception(
            ErrorCodes::SUPPORT_IS_DISABLED,
            "Kafka properties `https.ca.location` and `https.ca.pem` require a build with SSL support");
#endif
    }
}

HTTPSessionPtr OIDCTokenSource::makeSession(const ConnectionTimeouts & timeouts) const
{
#if USE_SSL
    if (tls_context)
    {
        auto session = std::make_shared<Poco::Net::HTTPSClientSession>(uri.getHost(), uri.getPort(), tls_context);
        session->setTimeout(timeouts.connection_timeout, timeouts.send_timeout, timeouts.receive_timeout);
        session->setKeepAlive(false);
        return session;
    }
#endif
    return makeHTTPSession(HTTPConnectionGroupType::HTTP, uri, timeouts, {});
}

OIDCTokenSource::Token OIDCTokenSource::request() const
{
    const auto global_context = Context::getGlobalContextInstance();
    /// The filter can be changed in the configuration of the server while the table exists.
    global_context->getRemoteHostFilter().checkURL(uri);
    const auto timeouts = ConnectionTimeouts::getHTTPTimeouts(global_context->getSettingsRef(), global_context->getServerSettings());

    String body = "grant_type=client_credentials";
    if (!config.scope.empty())
    {
        body += "&scope=";
        body += encodeScope(config.scope);
    }

    String path = uri.getPathAndQuery();
    if (path.empty())
        path = "/";

    Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_POST, path, Poco::Net::HTTPMessage::HTTP_1_1);
    request.set("Authorization", "Basic " + base64Encode(config.client_id + ":" + config.client_secret));
    request.set("Accept", "application/json");
    request.setContentType("application/x-www-form-urlencoded");
    request.setContentLength(body.size());

    auto session = makeSession(timeouts);
    const auto requested_at = SystemClock::now();

    auto request_body = sendHTTPRequest(*session, request);
    writeString(body, *request_body);
    request_body->finalize();

    Poco::Net::HTTPResponse response;
    auto response_body = receiveHTTPResponse(session, response);

    String response_text;
    {
        LimitReadBuffer limited(*response_body, {.read_no_more = max_response_size, .expect_eof = true});
        readStringUntilEOF(response_text, limited);
    }

    /// A response can have a token even when it is not a successful one, so it is never printed.
    /// A redirect is not followed: the request has the credentials of the client.
    Poco::JSON::Object::Ptr object;
    try
    {
        Poco::JSON::Parser parser;
        object = parser.parse(response_text).extract<Poco::JSON::Object::Ptr>();
    }
    catch (const Poco::Exception &)
    {
        throw Exception(
            ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
            "The OAuth token endpoint {}:{} answered with HTTP status {} and a body that is not a JSON object",
            uri.getHost(),
            uri.getPort(),
            static_cast<int>(response.getStatus()));
    }

    if (response.getStatus() != Poco::Net::HTTPResponse::HTTP_OK)
        throw Exception(
            ErrorCodes::AUTHENTICATION_FAILED,
            "The OAuth token endpoint {}:{} answered with HTTP status {}, error `{}`: {}",
            uri.getHost(),
            uri.getPort(),
            static_cast<int>(response.getStatus()),
            getStringField(object, "error"),
            getStringField(object, "error_description"));

    Token res;
    res.token.value = getStringField(object, "access_token");
    if (!isValidBearerToken(res.token.value))
        throw Exception(
            ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
            "The response of the OAuth token endpoint {}:{} has no valid `access_token`",
            uri.getHost(),
            uri.getPort());

    if (const auto expiration = tryGetJWTExpiration(res.token.value))
    {
        res.token.expiry = *expiration;
        res.has_expiry = true;
    }
    else if (object->has("expires_in") && object->get("expires_in").isNumeric())
    {
        Int64 lifetime_seconds = 0;
        try
        {
            lifetime_seconds = object->get("expires_in").convert<Int64>();
        }
        catch (const Poco::Exception &)
        {
            throw Exception(
                ErrorCodes::RECEIVED_ERROR_FROM_REMOTE_IO_SERVER,
                "The response of the OAuth token endpoint {}:{} has an invalid `expires_in`",
                uri.getHost(),
                uri.getPort());
        }
        if (lifetime_seconds > 0)
        {
            /// Counted from the moment the request was sent, so the token is never kept for too long.
            const Int64 requested_at_seconds = std::chrono::floor<std::chrono::seconds>(requested_at).time_since_epoch().count();
            Int64 expiry_seconds = 0;
            if (common::addOverflow(requested_at_seconds, lifetime_seconds, expiry_seconds))
                expiry_seconds = std::numeric_limits<Int64>::max();
            res.token.expiry = timePointOfSeconds(expiry_seconds);
            res.has_expiry = true;
        }
    }

    return res;
}

Kafka::OAuthToken OIDCTokenSource::get()
{
    /// The request is made under the lock: the connections that authenticate at the same time
    /// wait for one request instead of sending one each. Its duration is limited by the HTTP timeouts.
    std::lock_guard lock(mutex);

    const auto now = SystemClock::now();
    if (cached && now < refresh_after)
        return *cached;

    Token fresh;
    try
    {
        fresh = request();
    }
    catch (...)
    {
        /// This is what the token is requested ahead of its expiration for: it is valid, so it
        /// is used while the endpoint does not answer.
        if (!cached || now >= cached->expiry)
            throw;
        tryLogCurrentException(config.log, "Cannot get a new OAuth token for Kafka, the current one is used until it expires");
        refresh_after = std::min(now + std::chrono::duration_cast<SystemClock::duration>(retry_interval), cached->expiry);
        return *cached;
    }

    if (fresh.has_expiry && fresh.token.expiry > now)
    {
        const auto lifetime = fresh.token.expiry - now;
        refresh_after = now + std::chrono::duration_cast<SystemClock::duration>(lifetime * refresh_at_lifetime_fraction);
        cached = fresh.token;
        LOG_DEBUG(
            config.log,
            "Got an OAuth token for Kafka that is valid for {} seconds",
            std::chrono::duration_cast<std::chrono::seconds>(lifetime).count());
    }
    else
    {
        /// The lifetime is not known, or the token has expired by the clock of this server: it is
        /// not kept, and the broker decides whether it is valid.
        cached.reset();
        LOG_DEBUG(config.log, "Got an OAuth token for Kafka without a known lifetime, it is used for one connection");
    }

    return fresh.token;
}

}

std::function<Kafka::OAuthToken()> createKafkaOIDCTokenProvider(KafkaOAuthBearerOIDCConfig config)
{
    auto source = std::make_shared<OIDCTokenSource>(std::move(config));
    return [source] { return source->get(); };
}

}
