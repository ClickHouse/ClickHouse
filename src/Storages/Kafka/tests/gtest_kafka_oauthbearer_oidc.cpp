#include <gtest/gtest.h>
#include <config.h>

#if USE_KAFKA

#include <Storages/Kafka/KafkaOAuthBearerOIDC.h>

#include <Common/Base64.h>
#include <Common/logger_useful.h>
#include <Common/tests/gtest_global_context.h>
#include <Server/tests/TestHTTPServer.h>

#include <Poco/Net/HTTPRequestHandler.h>
#include <Poco/Net/HTTPRequestHandlerFactory.h>
#include <Poco/Net/HTTPServerParams.h>
#include <Poco/Net/HTTPServerRequest.h>
#include <Poco/Net/HTTPServerResponse.h>
#include <Poco/Net/ServerSocket.h>
#include <Poco/Net/SocketAddress.h>

#include <atomic>
#include <chrono>
#include <ios>
#include <limits>
#include <memory>
#include <optional>
#include <vector>

using namespace DB;

namespace
{

class TokenRequestHandler : public Poco::Net::HTTPRequestHandler
{
public:
    TokenRequestHandler(const String & body_, std::atomic<size_t> & requests_) : body(body_), requests(requests_) { }

    void handleRequest(Poco::Net::HTTPServerRequest & request, Poco::Net::HTTPServerResponse & response) override
    {
        request.stream().ignore(std::numeric_limits<std::streamsize>::max());
        ++requests;
        response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
        response.setContentType("application/json");
        response.setContentLength(body.size());
        response.send() << body;
    }

private:
    const String & body;
    std::atomic<size_t> & requests;
};

class TokenRequestHandlerFactory : public Poco::Net::HTTPRequestHandlerFactory
{
public:
    TokenRequestHandlerFactory(const String & body_, std::atomic<size_t> & requests_) : body(body_), requests(requests_) { }

    Poco::Net::HTTPRequestHandler * createRequestHandler(const Poco::Net::HTTPServerRequest &) override
    {
        return new TokenRequestHandler(body, requests);
    }

private:
    const String & body;
    std::atomic<size_t> & requests;
};

/// A token endpoint that answers every request with the same body and counts the requests.
class TokenEndpoint
{
public:
    explicit TokenEndpoint(String body_)
        : body(std::move(body_))
        , server_socket(Poco::Net::SocketAddress("127.0.0.1", 0))
        , server_params(new Poco::Net::HTTPServerParams)
    {
        server_params->setKeepAlive(false);
        Poco::Net::HTTPRequestHandlerFactory::Ptr factory(new TokenRequestHandlerFactory(body, request_count));
        server = std::make_unique<TestHTTPServer>(factory, server_socket, server_params);
        server->start();
    }

    ~TokenEndpoint() { server->stop(); }

    String getURL() const { return "http://" + server_socket.address().toString() + "/token"; }
    size_t requests() const { return request_count; }

private:
    /// The handlers refer to the body and to the counter, so the server is declared after them.
    const String body;
    std::atomic<size_t> request_count = 0;
    Poco::Net::ServerSocket server_socket;
    Poco::Net::HTTPServerParams::Ptr server_params;
    std::unique_ptr<TestHTTPServer> server;
};

/// A JWT with the claim `exp`. It is not signed: the client does not verify a token, the broker does.
String tokenWithExpiration(const String & expiration)
{
    return "e30." + base64Encode(R"({"sub":"client","exp":)" + expiration + "}", /*url_encoding=*/ true, /*no_padding=*/ true) + ".c2ln";
}

struct Lifetime
{
    const char * description;
    /// The claim `exp` of the token. Without it the token is not a JWT.
    std::optional<String> expiration;
    /// The field `expires_in` of the response.
    std::optional<String> expires_in;
    /// The token is given to the next connection without another request.
    bool is_kept;
};

}

/// A token is kept until most of its lifetime has passed, and it is requested for every connection when
/// its lifetime is not known or has passed.
///
/// `exp` and `expires_in` are numbers of seconds that nothing limits, and the clock counts in 64 bits. A
/// token that is valid until later than the last moment of the clock is kept like any other valid token:
/// its lifetime must not overflow into the past, which would make every connection request a token, and
/// leave none to use while the endpoint does not answer.
TEST(KafkaOAuthBearerOIDC, ATokenIsKeptWhileItIsValid)
{
    getContext();

    const auto now = std::chrono::system_clock::now();
    const String in_an_hour
        = std::to_string(std::chrono::duration_cast<std::chrono::seconds>((now + std::chrono::hours(1)).time_since_epoch()).count());

    const std::vector<Lifetime> lifetimes = {
        {"`expires_in` of an hour", {}, "3600", true},
        {"`exp` in an hour", in_an_hour, {}, true},
        {"`exp` in the year 2286", "9999999999", {}, true},
        {"`exp` beyond the clock", "10000000000000", {}, true},
        {"the largest `exp`", "9223372036854775807", {}, true},
        {"`expires_in` beyond the clock", {}, "10000000000000", true},
        {"the largest `expires_in`", {}, "9223372036854775807", true},
        {"no lifetime", {}, {}, false},
        {"`exp` in the past", "1000000000", {}, false},
        {"the smallest `exp`", "-9223372036854775808", {}, false},
        {"`expires_in` of zero", {}, "0", false},
        {"the smallest `expires_in`", {}, "-9223372036854775808", false},
    };

    for (const auto & lifetime : lifetimes)
    {
        SCOPED_TRACE(lifetime.description);

        const String token = lifetime.expiration ? tokenWithExpiration(*lifetime.expiration) : "an-opaque-token";
        String body = R"({"access_token":")" + token + R"(","token_type":"Bearer")";
        if (lifetime.expires_in)
            body += R"(,"expires_in":)" + *lifetime.expires_in;
        body += "}";
        TokenEndpoint endpoint(std::move(body));

        KafkaOAuthBearerOIDCConfig config;
        config.token_endpoint_url = endpoint.getURL();
        config.client_id = "client";
        config.client_secret = "secret";
        config.log = getLogger("KafkaOAuthBearerOIDCTest");
        const auto provider = createKafkaOIDCTokenProvider(std::move(config));

        const auto first = provider();
        const auto second = provider();
        EXPECT_EQ(first.value, token);
        EXPECT_EQ(second.value, token);
        EXPECT_EQ(endpoint.requests(), lifetime.is_kept ? 1 : 2);
        if (lifetime.is_kept)
        {
            EXPECT_GT(first.expiry, std::chrono::system_clock::now());
        }
    }
}

#endif
