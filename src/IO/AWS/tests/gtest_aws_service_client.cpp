#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/ResourceClient.h>
#include <IO/AWS/ServiceClient.h>

#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromString.h>

#include <Poco/Net/NetException.h>

#include <gtest/gtest.h>

#include <functional>
#include <mutex>


using namespace DB;

namespace DB::ErrorCodes
{
    extern const int CANNOT_READ_ALL_DATA;
}

namespace
{

/// The body of a response that ends before its declared length: the connection is closed in the middle.
/// The exception is the one that the HTTP session throws then, a failure of the network.
class TruncatedBody : public ReadBuffer
{
public:
    TruncatedBody() : ReadBuffer(nullptr, 0) {}

private:
    bool nextImpl() override
    {
        throw Poco::Net::MessageException("Unexpected EOF");
    }
};

/// Answers every request with the next response of the script, and counts the requests.
class ScriptedHTTPClient : public AWS::IHTTPClient
{
public:
    using Responder = std::function<AWS::HTTPResponse()>;

    explicit ScriptedHTTPClient(VectorWithMemoryTracking<Responder> script_) : script(std::move(script_)) {}

    AWS::HTTPResponse makeRequest(AWS::HTTPRequest &) const override
    {
        std::lock_guard lock(mutex);
        if (requests >= script.size())
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "The script has no response for the request {}", requests + 1);
        return script[requests++]();
    }

    void sleepBeforeRetry(std::chrono::milliseconds) const override {}
    void disableRequestProcessing() override {}
    void enableRequestProcessing() override {}
    [[nodiscard]] bool isRequestProcessingEnabled() const override { return true; }

    [[nodiscard]] size_t getRequests() const
    {
        std::lock_guard lock(mutex);
        return requests;
    }

private:
    const VectorWithMemoryTracking<Responder> script;
    mutable std::mutex mutex;
    mutable size_t requests = 0;
};

AWS::HTTPResponse makeResponse(int status, String body)
{
    AWS::HTTPResponse response;
    response.status = status;
    response.body = std::make_unique<ReadBufferFromOwnString>(std::move(body));
    return response;
}

AWS::ServiceClient makeClient(const std::shared_ptr<ScriptedHTTPClient> & http_client)
{
    AWS::ServiceClient::Configuration configuration;
    configuration.endpoint = "http://service.test:8080";
    configuration.error_format = AWS::ServiceClient::ErrorFormat::JSON;
    return AWS::ServiceClient(http_client, nullptr, std::make_shared<AWS::ExponentialRetryStrategy>(3, 0), configuration);
}

}

TEST(AWSServiceClient, RetriesAnErrorOfTheService)
{
    auto http_client = std::make_shared<ScriptedHTTPClient>(VectorWithMemoryTracking<ScriptedHTTPClient::Responder>{
        [] { return makeResponse(500, R"({"__type": "InternalFailure", "message": "try again"})"); },
        [] { return makeResponse(200, R"({"ok": true})"); },
    });
    auto client = makeClient(http_client);

    auto request = client.createRequest(AWS::HTTPMethod::Post);
    auto outcome = client.sendAndReadBody(request);

    ASSERT_TRUE(outcome.has_value());
    EXPECT_EQ(*outcome, R"({"ok": true})");
    EXPECT_EQ(http_client->getRequests(), 2);
}

TEST(AWSServiceClient, DoesNotRetryAnErrorThatIsNotWorthIt)
{
    auto http_client = std::make_shared<ScriptedHTTPClient>(VectorWithMemoryTracking<ScriptedHTTPClient::Responder>{
        [] { return makeResponse(400, R"({"__type": "ValidationException", "message": "no"})"); },
        [] { return makeResponse(200, R"({"ok": true})"); },
    });
    auto client = makeClient(http_client);

    auto request = client.createRequest(AWS::HTTPMethod::Post);
    auto outcome = client.sendAndReadBody(request);

    ASSERT_FALSE(outcome.has_value());
    EXPECT_EQ(outcome.error().http_status, 400);
    EXPECT_EQ(http_client->getRequests(), 1);
}

/// The service has done a request whose response has a status of success. When the rest of the response
/// is lost, the request is not sent again: it could be a request that is not safe to repeat,
/// and it is the caller who knows it. The failure is an exception.
TEST(AWSServiceClient, DoesNotRetryWhenTheBodyOfASuccessIsLost)
{
    auto http_client = std::make_shared<ScriptedHTTPClient>(VectorWithMemoryTracking<ScriptedHTTPClient::Responder>{
        []
        {
            AWS::HTTPResponse response;
            response.status = 200;
            response.body = std::make_unique<TruncatedBody>();
            return response;
        },
        [] { return makeResponse(200, R"({"ok": true})"); },
    });
    auto client = makeClient(http_client);

    auto request = client.createRequest(AWS::HTTPMethod::Post);
    EXPECT_THROW(
        {
            auto outcome = client.sendAndReadBody(request);
            (void)outcome;
        },
        Poco::Net::MessageException);
    EXPECT_EQ(http_client->getRequests(), 1);
}

TEST(AWSResourceClient, RequestForURL)
{
    auto request = AWS::ResourceClient::createRequest(AWS::HTTPMethod::Get, "http://169.254.169.254/latest/meta-data/iam/security-credentials/my%20role?a=b");
    EXPECT_EQ(request.scheme, "http");
    EXPECT_EQ(request.host, "169.254.169.254");
    EXPECT_EQ(request.path, "/latest/meta-data/iam/security-credentials/my%20role");
    ASSERT_TRUE(request.query.contains("a"));
    EXPECT_EQ(request.query.at("a"), "b");
    EXPECT_EQ(request.getURL(), "http://169.254.169.254/latest/meta-data/iam/security-credentials/my%20role?a=b");
}

/// The endpoint of the instance metadata service is given without a scheme as well, as `host:port`.
TEST(AWSResourceClient, RequestForURLWithoutScheme)
{
    auto request = AWS::ResourceClient::createRequest(AWS::HTTPMethod::Put, "resolver:8080/latest/api/token");
    EXPECT_EQ(request.method, AWS::HTTPMethod::Put);
    EXPECT_EQ(request.scheme, "http");
    EXPECT_EQ(request.host, "resolver");
    EXPECT_EQ(request.port, 8080);
    EXPECT_EQ(request.path, "/latest/api/token");
    EXPECT_EQ(request.getURL(), "http://resolver:8080/latest/api/token");

    auto without_path = AWS::ResourceClient::createRequest(AWS::HTTPMethod::Get, "resolver:8080");
    EXPECT_EQ(without_path.scheme, "http");
    EXPECT_EQ(without_path.host, "resolver");
    EXPECT_EQ(without_path.port, 8080);
}

#endif
