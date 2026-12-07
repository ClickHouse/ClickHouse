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

#include <algorithm>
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

    AWS::HTTPResponse makeRequest(AWS::HTTPRequest & request) const override
    {
        std::lock_guard lock(mutex);
        if (requests >= script.size())
            throw Exception(ErrorCodes::CANNOT_READ_ALL_DATA, "The script has no response for the request {}", requests + 1);
        headers_of_requests.push_back(request.headers);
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

    /// The headers that the request had when it was sent for the given time, from zero.
    [[nodiscard]] AWS::HTTPHeaders getHeadersOfRequest(size_t index) const
    {
        std::lock_guard lock(mutex);
        return headers_of_requests.at(index);
    }

private:
    const VectorWithMemoryTracking<Responder> script;
    mutable std::mutex mutex;
    mutable size_t requests = 0;
    mutable VectorWithMemoryTracking<AWS::HTTPHeaders> headers_of_requests;
};

/// Gives the next credentials of the script on every call, and the last ones after that.
class ScriptedCredentialsProvider : public AWS::ICredentialsProvider
{
public:
    explicit ScriptedCredentialsProvider(VectorWithMemoryTracking<AWS::Credentials> script_) : script(std::move(script_)) {}

    AWS::Credentials getCredentials() override
    {
        std::lock_guard lock(mutex);
        const auto & res = script[std::min(calls, script.size() - 1)];
        ++calls;
        return res;
    }

private:
    const VectorWithMemoryTracking<AWS::Credentials> script;
    std::mutex mutex;
    size_t calls = 0;
};

AWS::HTTPResponse makeResponse(int status, String body)
{
    AWS::HTTPResponse response;
    response.status = status;
    response.body = std::make_unique<ReadBufferFromOwnString>(std::move(body));
    return response;
}

AWS::ServiceClient makeClient(const std::shared_ptr<ScriptedHTTPClient> & http_client, AWS::CredentialsProviderPtr credentials_provider = nullptr)
{
    AWS::ServiceClient::Configuration configuration;
    configuration.endpoint = "http://service.test:8080";
    configuration.signing.region = "us-east-1";
    configuration.signing.service = "service";
    configuration.error_format = AWS::ServiceClient::ErrorFormat::JSON;
    return AWS::ServiceClient(
        http_client, std::move(credentials_provider), std::make_shared<AWS::ExponentialRetryStrategy>(3, 0), configuration);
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

/// A request that is sent again is the same object. When there are no credentials by the next attempt
/// (their refresh has failed), the request is sent anonymous, as a request without credentials always is:
/// the signature of the previous attempt, its date and its session token are not sent once more.
/// And an attempt with credentials that have no session token does not send the token of the previous ones.
TEST(AWSServiceClient, AttemptIsNotSentWithTheSignatureOfThePreviousOne)
{
    auto http_client = std::make_shared<ScriptedHTTPClient>(VectorWithMemoryTracking<ScriptedHTTPClient::Responder>{
        [] { return makeResponse(500, R"({"__type": "InternalFailure", "message": "try again"})"); },
        [] { return makeResponse(500, R"({"__type": "InternalFailure", "message": "try again"})"); },
        [] { return makeResponse(200, R"({"ok": true})"); },
    });
    auto credentials_provider = std::make_shared<ScriptedCredentialsProvider>(VectorWithMemoryTracking<AWS::Credentials>{
        AWS::Credentials("temporary_key", "secret", "the-session-token"),
        AWS::Credentials{},
        AWS::Credentials("permanent_key", "secret"),
    });
    auto client = makeClient(http_client, credentials_provider);

    auto request = client.createRequest(AWS::HTTPMethod::Post);
    auto outcome = client.sendAndReadBody(request);

    ASSERT_TRUE(outcome.has_value());
    ASSERT_EQ(http_client->getRequests(), 3);

    const auto first = http_client->getHeadersOfRequest(0);
    ASSERT_TRUE(first.contains("authorization"));
    EXPECT_TRUE(first.at("authorization").starts_with("AWS4-HMAC-SHA256 Credential=temporary_key/"));
    EXPECT_TRUE(first.contains("x-amz-date"));
    ASSERT_TRUE(first.contains("x-amz-security-token"));
    EXPECT_EQ(first.at("x-amz-security-token"), "the-session-token");

    const auto second = http_client->getHeadersOfRequest(1);
    EXPECT_FALSE(second.contains("authorization"));
    EXPECT_FALSE(second.contains("x-amz-date"));
    EXPECT_FALSE(second.contains("x-amz-security-token"));
    EXPECT_TRUE(second.contains("host"));

    const auto third = http_client->getHeadersOfRequest(2);
    ASSERT_TRUE(third.contains("authorization"));
    EXPECT_TRUE(third.at("authorization").starts_with("AWS4-HMAC-SHA256 Credential=permanent_key/"));
    EXPECT_FALSE(third.at("authorization").contains("x-amz-security-token"));
    EXPECT_TRUE(third.contains("x-amz-date"));
    EXPECT_FALSE(third.contains("x-amz-security-token"));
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
