#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/DateTime.h>
#include <IO/AWS/ResourceClient.h>
#include <IO/AWS/ServiceClient.h>

#include <Common/Exception.h>
#include <Common/VectorWithMemoryTracking.h>
#include <IO/ReadBuffer.h>
#include <IO/ReadBufferFromString.h>

#include <Poco/Net/NetException.h>

#include <gtest/gtest.h>

#include <algorithm>
#include <chrono>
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
        const size_t index = requests;
        ++requests;
        return script[index]();
    }

    void sleepBeforeRetry(std::chrono::milliseconds) const override
    {
        std::lock_guard lock(mutex);
        ++sleeps;
    }
    void disableRequestProcessing() override {}
    void enableRequestProcessing() override {}
    [[nodiscard]] bool isRequestProcessingEnabled() const override { return true; }

    [[nodiscard]] size_t getRequests() const
    {
        std::lock_guard lock(mutex);
        return requests;
    }

    /// How many times the client has waited before the next attempt.
    [[nodiscard]] size_t getSleeps() const
    {
        std::lock_guard lock(mutex);
        return sleeps;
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
    mutable size_t sleeps = 0;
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

namespace
{

/// The response of a service whose clock differs from the clock of this host by `skew`.
/// The header is in the form of RFC 1123 in real responses; the form of ISO 8601 is understood as well.
AWS::HTTPResponse withDateOfService(AWS::HTTPResponse response, std::chrono::seconds skew)
{
    response.headers["date"] = AWS::formatISO8601(std::chrono::system_clock::now() + skew);
    return response;
}

/// Checks that the request was signed for about that time: the dates of this form are ordered as strings.
void expectSignedNear(const ScriptedHTTPClient & http_client, size_t index, AWS::TimePoint time)
{
    const auto headers = http_client.getHeadersOfRequest(index);
    ASSERT_TRUE(headers.contains("x-amz-date"));
    EXPECT_GE(headers.at("x-amz-date"), AWS::formatISO8601Basic(time - std::chrono::minutes(2)));
    EXPECT_LE(headers.at("x-amz-date"), AWS::formatISO8601Basic(time + std::chrono::minutes(2)));
}

}

/// The clock of this host is an hour behind the clock of the service, and the service rejects the signature.
/// Its response tells its time, so the request is sent again at once, signed for that time,
/// and the next requests to the service are signed for it from the first attempt.
TEST(AWSServiceClient, CorrectsTheClockSkew)
{
    const auto skew = std::chrono::hours(1);
    auto http_client = std::make_shared<ScriptedHTTPClient>(VectorWithMemoryTracking<ScriptedHTTPClient::Responder>{
        [&] { return withDateOfService(makeResponse(403, R"({"__type": "InvalidSignatureException", "message": "Signature expired"})"), skew); },
        [&] { return withDateOfService(makeResponse(200, R"({"ok": true})"), skew); },
        [&] { return withDateOfService(makeResponse(200, R"({"ok": true})"), skew); },
    });
    auto credentials_provider = std::make_shared<AWS::StaticCredentialsProvider>("key", "secret");
    auto client = makeClient(http_client, credentials_provider);

    const auto now = std::chrono::system_clock::now();
    auto request = client.createRequest(AWS::HTTPMethod::Post);
    auto outcome = client.sendAndReadBody(request);

    ASSERT_TRUE(outcome.has_value());
    ASSERT_EQ(http_client->getRequests(), 2);
    EXPECT_EQ(http_client->getSleeps(), 0);
    expectSignedNear(*http_client, 0, now);
    expectSignedNear(*http_client, 1, now + skew);

    /// A client that is made of a copy of the configuration talks to the same service.
    AWS::ServiceClient another_client(
        http_client, credentials_provider, std::make_shared<AWS::ExponentialRetryStrategy>(3, 0), client.getConfiguration());
    auto another_request = another_client.createRequest(AWS::HTTPMethod::Post);
    ASSERT_TRUE(another_client.sendAndReadBody(another_request).has_value());
    ASSERT_EQ(http_client->getRequests(), 3);
    expectSignedNear(*http_client, 2, now + skew);
}

/// The same error from a service whose clock is the same as the clock of this host has another cause:
/// the request is not sent again.
TEST(AWSServiceClient, DoesNotRetryASignatureErrorWithoutClockSkew)
{
    auto http_client = std::make_shared<ScriptedHTTPClient>(VectorWithMemoryTracking<ScriptedHTTPClient::Responder>{
        [] { return withDateOfService(makeResponse(403, R"({"__type": "InvalidSignatureException", "message": "no"})"), std::chrono::seconds(0)); },
        [] { return makeResponse(200, R"({"ok": true})"); },
    });
    auto client = makeClient(http_client, std::make_shared<AWS::StaticCredentialsProvider>("key", "secret"));

    auto request = client.createRequest(AWS::HTTPMethod::Post);
    auto outcome = client.sendAndReadBody(request);

    ASSERT_FALSE(outcome.has_value());
    EXPECT_EQ(outcome.error().type, AWS::ErrorType::INVALID_SIGNATURE);
    EXPECT_EQ(http_client->getRequests(), 1);
}

/// A request that is not signed does not depend on the clock: an error is not sent again because of the time of the service.
TEST(AWSServiceClient, DoesNotCorrectTheClockSkewOfUnsignedRequests)
{
    auto http_client = std::make_shared<ScriptedHTTPClient>(VectorWithMemoryTracking<ScriptedHTTPClient::Responder>{
        [] { return withDateOfService(makeResponse(403, R"({"__type": "AccessDeniedException", "message": "no"})"), std::chrono::hours(1)); },
        [] { return makeResponse(200, R"({"ok": true})"); },
    });
    auto client = makeClient(http_client);

    auto request = client.createRequest(AWS::HTTPMethod::Post);
    auto outcome = client.sendAndReadBody(request);

    ASSERT_FALSE(outcome.has_value());
    EXPECT_EQ(http_client->getRequests(), 1);
}

/// The standard retry mode of the AWS SDKs.
TEST(AWSRetryStrategy, Standard)
{
    const AWS::Error transient(AWS::ErrorType::INTERNAL_FAILURE, "InternalFailure", "", /* retryable = */ true);
    const AWS::Error throttled(AWS::ErrorType::THROTTLING, "ThrottlingException", "", /* retryable = */ true);
    const AWS::Error permanent(AWS::ErrorType::ACCESS_DENIED, "AccessDenied", "", /* retryable = */ false);

    /// Three attempts: two retries.
    const AWS::StandardRetryStrategy strategy;
    EXPECT_EQ(strategy.getMaxAttempts(), 3);
    EXPECT_TRUE(strategy.shouldRetry(transient, 0));
    EXPECT_TRUE(strategy.shouldRetry(transient, 1));
    EXPECT_FALSE(strategy.shouldRetry(transient, 2));
    EXPECT_FALSE(strategy.shouldRetry(permanent, 0));

    /// No attempts is one attempt.
    EXPECT_EQ(AWS::StandardRetryStrategy(0).getMaxAttempts(), 1);
    EXPECT_FALSE(AWS::StandardRetryStrategy(0).shouldRetry(transient, 0));
    EXPECT_FALSE(AWS::StandardRetryStrategy(1).shouldRetry(transient, 0));

    /// The limit of the delay doubles, from 50 milliseconds, or from a second if the service asks to slow down, up to 20 seconds.
    using std::chrono::milliseconds;
    EXPECT_EQ(AWS::StandardRetryStrategy::getMaxDelay(transient, 0), milliseconds(50));
    EXPECT_EQ(AWS::StandardRetryStrategy::getMaxDelay(transient, 1), milliseconds(100));
    EXPECT_EQ(AWS::StandardRetryStrategy::getMaxDelay(transient, 8), milliseconds(12800));
    EXPECT_EQ(AWS::StandardRetryStrategy::getMaxDelay(transient, 9), milliseconds(20000));
    EXPECT_EQ(AWS::StandardRetryStrategy::getMaxDelay(transient, 1000), milliseconds(20000));
    EXPECT_EQ(AWS::StandardRetryStrategy::getMaxDelay(throttled, 0), milliseconds(1000));
    EXPECT_EQ(AWS::StandardRetryStrategy::getMaxDelay(throttled, 4), milliseconds(16000));
    EXPECT_EQ(AWS::StandardRetryStrategy::getMaxDelay(throttled, 5), milliseconds(20000));

    /// Any 429 asks to slow down, even with an error name we don't know.
    AWS::Error unknown_too_many_requests(AWS::ErrorType::UNKNOWN, "ModelNotReadyException", "", /* retryable = */ true);
    unknown_too_many_requests.http_status = 429;
    EXPECT_EQ(AWS::StandardRetryStrategy::getMaxDelay(unknown_too_many_requests, 0), milliseconds(1000));

    /// The delay is a random one below the limit.
    for (size_t i = 0; i < 100; ++i)
    {
        const auto delay = strategy.getDelayBeforeNextRetry(transient, 1);
        EXPECT_GE(delay, milliseconds(0));
        EXPECT_LE(delay, milliseconds(100));
    }

    /// The service can ask for a longer delay, which adds five seconds at most.
    AWS::Error asked_to_wait = transient;
    asked_to_wait.headers["x-amz-retry-after"] = "3000";
    EXPECT_EQ(strategy.getDelayBeforeNextRetry(asked_to_wait, 0), milliseconds(3000));

    asked_to_wait.headers["x-amz-retry-after"] = "600000";
    const auto longest_delay = strategy.getDelayBeforeNextRetry(asked_to_wait, 0);
    EXPECT_GE(longest_delay, milliseconds(5000));
    EXPECT_LE(longest_delay, milliseconds(5050));

    /// And not for a shorter one, and what is not a number is not looked at.
    for (const auto * value : {"0", "-5", "soon"})
    {
        asked_to_wait.headers["x-amz-retry-after"] = value;
        EXPECT_LE(strategy.getDelayBeforeNextRetry(asked_to_wait, 0), milliseconds(50)) << value;
    }
}

TEST(AWSResourceClient, RequestForURL)
{
    auto request = AWS::ResourceClient::createRequest(AWS::HTTPMethod::Get, "http://169.254.169.254/latest/meta-data/iam/security-credentials/my%20role?a=b");
    EXPECT_EQ(request.scheme, "http");
    EXPECT_EQ(request.host, "169.254.169.254");
    EXPECT_EQ(request.path, "/latest/meta-data/iam/security-credentials/my%20role?a=b");
    EXPECT_TRUE(request.query.empty());
    EXPECT_EQ(request.getURL(), "http://169.254.169.254/latest/meta-data/iam/security-credentials/my%20role?a=b");
}

/// The query string is sent as it is written: a plus sign is not a space, and the escape sequences are kept.
TEST(AWSResourceClient, RequestForURLKeepsQueryString)
{
    auto request = AWS::ResourceClient::createRequest(AWS::HTTPMethod::Get, "http://127.0.0.1:8080/credentials?token=a+b&x=%2F%20y#fragment");
    EXPECT_EQ(request.getTarget(), "/credentials?token=a+b&x=%2F%20y");

    auto without_path = AWS::ResourceClient::createRequest(AWS::HTTPMethod::Get, "http://127.0.0.1:8080?token=a+b");
    EXPECT_EQ(without_path.getTarget(), "/?token=a+b");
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
