#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/Error.h>
#include <IO/AWS/HTTPClient.h>

#include <gtest/gtest.h>

#include <iterator>

using namespace DB;

/// The expectations are the behavior of the AWS SDK for C++ that the code replaces: the callers decide
/// by the type of an error and by its `retryable` flag whether a request is sent again.

TEST(AWSError, XMLKnownName)
{
    auto error = AWS::makeErrorFromXML(
        404,
        "<?xml version=\"1.0\" encoding=\"UTF-8\"?>\n"
        "<Error><Code>NoSuchKey</Code><Message>The specified key does not exist.</Message>"
        "<Key>data/part.bin</Key><RequestId>4442587FB7D0A2F9</RequestId><HostId>the-host-id</HostId></Error>");

    EXPECT_EQ(error.type, AWS::ErrorType::NO_SUCH_KEY);
    EXPECT_EQ(error.code, "NoSuchKey");
    EXPECT_EQ(error.message, "The specified key does not exist.");
    EXPECT_EQ(error.http_status, 404);
    EXPECT_FALSE(error.retryable);
    EXPECT_EQ(error.request_id, "4442587FB7D0A2F9");

    /// The other fields of the document.
    EXPECT_EQ(error.getDetail("Key"), "data/part.bin");
    EXPECT_EQ(error.getDetail("HostId"), "the-host-id");
    EXPECT_EQ(error.getDetail("Region"), "");
    EXPECT_FALSE(error.details.contains("Code"));
    EXPECT_FALSE(error.details.contains("Message"));
}

TEST(AWSError, XMLTypesAndRetryability)
{
    struct Case
    {
        int status;
        const char * name;
        AWS::ErrorType type;
        bool retryable;
    };

    const Case cases[] = {
        {404, "NoSuchBucket", AWS::ErrorType::NO_SUCH_BUCKET, false},
        {404, "NoSuchUpload", AWS::ErrorType::NO_SUCH_UPLOAD, false},
        {403, "AccessDenied", AWS::ErrorType::ACCESS_DENIED, false},
        {403, "InvalidAccessKeyId", AWS::ErrorType::INVALID_ACCESS_KEY_ID, false},
        {403, "SignatureDoesNotMatch", AWS::ErrorType::SIGNATURE_DOES_NOT_MATCH, false},
        {403, "RequestTimeTooSkewed", AWS::ErrorType::REQUEST_TIME_TOO_SKEWED, true},
        {400, "RequestTimeout", AWS::ErrorType::REQUEST_TIMEOUT, true},
        {400, "InvalidRequest", AWS::ErrorType::INVALID_REQUEST, false},
        {503, "SlowDown", AWS::ErrorType::SLOW_DOWN, true},
        {503, "ServiceUnavailable", AWS::ErrorType::SERVICE_UNAVAILABLE, true},
        {500, "InternalError", AWS::ErrorType::INTERNAL_FAILURE, true},
        {400, "Throttling", AWS::ErrorType::THROTTLING, true},
        {400, "RequestLimitExceeded", AWS::ErrorType::THROTTLING, true},
        {400, "IDPCommunicationError", AWS::ErrorType::NETWORK_CONNECTION, true},
        {400, "InvalidClientTokenId", AWS::ErrorType::INVALID_CLIENT_TOKEN_ID, false},
        {400, "ValidationError", AWS::ErrorType::VALIDATION, false},
        /// MinIO.
        {503, "XMinioServerNotInitialized", AWS::ErrorType::SERVICE_UNAVAILABLE, true},
        {503, "SlowDownWrite", AWS::ErrorType::SLOW_DOWN, true},
        /// Google Cloud Storage.
        {401, "AuthenticationRequired", AWS::ErrorType::ACCESS_DENIED, false},
    };

    for (const auto & c : cases)
    {
        auto error = AWS::makeErrorFromXML(
            c.status, String("<Error><Code>") + c.name + "</Code><Message>the message</Message></Error>");
        EXPECT_EQ(error.type, c.type) << c.name;
        EXPECT_EQ(error.retryable, c.retryable) << c.name;
        EXPECT_EQ(error.code, c.name);
        EXPECT_EQ(error.message, "the message") << c.name;
        EXPECT_EQ(error.http_status, c.status) << c.name;
    }
}

TEST(AWSError, XMLUnknownName)
{
    /// The name is kept in `code`, and the message has the form of the AWS SDK: it is what the users have seen
    /// in the logs and in the exceptions for years, and what tests look for.
    auto error = AWS::makeErrorFromXML(
        400, "<Error><Code>ExpiredToken</Code><Message>The provided token has expired.</Message></Error>");
    EXPECT_EQ(error.type, AWS::ErrorType::UNKNOWN);
    EXPECT_EQ(error.code, "ExpiredToken");
    EXPECT_EQ(error.message, "Unable to parse ExceptionName: ExpiredToken Message: The provided token has expired.");
    EXPECT_EQ(error.http_status, 400);
    EXPECT_FALSE(error.retryable);

    /// An unknown name is not retried even with a status of a server error...
    error = AWS::makeErrorFromXML(500, "<Error><Code>SomethingNew</Code><Message>m</Message></Error>");
    EXPECT_EQ(error.type, AWS::ErrorType::UNKNOWN);
    EXPECT_FALSE(error.retryable);

    /// ...except for "429 Too Many Requests", which asks to slow down whatever the name is.
    error = AWS::makeErrorFromXML(429, "<Error><Code>SomethingNew</Code><Message>m</Message></Error>");
    EXPECT_EQ(error.type, AWS::ErrorType::UNKNOWN);
    EXPECT_EQ(error.code, "SomethingNew");
    EXPECT_TRUE(error.retryable);

    /// The names are matched with their case.
    error = AWS::makeErrorFromXML(404, "<Error><Code>nosuchkey</Code><Message>m</Message></Error>");
    EXPECT_EQ(error.type, AWS::ErrorType::UNKNOWN);

    /// An empty name: the message is kept as it is.
    error = AWS::makeErrorFromXML(400, "<Error><Code></Code><Message>just a message</Message></Error>");
    EXPECT_EQ(error.type, AWS::ErrorType::UNKNOWN);
    EXPECT_EQ(error.code, "");
    EXPECT_EQ(error.message, "just a message");
    EXPECT_FALSE(error.retryable);
}

TEST(AWSError, XMLDetailsOfRedirects)
{
    /// These fields tell the client where the bucket is.
    auto error = AWS::makeErrorFromXML(
        301,
        "<Error><Code>PermanentRedirect</Code>"
        "<Message>The bucket you are attempting to access must be addressed using the specified endpoint.</Message>"
        "<Endpoint>bucket.s3.eu-west-1.amazonaws.com</Endpoint><Bucket>bucket</Bucket>"
        "<RequestId>REQ1</RequestId><HostId>host</HostId></Error>");
    EXPECT_EQ(error.type, AWS::ErrorType::UNKNOWN);
    EXPECT_EQ(error.code, "PermanentRedirect");
    EXPECT_EQ(error.http_status, 301);
    EXPECT_EQ(error.getDetail("Endpoint"), "bucket.s3.eu-west-1.amazonaws.com");
    EXPECT_EQ(error.getDetail("Bucket"), "bucket");
    EXPECT_EQ(error.request_id, "REQ1");

    error = AWS::makeErrorFromXML(
        400,
        "<Error><Code>AuthorizationHeaderMalformed</Code>"
        "<Message>The authorization header is malformed; the region 'us-east-1' is wrong; expecting 'eu-west-1'</Message>"
        "<Region>eu-west-1</Region></Error>");
    EXPECT_EQ(error.code, "AuthorizationHeaderMalformed");
    EXPECT_EQ(error.getDetail("Region"), "eu-west-1");
    EXPECT_FALSE(error.retryable);
}

TEST(AWSError, XMLOtherShapes)
{
    /// The name and the message are trimmed.
    auto error = AWS::makeErrorFromXML(404, "<Error>\n  <Code> NoSuchBucket\n  </Code>\n  <Message>\n   No bucket </Message>\n</Error>");
    EXPECT_EQ(error.type, AWS::ErrorType::NO_SUCH_BUCKET);
    EXPECT_EQ(error.code, "NoSuchBucket");
    EXPECT_EQ(error.message, "No bucket");

    /// The Query protocol (STS): the error is inside of the root element, the request ID is next to it.
    error = AWS::makeErrorFromXML(
        403,
        "<ErrorResponse xmlns=\"https://sts.amazonaws.com/doc/2011-06-15/\"><Error><Type>Sender</Type>"
        "<Code>InvalidClientTokenId</Code><Message>The security token included in the request is invalid.</Message></Error>"
        "<RequestId>7a62c49f-347e-4fc4-9331-6e8eEXAMPLE</RequestId></ErrorResponse>");
    EXPECT_EQ(error.type, AWS::ErrorType::INVALID_CLIENT_TOKEN_ID);
    EXPECT_EQ(error.code, "InvalidClientTokenId");
    EXPECT_EQ(error.message, "The security token included in the request is invalid.");
    EXPECT_EQ(error.request_id, "7a62c49f-347e-4fc4-9331-6e8eEXAMPLE");
    EXPECT_EQ(error.getDetail("Type"), "Sender");
    EXPECT_FALSE(error.retryable);

    /// The EC2 flavor: a list of errors, and another spelling of the request ID.
    error = AWS::makeErrorFromXML(
        503,
        "<Response><Errors><Error><Code>RequestLimitExceeded</Code><Message>Request limit exceeded.</Message></Error></Errors>"
        "<RequestID>ea966190-f9aa-478e-9ede-example</RequestID></Response>");
    EXPECT_EQ(error.type, AWS::ErrorType::THROTTLING);
    EXPECT_TRUE(error.retryable);
    EXPECT_EQ(error.request_id, "ea966190-f9aa-478e-9ede-example");
}

TEST(AWSError, EmptyBody)
{
    /// A response to `HEAD` has no body: the status is all there is.
    struct Case
    {
        int status;
        AWS::ErrorType type;
        bool retryable;
    };

    const Case cases[] = {
        {401, AWS::ErrorType::ACCESS_DENIED, false},
        {403, AWS::ErrorType::ACCESS_DENIED, false},
        {404, AWS::ErrorType::RESOURCE_NOT_FOUND, false},
        {400, AWS::ErrorType::UNKNOWN, false},
        {301, AWS::ErrorType::UNKNOWN, false},
        {412, AWS::ErrorType::UNKNOWN, false},
        {429, AWS::ErrorType::UNKNOWN, true},
        {500, AWS::ErrorType::UNKNOWN, true},
        {502, AWS::ErrorType::UNKNOWN, true},
        {503, AWS::ErrorType::UNKNOWN, true},
        {504, AWS::ErrorType::UNKNOWN, true},
        {501, AWS::ErrorType::UNKNOWN, false},
    };

    for (const auto & c : cases)
    {
        for (const auto & error : {AWS::makeErrorFromXML(c.status, ""), AWS::makeErrorFromJSON(c.status, {}, ""), AWS::makeErrorFromStatus(c.status)})
        {
            EXPECT_EQ(error.type, c.type) << c.status;
            EXPECT_EQ(error.retryable, c.retryable) << c.status;
            EXPECT_EQ(error.code, "") << c.status;
            EXPECT_EQ(error.message, "No response body.") << c.status;
            EXPECT_EQ(error.http_status, c.status);
        }
    }
}

TEST(AWSError, XMLBodyWithoutError)
{
    /// A body that does not describe an error, such as a page of a proxy: the error is told by the status.
    struct Case
    {
        int status;
        AWS::ErrorType type;
        bool retryable;
    };

    const Case cases[] = {
        {403, AWS::ErrorType::ACCESS_DENIED, false},
        {404, AWS::ErrorType::RESOURCE_NOT_FOUND, false},
        {400, AWS::ErrorType::UNKNOWN, false},
        {408, AWS::ErrorType::REQUEST_TIMEOUT, true},
        {429, AWS::ErrorType::SLOW_DOWN, true},
        {500, AWS::ErrorType::INTERNAL_FAILURE, true},
        {501, AWS::ErrorType::UNKNOWN, true},
        {502, AWS::ErrorType::UNKNOWN, true},
        {503, AWS::ErrorType::SERVICE_UNAVAILABLE, true},
        {504, AWS::ErrorType::REQUEST_TIMEOUT, true},
        {509, AWS::ErrorType::THROTTLING, true},
    };

    const char * bodies[] = {
        "<html><head><title>502 Bad Gateway</title></head><body>nginx</body></html>",
        "this is not XML at all",
        "<Error><Message>an error without a code</Message></Error>",
        "<unclosed>",
    };

    for (const auto & c : cases)
    {
        for (const char * body : bodies)
        {
            auto error = AWS::makeErrorFromXML(c.status, body);
            EXPECT_EQ(error.type, c.type) << c.status << " " << body;
            EXPECT_EQ(error.retryable, c.retryable) << c.status << " " << body;
            EXPECT_EQ(error.code, "") << c.status << " " << body;
            EXPECT_EQ(error.http_status, c.status);
        }
    }
}

TEST(AWSError, JSON)
{
    /// The name in the header, with the suffix that the services append after a colon.
    auto error = AWS::makeErrorFromJSON(
        400,
        {{"x-amzn-errortype", "ValidationException:http://internal.amazon.com/coral/com.amazon.coral.validate/"},
         {"x-amzn-requestid", "request-1"}},
        R"({"message":"1 validation error detected"})");
    EXPECT_EQ(error.type, AWS::ErrorType::VALIDATION);
    EXPECT_EQ(error.code, "ValidationException");
    EXPECT_EQ(error.message, "1 validation error detected");
    EXPECT_EQ(error.http_status, 400);
    EXPECT_EQ(error.request_id, "request-1");
    EXPECT_FALSE(error.retryable);

    /// The name in the body, with the namespace before the hash sign.
    error = AWS::makeErrorFromJSON(
        400, {}, R"({"__type":"com.amazon.coral.availability#ThrottlingException","message":"Rate exceeded"})");
    EXPECT_EQ(error.type, AWS::ErrorType::THROTTLING);
    EXPECT_EQ(error.code, "ThrottlingException");
    EXPECT_EQ(error.message, "Rate exceeded");
    EXPECT_TRUE(error.retryable);
    EXPECT_EQ(error.request_id, "");

    /// An unknown name keeps what the service sent.
    error = AWS::makeErrorFromJSON(
        400, {}, R"({"__type":"com.amazonaws.glue#EntityNotFoundException","Message":"Table t not found."})");
    EXPECT_EQ(error.type, AWS::ErrorType::UNKNOWN);
    EXPECT_EQ(error.code, "com.amazonaws.glue#EntityNotFoundException");
    EXPECT_EQ(error.message, "Unable to parse ExceptionName: com.amazonaws.glue#EntityNotFoundException Message: Table t not found.");
    EXPECT_FALSE(error.retryable);

    /// `Message` of the older services wins over `message`.
    error = AWS::makeErrorFromJSON(403, {}, R"({"__type":"AccessDeniedException","Message":"upper","message":"lower"})");
    EXPECT_EQ(error.type, AWS::ErrorType::ACCESS_DENIED);
    EXPECT_EQ(error.message, "upper");

    error = AWS::makeErrorFromJSON(403, {}, R"({"__type":"AccessDeniedException","message":"lower"})");
    EXPECT_EQ(error.message, "lower");

    /// The header wins over the body.
    error = AWS::makeErrorFromJSON(
        400, {{"x-amzn-errortype", "ResourceNotFoundException"}}, R"({"__type":"AccessDeniedException","message":"m"})");
    EXPECT_EQ(error.type, AWS::ErrorType::RESOURCE_NOT_FOUND);
    EXPECT_EQ(error.code, "ResourceNotFoundException");

    /// The REST-JSON flavor.
    error = AWS::makeErrorFromJSON(404, {}, R"({"code":"ResourceNotFoundException","message":"m"})");
    EXPECT_EQ(error.type, AWS::ErrorType::RESOURCE_NOT_FOUND);

    /// "429 Too Many Requests" with a name that is not known.
    error = AWS::makeErrorFromJSON(429, {}, R"({"__type":"SomethingNewException","message":"m"})");
    EXPECT_EQ(error.type, AWS::ErrorType::UNKNOWN);
    EXPECT_TRUE(error.retryable);

    /// A `null` member is treated as absent instead of throwing, so the error of the service and its status are kept.
    error = AWS::makeErrorFromJSON(503, {}, R"({"__type":"InternalServiceException","Message":null})");
    EXPECT_EQ(error.code, "InternalServiceException");
    EXPECT_EQ(error.http_status, 503);

    error = AWS::makeErrorFromJSON(503, {}, R"({"__type":"InternalServiceException","Message":null,"message":"lower"})");
    EXPECT_EQ(error.code, "InternalServiceException");
    EXPECT_NE(error.message.find("lower"), std::string::npos);

    error = AWS::makeErrorFromJSON(503, {}, R"({"__type":null,"message":null})");
    EXPECT_EQ(error.type, AWS::ErrorType::SERVICE_UNAVAILABLE);
    EXPECT_EQ(error.http_status, 503);
}

TEST(AWSError, JSONWithoutName)
{
    /// No name anywhere: the status tells the error, the message is kept.
    auto error = AWS::makeErrorFromJSON(503, {}, R"({"message":"try again later"})");
    EXPECT_EQ(error.type, AWS::ErrorType::SERVICE_UNAVAILABLE);
    EXPECT_EQ(error.message, "try again later");
    EXPECT_EQ(error.code, "");
    EXPECT_TRUE(error.retryable);

    error = AWS::makeErrorFromJSON(400, {}, R"({"message":"bad"})");
    EXPECT_EQ(error.type, AWS::ErrorType::UNKNOWN);
    EXPECT_FALSE(error.retryable);

    /// Not a JSON object.
    error = AWS::makeErrorFromJSON(502, {{"x-amzn-requestid", "request-2"}}, "<html>Bad Gateway</html>");
    EXPECT_EQ(error.type, AWS::ErrorType::UNKNOWN);
    EXPECT_EQ(error.message, "Failed to parse error payload: <html>Bad Gateway</html>");
    EXPECT_EQ(error.http_status, 502);
    EXPECT_EQ(error.request_id, "request-2");
    EXPECT_TRUE(error.retryable);

    error = AWS::makeErrorFromJSON(400, {}, "[1, 2, 3]");
    EXPECT_EQ(error.type, AWS::ErrorType::UNKNOWN);
    EXPECT_FALSE(error.retryable);
}

TEST(AWSError, NamesWithPrefixAndSuffix)
{
    auto error = AWS::makeErrorFromName("com.amazonaws.sts#ExpiredTokenException", "expired");
    EXPECT_EQ(error.type, AWS::ErrorType::UNKNOWN);
    EXPECT_EQ(error.code, "com.amazonaws.sts#ExpiredTokenException");

    error = AWS::makeErrorFromName("aws.protocols#AccessDeniedException", "denied");
    EXPECT_EQ(error.type, AWS::ErrorType::ACCESS_DENIED);
    EXPECT_EQ(error.code, "AccessDeniedException");
    EXPECT_EQ(error.message, "denied");

    error = AWS::makeErrorFromName("ThrottlingException:http://example.com/", "slow");
    EXPECT_EQ(error.type, AWS::ErrorType::THROTTLING);
    EXPECT_EQ(error.code, "ThrottlingException");
    EXPECT_TRUE(error.retryable);

    error = AWS::makeErrorFromName("", "nothing");
    EXPECT_EQ(error.type, AWS::ErrorType::UNKNOWN);
    EXPECT_EQ(error.message, "nothing");
}

TEST(AWSError, RetryableHTTPStatus)
{
    for (int status : {408, 419, 429, 440, 500, 502, 503, 504, 509, 598, 599})
        EXPECT_TRUE(AWS::isRetryableHTTPStatus(status)) << status;

    for (int status : {0, 200, 301, 307, 400, 401, 403, 404, 409, 412, 416, 501, 505})
        EXPECT_FALSE(AWS::isRetryableHTTPStatus(status)) << status;
}

TEST(AWSError, TypeNames)
{
    EXPECT_EQ(AWS::toString(AWS::ErrorType::NO_SUCH_KEY), "NO_SUCH_KEY");
    EXPECT_EQ(AWS::toString(AWS::ErrorType::UNKNOWN), "UNKNOWN");
    EXPECT_EQ(AWS::toString(AWS::ErrorType::NETWORK_CONNECTION), "NETWORK_CONNECTION");
    EXPECT_EQ(AWS::toString(AWS::ErrorType::TOO_MANY_PARTS), "TOO_MANY_PARTS");
}

TEST(AWSError, TypeNumbers)
{
    /// The numbers are written to `system.blob_storage_log` and into the messages of exceptions,
    /// so they stay what `CoreErrors` and `S3Errors` of the AWS SDK for C++ had.
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::INCOMPLETE_SIGNATURE), 0);
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::ACCESS_DENIED), 15);
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::RESOURCE_NOT_FOUND), 16);
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::SLOW_DOWN), 19);
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::REQUEST_TIMEOUT), 24);
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::NETWORK_CONNECTION), 99);
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::UNKNOWN), 100);
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::USER_CANCELLED), 102);
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::ENDPOINT_RESOLUTION_FAILURE), 103);
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::BUCKET_ALREADY_EXISTS), 131);
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::INVALID_REQUEST), 138);
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::NO_SUCH_BUCKET), 141);
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::NO_SUCH_KEY), 142);
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::NO_SUCH_UPLOAD), 143);
    EXPECT_EQ(static_cast<int>(AWS::ErrorType::TOO_MANY_PARTS), 146);
}

TEST(AWSError, ExponentialRetryStrategy)
{
    const AWS::Error retryable(AWS::ErrorType::SLOW_DOWN, "SlowDown", "", true);
    const AWS::Error fatal(AWS::ErrorType::ACCESS_DENIED, "AccessDenied", "", false);

    {
        /// The defaults of the AWS SDK: 10 retries, 0, 50, 100, 200, ... milliseconds between the attempts.
        AWS::ExponentialRetryStrategy strategy;
        EXPECT_EQ(strategy.getMaxAttempts(), 11u);

        for (size_t retries = 0; retries < 10; ++retries)
        {
            EXPECT_TRUE(strategy.shouldRetry(retryable, retries)) << retries;
            EXPECT_FALSE(strategy.shouldRetry(fatal, retries)) << retries;
        }
        EXPECT_FALSE(strategy.shouldRetry(retryable, 10));
        EXPECT_FALSE(strategy.shouldRetry(retryable, 11));

        const Int64 expected_delays[] = {0, 50, 100, 200, 400, 800, 1600, 3200, 6400, 12800};
        for (size_t retries = 0; retries < std::size(expected_delays); ++retries)
            EXPECT_EQ(strategy.getDelayBeforeNextRetry(retryable, retries).count(), expected_delays[retries]) << retries;
    }
    {
        AWS::ExponentialRetryStrategy strategy(/* max_retries_ */ 2, /* scale_factor_ms_ */ 100);
        EXPECT_EQ(strategy.getMaxAttempts(), 3u);
        EXPECT_TRUE(strategy.shouldRetry(retryable, 1));
        EXPECT_FALSE(strategy.shouldRetry(retryable, 2));
        EXPECT_EQ(strategy.getDelayBeforeNextRetry(retryable, 0).count(), 0);
        EXPECT_EQ(strategy.getDelayBeforeNextRetry(retryable, 1).count(), 200);
        EXPECT_EQ(strategy.getDelayBeforeNextRetry(retryable, 2).count(), 400);
    }
    {
        /// No retries at all.
        AWS::ExponentialRetryStrategy strategy(/* max_retries_ */ 0);
        EXPECT_EQ(strategy.getMaxAttempts(), 1u);
        EXPECT_FALSE(strategy.shouldRetry(retryable, 0));
    }
}

#endif
