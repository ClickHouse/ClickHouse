#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/Signer.h>

#include <gtest/gtest.h>

using namespace DB;

/// The expected signatures are not computed by the code under test.
///  - "published": taken from the AWS documentation or from `aws-sig-v4-test-suite`, and reproduced with botocore.
///  - "botocore": computed with botocore 1.40 with a fixed clock, and with an independent implementation
///    made of `hashlib` and `hmac` alone that reproduces the published signatures as well.

namespace
{

/// The credentials and the time of the examples of the S3 documentation.
const AWS::Credentials s3_credentials("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY");
/// 2013-05-24 00:00:00 UTC
const AWS::TimePoint s3_time{std::chrono::seconds(1369353600)};

/// The credentials and the time of `aws-sig-v4-test-suite`.
const AWS::Credentials suite_credentials("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY");
/// 2015-08-30 12:36:00 UTC
const AWS::TimePoint suite_time{std::chrono::seconds(1440938160)};

AWS::SigningParameters s3Parameters()
{
    AWS::SigningParameters params;
    params.region = "us-east-1";
    params.service = "s3";
    params.double_encode_path = false;
    params.sign_payload = true;
    params.add_content_sha256_header = true;
    params.time = s3_time;
    return params;
}

AWS::SigningParameters suiteParameters()
{
    AWS::SigningParameters params;
    params.region = "us-east-1";
    params.service = "service";
    params.time = suite_time;
    return params;
}

AWS::HTTPRequest s3Request(AWS::HTTPMethod method, const String & path)
{
    AWS::HTTPRequest request;
    request.method = method;
    request.host = "examplebucket.s3.amazonaws.com";
    request.path = path;
    return request;
}

AWS::HTTPRequest suiteRequest(AWS::HTTPMethod method, const String & path)
{
    AWS::HTTPRequest request;
    request.method = method;
    request.host = "example.amazonaws.com";
    request.path = path;
    return request;
}

String s3Authorization(const String & signed_headers, const String & signature)
{
    return "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request, SignedHeaders=" + signed_headers
        + ", Signature=" + signature;
}

String suiteAuthorization(const String & signed_headers, const String & signature)
{
    return "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/us-east-1/service/aws4_request, SignedHeaders=" + signed_headers
        + ", Signature=" + signature;
}

}

/// The examples of "Signature Calculations for the Authorization Header: Transferring Payload in a Single Chunk"
/// of the Amazon S3 API reference (published).

TEST(AWSSigner, S3GetObject)
{
    auto request = s3Request(AWS::HTTPMethod::Get, "/test.txt");
    request.setHeader("Range", "bytes=0-9");

    AWS::signRequest(request, s3_credentials, s3Parameters());

    EXPECT_EQ(request.getHeader("host"), "examplebucket.s3.amazonaws.com");
    EXPECT_EQ(request.getHeader("x-amz-date"), "20130524T000000Z");
    EXPECT_EQ(request.getHeader("x-amz-content-sha256"), "e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855");
    EXPECT_EQ(request.getHeader("x-amz-content-sha256"), AWS::EMPTY_PAYLOAD_SHA256);
    EXPECT_FALSE(request.hasHeader("x-amz-security-token"));
    EXPECT_EQ(
        request.getHeader("authorization"),
        s3Authorization(
            "host;range;x-amz-content-sha256;x-amz-date", "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"));
}

TEST(AWSSigner, S3PutObject)
{
    /// The key is `test$file.text`: the path of a request is encoded already, and S3 signs it as it is sent.
    auto request = s3Request(AWS::HTTPMethod::Put, "/test%24file.text");
    request.setHeader("Date", "Fri, 24 May 2013 00:00:00 GMT");
    request.setHeader("x-amz-storage-class", "REDUCED_REDUNDANCY");
    request.setBody("Welcome to Amazon S3.");

    AWS::signRequest(request, s3_credentials, s3Parameters());

    EXPECT_EQ(request.getHeader("x-amz-content-sha256"), "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072");
    EXPECT_EQ(
        request.getHeader("authorization"),
        s3Authorization(
            "date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class",
            "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"));

    /// The body is left at its beginning for the HTTP client, and hashing it again gives the same.
    EXPECT_EQ(AWS::hashPayload(request), "44ce7dd67c959e0d3524ffac1771dfbba87d2b6b4b4e99e42034a8b803f8b072");
}

TEST(AWSSigner, S3GetBucketLifecycle)
{
    /// A parameter without a value is `lifecycle=` in the canonical request.
    auto request = s3Request(AWS::HTTPMethod::Get, "/");
    request.query["lifecycle"] = std::nullopt;

    AWS::signRequest(request, s3_credentials, s3Parameters());

    EXPECT_EQ(
        request.getHeader("authorization"),
        s3Authorization("host;x-amz-content-sha256;x-amz-date", "fea454ca298b7da1c68078a5d1bdbfbbe0d65c699e0f91ac7a200a0136783543"));
}

TEST(AWSSigner, S3ListObjects)
{
    auto request = s3Request(AWS::HTTPMethod::Get, "/");
    request.query["prefix"] = "J";
    request.query["max-keys"] = "2";

    AWS::signRequest(request, s3_credentials, s3Parameters());

    EXPECT_EQ(
        request.getHeader("authorization"),
        s3Authorization("host;x-amz-content-sha256;x-amz-date", "34b48302e7b5fa45bde8084f4b7868a86f0a534bc59db6670ed5711ef69dc6f7"));
}

/// The example of "Authenticating Requests: Using Query Parameters" of the Amazon S3 API reference (published).
TEST(AWSSigner, S3PresignedURL)
{
    auto request = s3Request(AWS::HTTPMethod::Get, "/test.txt");

    /// The payload of a presigned URL of S3 is not signed.
    auto params = s3Parameters();
    params.sign_payload = false;
    AWS::presignRequest(request, s3_credentials, params, 86400);

    EXPECT_EQ(request.query.size(), 6);
    EXPECT_EQ(request.query["X-Amz-Algorithm"], "AWS4-HMAC-SHA256");
    EXPECT_EQ(request.query["X-Amz-Credential"], "AKIAIOSFODNN7EXAMPLE/20130524/us-east-1/s3/aws4_request");
    EXPECT_EQ(request.query["X-Amz-Date"], "20130524T000000Z");
    EXPECT_EQ(request.query["X-Amz-Expires"], "86400");
    EXPECT_EQ(request.query["X-Amz-SignedHeaders"], "host");
    EXPECT_EQ(request.query["X-Amz-Signature"], "aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404");

    /// The URL alone is enough: no header carries a part of the signature.
    EXPECT_FALSE(request.hasHeader("authorization"));
    EXPECT_FALSE(request.hasHeader("x-amz-date"));
    EXPECT_FALSE(request.hasHeader("x-amz-content-sha256"));
    EXPECT_EQ(
        request.getURL(),
        "https://examplebucket.s3.amazonaws.com/test.txt"
        "?X-Amz-Algorithm=AWS4-HMAC-SHA256"
        "&X-Amz-Credential=AKIAIOSFODNN7EXAMPLE%2F20130524%2Fus-east-1%2Fs3%2Faws4_request"
        "&X-Amz-Date=20130524T000000Z"
        "&X-Amz-Expires=86400"
        "&X-Amz-Signature=aeeed9bbccd4d02ee5c0109b86d86835f995330da4c265957d157751f604d404"
        "&X-Amz-SignedHeaders=host");
}

/// A session token is one more parameter of a presigned URL, and it is signed (botocore).
TEST(AWSSigner, S3PresignedURLWithSessionToken)
{
    auto request = s3Request(AWS::HTTPMethod::Get, "/test.txt");

    auto params = s3Parameters();
    params.sign_payload = false;
    AWS::Credentials credentials("AKIAIOSFODNN7EXAMPLE", "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "the/session+token=");
    AWS::presignRequest(request, credentials, params, 3600);

    EXPECT_EQ(request.query["X-Amz-Security-Token"], "the/session+token=");
    EXPECT_EQ(request.query["X-Amz-Signature"], "74dec80fa2c6e2d764775e31a81046799e87741265e26635f2d4fa0e67aed242");
    EXPECT_NE(request.getURL().find("&X-Amz-Security-Token=the%2Fsession%2Btoken%3D&"), String::npos);
}

/// The cases of `aws-sig-v4-test-suite` (published).

TEST(AWSSigner, SuiteGetVanilla)
{
    auto request = suiteRequest(AWS::HTTPMethod::Get, "/");

    AWS::signRequest(request, suite_credentials, suiteParameters());

    EXPECT_EQ(request.getHeader("x-amz-date"), "20150830T123600Z");
    /// Only S3 gets the hash of the payload in a header.
    EXPECT_FALSE(request.hasHeader("x-amz-content-sha256"));
    EXPECT_EQ(
        request.getHeader("authorization"),
        suiteAuthorization("host;x-amz-date", "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"));
}

/// The parameters of a custom endpoint are signed in the encoding they are sent in: a plus sign stays as it is,
/// as the AWS SDK did. The expected signature is of the canonical query `c%2B=d%2FeA%2Cf&tenant=a+b`.
TEST(AWSSigner, EndpointQueryKeepsPlusSign)
{
    AWS::HTTPRequest request;
    request.setEndpoint("https://example.amazonaws.com/glue?tenant=a+b&c%2b=d%2fe%41,f");
    EXPECT_EQ(request.getTarget(), "/glue?c%2B=d%2FeA%2Cf&tenant=a+b");

    AWS::signRequest(request, suite_credentials, suiteParameters());

    EXPECT_EQ(
        request.getHeader("authorization"),
        suiteAuthorization("host;x-amz-date", "acc93aabb8ab76729919ea8c2d690d6f7c89948098e31fa232b25027f301dd5b"));
}

TEST(AWSSigner, SuiteGetVanillaQueryOrderKeyCase)
{
    auto request = suiteRequest(AWS::HTTPMethod::Get, "/");
    request.query["Param2"] = "value2";
    request.query["Param1"] = "value1";

    AWS::signRequest(request, suite_credentials, suiteParameters());

    EXPECT_EQ(
        request.getHeader("authorization"),
        suiteAuthorization("host;x-amz-date", "b97d918cfa904a5beff61c982a1b6f458b799221646efd99d3219ec94cdf2500"));
}

TEST(AWSSigner, SuiteGetVanillaQueryOrderValue)
{
    /// A repeated name is signed with all of its values, ordered by them (published).
    auto request = suiteRequest(AWS::HTTPMethod::Get, "/");
    request.query.add("Param1", "value2");
    request.query.add("Param1", "value1");

    AWS::signRequest(request, suite_credentials, suiteParameters());

    EXPECT_EQ(
        request.getHeader("authorization"),
        suiteAuthorization("host;x-amz-date", "5772eed61e12b33fae39ee5e7012498b51d56abc0abb7c60486157bd471c4694"));
}

TEST(AWSSigner, SuiteGetHeaderValueTrim)
{
    auto request = suiteRequest(AWS::HTTPMethod::Get, "/");
    request.setHeader("My-Header1", " value1");
    request.setHeader("My-Header2", " \"a   b   c\"");

    AWS::signRequest(request, suite_credentials, suiteParameters());

    EXPECT_EQ(
        request.getHeader("authorization"),
        suiteAuthorization("host;my-header1;my-header2;x-amz-date", "acc3ed3afb60bb290fc8d2dd0098b9911fcaa05412b367055dee359757a9c736"));
}

/// The suite gives the path before any encoding, and its canonical path is that path encoded once.
/// The canonical path of a service other than S3 is the path of the request encoded once more,
/// so the path of the suite put in place of the path of the request gives the canonical path of the suite.

TEST(AWSSigner, SuiteGetSpace)
{
    auto request = suiteRequest(AWS::HTTPMethod::Get, "/example space/");

    AWS::signRequest(request, suite_credentials, suiteParameters());

    EXPECT_EQ(
        request.getHeader("authorization"),
        suiteAuthorization("host;x-amz-date", "652487583200325589f1fba4c7e578f72c47cb61beeca81406b39ddec1366741"));
}

TEST(AWSSigner, SuiteGetUTF8)
{
    auto request = suiteRequest(AWS::HTTPMethod::Get, "/\xE1\x88\xB4");

    AWS::signRequest(request, suite_credentials, suiteParameters());

    EXPECT_EQ(
        request.getHeader("authorization"),
        suiteAuthorization("host;x-amz-date", "8318018e0b0f223aa2bbf98705b62bb787dc9c0e678f255a891fd03141be5d85"));
}

TEST(AWSSigner, SuitePostFormURLEncoded)
{
    auto request = suiteRequest(AWS::HTTPMethod::Post, "/");
    request.setHeader("Content-Type", "application/x-www-form-urlencoded");
    request.setBody("Param1=value1");

    AWS::signRequest(request, suite_credentials, suiteParameters());

    EXPECT_EQ(
        request.getHeader("authorization"),
        suiteAuthorization("content-type;host;x-amz-date", "ff11897932ad3f4e8b18135d722051e5ac45fc38421b1da7b9d196a0fe09473a"));
}

/// The headers that proxies and HTTP clients change are not signed: the signature is the one of `get-vanilla`.
TEST(AWSSigner, UnsignedHeaders)
{
    auto request = suiteRequest(AWS::HTTPMethod::Get, "/");
    request.setHeader("User-Agent", "test-agent/1.0");
    request.setHeader("X-Amzn-Trace-Id", "Root=1-5759e988-bd862e3fe1be46a994272793");
    request.setHeader("Expect", "100-continue");
    request.setHeader("Transfer-Encoding", "chunked");

    AWS::signRequest(request, suite_credentials, suiteParameters());

    EXPECT_EQ(
        request.getHeader("authorization"),
        suiteAuthorization("host;x-amz-date", "5fa00fa31553b73ebf1942676e86291e8372ff2a2260956d9b8aae1d763fbf31"));
    EXPECT_EQ(request.getHeader("user-agent"), "test-agent/1.0");
}

/// A path that is sent encoded is encoded once more in the canonical request of a service other than S3 (botocore).
TEST(AWSSigner, DoubleEncodingOfPath)
{
    auto request = suiteRequest(AWS::HTTPMethod::Get, "/a%20b/c%2Fd");

    AWS::signRequest(request, suite_credentials, suiteParameters());

    EXPECT_EQ(
        request.getHeader("authorization"),
        suiteAuthorization("host;x-amz-date", "a015660cab6eca543492741e8b7debfa9e32f17beca099c5272132c01cdde558"));
    EXPECT_EQ(request.path, "/a%20b/c%2Fd");
}

/// The session token of temporary credentials goes to a header, and the header is signed (botocore).
TEST(AWSSigner, SessionToken)
{
    auto request = suiteRequest(AWS::HTTPMethod::Post, "/");

    AWS::Credentials credentials("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "the-session-token");
    AWS::signRequest(request, credentials, suiteParameters());

    EXPECT_EQ(request.getHeader("x-amz-security-token"), "the-session-token");
    EXPECT_EQ(
        request.getHeader("authorization"),
        suiteAuthorization("host;x-amz-date;x-amz-security-token", "8be9e04351197ec2bd94454c12c699da115330106d5d96a4eca9a25b84a4df9c"));
}

/// The session credentials of S3 Express One Zone: another name of the service and another header for the token (botocore).
TEST(AWSSigner, S3ExpressSessionToken)
{
    AWS::HTTPRequest request;
    request.host = "bucket--use1-az4--x-s3.s3express-use1-az4.us-east-1.amazonaws.com";
    request.path = "/test.txt";

    auto params = s3Parameters();
    params.service = "s3express";
    params.session_token_header = "x-amz-s3session-token";
    AWS::Credentials credentials("SESSIONKEY", "sessionsecret", "express-session-token");
    AWS::signRequest(request, credentials, params);

    EXPECT_EQ(request.getHeader("x-amz-s3session-token"), "express-session-token");
    EXPECT_FALSE(request.hasHeader("x-amz-security-token"));
    EXPECT_EQ(
        request.getHeader("authorization"),
        "AWS4-HMAC-SHA256 Credential=SESSIONKEY/20130524/us-east-1/s3express/aws4_request, "
        "SignedHeaders=host;x-amz-content-sha256;x-amz-date;x-amz-s3session-token, "
        "Signature=87c58385ca345c704e76797186955aa1aaf09d4a87edb82e93ec107851845fc2");
}

/// A request of a JSON protocol to a non-default port: the port is in the signed `host`, a folded header value
/// is joined, the names and the values of the parameters are encoded, the body is hashed (botocore).
TEST(AWSSigner, PortFoldedHeaderEncodedQueryAndBody)
{
    AWS::HTTPRequest request;
    request.method = AWS::HTTPMethod::Post;
    request.host = "example.amazonaws.com";
    request.port = 8443;
    request.path = "/a%20b/c";
    request.query["name with space"] = "a+b/c=d&e";
    request.query["flag"] = std::nullopt;
    request.setHeader("Content-Type", "application/x-amz-json-1.1");
    request.setHeader("X-Amz-Target", "Service.Operation");
    request.setHeader("X-Custom", "line one\r\n   line two");
    request.setBody("{\"a\":1}");

    AWS::SigningParameters params;
    params.region = "eu-central-1";
    params.service = "glue";
    params.time = suite_time;
    AWS::signRequest(request, suite_credentials, params);

    EXPECT_EQ(request.getHeader("host"), "example.amazonaws.com:8443");
    EXPECT_EQ(
        request.getHeader("authorization"),
        "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/20150830/eu-central-1/glue/aws4_request, "
        "SignedHeaders=content-type;host;x-amz-date;x-amz-target;x-custom, "
        "Signature=e819b9378f22a19752a8ade2c450fc5409550da4131e4d54eb58fddaec366c53");
}

/// A presigned URL of a service other than S3, as `AWS_MSK_IAM` of Kafka makes: the payload is the empty one (botocore).
TEST(AWSSigner, PresignedURLOfAnotherService)
{
    auto make_request = []
    {
        AWS::HTTPRequest request;
        request.host = "kafka.us-east-1.amazonaws.com";
        request.query["Action"] = "kafka-cluster:Connect";
        return request;
    };

    AWS::SigningParameters params;
    params.region = "us-east-1";
    params.service = "kafka-cluster";
    params.time = suite_time;

    {
        auto request = make_request();
        AWS::presignRequest(request, suite_credentials, params, 900);
        EXPECT_EQ(request.query["X-Amz-Credential"], "AKIDEXAMPLE/20150830/us-east-1/kafka-cluster/aws4_request");
        EXPECT_EQ(request.query["X-Amz-Expires"], "900");
        EXPECT_EQ(request.query["X-Amz-Signature"], "c413a83bc64a339e31a5e5e9ed99d778ff843206b427540cafa5122c01e3e993");
        EXPECT_FALSE(request.query.contains("X-Amz-Security-Token"));
    }
    {
        auto request = make_request();
        AWS::Credentials credentials("AKIDEXAMPLE", "wJalrXUtnFEMI/K7MDENG+bPxRfiCYEXAMPLEKEY", "the/session+token=");
        AWS::presignRequest(request, credentials, params, 900);
        EXPECT_EQ(request.query["X-Amz-Security-Token"], "the/session+token=");
        EXPECT_EQ(request.query["X-Amz-Signature"], "112e801ced1d72716718304b93af527d8f9445e1a0e13bed9110b847fad6eeed");
    }
}

/// A request is signed anew for every attempt. The headers of the previous signature are still there,
/// and the previous `authorization` must not become a part of the new signature.
TEST(AWSSigner, SigningAgain)
{
    auto request = s3Request(AWS::HTTPMethod::Get, "/test.txt");
    request.setHeader("Range", "bytes=0-9");

    const String expected = s3Authorization(
        "host;range;x-amz-content-sha256;x-amz-date", "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41");

    /// An attempt at another time first.
    auto earlier = s3Parameters();
    earlier.time = s3_time - std::chrono::seconds(5);
    AWS::signRequest(request, s3_credentials, earlier);
    EXPECT_EQ(request.getHeader("x-amz-date"), "20130523T235955Z");
    EXPECT_NE(request.getHeader("authorization"), expected);
    EXPECT_TRUE(request.getHeader("authorization").starts_with(
        "AWS4-HMAC-SHA256 Credential=AKIAIOSFODNN7EXAMPLE/20130523/us-east-1/s3/aws4_request, "
        "SignedHeaders=host;range;x-amz-content-sha256;x-amz-date, Signature="));

    AWS::signRequest(request, s3_credentials, s3Parameters());
    EXPECT_EQ(request.getHeader("x-amz-date"), "20130524T000000Z");
    EXPECT_EQ(request.getHeader("authorization"), expected);

    AWS::signRequest(request, s3_credentials, s3Parameters());
    EXPECT_EQ(request.getHeader("authorization"), expected);
}

/// The PUT of the S3 example signed anew: the hash of the body that the first signature has put in the header is reused,
/// and the body is still sent from its beginning.
TEST(AWSSigner, SigningAgainWithBody)
{
    auto request = s3Request(AWS::HTTPMethod::Put, "/test%24file.text");
    request.setHeader("Date", "Fri, 24 May 2013 00:00:00 GMT");
    request.setHeader("x-amz-storage-class", "REDUCED_REDUNDANCY");
    request.setBody("Welcome to Amazon S3.");

    for (size_t attempt = 0; attempt < 2; ++attempt)
    {
        AWS::signRequest(request, s3_credentials, s3Parameters());
        EXPECT_EQ(
            request.getHeader("authorization"),
            s3Authorization(
                "date;host;x-amz-content-sha256;x-amz-date;x-amz-storage-class",
                "98ad721746da40c64f1a55b78f14c238d841ea1380cd77a1b5971af0ece108bd"));
    }
}

/// A request with empty credentials is anonymous: it is left as it is.
TEST(AWSSigner, EmptyCredentials)
{
    auto request = s3Request(AWS::HTTPMethod::Get, "/test.txt");
    AWS::signRequest(request, AWS::Credentials{}, s3Parameters());
    EXPECT_TRUE(request.headers.empty());

    AWS::presignRequest(request, AWS::Credentials{}, s3Parameters(), 60);
    EXPECT_TRUE(request.headers.empty());
    EXPECT_TRUE(request.query.empty());
}

/// The next attempt of a request can have credentials without a session token, or no credentials at all.
/// Once what the previous signature has put is removed, the request is as if it was never signed.
TEST(AWSSigner, RemoveSignature)
{
    auto request = s3Request(AWS::HTTPMethod::Get, "/test.txt");
    request.setHeader("Range", "bytes=0-9");

    const AWS::Credentials temporary_credentials(s3_credentials.access_key_id, "wJalrXUtnFEMI/K7MDENG/bPxRfiCYEXAMPLEKEY", "the-session-token");
    EXPECT_TRUE(AWS::signRequest(request, temporary_credentials, s3Parameters()));
    EXPECT_TRUE(request.hasHeader("authorization"));
    EXPECT_EQ(request.getHeader("x-amz-date"), "20130524T000000Z");
    EXPECT_EQ(request.getHeader("x-amz-security-token"), "the-session-token");

    /// No credentials: the request is anonymous.
    AWS::removeSignature(request, s3Parameters());
    EXPECT_FALSE(AWS::signRequest(request, AWS::Credentials{}, s3Parameters()));
    EXPECT_FALSE(request.hasHeader("authorization"));
    EXPECT_FALSE(request.hasHeader("x-amz-date"));
    EXPECT_FALSE(request.hasHeader("x-amz-security-token"));
    EXPECT_EQ(request.getHeader("range"), "bytes=0-9");

    /// Credentials without a session token: the signature is the one of `SigningAgain`, of a request that never had the token.
    EXPECT_TRUE(AWS::signRequest(request, temporary_credentials, s3Parameters()));
    AWS::removeSignature(request, s3Parameters());
    EXPECT_TRUE(AWS::signRequest(request, s3_credentials, s3Parameters()));
    EXPECT_FALSE(request.hasHeader("x-amz-security-token"));
    EXPECT_EQ(
        request.getHeader("authorization"),
        s3Authorization("host;range;x-amz-content-sha256;x-amz-date", "f0e8bdb87c964420e857bd35b5d6ed310bd44f0170aba48dd91039c6036bdb41"));

    /// The names of the headers are the ones of the parameters: the token of S3 Express One Zone, the date of Google Cloud Storage.
    auto other_names = s3Parameters();
    other_names.session_token_header = "x-amz-s3session-token";
    other_names.google = true;
    EXPECT_TRUE(AWS::signRequest(request, temporary_credentials, other_names));
    EXPECT_TRUE(request.hasHeader("x-goog-date"));
    EXPECT_EQ(request.getHeader("x-amz-s3session-token"), "the-session-token");
    AWS::removeSignature(request, other_names);
    EXPECT_FALSE(request.hasHeader("authorization"));
    EXPECT_FALSE(request.hasHeader("x-goog-date"));
    EXPECT_FALSE(request.hasHeader("x-amz-s3session-token"));
}

/// Without a fixed time the signature has the current time.
TEST(AWSSigner, CurrentTime)
{
    auto request = suiteRequest(AWS::HTTPMethod::Get, "/");
    auto params = suiteParameters();
    params.time.reset();

    auto before = AWS::formatISO8601Basic(std::chrono::system_clock::now());
    AWS::signRequest(request, suite_credentials, params);
    auto after = AWS::formatISO8601Basic(std::chrono::system_clock::now());

    /// The timestamps of this form are ordered as strings.
    EXPECT_GE(request.getHeader("x-amz-date"), before);
    EXPECT_LE(request.getHeader("x-amz-date"), after);
    EXPECT_TRUE(request.getHeader("authorization").starts_with(
        "AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/" + request.getHeader("x-amz-date").substr(0, 8) + "/us-east-1/service/aws4_request, "));
}

/// Google Cloud Storage takes the same signature under its own names. The expected signature is computed with
/// the independent implementation mentioned above, which differs from the AWS one only in these names.
TEST(AWSSigner, GOOG4)
{
    AWS::HTTPRequest request;
    request.method = AWS::HTTPMethod::Put;
    request.host = "storage.googleapis.com";
    request.path = "/bucket/key.txt";
    request.setHeader("x-goog-if-generation-match", "0");
    request.setBody("hello");

    AWS::SigningParameters params;
    params.region = "auto";
    params.service = "storage";
    params.double_encode_path = false;
    params.add_content_sha256_header = true;
    params.google = true;
    params.time = s3_time;

    AWS::Credentials credentials("GOOG1EXAMPLEKEY", "example-secret");
    AWS::signRequest(request, credentials, params);

    EXPECT_EQ(request.getHeader("x-goog-date"), "20130524T000000Z");
    EXPECT_EQ(request.getHeader("x-goog-content-sha256"), "2cf24dba5fb0a30e26e83b2ac5b9e29e1b161e5c1fa7425e73043362938b9824");
    EXPECT_FALSE(request.hasHeader("x-amz-date"));
    EXPECT_FALSE(request.hasHeader("x-amz-content-sha256"));
    EXPECT_EQ(
        request.getHeader("authorization"),
        "GOOG4-HMAC-SHA256 Credential=GOOG1EXAMPLEKEY/20130524/auto/storage/goog4_request, "
        "SignedHeaders=host;x-goog-content-sha256;x-goog-date;x-goog-if-generation-match, "
        "Signature=30c20584294b6610519dece7171a57de0a38c855688c65c7e1ee83c2c9412fa3");
}

#endif
