#include "config.h"

#if USE_AWS_S3

#include <IO/AWS/HTTP.h>
#include <IO/AWS/HTTPClient.h>

#include <Common/Exception.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/SeekableReadBuffer.h>

#include <gtest/gtest.h>

#include <algorithm>

using namespace DB;

namespace DB::ErrorCodes
{
    extern const int BAD_ARGUMENTS;
}

TEST(AWSHTTP, EncodeURIComponent)
{
    /// Only the unreserved characters of RFC 3986 are kept: this is what the Signature Version 4 prescribes.
    EXPECT_EQ(AWS::encodeURIComponent(""), "");
    EXPECT_EQ(
        AWS::encodeURIComponent("ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~"),
        "ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-._~");
    EXPECT_EQ(AWS::encodeURIComponent("a b"), "a%20b");
    EXPECT_EQ(AWS::encodeURIComponent("a+b"), "a%2Bb");
    EXPECT_EQ(AWS::encodeURIComponent("a/b"), "a%2Fb");
    EXPECT_EQ(AWS::encodeURIComponent("a=b&c"), "a%3Db%26c");
    EXPECT_EQ(AWS::encodeURIComponent("100%"), "100%25");
    EXPECT_EQ(AWS::encodeURIComponent("!*'()"), "%21%2A%27%28%29");
    EXPECT_EQ(AWS::encodeURIComponent(":@$,;?#[]"), "%3A%40%24%2C%3B%3F%23%5B%5D");
    /// Every byte of a multi-byte character, with upper-case hex digits.
    EXPECT_EQ(AWS::encodeURIComponent("\xE1\x88\xB4"), "%E1%88%B4");
    EXPECT_EQ(AWS::encodeURIComponent(std::string_view("\x00\x7F\xFF", 3)), "%00%7F%FF");
}

TEST(AWSHTTP, EncodePath)
{
    /// The slashes separate the segments and are kept, every segment is encoded.
    EXPECT_EQ(AWS::encodePath(""), "");
    EXPECT_EQ(AWS::encodePath("/"), "/");
    EXPECT_EQ(AWS::encodePath("/bucket/key.txt"), "/bucket/key.txt");
    EXPECT_EQ(AWS::encodePath("/a b/c+d"), "/a%20b/c%2Bd");
    EXPECT_EQ(AWS::encodePath("/test$file.text"), "/test%24file.text");
    EXPECT_EQ(AWS::encodePath("relative/path/"), "relative/path/");
    EXPECT_EQ(AWS::encodePath("//double//slash"), "//double//slash");
    EXPECT_EQ(AWS::encodePath("/key with ? and # and %"), "/key%20with%20%3F%20and%20%23%20and%20%25");
    /// A path that is encoded already is encoded once more: this is the canonical path of the services other than S3.
    EXPECT_EQ(AWS::encodePath("/a%20b/c%2Fd"), "/a%2520b/c%252Fd");
}

TEST(AWSHTTP, DecodeURIComponent)
{
    EXPECT_EQ(AWS::decodeURIComponent(""), "");
    EXPECT_EQ(AWS::decodeURIComponent("%41"), "A");
    EXPECT_EQ(AWS::decodeURIComponent("a%2Fb%20c"), "a/b c");
    EXPECT_EQ(AWS::decodeURIComponent("%e1%88%b4"), "\xE1\x88\xB4");
    EXPECT_EQ(AWS::decodeURIComponent("%E1%88%B4"), "\xE1\x88\xB4");
    /// The plus sign is a plus sign: this is not the encoding of HTML forms.
    EXPECT_EQ(AWS::decodeURIComponent("a+b"), "a+b");
    /// Malformed escape sequences are left as they are.
    EXPECT_EQ(AWS::decodeURIComponent("%"), "%");
    EXPECT_EQ(AWS::decodeURIComponent("%4"), "%4");
    EXPECT_EQ(AWS::decodeURIComponent("%zz"), "%zz");
    EXPECT_EQ(AWS::decodeURIComponent("100%"), "100%");
    EXPECT_EQ(AWS::decodeURIComponent("%4%41"), "%4A");
    EXPECT_EQ(AWS::decodeURIComponent("%2541"), "%41");

    const String all_bytes = []
    {
        String res;
        for (int c = 0; c < 256; ++c)
            res += static_cast<char>(c);
        return res;
    }();
    EXPECT_EQ(AWS::decodeURIComponent(AWS::encodeURIComponent(all_bytes)), all_bytes);
}

TEST(AWSHTTP, MethodNames)
{
    EXPECT_EQ(AWS::toString(AWS::HTTPMethod::Get), "GET");
    EXPECT_EQ(AWS::toString(AWS::HTTPMethod::Post), "POST");
    EXPECT_EQ(AWS::toString(AWS::HTTPMethod::Delete), "DELETE");
    EXPECT_EQ(AWS::toString(AWS::HTTPMethod::Put), "PUT");
    EXPECT_EQ(AWS::toString(AWS::HTTPMethod::Head), "HEAD");
    EXPECT_EQ(AWS::toString(AWS::HTTPMethod::Patch), "PATCH");
}

TEST(AWSHTTP, QueryString)
{
    AWS::HTTPRequest request;
    EXPECT_EQ(request.getQueryString(), "");
    EXPECT_EQ(request.getTarget(), "/");

    /// A parameter without a value is a bare name: S3 tells `?uploads` from `?uploads=` in some implementations.
    request.query["uploads"] = std::nullopt;
    EXPECT_EQ(request.getQueryString(), "?uploads");

    /// A parameter with an empty value keeps its equals sign.
    request.query["prefix"] = "";
    EXPECT_EQ(request.getQueryString(), "?prefix=&uploads");

    /// The parameters go in the order of their names; the names and the values are encoded.
    request.query["list-type"] = "2";
    request.query["continuation token"] = "a+b/c=d&e";
    request.query["delimiter"] = "/";
    EXPECT_EQ(request.getQueryString(), "?continuation%20token=a%2Bb%2Fc%3Dd%26e&delimiter=%2F&list-type=2&prefix=&uploads");

    request.path = "/bucket/a%20b";
    EXPECT_EQ(request.getTarget(), "/bucket/a%20b?continuation%20token=a%2Bb%2Fc%3Dd%26e&delimiter=%2F&list-type=2&prefix=&uploads");
}

TEST(AWSHTTP, SetEndpoint)
{
    {
        AWS::HTTPRequest request;
        request.setEndpoint("https://host.example.com:8443/prefix");
        EXPECT_EQ(request.scheme, "https");
        EXPECT_EQ(request.host, "host.example.com");
        EXPECT_EQ(request.port, 8443);
        EXPECT_EQ(request.path, "/prefix");
        EXPECT_EQ(request.getAuthority(), "host.example.com:8443");
        EXPECT_EQ(request.getURL(), "https://host.example.com:8443/prefix");
    }
    {
        /// The default port of the scheme is not a part of the `Host` header, and so of the signature.
        AWS::HTTPRequest request;
        request.setEndpoint("https://s3.amazonaws.com:443/");
        EXPECT_EQ(request.scheme, "https");
        EXPECT_EQ(request.port, 0);
        EXPECT_EQ(request.path, "/");
        EXPECT_EQ(request.getAuthority(), "s3.amazonaws.com");
        EXPECT_EQ(request.getURL(), "https://s3.amazonaws.com/");
    }
    {
        AWS::HTTPRequest request;
        request.setEndpoint("http://localhost:80");
        EXPECT_EQ(request.scheme, "http");
        EXPECT_EQ(request.port, 0);
        EXPECT_EQ(request.path, "/");
        EXPECT_EQ(request.getAuthority(), "localhost");
    }
    {
        /// The default port of the other scheme is not a default one.
        AWS::HTTPRequest request;
        request.setEndpoint("http://localhost:443");
        EXPECT_EQ(request.port, 443);
        EXPECT_EQ(request.getAuthority(), "localhost:443");

        request.setEndpoint("https://localhost:80");
        EXPECT_EQ(request.port, 80);
        EXPECT_EQ(request.getAuthority(), "localhost:80");
    }
    {
        AWS::HTTPRequest request;
        request.setEndpoint("http://localhost:9000");
        EXPECT_EQ(request.scheme, "http");
        EXPECT_EQ(request.host, "localhost");
        EXPECT_EQ(request.port, 9000);
        EXPECT_EQ(request.path, "/");
        EXPECT_EQ(request.getURL(), "http://localhost:9000/");
    }
    {
        /// The path is kept as it is, with the slashes at the end: a service behind a proxy can be routed by it.
        AWS::HTTPRequest request;
        request.setEndpoint("http://127.0.0.1:9000/root/data//");
        EXPECT_EQ(request.host, "127.0.0.1");
        EXPECT_EQ(request.path, "/root/data//");
    }
    {
        /// The query string is kept too.
        AWS::HTTPRequest request;
        request.setEndpoint("http://127.0.0.1:9000/glue/?tenant=demo&a%20b=c%2Fd&flag");
        EXPECT_EQ(request.path, "/glue/");
        ASSERT_EQ(request.query.size(), 3u);
        EXPECT_EQ(request.query.at("tenant"), "demo");
        EXPECT_EQ(request.query.at("a b"), "c/d");
        EXPECT_EQ(request.query.at("flag"), std::nullopt);
        EXPECT_EQ(request.getTarget(), "/glue/?a%20b=c%2Fd&flag&tenant=demo");
    }
    {
        /// A repeated name keeps all of its values, in their order, as the AWS SDK did.
        AWS::HTTPRequest request;
        request.setEndpoint("http://127.0.0.1:9000/glue/?tenant=b&x=1&tenant=a");
        ASSERT_EQ(request.query.size(), 3u);
        EXPECT_EQ(request.getTarget(), "/glue/?tenant=b&tenant=a&x=1");
        /// `operator[]` sets the only value of a name.
        request.query["tenant"] = "c";
        EXPECT_EQ(request.getTarget(), "/glue/?tenant=c&x=1");
    }
    {
        /// The parameters of the endpoint are sent in the encoding they were written in, with the escape sequences
        /// normalized. A plus sign is kept as it is, as the AWS SDK did: a gateway that decodes the query as a form
        /// takes it for a space, and `%2B` would be a plus for it.
        AWS::HTTPRequest request;
        request.setEndpoint("http://127.0.0.1:9000/glue?tenant=a+b&c%2b=d%2fe%41,f&flag+x&tenant=%2B");
        ASSERT_EQ(request.query.size(), 4u);
        EXPECT_EQ(request.query.at("tenant"), "a+b");
        EXPECT_EQ(request.query.at("c+"), "d/eA,f");
        EXPECT_EQ(request.query.at("flag+x"), std::nullopt);
        EXPECT_EQ(request.getTarget(), "/glue?c%2B=d%2FeA%2Cf&flag+x&tenant=a+b&tenant=%2B");
        /// A parameter that is added or set by ClickHouse is encoded in the usual way.
        request.query.add("tenant", "x+y");
        EXPECT_EQ(request.getTarget(), "/glue?c%2B=d%2FeA%2Cf&flag+x&tenant=a+b&tenant=%2B&tenant=x%2By");
        request.query["tenant"] = "p+q";
        EXPECT_EQ(request.getTarget(), "/glue?c%2B=d%2FeA%2Cf&flag+x&tenant=p%2Bq");
    }
    {
        AWS::HTTPRequest request;
        request.setEndpoint("http://[::1]:9000/x");
        EXPECT_EQ(request.host, "[::1]");
        EXPECT_EQ(request.port, 9000);
        EXPECT_EQ(request.getAuthority(), "[::1]:9000");
        EXPECT_EQ(request.getURL(), "http://[::1]:9000/x");
    }
    {
        AWS::HTTPRequest request;
        auto expect_bad_arguments = [&](const String & endpoint)
        {
            try
            {
                request.setEndpoint(endpoint);
                ADD_FAILURE() << "No exception for the endpoint " << endpoint;
            }
            catch (const Exception & e)
            {
                EXPECT_EQ(e.code(), ErrorCodes::BAD_ARGUMENTS) << endpoint;
            }
        };
        expect_bad_arguments("ftp://host/path");
        expect_bad_arguments("host.example.com");
        expect_bad_arguments("https:///path");
    }
}

/// The host that a redirect of S3 names: in the `Location` header as a URL, or in the `Endpoint` of the error as a host.
TEST(AWSHTTP, HostOfURL)
{
    EXPECT_EQ(AWS::getHostOfURL("bucket.s3.eu-west-1.amazonaws.com"), "bucket.s3.eu-west-1.amazonaws.com");
    EXPECT_EQ(AWS::getHostOfURL("https://bucket.s3.eu-west-1.amazonaws.com/key?versionId=1"), "bucket.s3.eu-west-1.amazonaws.com");
    EXPECT_EQ(AWS::getHostOfURL("https://s3.eu-west-1.amazonaws.com"), "s3.eu-west-1.amazonaws.com");
    EXPECT_EQ(AWS::getHostOfURL("http://host?list-type=2"), "host");

    /// The port is not a part of the host.
    EXPECT_EQ(AWS::getHostOfURL("http://127.0.0.1:9001/bucket/key"), "127.0.0.1");
    EXPECT_EQ(AWS::getHostOfURL("minio:9000"), "minio");

    /// An IPv6 address keeps its brackets: its colons do not begin a port.
    EXPECT_EQ(AWS::getHostOfURL("[::1]"), "[::1]");
    EXPECT_EQ(AWS::getHostOfURL("[::1]:9001"), "[::1]");
    EXPECT_EQ(AWS::getHostOfURL("http://[2001:db8::1]:9001/bucket/key"), "[2001:db8::1]");
    EXPECT_EQ(AWS::getHostOfURL("https://[2001:db8::1]/bucket/key"), "[2001:db8::1]");

    /// What is not a host is not made into one: the caller checks the result.
    EXPECT_EQ(AWS::getHostOfURL(""), "");
    EXPECT_EQ(AWS::getHostOfURL("http://"), "");
    EXPECT_EQ(AWS::getHostOfURL("http://[::1/key"), "[::1");
}

TEST(AWSHTTP, DNSLabel)
{
    EXPECT_TRUE(AWS::isValidDNSLabel("us-east-1"));
    EXPECT_TRUE(AWS::isValidDNSLabel("a"));
    EXPECT_TRUE(AWS::isValidDNSLabel(String(63, 'a')));

    EXPECT_FALSE(AWS::isValidDNSLabel(""));
    EXPECT_FALSE(AWS::isValidDNSLabel(String(64, 'a')));
    EXPECT_FALSE(AWS::isValidDNSLabel("-us-east-1"));
    EXPECT_FALSE(AWS::isValidDNSLabel("us-east-1-"));
    EXPECT_FALSE(AWS::isValidDNSLabel("us_east_1"));
    /// What would change the host of an endpoint that is made of it.
    EXPECT_FALSE(AWS::isValidDNSLabel("us-east-1.example.org"));
    EXPECT_FALSE(AWS::isValidDNSLabel("us-east-1@example.org"));
    EXPECT_FALSE(AWS::isValidDNSLabel("us-east-1/"));
    EXPECT_FALSE(AWS::isValidDNSLabel("us-east-1:80"));
    EXPECT_FALSE(AWS::isValidDNSLabel("us-east-1#"));
}

TEST(AWSHTTP, Host)
{
    EXPECT_TRUE(AWS::isValidHost("s3.us-east-1.amazonaws.com"));
    EXPECT_TRUE(AWS::isValidHost("localhost"));
    EXPECT_TRUE(AWS::isValidHost("127.0.0.1"));
    EXPECT_TRUE(AWS::isValidHost("[::1]"));
    /// The dot of the root at the end.
    EXPECT_TRUE(AWS::isValidHost("creds.internal."));

    EXPECT_FALSE(AWS::isValidHost(""));
    EXPECT_FALSE(AWS::isValidHost("."));
    EXPECT_FALSE(AWS::isValidHost("a..b"));
    EXPECT_FALSE(AWS::isValidHost("[]"));
    EXPECT_FALSE(AWS::isValidHost("[::1"));
    EXPECT_FALSE(AWS::isValidHost("eu-west-1@example.org"));
    EXPECT_FALSE(AWS::isValidHost("eu-west-1/"));
    EXPECT_FALSE(AWS::isValidHost("example.org:80"));
}

TEST(AWSHTTP, FIPSRegion)
{
    using Result = std::pair<std::string_view, bool>;

    EXPECT_EQ(AWS::splitFIPSRegion("us-gov-west-1"), Result("us-gov-west-1", false));
    EXPECT_EQ(AWS::splitFIPSRegion("fips-us-gov-west-1"), Result("us-gov-west-1", true));
    EXPECT_EQ(AWS::splitFIPSRegion("us-gov-west-1-fips"), Result("us-gov-west-1", true));
    EXPECT_EQ(AWS::splitFIPSRegion(""), Result("", false));
}

TEST(AWSHTTP, Headers)
{
    AWS::HTTPRequest request;
    request.setHeader("Content-Type", "application/xml");
    request.setHeader("X-Amz-Meta-Key", "value");

    /// The names are kept in lower case, as the signature needs them.
    EXPECT_EQ(request.headers.size(), 2u);
    EXPECT_TRUE(request.headers.contains("content-type"));
    EXPECT_TRUE(request.headers.contains("x-amz-meta-key"));

    EXPECT_TRUE(request.hasHeader("content-type"));
    EXPECT_TRUE(request.hasHeader("CONTENT-TYPE"));
    EXPECT_EQ(request.getHeader("Content-Type"), "application/xml");
    EXPECT_EQ(request.getHeader("no-such-header"), "");
    EXPECT_FALSE(request.hasHeader("no-such-header"));

    request.setHeader("CONTENT-TYPE", "text/plain");
    EXPECT_EQ(request.headers.size(), 2u);
    EXPECT_EQ(request.getHeader("content-type"), "text/plain");

    request.removeHeader("Content-Type");
    EXPECT_FALSE(request.hasHeader("content-type"));
    EXPECT_EQ(request.headers.size(), 1u);
}

TEST(AWSHTTP, BodyAndContentLength)
{
    AWS::HTTPRequest request;

    /// A request that has no body by its nature gets no `content-length`.
    request.method = AWS::HTTPMethod::Get;
    request.setHeader("content-length", "5");
    request.setContentLength();
    EXPECT_FALSE(request.hasHeader("content-length"));

    request.method = AWS::HTTPMethod::Head;
    request.setContentLength();
    EXPECT_FALSE(request.hasHeader("content-length"));

    request.method = AWS::HTTPMethod::Delete;
    request.setContentLength();
    EXPECT_FALSE(request.hasHeader("content-length"));

    /// A `PUT` or a `POST` without a body says so: servers reject them without the length.
    request.method = AWS::HTTPMethod::Put;
    request.setContentLength();
    EXPECT_EQ(request.getHeader("content-length"), "0");

    request.method = AWS::HTTPMethod::Post;
    request.removeHeader("content-length");
    request.setContentLength();
    EXPECT_EQ(request.getHeader("content-length"), "0");

    request.setBody("hello, world");
    EXPECT_EQ(request.body_size, 12u);
    request.setContentLength();
    EXPECT_EQ(request.getHeader("content-length"), "12");

    /// The body can be read from its beginning more than once: a request that is retried is sent again.
    for (size_t attempt = 0; attempt < 2; ++attempt)
    {
        request.body->seek(0, SEEK_SET);
        String data;
        readStringUntilEOF(data, *request.body);
        EXPECT_EQ(data, "hello, world");
    }

    request.setBody("");
    request.setContentLength();
    EXPECT_EQ(request.getHeader("content-length"), "0");
}

TEST(AWSHTTP, Response)
{
    AWS::HTTPResponse response;
    /// There was no response.
    EXPECT_FALSE(response.isSuccess());
    EXPECT_EQ(response.readBody(), "");

    for (int status : {200, 204, 206, 299})
    {
        response.status = status;
        EXPECT_TRUE(response.isSuccess()) << status;
    }
    for (int status : {100, 199, 300, 301, 307, 400, 404, 500, 503})
    {
        response.status = status;
        EXPECT_FALSE(response.isSuccess()) << status;
    }

    response.status = 200;
    response.client_error = AWS::Error(AWS::ErrorType::NETWORK_CONNECTION, "", "connection reset", true);
    EXPECT_FALSE(response.isSuccess());
    response.client_error.reset();

    response.headers["etag"] = "\"abc\"";
    EXPECT_TRUE(response.hasHeader("etag"));
    EXPECT_FALSE(response.hasHeader("ETag"));
    EXPECT_EQ(response.getHeader("etag"), "\"abc\"");
    EXPECT_EQ(response.getHeader("x-amz-request-id"), "");

    response.body = std::make_unique<ReadBufferFromOwnString>("the body");
    EXPECT_EQ(response.readBody(), "the body");
    /// The rest of the body is nothing.
    EXPECT_EQ(response.readBody(), "");
}

TEST(AWSHTTP, AttemptHeaders)
{
    AWS::HTTPRequest request;
    AWS::setAttemptHeader(request, 1, 11);
    EXPECT_EQ(request.getHeader("amz-sdk-request"), "attempt=1; max=11");
    AWS::setAttemptHeader(request, 3, 11);
    EXPECT_EQ(request.getHeader("amz-sdk-request"), "attempt=3; max=11");

    /// A UUID, new for every request.
    String first = AWS::generateInvocationId();
    String second = AWS::generateInvocationId();
    EXPECT_EQ(first.size(), 36u);
    EXPECT_EQ(std::count(first.begin(), first.end(), '-'), 4);
    EXPECT_NE(first, second);
}

#endif
