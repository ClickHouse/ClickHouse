#include <gtest/gtest.h>

#include "config.h"

#if USE_AWS_S3

#include <IO/HTTPHeaderEntries.h>
#include <IO/S3/Client.h>
#include <IO/S3/Credentials.h>
#include <IO/S3/PocoHTTPClient.h>
#include <IO/S3/Requests.h>
#include <IO/S3/tests/TestPocoHTTPServer.h>
#include <IO/S3Common.h>

#include <Common/ProxyConfiguration.h>
#include <Common/RemoteHostFilter.h>
#include <Common/Stopwatch.h>

#include <aws/core/utils/memory/stl/AWSStringStream.h>


#include <chrono>
#include <functional>
#include <mutex>
#include <stdexcept>
#include <thread>

namespace
{

std::string headerOrEmpty(const Aws::Http::HeaderValueCollection & headers, const std::string & name)
{
    auto it = headers.find(Aws::String(name));
    return it == headers.end() ? "" : std::string(it->second);
}

}

/// The names GCS spells differently are renamed, and the `x-amz-` spelling does not survive: GCS
/// rejects a request mixing the two prefixes.
TEST(GCSHeaderTranslation, RenamesTheTranslatedNames)
{
    Aws::Http::HeaderValueCollection headers{
        {"x-amz-copy-source", "bucket/key"},
        {"x-amz-metadata-directive", "REPLACE"},
        {"x-amz-storage-class", "COLDLINE"},
        {"x-amz-meta-owner", "analytics"},
    };

    const auto translated = DB::S3::translateHeadersToGCS(headers);

    EXPECT_EQ(headerOrEmpty(translated, "x-goog-copy-source"), "bucket/key");
    EXPECT_EQ(headerOrEmpty(translated, "x-goog-metadata-directive"), "REPLACE");
    EXPECT_EQ(headerOrEmpty(translated, "x-goog-storage-class"), "COLDLINE");
    EXPECT_EQ(headerOrEmpty(translated, "x-goog-meta-owner"), "analytics");

    EXPECT_EQ(translated.count("x-amz-copy-source"), 0u);
    EXPECT_EQ(translated.count("x-amz-metadata-directive"), 0u);
    EXPECT_EQ(translated.count("x-amz-storage-class"), 0u);
    EXPECT_EQ(translated.count("x-amz-meta-owner"), 0u);
}

/// Everything outside the list is left alone. Server-side encryption is the case that matters:
/// GCS spells CMEK as a single `x-goog-encryption-kms-key-name` with a different value, so renaming
/// the prefix would produce a header GCS ignores just as silently as the one it replaced.
TEST(GCSHeaderTranslation, LeavesEverythingElseAlone)
{
    Aws::Http::HeaderValueCollection headers{
        {"x-amz-server-side-encryption", "aws:kms"},
        {"x-amz-server-side-encryption-aws-kms-key-id", "some-key"},
        {"x-amz-request-payer", "requester"},
        {"content-type", "binary/octet-stream"},
    };

    const auto translated = DB::S3::translateHeadersToGCS(headers);

    EXPECT_EQ(headerOrEmpty(translated, "x-amz-server-side-encryption"), "aws:kms");
    EXPECT_EQ(headerOrEmpty(translated, "x-amz-server-side-encryption-aws-kms-key-id"), "some-key");
    EXPECT_EQ(headerOrEmpty(translated, "x-amz-request-payer"), "requester");
    EXPECT_EQ(headerOrEmpty(translated, "content-type"), "binary/octet-stream");
}

/// `x-amz-metadata-directive` begins with `x-amz-meta` but is not custom metadata. The prefix that
/// selects metadata carries a trailing hyphen, so it must not be swept up by the family rule.
TEST(GCSHeaderTranslation, MetadataDirectiveIsNotCustomMetadata)
{
    Aws::Http::HeaderValueCollection headers{{"x-amz-metadata-directive", "COPY"}};

    const auto translated = DB::S3::translateHeadersToGCS(headers);

    EXPECT_EQ(headerOrEmpty(translated, "x-goog-metadata-directive"), "COPY");
    EXPECT_EQ(translated.count("x-goog-meta-data-directive"), 0u);
}

/// `x-amz-api-version` has no GCS counterpart and some GCS requests reject it, so it is dropped
/// rather than renamed. The SDK's own `amz-sdk-*` headers carry no `x-amz-` prefix and stay.
TEST(GCSHeaderTranslation, DropsHeadersWithNoCounterpart)
{
    Aws::Http::HeaderValueCollection headers{
        {"x-amz-api-version", "2006-03-01"},
        {"amz-sdk-invocation-id", "some-id"},
        {"amz-sdk-request", "attempt=1; max=3"},
    };

    const auto translated = DB::S3::translateHeadersToGCS(headers);

    EXPECT_EQ(translated.count("x-amz-api-version"), 0u);
    EXPECT_EQ(translated.count("x-goog-api-version"), 0u);
    EXPECT_EQ(headerOrEmpty(translated, "amz-sdk-invocation-id"), "some-id");
    EXPECT_EQ(headerOrEmpty(translated, "amz-sdk-request"), "attempt=1; max=3");
}

/// The response side recognises exactly what the request side renames, so the two cannot drift.
TEST(GCSHeaderTranslation, RecognisesTheSameNamesComingBack)
{
    EXPECT_EQ(DB::S3::translateHeaderNameFromGCS("x-goog-meta-owner"), "x-amz-meta-owner");
    EXPECT_EQ(DB::S3::translateHeaderNameFromGCS("x-goog-storage-class"), "x-amz-storage-class");
    EXPECT_EQ(DB::S3::translateHeaderNameFromGCS("x-goog-copy-source"), "x-amz-copy-source");
    EXPECT_EQ(DB::S3::translateHeaderNameFromGCS("x-goog-metadata-directive"), "x-amz-metadata-directive");

    /// HTTP/1.1 preserves the case a server sent. The whole name comes back lower-cased, because the
    /// SDK makes the part after the prefix a key in a case-sensitive map.
    EXPECT_EQ(DB::S3::translateHeaderNameFromGCS("X-Goog-Meta-Owner"), "x-amz-meta-owner");
    EXPECT_EQ(DB::S3::translateHeaderNameFromGCS("X-GOOG-META-CLICKHOUSE-IDEMPOTENCY-ID"), "x-amz-meta-clickhouse-idempotency-id");

    EXPECT_FALSE(DB::S3::translateHeaderNameFromGCS("x-goog-generation").has_value());
    EXPECT_FALSE(DB::S3::translateHeaderNameFromGCS("x-goog-hash").has_value());
    EXPECT_FALSE(DB::S3::translateHeaderNameFromGCS("etag").has_value());
    EXPECT_FALSE(DB::S3::translateHeaderNameFromGCS("x-goog-meta-").has_value());
}

/// A mixed-case name would otherwise be classified as an ordinary header by both `x-amz-` checks,
/// attached to the request after signing, and never reach the rename.
TEST(GCSHeaderTranslation, CreateIfAbsentBecomesGenerationZero)
{
    const auto translated = DB::S3::translateHeadersToGCS({{"if-none-match", "*"}, {"x-amz-acl", "private"}});
    EXPECT_EQ(headerOrEmpty(translated, "x-goog-if-generation-match"), "0");
    EXPECT_EQ(headerOrEmpty(translated, "x-goog-acl"), "private");
    EXPECT_EQ(translated.count("x-amz-acl"), 0u);

    const auto not_a_create = DB::S3::translateHeadersToGCS({{"if-none-match", "\"etag\""}});
    EXPECT_EQ(not_a_create.count("x-goog-if-generation-match"), 0u);
}

TEST(GCSHeaderTranslation, NormalizesHeaderNames)
{
    const DB::NormalizedHTTPHeaderEntries headers(DB::HTTPHeaderEntries{
        {"X-Amz-Meta-Owner", "analytics"},
        {"X-AMZ-STORAGE-CLASS", "GLACIER"},
        {"Custom-Auth-Token", "KeepTheValue"},
    });

    std::vector<std::string> names;
    std::vector<std::string> values;
    for (const auto & header : headers)
    {
        names.push_back(header.name);
        values.emplace_back(header.value);
    }

    EXPECT_EQ(names, (std::vector<std::string>{"x-amz-meta-owner", "x-amz-storage-class", "custom-auth-token"}));
    /// Values are untouched.
    EXPECT_EQ(values, (std::vector<std::string>{"analytics", "GLACIER", "KeepTheValue"}));
}

/// The headers ClickHouse adds itself go through the same door, so the invariant does not depend on
/// where an entry came from.
TEST(GCSHeaderTranslation, NormalizesHeaderNamesOnPushBack)
{
    DB::NormalizedHTTPHeaderEntries headers;
    headers.push_back({"X-Amz-Server-Side-Encryption-Customer-Key", "KeepTheValue"});

    ASSERT_EQ(headers.size(), 1u);
    EXPECT_EQ(headers.begin()->name, "x-amz-server-side-encryption-customer-key");
    EXPECT_EQ(headers.begin()->value, "KeepTheValue");
}


namespace
{

/// A stand-in for GCS on localhost: it records the headers of the last request and answers in the
/// `x-goog-` spelling, the way GCS does. Metadata is echoed back as `x-goog-meta-*`; `x-goog-hash`
/// and `x-goog-generation` are GCS-only names we do not translate, so they must not confuse the SDK.
class MockGCSHandler : public DB::HTTPRequestHandler
{
public:
    MockGCSHandler(std::mutex & mutex_, Poco::Net::MessageHeader & last_request_header_)
        : mutex(mutex_), last_request_header(last_request_header_)
    {
    }

    void handleRequest(DB::HTTPServerRequest & request, DB::HTTPServerResponse & response, const ProfileEvents::Event &) override
    {
        {
            std::lock_guard lock(mutex);
            last_request_header = request;
        }

        response.set("ETag", "\"d41d8cd98f00b204e9800998ecf8427e\"");
        response.set("x-goog-meta-owner", "analytics");
        response.set("x-goog-generation", "1700000000000000");
        response.set("x-goog-hash", "crc32c=AAAAAA==");
        response.setContentType("binary/octet-stream");
        response.setContentLength(0);
        response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
        DB::sendResponse(response);
    }

private:
    std::mutex & mutex;
    Poco::Net::MessageHeader & last_request_header;
};

class MockGCSHandlerFactory : public DB::HTTPRequestHandlerFactory
{
public:
    MockGCSHandlerFactory(std::mutex & mutex_, Poco::Net::MessageHeader & last_request_header_)
        : mutex(mutex_), last_request_header(last_request_header_)
    {
    }

    std::unique_ptr<DB::HTTPRequestHandler> createRequestHandler(const DB::HTTPServerRequest &) override
    {
        return std::make_unique<MockGCSHandler>(mutex, last_request_header);
    }

private:
    std::mutex & mutex;
    Poco::Net::MessageHeader & last_request_header;
};

class MockGCSServer
{
public:
    MockGCSServer()
        : server_socket(std::make_unique<Poco::Net::ServerSocket>(0))
        , server(std::make_unique<DB::TestHTTPServer>(
              std::make_shared<MockGCSHandlerFactory>(mutex, last_request_header), *server_socket, makeMockServerParams()))
    {
        server->start();
    }

    ~MockGCSServer() { server->stop(); }

    [[nodiscard]] UInt16 getPort() const { return server_socket->address().port(); }

    Poco::Net::MessageHeader getLastRequestHeader()
    {
        std::lock_guard lock(mutex);
        return last_request_header;
    }

private:
    std::mutex mutex;
    Poco::Net::MessageHeader last_request_header;
    std::unique_ptr<Poco::Net::ServerSocket> server_socket;
    std::unique_ptr<DB::TestHTTPServer> server;
};

struct ScriptedGCSRequest
{
    std::string method;
    Poco::Net::MessageHeader headers;
};

/// Answers each request with `script`, which gets the request number, method and headers.
class ScriptedGCSServer
{
public:
    using Script = std::function<void(size_t, const DB::HTTPServerRequest &, DB::HTTPServerResponse &)>;

    explicit ScriptedGCSServer(Script script_)
        : script(std::move(script_))
        , server_socket(std::make_unique<Poco::Net::ServerSocket>(0))
        , server(std::make_unique<DB::TestHTTPServer>(std::make_shared<Factory>(*this), *server_socket, makeMockServerParams()))
    {
        server->start();
    }

    ~ScriptedGCSServer() { server->stop(); }

    UInt16 getPort() const { return server_socket->address().port(); }

    std::vector<ScriptedGCSRequest> getRequests()
    {
        std::lock_guard lock(mutex);
        return requests;
    }

private:
    class Handler : public DB::HTTPRequestHandler
    {
    public:
        explicit Handler(ScriptedGCSServer & server_) : server(server_) {}

        void handleRequest(DB::HTTPServerRequest & request, DB::HTTPServerResponse & response, const ProfileEvents::Event &) override
        {
            request.getStream()->ignoreAll();

            size_t number = 0;
            {
                std::lock_guard lock(server.mutex);
                number = server.requests.size();
                server.requests.push_back({request.getMethod(), request});
            }
            server.script(number, request, response);
        }

    private:
        ScriptedGCSServer & server;
    };

    class Factory : public DB::HTTPRequestHandlerFactory
    {
    public:
        explicit Factory(ScriptedGCSServer & server_) : server(server_) {}
        std::unique_ptr<DB::HTTPRequestHandler> createRequestHandler(const DB::HTTPServerRequest &) override { return std::make_unique<Handler>(server); }

    private:
        ScriptedGCSServer & server;
    };

    Script script;
    std::mutex mutex;
    std::vector<ScriptedGCSRequest> requests;
    std::unique_ptr<Poco::Net::ServerSocket> server_socket;
    std::unique_ptr<DB::TestHTTPServer> server;
};

void respond(DB::HTTPServerResponse & response, Poco::Net::HTTPResponse::HTTPStatus status, const std::string & body = "")
{
    response.setStatus(status);
    response.setContentLength(body.size());
    if (!body.empty())
        response.setContentType("application/xml");
    DB::sendResponse(response, body);
}

const std::string PRECONDITION_FAILED_BODY
    = "<?xml version='1.0' encoding='UTF-8'?><Error><Code>PreconditionFailed</Code><Message>At least one of the pre-conditions you specified did not hold.</Message></Error>";

DB::S3::PutObjectRequest makeCreateIfAbsentRequest(const std::string & idempotency_id)
{
    DB::S3::PutObjectRequest request;
    request.SetBucket("test-bucket");
    request.SetKey("table(1)/metadata/v2.metadata.json");
    request.SetMetadata({{"owner", "analytics"}, {DB::S3::IDEMPOTENCY_ID_METADATA_KEY, Aws::String(idempotency_id)}});
    request.setIdempotencyId(idempotency_id);
    request.SetIfNoneMatch("*");
    request.SetContentType("binary/octet-stream");
    request.SetBody(std::make_shared<Aws::StringStream>("content"));
    return request;
}

/// The API mode is GCS only when the endpoint is Google's and the credentials are empty, so the
/// endpoint has to carry the real name. It is never resolved: the request is routed to the mock
/// through a proxy, and `HTTPConnectionPool` connects to the proxy without consulting the resolver.
std::unique_ptr<DB::S3::Client> makeClientTalkingToMockGCS(
    UInt16 mock_port,
    const DB::RemoteHostFilter & remote_host_filter,
    DB::NormalizedHTTPHeaderEntries headers = {},
    const std::string & access_key_id = "",
    const std::string & secret_access_key = "",
    unsigned int max_retries = 0,
    const std::function<void(DB::S3::PocoHTTPClientConfiguration &)> & configure = {},
    DB::S3::ClientSettings client_settings = {})
{
    auto client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
        "us-east-1",
        remote_host_filter,
        /* s3_max_redirects = */ 10,
        DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = max_retries, .initial_delay_ms = 1, .max_delay_ms = 1},
        /* s3_slow_all_threads_after_network_error = */ false,
        /* s3_slow_all_threads_after_retryable_error = */ false,
        /* enable_s3_requests_logging = */ false,
        /* group = */ DB::HTTPConnectionGroupType::STORAGE,
        /* opt_disk_name = */ {},
        /* request_throttler = */ {},
        "http");

    client_configuration.endpointOverride = "http://storage.googleapis.com";
    client_configuration.per_request_configuration = [mock_port]
    {
        return DB::ProxyConfiguration{
            .host = "127.0.0.1",
            .protocol = DB::ProxyConfiguration::Protocol::HTTP,
            .port = mock_port,
        };
    };
    if (configure)
        configure(client_configuration);

    return DB::S3::ClientFactory::instance().create(
        client_configuration,
        client_settings,
        access_key_id,
        secret_access_key,
        /* server_side_encryption_customer_key_base64 = */ "",
        /* sse_kms_config = */ {},
        std::move(headers),
        DB::S3::CredentialsConfiguration{
            .no_sign_request = access_key_id.empty(),
            .forbid_implicit_credentials = true,
        });
}

}

/// The boundary the helpers exist for: a request built by the real client and sent over the real
/// HTTP path has to leave in the `x-goog-` spelling. Dropping the `translateHeadersToGCS` call in
/// `Client::BuildHttpRequest` fails here while every helper test above still passes.
TEST(GCSHeaderTranslation, RequestLeavesInTheGoogleSpelling)
{
    MockGCSServer mock_gcs;
    DB::RemoteHostFilter remote_host_filter;
    auto client = makeClientTalkingToMockGCS(mock_gcs.getPort(), remote_host_filter);
    ASSERT_TRUE(client);

    DB::S3::PutObjectRequest request;
    request.SetBucket("test-bucket");
    request.SetKey("test.txt");
    request.SetMetadata({{"owner", "analytics"}});
    request.SetBody(std::make_shared<Aws::StringStream>("content"));

    const auto outcome = client->PutObject(request);
    ASSERT_TRUE(outcome.IsSuccess()) << outcome.GetError().GetMessage();

    const auto headers = mock_gcs.getLastRequestHeader();
    EXPECT_EQ(headers.get("x-goog-meta-owner", ""), "analytics");
    EXPECT_FALSE(headers.has("x-amz-meta-owner"));
    EXPECT_FALSE(headers.has("x-amz-api-version"));
}

/// The same boundary for a header an operator configured. Dropping the lower-casing from
/// `NormalizedHTTPHeaderEntries` fails here -- the mock sees the `x-amz-` spelling and no `x-goog-`
/// one -- while every helper test above still passes.
TEST(GCSHeaderTranslation, ConfiguredHeaderLeavesInTheGoogleSpellingInAnyCase)
{
    MockGCSServer mock_gcs;
    DB::RemoteHostFilter remote_host_filter;
    auto client = makeClientTalkingToMockGCS(
        mock_gcs.getPort(),
        remote_host_filter,
        DB::NormalizedHTTPHeaderEntries(DB::HTTPHeaderEntries{
            {"X-Amz-Meta-Owner", "analytics"},
            {"X-AMZ-STORAGE-CLASS", "COLDLINE"},
        }));
    ASSERT_TRUE(client);

    DB::S3::PutObjectRequest request;
    request.SetBucket("test-bucket");
    request.SetKey("test.txt");
    request.SetBody(std::make_shared<Aws::StringStream>("content"));

    const auto outcome = client->PutObject(request);
    ASSERT_TRUE(outcome.IsSuccess()) << outcome.GetError().GetMessage();

    /// `MessageHeader` compares a name case-insensitively, so this also rules out the original
    /// spelling reaching the wire.
    const auto headers = mock_gcs.getLastRequestHeader();
    EXPECT_EQ(headers.get("x-goog-meta-owner", ""), "analytics");
    EXPECT_EQ(headers.get("x-goog-storage-class", ""), "COLDLINE");
    EXPECT_FALSE(headers.has("x-amz-meta-owner"));
    EXPECT_FALSE(headers.has("x-amz-storage-class"));
}

/// The other half of the boundary: GCS answers in its own spelling, and the SDK parses only the
/// `x-amz-` one. Dropping the response shim in `PocoHTTPClient` loses the metadata here.
TEST(GCSHeaderTranslation, ResponseMetadataReachesTheSDK)
{
    MockGCSServer mock_gcs;
    DB::RemoteHostFilter remote_host_filter;
    auto client = makeClientTalkingToMockGCS(mock_gcs.getPort(), remote_host_filter);
    ASSERT_TRUE(client);

    DB::S3::HeadObjectRequest request;
    request.SetBucket("test-bucket");
    request.SetKey("test.txt");

    const auto outcome = client->HeadObject(request);
    ASSERT_TRUE(outcome.IsSuccess()) << outcome.GetError().GetMessage();

    const auto & metadata = outcome.GetResult().GetMetadata();
    const auto it = metadata.find("owner");
    ASSERT_NE(it, metadata.end());
    EXPECT_EQ(it->second, "analytics");
}

/// With OAuth the request is not signed by the SDK, so the GCS spelling of the condition can be added to it.
TEST(GCSHeaderTranslation, CreateIfAbsentWithoutHMACCarriesGenerationZero)
{
    MockGCSServer mock_gcs;
    DB::RemoteHostFilter remote_host_filter;
    auto client = makeClientTalkingToMockGCS(mock_gcs.getPort(), remote_host_filter);
    ASSERT_TRUE(client);

    auto request = makeCreateIfAbsentRequest("id");
    const auto outcome = client->PutObject(request);
    ASSERT_TRUE(outcome.IsSuccess()) << outcome.GetError().GetMessage();

    EXPECT_EQ(mock_gcs.getLastRequestHeader().get("x-goog-if-generation-match", ""), "0");
}

/// With HMAC the create is signed with GOOG4 and carries the condition, the metadata and the configured ACL, all signed.
TEST(GCSHeaderTranslation, CreateIfAbsentWithHMACIsSignedWithGOOG4)
{
    ScriptedGCSServer server([](size_t, const DB::HTTPServerRequest &, DB::HTTPServerResponse & response)
        { respond(response, Poco::Net::HTTPResponse::HTTP_OK); });
    DB::RemoteHostFilter remote_host_filter;
    auto client = makeClientTalkingToMockGCS(
        server.getPort(), remote_host_filter, DB::NormalizedHTTPHeaderEntries(DB::HTTPHeaderEntries{{"x-amz-acl", "private"}}),
        "GOOG1EXAMPLE", "secret");
    ASSERT_TRUE(client);

    auto request = makeCreateIfAbsentRequest("id");
    const auto outcome = client->PutObject(request);
    ASSERT_TRUE(outcome.IsSuccess()) << outcome.GetError().GetMessage();

    const auto requests = server.getRequests();
    ASSERT_EQ(requests.size(), 1u);
    const auto & headers = requests[0].headers;
    EXPECT_EQ(requests[0].method, "PUT");
    EXPECT_EQ(headers.get("x-goog-if-generation-match", ""), "0");
    EXPECT_EQ(headers.get("x-goog-acl", ""), "private");
    EXPECT_EQ(headers.get("x-goog-meta-owner", ""), "analytics");
    EXPECT_EQ(headers.get("x-goog-meta-clickhouse-idempotency-id", ""), "id");

    const auto authorization = headers.get("authorization", "");
    EXPECT_TRUE(authorization.starts_with("GOOG4-HMAC-SHA256 Credential=GOOG1EXAMPLE/")) << authorization;
    for (const auto * name : {"x-goog-acl", "x-goog-if-generation-match", "x-goog-meta-clickhouse-idempotency-id", "x-goog-meta-owner"})
        EXPECT_TRUE(authorization.contains(name)) << name << " is not signed: " << authorization;

    for (const auto & [name, _] : headers)
        EXPECT_FALSE(name.starts_with("x-amz-")) << name;
}

/// The first attempt lands but its response is lost; the retry fails the condition, and the
/// idempotency id proves the object is this write's.
TEST(GCSHeaderTranslation, CreateIfAbsentWithHMACRetriesAndProvesAReplay)
{
    std::mutex mutex;
    std::string stored_id;
    ScriptedGCSServer server([&](size_t number, const DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        if (number == 0)
        {
            std::lock_guard lock(mutex);
            stored_id = request.get("x-goog-meta-clickhouse-idempotency-id", "");
            respond(response, Poco::Net::HTTPResponse::HTTP_SERVICE_UNAVAILABLE);
        }
        else if (request.getMethod() == "PUT")
            respond(response, Poco::Net::HTTPResponse::HTTP_PRECONDITION_FAILED, PRECONDITION_FAILED_BODY);
        else
        {
            std::lock_guard lock(mutex);
            response.set("x-goog-meta-clickhouse-idempotency-id", stored_id);
            respond(response, Poco::Net::HTTPResponse::HTTP_OK);
        }
    });
    DB::RemoteHostFilter remote_host_filter;
    auto client = makeClientTalkingToMockGCS(server.getPort(), remote_host_filter, {}, "GOOG1EXAMPLE", "secret", /* max_retries = */ 2);
    ASSERT_TRUE(client);

    auto request = makeCreateIfAbsentRequest("this-write");
    const auto outcome = client->PutObject(request);
    ASSERT_TRUE(outcome.IsSuccess()) << outcome.GetError().GetMessage();

    const auto requests = server.getRequests();
    ASSERT_EQ(requests.size(), 3u);
    EXPECT_EQ(requests[0].method, "PUT");
    EXPECT_EQ(requests[1].method, "PUT");
    EXPECT_EQ(requests[2].method, "HEAD");
}

/// Another writer's object fails the condition and is not mistaken for this write.
TEST(GCSHeaderTranslation, CreateIfAbsentWithHMACReportsALostRace)
{
    ScriptedGCSServer server([](size_t, const DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        if (request.getMethod() == "PUT")
            respond(response, Poco::Net::HTTPResponse::HTTP_PRECONDITION_FAILED, PRECONDITION_FAILED_BODY);
        else
        {
            response.set("x-goog-meta-clickhouse-idempotency-id", "other-write");
            respond(response, Poco::Net::HTTPResponse::HTTP_OK);
        }
    });
    DB::RemoteHostFilter remote_host_filter;
    auto client = makeClientTalkingToMockGCS(server.getPort(), remote_host_filter, {}, "GOOG1EXAMPLE", "secret", /* max_retries = */ 2);
    ASSERT_TRUE(client);

    auto request = makeCreateIfAbsentRequest("this-write");
    const auto outcome = client->PutObject(request);
    ASSERT_FALSE(outcome.IsSuccess());
    EXPECT_EQ(outcome.GetError().GetExceptionName(), "PreconditionFailed");
    EXPECT_EQ(server.getRequests().size(), 2u);
}

TEST(VendedBearerToken, RefreshFailureIsSharedOnlyByRequestsUsingTheRejectedVersion)
{
    size_t refreshes = 0;
    DB::S3::VendedBearerToken provider(DB::SecretString("Bearer initial"), [&refreshes]
    {
        if (++refreshes == 1)
            throw std::runtime_error("Catalog refresh failed");
        return DB::SecretString("Bearer renewed");
    });

    const auto rejected = provider.get();
    EXPECT_THROW(provider.refreshIfCurrent(rejected), DB::S3::CredentialRefreshException);
    EXPECT_THROW(provider.refreshIfCurrent(rejected), DB::S3::CredentialRefreshException);
    EXPECT_EQ(refreshes, 1u);

    const auto renewed = provider.refreshIfCurrent(provider.get());
    ASSERT_TRUE(renewed);
    EXPECT_TRUE(renewed->authorization == std::string_view("Bearer renewed"));

    /// A delayed response still belongs to the first failed refresh.
    EXPECT_THROW(provider.refreshIfCurrent(rejected), DB::S3::CredentialRefreshException);
    EXPECT_EQ(provider.get(), renewed);
    EXPECT_EQ(refreshes, 2u);
}

TEST(VendedBearerToken, NoReplacementIsSharedOnlyByRequestsUsingTheRejectedVersion)
{
    size_t refreshes = 0;
    DB::S3::VendedBearerToken provider(DB::SecretString("Bearer initial"), [&refreshes]
    {
        if (++refreshes == 1)
            return DB::SecretString{};
        return DB::SecretString("Bearer renewed");
    });

    const auto rejected = provider.get();
    EXPECT_FALSE(provider.refreshIfCurrent(rejected));
    EXPECT_FALSE(provider.refreshIfCurrent(rejected));
    EXPECT_EQ(refreshes, 1u);

    const auto renewed = provider.refreshIfCurrent(provider.get());
    ASSERT_TRUE(renewed);
    EXPECT_TRUE(renewed->authorization == std::string_view("Bearer renewed"));
    EXPECT_FALSE(provider.refreshIfCurrent(rejected));
    EXPECT_EQ(refreshes, 2u);
}

TEST(GCSHeaderTranslation, ComposeRefreshFailurePreservesCompletedUpload)
{
    ScriptedGCSServer server([](size_t number, const Poco::Net::HTTPServerRequest & request, Poco::Net::HTTPServerResponse & response)
    {
        if (number == 0)
        {
            EXPECT_EQ(request.getMethod(), "POST");
            respond(response, Poco::Net::HTTPResponse::HTTP_OK,
                R"(<CompleteMultipartUploadResult><ETag>final-etag</ETag></CompleteMultipartUploadResult>)");
            return;
        }

        EXPECT_EQ(request.getMethod(), "PUT");
        EXPECT_NE(request.getURI().find("?compose"), std::string::npos);
        response.set("WWW-Authenticate", "bEaReR error=invalid_token");
        respond(response, Poco::Net::HTTPResponse::HTTP_UNAUTHORIZED);
    });

    size_t refreshes = 0;
    DB::S3::ClientSettings settings;
    settings.gcs_issue_compose_request = true;
    settings.vended_bearer_token = std::make_shared<DB::S3::VendedBearerToken>(
        DB::SecretString("Bearer initial"), [&refreshes]() -> DB::SecretString
        {
            ++refreshes;
            throw std::runtime_error("Catalog refresh failed");
        });
    DB::RemoteHostFilter remote_host_filter;
    auto client = makeClientTalkingToMockGCS(server.getPort(), remote_host_filter, {}, "", "", 0, {}, settings);
    ASSERT_TRUE(client);

    DB::S3::CompleteMultipartUploadRequest request;
    request.SetBucket("test-bucket");
    request.SetKey("data.csv");
    request.SetUploadId("upload-id");
    const auto outcome = client->CompleteMultipartUpload(request);
    ASSERT_TRUE(outcome.IsSuccess()) << outcome.GetError().GetMessage();
    EXPECT_EQ(outcome.GetResult().GetETag(), "final-etag");
    EXPECT_EQ(refreshes, 1u);
    EXPECT_EQ(server.getRequests().size(), 2u);
}

TEST(GCSHeaderTranslation, AuthenticationRequiredPreservesOriginalError)
{
    ScriptedGCSServer server([](size_t, const Poco::Net::HTTPServerRequest &, Poco::Net::HTTPServerResponse & response)
    {
        response.set("WWW-Authenticate", R"(Bearer realm="https://accounts.google.com/", error="invalid_token")");
        response.setReason("Unauthorized");
        respond(response, Poco::Net::HTTPResponse::HTTP_UNAUTHORIZED,
            "<Error><Code>AuthenticationRequired</Code><Message>Authentication required.</Message></Error>");
    });
    DB::RemoteHostFilter remote_host_filter;
    auto client = makeClientTalkingToMockGCS(server.getPort(), remote_host_filter);
    ASSERT_TRUE(client);

    DB::S3::PutObjectRequest request;
    request.SetBucket("test-bucket");
    request.SetKey("data.csv");
    request.SetBody(std::make_shared<Aws::StringStream>("1\n"));
    request.SetContentLength(2);

    const auto outcome = client->PutObject(request);
    ASSERT_FALSE(outcome.IsSuccess());
    EXPECT_EQ(outcome.GetError().GetResponseCode(), Aws::Http::HttpResponseCode::UNAUTHORIZED);
    EXPECT_EQ(outcome.GetError().GetExceptionName(), "AuthenticationRequired");
    EXPECT_EQ(outcome.GetError().GetMessage(), "Authentication required.");
}

/// GCS gets a server-side copy as `x-goog-copy-source` and answers it only after copying the data.
TEST(GCSHeaderTranslation, CopyObjectIsNotRetriedAfterTheAdaptiveTimeout)
{
    ScriptedGCSServer server([](size_t, const DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        if (request.has("x-goog-copy-source"))
            std::this_thread::sleep_for(std::chrono::milliseconds(3500));
        respond(
            response,
            Poco::Net::HTTPResponse::HTTP_OK,
            R"(<?xml version="1.0" encoding="UTF-8"?><CopyObjectResult>)"
            R"(<LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>"copy-etag"</ETag></CopyObjectResult>)");
    });
    DB::RemoteHostFilter remote_host_filter;
    auto client = makeClientTalkingToMockGCS(
        server.getPort(), remote_host_filter, {}, "", "", /* max_retries = */ 1,
        [](DB::S3::PocoHTTPClientConfiguration & configuration)
        {
            configuration.s3_use_adaptive_timeouts = true;
            configuration.requestTimeoutMs = 30 * 1000;
        });
    ASSERT_TRUE(client);

    DB::S3::CopyObjectRequest request;
    request.SetBucket("test-bucket");
    request.SetKey("dst");
    request.SetCopySource("test-bucket/src");

    Stopwatch watch;
    const auto outcome = client->CopyObject(request);
    ASSERT_TRUE(outcome.IsSuccess()) << outcome.GetError().GetMessage();

    const auto requests = server.getRequests();
    ASSERT_EQ(requests.size(), 1u);
    EXPECT_TRUE(requests[0].headers.has("x-goog-copy-source"));
    EXPECT_FALSE(requests[0].headers.has("x-amz-copy-source"));
    EXPECT_GE(watch.elapsedMilliseconds(), 3500u);
}

#endif
