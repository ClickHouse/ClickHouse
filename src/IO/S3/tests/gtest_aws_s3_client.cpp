#include <gtest/gtest.h>

#include <IO/S3/Credentials.h>
#include "config.h"


#if USE_AWS_S3

#include <algorithm>
#include <array>
#include <atomic>
#include <chrono>
#include <cstdlib>
#include <filesystem>
#include <fstream>
#include <functional>
#include <memory>
#include <mutex>
#include <set>
#include <string>
#include <thread>
#include <vector>

#include <sys/stat.h>
#include <unistd.h>

#include <Common/Silk/FiberScheduler.h>
#include <Common/Silk/tests/gtest_silk_scheduler.h>
#include <Common/tests/gtest_unset_environment_variable.h>

#if USE_SILK
#include <silk/fibers/future.h>
#endif

#include <base/clickhouseGetEnv.h>
#include <base/errnoToString.h>
#include <base/scope_guard.h>

#include <boost/algorithm/string/split.hpp>

#include <Poco/Event.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/URI.h>

#include <IO/AWS/Credentials.h>
#include <IO/AWS/ProfileConfig.h>

#include <Common/Crypto/OpenSSLInitializer.h>
#include <Common/ProfileEvents.h>
#include <Common/ProxyConfiguration.h>
#include <Common/RemoteHostFilter.h>
#include <Common/Stopwatch.h>
#include <IO/ReadBufferFromS3.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadSettings.h>
#include <IO/WriteBufferFromS3.h>
#include <IO/S3Common.h>
#include <IO/S3NoSlowDownRetryScope.h>
#include <IO/S3/Client.h>
#include <IO/S3/Requests.h>
#include <IO/S3/S3Capabilities.h>
#include <IO/S3/copyS3File.h>
#include <IO/S3/deleteFileFromS3.h>
#include <Common/Exception.h>
#include <IO/S3/PocoHTTPClient.h>
#include <IO/S3/getObjectInfo.h>
#include <IO/HTTPHeaderEntries.h>
#include <IO/S3Settings.h>
#include <IO/S3RequestSettings.h>
#include <Poco/AutoPtr.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/Util/ServerApplication.h>
#include <Poco/Util/XMLConfiguration.h>

#include <IO/S3/tests/TestPocoHTTPServer.h>

namespace ProfileEvents
{
    extern const Event ReadBufferFromS3RequestsErrors;
    extern const Event ReadBufferFromS3RequestsFailed;
}

namespace DB::S3RequestSetting
{
    extern const S3RequestSettingsUInt64 max_single_read_retries;
    extern const S3RequestSettingsUInt64 max_unexpected_write_error_retries;
    extern const S3RequestSettingsString delete_checksum_algorithm;
    extern const S3RequestSettingsUInt64 max_single_operation_copy_size;
}

/*
 * When all tests are executed together, `Context::getGlobalContextInstance()` is not null. Global context is used by
 * ProxyResolvers to get proxy configuration (used by S3 clients). If global context does not have a valid ConfigRef, it relies on
 * Poco::Util::Application::instance() to grab the config. However, at this point, the application is not yet initialized and
 * `Poco::Util::Application::instance()` returns nullptr. This causes the test to fail. To fix this, we create a dummy application that takes
 * care of initialization.
 * */
[[maybe_unused]] static Poco::Util::ServerApplication app;

/// Sets an environment variable for the lifetime of the object and restores the previous state afterwards.
class ScopedEnvVarForAwsS3ClientTests
{
    const char * name;
    bool had_value;
    std::string saved_value;

public:
    ScopedEnvVarForAwsS3ClientTests(const char * name_, const std::string & value)
        : name(name_)
    {
        const char * prev = clickhouseGetEnv(name);
        had_value = prev != nullptr;
        if (had_value)
            saved_value = prev;
        (void)::setenv(name, value.c_str(), 1); // NOLINT(concurrency-mt-unsafe)
    }

    ~ScopedEnvVarForAwsS3ClientTests()
    {
        if (had_value)
            (void)::setenv(name, saved_value.c_str(), 1); // NOLINT(concurrency-mt-unsafe)
        else
            unsetEnvironmentVariable(name);
    }
};

static String getSSEAndSignedHeaders(const Poco::Net::MessageHeader & message_header)
{
    String content;
    for (const auto & [header_name, header_value] : message_header)
    {
        if (header_name.starts_with("x-amz-server-side-encryption"))
        {
            content += header_name + ": " + header_value + "\n";
        }
        else if (header_name == "authorization")
        {
            std::vector<String> parts;
            boost::split(parts, header_value, [](char c){ return c == ' '; });
            for (const auto & part : parts)
            {
                if (part.starts_with("SignedHeaders="))
                    content += header_name + ": ... " + part + " ...\n";
            }
        }
    }
    return content;
}

static void doReadRequest(std::shared_ptr<const DB::S3::Client> client, const DB::S3::URI & uri)
{
    String version_id;
    UInt64 max_single_read_retries = 1;

    DB::ReadSettings read_settings;
    DB::S3::S3RequestSettings request_settings;
    request_settings[DB::S3RequestSetting::max_single_read_retries] = max_single_read_retries;
    DB::ReadBufferFromS3 read_buffer(
        client,
        uri.bucket,
        uri.key,
        version_id,
        request_settings,
        read_settings
    );

    String content;
    DB::readStringUntilEOF(content, read_buffer);
}

static void doWriteRequest(std::shared_ptr<const DB::S3::Client> client, const DB::S3::URI & uri)
{
    UInt64 max_unexpected_write_error_retries = 1;

    DB::S3::S3RequestSettings request_settings;
    request_settings[DB::S3RequestSetting::max_unexpected_write_error_retries] = max_unexpected_write_error_retries;
    DB::WriteBufferFromS3 write_buffer(
        client,
        uri.bucket,
        uri.key,
        DB::DBMS_DEFAULT_BUFFER_SIZE,
        request_settings,
        {}
    );

    write_buffer.write('\0'); // doesn't matter what we write here, just needs to be something
    write_buffer.finalize();
}

using RequestFn = std::function<void(std::shared_ptr<const DB::S3::Client>, const DB::S3::URI &)>;

/// Sends a `DeleteObjects` request the way `deleteFilesFromS3` does. The test server answers with an empty `200`,
/// which `deleteFilesFromS3` would reject, so the request is built and sent directly.
static RequestFn makeDeleteObjectsRequest(const String & delete_checksum_algorithm)
{
    return [delete_checksum_algorithm](std::shared_ptr<const DB::S3::Client> client, const DB::S3::URI & uri)
    {
        DB::S3::S3RequestSettings request_settings;
        if (!delete_checksum_algorithm.empty())
            request_settings[DB::S3RequestSetting::delete_checksum_algorithm] = delete_checksum_algorithm;

        DB::S3::DeleteObjectsRequest request;
        request.bucket = uri.bucket;
        request.objects.push_back({.key = uri.key, .version_id = {}});
        request.setUploadChecksumAlgorithm(DB::S3::RequestChecksum::getDeleteChecksumAlgorithm(request_settings, client->isS3ExpressBucket(), /*md5_rejected_by_server=*/false));

        /// Only the request that is sent matters: the test looks at what the server has received.
        [[maybe_unused]] auto outcome = client->deleteObjects(request);
    };
}

static std::shared_ptr<DB::S3::Client> makeTestClient(
    const DB::S3::URI & uri,
    const String & server_side_encryption_customer_key_base64,
    const DB::S3::ServerSideEncryptionKMSConfig & sse_kms_config,
    bool is_s3express_bucket,
    const std::function<void(DB::S3::PocoHTTPClientConfiguration &)> & configure = {})
{
    /// The client keeps a reference to the filter, so it must outlive the returned client.
    /// `const` makes sure no test reconfigures the shared instance.
    static const DB::RemoteHostFilter remote_host_filter{};
    unsigned int s3_max_redirects = 100;
    unsigned int s3_retry_attempts = 0;
    bool s3_slow_all_threads_after_network_error = true;
    bool s3_slow_all_threads_after_retryable_error = true;
    String access_key_id = "ACCESS_KEY_ID";
    String secret_access_key = "SECRET_ACCESS_KEY";
    String region = "us-east-1";
    bool enable_s3_requests_logging = false;

    DB::S3::PocoHTTPClientConfiguration client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
        region,
        remote_host_filter,
        s3_max_redirects,
        DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = s3_retry_attempts},
        s3_slow_all_threads_after_network_error,
        s3_slow_all_threads_after_retryable_error,
        enable_s3_requests_logging,
        /* group = */ DB::HTTPConnectionGroupType::STORAGE,
        /* opt_disk_name = */ {},
        /* request_throttler = */ {},
        uri.uri.getScheme());

    client_configuration.endpoint_override = uri.endpoint;
    if (configure)
        configure(client_configuration);

    DB::NormalizedHTTPHeaderEntries headers;
    bool use_environment_credentials = false;
    bool use_insecure_imds_request = false;

    DB::S3::ClientSettings client_settings{
        .use_virtual_addressing = uri.is_virtual_hosted_style,
        .gcs_issue_compose_request = false,
        .is_s3express_bucket = is_s3express_bucket,
    };

    return DB::S3::ClientFactory::instance().create(
        client_configuration,
        client_settings,
        access_key_id,
        secret_access_key,
        server_side_encryption_customer_key_base64,
        sse_kms_config,
        headers,
        DB::S3::CredentialsConfiguration
        {
            .use_environment_credentials = use_environment_credentials,
            .use_insecure_imds_request = use_insecure_imds_request,
            .forbid_implicit_credentials = false,
        }
    );
}

static void testServerSideEncryption(
    RequestFn do_request,
    String server_side_encryption_customer_key_base64,
    DB::S3::ServerSideEncryptionKMSConfig sse_kms_config,
    const String & expected_headers,
    bool is_s3express_bucket = false)
{
    TestPocoHTTPServer http;

    DB::S3::URI uri(http.getUrl() + "/IOTestAwsS3ClientAppendExtraHeaders/test.txt");
    std::shared_ptr<DB::S3::Client> client
        = makeTestClient(uri, server_side_encryption_customer_key_base64, sse_kms_config, is_s3express_bucket);

    ASSERT_TRUE(client);

    do_request(client, uri);
    String content = getSSEAndSignedHeaders(http.getLastRequestHeader());
    EXPECT_EQ(content, expected_headers);
}

TEST(IOTestAwsS3Client, AppendExtraSSECHeadersRead)
{
    /// See https://github.com/ClickHouse/ClickHouse/pull/19748
    testServerSideEncryption(
        doReadRequest,
        "Kv/gDqdWVGIT4iDqg+btQvV3lc1idlm4WI+MMOyHOAw=",
        {},
        "authorization: ... SignedHeaders="
        "amz-sdk-invocation-id;"
        "amz-sdk-request;"
        "clickhouse-request;"
        "host;"
        "x-amz-content-sha256;"
        "x-amz-date;"
        "x-amz-server-side-encryption-customer-algorithm;"
        "x-amz-server-side-encryption-customer-key;"
        "x-amz-server-side-encryption-customer-key-md5, ...\n"
        "x-amz-server-side-encryption-customer-algorithm: AES256\n"
        "x-amz-server-side-encryption-customer-key: Kv/gDqdWVGIT4iDqg+btQvV3lc1idlm4WI+MMOyHOAw=\n"
        "x-amz-server-side-encryption-customer-key-md5: fMNuOw6OLU5GG2vc6RTA+g==\n");
}

TEST(IOTestAwsS3Client, AppendExtraSSECHeadersWrite)
{
    /// See https://github.com/ClickHouse/ClickHouse/pull/19748
    testServerSideEncryption(
        doWriteRequest,
        "Kv/gDqdWVGIT4iDqg+btQvV3lc1idlm4WI+MMOyHOAw=",
        {},
        "authorization: ... SignedHeaders="
        "amz-sdk-invocation-id;"
        "amz-sdk-request;"
        "content-length;"
        "content-md5;"
        "content-type;"
        "host;"
        "x-amz-content-sha256;"
        "x-amz-date;"
        "x-amz-meta-clickhouse-idempotency-id;"
        "x-amz-server-side-encryption-customer-algorithm;"
        "x-amz-server-side-encryption-customer-key;"
        "x-amz-server-side-encryption-customer-key-md5, ...\n"
        "x-amz-server-side-encryption-customer-algorithm: AES256\n"
        "x-amz-server-side-encryption-customer-key: Kv/gDqdWVGIT4iDqg+btQvV3lc1idlm4WI+MMOyHOAw=\n"
        "x-amz-server-side-encryption-customer-key-md5: fMNuOw6OLU5GG2vc6RTA+g==\n");
}

TEST(IOTestAwsS3Client, AppendExtraSSEKMSHeadersRead)
{
    DB::S3::ServerSideEncryptionKMSConfig sse_kms_config;
    sse_kms_config.key_id = "alias/test-key";
    sse_kms_config.encryption_context = "arn:aws:s3:::bucket_ARN";
    sse_kms_config.bucket_key_enabled = true;
    // KMS headers shouldn't be set on a read request
    testServerSideEncryption(
        doReadRequest,
        "",
        sse_kms_config,
        "authorization: ... SignedHeaders="
        "amz-sdk-invocation-id;"
        "amz-sdk-request;"
        "clickhouse-request;"
        "host;"
        "x-amz-content-sha256;"
        "x-amz-date, ...\n");
}

TEST(IOTestAwsS3Client, AppendExtraSSEKMSHeadersWrite)
{
    DB::S3::ServerSideEncryptionKMSConfig sse_kms_config;
    sse_kms_config.key_id = "alias/test-key";
    sse_kms_config.encryption_context = "arn:aws:s3:::bucket_ARN";
    sse_kms_config.bucket_key_enabled = true;
    testServerSideEncryption(
        doWriteRequest,
        "",
        sse_kms_config,
        "authorization: ... SignedHeaders="
        "amz-sdk-invocation-id;"
        "amz-sdk-request;"
        "content-length;"
        "content-md5;"
        "content-type;"
        "host;"
        "x-amz-content-sha256;"
        "x-amz-date;"
        "x-amz-meta-clickhouse-idempotency-id;"
        "x-amz-server-side-encryption;"
        "x-amz-server-side-encryption-aws-kms-key-id;"
        "x-amz-server-side-encryption-bucket-key-enabled;"
        "x-amz-server-side-encryption-context, ...\n"
        "x-amz-server-side-encryption: aws:kms\n"
        "x-amz-server-side-encryption-aws-kms-key-id: alias/test-key\n"
        "x-amz-server-side-encryption-bucket-key-enabled: true\n"
        "x-amz-server-side-encryption-context: arn:aws:s3:::bucket_ARN\n");
}


TEST(IOTestAwsS3Client, ChecksumHeaderIsPresentForS3Express)
{
    /// See https://github.com/ClickHouse/ClickHouse/pull/19748
    testServerSideEncryption(
        doWriteRequest,
        "",
        {},
        "authorization: ... SignedHeaders="
        "amz-sdk-invocation-id;"
        "amz-sdk-request;"
        "content-length;"
        "content-type;"
        "host;"
        "x-amz-checksum-crc32;"
        "x-amz-content-sha256;"
        "x-amz-date;"
        "x-amz-meta-clickhouse-idempotency-id;"
        "x-amz-sdk-checksum-algorithm, ...\n",
        /*is_s3express_bucket=*/true);
}

TEST(IOTestAwsS3Client, DeleteObjectsSendsRequestedChecksum)
{
    testServerSideEncryption(
        makeDeleteObjectsRequest("CRC32"),
        "",
        {},
        "authorization: ... SignedHeaders="
        "amz-sdk-invocation-id;"
        "amz-sdk-request;"
        "content-length;"
        "content-type;"
        "host;"
        "x-amz-checksum-crc32;"
        "x-amz-content-sha256;"
        "x-amz-date;"
        "x-amz-sdk-checksum-algorithm, ...\n");

    testServerSideEncryption(
        makeDeleteObjectsRequest("SHA256"),
        "",
        {},
        "authorization: ... SignedHeaders="
        "amz-sdk-invocation-id;"
        "amz-sdk-request;"
        "content-length;"
        "content-type;"
        "host;"
        "x-amz-checksum-sha256;"
        "x-amz-content-sha256;"
        "x-amz-date;"
        "x-amz-sdk-checksum-algorithm, ...\n");
}

namespace
{

/// A `DeleteObjects` endpoint that, like a store requiring a digest, answers `400` with `error_code` unless the request
/// carries an `x-amz-checksum-sha256` header (or, with `accept_sha256 = false`, always), or answers every `DeleteObjects`
/// request with a `FixedResponse`. Plain `DeleteObject` requests succeed. It keeps no other state: what a later batch does
/// is decided by the client. Records whether each `DeleteObjects` request carried `Content-MD5` or `SHA256`, and counts
/// the plain deletes.
class DeleteObjectsStubServer
{
public:
    enum class Digest
    {
        MD5,
        SHA256,
        None,
    };

    struct FixedResponse
    {
        Poco::Net::HTTPResponse::HTTPStatus status;
        String body;
    };

    explicit DeleteObjectsStubServer(
        bool accept_sha256_, String error_code_ = "MissingContentMD5", std::optional<FixedResponse> fixed_response_ = std::nullopt)
        : server_socket(std::make_unique<Poco::Net::ServerSocket>(0))
        , factory(std::make_shared<Factory>(*this))
        , server(std::make_unique<DB::TestHTTPServer>(factory, *server_socket, makeMockServerParams()))
        , accept_sha256(accept_sha256_)
        , error_code(std::move(error_code_))
        , fixed_response(std::move(fixed_response_))
    {
        server->start();
    }

    explicit DeleteObjectsStubServer(FixedResponse fixed_response_)
        : DeleteObjectsStubServer(/*accept_sha256_=*/ false, /*error_code_=*/ "", std::move(fixed_response_))
    {
    }

    ~DeleteObjectsStubServer() { server->stop(); }

    String getUrl() const { return "http://" + server_socket->address().toString(); }

    std::vector<Digest> getDigests() const
    {
        std::lock_guard lock(mutex);
        return digests;
    }

    size_t getPlainDeleteCount() const
    {
        std::lock_guard lock(mutex);
        return plain_deletes;
    }

private:
    class Handler : public DB::HTTPRequestHandler
    {
    public:
        explicit Handler(DeleteObjectsStubServer & stub_) : stub(stub_) {}

        void handleRequest(DB::HTTPServerRequest & request, DB::HTTPServerResponse & response, const ProfileEvents::Event &) override
        {
            if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_DELETE)
            {
                {
                    std::lock_guard lock(stub.mutex);
                    ++stub.plain_deletes;
                }
                response.setStatus(Poco::Net::HTTPResponse::HTTP_NO_CONTENT);
                DB::sendResponse(response);
                return;
            }

            const bool has_sha256 = request.has("x-amz-checksum-sha256");
            const bool has_md5 = request.has("content-md5");
            {
                std::lock_guard lock(stub.mutex);
                stub.digests.push_back(has_sha256 ? Digest::SHA256 : has_md5 ? Digest::MD5 : Digest::None);
            }

            if (stub.fixed_response)
            {
                response.setStatus(stub.fixed_response->status);
                response.setContentType("application/xml");
                DB::sendResponse(response, stub.fixed_response->body);
                return;
            }

            if (has_sha256 && stub.accept_sha256)
            {
                response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
                response.setContentType("application/xml");
                DB::sendResponse(response, R"(<?xml version="1.0" encoding="UTF-8"?><DeleteResult/>)");
                return;
            }

            response.setStatus(Poco::Net::HTTPResponse::HTTP_BAD_REQUEST);
            response.setContentType("application/xml");
            DB::sendResponse(
                response,
                R"(<?xml version="1.0" encoding="UTF-8"?>)"
                "<Error><Code>" + stub.error_code + "</Code><Message>Digest rejected</Message></Error>");
        }

    private:
        DeleteObjectsStubServer & stub;
    };

    class Factory : public DB::HTTPRequestHandlerFactory
    {
    public:
        explicit Factory(DeleteObjectsStubServer & stub_) : stub(stub_) {}

        std::unique_ptr<DB::HTTPRequestHandler> createRequestHandler(const DB::HTTPServerRequest &) override
        {
            return std::make_unique<Handler>(stub);
        }

    private:
        DeleteObjectsStubServer & stub;
    };

    std::unique_ptr<Poco::Net::ServerSocket> server_socket;
    std::shared_ptr<Factory> factory;
    std::unique_ptr<DB::TestHTTPServer> server;
    const bool accept_sha256;
    const String error_code;
    const std::optional<FixedResponse> fixed_response;

    mutable std::mutex mutex;
    std::vector<Digest> digests;
    size_t plain_deletes = 0;
};

using Digest = DeleteObjectsStubServer::Digest;

void deleteTwoKeys(
    const std::shared_ptr<DB::S3::Client> & client, const DB::S3::URI & uri, DB::S3Capabilities & capabilities,
    const DB::S3::S3RequestSettings & request_settings)
{
    DB::deleteFilesFromS3(client, uri.bucket, {"key1", "key2"}, /*if_exists=*/ false, capabilities, request_settings);
}

}

/// `BlobKillerThread` schedules its own retry when the storage asks it to slow down.
TEST(IOTestAwsS3Client, DeleteObjectsThrottlingRetryScope)
{
    DeleteObjectsStubServer stub(/*accept_sha256=*/ false, "Throttling");
    DB::S3::URI uri(stub.getUrl() + "/bucket/key");
    auto client = makeTestClient(uri, "", {}, /*is_s3express_bucket=*/ false, [](auto & config)
    {
        config.retry_strategy = {.max_retries = 1, .initial_delay_ms = 1, .max_delay_ms = 1};
        config.s3_slow_all_threads_after_retryable_error = false;
    });

    DB::S3Capabilities capabilities;
    DB::S3::S3RequestSettings settings;
    {
        DB::S3NoSlowDownRetryScope scope;
        EXPECT_THROW(deleteTwoKeys(client, uri, capabilities, settings), DB::S3Exception);
        EXPECT_EQ(stub.getDigests().size(), 1u);
    }

    /// The same client retries the next batch normally.
    EXPECT_THROW(deleteTwoKeys(client, uri, capabilities, settings), DB::S3Exception);
    EXPECT_EQ(stub.getDigests().size(), 3u);
}

TEST(IOTestAwsS3Client, DeleteObjectsRetriesWithSHA256AndRemembers)
{
    const bool md5_available = DB::OpenSSLInitializer::instance().isMD5Available();
    DeleteObjectsStubServer stub(/*accept_sha256=*/ true);
    DB::S3::URI uri(stub.getUrl() + "/bucket/key");
    auto client = makeTestClient(uri, "", {}, /*is_s3express_bucket=*/ false);

    DB::S3Capabilities capabilities;
    DB::S3::S3RequestSettings automatic;

    deleteTwoKeys(client, uri, capabilities, automatic);
    /// `Content-MD5` is rejected once and the same batch is retried with `SHA256`. Without `MD5` (FIPS) it starts there.
    if (md5_available)
        EXPECT_EQ(stub.getDigests(), (std::vector<Digest>{Digest::MD5, Digest::SHA256}));
    else
        EXPECT_EQ(stub.getDigests(), (std::vector<Digest>{Digest::SHA256}));
    EXPECT_EQ(capabilities.isDeleteMD5Rejected(), md5_available);

    /// A later call starts with `SHA256`.
    deleteTwoKeys(client, uri, capabilities, automatic);
    EXPECT_EQ(stub.getDigests().back(), Digest::SHA256);
    EXPECT_EQ(stub.getDigests().size(), md5_available ? 3u : 2u);
}

/// Stores that reject the automatic `MD5` request with a generic error code are retried with `SHA256` too.
TEST(IOTestAwsS3Client, DeleteObjectsRetriesWithSHA256OnInvalidRequest)
{
    const bool md5_available = DB::OpenSSLInitializer::instance().isMD5Available();
    for (const String error_code : {"InvalidRequest", "InvalidArgument"})
    {
        DeleteObjectsStubServer stub(/*accept_sha256=*/ true, error_code);
        DB::S3::URI uri(stub.getUrl() + "/bucket/key");
        auto client = makeTestClient(uri, "", {}, /*is_s3express_bucket=*/ false);

        DB::S3Capabilities capabilities;
        DB::S3::S3RequestSettings automatic;

        deleteTwoKeys(client, uri, capabilities, automatic);
        if (md5_available)
            EXPECT_EQ(stub.getDigests(), (std::vector<Digest>{Digest::MD5, Digest::SHA256})) << error_code;
        else
            EXPECT_EQ(stub.getDigests(), (std::vector<Digest>{Digest::SHA256})) << error_code;
        EXPECT_EQ(capabilities.isDeleteMD5Rejected(), md5_available) << error_code;
        EXPECT_EQ(capabilities.isBatchDeleteSupported(), std::optional<bool>(true)) << error_code;
        EXPECT_EQ(stub.getPlainDeleteCount(), 0u) << error_code;
    }
}

/// The server accepts no digest. With `DeleteObjects` support still undecided, that means it is unsupported.
TEST(IOTestAwsS3Client, DeleteObjectsFallsBackWhenNoDigestIsAccepted)
{
    const bool md5_available = DB::OpenSSLInitializer::instance().isMD5Available();
    for (const String error_code : {"MissingContentMD5", "InvalidDigest"})
    {
        DeleteObjectsStubServer stub(/*accept_sha256=*/ false, error_code);
        DB::S3::URI uri(stub.getUrl() + "/bucket/key");
        auto client = makeTestClient(uri, "", {}, /*is_s3express_bucket=*/ false);

        DB::S3Capabilities capabilities;
        DB::S3::S3RequestSettings automatic;

        deleteTwoKeys(client, uri, capabilities, automatic);
        if (md5_available)
            EXPECT_EQ(stub.getDigests(), (std::vector<Digest>{Digest::MD5, Digest::SHA256})) << error_code;
        else
            EXPECT_EQ(stub.getDigests(), (std::vector<Digest>{Digest::SHA256})) << error_code;
        EXPECT_EQ(stub.getPlainDeleteCount(), 2u) << error_code;
        EXPECT_EQ(capabilities.isBatchDeleteSupported(), std::optional<bool>(false)) << error_code;
        /// The `SHA256` retry did not succeed, so it is not remembered.
        EXPECT_FALSE(capabilities.isDeleteMD5Rejected()) << error_code;
    }
}

/// Once `DeleteObjects` has worked, a digest error is a fault of that request, not a lack of support.
TEST(IOTestAwsS3Client, DeleteObjectsDigestErrorAfterSuccessIsThrown)
{
    for (const String error_code : {"MissingContentMD5", "InvalidDigest"})
    {
        DeleteObjectsStubServer stub(/*accept_sha256=*/ false, error_code);
        DB::S3::URI uri(stub.getUrl() + "/bucket/key");
        auto client = makeTestClient(uri, "", {}, /*is_s3express_bucket=*/ false);

        DB::S3Capabilities capabilities;
        capabilities.setIsBatchDeleteSupported(true);
        DB::S3::S3RequestSettings automatic;

        EXPECT_THROW(deleteTwoKeys(client, uri, capabilities, automatic), DB::Exception) << error_code;
        EXPECT_EQ(stub.getPlainDeleteCount(), 0u) << error_code;
        EXPECT_EQ(capabilities.isBatchDeleteSupported(), std::optional<bool>(true)) << error_code;
        EXPECT_FALSE(capabilities.isDeleteMD5Rejected()) << error_code;
    }
}

TEST(IOTestAwsS3Client, DeleteObjectsExplicitChecksumIsNotRetried)
{
    DeleteObjectsStubServer stub(/*accept_sha256=*/ true);
    DB::S3::URI uri(stub.getUrl() + "/bucket/key");
    auto client = makeTestClient(uri, "", {}, /*is_s3express_bucket=*/ false);

    DB::S3Capabilities capabilities;
    DB::S3::S3RequestSettings explicit_crc32;
    explicit_crc32[DB::S3RequestSetting::delete_checksum_algorithm] = "CRC32";

    /// The stub wants `SHA256`, but an explicit algorithm is never replaced.
    EXPECT_THROW(deleteTwoKeys(client, uri, capabilities, explicit_crc32), DB::Exception);
    EXPECT_EQ(stub.getDigests(), (std::vector<Digest>{Digest::None}));
    EXPECT_EQ(stub.getPlainDeleteCount(), 0u);
    EXPECT_FALSE(capabilities.isBatchDeleteSupported().has_value());
    EXPECT_FALSE(capabilities.isDeleteMD5Rejected());
}

TEST(IOTestAwsS3Client, DeleteChecksumAlgorithmSelection)
{
    using DB::S3::RequestChecksum::Algorithm;
    using DB::S3::RequestChecksum::getDeleteChecksumAlgorithm;

    DB::S3::S3RequestSettings automatic;
    DB::S3::S3RequestSettings explicit_md5;
    explicit_md5[DB::S3RequestSetting::delete_checksum_algorithm] = "MD5";
    DB::S3::S3RequestSettings explicit_crc32;
    explicit_crc32[DB::S3RequestSetting::delete_checksum_algorithm] = "CRC32";

    const bool md5_available = DB::OpenSSLInitializer::instance().isMD5Available();

    EXPECT_EQ(getDeleteChecksumAlgorithm(automatic, false, false), md5_available ? Algorithm::MD5 : Algorithm::SHA256);
    /// A server rejection of `MD5` switches the automatic default to `SHA256`.
    EXPECT_EQ(getDeleteChecksumAlgorithm(automatic, false, true), Algorithm::SHA256);
    EXPECT_EQ(getDeleteChecksumAlgorithm(automatic, true, false), Algorithm::CRC32);
    /// An explicit value is used as given, whatever the server did before.
    EXPECT_EQ(getDeleteChecksumAlgorithm(explicit_crc32, false, true), Algorithm::CRC32);
    EXPECT_THROW(getDeleteChecksumAlgorithm(explicit_md5, true, false), DB::Exception);
    if (md5_available)
        EXPECT_EQ(getDeleteChecksumAlgorithm(explicit_md5, false, true), Algorithm::MD5);
    else
        EXPECT_THROW(getDeleteChecksumAlgorithm(explicit_md5, false, false), DB::Exception);
}

TEST(IOTestAwsS3Client, DeleteObjectsDefaultChecksum)
{
    /// Without an available `MD5` digest (FIPS) the default is `SHA256`, otherwise `Content-MD5`.
    const bool fips = !DB::OpenSSLInitializer::instance().isMD5Available();
    testServerSideEncryption(
        makeDeleteObjectsRequest(""),
        "",
        {},
        fips ? "authorization: ... SignedHeaders="
               "amz-sdk-invocation-id;"
               "amz-sdk-request;"
               "content-length;"
               "content-type;"
               "host;"
               "x-amz-checksum-sha256;"
               "x-amz-content-sha256;"
               "x-amz-date;"
               "x-amz-sdk-checksum-algorithm, ...\n"
             : "authorization: ... SignedHeaders="
               "amz-sdk-invocation-id;"
               "amz-sdk-request;"
               "content-length;"
               "content-md5;"
               "content-type;"
               "host;"
               "x-amz-content-sha256;"
               "x-amz-date, ...\n");
}

namespace
{

/// Deletes two keys with `if_exists` and returns the keys the helper reports as gone.
DB::Strings deleteTwoKeysIfExist(const DeleteObjectsStubServer & stub)
{
    DB::S3::URI uri(stub.getUrl() + "/bucket/key");
    auto client = makeTestClient(uri, "", {}, /*is_s3express_bucket=*/ false);
    DB::S3Capabilities capabilities;
    DB::S3::S3RequestSettings request_settings;
    DB::Strings successful_keys;
    DB::deleteFilesFromS3(
        client, uri.bucket, {"key1", "key2"}, /*if_exists=*/ true, capabilities, request_settings,
        /*batch_size=*/ 1000, /*blob_storage_log=*/ nullptr, /*local_paths_for_blob_storage_log=*/ {},
        /*file_sizes_for_blob_storage_log=*/ {}, /*profile_event=*/ std::nullopt, &successful_keys);
    return successful_keys;
}

}

/// The bucket is gone, so are its objects. A `404` without an error body says nothing about them.
TEST(IOTestAwsS3Client, DeleteObjectsNotFoundReportsKeysAsRemovedForNoSuchBucketOnly)
{
    {
        SCOPED_TRACE("NoSuchBucket");
        DeleteObjectsStubServer stub({
            Poco::Net::HTTPResponse::HTTP_NOT_FOUND,
            R"(<?xml version="1.0" encoding="UTF-8"?>)"
            "<Error><Code>NoSuchBucket</Code><Message>The specified bucket does not exist</Message></Error>"});
        EXPECT_EQ(deleteTwoKeysIfExist(stub), (DB::Strings{"key1", "key2"}));
    }
    {
        SCOPED_TRACE("404 without a body");
        DeleteObjectsStubServer stub({Poco::Net::HTTPResponse::HTTP_NOT_FOUND, ""});
        EXPECT_TRUE(deleteTwoKeysIfExist(stub).empty());
    }
}

namespace
{

/// A native-copy endpoint that, like S3, answers a server-side copy (`UploadPartCopy`, `CopyObject`) only after
/// `copy_delay`, the time it takes to copy the data. Records the kind of every request it receives.
class ServerSideCopyStubServer
{
public:
    enum class Kind
    {
        CreateMultipartUpload,
        UploadPartCopy,
        CompleteMultipartUpload,
        CopyObject,
        Other,
    };

    explicit ServerSideCopyStubServer(std::chrono::milliseconds copy_delay_)
        : server_socket(std::make_unique<Poco::Net::ServerSocket>(0))
        , factory(std::make_shared<Factory>(*this))
        , server(std::make_unique<DB::TestHTTPServer>(factory, *server_socket, makeMockServerParams()))
        , copy_delay(copy_delay_)
    {
        server->start();
    }

    ~ServerSideCopyStubServer() { server->stop(); }

    String getUrl() const { return "http://" + server_socket->address().toString(); }

    std::vector<Kind> getRequests() const
    {
        std::lock_guard lock(mutex);
        return requests;
    }

    size_t getCopyRequestCount() const
    {
        std::lock_guard lock(mutex);
        return static_cast<size_t>(
            std::ranges::count_if(requests, [](Kind kind) { return kind == Kind::UploadPartCopy || kind == Kind::CopyObject; }));
    }

private:
    static Kind classify(const DB::HTTPServerRequest & request)
    {
        const bool has_copy_source = request.has("x-amz-copy-source");
        const auto query_parameters = Poco::URI(request.getURI()).getQueryParameters();
        auto has_parameter = [&](const String & name)
        {
            return std::ranges::any_of(query_parameters, [&](const auto & parameter) { return parameter.first == name; });
        };

        if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_POST)
        {
            if (has_parameter("uploads"))
                return Kind::CreateMultipartUpload;
            if (has_parameter("uploadId"))
                return Kind::CompleteMultipartUpload;
        }
        else if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_PUT && has_copy_source)
        {
            if (has_parameter("partNumber") && has_parameter("uploadId"))
                return Kind::UploadPartCopy;
            if (query_parameters.empty())
                return Kind::CopyObject;
        }
        return Kind::Other;
    }

    static String getResponseBody(Kind kind)
    {
        switch (kind)
        {
            case Kind::CreateMultipartUpload:
                return R"(<?xml version="1.0" encoding="UTF-8"?><InitiateMultipartUploadResult><Bucket>bucket</Bucket>)"
                       R"(<Key>dst</Key><UploadId>test-upload-id</UploadId></InitiateMultipartUploadResult>)";
            case Kind::UploadPartCopy:
                return R"(<?xml version="1.0" encoding="UTF-8"?><CopyPartResult>)"
                       R"(<LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>"part-etag"</ETag></CopyPartResult>)";
            case Kind::CompleteMultipartUpload:
                return R"(<?xml version="1.0" encoding="UTF-8"?><CompleteMultipartUploadResult><Bucket>bucket</Bucket>)"
                       R"(<Key>dst</Key><ETag>"final-etag"</ETag></CompleteMultipartUploadResult>)";
            case Kind::CopyObject:
                return R"(<?xml version="1.0" encoding="UTF-8"?><CopyObjectResult>)"
                       R"(<LastModified>2026-01-01T00:00:00.000Z</LastModified><ETag>"copy-etag"</ETag></CopyObjectResult>)";
            case Kind::Other:
                break;
        }
        return "";
    }

    class Handler : public DB::HTTPRequestHandler
    {
    public:
        explicit Handler(ServerSideCopyStubServer & stub_) : stub(stub_), copy_delay(stub_.copy_delay) {}

        void handleRequest(DB::HTTPServerRequest & request, DB::HTTPServerResponse & response, const ProfileEvents::Event &) override
        {
            const Kind kind = classify(request);
            {
                std::lock_guard lock(stub.mutex);
                stub.requests.push_back(kind);
            }

            /// The stub is not touched after the delay: the client may have given up on this request already.
            if (kind == Kind::UploadPartCopy || kind == Kind::CopyObject)
                std::this_thread::sleep_for(copy_delay);

            response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
            response.setContentType("application/xml");
            DB::sendResponse(response, getResponseBody(kind));
        }

    private:
        ServerSideCopyStubServer & stub;
        const std::chrono::milliseconds copy_delay;
    };

    class Factory : public DB::HTTPRequestHandlerFactory
    {
    public:
        explicit Factory(ServerSideCopyStubServer & stub_) : stub(stub_) {}

        std::unique_ptr<DB::HTTPRequestHandler> createRequestHandler(const DB::HTTPServerRequest &) override
        {
            return std::make_unique<Handler>(stub);
        }

    private:
        ServerSideCopyStubServer & stub;
    };

    std::unique_ptr<Poco::Net::ServerSocket> server_socket;
    std::shared_ptr<Factory> factory;
    std::unique_ptr<DB::TestHTTPServer> server;
    const std::chrono::milliseconds copy_delay;

    mutable std::mutex mutex;
    std::vector<Kind> requests;
};

using RequestKind = ServerSideCopyStubServer::Kind;

/// Longer than the 3 s first-attempt receive timeout of a `PUT`, far below the configured `request_timeout_ms`.
constexpr auto server_side_copy_delay = std::chrono::milliseconds(3500);

std::shared_ptr<DB::S3::Client> makeServerSideCopyTestClient(const DB::S3::URI & uri)
{
    return makeTestClient(uri, "", {}, /*is_s3express_bucket=*/ false, [](DB::S3::PocoHTTPClientConfiguration & configuration)
    {
        configuration.s3_use_adaptive_timeouts = true;
        /// The default of 3 s would cut the copy by itself.
        configuration.request_timeout_ms = 30 * 1000;
        /// A cut attempt is resent, so it shows up as a second copy request.
        configuration.retry_strategy.max_retries = 1;
    });
}

}

/// The empty segments of the source of a copy are dropped, as in the path of a request: the object `bucket//a//b`
/// is written as `bucket/a/b`, and so it is copied from there.
TEST(IOTestAwsS3Client, CopySourceDropsEmptySegments)
{
    {
        DB::S3::CopyObjectRequest request;
        request.copy_source = "bucket//backup//a b+c/";
        DB::AWS::HTTPRequest http_request;
        request.toHTTPRequest(http_request);
        EXPECT_EQ(http_request.getHeader("x-amz-copy-source"), "bucket/backup/a%20b%2Bc/");
    }
    {
        DB::S3::UploadPartCopyRequest request;
        request.copy_source = "/bucket//key";
        request.part_number = 1;
        request.upload_id = "id";
        DB::AWS::HTTPRequest http_request;
        request.toHTTPRequest(http_request);
        EXPECT_EQ(http_request.getHeader("x-amz-copy-source"), "/bucket/key");
    }
}

TEST(IOTestAwsS3Client, UploadPartCopyIsNotRetriedAfterTheAdaptiveTimeout)
{
    ServerSideCopyStubServer server(server_side_copy_delay);
    DB::S3::URI uri(server.getUrl() + "/bucket/src");
    auto client = makeServerSideCopyTestClient(uri);

    DB::S3::S3RequestSettings settings;
    settings[DB::S3RequestSetting::max_single_operation_copy_size] = 1;

    Stopwatch watch;
    bool copied = DB::copyS3File(
        client, uri.bucket, uri.key, /*src_size=*/ 1024, client, uri.bucket, "dst", settings, DB::ReadSettings{},
        /*blob_storage_log=*/ nullptr, /*schedule=*/ {}, /*fallback_file_reader=*/ {});

    EXPECT_TRUE(copied);
    EXPECT_EQ(server.getCopyRequestCount(), 1u);
    EXPECT_EQ(
        server.getRequests(),
        (std::vector<RequestKind>{RequestKind::CreateMultipartUpload, RequestKind::UploadPartCopy, RequestKind::CompleteMultipartUpload}));
    EXPECT_GE(watch.elapsedMilliseconds(), static_cast<UInt64>(server_side_copy_delay.count()));
}

TEST(IOTestAwsS3Client, CopyObjectIsNotRetriedAfterTheAdaptiveTimeout)
{
    ServerSideCopyStubServer server(server_side_copy_delay);
    DB::S3::URI uri(server.getUrl() + "/bucket/src");
    auto client = makeServerSideCopyTestClient(uri);

    Stopwatch watch;
    bool copied = DB::copyS3File(
        client, uri.bucket, uri.key, /*src_size=*/ 1024, client, uri.bucket, "dst", DB::S3::S3RequestSettings{}, DB::ReadSettings{},
        /*blob_storage_log=*/ nullptr, /*schedule=*/ {}, /*fallback_file_reader=*/ {});

    EXPECT_TRUE(copied);
    EXPECT_EQ(server.getCopyRequestCount(), 1u);
    EXPECT_EQ(server.getRequests(), (std::vector<RequestKind>{RequestKind::CopyObject}));
    EXPECT_GE(watch.elapsedMilliseconds(), static_cast<UInt64>(server_side_copy_delay.count()));
}

namespace
{

DB::AWS::HTTPResponse makeSuccessfulResponseWithBody(const String & body)
{
    DB::AWS::HTTPResponse response;
    response.status = 200;
    response.body = std::make_unique<DB::ReadBufferFromOwnString>(body);
    return response;
}

template <typename ResultType>
void expectErrorDocumentIsAnError()
{
    auto response = makeSuccessfulResponseWithBody(
        R"(<?xml version="1.0" encoding="UTF-8"?><Error><Code>InternalError</Code><Message>fail</Message>)"
        R"(<RequestId>request-id</RequestId></Error>)");
    auto outcome = ResultType::parse(response);
    ASSERT_FALSE(outcome.has_value());
    EXPECT_EQ(outcome.error().code, "InternalError");
    EXPECT_EQ(outcome.error().message, "fail");
    EXPECT_EQ(outcome.error().request_id, "request-id");
    EXPECT_EQ(outcome.error().http_status, 200);
    EXPECT_TRUE(outcome.error().retryable);
}

}

/// S3 can answer `CompleteMultipartUpload` and copies with `200 OK` and an `<Error>` document:
/// it must not look like a successful write with an empty `ETag`.
TEST(IOTestAwsS3Client, ErrorDocumentWithSuccessfulStatusIsAnError)
{
    expectErrorDocumentIsAnError<DB::S3::CompleteMultipartUploadResult>();
    expectErrorDocumentIsAnError<DB::S3::CopyObjectResult>();
    expectErrorDocumentIsAnError<DB::S3::UploadPartCopyResult>();
    expectErrorDocumentIsAnError<DB::S3::CreateMultipartUploadResult>();
    expectErrorDocumentIsAnError<DB::S3::DeleteObjectsResult>();
    expectErrorDocumentIsAnError<DB::S3::GetObjectTaggingResult>();
    expectErrorDocumentIsAnError<DB::S3::ListObjectsV2Result>();

    /// The errors of single objects inside of `<DeleteResult>` are the result, not an error of the request.
    auto response = makeSuccessfulResponseWithBody(
        R"(<?xml version="1.0" encoding="UTF-8"?><DeleteResult><Error><Key>k</Key><Code>AccessDenied</Code>)"
        R"(<Message>denied</Message></Error></DeleteResult>)");
    auto outcome = DB::S3::DeleteObjectsResult::parse(response);
    ASSERT_TRUE(outcome.has_value());
    ASSERT_EQ(outcome->errors.size(), 1u);
    EXPECT_EQ(outcome->errors[0].key, "k");
    EXPECT_EQ(outcome->errors[0].code, "AccessDenied");

    /// A successful document is still a result.
    response = makeSuccessfulResponseWithBody(
        R"(<?xml version="1.0" encoding="UTF-8"?><CopyObjectResult><ETag>"copy-etag"</ETag></CopyObjectResult>)");
    auto copy_outcome = DB::S3::CopyObjectResult::parse(response);
    ASSERT_TRUE(copy_outcome.has_value());
    EXPECT_EQ(copy_outcome->etag, "\"copy-etag\"");
}

/// The FIPS variant of a region asks for the FIPS endpoints of AWS: a custom endpoint must not quietly drop that.
TEST(IOTestAwsS3Client, FIPSRegionWithCustomEndpointIsRejected)
{
    for (const char * region : {"us-east-1-fips", "fips-us-east-1"})
    {
        TestPocoHTTPServer http;
        DB::S3::URI uri(http.getUrl() + "/bucket/key");
        auto client = makeTestClient(uri, "", {}, /*is_s3express_bucket=*/ false, [&](DB::S3::PocoHTTPClientConfiguration & configuration)
        {
            configuration.force_region = region;
        });

        DB::S3::HeadObjectRequest request;
        request.bucket = uri.bucket;
        request.key = uri.key;
        auto outcome = client->headObject(request);
        ASSERT_FALSE(outcome.has_value()) << region;
        EXPECT_EQ(outcome.error().code, "ENDPOINT_RESOLUTION_FAILURE") << region;
        EXPECT_TRUE(http.getLastRequestHeader().empty()) << region;
    }
}

namespace
{

/// Answers the first `failures` requests with `status` and an error with `code`, and every later request with `200`.
class FailingStubServer
{
public:
    FailingStubServer(Poco::Net::HTTPResponse::HTTPStatus status_, String code_, size_t failures_)
        : server_socket(std::make_unique<Poco::Net::ServerSocket>(0))
        , factory(std::make_shared<Factory>(*this))
        , server(std::make_unique<DB::TestHTTPServer>(factory, *server_socket, makeMockServerParams()))
        , status(status_)
        , code(std::move(code_))
        , failures(failures_)
    {
        server->start();
    }

    ~FailingStubServer() { server->stop(); }

    String getUrl() const { return "http://" + server_socket->address().toString(); }

    size_t getRequestCount() const
    {
        std::lock_guard lock(mutex);
        return request_count;
    }

private:
    class Handler : public DB::HTTPRequestHandler
    {
    public:
        explicit Handler(FailingStubServer & stub_) : stub(stub_) {}

        void handleRequest(DB::HTTPServerRequest & request, DB::HTTPServerResponse & response, const ProfileEvents::Event &) override
        {
            DB::readRequestBody(request);

            size_t request_number = 0;
            {
                std::lock_guard lock(stub.mutex);
                request_number = stub.request_count;
                ++stub.request_count;
            }

            if (request_number < stub.failures)
            {
                response.setStatus(stub.status);
                response.setContentType("application/xml");
                DB::sendResponse(
                    response,
                    R"(<?xml version="1.0" encoding="UTF-8"?>)"
                    "<Error><Code>" + stub.code + "</Code><Message>injected</Message></Error>");
                return;
            }

            response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
            DB::sendResponse(response, request.getMethod() == Poco::Net::HTTPRequest::HTTP_GET ? "content" : "");
        }

    private:
        FailingStubServer & stub;
    };

    class Factory : public DB::HTTPRequestHandlerFactory
    {
    public:
        explicit Factory(FailingStubServer & stub_) : stub(stub_) {}

        std::unique_ptr<DB::HTTPRequestHandler> createRequestHandler(const DB::HTTPServerRequest &) override
        {
            return std::make_unique<Handler>(stub);
        }

    private:
        FailingStubServer & stub;
    };

    std::unique_ptr<Poco::Net::ServerSocket> server_socket;
    std::shared_ptr<Factory> factory;
    std::unique_ptr<DB::TestHTTPServer> server;
    const Poco::Net::HTTPResponse::HTTPStatus status;
    const String code;
    const size_t failures;

    mutable std::mutex mutex;
    size_t request_count = 0;
};

struct FailingRequestResult
{
    bool success = false;
    /// Zero if there was no response.
    int response_code = 0;
    size_t request_count = 0;
};

/// Sends one `GetObject` or `PutObject` request without read or write buffers, so only the retries of the client are counted.
FailingRequestResult sendRequestToFailingServer(
    bool is_write, Poco::Net::HTTPResponse::HTTPStatus status, const String & code, size_t failures, bool in_no_slow_down_retry_scope = false)
{
    FailingStubServer server(status, code, failures);
    DB::S3::URI uri(server.getUrl() + "/bucket/key");
    auto client = makeTestClient(uri, "", {}, /*is_s3express_bucket=*/ false, [](DB::S3::PocoHTTPClientConfiguration & configuration)
    {
        configuration.retry_strategy.max_retries = 3;
        configuration.retry_strategy.initial_delay_ms = 1;
        configuration.retry_strategy.max_delay_ms = 1;
        /// Otherwise the client cuts the retries to one.
        configuration.s3_slow_all_threads_after_retryable_error = false;
    });

    FailingRequestResult result;
    auto record = [&](const auto & outcome)
    {
        result.success = outcome.has_value();
        if (!result.success)
            result.response_code = outcome.error().http_status;
    };

    std::optional<DB::S3NoSlowDownRetryScope> no_slow_down_retry_scope;
    if (in_no_slow_down_retry_scope)
        no_slow_down_retry_scope.emplace();

    if (is_write)
    {
        DB::S3::PutObjectRequest request;
        request.bucket = uri.bucket;
        request.key = uri.key;
        const String content = "content";
        request.body = std::make_shared<DB::ReadBufferFromOwnString>(content);
        request.content_length = content.size();
        record(client->putObject(request));
    }
    else
    {
        DB::S3::GetObjectRequest request;
        request.bucket = uri.bucket;
        request.key = uri.key;
        record(client->getObject(request));
    }

    result.request_count = server.getRequestCount();
    return result;
}

}

TEST(IOTestAwsS3Client, UnknownErrorCodeWithRetryableStatusIsRetried)
{
    using Poco::Net::HTTPResponse;

    /// The client does not know these codes, and the status is retryable.
    for (bool is_write : {false, true})
    {
        auto result = sendRequestToFailingServer(is_write, HTTPResponse::HTTP_SERVICE_UNAVAILABLE, "GetQosTokenException", 2);
        EXPECT_TRUE(result.success) << "is_write = " << is_write;
        EXPECT_EQ(result.request_count, 3u) << "is_write = " << is_write;
    }

    {
        auto result = sendRequestToFailingServer(/*is_write=*/ true, HTTPResponse::HTTP_GATEWAY_TIMEOUT, "GatewayTimeout", 2);
        EXPECT_TRUE(result.success);
        EXPECT_EQ(result.request_count, 3u);
    }

    /// An unknown code with a status that is not retryable.
    {
        auto result = sendRequestToFailingServer(/*is_write=*/ false, HTTPResponse::HTTP_BAD_REQUEST, "GetQosTokenException", 1);
        EXPECT_FALSE(result.success);
        EXPECT_EQ(result.response_code, HTTPResponse::HTTP_BAD_REQUEST);
        EXPECT_EQ(result.request_count, 1u);
    }

    /// A known code that is not retryable, with a retryable status.
    {
        auto result = sendRequestToFailingServer(/*is_write=*/ false, HTTPResponse::HTTP_SERVICE_UNAVAILABLE, "AccessDenied", 1);
        EXPECT_FALSE(result.success);
        EXPECT_EQ(result.response_code, HTTPResponse::HTTP_SERVICE_UNAVAILABLE);
        EXPECT_EQ(result.request_count, 1u);
    }
}

TEST(IOTestAwsS3Client, UnknownErrorCodeWithThrottlingStatusIsNotRetriedInNoSlowDownRetryScope)
{
    using Poco::Net::HTTPResponse;

    {
        auto result = sendRequestToFailingServer(
            /*is_write=*/ false, HTTPResponse::HTTP_SERVICE_UNAVAILABLE, "GetQosTokenException", 2, /*in_no_slow_down_retry_scope=*/ true);
        EXPECT_FALSE(result.success);
        EXPECT_EQ(result.response_code, HTTPResponse::HTTP_SERVICE_UNAVAILABLE);
        EXPECT_EQ(result.request_count, 1u);
    }

    {
        auto result = sendRequestToFailingServer(
            /*is_write=*/ false, HTTPResponse::HTTP_TOO_MANY_REQUESTS, "GetQosTokenException", 2, /*in_no_slow_down_retry_scope=*/ true);
        EXPECT_FALSE(result.success);
        EXPECT_EQ(result.response_code, HTTPResponse::HTTP_TOO_MANY_REQUESTS);
        EXPECT_EQ(result.request_count, 1u);
    }

    /// A status that is not a throttling one is still retried in the scope.
    {
        auto result = sendRequestToFailingServer(
            /*is_write=*/ false, HTTPResponse::HTTP_INTERNAL_SERVER_ERROR, "GetQosTokenException", 2, /*in_no_slow_down_retry_scope=*/ true);
        EXPECT_TRUE(result.success);
        EXPECT_EQ(result.request_count, 3u);
    }
}

TEST(IOTestAwsS3Client, DetectRegionFromS3ExpressEndpoint)
{
    DB::RemoteHostFilter remote_host_filter;
    unsigned int s3_max_redirects = 100;
    unsigned int s3_retry_attempts = 0;
    bool s3_slow_all_threads_after_network_error = true;
    bool s3_slow_all_threads_after_retryable_error = true;
    bool enable_s3_requests_logging = false;
    DB::S3::URI uri("https://test-perf-bucket--eun1-az1--x-s3.s3express-eun1-az1.eu-north-1.amazonaws.com/test.csv");

    DB::S3::PocoHTTPClientConfiguration client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
        /*force_region=*/"",
        remote_host_filter,
        s3_max_redirects,
        DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = s3_retry_attempts},
        s3_slow_all_threads_after_network_error,
        s3_slow_all_threads_after_retryable_error,
        enable_s3_requests_logging,
        /* group = */ DB::HTTPConnectionGroupType::STORAGE,
        /* opt_disk_name = */ {},
        /* request_throttler = */ {},
        "https");

    client_configuration.endpoint_override = uri.endpoint;

    DB::NormalizedHTTPHeaderEntries headers;
    DB::S3::ClientSettings client_settings{
        .use_virtual_addressing = uri.is_virtual_hosted_style,
        .gcs_issue_compose_request = false,
        .is_s3express_bucket = DB::S3::isS3ExpressEndpoint(uri.endpoint),
    };

    std::shared_ptr<DB::S3::Client> client = DB::S3::ClientFactory::instance().create(
        client_configuration,
        client_settings,
        /*access_key_id=*/"ACCESS_KEY_ID",
        /*secret_access_key=*/"SECRET_ACCESS_KEY",
        /*server_side_encryption_customer_key_base64=*/"",
        {},
        headers,
        DB::S3::CredentialsConfiguration{.forbid_implicit_credentials = false});

    ASSERT_TRUE(client);
    EXPECT_EQ(client->getRegion(), "eu-north-1");
}

namespace
{

std::string getCredentialString(const Poco::Net::MessageHeader & headers)
{
    for (const auto & [header_name, header_value] : headers)
    {
        if (header_name == "authorization")
        {
            std::vector<String> parts;
            boost::split(parts, header_value, [](char c){ return c == ' '; });
            for (const auto & part : parts)
            {
                if (part.starts_with("Credential="))
                    return part;
            }
        }
    }

    return "";
}

void validateCredential(const std::string_view credential_string, const std::string_view service_name, const std::string_view expected_access_key, const std::string_view expected_region)
{
    ASSERT_FALSE(credential_string.empty());
    if (!expected_access_key.empty())
    {
        const auto expected_start = fmt::format("Credential={}", expected_access_key);
        ASSERT_TRUE(credential_string.starts_with(expected_start));
    }

    if (!expected_region.empty())
    {
        const auto expected_end = fmt::format("{}/{}/aws4_request,", expected_region, service_name);
        ASSERT_TRUE(credential_string.ends_with(expected_end));

    }
}

void validateAssumeRoleQueryParams(
    const Poco::URI::QueryParameters & query_params,
    const std::string_view expected_role_arn,
    const std::string_view expected_role_session_name,
    const std::string_view expected_external_id = "",
    const std::string_view expected_policy = "")
{
    bool external_id_present = false;
    bool policy_present = false;
    for (const auto & [param, value] : query_params)
    {
        if (param == "Action")
            ASSERT_EQ(value, "AssumeRole");
        else if (param == "RoleArn")
            ASSERT_EQ(value, expected_role_arn);
        else if (param == "RoleSessionName")
            ASSERT_EQ(value, expected_role_session_name);
        else if (param == "ExternalId")
        {
            external_id_present = true;
            ASSERT_EQ(value, expected_external_id);
        }
        else if (param == "Policy")
        {
            policy_present = true;
            ASSERT_EQ(value, expected_policy);
        }
    }
    /// ExternalId and Policy are optional and must be sent only when configured.
    ASSERT_EQ(external_id_present, !expected_external_id.empty());
    ASSERT_EQ(policy_present, !expected_policy.empty());
}

}

TEST(IOTestAwsS3Client, InstanceProfileCredentialsProviderCaching)
{
    static const DB::RemoteHostFilter remote_host_filter;
    auto client_config = DB::S3::ClientFactory::instance().createClientConfiguration(
        "eu-west-1",
        remote_host_filter,
        /* s3_max_redirects = */ 100,
        DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = 0},
        /* s3_slow_all_threads_after_network_error = */ true,
        /* s3_slow_all_threads_after_retryable_error = */ true,
        /* enable_s3_requests_logging = */ false,
        /* group = */ DB::HTTPConnectionGroupType::STORAGE,
        /* opt_disk_name = */ {},
        /* request_throttler = */ {});
    client_config.connect_timeout_ms = 50;
    client_config.request_timeout_ms = 1000;

    auto provider1 = DB::S3::AWSInstanceProfileCredentialsProvider::create(client_config, /*use_secure_pull=*/true);
    ASSERT_TRUE(provider1);

    auto provider2 = DB::S3::AWSInstanceProfileCredentialsProvider::create(client_config, /*use_secure_pull=*/true);
    ASSERT_TRUE(provider2);
    EXPECT_EQ(provider1.get(), provider2.get());

    auto provider3 = DB::S3::AWSInstanceProfileCredentialsProvider::create(client_config, /*use_secure_pull=*/false);
    ASSERT_TRUE(provider3);
    EXPECT_NE(provider1.get(), provider3.get());

    auto provider4 = DB::S3::AWSInstanceProfileCredentialsProvider::create(client_config, /*use_secure_pull=*/false);
    ASSERT_TRUE(provider4);
    EXPECT_EQ(provider3.get(), provider4.get());
}

TEST(IOTestAwsS3Client, AssumeRole)
{
    TestPocoHTTPServer http;

    static constexpr std::string_view role_access_key = "role_access_key";
    static constexpr std::string_view role_secret_key = "role_secret_key";

    TestPocoHTTPStsServer sts_http(std::string{role_access_key}, std::string{role_secret_key});

    static const DB::RemoteHostFilter remote_host_filter;
    unsigned int s3_max_redirects = 100;
    unsigned int s3_retry_attempts = 0;
    bool s3_slow_all_threads_after_network_error = true;
    bool s3_slow_all_threads_after_retryable_error = true;
    DB::S3::URI uri(http.getUrl() + "/IOTestAwsS3ClientAppendExtraHeaders/test.txt");
    String access_key_id = "ACCESS_KEY_ID";
    String secret_access_key = "SECRET_ACCESS_KEY";
    String region = "eu-west-1";
    String version_id;
    UInt64 max_single_read_retries = 1;
    bool enable_s3_requests_logging = false;

    DB::S3::PocoHTTPClientConfiguration client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
        region,
        remote_host_filter,
        s3_max_redirects,
        DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = s3_retry_attempts},
        s3_slow_all_threads_after_network_error,
        s3_slow_all_threads_after_retryable_error,
        enable_s3_requests_logging,
        /* group = */ DB::HTTPConnectionGroupType::STORAGE,
        /* opt_disk_name = */ {},
        /* request_throttler = */ {},
        "http");

    client_configuration.endpoint_override = uri.endpoint;

    DB::NormalizedHTTPHeaderEntries headers;
    bool use_environment_credentials = false;
    bool use_insecure_imds_request = false;


    const auto read_from_s3 = [&](const std::string & role_arn, const std::string & role_session_name, const std::string & external_id = "")
    {
        DB::S3::ClientSettings client_settings{
            .use_virtual_addressing = uri.is_virtual_hosted_style,
        };

        std::shared_ptr<DB::S3::Client> client = DB::S3::ClientFactory::instance().create(
            client_configuration,
            client_settings,
            access_key_id,
            secret_access_key,
            "",
            {},
            headers,
            DB::S3::CredentialsConfiguration
            {
                .use_environment_credentials = use_environment_credentials,
                .use_insecure_imds_request = use_insecure_imds_request,
                .role_arn = role_arn,
                .role_session_name = role_session_name,
                .external_id = external_id,
                .sts_endpoint_override = sts_http.getUrl(),
                .forbid_implicit_credentials = false,
            }
        );

        ASSERT_TRUE(client);

        DB::ReadSettings read_settings;
        DB::S3::S3RequestSettings request_settings;
        request_settings[DB::S3RequestSetting::max_single_read_retries] = max_single_read_retries;
        DB::ReadBufferFromS3 read_buffer(
            client,
            uri.bucket,
            uri.key,
            version_id,
            request_settings,
            read_settings
        );

        std::string content;
        DB::readStringUntilEOF(content, read_buffer);

    };

    {
        SCOPED_TRACE("With role arn and role session name set");

        std::string role_arn = "arn::role/my_role";
        std::string role_session_name = "session_name";

        read_from_s3(role_arn, role_session_name);

        validateCredential(getCredentialString(http.getLastRequestHeader()), "s3", role_access_key, region);

        ASSERT_TRUE(sts_http.hasLastRequest());
        validateCredential(getCredentialString(sts_http.getLastRequestHeader()), "sts", access_key_id, region);
        validateAssumeRoleQueryParams(sts_http.getLastQueryParams(), role_arn, role_session_name);
    }

    {
        SCOPED_TRACE("With no role arn set");

        sts_http.resetLastRequest();

        read_from_s3("", "");

        validateCredential(getCredentialString(http.getLastRequestHeader()), "s3", access_key_id, region);
        ASSERT_FALSE(sts_http.hasLastRequest());
    }

    {
        SCOPED_TRACE("With role arn set and no role session name");

        sts_http.resetLastRequest();

        std::string role_arn = "arn::role/my_role";

        read_from_s3(role_arn, "");

        validateCredential(getCredentialString(http.getLastRequestHeader()), "s3", role_access_key, region);

        ASSERT_TRUE(sts_http.hasLastRequest());
        validateCredential(getCredentialString(sts_http.getLastRequestHeader()), "sts", access_key_id, region);
        validateAssumeRoleQueryParams(sts_http.getLastQueryParams(), role_arn, "ClickHouseSession");
    }

    {
        SCOPED_TRACE("With role arn and external id set");

        sts_http.resetLastRequest();

        std::string role_arn = "arn::role/my_role";
        std::string role_session_name = "session_name";
        std::string external_id = "my_external_id";

        read_from_s3(role_arn, role_session_name, external_id);

        validateCredential(getCredentialString(http.getLastRequestHeader()), "s3", role_access_key, region);

        ASSERT_TRUE(sts_http.hasLastRequest());
        validateCredential(getCredentialString(sts_http.getLastRequestHeader()), "sts", access_key_id, region);
        validateAssumeRoleQueryParams(sts_http.getLastQueryParams(), role_arn, role_session_name, external_id);
    }
}

static DB::S3::PocoHTTPClientConfiguration createAssumeRoleClientConfiguration(
    const DB::RemoteHostFilter & remote_host_filter, const String & region)
{
    DB::S3::PocoHTTPClientConfiguration client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
        region,
        remote_host_filter,
        /* s3_max_redirects = */ 100,
        DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = 0},
        /* s3_slow_all_threads_after_network_error = */ true,
        /* s3_slow_all_threads_after_retryable_error = */ true,
        /* enable_s3_requests_logging = */ false,
        /* group = */ DB::HTTPConnectionGroupType::STORAGE,
        /* opt_disk_name = */ {},
        /* request_throttler = */ {},
        "http");
    /// `ClientFactory::create` normally sets the region that the requests are signed for. These tests bypass it.
    client_configuration.region = region;
    return client_configuration;
}

TEST(IOTestAwsS3Client, AssumeRoleWithSessionPolicy)
{
    static constexpr std::string_view role_access_key = "role_access_key";
    static constexpr std::string_view role_secret_key = "role_secret_key";

    TestPocoHTTPStsServer sts_http(std::string{role_access_key}, std::string{role_secret_key});

    const String region = "eu-west-1";
    const String access_key_id = "ACCESS_KEY_ID";

    DB::RemoteHostFilter remote_host_filter;
    auto client_configuration = createAssumeRoleClientConfiguration(remote_host_filter, region);
    auto credentials_provider = std::make_shared<DB::AWS::StaticCredentialsProvider>(access_key_id, "SECRET_ACCESS_KEY");
    auto client = DB::S3::AWSAssumeRoleClient::create(credentials_provider, client_configuration, sts_http.getUrl());
    ASSERT_TRUE(client);

    const std::string role_arn = "arn::role/my_role";
    const std::string role_session_name = "session_name";
    const std::string policy
        = R"({"Version":"2012-10-17","Statement":[{"Effect":"Allow","Action":"s3:GetObject","Resource":"arn:aws:s3:::bucket/table/*"}]})";

    auto outcome = client->assumeRole(
        DB::S3::AssumeRoleRequest(role_arn, role_session_name, /*external_id*/ "", policy, /*web_identity_token*/ std::nullopt));
    ASSERT_TRUE(outcome.has_value()) << outcome.error().message;

    ASSERT_TRUE(sts_http.hasLastRequest());
    validateCredential(getCredentialString(sts_http.getLastRequestHeader()), "sts", access_key_id, region);
    validateAssumeRoleQueryParams(sts_http.getLastQueryParams(), role_arn, role_session_name, "", policy);

    const auto & result = *outcome;
    ASSERT_EQ(result.getAccessKeyID(), role_access_key);
    ASSERT_EQ(std::string_view(result.getSecretAccessKey()), role_secret_key);
    ASSERT_EQ(std::string_view(result.getSessionToken()), "session_token");
    /// 2030-01-01 00:00:00 UTC
    ASSERT_EQ(result.getExpiration(), DB::AWS::TimePoint(std::chrono::seconds(1893456000)));
}

TEST(IOTestAwsS3Client, AssumeRoleUsesStsEndpointFromEnvironment)
{
    static constexpr std::string_view role_access_key = "assume_role_env_access_key";
    static constexpr std::string_view role_secret_key = "assume_role_env_secret_key";

    TestPocoHTTPStsServer sts_http(std::string{role_access_key}, std::string{role_secret_key});

    ScopedEnvVarForAwsS3ClientTests sts_endpoint_env("AWS_ENDPOINT_URL_STS", sts_http.getUrl());
    /// Only the STS-specific variable is honored. On-prem setups point the global one at MinIO.
    ScopedEnvVarForAwsS3ClientTests global_endpoint_env("AWS_ENDPOINT_URL", "http://localhost:1234");

    const String region = "eu-west-1";
    const String access_key_id = "ACCESS_KEY_ID";
    const String secret_access_key = "SECRET_ACCESS_KEY";
    const std::string role_session_name = "session_name";

    DB::RemoteHostFilter remote_host_filter;
    auto client_configuration = createAssumeRoleClientConfiguration(remote_host_filter, region);
    auto credentials_provider = std::make_shared<DB::AWS::StaticCredentialsProvider>(access_key_id, secret_access_key);

    {
        SCOPED_TRACE("AssumeRole client without an explicit endpoint, as credential vending creates it");

        auto client = DB::S3::AWSAssumeRoleClient::create(credentials_provider, client_configuration);
        ASSERT_TRUE(client);
        ASSERT_EQ(client->getEndpoint(), sts_http.getUrl());

        const std::string role_arn = "arn::role/my_role";
        auto outcome = client->assumeRole(
            DB::S3::AssumeRoleRequest(role_arn, role_session_name, /*external_id*/ "", /*policy*/ "", /*web_identity_token*/ std::nullopt));
        ASSERT_TRUE(outcome.has_value()) << outcome.error().message;
        ASSERT_EQ(outcome->getAccessKeyID(), role_access_key);
        ASSERT_EQ(std::string_view(outcome->getSecretAccessKey()), role_secret_key);

        ASSERT_TRUE(sts_http.hasLastRequest());
        validateCredential(getCredentialString(sts_http.getLastRequestHeader()), "sts", access_key_id, region);
        validateAssumeRoleQueryParams(sts_http.getLastQueryParams(), role_arn, role_session_name);
    }

    {
        SCOPED_TRACE("Credentials provider of an S3 client with role_arn");

        sts_http.resetLastRequest();

        /// A role ARN that no other test uses, so `CredentialsProviderCache` cannot return another test's provider.
        const std::string role_arn = "arn:aws:iam::123456789012:role/clickhouse_assume_role_sts_endpoint_from_environment";
        auto provider = DB::S3::getCredentialsProvider(
            client_configuration,
            DB::AWS::Credentials(access_key_id, secret_access_key),
            DB::S3::CredentialsConfiguration{
                .role_arn = role_arn,
                .role_session_name = role_session_name,
                .forbid_implicit_credentials = false,
            });
        ASSERT_TRUE(provider);

        const auto credentials = provider->getCredentials();
        ASSERT_EQ(credentials.access_key_id, role_access_key);
        ASSERT_EQ(std::string_view(credentials.secret_access_key), role_secret_key);

        ASSERT_TRUE(sts_http.hasLastRequest());
        validateAssumeRoleQueryParams(sts_http.getLastQueryParams(), role_arn, role_session_name);
    }

    {
        SCOPED_TRACE("An explicit endpoint wins over the environment variable");

        sts_http.resetLastRequest();
        ScopedEnvVarForAwsS3ClientTests unreachable_sts_endpoint_env("AWS_ENDPOINT_URL_STS", "http://127.0.0.1:1");

        auto client = DB::S3::AWSAssumeRoleClient::create(credentials_provider, client_configuration, sts_http.getUrl());
        ASSERT_TRUE(client);
        ASSERT_EQ(client->getEndpoint(), sts_http.getUrl());

        auto outcome = client->assumeRole(DB::S3::AssumeRoleRequest(
            "arn::role/my_role", role_session_name, /*external_id*/ "", /*policy*/ "", /*web_identity_token*/ std::nullopt));
        ASSERT_TRUE(outcome.has_value()) << outcome.error().message;
        ASSERT_TRUE(sts_http.hasLastRequest());
    }
}

TEST(IOTestAwsS3Client, AssumeRoleDefaultStsEndpointWithoutEnvironment)
{
    ScopedEnvVarForAwsS3ClientTests sts_endpoint_env("AWS_ENDPOINT_URL_STS", "");
    ScopedEnvVarForAwsS3ClientTests global_endpoint_env("AWS_ENDPOINT_URL", "http://localhost:1234");

    DB::RemoteHostFilter remote_host_filter;
    auto client_configuration = createAssumeRoleClientConfiguration(remote_host_filter, "eu-west-1");
    auto credentials_provider = std::make_shared<DB::AWS::StaticCredentialsProvider>("ACCESS_KEY_ID", "SECRET_ACCESS_KEY");

    auto client = DB::S3::AWSAssumeRoleClient::create(credentials_provider, client_configuration);
    ASSERT_TRUE(client);
    EXPECT_EQ(client->getEndpoint(), "http://sts.eu-west-1.amazonaws.com");
}

TEST(IOTestAwsS3Client, ClientCacheRegistryGetOrCreateCacheForKey)
{
    auto & registry = DB::S3::ClientCacheRegistry::instance();

    std::shared_ptr<DB::S3::ClientCache> cache_ab1 = registry.getOrCreateCacheForKey("endpoint1", "bucket1");
    std::shared_ptr<DB::S3::ClientCache> cache_ab2 = registry.getOrCreateCacheForKey("endpoint1", "bucket1");
    EXPECT_EQ(cache_ab1.get(), cache_ab2.get()) << "Same (endpoint, bucket) should return the same cache";

    std::shared_ptr<DB::S3::ClientCache> cache_b1 = registry.getOrCreateCacheForKey("endpoint1", "bucket2");
    EXPECT_NE(cache_ab1.get(), cache_b1.get()) << "Different bucket should return different cache";

    std::shared_ptr<DB::S3::ClientCache> cache_e2 = registry.getOrCreateCacheForKey("endpoint2", "bucket1");
    EXPECT_NE(cache_ab1.get(), cache_e2.get()) << "Different endpoint should return different cache";

    auto cache_concat1 = registry.getOrCreateCacheForKey("ab", "c");
    auto cache_concat2 = registry.getOrCreateCacheForKey("a", "bc");
    EXPECT_NE(cache_concat1.get(), cache_concat2.get())
        << "Pairs with identical concatenation but different boundary must not share a cache";
}

TEST(IOTestAwsS3Client, ClientSharesCacheWithClone)
{
    DB::RemoteHostFilter remote_host_filter;
    DB::S3::URI uri("https://s3.eu-central-1.amazonaws.com/my-bucket/key");
    DB::S3::PocoHTTPClientConfiguration client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
        "eu-central-1",
        remote_host_filter,
        10,
        DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = 0},
        true,
        true,
        false,
        DB::HTTPConnectionGroupType::STORAGE,
        {},
        {},
        "https");
    client_configuration.endpoint_override = uri.endpoint;

    DB::S3::ClientSettings client_settings{
        .use_virtual_addressing = uri.is_virtual_hosted_style,
        .gcs_issue_compose_request = false,
        .is_s3express_bucket = false,
    };

    auto shared_cache = DB::S3::ClientCacheRegistry::instance().getOrCreateCacheForKey(uri.endpoint, uri.bucket);
    std::unique_ptr<DB::S3::Client> client = DB::S3::ClientFactory::instance().create(
        client_configuration,
        client_settings,
        "access",
        "secret",
        "",
        {},
        {},
        DB::S3::CredentialsConfiguration{.use_environment_credentials = false, .use_insecure_imds_request = false},
        "",
        shared_cache);

    ASSERT_TRUE(client);
    std::unique_ptr<DB::S3::Client> clone = client->clone();
    ASSERT_TRUE(clone);

    EXPECT_EQ(client->getRawCache(), shared_cache.get()) << "Client should use the shared cache";
    EXPECT_EQ(clone->getRawCache(), client->getRawCache()) << "Clone should share the same cache as original";
}

TEST(IOTestAwsS3Client, ClientCacheRegistryRefcount)
{
    /// Verify ClientCacheRegistry refcounting directly via the test-only refcount accessor.
    /// We can't go through Client construction/destruction because Client::~Client catches
    /// and logs exceptions from unregisterClient, so a refcount bug would be invisible;
    /// and we can't probe via the throwing path (the entry was already removed) because in
    /// debug/sanitizer builds LOGICAL_ERROR aborts the process instead of throwing.
    auto & registry = DB::S3::ClientCacheRegistry::instance();
    auto shared_cache = registry.getOrCreateCacheForKey(
        "https://s3.us-east-1.amazonaws.com",
        "test-refcount-bucket");

    ASSERT_EQ(registry.getClientRefcountForTesting(shared_cache.get()), 0u);

    registry.registerClient(shared_cache);
    EXPECT_EQ(registry.getClientRefcountForTesting(shared_cache.get()), 1u);

    /// Second registration of the same cache must bump the refcount, not silently no-op.
    registry.registerClient(shared_cache);
    EXPECT_EQ(registry.getClientRefcountForTesting(shared_cache.get()), 2u);

    registry.unregisterClient(shared_cache.get());
    EXPECT_EQ(registry.getClientRefcountForTesting(shared_cache.get()), 1u);

    registry.unregisterClient(shared_cache.get());
    EXPECT_EQ(registry.getClientRefcountForTesting(shared_cache.get()), 0u);
}

/// The configuration keeps a reference to the filter, so the caller owns it.
static DB::S3::PocoHTTPClientConfiguration createWebIdentityClientConfiguration(const DB::RemoteHostFilter & remote_host_filter)
{
    return DB::S3::ClientFactory::instance().createClientConfiguration(
        "eu-west-1",
        remote_host_filter,
        /* s3_max_redirects = */ 100,
        DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = 0},
        /* s3_slow_all_threads_after_network_error = */ true,
        /* s3_slow_all_threads_after_retryable_error = */ true,
        /* enable_s3_requests_logging = */ false,
        /* group = */ DB::HTTPConnectionGroupType::STORAGE,
        /* opt_disk_name = */ {},
        /* request_throttler = */ {});
}

TEST(IOTestAwsS3Client, StsCredentialsClientEndpoint)
{
    /// Without an override the endpoint is derived from the region, including the suffix of the partition.
    EXPECT_EQ(DB::S3::getSTSEndpointForRegion("eu-west-1"), "https://sts.eu-west-1.amazonaws.com");
    EXPECT_EQ(DB::S3::getSTSEndpointForRegion("cn-north-1"), "https://sts.cn-north-1.amazonaws.com.cn");
    EXPECT_EQ(DB::S3::getSTSEndpointForRegion("eusc-de-east-1"), "https://sts.eusc-de-east-1.amazonaws.eu");

    /// The same as the provider of the web identity credentials sees it. The token file is only read on the first
    /// request, which this test does not make.
    static const DB::RemoteHostFilter remote_host_filter;
    const auto endpoint_for = [](const std::string & region, const std::string & endpoint_override = "")
    {
        ScopedEnvVarForAwsS3ClientTests sts_endpoint_env("AWS_ENDPOINT_URL_STS", endpoint_override);
        auto configuration = createWebIdentityClientConfiguration(remote_host_filter);
        DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider provider(
            configuration,
            /* expiration_window_seconds_ = */ 120,
            "arn:aws:iam::123456789012:role/clickhouse_sts_endpoint_role",
            "/tmp/clickhouse_web_identity_token_for_gtest_sts_endpoint",
            "session",
            region,
            /* sts_region_is_from_s3_client = */ false);
        return provider.getStsEndpoint();
    };

    EXPECT_EQ(endpoint_for("eu-west-1"), "https://sts.eu-west-1.amazonaws.com");
    EXPECT_EQ(endpoint_for("cn-north-1"), "https://sts.cn-north-1.amazonaws.com.cn");
    EXPECT_EQ(endpoint_for("eusc-de-east-1"), "https://sts.eusc-de-east-1.amazonaws.eu");
    /// An explicit override wins over the derived endpoint.
    EXPECT_EQ(endpoint_for("eusc-de-east-1", "http://localhost:1234"), "http://localhost:1234");
}

TEST(IOTestAwsS3Client, WebIdentityUsesStsEndpointFromEnvironment)
{
    static constexpr std::string_view role_access_key = "web_identity_access_key";
    static constexpr std::string_view role_secret_key = "web_identity_secret_key";
    static constexpr std::string_view role_arn = "arn:aws:iam::123456789012:role/clickhouse_web_identity_sts_endpoint";
    static constexpr std::string_view token = "web-identity-token-for-gtest";

    /// A fake STS server that answers every request with the keys above.
    TestPocoHTTPStsServer sts_http(std::string{role_access_key}, std::string{role_secret_key});

    const std::string token_file = std::filesystem::temp_directory_path() / "clickhouse_web_identity_token_for_gtest";
    {
        std::ofstream out(token_file);
        out << token;
    }
    SCOPE_EXIT({ std::filesystem::remove(token_file); });

    ScopedEnvVarForAwsS3ClientTests role_env("AWS_ROLE_ARN", std::string{role_arn});
    ScopedEnvVarForAwsS3ClientTests token_env("AWS_WEB_IDENTITY_TOKEN_FILE", token_file);
    /// Point the STS endpoint override at the fake server.
    ScopedEnvVarForAwsS3ClientTests sts_endpoint_env("AWS_ENDPOINT_URL_STS", sts_http.getUrl());

    DB::RemoteHostFilter remote_host_filter;
    auto client_configuration = createWebIdentityClientConfiguration(remote_host_filter);

    auto provider = DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::create(
        client_configuration, /* expiration_window_seconds = */ 120, /* role_arn = */ {});
    ASSERT_TRUE(provider);

    /// Getting the fake keys back proves the request went to the fake server and not to AWS.
    const auto credentials = provider->getCredentials();
    ASSERT_EQ(credentials.access_key_id, role_access_key);
    ASSERT_EQ(std::string_view(credentials.secret_access_key), role_secret_key);

    /// The request carries the web identity action, role, and token.
    ASSERT_TRUE(sts_http.hasLastRequest());
    for (const auto & [param, value] : sts_http.getLastQueryParams())
    {
        if (param == "Action")
            ASSERT_EQ(value, "AssumeRoleWithWebIdentity");
        else if (param == "RoleArn")
            ASSERT_EQ(value, role_arn);
        else if (param == "WebIdentityToken")
            ASSERT_EQ(value, token);
    }
}

TEST(IOTestAwsS3Client, WebIdentityIgnoresGlobalEndpointFromEnvironment)
{
    /// The token file is only read on the first request, which this test does not make.
    ScopedEnvVarForAwsS3ClientTests role_env("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/clickhouse_web_identity_global_endpoint");
    ScopedEnvVarForAwsS3ClientTests token_env("AWS_WEB_IDENTITY_TOKEN_FILE", "/tmp/clickhouse_web_identity_token_for_gtest_global_endpoint");
    /// Only the STS-specific variable is honored. On-prem setups point the global one at MinIO.
    ScopedEnvVarForAwsS3ClientTests global_endpoint_env("AWS_ENDPOINT_URL", "http://localhost:1234");
    unsetEnvironmentVariable("AWS_ENDPOINT_URL_STS");

    DB::RemoteHostFilter remote_host_filter;
    auto client_configuration = createWebIdentityClientConfiguration(remote_host_filter);

    /// The provider writes the resolved endpoint into the configuration, so no request is needed.
    auto provider = DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::create(
        client_configuration, /* expiration_window_seconds = */ 120, /* role_arn = */ {});
    ASSERT_TRUE(provider);

    EXPECT_TRUE(client_configuration.endpoint_override.empty());
}

TEST(IOTestAwsS3Client, WebIdentityConfiguredFromEnvironment)
{
    ScopedEnvVarForAwsS3ClientTests role_env("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/clickhouse_unit_test_role");
    ScopedEnvVarForAwsS3ClientTests token_env("AWS_WEB_IDENTITY_TOKEN_FILE", "/tmp/clickhouse_web_identity_token_path_for_gtest");

    EXPECT_TRUE(DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::isWebIdentityConfigured({}));
}

TEST(IOTestAwsS3Client, WebIdentityConfiguredFromKmsRoleOverrideAndTokenFile)
{
    ScopedEnvVarForAwsS3ClientTests role_env("AWS_ROLE_ARN", "");
    ScopedEnvVarForAwsS3ClientTests token_env("AWS_WEB_IDENTITY_TOKEN_FILE", "/tmp/clickhouse_web_identity_token_path_for_gtest_override");

    EXPECT_TRUE(DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::isWebIdentityConfigured(
        "arn:aws:iam::123456789012:role/from_kms_role_arn_override"));
}

TEST(IOTestAwsS3Client, WebIdentityStsRegionFallsBackToClientRegion)
{
    using Provider = DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider;

    /// AWS_DEFAULT_REGION / profile region wins when set.
    EXPECT_EQ(Provider::resolveStsRegion("us-east-2", "eu-central-1"), "us-east-2");
    /// Otherwise STS follows the S3 client's region (bucket URL / endpoint).
    EXPECT_EQ(Provider::resolveStsRegion("", "eu-central-1"), "eu-central-1");
    EXPECT_EQ(Provider::resolveStsRegion("", "ap-southeast-1"), "ap-southeast-1");
    /// No region anywhere keeps the historical default.
    EXPECT_EQ(Provider::resolveStsRegion("", ""), "us-east-1");
    /// So does an S3 endpoint without a region: there is no `aws-global` STS endpoint.
    EXPECT_EQ(Provider::resolveStsRegion("", "aws-global"), "us-east-1");

    /// Regions of other partitions are regions as well.
    EXPECT_EQ(Provider::resolveStsRegion("", "cn-northwest-1"), "cn-northwest-1");
    EXPECT_EQ(Provider::resolveStsRegion("", "us-gov-west-1"), "us-gov-west-1");
    EXPECT_EQ(Provider::resolveStsRegion("", "eusc-de-east-1"), "eusc-de-east-1");

    /// What an S3 client has as its region is a part of the host name for some endpoints,
    /// such as `s3-accelerate.amazonaws.com` and `s3-external-1.amazonaws.com`. There is no STS in such a region.
    EXPECT_EQ(Provider::resolveStsRegion("", "accelerate"), "us-east-1");
    EXPECT_EQ(Provider::resolveStsRegion("", "external-1"), "us-east-1");

    /// And it is any string if it comes from the `region` setting. The STS region is a part of the host name
    /// which the web identity token is sent to, so only a string in the form of a region name gets there.
    EXPECT_EQ(Provider::resolveStsRegion("", "auto"), "us-east-1");
    EXPECT_EQ(Provider::resolveStsRegion("", "EU-WEST-1"), "us-east-1");
    EXPECT_EQ(Provider::resolveStsRegion("", "eu-west-1.example.org"), "us-east-1");
    EXPECT_EQ(Provider::resolveStsRegion("", "example.org/eu-west-1"), "us-east-1");
    EXPECT_EQ(Provider::resolveStsRegion("", "eu-west-1@example.org"), "us-east-1");
    EXPECT_EQ(Provider::resolveStsRegion("", "example.org:8443/#eu-west-1"), "us-east-1");
    EXPECT_EQ(Provider::resolveStsRegion("", "eu-west-1\n"), "us-east-1");
}

TEST(IOTestAwsS3Client, WebIdentityStsClientUsesClientRegion)
{
    /// The provider is cached per process, so use a new role each time to make the constructor run.
    static int run = 0;
    ++run;
    /// The token file is only read on the first request, which this test does not make.
    ScopedEnvVarForAwsS3ClientTests role_env(
        "AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/clickhouse_web_identity_sts_region_" + std::to_string(run));
    ScopedEnvVarForAwsS3ClientTests token_env("AWS_WEB_IDENTITY_TOKEN_FILE", "/tmp/clickhouse_web_identity_token_for_gtest_sts_region");
    ScopedEnvVarForAwsS3ClientTests region_env("AWS_DEFAULT_REGION", "");

    DB::RemoteHostFilter remote_host_filter;
    /// Built for `eu-west-1`, the way `S3CredentialsProviderChain` builds it for the region of the S3 client.
    auto client_configuration = createWebIdentityClientConfiguration(remote_host_filter);

    auto provider = DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider::create(
        client_configuration, /* expiration_window_seconds = */ 120, /* role_arn = */ {});
    ASSERT_TRUE(provider);

    /// The provider writes the resolved region into the configuration its STS client is built from.
    EXPECT_EQ(std::string_view(client_configuration.region), "eu-west-1");
}

TEST(IOTestAwsS3Client, WebIdentityStsRegionFollowsS3RegionThroughCredentialsChain)
{
    ScopedEnvVarForAwsS3ClientTests role_env("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/clickhouse_web_identity_sts_region_chain");
    ScopedEnvVarForAwsS3ClientTests token_env("AWS_WEB_IDENTITY_TOKEN_FILE", "/tmp/clickhouse_web_identity_token_for_gtest_sts_region_chain");
    ScopedEnvVarForAwsS3ClientTests region_env("AWS_DEFAULT_REGION", "");
    /// Keep the EC2 metadata provider out of the chain.
    ScopedEnvVarForAwsS3ClientTests imds_env("AWS_EC2_METADATA_DISABLED", "true");

    DB::RemoteHostFilter remote_host_filter;
    const auto web_identity_provider_for = [&](const std::string & s3_region)
    {
        auto client_configuration = createWebIdentityClientConfiguration(remote_host_filter);

        DB::S3::S3CredentialsProviderChain chain(
            client_configuration,
            DB::AWS::Credentials(),
            DB::S3::CredentialsConfiguration{
                .use_environment_credentials = true,
                .forbid_implicit_credentials = false,
                /// What `ClientFactory::create` passes for an S3 client: its region after `updateSchemeAndRegion`.
                .s3_client_region = s3_region});
        return chain.getProviders().at(0);
    };

    /// Providers are cached by STS region, so S3 clients share one only when they resolve to the same STS region.
    const auto eu_west = web_identity_provider_for("eu-west-1");
    EXPECT_EQ(eu_west, web_identity_provider_for("eu-west-1"));
    EXPECT_NE(eu_west, web_identity_provider_for("eu-central-1"));
    /// An S3 endpoint without a region keeps the default STS region.
    EXPECT_EQ(web_identity_provider_for("aws-global"), web_identity_provider_for("us-east-1"));
    /// So does an S3 client with a string that is not a region name instead of the region.
    EXPECT_EQ(web_identity_provider_for("accelerate"), web_identity_provider_for("us-east-1"));
    EXPECT_EQ(web_identity_provider_for("example.org/eu-west-1"), web_identity_provider_for("us-east-1"));
}

/// Everything is allowed if the list is empty.
static void setAllowedHostsForWebIdentityStsTests(DB::RemoteHostFilter & remote_host_filter, const std::string & allowed_hosts)
{
    Poco::XML::DOMParser dom_parser;
    Poco::AutoPtr<Poco::XML::Document> document = dom_parser.parseString(
        allowed_hosts.empty()
            ? "<clickhouse></clickhouse>"
            : "<clickhouse><remote_url_allow_hosts>" + allowed_hosts + "</remote_url_allow_hosts></clickhouse>");
    Poco::AutoPtr<Poco::Util::XMLConfiguration> config = new Poco::Util::XMLConfiguration(document);
    remote_host_filter.setValuesFromConfig(*config);
}

/// The providers are cached per process and keep a pointer to the filter, so the filter lives as long as the process.
static DB::RemoteHostFilter & remoteHostFilterForWebIdentityStsTests(const std::string & allowed_hosts)
{
    static DB::RemoteHostFilter remote_host_filter;
    setAllowedHostsForWebIdentityStsTests(remote_host_filter, allowed_hosts);
    return remote_host_filter;
}

TEST(IOTestAwsS3Client, WebIdentityStsRegionOfClientIsUsedOnlyWhileItsEndpointIsAllowed)
{
    using Provider = DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider;

    /// The provider is cached per process, so use a new role each time to make the constructor run.
    static int run = 0;
    ++run;
    ScopedEnvVarForAwsS3ClientTests role_env(
        "AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/clickhouse_web_identity_sts_allowed_hosts_" + std::to_string(run));
    ScopedEnvVarForAwsS3ClientTests token_env("AWS_WEB_IDENTITY_TOKEN_FILE", "/tmp/clickhouse_web_identity_token_for_gtest_sts_allowed_hosts");
    ScopedEnvVarForAwsS3ClientTests region_env("AWS_DEFAULT_REGION", "");
    ScopedEnvVarForAwsS3ClientTests sts_endpoint_env("AWS_ENDPOINT_URL_STS", "");

    const auto set_allowed_hosts = [](const std::string & allowed_hosts) { remoteHostFilterForWebIdentityStsTests(allowed_hosts); };
    SCOPE_EXIT({ set_allowed_hosts(""); });

    /// Everything is allowed without `remote_url_allow_hosts`.
    auto & remote_host_filter = remoteHostFilterForWebIdentityStsTests("");

    /// Built for `eu-west-1`.
    auto client_configuration = createWebIdentityClientConfiguration(remote_host_filter);
    auto provider = std::dynamic_pointer_cast<Provider>(
        Provider::create(client_configuration, /* expiration_window_seconds = */ 120, /* role_arn = */ {}));
    ASSERT_TRUE(provider);
    EXPECT_EQ(provider->getStsEndpoint(), "https://sts.eu-west-1.amazonaws.com");

    /// The list has the hosts which the server accessed before the region of the S3 client was taken into account.
    /// It applies to the provider which already exists, and no request goes to a host which is not in the list.
    set_allowed_hosts("<host>s3.eu-west-1.amazonaws.com</host><host>sts.us-east-1.amazonaws.com</host>");
    EXPECT_EQ(provider->getStsEndpoint(), "https://sts.us-east-1.amazonaws.com");

    /// The same for a provider which is created with this list.
    ScopedEnvVarForAwsS3ClientTests another_role_env(
        "AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/clickhouse_web_identity_sts_allowed_hosts_another_" + std::to_string(run));
    auto another_client_configuration = createWebIdentityClientConfiguration(remote_host_filter);
    auto another_provider = std::dynamic_pointer_cast<Provider>(
        Provider::create(another_client_configuration, /* expiration_window_seconds = */ 120, /* role_arn = */ {}));
    ASSERT_TRUE(another_provider);
    EXPECT_NE(another_provider, provider);
    EXPECT_EQ(another_provider->getStsEndpoint(), "https://sts.us-east-1.amazonaws.com");

    /// The STS endpoint of the region of the S3 client is used again as soon as it is allowed.
    set_allowed_hosts(R"(<host>s3.eu-west-1.amazonaws.com</host><host_regexp>^sts\.[a-z0-9-]+\.amazonaws\.com$</host_regexp>)");
    EXPECT_EQ(provider->getStsEndpoint(), "https://sts.eu-west-1.amazonaws.com");
    EXPECT_EQ(another_provider->getStsEndpoint(), "https://sts.eu-west-1.amazonaws.com");
}

TEST(IOTestAwsS3Client, WebIdentityStsConfiguredRegionDoesNotDependOnAllowedHosts)
{
    using Provider = DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider;

    static int run = 0;
    ++run;
    ScopedEnvVarForAwsS3ClientTests role_env(
        "AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/clickhouse_web_identity_sts_configured_region_" + std::to_string(run));
    ScopedEnvVarForAwsS3ClientTests token_env("AWS_WEB_IDENTITY_TOKEN_FILE", "/tmp/clickhouse_web_identity_token_for_gtest_sts_configured_region");
    ScopedEnvVarForAwsS3ClientTests region_env("AWS_DEFAULT_REGION", "eu-central-1");
    ScopedEnvVarForAwsS3ClientTests sts_endpoint_env("AWS_ENDPOINT_URL_STS", "");

    SCOPE_EXIT({ remoteHostFilterForWebIdentityStsTests(""); });
    auto & remote_host_filter = remoteHostFilterForWebIdentityStsTests("<host>s3.eu-west-1.amazonaws.com</host>");

    /// The region from `AWS_DEFAULT_REGION` is set by the one who set `remote_url_allow_hosts`, and it is used as before.
    auto client_configuration = createWebIdentityClientConfiguration(remote_host_filter);
    auto provider = std::dynamic_pointer_cast<Provider>(
        Provider::create(client_configuration, /* expiration_window_seconds = */ 120, /* role_arn = */ {}));
    ASSERT_TRUE(provider);
    EXPECT_EQ(provider->getStsEndpoint(), "https://sts.eu-central-1.amazonaws.com");
}

TEST(IOTestAwsS3Client, WebIdentityStsProvidersAreNotSharedBetweenRemoteHostFilters)
{
    using Provider = DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider;

    /// The provider is cached per process, so use a new role each time to make the constructor run.
    static int run = 0;
    ++run;
    ScopedEnvVarForAwsS3ClientTests role_env(
        "AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/clickhouse_web_identity_sts_two_filters_" + std::to_string(run));
    ScopedEnvVarForAwsS3ClientTests token_env("AWS_WEB_IDENTITY_TOKEN_FILE", "/tmp/clickhouse_web_identity_token_for_gtest_sts_two_filters");
    ScopedEnvVarForAwsS3ClientTests region_env("AWS_DEFAULT_REGION", "");
    ScopedEnvVarForAwsS3ClientTests sts_endpoint_env("AWS_ENDPOINT_URL_STS", "");

    /// The providers are cached per process and keep a pointer to the filter, so the filters live as long as the process.
    /// The first one allows everything, like the filter of the S3 client for Keeper snapshots, which is not the filter of the server.
    static DB::RemoteHostFilter unrestricted_filter;
    static DB::RemoteHostFilter restricted_filter;
    setAllowedHostsForWebIdentityStsTests(restricted_filter, "<host>s3.eu-west-1.amazonaws.com</host><host>sts.us-east-1.amazonaws.com</host>");

    const auto provider_for = [](const DB::RemoteHostFilter & remote_host_filter)
    {
        /// The same role, token file and region (`eu-west-1`) for every filter.
        auto client_configuration = createWebIdentityClientConfiguration(remote_host_filter);
        return std::dynamic_pointer_cast<Provider>(
            Provider::create(client_configuration, /* expiration_window_seconds = */ 120, /* role_arn = */ {}));
    };

    /// The provider for the unrestricted filter gets to the cache first.
    const auto unrestricted_provider = provider_for(unrestricted_filter);
    ASSERT_TRUE(unrestricted_provider);
    EXPECT_EQ(unrestricted_provider->getStsEndpoint(), "https://sts.eu-west-1.amazonaws.com");

    /// An S3 client with the restricted filter does not get it, and its provider checks the restricted filter.
    const auto restricted_provider = provider_for(restricted_filter);
    ASSERT_TRUE(restricted_provider);
    EXPECT_NE(restricted_provider, unrestricted_provider);
    EXPECT_EQ(restricted_provider->getStsEndpoint(), "https://sts.us-east-1.amazonaws.com");
    EXPECT_EQ(unrestricted_provider->getStsEndpoint(), "https://sts.eu-west-1.amazonaws.com");

    /// S3 clients with the same filter share a provider, as before.
    EXPECT_EQ(provider_for(restricted_filter), restricted_provider);
    EXPECT_EQ(provider_for(unrestricted_filter), unrestricted_provider);
}

TEST(IOTestAwsS3Client, WebIdentityStsRegionIsTheRegionOfS3Client)
{
    using Provider = DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider;

    ScopedEnvVarForAwsS3ClientTests role_env("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/clickhouse_web_identity_sts_region_of_s3_client");
    /// An S3 client asks its credentials providers for credentials when it is created. The token file does not exist,
    /// so the web identity provider stops before it sends a request to STS.
    ScopedEnvVarForAwsS3ClientTests token_env("AWS_WEB_IDENTITY_TOKEN_FILE", "/nonexistent/clickhouse_web_identity_token_for_gtest_sts_region_of_s3_client");
    ScopedEnvVarForAwsS3ClientTests region_env("AWS_DEFAULT_REGION", "");
    ScopedEnvVarForAwsS3ClientTests sts_endpoint_env("AWS_ENDPOINT_URL_STS", "");
    /// Keep the providers which send requests, the EC2 metadata and the ECS ones, out of the chain.
    ScopedEnvVarForAwsS3ClientTests imds_env("AWS_EC2_METADATA_DISABLED", "true");
    ScopedEnvVarForAwsS3ClientTests ecs_relative_uri_env("AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", "");
    ScopedEnvVarForAwsS3ClientTests ecs_full_uri_env("AWS_CONTAINER_CREDENTIALS_FULL_URI", "");
    /// A new client configuration takes its region from `AWS_REGION`. An S3 client replaces it
    /// with the region from the `region` setting or from the endpoint, so STS is never called there.
    ScopedEnvVarForAwsS3ClientTests default_region_env("AWS_REGION", "ap-southeast-2");

    auto & remote_host_filter = remoteHostFilterForWebIdentityStsTests("");

    const auto sts_endpoint_of_s3_client = [&](const std::string & region_setting, const std::string & url) -> std::string
    {
        DB::S3::URI uri(url);
        auto client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
            region_setting,
            remote_host_filter,
            /* s3_max_redirects = */ 100,
            DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = 0},
            /* s3_slow_all_threads_after_network_error = */ true,
            /* s3_slow_all_threads_after_retryable_error = */ true,
            /* enable_s3_requests_logging = */ false,
            /* group = */ DB::HTTPConnectionGroupType::STORAGE,
            /* opt_disk_name = */ {},
            /* request_throttler = */ {});
        client_configuration.endpoint_override = uri.endpoint;

        std::shared_ptr<DB::S3::Client> client = DB::S3::ClientFactory::instance().create(
            client_configuration,
            DB::S3::ClientSettings{
                .use_virtual_addressing = uri.is_virtual_hosted_style,
                .gcs_issue_compose_request = false,
                .is_s3express_bucket = false,
            },
            /* access_key_id = */ "",
            /* secret_access_key = */ "",
            /* server_side_encryption_customer_key_base64 = */ "",
            {},
            {},
            DB::S3::CredentialsConfiguration{.use_environment_credentials = true, .forbid_implicit_credentials = false});

        auto chain = std::dynamic_pointer_cast<DB::S3::S3CredentialsProviderChain>(client->getCredentialsProviderForTesting());
        if (!chain)
            return "the S3 client has no credentials provider chain";
        auto provider = std::dynamic_pointer_cast<Provider>(chain->getProviders().at(0));
        if (!provider)
            return "the first provider of the chain is not the web identity one";
        return std::string(std::string_view(provider->getStsEndpoint()));
    };

    /// The region from the endpoint.
    EXPECT_EQ(sts_endpoint_of_s3_client("", "https://s3.eu-west-1.amazonaws.com/bucket/key"), "https://sts.eu-west-1.amazonaws.com");
    /// The region from the `region` setting.
    EXPECT_EQ(sts_endpoint_of_s3_client("eu-central-1", "https://storage.example.org/bucket/key"), "https://sts.eu-central-1.amazonaws.com");
    /// No region in the endpoint, and no `region` setting.
    EXPECT_EQ(sts_endpoint_of_s3_client("", "https://storage.example.org/bucket/key"), "https://sts.us-east-1.amazonaws.com");
}

TEST(IOTestAwsS3Client, WebIdentityStsRegionIsNotTakenFromOtherUsersOfCredentialsChain)
{
    using Provider = DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider;

    /// The token file is only read on the first request, which this test does not make.
    ScopedEnvVarForAwsS3ClientTests role_env("AWS_ROLE_ARN", "arn:aws:iam::123456789012:role/clickhouse_web_identity_sts_region_of_other_users");
    ScopedEnvVarForAwsS3ClientTests token_env("AWS_WEB_IDENTITY_TOKEN_FILE", "/tmp/clickhouse_web_identity_token_for_gtest_sts_region_of_other_users");
    ScopedEnvVarForAwsS3ClientTests region_env("AWS_DEFAULT_REGION", "");
    ScopedEnvVarForAwsS3ClientTests sts_endpoint_env("AWS_ENDPOINT_URL_STS", "");
    /// Keep the EC2 metadata provider out of the chain.
    ScopedEnvVarForAwsS3ClientTests imds_env("AWS_EC2_METADATA_DISABLED", "true");
    /// A new client configuration takes its region from `AWS_REGION`.
    ScopedEnvVarForAwsS3ClientTests default_region_env("AWS_REGION", "ap-southeast-2");

    auto & remote_host_filter = remoteHostFilterForWebIdentityStsTests("");

    /// The way the Glue and S3 Tables catalogs and `AWS_MSK_IAM` for Kafka build the configuration for the credentials chain:
    /// their region (`eu-west-1`) is only in `force_region`, and `region` is the one from the environment.
    auto client_configuration = createWebIdentityClientConfiguration(remote_host_filter);
    ASSERT_EQ(std::string_view(client_configuration.region), "ap-southeast-2");

    DB::S3::S3CredentialsProviderChain chain(
        client_configuration,
        DB::AWS::Credentials(),
        DB::S3::CredentialsConfiguration{.use_environment_credentials = true, .forbid_implicit_credentials = false});
    auto provider = std::dynamic_pointer_cast<Provider>(chain.getProviders().at(0));
    ASSERT_TRUE(provider);

    /// Neither of the two is the region of an S3 client, so STS is called in `us-east-1`, as before.
    EXPECT_EQ(provider->getStsEndpoint(), "https://sts.us-east-1.amazonaws.com");
}

TEST(IOTestAwsS3Client, HttpResponseCodeToString)
{
    EXPECT_EQ(DB::S3::httpResponseCodeToString(200), "200");
    EXPECT_EQ(DB::S3::httpResponseCodeToString(404), "404");

    /// Zero is the status when there was no response at all: it must not be printed as a number.
    /// The same for a negative value.
    EXPECT_EQ(DB::S3::httpResponseCodeToString(0), "none (no response from the server)");
    EXPECT_EQ(DB::S3::httpResponseCodeToString(-1), "none (no response from the server)");
}

TEST(IOTestAwsS3Client, WrongSigningRegionBadRequest)
{
    {
        SCOPED_TRACE("400 with non-empty x-amz-bucket-region");
        Poco::Net::HTTPResponse response;
        response.setStatus(Poco::Net::HTTPResponse::HTTP_BAD_REQUEST);
        response.set("x-amz-bucket-region", "us-west-2");
        EXPECT_TRUE(DB::S3::isS3WrongSigningRegionBadRequest(400, response));
    }
    {
        SCOPED_TRACE("2xx with header");
        Poco::Net::HTTPResponse response;
        response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
        response.set("x-amz-bucket-region", "eu-central-1");
        EXPECT_FALSE(DB::S3::isS3WrongSigningRegionBadRequest(200, response));
    }
    {
        SCOPED_TRACE("400 without header");
        Poco::Net::HTTPResponse response;
        response.setStatus(Poco::Net::HTTPResponse::HTTP_BAD_REQUEST);
        EXPECT_FALSE(DB::S3::isS3WrongSigningRegionBadRequest(400, response));
    }
    {
        SCOPED_TRACE("400 with empty x-amz-bucket-region");
        Poco::Net::HTTPResponse response;
        response.setStatus(Poco::Net::HTTPResponse::HTTP_BAD_REQUEST);
        response.set("x-amz-bucket-region", "");
        EXPECT_FALSE(DB::S3::isS3WrongSigningRegionBadRequest(400, response));
    }
    {
        SCOPED_TRACE("404 with header");
        Poco::Net::HTTPResponse response;
        response.setStatus(Poco::Net::HTTPResponse::HTTP_NOT_FOUND);
        response.set("x-amz-bucket-region", "ap-south-1");
        EXPECT_FALSE(DB::S3::isS3WrongSigningRegionBadRequest(404, response));
    }
}

namespace
{

/// Answers `HeadBucket` with region `us-west-2`, a `HEAD` of `bucket-f` or `bucket-g` outside it with a `301` (naming the
/// region only for `bucket-f`), a listing of `bucket-f` with a `403`, a `GET` outside it with a wrong-region `400`, else an
/// empty object whose host it records.
class BucketRegionHandler : public DB::HTTPRequestHandler
{
public:
    explicit BucketRegionHandler(std::function<void(std::string)> record_) : record(std::move(record_)) {}
    void handleRequest(DB::HTTPServerRequest & request, DB::HTTPServerResponse & response, const ProfileEvents::Event &) override
    {
        const Poco::URI uri(request.getURI());
        const auto & path = uri.getPath();
        if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_HEAD && !uri.getHost().contains(".s3.us-west-2.")
            && (request.getURI().contains("bucket-f") || request.getURI().contains("bucket-g")))
        {
            response.setStatusAndReason(Poco::Net::HTTPResponse::HTTP_MOVED_PERMANENTLY);
            if (request.getURI().contains("bucket-f"))
                response.set("x-amz-bucket-region", "us-west-2");
            response.setContentLength(0);
            DB::sendResponse(response);
            return;
        }
        if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_GET && path == "/" && request.getURI().contains("bucket-f"))
        {
            response.setStatusAndReason(Poco::Net::HTTPResponse::HTTP_FORBIDDEN);
            response.setContentLength(0);
            DB::sendResponse(response);
            return;
        }
        if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_GET && !uri.getHost().contains(".s3.us-west-2."))
        {
            const std::string body = "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>AuthorizationHeaderMalformed</Code>"
                                     "<Message>wrong region</Message><Region>us-west-2</Region></Error>";
            response.setStatusAndReason(Poco::Net::HTTPResponse::HTTP_BAD_REQUEST);
            response.set("x-amz-bucket-region", "us-west-2");
            response.setContentType("application/xml");
            response.setContentLength(body.size());
            DB::sendResponse(response, body);
            return;
        }
        std::string body;
        if (path == "/" || (uri.getHost().starts_with("s3.") && std::ranges::count(path, '/') == 1))
        {
            response.set("x-amz-bucket-region", "us-west-2");
            /// A listing is an empty `ListBucketResult`; `HeadBucket` has no body.
            if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_GET)
                body = R"(<?xml version="1.0" encoding="UTF-8"?><ListBucketResult></ListBucketResult>)";
        }
        else
        {
            record(uri.getHost());
            response.set("ETag", "\"0\"");
            response.set("Last-Modified", "Thu, 01 Jan 1970 00:00:00 GMT");
        }
        response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
        response.setContentLength(body.size());
        DB::sendResponse(response, body);
    }
private:
    std::function<void(std::string)> record;
};

class BucketRegionHandlerFactory : public DB::HTTPRequestHandlerFactory
{
public:
    explicit BucketRegionHandlerFactory(std::function<void(std::string)> record_) : record(std::move(record_)) {}
    std::unique_ptr<DB::HTTPRequestHandler> createRequestHandler(const DB::HTTPServerRequest &) override
    {
        return std::make_unique<BucketRegionHandler>(record);
    }
private:
    std::function<void(std::string)> record;
};

}

/// A client of the global endpoint sends requests to the regional endpoint of the bucket, unless `remote_url_allow_hosts`
/// refuses the host the request resolves to. The mock is reached through a proxy, so the hosts are never resolved.
TEST(IOTestAwsS3Client, GlobalEndpointRequestsGoToAllowedRegionalEndpoint)
{
    std::mutex mutex;
    std::string last_host;
    Poco::Net::ServerSocket server_socket(0);
    DB::TestHTTPServer server(
        std::make_shared<BucketRegionHandlerFactory>([&](std::string host) { std::lock_guard lock(mutex); last_host = std::move(host); }),
        server_socket, makeMockServerParams());
    server.start();
    SCOPE_EXIT(server.stop());
    const UInt16 port = server_socket.address().port();

    const auto host_of_request = [&](
        const std::string & force_region, const std::string & allowed_hosts, const std::string & endpoint, const std::string & bucket,
        bool get_object = false)
    {
        DB::RemoteHostFilter remote_host_filter;
        setAllowedHostsForWebIdentityStsTests(remote_host_filter, allowed_hosts);
        const auto protocol = endpoint.starts_with("https://") ? DB::ProxyConfiguration::Protocol::HTTPS : DB::ProxyConfiguration::Protocol::HTTP;

        auto client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
            force_region,
            remote_host_filter,
            /* s3_max_redirects = */ 10,
            DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = 0, .initial_delay_ms = 1, .max_delay_ms = 1},
            /* s3_slow_all_threads_after_network_error = */ false,
            /* s3_slow_all_threads_after_retryable_error = */ false,
            /* enable_s3_requests_logging = */ false,
            /* group = */ DB::HTTPConnectionGroupType::STORAGE,
            /* opt_disk_name = */ {},
            /* request_throttler = */ {},
            DB::ProxyConfiguration::protocolToString(protocol));
        client_configuration.endpoint_override = endpoint;
        client_configuration.per_request_configuration = [port, protocol]
        {
            return DB::ProxyConfiguration{
                .host = "127.0.0.1",
                .protocol = DB::ProxyConfiguration::Protocol::HTTP,
                .port = port,
                .original_request_protocol = protocol,
            };
        };

        auto client = DB::S3::ClientFactory::instance().create(
            client_configuration,
            DB::S3::ClientSettings{.use_virtual_addressing = true, .gcs_issue_compose_request = false, .is_s3express_bucket = false},
            /* access_key_id = */ "",
            /* secret_access_key = */ "",
            /* server_side_encryption_customer_key_base64 = */ "",
            /* sse_kms_config = */ {},
            /* headers = */ {},
            DB::S3::CredentialsConfiguration{.no_sign_request = true, .forbid_implicit_credentials = true});

        if (!get_object)
        {
            DB::S3::HeadObjectRequest request;
            request.bucket = bucket;
            request.key = "key";
            EXPECT_TRUE(client->headObject(request).has_value()) << bucket;
        }
        else
        {
            DB::S3::GetObjectRequest request;
            request.bucket = bucket;
            request.key = "key";
            auto outcome = client->getObject(request);
            EXPECT_TRUE(outcome.has_value()) << bucket;
        }

        std::lock_guard lock(mutex);
        return std::exchange(last_host, "");
    };

    EXPECT_EQ(host_of_request("", "", "http://s3.amazonaws.com", "bucket-a"), "bucket-a.s3.us-west-2.amazonaws.com");
    EXPECT_EQ(host_of_request("", "<host>bucket-b.s3.amazonaws.com</host>", "http://s3.amazonaws.com", "bucket-b"), "bucket-b.s3.amazonaws.com");

    /// Over HTTPS, a bucket with a dot is sent path style, so the filter must check that URL, not the virtual-hosted one.
    EXPECT_EQ(
        host_of_request("", "<host>dotted.bucket-c.s3.us-west-2.amazonaws.com</host>", "https://s3.amazonaws.com", "dotted.bucket-c"),
        "s3.amazonaws.com");
    EXPECT_EQ(
        host_of_request("", "<host>s3.us-west-2.amazonaws.com</host>", "https://s3.amazonaws.com", "dotted.bucket-d"),
        "s3.us-west-2.amazonaws.com");

    /// An explicit wrong region is corrected by the `400`, and the retry goes to the regional endpoint.
    EXPECT_EQ(
        host_of_request("us-east-1", "", "http://s3.amazonaws.com", "bucket-e", /* get_object = */ true),
        "bucket-e.s3.us-west-2.amazonaws.com");

    /// An explicit wrong region is corrected by a `301` to a `HEAD`, and the `HEAD` is retried at the regional endpoint
    /// without listing the bucket.
    EXPECT_EQ(host_of_request("us-east-1", "", "http://s3.amazonaws.com", "bucket-f"), "bucket-f.s3.us-west-2.amazonaws.com");

    /// A `301` that does not name the region: the listing learns it, and the `HEAD` is retried at the regional endpoint.
    EXPECT_EQ(host_of_request("us-east-1", "", "http://s3.amazonaws.com", "bucket-g"), "bucket-g.s3.us-west-2.amazonaws.com");
}

namespace DB::ErrorCodes
{
    extern const int S3_OBJECT_CHANGED_DURING_READ;
    extern const int S3_ERROR;
}

namespace
{

/// Mock S3 endpoint that serves a fixed body and a fixed ETag for every GET, simulating an object
/// whose current generation (ETag) differs from the one captured at listing time.
class FixedETagHandler : public DB::HTTPRequestHandler
{
public:
    FixedETagHandler(std::string body_, std::string etag_) : body(std::move(body_)), etag(std::move(etag_)) {}
    void handleRequest(DB::HTTPServerRequest &, DB::HTTPServerResponse & response, const ProfileEvents::Event &) override
    {
        response.set("ETag", etag);
        response.setContentType("application/octet-stream");
        response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
        response.setContentLength(static_cast<std::streamsize>(body.size()));
        DB::sendResponse(response, body);
    }
private:
    std::string body;
    std::string etag;
};

class FixedETagHandlerFactory : public DB::HTTPRequestHandlerFactory
{
public:
    FixedETagHandlerFactory(std::string body_, std::string etag_) : body(std::move(body_)), etag(std::move(etag_)) {}
    std::unique_ptr<DB::HTTPRequestHandler> createRequestHandler(const DB::HTTPServerRequest &) override
    {
        return std::make_unique<FixedETagHandler>(body, etag);
    }
private:
    std::string body;
    std::string etag;
};

class FixedETagServer
{
public:
    FixedETagServer(std::string body, std::string etag)
        : server_socket(std::make_unique<Poco::Net::ServerSocket>(0))
        , server(std::make_unique<DB::TestHTTPServer>(
              std::make_shared<FixedETagHandlerFactory>(std::move(body), std::move(etag)),
              *server_socket, makeMockServerParams()))
    {
        server->start();
    }
    ~FixedETagServer() { server->stop(); }
    [[nodiscard]] std::string getUrl() const { return "http://" + server_socket->address().toString(); }
private:
    std::unique_ptr<Poco::Net::ServerSocket> server_socket;
    std::unique_ptr<DB::TestHTTPServer> server;
};

/// Like FixedETagServer, but honors the `If-Match` conditional header the way S3/GCS do: if the
/// request carries an `If-Match` that differs from the object's ETag, it responds 412 Precondition
/// Failed (before sending any body) instead of 200. Used to exercise the server-enforced overwrite
/// detection path, as opposed to FixedETagServer which ignores If-Match (the defense-in-depth path).
class IfMatchAwareHandler : public DB::HTTPRequestHandler
{
public:
    IfMatchAwareHandler(std::string body_, std::string etag_) : body(std::move(body_)), etag(std::move(etag_)) {}
    void handleRequest(DB::HTTPServerRequest & request, DB::HTTPServerResponse & response, const ProfileEvents::Event &) override
    {
        const std::string if_match = request.get("If-Match", "");
        if (!if_match.empty() && if_match != etag)
        {
            const std::string error_body =
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?>"
                "<Error><Code>PreconditionFailed</Code>"
                "<Message>At least one of the preconditions you specified did not hold.</Message>"
                "<Condition>If-Match</Condition></Error>";
            response.setContentType("application/xml");
            response.setStatus(Poco::Net::HTTPResponse::HTTP_PRECONDITION_FAILED);
            response.setContentLength(static_cast<std::streamsize>(error_body.size()));
            DB::sendResponse(response, error_body);
            return;
        }
        response.set("ETag", etag);
        response.setContentType("application/octet-stream");
        response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
        response.setContentLength(static_cast<std::streamsize>(body.size()));
        DB::sendResponse(response, body);
    }
private:
    std::string body;
    std::string etag;
};

class IfMatchAwareHandlerFactory : public DB::HTTPRequestHandlerFactory
{
public:
    IfMatchAwareHandlerFactory(std::string body_, std::string etag_) : body(std::move(body_)), etag(std::move(etag_)) {}
    std::unique_ptr<DB::HTTPRequestHandler> createRequestHandler(const DB::HTTPServerRequest &) override
    {
        return std::make_unique<IfMatchAwareHandler>(body, etag);
    }
private:
    std::string body;
    std::string etag;
};

class IfMatchAwareServer
{
public:
    IfMatchAwareServer(std::string body, std::string etag)
        : server_socket(std::make_unique<Poco::Net::ServerSocket>(0))
        , server(std::make_unique<DB::TestHTTPServer>(
              std::make_shared<IfMatchAwareHandlerFactory>(std::move(body), std::move(etag)),
              *server_socket, makeMockServerParams()))
    {
        server->start();
    }
    ~IfMatchAwareServer() { server->stop(); }
    [[nodiscard]] std::string getUrl() const { return "http://" + server_socket->address().toString(); }
private:
    std::unique_ptr<Poco::Net::ServerSocket> server_socket;
    std::unique_ptr<DB::TestHTTPServer> server;
};

std::shared_ptr<DB::S3::Client> createTestS3Client(const DB::S3::URI & uri)
{
    static const DB::RemoteHostFilter remote_host_filter;
    DB::S3::PocoHTTPClientConfiguration client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
        "us-east-1",
        remote_host_filter,
        /* s3_max_redirects= */ 100,
        DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = 0},
        /* s3_slow_all_threads_after_network_error= */ true,
        /* s3_slow_all_threads_after_retryable_error= */ true,
        /* enable_s3_requests_logging= */ false,
        /* group= */ DB::HTTPConnectionGroupType::STORAGE,
        /* opt_disk_name= */ {},
        /* request_throttler= */ {},
        uri.uri.getScheme());
    client_configuration.endpoint_override = uri.endpoint;

    DB::S3::ClientSettings client_settings{
        .use_virtual_addressing = uri.is_virtual_hosted_style,
        .gcs_issue_compose_request = false,
        .is_s3express_bucket = false,
    };
    return DB::S3::ClientFactory::instance().create(
        client_configuration,
        client_settings,
        "ACCESS_KEY_ID",
        "SECRET_ACCESS_KEY",
        /* server_side_encryption_customer_key_base64= */ "",
        {},
        {},
        DB::S3::CredentialsConfiguration{.use_environment_credentials = false, .use_insecure_imds_request = false});
}

class ScriptedStatusHandler : public DB::HTTPRequestHandler
{
public:
    ScriptedStatusHandler(
        std::string body_,
        std::string error_code_,
        Poco::Net::HTTPResponse::HTTPStatus error_status_,
        std::shared_ptr<std::atomic<size_t>> failures_left_)
        : body(std::move(body_)), error_code(std::move(error_code_)), error_status(error_status_), failures_left(std::move(failures_left_))
    {
    }

    void handleRequest(DB::HTTPServerRequest &, DB::HTTPServerResponse & response, const ProfileEvents::Event &) override
    {
        auto left = failures_left->load();
        while (left > 0 && !failures_left->compare_exchange_weak(left, left - 1))
        {
        }

        if (left > 0)
        {
            const std::string error_body = R"(<?xml version="1.0" encoding="UTF-8"?><Error><Code>)" + error_code
                + "</Code><Message>scripted failure</Message></Error>";
            response.setContentType("application/xml");
            response.setStatus(error_status);
            response.setContentLength(static_cast<std::streamsize>(error_body.size()));
            DB::sendResponse(response, error_body);
            return;
        }

        response.setContentType("application/octet-stream");
        response.setStatus(Poco::Net::HTTPResponse::HTTP_OK);
        response.setContentLength(static_cast<std::streamsize>(body.size()));
        DB::sendResponse(response, body);
    }

private:
    std::string body;
    std::string error_code;
    Poco::Net::HTTPResponse::HTTPStatus error_status;
    std::shared_ptr<std::atomic<size_t>> failures_left;
};

class ScriptedStatusHandlerFactory : public DB::HTTPRequestHandlerFactory
{
public:
    ScriptedStatusHandlerFactory(
        std::string body_, std::string error_code_, Poco::Net::HTTPResponse::HTTPStatus error_status_, size_t failures)
        : body(std::move(body_))
        , error_code(std::move(error_code_))
        , error_status(error_status_)
        , failures_left(std::make_shared<std::atomic<size_t>>(failures))
    {
    }

    std::unique_ptr<DB::HTTPRequestHandler> createRequestHandler(const DB::HTTPServerRequest &) override
    {
        return std::make_unique<ScriptedStatusHandler>(body, error_code, error_status, failures_left);
    }

private:
    std::string body;
    std::string error_code;
    Poco::Net::HTTPResponse::HTTPStatus error_status;
    std::shared_ptr<std::atomic<size_t>> failures_left;
};

class ScriptedStatusServer
{
public:
    ScriptedStatusServer(std::string body, std::string error_code, Poco::Net::HTTPResponse::HTTPStatus error_status, size_t failures)
        : server_socket(std::make_unique<Poco::Net::ServerSocket>(0))
        , server(std::make_unique<DB::TestHTTPServer>(
              std::make_shared<ScriptedStatusHandlerFactory>(std::move(body), std::move(error_code), error_status, failures),
              *server_socket,
              makeMockServerParams()))
    {
        server->start();
    }
    ~ScriptedStatusServer() { server->stop(); }
    [[nodiscard]] std::string getUrl() const { return "http://" + server_socket->address().toString(); }

private:
    std::unique_ptr<Poco::Net::ServerSocket> server_socket;
    std::unique_ptr<DB::TestHTTPServer> server;
};

struct ReadAccounting
{
    UInt64 errors;
    UInt64 failed;
};

ReadAccounting readAccountingNow()
{
    return {
        ProfileEvents::global_counters[ProfileEvents::ReadBufferFromS3RequestsErrors],
        ProfileEvents::global_counters[ProfileEvents::ReadBufferFromS3RequestsFailed]};
}

ReadAccounting readAccountingSince(const ReadAccounting & before)
{
    const auto now = readAccountingNow();
    return {now.errors - before.errors, now.failed - before.failed};
}

DB::ReadBufferFromS3 makeReadBuffer(
    std::shared_ptr<const DB::S3::Client> client, const DB::S3::URI & uri, size_t file_size, const String & expected_etag,
    const String & version_id = "")
{
    DB::ReadSettings read_settings;
    DB::S3::S3RequestSettings request_settings;
    request_settings[DB::S3RequestSetting::max_single_read_retries] = 3;
    return DB::ReadBufferFromS3(
        std::move(client),
        uri.bucket,
        uri.key,
        version_id,
        request_settings,
        read_settings,
        /* use_external_buffer= */ false,
        /* offset= */ 0,
        /* read_until_position= */ 0,
        /* restricted_seek= */ false,
        /* file_size= */ std::optional<size_t>(file_size),
        /* blob_storage_log= */ {},
        /* expected_etag= */ expected_etag);
}

}

/// The object's ETag changed between listing and reading (an in-place overwrite). The read must
/// fail with S3_OBJECT_CHANGED_DURING_READ instead of returning bytes from the wrong generation.
/// FixedETagServer ignores the If-Match header (returns 200 with the new ETag), so this exercises the
/// client-side response-ETag comparison - the defense-in-depth layer for backends that drop If-Match.
TEST(IOTestAwsS3Client, ReadDetectsObjectReplacedDuringRead)
{
    const std::string body(128, 'x');
    FixedETagServer server(body, "\"etag-after-overwrite\"");
    DB::S3::URI uri(server.getUrl() + "/bucket/live/data.parquet");
    auto client = createTestS3Client(uri);
    ASSERT_TRUE(client);

    auto read_buffer = makeReadBuffer(client, uri, body.size(), /* expected_etag= */ "\"etag-at-listing\"");

    String content;
    try
    {
        DB::readStringUntilEOF(content, read_buffer);
        FAIL() << "Expected S3_OBJECT_CHANGED_DURING_READ, but the read succeeded";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::S3_OBJECT_CHANGED_DURING_READ) << e.message();
    }
}

/// When the ETag matches the listed one (no concurrent overwrite) the read proceeds normally.
TEST(IOTestAwsS3Client, ReadAcceptsMatchingETag)
{
    const std::string body(128, 'x');
    FixedETagServer server(body, "\"etag-stable\"");
    DB::S3::URI uri(server.getUrl() + "/bucket/live/data.parquet");
    auto client = createTestS3Client(uri);
    ASSERT_TRUE(client);

    auto read_buffer = makeReadBuffer(client, uri, body.size(), /* expected_etag= */ "\"etag-stable\"");

    String content;
    DB::readStringUntilEOF(content, read_buffer);
    EXPECT_EQ(content, body);
}

/// For an explicit pinned-version read (?versionId=), the requested generation is immutable, so the
/// ETag check must be skipped even when the (current-version) expected ETag differs from the GET's.
/// Otherwise a versioned read would spuriously fail with S3_OBJECT_CHANGED_DURING_READ.
TEST(IOTestAwsS3Client, ReadSkipsETagCheckForVersionedRead)
{
    const std::string body(128, 'x');
    FixedETagServer server(body, "\"etag-of-requested-version\"");
    DB::S3::URI uri(server.getUrl() + "/bucket/live/data.parquet");
    auto client = createTestS3Client(uri);
    ASSERT_TRUE(client);

    /// expected_etag is the *current* version's etag (differs from the requested version's), but a
    /// version_id is pinned, so validation must be skipped and the read must succeed.
    auto read_buffer = makeReadBuffer(
        client, uri, body.size(), /* expected_etag= */ "\"etag-of-current-version\"", /* version_id= */ "some-version-id");

    String content;
    DB::readStringUntilEOF(content, read_buffer);
    EXPECT_EQ(content, body);
}

/// Server-enforced overwrite detection: the backend honors If-Match and answers 412 Precondition
/// Failed when the conditional GET's ETag no longer matches. The 412 must be mapped to
/// S3_OBJECT_CHANGED_DURING_READ rather than surfacing as a generic S3 error.
TEST(IOTestAwsS3Client, ReadMapsIfMatchPreconditionFailedToObjectChanged)
{
    const std::string body(128, 'x');
    IfMatchAwareServer server(body, "\"etag-after-overwrite\"");
    DB::S3::URI uri(server.getUrl() + "/bucket/live/data.parquet");
    auto client = createTestS3Client(uri);
    ASSERT_TRUE(client);

    /// expected_etag (the listed generation) differs from the server's current ETag, so the
    /// If-Match the read sends will not match and the server returns 412.
    auto read_buffer = makeReadBuffer(client, uri, body.size(), /* expected_etag= */ "\"etag-at-listing\"");

    String content;
    try
    {
        DB::readStringUntilEOF(content, read_buffer);
        FAIL() << "Expected S3_OBJECT_CHANGED_DURING_READ, but the read succeeded";
    }
    catch (const DB::Exception & e)
    {
        EXPECT_EQ(e.code(), DB::ErrorCodes::S3_OBJECT_CHANGED_DURING_READ) << e.message();
    }
}

/// When the conditional GET's If-Match matches the current ETag, the If-Match-honoring server returns
/// the body normally - no spurious failure.
TEST(IOTestAwsS3Client, ReadWithMatchingIfMatchSucceeds)
{
    const std::string body(128, 'x');
    IfMatchAwareServer server(body, "\"etag-stable\"");
    DB::S3::URI uri(server.getUrl() + "/bucket/live/data.parquet");
    auto client = createTestS3Client(uri);
    ASSERT_TRUE(client);

    auto read_buffer = makeReadBuffer(client, uri, body.size(), /* expected_etag= */ "\"etag-stable\"");

    String content;
    DB::readStringUntilEOF(content, read_buffer);
    EXPECT_EQ(content, body);
}

TEST(IOTestAwsS3Client, ReadRetriedErrorIsCountedAsErrorButNotAsFailed)
{
    const std::string body(128, 'x');
    ScriptedStatusServer server(body, "InternalError", Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR, /* failures= */ 2);
    DB::S3::URI uri(server.getUrl() + "/bucket/live/data.parquet");
    auto client = createTestS3Client(uri);
    ASSERT_TRUE(client);

    const auto before = readAccountingNow();
    auto read_buffer = makeReadBuffer(client, uri, body.size(), /* expected_etag= */ "");

    String content;
    DB::readStringUntilEOF(content, read_buffer);
    EXPECT_EQ(content, body);

    const auto delta = readAccountingSince(before);
    EXPECT_GE(delta.errors, 1);
    EXPECT_EQ(delta.failed, 0);
}

TEST(IOTestAwsS3Client, ReadErrorThatIsNotRetriedIsCountedAsFailed)
{
    const std::string body(128, 'x');
    ScriptedStatusServer server(body, "NoSuchKey", Poco::Net::HTTPResponse::HTTP_NOT_FOUND, /* failures= */ 1000);
    DB::S3::URI uri(server.getUrl() + "/bucket/live/data.parquet");
    auto client = createTestS3Client(uri);
    ASSERT_TRUE(client);

    const auto before = readAccountingNow();
    auto read_buffer = makeReadBuffer(client, uri, body.size(), /* expected_etag= */ "");

    String content;
    EXPECT_THROW(DB::readStringUntilEOF(content, read_buffer), DB::S3Exception);

    const auto delta = readAccountingSince(before);
    EXPECT_EQ(delta.errors, 1);
    EXPECT_EQ(delta.failed, 1);
}

TEST(IOTestAwsS3Client, ReadErrorAfterTheLastRetryIsCountedAsFailedOnce)
{
    const std::string body(128, 'x');
    ScriptedStatusServer server(body, "InternalError", Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR, /* failures= */ 1000);
    DB::S3::URI uri(server.getUrl() + "/bucket/live/data.parquet");
    auto client = createTestS3Client(uri);
    ASSERT_TRUE(client);

    const auto before = readAccountingNow();
    auto read_buffer = makeReadBuffer(client, uri, body.size(), /* expected_etag= */ "");

    String content;
    EXPECT_THROW(DB::readStringUntilEOF(content, read_buffer), DB::S3Exception);

    const auto delta = readAccountingSince(before);
    EXPECT_EQ(delta.errors, 3);
    EXPECT_EQ(delta.failed, 1);
}

/// The response wait of a credential round trip is bounded by the credential cap whatever the
/// data-transfer timeouts are: a looser component is lowered to the cap, a non-positive one
/// (unbounded downstream) takes the cap, and one already tighter than the cap is kept rather than
/// raised. The connect timeout is passed through untouched.
TEST(IOTestAwsS3Client, CredentialAcquisitionTimeoutsAreCapped)
{
    const Poco::Timespan request_cap(DB::S3::DEFAULT_CREDENTIAL_REQUEST_TIMEOUT_MS * 1000);

    struct Case
    {
        const char * name;
        Poco::Timespan input;
        Poco::Timespan expected;
    };

    const Case request_cases[] = {
        {"one hour is lowered to the cap", Poco::Timespan(60 * 60, 0), request_cap},
        {"no limit takes the cap", Poco::Timespan(0), request_cap},
        {"tighter than the cap is kept", Poco::Timespan(2, 0), Poco::Timespan(2, 0)},
        {"exactly the cap is kept", request_cap, request_cap},
    };

    for (const auto & c : request_cases)
    {
        auto timeouts = DB::ConnectionTimeouts().withSendTimeout(c.input).withReceiveTimeout(c.input);
        auto capped = DB::S3::getCredentialAcquisitionTimeouts(timeouts);
        EXPECT_EQ(capped.receive_timeout, c.expected) << c.name;
        EXPECT_EQ(capped.send_timeout, c.expected) << c.name;
    }

    const Case connect_cases[] = {
        {"the backup's ten seconds is kept", Poco::Timespan(10, 0), Poco::Timespan(10, 0)},
        {"a custom metadata service budget is kept", Poco::Timespan(30, 0), Poco::Timespan(30, 0)},
        {"no limit is kept", Poco::Timespan(0), Poco::Timespan(0)},
    };

    for (const auto & c : connect_cases)
    {
        auto timeouts = DB::ConnectionTimeouts().withConnectionTimeout(c.input);
        auto capped = DB::S3::getCredentialAcquisitionTimeouts(timeouts);
        EXPECT_EQ(capped.connection_timeout, c.expected) << c.name;
        EXPECT_EQ(capped.secure_connection_timeout, c.expected) << c.name;
    }
}

namespace
{

/// `timeouts` is protected, so reading the data-plane value the client actually serves requests with
/// needs a subclass rather than a friend declaration.
class GCPOAuthClientWithVisibleTimeouts : public DB::S3::PocoHTTPClientGCPOAuth
{
public:
    using DB::S3::PocoHTTPClientGCPOAuth::PocoHTTPClientGCPOAuth;

    const DB::ConnectionTimeouts & getDataPlaneTimeouts() const { return timeouts; }
};

}

/// Capping the credential round trip must not touch the data plane: a backup keeps the one-hour
/// per-request timeout it sets for large multipart transfers.
TEST(IOTestAwsS3Client, CredentialCapDoesNotAffectDataPlaneTimeouts)
{
    DB::RemoteHostFilter remote_host_filter;
    auto client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
        "eu-west-1",
        remote_host_filter,
        /* s3_max_redirects = */ 10,
        DB::S3::PocoHTTPClientConfiguration::RetryStrategy{},
        /* s3_slow_all_threads_after_network_error = */ true,
        /* s3_slow_all_threads_after_retryable_error = */ true,
        /* enable_s3_requests_logging = */ false,
        /* group = */ DB::HTTPConnectionGroupType::STORAGE,
        /* opt_disk_name = */ {},
        /* request_throttler = */ {},
        "http");

    /// The values BackupIO_S3 sets for a backup.
    client_configuration.connect_timeout_ms = 10 * 1000;
    client_configuration.request_timeout_ms = 60 * 60 * 1000;

    GCPOAuthClientWithVisibleTimeouts client(client_configuration);

    const auto & data_plane = client.getDataPlaneTimeouts();
    EXPECT_EQ(data_plane.receive_timeout, Poco::Timespan(60 * 60, 0));
    EXPECT_EQ(data_plane.send_timeout, Poco::Timespan(60 * 60, 0));
    EXPECT_EQ(data_plane.connection_timeout, Poco::Timespan(10, 0));

    auto credential = DB::S3::getCredentialAcquisitionTimeouts(data_plane);
    EXPECT_EQ(credential.receive_timeout, Poco::Timespan(DB::S3::DEFAULT_CREDENTIAL_REQUEST_TIMEOUT_MS * 1000));
    EXPECT_EQ(credential.connection_timeout, Poco::Timespan(10, 0));
}

#if USE_SILK

namespace
{

using HTTPHandlerFunction = std::function<void(DB::HTTPServerRequest &, DB::HTTPServerResponse &)>;

/// A mock endpoint that answers with `handler`, which is called from up to `max_threads` concurrent server threads.
class FunctionHTTPServer
{
public:
    explicit FunctionHTTPServer(HTTPHandlerFunction handler, int max_threads = 16)
        : server_socket(std::make_unique<Poco::Net::ServerSocket>(/* port = */ 0, /* backlog = */ std::max(64, max_threads)))
        , server(std::make_unique<DB::TestHTTPServer>(
              std::make_shared<Factory>(std::move(handler)), *server_socket, makeServerParams(max_threads)))
    {
        server->start();
    }
    ~FunctionHTTPServer() { server->stop(); }
    [[nodiscard]] std::string getUrl() const { return "http://" + server_socket->address().toString(); }

private:
    static Poco::AutoPtr<Poco::Net::HTTPServerParams> makeServerParams(int max_threads)
    {
        auto params = makeMockServerParams();
        params->setMaxThreads(max_threads);
        /// Requests of concurrent fibers wait in the queue while the handlers that hold their answers occupy the server threads.
        params->setMaxQueued(1024);
        return params;
    }

    class Handler : public DB::HTTPRequestHandler
    {
    public:
        explicit Handler(const HTTPHandlerFunction & handler_) : handler(handler_) {}
        void handleRequest(DB::HTTPServerRequest & request, DB::HTTPServerResponse & response, const ProfileEvents::Event &) override
        {
            handler(request, response);
        }
    private:
        const HTTPHandlerFunction & handler;
    };

    class Factory : public DB::HTTPRequestHandlerFactory
    {
    public:
        explicit Factory(HTTPHandlerFunction handler_) : handler(std::move(handler_)) {}
        std::unique_ptr<DB::HTTPRequestHandler> createRequestHandler(const DB::HTTPServerRequest &) override
        {
            return std::make_unique<Handler>(handler);
        }
    private:
        const HTTPHandlerFunction handler;
    };

    std::unique_ptr<Poco::Net::ServerSocket> server_socket;
    std::unique_ptr<DB::TestHTTPServer> server;
};

void sendHTTPBody(DB::HTTPServerResponse & response, Poco::Net::HTTPResponse::HTTPStatus status, const std::string & body)
{
    response.setStatus(status);
    response.setContentLength(static_cast<std::streamsize>(body.size()));
    DB::sendResponse(response, body);
}

const std::string FIBER_TEST_CREDENTIALS_JSON = R"({"AccessKeyId": "fiber_access_key", "SecretAccessKey": "fiber_secret_key", "Token": "fiber_session_token", "Expiration": "2030-01-01T00:00:00Z"})";

DB::S3::PocoHTTPClientConfiguration createFiberTestClientConfiguration(const std::string & region)
{
    static const DB::RemoteHostFilter remote_host_filter;
    return DB::S3::ClientFactory::instance().createClientConfiguration(
        region,
        remote_host_filter,
        /* s3_max_redirects = */ 100,
        DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = 3, .initial_delay_ms = 1, .max_delay_ms = 10},
        /* s3_slow_all_threads_after_network_error = */ true,
        /* s3_slow_all_threads_after_retryable_error = */ true,
        /* enable_s3_requests_logging = */ false,
        /* group = */ DB::HTTPConnectionGroupType::STORAGE,
        /* opt_disk_name = */ {},
        /* request_throttler = */ {},
        "http");
}

/// More fibers than the threads that may run them: Silk has a scheduler thread and a worker thread per CPU.
size_t getFiberCountAboveSchedulerThreads()
{
    return 4 * std::max(1U, std::thread::hardware_concurrency()) + 1;
}

/// Runs `task` in `fiber_count` fibers, waits for `ready` and then sets `release`, which a server waits for before it
/// answers. Fails the test if `ready` is not set in time; all fibers have finished on return.
void runFibersAndReleaseWhenReady(
    size_t fiber_count, Poco::Event & ready, Poco::Event & release, const std::function<void(size_t)> & task)
{
    std::vector<silk::FiberFuture> futures(fiber_count);
    size_t spawned = 0;
    /// The started fibers use `task` and `futures`, so they are released and finish before the function returns,
    /// also when a spawn throws.
    SCOPE_EXIT({
        release.set();
        for (size_t i = 0; i < spawned; ++i)
            EXPECT_EQ(futures[i].wait(), 0);
    });

    while (spawned < fiber_count && Silk::spawn([&task, i = spawned]
        {
            task(i);
            return 0;
        }, futures[spawned]) == 0)
        ++spawned;
    EXPECT_EQ(spawned, fiber_count);

    /// Reported before the release: fibers that block their threads may never finish.
    EXPECT_TRUE(spawned == fiber_count && ready.tryWait(60'000)) << "The fibers did not get ready within 60 seconds";
}

/// Sets `release` when all fibers have started `task`. A server that holds its answer until `release` lets all fibers
/// start only if the fibers that wait for a lock held across that answer do not block scheduler threads. This needs
/// the lock to be the first place where `task` can wait.
void runFibersAndReleaseWhenAllStarted(size_t fiber_count, Poco::Event & release, const std::function<void(size_t)> & task)
{
    std::atomic<size_t> started = 0;
    Poco::Event all_started(/* autoReset = */ false);
    runFibersAndReleaseWhenReady(fiber_count, all_started, release, [&](size_t i)
    {
        if (++started == fiber_count)
            all_started.set();
        task(i);
    });
}

}

/// An invalidation that starts while a web identity refresh waits for STS is not cleared when that refresh completes:
/// `setNeedRefresh` waits for the refresh, so the next lookup asks STS again.
TEST(IOTestAwsS3Client, WebIdentityInvalidationDuringRefreshIsKept)
{
    initializeFiberSchedulerForTests();

    Poco::Event sts_entered(/* autoReset = */ false);
    Poco::Event release(/* autoReset = */ false);
    release.set();
    std::atomic<size_t> sts_requests = 0;
    FunctionHTTPServer sts([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        ++sts_requests;
        sts_entered.set();
        release.wait();
        std::optional<StsRequestInfo> request_info;
        MockStsRequestHandler(request_info, "web_identity_invalidation_access_key", "role_secret_key").handleRequest(request, response, ProfileEvents::end());
    });

    const std::string token_file = std::filesystem::temp_directory_path() / "clickhouse_web_identity_token_for_invalidation_gtest";
    {
        std::ofstream out(token_file);
        out << "web-identity-token-for-invalidation-gtest";
    }
    SCOPE_EXIT({ std::filesystem::remove(token_file); });
    ScopedEnvVarForAwsS3ClientTests sts_endpoint_env("AWS_ENDPOINT_URL_STS", sts.getUrl());

    DB::RemoteHostFilter remote_host_filter;
    auto client_configuration = createWebIdentityClientConfiguration(remote_host_filter);
    DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider provider(
        client_configuration,
        /* expiration_window_seconds_ = */ 0,
        "arn:aws:iam::123456789012:role/clickhouse_web_identity_invalidation_role",
        token_file,
        "session",
        "eu-west-1",
        /* sts_region_is_from_s3_client = */ false);
    EXPECT_EQ(provider.getCredentials().access_key_id, "web_identity_invalidation_access_key");

    provider.setNeedRefresh();
    sts_entered.reset();
    release.reset();
    {
        Poco::Event invalidation_started(/* autoReset = */ false);
        std::vector<silk::FiberFuture> fibers(2);
        size_t spawned = 0;
        /// The fibers use the locals of this scope, so they are released and finish before it ends.
        SCOPE_EXIT({
            release.set();
            for (size_t i = 0; i < spawned; ++i)
                EXPECT_EQ(fibers[i].wait(), 0);
        });

        ASSERT_EQ(Silk::spawn([&] { provider.getCredentials(); return 0; }, fibers[spawned]), 0);
        ++spawned;
        ASSERT_TRUE(sts_entered.tryWait(60'000)) << "The refresh did not reach STS within 60 seconds";

        ASSERT_EQ(Silk::spawn([&]
        {
            invalidation_started.set();
            provider.setNeedRefresh();
            return 0;
        }, fibers[spawned]), 0);
        ++spawned;
        /// The refresh is released once `setNeedRefresh` is about to run. If that fiber is suspended for longer than
        /// the STS answer takes, the invalidation comes after the refresh and the test passes without the wait in
        /// `setNeedRefresh`; it cannot fail with it.
        ASSERT_TRUE(invalidation_started.tryWait(60'000)) << "The invalidation did not start within 60 seconds";
    }

    const size_t sts_requests_before = sts_requests;
    provider.getCredentials();
    EXPECT_EQ(sts_requests, sts_requests_before + 1);
}

/// S3 requests from fibers use fiber-aware transport also outside of `AMBER`: more fibers than the threads that run them
/// wait for their answers at once, which the server holds until a request of every fiber has arrived. With fiber-unaware
/// transport every waiting fiber holds its thread, so the requests of the other fibers are never sent.
TEST(IOTestAwsS3Client, RequestsFromConcurrentFibersDoNotBlockSchedulerThreads)
{
    initializeFiberSchedulerForTests();

    const size_t fiber_count = getFiberCountAboveSchedulerThreads();
    Poco::Event all_fibers_waiting(/* autoReset = */ false);
    Poco::Event release(/* autoReset = */ false);
    std::mutex requested_paths_mutex;
    std::set<std::string> requested_paths;
    FunctionHTTPServer http([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        {
            std::lock_guard lock(requested_paths_mutex);
            requested_paths.insert(Poco::URI(request.getURI()).getPath());
            if (requested_paths.size() == fiber_count)
                all_fibers_waiting.set();
        }
        release.wait();
        sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, "");
    }, /* max_threads = */ static_cast<int>(fiber_count));

    const std::string bucket_url = http.getUrl() + "/IOTestAwsS3ClientRequestsFromConcurrentFibers";
    const DB::S3::URI uri(bucket_url + "/test.txt");
    auto client_configuration = createFiberTestClientConfiguration("eu-west-1");
    client_configuration.endpoint_override = uri.endpoint;
    /// A request that timed out would free its thread for another fiber, so no request times out before the release.
    client_configuration.s3_use_adaptive_timeouts = false;
    client_configuration.request_timeout_ms = 600'000;
    std::shared_ptr<DB::S3::Client> client = DB::S3::ClientFactory::instance().create(
        client_configuration,
        DB::S3::ClientSettings{.use_virtual_addressing = uri.is_virtual_hosted_style},
        "ACCESS_KEY_ID",
        "SECRET_ACCESS_KEY",
        /* server_side_encryption_customer_key_base64 = */ "",
        {},
        {},
        DB::S3::CredentialsConfiguration{
            .use_environment_credentials = false,
            .use_insecure_imds_request = false,
            .forbid_implicit_credentials = false,
        });
    ASSERT_TRUE(client);

    /// Each fiber reads its own key, so that the server tells the fibers apart, also if a request is retried.
    runFibersAndReleaseWhenReady(fiber_count, all_fibers_waiting, release, [&](size_t i)
    {
        doReadRequest(client, DB::S3::URI(fmt::format("{}/{}.txt", bucket_url, i)));
    });

    std::lock_guard lock(requested_paths_mutex);
    EXPECT_EQ(requested_paths.size(), fiber_count);
}

namespace DB::ErrorCodes
{
    extern const int S3_ERROR;
}

/// A fiber that cannot refresh web identity credentials gets an error instead of no credentials:
/// an unsigned request would be answered with `AccessDenied`, which hides the real cause.
TEST(IOTestAwsS3Client, WebIdentityRefreshWithoutTokenFileFailsOnlyInFiber)
{
    initializeFiberSchedulerForTests();

    static const DB::RemoteHostFilter remote_host_filter;
    DB::S3::PocoHTTPClientConfiguration client_configuration = DB::S3::ClientFactory::instance().createClientConfiguration(
        "eu-west-1",
        remote_host_filter,
        /* s3_max_redirects = */ 100,
        DB::S3::PocoHTTPClientConfiguration::RetryStrategy{.max_retries = 0},
        /* s3_slow_all_threads_after_network_error = */ true,
        /* s3_slow_all_threads_after_retryable_error = */ true,
        /* enable_s3_requests_logging = */ false,
        /* group = */ DB::HTTPConnectionGroupType::STORAGE,
        /* opt_disk_name = */ {},
        /* request_throttler = */ {},
        "http");

    DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider provider(
        client_configuration,
        /* expiration_window_seconds_ = */ 0,
        "arn:aws:iam::123456789012:role/clickhouse_unit_test_role",
        "/nonexistent/clickhouse_web_identity_token_for_gtest",
        "session",
        "eu-west-1",
        /* sts_region_is_from_s3_client = */ false);

    /// A thread keeps the previous behavior.
    EXPECT_TRUE(provider.getCredentials().isEmpty());

    int error_code = 0;
    EXPECT_EQ(Silk::runBlocking([&]
    {
        try
        {
            provider.getCredentials();
        }
        catch (const DB::Exception & e)
        {
            error_code = e.code();
        }
        return 0;
    }), 0);
    EXPECT_EQ(error_code, DB::ErrorCodes::S3_ERROR);
}

/// Web identity credentials in a fiber come from STS. When STS answers no credentials, a fiber without usable credentials
/// (absent or invalidated) gets `S3_ERROR`, while a preemptive refresh uses the still valid cached ones and the next
/// call asks STS again.
TEST(IOTestAwsS3Client, WebIdentityRefreshInFiber)
{
    initializeFiberSchedulerForTests();

    static constexpr std::string_view role_access_key = "web_identity_fiber_access_key";
    std::atomic<bool> sts_answers_credentials = false;
    std::atomic<size_t> sts_requests = 0;
    FunctionHTTPServer sts([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        ++sts_requests;
        if (!sts_answers_credentials)
        {
            /// The request is read as the mock below reads it, so closing the connection does not reset it.
            /// An empty answer means no credentials, and it is not retried.
            DB::readRequestBody(request);
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, "");
            return;
        }
        std::optional<StsRequestInfo> request_info;
        MockStsRequestHandler(request_info, std::string{role_access_key}, "role_secret_key").handleRequest(request, response, ProfileEvents::end());
    });

    const std::string token_file = std::filesystem::temp_directory_path() / "clickhouse_web_identity_token_for_fiber_gtest";
    {
        std::ofstream out(token_file);
        out << "web-identity-token-for-fiber-gtest";
    }
    SCOPE_EXIT({ std::filesystem::remove(token_file); });
    ScopedEnvVarForAwsS3ClientTests sts_endpoint_env("AWS_ENDPOINT_URL_STS", sts.getUrl());

    DB::RemoteHostFilter remote_host_filter;
    auto client_configuration = createWebIdentityClientConfiguration(remote_host_filter);
    /// The mock STS answers credentials that expire on 2030-01-01, so with this window every call refreshes them
    /// preemptively while they are still valid.
    static constexpr uint64_t expiration_window_seconds = 10ULL * 365 * 24 * 60 * 60;
    DB::S3::AwsAuthSTSAssumeRoleWebIdentityCredentialsProvider provider(
        client_configuration,
        expiration_window_seconds,
        "arn:aws:iam::123456789012:role/clickhouse_web_identity_fiber_role",
        token_file,
        "session",
        "eu-west-1",
        /* sts_region_is_from_s3_client = */ false);

    /// A thread keeps the previous behavior: no credentials, cached as the result of this refresh.
    EXPECT_TRUE(provider.getCredentials().isEmpty());
    EXPECT_EQ(sts_requests, 1);

    auto get_error_code = [&]
    {
        try
        {
            provider.getCredentials();
        }
        catch (const DB::Exception & e)
        {
            return e.code();
        }
        return 0;
    };

    int error_code_without_credentials = 0;
    size_t sts_requests_without_credentials = 0;
    std::string refreshed_key;
    size_t sts_requests_after_refresh = 0;
    std::string key_after_failed_refresh;
    size_t sts_requests_after_failed_refresh = 0;
    size_t sts_requests_after_retry = 0;
    int error_code_after_invalidation = 0;
    EXPECT_EQ(Silk::runBlocking([&]
    {
        error_code_without_credentials = get_error_code();
        sts_requests_without_credentials = sts_requests;

        sts_answers_credentials = true;
        refreshed_key = provider.getCredentials().access_key_id;
        sts_requests_after_refresh = sts_requests;

        sts_answers_credentials = false;
        key_after_failed_refresh = provider.getCredentials().access_key_id;
        sts_requests_after_failed_refresh = sts_requests;
        provider.getCredentials();
        sts_requests_after_retry = sts_requests;

        provider.setNeedRefresh();
        error_code_after_invalidation = get_error_code();
        return 0;
    }), 0);

    EXPECT_EQ(error_code_without_credentials, DB::ErrorCodes::S3_ERROR);
    EXPECT_EQ(sts_requests_without_credentials, 2);
    EXPECT_EQ(refreshed_key, role_access_key);
    EXPECT_EQ(sts_requests_after_refresh, 3);
    EXPECT_EQ(key_after_failed_refresh, role_access_key);
    EXPECT_EQ(sts_requests_after_failed_refresh, 4);
    EXPECT_EQ(sts_requests_after_retry, 5);
    EXPECT_EQ(error_code_after_invalidation, DB::ErrorCodes::S3_ERROR);
    EXPECT_EQ(sts_requests, 6);
}

namespace
{

/// Counts AssumeRole requests and answers them with `role_access_key`.
class CountingStsServer
{
public:
    explicit CountingStsServer(std::string role_access_key)
        : server([this, key = std::move(role_access_key)](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
        {
            ++requests;
            std::optional<StsRequestInfo> request_info;
            MockStsRequestHandler(request_info, key, "role_secret_key").handleRequest(request, response, ProfileEvents::end());
        })
    {
    }
    std::string getUrl() const { return server.getUrl(); }
    std::atomic<size_t> requests = 0;

private:
    FunctionHTTPServer server;
};

DB::S3::CredentialsConfiguration createAssumeRoleCredentialsConfiguration(const std::string & sts_url, const std::string & role_arn)
{
    return DB::S3::CredentialsConfiguration{
        .use_environment_credentials = false,
        .use_insecure_imds_request = false,
        .role_arn = role_arn,
        .role_session_name = "fiber_session",
        .sts_endpoint_override = sts_url,
        .forbid_implicit_credentials = false,
    };
}

std::shared_ptr<DB::S3::Client> createAssumeRoleTestClient(
    const DB::S3::URI & uri, const std::string & sts_url, const std::string & role_arn, UInt64 expired_token_retry_timeout_ms = 0)
{
    auto client_configuration = createFiberTestClientConfiguration("eu-west-1");
    client_configuration.endpoint_override = uri.endpoint;
    client_configuration.expired_token_retry_timeout_ms = expired_token_retry_timeout_ms;

    DB::S3::ClientSettings client_settings{.use_virtual_addressing = uri.is_virtual_hosted_style};
    return DB::S3::ClientFactory::instance().create(
        client_configuration,
        client_settings,
        "ACCESS_KEY_ID",
        "SECRET_ACCESS_KEY",
        /* server_side_encryption_customer_key_base64 = */ "",
        {},
        {},
        createAssumeRoleCredentialsConfiguration(sts_url, role_arn));
}

}

/// A client with `role_arn` in a fiber: the request from the fiber is signed with the credentials of the assumed role.
/// The client gets the first credentials when it is created; a refresh from a fiber is covered by the `ExpiredToken` test.
TEST(IOTestAwsS3Client, AssumeRoleSignsRequestFromFiber)
{
    initializeFiberSchedulerForTests();

    /// A server thread writes it and the test reads it, so it is guarded: a fiber does its socket I/O through the
    /// scheduler, which TSan does not take for synchronization, so it reported the unguarded `TestPocoHTTPServer`
    /// header as a data race.
    std::mutex credential_mutex;
    std::string credential_string;
    FunctionHTTPServer http([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        {
            std::lock_guard lock(credential_mutex);
            credential_string = getCredentialString(request);
        }
        sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, "");
    });
    CountingStsServer sts("fiber_role_access_key");
    const DB::S3::URI uri(http.getUrl() + "/IOTestAwsS3ClientAssumeRoleInFiber/test.txt");
    /// The role is unique, so the provider is not reused from the credentials cache.
    auto client = createAssumeRoleTestClient(uri, sts.getUrl(), "arn::role/fiber_role");
    ASSERT_TRUE(client);

    bool inside_fiber = false;
    EXPECT_EQ(Silk::runBlocking([&]
    {
        inside_fiber = Silk::isInsideFiber();
        doReadRequest(client, uri);
        return 0;
    }), 0);

    EXPECT_TRUE(inside_fiber);
    EXPECT_GE(sts.requests, 1);
    std::lock_guard lock(credential_mutex);
    validateCredential(credential_string, "s3", "fiber_role_access_key", "eu-west-1");
}

/// A failed `AssumeRole` in a fiber without usable credentials fails the request instead of sending it unsigned.
TEST(IOTestAwsS3Client, AssumeRoleFailureFailsRequestOnlyInFiber)
{
    initializeFiberSchedulerForTests();

    TestPocoHTTPServer http;
    const DB::S3::URI uri(http.getUrl() + "/IOTestAwsS3ClientAssumeRoleFailureInFiber/test.txt");
    /// Nothing listens on port 1, so every STS request fails.
    auto client = createAssumeRoleTestClient(uri, "http://127.0.0.1:1", "arn::role/fiber_role_without_sts");
    ASSERT_TRUE(client);

    /// A thread keeps the previous behavior: the request is sent without a signature.
    EXPECT_NO_THROW(doReadRequest(client, uri));

    int error_code = 0;
    EXPECT_EQ(Silk::runBlocking([&]
    {
        try
        {
            doReadRequest(client, uri);
        }
        catch (const DB::Exception & e)
        {
            error_code = e.code();
        }
        return 0;
    }), 0);
    EXPECT_EQ(error_code, DB::ErrorCodes::S3_ERROR);
}

/// `ExpiredToken` in a fiber: the client invalidates the credentials, waits in the fiber, refreshes them from STS and retries.
TEST(IOTestAwsS3Client, ExpiredTokenRefreshesCredentialsAndRetriesInFiber)
{
    initializeFiberSchedulerForTests();

    std::atomic<size_t> get_requests = 0;
    FunctionHTTPServer http([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_GET && get_requests++ == 0)
        {
            response.setContentType("application/xml");
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_BAD_REQUEST,
                "<?xml version=\"1.0\" encoding=\"UTF-8\"?><Error><Code>ExpiredToken</Code>"
                "<Message>The provided token has expired.</Message></Error>");
            return;
        }
        sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, "");
    });
    CountingStsServer sts("expired_token_role_access_key");
    const DB::S3::URI uri(http.getUrl() + "/IOTestAwsS3ClientExpiredTokenInFiber/test.txt");
    auto client = createAssumeRoleTestClient(uri, sts.getUrl(), "arn::role/fiber_expired_token_role", /* expired_token_retry_timeout_ms = */ 10000);
    ASSERT_TRUE(client);
    const size_t sts_requests_before = sts.requests;

    EXPECT_EQ(Silk::runBlocking([&]
    {
        doReadRequest(client, uri);
        return 0;
    }), 0);

    EXPECT_GE(get_requests, 2);
    /// The cached credentials were still valid, so only the invalidation after `ExpiredToken` makes the fiber call STS.
    EXPECT_EQ(sts.requests, sts_requests_before + 1);
}

namespace
{

/// Gives new credentials with a function.
class TestCredentialsSource final : public DB::ICredentialsSource
{
public:
    explicit TestCredentialsSource(std::function<std::optional<DB::StorageCredentials>()> fetch_) : fetch_function(std::move(fetch_)) {}
    std::optional<DB::StorageCredentials> fetch() override { return fetch_function(); }

private:
    std::function<std::optional<DB::StorageCredentials>()> fetch_function;
};

DB::StorageCredentialsProviderPtr createStorageCredentialsProvider(
    DB::StorageCredentials initial, std::function<std::optional<DB::StorageCredentials>()> fetch)
{
    return std::make_shared<DB::StorageCredentialsProvider>(std::move(initial), std::make_shared<TestCredentialsSource>(std::move(fetch)));
}

DB::StorageCredentials createKeys(const std::string & prefix)
{
    return {DB::AWSKeys{prefix + "_access_key", DB::SecretString(prefix + "_secret_key"), DB::SecretString(prefix + "_session_token")}};
}

/// An S3 server that answers `error_code` to every request, unless its `Authorization` header starts with `valid_authorization`.
/// An answer to `HEAD` has no body, so the client gets only the status.
struct RefreshableCredentialsTest
{
    RefreshableCredentialsTest(
        std::string error_code, Poco::Net::HTTPResponse::HTTPStatus error_status, std::string valid_authorization)
        : http([this, error_code, error_status, valid_authorization](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
        {
            ++requests;
            std::string body;
            DB::readStringUntilEOF(body, *request.getStream());
            if (request.get("Authorization", "").starts_with(valid_authorization))
            {
                std::lock_guard lock(accepted_body_mutex);
                accepted_body = body;
                sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, "");
                return;
            }
            response.setContentType("application/xml");
            const bool is_head = request.getMethod() == Poco::Net::HTTPRequest::HTTP_HEAD;
            sendHTTPBody(response, error_status, is_head ? "" :
                R"(<?xml version="1.0" encoding="UTF-8"?><Error><Code>)" + error_code + "</Code><Message>Rejected</Message></Error>");
        })
        , uri(http.getUrl() + "/IOTestAwsS3ClientRefreshableCredentials/test.txt")
    {
    }

    DB::StorageCredentialsProviderPtr createKeysProvider()
    {
        return createStorageCredentialsProvider(createKeys("first"), [this]
        {
            ++fetches;
            return createKeys("refreshed");
        });
    }

    std::shared_ptr<const DB::S3::Client> createClient(DB::S3::CredentialsConfiguration credentials_configuration) const
    {
        auto client_configuration = createFiberTestClientConfiguration("eu-west-1");
        client_configuration.endpoint_override = uri.endpoint;
        return DB::S3::ClientFactory::instance().create(
            client_configuration,
            DB::S3::ClientSettings{.use_virtual_addressing = uri.is_virtual_hosted_style},
            /* access_key_id = */ "",
            /* secret_access_key = */ "",
            /* server_side_encryption_customer_key_base64 = */ "",
            {},
            {},
            std::move(credentials_configuration));
    }

    std::string getAcceptedBody() const
    {
        std::lock_guard lock(accepted_body_mutex);
        return accepted_body;
    }

    std::atomic<size_t> requests = 0;
    std::atomic<size_t> fetches = 0;
    /// Written by a server thread. The client receives the answer after the write, but TSan does not see an order through the socket.
    mutable std::mutex accepted_body_mutex;
    std::string accepted_body;
    FunctionHTTPServer http;
    DB::S3::URI uri;
};

using HTTPStatus = Poco::Net::HTTPResponse::HTTPStatus;

constexpr auto REFRESHED_KEY = "AWS4-HMAC-SHA256 Credential=refreshed_access_key/";
constexpr auto UNKNOWN_KEY = "AWS4-HMAC-SHA256 Credential=unknown_access_key/";

}

/// The client gets new credentials from the provider and repeats the request with them: reads, writes (with the same body) and `HEAD`.
TEST(IOTestAwsS3Client, RejectedCredentialsAreRefreshed)
{
    initializeFiberSchedulerForTests();
    const std::vector<std::pair<std::string, HTTPStatus>> errors{
        {"ExpiredToken", HTTPStatus::HTTP_BAD_REQUEST},
        {"AccessDenied", HTTPStatus::HTTP_FORBIDDEN},
        {"InvalidAccessKeyId", HTTPStatus::HTTP_FORBIDDEN},
        {"SignatureDoesNotMatch", HTTPStatus::HTTP_FORBIDDEN}};
    const std::string body = "the body of the object";

    for (const auto & [error_code, status] : errors)
    {
        SCOPED_TRACE(error_code);
        RefreshableCredentialsTest test(error_code, status, REFRESHED_KEY);

        auto client = test.createClient({.credentials_provider = test.createKeysProvider()});
        EXPECT_NO_THROW(doReadRequest(client, test.uri));
        EXPECT_EQ(test.fetches, 1);
        EXPECT_EQ(test.requests, 2);
        /// The refreshed credentials stay in use.
        EXPECT_NO_THROW(doReadRequest(client, test.uri));
        EXPECT_EQ(test.fetches, 1);
        EXPECT_EQ(test.requests, 3);

        client = test.createClient({.credentials_provider = test.createKeysProvider()});
        EXPECT_NO_THROW(DB::S3::getObjectInfo(*client, test.uri.bucket, test.uri.key));
        EXPECT_EQ(test.fetches, 2);

        client = test.createClient({.credentials_provider = test.createKeysProvider()});
        EXPECT_EQ(Silk::runBlocking([&]
        {
            DB::S3::S3RequestSettings request_settings;
            request_settings[DB::S3RequestSetting::max_unexpected_write_error_retries] = 1;
            DB::WriteBufferFromS3 write_buffer(client, test.uri.bucket, test.uri.key, DB::DBMS_DEFAULT_BUFFER_SIZE, request_settings, {});
            write_buffer.write(body.data(), body.size());
            write_buffer.finalize();
            return 0;
        }), 0);
        EXPECT_EQ(test.fetches, 3);
        EXPECT_EQ(test.getAcceptedBody(), body);
    }
}

/// New credentials do not help: the request is repeated once. An object that does not exist is not a reason to refresh.
TEST(IOTestAwsS3Client, RejectedCredentialsAreRefreshedOncePerRequest)
{
    initializeFiberSchedulerForTests();

    RefreshableCredentialsTest denied("AccessDenied", HTTPStatus::HTTP_FORBIDDEN, UNKNOWN_KEY);
    auto client = denied.createClient({.credentials_provider = denied.createKeysProvider()});
    EXPECT_THROW(doReadRequest(client, denied.uri), DB::S3Exception);
    EXPECT_EQ(denied.fetches, 1);
    EXPECT_EQ(denied.requests, 2);
    EXPECT_THROW(DB::S3::getObjectInfo(*client, denied.uri.bucket, denied.uri.key), DB::S3Exception);
    EXPECT_EQ(denied.fetches, 2);
    EXPECT_EQ(denied.requests, 4);

    RefreshableCredentialsTest missing("NoSuchKey", HTTPStatus::HTTP_NOT_FOUND, UNKNOWN_KEY);
    client = missing.createClient({.credentials_provider = missing.createKeysProvider()});
    EXPECT_FALSE(DB::S3::objectExists(*client, missing.uri.bucket, missing.uri.key));
    EXPECT_EQ(missing.fetches, 0);
    EXPECT_EQ(missing.requests, 1);
}

/// The source has no new credentials: the current ones stay in use, and the error of S3 is reported.
TEST(IOTestAwsS3Client, RejectedCredentialsStayIfSourceHasNoNewOnes)
{
    initializeFiberSchedulerForTests();
    RefreshableCredentialsTest test("ExpiredToken", HTTPStatus::HTTP_BAD_REQUEST, REFRESHED_KEY);
    auto client = test.createClient({.credentials_provider = createStorageCredentialsProvider(createKeys("first"), [] { return std::nullopt; })});
    EXPECT_THROW(doReadRequest(client, test.uri), DB::S3Exception);
    EXPECT_EQ(client->getCredentials().access_key_id, "first_access_key");
    /// There is nothing to repeat the request with.
    EXPECT_EQ(test.requests, 1);
}

/// Requests that were made with the same credentials refresh them once, even if S3 rejects some of them after the refresh.
TEST(IOTestAwsS3Client, LateRejectionDoesNotRefreshCredentialsAgain)
{
    size_t fetches = 0;
    auto provider = createStorageCredentialsProvider(createKeys("first"), [&]
    {
        ++fetches;
        return createKeys("refreshed");
    });

    const auto generation = provider->getGeneration();
    EXPECT_TRUE(provider->refreshRejected(generation));
    EXPECT_TRUE(provider->refreshRejected(generation));
    EXPECT_EQ(fetches, 1);
    EXPECT_EQ(std::get<DB::AWSKeys>(provider->get().value).access_key_id, "refreshed_access_key");

    EXPECT_TRUE(provider->refreshRejected(provider->getGeneration()));
    EXPECT_EQ(fetches, 2);
}

/// A refresh can take long, so the current credentials stay available during it.
TEST(IOTestAwsS3Client, CredentialsAreAvailableDuringRefresh)
{
    DB::StorageCredentialsProviderPtr provider;
    std::string access_key_id_during_refresh;
    UInt64 generation_during_refresh = 0;
    provider = createStorageCredentialsProvider(createKeys("first"), [&]
    {
        access_key_id_during_refresh = std::get<DB::AWSKeys>(provider->get().value).access_key_id;
        generation_during_refresh = provider->getGeneration();
        return createKeys("refreshed");
    });

    const auto generation = provider->getGeneration();
    EXPECT_TRUE(provider->refreshRejected(generation));
    EXPECT_EQ(access_key_id_during_refresh, "first_access_key");
    EXPECT_EQ(generation_during_refresh, generation);
    EXPECT_EQ(std::get<DB::AWSKeys>(provider->get().value).access_key_id, "refreshed_access_key");
}

/// A client is built for one kind of credentials, so the source cannot change it.
TEST(IOTestAwsS3Client, SourceCannotChangeTypeOfCredentials)
{
    auto provider = createStorageCredentialsProvider(createKeys("first"), [] { return DB::StorageCredentials{DB::BearerToken{DB::SecretString("token")}}; });
    EXPECT_THROW((void)provider->refreshRejected(provider->getGeneration()), DB::Exception);
    EXPECT_EQ(std::get<DB::AWSKeys>(provider->get().value).access_key_id, "first_access_key");
}

/// The token of GCS is in the `Authorization` header, and the requests are not signed.
TEST(IOTestAwsS3Client, RejectedGCSTokenIsRefreshed)
{
    initializeFiberSchedulerForTests();
    RefreshableCredentialsTest test("AuthenticationRequired", HTTPStatus::HTTP_UNAUTHORIZED, "Bearer refreshed_token");
    auto create_client = [&]
    {
        auto provider = createStorageCredentialsProvider(DB::StorageCredentials{DB::BearerToken{DB::SecretString("first_token")}}, [&]
        {
            ++test.fetches;
            return DB::StorageCredentials{DB::BearerToken{DB::SecretString("refreshed_token")}};
        });
        return test.createClient({.no_sign_request = true, .credentials_provider = provider});
    };

    auto client = create_client();
    EXPECT_NO_THROW(doReadRequest(client, test.uri));
    EXPECT_NO_THROW(doWriteRequest(client, test.uri));
    EXPECT_EQ(test.fetches, 1);

    EXPECT_NO_THROW(DB::S3::getObjectInfo(*create_client(), test.uri.bucket, test.uri.key));
    EXPECT_EQ(test.fetches, 2);
}

/// With `role_arn`, the provider gives the credentials that sign the `AssumeRole` request, so they are refreshed too.
TEST(IOTestAwsS3Client, RejectedRoleCredentialsRefreshBaseCredentials)
{
    initializeFiberSchedulerForTests();
    FunctionHTTPServer sts([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        const bool refreshed = getCredentialString(request).starts_with("Credential=refreshed_access_key/");
        std::optional<StsRequestInfo> request_info;
        MockStsRequestHandler(request_info, refreshed ? "refreshed_role_access_key" : "first_role_access_key", "role_secret_key")
            .handleRequest(request, response, ProfileEvents::end());
    });

    RefreshableCredentialsTest test(
        "ExpiredToken", HTTPStatus::HTTP_BAD_REQUEST, "AWS4-HMAC-SHA256 Credential=refreshed_role_access_key/");
    auto client = test.createClient({
        .role_arn = "arn::role/refreshable_base_role",
        .sts_endpoint_override = sts.getUrl(),
        .credentials_provider = test.createKeysProvider()});
    EXPECT_NO_THROW(doReadRequest(client, test.uri));
    EXPECT_EQ(test.fetches, 1);
    EXPECT_EQ(test.requests, 2);
}

/// STS rejects the base credentials A, for example catalog keys that expired before the role session, and accepts the
/// refreshed base credentials B. The request runs in a fiber, where a failed `AssumeRole` fails it before S3 is asked.
TEST(IOTestAwsS3Client, RejectedBaseCredentialsAreRefreshedForAssumeRole)
{
    initializeFiberSchedulerForTests();
    const std::vector<std::pair<std::string, HTTPStatus>> errors{
        {"ExpiredToken", HTTPStatus::HTTP_BAD_REQUEST},
        {"InvalidClientTokenId", HTTPStatus::HTTP_FORBIDDEN}};

    for (const auto & [error_code, status] : errors)
    {
        SCOPED_TRACE(error_code);
        std::atomic<size_t> sts_requests = 0;
        FunctionHTTPServer sts([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
        {
            ++sts_requests;
            if (getCredentialString(request).starts_with("Credential=refreshed_access_key/"))
            {
                std::optional<StsRequestInfo> request_info;
                MockStsRequestHandler(request_info, "rejected_base_role_access_key", "role_secret_key")
                    .handleRequest(request, response, ProfileEvents::end());
                return;
            }
            std::string body;
            DB::readStringUntilEOF(body, *request.getStream());
            response.setContentType("text/xml");
            sendHTTPBody(response, status,
                R"(<ErrorResponse><Error><Type>Sender</Type><Code>)" + error_code
                    + R"(</Code><Message>Rejected</Message></Error><RequestId>1</RequestId></ErrorResponse>)");
        });

        RefreshableCredentialsTest test(
            "ExpiredToken", HTTPStatus::HTTP_BAD_REQUEST, "AWS4-HMAC-SHA256 Credential=rejected_base_role_access_key/");
        auto client = test.createClient({
            .role_arn = "arn::role/rejected_base_role",
            .sts_endpoint_override = sts.getUrl(),
            .credentials_provider = test.createKeysProvider()});

        EXPECT_NO_THROW(EXPECT_EQ(Silk::runBlocking([&]
        {
            doReadRequest(client, test.uri);
            return 0;
        }), 0));
        EXPECT_EQ(test.fetches, 1);
        EXPECT_EQ(sts_requests, 2);
        /// S3 did not reject the role credentials.
        EXPECT_EQ(test.requests, 1);
    }
}

/// Concurrent fibers that need assumed role credentials wait for one `AssumeRole` refresh, which the STS endpoint holds
/// until all of them have started, and sign their requests with its credentials. If the refresh held a native lock
/// across the STS request, the fibers waiting for that lock would block every scheduler thread.
TEST(IOTestAwsS3Client, AssumeRoleRefreshInConcurrentFibers)
{
    initializeFiberSchedulerForTests();

    /// The first credentials are answered at once, the refresh in fibers waits for `release`.
    Poco::Event release(/* autoReset = */ false);
    release.set();
    std::atomic<bool> refreshing = false;
    std::atomic<size_t> sts_requests = 0;
    FunctionHTTPServer sts([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        ++sts_requests;
        const std::string role_access_key = refreshing ? "refreshed_role_access_key" : "first_role_access_key";
        release.wait();
        std::optional<StsRequestInfo> request_info;
        MockStsRequestHandler(request_info, role_access_key, "role_secret_key").handleRequest(request, response, ProfileEvents::end());
    });

    const size_t fiber_count = getFiberCountAboveSchedulerThreads();
    std::atomic<size_t> requests_signed_with_refreshed_credentials = 0;
    std::atomic<size_t> other_requests = 0;
    /// A thread per fiber: the server refuses, not queues, a connection it may start a thread for while its pool has none free.
    FunctionHTTPServer http([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        if (getCredentialString(request).starts_with("Credential=refreshed_role_access_key/"))
            ++requests_signed_with_refreshed_credentials;
        else
            ++other_requests;
        sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, "");
    }, /* max_threads = */ static_cast<int>(fiber_count));

    const DB::S3::URI uri(http.getUrl() + "/IOTestAwsS3ClientAssumeRoleRefreshInConcurrentFibers/test.txt");
    /// The role is unique, so the provider is not shared with other tests through the credentials cache.
    const std::string role_arn = "arn::role/fiber_concurrent_refresh_role";
    auto client = createAssumeRoleTestClient(uri, sts.getUrl(), role_arn);
    ASSERT_TRUE(client);

    /// The provider of the client, which the credentials cache returns for the same role, endpoint and explicit credentials.
    auto provider = DB::S3::getCredentialsProvider(
        createFiberTestClientConfiguration("eu-west-1"),
        DB::AWS::Credentials("ACCESS_KEY_ID", "SECRET_ACCESS_KEY"),
        createAssumeRoleCredentialsConfiguration(sts.getUrl(), role_arn));
    EXPECT_EQ(provider->getCredentials().access_key_id, "first_role_access_key");

    provider->setNeedRefresh();
    refreshing = true;
    release.reset();
    const size_t sts_requests_before = sts_requests;

    runFibersAndReleaseWhenAllStarted(fiber_count, release, [&](size_t) { doReadRequest(client, uri); });

    EXPECT_EQ(sts_requests, sts_requests_before + 1);
    EXPECT_GE(requests_signed_with_refreshed_credentials, fiber_count);
    EXPECT_EQ(other_requests, 0);
}

namespace
{

/// An IMDS credentials provider with the client configuration of the other fiber tests. `S3CredentialsProviderChain`
/// uses shorter timeouts and fewer retries for IMDS.
std::unique_ptr<DB::S3::AWSInstanceProfileCredentialsProvider> createInstanceProfileTestProvider(const std::string & imds_url)
{
    auto metadata_client = std::make_shared<DB::S3::AWSEC2MetadataClient>(createFiberTestClientConfiguration(""), imds_url.c_str());
    auto config_loader = std::make_shared<DB::S3::AWSEC2InstanceProfileConfigLoader>(metadata_client, /* use_secure_pull = */ true);
    return std::make_unique<DB::S3::AWSInstanceProfileCredentialsProvider>(config_loader);
}

}

/// EC2 IMDS in fibers: concurrent callers wait on the provider's mutex while the first one is suspended in
/// IMDS I/O, which is held until all fibers have started, and all of them get the credentials of one refresh.
TEST(IOTestAwsS3Client, InstanceProfileCredentialsInConcurrentFibers)
{
    initializeFiberSchedulerForTests();

    Poco::Event release(/* autoReset = */ false);
    std::atomic<size_t> token_requests = 0;
    std::atomic<size_t> credentials_requests = 0;
    std::atomic<size_t> requests_without_token = 0;
    const std::string credentials_resource = DB::S3::AWSEC2MetadataClient::EC2_SECURITY_CREDENTIALS_RESOURCE;

    FunctionHTTPServer imds([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        const std::string path = Poco::URI(request.getURI()).getPath();
        if (path == DB::S3::AWSEC2MetadataClient::EC2_IMDS_TOKEN_RESOURCE)
        {
            ++token_requests;
            /// Holds the refresh in I/O until all fibers have started.
            release.wait();
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, "imds_token");
            return;
        }
        if (request.get(DB::S3::AWSEC2MetadataClient::EC2_IMDS_TOKEN_HEADER, "") != "imds_token")
            ++requests_without_token;
        if (path == credentials_resource)
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, "fiber-role");
        else if (path == credentials_resource + "/fiber-role")
        {
            ++credentials_requests;
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, FIBER_TEST_CREDENTIALS_JSON);
        }
        else
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, "");
    });

    auto provider = createInstanceProfileTestProvider(imds.getUrl());

    const size_t fiber_count = getFiberCountAboveSchedulerThreads();
    std::vector<String> access_keys(fiber_count);
    runFibersAndReleaseWhenAllStarted(fiber_count, release, [&](size_t i)
    {
        access_keys[i] = provider->getCredentials().access_key_id;
    });

    for (const auto & access_key : access_keys)
        EXPECT_EQ(access_key, "fiber_access_key");
    EXPECT_EQ(token_requests, 1);
    EXPECT_EQ(credentials_requests, 1);
    EXPECT_EQ(requests_without_token, 0);
}

/// The AWS SDK dropped the empty segments of a path, so an IMDS endpoint with a trailing slash worked:
/// the resources are requested as `/latest/...`, not as `//latest/...`.
TEST(IOTestAwsS3Client, InstanceProfileEndpointWithTrailingSlash)
{
    std::atomic<size_t> unknown_requests = 0;
    const std::string credentials_resource = DB::S3::AWSEC2MetadataClient::EC2_SECURITY_CREDENTIALS_RESOURCE;

    FunctionHTTPServer imds([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        const std::string path = Poco::URI(request.getURI()).getPath();
        if (path == DB::S3::AWSEC2MetadataClient::EC2_IMDS_TOKEN_RESOURCE)
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, "imds_token");
        else if (path == credentials_resource)
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, "fiber-role");
        else if (path == credentials_resource + "/fiber-role")
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, FIBER_TEST_CREDENTIALS_JSON);
        else
        {
            ++unknown_requests;
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, "");
        }
    });

    auto provider = createInstanceProfileTestProvider(imds.getUrl() + "/");
    EXPECT_EQ(provider->getCredentials().access_key_id, "fiber_access_key");
    EXPECT_EQ(unknown_requests, 0);
}

namespace
{

void writeProfileCredentials(const std::filesystem::path & file, std::string_view access_key)
{
    std::ofstream out(file);
    out << "[default]\naws_access_key_id = " << access_key << "\naws_secret_access_key = profile_secret_key\n";
}

/// Leaves a profile file in a temporary directory the only source of credentials of `S3CredentialsProviderChain`.
class ProfileFileOnlyEnvironment
{
public:
    ProfileFileOnlyEnvironment()
    {
        std::filesystem::remove_all(directory);
        std::filesystem::create_directories(directory);
        /// The config and credentials files are read once per process and kept, so they are read again from the files of
        /// this environment here, and from the original ones when the variables are restored.
        DB::AWS::reloadCachedProfileFiles();
    }

    ~ProfileFileOnlyEnvironment() { std::filesystem::remove_all(directory); }

    std::unique_ptr<DB::S3::S3CredentialsProviderChain> createChain() const
    {
        return std::make_unique<DB::S3::S3CredentialsProviderChain>(
            client_configuration, DB::AWS::Credentials{}, credentials_configuration);
    }

    const std::filesystem::path directory = std::filesystem::temp_directory_path()
        / fmt::format("clickhouse_profile_credentials_for_gtest_{}", ::getpid());
    const std::filesystem::path credentials_file = directory / "credentials";
    const std::filesystem::path config_file = directory / "config";

private:
    /// Declared before the variables, so it runs after they are restored.
    struct ReloadOnDestruction
    {
        ~ReloadOnDestruction() { DB::AWS::reloadCachedProfileFiles(); }
    } reload_on_destruction;

    ScopedEnvVarForAwsS3ClientTests credentials_file_env{"AWS_SHARED_CREDENTIALS_FILE", credentials_file.string()};
    ScopedEnvVarForAwsS3ClientTests config_file_env{"AWS_CONFIG_FILE", config_file.string()};
    ScopedEnvVarForAwsS3ClientTests imds_disabled_env{"AWS_EC2_METADATA_DISABLED", "true"};
    ScopedEnvVarForAwsS3ClientTests access_key_env{"AWS_ACCESS_KEY_ID", ""};
    ScopedEnvVarForAwsS3ClientTests secret_key_env{"AWS_SECRET_ACCESS_KEY", ""};
    ScopedEnvVarForAwsS3ClientTests profile_env{"AWS_PROFILE", ""};
    ScopedEnvVarForAwsS3ClientTests default_profile_env{"AWS_DEFAULT_PROFILE", ""};
    ScopedEnvVarForAwsS3ClientTests role_env{"AWS_ROLE_ARN", ""};
    ScopedEnvVarForAwsS3ClientTests token_file_env{"AWS_WEB_IDENTITY_TOKEN_FILE", ""};
    ScopedEnvVarForAwsS3ClientTests ecs_relative_uri_env{"AWS_CONTAINER_CREDENTIALS_RELATIVE_URI", ""};
    ScopedEnvVarForAwsS3ClientTests ecs_full_uri_env{"AWS_CONTAINER_CREDENTIALS_FULL_URI", ""};

    const DB::S3::PocoHTTPClientConfiguration client_configuration = createFiberTestClientConfiguration("eu-west-1");
    const DB::S3::CredentialsConfiguration credentials_configuration{
        .use_environment_credentials = true,
        .use_insecure_imds_request = false,
        .forbid_implicit_credentials = false,
    };
};

}

/// The provider of the credentials from the profile files, as `S3CredentialsProviderChain` uses it, on a thread and in
/// a fiber: a missing file gives no credentials, and a file created later is read after an invalidation, not before the
/// refresh interval has passed.
TEST(IOTestAwsS3Client, ProfileFileCredentialsOnThreadAndInFiber)
{
    initializeFiberSchedulerForTests();
    const ProfileFileOnlyEnvironment environment;

    const auto check_profile_file_credentials = [&](std::string_view access_key)
    {
        std::filesystem::remove(environment.credentials_file);
        auto chain = environment.createChain();
        EXPECT_TRUE(chain->getCredentials().isEmpty());

        writeProfileCredentials(environment.credentials_file, access_key);
        /// The missing file was loaded just now, so the next load waits for the refresh interval.
        EXPECT_TRUE(chain->getCredentials().isEmpty());

        chain->setNeedRefresh();
        const auto credentials = chain->getCredentials();
        EXPECT_EQ(credentials.access_key_id, access_key);
        EXPECT_EQ(std::string_view(credentials.secret_access_key), "profile_secret_key");
    };

    check_profile_file_credentials("thread_profile_access_key");

    bool inside_fiber = false;
    EXPECT_EQ(Silk::runBlocking([&]
    {
        inside_fiber = Silk::isInsideFiber();
        check_profile_file_credentials("fiber_profile_access_key");
        return 0;
    }), 0);
    EXPECT_TRUE(inside_fiber);
}

/// An invalidation that starts while the profile file provider reads the file is not cleared when that read completes:
/// `setNeedRefresh` waits for the refresh, so the next lookup reads the file again. The file is a FIFO, so the refresh
/// stays in the read until the test writes the credentials.
TEST(IOTestAwsS3Client, ProfileFileInvalidationDuringRefreshIsKept)
{
    initializeFiberSchedulerForTests();
    const ProfileFileOnlyEnvironment environment;
    const auto & credentials_file = environment.credentials_file;

    writeProfileCredentials(credentials_file, "first_profile_access_key");
    auto chain = environment.createChain();
    EXPECT_EQ(chain->getCredentials().access_key_id, "first_profile_access_key");

    std::filesystem::remove(credentials_file);
    ASSERT_EQ(::mkfifo(credentials_file.c_str(), 0600), 0) << errnoToString();
    chain->setNeedRefresh();
    {
        Poco::Event invalidation_started(/* autoReset = */ false);
        std::array<silk::FiberFuture, 2> fibers;
        size_t spawned = 0;
        /// The fibers use the locals of this scope, so they finish before it ends. The writer below is destroyed first,
        /// which ends the read of the refresh.
        SCOPE_EXIT({
            for (size_t i = 0; i < spawned; ++i)
                EXPECT_EQ(fibers[i].wait(), 0);
        });

        ASSERT_EQ(Silk::spawn([&] { chain->getCredentials(); return 0; }, fibers[spawned]), 0);
        ++spawned;
        /// Opening a FIFO for writing waits for its reader, so the refresh is in the read once this returns.
        std::ofstream writer(credentials_file);

        ASSERT_EQ(Silk::spawn([&]
        {
            invalidation_started.set();
            chain->setNeedRefresh();
            return 0;
        }, fibers[spawned]), 0);
        ++spawned;
        /// As in `AssumeRoleInvalidationDuringRefreshIsKept`, this can pass without the wait in `setNeedRefresh` only if
        /// that fiber is suspended for longer than the read takes; it cannot fail with it.
        ASSERT_TRUE(invalidation_started.tryWait(60'000)) << "The invalidation did not start within 60 seconds";

        writer << "[default]\naws_access_key_id = second_profile_access_key\naws_secret_access_key = profile_secret_key\n";
    }

    std::filesystem::remove(credentials_file);
    writeProfileCredentials(credentials_file, "third_profile_access_key");
    EXPECT_EQ(chain->getCredentials().access_key_id, "third_profile_access_key");
}

namespace
{

const std::string SSO_TEST_CREDENTIALS_JSON = R"({"roleCredentials": {"accessKeyId": "sso_access_key", "secretAccessKey": "sso_secret_key", "sessionToken": "sso_session_token", "expiration": 4102444800000, "accountId": "123456789012"}})";

/// Makes the `default` profile of `environment` use an SSO session with a cached token that does not expire soon, so the
/// provider reads the token and does not refresh it. The SSO region differs from the region of the client, as the
/// provider must use the region of the session.
void writeSSOSessionProfile(const ProfileFileOnlyEnvironment & environment)
{
    std::ofstream(environment.config_file)
        << "[default]\nsso_session = fiber-session\nsso_account_id = 123456789012\nsso_role_name = fiber-role\n"
           "[sso-session fiber-session]\nsso_region = us-east-2\nsso_start_url = https://fiber.awsapps.com/start\n";
    DB::AWS::reloadCachedProfileFiles();

    /// The token is looked for next to the credentials file, in a file named after the SHA-1 of the session name,
    /// where `aws sso login` leaves it. This is the SHA-1 of `fiber-session`, in hex.
    const auto cache_directory = environment.directory / "sso" / "cache";
    std::filesystem::create_directories(cache_directory);
    const std::string token_file_name = "c767cc60686d19be1b93e462b84bbee77dae7041";
    std::ofstream(cache_directory / (token_file_name + ".json"))
        << R"({"accessToken": "sso_access_token", "expiresAt": "2100-01-01T00:00:00Z"})";
}

/// `SSOCredentialsProvider::reload` sends the credentials request over HTTPS to the portal address of AWS, so the
/// request reaches the test server through an HTTP proxy without tunneling, as in `makeClientTalkingToMockGCS`: the portal
/// host is not resolved, and there is no TLS. The provider is created directly, because `S3CredentialsProviderChain`
/// creates its SSO provider with its own client configuration.
std::unique_ptr<DB::S3::SSOCredentialsProvider> createSSOTestProvider(const FunctionHTTPServer & portal)
{
    auto client_configuration = createFiberTestClientConfiguration("eu-west-1");
    const UInt16 proxy_port = Poco::URI(portal.getUrl()).getPort();
    client_configuration.per_request_configuration = [proxy_port]
    {
        return DB::ProxyConfiguration{
            .host = "127.0.0.1",
            .protocol = DB::ProxyConfiguration::Protocol::HTTP,
            .port = proxy_port,
            .original_request_protocol = DB::ProxyConfiguration::Protocol::HTTPS,
        };
    };
    return std::make_unique<DB::S3::SSOCredentialsProvider>(std::move(client_configuration), /* expiration_window_seconds = */ 120);
}

bool isSSOCredentialsRequest(const DB::HTTPServerRequest & request)
{
    const Poco::URI uri(request.getURI());
    const auto parameters = uri.getQueryParameters();
    const auto has_parameter = [&](const std::string & name, const std::string & value)
    {
        return std::ranges::find(parameters, std::pair{name, value}) != parameters.end();
    };
    return uri.getScheme() == "https" && uri.getHost() == "portal.sso.us-east-2.amazonaws.com"
        && uri.getPath() == "/federation/credentials" && has_parameter("account_id", "123456789012")
        && has_parameter("role_name", "fiber-role") && request.get("x-amz-sso_bearer_token", "") == "sso_access_token";
}

}

/// Concurrent fibers wait for one SSO refresh, which reads the cached token of the SSO session and asks the SSO portal
/// for the role credentials.
TEST(IOTestAwsS3Client, SSOCredentialsInConcurrentFibers)
{
    initializeFiberSchedulerForTests();
    const ProfileFileOnlyEnvironment environment;
    writeSSOSessionProfile(environment);

    Poco::Event release(/* autoReset = */ false);
    std::atomic<size_t> credentials_requests = 0;
    std::atomic<size_t> unexpected_requests = 0;
    FunctionHTTPServer portal([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        if (!isSSOCredentialsRequest(request))
        {
            ++unexpected_requests;
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, "");
            return;
        }
        ++credentials_requests;
        /// Holds the refresh in I/O until all fibers have started.
        release.wait();
        sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, SSO_TEST_CREDENTIALS_JSON);
    });
    auto provider = createSSOTestProvider(portal);

    const size_t fiber_count = getFiberCountAboveSchedulerThreads();
    std::vector<String> access_keys(fiber_count);
    runFibersAndReleaseWhenAllStarted(fiber_count, release, [&](size_t i)
    {
        access_keys[i] = provider->getCredentials().access_key_id;
    });

    for (const auto & access_key : access_keys)
        EXPECT_EQ(access_key, "sso_access_key");
    EXPECT_EQ(credentials_requests, 1);
    EXPECT_EQ(unexpected_requests, 0);
}

/// An invalidation that starts while an SSO refresh waits for the SSO portal is not cleared when that refresh completes:
/// `setNeedRefresh` waits for the refresh, so the next lookup asks the portal again.
TEST(IOTestAwsS3Client, SSOInvalidationDuringRefreshIsKept)
{
    initializeFiberSchedulerForTests();
    const ProfileFileOnlyEnvironment environment;
    writeSSOSessionProfile(environment);

    Poco::Event portal_entered(/* autoReset = */ false);
    Poco::Event release(/* autoReset = */ false);
    release.set();
    std::atomic<size_t> credentials_requests = 0;
    FunctionHTTPServer portal([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        if (!isSSOCredentialsRequest(request))
        {
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, "");
            return;
        }
        ++credentials_requests;
        portal_entered.set();
        release.wait();
        sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, SSO_TEST_CREDENTIALS_JSON);
    });
    auto provider = createSSOTestProvider(portal);
    ASSERT_EQ(provider->getCredentials().access_key_id, "sso_access_key");

    provider->setNeedRefresh();
    portal_entered.reset();
    release.reset();
    {
        Poco::Event invalidation_started(/* autoReset = */ false);
        std::array<silk::FiberFuture, 2> fibers;
        size_t spawned = 0;
        /// The fibers use the locals of this scope, so they are released and finish before it ends.
        SCOPE_EXIT({
            release.set();
            for (size_t i = 0; i < spawned; ++i)
                EXPECT_EQ(fibers[i].wait(), 0);
        });

        ASSERT_EQ(Silk::spawn([&] { provider->getCredentials(); return 0; }, fibers[spawned]), 0);
        ++spawned;
        ASSERT_TRUE(portal_entered.tryWait(60'000)) << "The refresh did not reach the SSO portal within 60 seconds";

        ASSERT_EQ(Silk::spawn([&]
        {
            invalidation_started.set();
            provider->setNeedRefresh();
            return 0;
        }, fibers[spawned]), 0);
        ++spawned;
        /// As in `AssumeRoleInvalidationDuringRefreshIsKept`, this can pass without the wait in `setNeedRefresh` only if
        /// that fiber is suspended for longer than the portal answer takes; it cannot fail with it.
        ASSERT_TRUE(invalidation_started.tryWait(60'000)) << "The invalidation did not start within 60 seconds";
    }

    const size_t credentials_requests_before = credentials_requests;
    EXPECT_EQ(provider->getCredentials().access_key_id, "sso_access_key");
    EXPECT_EQ(credentials_requests, credentials_requests_before + 1);
}

/// The credentials are refreshed some time before they expire. A refresh that gets no credentials from the SSO portal
/// leaves the current ones, which are good until they expire, and the next lookup asks the portal again.
/// The credentials that a service has rejected are not kept that way.
TEST(IOTestAwsS3Client, SSOFailedRefreshKeepsValidCredentials)
{
    initializeFiberSchedulerForTests();
    const ProfileFileOnlyEnvironment environment;
    writeSSOSessionProfile(environment);

    /// The credentials expire inside the window of 120 seconds of the provider, so every lookup asks for new ones.
    const auto expiration = std::chrono::system_clock::now() + std::chrono::seconds(100);
    const std::string expiring_credentials = fmt::format(
        R"({{"roleCredentials": {{"accessKeyId": "sso_access_key", "secretAccessKey": "sso_secret_key", "sessionToken": "sso_session_token", "expiration": {}}}}})",
        std::chrono::duration_cast<std::chrono::milliseconds>(expiration.time_since_epoch()).count());

    std::atomic<size_t> credentials_requests = 0;
    FunctionHTTPServer portal([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        if (!isSSOCredentialsRequest(request))
        {
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, "");
            return;
        }
        /// Only the first request gets credentials: the others get a document without them.
        sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, credentials_requests++ == 0 ? expiring_credentials : "{}");
    });
    auto provider = createSSOTestProvider(portal);

    const auto credentials = provider->getCredentials();
    ASSERT_EQ(credentials.access_key_id, "sso_access_key");
    EXPECT_EQ(credentials_requests, 1);

    EXPECT_EQ(provider->getCredentials(), credentials);
    EXPECT_EQ(credentials_requests, 2);
    EXPECT_EQ(provider->getCredentials(), credentials);
    EXPECT_EQ(credentials_requests, 3);

    provider->setNeedRefresh();
    EXPECT_TRUE(provider->getCredentials().isEmpty());
    EXPECT_EQ(credentials_requests, 4);
}

/// The cached access token of an SSO session lives for an hour, and the refresh token next to it for much longer.
/// A process that starts when the access token has expired already gets a new one for the refresh token,
/// and asks for the role credentials with it.
TEST(IOTestAwsS3Client, SSOExpiredCachedTokenIsRefreshed)
{
    initializeFiberSchedulerForTests();
    const ProfileFileOnlyEnvironment environment;
    writeSSOSessionProfile(environment);

    /// The file as `aws sso login` has left it, a long time ago.
    const auto token_file = environment.directory / "sso" / "cache" / "c767cc60686d19be1b93e462b84bbee77dae7041.json";
    std::ofstream(token_file)
        << R"({"accessToken": "expired_access_token", "expiresAt": "2020-01-01T00:00:00Z", "refreshToken": "old_refresh_token", )"
           R"("clientId": "the_client_id", "clientSecret": "the_client_secret", "registrationExpiresAt": "2100-01-01T00:00:00Z", )"
           R"("region": "us-east-2", "startUrl": "https://fiber.awsapps.com/start"})";

    std::atomic<size_t> token_requests = 0;
    std::atomic<size_t> credentials_requests = 0;
    std::atomic<size_t> unexpected_requests = 0;
    std::mutex token_request_mutex;
    std::string token_request_body;
    FunctionHTTPServer portal([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        const Poco::URI uri(request.getURI());
        if (request.getMethod() == "POST" && uri.getHost() == "oidc.us-east-2.amazonaws.com" && uri.getPath() == "/token")
        {
            ++token_requests;
            {
                std::lock_guard lock(token_request_mutex);
                token_request_body = DB::readRequestBody(request);
            }
            sendHTTPBody(
                response,
                Poco::Net::HTTPResponse::HTTP_OK,
                R"({"accessToken": "new_access_token", "expiresIn": 3600, "refreshToken": "new_refresh_token", "tokenType": "Bearer"})");
        }
        else if (uri.getHost() == "portal.sso.us-east-2.amazonaws.com" && uri.getPath() == "/federation/credentials"
            && request.get("x-amz-sso_bearer_token", "") == "new_access_token")
        {
            ++credentials_requests;
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, SSO_TEST_CREDENTIALS_JSON);
        }
        else
        {
            ++unexpected_requests;
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, "");
        }
    });
    auto provider = createSSOTestProvider(portal);

    EXPECT_EQ(provider->getCredentials().access_key_id, "sso_access_key");
    EXPECT_EQ(token_requests, 1);
    EXPECT_EQ(credentials_requests, 1);
    EXPECT_EQ(unexpected_requests, 0);
    {
        std::lock_guard lock(token_request_mutex);
        EXPECT_TRUE(token_request_body.contains("old_refresh_token")) << token_request_body;
        EXPECT_TRUE(token_request_body.contains("the_client_id")) << token_request_body;
        EXPECT_TRUE(token_request_body.contains("refresh_token")) << token_request_body;
    }

    /// The new tokens are in the file: the next refresh, of this process or of another one, needs the new refresh token.
    std::ifstream token_stream(token_file);
    const std::string written((std::istreambuf_iterator<char>(token_stream)), std::istreambuf_iterator<char>());
    EXPECT_TRUE(written.contains("new_access_token")) << written;
    EXPECT_TRUE(written.contains("new_refresh_token")) << written;
}

/// A failed IMDS load in a fiber gives no credentials instead of an error, because IMDS is a member of the credentials
/// chain that is unavailable outside EC2, and the next load waits for the refresh interval. After an invalidation the
/// credentials come from IMDSv1 when the token request fails.
TEST(IOTestAwsS3Client, InstanceProfileFailedLoadAndFallbackInFiber)
{
    initializeFiberSchedulerForTests();

    std::atomic<bool> credentials_available = false;
    std::atomic<size_t> requests = 0;
    const std::string credentials_resource = DB::S3::AWSEC2MetadataClient::EC2_SECURITY_CREDENTIALS_RESOURCE;
    FunctionHTTPServer imds([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        ++requests;
        const std::string path = Poco::URI(request.getURI()).getPath();
        /// The token request always fails, so the credentials can come only from IMDSv1.
        if (!credentials_available || path == DB::S3::AWSEC2MetadataClient::EC2_IMDS_TOKEN_RESOURCE)
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, "");
        else if (path == credentials_resource)
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, "fiber-role");
        else if (path == credentials_resource + "/fiber-role")
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, FIBER_TEST_CREDENTIALS_JSON);
        else
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, "");
    });
    auto provider = createInstanceProfileTestProvider(imds.getUrl());

    bool failed_load_is_empty = false;
    size_t requests_after_failed_load = 0;
    bool next_load_is_empty = false;
    size_t requests_after_next_load = 0;
    String access_key_after_invalidation;
    EXPECT_EQ(Silk::runBlocking([&]
    {
        failed_load_is_empty = provider->getCredentials().isEmpty();
        requests_after_failed_load = requests;
        next_load_is_empty = provider->getCredentials().isEmpty();
        requests_after_next_load = requests;

        credentials_available = true;
        provider->setNeedRefresh();
        access_key_after_invalidation = provider->getCredentials().access_key_id;
        return 0;
    }), 0);

    EXPECT_TRUE(failed_load_is_empty);
    EXPECT_GE(requests_after_failed_load, 1);
    EXPECT_TRUE(next_load_is_empty);
    EXPECT_EQ(requests_after_next_load, requests_after_failed_load);
    EXPECT_EQ(access_key_after_invalidation, "fiber_access_key");
}

/// An invalidation that starts while an IMDS refresh waits for its token is not cleared when that refresh completes:
/// `setNeedRefresh` waits for the refresh, so the next lookup asks IMDS again.
TEST(IOTestAwsS3Client, InstanceProfileInvalidationDuringRefreshIsKept)
{
    initializeFiberSchedulerForTests();

    Poco::Event token_entered(/* autoReset = */ false);
    Poco::Event release(/* autoReset = */ false);
    release.set();
    std::atomic<size_t> token_requests = 0;
    const std::string credentials_resource = DB::S3::AWSEC2MetadataClient::EC2_SECURITY_CREDENTIALS_RESOURCE;
    FunctionHTTPServer imds([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        const std::string path = Poco::URI(request.getURI()).getPath();
        if (path == DB::S3::AWSEC2MetadataClient::EC2_IMDS_TOKEN_RESOURCE)
        {
            ++token_requests;
            token_entered.set();
            release.wait();
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, "imds_token");
        }
        else if (path == credentials_resource)
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, "fiber-role");
        else if (path == credentials_resource + "/fiber-role")
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, FIBER_TEST_CREDENTIALS_JSON);
        else
            sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_NOT_FOUND, "");
    });
    auto provider = createInstanceProfileTestProvider(imds.getUrl());
    EXPECT_EQ(provider->getCredentials().access_key_id, "fiber_access_key");

    provider->setNeedRefresh();
    token_entered.reset();
    release.reset();
    {
        Poco::Event invalidation_started(/* autoReset = */ false);
        std::array<silk::FiberFuture, 2> fibers;
        size_t spawned = 0;
        /// The fibers use the locals of this scope, so they are released and finish before it ends.
        SCOPE_EXIT({
            release.set();
            for (size_t i = 0; i < spawned; ++i)
                EXPECT_EQ(fibers[i].wait(), 0);
        });

        ASSERT_EQ(Silk::spawn([&] { provider->getCredentials(); return 0; }, fibers[spawned]), 0);
        ++spawned;
        ASSERT_TRUE(token_entered.tryWait(60'000)) << "The refresh did not reach IMDS within 60 seconds";

        ASSERT_EQ(Silk::spawn([&]
        {
            invalidation_started.set();
            provider->setNeedRefresh();
            return 0;
        }, fibers[spawned]), 0);
        ++spawned;
        /// As in `AssumeRoleInvalidationDuringRefreshIsKept`, this can pass without the wait in `setNeedRefresh` only if
        /// that fiber is suspended for longer than the IMDS answer takes; it cannot fail with it.
        ASSERT_TRUE(invalidation_started.tryWait(60'000)) << "The invalidation did not start within 60 seconds";
    }

    const size_t token_requests_before = token_requests;
    provider->getCredentials();
    EXPECT_EQ(token_requests, token_requests_before + 1);
}

/// An invalidation that starts while an `AssumeRole` refresh waits for STS is not cleared when that refresh completes:
/// `setNeedRefresh` waits for the refresh, so the next lookup asks STS again.
TEST(IOTestAwsS3Client, AssumeRoleInvalidationDuringRefreshIsKept)
{
    initializeFiberSchedulerForTests();

    Poco::Event sts_entered(/* autoReset = */ false);
    Poco::Event release(/* autoReset = */ false);
    release.set();
    std::atomic<size_t> sts_requests = 0;
    FunctionHTTPServer sts([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        ++sts_requests;
        sts_entered.set();
        release.wait();
        std::optional<StsRequestInfo> request_info;
        MockStsRequestHandler(request_info, "invalidation_role_access_key", "role_secret_key").handleRequest(request, response, ProfileEvents::end());
    });

    /// The role is unique, so the provider is not shared with other tests through the credentials cache.
    auto provider = DB::S3::getCredentialsProvider(
        createFiberTestClientConfiguration("eu-west-1"),
        DB::AWS::Credentials("ACCESS_KEY_ID", "SECRET_ACCESS_KEY"),
        createAssumeRoleCredentialsConfiguration(sts.getUrl(), "arn::role/fiber_invalidation_during_refresh_role"));
    EXPECT_EQ(provider->getCredentials().access_key_id, "invalidation_role_access_key");

    provider->setNeedRefresh();
    sts_entered.reset();
    release.reset();
    {
        Poco::Event invalidation_started(/* autoReset = */ false);
        std::array<silk::FiberFuture, 2> fibers;
        size_t spawned = 0;
        /// The fibers use the locals of this scope, so they are released and finish before it ends.
        SCOPE_EXIT({
            release.set();
            for (size_t i = 0; i < spawned; ++i)
                EXPECT_EQ(fibers[i].wait(), 0);
        });

        ASSERT_EQ(Silk::spawn([&] { provider->getCredentials(); return 0; }, fibers[spawned]), 0);
        ++spawned;
        ASSERT_TRUE(sts_entered.tryWait(60'000)) << "The refresh did not reach STS within 60 seconds";

        ASSERT_EQ(Silk::spawn([&]
        {
            invalidation_started.set();
            provider->setNeedRefresh();
            return 0;
        }, fibers[spawned]), 0);
        ++spawned;
        /// The refresh is released once `setNeedRefresh` is about to run. If that fiber is suspended for longer than
        /// the STS answer takes, the invalidation comes after the refresh and the test passes without the wait in
        /// `setNeedRefresh`; it cannot fail with it.
        ASSERT_TRUE(invalidation_started.tryWait(60'000)) << "The invalidation did not start within 60 seconds";
    }

    const size_t sts_requests_before = sts_requests;
    provider->getCredentials();
    EXPECT_EQ(sts_requests, sts_requests_before + 1);
}

/// The file with the token of the container credentials often ends with a line break. It is not a part of the token:
/// the token is sent without it, and it does not make the token an invalid one.
TEST(IOTestAwsS3Client, ContainerCredentialsTokenFileEndsWithLineBreak)
{
    initializeFiberSchedulerForTests();

    std::atomic<size_t> requests_with_token = 0;
    std::atomic<size_t> other_requests = 0;
    FunctionHTTPServer container_agent([&](DB::HTTPServerRequest & request, DB::HTTPServerResponse & response)
    {
        if (request.getURI() == "/credentials" && request.get("authorization", "") == "token-of-the-container")
            ++requests_with_token;
        else
            ++other_requests;
        sendHTTPBody(response, Poco::Net::HTTPResponse::HTTP_OK, FIBER_TEST_CREDENTIALS_JSON);
    });

    /// The token is sent without TLS only to a loopback address, and the server tells the address that it listens at.
    const std::string agent_url = fmt::format("http://127.0.0.1:{}/credentials", Poco::URI(container_agent.getUrl()).getPort());

    const std::filesystem::path token_file = std::filesystem::temp_directory_path()
        / fmt::format("clickhouse_container_token_for_gtest_{}", ::getpid());
    SCOPE_EXIT({ std::filesystem::remove(token_file); });

    const auto get_access_key = [&](const std::string & file_content)
    {
        std::ofstream(token_file) << file_content;
        DB::S3::GeneralHTTPCredentialsProvider provider(
            createFiberTestClientConfiguration("eu-west-1"),
            /* relative_uri = */ "",
            agent_url,
            /* auth_token = */ "",
            token_file.string());
        return provider.getCredentials().access_key_id;
    };

    EXPECT_EQ(get_access_key("token-of-the-container\n"), "fiber_access_key");
    EXPECT_EQ(requests_with_token, 1);
    EXPECT_EQ(get_access_key("  token-of-the-container\r\n"), "fiber_access_key");
    EXPECT_EQ(requests_with_token, 2);

    /// A line break inside the token would end the header that it is sent in: there is no request with such a token.
    EXPECT_EQ(get_access_key("token-of-the-container\nx-injected: 1\n"), "");
    EXPECT_EQ(requests_with_token, 2);
    EXPECT_EQ(other_requests, 0);
}

#endif

/// The path of a redirect is written to the request line encoded the same way as the path of the request,
/// whether the server has returned it encoded or not.
TEST(IOTestAwsS3Client, ReencodeRequestPath)
{
    using DB::S3::reencodeRequestPath;

    EXPECT_EQ(reencodeRequestPath(""), "");
    EXPECT_EQ(reencodeRequestPath("/"), "/");
    EXPECT_EQ(reencodeRequestPath("/bucket/dir/key.csv"), "/bucket/dir/key.csv");

    /// A path that is not encoded.
    EXPECT_EQ(reencodeRequestPath("/bucket/a key+b=c&d.csv"), "/bucket/a%20key%2Bb%3Dc%26d.csv");
    EXPECT_EQ(reencodeRequestPath("/bucket/\xD0\xBA\xD0\xBB\xD1\x8E\xD1\x87"), "/bucket/%D0%BA%D0%BB%D1%8E%D1%87");

    /// A path that is encoded already is not encoded twice, and lower case of the escapes becomes upper case.
    EXPECT_EQ(reencodeRequestPath("/bucket/a%20key%2Bb%3Dc%26d.csv"), "/bucket/a%20key%2Bb%3Dc%26d.csv");
    EXPECT_EQ(reencodeRequestPath("/bucket/a%2bb%3dc"), "/bucket/a%2Bb%3Dc");

    /// An encoded slash is a part of a segment, and the empty segments are kept.
    EXPECT_EQ(reencodeRequestPath("/bucket/a%2Fb//c/"), "/bucket/a%2Fb//c/");

    /// The characters that need no encoding.
    EXPECT_EQ(reencodeRequestPath("/bucket/A-Za-z0-9_.~"), "/bucket/A-Za-z0-9_.~");
}

/// The results of S3 that must have a particular document do not take a response without it as a success.
TEST(IOTestAwsS3Client, ResultsRequireTheirDocuments)
{
    const auto make_response = [](std::string body)
    {
        DB::AWS::HTTPResponse response;
        response.status = 200;
        response.body = std::make_unique<DB::ReadBufferFromOwnString>(std::move(body));
        return response;
    };

    /// A listing without a document is not the last page of the listing.
    {
        auto response = make_response("");
        EXPECT_FALSE(DB::S3::ListObjectsV2Result::parse(response).has_value());
    }
    {
        auto response = make_response("");
        EXPECT_FALSE(DB::S3::ListObjectsResult::parse(response).has_value());
    }
    {
        auto response = make_response(R"(<?xml version="1.0" encoding="UTF-8"?><Error><Code>InternalError</Code><Message>m</Message></Error>)");
        auto outcome = DB::S3::ListObjectsV2Result::parse(response);
        ASSERT_FALSE(outcome.has_value());
        EXPECT_EQ(outcome.error().code, "InternalError");
    }
    /// An empty listing is still a listing.
    {
        auto response = make_response(R"(<?xml version="1.0" encoding="UTF-8"?><ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></ListBucketResult>)");
        auto outcome = DB::S3::ListObjectsV2Result::parse(response);
        ASSERT_TRUE(outcome.has_value());
        EXPECT_FALSE(outcome->is_truncated);
    }

    /// A top-level `Error` of `DeleteObjects` is a failure of the whole batch, the errors of the objects are not.
    {
        auto response = make_response(R"(<?xml version="1.0" encoding="UTF-8"?><Error><Code>MalformedXML</Code><Message>m</Message></Error>)");
        auto outcome = DB::S3::DeleteObjectsResult::parse(response);
        ASSERT_FALSE(outcome.has_value());
        EXPECT_EQ(outcome.error().code, "MalformedXML");
    }
    {
        auto response = make_response(
            R"(<?xml version="1.0" encoding="UTF-8"?><DeleteResult><Error><Key>k</Key><Code>AccessDenied</Code><Message>m</Message></Error></DeleteResult>)");
        auto outcome = DB::S3::DeleteObjectsResult::parse(response);
        ASSERT_TRUE(outcome.has_value());
        ASSERT_EQ(outcome->errors.size(), 1);
        EXPECT_EQ(outcome->errors[0].key, "k");
    }

    /// The credentials of an S3 Express session are not taken without the time when they expire.
    const std::string session_credentials = "<AccessKeyId>a</AccessKeyId><SecretAccessKey>s</SecretAccessKey><SessionToken>t</SessionToken>";
    {
        auto response = make_response("<CreateSessionResult><Credentials>" + session_credentials + "</Credentials></CreateSessionResult>");
        EXPECT_FALSE(DB::S3::CreateSessionResult::parse(response).has_value());
    }
    {
        auto response = make_response(
            "<CreateSessionResult><Credentials>" + session_credentials + "<Expiration>2030-01-01T00:00:00Z</Expiration></Credentials></CreateSessionResult>");
        auto outcome = DB::S3::CreateSessionResult::parse(response);
        ASSERT_TRUE(outcome.has_value());
        EXPECT_EQ(outcome->credentials.access_key_id, "a");
        EXPECT_TRUE(outcome->credentials.expiration.has_value());
    }
}

#endif
