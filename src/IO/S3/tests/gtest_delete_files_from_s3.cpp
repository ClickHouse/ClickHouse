#include <gtest/gtest.h>

#include "config.h"

#if USE_AWS_S3

#include <Common/ProfileEvents.h>
#include <Common/RemoteHostFilter.h>
#include <Common/Stopwatch.h>
#include <Common/Throttler.h>
#include <Core/ServerSettings.h>
#include <IO/HTTPRequestThrottler.h>
#include <IO/S3Common.h>
#include <IO/S3RequestSettings.h>
#include <IO/S3/Client.h>
#include <IO/S3/Credentials.h>
#include <IO/S3/PocoHTTPClient.h>
#include <IO/S3/S3Capabilities.h>
#include <IO/S3/deleteFileFromS3.h>
#include <IO/S3/tests/TestPocoHTTPServer.h>

#include <Poco/Net/HTTPResponse.h>
#include <Poco/Net/ServerSocket.h>

#include <algorithm>
#include <atomic>
#include <functional>
#include <mutex>
#include <string>
#include <vector>


namespace ProfileEvents
{
    extern const Event S3PutRequestThrottlerCount;
    extern const Event S3DeleteObjectThrottlerCount;
    extern const Event S3DeleteObjectThrottlerBlocked;
    extern const Event S3DeleteObjectThrottlerSleepMicroseconds;
    extern const Event DiskS3DeleteObjectThrottlerCount;
    extern const Event DiskS3DeleteObjectThrottlerBlocked;
    extern const Event DiskS3DeleteObjectThrottlerSleepMicroseconds;
    extern const Event S3DeleteObjects;
    extern const Event S3DeleteObjectsKeysRequested;
    extern const Event S3DeleteObjectsPartialErrors;
    extern const Event S3DeleteObjectsPartialRetries;
    extern const Event S3DeleteObjectsKeysFailed;
}


namespace DB::ServerSetting
{
    extern const ServerSettingsUInt64 s3_max_delete_objects_per_second;
    extern const ServerSettingsUInt64 s3_max_delete_objects_burst;
}

namespace DB::S3RequestSetting
{
    extern const S3RequestSettingsUInt64 max_delete_objects_per_second;
    extern const S3RequestSettingsUInt64 max_delete_objects_burst;
    extern const S3RequestSettingsUInt64 delete_objects_partial_retry_attempts;
    extern const S3RequestSettingsUInt64 delete_objects_partial_retry_initial_delay_ms;
    extern const S3RequestSettingsUInt64 delete_objects_partial_retry_max_delay_ms;
}


namespace
{

using namespace DB;

Strings extractDeleteKeysFromXml(const String & body)
{
    Strings result;
    const String open_tag = "<Key>";
    const String close_tag = "</Key>";
    size_t pos = 0;
    while (true)
    {
        auto start = body.find(open_tag, pos);
        if (start == String::npos)
            break;
        start += open_tag.size();
        auto end = body.find(close_tag, start);
        if (end == String::npos)
            break;
        result.push_back(body.substr(start, end - start));
        pos = end + close_tag.size();
    }
    return result;
}

struct MockDeleteResponse
{
    Poco::Net::HTTPResponse::HTTPStatus status = Poco::Net::HTTPResponse::HTTP_OK;
    String body = R"(<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"></DeleteResult>)";
};

using DeleteBatchResponder = std::function<MockDeleteResponse(size_t call_index, const Strings & keys)>;

struct RecordedHttpRequest
{
    String method;
    String uri;
    Strings keys;
};

class MockDeleteRequestHandler : public DB::HTTPRequestHandler
{
public:
    MockDeleteRequestHandler(
        std::mutex & mu_,
        std::vector<Strings> & received_batches_,
        std::vector<RecordedHttpRequest> & received_requests_,
        const DeleteBatchResponder & responder_)
        : mu(mu_)
        , received_batches(received_batches_)
        , received_requests(received_requests_)
        , responder(responder_)
    {
    }

    void handleRequest(DB::HTTPServerRequest & request, DB::HTTPServerResponse & response, const ProfileEvents::Event &) override
    {
        Strings keys = extractDeleteKeysFromXml(DB::readRequestBody(request));

        size_t call_idx = 0;
        {
            std::lock_guard lock(mu);
            call_idx = received_batches.size();
            received_batches.push_back(keys);
            received_requests.push_back(RecordedHttpRequest{request.getMethod(), request.getURI(), keys});
        }

        auto mock_resp = responder(call_idx, keys);
        response.setStatus(mock_resp.status);
        if (mock_resp.status != Poco::Net::HTTPResponse::HTTP_NO_CONTENT)
        {
            response.setContentType("application/xml");
            DB::sendResponse(response, mock_resp.body);
        }
        else
        {
            DB::sendResponse(response);
        }
    }

private:
    std::mutex & mu;
    std::vector<Strings> & received_batches;
    std::vector<RecordedHttpRequest> & received_requests;
    const DeleteBatchResponder & responder;
};

class MockDeleteRequestHandlerFactory : public DB::HTTPRequestHandlerFactory
{
public:
    MockDeleteRequestHandlerFactory(
        std::mutex & mu_,
        std::vector<Strings> & received_batches_,
        std::vector<RecordedHttpRequest> & received_requests_,
        DeleteBatchResponder responder_)
        : mu(mu_)
        , received_batches(received_batches_)
        , received_requests(received_requests_)
        , responder(std::move(responder_))
    {
    }

    std::unique_ptr<DB::HTTPRequestHandler> createRequestHandler(const DB::HTTPServerRequest &) override
    {
        return std::make_unique<MockDeleteRequestHandler>(mu, received_batches, received_requests, responder);
    }

private:
    std::mutex & mu;
    std::vector<Strings> & received_batches;
    std::vector<RecordedHttpRequest> & received_requests;
    DeleteBatchResponder responder;
};

class MockS3DeleteServer
{
public:
    explicit MockS3DeleteServer(DeleteBatchResponder responder)
        : server_socket(std::make_unique<Poco::Net::ServerSocket>(0))
        , handler_factory(std::make_shared<MockDeleteRequestHandlerFactory>(mu, received_batches, received_requests, std::move(responder)))
        , server_params(makeMockServerParams())
        , server(std::make_unique<DB::TestHTTPServer>(handler_factory, *server_socket, server_params))
    {
        server->start();
    }

    ~MockS3DeleteServer()
    {
        server->stop();
    }

    String getUrl() const
    {
        return "http://" + server_socket->address().toString();
    }

    std::vector<Strings> getReceivedBatches() const
    {
        std::lock_guard lock(mu);
        return received_batches;
    }

    std::vector<RecordedHttpRequest> getReceivedRequests() const
    {
        std::lock_guard lock(mu);
        return received_requests;
    }

private:
    mutable std::mutex mu;
    std::vector<Strings> received_batches;
    std::vector<RecordedHttpRequest> received_requests;
    std::unique_ptr<Poco::Net::ServerSocket> server_socket;
    std::shared_ptr<MockDeleteRequestHandlerFactory> handler_factory;
    Poco::AutoPtr<Poco::Net::HTTPServerParams> server_params;
    std::unique_ptr<DB::TestHTTPServer> server;
};

std::shared_ptr<S3::Client> makeTestS3Client(
    const String & endpoint_url,
    const HTTPRequestThrottler & throttler = {},
    HTTPConnectionGroupType group = HTTPConnectionGroupType::STORAGE,
    unsigned int max_retries = 0,
    unsigned int retry_initial_delay_ms = 1,
    unsigned int retry_max_delay_ms = 5)
{
    static RemoteHostFilter remote_host_filter;
    auto cfg = S3::ClientFactory::instance().createClientConfiguration(
        "us-east-1",
        remote_host_filter,
        /* s3_max_redirects = */ 10,
        S3::PocoHTTPClientConfiguration::RetryStrategy{
            .max_retries = max_retries,
            .initial_delay_ms = retry_initial_delay_ms,
            .max_delay_ms = retry_max_delay_ms,
            .jitter_factor = S3::DEFAULT_RETRY_JITTER_FACTOR,
        },
        /* s3_slow_all_threads_after_network_error = */ false,
        /* s3_slow_all_threads_after_retryable_error = */ false,
        /* enable_s3_requests_logging = */ false,
        group,
        /* opt_disk_name = */ std::nullopt,
        throttler,
        "http");
    cfg.endpointOverride = endpoint_url;

    S3::ClientSettings client_settings{
        .use_virtual_addressing = false,
        .gcs_issue_compose_request = false,
        .is_s3express_bucket = false,
    };

    S3::CredentialsConfiguration creds_cfg{
        .use_environment_credentials = false,
        .use_insecure_imds_request = false,
    };

    return S3::ClientFactory::instance().create(
        cfg,
        client_settings,
        "ACCESS_KEY",
        "SECRET_KEY",
        "",
        {},
        {},
        creds_cfg);
}

S3::S3RequestSettings makePartialRetrySettings(
    size_t attempts = 3,
    size_t initial_delay_ms = 1,
    size_t max_delay_ms = 5)
{
    S3::S3RequestSettings req;
    req[S3RequestSetting::delete_objects_partial_retry_attempts] = attempts;
    req[S3RequestSetting::delete_objects_partial_retry_initial_delay_ms] = initial_delay_ms;
    req[S3RequestSetting::delete_objects_partial_retry_max_delay_ms] = max_delay_ms;
    return req;
}

String makeErrorXml(const String & code, const String & message)
{
    return fmt::format(
        R"(<?xml version="1.0" encoding="UTF-8"?><Error><Code>{}</Code><Message>{}</Message></Error>)",
        code,
        message);
}

String makePartialErrorXml(const std::vector<std::tuple<String, String, String>> & errors)
{
    String xml = R"(<?xml version="1.0" encoding="UTF-8"?><DeleteResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">)";
    for (const auto & [key, code, message] : errors)
    {
        xml += fmt::format("<Error><Key>{}</Key><Code>{}</Code><Message>{}</Message></Error>", key, code, message);
    }
    xml += "</DeleteResult>";
    return xml;
}

Strings sortedCopy(Strings values)
{
    std::sort(values.begin(), values.end());
    return values;
}

}


TEST(HTTPRequestThrottler, DeleteObjectWeightedAccounting)
{
    HTTPRequestThrottler throttler;
    throttler.delete_object_throttler = std::make_shared<Throttler>(
        /* max_speed = */ 4000,
        /* max_burst = */ 1000,
        ProfileEvents::S3DeleteObjectThrottlerCount,
        ProfileEvents::S3DeleteObjectThrottlerSleepMicroseconds);
    throttler.delete_object_blocked = ProfileEvents::S3DeleteObjectThrottlerBlocked;
    throttler.disk_delete_object_amount = ProfileEvents::DiskS3DeleteObjectThrottlerCount;
    throttler.disk_delete_object_blocked = ProfileEvents::DiskS3DeleteObjectThrottlerBlocked;
    throttler.disk_delete_object_sleep_us = ProfileEvents::DiskS3DeleteObjectThrottlerSleepMicroseconds;

    const auto count_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerCount];
    const auto blocked_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerBlocked];
    const auto disk_count_before = ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerCount];
    const auto disk_blocked_before = ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerBlocked];
    const auto disk_sleep_before = ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerSleepMicroseconds];

    /// Zero keys is a no-op.
    throttler.throttleHTTPDeleteObjects(0);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerCount] - count_before, 0u);

    /// Within burst (500 <= 1000): does not block, accounts 500 keys.
    throttler.throttleHTTPDeleteObjects(500);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerCount] - count_before, 500u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerCount] - disk_count_before, 500u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerBlocked] - blocked_before, 0u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerBlocked] - disk_blocked_before, 0u);

    /// Exceeds remaining burst (1000 > ~500): blocks and sleeps.
    throttler.throttleHTTPDeleteObjects(1000);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerCount] - count_before, 1500u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerCount] - disk_count_before, 1500u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerBlocked] - blocked_before, 1u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerBlocked] - disk_blocked_before, 1u);
    EXPECT_GT(ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerSleepMicroseconds] - disk_sleep_before, 0u);
}


TEST(S3RequestSettings, UpdateDeleteObjectThrottlerPrecedenceAndReuse)
{
    ServerSettings server_settings;
    S3::S3RequestSettings req;

    /// 1. Defaults (0 / 0) leave delete object throttling disabled.
    req.updateDeleteObjectThrottler(&server_settings);
    EXPECT_EQ(req.request_throttler.delete_object_throttler, nullptr);

    /// 2. ServerSettings enables rate (burst unchanged -> auto-scaled to rate / 5 = 2000).
    server_settings.set("s3_max_delete_objects_per_second", 10000);
    req.updateDeleteObjectThrottler(&server_settings);
    ASSERT_NE(req.request_throttler.delete_object_throttler, nullptr);
    EXPECT_EQ(req.request_throttler.delete_object_throttler->getMaxSpeed(), 10000u);
    EXPECT_EQ(req.request_throttler.delete_object_throttler->getMaxBurst(), 2000u);

    /// 3. Calling again with unchanged settings reuses the exact same Throttler instance.
    auto original_ptr = req.request_throttler.delete_object_throttler;
    req.updateDeleteObjectThrottler(&server_settings);
    EXPECT_EQ(req.request_throttler.delete_object_throttler.get(), original_ptr.get());

    /// 4. ServerSettings explicitly sets burst = 3000.
    server_settings.set("s3_max_delete_objects_burst", 3000);
    req.updateDeleteObjectThrottler(&server_settings);
    EXPECT_NE(req.request_throttler.delete_object_throttler.get(), original_ptr.get());
    EXPECT_EQ(req.request_throttler.delete_object_throttler->getMaxSpeed(), 10000u);
    EXPECT_EQ(req.request_throttler.delete_object_throttler->getMaxBurst(), 3000u);

    /// 5. Disk/endpoint S3RequestSettings overrides ServerSettings (burst=0 selects auto-burst clamped to chunk_size=1000).
    req[S3RequestSetting::max_delete_objects_per_second] = 4000;
    req[S3RequestSetting::max_delete_objects_burst] = 0;
    req.updateDeleteObjectThrottler(&server_settings);
    EXPECT_EQ(req.request_throttler.delete_object_throttler->getMaxSpeed(), 4000u);
    EXPECT_EQ(req.request_throttler.delete_object_throttler->getMaxBurst(), 1000u);

    /// 6. Setting disk/endpoint rate = 0 disables throttling cleanly even when ServerSettings is non-zero.
    req[S3RequestSetting::max_delete_objects_per_second] = 0;
    req.updateDeleteObjectThrottler(&server_settings);
    EXPECT_EQ(req.request_throttler.delete_object_throttler, nullptr);
}


TEST(DeleteFilesFromS3, PartialFailureRetriesOnlyFailedSubsetAndTracksSuccessfulKeys)
{
    MockS3DeleteServer server([](size_t call_idx, const Strings &) -> MockDeleteResponse
    {
        if (call_idx == 0)
        {
            return MockDeleteResponse{
                .status = Poco::Net::HTTPResponse::HTTP_OK,
                .body = makePartialErrorXml({
                    {"k2", "SlowDown", "Please reduce your request rate."},
                    {"k4", "NoSuchKey", "The specified key does not exist."},
                    {"k5", "ServiceUnavailable", "Service unavailable."},
                }),
            };
        }
        return MockDeleteResponse{};
    });

    auto client = makeTestS3Client(server.getUrl());
    S3Capabilities capabilities;
    auto req_settings = makePartialRetrySettings(/* attempts = */ 3);

    const auto calls_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjects];
    const auto keys_req_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysRequested];
    const auto partial_err_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsPartialErrors];
    const auto partial_retry_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsPartialRetries];
    const auto keys_failed_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed];

    Strings keys = {"k1", "k2", "k3", "k4", "k5"};
    Strings successful_keys;
    ASSERT_NO_THROW(deleteFilesFromS3(
        client, "test-bucket", keys, /* if_exists = */ true, capabilities, req_settings,
        /* batch_size = */ 1000, nullptr, {}, {}, std::nullopt, &successful_keys));

    auto batches = server.getReceivedBatches();
    ASSERT_EQ(batches.size(), 2u);
    EXPECT_EQ(batches[0], (Strings{"k1", "k2", "k3", "k4", "k5"}));
    /// Only the retryable failed keys (k2, k5) are resent; k1/k3 succeeded and k4 was NoSuchKey with if_exists=true.
    EXPECT_EQ(batches[1], (Strings{"k2", "k5"}));

    /// Every key was reported as succeeded exactly once (no duplicates).
    EXPECT_EQ(sortedCopy(successful_keys), keys);

    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjects] - calls_before, 2u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysRequested] - keys_req_before, 7u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsPartialErrors] - partial_err_before, 1u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsPartialRetries] - partial_retry_before, 1u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed] - keys_failed_before, 0u);
}


TEST(DeleteFilesFromS3, NonRetryableErrorFailsImmediatelyWithoutRetry)
{
    MockS3DeleteServer server([](size_t, const Strings &) -> MockDeleteResponse
    {
        return MockDeleteResponse{
            .status = Poco::Net::HTTPResponse::HTTP_OK,
            .body = makePartialErrorXml({
                {"k2", "AccessDenied", "Access Denied"},
                {"k3", "SlowDown", "Please reduce your request rate."},
            }),
        };
    });

    auto client = makeTestS3Client(server.getUrl());
    S3Capabilities capabilities;
    auto req_settings = makePartialRetrySettings(/* attempts = */ 3);

    const auto partial_retry_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsPartialRetries];
    const auto keys_failed_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed];

    Strings keys = {"k1", "k2", "k3"};
    Strings successful_keys;
    try
    {
        deleteFilesFromS3(
            client, "test-bucket", keys, /* if_exists = */ true, capabilities, req_settings,
            /* batch_size = */ 1000, nullptr, {}, {}, std::nullopt, &successful_keys);
        FAIL() << "Expected S3Exception for AccessDenied";
    }
    catch (const S3Exception & e)
    {
        EXPECT_EQ(e.getS3ErrorCode(), Aws::S3::S3Errors::ACCESS_DENIED);
    }

    EXPECT_EQ(server.getReceivedBatches().size(), 1u);
    EXPECT_EQ(successful_keys, (Strings{"k1"}));
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsPartialRetries] - partial_retry_before, 0u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed] - keys_failed_before, 2u);
}


TEST(DeleteFilesFromS3, PartialRetriesExhaustedThrowsAndTracksPartialSuccess)
{
    MockS3DeleteServer server([](size_t, const Strings & keys) -> MockDeleteResponse
    {
        std::vector<std::tuple<String, String, String>> errors;
        for (const auto & k : keys)
        {
            if (k == "k2")
                errors.emplace_back(k, "SlowDown", "Throttled");
        }
        return MockDeleteResponse{
            .status = Poco::Net::HTTPResponse::HTTP_OK,
            .body = makePartialErrorXml(errors),
        };
    });

    auto client = makeTestS3Client(server.getUrl());
    S3Capabilities capabilities;
    auto req_settings = makePartialRetrySettings(/* attempts = */ 2);

    const auto keys_failed_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed];

    Strings keys = {"k1", "k2", "k3"};
    Strings successful_keys;
    EXPECT_THROW(
        deleteFilesFromS3(
            client, "test-bucket", keys, /* if_exists = */ true, capabilities, req_settings,
            /* batch_size = */ 10, nullptr, {}, {}, std::nullopt, &successful_keys),
        S3Exception);

    auto batches = server.getReceivedBatches();
    /// Attempt 0: [k1,k2,k3]; Retry 1: [k2]; Retry 2: [k2]
    ASSERT_EQ(batches.size(), 3u);
    EXPECT_EQ(batches[0], (Strings{"k1", "k2", "k3"}));
    EXPECT_EQ(batches[1], (Strings{"k2"}));
    EXPECT_EQ(batches[2], (Strings{"k2"}));
    EXPECT_EQ(sortedCopy(successful_keys), (Strings{"k1", "k3"}));
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed] - keys_failed_before, 1u);
}


TEST(DeleteFilesFromS3, IsolatedFromPutThrottlerAndUsesDeleteObjectThrottler)
{
    MockS3DeleteServer server([](size_t, const Strings &) -> MockDeleteResponse
    {
        return MockDeleteResponse{};
    });

    HTTPRequestThrottler throttler;
    throttler.put_throttler = std::make_shared<Throttler>(
        /* max_speed = */ 10000,
        /* max_burst = */ 10000,
        ProfileEvents::S3PutRequestThrottlerCount);
    throttler.delete_object_throttler = std::make_shared<Throttler>(
        /* max_speed = */ 10000,
        /* max_burst = */ 10000,
        ProfileEvents::S3DeleteObjectThrottlerCount,
        ProfileEvents::S3DeleteObjectThrottlerSleepMicroseconds);
    throttler.delete_object_blocked = ProfileEvents::S3DeleteObjectThrottlerBlocked;

    auto client = makeTestS3Client(server.getUrl(), throttler, HTTPConnectionGroupType::DISK);
    S3Capabilities capabilities;
    S3::S3RequestSettings req_settings;

    const auto put_before = ProfileEvents::global_counters[ProfileEvents::S3PutRequestThrottlerCount];
    const auto del_obj_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerCount];
    const auto disk_del_obj_before = ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerCount];

    Strings keys = {"a", "b", "c", "d"};
    ASSERT_NO_THROW(deleteFilesFromS3(
        client, "test-bucket", keys, /* if_exists = */ true, capabilities, req_settings, /* batch_size = */ 100));

    /// POST /?delete must NOT touch put_throttler.
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3PutRequestThrottlerCount] - put_before, 0u);
    /// Delete object throttler accounts exact key count (4) for both S3 and DiskS3 events.
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerCount] - del_obj_before, 4u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerCount] - disk_del_obj_before, 4u);
}


TEST(DeleteFilesFromS3, EndToEndThrottlerEnforcesRateAndSingleDelete)
{
    MockS3DeleteServer server([](size_t, const Strings &) -> MockDeleteResponse
    {
        return MockDeleteResponse{};
    });

    HTTPRequestThrottler throttler;
    throttler.put_throttler = std::make_shared<Throttler>(
        /* max_speed = */ 10000,
        /* max_burst = */ 10000,
        ProfileEvents::S3PutRequestThrottlerCount);
    throttler.delete_object_throttler = std::make_shared<Throttler>(
        /* max_speed = */ 100,
        /* max_burst = */ 20,
        ProfileEvents::S3DeleteObjectThrottlerCount,
        ProfileEvents::S3DeleteObjectThrottlerSleepMicroseconds);
    throttler.delete_object_blocked = ProfileEvents::S3DeleteObjectThrottlerBlocked;

    auto client = makeTestS3Client(server.getUrl(), throttler, HTTPConnectionGroupType::DISK);
    S3Capabilities capabilities;
    S3::S3RequestSettings req_settings;

    const auto put_before = ProfileEvents::global_counters[ProfileEvents::S3PutRequestThrottlerCount];
    const auto count_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerCount];
    const auto blocked_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerBlocked];
    const auto disk_count_before = ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerCount];
    const auto disk_blocked_before = ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerBlocked];
    const auto disk_sleep_before = ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerSleepMicroseconds];

    /// 60 keys across 3 batches of 20 keys with speed=100 keys/s, burst=20:
    /// batch 1 consumes burst (20 -> 0ms), batch 2 sleeps ~200ms, batch 3 sleeps ~200ms -> >= ~400ms total.
    Strings keys;
    keys.reserve(60);
    for (size_t i = 0; i < 60; ++i)
        keys.push_back("obj_" + std::to_string(i));

    Stopwatch watch;
    ASSERT_NO_THROW(deleteFilesFromS3(
        client, "test-bucket", keys, /* if_exists = */ true, capabilities, req_settings, /* batch_size = */ 20));
    const auto elapsed_ms = watch.elapsedMilliseconds();

    EXPECT_GE(elapsed_ms, 300u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3PutRequestThrottlerCount] - put_before, 0u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerCount] - count_before, 60u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerCount] - disk_count_before, 60u);
    EXPECT_GE(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerBlocked] - blocked_before, 2u);
    EXPECT_GE(ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerBlocked] - disk_blocked_before, 2u);
    EXPECT_GE(ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerSleepMicroseconds] - disk_sleep_before, 250000u);

    /// Single-key deleteFileFromS3 must also pass through delete_object_throttler (weight = 1).
    const auto single_count_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerCount];
    const auto single_disk_count_before = ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerCount];
    ASSERT_NO_THROW(deleteFileFromS3(client, "test-bucket", "single_obj", /* if_exists = */ true));
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerCount] - single_count_before, 1u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::DiskS3DeleteObjectThrottlerCount] - single_disk_count_before, 1u);
}


TEST(DeleteFilesFromS3, WholeBatch503RetriesAndSucceeds)
{
    MockS3DeleteServer server([](size_t call_idx, const Strings &) -> MockDeleteResponse
    {
        if (call_idx == 0)
        {
            return MockDeleteResponse{
                .status = Poco::Net::HTTPResponse::HTTP_SERVICE_UNAVAILABLE,
                .body = makeErrorXml("SlowDown", "Please reduce your request rate."),
            };
        }
        return MockDeleteResponse{};
    });

    auto client = makeTestS3Client(server.getUrl(), {}, HTTPConnectionGroupType::STORAGE, /* max_retries = */ 2);
    S3Capabilities capabilities;
    S3::S3RequestSettings req_settings;

    const auto keys_failed_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed];

    Strings keys = {"k1", "k2", "k3"};
    ASSERT_NO_THROW(deleteFilesFromS3(
        client, "test-bucket", keys, /* if_exists = */ true, capabilities, req_settings, /* batch_size = */ 100));

    auto requests = server.getReceivedRequests();
    ASSERT_EQ(requests.size(), 2u);
    EXPECT_EQ(requests[0].method, "POST");
    EXPECT_EQ(requests[1].method, "POST");
    EXPECT_EQ(requests[1].keys, keys);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed] - keys_failed_before, 0u);
}


TEST(DeleteFilesFromS3, WholeBatch503ExhaustedThrows)
{
    MockS3DeleteServer server([](size_t, const Strings &) -> MockDeleteResponse
    {
        return MockDeleteResponse{
            .status = Poco::Net::HTTPResponse::HTTP_SERVICE_UNAVAILABLE,
            .body = makeErrorXml("ServiceUnavailable", "Backend throttled"),
        };
    });

    auto client = makeTestS3Client(server.getUrl(), {}, HTTPConnectionGroupType::STORAGE, /* max_retries = */ 1);
    S3Capabilities capabilities;
    S3::S3RequestSettings req_settings;

    const auto keys_failed_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed];
    Strings keys = {"k1", "k2", "k3", "k4"};
    EXPECT_THROW(
        deleteFilesFromS3(client, "test-bucket", keys, /* if_exists = */ true, capabilities, req_settings, /* batch_size = */ 2),
        S3Exception);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed] - keys_failed_before, 2u);
    /// 1 initial + 1 SDK retry on chunk 1; chunk 2 was never attempted.
    EXPECT_EQ(server.getReceivedRequests().size(), 2u);
}


TEST(DeleteFilesFromS3, WholeBatchNotImplementedFallsBackToSingleDelete)
{
    MockS3DeleteServer server([](size_t, const Strings & keys) -> MockDeleteResponse
    {
        if (!keys.empty())
        {
            return MockDeleteResponse{
                .status = Poco::Net::HTTPResponse::HTTP_NOT_IMPLEMENTED,
                .body = makeErrorXml("NotImplemented", "DeleteObjects not implemented"),
            };
        }
        return MockDeleteResponse{
            .status = Poco::Net::HTTPResponse::HTTP_NO_CONTENT,
            .body = "",
        };
    });

    HTTPRequestThrottler throttler;
    throttler.delete_object_throttler = std::make_shared<Throttler>(
        /* max_speed = */ 10000,
        /* max_burst = */ 10000,
        ProfileEvents::S3DeleteObjectThrottlerCount,
        ProfileEvents::S3DeleteObjectThrottlerSleepMicroseconds);
    throttler.delete_object_blocked = ProfileEvents::S3DeleteObjectThrottlerBlocked;

    auto client = makeTestS3Client(server.getUrl(), throttler, HTTPConnectionGroupType::DISK);
    S3Capabilities capabilities;
    S3::S3RequestSettings req_settings;

    const auto throttler_count_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerCount];

    Strings keys = {"k1", "k2", "k3"};
    Strings successful_keys;
    ASSERT_NO_THROW(deleteFilesFromS3(
        client, "test-bucket", keys, /* if_exists = */ true, capabilities, req_settings,
        /* batch_size = */ 100, nullptr, {}, {}, std::nullopt, &successful_keys));

    ASSERT_TRUE(capabilities.isBatchDeleteSupported().has_value());
    EXPECT_FALSE(*capabilities.isBatchDeleteSupported());
    EXPECT_EQ(successful_keys, keys);

    auto requests = server.getReceivedRequests();
    /// 1 failed POST /?delete + 3 fallback DELETE requests.
    ASSERT_EQ(requests.size(), 4u);
    EXPECT_EQ(requests[0].method, "POST");
    EXPECT_EQ(requests[1].method, "DELETE");
    EXPECT_EQ(requests[2].method, "DELETE");
    EXPECT_EQ(requests[3].method, "DELETE");
    EXPECT_TRUE(requests[1].uri.ends_with("/k1"));
    EXPECT_TRUE(requests[2].uri.ends_with("/k2"));
    EXPECT_TRUE(requests[3].uri.ends_with("/k3"));

    /// Throttler accounted 3 (batch attempt) + 3 (single deletes) = 6.
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectThrottlerCount] - throttler_count_before, 6u);

    /// Second call with cached capabilities goes directly to single DELETE without issuing POST.
    ASSERT_NO_THROW(deleteFilesFromS3(
        client, "test-bucket", Strings{"k4", "k5"}, /* if_exists = */ true, capabilities, req_settings, /* batch_size = */ 100));
    auto requests_after = server.getReceivedRequests();
    ASSERT_EQ(requests_after.size(), 6u);
    EXPECT_EQ(requests_after[4].method, "DELETE");
    EXPECT_EQ(requests_after[5].method, "DELETE");
}


TEST(DeleteFilesFromS3, IfExistsFalseThrowsOnNoSuchKeyWithoutRetry)
{
    MockS3DeleteServer server([](size_t, const Strings &) -> MockDeleteResponse
    {
        return MockDeleteResponse{
            .status = Poco::Net::HTTPResponse::HTTP_OK,
            .body = makePartialErrorXml({
                {"k2", "NoSuchKey", "The specified key does not exist."},
            }),
        };
    });

    auto client = makeTestS3Client(server.getUrl());
    S3Capabilities capabilities;
    auto req_settings = makePartialRetrySettings(/* attempts = */ 3);

    const auto partial_retry_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsPartialRetries];
    const auto keys_failed_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed];

    try
    {
        deleteFilesFromS3(
            client, "test-bucket", Strings{"k1", "k2"}, /* if_exists = */ false, capabilities, req_settings, /* batch_size = */ 100);
        FAIL() << "Expected S3Exception(NO_SUCH_KEY) when if_exists = false";
    }
    catch (const S3Exception & e)
    {
        EXPECT_EQ(e.getS3ErrorCode(), Aws::S3::S3Errors::NO_SUCH_KEY);
    }

    EXPECT_EQ(server.getReceivedBatches().size(), 1u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsPartialRetries] - partial_retry_before, 0u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed] - keys_failed_before, 1u);
}


TEST(DeleteFilesFromS3, SingleDeleteErrors)
{
    std::atomic<int> mode{0};
    MockS3DeleteServer server([&mode](size_t, const Strings &) -> MockDeleteResponse
    {
        switch (mode.load())
        {
            case 0:
                return MockDeleteResponse{
                    .status = Poco::Net::HTTPResponse::HTTP_NOT_FOUND,
                    .body = makeErrorXml("NoSuchKey", "Not found"),
                };
            default:
                return MockDeleteResponse{
                    .status = Poco::Net::HTTPResponse::HTTP_FORBIDDEN,
                    .body = makeErrorXml("AccessDenied", "Forbidden"),
                };
        }
    });

    auto client = makeTestS3Client(server.getUrl());

    /// 1. Single delete 404 with if_exists=true -> ignored, KeysFailed unchanged.
    {
        mode.store(0);
        const auto keys_failed_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed];
        ASSERT_NO_THROW(deleteFileFromS3(client, "test-bucket", "missing_key", /* if_exists = */ true));
        EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed] - keys_failed_before, 0u);
    }

    /// 2. Single delete 404 with if_exists=false -> throws NO_SUCH_KEY, KeysFailed += 1.
    {
        mode.store(0);
        const auto keys_failed_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed];
        try
        {
            deleteFileFromS3(client, "test-bucket", "missing_key", /* if_exists = */ false);
            FAIL() << "Expected S3Exception(NO_SUCH_KEY)";
        }
        catch (const S3Exception & e)
        {
            EXPECT_EQ(e.getS3ErrorCode(), Aws::S3::S3Errors::NO_SUCH_KEY);
        }
        EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed] - keys_failed_before, 1u);
    }

    /// 3. Single delete 403 -> throws ACCESS_DENIED, KeysFailed += 1.
    {
        mode.store(1);
        const auto keys_failed_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed];
        try
        {
            deleteFileFromS3(client, "test-bucket", "denied_key", /* if_exists = */ true);
            FAIL() << "Expected S3Exception(ACCESS_DENIED)";
        }
        catch (const S3Exception & e)
        {
            EXPECT_EQ(e.getS3ErrorCode(), Aws::S3::S3Errors::ACCESS_DENIED);
        }
        EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsKeysFailed] - keys_failed_before, 1u);
    }
}


TEST(DeleteFilesFromS3, EmptyKeysAndPartialRetryDisabled)
{
    MockS3DeleteServer server([](size_t, const Strings &) -> MockDeleteResponse
    {
        return MockDeleteResponse{
            .status = Poco::Net::HTTPResponse::HTTP_OK,
            .body = makePartialErrorXml({
                {"k2", "SlowDown", "Throttled"},
            }),
        };
    });

    auto client = makeTestS3Client(server.getUrl());
    S3Capabilities capabilities;

    /// Empty keys is a complete no-op.
    const auto calls_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjects];
    S3::S3RequestSettings default_req;
    ASSERT_NO_THROW(deleteFilesFromS3(client, "test-bucket", Strings{}, /* if_exists = */ true, capabilities, default_req));
    EXPECT_TRUE(server.getReceivedRequests().empty());
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjects] - calls_before, 0u);

    /// partial_retry_attempts = 0 disables partial retries completely.
    const auto partial_retry_before = ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsPartialRetries];
    auto disabled_req = makePartialRetrySettings(/* attempts = */ 0);
    EXPECT_THROW(
        deleteFilesFromS3(
            client, "test-bucket", Strings{"k1", "k2"}, /* if_exists = */ true, capabilities, disabled_req, /* batch_size = */ 100),
        S3Exception);
    EXPECT_EQ(server.getReceivedBatches().size(), 1u);
    EXPECT_EQ(ProfileEvents::global_counters[ProfileEvents::S3DeleteObjectsPartialRetries] - partial_retry_before, 0u);
}


TEST(DeleteFilesFromS3, UnmatchedErrorKeyConservativelyRetriesAllPendingKeys)
{
    /// Subcase A: attempt 0 returns a URL-encoded/unmatched <Key> with SlowDown ->
    /// must NOT silently succeed or prematurely add keys to successful_keys; conservatively retries all pending keys.
    {
        MockS3DeleteServer server([](size_t call_idx, const Strings &) -> MockDeleteResponse
        {
            if (call_idx == 0)
            {
                return MockDeleteResponse{
                    .status = Poco::Net::HTTPResponse::HTTP_OK,
                    .body = makePartialErrorXml({
                        {"k2%20encoded", "SlowDown", "Throttled"},
                    }),
                };
            }
            return MockDeleteResponse{};
        });

        auto client = makeTestS3Client(server.getUrl());
        S3Capabilities capabilities;
        auto req_settings = makePartialRetrySettings(/* attempts = */ 2);

        Strings keys = {"k1", "k2 encoded", "k3"};
        Strings successful_keys;
        ASSERT_NO_THROW(deleteFilesFromS3(
            client, "test-bucket", keys, /* if_exists = */ true, capabilities, req_settings,
            /* batch_size = */ 100, nullptr, {}, {}, std::nullopt, &successful_keys));

        auto batches = server.getReceivedBatches();
        ASSERT_EQ(batches.size(), 2u);
        EXPECT_EQ(batches[0], keys);
        EXPECT_EQ(batches[1], keys);
        EXPECT_EQ(sortedCopy(successful_keys), keys);
    }

    /// Subcase B: unmatched <Key> persists until retries exhaust -> must throw and leave successful_keys empty.
    {
        MockS3DeleteServer server([](size_t, const Strings &) -> MockDeleteResponse
        {
            return MockDeleteResponse{
                .status = Poco::Net::HTTPResponse::HTTP_OK,
                .body = makePartialErrorXml({
                    {"", "SlowDown", "Throttled without key"},
                }),
            };
        });

        auto client = makeTestS3Client(server.getUrl());
        S3Capabilities capabilities;
        auto req_settings = makePartialRetrySettings(/* attempts = */ 1);

        Strings keys = {"k1", "k2"};
        Strings successful_keys;
        EXPECT_THROW(
            deleteFilesFromS3(
                client, "test-bucket", keys, /* if_exists = */ true, capabilities, req_settings,
                /* batch_size = */ 100, nullptr, {}, {}, std::nullopt, &successful_keys),
            S3Exception);
        EXPECT_TRUE(successful_keys.empty());
    }
}

#endif
