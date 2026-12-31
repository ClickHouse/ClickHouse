#pragma once

#include "config.h"

#include <string>
#include <vector>

#if USE_AWS_S3

#include <Common/HistogramMetrics.h>
#include <Common/SecretString.h>
#include <Common/RemoteHostFilter.h>
#include <Common/ProxyConfiguration.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/HTTPCommon.h>
#include <IO/HTTPHeaderEntries.h>
#include <IO/HTTPRequestThrottler.h>
#include <IO/AWS/HTTPClient.h>
#include <IO/S3Defines.h>

#include <base/types.h>

#include <atomic>
#include <condition_variable>
#include <mutex>

#include <fmt/format.h>

#if USE_SILK
#include <silk/fibers/event.h>
#endif


namespace DB
{
class Context;
class HTTPHeaderFilter;
}

namespace Poco::Net
{
class HTTPMessage;
}

namespace DB
{
class StorageCredentialsProvider;
}

namespace DB::S3
{

/// HTTP 400 from S3 with non-empty `x-amz-bucket-region` (wrong SigV4 signing region for the bucket).
bool isS3WrongSigningRegionBadRequest(int status_code, const Poco::Net::HTTPMessage & response);

/// Percent-encodes anew a path that is percent-encoded already or is not encoded at all, such as the path
/// of a redirect, which a server can return decoded. The result is `AWS::encodePath` of the decoded path,
/// except for an encoded slash (`%2F`): it is a part of a path segment, not a separator of segments,
/// and it stays encoded.
String reencodeRequestPath(std::string_view encoded_path);

/// Renders an HTTP response code for logs and error messages.
/// The status is zero when no response has been received at all, e.g. after a network error.
/// Printing that as a number is confusing.
String httpResponseCodeToString(int response_code);

/// Bounds only the response wait of a credential-acquisition round trip; the connect timeout stays
/// as the caller set it. An already tighter wait is kept, a non-positive one is unbounded downstream
/// and so takes the cap.
ConnectionTimeouts getCredentialAcquisitionTimeouts(const ConnectionTimeouts & timeouts);

class ClientFactory;
class PocoHTTPClient;


struct PocoHTTPClientConfiguration
{
    struct RetryStrategy
    {
        unsigned int max_retries = DEFAULT_RETRY_ATTEMPTS;
        unsigned int initial_delay_ms = DEFAULT_RETRY_INITIAL_DELAY_MS;
        unsigned int max_delay_ms = DEFAULT_RETRY_MAX_DELAY_MS;
        double jitter_factor = DEFAULT_RETRY_JITTER_FACTOR;
    };

    /// The endpoint of the service, such as `https://s3.us-east-1.amazonaws.com`.
    String endpoint_override;
    /// The region that the requests are signed for. By default it is taken from the environment (`AWS_DEFAULT_REGION`,
    /// `AWS_REGION`), then from the profile, and otherwise it is `us-east-1`. See also `updateSchemeAndRegion`.
    String region;
    /// `http` or `https`.
    String scheme = "https";
    String user_agent;

    UInt64 connect_timeout_ms = 1000;
    UInt64 request_timeout_ms = 3000;
    bool enable_tcp_keep_alive = true;
    UInt64 tcp_keep_alive_interval_ms = 30000;

    /// If it is set, it is used instead of the strategy that is made from `retry_strategy`,
    /// e.g. by the clients of the credentials providers.
    AWS::RetryStrategyPtr retry_strategy_override;

    /// A request that is redirected is repeated at the new location with all of its headers, the `Authorization`
    /// one included, and the new location can be a connection without TLS. A client whose credentials must not
    /// get there turns the redirects off: a redirect is an error for it, and nothing is sent to its location.
    bool follow_redirects = true;

    std::function<ProxyConfiguration()> per_request_configuration;
    String force_region;
    const RemoteHostFilter & remote_host_filter;
    unsigned int s3_max_redirects = DEFAULT_MAX_REDIRECTS;
    RetryStrategy retry_strategy;
    UInt64 expired_token_retry_timeout_ms = 0;
    bool s3_slow_all_threads_after_network_error;
    bool s3_slow_all_threads_after_retryable_error;
    bool enable_s3_requests_logging;
    HTTPConnectionGroupType group;
    std::optional<std::string> opt_disk_name;
    HTTPRequestThrottler request_throttler;

    NormalizedHTTPHeaderEntries extra_headers;
    /// When set, its `BearerToken` is sent in the `Authorization` header of every request.
    std::shared_ptr<StorageCredentialsProvider> bearer_token_provider;
    /// When set, every request checks `headers_to_check` against this filter: a config reload can change it after the client is built.
    const HTTPHeaderFilter * http_header_filter = nullptr;
    HTTPHeaderEntries headers_to_check;
    String http_client;
    String service_account;
    String metadata_service;
    String request_token_path;
    String google_adc_client_id;
    SecretString google_adc_client_secret;
    SecretString google_adc_refresh_token;
    /// Content of a Google service account JSON key file, an alternative to the ADC triple.
    SecretString google_service_account_key;

    /// See PoolBase::BehaviourOnLimit
    bool s3_use_adaptive_timeouts = true;
    size_t http_keep_alive_timeout = DEFAULT_HTTP_KEEP_ALIVE_TIMEOUT;
    size_t http_keep_alive_max_requests = DEFAULT_HTTP_KEEP_ALIVE_MAX_REQUEST;

    UInt64 http_max_fields = 1000000;
    UInt64 http_max_field_name_size = 128 * 1024;
    UInt64 http_max_field_value_size = 128 * 1024;

    /// Whether the requests sent by this client are the ones `system.blob_storage_log` logs, so they
    /// may publish their connection to it. Set only for the client of the object storage itself, not
    /// for the clients of its credentials providers, whose requests can share a scope with a logged
    /// one; see `HTTPConnectionInfoHelperRequests`.
    bool publish_connection_info = false;

    std::function<void(const ProxyConfiguration &)> error_report;

    void updateSchemeAndRegion();
    /// Throws on inconsistent delays and clamps `jitter_factor` into [0, 1].
    void validateRetryStrategy();

    /// `remote_host_filter` is a reference, so it must not be bound to a temporary.
    PocoHTTPClientConfiguration(
        std::function<ProxyConfiguration()> per_request_configuration_,
        const String & force_region_,
        const RemoteHostFilter && remote_host_filter_,
        unsigned int s3_max_redirects_,
        RetryStrategy retry_strategy_,
        bool s3_slow_all_threads_after_network_error_,
        bool s3_slow_all_threads_after_retryable_error_,
        bool enable_s3_requests_logging_,
        HTTPConnectionGroupType group_,
        std::optional<std::string> opt_disk_name_,
        bool s3_use_adaptive_timeouts_,
        const HTTPRequestThrottler & request_throttler_,
        std::function<void(const ProxyConfiguration &)> error_report_) = delete;

private:
    PocoHTTPClientConfiguration(
        std::function<ProxyConfiguration()> per_request_configuration_,
        std::string_view force_region_,
        const RemoteHostFilter & remote_host_filter_,
        unsigned int s3_max_redirects_,
        RetryStrategy retry_strategy_,
        bool s3_slow_all_threads_after_network_error_,
        bool s3_slow_all_threads_after_retryable_error_,
        bool enable_s3_requests_logging_,
        HTTPConnectionGroupType group_,
        std::optional<std::string> opt_disk_name_,
        bool s3_use_adaptive_timeouts_,
        const HTTPRequestThrottler & request_throttler_,
        std::function<void(const ProxyConfiguration &)> error_report_);

    friend ClientFactory;
};


/// Sends the requests with the HTTP sessions of ClickHouse: with its connection pools, timeouts,
/// proxy resolvers, throttlers, the filter of remote hosts, and the metrics.
class PocoHTTPClient : public AWS::IHTTPClient
{
public:
    explicit PocoHTTPClient(const PocoHTTPClientConfiguration & client_configuration);
    ~PocoHTTPClient() override = default;

    AWS::HTTPResponse makeRequest(AWS::HTTPRequest & request) const override;

    void sleepBeforeRetry(std::chrono::milliseconds duration) const override;

    void disableRequestProcessing() override;
    void enableRequestProcessing() override;
    [[nodiscard]] bool isRequestProcessingEnabled() const override { return !request_processing_disabled_flag.load(std::memory_order_relaxed); }

private:

    enum class S3MetricType : uint8_t
    {
        Microseconds,
        Count,
        Errors,
        Throttling,
        Redirects,

        EnumSize,
    };

    enum class S3LatencyType : uint8_t
    {
        FirstByteAttempt1,
        FirstByteAttempt2,
        FirstByteAttemptN,
        Connect,

        EnumSize,
    };

    enum class S3MetricKind : uint8_t
    {
        Read,
        Write,

        EnumSize,
    };

    ConnectionTimeouts getTimeouts(const String & method, bool first_attempt, bool first_byte, bool server_side_copy) const;

    void makeRequestInternalImpl(AWS::HTTPRequest & request, AWS::HTTPResponse & response) const;

    static S3LatencyType getFirstByteLatencyType(size_t sdk_attempt, size_t ch_attempt);

protected:
    virtual void makeRequestInternal(AWS::HTTPRequest & request, AWS::HTTPResponse & response) const;

    static S3MetricKind getMetricKind(const AWS::HTTPRequest & request);
    void addMetric(const AWS::HTTPRequest & request, S3MetricType type, ProfileEvents::Count amount = 1) const;
    void observeLatency(const AWS::HTTPRequest & request, S3LatencyType type, HistogramMetrics::Value latency) const;

    std::function<ProxyConfiguration()> per_request_configuration;
    std::function<void(const ProxyConfiguration &)> error_report;
    ConnectionTimeouts timeouts;
    const RemoteHostFilter & remote_host_filter;
    unsigned int s3_max_redirects = DEFAULT_MAX_REDIRECTS;
    bool s3_use_adaptive_timeouts = true;
    const UInt64 http_max_fields = 1000000;
    const UInt64 http_max_field_name_size = 128 * 1024;
    const UInt64 http_max_field_value_size = 128 * 1024;
    bool enable_s3_requests_logging = false;
    HTTPConnectionGroupType group = HTTPConnectionGroupType::STORAGE;
    bool publish_connection_info = false;

    HTTPRequestThrottler request_throttler;

    const NormalizedHTTPHeaderEntries extra_headers;
    const std::shared_ptr<StorageCredentialsProvider> bearer_token_provider;
    const HTTPHeaderFilter * http_header_filter = nullptr;
    const HTTPHeaderEntries headers_to_check;

    std::atomic<bool> request_processing_disabled_flag = false;
    mutable std::mutex request_processing_mutex;
    mutable std::condition_variable request_processing_disabled_condition;
#if USE_SILK
    mutable silk::FiberEvent request_processing_disabled;
#endif
};

class PocoHTTPClientGCPOAuth : public PocoHTTPClient
{
public:
    explicit PocoHTTPClientGCPOAuth(const PocoHTTPClientConfiguration & client_configuration);

    SecretString getBearerToken() const;
private:
    void makeRequestInternal(AWS::HTTPRequest & request, AWS::HTTPResponse & response) const override;

    struct BearerToken
    {
        SecretString token;
        std::chrono::system_clock::time_point is_valid_to;
    };

    const String service_account;
    const String metadata_service;
    const String request_token_path;
    const String google_adc_client_id;
    const SecretString google_adc_client_secret;
    const SecretString google_adc_refresh_token;
    const SecretString google_service_account_key;

    mutable std::mutex mutex;
    mutable std::optional<BearerToken> bearer_token TSA_GUARDED_BY(mutex);

    BearerToken requestBearerToken() const TSA_REQUIRES(mutex);
    BearerToken requestBearerTokenFromADC() const;
    BearerToken requestBearerTokenFromServiceAccountKey() const;
};

}

#endif
