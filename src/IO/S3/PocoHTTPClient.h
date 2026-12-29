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
#include <IO/StdStreamFromReadBuffer.h>
#include <IO/S3Defines.h>

#include <aws/core/client/ClientConfiguration.h>
#include <aws/core/http/HttpClient.h>
#include <aws/core/http/HttpRequest.h>
#include <aws/core/http/standard/StandardHttpResponse.h>

#include <base/types.h>

#include <fmt/format.h>

#if USE_SILK
#include <silk/fibers/event.h>
#endif


namespace Aws::Http::Standard
{
class StandardHttpResponse;
}

namespace DB
{
class Context;
class HTTPHeaderFilter;
}

namespace Poco::Net
{
class HTTPMessage;
}

namespace DB::S3
{
class GCSTokenCredentialsProvider;

/// HTTP 400 from S3 with non-empty `x-amz-bucket-region` (wrong SigV4 signing region for the bucket).
bool isS3WrongSigningRegionBadRequest(int status_code, const Poco::Net::HTTPMessage & response);

/// Renders an HTTP response code for logs and error messages.
/// The AWS SDK reports `REQUEST_NOT_MADE` (-1) when no response has been received at all, e.g. after a network error.
/// Printing that as a number is confusing, and casting it to an unsigned type turns it into 18446744073709551615.
String httpResponseCodeToString(Aws::Http::HttpResponseCode response_code);

/// Percent-encodes a request path exactly as `PocoHTTPClient` writes it into the request line.
String encodeRequestPath(const String & path);

/// The same for a path that is percent-encoded already, the way the AWS SDK puts it into the URI of a request.
/// The result is `encodeRequestPath` of the decoded path, except for an encoded slash (`%2F`): it is a part
/// of a path segment, not a separator of segments, and it stays encoded.
String reencodeRequestPath(std::string_view encoded_path);

/// Bounds only the response wait of a credential-acquisition round trip; the connect timeout stays
/// as the caller set it. An already tighter wait is kept, a non-positive one is unbounded downstream
/// and so takes the cap.
ConnectionTimeouts getCredentialAcquisitionTimeouts(const ConnectionTimeouts & timeouts);

class ClientFactory;
class PocoHTTPClient;


struct PocoHTTPClientConfiguration : public Aws::Client::ClientConfiguration
{
    struct RetryStrategy
    {
        unsigned int max_retries = DEFAULT_RETRY_ATTEMPTS;
        unsigned int initial_delay_ms = DEFAULT_RETRY_INITIAL_DELAY_MS;
        unsigned int max_delay_ms = DEFAULT_RETRY_MAX_DELAY_MS;
        double jitter_factor = DEFAULT_RETRY_JITTER_FACTOR;
    };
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
    /// When set, its token is sent in the `Authorization` header of every request.
    std::shared_ptr<GCSTokenCredentialsProvider> gcs_token_provider;
    /// The credentials provider can get new credentials after S3 rejects the current ones, see `CredentialsConfiguration::credentials_provider`.
    bool has_refreshable_credentials = false;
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

    /// Constructor of Aws::Client::ClientConfiguration must be called after AWS SDK initialization.
    friend ClientFactory;
};


class PocoHTTPResponse : public Aws::Http::Standard::StandardHttpResponse
{
public:
    using SessionPtr = HTTPSessionPtr;

    explicit PocoHTTPResponse(const std::shared_ptr<const Aws::Http::HttpRequest> & request)
        : Aws::Http::Standard::StandardHttpResponse(request)
        , body_stream(request->GetResponseStreamFactory())
    {
    }

    /// Takes the body of the response as a ReadBuffer, which reads from the socket of the
    /// session. The buffer keeps the session alive, and is reachable through the `rdbuf` of the
    /// stream, so that ClickHouse can read the body through the buffer while the AWS SDK, which
    /// only accepts an `std::iostream`, can still parse it as a stream.
    void SetResponseBody(std::unique_ptr<ReadBuffer> body, size_t body_size) /// NOLINT
    {
        body_stream = Aws::Utils::Stream::ResponseStream(
            Aws::New<StdStreamFromReadBuffer>("http result streambuf", std::move(body), body_size));
    }

    void SetResponseBody(std::string & response_body) /// NOLINT
    {
        auto * stream = Aws::New<std::stringstream>("http result buf", response_body); // STYLE_CHECK_ALLOW_STD_STRING_STREAM
        stream->exceptions(std::ios::failbit);
        body_stream = Aws::Utils::Stream::ResponseStream(std::move(stream));
    }

    [[nodiscard]] Aws::IOStream & GetResponseBody() const override
    {
        return body_stream.GetUnderlyingStream();
    }

    Aws::Utils::Stream::ResponseStream && SwapResponseStreamOwnership() override
    {
        return std::move(body_stream);
    }

private:
    Aws::Utils::Stream::ResponseStream body_stream;
};


class PocoHTTPClient : public Aws::Http::HttpClient
{
public:
    explicit PocoHTTPClient(const PocoHTTPClientConfiguration & client_configuration);
    explicit PocoHTTPClient(const Aws::Client::ClientConfiguration & client_configuration);
    ~PocoHTTPClient() override = default;

    std::shared_ptr<Aws::Http::HttpResponse> MakeRequest(
        const std::shared_ptr<Aws::Http::HttpRequest> & request,
        Aws::Utils::RateLimits::RateLimiterInterface * readLimiter,
        Aws::Utils::RateLimits::RateLimiterInterface * writeLimiter) const override;

    void RetryRequestSleep(std::chrono::milliseconds sleep_time) override;

    void DisableRequestProcessing() override;
    void EnableRequestProcessing() override;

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

    void makeRequestInternalImpl(
        Aws::Http::HttpRequest & request,
        std::shared_ptr<PocoHTTPResponse> & response,
        Aws::Utils::RateLimits::RateLimiterInterface * readLimiter,
        Aws::Utils::RateLimits::RateLimiterInterface * writeLimiter) const;

    static S3LatencyType getFirstByteLatencyType(size_t sdk_attempt, size_t ch_attempt);

protected:
    virtual void makeRequestInternal(
        Aws::Http::HttpRequest & request,
        std::shared_ptr<PocoHTTPResponse> & response,
        Aws::Utils::RateLimits::RateLimiterInterface * readLimiter,
        Aws::Utils::RateLimits::RateLimiterInterface * writeLimiter) const;

    static S3MetricKind getMetricKind(const Aws::Http::HttpRequest & request);
    void addMetric(const Aws::Http::HttpRequest & request, S3MetricType type, ProfileEvents::Count amount = 1) const;
    void observeLatency(const Aws::Http::HttpRequest & request, S3LatencyType type, HistogramMetrics::Value latency) const;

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
    const std::shared_ptr<GCSTokenCredentialsProvider> gcs_token_provider;
    const HTTPHeaderFilter * http_header_filter = nullptr;
    const HTTPHeaderEntries headers_to_check;

#if USE_SILK
    silk::FiberEvent request_processing_disabled;
#endif
};

class PocoHTTPClientGCPOAuth : public PocoHTTPClient
{
public:
    explicit PocoHTTPClientGCPOAuth(const PocoHTTPClientConfiguration & client_configuration);

    SecretString getBearerToken() const;
private:
    void makeRequestInternal(
        Aws::Http::HttpRequest & request,
        std::shared_ptr<PocoHTTPResponse> & response,
        Aws::Utils::RateLimits::RateLimiterInterface * readLimiter,
        Aws::Utils::RateLimits::RateLimiterInterface * writeLimiter) const override;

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

/// Without this, `{}` prints the underlying number, which is meaningless for `REQUEST_NOT_MADE`.
template <> struct fmt::formatter<Aws::Http::HttpResponseCode> : fmt::formatter<std::string>
{
    auto format(Aws::Http::HttpResponseCode response_code, auto & ctx) const
    {
        return formatter<std::string>::format(DB::S3::httpResponseCodeToString(response_code), ctx);
    }
};

#endif
