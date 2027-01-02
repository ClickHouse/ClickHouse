#include <Poco/Timespan.h>
#include <Poco/Net/NetException.h>
#include <Common/NetException.h>
#include <Common/config_version.h>
#include "config.h"

#if USE_AWS_S3

#include <IO/S3/PocoHTTPClient.h>
#include <IO/S3/AwsFormat.h>
#include <IO/S3/Requests.h>

#include <algorithm>
#include <functional>

#include <Common/logger_useful.h>
#include <Common/FailPoint.h>
#include <Common/HTTPConnectionInfo.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/Stopwatch.h>
#include <Common/StringUtils.h>
#include <Common/Throttler.h>
#include <Common/re2.h>
#include <Common/Silk/FiberScheduler.h>
#include <base/sleep.h>
#include <IO/Expect404ResponseScope.h>
#include <IO/GCPOAuth.h>
#include <IO/HTTPCommon.h>
#include <IO/ReadHelpers.h>
#include <IO/StorageCredentialsProvider.h>
#include <IO/copyData.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <IO/S3/ProviderType.h>
#include <Interpreters/Context.h>

#include <aws/core/http/HttpRequest.h>
#include <smithy/tracing/NoopTelemetryProvider.h>
#include <aws/core/http/HttpResponse.h>
#include <aws/core/utils/xml/XmlSerializer.h>
#include <aws/core/monitoring/HttpClientMetrics.h>
#include <aws/core/utils/ratelimiter/RateLimiterInterface.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/JSON/JSON.h>
#include <Poco/JSON/Object.h>
#include <Poco/JSON/Parser.h>

#include <boost/algorithm/string.hpp>


static const int SUCCESS_RESPONSE_MIN = 200;
static const int SUCCESS_RESPONSE_MAX = 299;

namespace ProfileEvents
{
    extern const Event S3ReadMicroseconds;
    extern const Event S3ReadRequestsCount;
    extern const Event S3ReadRequestsErrors;
    extern const Event S3ReadRequestsThrottling;
    extern const Event S3ReadRequestsRedirects;

    extern const Event S3WriteMicroseconds;
    extern const Event S3WriteRequestsCount;
    extern const Event S3WriteRequestsErrors;
    extern const Event S3WriteRequestsThrottling;
    extern const Event S3WriteRequestsRedirects;
    extern const Event S3DeleteObjectsKeysRequested;

    extern const Event DiskS3ReadMicroseconds;
    extern const Event DiskS3ReadRequestsCount;
    extern const Event DiskS3ReadRequestsErrors;
    extern const Event DiskS3ReadRequestsThrottling;
    extern const Event DiskS3ReadRequestsRedirects;

    extern const Event DiskS3WriteMicroseconds;
    extern const Event DiskS3WriteRequestsCount;
    extern const Event DiskS3WriteRequestsErrors;
    extern const Event DiskS3WriteRequestsThrottling;
    extern const Event DiskS3WriteRequestsRedirects;

    extern const Event DiskS3GetRequestThrottlerCount;
    extern const Event DiskS3GetRequestThrottlerBlocked;
    extern const Event DiskS3GetRequestThrottlerSleepMicroseconds;
    extern const Event DiskS3PutRequestThrottlerCount;
    extern const Event DiskS3PutRequestThrottlerBlocked;
    extern const Event DiskS3PutRequestThrottlerSleepMicroseconds;
    extern const Event DiskS3DeleteObjectThrottlerCount;
    extern const Event DiskS3DeleteObjectThrottlerBlocked;
    extern const Event DiskS3DeleteObjectThrottlerSleepMicroseconds;
}

namespace CurrentMetrics
{
    extern const Metric S3Requests;
}

namespace DB::ErrorCodes
{
    extern const int NOT_IMPLEMENTED;
    extern const int TOO_MANY_REDIRECTS;
    extern const int DNS_ERROR;
    extern const int AUTHENTICATION_FAILED;
    extern const int BAD_ARGUMENTS;
}

namespace DB::FailPoints
{
    extern const char s3_slow_response[];
}

namespace HistogramMetrics
{
    extern MetricFamily & S3Connect;
    extern MetricFamily & DiskS3Connect;
    extern MetricFamily & S3FirstByte;
    extern MetricFamily & DiskS3FirstByte;
}

namespace DB::S3
{

bool isS3WrongSigningRegionBadRequest(int status_code, const Poco::Net::HTTPMessage & response)
{
    if (status_code != Poco::Net::HTTPResponse::HTTP_BAD_REQUEST)
        return false;
    if (!response.has("x-amz-bucket-region"))
        return false;
    return !response.get("x-amz-bucket-region").empty();
}

String httpResponseCodeToString(Aws::Http::HttpResponseCode response_code)
{
    if (response_code == Aws::Http::HttpResponseCode::REQUEST_NOT_MADE)
        return "none (no response from the server)";
    return std::to_string(static_cast<std::underlying_type_t<Aws::Http::HttpResponseCode>>(response_code));
}

String encodeRequestPath(const String & path)
{
    String encoded;
    Poco::URI::encode(path, "?#:;+@&=%", encoded); /// Poco::URI::RESERVED_QUERY_PARAM without '/' plus percent sign.
    return encoded;
}

String reencodeRequestPath(std::string_view encoded_path)
{
    String encoded;
    String segment;
    size_t pos = 0;
    while (true)
    {
        const size_t end = std::min(encoded_path.find('/', pos), encoded_path.size());

        /// Inside a segment a slash is one more character to encode.
        segment.clear();
        Poco::URI::decode(encoded_path.substr(pos, end - pos), segment);
        Poco::URI::encode(segment, "?#:;+@&=%/", encoded);

        if (end == encoded_path.size())
            break;
        encoded += '/';
        pos = end + 1;
    }
    return encoded;
}

PocoHTTPClientConfiguration::PocoHTTPClientConfiguration(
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
    std::function<void(const ProxyConfiguration &)> error_report_)
    : per_request_configuration(per_request_configuration_)
    , force_region(force_region_)
    , remote_host_filter(remote_host_filter_)
    , s3_max_redirects(s3_max_redirects_)
    , retry_strategy(retry_strategy_)
    , s3_slow_all_threads_after_network_error(s3_slow_all_threads_after_network_error_)
    , s3_slow_all_threads_after_retryable_error(s3_slow_all_threads_after_retryable_error_)
    , enable_s3_requests_logging(enable_s3_requests_logging_)
    , group(group_)
    , opt_disk_name(std::move(opt_disk_name_))
    , request_throttler(request_throttler_)
    , s3_use_adaptive_timeouts(s3_use_adaptive_timeouts_)
    , error_report(error_report_)
{
    /// This is used to identify configurations created by us.
    userAgent = std::string(VERSION_FULL) + VERSION_OFFICIAL;
    validateRetryStrategy();

    /// NOTE: In some places AWS SDK expects it to be non-null.
    telemetryProvider = smithy::components::tracing::NoopTelemetryProvider::CreateProvider();

    /// NOTE: Without these settings AWS SDK enable transfer-encoding: chunked and content-encoding: aws-chunked
    /// We don't use them and MinIO server doesn't support them.
    checksumConfig.requestChecksumCalculation = Aws::Client::RequestChecksumCalculation::WHEN_REQUIRED;
    checksumConfig.responseChecksumValidation = Aws::Client::ResponseChecksumValidation::WHEN_REQUIRED;

    // Make sure throttlers update DiskS3* profile events if necessary
    if (group == HTTPConnectionGroupType::DISK)
    {
        request_throttler.disk_get_amount = ProfileEvents::DiskS3GetRequestThrottlerCount;
        request_throttler.disk_get_blocked = ProfileEvents::DiskS3GetRequestThrottlerBlocked;
        request_throttler.disk_get_sleep_us = ProfileEvents::DiskS3GetRequestThrottlerSleepMicroseconds;
        request_throttler.disk_put_amount = ProfileEvents::DiskS3PutRequestThrottlerCount;
        request_throttler.disk_put_blocked = ProfileEvents::DiskS3PutRequestThrottlerBlocked;
        request_throttler.disk_put_sleep_us = ProfileEvents::DiskS3PutRequestThrottlerSleepMicroseconds;
        request_throttler.disk_delete_object_amount = ProfileEvents::DiskS3DeleteObjectThrottlerCount;
        request_throttler.disk_delete_object_blocked = ProfileEvents::DiskS3DeleteObjectThrottlerBlocked;
        request_throttler.disk_delete_object_sleep_us = ProfileEvents::DiskS3DeleteObjectThrottlerSleepMicroseconds;
    }
}

void PocoHTTPClientConfiguration::validateRetryStrategy()
{
    if (retry_strategy.initial_delay_ms > retry_strategy.max_delay_ms)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "Initial retry delay must not exceed the maximum retry delay");
    if (retry_strategy.jitter_factor < 0 || retry_strategy.jitter_factor > 1)
    {
        LOG_INFO(getLogger("PocoHTTPClientConfiguration"), "Jitter factor for the retry strategy must be within the [0, 1], clamping");
        retry_strategy.jitter_factor = std::clamp(retry_strategy.jitter_factor, 0.0, 1.0);
    }
}

void PocoHTTPClientConfiguration::updateSchemeAndRegion()
{
    if (!endpointOverride.empty())
    {
        static const RE2 region_pattern(R"(^s3[.\-]([a-z0-9\-]+)\.amazonaws\.)");
        static const RE2 s3express_region_pattern(R"(^s3express(?:-[a-z0-9\-]+)?(?:\.dualstack)?\.([a-z0-9\-]+)\.amazonaws\.)");
        Poco::URI uri(endpointOverride.c_str());
        if (uri.getScheme() == "http")
            scheme = Aws::Http::Scheme::HTTP;

        if (force_region.empty())
        {
            String matched_region;
            if (
                re2::RE2::PartialMatch(uri.getHost(), region_pattern, &matched_region)
                || re2::RE2::PartialMatch(uri.getHost(), s3express_region_pattern, &matched_region))
            {
                boost::algorithm::to_lower(matched_region);
                region = matched_region;
            }
            else
            {
                /// In global mode AWS C++ SDK sends `us-east-1` but accepts switching to another one if being suggested.
                region = Aws::Region::AWS_GLOBAL;
            }
        }
        else
        {
            region = force_region;
        }
    }
}

/// Chosen per request, so that one client and its shared credentials providers serve both fibers and threads.
/// Amber always uses fiber-aware transport. A fiber uses it inside `Silk::ThreadModeScope` too, as Amber already does.
static HTTPConnectionTransport getTransport(HTTPConnectionGroupType group)
{
    if (group == HTTPConnectionGroupType::AMBER || Silk::isInsideFiber())
        return HTTPConnectionTransport::FiberAware;
    return HTTPConnectionTransport::FiberUnaware;
}

static ConnectionTimeouts getTimeoutsFromConfiguration(const PocoHTTPClientConfiguration & client_configuration)
{
    return ConnectionTimeouts()
        .withConnectionTimeout(Poco::Timespan(client_configuration.connectTimeoutMs * 1000))
        .withSendTimeout(Poco::Timespan(client_configuration.requestTimeoutMs * 1000))
        .withReceiveTimeout(Poco::Timespan(client_configuration.requestTimeoutMs * 1000))
        .withTCPKeepAliveTimeout(Poco::Timespan(
            client_configuration.enableTcpKeepAlive ? client_configuration.tcpKeepAliveIntervalMs * 1000 : 0))
        .withHTTPKeepAliveTimeout(Poco::Timespan(client_configuration.http_keep_alive_timeout, 0))
        .withHTTPKeepAliveMaxRequests(client_configuration.http_keep_alive_max_requests);
}

PocoHTTPClient::PocoHTTPClient(const PocoHTTPClientConfiguration & client_configuration)
    : per_request_configuration(client_configuration.per_request_configuration)
    , error_report(client_configuration.error_report)
    , timeouts(getTimeoutsFromConfiguration(client_configuration))
    , remote_host_filter(client_configuration.remote_host_filter)
    , s3_max_redirects(client_configuration.s3_max_redirects)
    , s3_use_adaptive_timeouts(client_configuration.s3_use_adaptive_timeouts)
    , http_max_fields(client_configuration.http_max_fields)
    , http_max_field_name_size(client_configuration.http_max_field_name_size)
    , http_max_field_value_size(client_configuration.http_max_field_value_size)
    , enable_s3_requests_logging(client_configuration.enable_s3_requests_logging)
    , group(client_configuration.group)
    , publish_connection_info(client_configuration.publish_connection_info)
    , request_throttler(client_configuration.request_throttler)
    , extra_headers(client_configuration.extra_headers)
    , bearer_token_provider(client_configuration.bearer_token_provider)
    , http_header_filter(client_configuration.http_header_filter)
    , headers_to_check(client_configuration.headers_to_check)
{
}

PocoHTTPClient::PocoHTTPClient(const Aws::Client::ClientConfiguration & client_configuration)
    : timeouts(ConnectionTimeouts()
       .withConnectionTimeout(Poco::Timespan(client_configuration.connectTimeoutMs * 1000))
       .withSendTimeout(Poco::Timespan(client_configuration.requestTimeoutMs * 1000))
       .withReceiveTimeout(Poco::Timespan(client_configuration.requestTimeoutMs * 1000))
       .withTCPKeepAliveTimeout(Poco::Timespan(
           client_configuration.enableTcpKeepAlive ? client_configuration.tcpKeepAliveIntervalMs * 1000 : 0))),
    remote_host_filter(Context::getGlobalContextInstance()->getRemoteHostFilter()),
    /// A client of the AWS SDK can ask not to follow redirects, as the clients of Amazon Bedrock do.
    /// A request that is redirected is repeated at the new location with all of its headers, the
    /// `Authorization` one included, and the new location can be a connection without TLS: an API key
    /// that is sent as a bearer token only over TLS would get there. So for such a client a redirect
    /// is an error, and nothing is sent to its location.
    s3_max_redirects(client_configuration.followRedirects == Aws::Client::FollowRedirectsPolicy::NEVER ? 0 : DEFAULT_MAX_REDIRECTS),
    /// The timeouts are the ones that this configuration asks for. The adaptive timeouts are a setting of the
    /// clients that ClickHouse makes for S3: they cut the first attempt of a request short, at durations that
    /// are chosen for the requests of S3 (half a second for the response to a `GET`, 30 seconds for the one to
    /// a `POST`), and leave the rest to the retries. A model of Amazon Bedrock can take longer than that to
    /// answer: its request would be given up and sent again while the model still works on the first one.
    s3_use_adaptive_timeouts(false)
{
}

void PocoHTTPClient::RetryRequestSleep(std::chrono::milliseconds sleep_time)
{
#if USE_SILK
    if (Silk::isInsideFiber())
    {
        silk::FiberEvent::Future disabled;
        request_processing_disabled.wait(&disabled);
        std::ignore = silk::FiberFuture::waitWithTimeout(&disabled, std::chrono::nanoseconds(sleep_time).count());
        disabled.cancel();
        disabled.wait();
        return;
    }
#endif
    Aws::Http::HttpClient::RetryRequestSleep(sleep_time);
}

void PocoHTTPClient::DisableRequestProcessing()
{
    Aws::Http::HttpClient::DisableRequestProcessing();
#if USE_SILK
    request_processing_disabled.set();
#endif
}

void PocoHTTPClient::EnableRequestProcessing()
{
#if USE_SILK
    request_processing_disabled.reset();
#endif
    Aws::Http::HttpClient::EnableRequestProcessing();
}

std::shared_ptr<Aws::Http::HttpResponse> PocoHTTPClient::MakeRequest(
    const std::shared_ptr<Aws::Http::HttpRequest> & request,
    Aws::Utils::RateLimits::RateLimiterInterface * readLimiter,
    Aws::Utils::RateLimits::RateLimiterInterface * writeLimiter) const
{
    try
    {
        /// Refuse a forbidden header before the `gcp_oauth` client requests its token and before a connection is made.
        /// `makeRequestInternalImpl` checks again right before each send, as a config reload or a `307` can come in between.
        if (http_header_filter)
            http_header_filter->checkHeaders(headers_to_check);

        auto response = Aws::MakeShared<PocoHTTPResponse>("PocoHTTPClient", request);
        makeRequestInternal(*request, response, readLimiter, writeLimiter);
        return response;
    }
    catch (const Exception &)
    {
        throw;
    }
    catch (const Poco::Exception & e)
    {
        throw Exception(Exception::CreateFromPocoTag{}, e);
    }
    catch (const std::exception & e)
    {
        throw Exception(Exception::CreateFromSTDTag{}, e);
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
        throw;
    }
}

namespace
{
    bool isServerSideCopyRequest(const Aws::Http::HttpRequest & request)
    {
        return request.HasHeader("x-amz-copy-source") || request.HasHeader("x-goog-copy-source");
    }

    /// No comments:
    /// 1) https://aws.amazon.com/premiumsupport/knowledge-center/s3-resolve-200-internalerror/
    /// 2) https://github.com/aws/aws-sdk-cpp/issues/658
    bool checkRequestCanReturn2xxAndErrorInBody(Aws::Http::HttpRequest & request)
    {
        auto query_params = request.GetQueryStringParameters();
        if (isServerSideCopyRequest(request))
        {
            /// CopyObject https://docs.aws.amazon.com/AmazonS3/latest/API/API_CopyObject.html
            if (query_params.empty())
                return true;

            /// UploadPartCopy https://docs.aws.amazon.com/AmazonS3/latest/API/API_UploadPartCopy.html
            if (query_params.contains("partNumber") && query_params.contains("uploadId"))
                return true;

        }
        else
        {
            /// CompleteMultipartUpload https://docs.aws.amazon.com/AmazonS3/latest/API/API_CompleteMultipartUpload.html
            if (query_params.size() == 1 && query_params.contains("uploadId"))
                return true;
        }

        return false;
    }
}

PocoHTTPClient::S3MetricKind PocoHTTPClient::getMetricKind(const Aws::Http::HttpRequest & request)
{
    switch (request.GetMethod())
    {
        case Aws::Http::HttpMethod::HTTP_GET:
        case Aws::Http::HttpMethod::HTTP_HEAD:
        case Aws::Http::HttpMethod::HTTP_TRACE:
        case Aws::Http::HttpMethod::HTTP_OPTIONS:
        case Aws::Http::HttpMethod::HTTP_CONNECT:
            return S3MetricKind::Read;
        case Aws::Http::HttpMethod::HTTP_POST:
        case Aws::Http::HttpMethod::HTTP_DELETE:
        case Aws::Http::HttpMethod::HTTP_PUT:
        case Aws::Http::HttpMethod::HTTP_PATCH:
            return S3MetricKind::Write;
    }
    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported request method");
}

void PocoHTTPClient::addMetric(const Aws::Http::HttpRequest & request, S3MetricType type, ProfileEvents::Count amount) const
{
    static const ProfileEvents::Event events_map[static_cast<size_t>(S3MetricType::EnumSize)][static_cast<size_t>(S3MetricKind::EnumSize)] =
    {
        {ProfileEvents::S3ReadMicroseconds, ProfileEvents::S3WriteMicroseconds},
        {ProfileEvents::S3ReadRequestsCount, ProfileEvents::S3WriteRequestsCount},
        {ProfileEvents::S3ReadRequestsErrors, ProfileEvents::S3WriteRequestsErrors},
        {ProfileEvents::S3ReadRequestsThrottling, ProfileEvents::S3WriteRequestsThrottling},
        {ProfileEvents::S3ReadRequestsRedirects, ProfileEvents::S3WriteRequestsRedirects},
    };

    static const ProfileEvents::Event disk_s3_events_map[static_cast<size_t>(S3MetricType::EnumSize)][static_cast<size_t>(S3MetricKind::EnumSize)] =
    {
        {ProfileEvents::DiskS3ReadMicroseconds, ProfileEvents::DiskS3WriteMicroseconds},
        {ProfileEvents::DiskS3ReadRequestsCount, ProfileEvents::DiskS3WriteRequestsCount},
        {ProfileEvents::DiskS3ReadRequestsErrors, ProfileEvents::DiskS3WriteRequestsErrors},
        {ProfileEvents::DiskS3ReadRequestsThrottling, ProfileEvents::DiskS3WriteRequestsThrottling},
        {ProfileEvents::DiskS3ReadRequestsRedirects, ProfileEvents::DiskS3WriteRequestsRedirects},
    };

    S3MetricKind kind = getMetricKind(request);

    ProfileEvents::increment(events_map[static_cast<unsigned int>(type)][static_cast<unsigned int>(kind)], amount);
    if (group == HTTPConnectionGroupType::DISK)
        ProfileEvents::increment(disk_s3_events_map[static_cast<unsigned int>(type)][static_cast<unsigned int>(kind)], amount);
}

void PocoHTTPClient::observeLatency(const Aws::Http::HttpRequest & request, S3LatencyType type, HistogramMetrics::Value latency) const
{
    if (latency == 0)
        return;

    if (type == S3LatencyType::Connect)
    {
        static HistogramMetrics::Metric & s3_connect_metric = HistogramMetrics::S3Connect.withLabels({});
        s3_connect_metric.observe(latency);

        if (group == HTTPConnectionGroupType::DISK)
        {
            static HistogramMetrics::Metric & disk_s3_connect_metric = HistogramMetrics::DiskS3Connect.withLabels({});
            disk_s3_connect_metric.observe(latency);
        }
        return;
    }

    const String attempt_label = [](const S3LatencyType t)
    {
        switch (t)
        {
            case S3LatencyType::FirstByteAttempt1: return "1";
            case S3LatencyType::FirstByteAttempt2: return "2";
            case S3LatencyType::FirstByteAttemptN: return "N";
            default: return "UNKNOWN";
        }
    }(type);

    const String http_method_label = [](const Aws::Http::HttpMethod m)
    {
        switch (m)
        {
            case Aws::Http::HttpMethod::HTTP_GET:      return "GET";
            case Aws::Http::HttpMethod::HTTP_HEAD:     return "HEAD";
            case Aws::Http::HttpMethod::HTTP_POST:     return "POST";
            case Aws::Http::HttpMethod::HTTP_DELETE:   return "DELETE";
            case Aws::Http::HttpMethod::HTTP_PUT:      return "PUT";
            case Aws::Http::HttpMethod::HTTP_PATCH:    return "PATCH";
            case Aws::Http::HttpMethod::HTTP_CONNECT:  return "CONNECT";
            case Aws::Http::HttpMethod::HTTP_TRACE:    return "TRACE";
            case Aws::Http::HttpMethod::HTTP_OPTIONS:  return "OPTIONS";
        }
    }(request.GetMethod());

    const HistogramMetrics::LabelValues first_byte_label_values = {http_method_label, attempt_label};

    HistogramMetrics::observe(
        HistogramMetrics::S3FirstByte, first_byte_label_values, latency);

    if (group == HTTPConnectionGroupType::DISK)
    {
        HistogramMetrics::observe(
            HistogramMetrics::DiskS3FirstByte, first_byte_label_values, latency);
    }
}

ConnectionTimeouts PocoHTTPClient::getTimeouts(const String & method, bool first_attempt, bool first_byte, bool server_side_copy) const
{
    if (!s3_use_adaptive_timeouts)
        return timeouts;

    auto result = timeouts.getAdaptiveTimeouts(method, first_attempt, first_byte);
    /// S3 answers a server-side copy only after copying the data, so the wait for its response grows with the copied size.
    if (server_side_copy && !first_byte)
        result.withReceiveTimeout(timeouts.receive_timeout);
    return result;
}

void PocoHTTPClient::makeRequestInternal(
    Aws::Http::HttpRequest & request,
    std::shared_ptr<PocoHTTPResponse> & response,
    Aws::Utils::RateLimits::RateLimiterInterface * readLimiter,
    Aws::Utils::RateLimits::RateLimiterInterface * writeLimiter) const
{
    if (bearer_token_provider)
    {
        const auto token = std::get<BearerToken>(bearer_token_provider->get().value).token;
        checkGCPOAuthAccessToken(token);
        request.SetHeaderValue("Authorization", awsFormat("Bearer {}", token));
    }
    makeRequestInternalImpl(request, response, readLimiter, writeLimiter);
}

static String getMethod(const Aws::Http::HttpRequest & request)
{
    switch (request.GetMethod())
    {
        case Aws::Http::HttpMethod::HTTP_GET:
            return Poco::Net::HTTPRequest::HTTP_GET;
        case Aws::Http::HttpMethod::HTTP_POST:
            return Poco::Net::HTTPRequest::HTTP_POST;
        case Aws::Http::HttpMethod::HTTP_DELETE:
            return Poco::Net::HTTPRequest::HTTP_DELETE;
        case Aws::Http::HttpMethod::HTTP_PUT:
            return Poco::Net::HTTPRequest::HTTP_PUT;
        case Aws::Http::HttpMethod::HTTP_HEAD:
            return Poco::Net::HTTPRequest::HTTP_HEAD;
        case Aws::Http::HttpMethod::HTTP_PATCH:
            return Poco::Net::HTTPRequest::HTTP_PATCH;
        case Aws::Http::HttpMethod::HTTP_CONNECT:
            return Poco::Net::HTTPRequest::HTTP_CONNECT;
        case Aws::Http::HttpMethod::HTTP_TRACE:
            return Poco::Net::HTTPRequest::HTTP_TRACE;
        case Aws::Http::HttpMethod::HTTP_OPTIONS:
            return Poco::Net::HTTPRequest::HTTP_OPTIONS;
    }
}

PocoHTTPClient::S3LatencyType PocoHTTPClient::getFirstByteLatencyType(size_t sdk_attempt, size_t ch_attempt)
{
    S3LatencyType result = S3LatencyType::FirstByteAttempt1;
    if (sdk_attempt != 1 || ch_attempt != 1)
    {
        if ((sdk_attempt == 1 && ch_attempt == 2) || (sdk_attempt == 2 && ch_attempt == 1))
            result = S3LatencyType::FirstByteAttempt2;
        else
            result = S3LatencyType::FirstByteAttemptN;
    }
    return result;
}

void PocoHTTPClient::makeRequestInternalImpl(
    Aws::Http::HttpRequest & request,
    std::shared_ptr<PocoHTTPResponse> & response,
    Aws::Utils::RateLimits::RateLimiterInterface *,
    Aws::Utils::RateLimits::RateLimiterInterface *) const
{
    LoggerPtr log = getLogger("AWSClient");
    constexpr UInt64 simulated_network_latency_ms = 50;

    auto uri = request.GetUri().GetURIString();
    auto method = getMethod(request);

    auto sdk_attempt = getSDKAttemptNumber(request);
    auto ch_attempt = getClickHouseAttemptNumber(request);
    bool first_attempt = ch_attempt == 1 && sdk_attempt == 1;
    const bool server_side_copy = isServerSideCopyRequest(request);

    if (!first_attempt)
        LOG_DEBUG(
            log,
            "Retrying S3 request to: {}, aws sdk attempt: {}, clickhouse attempt: {}, kind: {}",
            uri, sdk_attempt, ch_attempt, getMetricKind(request) == S3MetricKind::Read ? "Read" : "Write");
    else // if (enable_s3_requests_logging)
        LOG_TEST(
            log,
            "Make S3 request to: {}, aws sdk attempt: {}, clickhouse attempt: {}, kind: {}",
            uri, sdk_attempt, ch_attempt, getMetricKind(request) == S3MetricKind::Read ? "Read" : "Write");

    switch (request.GetMethod())
    {
        case Aws::Http::HttpMethod::HTTP_GET:
        case Aws::Http::HttpMethod::HTTP_HEAD:
        case Aws::Http::HttpMethod::HTTP_TRACE:
        case Aws::Http::HttpMethod::HTTP_OPTIONS:
        case Aws::Http::HttpMethod::HTTP_CONNECT:
            /// Limits get request per second rate for GET, SELECT and all other requests, excluding throttled by put throttler
            /// (i.e. throttles GetObject, HeadObject)
            request_throttler.throttleHTTPGet();
            break;
        case Aws::Http::HttpMethod::HTTP_PUT:
        case Aws::Http::HttpMethod::HTTP_POST:
        case Aws::Http::HttpMethod::HTTP_PATCH:
            /// DeleteObjects is an HTTP POST with `?delete` query parameter. Throttle every HTTP attempt
            /// (including AWS SDK internal 429/503 retries) weighted by the number of keys in the request,
            /// isolated from `put_throttler`.
            if (request.GetMethod() == Aws::Http::HttpMethod::HTTP_POST
                && request.GetQueryStringParameters().contains("delete"))
            {
                const size_t key_count = std::max<size_t>(DeleteObjectsCountScope::getCurrentCount(), 1);
                request_throttler.throttleHTTPDeleteObjects(key_count);
                ProfileEvents::increment(ProfileEvents::S3DeleteObjectsKeysRequested, key_count);
                break;
            }
            /// Limits put request per second rate for PUT, COPY, POST, LIST requests
            /// (i.e. throttles PutObject, CopyObject, ListObjects, CreateMultipartUpload, UploadPartCopy, UploadPart, CompleteMultipartUpload)
            request_throttler.throttleHTTPPut();
            break;
        case Aws::Http::HttpMethod::HTTP_DELETE:
            /// Throttle only actual DeleteObject requests (exclude AbortMultipartUpload which carries `uploadId`).
            if (!request.GetQueryStringParameters().contains("uploadId"))
            {
                request_throttler.throttleHTTPDeleteObjects(1);
                ProfileEvents::increment(ProfileEvents::S3DeleteObjectsKeysRequested);
            }
            break;
    }

    addMetric(request, S3MetricType::Count);
    CurrentMetrics::Increment metric_increment{CurrentMetrics::S3Requests};

    UInt64 connect_time = 0;
    UInt64 first_byte_time = 0;
    bool latency_recorded = false;
    S3LatencyType first_byte_latency_type = getFirstByteLatencyType(sdk_attempt, ch_attempt);

    auto account_error = [&]()
    {
        if (!latency_recorded)
        {
            observeLatency(request, S3LatencyType::Connect, static_cast<HistogramMetrics::Value>(connect_time));
            observeLatency(request, first_byte_latency_type, static_cast<HistogramMetrics::Value>(first_byte_time));
        }
        addMetric(request, S3MetricType::Errors);
    };

    auto exception_handler = [&](Aws::Client::CoreErrors code)
    {
        account_error();

        response->SetClientErrorType(code);
        auto with_stacktrace = code != Aws::Client::CoreErrors::NETWORK_CONNECTION;
        response->SetClientErrorMessage(Aws::String(getCurrentExceptionMessage(with_stacktrace)));
    };

    try
    {
        /// Count the attempt before anything can fail: resolving the proxy and setting up the
        /// connection can both fail on their own, and the SDK retries such an attempt inside the
        /// logged entry.
        beginHTTPConnectionInfoTransportAttempt(publish_connection_info);

        ProxyConfiguration proxy_configuration;
        if (per_request_configuration)
            proxy_configuration = per_request_configuration();

        for (size_t attempt = 0; attempt <= s3_max_redirects; ++attempt)
        {
            Poco::URI target_uri(uri.c_str());

            if (enable_s3_requests_logging && !proxy_configuration.isEmpty())
                LOG_TEST(log, "Due to reverse proxy host name ({}) won't be resolved on ClickHouse side", uri);

            /// Reset times, as this may be a next session after a redirect
            connect_time = first_byte_time = 0;
            latency_recorded = false;

            /// A redirect is a request of its own.
            if (attempt > 0)
                beginHTTPConnectionInfoTransportAttempt(publish_connection_info);

            auto session = makeHTTPSession(
                group,
                target_uri,
                getTimeouts(method, first_attempt, /*first_byte*/ true, server_side_copy),
                proxy_configuration,
                &connect_time,
                getTransport(group));

            /// In case of error this address will be written to logs
            const std::string resolved_address = session->getResolvedAddress();
            request.SetResolvedRemoteHost(Aws::String(resolved_address));

            if (enable_s3_requests_logging)
                LOG_TEST(log, "Send S3 request to: {} (IP: {})", target_uri.toString(), resolved_address);

            Poco::Net::HTTPRequest poco_request(Poco::Net::HTTPRequest::HTTP_1_1);

            poco_request.setSuppressKeepAliveHeader(true);
            /** According to RFC-2616, Request-URI is allowed to be encoded.
              * However, there is no clear agreement on which exact symbols must be encoded.
              * Effectively, `Poco::URI` chooses smaller subset of characters to encode,
              * whereas Amazon S3 and Google Cloud Storage expects another one.
              * In order to successfully execute a request, a path must be exact representation
              * of decoded path used by `AWSAuthSigner`.
              * Therefore we shall encode some symbols "manually" to fit the signatures.
              *
              * The path is taken as the SDK has encoded it, not from `target_uri`, which keeps it decoded:
              * a slash that the SDK has encoded (`%2F`) belongs to a path segment, such as the ARN of a model
              * of Amazon Bedrock, and the signature is made for the path where it is encoded.
              */

            std::string path_and_query = reencodeRequestPath(Poco::URI(std::string(uri), /*enable_url_encoding=*/ false).getPath());
            std::string_view query = target_uri.getRawQuery();

            if (!query.empty())
            {
                path_and_query += '?';
                path_and_query += query;
            }

            /// `target_uri.getPath()` could return an empty string, but a proper HTTP request must
            /// always contain a non-empty URI in its first line (e.g. "POST / HTTP/1.1").
            if (path_and_query.empty())
                path_and_query = "/";

            poco_request.setURI(path_and_query);
            poco_request.setMethod(method);

            /// Headers coming from SDK are lower-cased.
            for (const auto & [header_name, header_value] : request.GetHeaders())
            {
                std::string lower_name(header_name);
                boost::algorithm::to_lower(lower_name);
                poco_request.set(lower_name, std::string(header_value));
            }
            for (const auto & header : extra_headers)
            {
                // AWS S3 canonical headers must include `Host`, `Content-Type` and any `x-amz-*`.
                // These headers will be signed. Custom S3 headers specified in ClickHouse storage conf are added in `extra_headers`.
                // At this point in the stack trace, request has already been signed and any `x-amz-*` extra headers was already added
                // to the canonical headers list. Therefore, we should not add them again to the request.
                // https://docs.aws.amazon.com/AmazonS3/latest/API/sig-v4-header-based-auth.html
                if (!header.name.starts_with("x-amz-"))
                {
                    poco_request.set(boost::algorithm::to_lower_copy(header.name), String(header.value));
                }
            }

            if (http_header_filter)
            {
                try
                {
                    http_header_filter->checkHeaders(headers_to_check);
                }
                catch (...)
                {
                    /// The pool must not keep an open connection that has not sent a request: the server may wait for it.
                    session->reset();
                    throw;
                }
            }

            const Poco::Net::HTTPHeaderLimits response_header_limits{
                .fields = static_cast<int>(http_max_fields),
                .name_length = static_cast<int>(http_max_field_name_size),
                .value_length = static_cast<int>(http_max_field_value_size)};

            Poco::Net::HTTPResponse poco_response;

            Stopwatch watch;

            auto request_body = sendHTTPRequest(
                *session, poco_request, DBMS_DEFAULT_BUFFER_SIZE, &connect_time, &first_byte_time, response_header_limits);
            /// We record connect time here and not earlier, so that if an exception occurs while sending a request,
            /// we won't record the same latency twice.
            observeLatency(request, S3LatencyType::Connect, static_cast<HistogramMetrics::Value>(connect_time));
            observeLatency(request, first_byte_latency_type, static_cast<HistogramMetrics::Value>(first_byte_time));
            latency_recorded = true;

            if (request.GetContentBody())
            {
                if (enable_s3_requests_logging)
                    LOG_TEST(log, "Writing request body.");

                /// Rewind content body buffer.
                /// NOTE: we should do that always (even if `attempt == 0`) because the same request can be retried also by AWS,
                /// see retryStrategy in Aws::Client::ClientConfiguration.
                request.GetContentBody()->clear();
                request.GetContentBody()->seekg(0);

                setTimeouts(*session, getTimeouts(method, first_attempt, /*first_byte*/ false, server_side_copy));
                /// The body can be read from a disk, see `createS3UploadBody`: an early error stops that.
                auto size = copyFromIStreamToWriteBuffer(
                    *request.GetContentBody(), *request_body, [&] { return request_body->stoppedByResponse(); });
                if (enable_s3_requests_logging)
                    LOG_TEST(log, "Written {} bytes to request body", size);
            }

            /// An error that arrived while the body was sent is received here.
            request_body->finalize();

            setTimeouts(*session, getTimeouts(method, first_attempt, /*first_byte*/ false, server_side_copy));

            /// Test-only slow-S3 simulation: delay each request after sending and before receiving its response.
            fiu_do_on(FailPoints::s3_slow_response, { sleepForMilliseconds(simulated_network_latency_ms); });

            if (enable_s3_requests_logging)
                LOG_TEST(log, "Receiving response...");
            auto response_body = receiveHTTPResponse(session, poco_response, DBMS_DEFAULT_BUFFER_SIZE);
            if (request_body->stoppedByResponse())
                LOG_DEBUG(log, "The server answered {} before the whole request body was sent to {}",
                    static_cast<int>(poco_response.getStatus()), uri);

            watch.stop();
            addMetric(request, S3MetricType::Microseconds, watch.elapsedMicroseconds());

            int status_code = static_cast<int>(poco_response.getStatus());

            if (status_code >= SUCCESS_RESPONSE_MIN && status_code <= SUCCESS_RESPONSE_MAX)
            {
                if (enable_s3_requests_logging)
                    LOG_TEST(log, "Response status: {}, {}", status_code, poco_response.getReason());
            }
            else if (Poco::Net::HTTPResponse::HTTP_PRECONDITION_FAILED == status_code)
            {
                /// PreconditionFailed (412) is an expected response for conditional writes
                /// (e.g. If-None-Match: *), not a genuine error.
                LOG_INFO(log, "Response status: {}, {}", status_code, poco_response.getReason());
            }
            else if (isS3WrongSigningRegionBadRequest(status_code, poco_response))
            {
                /// Wrong signing region: S3 returns 400 and `x-amz-bucket-region`; `getRegionForBucket` recovers.
                LOG_INFO(
                    log,
                    "Response status: {}, {}. Wrong signing region.",
                    status_code,
                    poco_response.getReason());
            }
            else if (Poco::Net::HTTPResponse::HTTP_NOT_FOUND != status_code || !Expect404ResponseScope::is404Expected())
            {
                /// Error statuses are more important so we show them even if `enable_s3_requests_logging == false`.
                LOG_ERROR(log, "Response status: {}, {}", status_code, poco_response.getReason());
            }

            if (poco_response.getStatus() == Poco::Net::HTTPResponse::HTTP_TEMPORARY_REDIRECT)
            {
                auto location = poco_response.get("location");
                remote_host_filter.checkURL(Poco::URI(location));
                uri = location;
                if (enable_s3_requests_logging)
                    LOG_TEST(log, "Redirecting request to new location: {}", location);

                addMetric(request, S3MetricType::Redirects);
                continue;
            }

            response->SetResponseCode(static_cast<Aws::Http::HttpResponseCode>(status_code));
            response->SetContentType(Aws::String(poco_response.getContentType()));

            /// GCS answers in its own spelling and the SDK parses only the `x-amz-` one, so add
            /// that alongside for the headers the request side renames. The original is kept too.
            /// The marker of decompressive transcoding (see below) is set only by this client. The same name in
            /// the user-defined metadata of an object must not reach the SDK, or it would be taken for the marker.
            const String transcoding_marker_header = "x-amz-meta-" + String(DECOMPRESSIVE_TRANSCODING_METADATA_KEY);
            const auto add_response_header = [&](const std::string & name, const std::string & value)
            {
                auto amz_name = translateHeaderNameFromGCS(name);
                if (equalsCaseInsensitive(name, transcoding_marker_header)
                    || (amz_name && equalsCaseInsensitive(*amz_name, transcoding_marker_header)))
                    return;
                response->AddHeader(Aws::String(name), Aws::String(value));
                if (amz_name)
                    response->AddHeader(Aws::String(*amz_name), Aws::String(value));
            };

            if (enable_s3_requests_logging)
            {
                WriteBufferFromOwnString headers_ss;
                for (const auto & [header_name, header_value] : poco_response)
                {
                    add_response_header(header_name, header_value);
                    headers_ss << header_name << ": " << header_value << "; ";
                }
                LOG_TEST(log, "Received headers: {}", headers_ss.str());
            }
            else
            {
                for (const auto & [header_name, header_value] : poco_response)
                    add_response_header(header_name, header_value);
            }

            /// The SDK does not parse the headers of GCS decompressive transcoding, so pass the fact to
            /// `getObjectInfo` in the user-defined metadata of the `HEAD` response.
            if (request.GetMethod() == Aws::Http::HttpMethod::HTTP_HEAD
                && isDecompressiveTranscodingResponse(
                    poco_response.has("x-goog-stored-content-encoding")
                        ? std::make_optional(poco_response.get("x-goog-stored-content-encoding"))
                        : std::nullopt,
                    poco_response.has("Content-Encoding"),
                    poco_response.has("Content-Length")))
            {
                response->AddHeader(Aws::String(transcoding_marker_header), Aws::String("true"));
            }

            /// Let callers inspect response headers that the SDK does not expose in its result types.
            if (const auto & handler = request.GetHeadersReceivedEventHandler())
                handler(&request, response.get());

            /// Request is successful but for some special requests we can have actual error message in body
            if (status_code >= SUCCESS_RESPONSE_MIN && status_code <= SUCCESS_RESPONSE_MAX && checkRequestCanReturn2xxAndErrorInBody(request))
            {
                /// reading the full response
                std::string response_string;
                readStringUntilEOF(response_string, *response_body);

                /// Just trim string so it will not be so long
                LOG_TRACE(log, "Got dangerous response with successful code {}, checking its body: '{}'", status_code, response_string.substr(0, 300));
                const static std::string_view needle = "<Error>";
                if (auto it = std::search(response_string.begin(), response_string.end(), std::default_searcher(needle.begin(), needle.end())); it != response_string.end())
                {
                    LOG_WARNING(log, "Response for the request contains an <Error> tag in the body, will treat it as an internal server error (code 500)");
                    response->SetResponseCode(Aws::Http::HttpResponseCode::INTERNAL_SERVER_ERROR);

                    addMetric(request, S3MetricType::Errors);
                    if (error_report)
                        error_report(proxy_configuration);
                }

                /// Set response from string
                response->SetResponseBody(response_string);
            }
            else
            {
                if (status_code == 429 || status_code == 503)
                {
                    /// API throttling
                    addMetric(request, S3MetricType::Throttling);
                }
                else if (status_code >= 300)
                {
                    addMetric(request, S3MetricType::Errors);
                    if (status_code >= 500 && error_report)
                        error_report(proxy_configuration);
                }

                /// expose the body, after that client reads data from it without built-in retries
                const auto content_length = poco_response.getContentLength();
                response->SetResponseBody(
                    std::move(response_body),
                    content_length == Poco::Net::HTTPMessage::UNKNOWN_CONTENT_LENGTH ? std::numeric_limits<size_t>::max()
                                                                                    : static_cast<size_t>(content_length));
            }

            return;
        }
        throw Exception(ErrorCodes::TOO_MANY_REDIRECTS, "Too many redirects while trying to access {}", request.GetUri().GetURIString());
    }
    catch (Poco::Net::NetException &)
    {
        LOG_DEBUG(log, "Failed to make request to: {}: will be retried, Poco::Net::NetException: {}", uri, getCurrentExceptionMessage(/* with_stacktrace */ true));
        exception_handler(Aws::Client::CoreErrors::NETWORK_CONNECTION);
    }
    catch (Poco::IOException &)
    {
        LOG_DEBUG(log, "Failed to make request to: {}: will be retried, Poco::IOException: {}", uri, getCurrentExceptionMessage(/* with_stacktrace */ true));
        exception_handler(Aws::Client::CoreErrors::NETWORK_CONNECTION);
    }
    catch (Poco::TimeoutException &)
    {
        LOG_DEBUG(log, "Failed to make request to: {}: will be retried, Poco::TimeoutException: {}", uri, getCurrentExceptionMessage(/* with_stacktrace */ true));
        exception_handler(Aws::Client::CoreErrors::NETWORK_CONNECTION);
    }
    catch (const NetException & e)
    {
        bool dns_error = e.code() == ErrorCodes::DNS_ERROR;
        LOG_DEBUG(log, "Failed to make request to: {}: {}DB::NetException: {}",
            uri,
            dns_error ? "the error about DNS, " : "will be retried, ",
            getCurrentExceptionMessage(/* with_stacktrace */ true));
        exception_handler(e.code() == ErrorCodes::DNS_ERROR ? Aws::Client::CoreErrors::ENDPOINT_RESOLUTION_FAILURE : Aws::Client::CoreErrors::NETWORK_CONNECTION);
    }
    catch (const Exception &)
    {
        LOG_DEBUG(log, "Failed to make request to: {}: DB::Exception: {}", uri, getCurrentExceptionMessage(/* with_stacktrace */ true));
        account_error();
        throw;
    }
    catch (...) // DB::Exception and all other exceptions
    {
        LOG_DEBUG(log, "Failed to make request to: {}: Unknown exception: {}", uri, getCurrentExceptionMessage(/* with_stacktrace */ true));
        account_error();
        throw;
    }
}

namespace
{

String getStringOrDefault(const String & str, const String & default_str)
{
    return str.empty() ? default_str : str;
}

constexpr auto DEFAULT_SERVICE_ACCOUNT = "default";
constexpr auto DEFAULT_METADATA_SERVICE = "metadata.google.internal";
constexpr auto DEFAULT_REQUEST_TOKEN_PATH = "computeMetadata/v1/instance/service-accounts";

/// A non-positive receive timeout is unbounded downstream: Poco maps it to INT_MAX microseconds in
/// `SecureSocketImpl::getMaxTimeoutOrLimit`, so it must be replaced by the cap rather than compared
/// against it.
Poco::Timespan capTimespan(Poco::Timespan timespan, Poco::Timespan cap)
{
    if (timespan.totalMicroseconds() <= 0)
        return cap;
    return std::min(timespan, cap);
}

}

ConnectionTimeouts getCredentialAcquisitionTimeouts(const ConnectionTimeouts & timeouts)
{
    const Poco::Timespan request_cap(DEFAULT_CREDENTIAL_REQUEST_TIMEOUT_MS * 1000);

    return ConnectionTimeouts(timeouts)
        .withSendTimeout(capTimespan(timeouts.send_timeout, request_cap))
        .withReceiveTimeout(capTimespan(timeouts.receive_timeout, request_cap));
}

PocoHTTPClientGCPOAuth::PocoHTTPClientGCPOAuth(const PocoHTTPClientConfiguration & client_configuration)
    : PocoHTTPClient(client_configuration)
    , service_account(getStringOrDefault(client_configuration.service_account, DEFAULT_SERVICE_ACCOUNT))
    , metadata_service(getStringOrDefault(client_configuration.metadata_service, DEFAULT_METADATA_SERVICE))
    , request_token_path(getStringOrDefault(client_configuration.request_token_path, DEFAULT_REQUEST_TOKEN_PATH))
    , google_adc_client_id(client_configuration.google_adc_client_id)
    , google_adc_client_secret(client_configuration.google_adc_client_secret)
    , google_adc_refresh_token(client_configuration.google_adc_refresh_token)
    , google_service_account_key(client_configuration.google_service_account_key)
{
    const bool has_client_id = !google_adc_client_id.empty();
    const bool has_client_secret = !google_adc_client_secret.empty();
    const bool has_refresh_token = !google_adc_refresh_token.empty();
    if (has_client_id || has_client_secret || has_refresh_token)
    {
        if (!has_client_id || !has_client_secret || !has_refresh_token)
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "GCP OAuth ADC credentials must be specified together: "
                "google_adc_client_id, google_adc_client_secret, and google_adc_refresh_token "
                "must all be set or all be empty");

        if (!google_service_account_key.empty())
            throw Exception(
                ErrorCodes::BAD_ARGUMENTS,
                "GCP OAuth credentials are ambiguous: specify either the ADC triple or google_service_account_key, not both");
    }
}

void PocoHTTPClientGCPOAuth::makeRequestInternal(
    Aws::Http::HttpRequest & request,
    std::shared_ptr<PocoHTTPResponse> & response,
    Aws::Utils::RateLimits::RateLimiterInterface * readLimiter,
    Aws::Utils::RateLimits::RateLimiterInterface * writeLimiter) const
{
    request.SetHeaderValue("Authorization", awsFormat("Bearer {}", getBearerToken()));
    PocoHTTPClient::makeRequestInternal(request, response, readLimiter, writeLimiter);
}

SecretString PocoHTTPClientGCPOAuth::getBearerToken() const
{
    std::lock_guard lock(mutex);
    if (!bearer_token || std::chrono::system_clock::now() > bearer_token->is_valid_to)
    {
        /// `postTokenRequest`, used for the ADC triple and the service account key, keeps fiber-unaware transport.
        Silk::ThreadModeScope thread_mode;
        bearer_token = requestBearerToken();
    }

    return bearer_token->token;
}

PocoHTTPClientGCPOAuth::BearerToken PocoHTTPClientGCPOAuth::requestBearerToken() const
{
    /// The token request can go out inside the scope of a logged request, but is not that request.
    HTTPConnectionInfoHelperRequests helper_requests;

    if (!google_adc_client_id.empty() && !google_adc_client_secret.empty() && !google_adc_refresh_token.empty())
        return requestBearerTokenFromADC();

    if (!google_service_account_key.empty())
        return requestBearerTokenFromServiceAccountKey();

    chassert(!request_token_path.empty());
    chassert(!metadata_service.empty());
    chassert(!service_account.empty());

    Poco::URI url;
    url.setScheme("http");
    url.setHost(metadata_service);
    url.setPath(fmt::format("{}/{}/token", request_token_path, service_account));

    Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_GET, url.toString(), Poco::Net::HTTPRequest::HTTP_1_1);
    request.add("metadata-flavor", "Google");

    auto log = getLogger("PocoHTTPClientGCPOAuth");

    auto session = makeHTTPSession(group, url, getCredentialAcquisitionTimeouts(timeouts), {}, nullptr, getTransport(group));

    if (enable_s3_requests_logging)
        LOG_TEST(log, "Make request to: {} (IP: {})", url.toString(), session->getResolvedAddress());

    sendHTTPRequest(*session, request)->finalize();

    Poco::Net::HTTPResponse response;
    auto in = receiveHTTPResponse(*session, response);

    if (response.getStatus() != Poco::Net::HTTPResponse::HTTP_OK)
        throw Exception(ErrorCodes::AUTHENTICATION_FAILED, "Failed to request bearer token: {}", response.getReason());

    String token_json_raw;
    readStringUntilEOF(token_json_raw, *in);

    if (enable_s3_requests_logging)
        LOG_TEST(log, "Received token in response: {}", token_json_raw);

    Poco::JSON::Parser parser;
    auto object = parser.parse(token_json_raw).extract<Poco::JSON::Object::Ptr>();

    if (!object->has("access_token") || !object->has("expires_in") || !object->has("token_type"))
        throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
            "Unexpected structure of response. Response should have fields: 'access_token', 'expires_in', 'token_type'");

    auto token_type = object->getValue<String>("token_type");
    if (token_type != "Bearer")
        throw Exception(ErrorCodes::AUTHENTICATION_FAILED,
            "Unexpected structure of response. Expected Bearer token, got {}", token_type);

    auto token = object->getValue<String>("access_token");
    checkGCPOAuthAccessToken(token);

    return
    {
        .token = SecretString(token),
        .is_valid_to = std::chrono::system_clock::now() + std::chrono::seconds(object->getValue<Int64>("expires_in"))
    };
}

PocoHTTPClientGCPOAuth::BearerToken PocoHTTPClientGCPOAuth::requestBearerTokenFromADC() const
{
    auto result = fetchGCPOAuthToken(
        google_adc_client_id, google_adc_client_secret, google_adc_refresh_token, getCredentialAcquisitionTimeouts(timeouts), group);
    return
    {
        .token = std::move(result.access_token),
        .is_valid_to = std::chrono::system_clock::now() + std::chrono::seconds(result.expires_in * 9 / 10)
    };
}

PocoHTTPClientGCPOAuth::BearerToken PocoHTTPClientGCPOAuth::requestBearerTokenFromServiceAccountKey() const
{
    auto [assertion, token_endpoint] = makeGCPServiceAccountAssertion(google_service_account_key, GCP_CLOUD_PLATFORM_OAUTH_SCOPE);
    /// The token endpoint comes from the user-provided key, validate it against the allowed hosts.
    remote_host_filter.checkURL(Poco::URI(token_endpoint));

    auto result = fetchGCPOAuthTokenWithJWTAssertion(assertion, token_endpoint, getCredentialAcquisitionTimeouts(timeouts), group);
    return
    {
        .token = std::move(result.access_token),
        .is_valid_to = std::chrono::system_clock::now() + std::chrono::seconds(result.expires_in * 9 / 10)
    };
}

}

#endif
