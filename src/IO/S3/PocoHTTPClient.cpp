#include <Poco/Timespan.h>
#include <Poco/Net/NetException.h>
#include <Common/NetException.h>
#include <Common/config_version.h>
#include "config.h"

#if USE_AWS_S3

#include <IO/S3/PocoHTTPClient.h>
#include <IO/S3/Requests.h>
#include <IO/AWS/ProfileConfig.h>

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
#include <IO/ReadBufferFromString.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <IO/S3/ProviderType.h>
#include <Interpreters/Context.h>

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
}

namespace CurrentMetrics
{
    extern const Metric S3Requests;
}

namespace DB::ErrorCodes
{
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

String reencodeRequestPath(std::string_view encoded_path)
{
    String res;
    size_t pos = 0;
    while (true)
    {
        const size_t end = std::min(encoded_path.find('/', pos), encoded_path.size());

        /// Inside a segment a slash is one more character to encode.
        res += AWS::encodeURIComponent(AWS::decodeURIComponent(encoded_path.substr(pos, end - pos)));

        if (end == encoded_path.size())
            break;
        res += '/';
        pos = end + 1;
    }
    return res;
}

String httpResponseCodeToString(int response_code)
{
    if (response_code <= 0)
        return "none (no response from the server)";
    return std::to_string(response_code);
}

/// The region that a client uses if it is not told one: the same sources, in the same order, as the AWS tools have.
static String getDefaultRegion()
{
    if (String region = AWS::getEnvironmentVariable("AWS_DEFAULT_REGION"); !region.empty())
        return region;
    if (String region = AWS::getEnvironmentVariable("AWS_REGION"); !region.empty())
        return region;
    if (String region = AWS::loadProfile(AWS::getProfileName()).getValue("region"); !region.empty())
        return region;
    return "us-east-1";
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
    region = getDefaultRegion();
    user_agent = std::string(VERSION_FULL) + VERSION_OFFICIAL;
    validateRetryStrategy();

    // Make sure throttlers update DiskS3* profile events if necessary
    if (group == HTTPConnectionGroupType::DISK)
    {
        request_throttler.disk_get_amount = ProfileEvents::DiskS3GetRequestThrottlerCount;
        request_throttler.disk_get_blocked = ProfileEvents::DiskS3GetRequestThrottlerBlocked;
        request_throttler.disk_get_sleep_us = ProfileEvents::DiskS3GetRequestThrottlerSleepMicroseconds;
        request_throttler.disk_put_amount = ProfileEvents::DiskS3PutRequestThrottlerCount;
        request_throttler.disk_put_blocked = ProfileEvents::DiskS3PutRequestThrottlerBlocked;
        request_throttler.disk_put_sleep_us = ProfileEvents::DiskS3PutRequestThrottlerSleepMicroseconds;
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
    if (!endpoint_override.empty())
    {
        static const RE2 region_pattern(R"(^s3[.\-]([a-z0-9\-]+)\.amazonaws\.)");
        static const RE2 s3express_region_pattern(R"(^s3express(?:-[a-z0-9\-]+)?(?:\.dualstack)?\.([a-z0-9\-]+)\.amazonaws\.)");
        Poco::URI uri(endpoint_override);
        if (uri.getScheme() == "http")
            scheme = "http";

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
                /// In the global mode the requests are signed for `us-east-1`, and the client switches to another region
                /// if the service suggests one.
                region = AWS_GLOBAL_REGION;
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
        .withConnectionTimeout(Poco::Timespan(client_configuration.connect_timeout_ms * 1000))
        .withSendTimeout(Poco::Timespan(client_configuration.request_timeout_ms * 1000))
        .withReceiveTimeout(Poco::Timespan(client_configuration.request_timeout_ms * 1000))
        .withTCPKeepAliveTimeout(Poco::Timespan(
            client_configuration.enable_tcp_keep_alive ? client_configuration.tcp_keep_alive_interval_ms * 1000 : 0))
        .withHTTPKeepAliveTimeout(Poco::Timespan(client_configuration.http_keep_alive_timeout, 0))
        .withHTTPKeepAliveMaxRequests(client_configuration.http_keep_alive_max_requests);
}

PocoHTTPClient::PocoHTTPClient(const PocoHTTPClientConfiguration & client_configuration)
    : per_request_configuration(client_configuration.per_request_configuration)
    , error_report(client_configuration.error_report)
    , timeouts(getTimeoutsFromConfiguration(client_configuration))
    , remote_host_filter(client_configuration.remote_host_filter)
    , s3_max_redirects(client_configuration.follow_redirects ? client_configuration.s3_max_redirects : 0)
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

void PocoHTTPClient::sleepBeforeRetry(std::chrono::milliseconds duration) const
{
#if USE_SILK
    if (Silk::isInsideFiber())
    {
        silk::FiberEvent::Future disabled;
        request_processing_disabled.wait(&disabled);
        std::ignore = silk::FiberFuture::waitWithTimeout(&disabled, std::chrono::nanoseconds(duration).count());
        disabled.cancel();
        disabled.wait();
        return;
    }
#endif
    std::unique_lock lock(request_processing_mutex);
    request_processing_disabled_condition.wait_for(
        lock, duration, [this] { return request_processing_disabled_flag.load(std::memory_order_relaxed); });
}

void PocoHTTPClient::disableRequestProcessing()
{
    {
        std::lock_guard lock(request_processing_mutex);
        request_processing_disabled_flag.store(true, std::memory_order_relaxed);
    }
    request_processing_disabled_condition.notify_all();
#if USE_SILK
    request_processing_disabled.set();
#endif
}

void PocoHTTPClient::enableRequestProcessing()
{
#if USE_SILK
    request_processing_disabled.reset();
#endif
    std::lock_guard lock(request_processing_mutex);
    request_processing_disabled_flag.store(false, std::memory_order_relaxed);
}

AWS::HTTPResponse PocoHTTPClient::makeRequest(AWS::HTTPRequest & request) const
{
    try
    {
        /// Refuse a forbidden header before the `gcp_oauth` client requests its token and before a connection is made.
        /// `makeRequestInternalImpl` checks again right before each send, as a config reload or a `307` can come in between.
        if (http_header_filter)
            http_header_filter->checkHeaders(headers_to_check);

        AWS::HTTPResponse response;
        makeRequestInternal(request, response);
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
    bool isServerSideCopyRequest(const AWS::HTTPRequest & request)
    {
        return request.headers.contains("x-amz-copy-source") || request.headers.contains("x-goog-copy-source");
    }

    /// No comments:
    /// 1) https://aws.amazon.com/premiumsupport/knowledge-center/s3-resolve-200-internalerror/
    /// 2) https://github.com/aws/aws-sdk-cpp/issues/658
    bool checkRequestCanReturn2xxAndErrorInBody(const AWS::HTTPRequest & request)
    {
        const auto & query_params = request.query;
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

PocoHTTPClient::S3MetricKind PocoHTTPClient::getMetricKind(const AWS::HTTPRequest & request)
{
    switch (request.method)
    {
        case AWS::HTTPMethod::Get:
        case AWS::HTTPMethod::Head:
            return S3MetricKind::Read;
        case AWS::HTTPMethod::Post:
        case AWS::HTTPMethod::Delete:
        case AWS::HTTPMethod::Put:
        case AWS::HTTPMethod::Patch:
            return S3MetricKind::Write;
    }
    UNREACHABLE();
}

void PocoHTTPClient::addMetric(const AWS::HTTPRequest & request, S3MetricType type, ProfileEvents::Count amount) const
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

void PocoHTTPClient::observeLatency(const AWS::HTTPRequest & request, S3LatencyType type, HistogramMetrics::Value latency) const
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

    const String http_method_label(AWS::toString(request.method));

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

void PocoHTTPClient::makeRequestInternal(AWS::HTTPRequest & request, AWS::HTTPResponse & response) const
{
    if (bearer_token_provider)
    {
        const auto token = std::get<BearerToken>(bearer_token_provider->get().value).token;
        checkGCPOAuthAccessToken(token);
        request.headers["authorization"] = fmt::format("Bearer {}", token);
    }
    makeRequestInternalImpl(request, response);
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

void PocoHTTPClient::makeRequestInternalImpl(AWS::HTTPRequest & request, AWS::HTTPResponse & response) const
{
    LoggerPtr log = getLogger("AWSClient");
    constexpr UInt64 simulated_network_latency_ms = 50;

    /// Disabled request processing (see `S3ObjectStorage::shutdown`) does not refuse new requests:
    /// it only stops retries and wakes the sleep before a retry, as in the AWS SDK.

    /// The scheme and the authority of the request, and after a redirect, of its location.
    String uri = request.getURL();
    /// The path and the query string. A redirect replaces them with the ones of its location.
    String path_and_query = request.getTarget();
    const String method(AWS::toString(request.method));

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

    switch (request.method)
    {
        case AWS::HTTPMethod::Get:
        case AWS::HTTPMethod::Head:
            /// Limits get request per second rate for GET, SELECT and all other requests, excluding throttled by put throttler
            /// (i.e. throttles GetObject, HeadObject)
            request_throttler.throttleHTTPGet();
            break;
        case AWS::HTTPMethod::Put:
        case AWS::HTTPMethod::Post:
        case AWS::HTTPMethod::Patch:
            /// Limits put request per second rate for PUT, COPY, POST, LIST requests
            /// (i.e. throttles PutObject, CopyObject, ListObjects, CreateMultipartUpload, UploadPartCopy, UploadPart, CompleteMultipartUpload)
            request_throttler.throttleHTTPPut();
            break;
        case AWS::HTTPMethod::Delete:
            /// DELETE and CANCEL requests are not throttled by either put or get throttler
            break;
    }

    addMetric(request, S3MetricType::Count);
    CurrentMetrics::Increment metric_increment{CurrentMetrics::S3Requests};

    UInt64 connect_time = 0;
    UInt64 first_byte_time = 0;
    bool latency_recorded = false;
    /// In case of an error this address is written to the logs.
    String remote_address;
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

    auto exception_handler = [&](AWS::ErrorType code)
    {
        account_error();

        /// Only a failure of the connection is worth sending the request again.
        bool is_network_error = code == AWS::ErrorType::NETWORK_CONNECTION;
        response = AWS::HTTPResponse{};
        response.client_error = AWS::Error(code, "", getCurrentExceptionMessage(/* with_stacktrace */ !is_network_error), is_network_error);
        response.client_error->remote_address = remote_address;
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
            Poco::URI target_uri(uri);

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
            remote_address = session->getResolvedAddress();

            if (enable_s3_requests_logging)
                LOG_TEST(log, "Send S3 request to: {} (IP: {})", target_uri.toString(), remote_address);

            Poco::Net::HTTPRequest poco_request(Poco::Net::HTTPRequest::HTTP_1_1);

            poco_request.setSuppressKeepAliveHeader(true);
            /// The path is sent exactly as the request has it: the signature is made for this very encoding of the path.
            /// `target_uri` is not used for that, because it keeps the path decoded and encodes fewer characters:
            /// a slash that is encoded (`%2F`) belongs to a path segment, such as the ARN of a model of Amazon Bedrock.
            poco_request.setURI(path_and_query);
            poco_request.setMethod(method);

            /// The names of the headers of the request are in lower case. The whitespace around a value is not a part of it
            /// (the signature is made without it as well), and a line break at the end of a value, such as the one of a token
            /// that was read from a file, would end the headers of the request.
            for (const auto & [header_name, header_value] : request.headers)
                poco_request.set(header_name, String(trimWhitespace(header_value)));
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

            if (request.body)
            {
                if (enable_s3_requests_logging)
                    LOG_TEST(log, "Writing request body.");

                /// Rewind the body.
                /// NOTE: we should do that always (even if `attempt == 0`) because the same request is sent again when it is retried.
                request.body->seek(0, SEEK_SET);

                setTimeouts(*session, getTimeouts(method, first_attempt, /*first_byte*/ false, server_side_copy));
                /// The body can be read from a disk, see `createS3UploadBody`: an early error stops that.
                size_t size = 0;
                while (!request_body->stoppedByResponse() && !request.body->eof())
                {
                    size_t chunk_size = request.body->available();
                    request_body->write(request.body->position(), chunk_size);
                    request.body->position() += chunk_size;
                    size += chunk_size;
                }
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

                /// The path of the location is encoded anew: a server can return it decoded.
                /// The query string is taken as the server has encoded it.
                const Poco::URI location_uri(location, /* enable_url_encoding */ false);
                path_and_query = reencodeRequestPath(location_uri.getPath());
                if (path_and_query.empty())
                    path_and_query = "/";
                if (const auto & query = location_uri.getRawQuery(); !query.empty())
                {
                    path_and_query += '?';
                    path_and_query += query;
                }
                if (enable_s3_requests_logging)
                    LOG_TEST(log, "Redirecting request to new location: {}", location);

                addMetric(request, S3MetricType::Redirects);
                continue;
            }

            response.status = status_code;
            response.remote_address = remote_address;

            /// GCS answers in its own spelling and the results are parsed only from the `x-amz-` one, so add
            /// that alongside for the headers the request side renames. The original is kept too.
            const auto add_response_header = [&](const std::string & name, const std::string & value)
            {
                String lower_name = Poco::toLower(name);
                if (auto amz_name = translateHeaderNameFromGCS(lower_name))
                    response.headers[*amz_name] = value;
                response.headers[std::move(lower_name)] = value;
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
                    response.status = Poco::Net::HTTPResponse::HTTP_INTERNAL_SERVER_ERROR;

                    addMetric(request, S3MetricType::Errors);
                    if (error_report)
                        error_report(proxy_configuration);
                }

                /// The body is read already: expose it from the memory.
                response.body = std::make_unique<ReadBufferFromOwnString>(std::move(response_string));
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
                response.body = std::move(response_body);
            }

            return;
        }
        throw Exception(ErrorCodes::TOO_MANY_REDIRECTS, "Too many redirects while trying to access {}", request.getURL());
    }
    catch (Poco::Net::NetException &)
    {
        LOG_DEBUG(log, "Failed to make request to: {}: will be retried, Poco::Net::NetException: {}", uri, getCurrentExceptionMessage(/* with_stacktrace */ true));
        exception_handler(AWS::ErrorType::NETWORK_CONNECTION);
    }
    catch (Poco::IOException &)
    {
        LOG_DEBUG(log, "Failed to make request to: {}: will be retried, Poco::IOException: {}", uri, getCurrentExceptionMessage(/* with_stacktrace */ true));
        exception_handler(AWS::ErrorType::NETWORK_CONNECTION);
    }
    catch (Poco::TimeoutException &)
    {
        LOG_DEBUG(log, "Failed to make request to: {}: will be retried, Poco::TimeoutException: {}", uri, getCurrentExceptionMessage(/* with_stacktrace */ true));
        exception_handler(AWS::ErrorType::NETWORK_CONNECTION);
    }
    catch (const NetException & e)
    {
        bool dns_error = e.code() == ErrorCodes::DNS_ERROR;
        LOG_DEBUG(log, "Failed to make request to: {}: {}DB::NetException: {}",
            uri,
            dns_error ? "the error about DNS, " : "will be retried, ",
            getCurrentExceptionMessage(/* with_stacktrace */ true));
        exception_handler(dns_error ? AWS::ErrorType::ENDPOINT_RESOLUTION_FAILURE : AWS::ErrorType::NETWORK_CONNECTION);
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

void PocoHTTPClientGCPOAuth::makeRequestInternal(AWS::HTTPRequest & request, AWS::HTTPResponse & response) const
{
    request.headers["authorization"] = fmt::format("Bearer {}", getBearerToken());
    PocoHTTPClient::makeRequestInternal(request, response);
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
