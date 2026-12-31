#include <IO/AzureBlobStorage/PocoHTTPClient.h>

#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <IO/HTTPCommon.h>  // Add this include at the top
#include <Common/NetException.h>
#include <Common/Throttler.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Common/logger_useful.h>
#include <Common/FailPoint.h>
#include <Common/FiberLocal.h>
#include <Common/HTTPConnectionInfo.h>
#include <IO/WriteBufferFromString.h>
#include <IO/Operators.h>
#include <IO/ConnectionTimeouts.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Net/HTTPClientSession.h>
#include <Poco/Net/NetException.h>
#include <Poco/String.h>
#include <Poco/URI.h>
#include <azure/core/http/http.hpp>
#include <azure/core/http/policies/policy.hpp>
#include <azure/storage/common/storage_exception.hpp>
#include <azure/core/credentials/credentials.hpp>

#include <algorithm>


namespace DB::ErrorCodes
{
    extern const int TOO_MANY_REDIRECTS;
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
}

namespace DB::FailPoints
{
    extern const char azure_inject_forbidden_response[];
    extern const char azure_inject_forbidden_response_once[];
    extern const char azure_inject_auth_failure_on_request[];
    extern const char azure_inject_auth_failure_on_request_once[];
    extern const char azure_inject_poco_timeout[];
    extern const char azure_inject_poco_timeout_once[];
    extern const char azure_inject_poco_network_error[];
    extern const char azure_inject_poco_network_error_once[];
    extern const char azure_inject_lost_response_of_conditional_write_once[];
    extern const char azure_inject_bad_request[];
}

namespace ProfileEvents
{
    extern const Event AzureReadMicroseconds;
    extern const Event AzureReadRequestsCount;
    extern const Event AzureReadRequestsErrors;
    extern const Event AzureReadRequestsThrottling;
    extern const Event AzureReadRequestsRedirects;

    extern const Event AzureWriteMicroseconds;
    extern const Event AzureWriteRequestsCount;
    extern const Event AzureWriteRequestsErrors;
    extern const Event AzureWriteRequestsThrottling;
    extern const Event AzureWriteRequestsRedirects;

    extern const Event DiskAzureReadMicroseconds;
    extern const Event DiskAzureReadRequestsCount;
    extern const Event DiskAzureReadRequestsErrors;
    extern const Event DiskAzureReadRequestsThrottling;
    extern const Event DiskAzureReadRequestsRedirects;

    extern const Event DiskAzureWriteMicroseconds;
    extern const Event DiskAzureWriteRequestsCount;
    extern const Event DiskAzureWriteRequestsErrors;
    extern const Event DiskAzureWriteRequestsThrottling;
    extern const Event DiskAzureWriteRequestsRedirects;
}

namespace CurrentMetrics
{
    extern const Metric AzureRequests;
}

namespace HistogramMetrics
{
    extern MetricFamily & AzureBlobConnect;
    extern MetricFamily & DiskAzureConnect;
    extern MetricFamily & AzureFirstByte;
    extern MetricFamily & DiskAzureFirstByte;
}

namespace DB
{

namespace
{

class EmptyBodyStream : public Azure::Core::IO::BodyStream
{
public:
    EmptyBodyStream() = default;

    [[nodiscard]] int64_t Length() const override
    {
        return 0;
    }

    void Rewind() override
    {
    }

    size_t OnRead(uint8_t *, size_t, Azure::Core::Context const &) override
    {
        return 0;
    }
};

/// The body of a response, read straight from the socket of the session, which the buffer keeps
/// alive. A read lands in the memory the SDK provides, without a copy in between.
class ReadBufferBodyStream : public Azure::Core::IO::BodyStream
{
private:
    std::unique_ptr<DB::HTTPResponseReadBuffer> body;
    Int64 length;

public:
    ReadBufferBodyStream(std::unique_ptr<DB::HTTPResponseReadBuffer> body_, Int64 length_)
        : body(std::move(body_))
        , length(length_)
    {
    }

    [[nodiscard]] int64_t Length() const override
    {
        return length;
    }

    void Rewind() override
    {
        /// Nothing has been read yet, so the stream is already at its beginning. Going back to
        /// an earlier position is impossible: the data is gone from the socket. The SDK retries
        /// by sending the request again, which produces a new response and a new body.
        if (body->count() != 0)
            throw DB::Exception(
                DB::ErrorCodes::NOT_IMPLEMENTED, "Cannot rewind the body of an HTTP response after {} bytes were read", body->count());
    }

private:
    size_t OnRead(uint8_t * buffer, size_t count, Azure::Core::Context const &) override
    {
        if (!buffer || count == 0)
            return 0;

        return body->readBig(reinterpret_cast<char *>(buffer), count);
    }
};

}

namespace
{

constinit FiberLocal<PocoAzureHTTPClient::WriteAttemptsScope *, FiberLocalSlot::AZURE_WRITE_ATTEMPTS_SCOPE> current_write_attempts_scope;

/// Only a known refusal proves that an attempt was not applied. No answer, a success, a server error, or any other answer
/// may follow an applied attempt.
bool attemptMayHaveBeenApplied(std::optional<Azure::Core::Http::HttpStatusCode> code)
{
    if (!code)
        return true;
    using Azure::Core::Http::HttpStatusCode;
    switch (*code)
    {
        case HttpStatusCode::BadRequest:
        case HttpStatusCode::Unauthorized:
        case HttpStatusCode::Forbidden:
        case HttpStatusCode::NotFound:
        case HttpStatusCode::Conflict:
        case HttpStatusCode::PreconditionFailed:
        case HttpStatusCode::PayloadTooLarge:
        case HttpStatusCode::TooManyRequests:
            return false;
        default:
            return true;
    }
}

}

PocoAzureHTTPClient::WriteAttemptsScope::WriteAttemptsScope(AttemptsRecord & record_)
    : record(record_)
    , previous(current_write_attempts_scope)
{
    current_write_attempts_scope = this;
}

PocoAzureHTTPClient::WriteAttemptsScope::~WriteAttemptsScope()
{
    current_write_attempts_scope = previous;
}

/// Other requests of the scope, e.g. for a token of the credentials, do not publish the blob.
void PocoAzureHTTPClient::recordWriteAttempt(
    const Azure::Core::Http::Request & request, std::optional<Azure::Core::Http::HttpStatusCode> code)
{
    auto * scope = current_write_attempts_scope.get();
    if (!scope || request.GetMethod() != Azure::Core::Http::HttpMethod::Put)
        return;
    if (attemptMayHaveBeenApplied(code))
        scope->record.may_have_been_applied = true;
    /// 409 `BlobAlreadyExists` or `PathAlreadyExists` answers `If-None-Match: *`, and 412 `ConditionNotMet` answers `If-Match`.
    scope->record.precondition_refused
        = code == Azure::Core::Http::HttpStatusCode::Conflict || code == Azure::Core::Http::HttpStatusCode::PreconditionFailed;
}

std::unique_ptr<Azure::Core::Http::RawResponse> PocoAzureHTTPClient::Send(
    Azure::Core::Http::Request & request,
    Azure::Core::Context const & context)
{
    /// Test-only: inject a 403 by returning it like the real transport. Returned (not thrown) so it goes
    /// through the SDK RetryPolicy — a thrown exception would bypass it and test only the ClickHouse loops.
    fiu_do_on(DB::FailPoints::azure_inject_forbidden_response,
    {
        auto injected = std::make_unique<Azure::Core::Http::RawResponse>(
            1, 1, Azure::Core::Http::HttpStatusCode::Forbidden, "Forbidden (injected by failpoint)");
        injected->SetBodyStream(std::make_unique<EmptyBodyStream>());
        return injected;
    });

    /// Test-only: transient 403 — returned once, so the SDK retry recovers on the next attempt.
    fiu_do_on(DB::FailPoints::azure_inject_forbidden_response_once,
    {
        auto injected = std::make_unique<Azure::Core::Http::RawResponse>(
            1, 1, Azure::Core::Http::HttpStatusCode::Forbidden, "Forbidden (injected by failpoint)");
        injected->SetBodyStream(std::make_unique<EmptyBodyStream>());
        return injected;
    });

    /// Test-only: throw AuthenticationException on the read path (production throws it from the SDK token policy).
    fiu_do_on(DB::FailPoints::azure_inject_auth_failure_on_request,
    {
        throw Azure::Core::Credentials::AuthenticationException("Authentication failed (injected by failpoint)");
    });
    fiu_do_on(DB::FailPoints::azure_inject_auth_failure_on_request_once,
    {
        throw Azure::Core::Credentials::AuthenticationException("Authentication failed (injected by failpoint)");
    });

    /// Test-only: non-retryable 400 (negative control) — a real failure must still report the part broken.
    fiu_do_on(DB::FailPoints::azure_inject_bad_request,
    {
        auto injected = std::make_unique<Azure::Core::Http::RawResponse>(
            1, 1, Azure::Core::Http::HttpStatusCode::BadRequest, "Bad request (injected by failpoint)");
        injected->SetBodyStream(std::make_unique<EmptyBodyStream>());
        return injected;
    });

    CurrentMetrics::Increment metric_increment{CurrentMetrics::AzureRequests};

    size_t redirects_left = max_redirects;
    // Just make a single request attempt, retries will be handled by the caller
    std::unique_ptr<Azure::Core::Http::RawResponse> response;
    try
    {
        response = makeRequestInternalImpl(request, context, redirects_left);
    }
    catch (...)
    {
        recordWriteAttempt(request, std::nullopt);
        throw;
    }
    recordWriteAttempt(request, response->GetStatusCode());
    return response;
}

void PocoAzureHTTPClient::addMetric(const std::string & method, AzureMetricType type, ProfileEvents::Count amount) const
{
    static const ProfileEvents::Event events_map[static_cast<size_t>(AzureMetricType::EnumSize)][static_cast<size_t>(AzureMetricKind::EnumSize)] = {
        {ProfileEvents::AzureReadMicroseconds, ProfileEvents::AzureWriteMicroseconds},
        {ProfileEvents::AzureReadRequestsCount, ProfileEvents::AzureWriteRequestsCount},
        {ProfileEvents::AzureReadRequestsErrors, ProfileEvents::AzureWriteRequestsErrors},
        {ProfileEvents::AzureReadRequestsThrottling, ProfileEvents::AzureWriteRequestsThrottling},
        {ProfileEvents::AzureReadRequestsRedirects, ProfileEvents::AzureWriteRequestsRedirects},
    };

    static const ProfileEvents::Event disk_s3_events_map[static_cast<size_t>(AzureMetricType::EnumSize)][static_cast<size_t>(AzureMetricKind::EnumSize)] = {
        {ProfileEvents::DiskAzureReadMicroseconds, ProfileEvents::DiskAzureWriteMicroseconds},
        {ProfileEvents::DiskAzureReadRequestsCount, ProfileEvents::DiskAzureWriteRequestsCount},
        {ProfileEvents::DiskAzureReadRequestsErrors, ProfileEvents::DiskAzureWriteRequestsErrors},
        {ProfileEvents::DiskAzureReadRequestsThrottling, ProfileEvents::DiskAzureWriteRequestsThrottling},
        {ProfileEvents::DiskAzureReadRequestsRedirects, ProfileEvents::DiskAzureWriteRequestsRedirects},
    };

    auto kind = getMetricKind(method);

    ProfileEvents::increment(events_map[static_cast<unsigned int>(type)][static_cast<unsigned int>(kind)], amount);
    if (for_disk_azure)
        ProfileEvents::increment(disk_s3_events_map[static_cast<unsigned int>(type)][static_cast<unsigned int>(kind)], amount);
}

PocoAzureHTTPClient::AzureMetricKind PocoAzureHTTPClient::getMetricKind(const std::string & method) const
{
    if (method == "GET" || method == "HEAD")
        return AzureMetricKind::Read;
    else if (method == "POST" || method == "PUT" || method == "PATCH" || method == "DELETE")
        return AzureMetricKind::Write;

    throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Unsupported request method: {}", method);
}

void PocoAzureHTTPClient::observeLatency(const std::string & method, AzureLatencyType type, HistogramMetrics::Value latency) const
{
    if (type == AzureLatencyType::Connect)
    {
        static HistogramMetrics::Metric & azure_connect_metric = HistogramMetrics::AzureBlobConnect.withLabels({});
        azure_connect_metric.observe(latency);

        if (for_disk_azure)
        {
            static HistogramMetrics::Metric & disk_azure_connect_metric = HistogramMetrics::DiskAzureConnect.withLabels({});
            disk_azure_connect_metric.observe(latency);
        }
        return;
    }

    const String attempt_label = [](const AzureLatencyType t)
    {
        switch (t)
        {
            case AzureLatencyType::FirstByteAttempt1: return "1";
            case AzureLatencyType::FirstByteAttempt2: return "2";
            case AzureLatencyType::FirstByteAttemptN: return "N";
            default: return "UNKNOWN";
        }
    }(type);

    const HistogramMetrics::LabelValues first_byte_label_values = {method, attempt_label};

    HistogramMetrics::observe(
        HistogramMetrics::AzureFirstByte, first_byte_label_values, latency);

    if (for_disk_azure)
    {
        HistogramMetrics::observe(
            HistogramMetrics::DiskAzureFirstByte, first_byte_label_values, latency);
    }
}


static ConnectionTimeouts getTimeoutsFromConfiguration(const PocoAzureHTTPClientConfiguration & client_configuration)
{
    return ConnectionTimeouts()
        .withConnectionTimeout(Poco::Timespan(client_configuration.connect_timeout_ms * 1000))
        .withSendTimeout(Poco::Timespan(client_configuration.request_timeout_ms * 1000))
        .withReceiveTimeout(Poco::Timespan(client_configuration.request_timeout_ms * 1000))
        .withTCPKeepAliveTimeout(Poco::Timespan(client_configuration.tcp_keep_alive_interval_ms * 1000))
        .withHTTPKeepAliveTimeout(Poco::Timespan(client_configuration.http_keep_alive_timeout, 0))
        .withHTTPKeepAliveMaxRequests(client_configuration.http_keep_alive_max_requests);
}

PocoAzureHTTPClient::PocoAzureHTTPClient(const PocoAzureHTTPClientConfiguration & client_configuration)
    : timeouts(getTimeoutsFromConfiguration(client_configuration))
    , remote_host_filter(client_configuration.remote_host_filter)
    , max_redirects(client_configuration.max_redirects)
    , use_adaptive_timeouts(client_configuration.use_adaptive_timeouts)
    , http_max_fields(client_configuration.http_max_fields)
    , http_max_field_name_size(client_configuration.http_max_field_name_size)
    , http_max_field_value_size(client_configuration.http_max_field_value_size)
    , for_disk_azure(client_configuration.for_disk_azure)
    , publish_connection_info(client_configuration.publish_connection_info)
    , request_throttler(client_configuration.request_throttler)
    , extra_headers(client_configuration.extra_headers)
{}


ConnectionTimeouts PocoAzureHTTPClient::getTimeouts(const std::string & method, bool first_attempt, bool first_byte, bool server_side_copy) const
{
    if (!use_adaptive_timeouts)
        return timeouts;

    auto result = timeouts.getAdaptiveTimeouts(method, first_attempt, first_byte);
    /// Azure answers a synchronous server-side copy only after copying the data.
    if (server_side_copy && !first_byte)
        result.withReceiveTimeout(timeouts.receive_timeout);
    return result;
}

PocoAzureHTTPClient::AzureLatencyType PocoAzureHTTPClient::getByteLatencyType(size_t sdk_attempt, size_t ch_attempt) const
{
    AzureLatencyType result = AzureLatencyType::FirstByteAttempt1;
    if (sdk_attempt != 1 || ch_attempt != 1)
    {
        if ((sdk_attempt == 1 && ch_attempt == 2) || (sdk_attempt == 2 && ch_attempt == 1))
            result = AzureLatencyType::FirstByteAttempt2;
        else
            result = AzureLatencyType::FirstByteAttemptN;
    }
    return result;
}

const Azure::Core::Context::Key & PocoAzureHTTPClient::getSDKContextKeyForBufferRetry()
{
    static const Azure::Core::Context::Key buffer_retry_key;
    return buffer_retry_key;
}

static size_t getSDKRetryAttempt(const Azure::Core::Context & context)
{
    /// HACK to get the retry attempt number from the context.
    int retry_no = Azure::Core::Http::Policies::_internal::RetryPolicy::GetRetryCount(context);
    /// we will have only retry
    if (retry_no < 0)
        return 1; // First attempt is considered as attempt 1

    return retry_no + 1; // Convert to 1-based index
}

static size_t getCHRetryAttempt(const Azure::Core::Context & context)
{
    size_t number = 1;
    if (context.TryGetValue<size_t>(PocoAzureHTTPClient::getSDKContextKeyForBufferRetry(), number))
        return number + 1;

    return number;
}

std::unique_ptr<Azure::Core::Http::RawResponse> PocoAzureHTTPClient::makeRequestInternalImpl(
    Azure::Core::Http::Request & request,
    const Azure::Core::Context & context,
    size_t redirects_left)
{
    size_t sdk_retry_attempt = getSDKRetryAttempt(context);
    size_t ch_retry_attempt = getCHRetryAttempt(context);

    bool first_attempt = ch_retry_attempt == 1 && sdk_retry_attempt == 1;

    AzureLatencyType first_byte_latency_type = getByteLatencyType(ch_retry_attempt, sdk_retry_attempt);
    bool latency_recorded = false;
    UInt64 connect_time = 0;
    UInt64 first_byte_time = 0;

    const auto & headers = request.GetHeaders();
    const auto & method = request.GetMethod().ToString();
    const auto url = request.GetUrl();
    const bool server_side_copy = headers.contains("x-ms-copy-source");

    /// Enforce remote_url_allow_hosts on the host actually used: only redirects
    /// were re-checked before, but the request host can differ from the endpoint
    /// validated at CREATE time (OneLake writes go to the `.dfs` host, reads to
    /// `.blob`). Normalize scheme and host as Poco::URI does at CREATE time (the
    /// scheme resolves the default port; the host is lower-cased) so both agree.
    /// Disks are exempt; their redirects are still checked below.
    if (!for_disk_azure)
    {
        Poco::URI request_uri;
        request_uri.setScheme(url.GetScheme());
        std::string request_host = url.GetHost();
        Poco::toLowerInPlace(request_host);
        request_uri.setHost(request_host);
        request_uri.setPort(url.GetPort());
        remote_host_filter.checkURL(request_uri);
    }

    try
    {
        /// Count this attempt before anything can fail: an attempt that times out while connecting
        /// never reaches the pooled session, but the SDK still retries it inside the logged entry.
        DB::beginHTTPConnectionInfoTransportAttempt(publish_connection_info);

        /// Test-only: raise a real Poco timeout so the TimeoutException -> TransportException path is what's tested.
        fiu_do_on(DB::FailPoints::azure_inject_poco_timeout,
            { throw Poco::TimeoutException("connect timed out (injected by failpoint)"); });
        fiu_do_on(DB::FailPoints::azure_inject_poco_timeout_once,
            { throw Poco::TimeoutException("connect timed out (injected by failpoint)"); });
        /// Test-only: raise a real Poco network error so the IOException -> TransportException path is what's tested.
        fiu_do_on(DB::FailPoints::azure_inject_poco_network_error,
            { throw Poco::Net::ConnectionResetException("connection reset (injected by failpoint)"); });
        fiu_do_on(DB::FailPoints::azure_inject_poco_network_error_once,
            { throw Poco::Net::ConnectionResetException("connection reset (injected by failpoint)"); });

        Poco::Net::HTTPRequest poco_request(Poco::Net::HTTPRequest::HTTP_1_1);

        poco_request.setMethod(method);

        std::string path_and_query = url.GetPath();

        auto query_params = url.GetQueryParameters();
        if (!query_params.empty())
        {
            path_and_query += "?";
            bool first = true;
            for (const auto & param : query_params)
            {
                if (!first)
                    path_and_query += "&";
                path_and_query += param.first + "=" + param.second;
                first = false;
            }
        }

        if (path_and_query.empty())
            path_and_query = "/";

        poco_request.setURI("/" + path_and_query);

        // Set headers from the Azure request
        for (const auto & [name, value] : headers)
        {
            if (!value.empty())  // Skip empty headers
                poco_request.set(name, value);
        }
        // Set additional headers from configuration
        for (const auto & header : extra_headers)
        {
            if (!header.value.empty())  // Skip empty headers
                poco_request.set(header.name, String(header.value));
        }

        /// Some SDK clients (e.g. Key Vault) do not set the `Content-Length` header themselves
        /// and rely on the transport to compute it from the body stream (the removed curl-based
        /// transport did that). Without it the request body is sent with no framing at all,
        /// and Azure responds with `411 Length Required`. Body-less requests get a `NullBodyStream`,
        /// so mirror the curl transport and skip only the methods that never carry a body.
        if (method != "GET" && method != "HEAD"
            && !poco_request.has(Poco::Net::HTTPRequest::CONTENT_LENGTH))
        {
            if (const auto * request_body_stream = request.GetBodyStream())
                poco_request.setContentLength(request_body_stream->Length());
        }

        if (method == "GET" || method == "HEAD")
            request_throttler.throttleHTTPGet();
        else if (method == "PUT" || method == "POST" || method == "PATCH")
            // Note that DELETE is free on Azure and thus we don't throttle it
            request_throttler.throttleHTTPPut();

        Poco::URI uri;
        uri.setScheme(url.GetScheme());
        uri.setHost(url.GetHost());
        uri.setPort(url.GetPort());
        uri.setPath("/");

        auto adaptive_timeouts = getTimeouts(method, first_attempt, /*first_byte*/ true, server_side_copy);

        auto group = for_disk_azure ? HTTPConnectionGroupType::DISK : HTTPConnectionGroupType::STORAGE;
        auto session = makeHTTPSession(
            group,
            uri,
            adaptive_timeouts,
            ProxyConfiguration{},
            &connect_time
        );

        const Poco::Net::HTTPHeaderLimits response_header_limits{
            .fields = static_cast<int>(http_max_fields),
            .name_length = static_cast<int>(http_max_field_name_size),
            .value_length = static_cast<int>(http_max_field_value_size)};

        Stopwatch watch;
        auto request_body = sendHTTPRequest(
            *session, poco_request, DBMS_DEFAULT_BUFFER_SIZE, &connect_time, &first_byte_time, response_header_limits);

        observeLatency(method, AzureLatencyType::Connect, static_cast<HistogramMetrics::Value>(connect_time));
        observeLatency(method, first_byte_latency_type, static_cast<HistogramMetrics::Value>(first_byte_time));
        latency_recorded = true;

        if (auto * body_stream = request.GetBodyStream(); body_stream != nullptr && body_stream->Length() > 0)
        {
            setTimeouts(*session, getTimeouts(method, first_attempt, /*first_byte*/ false, server_side_copy));
            body_stream->Rewind();

            /// The SDK writes into the memory of the request buffer, which is sent to the socket
            /// as it fills up, so the body is copied exactly once.
            while (true)
            {
                request_body->nextIfAtEnd();
                /// The server has answered with an error: the rest of the body is not sent.
                if (request_body->stoppedByResponse())
                    break;

                const size_t read = body_stream->Read(reinterpret_cast<uint8_t *>(request_body->position()), request_body->available());
                if (!read)
                    break;

                request_body->position() += read;
            }
        }

        request_body->finalize();

        // Set timeouts for receiving response
        setTimeouts(*session, getTimeouts(method, first_attempt, /*first_byte*/ false, server_side_copy));

        // Get response
        Poco::Net::HTTPResponse poco_response;
        auto response_body = receiveHTTPResponse(session, poco_response, DBMS_DEFAULT_BUFFER_SIZE);

        int status = static_cast<int>(poco_response.getStatus());

        /// Test-only: lose the answer to an applied conditional write. Put Blob, Put Block List and ADLS Create answer 201.
        /// The condition comes first, so that another request does not use up the failpoint.
        if (status == Poco::Net::HTTPResponse::HTTP_CREATED && method == Poco::Net::HTTPRequest::HTTP_PUT
            && std::ranges::any_of(DB::CONDITIONAL_WRITE_HEADERS, [&](const char * header) { return poco_request.has(header); }))
        {
            fiu_do_on(DB::FailPoints::azure_inject_lost_response_of_conditional_write_once,
                { throw Poco::Net::ConnectionResetException("connection reset after the answer (injected by failpoint)"); });
        }

        auto response = std::make_unique<Azure::Core::Http::RawResponse>(
            1, 1, // HTTP/1.1
            static_cast<Azure::Core::Http::HttpStatusCode>(status),
            poco_response.getReason());

        response->SetBodyStream(std::make_unique<ReadBufferBodyStream>(std::move(response_body), poco_response.getContentLength()));

        for (const auto & [header_name, header_value] : poco_response)
            response->SetHeader(header_name, header_value);

        // Track metrics
        addMetric(method, AzureMetricType::Microseconds, watch.elapsedMicroseconds());
        addMetric(method, AzureMetricType::Count);

        /// NOTE: Not even sure that there can be redirects in Azure, but let's handle it just in case.
        if (status == Poco::Net::HTTPResponse::HTTP_TEMPORARY_REDIRECT)
        {
            addMetric(method, AzureMetricType::Redirects);

            if (redirects_left > 0)
            {
                auto location = poco_response.get("location");

                if (!location.empty())
                {
                    // Check if the redirect URL is allowed by the remote host filter
                    remote_host_filter.checkURL(Poco::URI(location));
                    // Update request URL and retry. The Azure SDK Url parser calls
                    // std::stoi on the port substring and throws std::invalid_argument /
                    // std::out_of_range for malformed ports — translate to DB::Exception
                    // so a malicious or buggy redirect target does not abort the server
                    // in debug/sanitizer builds via getCurrentExceptionMessageAndPattern.
                    try
                    {
                        request.GetUrl() = Azure::Core::Url(location);
                    }
                    catch (const std::logic_error & e)
                    {
                        throw DB::Exception(DB::ErrorCodes::BAD_ARGUMENTS,
                            "Azure HTTP redirect Location header has malformed URL '{}': {}", location, e.what());
                    }
                    return makeRequestInternalImpl(request, context, redirects_left - 1);
                }
            }

            throw Exception(ErrorCodes::TOO_MANY_REDIRECTS, "Too many redirects while trying to access {}", request.GetUrl().GetAbsoluteUrl());
        }

        if (status == Poco::Net::HTTPResponse::HTTP_TOO_MANY_REQUESTS || status == Poco::Net::HTTPResponse::HTTP_SERVICE_UNAVAILABLE)
        {
            addMetric(method, AzureMetricType::Throttling);
        }
        else if (status >= Poco::Net::HTTPResponse::HTTP_BAD_REQUEST)
        {
            addMetric(method, AzureMetricType::Errors);
        }

        return response;
    }
    catch (const Poco::TimeoutException &)
    {
        if (!latency_recorded)
        {
            observeLatency(method, AzureLatencyType::Connect, static_cast<HistogramMetrics::Value>(connect_time));
            observeLatency(method, first_byte_latency_type, static_cast<HistogramMetrics::Value>(first_byte_time));
        }

        addMetric(method, AzureMetricType::Errors);

        /// Throw TransportException (retryable) for a timeout instead of a synthetic 408 that read as a broken part.
        throw Azure::Core::Http::TransportException(getCurrentExceptionMessageAndPattern(true).text);
    }
    catch (const Poco::IOException &)
    {
        if (!latency_recorded)
        {
            observeLatency(method, AzureLatencyType::Connect, static_cast<HistogramMetrics::Value>(connect_time));
            observeLatency(method, first_byte_latency_type, static_cast<HistogramMetrics::Value>(first_byte_time));
        }

        addMetric(method, AzureMetricType::Errors);

        throw Azure::Core::Http::TransportException(getCurrentExceptionMessageAndPattern(true).text);
    }
    catch (const NetException &)
    {
        if (!latency_recorded)
        {
            observeLatency(method, AzureLatencyType::Connect, static_cast<HistogramMetrics::Value>(connect_time));
            observeLatency(method, first_byte_latency_type, static_cast<HistogramMetrics::Value>(first_byte_time));
        }

        addMetric(method, AzureMetricType::Errors);

        throw Azure::Core::Http::TransportException(getCurrentExceptionMessageAndPattern(true).text);
    }
    catch (...)
    {
        if (!latency_recorded)
        {
            observeLatency(method, AzureLatencyType::Connect, static_cast<HistogramMetrics::Value>(connect_time));
            observeLatency(method, first_byte_latency_type, static_cast<HistogramMetrics::Value>(first_byte_time));
        }

        auto response = std::make_unique<Azure::Core::Http::RawResponse>(
            1, 1, // HTTP/1.1
            Azure::Core::Http::HttpStatusCode::InternalServerError,
            getCurrentExceptionMessageAndPattern(true));

        response->SetBodyStream(std::make_unique<EmptyBodyStream>());

        addMetric(method, AzureMetricType::Errors);
        return response;
    }
}

}

/// Default transport for SDK pipelines created without an explicit transport,
/// e.g. internal pipelines of `ManagedIdentityCredential` and `WorkloadIdentityCredential`.
/// The SDK is built with `BUILD_TRANSPORT_CUSTOM_ADAPTER` and has no other transport.
std::shared_ptr<Azure::Core::Http::HttpTransport> AzureSdkGetCustomHttpTransport()
{
    static const DB::RemoteHostFilter remote_host_filter;
    static auto transport = std::make_shared<DB::PocoAzureHTTPClient>(
        DB::PocoAzureHTTPClientConfiguration{
            .remote_host_filter = remote_host_filter,
            .max_redirects = 10,
            .for_disk_azure = false,
            .request_throttler = {},
            .extra_headers = {},
            /// Only the credentials' token requests go through here. They may share a scope with a
            /// logged blob request, but must never be reported as its connection.
            .publish_connection_info = false,
        });
    return transport;
}

#endif
