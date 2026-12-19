#pragma once

#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <Common/RemoteHostFilter.h>
#include <Common/ProxyConfiguration.h>
#include <Common/HistogramMetrics.h>
#include <Common/WriteOutcome.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/HTTPCommon.h>
#include <IO/HTTPRequestThrottler.h>
#include <IO/HTTPHeaderEntries.h>

#include <azure/core/http/http.hpp>
#include <azure/core/http/transport.hpp>
#include <azure/core/context.hpp>

#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/URI.h>

#include <memory>

namespace DB
{

class Context;

struct PocoAzureHTTPClientConfiguration
{
    const RemoteHostFilter & remote_host_filter;
    UInt64 max_redirects;
    bool for_disk_azure;

    HTTPRequestThrottler request_throttler;
    HTTPHeaderEntries extra_headers;

    size_t connect_timeout_ms = 10000; // Default connection timeout in milliseconds
    size_t request_timeout_ms = 10000; // Default request timeout in milliseconds
    size_t tcp_keep_alive_interval_ms = 10000; // Default TCP keep-alive interval in milliseconds

    bool use_adaptive_timeouts = true;
    size_t http_keep_alive_timeout = DEFAULT_HTTP_KEEP_ALIVE_TIMEOUT;
    size_t http_keep_alive_max_requests = DEFAULT_HTTP_KEEP_ALIVE_MAX_REQUEST;

    UInt64 http_max_fields = 1000000;
    UInt64 http_max_field_name_size = 128 * 1024;
    UInt64 http_max_field_value_size = 128 * 1024;

    /// Whether the requests sent by this client are the ones `system.blob_storage_log` logs, so they
    /// may publish their connection to it. False for the transport that only carries the token
    /// requests of the SDK's credentials, see `HTTPConnectionInfoHelperRequests`.
    bool publish_connection_info = true;
};

/// ClickHouse "native" HTTP client for Azure Blob Storage, based on Poco HTTP client.
/// Supports a lot of introspection, metrics, retries logic, throttling, and other features.
/// It's much better than Curl-based HTTP client, use it.
class PocoAzureHTTPClient : public Azure::Core::Http::HttpTransport
{
public:

    explicit PocoAzureHTTPClient(const PocoAzureHTTPClientConfiguration & client_configuration);

    ~PocoAzureHTTPClient() override = default;

    std::unique_ptr<Azure::Core::Http::RawResponse> Send(
        Azure::Core::Http::Request & request,
        Azure::Core::Context const & context) override;

    /// Very weird API, which allows to forward retry attempt from
    /// caller (buffer) to this low-level class
    static const Azure::Core::Context::Key & getSDKContextKeyForBufferRetry();

    /// Where the attempts of a call that publishes a blob are recorded. The SDK retries inside the call, out of sight of
    /// the caller, so the transport records every `PUT` that the fiber of the scope sends. A fiber that waits for I/O lets
    /// other fibers run on its thread, so the scope is fiber-local. Scopes nest.
    class WriteAttemptsScope
    {
    public:
        explicit WriteAttemptsScope(AttemptsRecord & record_);
        ~WriteAttemptsScope();

        WriteAttemptsScope(const WriteAttemptsScope &) = delete;
        WriteAttemptsScope & operator=(const WriteAttemptsScope &) = delete;

    private:
        friend class PocoAzureHTTPClient;

        AttemptsRecord & record;
        WriteAttemptsScope * const previous;
    };

    [[nodiscard]] ThrottlerPtr getThrottler() const { return request_throttler.get_throttler; }
    [[nodiscard]] ThrottlerPtr putThrottler() const { return request_throttler.put_throttler; }

private:
    static void recordWriteAttempt(const Azure::Core::Http::Request & request, std::optional<Azure::Core::Http::HttpStatusCode> code);

    enum class AzureMetricType : uint8_t
    {
        Microseconds,
        Count,
        Errors,
        Throttling,
        Redirects,
        EnumSize,
    };

    enum class AzureMetricKind : uint8_t
    {
        Read,
        Write,
        EnumSize,
    };

    enum class AzureLatencyType : uint8_t
    {
        FirstByteAttempt1,
        FirstByteAttempt2,
        FirstByteAttemptN,
        Connect,
        EnumSize,
    };

    [[nodiscard]] AzureMetricKind getMetricKind(const std::string & method) const;

    std::unique_ptr<Azure::Core::Http::RawResponse> makeRequestInternalImpl(
        Azure::Core::Http::Request & request,
        const Azure::Core::Context & context,
        size_t redirects_left);

    [[nodiscard]] ConnectionTimeouts getTimeouts(const std::string & method, bool first_attempt, bool first_byte, bool server_side_copy) const;

    [[nodiscard]] AzureLatencyType getByteLatencyType(size_t sdk_attempt, size_t ch_attempt) const;
    void addMetric(const std::string & method, AzureMetricType type, ProfileEvents::Count amount = 1) const;
    void observeLatency(const std::string & method, AzureLatencyType type, HistogramMetrics::Value latency) const;

    ConnectionTimeouts timeouts;
    const RemoteHostFilter & remote_host_filter;
    const UInt64 max_redirects = 0;
    bool use_adaptive_timeouts = true;
    const UInt64 http_max_fields;
    const UInt64 http_max_field_name_size;
    const UInt64 http_max_field_value_size;
    bool for_disk_azure = false;
    bool publish_connection_info = true;

    HTTPRequestThrottler request_throttler;

    const HTTPHeaderEntries extra_headers;

};

}

#endif
