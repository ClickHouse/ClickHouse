#pragma once

#include <Common/Logger_fwd.h>
#include <Common/MapWithMemoryTracking.h>
#include <Core/Types.h>

#include <chrono>
#include <memory>
#include <optional>
#include <string>
#include <string_view>

namespace Poco
{
class URI;
}

namespace Poco::Net
{
class HTTPClientSession;
class HTTPRequest;
class HTTPResponse;
}

namespace DB
{

/// Sends OTLP/HTTP requests (https://opentelemetry.io/docs/specs/otlp/#otlphttp) to one endpoint of one signal,
/// e.g. `http://host:4318/v1/traces`. The requests are sent one at a time; the connection is kept alive between them.
class OTLPHTTPClient
{
public:
    struct Settings
    {
        String endpoint;
        MapWithMemoryTracking<String, String> headers;
        bool compress = true;
        std::chrono::milliseconds timeout = std::chrono::seconds(10);
    };

    struct Response
    {
        int status = 0;
        std::string body;
        std::optional<std::chrono::milliseconds> retry_after;
    };

    explicit OTLPHTTPClient(Settings settings_);
    ~OTLPHTTPClient();

    /// Throws `Poco::Exception` on a transport error and when the request is not done within the timeout.
    Response post(std::string_view body);

private:
    std::string exchange(Poco::Net::HTTPRequest & request, std::string_view body, Poco::Net::HTTPResponse & response, bool & received, std::chrono::steady_clock::time_point deadline);
    std::string_view compress(std::string_view payload);
    Poco::Net::HTTPClientSession & getSession();

    const Settings settings;
    const LoggerPtr log;
    std::unique_ptr<const Poco::URI> uri;
    std::unique_ptr<Poco::Net::HTTPClientSession> session;
    std::string compressed;
};

/// The statuses after which an OTLP request may be sent again, as defined by the OTLP specification.
/// Every other error status means that the request is rejected and must be dropped.
bool isRetryableOTLPStatus(int status);

}
