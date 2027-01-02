#pragma once

#include <Common/Logger_fwd.h>
#include <Common/MapWithMemoryTracking.h>
#include <Core/Types.h>

#include <Poco/Net/IPAddress.h>

#include <chrono>
#include <functional>
#include <future>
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

/// The lookup of a host name that a request waits for only until its deadline. The lookup of the system resolver cannot
/// be interrupted: it runs in a thread of its own, and a slow one is left behind and awaited by the next caller.
class OTLPHostLookup
{
public:
    /// Does the lookup and returns the address; throws on a failure.
    using Lookup = std::function<Poco::Net::IPAddress()>;

    explicit OTLPHostLookup(Lookup lookup_);

    /// Throws `TIMEOUT_EXCEEDED` when the lookup is not done by the deadline.
    Poco::Net::IPAddress resolve(std::chrono::steady_clock::time_point deadline);

private:
    const Lookup lookup;
    std::shared_future<Poco::Net::IPAddress> pending;
};

/// Sends OTLP/HTTP requests to one endpoint, e.g. `http://host:4318/v1/traces`; one at a time over a kept-alive connection.
class OTLPHTTPClient
{
public:
    struct Settings
    {
        String endpoint;
        MapWithMemoryTracking<String, String> headers;
        bool compress = true;
        std::chrono::milliseconds timeout = std::chrono::seconds(10);
        /// The certificate authority for `https`; empty is the default certificates of the system.
        String ca_path;
    };

    struct Response
    {
        int status = 0;
        std::string body;
        std::optional<std::chrono::milliseconds> retry_after;
    };

    explicit OTLPHTTPClient(Settings settings_);
    ~OTLPHTTPClient();

    /// Throws `Poco::Exception` on a transport error or a timeout, `TIMEOUT_EXCEEDED` when the host name is not resolved in time.
    Response post(std::string_view body);

private:
    std::string exchange(Poco::Net::HTTPRequest & request, std::string_view body, Poco::Net::HTTPResponse & response, bool & received, std::chrono::steady_clock::time_point deadline);
    std::string_view compress(std::string_view payload);
    Poco::Net::HTTPClientSession & getSession(std::chrono::steady_clock::time_point deadline);

    const Settings settings;
    const LoggerPtr log;
    const std::unique_ptr<const Poco::URI> uri;
    const std::string host;
    const Poco::UInt16 port;
    OTLPHostLookup host_lookup;
    std::unique_ptr<Poco::Net::HTTPClientSession> session;
    std::string compressed;
};

/// The statuses after which the OTLP specification allows to send a request again.
bool isRetryableOTLPStatus(int status);

}
