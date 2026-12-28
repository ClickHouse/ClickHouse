#include <Common/OTLPHTTPClient.h>

#include "config.h"
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>

#include <Poco/DateTime.h>
#include <Poco/DateTimeParser.h>
#include <Poco/Exception.h>
#include <Poco/Net/HTTPClientBody.h>
#include <Poco/Net/HTTPClientSession.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/String.h>
#include <Poco/URI.h>
#include <zlib.h>

#if USE_SSL
#    include <Poco/Net/Context.h>
#    include <Poco/Net/HTTPSClientSession.h>
#endif

#include <charconv>
#include <limits>

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int SUPPORT_IS_DISABLED;
    extern const int ZLIB_DEFLATE_FAILED;
}

namespace
{

/// A larger answer is discarded, not read.
constexpr size_t max_response_bytes = 1 << 20;

std::optional<std::chrono::milliseconds> parseRetryAfter(const std::string & value)
{
    const std::string str = Poco::trim(value);
    UInt64 seconds = 0;
    auto [ptr, ec] = std::from_chars(str.data(), str.data() + str.size(), seconds);
    if (!str.empty() && ec == std::errc{} && ptr == str.data() + str.size())
        return std::chrono::seconds(std::min<UInt64>(seconds, 1'000'000));

    Poco::DateTime date;
    int time_zone = 0;
    if (Poco::DateTimeParser::tryParse(str, date, time_zone))
    {
        date.makeUTC(time_zone);
        return std::chrono::milliseconds(std::max<Int64>((date - Poco::DateTime()).totalMilliseconds(), 0));
    }
    return std::nullopt;
}

/// Throws when the deadline is past; limits the socket operations of the session by the time left to it.
void checkDeadline(Poco::Net::HTTPClientSession & http, std::chrono::steady_clock::time_point deadline)
{
    const auto left = std::chrono::duration_cast<std::chrono::microseconds>(deadline - std::chrono::steady_clock::now());
    if (left.count() <= 0)
        throw Poco::TimeoutException("The request is not done within the timeout");
    http.setTimeout(Poco::Timespan(left.count()));
}

/// The session sends a request and receives the response in an unknown number of socket operations, each limited by
/// its inactivity only: a peer that sends a byte at a time never hits it, so the time left is checked before every one.
struct DeadlineHooks final : public Poco::Net::IHTTPSessionDataHooks
{
    DeadlineHooks(Poco::Net::HTTPClientSession & http_, std::chrono::steady_clock::time_point deadline_)
        : http(http_), deadline(deadline_)
    {
    }

    void atStart(int) override { checkDeadline(http, deadline); }
    void atFinish(int) override {}
    void atFail() override {}

    Poco::Net::HTTPClientSession & http;
    const std::chrono::steady_clock::time_point deadline;
};

}

OTLPHTTPClient::OTLPHTTPClient(Settings settings_)
    : settings(std::move(settings_))
    , log(getLogger("OTLPHTTPClient"))
    , uri([&]() -> std::unique_ptr<const Poco::URI>
    {
        try
        {
            /// The error does not contain the URL, which may contain a secret.
            return std::make_unique<const Poco::URI>(settings.endpoint);
        }
        catch (const Poco::Exception &)
        {
            throw Exception(ErrorCodes::BAD_ARGUMENTS, "The OTLP endpoint is not a valid URL");
        }
    }())
{
    if (uri->getScheme() == "https")
    {
#if !USE_SSL
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED, "The OTLP endpoint uses https, but the support of TLS is disabled");
#endif
    }
    else if (uri->getScheme() != "http")
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The OTLP endpoint must use the http or the https scheme");
}

OTLPHTTPClient::~OTLPHTTPClient() = default;

OTLPHTTPClient::Response OTLPHTTPClient::post(std::string_view body)
{
    const std::string_view payload = compress(body);

    std::string target = uri->getPathAndQuery();
    if (target.empty())
        target = "/";
    Poco::Net::HTTPRequest request(Poco::Net::HTTPRequest::HTTP_POST, target, Poco::Net::HTTPMessage::HTTP_1_1);
    /// `Host` is set by the session.
    for (const auto & [name, value] : settings.headers)
        request.set(name, value);
    request.setContentType("application/json");
    if (settings.compress)
        request.set("Content-Encoding", "gzip");
    request.setContentLength(static_cast<std::streamsize>(payload.size()));

    const auto deadline = std::chrono::steady_clock::now() + settings.timeout;

    /// A kept-alive connection may have been closed by the receiver: the request is sent once more then.
    const bool reused = session != nullptr;
    bool received = false;
    Poco::Net::HTTPResponse response;
    std::string response_body;
    try
    {
        response_body = exchange(request, payload, response, received, deadline);
    }
    catch (const Poco::TimeoutException &)
    {
        throw;
    }
    catch (const Poco::Exception & e)
    {
        if (!reused || received)
            throw;
        LOG_DEBUG(log, "Sending again over a new connection after an error on a kept-alive one: {}", e.displayText());
        session = nullptr;
        response.clear();
        response_body = exchange(request, payload, response, received, deadline);
    }
    if (!response.getKeepAlive())
        session = nullptr;

    Response result;
    result.status = response.getStatus();
    result.body = std::move(response_body);
    if (response.has("Retry-After"))
        result.retry_after = parseRetryAfter(response.get("Retry-After"));
    return result;
}

/// Every socket operation is limited by the time left to the deadline; a failure to read the body only closes the
/// connection.
std::string OTLPHTTPClient::exchange(Poco::Net::HTTPRequest & request, std::string_view body, Poco::Net::HTTPResponse & response, bool & received, std::chrono::steady_clock::time_point deadline)
{
    std::string result;
    bool incomplete = false;
    {
        auto & http = getSession();
        /// Without a response the body may be half-sent: the session is not reused.
        SCOPE_EXIT({ if (!received) session = nullptr; });
        const auto hooks = std::make_shared<DeadlineHooks>(http, deadline);
        http.setSendDataHooks(hooks);
        http.setReceiveDataHooks(hooks);
        SCOPE_EXIT({ http.setSendDataHooks(); http.setReceiveDataHooks(); });

        /// The connection is made on this step, before the first operation of the hooks.
        checkDeadline(http, deadline);
        Poco::Net::HTTPRequestBodyWriter request_body(http, http.sendRequestHeaders(request));
        request_body.write(body.data(), body.size());
        request_body.finish();

        const auto body_info = http.receiveResponseHeaders(response);
        Poco::Net::HTTPResponseBodyReader response_body(http, body_info);
        received = true;
        try
        {
            if (body_info.encoding == Poco::Net::HTTPClientSession::BodyEncoding::ContentLength && body_info.content_length > max_response_bytes)
                incomplete = true;

            char buffer[8192];
            while (!incomplete && !response_body.complete())
            {
                const size_t size = response_body.read(buffer, sizeof(buffer));
                if (!size)
                    break;

                if (result.size() + size > max_response_bytes)
                {
                    incomplete = true;
                    break;
                }
                result.append(buffer, size);
            }
        }
        catch (const Poco::Exception &)
        {
            incomplete = true;
        }
        if (body_info.encoding == Poco::Net::HTTPClientSession::BodyEncoding::UntilEOF)
            incomplete = true;
    }
    /// The session is destroyed after the reader and the writer, which refer to it.
    if (incomplete)
        session = nullptr;
    return result;
}

std::string_view OTLPHTTPClient::compress(std::string_view payload)
{
    if (!settings.compress)
        return payload;

    if (payload.size() > std::numeric_limits<UInt32>::max())
        throw Exception(ErrorCodes::ZLIB_DEFLATE_FAILED, "Cannot compress {} bytes with gzip", payload.size());
    z_stream stream{};
    /// 15 + 16: the maximum window and the gzip format.
    if (deflateInit2(&stream, Z_DEFAULT_COMPRESSION, Z_DEFLATED, 15 + 16, 8, Z_DEFAULT_STRATEGY) != Z_OK)
        throw Exception(ErrorCodes::ZLIB_DEFLATE_FAILED, "Cannot initialize the gzip compression");
    SCOPE_EXIT({ deflateEnd(&stream); });
    const uLong bound = deflateBound(&stream, static_cast<uLong>(payload.size()));
    compressed.resize(bound);
    stream.next_in = reinterpret_cast<Bytef *>(const_cast<char *>(payload.data()));
    stream.avail_in = static_cast<uInt>(payload.size());
    stream.next_out = reinterpret_cast<Bytef *>(compressed.data());
    stream.avail_out = static_cast<uInt>(compressed.size());
    if (deflate(&stream, Z_FINISH) != Z_STREAM_END)
        throw Exception(ErrorCodes::ZLIB_DEFLATE_FAILED, "Cannot compress the OTLP request with gzip");
    compressed.resize(stream.total_out);
    return compressed;
}

Poco::Net::HTTPClientSession & OTLPHTTPClient::getSession()
{
    if (session)
        return *session;

#if USE_SSL
    if (uri->getScheme() == "https")
    {
        /// `VERIFY_STRICT` checks the host name for a loopback address too.
        Poco::Net::Context::Ptr context = new Poco::Net::Context(
            Poco::Net::Context::CLIENT_USE, settings.ca_path, Poco::Net::Context::VERIFY_STRICT, 9, /* loadDefaultCAs = */ settings.ca_path.empty());
        session = std::make_unique<Poco::Net::HTTPSClientSession>(uri->getHost(), uri->getPort(), context);
    }
    else
#endif
        session = std::make_unique<Poco::Net::HTTPClientSession>(uri->getHost(), uri->getPort());

    session->setKeepAlive(true);
    return *session;
}

bool isRetryableOTLPStatus(int status)
{
    return status == 408 || status == 429 || status == 502 || status == 503 || status == 504;
}

}
