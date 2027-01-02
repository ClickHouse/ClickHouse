#include <Common/OTLPHTTPClient.h>

#include "config.h"
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <base/scope_guard.h>

#include <Poco/DateTime.h>
#include <Poco/DateTimeParser.h>
#include <Poco/Exception.h>
#include <Poco/Net/Context.h>
#include <Poco/Net/HTTPClientBody.h>
#include <Poco/Net/HTTPClientSession.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/Net/HTTPSClientSession.h>
#include <Poco/Net/SecureStreamSocketImpl.h>
#include <Poco/Net/SocketAddress.h>
#include <Poco/String.h>
#include <Poco/URI.h>

#include <openssl/bio.h>

#include <zlib.h>

#include <charconv>
#include <cerrno>
#include <limits>
#include <thread>

#if !defined(_WIN32)
#    include <sys/socket.h>
#endif

namespace DB
{

namespace ErrorCodes
{
    extern const int BAD_ARGUMENTS;
    extern const int TIMEOUT_EXCEEDED;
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

#if !defined(_WIN32)
/// The BIO of the fiber-aware sockets of ClickHouse: every read and write returns at once and reports retry.
Poco::Net::SocketImpl * socketOf(BIO * bio)
{
    return static_cast<Poco::Net::SocketImpl *>(BIO_get_data(bio));
}

int otlpBioRead(BIO * bio, char * buffer, int length)
{
    BIO_clear_retry_flags(bio);
    const int n = static_cast<int>(::recv(socketOf(bio)->sockfd(), buffer, length, MSG_DONTWAIT));
    if (n < 0 && BIO_sock_non_fatal_error(errno))
        BIO_set_retry_read(bio);
    if (n == 0)
        BIO_set_flags(bio, BIO_FLAGS_IN_EOF);
    return n;
}

int otlpBioWrite(BIO * bio, const char * buffer, int length)
{
    BIO_clear_retry_flags(bio);
    const int n = static_cast<int>(::send(socketOf(bio)->sockfd(), buffer, length, MSG_DONTWAIT | MSG_NOSIGNAL));
    if (n < 0 && BIO_sock_non_fatal_error(errno))
        BIO_set_retry_write(bio);
    return n;
}

long otlpBioCtrl(BIO * bio, int cmd, long, void * arg) // NOLINT(google-runtime-int)
{
    switch (cmd)
    {
        case BIO_C_SET_FD:
            /// The fd is taken from the socket when it is needed.
            BIO_set_init(bio, 1);
            return 1;
        case BIO_C_GET_FD: {
            const int fd = socketOf(bio)->sockfd();
            if (arg)
                *static_cast<int *>(arg) = fd;
            return fd;
        }
        case BIO_CTRL_FLUSH:
            return 1;
        case BIO_CTRL_EOF:
            return BIO_test_flags(bio, BIO_FLAGS_IN_EOF) != 0;
        default:
            return 0;
    }
}

int otlpBioCreate(BIO * bio)
{
    BIO_set_init(bio, 0);
    BIO_set_data(bio, nullptr);
    return 1;
}

int otlpBioDestroy(BIO *)
{
    return 1;
}

const BIO_METHOD * otlpBioMethod()
{
    static const BIO_METHOD * method = []
    {
        BIO_METHOD * m = BIO_meth_new(BIO_get_new_index() | BIO_TYPE_SOURCE_SINK, "otlp-exporter");
        BIO_meth_set_read(m, otlpBioRead);
        BIO_meth_set_write(m, otlpBioWrite);
        BIO_meth_set_ctrl(m, otlpBioCtrl);
        BIO_meth_set_create(m, otlpBioCreate);
        BIO_meth_set_destroy(m, otlpBioDestroy);
        return m;
    }();
    return method;
}

/// Poco bounds its reads of one TLS record only when `SSL_read` returns after every receive: with the default BIO a
/// blocking read takes the whole record inside one call, each receive limited by the socket timeout alone.
void setNonBlockingBIO(Poco::Net::HTTPClientSession & http)
{
    static_cast<Poco::Net::SecureStreamSocketImpl *>(http.socket().impl())->setBioMethod(otlpBioMethod());
}
#else
/// Without the BIO, on Windows, a record of a TLS endpoint sent in a trickle can hold a request past the timeout.
void setNonBlockingBIO(Poco::Net::HTTPClientSession &)
{
}
#endif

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

OTLPHostLookup::OTLPHostLookup(Lookup lookup_) : lookup(std::move(lookup_)) {}

Poco::Net::IPAddress OTLPHostLookup::resolve(std::chrono::steady_clock::time_point deadline)
{
    if (!pending.valid())
    {
        std::promise<Poco::Net::IPAddress> promise;
        pending = promise.get_future().share();
        try
        {
            /// The promise belongs to the thread: it outlives a caller that gave up, and the thread touches nothing else.
            std::thread([function = lookup, answer = std::move(promise)]() mutable
            {
                try
                {
                    answer.set_value(function());
                }
                catch (...)
                {
                    answer.set_exception(std::current_exception());
                }
            }).detach();
        }
        catch (...)
        {
            pending = {};
            throw;
        }
    }

    if (pending.wait_until(deadline) == std::future_status::timeout)
        throw Exception(ErrorCodes::TIMEOUT_EXCEEDED, "The host name of the OTLP endpoint is not resolved within the timeout of the request");

    /// The result or the error is delivered once: the next lookup is a new one.
    const auto result = pending;
    pending = {};
    return result.get();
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
    , host(uri->getHost())
    , port(uri->getPort())
    , host_lookup([endpoint_host = host, endpoint_port = port] { return Poco::Net::SocketAddress(endpoint_host, endpoint_port).host(); })
{
    if (uri->getScheme() != "http" && uri->getScheme() != "https")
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
        auto & http = getSession(deadline);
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

Poco::Net::HTTPClientSession & OTLPHTTPClient::getSession(std::chrono::steady_clock::time_point deadline)
{
    if (session)
        return *session;

    /// Poco would resolve the host name inside `reconnect`, outside the timeouts of the request: the address is looked
    /// up within the deadline, and the session connects to it; the host name stays for the `Host` header and for TLS.
    Poco::Net::IPAddress literal;
    const bool by_name = !Poco::Net::IPAddress::tryParse(host, literal);
    const auto address = by_name ? host_lookup.resolve(deadline) : literal;

    if (uri->getScheme() == "https")
    {
        /// `VERIFY_STRICT` checks the host name for a loopback address too.
        Poco::Net::Context::Ptr context = new Poco::Net::Context(
            Poco::Net::Context::CLIENT_USE, settings.ca_path, Poco::Net::Context::VERIFY_STRICT, 9, /* loadDefaultCAs = */ settings.ca_path.empty());
        session = std::make_unique<Poco::Net::HTTPSClientSession>(uri->getHost(), uri->getPort(), context);
        setNonBlockingBIO(*session);
    }
    else
        session = std::make_unique<Poco::Net::HTTPClientSession>(uri->getHost(), uri->getPort());

    if (by_name)
        session->setResolvedHost(address.toString());
    session->setKeepAlive(true);
    return *session;
}

bool isRetryableOTLPStatus(int status)
{
    return status == 408 || status == 429 || status == 502 || status == 503 || status == 504;
}

}
