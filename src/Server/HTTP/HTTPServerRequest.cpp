#include <memory>
#include <Server/HTTP/HTTPServerRequest.h>

#include <IO/EmptyReadBuffer.h>
#include <IO/HTTPChunkedReadBuffer.h>
#include <IO/LimitReadBuffer.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBuffer.h>
#include <Server/HTTP/DeadlineReadBuffer.h>
#include <Server/HTTP/HTTPServerResponse.h>
#include <Server/HTTP/ReadHeaders.h>

#include <Poco/Net/HTTPHeaderStream.h>
#include <Poco/Net/HTTPStream.h>
#include <Poco/Net/NetException.h>

#include <Common/logger_useful.h>

#if USE_SSL
#include <Poco/Net/SecureStreamSocketImpl.h>
#include <Poco/Net/SSLException.h>
#include <Common/Crypto/X509Certificate.h>
#endif

static constexpr UInt64 HTTP_MAX_CHUNK_SIZE = 100ULL << 30;

namespace DB
{
HTTPServerRequest::HTTPServerRequest(HTTPContextPtr context, HTTPServerResponse & response, Poco::Net::HTTPServerSession & session, const ProfileEvents::Event & read_event)
    : max_uri_size(context->getMaxUriSize())
    , max_fields_number(context->getMaxFields())
    , max_field_name_size(context->getMaxFieldNameSize())
    , max_field_value_size(context->getMaxFieldValueSize())
    , max_request_header_size(context->getMaxRequestHeaderSize())
{
    response.attachRequest(this);

    /// Now that we know socket is still connected, obtain addresses
    client_address = session.clientAddress();
    server_address = session.serverAddress();
    secure = session.socket().secure();

    auto receive_timeout = context->getReceiveTimeout();
    auto send_timeout = context->getSendTimeout();
    auto headers_read_timeout = context->getHeadersReadTimeout();

    /// Use the smaller of headers_read_timeout and receive_timeout during header parsing
    /// to enforce a total deadline on the entire handshake phase.
    auto effective_timeout = (headers_read_timeout > Poco::Timespan(0) &&
                              (receive_timeout <= Poco::Timespan(0) || headers_read_timeout < receive_timeout))
        ? headers_read_timeout : receive_timeout;

    session.socket().setReceiveTimeout(effective_timeout);
    session.socket().setSendTimeout(send_timeout);

    auto socket_in = std::make_unique<ReadBufferFromPocoSocket>(session.socket(), read_event);
    socket = session.socket().impl();

    /// Wrap the socket buffer with a deadline check if configured.
    /// The deadline is enforced in DeadlineReadBuffer::nextImpl on every buffer refill,
    /// which protects all parsing (request line, URI, headers) automatically.
    if (headers_read_timeout > Poco::Timespan(0))
    {
        auto deadline = std::chrono::steady_clock::now()
            + std::chrono::microseconds(headers_read_timeout.totalMicroseconds());
        DeadlineReadBuffer deadline_in(*socket_in, deadline);
        readRequest(deadline_in);  /// Try parse according to RFC7230
    }
    else
    {
        readRequest(*socket_in);  /// Try parse according to RFC7230
    }

    /// Restore the original receive timeout for body reads.
    session.socket().setReceiveTimeout(receive_timeout);

    checkBodyFraming(*this);

    /// Build the body stream from the underlying socket buffer (not the deadline wrapper).
    auto in = std::move(socket_in);

    /// If a client crashes, most systems will gracefully terminate the connection with FIN just like it's done on close().
    /// So we will get 0 from recv(...) and will not be able to understand that something went wrong (well, we probably
    /// will get RST later on attempt to write to the socket that closed on the other side, but it will happen when the query is finished).
    /// If we are extremely unlucky and data format is TSV, for example, then we may stop parsing exactly between rows
    /// and decide that it's EOF (but it is not). It may break deduplication, because clients cannot control it
    /// and retry with exactly the same (incomplete) set of rows.
    /// That's why we have to check body size if it's provided.
    if (getChunkedTransferEncoding())
    {
        stream = std::make_shared<HTTPChunkedReadBuffer>(std::move(in), HTTP_MAX_CHUNK_SIZE);
        stream_is_bounded = true;
    }
    else if (hasContentLength())
    {
        size_t content_length = getContentLength();
        /// No `expect_eof`: `Content-Length` already defines where the body ends, and with keep-alive
        /// the socket legitimately holds the bytes of the next request.
        stream = std::make_shared<LimitReadBuffer>(std::move(in), LimitReadBuffer::Settings{.read_no_less = content_length, .read_no_more = content_length});
        stream_is_bounded = true;
    }
    else if (getMethod() != HTTPRequest::HTTP_GET && getMethod() != HTTPRequest::HTTP_HEAD && getMethod() != HTTPRequest::HTTP_DELETE)
    {
        stream = std::move(in);
        if (!startsWith(getContentType(), "multipart/form-data"))
            LOG_WARNING(LogFrequencyLimiter(getLogger("HTTPServerRequest"), 10), "Got an HTTP request with no content length "
                "and no chunked/multipart encoding, it may be impossible to distinguish graceful EOF from abnormal connection loss");
    }
    else
    {
        /// We have to distinguish empty buffer and nullptr.
        stream = std::make_shared<EmptyReadBuffer>();
        stream_is_bounded = true;
    }
}

bool HTTPServerRequest::checkPeerConnected() const
{
    try
    {
        char b;
        if (!socket->receiveBytes(&b, 1, MSG_DONTWAIT | MSG_PEEK))
            return false;
    }
    catch (Poco::TimeoutException &) // NOLINT(bugprone-empty-catch)
    {
    }
    catch (const std::exception &)
    {
        return false;
    }

    return true;
}

#if USE_SSL
bool HTTPServerRequest::havePeerCertificate() const
{
    if (!secure)
        return false;

    const Poco::Net::SecureStreamSocketImpl * secure_socket = dynamic_cast<const Poco::Net::SecureStreamSocketImpl *>(socket);
    if (!secure_socket)
        return false;

    return secure_socket->havePeerCertificate();
}

X509Certificate HTTPServerRequest::peerCertificate() const
{
    if (!secure)
        throw Poco::Net::SSLException("No certificate available");

    const Poco::Net::SecureStreamSocketImpl * secure_socket = dynamic_cast<const Poco::Net::SecureStreamSocketImpl *>(socket);
    if (!secure_socket)
        throw Poco::Net::SSLException("No certificate available");

    return X509Certificate(secure_socket->peerCertificate());
}
#endif

void HTTPServerRequest::readRequest(ReadBuffer & in)
{
    readHTTPRequestHead(
        in,
        *this,
        HTTPRequestHeadLimits{
            .max_uri_size = max_uri_size,
            .max_fields_number = max_fields_number,
            .max_field_name_size = max_field_name_size,
            .max_field_value_size = max_field_value_size,
            .max_request_header_size = max_request_header_size,
        });
}

std::string HTTPServerRequest::toStringForLogging() const
{
    return fmt::format(
        "Method: {}, Address: {}, User-Agent: {}{}, Content Type: {}, Transfer Encoding: {}, X-Forwarded-For: {}",
        getMethod(),
        clientAddress().toString(),
        get("User-Agent", "(none)"),
        (hasContentLength() ? fmt::format(", Length: {}", getContentLength()) : ("")),
        getContentType(),
        getTransferEncoding(),
        get("X-Forwarded-For", "(none)"));
}

}
