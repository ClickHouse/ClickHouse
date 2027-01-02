#include <memory>
#include <Server/HTTP/HTTPServerRequest.h>

#include <IO/EmptyReadBuffer.h>
#include <IO/HTTPChunkedReadBuffer.h>
#include <IO/LimitReadBuffer.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBuffer.h>
#include <IO/SocketPeerClosed.h>
#include <Server/HTTP/HTTPServerResponse.h>
#include <Server/HTTP/ReadHeaders.h>

#include <Poco/Net/NetException.h>
#include <Poco/String.h>

#include <Common/NetException.h>
#include <Common/OpenSSLHelpers.h>
#include <Common/checkSSLReturnCode.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>

/// Not available on Windows, where `POLLRDHUP` is not defined either.
#if __has_include(<poll.h>)
#include <poll.h>
#endif

#include <Poco/Net/SecureStreamSocketImpl.h>
#include <Poco/Net/SSLException.h>
#include <Common/Crypto/X509Certificate.h>

static constexpr UInt64 HTTP_MAX_CHUNK_SIZE = 100ULL << 30;

namespace DB
{

namespace ErrorCodes
{
    extern const int SOCKET_TIMEOUT;
}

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

    session.socket().setReceiveTimeout(receive_timeout);
    session.socket().setSendTimeout(send_timeout);

    auto socket_in = std::make_unique<ReadBufferFromPocoSocket>(session.socket(), read_event);
    socket = session.socket();

    {
        /// Bounds the request line, the URI and the headers. Clearing it restores the body timeouts,
        /// which is also what the error response is written with, so it has to happen while unwinding.
        /// It can fail there: macOS rejects `setsockopt` on a connection the peer has reset.
        if (headers_read_timeout > Poco::Timespan(0))
            socket_in->setHandshakeTimeout(headers_read_timeout.totalMilliseconds());
        SCOPE_EXIT_SAFE({ socket_in->clearHandshakeTimeout(); });

        try
        {
            readRequest(*socket_in);  /// Try parse according to RFC7230
        }
        catch (const NetException & e)
        {
            /// Writing the error response would start the timed-out TLS handshake over, on the body timeouts.
            if (e.code() != ErrorCodes::SOCKET_TIMEOUT || secureHandshakePending(socket.impl()))
                throw;

            /// A browser may open a spare TLS connection and mistake an unsolicited 400 for the response to its next request.
            if (socket_in->count() == 0)
                throw Poco::Net::NoMessageException();

            /// `HTTPServerConnection` answers 400 to this; a `DB` exception escapes its handlers.
            throw Poco::Net::MessageException("Timeout exceeded while reading HTTP headers");
        }
    }

    checkBodyFraming(*this);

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
    /// For TLS connections, `connectionOpen` (a raw `recv` with `MSG_PEEK`) does not work: a graceful
    /// TLS shutdown sends a `close_notify` alert followed by a TCP FIN, and since nobody consumes the
    /// `close_notify` record at the TLS layer, the peek keeps returning > 0 although the peer is gone.
    /// Instead, detect the TCP half-close that follows `close_notify` with `poll` and `POLLRDHUP`.
    ///
    /// The TLS-aware `isSocketPeerClosed` (`SSL_peek`) is not used on purpose: this check runs from the
    /// progress callback on query pipeline threads, concurrently with the thread that writes the response
    /// into the same TLS socket. `SSL_peek` must hold the socket's SSL lock, which a blocking `sendBytes`
    /// to a slow client holds for the whole send, so the progress callback would stall behind it.
    /// Looking only at the file descriptor is safe and never blocks.
    /// See https://github.com/ClickHouse/ClickHouse/issues/96737
    if (secure)
    {
#ifdef POLLRDHUP
        pollfd pfd{.fd = socket.impl()->sockfd(), .events = POLLRDHUP, .revents = 0};
        int rc = poll(&pfd, 1, 0);
        return !(rc > 0 && (pfd.revents & (POLLRDHUP | POLLHUP | POLLERR | POLLNVAL)));
#else
        /// Without `POLLRDHUP`, check only the raw file descriptor (a non-blocking peek and `poll`) for the
        /// same reason: the TLS-aware overload for a `StreamSocket` would take the SSL lock. An unread
        /// `close_notify` keeps such a connection reading as alive until the transport reports a hangup.
        return !isSocketPeerClosed(Socket(static_cast<Socket::Handle>(socket.impl()->sockfd())), PeerHalfClose::Allowed);
#endif
    }
    /// The unread bytes are the request body, and a client may half-close its sending side after a complete
    /// request (or end an EOF-delimited body that way) while it still waits for the response.
    return !isSocketPeerClosed(socket, PeerHalfClose::Allowed);
}

bool HTTPServerRequest::havePeerCertificate() const
{
    if (!secure)
        return false;

    const Poco::Net::SecureStreamSocketImpl * secure_socket = dynamic_cast<const Poco::Net::SecureStreamSocketImpl *>(socket.impl());
    if (!secure_socket)
        return false;

    return secure_socket->havePeerCertificate();
}

X509Certificate HTTPServerRequest::peerCertificate() const
{
    if (!secure)
        throw Poco::Net::SSLException("No certificate available");

    const Poco::Net::SecureStreamSocketImpl * secure_socket = dynamic_cast<const Poco::Net::SecureStreamSocketImpl *>(socket.impl());
    if (!secure_socket)
        throw Poco::Net::SSLException("No certificate available");

    return X509Certificate(secure_socket->peerCertificate());
}

std::string HTTPServerRequest::getTLSServerNameIndication() const
{
    if (secure)
        if (const auto * secure_socket = dynamic_cast<const Poco::Net::SecureStreamSocketImpl *>(socket.impl()))
            return secure_socket->getServerNameIndication();
    return {};
}

TLSConnectionParameters HTTPServerRequest::getTLSConnectionParameters() const
{
    if (secure)
        if (const auto * secure_socket = dynamic_cast<const Poco::Net::SecureStreamSocketImpl *>(socket.impl()))
            return DB::getTLSConnectionParameters(secure_socket->ssl());
    return {};
}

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
    std::string forwarded_for;
    for (const auto & header : *this)
    {
        if (Poco::icompare(header.first, "X-Forwarded-For") == 0)
        {
            if (!forwarded_for.empty())
                forwarded_for += ", ";
            forwarded_for += header.second;
        }
    }

    return fmt::format(
        "Method: {}, Address: {}, User-Agent: {}{}, Content Type: {}, Transfer Encoding: {}, X-Forwarded-For: {}",
        getMethod(),
        clientAddress().toString(),
        get("User-Agent", "(none)"),
        (hasContentLength() ? fmt::format(", Length: {}", getContentLength()) : ""),
        getContentType(),
        getTransferEncoding(),
        forwarded_for.empty() ? "(none)" : forwarded_for);
}

}
