#include <algorithm>
#include <memory>
#include <Server/HTTP/HTTPServerRequest.h>

#include <IO/EmptyReadBuffer.h>
#include <IO/HTTPChunkedReadBuffer.h>
#include <IO/LimitReadBuffer.h>
#include <IO/ReadBufferFromPocoSocket.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadBuffer.h>
#include <Server/HTTP/HTTPServerResponse.h>
#include <Server/HTTP/ReadHeaders.h>

#include <Poco/Net/HTTPHeaderStream.h>
#include <Poco/Net/HTTPStream.h>
#include <Poco/Net/NetException.h>
#include <Poco/NumberParser.h>
#include <Poco/String.h>

#include <Common/NetException.h>
#include <Common/StringUtils.h>
#include <Common/checkSSLReturnCode.h>
#include <Common/logger_useful.h>
#include <Common/scope_guard_safe.h>

#if USE_SSL
#include <Poco/Net/SecureStreamSocketImpl.h>
#include <Poco/Net/SSLException.h>
#include <Common/Crypto/X509Certificate.h>
#endif

static constexpr UInt64 HTTP_MAX_CHUNK_SIZE = 100ULL << 30;

namespace DB
{

namespace ErrorCodes
{
    extern const int SOCKET_TIMEOUT;
}

namespace
{

/// RFC 9112, section 6: the length of the body must have one meaning. Otherwise a proxy in front of the server
/// can read it differently, and the bytes after the body as the server sees it are served as another request.
void checkBodyFraming(const Poco::Net::HTTPMessage & request)
{
    size_t content_length_fields = 0;
    size_t transfer_encoding_fields = 0;
    for (const auto & [name, value] : request)
    {
        if (Poco::icompare(name, Poco::Net::HTTPMessage::CONTENT_LENGTH) == 0)
        {
            ++content_length_fields;
            Poco::Int64 length = 0;
            if (value.empty() || !std::all_of(value.begin(), value.end(), isNumericASCII)
                || !Poco::NumberParser::tryParse64(value, length))
                throw Poco::Net::MessageException("Content-Length is not a decimal number");
        }
        else if (Poco::icompare(name, Poco::Net::HTTPMessage::TRANSFER_ENCODING) == 0)
        {
            ++transfer_encoding_fields;
            if (Poco::icompare(value, Poco::Net::HTTPMessage::CHUNKED_TRANSFER_ENCODING) != 0)
                throw Poco::Net::MessageException("Transfer-Encoding other than chunked is not supported");
        }
    }

    if (content_length_fields > 1)
        throw Poco::Net::MessageException("Request has more than one Content-Length header");
    if (transfer_encoding_fields > 1)
        throw Poco::Net::MessageException("Request has more than one Transfer-Encoding header");
    if (content_length_fields && transfer_encoding_fields)
        throw Poco::Net::MessageException("Request has both Content-Length and Transfer-Encoding headers");
    if (transfer_encoding_fields && request.getVersion() == Poco::Net::HTTPMessage::HTTP_1_0)
        throw Poco::Net::MessageException("Transfer-Encoding is not allowed in an HTTP/1.0 request");
}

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
    socket = session.socket().impl();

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
            if (e.code() != ErrorCodes::SOCKET_TIMEOUT || secureHandshakePending(socket))
                throw;
            /// `HTTPServerConnection` answers 400 to this; a `DB` exception escapes its handlers.
            throw Poco::Net::MessageException("Timeout exceeded while reading HTTP headers");
        }
    }

    auto in = std::move(socket_in);

    checkBodyFraming(*this);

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
    return socket->connectionOpen();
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

std::string HTTPServerRequest::getTLSServerNameIndication() const
{
#if USE_SSL
    if (secure)
        if (const auto * secure_socket = dynamic_cast<const Poco::Net::SecureStreamSocketImpl *>(socket))
            return secure_socket->getServerNameIndication();
#endif
    return {};
}

void HTTPServerRequest::readRequest(ReadBuffer & in)
{
    char ch = 0;
    std::string method;
    std::string uri;
    std::string version;

    method.reserve(16);
    uri.reserve(64);
    version.reserve(16);

    if (in.eof())
        throw Poco::Net::NoMessageException();

    skipWhitespaceIfAny(in);

    if (in.eof())
        throw Poco::Net::MessageException("No HTTP request header");

    while (in.read(ch) && !Poco::Ascii::isSpace(ch) && method.size() <= MAX_METHOD_LENGTH)
        method += ch;

    if (method.size() > MAX_METHOD_LENGTH)
        throw Poco::Net::MessageException("HTTP request method invalid or too long");

    skipWhitespaceIfAny(in);

    while (in.read(ch) && !Poco::Ascii::isSpace(ch) && uri.size() <= max_uri_size)
        uri += ch;

    if (uri.size() > max_uri_size)
        throw Poco::Net::MessageException("HTTP request URI invalid or too long");

    skipWhitespaceIfAny(in);

    while (in.read(ch) && !Poco::Ascii::isSpace(ch) && version.size() <= MAX_VERSION_LENGTH)
        version += ch;

    if (version.size() > MAX_VERSION_LENGTH)
        throw Poco::Net::MessageException(fmt::format("Invalid HTTP version string: {}", version));

    if (ch != '\r' || !in.read(ch) || ch != '\n')
        throw Poco::Net::MessageException("No CRLF found");

    readHeaders(*this, in, max_fields_number, max_field_name_size, max_field_value_size, max_request_header_size);

    if (!in.read(ch) || ch != '\r' || !in.read(ch) || ch != '\n')
        throw Poco::Net::MessageException("No CRLF found");

    setMethod(method);
    setURI(uri);
    setVersion(version);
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
