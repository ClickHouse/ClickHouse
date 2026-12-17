#include <Server/HTTP/HTTPServerResponse.h>

#include <IO/AutoFinalizedWriteBuffer.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteHelpers.h>
#include <Server/HTTP/HTTPServerRequest.h>
#include <Poco/DateTimeFormat.h>
#include <Poco/DateTimeFormatter.h>
#include <Poco/Net/HTTPResponse.h>
#include <IO/NullWriteBuffer.h>


namespace DB
{

namespace
{

/// The status line and the headers of a response are small, so they go to the socket through a buffer of this size
/// and normally leave in one piece.
constexpr size_t HEADER_BUFFER_SIZE = 8192;

}

HTTPServerResponse::HTTPServerResponse(Poco::Net::HTTPServerSession & session_, const ProfileEvents::Event & write_event_)
    : session(session_)
    , write_event(write_event_)
{
}

void HTTPServerResponse::sendContinue()
{
    WriteBufferFromPocoSocket out(session.socket(), write_event, HEADER_BUFFER_SIZE);
    writeString(getVersion(), out);
    writeCString(" 100 Continue\r\n\r\n", out);
    out.finalize();
}

std::shared_ptr<WriteBuffer> HTTPServerResponse::send()
{
    poco_assert(!stream);

    if (request && request->getMethod() == HTTPRequest::HTTP_HEAD)
    {
        // HTTP_HEAD is a special case
        // client usually reads nothing from socket after headers even when 'Content-Length' is sent
        // if server wrote a message to the connection with enabled 'Connection: Keep-Alive'
        // the connection would be poisoned.
        // Next request over that connection reads previously unreaded message as a HTTP status line

        // make sure that nothing is sent to the client if it was HTTP_HEAD request
        stream = std::make_shared<NullWriteBuffer>(write_event);

    }
    else if (getStatus() < 200 || getStatus() == HTTPResponse::HTTP_NOT_MODIFIED || getStatus() == HTTPResponse::HTTP_NO_CONTENT)
    {
        // I really do not know why do we consider this cases as special one
        // but if we do, then it is safer to close the connection at the end
        setKeepAlive(false);

        stream = std::make_shared<AutoFinalizedWriteBuffer<WriteBufferFromPocoSocket>>(session.socket(), write_event);
    }
    else if (getChunkedTransferEncoding())
    {
        stream = std::make_shared<AutoFinalizedWriteBuffer<HTTPWriteBufferChunked>>(session.socket(), write_event);
    }
    else if (hasContentLength())
    {
        stream = std::make_shared<AutoFinalizedWriteBuffer<HTTPWriteBufferFixedLength>>(session.socket(), getContentLength(), write_event);
    }
    else
    {
        setKeepAlive(false);

        stream = std::make_shared<AutoFinalizedWriteBuffer<WriteBufferFromPocoSocket>>(session.socket(), write_event);
    }

    sendStatusAndHeaders();

    return stream;
}

void HTTPServerResponse::writeStatus(WriteBuffer & out)
{
    writeString(getVersion(), out);
    writeChar(' ', out);
    writeIntText(static_cast<int>(getStatus()), out);
    writeChar(' ', out);
    writeString(getReason(), out);
    writeCString("\r\n", out);
}

void HTTPServerResponse::writeHeaders(WriteBuffer & out)
{
    allowKeepAliveIFFRequestIsFullyRead();

    /// A chunked body carries its own length, so a message must not also send `Content-Length` (RFC 9112, 6.2).
    if (getChunkedTransferEncoding())
        erase(Poco::Net::HTTPMessage::CONTENT_LENGTH);

    std::string headers;
    Poco::Net::MessageHeader::write(headers);
    writeString(headers, out);
    writeCString("\r\n", out);

    send_started = true;
}

void HTTPServerResponse::sendStatusAndHeaders()
{
    WriteBufferFromPocoSocket out(session.socket(), write_event, HEADER_BUFFER_SIZE);
    writeStatus(out);
    writeHeaders(out);
    out.finalize();
}

void HTTPServerResponse::sendBuffer(const void * buffer, std::size_t length)
{
    setContentLength(static_cast<int>(length));
    setChunkedTransferEncoding(false);

    sendStatusAndHeaders();

    if (request && request->getMethod() != HTTPRequest::HTTP_HEAD)
    {
        auto wb = WriteBufferFromPocoSocket(session.socket(), write_event);
        wb.write(static_cast<const char *>(buffer), length);
        wb.finalize();
    }
}

void HTTPServerResponse::requireAuthentication(const std::string & realm)
{
    poco_assert(!stream);

    setStatusAndReason(HTTPResponse::HTTP_UNAUTHORIZED);
    std::string auth("Basic realm=\"");
    auth.append(realm);
    auth.append("\"");
    set("WWW-Authenticate", auth);
}

void HTTPServerResponse::redirect(const std::string & uri, HTTPStatus status)
{
    poco_assert(!stream);

    setContentLength(0);
    setChunkedTransferEncoding(false);

    setStatusAndReason(status);
    set("Location", uri);

    sendStatusAndHeaders();
}

void HTTPServerResponse::allowKeepAliveIFFRequestIsFullyRead()
{
    /// Connection can only be reused if we've fully read the previous request and all its POST data.
    /// Otherwise we'd misinterpret the leftover data as part of the next request's header.
    /// HTTPServerRequest::canKeepAlive() checks that request stream is bounded and is fully read.
    if (!request || (request->getExpectContinue() && getStatus() != Poco::Net::HTTPResponse::HTTP_CONTINUE) || !request->canKeepAlive())
        setKeepAlive(false);
}
}
