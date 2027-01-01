#include <IO/HTTP/HTTPClientIO.h>

#include <Common/Exception.h>
#include <Common/Hex.h>
#include <Common/Stopwatch.h>

#include <Poco/Exception.h>
#include <Poco/Net/HTTPResponseParser.h>
#include <Poco/Net/NetException.h>
#include <Poco/NumberParser.h>

#include <cstring>


namespace DB
{

namespace ErrorCodes
{
    extern const int LIMIT_EXCEEDED;
    extern const int LOGICAL_ERROR;
}

namespace
{

/// The same limit `Poco::Net::HTTPResponseBodyReader` applies to a chunk header line.
constexpr size_t max_chunk_length_line = 4096;

/// A single system call cannot transfer more than `INT_MAX` bytes through the `Poco` socket
/// interface; a request for more is split into several.
constexpr size_t max_transfer_at_once = 1UL << 30;

/// The chunk header is `<size in hex>\r\n`, at most 16 hex digits for a 64 bit size.
constexpr size_t chunk_header_reserve = 18;
constexpr size_t chunk_footer_size = 2;

/// The scratch buffer a response is read into when the caller provided no memory: in the
/// external buffer mode the memory arrives with `set()` before every read, but the body of an
/// error response is drained before the caller ever sees the buffer. The same size the old
/// `std::iostream` path used for it.
constexpr size_t scratch_buffer_size = 8192;

/// Gives the data the session has buffered to its response parser, up to the end of the final
/// response header. The bytes after it stay buffered for the body. A header over a limit is
/// `LIMIT_EXCEEDED`, also while the request body is sent.
void feedHTTPResponseParser(Poco::Net::HTTPClientSession & session)
{
    /// Before the first read, the session has no buffer.
    if (session.buffered() == 0)
        return;
    size_t taken = 0;
    try
    {
        taken = session.responseParser().feed(session.bufferedData(), static_cast<size_t>(session.buffered()));
    }
    catch (const Poco::Net::HTTPHeaderLimitException & e)
    {
        /// The peer sends the same header again, so this is not a network error, and the retry
        /// loops which retry only network errors give up at once.
        const Poco::Net::HTTPHeaderLimits limits = session.responseParser().limits();
        /// The socket is at an unknown offset.
        session.reset();
        throw Exception(
            ErrorCodes::LIMIT_EXCEEDED,
            "The header of the HTTP response exceeds a limit: {}. The limits are {} fields, {} bytes for a field name and {} bytes "
            "for a field value, see the settings `http_max_fields`, `http_max_field_name_size` and `http_max_field_value_size`",
            e.message(), limits.fields, limits.name_length, limits.value_length);
    }
    session.consumeBuffered(static_cast<int>(taken));
}

/// Continues the response parser of the session with blocking reads, until the header of the final
/// response is complete. The parser drops interim `1xx` responses, such as `103 Early Hints`, so
/// what it completes is the response to the request.
void readHTTPResponseHeader(Poco::Net::HTTPClientSession & session)
{
    auto & parser = session.responseParser();
    feedHTTPResponseParser(session);
    while (!parser.complete())
    {
        /// The parser took all the buffered data, so the buffer has space.
        const int received = session.fillBuffer();
        if (received < 0)
            parser.feedEof();
        else if (received == 0)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "A blocking read of an HTTP response header returned no data");
        else
            feedHTTPResponseParser(session);
    }
}

void copyHTTPResponseHeader(const Poco::Net::HTTPResponse & from, Poco::Net::HTTPResponse & to)
{
    to.clear();
    to.setVersion(from.getVersion());
    to.setStatusAndReason(from.getStatus(), from.getReason());
    for (const auto & [name, value] : from)
        to.add(name, value);
}

}


HTTPRequestBodyWriteBuffer::HTTPRequestBodyWriteBuffer(
    Poco::Net::HTTPClientSession & session_, Poco::Net::HTTPClientSession::BodyInfo body_info_, size_t buf_size)
    : WriteBuffer(nullptr, 0)
    , session(session_)
    , encoding(body_info_.encoding)
    , content_length(body_info_.content_length)
    , memory(std::min(buf_size, max_transfer_at_once) + chunk_header_reserve + chunk_footer_size)
{
    /// Every flush is sent with `writeBody`, and `Poco` narrows the length of a send down to `int`,
    /// so the buffer is capped the same way the read side caps a single transfer.
    buf_size = std::min(buf_size, max_transfer_at_once);

    /// The chunk header is written in front of the data and the trailer right after it, so that
    /// a chunk leaves as a single `send` without copying the payload anywhere.
    BufferBase::set(memory.data() + chunk_header_reserve, buf_size, 0);
}

HTTPRequestBodyWriteBuffer::~HTTPRequestBodyWriteBuffer()
{
    /// A body that was not written to the end leaves the connection unusable: the session keeps
    /// `requestBodyComplete` false, and the pool drops the connection instead of handing it to
    /// the next request.
    cancel();
}

HTTPRequestBodyWriteBuffer::EarlyResponse HTTPRequestBodyWriteBuffer::readEarlyResponse()
{
    feedHTTPResponseParser(session);
    const auto & parser = session.responseParser();
    /// Only the whole header decides. A server can send the status line and then read the body before the
    /// rest of the header, as the ClickHouse server does to decide on keep-alive.
    if (!parser.complete())
        return EarlyResponse::None;
    if (parser.response().getStatus() >= Poco::Net::HTTPResponse::HTTP_MULTIPLE_CHOICES)
        return EarlyResponse::Error;
    return EarlyResponse::Success;
}

HTTPRequestBodyWriteBuffer::EarlyResponse HTTPRequestBodyWriteBuffer::readEarlyResponseAfterSendError()
{
    if (response_header_complete)
        return EarlyResponse::Success;
    while (true)
    {
        const int received = session.fillBufferNow();
        const EarlyResponse early = readEarlyResponse();
        if (early != EarlyResponse::None || received <= 0)
            return early;
    }
}

void HTTPRequestBodyWriteBuffer::writeBody(const char * data, size_t size)
{
    if (stopped)
        return;

    /// One scheduler request covers the whole call, the waits included, as one blocking write did: the limits
    /// of a write resource, such as `max_io_requests` and `max_bytes_inflight`, then hold for the upload. The
    /// reads of an early response inside it never wait for the scheduler, see `HTTPSession::fillBufferNow`.
    Poco::Net::HTTPSession::SendNowScope scope(session, static_cast<int>(size));
    sendBody(scope, data, size);
    scope.finish();
}

void HTTPRequestBodyWriteBuffer::sendBody(Poco::Net::HTTPSession::SendNowScope & scope, const char * data, size_t size)
{
    constexpr int select_read = Poco::Net::Socket::SELECT_READ;
    constexpr int select_write = Poco::Net::Socket::SELECT_WRITE;

    /// The send timeout bounds the time without send progress; zero means no limit. Progress is a byte
    /// given to the kernel: response bytes do not extend the timeout, and the held bytes that a TLS
    /// socket sends in a wait or in a `sendNow` that returns 0 do.
    const Poco::Timespan::TimeDiff send_timeout = session.getSendTimeout().totalMicroseconds();
    Stopwatch time_since_last_progress;
    Poco::UInt64 bytes_sent = session.bytesSentNow();
    const auto restart_timer_on_progress = [&]
    {
        const Poco::UInt64 now = session.bytesSentNow();
        if (now == bytes_sent)
            return;
        bytes_sent = now;
        time_since_last_progress.restart();
    };

    /// The server closed the connection without a response: the next send reports how it ended.
    bool peer_closed = false;

    while (size > 0)
    {
        Poco::Timespan wait_left(-1);
        if (send_timeout > 0)
        {
            const auto elapsed = static_cast<Poco::Timespan::TimeDiff>(time_since_last_progress.elapsedMicroseconds());
            if (elapsed >= send_timeout)
                throw Poco::TimeoutException("Timeout while sending the HTTP request body");
            wait_left = Poco::Timespan(send_timeout - elapsed);
        }

        const bool watch_response = !peer_closed && !response_header_complete;
        const int ready = session.waitForSendOrReceive(wait_left, select_write | (watch_response ? select_read : 0));
        restart_timer_on_progress();
        /// Without progress in the wait, the check above throws.
        if (ready == 0)
            continue;

        if (watch_response && (ready & select_read))
        {
            if (session.fillBufferNow() < 0)
                peer_closed = true;
            const EarlyResponse early = readEarlyResponse();
            if (early == EarlyResponse::Error)
            {
                stopped = true;
                return;
            }
            /// The rest of a success comes after the body: stop reading it now.
            if (early == EarlyResponse::Success)
                response_header_complete = true;
        }

        if (!(ready & select_write))
            continue;

        const int sent = scope.sendNow(data, static_cast<std::streamsize>(size));
        restart_timer_on_progress();
        if (sent < 0)
        {
            /// An error that arrived before the reset is the result, not the send error. A success cannot
            /// stand for a body that did not arrive.
            if (readEarlyResponseAfterSendError() == EarlyResponse::Error)
            {
                stopped = true;
                return;
            }
            session.throwHeldSendError();
        }
        data += sent;
        size -= static_cast<size_t>(sent);
    }
}

void HTTPRequestBodyWriteBuffer::nextImpl()
{
    const size_t size = offset();
    if (!size)
        return;

    switch (encoding)
    {
        case Poco::Net::HTTPClientSession::BodyEncoding::NoBody:
            throw Exception(
                ErrorCodes::LOGICAL_ERROR, "Cannot write {} bytes of a body to an HTTP request that does not have one", size);

        case Poco::Net::HTTPClientSession::BodyEncoding::ContentLength:
            if (bytes_written + size > content_length)
                throw Exception(
                    ErrorCodes::LOGICAL_ERROR,
                    "HTTP request body is larger than its Content-Length: {} bytes to write of {}",
                    bytes_written + size,
                    content_length);
            writeBody(working_buffer.begin(), size);
            break;

        case Poco::Net::HTTPClientSession::BodyEncoding::UntilEOF:
            writeBody(working_buffer.begin(), size);
            break;

        case Poco::Net::HTTPClientSession::BodyEncoding::Chunked:
        {
            char * const data = working_buffer.begin();

            /// `<size in hex>\r\n<data>\r\n`, written backwards into the space reserved in front
            /// of the data, so that the whole chunk goes out with a single write.
            char * header = data - chunk_footer_size;
            memcpy(header, "\r\n", chunk_footer_size);
            for (size_t rest = size; rest != 0; rest /= 16)
            {
                --header;
                *header = hexDigitLowercase(rest % 16);
            }
            chassert(header >= memory.data());

            memcpy(data + size, "\r\n", chunk_footer_size);

            writeBody(header, static_cast<size_t>(data + size + chunk_footer_size - header));
            break;
        }
    }

    bytes_written += size;
}

void HTTPRequestBodyWriteBuffer::finalizeImpl()
{
    next();

    /// The server has answered with an error, and the rest of the body was dropped: the request stays incomplete.
    if (stopped)
        return;

    if (encoding == Poco::Net::HTTPClientSession::BodyEncoding::Chunked)
    {
        writeBody("0\r\n\r\n", 5);
        /// The error response can arrive while the terminator is being sent.
        if (stopped)
            return;
    }

    if (encoding == Poco::Net::HTTPClientSession::BodyEncoding::ContentLength && bytes_written != content_length)
        throw Exception(
            ErrorCodes::LOGICAL_ERROR,
            "HTTP request body is smaller than its Content-Length: {} bytes written of {}",
            bytes_written,
            content_length);

    if (encoding == Poco::Net::HTTPClientSession::BodyEncoding::UntilEOF)
    {
        /// This framing means "the body ends when the connection is closed", so writing its last
        /// byte does not end it: the server keeps waiting for more until the sending side is shut
        /// down. Nothing this buffer does can make such a request complete, and the connection
        /// must not return to the pool - the next borrower would start its request inside the body
        /// of this one, from the server's point of view.
        ///
        /// `HTTPStreamBuf::close`, the counterpart of this function on the `std::iostream` path,
        /// does the same two things: it half-closes a session that is not keep-alive, and
        /// `HTTPOutputStream::isComplete` reports incomplete unconditionally.
        if (!session.getKeepAlive())
            session.socket().shutdownSend();
        return;
    }

    session.setRequestBodyComplete(true);
}


HTTPResponseReadBuffer::HTTPResponseReadBuffer(
    Poco::Net::HTTPClientSession & session_,
    HTTPSessionPtr session_holder_,
    Poco::Net::HTTPClientSession::BodyInfo body_info_,
    size_t buf_size)
    : BufferWithOwnMemory<ReadBuffer>(0)
    , session(&session_)
    , session_holder(std::move(session_holder_))
    , encoding(body_info_.encoding)
    , content_length(body_info_.content_length)
    , own_buffer_size(encoding == Poco::Net::HTTPClientSession::BodyEncoding::NoBody ? 0 : buf_size)
{
    /// A response without a body, or with an empty one, is complete as soon as its headers have
    /// been read; a caller is not required to read from a buffer that has nothing in it.
    if (encoding == Poco::Net::HTTPClientSession::BodyEncoding::NoBody
        || (encoding == Poco::Net::HTTPClientSession::BodyEncoding::ContentLength && content_length == 0))
        markComplete();
}

HTTPResponseReadBuffer::~HTTPResponseReadBuffer()
{
    /// A chunked body consumed up to the last payload byte but not past the terminating chunk is
    /// still a complete response: the terminator is on the wire right behind the payload. Reading
    /// it here lets the pool reuse the connection, which is what the old iostream path did on
    /// teardown with `HTTPChunkedInputStream::isComplete(true)`. When the next thing on the wire
    /// is a real chunk instead, the response was abandoned midway and stays incomplete.
    /// Not for a body that is read as it arrives: the server can be silent at a chunk boundary for a long time.
    if (session && !response_complete && !read_as_arrives && encoding == Poco::Net::HTTPClientSession::BodyEncoding::Chunked
        && !chunked_eof && chunk_left == 0)
    {
        try
        {
            chunk_left = readChunkLength();
            if (chunk_left == 0)
            {
                skipCRLF();
                chunked_eof = true;
                markComplete();
            }
        }
        catch (...) /// NOLINT(bugprone-empty-catch) Ok: the response merely stays incomplete and the connection is dropped
        {
        }
    }
}

void HTTPResponseReadBuffer::detachSession()
{
    session = nullptr;
    session_holder.reset();
}

bool HTTPResponseReadBuffer::nextImpl()
{
    if (response_complete)
        return false;

    /// A response with a body is read into this buffer's own memory, or into the memory the
    /// caller substituted with `set()`. The own memory is allocated only here, on the first read
    /// that arrives without the caller's memory: the S3 readers never read into it - they pass
    /// their own memory with `set()` or read with `readBig` - so allocating it in advance would
    /// only charge an unused buffer to the query. Reading with no own memory at all - draining
    /// the body of an error response before it reaches the caller of the external buffer mode -
    /// falls back to a small scratch buffer.
    if (internal_buffer.empty())
    {
        memory.resize(own_buffer_size ? own_buffer_size : scratch_buffer_size);
        setPaddedInternalBuffer(memory, 0, memory.size());
    }

    /// A single read returns only the data available on the socket at the moment; reading to
    /// the end of the buffer keeps the blocks handed downstream - to the filesystem cache, to
    /// the prefetcher - as large as the buffer, not as large as one `recv`.
    size_t bytes = 0;
    while (bytes < internal_buffer.size())
    {
        const size_t bytes_read_now = readBody(internal_buffer.begin() + bytes, internal_buffer.size() - bytes);
        if (!bytes_read_now)
        {
            markComplete();
            break;
        }
        bytes += bytes_read_now;
        if (read_as_arrives)
            break;
    }

    if (!bytes)
        return false;

    setWorkingBufferFromInternal();
    working_buffer.resize(bytes);
    return true;
}

bool HTTPResponseReadBuffer::poll(size_t timeout_microseconds)
{
    return hasPendingData() || response_complete || !session || pollSession(timeout_microseconds);
}

bool HTTPResponseReadBuffer::pollSession(size_t timeout_microseconds)
{
    /// Data that the session or the TLS layer has already taken from the socket does not make the socket readable.
    if (session->buffered() || session->socket().available())
        return true;

    return session->socket().poll(timeout_microseconds, Poco::Net::Socket::SELECT_READ | Poco::Net::Socket::SELECT_ERROR);
}

size_t HTTPResponseReadBuffer::readBig(char * to, size_t n)
{
    size_t copied = 0;

    /// Whatever is already buffered has to be handed out first.
    if (const size_t buffered = available())
    {
        copied = std::min(buffered, n);
        memcpy(to, position(), copied);
        position() += copied;
    }

    /// The rest is read from the socket into the caller's memory, with no buffer in between.
    while (copied < n)
    {
        const size_t bytes_read_now = readBody(to + copied, n - copied);
        if (!bytes_read_now)
        {
            markComplete();
            break;
        }

        copied += bytes_read_now;
        bytes += bytes_read_now;
    }

    return copied;
}

size_t HTTPResponseReadBuffer::readBody(char * to, size_t n)
{
    if (!session || !n)
        return 0;

    checkBeforeRead();

    n = std::min(n, max_transfer_at_once);

    switch (encoding)
    {
        case Poco::Net::HTTPClientSession::BodyEncoding::NoBody:
            return 0;

        case Poco::Net::HTTPClientSession::BodyEncoding::ContentLength:
        {
            if (bytes_read >= content_length)
                return 0;

            const int bytes = session->readRaw(to, static_cast<std::streamsize>(std::min<UInt64>(n, content_length - bytes_read)));
            if (bytes <= 0)
                throw Poco::Net::MessageException("Unexpected EOF");

            bytes_read += bytes;
            /// The connection is ready for the next request as soon as the last byte of the body
            /// has been read; there is no need to wait for a read that returns nothing.
            if (bytes_read == content_length)
                markComplete();
            return bytes;
        }

        case Poco::Net::HTTPClientSession::BodyEncoding::UntilEOF:
        {
            const int bytes = session->readRaw(to, static_cast<std::streamsize>(n));
            return bytes > 0 ? static_cast<size_t>(bytes) : 0;
        }

        case Poco::Net::HTTPClientSession::BodyEncoding::Chunked:
            return readChunked(to, n);
    }
}

size_t HTTPResponseReadBuffer::readChunked(char * to, size_t n)
{
    if (chunked_eof)
        return 0;

    if (chunk_left == 0)
    {
        chunk_left = readChunkLength();

        if (chunk_left == 0)
        {
            /// The terminating chunk. Trailers are not supported, the same as in `Poco`.
            skipCRLF();
            chunked_eof = true;
            return 0;
        }

        checkBeforeRead();
    }

    const int bytes = session->readRaw(to, static_cast<std::streamsize>(std::min<UInt64>(n, chunk_left)));
    if (bytes <= 0)
        throw Poco::Net::MessageException("Unexpected EOF");

    chunk_left -= bytes;
    if (chunk_left == 0)
        skipCRLF();

    return bytes;
}

UInt64 HTTPResponseReadBuffer::readChunkLength()
{
    static const int eof = std::char_traits<char>::eof();

    std::string line;
    while (line.size() < max_chunk_length_line)
    {
        checkBeforeRead();
        const int ch = session->getCharRaw();
        if (ch == eof)
            throw Poco::Net::MessageException("Unexpected EOF");
        line += static_cast<char>(ch);
        if (ch == '\n')
            break;
    }

    if (line.size() >= 2 && line[line.size() - 2] == '\r' && line[line.size() - 1] == '\n')
        line.resize(line.size() - 2);
    else
        throw Poco::Net::MalformedMessageException("Malformed chunked encoding");

    /// Chunk extensions are not interpreted, the same as in `Poco`.
    if (const size_t pos = line.find(';'); pos != std::string::npos)
        line.resize(pos);

    unsigned chunk_length = 0;
    if (!Poco::NumberParser::tryParseHex(line, chunk_length))
        throw Poco::Net::MalformedMessageException("Invalid chunk length");

    return chunk_length;
}

void HTTPResponseReadBuffer::skipCRLF()
{
    static const int eof = std::char_traits<char>::eof();

    checkBeforeRead();
    const int c1 = session->getCharRaw();
    checkBeforeRead();
    const int c2 = session->getCharRaw();
    if (c1 == eof || c2 == eof)
        throw Poco::Net::MessageException("Unexpected EOF");
    if (c1 != '\r' || c2 != '\n')
        throw Poco::Net::MalformedMessageException("Malformed chunked encoding");
}

void HTTPResponseReadBuffer::markComplete()
{
    if (response_complete)
        return;

    response_complete = true;

    /// A body delimited by the end of the connection has been read to the end, but the peer
    /// has closed its side to say so: the connection cannot carry another request and must not
    /// return to the pool, the same as `HTTPInputStream::isComplete` reported on the `std::iostream`
    /// path. The pool only checks that the socket is still open, so reusing it would hand the
    /// next borrower a dead connection.
    if (session && encoding != Poco::Net::HTTPClientSession::BodyEncoding::UntilEOF)
        session->setResponseBodyComplete(true);
}


std::unique_ptr<HTTPRequestBodyWriteBuffer> sendHTTPRequest(
    Poco::Net::HTTPClientSession & session,
    Poco::Net::HTTPRequest & request,
    size_t buf_size,
    UInt64 * connect_time,
    UInt64 * first_byte_time,
    const Poco::Net::HTTPHeaderLimits & response_header_limits)
{
    const auto body_info = session.sendRequestHeaders(request, connect_time, first_byte_time);
    session.responseParser().reset(response_header_limits);

    /// A request that carries no body, or a body shorter than the buffer, needs no more memory
    /// than that. One byte is always kept, so that a write to a request without a body reaches
    /// `nextImpl` and fails there instead of spinning on an empty buffer.
    if (body_info.encoding == Poco::Net::HTTPClientSession::BodyEncoding::NoBody)
        buf_size = 1;
    else if (body_info.encoding == Poco::Net::HTTPClientSession::BodyEncoding::ContentLength)
        buf_size = std::max<UInt64>(std::min<UInt64>(buf_size, body_info.content_length), 1);

    return std::make_unique<HTTPRequestBodyWriteBuffer>(session, body_info, buf_size);
}

static std::unique_ptr<HTTPResponseReadBuffer> makeHTTPResponseReadBuffer(
    HTTPSessionPtr session_holder, Poco::Net::HTTPClientSession & session, const Poco::Net::HTTPResponse & response, size_t buf_size)
{
    const auto body_info = session.onResponseHeadersReceived(response);

    /// A body shorter than the buffer needs no more memory than its own length.
    if (body_info.encoding == Poco::Net::HTTPClientSession::BodyEncoding::ContentLength)
        buf_size = std::min<UInt64>(buf_size, body_info.content_length);

    return std::make_unique<HTTPResponseReadBuffer>(session, std::move(session_holder), body_info, buf_size);
}

static std::unique_ptr<HTTPResponseReadBuffer> receiveHTTPResponseImpl(
    HTTPSessionPtr session_holder, Poco::Net::HTTPClientSession & session, Poco::Net::HTTPResponse & response, size_t buf_size)
{
    try
    {
        readHTTPResponseHeader(session);
    }
    catch (const Exception &)
    {
        /// Such as `LIMIT_EXCEEDED` from `feedHTTPResponseParser`: the same cleanup as below, but a
        /// network error that the session holds must not replace it.
        session.reset();
        throw;
    }
    catch (const Poco::Exception &)
    {
        /// Same cleanup as the `Poco::Net::HTTPClientSession::receiveResponse` this replaces: a
        /// half-parsed response header leaves the socket at an unknown offset, so the session must
        /// not be kept alive for a retry. Callers that reuse one session, such as `HTTPAuthClient`,
        /// would otherwise write the next request on top of the leftover bytes.
        session.reset();
        if (const auto * network_exception = session.networkException())
            network_exception->rethrow();
        throw;
    }
    copyHTTPResponseHeader(session.responseParser().response(), response);

    return makeHTTPResponseReadBuffer(std::move(session_holder), session, response, buf_size);
}

std::unique_ptr<HTTPResponseReadBuffer>
receiveHTTPResponse(Poco::Net::HTTPClientSession & session, Poco::Net::HTTPResponse & response, size_t buf_size)
{
    return receiveHTTPResponseImpl(nullptr, session, response, buf_size);
}

std::unique_ptr<HTTPResponseReadBuffer>
receiveHTTPResponse(HTTPSessionPtr session, Poco::Net::HTTPResponse & response, size_t buf_size)
{
    auto & session_ref = *session;
    return receiveHTTPResponseImpl(std::move(session), session_ref, response, buf_size);
}

}
