#include <Server/HTTP/WriteBufferFromHTTPServerResponse.h>
#include <Server/HTTP/exceptionCodeToHTTPStatus.h>
#include <IO/HTTPCommon.h>
#include <IO/Progress.h>
#include <IO/WriteBufferDecorator.h>
#include <IO/WriteBufferFromString.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteIntText.h>
#include <Common/ErrorCodes.h>
#include <Common/Exception.h>
#include <Common/LockMemoryExceptionInThread.h>
#include <Common/StackTrace.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <DataTypes/IDataType.h>
#include <Server/HTTP/sendExceptionToHTTPClient.h>
#include <Poco/Net/HTTPResponse.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>

#include <fmt/core.h>
#include <cstddef>
#include <iterator>
#include <string>
#include <string_view>

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_WRITE_AFTER_END_OF_BUFFER;
    extern const int CANNOT_WRITE_TO_SOCKET;
    extern const int REQUIRED_PASSWORD;
    extern const int ABORTED;
}


void WriteBufferFromHTTPServerResponse::startSendHeaders()
{
    if (headers_started_sending)
        return;

    headers_started_sending = true;

    WriteBufferFromOwnString header;
    response.writeStatus(header);
    socketSendStr(header.str());
}

void WriteBufferFromHTTPServerResponse::writeHeaderProgressImpl(const char * header_name, Progress::DisplayMode mode)
{
    if (is_http_method_head || headers_finished_sending || !headers_started_sending)
        return;

    WriteBufferFromOwnString progress_string_writer;
    accumulated_progress.writeJSON(progress_string_writer, mode);
    progress_string_writer.finalize();

    socketSendBytes(header_name, strlen(header_name));
    socketSendBytes(progress_string_writer.str().data(), progress_string_writer.str().size());
    socketSendBytes("\r\n", 2);
}

void WriteBufferFromHTTPServerResponse::writeHeaderSummary()
{
    accumulated_progress.incrementElapsedNs(progress_watch.elapsed());
    /// Write the verbose summary with all the zero values included, if any.
    /// This is needed for compatibility with an old version of the third-party ClickHouse driver for Elixir.
    writeHeaderProgressImpl("X-ClickHouse-Summary: ", Progress::DisplayMode::Verbose);
}

void WriteBufferFromHTTPServerResponse::writeHeaderProgress()
{
    writeHeaderProgressImpl("X-ClickHouse-Progress: ", Progress::DisplayMode::Minimal);
}

void WriteBufferFromHTTPServerResponse::writeExceptionCode()
{
    if (headers_finished_sending || !exception_code)
        return;

    if (headers_started_sending)
    {
        static std::string_view header_key = "X-ClickHouse-Exception-Code: ";
        socketSendBytes(header_key.data(), header_key.size());
        auto str_code = std::to_string(exception_code);
        socketSendBytes(str_code.data(), str_code.size());
        socketSendBytes("\r\n", 2);
    }
}

void WriteBufferFromHTTPServerResponse::finishSendHeaders()
{
    if (headers_finished_sending)
        return;

    if (!headers_started_sending)
    {
        startSendHeaders();
    }

    setResponseDefaultHeaders(response);

    if (count() && compression_method != CompressionMethod::None)
        response.set("Content-Encoding", toContentEncodingName(compression_method));

    if (add_cors_header)
        response.set("Access-Control-Allow-Origin", "*");

    response.set("X-ClickHouse-Exception-Tag", exception_tag);

    writeHeaderSummary();
    writeExceptionCode();

    /// Without a length or chunks, only closing the connection ends a body (RFC 9112, 6.3).
    const auto status = response.getStatus();
    const bool has_body = !is_http_method_head && status >= 200 && status != Poco::Net::HTTPResponse::HTTP_NO_CONTENT
        && status != Poco::Net::HTTPResponse::HTTP_NOT_MODIFIED;
    if (has_body && !response.getChunkedTransferEncoding() && !response.hasContentLength())
        response.setKeepAlive(false);

    WriteBufferFromOwnString header;
    response.writeHeaders(header);
    socketSendStr(header.str());

    headers_finished_sending = true;
}


void WriteBufferFromHTTPServerResponse::nextImpl()
{
    {
        std::lock_guard lock(mutex);
        startSendHeaders();
        finishSendHeaders();
    }

    if (!is_http_method_head)
        HTTPWriteBuffer::nextImpl();
}


WriteBufferFromHTTPServerResponse::WriteBufferFromHTTPServerResponse(
    HTTPServerResponse & response_,
    bool is_http_method_head_,
    const ProfileEvents::Event & write_event_,
    size_t buf_size)
    : HTTPWriteBuffer(response_.getSocket(), write_event_, buf_size)
    , response(response_)
    , is_http_method_head(is_http_method_head_)
{
    if (response.getChunkedTransferEncoding())
        setChunked(buf_size);

    exception_tag = getRandomASCIIString(EXCEPTION_TAG_LENGTH);
}


void WriteBufferFromHTTPServerResponse::onProgress(const Progress & progress, ContextPtr context)
{
    std::lock_guard lock(mutex);

    /// Cannot add new headers if body was started to send.
    if (headers_finished_sending)
        return;

    if (progress.memory_usage)
    {
        /// When the query is finished the memory_usage will be in progress and it will match the query_log
        accumulated_progress.memory_usage = 0;
    }
    else
    {
        QueryStatusPtr process_list_elem = context->getProcessListElement();
        if (process_list_elem)
            accumulated_progress.memory_usage = process_list_elem->getInfo().memory_usage;
    }

    accumulated_progress.incrementPiecewiseAtomically(progress);

    /// Skip updates with nothing to show in X-ClickHouse-Progress: the async_accepted_* counters
    /// are reported only in the summary. Note that elapsed_ns and memory_usage are not part of `empty`.
    if (progress.empty() && !progress.elapsed_ns && !progress.memory_usage)
        return;

    if (send_progress && (progress_watch.elapsed() >= send_progress_interval_ms * 1000000))
    {
        accumulated_progress.incrementElapsedNs(progress_watch.elapsed());
        progress_watch.restart();

        try {
            /// Do not send headers before our special progress headers
            /// For example, header "Connection: close|keep-alive" is defined only right before sending response
            startSendHeaders();
            writeHeaderProgress();
        }
        catch (...)
        {
            cancel();
            throw;
        }
    }
}

void WriteBufferFromHTTPServerResponse::setExceptionCode(int code)
{
    std::lock_guard lock(mutex);

    if (headers_started_sending)
        exception_code = code;
    else
        response.set("X-ClickHouse-Exception-Code", toString<int>(code));

    if (code == ErrorCodes::REQUIRED_PASSWORD)
        response.requireAuthentication("ClickHouse server HTTP API");
    else
        response.setStatusAndReason(exceptionCodeToHTTPStatus(code));
}

void WriteBufferFromHTTPServerResponse::finalizeImpl()
{
    {
        std::lock_guard lock(mutex);
        startSendHeaders();
        finishSendHeaders();
    }

    if (!is_http_method_head)
    {
        HTTPWriteBuffer::finalizeImpl();
    }
}

void WriteBufferFromHTTPServerResponse::cancelImpl() noexcept
{
    // we have to close connection when it has been canceled
    // client is waiting final empty chunk in the chunk encoding, chient has to receive EOF instead it ASAP
    response.setKeepAlive(false);
    HTTPWriteBuffer::cancelImpl();
}

bool WriteBufferFromHTTPServerResponse::isChunked() const
{
    chassert(response.sent());
    return HTTPWriteBuffer::isChunked();
}

bool WriteBufferFromHTTPServerResponse::isFixedLength() const
{
    chassert(response.sent());
    return HTTPWriteBuffer::isFixedLength();
}

bool WriteBufferFromHTTPServerResponse::cancelWithException(
    HTTPServerRequest & request,
    int exception_code_,
    const std::string & message,
    WriteBuffer * compression_buffer,
    const ExceptionQueryInfo * structured_exception) noexcept
{
    bool use_compression_buffer = compression_buffer && !compression_buffer->isCanceled() && !compression_buffer->isFinalized();

    try
    {
        if (isCanceled())
            throw Exception(ErrorCodes::ABORTED, "Write buffer has been canceled.");

        if (isFinalized())
            throw Exception(ErrorCodes::CANNOT_WRITE_AFTER_END_OF_BUFFER, "Write buffer has been finalized.");

        bool data_sent = false;
        size_t compression_discarded_data = 0;
        size_t discarded_data = 0;
        if  (use_compression_buffer)
        {
            data_sent |= (compression_buffer->count() != compression_buffer->offset());
            if (!data_sent)
                compression_discarded_data = compression_buffer->rejectBufferedDataSave();
        }
        data_sent |= (count() != offset());
        if (!data_sent)
            discarded_data = rejectBufferedDataSave();

        /// A structured exception is sent as a standalone JSON body only if no result bytes precede it.
        /// The response may be unsent while a compression buffer has already consumed some result bytes, which can
        /// not be discarded anymore. Appending the JSON object after them would produce neither a valid JSON body nor
        /// a delimited error, so the exception is written into the exception block, as after the start of the transmission.
        /// That requires the chunked transfer encoding, which lets the incomplete transfer tell the client about the error.
        bool use_exception_block = response.sent()
            || (structured_exception && data_sent && response.getChunkedTransferEncoding());
        // proper sending bad http code
        if (!use_exception_block)
        {
            drainRequestIfNeeded(request, response);
            // We try to send the exception message when the transmission has not been started yet
            // Set HTTP code and HTTP message. Add "X-ClickHouse-Exception-Code" header.
            // If it is not HEAD request send the message in the body.
            setExceptionCode(exception_code_);
            /// The body is a JSON object only if nothing was written before it.
            if (structured_exception && !data_sent)
                response.setContentType("application/json; charset=UTF-8");

            /// Without a usable compression buffer (e.g. it has been canceled by a compression
            /// failure before producing any output) the exception message below is written raw, so
            /// the pending Content-Encoding must not be sent, or the body would be mislabeled.
            if (!use_compression_buffer)
                compression_method = CompressionMethod::None;

            auto & out = use_compression_buffer ? *compression_buffer : *this;
            const std::string body
                = structured_exception ? formatExceptionJSON(exception_code_, structured_exception->name, *structured_exception, message) : message;
            writeString(body, out);
            if (!body.ends_with('\n'))
                writeChar('\n', out);

            if (use_compression_buffer)
                compression_buffer->finalize();
            finalize();

            LOG_DEBUG(
                getLogger("WriteBufferFromHTTPServerResponse"),
                "Write buffer has been canceled with an error."
                " Proper HTTP error code and headers have been send to the client."
                " HTTP code: {}, message: <{}>, error code: {}, message: <{}>,"
                " use compression: {}, data has been send through buffers: {}, compression discarded data: {}, discarded data: {}",
            response.getStatus(), response.getReason(), exception_code_, message,
            use_compression_buffer,
            data_sent, compression_discarded_data, discarded_data);
        }
        else
        {
            // We try to send the exception message even when the transmission has been started already
            // In case the chunk encoding: send new chunk which started with CHUNK_ENCODING_ERROR_HEADER and contains the error description
            // it is important to avoid sending the last empty chunk in order to break the http protocol here.
            // In case of fixed lengs we could send error but less that fixedLengthLeft bytes.
            // In case of plain stream all ways are questionable, but lets send the error any way.

            // no point to drain request, transmission has been already started hence the request has been read
            // but make sense to try to send proper `connection: close` header if headers are not finished yet
            response.setKeepAlive(false);

            // try to send proper header in case headers are not finished yet
            setExceptionCode(exception_code_);

            // this starts new chunk in case of Transfer-Encoding: chunked
            if (use_compression_buffer)
                compression_buffer->next();
            next();

            if (isFixedLength())
            {
                if (fixedLengthLeft() > EXCEPTION_MARKER.size())
                {
                    // fixed length buffer drops all excess data
                    // make sure that we send less than content-length bytes at the end
                    // the aim is to break HTTP
                    breakFixedLength();
                }
                else if (fixedLengthLeft() > 0)
                {
                    breakFixedLength();
                    throw Exception(ErrorCodes::CANNOT_WRITE_TO_SOCKET,
                        "There is no space left in the fixed length HTTP-write buffer to write the exception header. "
                        "But the client should notice the broken HTTP protocol.");
                }
                else
                {
                    throw Exception(ErrorCodes::CANNOT_WRITE_AFTER_END_OF_BUFFER,
                        "The response has been fully sent to the client already. That error not have affected the response.");
                }
            }
            else
            {
                // Otherwise server is unable to broke HTTP protocol
                chassert(isChunked());
            }

            auto & out = use_compression_buffer ? *compression_buffer : *this;

            // Write the exception block in response in new format as follows.
            // The whole exception block should not exceed MAX_EXCEPTION_SIZE
            // __exception__
            // <TAG>
            // <error message of max 16K bytes>
            // <message_length> <TAG>
            // __exception__

            // 2 bytes represents - \r\n
            // 1 byte represents - ' ' (space between <message_length> <TAG>) in the above exception block format
            // 8 byte represents - <message_length>
            size_t size_message_excluded = 2 + EXCEPTION_MARKER.size() + 2 + EXCEPTION_TAG_LENGTH + 2 + 8 + 1 + EXCEPTION_TAG_LENGTH + 2 + EXCEPTION_MARKER.size() + 2;

            size_t max_exception_message_size = MAX_EXCEPTION_SIZE - size_message_excluded;

            writeCString("\r\n", out);
            writeString(EXCEPTION_MARKER, out);
            writeCString("\r\n", out);
            writeString(exception_tag, out);
            writeCString("\r\n", out);

            /// A JSON exception is fitted into the block by shortening its longest fields (`formatted_message`, `query_id`),
            /// so that it stays a valid object.
            /// Only a plain text message can still be longer than the block, and it is cut.
            std::string limited_message = structured_exception
                ? formatExceptionJSON(exception_code_, structured_exception->name, *structured_exception, message, max_exception_message_size)
                : message;
            if (limited_message.size() > max_exception_message_size)
                limited_message = limited_message.substr(0, max_exception_message_size);

            writeString(limited_message, out);
            if (!limited_message.ends_with('\n'))
                writeChar('\n', out);

            writeIntText(limited_message.size() + (limited_message.ends_with('\n') ? 0 : 1), out);
            writeChar(' ', out);
            writeString(exception_tag, out);
            writeCString("\r\n", out);
            writeString(EXCEPTION_MARKER, out);
            writeCString("\r\n", out);

            if (use_compression_buffer)
                compression_buffer->next();
            next();

            LOG_DEBUG(
                getLogger("WriteBufferFromHTTPServerResponse"),
                "Write buffer has been canceled with an error. "
                "Error has been sent at the end of the response. HTTP protocol has been broken by server."
                " HTTP code: {}, message: <{}>, error code: {}, message: <{}>."
                " use compression: {}, data has been send through buffers: {}, compression discarded data: {}, discarded data: {}",
            response.getStatus(), response.getReason(), exception_code_, message,
            use_compression_buffer,
            data_sent, compression_discarded_data, discarded_data);

            // this prevent sending final empty chunk in case of Transfer-Encoding: chunked
            // the aim is to break HTTP
            if (use_compression_buffer)
                compression_buffer->cancel();
            cancel();
        }

        return true;
    }
    catch (...)
    {
        /// The handler allocates only a bounded amount, so a memory limit must not refuse it.
        LockMemoryExceptionInThread lock_memory_tracker(VariableContext::Global);
        tryLogCurrentException(__PRETTY_FUNCTION__, "Failed to send exception to the response write buffer.");

        if (use_compression_buffer)
            compression_buffer->cancel();

        cancel();

        return false;
    }
}

}
