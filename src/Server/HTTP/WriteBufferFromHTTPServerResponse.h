#pragma once

#include <IO/BufferWithOwnMemory.h>
#include <IO/CompressionMethod.h>
#include <IO/HTTPCommon.h>
#include <IO/Progress.h>
#include <IO/WriteBuffer.h>
#include <Server/HTTP/HTTPServerResponse.h>
#include <Poco/Net/StreamSocket.h>
#include <Common/NetException.h>
#include <Common/Stopwatch.h>

#include <mutex>


namespace DB
{

class QueryStatus;

/// Postpone sending HTTP header until first data is flushed. This is needed in HTTP servers
///  to change some HTTP headers (e.g. response code) before any data is sent to the client.
///
/// Also this class write and flush special X-ClickHouse-Progress HTTP headers
///  if no data was sent at the time of progress notification.
/// This allows to implement progress bar in HTTP clients.
class WriteBufferFromHTTPServerResponse final : public HTTPWriteBuffer
{
public:
    static constexpr std::string_view EXCEPTION_MARKER = "__exception__";
    static constexpr size_t EXCEPTION_TAG_LENGTH = 16;
    static constexpr size_t MAX_EXCEPTION_SIZE= 16 * 1024; // 16K

    WriteBufferFromHTTPServerResponse(
        HTTPServerResponse & response_,
        bool is_http_method_head_,
        const ProfileEvents::Event & write_event_ = ProfileEvents::end(),
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE);

    /// Writes progress in repeating HTTP headers.
    void onProgress(const Progress & progress, ContextPtr context);

    /// The status to read X-ClickHouse-Skipped-Shards from; takes precedence over the one of the context onProgress() sees.
    void setQueryStatus(std::shared_ptr<QueryStatus> status)
    {
        std::lock_guard lock(mutex);
        query_status = std::move(status);
    }

    /// Turn CORS on or off.
    /// The setting has any effect only if HTTP headers haven't been sent yet.
    void addHeaderCORS(bool enable_cors)
    {
        add_cors_header = enable_cors;
    }

    /// Send progress
    void setSendProgress(bool send_progress_) { send_progress = send_progress_; }

    /// Don't send HTTP headers with progress more frequently.
    void setSendProgressInterval(size_t send_progress_interval_ms_)
    {
        send_progress_interval_ms = send_progress_interval_ms_;
    }

    /// Content-Encoding header will be set on first data package
    void setCompressionMethodHeader(const CompressionMethod & compression_method_)
    {
        compression_method = compression_method_;
    }

    bool isChunked() const;

    bool isFixedLength() const;

    void setExceptionCode(int code);

    bool cancelWithException(HTTPServerRequest & request, int exception_code_, const std::string & message, WriteBuffer * compression_buffer) noexcept;

private:
    /// Send at least HTTP headers if no data has been sent yet.
    /// Use after the data has possibly been sent and no error happened (and thus you do not plan
    /// to change response HTTP code.
    /// This method is idempotent.
    void finalizeImpl() override;

    void cancelImpl() noexcept override;

    /// Must be called under locked mutex.
    /// This method send headers, if this was not done already,
    ///  but not finish them with \r\n, allowing to send more headers subsequently.
    void startSendHeaders();

    /// Used to write the header X-ClickHouse-Progress / X-ClickHouse-Summary
    void writeHeaderProgressImpl(const char * header_name, Progress::DisplayMode mode);
    /// Must be called under locked mutex.
    std::shared_ptr<QueryStatus> getQueryStatus() const;
    /// Used to write the header X-ClickHouse-Progress
    void writeHeaderProgress();
    /// Used to write the header X-ClickHouse-Summary
    void writeHeaderSummary();
    /// Use to write the header X-ClickHouse-Exception-Code even when progress has been sent
    void writeExceptionCode();

    /// This method finish headers with \r\n, allowing to start to send body.
    void finishSendHeaders();

    void nextImpl() override;

    HTTPServerResponse & response;

    bool is_http_method_head;
    bool add_cors_header = false;

    bool headers_started_sending = false;
    bool headers_finished_sending = false;    /// If true, you could not add any headers.

    Progress accumulated_progress;
    /// The query context seen by the progress callback: the default to read X-ClickHouse-Skipped-Shards from.
    std::weak_ptr<const Context> progress_context;
    /// Set by the handler when that context is not enough: `EXECUTE AS` runs the wrapped query under a status of its own.
    std::weak_ptr<QueryStatus> query_status;
    bool send_progress = false;
    size_t send_progress_interval_ms = 100;
    Stopwatch progress_watch;

    CompressionMethod compression_method = CompressionMethod::None;

    int exception_code = 0;

    std::string exception_tag;

    std::mutex mutex;    /// progress callback could be called from different threads.
};

}
