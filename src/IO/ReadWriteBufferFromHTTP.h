#pragma once

#include <functional>
#include <Core/Field.h>
#include <IO/ConnectionTimeouts.h>
#include <IO/HTTPCommon.h>
#include <IO/ParallelReadBuffer.h>
#include <IO/ReadBuffer.h>
#include <IO/IReadBufferMetadataProvider.h>
#include <IO/ReadHelpers.h>
#include <IO/ReadSettings.h>
#include <IO/WithFileName.h>
#include <IO/HTTPHeaderEntries.h>
#include <Common/logger_useful.h>
#include <base/sleep.h>
#include <base/types.h>
#include <Poco/Net/HTTPBasicCredentials.h>
#include <Poco/Net/HTTPClientSession.h>
#include <Poco/Net/HTTPRequest.h>
#include <Poco/Net/HTTPResponse.h>
#include <Poco/URI.h>
#include <Common/RemoteHostFilter.h>
#include <Common/config_version.h>

#include <chrono>
#include <condition_variable>
#include <filesystem>
#include <mutex>
#include <optional>

namespace DB
{

class HTTPHeaderFilter;

/// Identifies an exception produced by stopping one HTTP request after its owner was cancelled.
/// This marker belongs to the request, not to every reader sharing its Cancellation.
class ReadInterruptedException final : public Exception
{
public:
    explicit ReadInterruptedException(std::exception_ptr original_exception_ = nullptr);

    /// Without these overrides `copyMutableException` slices the exception back to a plain
    /// `Exception` (it rethrows through the virtual `Poco::Exception::rethrow`), and the callers
    /// which recognize the interruption by its type, such as `StorageURLSource::generate`, stop
    /// recognizing it. That happens on every path which hands an exception over between threads,
    /// e.g. the background reads of the native `Parquet` reader.
    ReadInterruptedException * clone() const override { return new ReadInterruptedException(*this); }
    void rethrow() const override { throw *this; } /// NOLINT(bugprone-exception-copy-constructor-throws,cert-err60-cpp)

private:
    const char * name() const noexcept override { return "DB::ReadInterruptedException"; }
    const char * className() const noexcept override { return "DB::ReadInterruptedException"; }

    std::exception_ptr original_exception;
};

class ReadWriteBufferFromHTTP : public SeekableReadBuffer, public WithFileName, public WithFileSize, public IReadBufferMetadataProvider
{
    friend class BuilderRWBufferFromHTTP;
public:
    /// Information from HTTP response header.
    struct HTTPFileInfo
    {
        // nullopt if the server doesn't report it.
        std::optional<size_t> file_size;
        std::optional<time_t> last_modified;
        /// The `Date` of the response: the time by the clock of the server that reported `last_modified`.
        std::optional<time_t> response_date;
        bool seekable = false;
    };

    using OutStreamCallback = std::function<void(WriteBuffer &)>;
    using NextCallback = std::function<void(size_t)>;
    using RedirectCallback = std::function<void(const Poco::URI &, const Poco::URI &)>;

    /** A one-shot flag which the code that reads from the buffer sets when it does not need the data
      * anymore, for example when the query pipeline it reads for is being torn down. The buffer only
      * uses it to stop retrying: unlike a predicate it can be waited on, which makes the backoff
      * between the retry attempts interruptible, so a cancellation does not have to be waited out.
      */
    class Cancellation
    {
    public:
        /// Called from a cancellation handler, which is not allowed to throw. `softly` means the
        /// cancellation is one after which the query must still succeed with what it has already
        /// read (see StorageURLSource::cancel): the code in between the requests may then report
        /// the interruption with a cancellation error of its own, which the owner of this flag
        /// discards. After a hard teardown - the query is killed, the pipeline has already failed
        /// elsewhere, or the client has disconnected - a synthesized error could mask the failure
        /// that really happened, so nothing is allowed to invent one, see
        /// StorageURLSource::getFirstAvailableURIAndReadBuffer.
        void cancel(bool softly) noexcept
        {
            {
                std::lock_guard lock(mutex);
                /// A hard cancellation is final even after a soft one: ExecutingGraph::cancel
                /// upgrades PartialResult to the reason of a later hard cancellation and delivers
                /// the upgrade here, after which the query fails and nothing may report the
                /// interruption as a cancellation anymore. The opposite downgrade does not exist,
                /// so the read stays soft only while every reason so far has been soft.
                cancelled_softly = cancelled ? (cancelled_softly && softly) : softly;
                cancelled = true;
            }
            changed.notify_all();
        }

        /// Returns true if the read has been cancelled, either already or before the time has passed.
        bool waitForCancellation(std::chrono::milliseconds duration)
        {
            std::unique_lock lock(mutex);
            return changed.wait_for(lock, duration, [this] { return cancelled; });
        }

        /// A non-blocking check for the code in between the requests, which must not go on making
        /// more of them after the read has been cancelled.
        bool isCancelled()
        {
            std::lock_guard lock(mutex);
            return cancelled;
        }

        /// Whether the read has been cancelled softly, see cancel.
        bool isCancelledSoftly()
        {
            std::lock_guard lock(mutex);
            return cancelled_softly;
        }

    private:
        std::mutex mutex;
        std::condition_variable changed;
        bool cancelled = false;
        bool cancelled_softly = false;
    };

    using CancellationPtr = std::shared_ptr<Cancellation>;

    const Poco::URI & getCurrentURI() const { return current_uri; }

    /// Whether a response was received from another resource than the initial URI (by following a redirect).
    bool wasRedirected() const { return redirects > 0; }

private:
    /// Byte range, including right bound [begin, end].
    struct HTTPRange
    {
        std::optional<size_t> begin;
        std::optional<size_t> end;
    };

    /// The body of the response, which keeps the session it reads from alive.
    using CallResult = std::unique_ptr<HTTPResponseReadBuffer>;

    const HTTPConnectionGroupType connection_group;
    const Poco::URI initial_uri;
    const std::string method;
    const ProxyConfiguration proxy_config;
    const ReadSettings read_settings;
    const ConnectionTimeouts timeouts;

    /// The request ends by it: each try's socket timeouts are capped at the time left, and no try or backoff
    /// starts after it. Not strict against a reply that trickles in: each received byte restarts the receive timeout.
    const std::optional<std::chrono::steady_clock::time_point> deadline;

    const Poco::Net::HTTPBasicCredentials & credentials;
    const RemoteHostFilter * remote_host_filter;
    /// When set, every request checks `headers_to_check` and `credentials` against it: a config reload can change it during a read.
    const HTTPHeaderFilter * http_header_filter;
    HTTPHeaderEntries headers_to_check;

    const size_t buffer_size;
    const size_t max_redirects;
    const bool enable_url_encoding;

    const bool use_external_buffer;
    const bool http_skip_not_found_url;
    /// See `BuilderRWBufferFromHTTP::withoutQueryCancellationCheck`.
    const bool check_query_cancellation;
    /// See `BuilderRWBufferFromHTTP::withReadAsArrives`.
    const bool read_as_arrives;
    bool has_not_found_url = false;

    OutStreamCallback out_stream_callback;
    /// When set, the request body produced by `out_stream_callback` is sent with a fixed
    /// Content-Length instead of chunked transfer encoding. Some HTTP servers (e.g. the
    /// Snowflake Horizon Iceberg REST catalog) reject chunked request bodies.
    std::optional<size_t> out_stream_fixed_content_length;
    RedirectCallback redirect_callback;

    Poco::URI current_uri;
    size_t redirects = 0;
    /// Set when a `303 See Other` redirect has rewritten the request to `GET`: `current_uri` then points to a
    /// resource that has to be requested with `GET` and without the original request body, also on retries.
    bool rewritten_to_get_by_redirect = false;

    std::string content_encoding;
    std::string content_type;
    std::unique_ptr<ReadBuffer> impl;

    std::vector<Poco::Net::HTTPCookie> cookies; // STYLE_CHECK_ALLOW_STD_CONTAINERS

    mutable std::mutex response_headers_mutex;
    /// Set by `initialize`, or by the first response of `readBigAt`, which runs in other threads.
    mutable std::map<String, String> response_headers TSA_GUARDED_BY(response_headers_mutex); // STYLE_CHECK_ALLOW_STD_CONTAINERS

    HTTPHeaderEntries http_header_entries;
    std::function<void(size_t)> next_callback;

    /// If not empty, every response must come from the initial URI without a redirect and carry exactly this `ETag`,
    /// otherwise the read fails with `FILE_CHANGED_DURING_READ`: the bytes are of another generation of the resource
    /// than the one that the caller has seen (and e.g. keys a cache on). An `ETag` identifies a generation only of
    /// one resource, so it cannot validate the bytes of another resource that a redirect leads to.
    String expected_etag;
    std::optional<size_t> expected_range_object_size = std::nullopt;
    bool require_exact_range = false;

    size_t offset_from_begin_pos = 0;
    HTTPRange read_range;
    std::optional<HTTPFileInfo> file_info;

    LoggerPtr log;

    /// Set by the code that reads from this buffer when it does not need the data anymore. Retrying an
    /// HTTP request stops as soon as it is set, see doWithRetries.
    CancellationPtr cancellation;

    bool withPartialContent() const;

    void prepareRequest(Poco::Net::HTTPRequest & request, std::optional<HTTPRange> range, bool with_request_body) const;

    /// `mute_logging` mutes the messages about the final error, which the caller handles; the
    /// retries are logged anyway.
    void doWithRetries(
        std::function<void()> && callable,
        std::function<void()> on_retry = nullptr,
        bool mute_logging = false,
        bool stop_before_first_attempt_when_cancelled = true) const;

    /// Waits before the next retry attempt. Returns true if the read has been cancelled while waiting.
    bool waitBeforeRetry(size_t milliseconds) const;

    /// `timeouts` capped at the time left before `deadline`.
    [[nodiscard]] ConnectionTimeouts getTimeoutsForTry() const;

    [[noreturn]] static void throwDeadlineExceeded(const Poco::URI & uri, const String & error_message);

    /// Throws `ReadInterruptedException` for a read that is cancelled or whose query reached its soft time limit; the
    /// deadline exits call it first.
    static void throwIfInterrupted(const CancellationPtr & cancellation, std::exception_ptr exception, bool check_query_cancellation);

    /// Returns false if nothing has arrived in time. Throws like `throwIfInterrupted` during the wait.
    bool waitForData(ReadBuffer & body, size_t timeout_microseconds) const;

    /// Whether the code that reads from this buffer has cancelled the read, see doWithRetries.
    bool isReadCancelled() const;

    /// For the catch blocks of the helpers which treat the failure of a metadata request as an
    /// answer: rethrows the exception being handled when it is the interruption of a request the
    /// cancellation has abandoned - nothing may go on requesting after it. Must be called from a
    /// catch block.
    void rethrowIfReadInterrupted() const;

    CallResult callImpl(
        Poco::Net::HTTPResponse & response,
        const std::string & method_,
        const std::optional<HTTPRange> & range,
        bool allow_redirects,
        bool with_request_body = true) const;

    CallResult callWithRedirects(
        Poco::Net::HTTPResponse & response,
        const String & method_,
        const std::optional<HTTPRange> & range);

    [[nodiscard]] std::unique_ptr<ReadBuffer> initialize();

    std::optional<size_t> tryGetFileSize() override;

    bool supportsReadAt() override;

    bool checkIfActuallySeekable() override;

    String getFileName() const override;

    void getHeadResponse(Poco::Net::HTTPResponse & response);

    void setupExternalBuffer();

    size_t getOffset() const;

    // If true, if we destroy impl now, no work was wasted. Just for metrics.
    bool atEndOfRequestedRangeGuess();

    ReadWriteBufferFromHTTP(
        const HTTPConnectionGroupType & connection_group_,
        const Poco::URI & uri_,
        const std::string & method_,
        ProxyConfiguration proxy_config_,
        ReadSettings read_settings_,
        ConnectionTimeouts timeouts_,
        std::optional<std::chrono::steady_clock::time_point> deadline_,
        const Poco::Net::HTTPBasicCredentials & credentials_,
        const RemoteHostFilter * remote_host_filter_,
        const HTTPHeaderFilter * http_header_filter_,
        size_t buffer_size_,
        size_t max_redirects_,
        bool enable_url_encoding_,
        OutStreamCallback out_stream_callback_,
        CancellationPtr cancellation_,
        std::optional<size_t> out_stream_fixed_content_length_,
        bool use_external_buffer_,
        bool http_skip_not_found_url_,
        HTTPHeaderEntries http_header_entries_,
        RedirectCallback redirect_callback_,
        bool delay_initialization,
        bool check_query_cancellation_,
        std::optional<HTTPFileInfo> file_info_,
        String expected_etag_,
        bool read_as_arrives_);

public:
    bool nextImpl() override;

    /// Throws `ReadInterruptedException` if the read is cancelled during the wait.
    bool poll(size_t timeout_microseconds) override;

    /// Validate `Content-Range` on every `206` response, including retries. A server may ignore a range
    /// starting at zero unless the caller requires exactly the requested bytes.
    void setExpectedRangeObjectSize(size_t size, bool require_exact_range_)
    {
        expected_range_object_size = size;
        require_exact_range = require_exact_range_;
    }

    size_t readBigAt(char * to, size_t n, size_t offset, const std::function<bool(size_t)> & progress_callback) const override;

    off_t seek(off_t offset_, int whence) override;

    void setReadUntilPosition(size_t until) override;

    void setReadUntilEnd() override;

    bool supportsRightBoundedReads() const override;

    off_t getPosition() override;

    std::string getResponseCookie(const std::string & name, const std::string & def) const;

    /// Set function to call on each nextImpl, useful when you need to track
    /// progress.
    /// NOTE: parameter on each call is not incremental -- it's all bytes count
    /// passed through the buffer
    void setNextCallback(NextCallback next_callback_);

    const std::string & getCompressionMethod() const;

    /// The `Content-Type` of the response. Empty until the response is received.
    const std::string & getContentType() const { return content_type; }

    std::optional<time_t> tryGetLastModificationTime();

    /// The `Date` of the response which the file metadata came from, if the metadata is already known.
    /// Does not send any request.
    std::optional<time_t> tryGetResponseDateOfFileInfo() const { return file_info ? file_info->response_date : std::nullopt; }

    bool hasNotFoundURL() const { return has_not_found_url; }

    HTTPFileInfo getFileInfo();
    static HTTPFileInfo parseFileInfo(const Poco::Net::HTTPResponse & response, size_t requested_range_begin);

    Map getResponseHeaders() const;
    std::optional<Field> getMetadata(const String & name) const override;
};

using ReadWriteBufferFromHTTPPtr = std::unique_ptr<ReadWriteBufferFromHTTP>;

class BuilderRWBufferFromHTTP
{
    Poco::URI uri;
    std::string method = Poco::Net::HTTPRequest::HTTP_GET;
    HTTPConnectionGroupType connection_group = HTTPConnectionGroupType::HTTP;
    bool bypass_proxy = false;
    ReadSettings read_settings{};
    ConnectionTimeouts timeouts{};
    std::optional<std::chrono::steady_clock::time_point> deadline{};
    const RemoteHostFilter * remote_host_filter = nullptr;
    const HTTPHeaderFilter * http_header_filter = nullptr;
    size_t buffer_size = DBMS_DEFAULT_BUFFER_SIZE;
    size_t max_redirects = 0;
    bool enable_url_encoding = false;
    ReadWriteBufferFromHTTP::OutStreamCallback out_stream_callback = nullptr;
    std::optional<size_t> out_stream_fixed_content_length = std::nullopt;
    ReadWriteBufferFromHTTP::RedirectCallback redirect_callback = nullptr;
    bool use_external_buffer = false;
    bool http_skip_not_found_url = false;
    HTTPHeaderEntries http_header_entries{};
    ReadWriteBufferFromHTTP::CancellationPtr cancellation;
    bool delay_initialization = true;
    String expected_etag;
    bool check_query_cancellation = true;
    bool read_as_arrives = false;

public:
    explicit BuilderRWBufferFromHTTP(const Poco::URI & uri_)
        : uri(uri_)
    {}

/// NOLINTBEGIN(bugprone-macro-parentheses)
#define setterMember(name, member) \
    BuilderRWBufferFromHTTP & name(decltype(BuilderRWBufferFromHTTP::member) arg_##member) \
    { \
        member = std::move(arg_##member); \
        return *this; \
    }

    setterMember(withConnectionGroup, connection_group)
    setterMember(withMethod, method)
    setterMember(withBypassProxy, bypass_proxy)
    setterMember(withSettings, read_settings)
    setterMember(withTimeouts, timeouts)
    setterMember(withDeadline, deadline)
    setterMember(withHostFilter, remote_host_filter)
    setterMember(withHeaderFilter, http_header_filter)
    setterMember(withBufSize, buffer_size)
    setterMember(withRedirects, max_redirects)
    setterMember(withEnableUrlEncoding, enable_url_encoding)
    setterMember(withOutCallback, out_stream_callback)
    setterMember(withOutCallbackFixedContentLength, out_stream_fixed_content_length)
    setterMember(withRedirectCallback, redirect_callback)
    setterMember(withHeaders, http_header_entries)
    setterMember(withCancellation, cancellation)
    /// Each read returns the data that has arrived instead of filling the buffer. An event stream is then not
    /// resumed after a network error in the middle: it has no position to continue from.
    setterMember(withReadAsArrives, read_as_arrives)
    setterMember(withExternalBuf, use_external_buffer)
    setterMember(withDelayInit, delay_initialization)
    setterMember(withSkipNotFound, http_skip_not_found_url)
    setterMember(withExpectedETag, expected_etag)

    /// Sends the request even when the thread's query is killed or past its time limit, which otherwise stops it before it is sent.
    BuilderRWBufferFromHTTP & withoutQueryCancellationCheck()
    {
        check_query_cancellation = false;
        return *this;
    }
#undef setterMember
/// NOLINTEND(bugprone-macro-parentheses)

    /// Authenticate with HTTP Basic credentials (no header is sent when they are empty).
    ReadWriteBufferFromHTTPPtr create(const Poco::Net::HTTPBasicCredentials & credentials_);

    /// Same, with the credentials given as strings (no header is sent when the user is empty).
    ReadWriteBufferFromHTTPPtr createWithBasicCredentials(std::string_view user_, std::string_view password_);

    /// Authenticate with a bearer token (`Authorization: Bearer <token>`; no header when empty).
    ReadWriteBufferFromHTTPPtr createWithBearerToken(std::string_view bearer_token_);

    /// Authenticate with the bearer token when it is non-empty, otherwise with the Basic
    /// credentials: both occupy the `Authorization` header, so a request carries one or the
    /// other, never both.
    ReadWriteBufferFromHTTPPtr createWithBearerToken(
        std::string_view bearer_token_, const Poco::Net::HTTPBasicCredentials & fallback_credentials_);
};

/// Fills `credentials` from the userinfo component of `uri` (e.g. `http://user:pass@host`).
/// Throws if `header_filter` forbids the `Authorization` header, which sends them, and the userinfo has a username.
void setCredentialsFromURL(Poco::Net::HTTPBasicCredentials & credentials, const Poco::URI & uri, const HTTPHeaderFilter & header_filter);

}
