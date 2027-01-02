#include <IO/ReadWriteBufferFromHTTP.h>

#include <IO/HTTPCommon.h>
#include <IO/ReadBufferFromString.h>
#include <IO/ReadHelpers.h>
#include <IO/WriteHelpers.h>
#include <IO/parseHTTPDate.h>
#include <Common/Base64.h>
#include <Common/CurrentThread.h>
#include <Common/FailPoint.h>
#include <Common/HTTPHeaderFilter.h>
#include <Common/NetException.h>
#include <Common/StringUtils.h>
#include <Common/maskURIPassword.h>
#include <Poco/Net/NetException.h>
#include <Common/ProxyConfigurationResolverProvider.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>

#include <charconv>


namespace ProfileEvents
{
    extern const Event ReadBufferSeekCancelConnection;
    extern const Event ReadWriteBufferFromHTTPRequestsSent;
    extern const Event ReadWriteBufferFromHTTPBytes;
}


namespace
{

Poco::URI getUriAfterRedirect(const Poco::URI & prev_uri, Poco::Net::HTTPResponse & response, bool enable_url_encoding)
{
    chassert(DB::isRedirect(response.getStatus()));

    auto location = response.get("Location");
    auto location_uri = Poco::URI(location, enable_url_encoding);
    if (!location_uri.isRelative())
        return location_uri;
    /// Location header contains a relative reference. Resolve it against the
    /// previous URI per RFC 3986: this keeps the query string of the target and
    /// correctly handles both absolute-path ("/data.csv") and relative-path
    /// ("data.csv") references.
    Poco::URI resolved_uri(prev_uri);
    resolved_uri.resolve(location_uri);
    resolved_uri.normalize();
    return resolved_uri;
}

/// A URI that ends up in a log line or an exception message must never carry credentials. Convenience
/// overload for a `Poco::URI`: masks the userinfo and presigned-URL parameters via the shared helper.
std::string maskedURI(const Poco::URI & uri)
{
    std::string masked = uri.toString();
    DB::maskURICredentials(masked);
    return masked;
}
}


namespace DB
{

namespace
{

bool isQueryTimeLimitReached(bool check_query_cancellation)
{
    if (!check_query_cancellation)
        return false;

    CurrentThread::checkIfNotCancelled();

    if (auto query_context = CurrentThread::tryGetQueryContext())
        if (auto query_status = query_context->getProcessListElementSafe())
            return !query_status->checkTimeLimit();

    return false;
}

/// The credentials that `prepareRequest` puts into the headers of a request, see `requestCredentialSecrets`.
Strings headerCredentialSecrets(const HTTPHeaderEntries & entries)
{
    Poco::Net::HTTPRequest request;
    for (const auto & [header, value] : entries)
        request.set(header, String(value));
    return requestCredentialSecrets(request);
}

/// The `<first>` of a `Content-Range` value starting with `bytes <first>-`, `std::nullopt` if it does not start so.
std::optional<size_t> parseContentRangeStart(std::string_view content_range)
{
    constexpr std::string_view unit = "bytes ";
    if (content_range.size() < unit.size() || !equalsCaseInsensitive(content_range.substr(0, unit.size()), unit))
        return std::nullopt;
    content_range.remove_prefix(unit.size());
    size_t first = 0;
    const auto [ptr, ec] = std::from_chars(content_range.data(), content_range.data() + content_range.size(), first);
    if (ec != std::errc() || ptr == content_range.data() + content_range.size() || *ptr != '-')
        return std::nullopt;
    return first;
}

bool matchesContentRange(std::string_view header, size_t begin, size_t end, size_t size)
{
    ReadBufferFromString in(header);
    auto match_number = [&in](size_t expected)
    {
        size_t value = 0;
        return !in.eof() && isNumericASCII(*in.position()) && tryReadIntText(value, in) && value == expected;
    };

    return checkStringCaseInsensitive("bytes ", in)
        && match_number(begin) && checkChar('-', in)
        && match_number(end) && checkChar('/', in)
        && match_number(size) && in.eof();
}

}

namespace ErrorCodes
{
    extern const int TOO_MANY_REDIRECTS;
    extern const int HTTP_RANGE_NOT_SATISFIABLE;
    extern const int BAD_ARGUMENTS;
    extern const int CANNOT_SEEK_THROUGH_FILE;
    extern const int SEEK_POSITION_OUT_OF_BOUND;
    extern const int TIMEOUT_EXCEEDED;
    extern const int QUERY_WAS_CANCELLED;
    extern const int UNEXPECTED_END_OF_FILE;
    extern const int FILE_CHANGED_DURING_READ;
}

ReadInterruptedException::ReadInterruptedException(std::exception_ptr original_exception_)
    : Exception(ErrorCodes::QUERY_WAS_CANCELLED, "The HTTP read was interrupted by cancellation")
    , original_exception(std::move(original_exception_))
{
}

namespace FailPoints
{
    extern const char http_read_buffer_pause_before_metadata_fallback[];
    extern const char storage_url_pause_before_request_attempt[];
    extern const char storage_url_pause_before_retry_attempt[];
}

bool ReadWriteBufferFromHTTP::withPartialContent() const
{
    /**
     * Add range header if we have some passed range
     * or if we want to retry GET request on purpose.
     */
    return read_range.begin || read_range.end || getOffset() > 0;
}

size_t ReadWriteBufferFromHTTP::getOffset() const
{
    return read_range.begin.value_or(0) + offset_from_begin_pos;
}

void ReadWriteBufferFromHTTP::prepareRequest(Poco::Net::HTTPRequest & request, std::optional<HTTPRange> range, bool with_request_body) const
{
    request.setHost(current_uri);

    if (out_stream_callback && with_request_body)
    {
        if (out_stream_fixed_content_length)
            request.setContentLength(static_cast<std::streamsize>(*out_stream_fixed_content_length));
        else
            request.setChunkedTransferEncoding(true);
    }
    else if (request.getMethod() == Poco::Net::HTTPRequest::HTTP_POST)
        request.setContentLength(0);    /// No callback - no body

    for (const auto & [header, value] : http_header_entries)
        request.set(header, String(value));

    if (range)
    {
        String range_header_value;
        if (range->end)
            range_header_value = fmt::format("bytes={}-{}", *range->begin, *range->end);
        else
            range_header_value = fmt::format("bytes={}-", *range->begin);
        request.set("Range", range_header_value);
    }

    if (!credentials.getUsername().empty())
        credentials.authenticate(request);
}

std::optional<size_t> ReadWriteBufferFromHTTP::tryGetFileSize()
{
    if (!file_info)
    {
        try
        {
            file_info = getFileInfo();
        }
        catch (const HTTPException &)
        {
            /// A file without a size is fine, but a request interrupted by a cancellation must not
            /// come out as such a file, see rethrowIfReadInterrupted.
            rethrowIfReadInterrupted();
            return std::nullopt;
        }
        catch (const NetException &)
        {
            rethrowIfReadInterrupted();
            return std::nullopt;
        }
        catch (const Poco::Net::NetException &)
        {
            rethrowIfReadInterrupted();
            return std::nullopt;
        }
        catch (const Poco::IOException &)
        {
            rethrowIfReadInterrupted();
            return std::nullopt;
        }
    }

    return file_info->file_size;
}

bool ReadWriteBufferFromHTTP::supportsReadAt()
{
    if (!file_info)
        file_info = getFileInfo();
    return method == Poco::Net::HTTPRequest::HTTP_GET && file_info->seekable;
}

bool ReadWriteBufferFromHTTP::checkIfActuallySeekable()
{
    if (!file_info)
        file_info = getFileInfo();
    return file_info->seekable;
}

String ReadWriteBufferFromHTTP::getFileName() const
{
    return maskedURI(initial_uri);
}

void ReadWriteBufferFromHTTP::getHeadResponse(Poco::Net::HTTPResponse & response)
{
    doWithRetries(
        [&] ()
        {
            callWithRedirects(response, Poco::Net::HTTPRequest::HTTP_HEAD, {});
        },
        /*on_retry=*/ nullptr,
        /*mute_logging=*/ true);
}

ReadWriteBufferFromHTTP::ReadWriteBufferFromHTTP(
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
    String expected_etag_)
    : SeekableReadBuffer(nullptr, 0)
    , connection_group(connection_group_)
    , initial_uri(uri_)
    , method(!method_.empty() ? method_ : out_stream_callback_ ? Poco::Net::HTTPRequest::HTTP_POST : Poco::Net::HTTPRequest::HTTP_GET)
    , proxy_config(std::move(proxy_config_))
    , read_settings(std::move(read_settings_))
    , timeouts(std::move(timeouts_))
    , deadline(deadline_)
    , credentials(credentials_)
    , remote_host_filter(remote_host_filter_)
    , http_header_filter(http_header_filter_)
    , buffer_size(buffer_size_)
    , max_redirects(max_redirects_)
    , enable_url_encoding(enable_url_encoding_)
    , use_external_buffer(use_external_buffer_)
    , http_skip_not_found_url(http_skip_not_found_url_)
    , check_query_cancellation(check_query_cancellation_)
    , out_stream_callback(std::move(out_stream_callback_))
    , out_stream_fixed_content_length(out_stream_fixed_content_length_)
    , redirect_callback(std::move(redirect_callback_))
    , redirects(0)
    , http_header_entries {std::move(http_header_entries_)}
    , expected_etag(std::move(expected_etag_))
    , file_info(file_info_)
    , log(getLogger("ReadWriteBufferFromHTTP"))
    , cancellation(std::move(cancellation_))
{
    current_uri = initial_uri;

    if (current_uri.getPath().empty())
        current_uri.setPath("/");

    if (read_settings.http_settings.max_tries <= 0 || read_settings.http_settings.retry_initial_backoff_ms <= 0
        || read_settings.http_settings.retry_initial_backoff_ms >= read_settings.http_settings.retry_max_backoff_ms)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Invalid setting for http backoff, "
            "must be http_max_tries >= 1 (current is {}) and "
            "0 < http_retry_initial_backoff_ms < http_retry_max_backoff_ms (now 0 < {} < {})",
            read_settings.http_settings.max_tries,
            read_settings.http_settings.retry_initial_backoff_ms,
            read_settings.http_settings.retry_max_backoff_ms);

    /// The default User-Agent below is not user input and is not checked.
    if (http_header_filter)
        headers_to_check = http_header_entries;

    // Configure User-Agent if it not already set.
    const std::string user_agent = "User-Agent";
    auto iter = std::find_if(http_header_entries.begin(), http_header_entries.end(),
        [&user_agent] (const HTTPHeaderEntry & entry) { return entry.name == user_agent; });

    if (iter == http_header_entries.end())
    {
        http_header_entries.emplace_back(user_agent, fmt::format("ClickHouse/{}{}", VERSION_STRING, VERSION_OFFICIAL));
    }

    if (!delay_initialization && use_external_buffer)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "Invalid setting for ReadWriteBufferFromHTTP "
            "delay_initialization is false and use_external_buffer it true.");

    if (!delay_initialization)
    {
        next();
    }
}

ReadWriteBufferFromHTTP::CallResult ReadWriteBufferFromHTTP::callImpl(
    Poco::Net::HTTPResponse & response,
    const std::string & method_,
    const std::optional<HTTPRange> & range,
    bool allow_redirects,
    bool with_request_body) const
{
    if (remote_host_filter)
        remote_host_filter->checkURL(current_uri);

    Poco::Net::HTTPRequest request(method_, current_uri.getPathAndQuery(), Poco::Net::HTTPRequest::HTTP_1_1);
    prepareRequest(request, range, with_request_body);

    auto session = makeHTTPSession(
        connection_group, current_uri, getTimeoutsForTry(), proxy_config, /*connect_time=*/ nullptr, HTTPConnectionTransport::FiberUnaware, deadline);
    /// Connecting and sending use up some of the time.
    if (deadline)
        setTimeouts(*session, getTimeoutsForTry());

    if (http_header_filter)
    {
        try
        {
            http_header_filter->checkHeaders(headers_to_check);
            http_header_filter->checkBasicCredentials(credentials);
        }
        catch (...)
        {
            /// The pool must not keep an open connection that has not sent a request: the server may wait for it.
            session->reset();
            throw;
        }
    }

    ProfileEvents::increment(ProfileEvents::ReadWriteBufferFromHTTPRequestsSent);

    /// Without these limits, the response header gets the small defaults of `Poco`, for example 8 KiB for a field value.
    const auto & http_settings = read_settings.http_settings;
    auto to_limit = [](size_t value) { return static_cast<int>(std::min<size_t>(value, std::numeric_limits<int>::max())); };
    const Poco::Net::HTTPHeaderLimits response_header_limits{
        .fields = to_limit(http_settings.max_fields),
        .name_length = to_limit(http_settings.max_field_name_size),
        .value_length = to_limit(http_settings.max_field_value_size)};

    auto body_out = sendHTTPRequest(*session, request, buffer_size, nullptr, nullptr, response_header_limits);
    if (out_stream_callback && with_request_body)
        out_stream_callback(*body_out);
    body_out->finalize();

    if (deadline)
        setTimeouts(*session, getTimeoutsForTry());

    /// In the external buffer mode the caller hands its own memory to every read, so the body
    /// buffer needs none of its own.
    auto response_body = receiveHTTPResponse(session, response, use_external_buffer ? 0 : buffer_size);

    assertResponseIsOk(current_uri.toString(), response, *response_body, allow_redirects, requestCredentialSecrets(request));

    /// Each request (a retry, a seek, `readBigAt`) can get another generation of the resource. A response without
    /// an `ETag` cannot be checked, so it fails as well.
    if (!expected_etag.empty() && !isRedirect(response.getStatus()))
    {
        if (redirects > 0)
            throw Exception(
                ErrorCodes::FILE_CHANGED_DURING_READ,
                "The resource {} was changed during the read (it is redirected to {}, expected ETag {}); retry the query",
                maskedURI(initial_uri), maskedURI(current_uri), expected_etag);

        const String response_etag = response.get("ETag", "");
        if (response_etag != expected_etag)
            throw Exception(
                ErrorCodes::FILE_CHANGED_DURING_READ,
                "The resource {} was changed during the read (expected ETag {}, the response has ETag {}); retry the query",
                maskedURI(current_uri), expected_etag, response_etag.empty() ? "<none>" : response_etag);
    }

    return response_body;
}

ReadWriteBufferFromHTTP::CallResult ReadWriteBufferFromHTTP::callWithRedirects(
    Poco::Net::HTTPResponse & response, const String & method_, const std::optional<HTTPRange> & range)
{
    /// A `303 See Other` redirect changes the method of the follow-up request to `GET` and drops the
    /// request body (RFC 9110, 15.4.4), so the method and the body cannot simply be replayed on every hop.
    /// The rewrite is sticky across retries: `current_uri` may already be the target of a `303` from a
    /// previous attempt, and that target expects `GET`. A `HEAD` probe keeps its method in any case.
    const bool is_head_request = method_ == Poco::Net::HTTPRequest::HTTP_HEAD;
    String effective_method = rewritten_to_get_by_redirect && !is_head_request ? Poco::Net::HTTPRequest::HTTP_GET : method_;
    bool with_request_body = !(rewritten_to_get_by_redirect && !is_head_request);

    auto result = callImpl(response, effective_method, range, true, with_request_body);

    while (isRedirect(response.getStatus()))
    {
        Poco::URI uri_redirect = getUriAfterRedirect(current_uri, response, enable_url_encoding);
        ++redirects;
        if (redirects > max_redirects)
            throw Exception(
                ErrorCodes::TOO_MANY_REDIRECTS,
                "Too many redirects while trying to access {}."
                " You can {} redirects by changing the setting 'max_http_get_redirects'."
                " Example: `SET max_http_get_redirects = 10`."
                " Redirects are restricted to prevent possible attack when a malicious server redirects to an internal resource, bypassing the authentication or firewall.",
                maskedURI(initial_uri), max_redirects ? "increase the allowed maximum number of" : "allow");

        if (redirect_callback)
            redirect_callback(current_uri, uri_redirect);

        if (response.getStatus() == Poco::Net::HTTPResponse::HTTP_SEE_OTHER && !is_head_request)
        {
            effective_method = Poco::Net::HTTPRequest::HTTP_GET;
            with_request_body = false;
            rewritten_to_get_by_redirect = true;
        }

        current_uri = uri_redirect;
        result = callImpl(response, effective_method, range, true, with_request_body);
    }

    return result;
}


void ReadWriteBufferFromHTTP::doWithRetries(std::function<void()> && callable,
                                            std::function<void()> on_retry,
                                            bool mute_logging,
                                            bool stop_before_first_attempt_when_cancelled) const
{
    [[maybe_unused]] auto milliseconds_to_wait = read_settings.http_settings.retry_initial_backoff_ms;

    bool is_retriable = true;
    std::exception_ptr exception = nullptr;
    String error_message;

    auto throw_deadline_exceeded = [&]
    {
        throwIfInterrupted(cancellation, exception, check_query_cancellation);
        throwDeadlineExceeded(initial_uri, error_message);
    };

    for (size_t attempt = 1; attempt <= read_settings.http_settings.max_tries; ++attempt)
    {
        [[maybe_unused]] bool last_attempt = attempt + 1 > read_settings.http_settings.max_tries;

        /// The callers cannot protect the interval after their last cancellation check and before
        /// this attempt starts. Do not issue a request after cancellation in that interval. A
        /// caller which continues an already-open response can opt out: consuming its buffered
        /// data does not issue a request, and it may reveal an error that must not be masked by a
        /// soft cancellation.
        FailPointInjection::pauseFailPoint(FailPoints::storage_url_pause_before_request_attempt);
        const bool soft_time_limit_reached = isQueryTimeLimitReached(check_query_cancellation) && cancellation;
        if (soft_time_limit_reached && cancellation)
            cancellation->cancel(true);

        if ((soft_time_limit_reached || isReadCancelled()) && (stop_before_first_attempt_when_cancelled || exception))
            throw ReadInterruptedException(exception);

        /// `waitBeforeRetry` also cannot protect the interval after it returns and before a retry
        /// starts. Keep a dedicated failpoint for the retry regression test.
        if (attempt > 1)
        {
            FailPointInjection::pauseFailPoint(FailPoints::storage_url_pause_before_retry_attempt);
            const bool retry_soft_time_limit_reached = isQueryTimeLimitReached(check_query_cancellation) && cancellation;
            if (retry_soft_time_limit_reached && cancellation)
                cancellation->cancel(true);

            if (retry_soft_time_limit_reached || isReadCancelled())
                throw ReadInterruptedException(exception);
        }

        if (deadline && std::chrono::steady_clock::now() >= *deadline)
            throw_deadline_exceeded();

        try
        {
            callable();
            return;
        }
        catch (Poco::Net::MalformedMessageException & e)
        {
            /// The server has sent a response that violates the protocol, e.g. a bare CR inside a
            /// header field. It will send the same response again. A response cut short is
            /// `MessageException` and is retried. A header that exceeds a limit is reported as
            /// `LIMIT_EXCEEDED` by `receiveHTTPResponse` and is not retried either.
            is_retriable = false;

            error_message = e.displayText();
            exception = std::current_exception();
        }
        catch (Poco::Net::NetException & e)
        {
            error_message = e.displayText();
            exception = std::current_exception();
        }
        catch (NetException & e)
        {
            error_message = e.displayText();
            exception = std::current_exception();
        }
        catch (HTTPException & e)
        {
            if (!isRetriableHTTPError(e.getHTTPStatus()))
                is_retriable = false;

            error_message = e.displayText();
            exception = std::current_exception();
        }
        catch (Exception & e)
        {
            is_retriable = false;

            error_message = e.displayText();
            exception = std::current_exception();
        }
        catch (Poco::SyntaxException & e)
        {
            /// E.g. a status code that is not a number, or a malformed redirect location.
            is_retriable = false;

            error_message = e.displayText();
            exception = std::current_exception();
        }
        catch (Poco::Exception & e)
        {
            if (e.code() == POCO_EMFILE)
                is_retriable = false;

            error_message = e.displayText();
            exception = std::current_exception();
        }

        chassert(exception);

        const bool no_time_for_retry
            = deadline && std::chrono::steady_clock::now() + std::chrono::milliseconds(milliseconds_to_wait) >= *deadline;

        if (last_attempt || !is_retriable || no_time_for_retry)
        {
            if (!mute_logging)
                LOG_DEBUG(log,
                          "Failed to make request to '{}'{}. "
                          "Error: '{}'. "
                          "Failed at try {}/{}.",
                          maskedURI(initial_uri), current_uri.toString() == initial_uri.toString() ? String() : fmt::format(" redirect to '{}'", maskedURI(current_uri)),
                          error_message,
                          attempt, read_settings.http_settings.max_tries);

            /// The same exit as on the retry path below, for the attempt after which there is nothing
            /// left to retry: a query killed or timed out while the last attempt was in flight is
            /// reported as a cancellation instead of the network error we happen to have at hand.
            /// Without it the callers which treat a failed request as an answer - the fallback of
            /// getFileInfo for the servers without HEAD support, tryGetFileSize,
            /// tryGetLastModificationTime, the probing of the next failover option in
            /// StorageURLSource::getFirstAvailableURIAndReadBuffer - would go on working for a query
            /// that is already gone.
            /// The cancellation flag, on the other hand, deliberately does not change this exit: the
            /// error of the attempt that really failed is the only reason we have, it is what the
            /// caller would get with no cancellation at all, and a reader which must still succeed
            /// discards it, see StorageURLSource::generate. Replacing it with a synthesized
            /// cancellation error could mask the failure that tore the pipeline down. Marking the
            /// error lets that reader tell it from a failure the cancellation has nothing to do
            /// with, which it must not discard.
            const bool final_attempt_soft_time_limit_reached = isQueryTimeLimitReached(check_query_cancellation) && cancellation;
            if (final_attempt_soft_time_limit_reached && cancellation)
                cancellation->cancel(true);

            if (final_attempt_soft_time_limit_reached || isReadCancelled())
                throw ReadInterruptedException(exception);

            if (is_retriable && no_time_for_retry)
                throwDeadlineExceeded(initial_uri, error_message);

            std::rethrow_exception(exception);
        }
        else
        {
            if (on_retry)
                on_retry();

            /// `on_retry` can block: dropping a chunked response reads the next chunk header.
            if (deadline && std::chrono::steady_clock::now() + std::chrono::milliseconds(milliseconds_to_wait) >= *deadline)
                throw_deadline_exceeded();

            /// The retries are logged even for a request whose final error is muted: they can take
            /// minutes, and the user must see what the query is waiting for.
            LOG_TRACE(log,
                     "Failed to make request to '{}'{}. "
                     "Error: {}. "
                     "Failed at try {}/{}. "
                     "Will retry with current backoff wait is {}/{} ms.",
                     maskedURI(initial_uri), current_uri.toString() == initial_uri.toString() ? String() : fmt::format(" redirect to '{}'", maskedURI(current_uri)),
                     error_message,
                     attempt, read_settings.http_settings.max_tries,
                     milliseconds_to_wait, read_settings.http_settings.retry_max_backoff_ms);

            const bool cancelled = waitBeforeRetry(milliseconds_to_wait);
            milliseconds_to_wait = std::min(milliseconds_to_wait * 2, read_settings.http_settings.retry_max_backoff_ms);

            /// One exit for all the attempts: a killed or timed out query is reported as a cancellation
            /// instead of the network error we happen to have at hand, the same way as it is done for S3.
            const bool retry_wait_soft_time_limit_reached = isQueryTimeLimitReached(check_query_cancellation) && cancellation;
            if (retry_wait_soft_time_limit_reached && cancellation)
                cancellation->cancel(true);

            if (cancelled || retry_wait_soft_time_limit_reached)
            {
                /// The read was cancelled for another reason: the pipeline is being torn down because
                /// something else in the query has already failed, the client has disconnected, or the
                /// query gave up on further data (a soft timeout with the `break` overflow mode, or a
                /// consumer that has enough data). There is nothing to gain from the remaining
                /// attempts, so report the error of the last one - it is the only reason we have, and
                /// it is what the caller would get after the attempts were exhausted anyway. Mark it,
                /// so that the reader which discards the errors of the read it has cancelled can tell
                /// this one from a failure the cancellation has nothing to do with, see
                /// StorageURLSource::generate.
                /// Do not leave this loop silently: the callers rely on getting either their data or an
                /// exception, and treat a normal return as a success.
                if (!mute_logging)
                    LOG_DEBUG(log,
                              "Stopped retrying the request to '{}'{} at try {}/{}, because the read was cancelled. "
                              "Error: '{}'.",
                              maskedURI(initial_uri), current_uri.toString() == initial_uri.toString() ? String() : fmt::format(" redirect to '{}'", maskedURI(current_uri)),
                              attempt, read_settings.http_settings.max_tries,
                              error_message);

                throw ReadInterruptedException(exception);
            }
        }
    }
}


ConnectionTimeouts ReadWriteBufferFromHTTP::getTimeoutsForTry() const
{
    if (!deadline)
        return timeouts;

    if (std::chrono::steady_clock::now() >= *deadline)
        throwDeadlineExceeded(initial_uri, {});

    return timeouts.getCappedAt(*deadline);
}


void ReadWriteBufferFromHTTP::throwDeadlineExceeded(const Poco::URI & uri, const String & error_message)
{
    throw Exception(
        ErrorCodes::TIMEOUT_EXCEEDED,
        "Request to '{}' did not complete by its deadline{}",
        maskedURI(uri),
        error_message.empty() ? String() : fmt::format(". Last error: {}", error_message));
}


void ReadWriteBufferFromHTTP::throwIfInterrupted(
    const CancellationPtr & cancellation, std::exception_ptr exception, bool check_query_cancellation)
{
    const bool soft_time_limit_reached = isQueryTimeLimitReached(check_query_cancellation) && cancellation;
    if (soft_time_limit_reached)
        cancellation->cancel(true);

    if (soft_time_limit_reached || (cancellation && cancellation->isCancelled()))
        throw ReadInterruptedException(std::move(exception));
}


bool ReadWriteBufferFromHTTP::isReadCancelled() const
{
    return cancellation && cancellation->isCancelled();
}


/// The fallbacks of tryGetFileSize, tryGetLastModificationTime and getFileInfo treat the failure
/// of their metadata request as an answer: the file simply comes out as one without the metadata.
/// A request interrupted by a cancellation must not come out that way - the caller would go on
/// requesting the data no one needs - so its error is rethrown. The interruption is identified by
/// the request-local exception doWithRetries throws, not by the cancellation flag itself: an error
/// the cancellation had nothing to do with - one that had already happened when the cancellation
/// arrived - stays swallowed no matter how the delivery of the cancellation races with the
/// unwinding, so a soft cancellation cannot turn a failure the fallback would have swallowed into
/// a failure of the query, see StorageURLSource::generate.
void ReadWriteBufferFromHTTP::rethrowIfReadInterrupted() const
{
    /// Holds the thread right before the check, so that a test can deliver a cancellation to a
    /// request which had already failed on its own.
    FailPointInjection::pauseFailPoint(FailPoints::http_read_buffer_pause_before_metadata_fallback);

    try
    {
        throw;
    }
    catch (const ReadInterruptedException &)
    {
        throw;
    }
    catch (...)
    {
        // Ok: only `ReadInterruptedException` needs to escape this metadata fallback.
        return;
    }
}


bool ReadWriteBufferFromHTTP::waitBeforeRetry(size_t milliseconds) const
{
    constexpr size_t cancellation_check_interval_ms = 100;

    if (cancellation)
    {
        /// The owner's `cancel` wakes this wait for every cancellation which reaches the
        /// processors. A soft time limit with the `break` overflow mode does not always reach
        /// them: it is noticed by the executor's `checkTimeLimitSoft` polls, which happen between
        /// the execution steps, so when the only executor thread is the one sleeping right here -
        /// a single-source query under `PullingPipelineExecutor` or `CompletedPipelineExecutor` -
        /// no one notices the timeout while this wait lasts (`CancellationChecker` only cancels
        /// the query for the `throw` overflow mode). Poll the time limit as well, on the same
        /// grid as the token-less wait below, and latch it into the flag, so the deadline is not
        /// missed by the remainder of the backoff.
        while (true)
        {
            const auto interval = std::min(milliseconds, cancellation_check_interval_ms);
            if (cancellation->waitForCancellation(std::chrono::milliseconds(interval)))
                return true;
            milliseconds -= interval;

            /// Throws for `KILL QUERY` and for a time limit with the `throw` overflow mode.
            if (isQueryTimeLimitReached(check_query_cancellation))
            {
                cancellation->cancel(/*softly=*/ true);
                return true;
            }

            if (!milliseconds)
                return false;
        }
    }

    /// Bare HTTP readers have no owner cancellation token, but they can still be executing in a
    /// query. Check for hard query cancellation so `KILL QUERY` and a throwing time limit do not
    /// wait out a long backoff. A soft timeout belongs to the reader's owner, which is the only
    /// component that knows whether returning a partial result is safe.
    while (milliseconds)
    {
        const auto interval = std::min(milliseconds, cancellation_check_interval_ms);
        sleepForMilliseconds(interval);
        milliseconds -= interval;

        /// Throws for `KILL QUERY` and for a time limit with the `throw` overflow mode. Its `false`
        /// answer - a soft timeout with the `break` overflow mode - is deliberately ignored: with no
        /// cancellation token there is no owner to decide whether a partial result is safe here.
        std::ignore = isQueryTimeLimitReached(check_query_cancellation);
    }

    return false;
}


std::unique_ptr<ReadBuffer> ReadWriteBufferFromHTTP::initialize()
{
    Poco::Net::HTTPResponse response;

    std::optional<HTTPRange> range;
    if (withPartialContent())
        range = HTTPRange{getOffset(), read_range.end};

    auto result = callWithRedirects(response, method, range);

    /// Some servers ignore `Range` and return `200 OK`. Unless the caller requires an exact range, this is
    /// safe at offset zero. At any other offset we would have to download and discard all preceding bytes.
    const bool partial = response.getStatus() == Poco::Net::HTTPResponse::HTTP_PARTIAL_CONTENT;
    if (expected_range_object_size && (partial || (range && require_exact_range)))
    {
        /// Without a `Range` request, a `206` response must cover the entire object.
        const auto size = *expected_range_object_size;
        const auto begin = getOffset();
        if (begin >= size)
            throw Exception(ErrorCodes::HTTP_RANGE_NOT_SATISFIABLE, "Range starts at {} outside an object of size {}", begin, size);

        /// Both open-ended requests and ranges extending past EOF end at the last byte of the object.
        const auto end = std::min(read_range.end.value_or(size - 1), size - 1);
        const bool valid_partial = partial && matchesContentRange(response.get("Content-Range", ""), begin, end, size);
        const bool valid_whole = response.getStatus() == Poco::Net::HTTPResponse::HTTP_OK
            && begin == 0 && end == size - 1 && response.hasContentLength() && std::cmp_equal(response.getContentLength64(), size);
        if (!valid_partial && !valid_whole)
            throw Exception(
                ErrorCodes::HTTP_RANGE_NOT_SATISFIABLE,
                "Object response does not match the requested range bytes {}-{}/{}", begin, end, size);
    }
    else if (range && !partial)
    {
        if (getOffset() != 0)
        {
            /// Retry 200 OK
            if (response.getStatus() == Poco::Net::HTTPResponse::HTTPStatus::HTTP_OK)
            {
                String explanation = fmt::format(
                    "Cannot read with range: [{}, {}] (response status: {}, reason: {}), will retry",
                    getOffset(), read_range.end ? toString(*read_range.end) : "-",
                    toString(response.getStatus()), response.getReason());

                /// it is retriable error
                throw HTTPException(
                    ErrorCodes::HTTP_RANGE_NOT_SATISFIABLE,
                    current_uri.toString(),
                    Poco::Net::HTTPResponse::HTTP_REQUESTED_RANGE_NOT_SATISFIABLE,
                    response.getReason(),
                    explanation,
                    headerCredentialSecrets(http_header_entries));
            }
            throw Exception(
                ErrorCodes::HTTP_RANGE_NOT_SATISFIABLE,
                "Cannot read with range: [{}, {}] (response status: {}, reason: {})",
                getOffset(),
                read_range.end ? toString(*read_range.end) : "-",
                toString(response.getStatus()),
                scrubRequestCredentials(response.getReason(), current_uri.toString(), headerCredentialSecrets(http_header_entries)));
        }
        if (read_range.end)
        {
            /// We could have range.begin == 0 and range.end != 0 in case of DiskWeb and failing to read with partial content
            /// will affect only performance, so a warning is enough.
            LOG_WARNING(log, "Unable to read with range header: [{}, {}]", read_range.begin.value_or(0), *read_range.end);
        }
    }

    response.getCookies(cookies);
    {
        std::lock_guard lock(response_headers_mutex);
        response.getHeaders(response_headers);
    }
    content_encoding = response.get("Content-Encoding", "");

    // Remember file size. It'll be used to report eof in next nextImpl() call.
    if (!read_range.end && response.hasContentLength())
        file_info = parseFileInfo(response, range.has_value() ? getOffset() : 0);

    return result;
}

bool ReadWriteBufferFromHTTP::nextImpl()
{
    if (next_callback)
        next_callback(count());

    bool next_result = false;

    doWithRetries(
        /*callable=*/ [&] ()
        {
            if (!impl)
            {
                try
                {
                    impl = initialize();
                }
                catch (HTTPException & e)
                {
                    if (http_skip_not_found_url && e.getHTTPStatus() == Poco::Net::HTTPResponse::HTTPStatus::HTTP_NOT_FOUND)
                    {
                        next_result = false;
                        has_not_found_url = true;
                        return;
                    }

                    throw;
                }

                if (use_external_buffer)
                {
                    impl->set(internal_buffer.begin(), internal_buffer.size());
                }
                else
                {
                    setWorkingBuffer(impl->buffer(), impl->offset());
                }
            }

            if (use_external_buffer)
            {
                impl->set(internal_buffer.begin(), internal_buffer.size());
            }
            else
            {
                impl->position() = position();
            }

            next_result = impl->next();

            setWorkingBuffer(impl->buffer(), impl->offset());

            offset_from_begin_pos += working_buffer.size();

            ProfileEvents::increment(ProfileEvents::ReadWriteBufferFromHTTPBytes, working_buffer.size());
        },
        /*on_retry=*/ [&] ()
        {
            impl.reset();
        },
        false,
        !impl);

    return next_result;
}

size_t ReadWriteBufferFromHTTP::readBigAt(char * to, size_t n, size_t offset, const std::function<bool(size_t)> & progress_callback) const
{
    /// Caller must have checked supportsReadAt().
    /// This ensures we've sent at least one HTTP request and populated current_uri.
    chassert(file_info && file_info->seekable);

    size_t initial_n = n;
    size_t total_bytes_copied = 0;
    size_t bytes_copied = 0;
    bool is_canceled = false;
    const size_t file_size = *file_info->file_size;

    /// The callback counts from the beginning of `to`, while every response is copied from the current position.
    std::function<bool(size_t)> progress;
    if (progress_callback)
        progress = [&](size_t copied_from_response)
        {
            if (progress_callback(total_bytes_copied + copied_from_response))
                is_canceled = true;
            return is_canceled;
        };

    /// A 206 response may carry only a part of the requested range (RFC 9110, 15.3.7).
    while (n > 0 && !is_canceled && offset < file_size)
    {
        doWithRetries(
            /*callable=*/ [&] ()
            {
                auto range = HTTPRange{offset, offset + n - 1};

                Poco::Net::HTTPResponse response;
                auto result = callImpl(response, method, range, false);

                if (response.getStatus() != Poco::Net::HTTPResponse::HTTPStatus::HTTP_PARTIAL_CONTENT &&
                    (offset != 0 || offset + n < file_size))
                {
                    String explanation = fmt::format(
                        "When reading with readBigAt {}. "
                        "Cannot read with range: [{}, {}] (response status: {}, reason: {}), will retry",
                        maskedURI(initial_uri),
                        *range.begin, *range.end,
                        toString(response.getStatus()), response.getReason());

                    throw HTTPException(
                        ErrorCodes::HTTP_RANGE_NOT_SATISFIABLE,
                        current_uri.toString(),
                        Poco::Net::HTTPResponse::HTTP_REQUESTED_RANGE_NOT_SATISFIABLE,
                        response.getReason(),
                        explanation,
                        headerCredentialSecrets(http_header_entries));
                }

                const bool partial = response.getStatus() == Poco::Net::HTTPResponse::HTTPStatus::HTTP_PARTIAL_CONTENT;
                if (partial)
                {
                    const String content_range = response.get("Content-Range", "");
                    if (parseContentRangeStart(content_range) != offset)
                        throw Exception(
                            ErrorCodes::HTTP_RANGE_NOT_SATISFIABLE,
                            "When reading with readBigAt {}. The server returned the range '{}' instead of one starting at {}",
                            maskedURI(initial_uri),
                            scrubRequestCredentials(content_range, current_uri.toString(), headerCredentialSecrets(http_header_entries)),
                            offset);
                }

                {
                    std::lock_guard lock(response_headers_mutex);
                    if (response_headers.empty())
                        response.getHeaders(response_headers);
                }

                copyFromReadBufferWithProgressCallback(*result, to, n, progress, &bytes_copied, &is_canceled);

                ProfileEvents::increment(ProfileEvents::ReadWriteBufferFromHTTPBytes, bytes_copied);

                const size_t bytes_before_eof = std::min(n, file_size - offset);
                if (bytes_copied < bytes_before_eof && !is_canceled)
                {
                    if (!partial)
                        throw Exception(
                            ErrorCodes::UNEXPECTED_END_OF_FILE,
                            "When reading with readBigAt {}. The server returned the whole file with {} bytes, but its size is {}",
                            maskedURI(initial_uri), bytes_copied, file_size);
                    if (bytes_copied == 0)
                        throw NetException(
                            ErrorCodes::UNEXPECTED_END_OF_FILE,
                            "When reading with readBigAt {}. The response for the range [{}, {}] has no data",
                            maskedURI(initial_uri), *range.begin, *range.end);
                }

                offset += bytes_copied;
                total_bytes_copied += bytes_copied;
                to += bytes_copied;
                n -= bytes_copied;
                bytes_copied = 0;
            },
            /*on_retry=*/ [&] ()
            {
                ProfileEvents::increment(ProfileEvents::ReadWriteBufferFromHTTPBytes, bytes_copied);

                offset += bytes_copied;
                total_bytes_copied += bytes_copied;
                to += bytes_copied;
                n -= bytes_copied;
                bytes_copied = 0;
            });
    }

    chassert(total_bytes_copied == initial_n || is_canceled || offset >= file_size);
    return total_bytes_copied;
}

off_t ReadWriteBufferFromHTTP::getPosition()
{
    return getOffset() - available();
}

off_t ReadWriteBufferFromHTTP::seek(off_t offset_, int whence)
{
    if (whence != SEEK_SET)
        throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Only SEEK_SET mode is allowed.");

    if (offset_ < 0)
        throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Seek position is out of bounds. Offset: {}",
            offset_);

    off_t current_offset = getOffset();
    if (!working_buffer.empty() && size_t(offset_) >= current_offset - working_buffer.size() && offset_ < current_offset)
    {
        pos = working_buffer.end() - (current_offset - offset_);
        chassert(pos >= working_buffer.begin());
        chassert(pos < working_buffer.end());

        return getPosition();
    }

    if (impl)
    {
        auto position = getPosition();
        if (offset_ >= position)
        {
            size_t diff = offset_ - position;
            if (diff < read_settings.remote_fs_settings.min_bytes_for_seek)
            {
                ignore(diff);
                return offset_;
            }
        }

        if (!atEndOfRequestedRangeGuess())
            ProfileEvents::increment(ProfileEvents::ReadBufferSeekCancelConnection);

        impl.reset();
    }

    resetWorkingBuffer();
    read_range.begin = offset_;
    offset_from_begin_pos = 0;

    return offset_;
}


void ReadWriteBufferFromHTTP::setReadUntilPosition(size_t until)
{
    /// Not `1ul`: `unsigned long` is 32-bit on LLP64 (Windows), which fails the `std::max`
    /// template deduction against `size_t`.
    until = std::max<size_t>(until, 1);
    if (read_range.end && *read_range.end + 1 == until)
        return;
    read_range.end = until - 1;
    read_range.begin = getPosition();
    resetWorkingBuffer();
    if (impl)
    {
        if (!atEndOfRequestedRangeGuess())
            ProfileEvents::increment(ProfileEvents::ReadBufferSeekCancelConnection);
        impl.reset();
    }
}

void ReadWriteBufferFromHTTP::setReadUntilEnd()
{
    if (!read_range.end)
        return;
    read_range.end.reset();
    read_range.begin = getPosition();
    resetWorkingBuffer();
    if (impl)
    {
        if (!atEndOfRequestedRangeGuess())
            ProfileEvents::increment(ProfileEvents::ReadBufferSeekCancelConnection);
        impl.reset();
    }
}

bool ReadWriteBufferFromHTTP::supportsRightBoundedReads() const { return true; }

bool ReadWriteBufferFromHTTP::atEndOfRequestedRangeGuess()
{
    if (!impl)
        return true;
    if (read_range.end)
        return getPosition() > static_cast<off_t>(*read_range.end);
    if (file_info && file_info->file_size)
        return getPosition() >= static_cast<off_t>(*file_info->file_size);
    return false;
}

std::string ReadWriteBufferFromHTTP::getResponseCookie(const std::string & name, const std::string & def) const
{
    for (const auto & cookie : cookies)
        if (cookie.getName() == name)
            return cookie.getValue();
    return def;
}

Map ReadWriteBufferFromHTTP::getResponseHeaders() const
{
    std::lock_guard lock(response_headers_mutex);
    Map map;
    for (const auto & header : response_headers)
    {
        Tuple elem;
        elem.emplace_back(header.first);
        elem.emplace_back(header.second);
        map.emplace_back(elem);
    }
    return map;
}

std::optional<Field> ReadWriteBufferFromHTTP::getMetadata(const String & name) const
{
    if (name == "headers")
        return Field(getResponseHeaders());
    return std::nullopt;
}

void ReadWriteBufferFromHTTP::setNextCallback(NextCallback next_callback_)
{
    next_callback = next_callback_;
    /// Some data maybe already read
    next_callback(count());
}

const std::string & ReadWriteBufferFromHTTP::getCompressionMethod() const
{
    return content_encoding;
}

std::optional<time_t> ReadWriteBufferFromHTTP::tryGetLastModificationTime()
{
    if (!file_info)
    {
        try
        {
            file_info = getFileInfo();
        }
        catch (const HTTPException &)
        {
            /// A file without a modification time is fine, but a request interrupted by a
            /// cancellation must not come out as such a file, see rethrowIfReadInterrupted.
            rethrowIfReadInterrupted();
            return std::nullopt;
        }
        catch (const NetException &)
        {
            rethrowIfReadInterrupted();
            return std::nullopt;
        }
        catch (const Poco::Net::NetException &)
        {
            rethrowIfReadInterrupted();
            return std::nullopt;
        }
        catch (const Poco::IOException &)
        {
            rethrowIfReadInterrupted();
            return std::nullopt;
        }
    }

    return file_info->last_modified;
}

ReadWriteBufferFromHTTP::HTTPFileInfo ReadWriteBufferFromHTTP::getFileInfo()
{
    /// A request that carries a body (e.g. a POST whose payload is produced by `out_stream_callback`)
    /// has no meaningful static file metadata to probe. Issuing a HEAD request here would re-send the
    /// body — re-executing any subquery that generates it — and, since a HEAD with a streaming body
    /// typically fails, it would be retried with exponential backoff, turning a normal read into a
    /// multi-second hang. Skip the probe in that case: the response is read as a non-seekable stream.
    if (out_stream_callback)
        return HTTPFileInfo{};

    if (file_info)
        return *file_info;

    /// May be disabled in case the user knows in advance that the server doesn't support HEAD requests.
    /// Allows to avoid making unnecessary requests in such cases.
    if (!read_settings.http_settings.make_head_request)
        return HTTPFileInfo{};

    Poco::Net::HTTPResponse response;
    try
    {
        getHeadResponse(response);
    }
    catch (const HTTPException & e)
    {
        /// Maybe the web server doesn't support HEAD requests.
        /// E.g. webhdfs reports status 400.
        /// We should proceed in hopes that the actual GET request will succeed.
        /// (Unless the error in transient. Don't want to nondeterministically sometimes
        /// fall back to slow whole-file reads when HEAD is actually supported; that sounds
        /// like a nightmare to debug.)
        /// 501 Not Implemented is not transient either: the server does not support HEAD (e.g. Python's
        /// `BaseHTTPRequestHandler` without `do_HEAD`).
        if ((e.getHTTPStatus() >= 400 && e.getHTTPStatus() <= 499 &&
             e.getHTTPStatus() != Poco::Net::HTTPResponse::HTTP_TOO_MANY_REQUESTS &&
             e.getHTTPStatus() != Poco::Net::HTTPResponse::HTTP_REQUEST_TIMEOUT &&
             e.getHTTPStatus() != Poco::Net::HTTPResponse::HTTP_MISDIRECTED_REQUEST)
            || e.getHTTPStatus() == Poco::Net::HTTPResponse::HTTP_NOT_IMPLEMENTED)
        {
            /// But a HEAD interrupted by a cancellation must not come out as a file without
            /// metadata: the caller would go on making requests - here, the requests for the
            /// metadata this request failed to get - after the read has been cancelled, see
            /// rethrowIfReadInterrupted.
            rethrowIfReadInterrupted();

            return HTTPFileInfo{};
        }

        throw;
    }

    file_info = parseFileInfo(response, 0);
    return *file_info;
}

ReadWriteBufferFromHTTP::HTTPFileInfo ReadWriteBufferFromHTTP::parseFileInfo(const Poco::Net::HTTPResponse & response, size_t requested_range_begin)
{
    HTTPFileInfo res;

    if (response.hasContentLength())
    {
        res.file_size = response.getContentLength();

        if (response.getStatus() == Poco::Net::HTTPResponse::HTTPStatus::HTTP_PARTIAL_CONTENT)
        {
            *res.file_size += requested_range_begin;
            res.seekable = true;
        }
        else
        {
            res.seekable = response.has("Accept-Ranges") && response.get("Accept-Ranges") == "bytes";
        }
    }

    if (response.has("Last-Modified"))
        res.last_modified = tryParseHTTPDate(response.get("Last-Modified"));

    if (response.has("Date"))
        res.response_date = tryParseHTTPDate(response.get("Date"));

    return res;
}

ReadWriteBufferFromHTTPPtr BuilderRWBufferFromHTTP::create(const Poco::Net::HTTPBasicCredentials & credentials_)
{
    return createWithBearerToken(/*bearer_token_=*/ "", credentials_);
}

ReadWriteBufferFromHTTPPtr BuilderRWBufferFromHTTP::createWithBasicCredentials(std::string_view user_, std::string_view password_)
{
    if (user_.empty())
        return createWithBearerToken(/*bearer_token_=*/ "");

    BuilderRWBufferFromHTTP builder = *this;
    builder.http_header_entries.emplace_back("Authorization", "Basic " + base64Encode(fmt::format("{}:{}", user_, password_)));
    return builder.createWithBearerToken(/*bearer_token_=*/ "");
}

ReadWriteBufferFromHTTPPtr BuilderRWBufferFromHTTP::createWithBearerToken(std::string_view bearer_token_)
{
    /// The buffer keeps a reference to the credentials, hence the immutable static empty object.
    static const Poco::Net::HTTPBasicCredentials no_credentials;
    return createWithBearerToken(bearer_token_, no_credentials);
}

ReadWriteBufferFromHTTPPtr BuilderRWBufferFromHTTP::createWithBearerToken(
    std::string_view bearer_token_, const Poco::Net::HTTPBasicCredentials & fallback_credentials_)
{
    /// Proxy discovery can make a request of its own.
    if (deadline && std::chrono::steady_clock::now() >= *deadline)
    {
        ReadWriteBufferFromHTTP::throwIfInterrupted(cancellation, nullptr, check_query_cancellation);
        ReadWriteBufferFromHTTP::throwDeadlineExceeded(uri, {});
    }

    ProxyConfiguration proxy_configuration;

    if (!bypass_proxy)
    {
        auto proxy_protocol = ProxyConfiguration::protocolFromString(uri.getScheme());
        proxy_configuration = ProxyConfigurationResolverProvider::get(proxy_protocol)->resolve();
    }

    /// A non-empty bearer token takes precedence: it and the Basic credentials occupy the
    /// same `Authorization` header. The buffer keeps a reference to the credentials, hence
    /// the immutable static for the bearer case (the fallback is then unused).
    static const Poco::Net::HTTPBasicCredentials no_credentials;

    /// Append the bearer header to a local copy so this does not mutate the builder:
    /// the same builder can be reused without carrying over a stale `Authorization` header.
    HTTPHeaderEntries header_entries = http_header_entries;
    if (!bearer_token_.empty())
        header_entries.emplace_back("Authorization", fmt::format("Bearer {}", bearer_token_));

    // todo it could be a problem if ReadWriteBufferFromHTTP throws
    std::unique_ptr<ReadWriteBufferFromHTTP> ptr(new ReadWriteBufferFromHTTP(
        connection_group,
        uri,
        method,
        proxy_configuration,
        read_settings,
        timeouts,
        deadline,
        bearer_token_.empty() ? fallback_credentials_ : no_credentials,
        remote_host_filter,
        http_header_filter,
        buffer_size,
        max_redirects,
        enable_url_encoding,
        out_stream_callback,
        cancellation,
        out_stream_fixed_content_length,
        use_external_buffer,
        http_skip_not_found_url,
        header_entries,
        redirect_callback,
        delay_initialization,
        check_query_cancellation,
        /*file_info_=*/ std::nullopt,
        expected_etag));
    return ptr;
}

void setCredentialsFromURL(Poco::Net::HTTPBasicCredentials & credentials, const Poco::URI & uri, const HTTPHeaderFilter & header_filter)
{
    credentials.clear();

    const auto & user_info = uri.getUserInfo();
    if (user_info.empty())
        return;

    const auto n = user_info.find(':');
    if (n != std::string::npos)
    {
        credentials.setUsername(user_info.substr(0, n));
        credentials.setPassword(user_info.substr(n + 1));
    }
    else
    {
        credentials.setUsername(user_info);
    }

    header_filter.checkBasicCredentials(credentials);
}

}
