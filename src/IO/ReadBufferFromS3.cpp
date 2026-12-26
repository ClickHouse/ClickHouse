#include <IO/HTTPCommon.h>
#include <IO/S3Common.h>
#include "config.h"

#if USE_AWS_S3

#include <IO/ReadBufferFromS3.h>
#include <IO/StdStreamBufFromReadBuffer.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Common/BlobStorageLogWriter.h>
#include <Common/HTTPConnectionPool.h>
#include <IO/WriteHelpers.h>
#include <IO/S3/getObjectInfo.h>
#include <IO/S3/Requests.h>

#include <aws/core/http/HttpResponse.h>

#include <Common/Stopwatch.h>
#include <Common/HistogramMetrics.h>
#include <Common/logger_useful.h>
#include <Common/FailPoint.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/CurrentThread.h>
#include <Common/HTTPConnectionInfo.h>
#include <Common/StringUtils.h>
#include <base/sleep.h>

#include <charconv>
#include <cstdint>
#include <utility>


namespace ProfileEvents
{
    extern const Event ReadBufferFromS3Microseconds;
    extern const Event ReadBufferFromS3InitMicroseconds;
    extern const Event ReadBufferFromS3Bytes;
    extern const Event ReadBufferFromS3RequestsErrors;
    extern const Event ReadBufferFromS3RequestsCut;
    extern const Event ReadBufferSeekCancelConnection;
    extern const Event S3GetObject;
    extern const Event DiskS3GetObject;
}

namespace HistogramMetrics
{
    extern Metric & S3ReadRequestDuration;
    extern Metric & S3ReadRequestBytes;
}

namespace DB
{

namespace S3RequestSetting
{
    extern const S3RequestSettingsUInt64 max_single_read_retries;
}

namespace FailPoints
{
    extern const char s3_read_buffer_throw_expired_token[];
    extern const char s3_send_request_throw_expired_token[];
    extern const char s3_read_inject_etag_mismatch[];
}

namespace ErrorCodes
{
    extern const int S3_ERROR;
    extern const int CANNOT_SEEK_THROUGH_FILE;
    extern const int SEEK_POSITION_OUT_OF_BOUND;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int NOT_INITIALIZED;
    extern const int S3_OBJECT_CHANGED_DURING_READ;
    extern const int UNEXPECTED_END_OF_FILE;
    extern const int HTTP_RANGE_NOT_SATISFIABLE;
}

namespace
{

/// Diagnostic predicate for the bounds-corruption class of bug tracked in
/// `https://github.com/ClickHouse/ClickHouse/issues/104692`. Validates that
/// `inner` is fully contained in `outer` WITHOUT touching `Buffer::size` or
/// `begin + size` arithmetic on `inner`. If `inner` is corrupt (inverted, or
/// `begin`/`end` from different allocations), `Buffer::size` would be a huge
/// unsigned and `begin + size` would overflow before `chassert` ever reports
/// anything. Compare the four stored pointers as integer addresses instead.
void assertWorkingBufferContainedIn(BufferBase::Buffer inner, BufferBase::Buffer outer)
{
    auto inner_begin = reinterpret_cast<std::uintptr_t>(inner.begin());
    auto inner_end = reinterpret_cast<std::uintptr_t>(inner.end());
    auto outer_begin = reinterpret_cast<std::uintptr_t>(outer.begin());
    auto outer_end = reinterpret_cast<std::uintptr_t>(outer.end());
    chassert(inner_begin <= inner_end);
    chassert(inner_begin >= outer_begin);
    chassert(inner_end <= outer_end);
}

/// A response without a `Content-Range` header is the whole object, i.e. starts at 0. A header that is not
/// `bytes <first>-<last>/<size>` matches no offset.
void checkReturnedRangeStart(const Aws::S3::Model::GetObjectResult & result, size_t offset, const String & bucket, const String & key)
{
    constexpr std::string_view unit = "bytes ";
    const auto & content_range = result.GetContentRange();
    std::optional<size_t> start;
    if (content_range.empty())
        start = 0;
    else if (std::string_view range = content_range; equalsCaseInsensitive(range.substr(0, unit.size()), unit))
    {
        range.remove_prefix(unit.size());
        size_t first = 0;
        const auto [ptr, ec] = std::from_chars(range.data(), range.data() + range.size(), first);
        if (ec == std::errc() && ptr != range.data() + range.size() && *ptr == '-')
            start = first;
    }

    if (start != offset)
        throw Exception(ErrorCodes::HTTP_RANGE_NOT_SATISFIABLE,
            "S3 returned the range '{}' instead of one starting at the requested offset {}. Bucket: {}, Key: {}",
            content_range, offset, bucket, key);
}

}


ReadBufferFromS3::ReadBufferFromS3(
    std::shared_ptr<const S3::Client> client_ptr_,
    const String & bucket_,
    const String & key_,
    const String & version_id_,
    const S3::S3RequestSettings & request_settings_,
    const ReadSettings & settings_,
    bool use_external_buffer_,
    size_t offset_,
    size_t read_until_position_,
    bool restricted_seek_,
    std::optional<size_t> file_size_,
    const S3CredentialsRefreshCallback & credentials_refresh_callback_,
    BlobStorageLogWriterPtr blob_storage_log_,
    const String & expected_etag_,
    UInt64 expected_etag_hash_)
    : ReadBufferFromFileBase()
    , client_ptr(std::move(client_ptr_))
    , bucket(bucket_)
    , key(key_)
    , version_id(version_id_)
    , expected_etag(expected_etag_)
    , expected_etag_hash(expected_etag_hash_)
    , request_settings(request_settings_)
    , offset(offset_)
    , read_until_position(read_until_position_)
    , read_settings(settings_)
    , use_external_buffer(use_external_buffer_)
    , restricted_seek(restricted_seek_)
    , credentials_refresh_callback(credentials_refresh_callback_)
    , blob_storage_log(std::move(blob_storage_log_))
{
    file_size = file_size_;
}

bool ReadBufferFromS3::nextImpl()
{
    if (read_until_position)
    {
        if (read_until_position == offset)
        {
            stop_reason = fmt::format("Last read position was reached ({})", read_until_position.load());
            return false;
        }

        if (read_until_position < offset)
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Attempt to read beyond right offset ({} > {})", offset.load(), read_until_position - 1);
    }

    if (impl && impl->isResultReleased() && cut_request_end && static_cast<size_t>(offset) == cut_request_end)
    {
        /// The request was cut to one buffer fill, and that fill is consumed: the connection has
        /// already returned to the pool, and the next fill needs a new request.
        resetWorkingBuffer();
        impl.reset();
    }

    if (impl)
    {
        fiu_do_on(FailPoints::s3_read_buffer_throw_expired_token,
        {
            throw Exception(
                ErrorCodes::S3_ERROR,
                "Unable to parse ExceptionName: ExpiredToken Message: The provided token has expired. This error happened for S3 disk");
        });

        if (impl->isResultReleased() && !read_until_position)
        {
            stop_reason = fmt::format(
                "Connection was released (read offset: {}/{}, release reason: {})",
                offset.load(), read_until_position.load(), release_reason);

            return false;
        }

        if (use_external_buffer)
        {
            /**
            * use_external_buffer -- means we read into the buffer which
            * was passed to us from somewhere else. We do not check whether
            * previously returned buffer was read or not (no hasPendingData() check is needed),
            * because this branch means we are prefetching data,
            * each nextImpl() call we can fill a different buffer.
            */
            impl->set(internal_buffer.begin(), internal_buffer.size());
            chassert(working_buffer.begin() != nullptr);
            chassert(!internal_buffer.empty());
        }
        else
        {
            /**
            * impl was initialized before, pass position() to it to make
            * sure there is no pending data which was not read.
            */
            impl->position() = position();
        }
        chassert(!impl->hasPendingData());
    }

    bool next_result = false;
    size_t sleep_time_with_backoff_milliseconds = 100;
    for (size_t attempt = 1; !next_result; ++attempt)
    {
        bool last_attempt = attempt >= request_settings[S3RequestSetting::max_single_read_retries];

        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ReadBufferFromS3Microseconds);

        try
        {
            const bool new_request = !impl;
            if (!impl)
            {
                impl = initialize(attempt);

                if (use_external_buffer)
                {
                    impl->set(internal_buffer.begin(), internal_buffer.size());
                    chassert(working_buffer.begin() != nullptr);
                    chassert(!internal_buffer.empty());
                }
                else
                {
                    /// use the buffer returned by `impl`
                    setWorkingBuffer(impl->buffer(), impl->offset());
                }
            }

            /// Try to read a next portion of data.
            next_result = impl->next();

            /// The layers above take the right bound as the length of the data, so a bounded read must not end before it.
            if (!next_result && read_until_position && offset < read_until_position)
            {
                if (new_request)
                    throw Exception(ErrorCodes::UNEXPECTED_END_OF_FILE,
                        "Premature end of the response from S3 at offset {} while reading until position {}. Bucket: {}, Key: {}",
                        offset.load(), read_until_position.load(), bucket, key);

                LOG_TRACE(log, "Premature end of the response at offset {} while reading until position {}, continuing with a new request",
                    offset.load(), read_until_position.load());
                resetWorkingBuffer();
                impl.reset();
                /// The new request continues the read rather than retrying it, so it is the first attempt.
                attempt = 0;
                continue;
            }

            break;
        }
        catch (...)
        {
            if (!processException(getPosition(), attempt) || last_attempt)
                throw;

            /// Drop the failed request before pausing. Its connection is of no use to this buffer
            /// anymore, and keeping it during the back-off would only take it away from the others.
            /// `impl` is reinitialized on the next attempt.
            resetWorkingBuffer();
            impl.reset();

            /// Pause before next attempt.
            sleepForMilliseconds(sleep_time_with_backoff_milliseconds);
            sleep_time_with_backoff_milliseconds *= 2;
        }
    }

    if (!next_result)
    {
        read_all_range_successfully = true;
        const auto file_size_str = file_size.has_value() ? toString(*file_size) : "Unknown";
        stop_reason = fmt::format(
            "EOF (read offset: {}/{}, expected file size: {}, restricted seek: {})",
            offset.load(), read_until_position.load(), file_size_str, restricted_seek);

        release_reason = stop_reason;
        // release result to free pooled HTTP session for reuse
        impl->releaseResult();
        /// We could get EOF only if read_until_position is not set,
        /// otherwise we'd quit before impl->next().
        chassert(!read_until_position,
                 fmt::format("Cannot read all data. Key: {}, size: {}, expected size: {}, position: {}/{}",
                             key, getObjectSizeFromS3(), file_size_str, offset.load(), read_until_position.load()));
        return false;
    }

    /// Diagnostic asserts for the bounds-corruption class of bug tracked in
    /// `https://github.com/ClickHouse/ClickHouse/issues/104692`. When
    /// `use_external_buffer` is set, the inner `impl` was told to fill our
    /// caller-provided `internal_buffer`. If the populated range escapes that
    /// external buffer, every consumer up the chain
    /// (`ReadBufferFromRemoteFSGather`, `AsynchronousBoundedReadBuffer`,
    /// `readMetadataFile`) inherits the corrupt bounds.
    if (use_external_buffer)
        assertWorkingBufferContainedIn(impl->buffer(), internal_buffer);
    setWorkingBuffer(impl->buffer(), impl->offset());
    if (read_until_position && offset + static_cast<off_t>(working_buffer.size()) > read_until_position)
        working_buffer.resize(static_cast<size_t>(read_until_position - offset));

    ProfileEvents::increment(ProfileEvents::ReadBufferFromS3Bytes, working_buffer.size());
    offset += working_buffer.size();

    // release result if possible to free pooled HTTP session for better reuse
    const bool is_read_until_position = read_until_position && read_until_position == offset;
    const bool is_cut_request_end = cut_request_end && cut_request_end == static_cast<size_t>(offset);
    const bool stream_eof = impl->isStreamEof();
    if (stream_eof || is_read_until_position || is_cut_request_end)
    {
        release_reason = fmt::format(
            "{} (read {}/{}, file size: {}, restricted seek: {})",
            stream_eof ? "stream EOF" : is_read_until_position ? "read until position reached" : "end of the request cut to one buffer fill",
            offset.load(), read_until_position.load(),
            file_size.has_value() ? toString(*file_size) : "Unknown", restricted_seek);

        impl->releaseResult();
    }

    stop_reason = "";
    return true;
}


size_t ReadBufferFromS3::readBigAt(char * to, size_t n, size_t range_begin, const std::function<bool(size_t)> & progress_callback) const
{
    size_t initial_n = n;
    size_t sleep_time_with_backoff_milliseconds = 100;
    for (size_t attempt = 1; n > 0; ++attempt)
    {
        bool last_attempt = attempt >= request_settings[S3RequestSetting::max_single_read_retries];
        size_t bytes_copied = 0;
        Stopwatch request_watch{CLOCK_MONOTONIC};
        bool metrics_observed = false;

        auto observe_request_metrics = [&]()
        {
            if (metrics_observed)
                return;
            metrics_observed = true;
            HistogramMetrics::S3ReadRequestDuration.observe(static_cast<double>(request_watch.elapsedMicroseconds()));
            HistogramMetrics::S3ReadRequestBytes.observe(static_cast<double>(bytes_copied));
        };

        ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ReadBufferFromS3Microseconds);

        std::optional<Aws::S3::Model::GetObjectResult> result;

        try
        {
            result = sendRequest(attempt, range_begin, range_begin + n - 1);
            checkReturnedRangeStart(*result, range_begin, bucket, key);

            /// The body of the response is a ReadBuffer wrapped into a stream, because the AWS
            /// SDK accepts nothing else; read from the buffer, so that the data goes into `to`
            /// without a copy in between.
            auto * stream_buf = dynamic_cast<StdStreamBufFromReadBuffer *>(result->GetBody().rdbuf());
            if (!stream_buf)
                throw Exception(ErrorCodes::LOGICAL_ERROR, "The body of a GetObject response is not a ReadBuffer");
            ReadBuffer & body = stream_buf->getReadBuffer();

            bool cancelled = false;
            copyFromReadBufferWithProgressCallback(body, to, n, progress_callback, &bytes_copied, &cancelled);

            ProfileEvents::increment(ProfileEvents::ReadBufferFromS3Bytes, bytes_copied);

            if (cancelled)
            {
                observe_request_metrics();
                return initial_n - n + bytes_copied;
            }

            if (bytes_copied == 0)
                throw Exception(ErrorCodes::UNEXPECTED_END_OF_FILE,
                    "Premature end of the response from S3 at offset {} while reading until position {}. Bucket: {}, Key: {}",
                    range_begin, range_begin + n, bucket, key);

            /// Read remaining bytes after the end of the payload
            body.tryIgnore(std::numeric_limits<size_t>::max());
        }
        catch (...)
        {
            observe_request_metrics();

            if (!processException(range_begin, attempt) || last_attempt)
                throw;

            /// Drop the failed request before pausing, for the same reason as in `nextImpl`: its
            /// connection is of no use to this read anymore, and holding it during the back-off
            /// would only keep it away from the other readers of the same group.
            result.reset();

            sleepForMilliseconds(sleep_time_with_backoff_milliseconds);
            sleep_time_with_backoff_milliseconds *= 2;
        }

        observe_request_metrics();

        range_begin += bytes_copied;
        to += bytes_copied;
        n -= bytes_copied;
    }

    return initial_n;
}

bool ReadBufferFromS3::processException(size_t read_offset, size_t attempt) const
{
    ProfileEvents::increment(ProfileEvents::ReadBufferFromS3RequestsErrors, 1);

    LOG_DEBUG(
        log,
        "Caught exception while reading S3 object. Bucket: {}, Key: {}, Version: {}, Offset: {}, "
        "Attempt: {}/{}, Message: {}",
        bucket, key, version_id.empty() ? "Latest" : version_id, read_offset, attempt, request_settings[S3RequestSetting::max_single_read_retries].value,
        getCurrentExceptionMessage(/* with_stacktrace = */ false));


    /// Throws the cancellation cause, and is a no-op off-query, so an ordinary network error still retries.
    CurrentThread::checkIfNotCancelled();

    if (auto * s3_exception = current_exception_cast<S3Exception *>())
    {
        if (s3_exception->isAccessTokenExpiredError() && credentials_refresh_callback)
        {
            auto new_client = credentials_refresh_callback();
            if (new_client)
            {
                client_ptr = std::move(new_client);
                return true;
            }
        }

        /// It doesn't make sense to retry Access Denied or No Such Key
        if (!s3_exception->isRetryableError())
        {
            s3_exception->addMessage("while reading key: {}, from bucket: {}", key, bucket);
            return false;
        }
    }

    /// It doesn't make sense to retry allocator errors
    if (getCurrentExceptionCode() == ErrorCodes::CANNOT_ALLOCATE_MEMORY)
    {
        tryLogCurrentException(log);
        return false;
    }

    /// The object was overwritten in place; re-fetching the same range would just return the new
    /// generation again. Fail fast and let the caller retry the whole read with fresh metadata.
    if (getCurrentExceptionCode() == ErrorCodes::S3_OBJECT_CHANGED_DURING_READ)
        return false;

    return true;
}


off_t ReadBufferFromS3::seek(off_t offset_, int whence)
{
    if (offset_ == getPosition() && whence == SEEK_SET)
        return offset_;

    read_all_range_successfully = false;

    if (impl && restricted_seek)
    {
        throw Exception(
            ErrorCodes::CANNOT_SEEK_THROUGH_FILE,
            "Seek is allowed only before first read attempt from the buffer (current position: "
            "{}, offset: {}, new offset: {}, reading until position: {}, available: {})",
            getPosition(), offset.load(), offset_, read_until_position.load(), available());
    }

    if (whence != SEEK_SET)
        throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Only SEEK_SET mode is allowed.");

    if (offset_ < 0)
        throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Seek position is out of bounds. Offset: {}", offset_);

    LOG_TEST(
        log, "Seek to {} (restricted seek: {}, impl: {}, working_buffer size: {})",
        offset_, restricted_seek, bool(impl), working_buffer.size());

    if (!restricted_seek)
    {
        if (!working_buffer.empty()
            && static_cast<size_t>(offset_) >= offset - working_buffer.size()
            && offset_ < offset)
        {
            pos = working_buffer.end() - (offset - offset_);
            chassert(pos >= working_buffer.begin());
            chassert(pos < working_buffer.end());

            return getPosition();
        }

        off_t position = getPosition();
        if (impl && offset_ > position)
        {
            size_t diff = offset_ - position;
            if (diff < read_settings.remote_fs_settings.min_bytes_for_seek)
            {
                ignore(diff);
                return offset_;
            }
        }

        resetWorkingBuffer();
        if (impl)
        {
            if (!atEndOfRequestedRangeGuess())
                ProfileEvents::increment(ProfileEvents::ReadBufferSeekCancelConnection);
            impl.reset();
        }
    }

    offset = offset_;
    return offset;
}

std::optional<size_t> ReadBufferFromS3::tryGetFileSize()
{
    if (file_size)
        return file_size;

    /// Without `Content-Length` in the `HEAD` response (e.g. GCS decompressive transcoding) the size is unknown,
    /// and the zero in `ObjectInfo::size` must not be taken for an empty object.
    const auto object_info = S3::getObjectInfo(*client_ptr, bucket, key, version_id, /*with_metadata=*/ false, /*with_tags=*/ false);
    if (!object_info.is_size_known)
        return std::nullopt;

    file_size = object_info.size;
    return file_size;
}

size_t ReadBufferFromS3::getObjectSizeFromS3() const
{
    return S3::getObjectSize(*client_ptr, bucket, key, version_id);
}

std::optional<RemoteFileMetadata> ReadBufferFromS3::getRemoteFileMetadata() const
{
    const auto object_info = S3::getObjectInfo(*client_ptr, bucket, key, version_id);
    return RemoteFileMetadata{.size = object_info.size, .last_modification_time = object_info.last_modification_time};
}

off_t ReadBufferFromS3::getPosition()
{
    return offset - available();
}

void ReadBufferFromS3::setReadUntilPosition(size_t position)
{
    if (position != static_cast<size_t>(read_until_position))
    {
        read_all_range_successfully = false;

        if (impl)
        {
            if (!atEndOfRequestedRangeGuess())
                ProfileEvents::increment(ProfileEvents::ReadBufferSeekCancelConnection);
            offset = getPosition();
            resetWorkingBuffer();
            impl.reset();
        }
        read_until_position = position;
    }
}

void ReadBufferFromS3::setIOSchedulingSettings(const IOSchedulingSettings & io_scheduling)
{
    if (impl)
    {
        impl->detachSession();
        resetWorkingBuffer();
        impl.reset();
    }
    read_settings.io_scheduling = io_scheduling;
}

void ReadBufferFromS3::setReadUntilEnd()
{
    if (read_until_position)
    {
        read_all_range_successfully = false;

        read_until_position = 0;
        if (impl)
        {
            if (!atEndOfRequestedRangeGuess())
                ProfileEvents::increment(ProfileEvents::ReadBufferSeekCancelConnection);
            offset = getPosition();
            resetWorkingBuffer();
            impl.reset();
        }
    }
}

bool ReadBufferFromS3::atEndOfRequestedRangeGuess()
{
    if (!impl)
        return true;
    if (read_until_position)
        return getPosition() >= read_until_position;
    if (file_size)
        return getPosition() >= static_cast<off_t>(*file_size);
    return false;
}

std::unique_ptr<S3::ReadBufferFromGetObjectResult> ReadBufferFromS3::initialize(size_t attempt)
{
    stop_reason = "";
    release_reason = "";
    read_all_range_successfully = false;

    /**
     * If remote_filesystem_read_method = 'threadpool', then for MergeTree family tables
     * exact byte ranges to read are always passed here.
     */
    if (read_until_position && offset >= read_until_position)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Attempt to read beyond right offset ({} > {})", offset.load(), read_until_position - 1);

    std::optional<size_t> right_offset = read_until_position ? std::make_optional<size_t>(read_until_position - 1) : std::nullopt;

    /// A request normally covers the whole range this buffer has to deliver, and its connection stays
    /// with the buffer until the range is consumed. A MergeTree reader opens one such buffer per
    /// substream of every part it reads and consumes them in lockstep, so a merge of parts with a
    /// `JSON` column holds thousands of connections that are idle nearly all the time, and several
    /// such merges can take the whole connection group away from everyone else.
    ///
    /// Once the connection group of the disks is above its soft limit, cut the request to what one
    /// buffer fill consumes. The response is then complete right after the fill, the connection
    /// returns to the pool at once, and the next fill sends a new request from the new offset.
    /// The connections held by such readers are then bounded by the fills in flight rather than by
    /// the number of open streams. This costs a request per fill, so it is done only under pressure.
    cut_request_end = 0;
    if (client_ptr->isClientForDisk() && HTTPConnectionPools::instance().isSoftLimitReached(HTTPConnectionGroupType::DISK))
    {
        /// Exclusive end of the range this buffer has to deliver; unknown when reading to the end of an object of unknown size.
        const std::optional<size_t> range_end = read_until_position ? std::make_optional<size_t>(read_until_position) : file_size;
        const size_t fill_size = use_external_buffer ? internal_buffer.size() : read_settings.remote_fs_settings.buffer_size;
        if (range_end && fill_size && static_cast<size_t>(offset) + fill_size < *range_end)
        {
            cut_request_end = static_cast<size_t>(offset) + fill_size;
            right_offset = cut_request_end - 1;
            ProfileEvents::increment(ProfileEvents::ReadBufferFromS3RequestsCut);
        }
    }

    Stopwatch watch{CLOCK_MONOTONIC};
    auto read_result = sendRequest(attempt, offset, right_offset);
    checkReturnedRangeStart(read_result, offset, bucket, key);

    size_t buffer_size = use_external_buffer ? 0 : read_settings.remote_fs_settings.buffer_size;
    return std::make_unique<S3::ReadBufferFromGetObjectResult>(std::move(read_result), buffer_size, std::move(watch));
}

Aws::S3::Model::GetObjectResult ReadBufferFromS3::sendRequest(size_t attempt, size_t range_begin, std::optional<size_t> range_end_incl) const
{
    S3::GetObjectRequest req;
    req.SetBucket(bucket);
    req.SetKey(key);
    if (!version_id.empty())
        req.SetVersionId(version_id);
    /// Pin the GET to the generation seen at read setup via If-Match, so an in-place overwrite is
    /// rejected with 412 instead of transferring torn cross-generation bytes. Only for non-versioned
    /// reads with a known expected_etag.
    else if (!expected_etag.empty())
        req.SetIfMatch(expected_etag);

    S3::setClickHouseAttemptNumber(req, attempt);

    if (range_end_incl)
    {
        req.SetRange(fmt::format("bytes={}-{}", range_begin, *range_end_incl));
        LOG_TEST(
            log, "Read S3 object. Bucket: {}, Key: {}, Version: {}, Range: {}-{}",
            bucket, key, version_id.empty() ? "Latest" : version_id, range_begin, *range_end_incl);
    }
    else if (range_begin)
    {
        req.SetRange(fmt::format("bytes={}-", range_begin));
        LOG_TEST(
            log, "Read S3 object. Bucket: {}, Key: {}, Version: {}, Offset: {}",
            bucket, key, version_id.empty() ? "Latest" : version_id, range_begin);
    }

    ProfileEvents::increment(ProfileEvents::S3GetObject);
    if (client_ptr->isClientForDisk())
        ProfileEvents::increment(ProfileEvents::DiskS3GetObject);

    /// Simulate a real `ExpiredToken` error returned from S3, used by integration tests for
    /// the credentials refresh callback path in `processException`. Unlike
    /// `s3_read_buffer_throw_expired_token` (which is gated by `if (impl)` in `nextImpl` and
    /// therefore only fires on multi-fill streaming reads), this failpoint fires inside
    /// `sendRequest` itself, so it covers both `nextImpl`-driven reads and the
    /// `readBigAt` range-read path used by Parquet column-chunk reads.
    fiu_do_on(FailPoints::s3_send_request_throw_expired_token,
    {
        throw S3Exception(
            Aws::S3::S3Errors::UNKNOWN,
            "Unable to parse ExceptionName: ExpiredToken Message: The provided token has expired.");
    });

    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ReadBufferFromS3InitMicroseconds);

    // We do not know in advance how many bytes we are going to consume, to avoid blocking estimated it from below
    CurrentThread::IOSchedulingScope io_scope(read_settings.io_scheduling);
    CurrentThread::ReadThrottlingScope read_throttling_scope(read_settings.remote_throttler);

    /// Measures time-to-first-byte: just the GetObject API call, not data transfer.
    /// Each sendRequest call is logged individually, unlike HDFS/Local which aggregate.
    HTTPConnectionInfoScope connection_info_scope(blob_storage_log != nullptr);
    Stopwatch blob_log_watch;
    Aws::S3::Model::GetObjectOutcome outcome = client_ptr->GetObject(req);

    if (outcome.IsSuccess())
    {
        auto result = outcome.GetResultWithOwnership();

        auto response_etag = result.GetETag();
        fiu_do_on(FailPoints::s3_read_inject_etag_mismatch, { response_etag = "<injected-etag-mismatch>"; });

        /// Defense-in-depth for backends that ignore If-Match and return the new bytes with 200: reject
        /// on ETag drift. Skip ?versionId= reads (pinned to an immutable version that expected_etag,
        /// taken from the current version, would falsely mismatch) and empty response ETags.
        if (version_id.empty() && !expected_etag.empty() && !response_etag.empty() && std::string_view(response_etag) != expected_etag)
            throw Exception(
                ErrorCodes::S3_OBJECT_CHANGED_DURING_READ,
                "S3 object {}/{} was replaced during read (etag changed from {} to {}); "
                "retry the query, or set s3_validate_etag_on_read=0 to disable this check",
                bucket, key, expected_etag, response_etag);

        /// With only the hash there is no If-Match, so nothing else pins this GET: an empty response
        /// ETag fails too.
        if (version_id.empty() && expected_etag_hash && getCacheTokenHash(String(response_etag)) != expected_etag_hash)
            throw Exception(
                ErrorCodes::S3_OBJECT_CHANGED_DURING_READ,
                "S3 object {}/{} was replaced during read (expected etag hash {}, got etag {}); retry the query",
                bucket, key, expected_etag_hash, response_etag);

        if (blob_storage_log)
        {
            size_t data_size = static_cast<size_t>(result.GetContentLength());
            blob_storage_log->addEvent(
                BlobStorageLogElement::EventType::Read,
                bucket, key, /* local_path */ {},
                data_size,
                blob_log_watch.elapsedMicroseconds(),
                /* error_code */ 0, /* error_message */ {});
        }
        return result;
    }

    const auto & error = outcome.GetError();
    if (blob_storage_log)
    {
        size_t data_size = range_end_incl ? (*range_end_incl - range_begin + 1) : 0;
        blob_storage_log->addEvent(
            BlobStorageLogElement::EventType::Read,
            bucket, key, /* local_path */ {},
            data_size,
            blob_log_watch.elapsedMicroseconds(),
            static_cast<Int32>(error.GetErrorType()), error.GetMessage());
    }

    /// Map the If-Match 412 to the same non-retryable S3_OBJECT_CHANGED_DURING_READ as the success-path
    /// comparison (a generic S3 error would be retried by processException). Must map here from the raw
    /// error: S3Exception keeps only the Aws S3Errors code, not the HTTP 412 status.
    if (version_id.empty() && !expected_etag.empty()
        && error.GetResponseCode() == Aws::Http::HttpResponseCode::PRECONDITION_FAILED)
        throw Exception(
            ErrorCodes::S3_OBJECT_CHANGED_DURING_READ,
            "S3 object {}/{} was replaced during read (If-Match on etag {} failed); "
            "retry the query, or set s3_validate_etag_on_read=0 to disable this check",
            bucket, key, expected_etag);

    throw S3Exception(error.GetMessage(), error.GetErrorType());
}

ObjectMetadata ReadBufferFromS3::getObjectMetadataFromTheLastRequest() const
{
    if (!impl)
        throw Exception(ErrorCodes::NOT_INITIALIZED, "No S3 object metadata available because there were no successful requests");

    return impl->getObjectMetadata();
}

}

#endif
