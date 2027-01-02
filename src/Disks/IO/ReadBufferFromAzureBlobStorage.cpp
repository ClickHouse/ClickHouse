#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <Disks/IO/ReadBufferFromAzureBlobStorage.h>
#include <Common/BlobStorageLogWriter.h>
#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <IO/AzureBlobStorage/isRetryableAzureException.h>
#include <IO/ReadBufferFromString.h>
#include <IO/AzureBlobStorage/PocoHTTPClient.h>
#include <Common/logger_useful.h>
#include <Common/Stopwatch.h>
#include <Common/Throttler.h>
#include <Common/Scheduler/ResourceGuard.h>
#include <Common/ProfileEvents.h>
#include <Common/HTTPConnectionInfo.h>
#include <IO/SeekableReadBuffer.h>
#include <base/scope_guard.h>
#include <base/sleep.h>

#include <algorithm>
#include <limits>


namespace ProfileEvents
{
    extern const Event ReadBufferFromAzureMicroseconds;
    extern const Event ReadBufferFromAzureBytes;
    extern const Event ReadBufferFromAzureRequestsErrors;
    extern const Event ReadBufferFromAzureRequestsFailed;
    extern const Event AzureGetObject;
    extern const Event DiskAzureGetObject;
    extern const Event ReadBufferFromAzureInitMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_SEEK_THROUGH_FILE;
    extern const int SEEK_POSITION_OUT_OF_BOUND;
    extern const int RECEIVED_EMPTY_DATA;
    extern const int LOGICAL_ERROR;
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int NOT_INITIALIZED;
    extern const int UNEXPECTED_END_OF_FILE;
    extern const int HTTP_RANGE_NOT_SATISFIABLE;
    extern const int AZURE_OBJECT_CHANGED_DURING_READ;
}

namespace
{

/// A successful `Download` is not enough to trust the body: the endpoint may have ignored the
/// requested range and answered `200 OK` with the whole object from byte 0, or `206 Partial
/// Content` for a different range. Consuming such a body as if it started at `requested_offset`
/// would hand the caller the wrong bytes under the right offsets - silent data corruption - so
/// the start of the returned range is checked against the requested one before the body is read.
/// The SDK reports a `200 OK` response as the range starting at 0, so a full-object response is
/// accepted exactly when the request started at 0, where it is a correct answer, the same as in
/// `ReadWriteBufferFromHTTP`.
void checkReturnedRange(const Azure::Storage::Blobs::Models::DownloadBlobResult & result, size_t requested_offset, const String & path)
{
    if (result.ContentRange.Offset != static_cast<int64_t>(requested_offset))
        throw Exception(ErrorCodes::HTTP_RANGE_NOT_SATISFIABLE,
            "Azure Blob Storage returned a range starting at offset {} instead of the requested offset {} for file {}",
            result.ContentRange.Offset, requested_offset, path);
}

}

ReadBufferFromAzureBlobStorage::ReadBufferFromAzureBlobStorage(
    ContainerClientPtr blob_container_client_,
    const String & path_,
    const ReadSettings & read_settings_,
    size_t max_single_read_retries_,
    size_t max_single_download_retries_,
    bool use_external_buffer_,
    bool restricted_seek_,
    std::optional<size_t> read_until_position_,
    BlobStorageLogWriterPtr blob_storage_log_,
    String container_for_logging_,
    String expected_etag_,
    std::optional<size_t> file_size_,
    String version_id_,
    AzureBlobStorage::ContainerClientRefreshCallback credentials_refresh_callback_)
    : ReadBufferFromFileBase()
    , blob_container_client(blob_container_client_)
    , credentials_refresh_callback(std::move(credentials_refresh_callback_))
    , path(path_)
    , version_id(std::move(version_id_))
    , max_single_read_retries(max_single_read_retries_)
    , max_single_download_retries(max_single_download_retries_)
    , read_settings(read_settings_)
    , tmp_buffer_size(read_settings.remote_fs_settings.buffer_size)
    , use_external_buffer(use_external_buffer_)
    , restricted_seek(restricted_seek_)
    , read_until_position(read_until_position_)
    , expected_etag(quotedETag(std::move(expected_etag_)))
    , last_object_metadata(std::make_unique<std::optional<ObjectMetadata>>())
    , blob_storage_log(std::move(blob_storage_log_))
    , container_for_logging(std::move(container_for_logging_))
{
    file_size = file_size_;

    if (!use_external_buffer)
    {
        tmp_buffer.resize(tmp_buffer_size);
        data_ptr = tmp_buffer.data();
        data_capacity = tmp_buffer.size();
    }
}

std::pair<ReadBufferFromAzureBlobStorage::ContainerClientPtr, ReadBufferFromAzureBlobStorage::BlobClientPtr>
ReadBufferFromAzureBlobStorage::tryGetRefreshedClient(const Azure::Core::RequestFailedException & e) const
{
    if (!credentials_refresh_callback || !isAzureAccessTokenExpiredError(e))
        return {};

    auto new_container = credentials_refresh_callback();
    if (!new_container)
        return {};

    BlobClientPtr new_blob = std::make_unique<Azure::Storage::Blobs::BlobClient>(new_container->GetBlobClient(path, version_id));
    return {std::move(new_container), std::move(new_blob)};
}

ReadBufferFromAzureBlobStorage::PositionalClientPtr ReadBufferFromAzureBlobStorage::getPositionalClient() const
{
    std::lock_guard lock(positional_client_mutex);
    return positional_client;
}

ReadBufferFromAzureBlobStorage::PositionalClientPtr ReadBufferFromAzureBlobStorage::tryRefreshPositionalClient(
    const Azure::Core::RequestFailedException & e, const PositionalClientPtr & failed_client) const
{
    if (!credentials_refresh_callback || !isAzureAccessTokenExpiredError(e))
        return nullptr;

    {
        /// A concurrent call has already replaced the client that failed: use its replacement instead of refreshing again.
        std::lock_guard lock(positional_client_mutex);
        if (positional_client && positional_client != failed_client)
            return positional_client;
    }

    auto [new_container, new_blob] = tryGetRefreshedClient(e);
    if (!new_container)
        return nullptr;

    auto refreshed = std::make_shared<const PositionalClient>(PositionalClient{std::move(new_container), std::move(new_blob)});
    std::lock_guard lock(positional_client_mutex);
    positional_client = refreshed;
    return refreshed;
}

bool ReadBufferFromAzureBlobStorage::tryRefreshCredentials(const Azure::Core::RequestFailedException & e, bool & refreshed_in_request)
{
    if (refreshed_in_request)
        return false;

    auto [new_container, new_blob] = tryGetRefreshedClient(e);
    if (!new_container)
        return false;

    blob_container_client = std::move(new_container);
    blob_client = std::move(new_blob);
    refreshed_in_request = true;
    LOG_DEBUG(log, "Refreshed Azure credentials for {} after an authentication failure", path);
    return true;
}

void ReadBufferFromAzureBlobStorage::setReadUntilEnd()
{
    if (!read_until_position)
        return;

    read_until_position.reset();

    /// Lifting the bound is a bound change like any other: the download opened under the previous
    /// bound is closed, and the buffered bytes, which all lie within the lifted bound, are kept.
    initialized = false;
    data_stream.reset();
}

void ReadBufferFromAzureBlobStorage::setReadUntilPosition(size_t position)
{
    /// The bound that is already in effect: nothing changes, and the download is kept.
    if (read_until_position == position)
        return;

    read_until_position = position;

    /// The current download was opened under the previous bound, so it is closed here, releasing
    /// the response, and the next read opens one under the new bound. Where the new download
    /// starts depends on what is buffered: `offset` is the end of the buffered bytes, and the
    /// download is reopened there.
    initialized = false;
    data_stream.reset();

    /// The buffered bytes are reconciled with the new bound even when the download was already
    /// closed by an earlier bound change: that change may have kept bytes the new bound excludes.

    /// The buffered bytes all lie within the new bound: they are kept.
    if (static_cast<off_t>(position) >= offset)
        return;

    /// The bound was lowered below the end of the buffered bytes. The bytes past it must not be
    /// handed out - a right-bounded read promises to end exactly at the bound - so they are cut off
    /// the working buffer, and the next download, if any, starts at the bound. Leaving them in place
    /// delivered them and then failed the following read with `Attempt to read beyond right offset`,
    /// because the download was reopened past the bound.
    if (static_cast<off_t>(position) >= getPosition())
    {
        working_buffer.resize(working_buffer.size() - (offset - position));
        offset = position;
        return;
    }

    /// The caller has already consumed bytes past the new bound; nothing buffered is usable.
    offset = getPosition();
    resetWorkingBuffer();
}

bool ReadBufferFromAzureBlobStorage::nextImpl()
{
    if (read_until_position)
    {
        if (*read_until_position == static_cast<size_t>(offset))
            return false;

        if (*read_until_position < static_cast<size_t>(offset))
            throw Exception(
                ErrorCodes::LOGICAL_ERROR,
                "Attempt to read beyond right offset ({} > {})",
                offset,
                static_cast<off_t>(*read_until_position) - 1);
    }

    /// Count a failed read once, even if `initialize` exhausted its own retries while reopening the stream.
    SCOPE_FAIL({ ProfileEvents::increment(ProfileEvents::ReadBufferFromAzureRequestsFailed); });

    if (!initialized)
        initialize(/* attempt */ 0);

    /// An initialized reader without a stream has already buffered all the data.
    if (!data_stream)
        return false;

    /// Without a right bound, the data ends at the size of the blob that the last response advertised.
    auto end_of_data = [this] { return read_until_position.value_or(blob_size_from_response); };

    if (use_external_buffer)
    {
        data_ptr = internal_buffer.begin();
        data_capacity = internal_buffer.size();
    }

    size_t bytes_read = 0;

    size_t sleep_time_with_backoff_milliseconds = 100;
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ReadBufferFromAzureMicroseconds);
    bool credentials_refreshed = false;

    /// Grows by one when the credentials are refreshed, so that the retry after the refresh costs no attempt.
    size_t max_attempts = max_single_read_retries;
    for (size_t i = 0; i < max_attempts; ++i)
    {
        /// A previous attempt may have reopened the download, so what is left of it is measured per attempt.
        size_t to_read_bytes = std::min<size_t>(total_size - offset, data_capacity);
        /// The response may run past the right bound - e.g. the whole object in answer to a ranged
        /// request at offset 0 - and nothing past the bound may reach the caller.
        if (read_until_position)
            to_read_bytes = std::min(to_read_bytes, *read_until_position - static_cast<size_t>(offset));
        bool premature_end_of_response = false;

        try
        {
            ResourceGuard rlock(ResourceGuard::Metrics::getIORead(), read_settings.io_scheduling.read_resource_link, to_read_bytes);
            bytes_read = data_stream->ReadToCount(reinterpret_cast<uint8_t *>(data_ptr), to_read_bytes);
            rlock.unlock(bytes_read); // Do not hold resource under bandwidth throttler
            if (read_settings.remote_throttler)
                read_settings.remote_throttler->throttle(bytes_read);

            /// The body of the current response is exhausted. For a read with a right bound that is
            /// the end of the data only if the response reached the bound: the bound is set locally
            /// by the caller, and every layer above this buffer takes it as the length of the data,
            /// so a response that ends before it must not be reported as the end of the file - an
            /// endpoint or a proxy that caps its responses would silently truncate the file there.
            if (bytes_read == 0 && static_cast<size_t>(offset) < end_of_data())
                premature_end_of_response = true;
            else
                break;
        }
        catch (const Azure::Core::RequestFailedException & e)
        {
            ProfileEvents::increment(ProfileEvents::ReadBufferFromAzureRequestsErrors);
            LOG_DEBUG(log, "Exception caught during Azure Read for file {} at attempt {}/{}: {}", path, i + 1, max_attempts, e.Message);

            if (tryRefreshCredentials(e, credentials_refreshed))
            {
                initialized = false;
                initialize(i + 1);
                ++max_attempts; /// Don't count the refreshed retry against the budget (refresh happens at most once per request).
                continue;
            }

            if (i + 1 == max_attempts || !isRetryableAzureException(e))
                throw;

            sleepForMilliseconds(sleep_time_with_backoff_milliseconds);
            sleep_time_with_backoff_milliseconds *= 2;
            initialized = false;
            initialize(i + 1);
        }
        catch (...)
        {
            ProfileEvents::increment(ProfileEvents::ReadBufferFromAzureRequestsErrors);
            LOG_DEBUG(log, "Exception caught during Azure Read for file {} at attempt {}/{}: {}", path, i + 1, max_attempts, getCurrentExceptionMessage(false));
            /// It doesn't make sense to retry allocator errors
            if (getCurrentExceptionCode() == ErrorCodes::CANNOT_ALLOCATE_MEMORY)
                throw;

            if (i + 1 == max_attempts)
                throw;

            sleepForMilliseconds(sleep_time_with_backoff_milliseconds);
            sleep_time_with_backoff_milliseconds *= 2;
            initialized = false;
            initialize(i + 1);
        }

        if (premature_end_of_response)
        {
            /// Reopen the download at the offset the read has reached, and if the endpoint keeps
            /// ending its responses before the bound, fail instead of returning truncated data.
            LOG_DEBUG(log, "Premature end of the response at offset {} while reading until position {} for file {} at attempt {}/{}",
                offset, end_of_data(), path, i + 1, max_attempts);

            if (i + 1 == max_attempts)
                throw Exception(ErrorCodes::UNEXPECTED_END_OF_FILE,
                    "Premature end of the response from Azure Blob Storage at offset {} while reading until position {} of file {}",
                    offset, end_of_data(), path);

            /// An endpoint that caps its responses ends every one of them before the bound, so a
            /// read of more than the cap is a correct read assembled from several responses: the
            /// reopen that follows the first premature end of a call continues it, and is a request
            /// of its own rather than a retry of a failed one - it is neither an error nor worth a
            /// backoff, both of which would be paid on every response of such a read. A reopened
            /// download that hands out nothing at all is the error case, and it is what the further
            /// attempts of this loop back off for.
            const bool reopen_continues_the_read = (i == 0);
            if (!reopen_continues_the_read)
            {
                ProfileEvents::increment(ProfileEvents::ReadBufferFromAzureRequestsErrors);
                sleepForMilliseconds(sleep_time_with_backoff_milliseconds);
                sleep_time_with_backoff_milliseconds *= 2;
            }

            initialized = false;
            initialize(reopen_continues_the_read ? 0 : i + 1);
        }
    }

    offset += bytes_read;

    /// The stream owns the HTTP session; release it at the end of the data, not of a response that ended before it.
    if (static_cast<size_t>(offset) >= end_of_data())
        data_stream.reset();

    if (bytes_read == 0)
        return false;

    ProfileEvents::increment(ProfileEvents::ReadBufferFromAzureBytes, bytes_read);
    if (use_external_buffer)
        BufferBase::set(data_ptr, bytes_read, 0);
    else
        BufferBase::setPaddedStorage(tmp_buffer, 0, bytes_read, 0);

    return true;
}

off_t ReadBufferFromAzureBlobStorage::seek(off_t offset_, int whence)
{
    if (offset_ == getPosition() && whence == SEEK_SET)
        return offset_;

    if (initialized && restricted_seek)
    {
        throw Exception(
            ErrorCodes::CANNOT_SEEK_THROUGH_FILE,
            "Seek is allowed only before first read attempt from the buffer (current offset: "
            "{}, new offset: {}, reading until position: {}, available: {})",
            getPosition(), offset_, read_until_position ? std::to_string(*read_until_position) : "none", available());
    }

    if (whence != SEEK_SET)
        throw Exception(ErrorCodes::CANNOT_SEEK_THROUGH_FILE, "Only SEEK_SET mode is allowed.");

    if (offset_ < 0)
        throw Exception(ErrorCodes::SEEK_POSITION_OUT_OF_BOUND, "Seek position is out of bounds. Offset: {}", offset_);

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
        if (initialized && offset_ > position)
        {
            size_t diff = offset_ - position;
            if (diff < read_settings.remote_fs_settings.min_bytes_for_seek)
            {
                ignore(diff);
                return offset_;
            }
        }

        resetWorkingBuffer();
        if (initialized)
            initialized = false;
    }

    offset = offset_;
    return offset;
}

off_t ReadBufferFromAzureBlobStorage::getPosition()
{
    return offset - available();
}

void ReadBufferFromAzureBlobStorage::initialize(size_t attempt)
{
    if (initialized)
        return;

    Azure::Storage::Blobs::DownloadBlobOptions download_options;

    Azure::Nullable<int64_t> length {};
    if (read_until_position)
        length = {static_cast<int64_t>(*read_until_position - offset)};

    download_options.Range = {static_cast<int64_t>(offset), length};
    setAccessConditions(download_options);

    Azure::Core::Context azure_context = Azure::Core::Context().WithValue(PocoAzureHTTPClient::getSDKContextKeyForBufferRetry(), attempt);

    size_t sleep_time_with_backoff_milliseconds = 100;
    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ReadBufferFromAzureInitMicroseconds);
    bool credentials_refreshed = false;

    /// Grows by one when the credentials are refreshed, so that the retry after the refresh costs no attempt.
    size_t max_attempts = max_single_download_retries;
    for (size_t i = 0; i < max_attempts; ++i)
    {
        /// Measures time-to-first-byte: just the `Download` API call, not data transfer.
        /// Each download attempt is logged individually as a separate `Read` event.
        HTTPConnectionInfoScope connection_info_scope(blob_storage_log != nullptr);
        Stopwatch blob_log_watch;
        try
        {
            ProfileEvents::increment(ProfileEvents::AzureGetObject);
            if (blob_container_client->IsClientForDisk())
                ProfileEvents::increment(ProfileEvents::DiskAzureGetObject);

            auto download_response = getBlobClient().Download(download_options, azure_context);
            checkReturnedRange(download_response.Value, offset, path);
            checkReturnedGeneration(download_response.Value.Details);

            setMetadataFromResponse(download_response.Value.Details, download_response.Value.BlobSize);
            blob_size_from_response = static_cast<size_t>(std::max<int64_t>(download_response.Value.BlobSize, 0));
            data_stream = std::move(download_response.Value.BodyStream);

            if (blob_storage_log)
            {
                blob_storage_log->addEvent(
                    BlobStorageLogElement::EventType::Read,
                    /* bucket */ container_for_logging, /* remote_path */ path, /* local_path */ {},
                    /* data_size */ static_cast<size_t>(data_stream->Length()),
                    blob_log_watch.elapsedMicroseconds(),
                    /* error_code */ 0, /* error_message */ {});
            }
            break;
        }
        catch (const Azure::Core::RequestFailedException & e)
        {
            if (blob_storage_log)
            {
                blob_storage_log->addEvent(
                    BlobStorageLogElement::EventType::Read,
                    /* bucket */ container_for_logging, /* remote_path */ path, /* local_path */ {},
                    length.HasValue() ? static_cast<size_t>(length.Value()) : 0,
                    blob_log_watch.elapsedMicroseconds(),
                    static_cast<Int32>(e.StatusCode), e.Message);
            }

            ProfileEvents::increment(ProfileEvents::ReadBufferFromAzureRequestsErrors);
            LOG_DEBUG(log, "Exception caught during Azure Download for file {} at offset {} at attempt {}/{}: {}", path, offset, i + 1, max_attempts, e.Message);

            if (tryRefreshCredentials(e, credentials_refreshed))
            {
                ++max_attempts; /// Don't count the refreshed retry against the budget (refresh happens at most once per request).
                continue;
            }

            rethrowIfGenerationChanged(e);
            if (i + 1 == max_attempts || !isRetryableAzureException(e))
                throw;

            sleepForMilliseconds(sleep_time_with_backoff_milliseconds);
            sleep_time_with_backoff_milliseconds *= 2;
        }
        catch (...)
        {
            if (blob_storage_log)
            {
                blob_storage_log->addEvent(
                    BlobStorageLogElement::EventType::Read,
                    /* bucket */ container_for_logging, /* remote_path */ path, /* local_path */ {},
                    length.HasValue() ? static_cast<size_t>(length.Value()) : 0,
                    blob_log_watch.elapsedMicroseconds(),
                    static_cast<Int32>(getCurrentExceptionCode()), getCurrentExceptionMessage(false));
            }

            ProfileEvents::increment(ProfileEvents::ReadBufferFromAzureRequestsErrors);
            LOG_DEBUG(log, "Exception caught during Azure Download for file {} at attempt {}/{}: {}", path, i + 1, max_attempts, getCurrentExceptionMessage(false));
            /// It doesn't make sense to retry allocator errors, and a blob that has been replaced
            /// stays replaced.
            if (getCurrentExceptionCode() == ErrorCodes::CANNOT_ALLOCATE_MEMORY
                || getCurrentExceptionCode() == ErrorCodes::AZURE_OBJECT_CHANGED_DURING_READ)
                throw;

            if (i + 1 == max_attempts)
                throw;

            sleepForMilliseconds(sleep_time_with_backoff_milliseconds);
            sleep_time_with_backoff_milliseconds *= 2;
        }
    }

    if (data_stream == nullptr)
        throw Exception(ErrorCodes::RECEIVED_EMPTY_DATA, "Null data stream obtained while downloading file {} from Blob Storage", path);

    total_size = getTotalSizeOfCurrentDownload(data_stream->Length(), offset, read_until_position);

    initialized = true;
}

size_t ReadBufferFromAzureBlobStorage::getTotalSizeOfCurrentDownload(int64_t reported_length, off_t offset_, std::optional<size_t> read_until_position_)
{
    /// `reported_length` is the `Content-Length` of the response, which is chosen by the remote
    /// endpoint: an endpoint that answers a ranged request with more data than was requested must
    /// not be able to push bytes past the right bound into the caller. A negative value means that
    /// the length of the response is unknown.
    ///
    /// The size of the blob from the same response is not used to bound it, because it comes from
    /// the same untrusted place; only `read_until_position`, which is set locally by the caller,
    /// is a trustworthy bound.
    ///
    /// That the body starts at `offset_` rather than somewhere else is not assumed either: it is
    /// checked against the range of the response by `checkReturnedRange`.
    size_t total = reported_length >= 0
        ? static_cast<size_t>(offset_) + static_cast<size_t>(reported_length)
        : std::numeric_limits<size_t>::max();

    if (read_until_position_)
        total = std::min(total, *read_until_position_);

    return total;
}

String ReadBufferFromAzureBlobStorage::quotedETag(String etag)
{
    if (etag.empty())
        return etag;

    if (etag.size() >= 2 && etag.front() == '"' && etag.back() == '"')
        return etag;

    return "\"" + etag + "\"";
}

void ReadBufferFromAzureBlobStorage::setAccessConditions(Azure::Storage::Blobs::DownloadBlobOptions & download_options) const
{
    if (!expected_etag.empty())
        download_options.AccessConditions.IfMatch = Azure::ETag(expected_etag);
}

void ReadBufferFromAzureBlobStorage::checkReturnedGeneration(const Azure::Storage::Blobs::Models::DownloadBlobDetails & details) const
{
    if (expected_etag.empty())
        return;

    /// A pinned read sent `If-Match`, so a conforming endpoint always answers with an `ETag`;
    /// `getETag` reports an answer without one.
    const String returned_etag = quotedETag(AzureBlobStorage::getETag(details.ETag, path));
    if (returned_etag != expected_etag)
        throw Exception(
            ErrorCodes::AZURE_OBJECT_CHANGED_DURING_READ,
            "Azure blob {} was replaced during read (ETag changed from {} to {}); retry the query, or set azure_validate_etag_on_read=0 to disable this check for table reads",
            path, expected_etag, returned_etag);
}

void ReadBufferFromAzureBlobStorage::rethrowIfGenerationChanged(const Azure::Core::RequestFailedException & e) const
{
    if (!expected_etag.empty() && e.StatusCode == Azure::Core::Http::HttpStatusCode::PreconditionFailed)
        throw Exception(
            ErrorCodes::AZURE_OBJECT_CHANGED_DURING_READ,
            "Azure blob {} was replaced during read (If-Match on ETag {} failed); retry the query, or set azure_validate_etag_on_read=0 to disable this check for table reads",
            path, expected_etag);
}

std::optional<size_t> ReadBufferFromAzureBlobStorage::tryGetFileSize()
{
    if (file_size)
        return file_size;

    bool credentials_refreshed = false;
    while (true)
    {
        try
        {
            file_size = getBlobClient().GetProperties().Value.BlobSize;
            return file_size;
        }
        catch (const Azure::Core::RequestFailedException & e)
        {
            if (tryRefreshCredentials(e, credentials_refreshed))
                continue;
            throw;
        }
    }
}

std::optional<RemoteFileMetadata> ReadBufferFromAzureBlobStorage::getRemoteFileMetadata() const
{
    PositionalClientPtr current_positional_client = getPositionalClient();
    std::optional<AzureBlobStorage::BlobClient> initial_blob_client;
    if (!current_positional_client)
        initial_blob_client.emplace(blob_container_client->GetBlobClient(path, version_id));
    const AzureBlobStorage::BlobClient * current_blob_client
        = current_positional_client ? current_positional_client->blob_client.get() : &*initial_blob_client;

    for (size_t attempt = 0; ; ++attempt)
    {
        try
        {
            const auto properties = current_blob_client->GetProperties().Value;
            const auto last_modification_time = std::chrono::duration_cast<std::chrono::seconds>(
                static_cast<std::chrono::system_clock::time_point>(properties.LastModified).time_since_epoch())
                .count();
            return RemoteFileMetadata{
                .size = static_cast<size_t>(properties.BlobSize),
                .last_modification_time = static_cast<time_t>(last_modification_time)};
        }
        catch (const Azure::Core::RequestFailedException & e)
        {
            if (attempt == 0)
            {
                if (auto refreshed = tryRefreshPositionalClient(e, current_positional_client))
                {
                    current_positional_client = std::move(refreshed);
                    current_blob_client = current_positional_client->blob_client.get();
                    continue;
                }
            }
            throw;
        }
    }
}

const AzureBlobStorage::BlobClient & ReadBufferFromAzureBlobStorage::getBlobClient() const
{
    std::call_once(blob_client_created, [this]
    {
        blob_client = std::make_unique<Azure::Storage::Blobs::BlobClient>(blob_container_client->GetBlobClient(path, version_id));
    });
    return *blob_client;
}

size_t ReadBufferFromAzureBlobStorage::readBigAt(char * to, size_t n, size_t range_begin, const std::function<bool(size_t)> & /*progress_callback*/) const
{
    SCOPE_FAIL({ ProfileEvents::increment(ProfileEvents::ReadBufferFromAzureRequestsFailed); });

    size_t initial_n = n;
    size_t sleep_time_with_backoff_milliseconds = 100;

    ProfileEventTimeIncrement<Microseconds> watch(ProfileEvents::ReadBufferFromAzureMicroseconds);

    /// A client refreshed by an earlier positional read is reused, so that each range does not first send the rejected credentials.
    PositionalClientPtr current_positional_client = getPositionalClient();
    const AzureBlobStorage::BlobClient * current_blob_client
        = current_positional_client ? current_positional_client->blob_client.get() : &getBlobClient();
    bool credentials_refreshed_locally = false;

    /// Grows by one when the credentials are refreshed, so that the retry after the refresh costs no attempt.
    size_t max_attempts = max_single_download_retries;
    for (size_t i = 0; i < max_attempts && n > 0; ++i)
    {
        size_t bytes_copied = 0;
        HTTPConnectionInfoScope connection_info_scope(blob_storage_log != nullptr);
        Stopwatch blob_log_watch;

        try
        {
            ProfileEvents::increment(ProfileEvents::AzureGetObject);
            if (blob_container_client->IsClientForDisk())
                ProfileEvents::increment(ProfileEvents::DiskAzureGetObject);

            Azure::Storage::Blobs::DownloadBlobOptions download_options;
            download_options.Range = {static_cast<int64_t>(range_begin), n};
            setAccessConditions(download_options);
            Azure::Core::Context azure_context = Azure::Core::Context().WithValue(PocoAzureHTTPClient::getSDKContextKeyForBufferRetry(), size_t{0});

            auto download_response = current_blob_client->Download(download_options, azure_context);
            checkReturnedRange(download_response.Value, range_begin, path);
            checkReturnedGeneration(download_response.Value.Details);

            /// Time-to-first-byte: just the `Download` API call, not data transfer.
            const UInt64 time_to_first_byte_microseconds = blob_log_watch.elapsedMicroseconds();

            setMetadataFromResponse(download_response.Value.Details, download_response.Value.BlobSize);

            std::unique_ptr<Azure::Core::IO::BodyStream> body_stream = std::move(download_response.Value.BodyStream);
            bytes_copied = body_stream->ReadToCount(reinterpret_cast<uint8_t *>(to), n, azure_context);
            chassert(bytes_copied <= n);

            LOG_TEST(log, "AzureBlobStorage readBigAt read bytes {}", bytes_copied);

            if (read_settings.remote_throttler)
                read_settings.remote_throttler->throttle(bytes_copied);

            /// Logged only after the body has been transferred, so that one request produces exactly one
            /// `Read` row: either this one, or the error row below if the body transfer or the throttler
            /// throws. Otherwise the success row would take the connection info and the error row of the
            /// same request would have none.
            if (blob_storage_log)
            {
                blob_storage_log->addEvent(
                    BlobStorageLogElement::EventType::Read,
                    /* bucket */ container_for_logging, /* remote_path */ path, /* local_path */ {},
                    n,
                    time_to_first_byte_microseconds,
                    /* error_code */ 0, /* error_message */ {});
            }
        }
        catch (const Azure::Core::RequestFailedException & e)
        {
            if (blob_storage_log)
            {
                blob_storage_log->addEvent(
                    BlobStorageLogElement::EventType::Read,
                    /* bucket */ container_for_logging, /* remote_path */ path, /* local_path */ {},
                    n,
                    blob_log_watch.elapsedMicroseconds(),
                    static_cast<Int32>(e.StatusCode), e.Message);
            }

            ProfileEvents::increment(ProfileEvents::ReadBufferFromAzureRequestsErrors);
            LOG_DEBUG(log, "Exception caught during Azure Download for file {} at offset {} at attempt {}/{}: {}", path, offset, i + 1, max_attempts, e.Message);

            if (!credentials_refreshed_locally)
            {
                if (auto refreshed = tryRefreshPositionalClient(e, current_positional_client))
                {
                    current_positional_client = std::move(refreshed);
                    current_blob_client = current_positional_client->blob_client.get();
                    credentials_refreshed_locally = true;
                    LOG_DEBUG(log, "Refreshed Azure credentials for {} after an authentication failure in readBigAt", path);
                    ++max_attempts; /// Don't count the refreshed retry against the budget (refresh happens at most once per request).
                    continue;
                }
            }

            rethrowIfGenerationChanged(e);
            if (i + 1 == max_attempts || !isRetryableAzureException(e))
                throw;

            sleepForMilliseconds(sleep_time_with_backoff_milliseconds);
            sleep_time_with_backoff_milliseconds *= 2;
        }
        catch (...)
        {
            if (blob_storage_log)
            {
                blob_storage_log->addEvent(
                    BlobStorageLogElement::EventType::Read,
                    /* bucket */ container_for_logging, /* remote_path */ path, /* local_path */ {},
                    n,
                    blob_log_watch.elapsedMicroseconds(),
                    static_cast<Int32>(getCurrentExceptionCode()), getCurrentExceptionMessage(false));
            }

            ProfileEvents::increment(ProfileEvents::ReadBufferFromAzureRequestsErrors);
            LOG_DEBUG(log, "Exception caught during Azure Download for file {} at attempt {}/{}: {}", path, i + 1, max_attempts, getCurrentExceptionMessage(false));
            /// It doesn't make sense to retry allocator errors, and a blob that has been replaced
            /// stays replaced.
            if (getCurrentExceptionCode() == ErrorCodes::CANNOT_ALLOCATE_MEMORY
                || getCurrentExceptionCode() == ErrorCodes::AZURE_OBJECT_CHANGED_DURING_READ)
                throw;

            if (i + 1 == max_attempts)
                throw;

            sleepForMilliseconds(sleep_time_with_backoff_milliseconds);
            sleep_time_with_backoff_milliseconds *= 2;
        }


        ProfileEvents::increment(ProfileEvents::ReadBufferFromAzureBytes, bytes_copied);

        range_begin += bytes_copied;
        to += bytes_copied;
        n -= bytes_copied;
    }

    return initial_n - n;
}

ObjectMetadata ReadBufferFromAzureBlobStorage::getObjectMetadataFromTheLastRequest() const
{
    if (!last_object_metadata.get()->has_value())
        throw Exception(ErrorCodes::NOT_INITIALIZED, "No Azure object metadata available because there were no successful requests");

    return last_object_metadata.get()->value();
}

void ReadBufferFromAzureBlobStorage::setMetadataFromResponse(const Azure::Storage::Blobs::Models::DownloadBlobDetails & details, size_t blob_size) const
{
    ObjectMetadata new_metadata;
    new_metadata.size_bytes = blob_size;
    new_metadata.etag = AzureBlobStorage::getETag(details.ETag, path);
    new_metadata.last_modified = static_cast<std::chrono::system_clock::time_point>(details.LastModified).time_since_epoch().count();
    if (!details.Metadata.empty())
    {
        for (const auto & [key, value] : details.Metadata)
            new_metadata.attributes[key] = value;
    }

    last_object_metadata.set(std::make_unique<std::optional<ObjectMetadata>>(std::move(new_metadata)));
}

}

#endif
