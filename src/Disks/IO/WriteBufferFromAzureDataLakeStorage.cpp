#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <base/sleep.h>

#include <Poco/URI.h>

#include <Disks/IO/WriteBufferFromAzureDataLakeStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/AzureBlobStorage/isRetryableAzureException.h>
#include <Common/getRandomASCIIString.h>
#include <Common/logger_useful.h>
#include <Common/Stopwatch.h>
#include <Common/HTTPConnectionInfo.h>

#include <azure/core/io/body_stream.hpp>
#include <azure/storage/common/storage_credential.hpp>
#include <azure/storage/files/datalake/datalake_options.hpp>


namespace ProfileEvents
{
    extern const Event AzureUpload;
    extern const Event WriteBufferFromAzureBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int AZURE_BLOB_STORAGE_ERROR;
}

namespace
{

Azure::Storage::Files::DataLake::DataLakeClientOptions toDataLakeOptions(
    const Azure::Storage::Blobs::BlobClientOptions & blob_client_options)
{
    Azure::Storage::Files::DataLake::DataLakeClientOptions out;
    static_cast<Azure::Core::_internal::ClientOptions &>(out)
        = static_cast<const Azure::Core::_internal::ClientOptions &>(blob_client_options);
    return out;
}

String prefixedBlobPath(const AzureBlobStorage::Endpoint & endpoint, const String & blob_path_)
{
    String full = endpoint.prefix;
    if (!full.empty() && !full.ends_with('/'))
        full += '/';
    full += blob_path_;
    return full;
}

/// Object keys are limited to 1024 bytes (see StorageObjectStorageSink::validateKey).
constexpr size_t MAX_BLOB_KEY_SIZE = 1024;
constexpr size_t MAX_STAGING_NAME_ATTEMPTS = 8;
constexpr size_t STAGING_SUFFIX_LENGTH = 16;

/// Whether the request may have taken effect. Unlike `isRetryableAzureException`, excludes 403, a definite answer.
bool isAmbiguousAzureFailure(const Azure::Core::RequestFailedException & e)
{
    return dynamic_cast<const Azure::Core::Http::TransportException *>(&e)
        || e.StatusCode == Azure::Core::Http::HttpStatusCode::RequestTimeout
        || e.StatusCode >= Azure::Core::Http::HttpStatusCode::InternalServerError;
}

/// A transport failure has no HTTP status, and its explanation is in `what`, followed by a stack trace.
String describeAzureFailure(const Azure::Core::RequestFailedException & e)
{
    if (dynamic_cast<const Azure::Core::Http::TransportException *>(&e))
    {
        const std::string_view what = e.what();
        return fmt::format("transport error: {}", what.substr(0, what.find(", Stack trace")));
    }
    return fmt::format("HTTP {}: {}", static_cast<int>(e.StatusCode), e.Message);
}

/// A 403 does not say which permission is missing.
const char * authorizationHint()
{
    return ". Writing an object stages it as a sibling and renames it onto the target, so the credential"
           " must be allowed to create and to rename within the directory";
}

}

String makeAdlsGen2StagingPath(const String & blob_path_, const String & random_suffix)
{
    /// A sibling of the final path, so directory-scoped credentials keep working.
    const String suffix = ".tmp." + random_suffix;
    if (suffix.size() >= MAX_BLOB_KEY_SIZE)
        return {};

    if (blob_path_.size() + suffix.size() <= MAX_BLOB_KEY_SIZE)
        return blob_path_ + suffix;

    /// Only the basename may be shortened: cutting into the parent would name another directory.
    const size_t slash = blob_path_.rfind('/');
    const size_t parent_size = slash == String::npos ? 0 : slash + 1;
    if (parent_size + suffix.size() >= MAX_BLOB_KEY_SIZE)
        return {};

    /// Keys must stay valid UTF-8, so cut at a character boundary.
    size_t basename_size = MAX_BLOB_KEY_SIZE - parent_size - suffix.size();
    while (basename_size > 0 && (static_cast<UInt8>(blob_path_[parent_size + basename_size]) & 0xC0) == 0x80)
        --basename_size;
    if (basename_size == 0)
        return {};
    return blob_path_.substr(0, parent_size + basename_size) + suffix;
}

String getAdlsGen2WriteHost(const String & host)
{
    /// OneLake serves reads from the Blob host but writes only from the DFS host.
    const String blob_suffix = ".blob.fabric.microsoft.com";
    const String dfs_suffix = ".dfs.fabric.microsoft.com";
    if (host.ends_with(blob_suffix))
        return host.substr(0, host.size() - blob_suffix.size()) + dfs_suffix;
    return host;
}

String buildAdlsGen2FileUrl(const AzureBlobStorage::Endpoint & endpoint, const String & blob_path_)
{
    Poco::URI uri(endpoint.getContainerEndpoint());
    uri.setHost(getAdlsGen2WriteHost(uri.getHost()));

    String path = uri.getPath();
    if (!path.empty() && path.back() != '/')
        path += '/';
    path += prefixedBlobPath(endpoint, blob_path_);
    uri.setPath(path);
    return uri.toString();
}

constexpr size_t ADLFS_MAX_RETRIES = 10;

bool isAdlsGen2Endpoint(const AzureBlobStorage::Endpoint & endpoint)
{
    /// Only real Microsoft Fabric / OneLake hosts, matched at a label boundary.
    const String host = Poco::URI(endpoint.storage_account_url).getHost();
    return host.ends_with(".dfs.fabric.microsoft.com") || host.ends_with(".blob.fabric.microsoft.com");
}

Azure::Storage::Files::DataLake::DataLakeFileClient makeAdlsGen2FileClient(
    const AzureBlobStorage::Endpoint & endpoint,
    const AzureBlobStorage::AuthMethod & auth_method,
    bool drop_credentials,
    const Azure::Storage::Blobs::BlobClientOptions & blob_client_options,
    const String & blob_path)
{
    using namespace Azure::Storage::Files::DataLake;
    auto datalake_options = toDataLakeOptions(blob_client_options);

    if (!endpoint.sas_auth.empty() || !endpoint.additional_params.empty() || drop_credentials)
        return DataLakeFileClient(buildAdlsGen2FileUrl(endpoint, blob_path), datalake_options);

    return std::visit(
        [&]<typename T>(const T & auth) -> DataLakeFileClient
        {
            if constexpr (std::is_same_v<T, AzureBlobStorage::ConnectionString>)
            {
                return DataLakeFileClient::CreateFromConnectionString(
                    auth.toUnderType(),
                    endpoint.container_name,
                    prefixedBlobPath(endpoint, blob_path),
                    datalake_options);
            }
            else
            {
                return DataLakeFileClient(buildAdlsGen2FileUrl(endpoint, blob_path), auth, datalake_options);
            }
        },
        auth_method);
}

namespace
{

String buildAdlsGen2FileSystemUrl(const AzureBlobStorage::Endpoint & endpoint)
{
    Poco::URI uri(endpoint.getContainerEndpoint());
    uri.setHost(getAdlsGen2WriteHost(uri.getHost()));
    return uri.toString();
}

/// `RenameFile` takes the first path segment as the destination file system by default, which is wrong for
/// `<host>/<account>/<container>`.
String adlsGen2FileSystemPath(
    const AzureBlobStorage::Endpoint & endpoint,
    const AzureBlobStorage::AuthMethod & auth_method)
{
    /// `storage_account_url` holds the connection string itself here, so it cannot be parsed as a URL.
    if (endpoint.sas_auth.empty() && endpoint.additional_params.empty()
        && std::holds_alternative<AzureBlobStorage::ConnectionString>(auth_method))
        return endpoint.container_name;

    String path = Poco::URI(buildAdlsGen2FileSystemUrl(endpoint)).getPath();
    while (path.starts_with('/'))
        path.erase(0, 1);
    return path;
}

}

Azure::Storage::Files::DataLake::DataLakeFileSystemClient makeAdlsGen2FileSystemClient(
    const AzureBlobStorage::Endpoint & endpoint,
    const AzureBlobStorage::AuthMethod & auth_method,
    bool drop_credentials,
    const Azure::Storage::Blobs::BlobClientOptions & blob_client_options,
    bool disable_sdk_retries)
{
    using namespace Azure::Storage::Files::DataLake;
    auto datalake_options = toDataLakeOptions(blob_client_options);
    if (disable_sdk_retries)
        datalake_options.Retry.MaxRetries = 0;

    if (!endpoint.sas_auth.empty() || !endpoint.additional_params.empty() || drop_credentials)
        return DataLakeFileSystemClient(buildAdlsGen2FileSystemUrl(endpoint), datalake_options);

    return std::visit(
        [&]<typename T>(const T & auth) -> DataLakeFileSystemClient
        {
            if constexpr (std::is_same_v<T, AzureBlobStorage::ConnectionString>)
            {
                return DataLakeFileSystemClient::CreateFromConnectionString(
                    auth.toUnderType(),
                    endpoint.container_name,
                    datalake_options);
            }
            else
            {
                return DataLakeFileSystemClient(buildAdlsGen2FileSystemUrl(endpoint), auth, datalake_options);
            }
        },
        auth_method);
}

String getAdlsGen2Url(const AzureBlobStorage::Endpoint & endpoint, const AzureBlobStorage::AuthMethod & auth_method)
{
    const auto * connection_string = std::get_if<AzureBlobStorage::ConnectionString>(&auth_method);
    if (connection_string && endpoint.sas_auth.empty() && endpoint.additional_params.empty())
        return Azure::Storage::_internal::ParseConnectionString(connection_string->toUnderType()).DataLakeServiceUrl.GetAbsoluteUrl();
    return buildAdlsGen2FileUrl(endpoint, /*blob_path=*/ "");
}

WriteBufferFromAzureDataLakeStorage::WriteBufferFromAzureDataLakeStorage(
    const AzureBlobStorage::Endpoint & endpoint_,
    const AzureBlobStorage::AuthMethod & auth_method_,
    bool drop_credentials_,
    const Azure::Storage::Blobs::BlobClientOptions & blob_client_options_,
    const String & blob_path_,
    size_t buf_size_,
    const WriteSettings & write_settings_,
    std::shared_ptr<const AzureBlobStorage::RequestSettings> settings_,
    const String & container_for_logging_,
    BlobStorageLogWriterPtr blob_log_,
    Azure::Storage::Metadata metadata_)
    : WriteBufferFromFileBase(buf_size_, nullptr, 0)
    , log(getLogger("WriteBufferFromAzureDataLakeStorage"))
    , staging_fs_client(makeAdlsGen2FileSystemClient(
          endpoint_, auth_method_, drop_credentials_, blob_client_options_, /*disable_sdk_retries=*/ false))
    , publish_client(makeAdlsGen2FileSystemClient(
          endpoint_, auth_method_, drop_credentials_, blob_client_options_, /*disable_sdk_retries=*/ true))
    , publish_filesystem_path(adlsGen2FileSystemPath(endpoint_, auth_method_))
    , blob_path(blob_path_)
    , prefixed_blob_path(prefixedBlobPath(endpoint_, blob_path_))
    , write_settings(write_settings_)
    , max_unexpected_write_error_retries(settings_->max_unexpected_write_error_retries)
    , container_for_logging(container_for_logging_)
    , blob_log(std::move(blob_log_))
    , metadata(std::move(metadata_))
{
}

WriteBufferFromAzureDataLakeStorage::~WriteBufferFromAzureDataLakeStorage()
{
    /// A caller that throws between `next` and `finalize`, or drops the buffer, does not reach `cancelImpl`.
    if (file_created && !published)
    {
        LOG_WARNING(log, "WriteBufferFromAzureDataLakeStorage for `{}` was neither published nor cleaned up, "
                    "removing the staging object in the destructor.", blob_path);
        cleanupStaging();
    }

    if (publish_outcome_unknown)
    {
        LOG_INFO(log, "Outcome of publishing ADLS Gen2 file `{}` is unknown. It holds either its previous "
                 "contents or the new ones, never a partial object.", blob_path);
    }
    else if (published && (canceled || !finalized))
    {
        /// `preFinalize` publishes before `finalized` is set.
        LOG_INFO(log, "WriteBufferFromAzureDataLakeStorage for `{}` was {} after publishing. The file "
                 "holds the new contents.",
                 blob_path, canceled ? "canceled" : "dropped without being finalized");
    }
    else if (canceled)
    {
        LOG_INFO(log, "WriteBufferFromAzureDataLakeStorage was canceled. File `{}` is unchanged.", blob_path);
    }
    else if (!finalized)
    {
        LOG_INFO(log, "WriteBufferFromAzureDataLakeStorage is not finalized in destructor. File `{}` was not written to ADLS Gen2.", blob_path);
    }
}

void WriteBufferFromAzureDataLakeStorage::buildStagingClients()
{
    file_client.emplace(staging_fs_client.GetFileClient(staging_path));
    flush_client.emplace(publish_client.GetFileClient(staging_path));
}

void WriteBufferFromAzureDataLakeStorage::runWithRetries(
    const std::function<void()> & op,
    const char * what,
    BlobStorageLogElement::EventType event_type,
    size_t data_size)
{
    auto log_event = [&](Int32 error_code, const String & error_message, size_t elapsed_us)
    {
        if (blob_log)
            blob_log->addEvent(
                event_type,
                /* bucket */ container_for_logging,
                /* remote_path */ blob_path,
                /* local_path */ {},
                /* data_size */ data_size,
                /* elapsed_microseconds */ elapsed_us,
                error_code,
                error_message);
    };

    /// One row is written for the whole retry sequence, so when the operation is retried the
    /// connection columns of that row report zeroes: its elapsed time covers every attempt, and no
    /// single socket describes it.
    HTTPConnectionInfoScope connection_info_scope(blob_log != nullptr);
    Stopwatch watch;
    size_t backoff_ms = 100;
    for (size_t attempt = 1; attempt < ADLFS_MAX_RETRIES; ++attempt)
    {
        LOG_TRACE(log, "ADLS Gen2 {} attempt {} for `{}`", what, attempt, blob_path);
        try
        {
            op();
            log_event(/*error_code=*/ 0, /*error_message=*/ {}, watch.elapsedMicroseconds());
            LOG_TRACE(log, "ADLS Gen2 {} attempt {} for `{}` succeeded", what, attempt, blob_path);
            return;
        }
        catch (const Azure::Core::RequestFailedException & e)
        {
            const bool retryable = isRetryableAzureException(e);
            if (!retryable || attempt >= max_unexpected_write_error_retries)
            {
                log_event(getAzureErrorCodeForLog(e), e.Message, watch.elapsedMicroseconds());
                throw Exception(
                    ErrorCodes::AZURE_BLOB_STORAGE_ERROR,
                    "ADLS Gen2 {} failed for `{}`: {}{}",
                    what,
                    blob_path,
                    describeAzureFailure(e),
                    e.StatusCode == Azure::Core::Http::HttpStatusCode::Forbidden ? authorizationHint() : "");
            }

            LOG_WARNING(log, "ADLS Gen2 {} attempt {} for `{}` failed: {}. Retrying after {} ms.",
                what, attempt, blob_path, describeAzureFailure(e), backoff_ms);

            sleepForMilliseconds(backoff_ms);
            backoff_ms *= 2;
        }
    }
    log_event(static_cast<Int32>(ErrorCodes::AZURE_BLOB_STORAGE_ERROR), "retries exhausted", watch.elapsedMicroseconds());
    throw Exception(
        ErrorCodes::AZURE_BLOB_STORAGE_ERROR,
        "ADLS Gen2 {} failed for `{}`",
        what,
        blob_path);
}

void WriteBufferFromAzureDataLakeStorage::runOnceRetryingForbidden(
    const std::function<void()> & op,
    const char * what,
    BlobStorageLogElement::EventType event_type)
{
    auto log_event = [&](Int32 error_code, const String & error_message, size_t elapsed_us)
    {
        if (blob_log)
            blob_log->addEvent(
                event_type,
                /* bucket */ container_for_logging,
                /* remote_path */ blob_path,
                /* local_path */ {},
                /* data_size */ 0,
                /* elapsed_microseconds */ elapsed_us,
                error_code,
                error_message);
    };

    HTTPConnectionInfoScope connection_info_scope(blob_log != nullptr);
    Stopwatch watch;
    size_t backoff_ms = 100;
    for (size_t attempt = 1;; ++attempt)
    {
        try
        {
            op();
            log_event(/*error_code=*/ 0, /*error_message=*/ {}, watch.elapsedMicroseconds());
            return;
        }
        catch (const Azure::Core::RequestFailedException & e)
        {
            /// A 403 changes nothing, so it is safe to repeat, and `IDisk::checkAccess` relies on that while Azure is
            /// still provisioning access.
            const bool retryable = write_settings.is_initial_access_check
                && e.StatusCode == Azure::Core::Http::HttpStatusCode::Forbidden;
            if (!retryable || attempt >= max_unexpected_write_error_retries)
            {
                log_event(getAzureErrorCodeForLog(e), e.Message, watch.elapsedMicroseconds());
                throw;
            }

            LOG_WARNING(log, "ADLS Gen2 {} attempt {} for `{}` failed: HTTP {}: {}. Retrying after {} ms.",
                what, attempt, blob_path, static_cast<int>(e.StatusCode), e.Message, backoff_ms);

            sleepForMilliseconds(backoff_ms);
            backoff_ms *= 2;
        }
    }
}

void WriteBufferFromAzureDataLakeStorage::ensureCreated()
{
    if (file_created)
        return;

    Azure::Storage::Files::DataLake::CreateFileOptions create_options;
    /// The rename sends no `x-ms-properties`, so the service keeps this metadata on the published file.
    create_options.Metadata = metadata;

    for (size_t attempt = 1; !file_created; ++attempt)
    {
        staging_path = makeAdlsGen2StagingPath(prefixed_blob_path, getRandomASCIIString(STAGING_SUFFIX_LENGTH));
        if (staging_path.empty())
            throw Exception(
                ErrorCodes::AZURE_BLOB_STORAGE_ERROR,
                "Cannot stage a write to ADLS Gen2 file `{}`: the object key is too long to append a "
                "staging suffix within the {}-byte limit. Staging is a sibling of the target, so only "
                "the file name can be shortened: a shorter parent directory is what makes room",
                blob_path, MAX_BLOB_KEY_SIZE);
        buildStagingClients();

        LOG_TRACE(log, "Entering Create for ADLS Gen2 staging file `{}` (target `{}`)", staging_path, blob_path);
        bool created = false;
        runWithRetries(
            [&]()
            {
                /// Nothing reserves the staging name, so a user object may already occupy it.
                auto response = file_client->CreateIfNotExists(create_options);
                created = response.Value.Created;
                if (created)
                    staging_etag = response.Value.ETag;
            },
            "Create",
            BlobStorageLogElement::EventType::MultiPartUploadCreate,
            /*data_size=*/ 0);

        if (created)
        {
            file_created = true;
            break;
        }

        /// A create whose response was lost ends here too, and nothing tells its object from a foreign one.
        LOG_WARNING(log, "ADLS Gen2 staging file `{}` already exists, using a different name. "
                    "If this write created it and lost the response, that object is left behind.", staging_path);

        if (attempt >= MAX_STAGING_NAME_ATTEMPTS)
            throw Exception(
                ErrorCodes::AZURE_BLOB_STORAGE_ERROR,
                "Cannot stage a write to ADLS Gen2 file `{}`: {} generated staging names were all taken",
                blob_path, attempt);
    }

    LOG_DEBUG(log, "Created ADLS Gen2 staging file `{}` for `{}`", staging_path, blob_path);
}

void WriteBufferFromAzureDataLakeStorage::flushStaging()
{
    Azure::Storage::Files::DataLake::FlushFileOptions flush_options;
    flush_options.AccessConditions.IfMatch = staging_etag;

    LOG_TRACE(log, "Entering Flush for ADLS Gen2 staging file `{}`", staging_path);
    try
    {
        /// A flush changes the ETag, so a repeat under the same condition can only fail.
        runOnceRetryingForbidden(
            [&]()
            {
                auto response = flush_client->Flush(bytes_appended, flush_options);
                staging_etag = response.Value.ETag;
            },
            "Flush",
            BlobStorageLogElement::EventType::MultiPartUploadComplete);
    }
    catch (const Azure::Core::RequestFailedException & e)
    {
        if (isAmbiguousAzureFailure(e))
        {
            flush_outcome_unknown = true;
            LOG_WARNING(log, "Outcome of the flush of ADLS Gen2 staging file `{}` is unknown.", staging_path);
        }

        throw Exception(
            ErrorCodes::AZURE_BLOB_STORAGE_ERROR,
            "ADLS Gen2 Flush failed for `{}`: {}{}",
            staging_path, describeAzureFailure(e),
            e.StatusCode == Azure::Core::Http::HttpStatusCode::Forbidden ? authorizationHint() : "");
    }
}

void WriteBufferFromAzureDataLakeStorage::publish()
{
    Azure::Storage::Files::DataLake::RenameFileOptions rename_options;
    rename_options.DestinationFileSystem = publish_filesystem_path;
    /// `AccessConditions` apply to the target, `SourceAccessConditions` to the staging object.
    if (!write_settings.object_storage_write_if_none_match.empty())
        rename_options.AccessConditions.IfNoneMatch = Azure::ETag(write_settings.object_storage_write_if_none_match);
    if (!write_settings.object_storage_write_if_match.empty())
        rename_options.AccessConditions.IfMatch = Azure::ETag(write_settings.object_storage_write_if_match);
    rename_options.SourceAccessConditions.IfMatch = staging_etag;

    LOG_TRACE(log, "Publishing ADLS Gen2 file `{}` from staging `{}`", blob_path, staging_path);
    try
    {
        runOnceRetryingForbidden(
            [&]() { publish_client.RenameFile(staging_path, prefixed_blob_path, rename_options); },
            "Rename",
            BlobStorageLogElement::EventType::MultiPartUploadComplete);
    }
    catch (const Azure::Core::RequestFailedException & e)
    {
        if (isAmbiguousAzureFailure(e))
        {
            /// A rename is a move: a repeat of one that took effect finds no source.
            publish_outcome_unknown = true;
            throw Exception(
                ErrorCodes::AZURE_BLOB_STORAGE_ERROR,
                "ADLS Gen2 commit status unknown for `{}`: publishing failed with {}. The write "
                "may or may not have been published; the file holds either its previous contents or the "
                "new ones, never a partial object. Read it back to see which, then retry if needed.",
                blob_path, describeAzureFailure(e));
        }

        throw Exception(
            ErrorCodes::AZURE_BLOB_STORAGE_ERROR,
            "ADLS Gen2 Rename failed for `{}`: {}{}",
            blob_path, describeAzureFailure(e),
            e.StatusCode == Azure::Core::Http::HttpStatusCode::Forbidden ? authorizationHint() : "");
    }

    published = true;
    LOG_DEBUG(log, "Published ADLS Gen2 file `{}` ({} bytes)", blob_path, bytes_appended);
}

void WriteBufferFromAzureDataLakeStorage::cleanupStaging() noexcept
{
    if (!file_created || published)
        return;

    try
    {
        LOG_INFO(log, "Deleting staging ADLS Gen2 file `{}` for unpublished write to `{}`", staging_path, blob_path);
        Azure::Storage::Files::DataLake::DeleteFileOptions delete_options;
        /// After an ambiguous rename the name may be free, so a foreign object may hold it. An unknown flush outcome is never
        /// followed by a rename, so the name was not freed, but the flush may have moved the ETag past `staging_etag`.
        if (!flush_outcome_unknown)
            delete_options.AccessConditions.IfMatch = staging_etag;
        file_client->DeleteIfExists(delete_options);
        file_created = false;
    }
    catch (const Azure::Core::RequestFailedException & e)
    {
        if (e.StatusCode == Azure::Core::Http::HttpStatusCode::PreconditionFailed)
        {
            LOG_WARNING(log, "Not deleting staging ADLS Gen2 file `{}`: it no longer holds the object "
                        "written here. Leaving it in place.", staging_path);
            file_created = false;
            return;
        }
        /// `file_created` stays set, so the destructor tries once more.
        tryLogCurrentException(log, fmt::format("Failed to delete staging ADLS Gen2 file `{}`", staging_path));
    }
    catch (...)
    {
        tryLogCurrentException(log, fmt::format("Failed to delete staging ADLS Gen2 file `{}`", staging_path));
    }
}

void WriteBufferFromAzureDataLakeStorage::appendBufferedData()
{
    const size_t to_append = offset();
    if (to_append == 0)
        return;

    ensureCreated();

    const auto * data_ptr = reinterpret_cast<const uint8_t *>(working_buffer.begin());
    const int64_t offset_for_append = bytes_appended;

    ProfileEvents::increment(ProfileEvents::AzureUpload);
    ProfileEvents::increment(ProfileEvents::WriteBufferFromAzureBytes, to_append);

    LOG_TRACE(log, "Entering Append for `{}`: offset={}, len={}", staging_path, offset_for_append, to_append);
    /// `Append` accepts no ETag condition. A substituted object is refused by the flush.
    runWithRetries(
        [&]()
        {
            Azure::Core::IO::MemoryBodyStream stream(data_ptr, to_append);
            file_client->Append(stream, offset_for_append);
        },
        "Append",
        BlobStorageLogElement::EventType::MultiPartUploadWrite,
        to_append);

    bytes_appended += static_cast<int64_t>(to_append);
    LOG_TRACE(log, "Appended for `{}`: bytes_appended={}", staging_path, bytes_appended);
}

void WriteBufferFromAzureDataLakeStorage::nextImpl()
{
    if (is_prefinalized)
        throw Exception(
            ErrorCodes::AZURE_BLOB_STORAGE_ERROR,
            "Cannot write to prefinalized buffer for ADLS Gen2, the file `{}` has already been flushed",
            blob_path);

    appendBufferedData();
}

void WriteBufferFromAzureDataLakeStorage::preFinalize()
{
    if (is_prefinalized)
        return;

    LOG_DEBUG(log, "Entering preFinalize for ADLS Gen2 file `{}`", blob_path);
    next();

    is_prefinalized = true;
    WriteBuffer::set(fake_buffer_when_prefinalized, sizeof(fake_buffer_when_prefinalized));
    /// A write with no data still has to replace the target.
    ensureCreated();
    flushStaging();
    LOG_DEBUG(log, "Flushed ADLS Gen2 staging file `{}` ({} bytes)", staging_path, bytes_appended);
    publish();
}

void WriteBufferFromAzureDataLakeStorage::finalizeImpl()
{
    if (!is_prefinalized)
        preFinalize();
}

void WriteBufferFromAzureDataLakeStorage::cancelImpl() noexcept
{
    WriteBufferFromFileBase::cancelImpl();

    cleanupStaging();
}

}

#endif
