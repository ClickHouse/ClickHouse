#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <base/sleep.h>

#include <Poco/URI.h>

#include <Disks/IO/WriteBufferFromAzureDataLakeStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <IO/AzureBlobStorage/isRetryableAzureException.h>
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
    Azure::Storage::Metadata metadata_,
    FileClientRefreshCallback credentials_refresh_callback_)
    : WriteBufferFromFileBase(buf_size_, nullptr, 0)
    , log(getLogger("WriteBufferFromAzureDataLakeStorage"))
    , file_client(makeAdlsGen2FileClient(endpoint_, auth_method_, drop_credentials_, blob_client_options_, blob_path_))
    , blob_path(blob_path_)
    , write_settings(write_settings_)
    , max_unexpected_write_error_retries(settings_->max_unexpected_write_error_retries)
    , credentials_refresh_callback(std::move(credentials_refresh_callback_))
    , container_for_logging(container_for_logging_)
    , blob_log(std::move(blob_log_))
    , metadata(std::move(metadata_))
{
}

WriteBufferFromAzureDataLakeStorage::~WriteBufferFromAzureDataLakeStorage()
{
    if (canceled)
    {
        LOG_INFO(log, "WriteBufferFromAzureDataLakeStorage was canceled. File `{}` may be left in an incomplete state.", blob_path);
    }
    else if (!finalized)
    {
        LOG_INFO(log, "WriteBufferFromAzureDataLakeStorage is not finalized in destructor. File `{}` may not be written to ADLS Gen2.", blob_path);
    }
}

bool WriteBufferFromAzureDataLakeStorage::tryRefreshCredentials(const Azure::Core::RequestFailedException & e, bool & refreshed_in_request)
{
    if (refreshed_in_request || !credentials_refresh_callback || !isAzureAccessTokenExpiredError(e))
        return false;

    auto new_file_client = credentials_refresh_callback();
    if (!new_file_client)
        return false;

    file_client = std::move(*new_file_client);
    refreshed_in_request = true;
    LOG_DEBUG(log, "Refreshed Azure credentials for `{}` after an authentication failure", blob_path);
    return true;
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
    bool credentials_refreshed = false;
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
            /// Credentials are refreshed at most once per request, so the retry after it costs no attempt.
            if (tryRefreshCredentials(e, credentials_refreshed))
            {
                --attempt;
                continue;
            }

            const bool retryable = isRetryableAzureException(e);
            if (!retryable || attempt >= max_unexpected_write_error_retries)
            {
                log_event(static_cast<Int32>(e.StatusCode), e.Message, watch.elapsedMicroseconds());
                throw Exception(
                    ErrorCodes::AZURE_BLOB_STORAGE_ERROR,
                    "ADLS Gen2 {} failed for `{}`: HTTP {}: {}",
                    what,
                    blob_path,
                    static_cast<int>(e.StatusCode),
                    e.Message);
            }

            LOG_WARNING(log, "ADLS Gen2 {} attempt {} for `{}` failed: HTTP {}: {}. Retrying after {} ms.",
                what, attempt, blob_path, static_cast<int>(e.StatusCode), e.Message, backoff_ms);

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

void WriteBufferFromAzureDataLakeStorage::ensureCreated()
{
    if (file_created)
        return;

    Azure::Storage::Files::DataLake::CreateFileOptions create_options;
    create_options.Metadata = metadata;
    if (!write_settings.object_storage_write_if_none_match.empty())
        create_options.AccessConditions.IfNoneMatch = Azure::ETag(write_settings.object_storage_write_if_none_match);
    if (!write_settings.object_storage_write_if_match.empty())
        create_options.AccessConditions.IfMatch = Azure::ETag(write_settings.object_storage_write_if_match);

    LOG_TRACE(log, "Entering Create for ADLS Gen2 file `{}`", blob_path);
    runWithRetries(
        [&]() { file_client.Create(create_options); },
        "Create",
        BlobStorageLogElement::EventType::MultiPartUploadCreate,
        /*data_size=*/ 0);
    file_created = true;
    LOG_DEBUG(log, "Created ADLS Gen2 file `{}`", blob_path);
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

    LOG_TRACE(log, "Entering Append for `{}`: offset={}, len={}", blob_path, offset_for_append, to_append);
    runWithRetries(
        [&]()
        {
            Azure::Core::IO::MemoryBodyStream stream(data_ptr, to_append);
            file_client.Append(stream, offset_for_append);
        },
        "Append",
        BlobStorageLogElement::EventType::MultiPartUploadWrite,
        to_append);

    bytes_appended += static_cast<int64_t>(to_append);
    LOG_TRACE(log, "Appended for `{}`: bytes_appended={}", blob_path, bytes_appended);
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
    ensureCreated();
    runWithRetries(
        [&]() { file_client.Flush(bytes_appended); },
        "Flush",
        BlobStorageLogElement::EventType::MultiPartUploadComplete,
        /*data_size=*/ 0);
    LOG_DEBUG(log, "Flushed ADLS Gen2 file `{}` ({} bytes)", blob_path, bytes_appended);
}

void WriteBufferFromAzureDataLakeStorage::finalizeImpl()
{
    if (!is_prefinalized)
        preFinalize();
}

void WriteBufferFromAzureDataLakeStorage::cancelImpl() noexcept
{
    WriteBufferFromFileBase::cancelImpl();

    if (file_created && !finalized)
    {
        try
        {
            LOG_INFO(log, "Deleting incomplete ADLS Gen2 file `{}` after cancel", blob_path);
            runWithRetries(
                [&]() { file_client.DeleteIfExists(); },
                "DeleteIfExists",
                BlobStorageLogElement::EventType::Delete,
                /*data_size=*/ 0);
        }
        catch (...)
        {
            tryLogCurrentException(log, fmt::format("Failed to delete incomplete ADLS Gen2 file `{}`", blob_path));
        }
    }
}

}

#endif
