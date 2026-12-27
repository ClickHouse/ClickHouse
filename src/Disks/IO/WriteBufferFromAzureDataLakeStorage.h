#pragma once

#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <memory>
#include <optional>

#include <IO/WriteBufferFromFileBase.h>
#include <IO/WriteBuffer.h>
#include <IO/WriteSettings.h>
#include <Common/BlobStorageLogWriter.h>
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureObjectStorage.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>

#include <azure/storage/files/datalake/datalake_file_client.hpp>
#include <azure/storage/files/datalake/datalake_file_system_client.hpp>

namespace DB
{

/// Writes a Microsoft Fabric / OneLake (ADLS Gen2) object: stages it in a sibling object, then publishes it with one
/// atomic rename, so the target never holds partial content.
class WriteBufferFromAzureDataLakeStorage : public WriteBufferFromFileBase
{
public:
    WriteBufferFromAzureDataLakeStorage(
        const AzureBlobStorage::Endpoint & endpoint_,
        const AzureBlobStorage::AuthMethod & auth_method_,
        bool drop_credentials_,
        const Azure::Storage::Blobs::BlobClientOptions & blob_client_options_,
        const String & blob_path_,
        size_t buf_size_,
        const WriteSettings & write_settings_,
        std::shared_ptr<const AzureBlobStorage::RequestSettings> settings_,
        const String & container_for_logging_ = {},
        BlobStorageLogWriterPtr blob_log_ = {},
        Azure::Storage::Metadata metadata_ = {});

    ~WriteBufferFromAzureDataLakeStorage() override;

    void nextImpl() override;
    void finalizeImpl() override;
    void preFinalize() override;
    void cancelImpl() noexcept override;
    std::string getFileName() const override { return blob_path; }
    void sync() override { next(); }

private:
    void ensureCreated();
    void appendBufferedData();
    void flushStaging();
    /// Renames the staging object onto the target.
    void publish();
    void cleanupStaging() noexcept;
    void runWithRetries(
        const std::function<void()> & op,
        const char * what,
        BlobStorageLogElement::EventType event_type,
        size_t data_size);
    /// For requests that are not idempotent.
    void runOnceRetryingForbidden(
        const std::function<void()> & op,
        const char * what,
        BlobStorageLogElement::EventType event_type);

    void buildStagingClients();

    LoggerPtr log;

    /// `publish_client` has the SDK retries disabled: neither the flush nor the rename is idempotent.
    Azure::Storage::Files::DataLake::DataLakeFileSystemClient staging_fs_client;
    Azure::Storage::Files::DataLake::DataLakeFileSystemClient publish_client;
    const std::string publish_filesystem_path;
    const std::string blob_path;
    const std::string prefixed_blob_path;
    std::string staging_path;
    /// Both address the staging object, `flush_client` without SDK retries.
    std::optional<Azure::Storage::Files::DataLake::DataLakeFileClient> file_client;
    std::optional<Azure::Storage::Files::DataLake::DataLakeFileClient> flush_client;
    /// Set by the creation of the staging object and refreshed by the flush.
    Azure::ETag staging_etag;
    const WriteSettings write_settings;
    const size_t max_unexpected_write_error_retries;

    bool file_created = false;
    bool is_prefinalized = false;
    bool published = false;
    bool publish_outcome_unknown = false;
    /// The flush may have taken effect, and then `staging_etag` is stale.
    bool flush_outcome_unknown = false;
    int64_t bytes_appended = 0;

    char fake_buffer_when_prefinalized[1] = {};

    String container_for_logging;
    BlobStorageLogWriterPtr blob_log;
    const Azure::Storage::Metadata metadata;
};

/// `drop_credentials` ignores `auth_method` and builds a client that sends no credentials.
Azure::Storage::Files::DataLake::DataLakeFileClient makeAdlsGen2FileClient(
    const AzureBlobStorage::Endpoint & endpoint,
    const AzureBlobStorage::AuthMethod & auth_method,
    bool drop_credentials,
    const Azure::Storage::Blobs::BlobClientOptions & blob_client_options,
    const String & blob_path);

/// The paths passed to this client must include the endpoint prefix.
Azure::Storage::Files::DataLake::DataLakeFileSystemClient makeAdlsGen2FileSystemClient(
    const AzureBlobStorage::Endpoint & endpoint,
    const AzureBlobStorage::AuthMethod & auth_method,
    bool drop_credentials,
    const Azure::Storage::Blobs::BlobClientOptions & blob_client_options,
    bool disable_sdk_retries);

bool isAdlsGen2Endpoint(const AzureBlobStorage::Endpoint & endpoint);

/// The host that the clients of both functions above, built from a URL on `host`, send requests to.
String getAdlsGen2WriteHost(const String & host);

/// The URL of the service that the clients of both functions above send requests to.
String getAdlsGen2Url(const AzureBlobStorage::Endpoint & endpoint, const AzureBlobStorage::AuthMethod & auth_method);

/// A sibling of `blob_path`, or an empty string if no suffix fits the key limit. Exposed for unit testing.
String makeAdlsGen2StagingPath(const String & blob_path, const String & random_suffix);

/// Build the ADLS Gen2 (DFS) write URL for a blob path. Exposed for unit testing.
String buildAdlsGen2FileUrl(const AzureBlobStorage::Endpoint & endpoint, const String & blob_path);

}

#endif
