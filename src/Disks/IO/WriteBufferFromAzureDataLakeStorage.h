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

namespace DB
{

class WriteBufferFromAzureDataLakeStorage : public WriteBufferFromFileBase
{
public:
    using FileClientRefreshCallback = std::function<std::optional<Azure::Storage::Files::DataLake::DataLakeFileClient>()>;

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
        Azure::Storage::Metadata metadata_ = {},
        FileClientRefreshCallback credentials_refresh_callback_ = {});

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
    void runWithRetries(
        const std::function<void()> & op,
        const char * what,
        BlobStorageLogElement::EventType event_type,
        size_t data_size);

    /// `refreshed_in_request` bounds refreshes to one per `runWithRetries` call.
    bool tryRefreshCredentials(const Azure::Core::RequestFailedException & e, bool & refreshed_in_request);

    LoggerPtr log;

    Azure::Storage::Files::DataLake::DataLakeFileClient file_client;
    const std::string blob_path;
    const WriteSettings write_settings;
    const size_t max_unexpected_write_error_retries;

    const FileClientRefreshCallback credentials_refresh_callback;

    bool file_created = false;
    bool is_prefinalized = false;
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

bool isAdlsGen2Endpoint(const AzureBlobStorage::Endpoint & endpoint);

/// The host that the clients of `makeAdlsGen2FileClient` built from a URL on `host` send requests to.
String getAdlsGen2WriteHost(const String & host);

/// The URL of the service that the clients of `makeAdlsGen2FileClient` send requests to.
String getAdlsGen2Url(const AzureBlobStorage::Endpoint & endpoint, const AzureBlobStorage::AuthMethod & auth_method);

/// Build the ADLS Gen2 (DFS) write URL for a blob path. Exposed for unit testing.
String buildAdlsGen2FileUrl(const AzureBlobStorage::Endpoint & endpoint, const String & blob_path);

}

#endif
