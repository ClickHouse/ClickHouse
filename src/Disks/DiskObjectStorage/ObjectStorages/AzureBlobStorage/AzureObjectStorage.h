#pragma once
#include "config.h"

#if USE_AZURE_BLOB_STORAGE

#include <Disks/IO/ReadBufferFromRemoteFSGather.h>
#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Common/BlobStorageLogWriter.h>
#include <Common/MultiVersion.h>
#include <base/defines.h>
#include <azure/storage/blobs.hpp>
#include <azure/storage/files/datalake/datalake_file_client.hpp>
#include <azure/core/http/curl_transport.hpp>
#include <Disks/DiskObjectStorage/ObjectStorages/AzureBlobStorage/AzureBlobStorageCommon.h>

namespace Poco
{
class Logger;
class URI;
}

namespace DB
{

class AzureObjectStorage : public IObjectStorage
{
public:
    using ClientPtr = std::unique_ptr<AzureBlobStorage::ContainerClient>;
    using SettingsPtr = std::unique_ptr<AzureBlobStorage::RequestSettings>;

    /// Where the objects of a storage are, as reported by `getObjectsNamespace` and `getDescription`.
    struct ObjectsLocation
    {
        /// Container and prefix.
        String objects_namespace;
        /// The source url without container and prefix, because in Azure there are no limitations for operations
        /// between different containers.
        String description;
    };

    /// The location of a storage configured with `params`, as a disk is.
    static ObjectsLocation getObjectsLocation(const AzureBlobStorage::ConnectionParams & params);

    AzureObjectStorage(
        const String & name_,
        ClientPtr && client_,
        SettingsPtr && settings_,
        const AzureBlobStorage::ConnectionParams & connection_params_,
        const String & object_namespace_,
        const String & description_,
        const String & common_key_prefix_,
        const String & blob_version_id_ = {},
        AzureBlobStorage::ConnectionParamsRefreshCallback credentials_refresh_callback_ = {},
        StorageCredentialsProviderPtr credentials_provider_ = nullptr);

    void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override;

    /// Sanitizer build may crash with max_keys=1; this looks like a false positive.
    ObjectStorageIteratorPtr iterate(
        const std::string & path_prefix,
        size_t max_keys,
        bool with_tags,
        const std::optional<std::string> & start_after) const override;

    std::string getName() const override { return "Azure"; }

    std::string getDiskName() const override { return name; }

    ObjectStorageType getType() const override { return ObjectStorageType::Azure; }

    std::string getRootPrefix() const override { return objects_location.get()->objects_namespace; }

    /// Object keys are unique within the object namespace (container + prefix).
    std::string getCommonKeyPrefix() const override { return common_key_prefix; }

    std::string getDescription() const override { return objects_location.get()->description; }

    std::string getDataLocation() const override
    {
        /// The query can have a SAS token.
        const String description = getDescription();
        return description.substr(0, description.find('?'));
    }

    /// The version of a blob that the reads and the metadata requests are made for (the `version_id` argument of
    /// `azureBlobStorage`), or an empty string for the current version. Writes and removals do not use it.
    const String & getBlobVersionId() const { return blob_version_id; }

    bool exists(const StoredObject & object) const override;

    /// Callers obtain tokens from it directly, bypassing the client, so a restricted server identity is never handed out.
    AzureBlobStorage::AuthMethod getAzureBlobStorageAuthMethod() const override { return connection_params->get()->getPermittedAuthMethod(); }

    std::unique_ptr<ReadBufferFromFileBase> readObject( /// NOLINT
        const StoredObject & object,
        const ReadSettings & read_settings,
        std::optional<size_t> read_hint = {},
        bool use_external_buffer = false,
        bool restrict_seek = false) const override;

    SmallObjectDataWithMetadata readSmallObjectAndGetObjectMetadata( /// NOLINT
        const StoredObject & object,
        const ReadSettings & read_settings,
        size_t max_size_bytes,
        std::optional<size_t> read_hint = {}) const override;

    /// Open the file for write and return WriteBufferFromFileBase object.
    std::unique_ptr<WriteBufferFromFileBase> writeObject( /// NOLINT
        const StoredObject & object,
        WriteMode mode,
        std::optional<ObjectAttributes> attributes = {},
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        const WriteSettings & write_settings = {}) override;

    void removeObjectIfExists(const StoredObject & object) override;

    void removeObjectsIfExist( /// NOLINT
        const StoredObjects & objects,
        StoredObjects * successful_objects = nullptr) override;

    void tagObjects( /// NOLINT
        const StoredObjects & objects,
        const std::string & tag_key,
        const std::string & tag_value,
        StoredObjects * successful_objects = nullptr) override;

    ObjectMetadata getObjectMetadata(const std::string & path, bool with_tags) const override;

    std::optional<ObjectMetadata> tryGetObjectMetadata(const std::string & path, bool with_tags) const override;

    void copyObject( /// NOLINT
        const StoredObject & object_from,
        const StoredObject & object_to,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::optional<ObjectAttributes> object_to_attributes = {}) override;

    void shutdown() override {}

    void startup() override {}

    void applyNewSettings(
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        ContextPtr context,
        const ApplyNewSettingsOptions & options) override;

    String getObjectsNamespace() const override { return objects_location.get()->objects_namespace; }

    /// The client and the namespace it reaches, read together: `applyNewSettings` replaces both together.
    struct ClientAndNamespace
    {
        std::shared_ptr<const AzureBlobStorage::ContainerClient> client;
        String objects_namespace;
    };
    [[nodiscard]] ClientAndNamespace getClientAndNamespace() const;

    ObjectStorageKeyGeneratorPtr createKeyGenerator() const override;

    bool isRemote() const override { return true; }

    void checkRemoteHostFilter(const RemoteHostFilter & filter) const override;

    /// The URLs `remote_url_allow_hosts` must allow for a storage with these parameters, without path and query.
    static std::vector<Poco::URI> getURIsForRemoteHostFilter(const AzureBlobStorage::ConnectionParams & params);

    std::shared_ptr<const AzureBlobStorage::RequestSettings> getSettings() const  { return settings.get(); }
    std::shared_ptr<const AzureBlobStorage::ContainerClient> getAzureBlobStorageClient() const override { return client->get(); }
    std::shared_ptr<const AzureBlobStorage::ConnectionParams> getAzureBlobStorageConnectionParams() const override { return connection_params->get(); }

    bool isReadOnly() const override { return settings.get()->read_only; }

    bool supportParallelWrite() const override { return true; }

    /// Replaces the client with one built from new credentials of `credentials_refresh_callback`.
    /// Returns whether there were new credentials.
    bool tryRefreshCredentialsViaCallback();

    StorageCredentialsProviderPtr getCredentialsProvider() const override { return credentials_provider; }

    /// A block blob becomes visible only on the commit of its block list. The `ADLS Gen2` (OneLake) path creates
    /// the destination file first and then appends to it, which is not atomic.
    bool supportsAtomicWrite() const override;

    AzureBlobStorage::ConnectionParams getConnectionParameters() const
    {
        return *connection_params->get();
    }

    ObjectStoragePtr cloneImpl() const override;

private:
    /// The properties of `object` as they are now, checked against the generation the caller has
    /// seen: throws `AZURE_OBJECT_CHANGED_DURING_READ` when `object.etag` is set and names another
    /// generation. Used for an object whose size is known to be zero, which is read without a
    /// single `Download` request, so that no `If-Match` condition pins it.
    ObjectMetadata getObjectMetadataOfListedGeneration(const StoredObject & object) const;

    /// A version of a blob is read-only, so a storage with `blob_version_id` rejects writes and removals.
    void throwIfReadsBlobVersion(std::string_view operation) const;

    void removeObjectImpl(
        const StoredObject & object,
        const std::shared_ptr<const AzureBlobStorage::ContainerClient> & client_ptr,
        bool if_exists,
        BlobStorageLogWriterPtr blob_storage_log,
        StoredObjects * successful_objects = nullptr);

    /// Advances `rest_objects` past each fully-deleted batch, so a caller can resume after refreshing credentials.
    void removeObjectsBatchIfExists(
        StoredObjectsSpan & rest_objects,
        const std::shared_ptr<const AzureBlobStorage::ContainerClient> & client_ptr,
        BlobStorageLogWriterPtr blob_storage_log,
        StoredObjects * successful_objects = nullptr);

    std::unique_ptr<Azure::Storage::Files::DataLake::DataLakeFileClient> buildDataLakeFileClient(const String & blob_path) const;

    bool tryRefreshClient(const Azure::Core::RequestFailedException & e) const;

    std::optional<Azure::Storage::Files::DataLake::DataLakeFileClient>
    tryRefreshDataLakeFileClient(const Azure::Core::RequestFailedException & e, const String & blob_path) const;

    const String name;
    /// client used to access the files in the Blob Storage cloud.
    /// Shared with the credentials refreshers of the buffers, which publish the client built from the refreshed
    /// credentials here, so that the storage and the buffers created later do not keep sending the rejected ones.
    const std::shared_ptr<MultiVersion<AzureBlobStorage::ContainerClient>> client;
    MultiVersion<AzureBlobStorage::RequestSettings> settings;
    /// Republished with the client when `applyNewSettings` rebuilds it from the configuration. `cloneImpl` and
    /// `getClientAndNamespace` read both under `client_inputs_mutex`; other readers can pair the new location with the
    /// old client during a reload. A disk may be pointed only at a location that holds the same objects under the
    /// same keys, since its metadata keeps referring to them, so such a reader still reads the same bytes.
    MultiVersion<ObjectsLocation> objects_location;

    const String common_key_prefix;
    const String blob_version_id;

    /// The parameters the current `client` was built from (the auth method included). Swapped
    /// together with the client by `applyNewSettings`, so the ADLS paths, which build a client
    /// per request from these parameters, never diverge from the rebuilt blob client.
    /// Shared with the credentials refreshers of the buffers, which publish the refreshed parameters here.
    const std::shared_ptr<MultiVersion<AzureBlobStorage::ConnectionParams>> connection_params;

    /// What the container client was built from by `applyNewSettings`: the endpoint, the credentials and the
    /// SDK retry options. Compared on the next `applyNewSettings` to skip a needless client rebuild. Empty until
    /// the first rebuild (the constructor gets a ready client and does not know the config it came from).
    struct ClientInputs
    {
        AzureBlobStorage::Endpoint endpoint{};
        AzureBlobStorage::AuthConfig auth_config{};
        size_t sdk_max_retries = 0;
        size_t sdk_retry_initial_backoff_ms = 0;
        size_t sdk_retry_max_backoff_ms = 0;

        bool operator==(const ClientInputs &) const = default;
    };
    mutable std::mutex client_inputs_mutex;
    std::optional<ClientInputs> client_inputs TSA_GUARDED_BY(client_inputs_mutex);

    const AzureBlobStorage::ConnectionParamsRefreshCallback credentials_refresh_callback;
    /// The source of the credentials of `credentials_refresh_callback`, for example a data lake catalog that vends them.
    const StorageCredentialsProviderPtr credentials_provider;

    LoggerPtr log;
};

}

#endif
