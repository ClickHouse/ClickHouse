#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <Interpreters/FileCache/FileCacheKey.h>
#include <Interpreters/FileCache/FileCacheSettings.h>
#include "config.h"

namespace Poco
{
class Logger;
}

namespace DB
{

/**
 * Wraps another object storage and add a caching layer for it.
 */
class CachedObjectStorage final : public IObjectStorage
{
public:
    CachedObjectStorage(
        ObjectStoragePtr object_storage_,
        FileCachePtr cache_,
        const FileCacheSettings & cache_settings_,
        const String & cache_config_name_,
        bool are_blob_paths_random_);

    [[nodiscard]] std::string getName() const override { return fmt::format("CachedObjectStorage-{}({})", cache_config_name, object_storage->getName()); }

    [[nodiscard]] ObjectStorageType getType() const override { return object_storage->getType(); }

    [[nodiscard]] std::string getCommonKeyPrefix() const override { return object_storage->getCommonKeyPrefix(); }

    [[nodiscard]] std::string getDescription() const override { return object_storage->getDescription(); }

    [[nodiscard]] std::string getDataLocation() const override { return object_storage->getDataLocation(); }

    [[nodiscard]] bool exists(const StoredObject & object) const override;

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

    void prepareRead(
        ObjectStoragePtr storage,
        const StoredObjects & objects,
        const ReadSettings & read_settings,
        std::optional<size_t> read_hint,
        ReadPipeline & pipeline) const override;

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

    void copyObject( /// NOLINT
        const StoredObject & object_from,
        const StoredObject & object_to,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::optional<ObjectAttributes> object_to_attributes = {}) override;

    void copyObjectToAnotherObjectStorage( /// NOLINT
        const StoredObject & object_from,
        const StoredObject & object_to,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        IObjectStorage & object_storage_to,
        std::optional<ObjectAttributes> object_to_attributes = {}) override;

    void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override;

    [[nodiscard]] ObjectMetadata getObjectMetadata(const std::string & path, bool with_tags) const override;

    [[nodiscard]] std::optional<ObjectMetadata> tryGetObjectMetadata(const std::string & path, bool with_tags) const override;

    void shutdown() override;

    void startup() override;

    void applyNewSettings(
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        ContextPtr context,
        const ApplyNewSettingsOptions & options) override;

    [[nodiscard]] String getObjectsNamespace() const override;

    [[nodiscard]] const std::string & getCacheName() const override { return cache_config_name; }

    [[nodiscard]] ObjectStorageKeyGeneratorPtr createKeyGenerator() const override;

    [[nodiscard]] bool isRemote() const override { return object_storage->isRemote(); }

    void checkRemoteHostFilter(const RemoteHostFilter & filter) const override { object_storage->checkRemoteHostFilter(filter); }

    void removeCacheIfExists(const std::string & path_key_for_cache) override;

    [[nodiscard]] bool supportsCache() const override { return true; }

    [[nodiscard]] std::string getUniqueId(const std::string & path) const override { return object_storage->getUniqueId(path); }

    [[nodiscard]] bool isReadOnly() const override { return object_storage->isReadOnly(); }

    [[nodiscard]] bool supportParallelWrite() const override { return object_storage->supportParallelWrite(); }

    [[nodiscard]] bool supportsAtomicWrite() const override { return object_storage->supportsAtomicWrite(); }

    [[nodiscard]] bool supportsObjectGenerationComparison() const override { return object_storage->supportsObjectGenerationComparison(); }

    [[nodiscard]] bool alwaysReportsETag() const override { return object_storage->alwaysReportsETag(); }

    [[nodiscard]] const FileCacheSettings & getCacheSettings() const { return cache_settings; }

    /// The object storage under this cache layer. `removeObjectIfExists` and `removeObjectsIfExist` only drop the
    /// cached copy, because a disk removes the underlying objects through its metadata storage; a caller that works
    /// on the object storage directly has to remove them from here.
    [[nodiscard]] const ObjectStoragePtr & getWrappedObjectStorage() const { return object_storage; }

#if USE_AZURE_BLOB_STORAGE
    [[nodiscard]] std::shared_ptr<const AzureBlobStorage::ContainerClient> getAzureBlobStorageClient() const override
    {
        return object_storage->getAzureBlobStorageClient();
    }

    [[nodiscard]] AzureBlobStorage::AuthMethod getAzureBlobStorageAuthMethod() const override
    {
        return object_storage->getAzureBlobStorageAuthMethod();
    }

    [[nodiscard]] std::shared_ptr<const AzureBlobStorage::ConnectionParams> getAzureBlobStorageConnectionParams() const override
    {
        return object_storage->getAzureBlobStorageConnectionParams();
    }
#endif

#if USE_AWS_S3
    std::shared_ptr<const S3::Client> getS3StorageClient() override
    {
        return object_storage->getS3StorageClient();
    }

    std::shared_ptr<const S3::Client> tryGetS3StorageClient() override
    {
        return object_storage->tryGetS3StorageClient();
    }
#endif

#if USE_GOOGLE_CLOUD
    /// `getType()` reports the wrapped storage's type, so a caller that dispatches on it -- the
    /// distributed cache does -- reaches this object believing it is the GCS storage itself.
    [[nodiscard]] std::shared_ptr<const GCSObjectStorageSettings> getGCSObjectStorageSettings() const override
    {
        return object_storage->getGCSObjectStorageSettings();
    }
#endif

#if USE_AZURE_BLOB_STORAGE || USE_AWS_S3
    void tagObjects( /// NOLINT
        const StoredObjects & objects,
        const std::string & tag_key,
        const std::string & tag_value,
        StoredObjects * successful_objects = nullptr) override
    {
        object_storage->tagObjects(objects, tag_key, tag_value, successful_objects);
    }
#endif

    [[nodiscard]] StorageCredentialsProviderPtr getCredentialsProvider() const override { return object_storage->getCredentialsProvider(); }
    [[nodiscard]] std::optional<String> getCredentialsIdentityForCacheKey() const override { return object_storage->getCredentialsIdentityForCacheKey(); }

    ObjectStoragePtr getUnderlying() override { return object_storage; }

    [[nodiscard]] ObjectStoragePtr cloneImpl() const override;

    [[nodiscard]] FileCacheKey getCacheKey(const std::string & path) const;

private:
    /// Random blob paths do not repeat in another storage, so their keys do not need the hash of the storage.
    [[nodiscard]] String getStorageHashForCacheKey() const;

    [[nodiscard]] ReadSettings patchSettings(const ReadSettings & read_settings) const override;
    [[nodiscard]] WriteSettings patchSettings(const WriteSettings & write_settings) const override;

    ObjectStoragePtr object_storage;
    FileCachePtr cache;
    FileCacheSettings cache_settings;
    std::string cache_config_name;
    bool are_blob_paths_random;
    LoggerPtr log;
};

}
