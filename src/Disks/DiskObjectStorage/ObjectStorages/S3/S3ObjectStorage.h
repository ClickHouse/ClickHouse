#pragma once

#include "config.h"

#if USE_AWS_S3

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage.h>
#include <atomic>
#include <memory>
#include <IO/S3/S3Capabilities.h>
#include <IO/S3Settings.h>
#include <Common/logger_useful.h>
#include <Common/MultiVersion.h>
#include <Common/ObjectStorageKeyGenerator.h>
#include <IO/ReadBufferFromS3.h>
#include <Parsers/IParser.h>
#include <IO/S3/Client.h>

namespace DB
{

namespace S3
{
    class RefreshableCredentialsProvider;
}

namespace S3RequestSetting
{
    extern const S3RequestSettingsBool read_only;
}


class S3ObjectStorage : public IObjectStorage
{
public:
    using S3CredentialsRefreshCallback = ReadBufferFromS3::S3CredentialsRefreshCallback;

private:
    S3ObjectStorage(
        const char * logger_name,
        std::unique_ptr<S3::Client> && client_,
        std::unique_ptr<S3Settings> && s3_settings_,
        S3::URI uri_,
        const S3Capabilities & s3_capabilities_,
        ObjectStorageKeyGeneratorPtr key_generator_,
        const String & disk_name_,
        bool for_disk_s3_ = true,
        const S3CredentialsRefreshCallback & credentials_refresh_callback_ = {},
        bool client_restricts_server_credentials_ = true,
        std::shared_ptr<S3::RefreshableCredentialsProvider> credentials_provider_ = nullptr)
        : uri(std::move(uri_))
        , disk_name(disk_name_)
        , client(std::move(client_))
        , client_restricts_server_credentials(client_restricts_server_credentials_)
        , s3_settings(std::move(s3_settings_))
        , s3_capabilities(s3_capabilities_)
        , key_generator(std::move(key_generator_))
        , log(getLogger(logger_name))
        , for_disk_s3(for_disk_s3_)
        , credentials_refresh_callback(credentials_refresh_callback_)
        , credentials_provider(std::move(credentials_provider_))
    {
        /// There is only one way to refresh the credentials.
        chassert(!(credentials_refresh_callback && credentials_provider));
    }

public:
    template <typename... Args>
    explicit S3ObjectStorage(std::unique_ptr<S3::Client> && client_, Args && ...args)
        : S3ObjectStorage("S3ObjectStorage", std::move(client_), std::forward<Args>(args)...)
    {
    }

    std::string getName() const override { return "S3"; }

    std::string getDiskName() const override { return disk_name; }

    std::string getCommonKeyPrefix() const override { return uri.key; }

    std::string getDescription() const override { return uri.endpoint; }

    ObjectStorageType getType() const override { return ObjectStorageType::S3; }

    bool exists(const StoredObject & object) const override;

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

    void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const override;

    ObjectStorageIteratorPtr iterate(
        const std::string & path_prefix,
        size_t max_keys,
        bool with_tags,
        const std::optional<std::string> & start_after) const override;

    bool supportsDelimitedListing() const override { return true; }

    /// Directory buckets accept a `Delimiter` only when the `Prefix` ends with '/', so the delimiter walk
    /// must start at a '/' boundary (or the bucket root). For a glob whose fixed prefix ends mid-component,
    /// the caller may widen the walk to the preceding boundary (see the base declaration).
    bool supportsDelimitedListingFromPrefix(const std::string & key_prefix) const override
    {
        if (client.get()->isS3ExpressBucket())
            return key_prefix.empty() || key_prefix.ends_with('/');
        return true;
    }

    /// S3 Express / directory buckets reject `StartAfter` and only allow the '/' delimiter.
    bool supportsStartAfterListing() const override { return !client.get()->isS3ExpressBucket(); }

    /// Directory buckets return `ListObjectsV2` results in no particular order.
    bool listsKeysInLexicographicOrder() const override { return !client.get()->isS3ExpressBucket(); }

    /// Keyspace splitting of flat directories resumes by key, so it is available exactly where `StartAfter`
    /// is; without it, flat ranges are paginated serially and only the hierarchical delimiter walk runs
    /// in parallel.
    bool supportsListingKeyspaceSplit() const override { return supportsStartAfterListing(); }

    /// The same fallback `iterate` and `listObjectsSingleLevel` apply to `max_keys = 0`.
    size_t getListObjectsDefaultPageSize() const override;

    /// From the limits of S3: a key of at most 1024 bytes, an `ETag` (a quoted MD5, with a part-count
    /// suffix for multipart uploads), and at most 10 tags per object of at most 128 + 256 Unicode
    /// characters (up to 4 bytes each in UTF-8).
    size_t getListedObjectPayloadBytesUpperBound(bool with_tags) const override;

    ObjectStorageListResult listObjectsSingleLevel(
        const std::string & path_prefix,
        const std::string & delimiter,
        size_t max_keys,
        bool with_tags,
        const std::string & start_after,
        const std::string & continuation_token) const override;

    bool supportsPrefixListing() const override { return true; }

    /// Uses `DeleteObjectRequest`.
    void removeObjectIfExists(const StoredObject & object) override;

    /// Uses `DeleteObjectsRequest` if it is allowed by `s3_capabilities`, otherwise `DeleteObjectRequest`.
    /// `DeleteObjectsRequest` does not exist on GCS, see https://issuetracker.google.com/issues/162653700 .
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

    void copyObjectToAnotherObjectStorage( /// NOLINT
        const StoredObject & object_from,
        const StoredObject & object_to,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        IObjectStorage & object_storage_to,
        std::optional<ObjectAttributes> object_to_attributes = {}) override;

    void shutdown() override;

    void startup() override;

    void applyNewSettings(
        const Poco::Util::AbstractConfiguration & config,
        const std::string & config_prefix,
        ContextPtr context,
        const ApplyNewSettingsOptions & options) override;

    std::string getObjectsNamespace() const override { return uri.bucket; }

    bool isRemote() const override { return true; }

    /// The endpoint and the bucket, so that a `<s3_bucket>` entry allows the storage, as it does for the `s3` table function.
    void checkRemoteHostFilter(const RemoteHostFilter & filter) const override { uri.checkRemoteHostFilter(filter); }

    bool supportParallelWrite() const override { return true; }

    /// An object becomes visible only on the completion of `PutObject` or `CompleteMultipartUpload`.
    bool supportsAtomicWrite() const override { return true; }

    ObjectStorageKeyGeneratorPtr createKeyGenerator() const override;

    bool isReadOnly() const override { return s3_settings.get()->request_settings[S3RequestSetting::read_only]; }

    std::shared_ptr<const S3::Client> getS3StorageClient() override;
    std::shared_ptr<const S3::Client> tryGetS3StorageClient() override;

    bool tryRefreshCredentialsViaCallback() override;
    bool hasCredentialsRefreshCallback() const override { return credentials_refresh_callback || credentials_provider; }

    S3::URI getURI() const { return uri; }
    S3Settings getS3Settings() const { return *s3_settings.get(); }
    const S3Capabilities & getS3Capabilities() const { return s3_capabilities; }

    /// Return S3 request settings + S3 auth settings
    /// S3 auth settings contain temporary credentials from ClickHouse client, not the
    /// original Auth settings.
    std::unique_ptr<S3Settings> getS3SettingsForExternalClients() const;

    ObjectStoragePtr cloneImpl() const override;

    /// Throws `ACCESS_DENIED` if the client was built with `s3_allow_server_credentials_in_user_queries` and the session
    /// of `context` is restricted. Does not change the client.
    void checkSessionMayUseServerCredentials(const ContextPtr & context) const;

private:
    void removeObjectImpl(const StoredObject & object, bool if_exists);
    void removeObjectsImpl(const StoredObjects & objects, bool if_exists, StoredObjects * successful_objects = nullptr);

    std::pair<std::string, std::string> splitBucketAndKey(const std::string & remote_path) const;
    std::map<std::string, StoredObjects> groupByBucket(const StoredObjects & objects) const;

    const S3::URI uri;

    std::string disk_name;

    mutable MultiVersion<S3::Client> client;
    /// The user-query credential restriction mode the current `client` was built under (initialized by the
    /// caller from the policy used to build the initial client -- e.g. a table created with the opt-in starts
    /// `false`). Only a forced rebuild in `applyNewSettings` changes it. Defaults to restricted
    /// (the server default) for callers that do not pass an explicit value.
    /// Atomic: `applyNewSettings` can run concurrently on a shared storage.
    mutable std::atomic<bool> client_restricts_server_credentials = true;
    MultiVersion<S3Settings> s3_settings;
    S3Capabilities s3_capabilities;

    const ObjectStorageKeyGeneratorPtr key_generator;

    LoggerPtr log;

    const bool for_disk_s3;

    /// Gets new credentials from their source now. `false` if the source gave none or there is no source.
    bool refreshCredentials() const;

    /// Makes a client with new credentials, which replaces `client`. For the credentials that `credentials_provider` does not cover.
    S3CredentialsRefreshCallback credentials_refresh_callback;
    /// The credentials of `client`, which refreshes them by itself, except for `HEAD` requests: their errors have no reason.
    std::shared_ptr<S3::RefreshableCredentialsProvider> credentials_provider;
};

}

#endif
