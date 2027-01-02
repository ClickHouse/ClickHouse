#pragma once

#include <string>
#include <functional>
#include <base/pathToString.h>
#include <map>
#include <mutex>
#include <optional>
#include <filesystem>
#include <variant>

#include <Poco/Timestamp.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Core/Defines.h>
#include <IO/ReadSettings.h>
#include <IO/WriteSettings.h>
#include <IO/copyData.h>

#include <Core/Types.h>
#include <Core/UUID.h>
#include <Common/BufferAllocationPolicy.h>
#include <Common/Exception.h>
#include <Common/ObjectStorageKey.h>
#include <Common/ObjectStorageKeyGenerator.h>
#include <Common/SecretString.h>
#include <Common/StringUtils.h>
#include <Common/ThreadPool_fwd.h>

#include <Disks/DirectoryIterator.h>
#include <Disks/DiskType.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Disks/WriteMode.h>
#include <IO/StorageCredentialsProvider.h>

#include <Storages/ObjectStorage/DataLakes/DataLakeObjectMetadata.h>

#include <Interpreters/Context_fwd.h>
#include "config.h"


#if USE_AZURE_BLOB_STORAGE

#include <azure/core/credentials/credentials.hpp>
#include <azure/storage/common/storage_credential.hpp>
#include <azure/identity/managed_identity_credential.hpp>
#include <azure/identity/workload_identity_credential.hpp>
#include <azure/identity/client_secret_credential.hpp>

namespace DB
{
class ReadBuffer;
}

namespace DB::AzureBlobStorage
{

class ContainerClientWrapper;
using ContainerClient = ContainerClientWrapper;
struct ConnectionParams;

class StaticCredential : public Azure::Core::Credentials::TokenCredential
{
public:
    StaticCredential(std::string_view token_, std::chrono::system_clock::time_point expires_on_)
        : token(token_), expires_on(expires_on_)
    {}

    [[nodiscard]] Azure::Core::Credentials::AccessToken GetToken(
        Azure::Core::Credentials::TokenRequestContext const &,
        Azure::Core::Context const &) const override
    {
        return Azure::Core::Credentials::AccessToken { .Token = String(token), .ExpiresOn = expires_on };
    }

private:
    SecretString token;
    std::chrono::system_clock::time_point expires_on;
};

/// A credential backed by an external token source (e.g. the OneLake catalog client, which
/// renews access tokens with an Entra ID refresh token). The SDK invokes GetToken per request
/// and caches the result until near ExpiresOn, so renewal is transparent to long reads.
class TokenProviderCredential : public Azure::Core::Credentials::TokenCredential
{
public:
    using TokenProvider = std::function<std::pair<SecretString, std::chrono::system_clock::time_point>()>;

    explicit TokenProviderCredential(TokenProvider provider_)
        : provider(std::move(provider_))
    {}

    Azure::Core::Credentials::AccessToken GetToken(
        Azure::Core::Credentials::TokenRequestContext const &,
        Azure::Core::Context const &) const override
    {
        auto [token, expires_on] = provider();
        return Azure::Core::Credentials::AccessToken { .Token = String(token), .ExpiresOn = expires_on };
    }

private:
    TokenProvider provider;
};

using ConnectionString = StrongTypedef<String, struct ConnectionStringTag>;

using AuthMethod = std::variant<
    ConnectionString,
    std::shared_ptr<Azure::Identity::ClientSecretCredential>,
    std::shared_ptr<Azure::Storage::StorageSharedKeyCredential>,
    std::shared_ptr<Azure::Identity::WorkloadIdentityCredential>,
    std::shared_ptr<Azure::Identity::ManagedIdentityCredential>,
    std::shared_ptr<AzureBlobStorage::StaticCredential>,
    std::shared_ptr<AzureBlobStorage::TokenProviderCredential>>;


struct ConnectionParams;
}

#endif

#if USE_AWS_S3
namespace DB::S3
{
class Client;
}
#endif

#if USE_GOOGLE_CLOUD
namespace DB
{
struct GCSObjectStorageSettings;
}
#endif

namespace DB
{

class ReadPipeline;

namespace ErrorCodes
{
extern const int NOT_IMPLEMENTED;
}

class ReadBufferFromFileBase;
class WriteBufferFromFileBase;

using ObjectAttributes = std::map<std::string, std::string>;

struct ObjectMetadata
{
    uint64_t size_bytes = 0;
    bool is_size_known = true;
    /// The server removed the `Content-Encoding: gzip` of the object while serving it (GCS decompressive
    /// transcoding), so the `gzip` implied by the file extension is already undone when reading. Detected only from
    /// `HeadObject` responses; metadata coming from bucket listings cannot carry this information.
    bool is_server_side_decompressed = false;
    /// True if this metadata was obtained from a real object-storage request (HEAD/listing).
    /// False for the skip_object_metadata placeholder and for metadata made by `fromTableRecords`.
    bool is_fetched = true;
    /// Made without a request from the records of a table whose files are never overwritten; a known size is exact.
    bool is_from_table_records = false;
    /// Content identity for the caches when `etag` is unusable; set only if every reader may share the cached bytes.
    String immutable_content_id{};
    Poco::Timestamp last_modified;
    /// Whether `last_modified` carries a real modification time. Some object storages (e.g. a web server
    /// whose HTTP response has no `Last-Modified` header) cannot report it; leaving `last_modified` at the
    /// default epoch would make the schema/count caches treat the object as older than any cached entry and
    /// silently reuse a stale value. Cache validators must skip the cache when this is `false`.
    bool is_last_modified_known = true;
    std::string etag;
    /// Whether `etag` is a strong content/version identifier, i.e. different content is
    /// guaranteed to produce a different `etag`. Real S3/Azure ETags and the sub-second
    /// mtime token used for local files are strong. The generic content-cache token uses
    /// `etag` only when this is true. HDFS can only derive a second-precision `(mtime, size)`
    /// token, which is fine to expose via the `_etag` virtual column but is not strong: a same-second,
    /// same-size rewrite would collide and could serve stale cached data.
    bool etag_is_strong = true;
    /// Where `etag` is unique, when it is unique only within a namespace narrower than the object path: the native GCS
    /// backend uses the object generation, which another bucket or endpoint can repeat for an object with the same key.
    /// Prepended to the content-cache token, so the caches cannot mix objects of different namespaces.
    String content_cache_namespace{};
    ObjectAttributes tags;
    ObjectAttributes attributes;

    void deserialize(ReadBuffer & in);
    void serialize(WriteBuffer & out);

    /// `etag` may be used as a content-cache key (filesystem cache, page cache, Parquet
    /// metadata cache) only when it is present and a strong content identifier. A weak
    /// etag (e.g. the second-precision HDFS token) would collide on a same-second,
    /// same-size rewrite. The opt-in HDFS filesystem cache uses a separate token, provided
    /// files are immutable and namespace resolution stays stable. That exception does not
    /// make `etag` strong or enable it for the page, `Parquet` metadata or distributed caches.
    [[nodiscard]] bool isEtagUsableAsCacheKey() const { return !etag.empty() && etag_is_strong; }

    [[nodiscard]] std::optional<String> getContentCacheToken() const
    {
        if (isEtagUsableAsCacheKey())
            return content_cache_namespace.empty() ? etag : content_cache_namespace + '#' + etag;
        if (!immutable_content_id.empty())
            return immutable_content_id;
        return std::nullopt;
    }

    static ObjectMetadata fromTableRecords(std::optional<UInt64> size, String immutable_content_id = {});
};

struct DataLakeObjectMetadata;

struct RelativePathWithMetadata
{
    String relative_path;
    std::optional<size_t> read_source_index;
    std::optional<String> path_for_glob_matching;
    std::optional<String> path_for_deduplication;
    bool derive_file_name_from_url_path = false;
    /// The path that identifies the object among all storages, see `StorageObjectStorageSource::getUniqueStoragePathIdentifier`
    /// and `getWebObjectIdentity`. The columns cache and the Vortex metadata cache are not used for an object without it.
    std::optional<String> path_for_content_cache;
    /// The identity of the credentials of the read, empty if the server reads with its own permissions or if a request
    /// with the credentials has authorized the read. A hit of the Vortex metadata cache sends no request, and a reader
    /// can be allowed to list objects but not to read them, so the cache is not used for an object without it.
    std::optional<String> credentials_identity_for_content_cache;
    /// Whether the read fails instead of getting the bytes of another version than `metadata->etag`, because each request
    /// checks the ETag (`createReadBuffer`) or the opened local file is checked. The Vortex metadata cache needs it.
    bool read_pinned_to_etag = false;
    /// The type of the storage, which decides the source grant required to see the entries of the
    /// columns cache. `None` for an object that the columns cache does not take, see
    /// `getColumnsCacheTableUUIDOfExternalFile`.
    ObjectStorageType storage_type_for_content_cache = ObjectStorageType::None;
    /// The table the object is read by, which decides who may see the cached entries, or the nil
    /// UUID for a table function. See `getColumnsCacheTableUUIDOfExternalFile`.
    UUID table_uuid_for_content_cache = UUIDHelpers::Nil;
    /// Object metadata: size, modification time, etc.
    std::optional<ObjectMetadata> metadata;

    RelativePathWithMetadata() = default;

    explicit RelativePathWithMetadata(String relative_path_, std::optional<ObjectMetadata> metadata_ = std::nullopt)
        : relative_path(std::move(relative_path_))
        , metadata(std::move(metadata_))
    {}

    RelativePathWithMetadata(String relative_path_, std::optional<size_t> read_source_index_, std::optional<ObjectMetadata> metadata_ = std::nullopt)
        : relative_path(std::move(relative_path_))
        , read_source_index(read_source_index_)
        , metadata(std::move(metadata_))
    {}

    RelativePathWithMetadata(const RelativePathWithMetadata & other) = default;

    ~RelativePathWithMetadata() = default;

    [[nodiscard]] std::string getFileName() const
    {
        /// `relative_path` is an object key or a URL path, `/`-separated on every platform, so its last
        /// component is taken as a string: through `std::filesystem` it would, on Windows, be decoded
        /// through the active code page and split at `\` as well.
        auto last_component = [](const std::string & path)
        {
            const size_t last_slash = path.rfind('/');
            return last_slash == std::string::npos ? path : path.substr(last_slash + 1);
        };

        if (!derive_file_name_from_url_path)
            return last_component(relative_path);

        /// Web index listings can carry a URL query/fragment in `relative_path` (for example,
        /// "data.tsv.gz?download=1"). They are not part of the file name and would defeat
        /// extension-based format/compression detection, so strip them only for web paths, consistent
        /// with how direct `url` reads use the URL path component.
        return last_component(std::string(stripQueryAndFragment(relative_path)));
    }
    [[nodiscard]] std::string getPath() const { return relative_path; }
    [[nodiscard]] std::string getPathForGlobMatching() const { return path_for_glob_matching.value_or(relative_path); }
};

struct ObjectKeyWithMetadata
{
    ObjectStorageKey key;
    ObjectMetadata metadata;

    ObjectKeyWithMetadata() = default;

    ObjectKeyWithMetadata(ObjectStorageKey key_, ObjectMetadata metadata_)
        : key(std::move(key_))
        , metadata(std::move(metadata_))
    {}
};

struct SmallObjectDataWithMetadata
{
    std::string data;
    ObjectMetadata metadata;
};

using RelativePathWithMetadataPtr = std::shared_ptr<RelativePathWithMetadata>;
using RelativePathsWithMetadata = std::vector<RelativePathWithMetadataPtr>;
using ObjectKeysWithMetadata = std::vector<ObjectKeyWithMetadata>;

/// Result of a single non-recursive ("one level") listing request that groups keys by a delimiter.
/// `objects` are the keys directly under the requested prefix (the `Contents` of `ListObjectsV2`),
/// `common_prefixes` are the immediate sub-"directories" (the `CommonPrefixes`), each ending with the delimiter.
/// If `is_truncated` is true, `next_continuation_token` should be passed to the next request to get more results.
struct ObjectStorageListResult
{
    RelativePathsWithMetadata objects;
    std::vector<std::string> common_prefixes;
    bool is_truncated = false;
    std::string next_continuation_token;
};

class RemoteHostFilter;

class IObjectStorageIterator;
using ObjectStorageIteratorPtr = std::shared_ptr<IObjectStorageIterator>;

/// Base class for all object storages which implement some subset of ordinary filesystem operations.
///
/// Examples of object storages are S3, Azure Blob Storage, HDFS.
class IObjectStorage
{
public:
    IObjectStorage() = default;

    [[nodiscard]] virtual std::string getName() const = 0;

    /// Returns the disk name for logging purposes. Empty if not associated with a disk.
    [[nodiscard]] virtual std::string getDiskName() const { return {}; }

    [[nodiscard]] virtual ObjectStorageType getType() const = 0;

    /// The logical root or base path used to group a set of related objects.
    [[nodiscard]] virtual std::string getRootPrefix() const { return ""; }

    /// Common object key prefix relative to the root path.
    [[nodiscard]] virtual std::string getCommonKeyPrefix() const = 0;

    /// Runtime description of the endpoint. May change between restarts.
    [[nodiscard]] virtual std::string getDescription() const = 0;

    /// Persistent identifier of the endpoint. Must not depend on restarts or credentials.
    [[nodiscard]] virtual std::string getDataLocation() const = 0;

    /// Object exists or not
    [[nodiscard]] virtual bool exists(const StoredObject & object) const = 0;

    /// Object exists or any child on the specified path exists.
    /// We have this method because object storages are flat for example
    /// /a/b/c/d may exist but /a/b/c may not. So this method will return true for
    /// /, /a, /a/b, /a/b/c, /a/b/c/d while exists will return true only for /a/b/c/d
    [[nodiscard]] virtual bool existsOrHasAnyChild(const std::string & path) const;

    /// List objects recursively by certain prefix.
    virtual void listObjects(const std::string & path, RelativePathsWithMetadata & children, size_t max_keys) const;

    /// List objects recursively by certain prefix. Use it instead of listObjects, if you want to list objects lazily.
    /// Optional start_after is supported for storages that can efficiently resume listing from a key.
    [[nodiscard]] virtual ObjectStorageIteratorPtr iterate(
        const std::string & path_prefix,
        size_t max_keys,
        bool with_tags,
        const std::optional<std::string> & start_after) const;

    /// Whether `iterateWithDirectoryFilter` is implemented for this storage. It is for the storages that have
    /// real directories, where a recursive listing is a walk of the directory tree and every directory costs a request.
    [[nodiscard]] virtual bool supportsIterationWithDirectoryFilter() const { return false; }

    /// The same as `iterate`, but the directories for which `should_descend` returns false are not listed
    /// (the argument is the path of a directory with a trailing slash).
    /// The listing of a glob uses it to skip the directories where nothing can match the glob.
    /// `should_descend` must refuse every directory below some depth, as the filter of a glob without `**` does:
    /// unlike `iterate`, this listing goes through the symbolic links to directories, which can form a loop.
    [[nodiscard]] virtual ObjectStorageIteratorPtr iterateWithDirectoryFilter(
        const std::string & path_prefix,
        std::function<bool(const std::string & directory)> should_descend) const;

    /// Whether `listObjectsSingleLevel` is implemented for this storage.
    /// When true, the listing of a glob can be parallelized by walking the "directory" tree
    /// (common prefixes) concurrently instead of listing the whole prefix in a single serial stream.
    [[nodiscard]] virtual bool supportsDelimitedListing() const { return false; }

    /// Whether the parallel delimiter walk (see `supportsDelimitedListing`) may start from `key_prefix`.
    /// The walk issues `ListObjectsV2` with `Delimiter='/'` from the glob's fixed prefix, and S3 Express /
    /// directory buckets accept a delimiter only when the prefix ends with '/'. The caller can start a
    /// delimiter walk from an earlier '/' boundary when a glob's fixed prefix ends mid-component, provided
    /// that doing so still leaves a directory level to walk. The empty prefix (the bucket root) is always
    /// allowed. Storages without this restriction just answer `supportsDelimitedListing`.
    [[nodiscard]] virtual bool supportsDelimitedListingFromPrefix(const std::string & /*key_prefix*/) const { return supportsDelimitedListing(); }

    /// Whether `listObjectsSingleLevel` may resume strictly after an arbitrary key (`start_after`, i.e. the
    /// `StartAfter` parameter of `ListObjectsV2`). Some endpoints (e.g. S3 Express / directory buckets) reject
    /// it outright, so every listing path that would resume by key must first ask this: such a listing has to
    /// be expressed with the '/' delimiter and continuation tokens only (see `ObjectStorageParallelListingIterator`).
    [[nodiscard]] virtual bool supportsStartAfterListing() const { return false; }

    /// Whether `listObjectsSingleLevel` returns entries in ascending lexicographic (UTF-8 binary) order across
    /// all pages of a listing, as general-purpose S3 buckets do. S3 Express / directory buckets do not
    /// guarantee any order, so the parallel listing must not use the shortcuts that depend on it: stopping a
    /// range once a key passes its upper bound, resuming a budget-trimmed parent after its last kept child,
    /// and stopping a directory-marker range after its first page (see `ObjectStorageParallelListingIterator`).
    [[nodiscard]] virtual bool listsKeysInLexicographicOrder() const { return true; }

    /// Whether a big flat "directory" (no sub-"directories") may be listed in parallel by splitting its
    /// keyspace. The split issues `listObjectsSingleLevel` requests that resume strictly after an arbitrary
    /// key (`start_after`) while keeping the '/' delimiter, so subdirectories discovered in later slices
    /// remain visible as common prefixes. Endpoints without `StartAfter` support (see
    /// `supportsStartAfterListing`) must answer false here, and flat ranges then fall back to serial
    /// pagination (the hierarchical delimiter walk, which uses only '/' and continuation tokens, stays
    /// available).
    [[nodiscard]] virtual bool supportsListingKeyspaceSplit() const { return supportsStartAfterListing(); }

    /// The page size that list requests actually use when the caller passes `max_keys = 0`
    /// ("use the storage-configured default", see `iterate` and `listObjectsSingleLevel`).
    /// Callers that size buffers or budgets from a possibly-zero page-size setting must resolve
    /// the zero through this, or the derived bound collapses to nothing while every response
    /// still carries a full page. The base value matches the standard maximum page size of the
    /// common object storages (S3, GCS, Azure) and the defaults of the corresponding settings.
    [[nodiscard]] virtual size_t getListObjectsDefaultPageSize() const { return 1000; }

    /// A hard upper bound on the bytes one object returned by `listObjectsSingleLevel` may add to a listed
    /// batch beyond its fixed-size wrapper: its key plus its `ObjectMetadata` payload (`etag`, and `tags`
    /// when `with_tags`), as charged by `ObjectStorageParallelListingIterator::batchBytes`. Derived from
    /// the storage's documented limits (key length, tag count and lengths), not from observed objects, so
    /// that the parallel listing can reserve its buffered-object byte budget for a page before listing it,
    /// whatever the sizes of the objects listed so far. Storages implementing `listObjectsSingleLevel`
    /// must override it.
    [[nodiscard]] virtual size_t getListedObjectPayloadBytesUpperBound(bool with_tags) const;

    /// List a single "directory level" under `path_prefix`, grouping deeper keys by `delimiter`.
    /// Unlike `listObjects`/`iterate` (which list recursively), this returns only the keys directly
    /// under the prefix together with the immediate sub-"directories" (common prefixes).
    /// `start_after` (when not empty) resumes listing strictly after that key; it is only honored on
    /// the first request of a listing (when `continuation_token` is empty), and lets a caller list an
    /// arbitrary sub-range of the keyspace. One call corresponds to one page; pass the returned
    /// continuation token back to fetch the next page.
    /// With an empty `delimiter` the page is one of the recursive listing of the prefix, as `iterate`
    /// lists it: every key under the prefix is an object, and there are no common prefixes.
    [[nodiscard]] virtual ObjectStorageListResult listObjectsSingleLevel(
        const std::string & path_prefix,
        const std::string & delimiter,
        size_t max_keys,
        bool with_tags,
        const std::string & start_after,
        const std::string & continuation_token) const;

    /// Whether `iterate` treats its argument as an arbitrary key prefix rather than as a directory path,
    /// and honours `start_after`. A true object storage has no directories, so listing `pref` also returns
    /// `prefix/a/b`; `LocalObjectStorage` instead walks a real directory tree and returns nothing unless
    /// the argument names an existing directory, and `AzureObjectStorage` ignores `start_after`. Both are
    /// silent, so a caller that splits one listing into several by key range must check this first.
    [[nodiscard]] virtual bool supportsPrefixListing() const { return false; }

    /// Get object metadata if supported. It should be possible to receive at least size of object
    [[nodiscard]] virtual ObjectMetadata getObjectMetadata(const std::string & path, bool with_tags) const = 0;
    [[nodiscard]] virtual ObjectMetadata getObjectMetadata(const RelativePathWithMetadata & object, bool with_tags) const
    {
        return getObjectMetadata(object.getPath(), with_tags);
    }

    /// Same as getObjectMetadata(), but ignores if object does not exist.
    [[nodiscard]] virtual std::optional<ObjectMetadata> tryGetObjectMetadata(const std::string & path, bool with_tags) const = 0;
    [[nodiscard]] virtual std::optional<ObjectMetadata> tryGetObjectMetadata(const RelativePathWithMetadata & object, bool with_tags) const
    {
        return tryGetObjectMetadata(object.getPath(), with_tags);
    }

    /// Read single object.
    ///
    /// `use_external_buffer`: when true, the caller will supply the buffer's
    /// working memory via `BufferBase::set(begin, size)` after construction.
    /// The returned buffer must not allocate its own memory, and the caller
    /// must keep that memory alive until the buffer is destroyed. When false,
    /// the buffer allocates and owns its working memory.
    ///
    /// `restrict_seek`: a one-way promise from the caller — "I will not call
    /// `seek()` after the first read." When true, the implementation may
    /// exploit that promise (e.g. `ReadBufferFromS3` / `ReadBufferFromAzureBlobStorage`
    /// drop rewind state and throw on any later seek). Storages that can always
    /// seek cheaply (local, web, HDFS) ignore the flag. When false, every
    /// implementation supports seek after reads.
    ///
    /// Currently set true only by callers that own seeks at a higher level and
    /// recreate the inner reader instead of seeking it — `ReadBufferFromRemoteFSGather`
    /// and the distributed-cache S3/Azure connection-info wrappers.
    virtual std::unique_ptr<ReadBufferFromFileBase> readObject( /// NOLINT
        const StoredObject & object,
        const ReadSettings & read_settings,
        std::optional<size_t> read_hint = {},
        bool use_external_buffer = false,
        bool restrict_seek = false) const = 0;

    /// Populate a `ReadPipeline` with the source and any stages this storage needs.
    ///
    /// The "source" is the bottom layer of the read-buffer chain — a descriptor
    /// (not an actual buffer) that tells `ReadPipeline::build()` how to construct
    /// the base `ReadBufferFromFileBase`. For object storages the descriptor is
    /// `ObjectStorageSource { storage, read_hint }`; later stages (disk cache,
    /// gather, async-prefetch, decryption) wrap around the buffer it produces.
    ///
    /// Default: sets the source to this storage. `CachedObjectStorage` overrides
    /// to delegate to the inner storage and adds the disk cache stage.
    virtual void prepareRead(
        ObjectStoragePtr storage,
        const StoredObjects & objects,
        const ReadSettings & read_settings,
        std::optional<size_t> read_hint,
        ReadPipeline & pipeline) const;

    /// Read small object into memory and return it as string
    /// Also contain consistent object metadata if available in this object storage.
    /// if size of object is larger than max_size_bytes throws exception
    ///
    /// NOTE: This method exists because it's impossible to get object metadata in generic way
    /// from readObject. ReadObject returns ReadBufferFromFileBase and most of implementations
    /// issue first request to object store only in first call of read/next method.
    ///
    /// WARN: Don't use this method for large objects, it will eat all memory.
    /// That is the reason why max_size_bytes is explicit and 0-value will not help to bypass this check.
    virtual SmallObjectDataWithMetadata readSmallObjectAndGetObjectMetadata( /// NOLINT
        const StoredObject & object,
        const ReadSettings & read_settings,
        size_t max_size_bytes,
        std::optional<size_t> read_hint = {}) const;

    /// Open the file for write and return WriteBufferFromFileBase object.
    virtual std::unique_ptr<WriteBufferFromFileBase> writeObject( /// NOLINT
        const StoredObject & object,
        WriteMode mode,
        std::optional<ObjectAttributes> attributes = {},
        size_t buf_size = DBMS_DEFAULT_BUFFER_SIZE,
        const WriteSettings & write_settings = {}) = 0;

    [[nodiscard]] virtual bool isRemote() const = 0;

    /// Throws `UNACCEPTABLE_URL` if `remote_url_allow_hosts` does not allow a host this storage connects to.
    /// A storage that connects to an endpoint from its configuration must override it. `local` has no host,
    /// and `web` checks the URL of every request.
    virtual void checkRemoteHostFilter(const RemoteHostFilter & /* filter */) const {}

    /// Remove object on path if exists
    virtual void removeObjectIfExists(const StoredObject & object) = 0;

    /// Remove objects on path if exists
    virtual void removeObjectsIfExist( /// NOLINT
        const StoredObjects & object,
        StoredObjects * successful_objects = nullptr) = 0;

    /// Copy object with different attributes if required
    virtual void copyObject( /// NOLINT
        const StoredObject & object_from,
        const StoredObject & object_to,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        std::optional<ObjectAttributes> object_to_attributes = {}) = 0;

    /// Copy object to another instance of object storage
    /// by default just read the object from source object storage and write
    /// to destination through buffers.
    virtual void copyObjectToAnotherObjectStorage( /// NOLINT
        const StoredObject & object_from,
        const StoredObject & object_to,
        const ReadSettings & read_settings,
        const WriteSettings & write_settings,
        IObjectStorage & object_storage_to,
        std::optional<ObjectAttributes> object_to_attributes = {});

    virtual ~IObjectStorage() = default;

    [[nodiscard]] virtual const std::string & getCacheName() const;

    static ThreadPool & getThreadPoolWriter();

    virtual void shutdown() = 0;

    virtual void startup() = 0;

    /// Apply new settings, in most cases reiniatilize client and some other staff
    struct ApplyNewSettingsOptions
    {
        bool allow_client_change = true;

        /// Force the client to be rebuilt even if the stored settings did not change. Used to re-resolve
        /// credentials under a different accessing context (e.g. re-applying the server-credential opt-in to a
        /// server-internal table whose client was built restricted at metadata load) without detaching the table,
        /// and by the config reload of server disks, which rebuilds the client unconditionally.
        bool force_client_rebuild = false;

        /// The config reload of a server disk: the authentication settings are built from the current config only, and the
        /// merged request settings are validated, keeping the current ones if they are invalid (no query settings are applied on top).
        bool server_disk_reload = false;

        /// Request settings given as explicit arguments of the storage definition, by name. They take priority over the
        /// server config and the endpoint settings, which are re-applied on every call.
        std::map<String, String> explicit_request_settings = {};
    };
    virtual void applyNewSettings(
        const Poco::Util::AbstractConfiguration & /* config */,
        const std::string & /*config_prefix*/,
        ContextPtr /* context */,
        const ApplyNewSettingsOptions & /* options */) {}

    /// Sometimes object storages have something similar to chroot or namespace, for example
    /// buckets in S3. If object storage doesn't have any namepaces return empty string.
    [[nodiscard]] virtual String getObjectsNamespace() const = 0;

    /// Identifies where the objects are (the endpoint and the bucket), for the keys of caches shared by several object storages.
    [[nodiscard]] String getStorageInfoHash() const;

    /// Get unique id for passed absolute path in object storage.
    [[nodiscard]] virtual std::string getUniqueId(const std::string & path) const { return path; }

    /// Remove filesystem cache.
    virtual void removeCacheIfExists(const std::string & /* path */) {}

    [[nodiscard]] virtual bool supportsCache() const { return false; }

    [[nodiscard]] virtual bool isReadOnly() const { return false; }

    [[nodiscard]] virtual bool supportParallelWrite() const { return false; }

    /// The maximum amount of memory a single write buffer to this storage can hold at once. A background
    /// merge writes one such buffer per output column stream and reserves memory for them up front (see
    /// MergeMemoryReservation / CompactionStatistics::estimateNeededMemoryForMerge). For object storage this
    /// is the multipart upload buffer ceiling derived from this storage's own request settings: background
    /// writes take their multipart sizes from the disk configuration, not from the query/session settings, so
    /// the estimate must read them from here rather than from the merge context. Returns 0 when the storage
    /// does not buffer writes in memory in a settings-dependent size (the estimator then falls back to the
    /// global defaults), and MultipartUploadMemory::UNLIMITED when no finite ceiling exists because the
    /// storage allows unlimited in-flight upload parts. The returned allocation policy is also used to
    /// avoid reserving a multipart tier that the estimated output volume cannot reach.
    /// `write_settings` are the settings the writer will be created with: unlike the multipart sizes, whether
    /// part uploads may run in parallel comes from them (see `writeObject`), and a writer without a parallel
    /// upload scheduler cannot keep several detached buffers alive at once (getEffectiveMaxInflightParts).
    [[nodiscard]] virtual MultipartUploadMemory getWriteBufferMemory(const WriteSettings & /*write_settings*/) const { return {}; }

    /// Whether `writeObject` with `WriteSettings::object_storage_write_atomically` replaces an existing object atomically:
    /// a concurrent reader sees either the previous complete object or the new complete one, and a failed write leaves
    /// the previous object intact. Storages that create or truncate the destination before uploading the data do not.
    [[nodiscard]] virtual bool supportsAtomicWrite() const { return false; }

    /// Whether a fetched `ObjectMetadata` is guaranteed to carry at least one comparable generation
    /// token — a non-empty `etag`, a known size, or a known modification time — so that two fetches
    /// of the same path can prove the object was not overwritten in between. Web origins may
    /// legitimately omit all of them (no `ETag`, no `Content-Length`, no `Last-Modified`), so callers
    /// that must reread the same generation of an object (e.g. lazy materialization) have to skip
    /// such storages instead of failing close at read time.
    [[nodiscard]] virtual bool supportsObjectGenerationComparison() const { return true; }

    void setIOSchedulingResourceNames(const String & read_resource_name_, const String & write_resource_name_);
    [[nodiscard]] std::pair<String, String> getIOSchedulingResourceNames() const;

    [[nodiscard]] virtual ReadSettings patchSettings(const ReadSettings & read_settings) const;
    [[nodiscard]] virtual WriteSettings patchSettings(const WriteSettings & write_settings) const;

    [[nodiscard]] virtual ObjectStorageKeyGeneratorPtr createKeyGenerator() const = 0;

#if USE_AZURE_BLOB_STORAGE
    [[nodiscard]] virtual std::shared_ptr<const AzureBlobStorage::ContainerClient> getAzureBlobStorageClient() const
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "This function is only implemented for AzureBlobStorage");
    }

    /// Returns a snapshot: `applyNewSettings` may swap the parameters together with the client.
    [[nodiscard]] virtual std::shared_ptr<const AzureBlobStorage::ConnectionParams> getAzureBlobStorageConnectionParams() const
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "This function is only implemented for AzureBlobStorage");
    }

    [[nodiscard]] virtual AzureBlobStorage::AuthMethod getAzureBlobStorageAuthMethod() const
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "This function is only implemented for AzureBlobStorage");
    }

#endif

#if USE_AWS_S3
    virtual std::shared_ptr<const S3::Client> getS3StorageClient()
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "This function is only implemented for S3ObjectStorage");
    }
    virtual std::shared_ptr<const S3::Client> tryGetS3StorageClient() { return nullptr; }
#endif

#if USE_GOOGLE_CLOUD
    /// The settings the native GCS client was built from: the bucket, the endpoint and the
    /// authentication mode. Returned as a shared pointer that owns the snapshot it points into,
    /// because a configuration reload may replace it under a concurrent reader.
    [[nodiscard]] virtual std::shared_ptr<const GCSObjectStorageSettings> getGCSObjectStorageSettings() const
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "This function is only implemented for GCSObjectStorage");
    }
#endif

#if USE_AZURE_BLOB_STORAGE || USE_AWS_S3
    /// Assign tag on objects
    virtual void tagObjects( /// NOLINT
        const StoredObjects &,
        const std::string &,
        const std::string &,
        [[ maybe_unused ]] StoredObjects * successful_objects = nullptr)
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "The method 'tagObjects' is only implemented for S3 and Azure storages");
    }
#endif

    /// The provider of the credentials that a data lake catalog vends. `nullptr` if the credentials have another origin.
    [[nodiscard]] virtual StorageCredentialsProviderPtr getCredentialsProvider() const { return nullptr; }

    /// The identity of the credentials with which this storage reads, for the keys of the caches that answer without a
    /// request, the page cache and the Vortex metadata cache. A reader allowed to list objects but not to read them must
    /// not get what was read with other credentials. `std::nullopt` if it is not known, then a read uses these caches
    /// only after a request with its own credentials. Not used for the page cache of `Web`, whose key has the URLs.
    [[nodiscard]] virtual std::optional<String> getCredentialsIdentityForCacheKey() const { return std::nullopt; }

    /// Returns the inner (unwrapped) object storage for decorator types such as `CachedObjectStorage`.
    /// Returns nullptr for non-decorator types, meaning this storage is already the base.
    virtual ObjectStoragePtr getUnderlying() { return nullptr; }

    /// Creates a private copy of this object storage: same settings and an equivalent client, but
    /// no shared mutable state, so `applyNewSettings` on the copy cannot affect the original.
    /// Decorators (e.g. `CachedObjectStorage`) clone the wrapped storage and keep sharing the
    /// immutable parts (the file cache object itself). Used by data-lake tables created on top of
    /// a server disk (`SETTINGS disk = '...'`): the table works through a copy of the disk's
    /// object storage, so per-table setting updates cannot corrupt the disk.
    /// The only state shared with the copy on purpose is the IO scheduling resource names: they are a
    /// property of the disk (see `DiskObjectStorage::propagateResourceNamesNoLock`) and change with
    /// `CREATE RESOURCE` / `DROP RESOURCE`, so the copy keeps following the disk's resources.
    [[nodiscard]] ObjectStoragePtr clone() const;

protected:
    /// Creates the copy itself, see `clone`. The state of the base class is handled by `clone`.
    [[nodiscard]] virtual ObjectStoragePtr cloneImpl() const
    {
        throw Exception(ErrorCodes::NOT_IMPLEMENTED, "Method 'clone' is not implemented for {}", getName());
    }

private:
    /// Names of the workload scheduler resources for reads and writes. Set by the owning
    /// `DiskObjectStorage`, shared with the copies created by `clone`.
    struct IOSchedulingResourceNames
    {
        std::mutex mutex;
        String read_resource_name;
        String write_resource_name;
    };
    std::shared_ptr<IOSchedulingResourceNames> io_scheduling_resource_names = std::make_shared<IOSchedulingResourceNames>();
};

using ObjectStoragePtr = std::shared_ptr<IObjectStorage>;

/// The innermost object storage under all decorators (see `getUnderlying`), or `object_storage` itself.
inline ObjectStoragePtr getInnermostObjectStorage(ObjectStoragePtr object_storage)
{
    while (auto underlying = object_storage->getUnderlying())
        object_storage = std::move(underlying);
    return object_storage;
}

}
