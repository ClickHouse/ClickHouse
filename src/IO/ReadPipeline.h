#pragma once

#include <Disks/DiskObjectStorage/ObjectStorages/IObjectStorage_fwd.h>
#include <Disks/DiskObjectStorage/ObjectStorages/StoredObject.h>
#include <Interpreters/FileCache/FileCacheKey.h>
#include <Interpreters/FileCache/FileCacheOriginInfo.h>
#include <IO/PlatformFileIO.h>
#include <IO/ReadSettings.h>
#include <Common/Logger.h>
#include <Common/SecretString.h>
#include <Common/VectorWithMemoryTracking.h>

#include <functional>
#include <memory>
#include <optional>
#include <variant>

namespace DB
{

class ReadBufferFromFileBase;
class FileCache;
class FilesystemCacheLog;
class FilesystemReadPrefetchesLog;
class PageCache;
class IAsynchronousReader;
class IBackup;
class LongConnectionLimit;
class EncryptionHeaderCache;
class QueryStatus;
struct AsyncReadCounters;

using QueryStatusPtr = std::shared_ptr<QueryStatus>;
using FileCachePtr = std::shared_ptr<FileCache>;
using AsyncReadCountersPtr = std::shared_ptr<AsyncReadCounters>;
using FilesystemReadPrefetchesLogPtr = std::shared_ptr<FilesystemReadPrefetchesLog>;

/// Cached: `getLogger` takes a process-global mutex, and a read pipeline is built per read buffer.
LoggerPtr getReadPipelineLogger();

/// ReadPipeline: a declarative specification for creating a read buffer chain.
///
/// Instead of imperatively nesting read buffers (the "matryoshka" pattern),
/// subsystems annotate a ReadPipeline with their requirements (stages).
/// The `build` method assembles the actual buffer chain in a fixed order.
///
/// Usage:
///   ReadPipeline pipeline;
///   disk->prepareRead(path, settings, read_hint, pipeline);  // sets source, settings, stages
///   auto buf = pipeline.build();
///
/// Stage ordering (innermost to outermost, fixed at build time):
///   1. Source             -- base ReadBuffer (S3, Azure, HDFS, local file)
///   2. FilesystemCache    -- CachedOnDiskReadBufferFromFile
///   3. Gather             -- ReadBufferFromRemoteFSGather (multi-object files)
///   4. DistributedCache   -- ReadBufferFromDistributedCache (with fallback to Gather)
///   5. MemoryCache        -- CachedInMemoryReadBufferFromFile
///   6. AsyncPrefetch      -- AsynchronousBoundedReadBuffer
///   7. Encryption         -- ReadBufferFromEncryptedFile (may have multiple layers)
class ReadPipeline
{
public:
    /// Source descriptor types — store WHAT to read, not HOW.

    /// Object storage source (S3, Azure, HDFS, etc.)
    struct ObjectStorageSource
    {
        ObjectStoragePtr storage;
        std::optional<size_t> read_hint;
    };

    /// Local filesystem source.
    struct LocalFileSource
    {
        String path;
        std::optional<size_t> read_hint;
        std::optional<PlatformFileVersion> version;
    };

    /// Backup storage source.
    struct BackupSource
    {
        std::shared_ptr<IBackup> backup;
        String path;
    };

    /// Custom source for testing or special backends.
    using BufferCreator = std::function<std::unique_ptr<ReadBufferFromFileBase>(
        const StoredObject & object,
        const ReadSettings & settings,
        bool use_external_buffer,
        bool restrict_seek)>;

    struct CustomSource
    {
        BufferCreator creator;
    };

    /// Function that finds an encryption key by its fingerprint.
    using KeyFinderFunc = std::function<SecretString(UInt128 key_fingerprint, const String & path_for_logs)>;

    ReadPipeline() = default;
    ReadPipeline(const ReadPipeline &) = default;
    ReadPipeline & operator=(const ReadPipeline &) = default;
    ReadPipeline(ReadPipeline &&) = default;
    ReadPipeline & operator=(ReadPipeline &&) = default;

    /// -- Source stage --
    /// Each setter takes ReadSettings which are stored alongside the source
    /// and used by build() for buffer sizing and readObject() calls.

    /// Set source from an object storage.
    void setSource(ObjectStoragePtr storage, StoredObjects objects, const ReadSettings & read_settings, std::optional<size_t> read_hint = {});

    /// Set source from a local file path.
    /// @param version  The version of the file that the key of the memory cache is made of. Not set if it is not a regular file.
    void setLocalFileSource(
        String path,
        StoredObjects objects,
        const ReadSettings & read_settings,
        std::optional<size_t> read_hint = {},
        std::optional<PlatformFileVersion> version = {});

    /// Set source from a backup.
    void setBackupSource(std::shared_ptr<IBackup> backup, String path, StoredObjects objects, const ReadSettings & read_settings);

    /// Set source with a custom buffer creator (for testing or custom backends).
    void setSource(BufferCreator creator, StoredObjects objects, const ReadSettings & read_settings);

    /// -- Gather stage (ReadBufferFromRemoteFSGather) --
    /// Joins an object's multiple blobs into one seekable buffer (object storage only, not local disk).
    void needGather();

    /// -- Filesystem cache stage --
    void needFilesystemCache(
        FileCachePtr cache,
        String storage_hash,
        FilesystemCacheSettings cache_settings,
        std::shared_ptr<FilesystemCacheLog> cache_log = nullptr);

    /// Overload with a custom cache key and origin, bypassing the default
    /// `FileCacheKey::fromObject(storage_hash, object.remote_path)` derivation.
    /// Used by `StorageObjectStorageSource` where the cache key is `SipHash(<storage hash> + path + etag)`.
    void needFilesystemCache(
        FileCachePtr cache,
        FileCacheKey cache_key,
        FileCacheOriginInfo origin,
        FilesystemCacheSettings cache_settings,
        std::shared_ptr<FilesystemCacheLog> cache_log = nullptr);

    /// -- Memory cache stage --
    /// The cache pointer travels inside `page_cache_settings.cache`; a null cache disables the stage.
    void needMemoryCache(String cache_path_prefix, PageCacheSettings page_cache_settings);

    /// Overload with a fully custom page cache key (path + file_version), bypassing the default
    /// `cache_path_prefix + object.remote_path` derivation.
    /// Used by `StorageObjectStorageSource` where the key is `"s3:<storage hash>:" + path` with `"etag:" + etag`.
    void needMemoryCache(
        String custom_cache_path,
        String custom_file_version,
        PageCacheSettings page_cache_settings);

    /// -- Distributed cache stage (sits between Gather and MemoryCache) --
    /// Implementation is in the DistributedCache module (ENABLE_DISTRIBUTED_CACHE).
    /// When enabled, reads go through the distributed cache with fallback to Gather.
    /// @param include_credentials_in_cache_key  When true, object storage credentials are
    ///        included in the cache key hash. Set to true for table engine reads (s3(...), etc.)
    ///        where different users may access the same path with different credentials.
    /// @param include_etag_in_cache_key  When true, `StoredObject::cache_token_hash` is included in the
    ///        cache key hash and pins an S3 cache fill, as table engine objects can be rewritten.
    void needDistributedCache(bool include_credentials_in_cache_key = false, bool include_etag_in_cache_key = false);

    /// -- Async prefetch stage --
    void needAsyncPrefetch(
        IAsynchronousReader & reader,
        AsyncReadCountersPtr async_read_counters = nullptr,
        FilesystemReadPrefetchesLogPtr prefetches_log = nullptr);

    /// -- Decryption stage --
    /// The key_finder callback is called at build time with the key fingerprint
    /// read from the encryption header. It must return the decryption key.
    void needDecryption(String path, size_t buffer_size, KeyFinderFunc key_finder);

    /// The end of the first range the caller will read, in the coordinates of the decrypted file. The decryption
    /// stage reads the header before the caller sets its range, so it bounds the source with this position first:
    /// otherwise the source request starts unbounded and is reopened when the caller sets the range.
    void setInitialReadUntilPosition(size_t position) { initial_read_until_position = position; }

    /// For a caller that reads a range of the decrypted file. With a filesystem cache below, the decryption stage reads
    /// the headers bounded to them (see `ReadBuffer::setReadBounds`) and lifts those bounds afterwards, so the caller's
    /// own bounds, or none, apply to its reads.
    void boundEncryptionHeaderRead() { bound_encryption_header_read = true; }

    /// Let the `ReaderExecutor` path reuse held source connections, bounded by this limit. When it is
    /// not set, the executor uses the stateless one-shot path.
    void needLongConnectionLimit(std::shared_ptr<LongConnectionLimit> limit);

    /// Let the executor cache this file's encryption headers in `cache`. Set it only for encrypted
    /// disks on random-object-key backends (see `DiskEncrypted::prepareRead`). Deterministic-path
    /// backends and url or external reads leave it null, so a reused key cannot serve a stale header.
    void needEncryptionHeaderCache(std::shared_ptr<EncryptionHeaderCache> cache) { encryption_header_cache = std::move(cache); }

    /// -- Build the final ReadBuffer chain --
    /// Uses the ReadSettings stored in the source stage.
    std::unique_ptr<ReadBufferFromFileBase> build() const;

    /// Returns a human-readable description of active stages,
    /// e.g. "Source -> FilesystemCache -> Gather -> Async".
    String describe() const;

    ReadPipeline clone() const;

    bool hasSource() const { return source.has_value(); }
    const StoredObjects & getStoredObjects() const;

private:
    struct SourceStage
    {
        StoredObjects objects;
        std::variant<ObjectStorageSource, LocalFileSource, BackupSource, CustomSource> source;
        ReadSettings read_settings;
    };

    struct FilesystemCacheStage
    {
        FileCachePtr cache;
        std::shared_ptr<FilesystemCacheLog> cache_log;
        FilesystemCacheSettings cache_settings;
        String storage_hash;
        std::optional<FileCacheKey> custom_cache_key;       /// Override per-object cache key
        std::optional<FileCacheOriginInfo> custom_origin;   /// Override origin
    };

    struct MemoryCacheStage
    {
        String cache_path_prefix;
        PageCacheSettings page_cache_settings;          /// Carries the `cache` shared_ptr
        std::optional<String> custom_cache_path;        /// Override the full cache key path
        std::optional<String> custom_file_version;      /// Override the file_version in the cache key
    };

    struct AsyncPrefetchStage
    {
        IAsynchronousReader * reader = nullptr;
        AsyncReadCountersPtr async_read_counters;
        FilesystemReadPrefetchesLogPtr prefetches_log;
    };

    struct DecryptionStage
    {
        String path;
        size_t buffer_size;
        KeyFinderFunc key_finder;
    };


    struct DistributedCacheStage
    {
        bool include_credentials_in_cache_key = false;
        bool include_etag_in_cache_key = false;
    };

    std::optional<SourceStage> source;
    bool gather = false;
    std::shared_ptr<LongConnectionLimit> long_connection_limit;
    VectorWithMemoryTracking<FilesystemCacheStage> filesystem_caches;
    std::optional<MemoryCacheStage> memory_cache;
    std::optional<DistributedCacheStage> distributed_cache;
    std::optional<AsyncPrefetchStage> async_prefetch;
    VectorWithMemoryTracking<DecryptionStage> decryption_stages;
    std::optional<size_t> initial_read_until_position;
    bool bound_encryption_header_read = false;
    /// Global encryption-header cache for the executor; null unless a random-object-key disk set it.
    std::shared_ptr<EncryptionHeaderCache> encryption_header_cache;

    LoggerPtr log = getReadPipelineLogger();

    /// Experimental `ReaderExecutor` path (gated by `use_reader_executor`). Returns nullptr when the
    /// setting is off, the source variant is not supported, or a stage the executor cannot handle is
    /// configured (the page cache, the distributed cache, or async prefetch). The caller then falls
    /// back to the legacy nested-buffer pipeline. When it returns a buffer, `build` must NOT apply the
    /// `wrap*` stages.
    std::unique_ptr<ReadBufferFromFileBase> tryBuildReaderExecutor() const;

    /// Whether the memory (page) cache stage will actually run. `needMemoryCache` requests it, but it
    /// is skipped for objects of unknown size: the page cache addresses the file by absolute offset
    /// and reads `getFileSize()` up front, which an object served without `Content-Length` cannot
    /// provide. The source stages gate `use_external_buffer` on this, so the inner reader is not left
    /// in external-buffer mode without a driver.
    bool usesMemoryCache() const;

    /// build() helpers: one per logical stage group.
    /// Each helper reads private state and returns the (partial) impl buffer.
    /// `query_id` and `query_status` are captured once on the calling thread before any stage runs.
    std::unique_ptr<ReadBufferFromFileBase> buildGatherStage(
        const std::string & query_id, const QueryStatusPtr & query_status) const;
    std::unique_ptr<ReadBufferFromFileBase> buildSingleObjectStage(const std::string & query_id) const;
    std::unique_ptr<ReadBufferFromFileBase> wrapMemoryCache(std::unique_ptr<ReadBufferFromFileBase> impl) const;
    std::unique_ptr<ReadBufferFromFileBase> wrapAsyncPrefetch(std::unique_ptr<ReadBufferFromFileBase> impl) const;
    std::unique_ptr<ReadBufferFromFileBase> wrapDecryption(std::unique_ptr<ReadBufferFromFileBase> impl) const;
};

}
