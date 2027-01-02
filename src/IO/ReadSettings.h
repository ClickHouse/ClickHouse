#pragma once

#include <cstddef>
#include <optional>
#include <base/unit.h>
#include <Core/Defines.h>
#include <Core/Types.h>
#if ENABLE_DISTRIBUTED_CACHE
#include <IO/DistributedCacheSettings.h>
#endif
#include <IO/ReadMethod.h>
#include <Common/Priority.h>
#include <Common/Scheduler/ResourceLink.h>
#include <Common/IThrottler.h>

namespace DB
{

class MMappedFileCache;
class PageCache;
class Context;

/// Settings controlling reads from a remote filesystem (S3, Azure, HDFS, GCS, …).
/// Used by the transport-level read buffers (`ReadBufferFromS3`, `ReadBufferFromHDFS`, …).
struct RemoteFSReadSettings
{
    /// Method to use reading from remote filesystem (read | threadpool).
    RemoteFSReadMethod method = RemoteFSReadMethod::threadpool;

    /// Buffer size for remote filesystem reads.
    size_t buffer_size = DBMS_DEFAULT_BUFFER_SIZE;

    /// Enable async prefetching for remote reads.
    bool prefetch = false;

    /// Hint that the consumer reads the object at arbitrary offsets rather than streaming it
    /// sequentially from the start (for example, it reads a trailing index before the body). Read
    /// paths may use this to skip speculative from-start read-ahead that such a consumer would not
    /// consume.
    bool random_access = false;

    /// TODO: `max_backoff_ms` / `max_retries` are dead — assigned from public
    /// Settings `remote_fs_read_max_backoff_ms` / `remote_fs_read_backoff_max_tries`
    /// but no internal read path actually consumes them. Either wire them into
    /// a real retry policy or remove both the fields and the Settings together.
    size_t max_backoff_ms = 10000;
    size_t max_retries = 4;

    /// Minimum bytes between successive reads before a seek becomes a new request.
    size_t min_bytes_for_seek = DBMS_DEFAULT_BUFFER_SIZE;

    /// Floor for `buffer_size` when filesystem cache is active, to reduce cache fragmentation.
    /// Backed by the public Setting `prefetch_buffer_size` (name preserved for compatibility).
    size_t large_buffer_size = DBMS_DEFAULT_BUFFER_SIZE;

    /// HDFS-specific: use pread for non-async reads.
    bool enable_hdfs_pread = true;

    /// Log every blob storage read operation to system.blob_storage_log.
    bool enable_blob_storage_log = false;

    /// Abort a read of a killed query before its next buffer fill. Opt-in: a throw here
    /// is reported as a corrupt part on reads that validate or load parts, so only readers
    /// whose caller tolerates a cancellation exception may set it.
    bool interruptible_reads = false;

    /// Read a file until the end of its object, not until the size known from the metadata. For files that can be
    /// replaced under the same object key: the object can be newer than that size.
    bool ignore_object_size = false;
};

/// Settings controlling reads from the local filesystem.
/// Used by `createReadBufferFromFileBase` to pick a read method and buffer size.
struct LocalFSReadSettings
{
    /// Method to use reading from local filesystem.
    LocalFSReadMethod method = LocalFSReadMethod::pread;

    /// https://eklitzke.org/efficient-file-copying-on-linux
    size_t buffer_size = 128 * 1024;

    bool prefetch = false;

    /// For 'read', 'pread' and 'pread_threadpool' methods.
    size_t direct_io_threshold = 0;

    /// For 'mmap' method.
    size_t mmap_threshold = 0;
    std::shared_ptr<MMappedFileCache> mmap_cache;
};

/// Settings controlling HTTP transport retry/backoff and behavior.
/// Used by `ReadWriteBufferFromHTTP`.
struct HTTPReadSettings
{
    size_t max_tries = 10;
    size_t retry_initial_backoff_ms = 100;
    size_t retry_max_backoff_ms = 1600;
    bool skip_not_found_url_for_globs = true;
    bool make_head_request = true;
    /// The limits of the response header: `http_max_fields`, `http_max_field_name_size`, `http_max_field_value_size`.
    size_t max_fields = 1000;
    size_t max_field_name_size = 4 * 1024;
    size_t max_field_value_size = 128 * 1024;
};

/// Settings controlling the in-memory page cache behavior.
/// Used by CachedInMemoryReadBufferFromFile and the ReadPipeline memory cache stage.
struct PageCacheSettings
{
    bool read_if_exists_otherwise_bypass = false;
    /// Test-only: randomly evict cache entries to exercise the eviction path.
    bool random_eviction_for_tests = false;
    size_t block_size = 1 << 20;
    size_t lookahead_blocks = 16;
    size_t max_coalesced_bytes = 16 << 20;
    /// The page-cache instance (shared global cache). Null when the stage is disabled.
    std::shared_ptr<PageCache> cache;
};

/// Settings controlling the filesystem (disk) cache behavior.
/// Used by CachedOnDiskReadBufferFromFile and the ReadPipeline disk cache stage.
struct FilesystemCacheSettings
{
    bool read_if_exists_otherwise_bypass = false;
    /// A variant of the bypass above, set together with it: the `ReaderExecutor` caches a miss and drops the segment
    /// once it passes it, unless another reader used it. Readers without this mode see only the bypass.
    bool cache_temporarily = false;
    /// Cache-only mode for data with no backing storage (distributed-cache temporary data):
    /// a miss is an error, never a remote-FS bypass. Takes precedence over `read_if_exists_otherwise_bypass`.
    bool temp_cache_only = false;
    size_t segments_batch_size = 20;
    std::optional<size_t> boundary_alignment;
    bool allow_background_download = true;
    bool allow_background_download_for_metadata_files_in_packed_storage = true;
    bool allow_background_download_during_fetch = true;
    /// Hint to callers (DiskObjectStorage / StorageObjectStorageSource) to enlarge the remote-FS
    /// read buffer when this cache is active — reduces cache fragmentation. Not the cache's own buffer.
    /// Name kept aligned with the public setting `filesystem_cache_prefer_bigger_buffer_size` and
    /// the sister `DistributedCacheSettings::prefer_bigger_buffer_size`.
    bool prefer_bigger_buffer_size = true;
    size_t reserve_space_wait_lock_timeout_milliseconds = 1000;
    /// How long a read may wait for a file segment which is being downloaded by a concurrent query
    /// before bypassing the cache and reading directly from remote storage.
    size_t wait_for_concurrent_download_timeout_milliseconds = 1000;
    bool enable_log = false;
    bool verbose_logging = false;
};

struct ReadSettings
{
    /// Local filesystem source parameters (read method, buffer size, mmap/direct-io thresholds).
    LocalFSReadSettings local_fs_settings;

    /// Remote filesystem source parameters (S3/Azure/HDFS/GCS read method, buffer size, retry policy).
    RemoteFSReadSettings remote_fs_settings;

    /// For 'pread_threadpool'/'io_uring' method and async prefetch. Lower value is higher priority.
    Priority priority;

    bool enable_filesystem_read_prefetches_log = false;

    /// Toggle for the filesystem cache stage. The stage parameters live in `filesystem_cache_settings`.
    bool enable_filesystem_cache = true;
    FilesystemCacheSettings filesystem_cache_settings;

    /// Toggles for the page cache stage (decided per-disk before composing the pipeline).
    /// The stage parameters live in `page_cache_settings`.
    bool use_page_cache_for_disks_without_file_cache = false;
    bool use_page_cache_with_distributed_cache = false;
    bool use_page_cache_for_local_disks = false;
    bool use_page_cache_for_object_storage = false;
    PageCacheSettings page_cache_settings;

    /// Experimental pipeline read executor. When `enabled`, `ReadPipeline::build` sends supported reads
    /// through `ReaderExecutor` instead of the legacy stack of read buffers. The long-connection knobs
    /// apply only on the executor path. `use_long_connections` reuses one held source connection across
    /// sequential windows. `min_bytes_for_seek` bridges a small forward gap on that connection instead
    /// of reopening. `max_tail_for_drain` drains the tail to finish a dropped connection.
    struct ReaderExecutorSettings
    {
        bool enabled = false;
        bool use_long_connections = true;
        size_t window_size = DEFAULT_READER_EXECUTOR_WINDOW_SIZE;
        size_t block_size = DEFAULT_READER_EXECUTOR_BLOCK_SIZE;
        size_t min_bytes_for_seek = DEFAULT_READER_EXECUTOR_MIN_BYTES_FOR_SEEK;
        size_t max_tail_for_drain = DEFAULT_READER_EXECUTOR_MAX_TAIL_FOR_DRAIN;
        size_t plan_look_ahead = DEFAULT_READER_EXECUTOR_PLAN_LOOK_AHEAD;
    };
    ReaderExecutorSettings reader_executor;

    /// Bandwidth throttler to use during reading
    ThrottlerPtr remote_throttler;
    ThrottlerPtr local_throttler;

    IOSchedulingSettings io_scheduling;

    /// HTTP transport retry/backoff parameters.
    HTTPReadSettings http_settings;

    bool read_through_distributed_cache = false;
#if ENABLE_DISTRIBUTED_CACHE
    DistributedCacheSettings distributed_cache_settings;
#endif

    [[nodiscard]] ReadSettings adjustBufferSize(size_t file_size) const;

    /// Verification/metadata-read mode: disable every read-side cache (and the
    /// cache-stage logs that come with them). Used by `checkDataPart`,
    /// restore, and iceberg metadata reads.
    void disableCaches();

    /// Configure the remote-FS source for reading a small object-storage file
    /// (sets threadpool method, disables prefetch, shrinks the buffer). Used by
    /// metadata-storage operations that fetch small per-object files.
    void useForSmallRemoteRead(size_t buffer_size);
};

ReadSettings getReadSettings();

ReadSettings getReadSettingsForMetadata();
}
