#include <Interpreters/ServerAsynchronousMetrics.h>

#include <Interpreters/Aggregator.h>
#include <Interpreters/AsynchronousMetricLog.h>
#include <Interpreters/DatabaseCatalog.h>
#include <Interpreters/FileCache/FileCache.h>
#include <Interpreters/FileCache/FileCacheFactory.h>
#include <Interpreters/Context.h>
#include <Interpreters/Cache/QueryResultCache.h>
#include <Interpreters/ExternalDictionariesLoader.h>

#include <Dictionaries/IDictionary.h>

#if ENABLE_DISTRIBUTED_CACHE
#include <DistributedCache/Utils.h>
#endif

#include <Databases/IDatabase.h>

#include <Disks/DiskObjectStorage/DiskObjectStorage.h>

#include <IO/UncompressedCache.h>
#include <IO/MMappedFileCache.h>
#include <Common/PageCache.h>
#include <Common/quoteString.h>
#include <Common/HTTPConnectionPool.h>
#include <Common/HistogramMetrics.h>
#include <Common/ProfileEvents.h>
#include <Common/TCPSocketMemInfo.h>
#include <Common/UDFProcessRegistry.h>
#include <Common/setThreadName.h>


#include "config.h"
#if USE_AWS_S3
#include <IO/S3/Client.h>
#endif

#if USE_GPU
#include <Core/ServerSettings.h>
#include <GPU/GPUDevice.h>
#endif

#include <Storages/StorageProxy.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/StorageMergeTree.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Storages/StorageSimpleReplicatedMergeTree.h>
#if CLICKHOUSE_CLOUD
#include <Storages/StorageSharedMergeTree.h>
#endif

#include <Coordination/KeeperAsynchronousMetrics.h>

#if defined(OS_DARWIN)
#include <mach/mach.h>
#include <mach/mach_vm.h>
#include <mach/vm_statistics.h>
#endif

#if defined(OS_LINUX) && __has_include(<linux/sock_diag.h>)
namespace HistogramMetrics
{
    extern Metric & HTTPPoolTCPBufBytesDiskRcv;
    extern Metric & HTTPPoolTCPBufBytesDiskSnd;
    extern Metric & HTTPPoolTCPBufBytesStorageRcv;
    extern Metric & HTTPPoolTCPBufBytesStorageSnd;
    extern Metric & HTTPPoolTCPBufBytesHTTPRcv;
    extern Metric & HTTPPoolTCPBufBytesHTTPSnd;
}
#endif

namespace ProfileEvents
{
    extern const Event ReaderExecutorModeledCostMicroseconds;
    extern const Event ReaderExecutorDeliveredBytes;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int TABLE_IS_READ_ONLY;
    extern const int TABLE_IS_PERMANENTLY_READ_ONLY;
}

#if USE_GPU
namespace ServerSetting
{
    extern const ServerSettingsBool enable_gpu;
}
#endif

namespace
{

template <typename Max, typename T>
void calculateMax(Max & max, T x)
{
    if (Max(x) > max)
        max = x;
}

template <typename Max, typename Sum, typename T>
void calculateMaxAndSum(Max & max, Sum & sum, T x)
{
    sum += x;
    if (Max(x) > max)
        max = x;
}

#if defined(OS_LINUX) && __has_include(<linux/sock_diag.h>)

/// For one connection pool group, observe each tracked socket's rmem/wmem into the
/// corresponding histogram and emit per-group total async metrics.
void emitTCPBufferMetrics(
    const std::vector<uint64_t> & inodes,
    const char * group_name,
    HistogramMetrics::Metric & rcv_histogram,
    HistogramMetrics::Metric & snd_histogram,
    const std::unordered_map<uint64_t, TCPSocketMemInfo> & meminfo_by_inode,
    AsynchronousMetricValues & new_values)
{
    bool any = false;
    uint64_t rmem_total = 0;
    uint64_t wmem_total = 0;

    for (uint64_t inode : inodes)
    {
        if (auto it = meminfo_by_inode.find(inode); it != meminfo_by_inode.end())
        {
            any = true;
            rcv_histogram.observe(static_cast<double>(it->second.rmem));
            snd_histogram.observe(static_cast<double>(it->second.wmem));
            rmem_total += it->second.rmem;
            wmem_total += it->second.wmem;
        }
    }

    if (!any)
        return;

    new_values[fmt::format("HTTPConnectionPool{}TCPRcvBufTotalBytes", group_name)]
        = {static_cast<double>(rmem_total),
           "Total kernel TCP receive buffer memory (sk_rmem_alloc) across all HTTP connection pool sockets."};
    new_values[fmt::format("HTTPConnectionPool{}TCPSndBufTotalBytes", group_name)]
        = {static_cast<double>(wmem_total),
           "Total kernel TCP transmit buffer memory (sk_wmem_alloc) across all HTTP connection pool sockets."};
}

/// Observe kernel TCP buffer memory of HTTP connection pool sockets into per-group histograms,
/// and emit per-group total async metrics. Uses sock_diag netlink to read per-socket rmem/wmem.
void updateHTTPConnectionPoolTCPBufferMetrics(
    const HTTPConnectionPools::PoolSocketInodes & pool_inodes,
    AsynchronousMetricValues & new_values)
{
    if (pool_inodes.empty())
        return;

    auto meminfo_by_inode = getTCPSocketMemInfoByInode();
    if (meminfo_by_inode.empty())
        return;

    emitTCPBufferMetrics(pool_inodes.disk, "Disk",
        HistogramMetrics::HTTPPoolTCPBufBytesDiskRcv, HistogramMetrics::HTTPPoolTCPBufBytesDiskSnd,
        meminfo_by_inode, new_values);
    emitTCPBufferMetrics(pool_inodes.storage, "Storage",
        HistogramMetrics::HTTPPoolTCPBufBytesStorageRcv, HistogramMetrics::HTTPPoolTCPBufBytesStorageSnd,
        meminfo_by_inode, new_values);
    emitTCPBufferMetrics(pool_inodes.http, "HTTP",
        HistogramMetrics::HTTPPoolTCPBufBytesHTTPRcv, HistogramMetrics::HTTPPoolTCPBufBytesHTTPSnd,
        meminfo_by_inode, new_values);
}

#endif

}

ServerAsynchronousMetrics::ServerAsynchronousMetrics(
    ContextPtr global_context_,
    unsigned update_period_seconds,
    bool update_heavy_metrics_,
    unsigned heavy_metrics_update_period_seconds,
    const ProtocolServerMetricsFunc & protocol_server_metrics_func_,
    bool update_jemalloc_epoch_,
    bool update_rss_)
    : WithContext(global_context_)
    , AsynchronousMetricsWithContext(
        update_period_seconds,
        protocol_server_metrics_func_,
        update_jemalloc_epoch_,
        update_rss_,
        global_context_)
    , update_heavy_metrics(update_heavy_metrics_)
    , heavy_metric_update_period(heavy_metrics_update_period_seconds)
{
#if defined(OS_LINUX)
    /// Only open `/proc/self/smaps` when heavy metrics are enabled. The
    /// `MemoryThreadStacks*` values are emitted from the heavy-metrics
    /// path, so without it the fd is unused and the failure-to-open
    /// warning would be noise on default servers in restricted containers.
    if (update_heavy_metrics)
    {
        try
        {
            vm_smaps.emplace("/proc/self/smaps");
        }
        catch (...)
        {
            /// /proc/self/smaps may not be accessible (sandbox, restricted container, etc.).
            /// The thread-stack metrics will simply not be published in that case.
            LOG_WARNING(log, "MemoryThreadStacks* metrics are disabled: failed to access /proc/self/smaps. {}", getCurrentExceptionMessage(/*with_stacktrace=*/ true));
        }
    }
#endif
}

ServerAsynchronousMetrics::~ServerAsynchronousMetrics()
{
    /// NOTE: stop() from base class is not enough, since this leads to leak on vptr
    stop();
}

void ServerAsynchronousMetrics::updateImpl(TimePoint update_time, TimePoint current_time, bool force_update, bool first_run, AsynchronousMetricValues & new_values)
{
    {
        size_t total_bytes = 0;
        size_t max_bytes = 0;
        size_t total_files = 0;
        size_t active_bytes = 0;
        size_t passive_bytes = 0;
        size_t idle_bytes = 0;
        size_t large_active_bytes = 0;
        size_t large_passive_bytes = 0;
        size_t large_idle_bytes = 0;
        FileCacheSegmentSizes::Buckets size_buckets{};

        for (const auto & cache_data : FileCacheFactory::instance().getUniqueInstances())
        {
            total_bytes += cache_data->cache->getUsedCacheSize();
            max_bytes += cache_data->cache->getMaxCacheSize();
            total_files += cache_data->cache->getFileSegmentsNum();

            const auto cache_buckets = cache_data->cache->getSegmentSizes().getBuckets();
            for (size_t i = 0; i < size_buckets.size(); ++i)
            {
                size_buckets[i].segments += cache_buckets[i].segments;
                size_buckets[i].bytes += cache_buckets[i].bytes;
            }

            const auto efficiency = cache_data->cache->getEfficiency().getSnapshot();
            active_bytes += efficiency.active_bytes;
            passive_bytes += efficiency.passive_bytes;
            idle_bytes += efficiency.idle_bytes;
            large_active_bytes += efficiency.large_active_bytes;
            large_passive_bytes += efficiency.large_passive_bytes;
            large_idle_bytes += efficiency.large_idle_bytes;
        }

        new_values["FilesystemCacheBytes"] = { total_bytes,
            "Total bytes in the `cache` virtual filesystem. This cache is hold on disk." };
        new_values["FilesystemCacheCapacity"] = { max_bytes,
            "Total capacity in the `cache` virtual filesystem. This cache is hold on disk." };
        new_values["FilesystemCacheFiles"] = { total_files,
            "Total number of cached file segments in the `cache` virtual filesystem. This cache is hold on disk." };
        new_values["FilesystemCacheActiveBytes"] = { active_bytes,
            "Unique bytes of the `cache` virtual filesystem served from the cache in the last full efficiency window (`efficiency_window_sec`), rounded up to 64 KiB granules. Only bytes served from the cache count; a read that fills the cache does not. A hit counts the bytes that the cache fills into the read buffer (one buffer, `prefetch_buffer_size` by default, cut at the end of the read), not the bytes that the query decompresses. A read counts when the reader releases the file segment, so a read at the end of a window can count in the next one. The window is frozen at most one asynchronous metrics update after it ends. Active, passive and idle bytes add up to the cache size without temporary data and without the downloads in progress." };
        new_values["FilesystemCachePassiveBytes"] = { passive_bytes,
            "Bytes of the `cache` virtual filesystem not served from the cache in the last full efficiency window, in file segments with at least one cache hit in it. Cache efficiency is active / (active + passive)." };
        new_values["FilesystemCacheIdleBytes"] = { idle_bytes,
            "Bytes of the `cache` virtual filesystem in file segments with no cache hit in the last full efficiency window. Temporary data is not counted." };
        new_values["FilesystemCacheLargeSegmentsActiveBytes"] = { large_active_bytes,
            "The part of `FilesystemCacheActiveBytes` in large file segments: the ones with a range larger than `boundary_alignment`." };
        new_values["FilesystemCacheLargeSegmentsPassiveBytes"] = { large_passive_bytes,
            "The part of `FilesystemCachePassiveBytes` in large file segments: the ones with a range larger than `boundary_alignment`." };
        new_values["FilesystemCacheLargeSegmentsIdleBytes"] = { large_idle_bytes,
            "The part of `FilesystemCacheIdleBytes` in large file segments: the ones with a range larger than `boundary_alignment`." };

        AsynchronousMetricKeyValues segments_by_size;
        AsynchronousMetricKeyValues bytes_by_size;
        for (size_t i = 0; i < size_buckets.size(); ++i)
        {
            const String bucket = FileCacheSegmentSizes::getBucketName(i);
            segments_by_size[bucket] = static_cast<double>(size_buckets[i].segments);
            bytes_by_size[bucket] = static_cast<double>(size_buckets[i].bytes);
        }
        new_values["FilesystemCacheFileSegmentsBySize"] = { "size", std::move(segments_by_size),
            "The number of file segments in the `cache` virtual filesystem by the size of their range. The key is the inclusive upper bound of the size bucket in bytes, or `inf`. Temporary data is not counted. A download counts when the downloader releases the file segment." };
        new_values["FilesystemCacheBytesBySegmentSize"] = { "size", std::move(bytes_by_size),
            "Bytes in the `cache` virtual filesystem by the size of the file segment range. The key is the inclusive upper bound of the size bucket in bytes, or `inf`. Temporary data is not counted. A download counts when the downloader releases the file segment." };
    }

    /// Experimental ReaderExecutor read-path efficiency KPI: modeled cost (ms) per MiB of
    /// requested bytes, as a ratio of two ProfileEvents' deltas over the interval (idle -> 0).
    {
        const UInt64 cost_us = static_cast<UInt64>(ProfileEvents::global_counters[ProfileEvents::ReaderExecutorModeledCostMicroseconds]);
        const UInt64 req_bytes = static_cast<UInt64>(ProfileEvents::global_counters[ProfileEvents::ReaderExecutorDeliveredBytes]);
        if (!first_run)
        {
            const UInt64 d_cost = cost_us - prev_reader_executor_cost_us;
            const UInt64 d_req = req_bytes - prev_reader_executor_requested_bytes;
            const double ms_per_mib = d_req > 0
                ? (static_cast<double>(d_cost) / 1000.0) / (static_cast<double>(d_req) / (1024.0 * 1024.0))
                : 0.0;
            new_values["ReaderExecutorModeledCostMsPerRequestedMiB"] = { ms_per_mib,
                "Experimental ReaderExecutor read-path efficiency: modeled cost (ms) per MiB of requested"
                " bytes over the last update interval, instance-wide -- the ratio of the deltas of"
                " ProfileEvents ReaderExecutorModeledCostMicroseconds and ReaderExecutorDeliveredBytes."
                " Lower is better: the bandwidth floor is ~20 (a clean source read), cache hits trend to 0,"
                " over-fetch and incomplete connections push it up. 0 means no executor reads in the interval." };
        }
        prev_reader_executor_cost_us = cost_us;
        prev_reader_executor_requested_bytes = req_bytes;
    }

    if (auto page_cache = getContext()->getPageCache())
    {
        new_values["PageCacheMaxBytes"] = { page_cache->maxSizeInBytes(),
            "Current limit on the size of userspace page cache, in bytes." };
    }

#if ENABLE_DISTRIBUTED_CACHE
    DistributedCache::updateDistributedCacheMetrics(new_values);
#endif

#if USE_GPU
    /// The server takes the GPU at its start when `enable_gpu` is set, before the metrics start, and lets it go after they stop.
    if (getContext()->getServerSettings()[ServerSetting::enable_gpu])
    {
        try
        {
            const GPU::GPUMemoryUsage usage = getContext()->getGPU().memoryUsage();
            new_values["GPUMemoryPoolUsedBytes"] = { usage.pool_used,
                "Device memory that the queries on the GPU hold, in bytes, of the device's memory pool, which all of their"
                " device memory is from." };
            new_values["GPUMemoryPoolReservedBytes"] = { usage.pool_reserved,
                "Device memory that the device's memory pool took from the driver, in bytes: what the queries hold, and the"
                " freed memory that the pool keeps for reuse, up to `gpu_memory_pool_release_threshold`." };
            new_values["GPUMemoryFreeBytes"] = { usage.device_free,
                "Free memory of the GPU, in bytes, as the driver tells it, after the memory of every process on the device." };
            new_values["GPUMemoryTotalBytes"] = { usage.device_total,
                "Total memory of the GPU, in bytes." };
            new_values["GPUPinnedMemoryUsedBytes"] = { usage.pinned_used,
                "Pinned host memory that the queries on the GPU hold, in bytes, which the device copies to and from." };
            new_values["GPUPinnedMemoryReservedBytes"] = { usage.pinned_reserved,
                "Pinned host memory that the pool of it took from the system, in bytes: what the queries hold, and the freed"
                " memory that the pool keeps for reuse, up to `gpu_pinned_memory_pool_release_threshold`." };
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }
    }
#endif

    new_values["Uptime"] = { getContext()->getUptimeSeconds(),
        "The server uptime in seconds. It includes the time spent for server initialization before accepting connections." };

#if defined(OS_LINUX)
    try
    {
        const auto udf_processes_sample = UDFProcessRegistry::instance().sample();
        new_values["ExecutableUserDefinedFunctionMemoryResidentBytes"] = { udf_processes_sample.memory_resident_bytes,
            "Sum of the resident set size (VmRSS) over all live processes of executable and executable_pool user-defined"
            " functions and their descendant processes, in bytes. Idle executable_pool workers are included."
            " Shared pages are counted once per process, so the sum is an upper bound that can exceed the unique"
            " physical memory footprint of the UDF processes." };
        new_values["ExecutableUserDefinedFunctionProcesses"] = { udf_processes_sample.process_count,
            "Number of live processes spawned for executable and executable_pool user-defined functions,"
            " including their descendant processes." };
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
#endif

    if (const auto stats = getHashTablesCacheStatistics())
    {
        new_values["HashTableStatsCacheEntries"] = { stats->entries,
            "The number of entries in the cache of hash table sizes."
            " The cache for hash table sizes is used for predictive optimization of GROUP BY." };
        new_values["HashTableStatsCacheHits"] = { stats->hits,
            "The number of times the prediction of a hash table size was correct." };
        new_values["HashTableStatsCacheMisses"] = { stats->misses,
            "The number of times the prediction of a hash table size was incorrect." };
    }

    /// Free space in filesystems at data path and logs path.
    {
        auto stat = getStatVFS(getContext()->getPath());

        new_values["FilesystemMainPathTotalBytes"] = { stat.f_blocks * stat.f_frsize,
            "The size of the volume where the main ClickHouse path is mounted, in bytes." };
        new_values["FilesystemMainPathAvailableBytes"] = { stat.f_bavail * stat.f_frsize,
            "Available bytes on the volume where the main ClickHouse path is mounted." };
        new_values["FilesystemMainPathUsedBytes"] = { (stat.f_blocks - stat.f_bavail) * stat.f_frsize,
            "Used bytes on the volume where the main ClickHouse path is mounted." };
        new_values["FilesystemMainPathTotalINodes"] = { stat.f_files,
            "The total number of inodes on the volume where the main ClickHouse path is mounted. If it is less than 25 million, it indicates a misconfiguration." };
        new_values["FilesystemMainPathAvailableINodes"] = { stat.f_favail,
            "The number of available inodes on the volume where the main ClickHouse path is mounted. If it is close to zero, it indicates a misconfiguration, and you will get 'no space left on device' even when the disk is not full." };
        new_values["FilesystemMainPathUsedINodes"] = { stat.f_files - stat.f_favail,
            "The number of used inodes on the volume where the main ClickHouse path is mounted. This value mostly corresponds to the number of files." };
    }

    {
        /// Current working directory of the server is the directory with logs.
        auto stat = getStatVFS(".");

        new_values["FilesystemLogsPathTotalBytes"] = { stat.f_blocks * stat.f_frsize,
            "The size of the volume where ClickHouse logs path is mounted, in bytes. It's recommended to have at least 10 GB for logs." };
        new_values["FilesystemLogsPathAvailableBytes"] = { stat.f_bavail * stat.f_frsize,
            "Available bytes on the volume where ClickHouse logs path is mounted. If this value approaches zero, you should tune the log rotation in the configuration file." };
        new_values["FilesystemLogsPathUsedBytes"] = { (stat.f_blocks - stat.f_bavail) * stat.f_frsize,
            "Used bytes on the volume where ClickHouse logs path is mounted." };
        new_values["FilesystemLogsPathTotalINodes"] = { stat.f_files,
            "The total number of inodes on the volume where ClickHouse logs path is mounted." };
        new_values["FilesystemLogsPathAvailableINodes"] = { stat.f_favail,
            "The number of available inodes on the volume where ClickHouse logs path is mounted." };
        new_values["FilesystemLogsPathUsedINodes"] = { stat.f_files - stat.f_favail,
            "The number of used inodes on the volume where ClickHouse logs path is mounted." };
    }


    /// Free and total space on every configured disk.
    {
        DisksMap disks_map = getContext()->getDisksMap();

        AsynchronousMetricKeyValues disk_total;
        AsynchronousMetricKeyValues disk_used;
        AsynchronousMetricKeyValues disk_available;
        AsynchronousMetricKeyValues disk_unreserved;
#if USE_AWS_S3
        AsynchronousMetricKeyValues disk_put_object_throttler_rps;
        AsynchronousMetricKeyValues disk_put_object_throttler_available;
        AsynchronousMetricKeyValues disk_get_object_throttler_rps;
        AsynchronousMetricKeyValues disk_get_object_throttler_available;
#endif
        AsynchronousMetricKeyValues dead_blobs_queue_estimate;
        AsynchronousMetricKeyValues missing_blobs_queue_estimate;

        for (const auto & [name, disk] : disks_map)
        {
            auto total = disk->getTotalSpace();

            /// Some disks don't support information about the space.
            if (total)
            {
                auto available = disk->getAvailableSpace();
                auto unreserved = disk->getUnreservedSpace();

                disk_total[name] = static_cast<double>(*total);

                if (available)
                {
                    disk_used[name] = static_cast<double>(*total - *available);
                    disk_available[name] = static_cast<double>(*available);
                }

                if (unreserved)
                    disk_unreserved[name] = static_cast<double>(*unreserved);
            }

#if USE_AWS_S3
            if (auto s3_client = disk->tryGetS3StorageClient())
            {
                if (auto put_throttler = s3_client->getPutRequestThrottler())
                {
                    disk_put_object_throttler_rps[name] = static_cast<double>(put_throttler->getMaxSpeed());
                    disk_put_object_throttler_available[name] = static_cast<double>(put_throttler->getAvailable());
                }
                if (auto get_throttler = s3_client->getGetRequestThrottler())
                {
                    disk_get_object_throttler_rps[name] = static_cast<double>(get_throttler->getMaxSpeed());
                    disk_get_object_throttler_available[name] = static_cast<double>(get_throttler->getAvailable());
                }
            }
#endif

            if (auto object_storage_disk = std::dynamic_pointer_cast<DiskObjectStorage>(disk))
            {
                dead_blobs_queue_estimate[name] = static_cast<double>(object_storage_disk->getDeadBlobsQueueEstimate());
                missing_blobs_queue_estimate[name] = static_cast<double>(object_storage_disk->getMissingBlobsQueueEstimate());
            }
        }

        if (!disk_total.empty())
            new_values["DiskTotal"] = { "disk", std::move(disk_total),
                "The total size in bytes of every disk (virtual filesystem), keyed by the disk name. Remote filesystems may not provide this information and can show a large value like 16 EiB." };

        if (!disk_used.empty())
            new_values["DiskUsed"] = { "disk", std::move(disk_used),
                "Used bytes on every disk (virtual filesystem), keyed by the disk name. Remote filesystems do not always provide this information." };

        if (!disk_available.empty())
            new_values["DiskAvailable"] = { "disk", std::move(disk_available),
                "Available bytes on every disk (virtual filesystem), keyed by the disk name. Remote filesystems may not provide this information and can show a large value like 16 EiB." };

        if (!disk_unreserved.empty())
            new_values["DiskUnreserved"] = { "disk", std::move(disk_unreserved),
                "Available bytes on every disk (virtual filesystem) without the reservations for merges, fetches, and moves, keyed by the disk name. Remote filesystems may not provide this information and can show a large value like 16 EiB." };

#if USE_AWS_S3
        if (!disk_put_object_throttler_rps.empty())
        {
            new_values["DiskPutObjectThrottlerRPS"] = { "disk", std::move(disk_put_object_throttler_rps),
                "PutObject Request throttling limit on every disk in requests per second (virtual filesystem), keyed by the disk name. Local filesystems may not provide this information." };
            new_values["DiskPutObjectThrottlerAvailable"] = { "disk", std::move(disk_put_object_throttler_available),
                "Number of PutObject requests that can be currently issued without hitting throttling limit on every disk (virtual filesystem), keyed by the disk name. Local filesystems may not provide this information." };
        }

        if (!disk_get_object_throttler_rps.empty())
        {
            new_values["DiskGetObjectThrottlerRPS"] = { "disk", std::move(disk_get_object_throttler_rps),
                "GetObject Request throttling limit on every disk in requests per second (virtual filesystem), keyed by the disk name. Local filesystems may not provide this information." };
            new_values["DiskGetObjectThrottlerAvailable"] = { "disk", std::move(disk_get_object_throttler_available),
                "Number of GetObject requests that can be currently issued without hitting throttling limit on every disk (virtual filesystem), keyed by the disk name. Local filesystems may not provide this information." };
        }
#endif

        if (!dead_blobs_queue_estimate.empty())
        {
            new_values["DeadBlobsQueueEstimate"] = { "disk", std::move(dead_blobs_queue_estimate),
                "Estimated number of blobs enqueued for removal from the disk object storage (the blob manager dead queue), keyed by the disk name. Disks without blob replication report 0." };
            new_values["MissingBlobsQueueEstimate"] = { "disk", std::move(missing_blobs_queue_estimate),
                "Estimated number of blobs awaiting replication to other locations of the disk (the blob manager missing queue), keyed by the disk name. Disks without blob replication report 0." };
        }
    }

    {
        auto databases = DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false});

        size_t max_queue_size = 0;
        size_t max_inserts_in_queue = 0;
        size_t max_merges_in_queue = 0;

        size_t sum_queue_size = 0;
        size_t sum_inserts_in_queue = 0;
        size_t sum_merges_in_queue = 0;

        size_t max_absolute_delay = 0;
        size_t max_relative_delay = 0;

        size_t max_part_count_for_partition = 0;

        size_t number_of_databases = 0;
        for (const auto & [db_name, _] : databases)
            if (db_name != DatabaseCatalog::TEMPORARY_DATABASE)
                ++number_of_databases; /// filter out the internal database for temporary tables, system table "system.databases" behaves the same way

        size_t total_number_of_tables = 0;

        size_t total_number_of_bytes = 0;
        size_t total_number_of_bytes_uncompressed = 0;
        size_t total_number_of_rows = 0;
        size_t total_number_of_parts = 0;

        size_t total_number_of_tables_system = 0;

        size_t total_number_of_bytes_system = 0;
        size_t total_number_of_bytes_uncompressed_system = 0;
        size_t total_number_of_rows_system = 0;
        size_t total_number_of_parts_system = 0;

        size_t total_primary_key_bytes_memory = 0;
        size_t total_primary_key_bytes_memory_allocated = 0;
        size_t total_index_granularity_bytes_in_memory = 0;
        size_t total_index_granularity_bytes_in_memory_allocated = 0;

        size_t total_projection_primary_key_bytes_memory = 0;
        size_t total_projection_primary_key_bytes_memory_allocated = 0;
        size_t total_projection_index_granularity_bytes_in_memory = 0;
        size_t total_projection_index_granularity_bytes_in_memory_allocated = 0;

        for (const auto & db : databases)
        {
            /// Check if database can contain MergeTree tables
            if (db.second->isExternal())
                continue;

            bool is_system = db.first == DatabaseCatalog::SYSTEM_DATABASE;

            // Note that we skip not yet loaded tables, so metrics could possibly be lower than expected on fully loaded database just after server start if `async_load_databases = true`.
            for (auto iterator = db.second->getTablesIterator(getContext(), {}, /*skip_not_loaded=*/true); iterator->isValid(); iterator->next())
            {
                ++total_number_of_tables;
                if (is_system)
                    ++total_number_of_tables_system;

                auto table = iterator->table();
                if (!table)
                    continue;

                if (auto table_merge_tree = castStorage<MergeTreeData>(table, DeferredTable::Skip))
                {
                    calculateMax(max_part_count_for_partition, table_merge_tree->getMaxPartsCountAndSizeForPartition().first);

                    size_t bytes = table_merge_tree->totalBytes(getContext()).value();
                    size_t bytes_uncompressed = table_merge_tree->totalBytesUncompressed(getContext()->getSettingsRef()).value();
                    size_t rows = table_merge_tree->totalRows(getContext()).value();
                    size_t parts = table_merge_tree->getActivePartsCount();

                    total_number_of_bytes += bytes;
                    total_number_of_bytes_uncompressed += bytes_uncompressed;
                    total_number_of_rows += rows;
                    total_number_of_parts += parts;

                    if (is_system)
                    {
                        total_number_of_bytes_system += bytes;
                        total_number_of_bytes_uncompressed_system += bytes_uncompressed;
                        total_number_of_rows_system += rows;
                        total_number_of_parts_system += parts;
                    }

                    // only fetch the parts which are in active state
                    auto all_parts = table_merge_tree->getDataPartsVectorForInternalUsage();

                    for (const auto & part : all_parts)
                    {
                        total_primary_key_bytes_memory += part->getIndexSizeInBytes();
                        total_primary_key_bytes_memory_allocated += part->getIndexSizeInAllocatedBytes();
                        total_index_granularity_bytes_in_memory += part->getIndexGranularityBytes();
                        total_index_granularity_bytes_in_memory_allocated += part->getIndexGranularityAllocatedBytes();

                        for (const auto & [_, proj_part] : part->getProjectionParts())
                        {
                            total_projection_primary_key_bytes_memory += proj_part->getIndexSizeInBytes();
                            total_projection_primary_key_bytes_memory_allocated += proj_part->getIndexSizeInAllocatedBytes();
                            total_projection_index_granularity_bytes_in_memory += proj_part->getIndexGranularityBytes();
                            total_projection_index_granularity_bytes_in_memory_allocated += proj_part->getIndexGranularityAllocatedBytes();
                        }
                    }
                }

                /// The tables of the `SimpleReplicatedMergeTree` family have no replication queue:
                /// the parts that the replica has to obtain are reported in its place, see `StorageSimpleReplicatedMergeTree::getStatus`.
                auto collect_replica_metrics = [&](auto & replicated_table, bool is_table_readonly)
                {
                    ReplicatedTableStatus status;
                    replicated_table.getStatus(status, false);

                    calculateMaxAndSum(max_queue_size, sum_queue_size, status.queue.queue_size);
                    calculateMaxAndSum(max_inserts_in_queue, sum_inserts_in_queue, status.queue.inserts_in_queue);
                    calculateMaxAndSum(max_merges_in_queue, sum_merges_in_queue, status.queue.merges_in_queue);

                    if (!is_table_readonly)
                    {
                        try
                        {
                            time_t absolute_delay = 0;
                            time_t relative_delay = 0;
                            {
                                /// The table can turn readonly between the check above and this
                                /// call, which then throws before doing any work. That race is not
                                /// an error of this server, so it must not reach `system.errors`.
                                Exception::SuppressErrorCodesScope suppress_error_codes;
                                replicated_table.getReplicaDelays(absolute_delay, relative_delay);
                            }

                            calculateMax(max_absolute_delay, absolute_delay);
                            calculateMax(max_relative_delay, relative_delay);
                        }
                        catch (Exception & e)
                        {
                            const bool benign_readonly = e.code() == ErrorCodes::TABLE_IS_READ_ONLY
                                || e.code() == ErrorCodes::TABLE_IS_PERMANENTLY_READ_ONLY;

                            /// The same call also talks to Keeper, and those failures are real
                            /// operational errors that belong in `system.errors`.
                            if (!benign_readonly)
                                e.recordToSystemErrors();

                            tryLogCurrentException(__PRETTY_FUNCTION__,
                                "Cannot get replica delay for table: " + backQuoteIfNeed(db.first) + "." + backQuoteIfNeed(iterator->name()),
                                benign_readonly ? LogsLevel::debug : LogsLevel::error);
                        }
                        catch (...)
                        {
                            tryLogCurrentException(__PRETTY_FUNCTION__,
                                "Cannot get replica delay for table: " + backQuoteIfNeed(db.first) + "." + backQuoteIfNeed(iterator->name()));
                        }
                    }
                };

                /// `status.is_readonly` is only the transient flag, while `getReplicaDelays`
                /// also rejects static storage; `isTableReadOnly()` covers both states.
                /// A replica of `SimpleReplicatedMergeTree` on read-only disks follows the common set of parts,
                /// so its delay is collected as well: only the lack of a session with Keeper makes it read-only here.
                if (auto * table_replicated_merge_tree = castStorage<StorageReplicatedMergeTree>(table, DeferredTable::Skip).get())
                    collect_replica_metrics(*table_replicated_merge_tree, table_replicated_merge_tree->isTableReadOnly());
                else if (auto * table_simple_replicated_merge_tree = castStorage<StorageSimpleReplicatedMergeTree>(table, DeferredTable::Skip).get())
                    collect_replica_metrics(*table_simple_replicated_merge_tree, table_simple_replicated_merge_tree->isReadonly());
            }
        }

        new_values["ReplicasMaxQueueSize"] = { max_queue_size, "Maximum queue size (in the number of operations like get, merge) across Replicated tables." };
        new_values["ReplicasMaxInsertsInQueue"] = { max_inserts_in_queue, "Maximum number of INSERT operations in the queue (still to be replicated) across Replicated tables." };
        new_values["ReplicasMaxMergesInQueue"] = { max_merges_in_queue, "Maximum number of merge operations in the queue (still to be applied) across Replicated tables." };

        new_values["ReplicasSumQueueSize"] = { sum_queue_size, "Sum queue size (in the number of operations like get, merge) across Replicated tables." };
        new_values["ReplicasSumInsertsInQueue"] = { sum_inserts_in_queue, "Sum of INSERT operations in the queue (still to be replicated) across Replicated tables." };
        new_values["ReplicasSumMergesInQueue"] = { sum_merges_in_queue, "Sum of merge operations in the queue (still to be applied) across Replicated tables." };

        new_values["ReplicasMaxAbsoluteDelay"] = { max_absolute_delay, "Maximum difference in seconds between the most fresh replicated part and the most fresh data part still to be replicated, across Replicated tables. A very high value indicates a replica with no data." };
        new_values["ReplicasMaxRelativeDelay"] = { max_relative_delay, "Maximum difference between the replica delay and the delay of the most up-to-date replica of the same table, across Replicated tables." };

        new_values["MaxPartCountForPartition"] = { max_part_count_for_partition, "Maximum number of parts per partition across all partitions of all tables of MergeTree family. Values larger than 300 indicates misconfiguration, overload, or massive data loading." };

        new_values["NumberOfDatabases"] = { number_of_databases, "Total number of databases on the server." };
        new_values["NumberOfTables"] = { total_number_of_tables, "Total number of tables summed across the databases on the server, excluding the databases that cannot contain MergeTree tables."
            " The excluded database engines are those who generate the set of tables on the fly, like `Lazy`, `MySQL`, `PostgreSQL`, `SQlite`."};

        new_values["TotalBytesOfMergeTreeTables"] = { total_number_of_bytes, "Total amount of bytes (compressed, including data and indices) stored in all tables of MergeTree family." };
        new_values["TotalUncompressedBytesOfMergeTreeTables"] = { total_number_of_bytes_uncompressed, "Total amount of uncompressed bytes, as reported by the part checksums, stored in all tables of MergeTree family. It is the same source as the `total_bytes_uncompressed` column of `system.tables`, and it does not include files that are stored uncompressed, such as marks and primary key indices." };
        new_values["TotalRowsOfMergeTreeTables"] = { total_number_of_rows, "Total amount of rows (records) stored in all tables of MergeTree family." };
        new_values["TotalPartsOfMergeTreeTables"] = { total_number_of_parts, "Total amount of data parts in all tables of MergeTree family."
            " Numbers larger than 10 000 will negatively affect the server startup time and it may indicate unreasonable choice of the partition key." };

        new_values["NumberOfTablesSystem"] = { total_number_of_tables_system, "Total number of tables in the system database on the server stored in tables of MergeTree family." };

        new_values["TotalBytesOfMergeTreeTablesSystem"] = { total_number_of_bytes_system, "Total amount of bytes (compressed, including data and indices) stored in tables of MergeTree family in the system database." };
        new_values["TotalUncompressedBytesOfMergeTreeTablesSystem"] = { total_number_of_bytes_uncompressed_system, "Total amount of uncompressed bytes, as reported by the part checksums, stored in tables of MergeTree family in the system database. It is the same source as the `total_bytes_uncompressed` column of `system.tables`, and it does not include files that are stored uncompressed, such as marks and primary key indices." };
        new_values["TotalRowsOfMergeTreeTablesSystem"] = { total_number_of_rows_system, "Total amount of rows (records) stored in tables of MergeTree family in the system database." };
        new_values["TotalPartsOfMergeTreeTablesSystem"] = { total_number_of_parts_system, "Total amount of data parts in tables of MergeTree family in the system database." };

        new_values["TotalPrimaryKeyBytesInMemory"] = { total_primary_key_bytes_memory, "The total amount of memory (in bytes) used by primary key values (only takes active parts into account)." };
        new_values["TotalPrimaryKeyBytesInMemoryAllocated"] = { total_primary_key_bytes_memory_allocated, "The total amount of memory (in bytes) reserved for primary key values (only takes active parts into account)." };
        new_values["TotalIndexGranularityBytesInMemory"] = { total_index_granularity_bytes_in_memory, "The total amount of memory (in bytes) used by index granules (only takes active parts into account)." };
        new_values["TotalIndexGranularityBytesInMemoryAllocated"] = { total_index_granularity_bytes_in_memory_allocated, "The total amount of memory (in bytes) reserved for index granules (only takes active parts into account)." };

        new_values["TotalProjectionPrimaryKeyBytesInMemory"] = { total_projection_primary_key_bytes_memory, "The total amount of memory (in bytes) used by projection primary key values (only takes active parts into account)." };
        new_values["TotalProjectionPrimaryKeyBytesInMemoryAllocated"] = { total_projection_primary_key_bytes_memory_allocated, "The total amount of memory (in bytes) reserved for projection primary key values (only takes active parts into account)." };
        new_values["TotalProjectionIndexGranularityBytesInMemory"] = { total_projection_index_granularity_bytes_in_memory, "The total amount of memory (in bytes) used by projection index granularity (only takes active parts into account)." };
        new_values["TotalProjectionIndexGranularityBytesInMemoryAllocated"] = { total_projection_index_granularity_bytes_in_memory_allocated, "The total amount of memory (in bytes) reserved for projection index granularity (only takes active parts into account)." };
    }

    {
        const auto user_info = getContext()->getProcessList().getUserInfo(false);
        size_t queries_memory_usage = 0;
        size_t queries_peak_memory_usage = 0;
        for (const auto & [user, info] : user_info)
        {
            queries_memory_usage += info.memory_usage;
            queries_peak_memory_usage += info.peak_memory_usage;
        }
        new_values["QueriesMemoryUsage"] = { queries_memory_usage,
            "Total memory currently used by all running queries on the server, in bytes."
            " Useful for attributing memory pressure to the concurrent query load." };
        new_values["QueriesPeakMemoryUsage"] = { queries_peak_memory_usage,
            "Sum of per-user query memory peaks across all users tracked in `ProcessList`, in bytes."
            " Each user's peak is the high-water mark of that user's memory tracker, which is reset when the user has no running queries."
            " This is therefore an aggregate of currently-tracked per-user peaks, not a single server-wide peak of all queries since startup." };
    }

    new_values["ZooKeeperClientLastZXIDSeen"] = { getContext()->getZooKeeperLastZXIDSeen(), "The last ZXID seen by the current ZooKeeper client session. This value increases monotonically as the client observes transactions from ZooKeeper."};

    {
        Float64 max_merge_elapsed = 0;
        for (const auto & merge : getContext()->getMergeList().get())
        {
            /// A merge that still waits for a free slot of the background pool to start is listed, but is not running.
            if (merge.is_execution_started)
                max_merge_elapsed = std::max(merge.elapsed, max_merge_elapsed);
        }
        new_values["LongestRunningMerge"]
            = {max_merge_elapsed, "Elapsed time in seconds of the longest currently running background merge."};
    }

#if USE_NURAFT
    {
        auto keeper_dispatcher = getContext()->tryGetKeeperDispatcher();
        if (keeper_dispatcher)
            updateKeeperInformation(*keeper_dispatcher, new_values);
    }
#endif

#if defined(OS_LINUX) && __has_include(<linux/sock_diag.h>)
    updateHTTPConnectionPoolTCPBufferMetrics(HTTPConnectionPools::instance().getSocketInodes(), new_values);
#endif

    if (update_heavy_metrics)
        updateHeavyMetricsIfNeeded(current_time, update_time, force_update, first_run, new_values);
}

void ServerAsynchronousMetrics::logImpl(AsynchronousMetricValues & new_values)
{
    /// Log the new metrics.
    if (auto asynchronous_metric_log = getContext()->getAsynchronousMetricLog())
        asynchronous_metric_log->addValues(new_values);
}

void ServerAsynchronousMetrics::updateMutationAndDetachedPartsStats()
{
    DetachedPartsStats current_values{};
    MutationStats current_mutation_stats{};

    for (const auto & db : DatabaseCatalog::instance().getDatabases(GetDatabasesOptions{.with_datalake_catalogs = false}))
    {
        if (db.second->isExternal())
            continue;

        for (auto iterator = db.second->getTablesIterator(getContext(), {}, true); iterator->isValid(); iterator->next())
        {
            if (auto table_merge_tree = castStorage<MergeTreeData>(iterator->table(), DeferredTable::Skip))
            {
                for (const auto & detached_part: table_merge_tree->getDetachedParts())
                {
                    ++current_values.count;
                    if (detached_part.valid_name && detached_part.prefix.empty())
                        ++current_values.detached_by_user;
                }

                // mutation status
                const auto max_pending_mutations_execution_time_sec = static_cast<std::chrono::seconds::rep>(getContext()->getMaxPendingMutationsExecutionTimeToWarn());
                for (const auto & mutation_status : table_merge_tree->getMutationsStatus())
                {
                    if (!mutation_status.is_done)
                    {
                        ++current_mutation_stats.pending_mutations;
                        // Check if the pending mutation is over the setting max_pending_mutations_execution_time_to_warn
                        // The aim here is to warn the user about mutations that are pending for a very long time (default is 24 hours)
                        {
                            if (!mutation_status.parts_to_do_names.empty())
                            {
                                auto mutation_create_time = std::chrono::system_clock::from_time_t(mutation_status.create_time);
                                auto current_time = std::chrono::system_clock::now();
                                const auto time_elapsed_sec = std::chrono::duration_cast<std::chrono::seconds>(current_time - mutation_create_time).count();

                                if (time_elapsed_sec > max_pending_mutations_execution_time_sec)
                                    ++current_mutation_stats.pending_mutations_over_execution_time;
                            }
                        }
                    }
                }
            }
        }
    }

    detached_parts_stats = current_values;
    mutation_stats = current_mutation_stats;
}

void ServerAsynchronousMetrics::updateThreadStackStats()
{
#if defined(OS_LINUX)
    if (!vm_smaps)
        return;

    if (isThreadStackVMANamingUnsupported())
    {
        /// Pre-5.17 kernel: `prctl(PR_SET_VMA_ANON_NAME)` returned EINVAL, so
        /// no smaps entry will ever carry the tag. Surface it once in
        /// `system.warnings` and the server log (we only get here when the
        /// user opted into heavy metrics).
        constexpr const char * msg
            = "MemoryThreadStacks* async metrics require Linux 5.17 or newer "
              "(PR_SET_VMA_ANON_NAME). Detected an older kernel; the metrics will not populate.";
        getContext()->addOrUpdateWarningMessage(
            Context::WarningType::MEMORY_THREAD_STACKS_METRIC_UNAVAILABLE,
            PreformattedMessage::create(msg));
        return;
    }

    try
    {
        /// Walk /proc/self/smaps and sum `Size:` / `Rss:` of every VMA whose
        /// header line ends with `[anon:clickhouse_stack]` — the tag added by
        /// `setThreadName` via `prctl(PR_SET_VMA_ANON_NAME)` on Linux 5.17+.
        /// On older kernels the tag is absent and the metric reports zero
        /// stacks; setThreadName emits a one-shot warning in that case.
        ///
        /// The parse is allocation-free: we walk the ReadBuffer's internal
        /// buffer byte-by-byte and accumulate the current line into a small
        /// stack buffer, never growing the heap.
        ///
        /// Format of /proc/PID/smaps is set by the kernel in
        /// fs/proc/task_mmu.c (functions `show_vma_header_prefix`,
        /// `show_smap`, `__show_smap`):
        ///   - The VMA header line begins with `<start>-<end>` written by
        ///     `seq_put_hex_ll(...)` — lowercase hex, '-' separator.
        ///   - When a VMA has an anonymous name set via PR_SET_VMA_ANON_NAME,
        ///     the kernel appends `[anon:<name>]` to that same header line.
        ///   - Detail lines are written by `SEQ_PUT_DEC(str, val)` which is
        ///     `seq_put_decimal_ull_width(m, str, val >> 10, 8)`, so every
        ///     `Size:` / `Rss:` / `Pss:` / etc. value is an integer kB
        ///     right-aligned in width 8, followed by " kB\n".

        vm_smaps->rewind();

        UInt64 stack_rss_kb = 0;
        UInt64 stack_size_kb = 0;
        UInt64 stack_count = 0;
        bool current_is_stack = false;

        constexpr size_t line_buf_size = 1024;
        char line_buf[line_buf_size];
        size_t line_len = 0;

        const std::string_view stack_tag = THREAD_STACK_VMA_NAME;
        const std::string_view needle_prefix = "[anon:";

        auto process_line = [&](const char * data, size_t len)
        {
            if (len == 0)
                return;
            char first = data[0];
            bool is_header = ((first >= '0' && first <= '9') || (first >= 'a' && first <= 'f'));
            if (is_header)
            {
                /// Look for `[anon:<stack_tag>]` at the end of the line.
                std::string_view header{data, len};
                bool tagged = false;
                if (header.size() > needle_prefix.size() + stack_tag.size() + 1)
                {
                    auto pos = header.rfind('[');
                    if (pos != std::string_view::npos
                        && header.compare(pos, needle_prefix.size(), needle_prefix) == 0
                        && header.compare(pos + needle_prefix.size(), stack_tag.size(), stack_tag) == 0
                        && pos + needle_prefix.size() + stack_tag.size() < header.size()
                        && header[pos + needle_prefix.size() + stack_tag.size()] == ']')
                    {
                        tagged = true;
                    }
                }
                current_is_stack = tagged;
                if (current_is_stack)
                    ++stack_count;
            }
            else if (current_is_stack)
            {
                UInt64 * dest = nullptr;
                size_t value_offset = 0;
                if (len >= 4 && data[0] == 'R' && data[1] == 's' && data[2] == 's' && data[3] == ':')
                {
                    dest = &stack_rss_kb;
                    value_offset = 4;
                }
                else if (len >= 5 && data[0] == 'S' && data[1] == 'i' && data[2] == 'z' && data[3] == 'e' && data[4] == ':')
                {
                    dest = &stack_size_kb;
                    value_offset = 5;
                }
                if (dest)
                {
                    while (value_offset < len && data[value_offset] == ' ')
                        ++value_offset;
                    UInt64 value = 0;
                    while (value_offset < len && data[value_offset] >= '0' && data[value_offset] <= '9')
                    {
                        value = value * 10 + static_cast<UInt64>(data[value_offset] - '0');
                        ++value_offset;
                    }
                    *dest += value;
                }
            }
        };

        while (!vm_smaps->eof())
        {
            char c = *vm_smaps->position();
            ++vm_smaps->position();
            if (c == '\n')
            {
                process_line(line_buf, line_len);
                line_len = 0;
            }
            else if (line_len < line_buf_size)
            {
                line_buf[line_len] = c;
                ++line_len;
            }
            /// Lines longer than line_buf_size get truncated. We only need
            /// the first few bytes for either the header start address or
            /// the metric key + value, so truncation is harmless for smaps.
        }
        if (line_len > 0)
            process_line(line_buf, line_len);

        /// stack_rss_kb and stack_size_kb are in integer kB (the kernel's
        /// unit in /proc/self/smaps); multiply by 1024 to expose bytes.
        thread_stack_stats.count = stack_count;
        thread_stack_stats.resident_bytes = stack_rss_kb * 1024;
        thread_stack_stats.virtual_bytes = stack_size_kb * 1024;
        thread_stack_stats.available = true;
    }
    catch (...)
    {
        tryLogCurrentException(__PRETTY_FUNCTION__);
        try
        {
            vm_smaps.emplace("/proc/self/smaps");
        }
        catch (...)
        {
            vm_smaps.reset();
            LOG_WARNING(log, "MemoryThreadStacks* metrics are disabled: failed to access /proc/self/smaps. {}", getCurrentExceptionMessage(/*with_stacktrace=*/ true));
        }
    }
#elif defined(OS_DARWIN)
    /// Darwin: every pthread stack VMA is tagged with `VM_MEMORY_STACK` by
    /// libpthread at allocation time, so there is no userspace registry and no
    /// equivalent of `prctl(PR_SET_VMA_ANON_NAME)` to set up. Walk the task's
    /// VM map with `mach_vm_region_recurse` and sum the matching regions.
    ///
    /// The kernel tags both the writable stack region and its inaccessible
    /// guard region with `VM_MEMORY_STACK` (this is what `vmmap` prints as
    /// `Stack` and `STACK GUARD` respectively). The guard region is
    /// `VM_PROT_NONE` and, for the main thread, spans tens of MiB, so it must
    /// be excluded or the virtual size and stack count are wildly inflated.
    /// Filtering on a non-`VM_PROT_NONE` protection keeps only the real stacks,
    /// matching `vmmap`'s `Stack` totals exactly.
    ///
    /// `mach_vm_region_recurse` is not a flat iterator: an entry can be a
    /// submap (e.g. the shared region) whose real object entries live one
    /// level deeper, and `pages_resident`/`user_tag` are only meaningful for
    /// leaf object entries. `depth` is in/out -- the kernel descends up to
    /// `depth` levels and reports the depth it reached. So we descend into any
    /// submap (without advancing `addr`) and only accumulate leaf entries,
    /// rather than assuming pthread stacks are never nested.
    mach_vm_address_t addr = 0;
    natural_t depth = 0;
    UInt64 stack_count = 0;
    UInt64 stack_size_bytes = 0;
    UInt64 stack_rss_bytes = 0;

    while (true)
    {
        mach_vm_size_t size = 0;
        vm_region_submap_info_data_64_t info;
        mach_msg_type_number_t info_count = VM_REGION_SUBMAP_INFO_COUNT_64;

        kern_return_t kr = mach_vm_region_recurse(
            mach_task_self(),
            &addr,
            &size,
            &depth,
            reinterpret_cast<vm_region_recurse_info_t>(&info),
            &info_count);

        if (kr != KERN_SUCCESS)
            break; /// KERN_INVALID_ADDRESS once we walk past the last region.

        if (info.is_submap)
        {
            /// Descend into the submap on the next call; do not advance `addr`
            /// and never accumulate a submap aggregate (its `pages_resident`
            /// is not a valid RSS sample).
            ++depth;
            continue;
        }

        if (info.user_tag == VM_MEMORY_STACK && info.protection != VM_PROT_NONE)
        {
            ++stack_count;
            stack_size_bytes += size;
            stack_rss_bytes += static_cast<UInt64>(info.pages_resident) * vm_page_size;
        }

        addr += size; /// Advance past this leaf region.
    }

    thread_stack_stats.count = stack_count;
    thread_stack_stats.resident_bytes = stack_rss_bytes;
    thread_stack_stats.virtual_bytes = stack_size_bytes;
    thread_stack_stats.available = true;
#endif
}

void ServerAsynchronousMetrics::updateHeavyMetricsIfNeeded(TimePoint current_time, TimePoint update_time, bool force_update, bool first_run, AsynchronousMetricValues & new_values)
{
    const auto time_since_previous_update = current_time - heavy_metric_previous_update_time;
    const bool need_update_heavy_metrics = (time_since_previous_update >= heavy_metric_update_period) || force_update || first_run;

    Stopwatch watch;
    if (need_update_heavy_metrics)
    {
        heavy_metric_previous_update_time = update_time;
        if (first_run)
            heavy_update_interval = static_cast<double>(heavy_metric_update_period.count());
        else
            heavy_update_interval = static_cast<double>(std::chrono::duration_cast<std::chrono::microseconds>(time_since_previous_update).count()) / 1e6;

        /// Test shows that listing 100000 entries consuming around 0.15 sec.
        updateMutationAndDetachedPartsStats();

        /// /proc/self/smaps is gated here because it forces the kernel to
        /// walk page tables for every VMA of the process. The result is
        /// cached in `thread_stack_stats`; the metric values themselves
        /// are emitted unconditionally below so they remain present on
        /// every scrape.
        updateThreadStackStats();

        watch.stop();

        /// Normally heavy metrics don't delay the rest of the metrics calculation
        /// otherwise log the warning message
        auto log_level = std::make_pair(DB::LogsLevel::trace, Poco::Message::PRIO_TRACE);
        if (watch.elapsedSeconds() > (static_cast<double>(update_period.count()) / 2.))
            log_level = std::make_pair(DB::LogsLevel::debug, Poco::Message::PRIO_DEBUG);
        else if (watch.elapsedSeconds() > (static_cast<double>(update_period.count()) / 4. * 3))
            log_level = std::make_pair(DB::LogsLevel::warning, Poco::Message::PRIO_WARNING);
        LOG_IMPL(log, log_level.first, log_level.second,
                 "Update heavy metrics. "
                 "Update period {} sec. "
                 "Update heavy metrics period {} sec. "
                 "Heavy metrics calculation elapsed: {:.3f} sec.",
                 update_period.count(),
                 heavy_metric_update_period.count(),
                 watch.elapsedSeconds());

    }

    {
        Duration max_update_delay{0};
        size_t failed_counter = 0;
        size_t total_count = 0;
        size_t loaded_count = 0;
        size_t failed_count = 0;
        size_t loading_count = 0;
        size_t total_bytes_allocated = 0;
        size_t total_element_count = 0;
        size_t max_query_count = 0;

        const auto & external_dictionaries = getContext()->getExternalDictionariesLoader();

        for (const auto & load_result : external_dictionaries.getLoadResults())
        {
            ++total_count;

            if (load_result.error_count > 0 && load_result.last_successful_update_time.time_since_epoch().count() > 0)
            {
                max_update_delay = std::max(max_update_delay, std::chrono::duration_cast<Duration>(current_time - load_result.last_successful_update_time));
            }
            failed_counter += load_result.error_count;

            /// Mirror `system.dictionaries` classification: `*_AND_RELOADING` counts as loaded/failed.
            using Status = ExternalLoader::Status;
            switch (load_result.status)
            {
                case Status::LOADED:
                case Status::LOADED_AND_RELOADING:
                    ++loaded_count;
                    break;
                case Status::FAILED:
                case Status::FAILED_AND_RELOADING:
                    ++failed_count;
                    break;
                case Status::LOADING:
                    ++loading_count;
                    break;
                case Status::NOT_LOADED:
                case Status::NOT_EXIST:
                    break;
            }

            if (auto dict_ptr = std::dynamic_pointer_cast<const IDictionary>(load_result.object))
            {
                total_bytes_allocated += dict_ptr->getBytesAllocated();
                total_element_count += dict_ptr->getElementCount();
                max_query_count = std::max(max_query_count, dict_ptr->getQueryCount());
            }
        }
        new_values["DictionaryMaxUpdateDelay"] = {
            std::chrono::duration_cast<std::chrono::seconds>(max_update_delay).count(), "The maximum delay (in seconds) of dictionary update"};
        new_values["DictionaryTotalFailedUpdates"] = {failed_counter, "Number of errors since last successful loading in all dictionaries."};
        new_values["DictionaryTotalCount"] = {total_count,
            "Total number of dictionaries known to the server (regardless of load status)."};
        new_values["DictionaryLoadedCount"] = {loaded_count,
            "Number of dictionaries currently in a loaded state (includes the LOADED_AND_RELOADING transient state)."};
        new_values["DictionaryFailedCount"] = {failed_count,
            "Number of dictionaries currently in a failed state (includes the FAILED_AND_RELOADING transient state)."};
        new_values["DictionaryLoadingCount"] = {loading_count,
            "Number of dictionaries currently being loaded for the first time (excludes reloads of already-loaded or failed dictionaries)."};
        new_values["DictionaryTotalBytesAllocated"] = {total_bytes_allocated,
            "Total bytes allocated by all currently loaded dictionaries (sum of `getBytesAllocated` over each dictionary instance)."};
        new_values["DictionaryTotalElementCount"] = {total_element_count,
            "Total number of keys stored across all currently loaded dictionaries."};
        new_values["DictionaryMaxQueryCount"] = {max_query_count,
            "Maximum query count among loaded dictionaries, counted since each dictionary's last load."};
    }

    new_values["AsynchronousHeavyMetricsCalculationTimeSpent"] = { watch.elapsedSeconds(), "Time in seconds spent for calculation of asynchronous heavy (tables related) metrics (this is the overhead of asynchronous metrics)." };

    new_values["AsynchronousHeavyMetricsUpdateInterval"] = { heavy_update_interval, "Heavy (tables related) metrics update interval" };

    new_values["NumberOfDetachedParts"] = { detached_parts_stats.count, "The total number of parts detached from MergeTree tables. A part can be detached by a user with the `ALTER TABLE DETACH` query or by the server itself it the part is broken, unexpected or unneeded. Every entry in the `detached` directories is counted, including entries whose names cannot be parsed as part names (for example, parts detached by a newer server version after a downgrade). The server does not care about detached parts and they can be removed." };
    new_values["NumberOfDetachedByUserParts"] = { detached_parts_stats.detached_by_user, "The total number of parts detached from MergeTree tables by users with the `ALTER TABLE DETACH` query (as opposed to unexpected, broken or ignored parts). The server does not care about detached parts and they can be removed." };
    new_values["NumberOfPendingMutations"] = { mutation_stats.pending_mutations, "The total number of mutations that are in left to be mutated." };
    new_values["NumberOfPendingMutationsOverExecutionTime"] = { mutation_stats.pending_mutations_over_execution_time, "The total number of mutations which have data part left to be mutated over the specified max_pending_mutations_execution_time_to_warn setting." };

#if defined(OS_LINUX) || defined(OS_DARWIN)
#define MEMORY_THREAD_STACKS_RESIDENT_DOCUMENTATION \
    "Approximate resident set size of pthread stacks, summed from `Rss:` of /proc/self/smaps VMAs tagged with " \
    "`[anon:clickhouse_stack]` via `prctl(PR_SET_VMA_ANON_NAME)`. Refreshed on the heavy-metrics cadence. Requires Linux 5.17 or " \
    "newer; absent on older kernels (see the `MEMORY_THREAD_STACKS_METRIC_UNAVAILABLE` entry in `system.warnings`). On macOS, it " \
    "is summed from the resident pages of the task's VM regions tagged `VM_MEMORY_STACK`, excluding inaccessible guard regions."
#define MEMORY_THREAD_STACKS_VIRTUAL_DOCUMENTATION \
    "Approximate virtual size of pthread stacks, summed from `Size:` of /proc/self/smaps VMAs tagged with " \
    "`[anon:clickhouse_stack]`. Refreshed on the heavy-metrics cadence. Requires Linux 5.17 or newer; absent on older kernels (see " \
    "the `MEMORY_THREAD_STACKS_METRIC_UNAVAILABLE` entry in `system.warnings`). On macOS, it is summed from the sizes of the " \
    "task's VM regions tagged `VM_MEMORY_STACK`, excluding inaccessible guard regions."
#define MEMORY_THREAD_STACKS_COUNT_DOCUMENTATION \
    "Number of pthread stack VMAs tagged with `[anon:clickhouse_stack]` in /proc/self/smaps. Refreshed on the heavy-metrics " \
    "cadence. Requires Linux 5.17 or newer; absent on older kernels (see the `MEMORY_THREAD_STACKS_METRIC_UNAVAILABLE` entry in " \
    "`system.warnings`). On macOS, it counts the task's VM regions tagged `VM_MEMORY_STACK`, excluding inaccessible guard regions."

    /// Re-emit cached thread-stack stats on every scrape so the metrics stay
    /// present between heavy-cadence refreshes. They are emitted only after a
    /// successful sample; in environments where the source cannot be read, or
    /// on Linux kernels older than 5.17 that do not support
    /// `PR_SET_VMA_ANON_NAME`, the metrics stay absent rather than reporting a
    /// fake zero. On Linux, `updateThreadStackStats` surfaces the kernel
    /// limitation via `system.warnings` and a one-shot log line.
    if (thread_stack_stats.available)
    {
#if defined(OS_LINUX)
        new_values["MemoryThreadStacksResident"] = { thread_stack_stats.resident_bytes,
            MEMORY_THREAD_STACKS_RESIDENT_DOCUMENTATION };
        new_values["MemoryThreadStacksVirtual"] = { thread_stack_stats.virtual_bytes,
            MEMORY_THREAD_STACKS_VIRTUAL_DOCUMENTATION };
        new_values["MemoryThreadStacksCount"] = { thread_stack_stats.count,
            MEMORY_THREAD_STACKS_COUNT_DOCUMENTATION };
#elif defined(OS_DARWIN)
        new_values["MemoryThreadStacksResident"] = { thread_stack_stats.resident_bytes,
            MEMORY_THREAD_STACKS_RESIDENT_DOCUMENTATION };
        new_values["MemoryThreadStacksVirtual"] = { thread_stack_stats.virtual_bytes,
            MEMORY_THREAD_STACKS_VIRTUAL_DOCUMENTATION };
        new_values["MemoryThreadStacksCount"] = { thread_stack_stats.count,
            MEMORY_THREAD_STACKS_COUNT_DOCUMENTATION };
#endif
    }

#undef MEMORY_THREAD_STACKS_RESIDENT_DOCUMENTATION
#undef MEMORY_THREAD_STACKS_VIRTUAL_DOCUMENTATION
#undef MEMORY_THREAD_STACKS_COUNT_DOCUMENTATION
#endif
}

}
