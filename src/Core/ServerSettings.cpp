#include <Core/ProtocolDefines.h>
#include <Access/AccessControl.h>
#include <Columns/IColumn.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/Jemalloc.h>
#include <Common/AsynchronousMetricsKeyValuesMode.h>
#include <Common/FilesystemIsolation.h>
#include <Common/SeccompFilter.h>
#include <Common/UnorderedMapWithMemoryTracking.h>
#include <Common/UnorderedSetWithMemoryTracking.h>
#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Core/ServerSettings.h>
#include <Functions/AI/AICallResultCache.h>
#include <IO/MMappedFileCache.h>
#include <Interpreters/Cache/EncryptionHeaderCache.h>
#include <Interpreters/Cache/QueryConditionCache.h>
#include <IO/UncompressedCache.h>
#include <IO/SharedThreadPools.h>
#include <IO/S3Defines.h>
#include <Common/Scheduler/Workload/IWorkloadEntityStorage.h>
#include <Interpreters/Context.h>
#include <Interpreters/ProcessList.h>
#include <Server/ConnectionRegistry.h>
#include <Storages/MarkCache.h>
#include <limits>
#include <Storages/MergeTree/ColumnsCache.h>
#include <Storages/MergeTree/MergeTreeBackgroundExecutor.h>
#include <Storages/MergeTree/PrimaryIndexCache.h>
#include <Storages/MergeTree/StatisticsCache.h>
#include <Storages/MergeTree/VectorSimilarityIndexCache.h>
#include <Storages/MergeTree/TextIndexCache.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapCache.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeySSTReaderCache.h>
#include <Interpreters/Cache/QueryResultCache.h>
#if USE_AVRO
#    include <Storages/ObjectStorage/DataLakes/Iceberg/IcebergMetadataFilesCache.h>
#    include <Storages/ObjectStorage/DataLakes/Paimon/PaimonMetadataFilesCache.h>
#endif
#if USE_PARQUET
#    include <Processors/Formats/Impl/ParquetMetadataCache.h>
#endif
#if USE_VORTEX
#    include <Processors/Formats/Impl/Vortex/VortexMetadataCache.h>
#endif
#include <Storages/System/ServerSettingColumnsParams.h>
#if ENABLE_DISTRIBUTED_CACHE
#    include <Core/DistributedCacheDefines.h>
#    include <DistributedCache/DistributedCacheBackgroundWriter.h>
#    include <Server/DistributedCache/DistributedCacheServerConnectionRegistry.h>
#endif
#include <base/clickhouseGetEnv.h>
#include <base/sanitizer_defs.h>
#include <base/sort.h>
#include <base/types.h>
#include <Common/Config/ConfigReloader.h>
#include <Common/HTTPConnectionPool.h>
#include <Common/Macros.h>
#include <Common/MemoryPressureMonitor.h>
#include <Common/MemoryTracker.h>
#include <Common/PerCPUMemory.h>
#include <Server/DistributedQuery/StreamingExchangeProtocol.h>
#include <Common/logger_useful.h>

#include <Common/DNSResolver.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/ZooKeeper/ZooKeeperArgs.h>

#include <Poco/AutoPtr.h>
#include <Poco/Util/AbstractConfiguration.h>
#include <Poco/Util/Application.h>
#include <Poco/Util/LayeredConfiguration.h>
#include <Poco/Util/MapConfiguration.h>
#include <Poco/Util/Option.h>
#include <Poco/Util/OptionSet.h>
#include <Poco/String.h>
#include <Poco/DOM/DOMParser.h>
#include <Poco/DOM/Document.h>
#include <Poco/XML/NamePool.h>
#include <Poco/DOM/Element.h>
#include <Poco/DOM/NamedNodeMap.h>
#include <Poco/DOM/Node.h>
#include <Common/Config/ConfigProcessor.h>

#include <base/argsToConfig.h>

#include <cstdlib>
#include <filesystem>
#include <unordered_set>

namespace fs = std::filesystem;

#include <fmt/ranges.h>

#include <algorithm>
#include <optional>
#include <string_view>
#include <unordered_map>
#include <utility>
#include <vector>

namespace
{
#if defined(MEMORY_SANITIZER)
constexpr UInt64 default_global_profiler_period_ns = 0;
#else
constexpr UInt64 default_global_profiler_period_ns = 10000000000;
#endif
}

namespace CurrentMetrics
{
extern const Metric BackgroundSchedulePoolSize;
extern const Metric BackgroundBufferFlushSchedulePoolSize;
extern const Metric BackgroundDistributedSchedulePoolSize;
extern const Metric BackgroundMessageBrokerSchedulePoolSize;
extern const Metric BackgroundStreamingSchedulePoolSize;
extern const Metric PointInPolygonCacheSizeLimit;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int UNKNOWN_ELEMENT_IN_CONFIG;
    extern const int BAD_ARGUMENTS;
    extern const int NOT_IMPLEMENTED;
}


namespace
{
#if ENABLE_DISTRIBUTED_CACHE
    constexpr UInt64 default_distributed_cache_write_pool_size = DistributedCache::DEFAULT_WRITE_THROUGH_BACKGROUND_POOL_SIZE;
#else
    constexpr UInt64 default_distributed_cache_write_pool_size = 100;
#endif

    constexpr int getDefaultOomScore() {
#if defined(OS_LINUX) && !defined(NDEBUG)
        /// In debug version on Linux, increase oom score so that clickhouse is killed
        /// first, instead of some service. Use a carefully chosen random score of 555:
        /// the maximum is 1000, and chromium uses 300 for its tab processes. Ignore
        /// whatever errors that occur, because it's just a debugging aid and we don't
        /// care if it breaks.
        return 555;
#else
        return 0;
#endif
    }

    constexpr double getDefaultMemoryWorkerRssSpeculativeReserveRatio() {
#if defined(SANITIZER)
        /// Under sanitizers (`ASan`, `UBSan`, `MSan`, `TSan`) the gap between observed
        /// RSS and the global `MemoryTracker` is dominated by shadow-memory / runtime
        /// overhead rather than tracker bookkeeping lag, so a non-zero ratio would
        /// push the tracker past `max_server_memory_usage` for ordinary, non-stress
        /// queries. Disable the speculation in sanitizer builds.
        return 0.0;
#else
        return 1.0;
#endif
    }
}

// clang-format off

/// Settings without path are top-level server settings (no nesting).
#define LIST_OF_SERVER_SETTINGS_WITHOUT_PATH(DECLARE, DECLARE_WITH_ALIAS) \
    DECLARE(String, insert_deduplication_version, "new_unified_hash", R"(Deprecated migration guard. ClickHouse versions 26.7 and later support only the unified insert deduplication hash (`new_unified_hash`); the server refuses to start if this setting is present with any other value (such as `old_separate_hashes` or `compatible_double_hashes`). Complete the deduplication migration on the previous version before upgrading by running `compatible_double_hashes` (which writes both the legacy and unified hashes). For replicated tables run it for at least `replicated_deduplication_window_seconds` (one hour by default); the default windows retain the unified hashes of all inserts for that window, which is considered enough to cover an insert retry loop. For non-replicated tables with `non_replicated_deduplication_window` > 0 the window is count-based rather than time-based, so run `compatible_double_hashes` for at least that many inserts before upgrading.)", 0) \
    DECLARE(UInt64, dictionary_background_reconnect_interval, 1000, "Interval in milliseconds for reconnection attempts of failed MySQL and Postgres dictionaries having `background_reconnect` enabled.", 0) \
    DECLARE(Bool, dictionaries_external_source_queries_select_only, true, R"(
Check that the queries a MySQL, PostgreSQL or ODBC source of a dictionary created by `CREATE DICTIONARY` sends to the database (the load query, the update query and `invalidate_query`) are `SELECT` queries.

The database receives the queries with the credentials of the source, which can come from a named collection, and the dictionary is loaded with the global context. So without the check, the author of the dictionary can run any statement in the database with these credentials.

The queries are checked with the ClickHouse parser, so a valid query that the ClickHouse parser does not accept, or that contains comments, heredocs, typographic quotes, backslashes in quoted tokens, `INTO OUTFILE`, `FORMAT` or `SETTINGS`, is rejected too. For an ODBC source, whose database can be SQL Server, square brackets, curly braces, whitespace other than ASCII, aliases written without `AS`, and words after an expression other than the standard SQL keywords that SQL Server reserves (such as `QUALIFY`, `PREWHERE`, `DIV`, `LIMIT` or `FINAL`) are rejected too, because SQL Server can read them as several statements. This check of an ODBC query is a best effort: it rejects the known ways a query can be read differently, and does not prove that every database reads the query as one statement. Disable the setting to load such dictionaries as before, without the check and without its protection. Dictionaries from the server configuration are not checked.
)", 0) \
    DECLARE(Bool, show_addresses_in_stack_traces, true, R"(If it is set true will show addresses in stack traces)", 0) \
    DECLARE(Bool, shutdown_wait_unfinished_queries, false, R"(If set true ClickHouse will wait for running queries finish before shutdown.)", 0) \
    DECLARE(Bool, totp_track_used_codes_in_keeper, false, R"(
Enforces single use of time-based one-time password (TOTP) codes across all servers that share the same ZooKeeper or ClickHouse Keeper, instead of per server.

The accepted codes are recorded in Keeper under the path set by `totp_used_codes_keeper_path`, one node per user named by the SHA-256 hash of the user name: a code accepted by one server is rejected by all the others, and the record survives server restarts. Keeper must be configured when this setting is enabled; while Keeper is unavailable, authentication with a one-time password fails.

**Example**

```xml
<totp_track_used_codes_in_keeper>1</totp_track_used_codes_in_keeper>
```
)", 0) \
    DECLARE(String, totp_used_codes_keeper_path, "/clickhouse/access/one_time_passwords", R"(
The path in Keeper under which the accepted time-based one-time password codes are recorded when `totp_track_used_codes_in_keeper` is enabled. Clusters that share one Keeper without a chroot must use different paths, otherwise users with the same name on different clusters would share their records.

**Example**

```xml
<totp_used_codes_keeper_path>/clickhouse/access/one_time_passwords</totp_used_codes_keeper_path>
```
)", 0) \
    DECLARE(UInt64, shutdown_wait_unfinished, 120, R"(Delay in seconds to wait for unfinished queries on shutdown. Also bounds the wait for running backups and restores when `shutdown_wait_backups_and_restores` is disabled.)", 0) \
    DECLARE(UInt64, max_thread_pool_size, 10000, R"(
ClickHouse uses threads from the Global Thread pool to process queries. If there is no idle thread to process a query, then a new thread is created in the pool. `max_thread_pool_size` limits the maximum number of threads in the pool.

**Example**

```xml
<max_thread_pool_size>12000</max_thread_pool_size>
```
)", 0) \
    DECLARE(UInt64, max_thread_pool_free_size, 1000, R"(
If the number of **idle** threads in the Global Thread pool is greater than [`max_thread_pool_free_size`](/reference/settings/server-settings/settings/max-thread#max_thread_pool_free_size), then ClickHouse releases resources occupied by some threads and the pool size is decreased. Threads can be created again if necessary.

**Example**

```xml
<max_thread_pool_free_size>1200</max_thread_pool_free_size>
```
)", 0) \
    DECLARE(UInt64, thread_pool_queue_size, 10000, R"(
The maximum number of jobs that can be scheduled on the Global Thread pool. Increasing queue size leads to larger memory usage. It is recommended to keep this value equal to [`max_thread_pool_size`](/reference/settings/server-settings/settings/max-thread#max_thread_pool_size).

<Note>
A value of `0` means unlimited.
</Note>

**Example**

```xml
<thread_pool_queue_size>12000</thread_pool_queue_size>
```
)", 0) \
    DECLARE(UInt64, max_io_thread_pool_size, 100, R"(
ClickHouse uses threads from the IO Thread pool to do some IO operations (e.g. to interact with S3). `max_io_thread_pool_size` limits the maximum number of threads in the pool.
)", 0) \
    DECLARE(UInt64, max_io_thread_pool_free_size, 0, R"(
If the number of **idle** threads in the IO Thread pool exceeds `max_io_thread_pool_free_size`, ClickHouse will release resources occupied by idling threads and decrease the pool size. Threads can be created again if necessary.
)", 0) \
    DECLARE(UInt64, io_thread_pool_queue_size, 10000, R"(
The maximum number of jobs that can be scheduled on the IO Thread pool.

<Note>
A value of `0` means unlimited.
</Note>
)", 0) \
    DECLARE(NonZeroUInt64, max_prefixes_deserialization_thread_pool_size, 100, R"(
ClickHouse uses threads from the prefixes deserialization Thread pool for parallel reading of metadata of columns and subcolumns from file prefixes in Wide parts in MergeTree. `max_prefixes_deserialization_thread_pool_size` limits the maximum number of threads in the pool.
)", 0) \
    DECLARE(UInt64, max_prefixes_deserialization_thread_pool_free_size, 0, R"(
If the number of **idle** threads in the prefixes deserialization Thread pool exceeds `max_prefixes_deserialization_thread_pool_free_size`, ClickHouse will release resources occupied by idling threads and decrease the pool size. Threads can be created again if necessary.
)", 0) \
    DECLARE(UInt64, prefixes_deserialization_thread_pool_thread_pool_queue_size, 10000, R"(
The maximum number of jobs that can be scheduled on the prefixes deserialization Thread pool.

<Note>
A value of `0` means unlimited.
</Note>
)", 0) \
    DECLARE(UInt64, max_index_analysis_thread_pool_size, 0, R"(
ClickHouse uses threads from the index analysis Thread pool to analyze the indexes of MergeTree parts in parallel on stateless workers. `max_index_analysis_thread_pool_size` limits the maximum number of threads in the pool, shared by all queries.

<Note>
A value of `0` means twice the number of CPU cores.
</Note>
)", 0) \
    DECLARE(UInt64, max_index_analysis_thread_pool_free_size, 0, R"(
If the number of **idle** threads in the index analysis Thread pool exceeds `max_index_analysis_thread_pool_free_size`, ClickHouse will release resources occupied by idling threads and decrease the pool size. Threads can be created again if necessary.
)", 0) \
    DECLARE(UInt64, index_analysis_thread_pool_queue_size, 10000, R"(
The maximum number of jobs that can be scheduled on the index analysis Thread pool.

<Note>
A value of `0` means unlimited.
</Note>
)", 0) \
    DECLARE(UInt64, max_format_parsing_thread_pool_size, 100, R"(
Maximum total number of threads to use for parsing input.
)", 0) \
    DECLARE(UInt64, max_iceberg_manifest_decode_thread_pool_size, 100, R"(Maximum total number of threads to use for decoding Iceberg data manifest files. The setting is deprecated and has no effect: Iceberg manifest files are read on the IO thread pool.)", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, max_iceberg_manifest_decode_thread_pool_free_size, 0, R"(Maximum number of idle standby threads to keep in the thread pool for decoding Iceberg data manifest files. The setting is deprecated and has no effect: Iceberg manifest files are read on the IO thread pool.)", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, iceberg_manifest_decode_thread_pool_queue_size, 10000, R"(The maximum number of jobs that can be scheduled on the thread pool for decoding Iceberg data manifest files. The setting is deprecated and has no effect: Iceberg manifest files are read on the IO thread pool.)", SettingsTierType::OBSOLETE) \
    DECLARE(NonZeroUInt64, ai_function_max_thread_pool_size, 1000, R"(
Maximum total number of threads to use for requests to AI providers. One thread holds one request, so this caps how many AI provider requests the whole server has in flight at once, across all queries. [`ai_function_max_concurrent_requests_per_thread`](/reference/settings/session-settings/ai-function#ai_function_max_concurrent_requests_per_thread) bounds each query thread's share of it.
)", 0) \
    DECLARE(UInt64, ai_function_max_thread_pool_free_size, 0, R"(
Maximum number of idle standby threads to keep in the thread pool for requests to AI providers.
)", 0) \
    DECLARE(UInt64, ai_function_thread_pool_queue_size, 10'000, R"(
The maximum number of jobs that can be scheduled on the thread pool for requests to AI providers.
)", 0) \
    DECLARE(UInt64, ai_call_result_cache_size, DEFAULT_AI_CALL_RESULT_CACHE_MAX_SIZE, R"(
Maximum size in bytes of the cache of AI provider responses shared by all queries, see [`use_ai_call_result_cache`](/reference/settings/session-settings). 0 disables the cache.
<Note>
This setting can be modified at runtime and will take effect immediately.
</Note>
)", 0) \
    DECLARE(UInt64, ai_call_result_cache_ttl, DEFAULT_AI_CALL_RESULT_CACHE_TTL, R"(
Time in seconds after which a response in the AI call result cache is not used anymore and the request is sent to the provider again, for example because the provider may have updated the model behind the same name. 0 (the default) means that responses never expire.
<Note>
This setting can be modified at runtime and will take effect immediately.
</Note>
)", 0) \
    DECLARE(NonZeroUInt64, max_cache_dictionary_update_thread_pool_size, 1000, R"(
Maximum total number of threads that update the dictionaries of the `cache` layouts (`cache`, `complex_key_cache`, `ssd_cache`, `complex_key_ssd_cache`). All such dictionaries share these threads. A dictionary uses a thread only while it requests keys from its source, and its own limit is the `max_threads_for_updates` parameter of the layout.

When all threads are busy, a dictionary that already has a running update leaves the new request to it. A dictionary without a running update waits up to `update_queue_push_timeout_milliseconds` of the layout for a thread. Then the lookup and the other queued requests of this dictionary fail with `CANNOT_SCHEDULE_TASK`. This includes a lookup that reads expired keys with `allow_read_expired_keys`.

A change of this setting needs a server restart.
)", 0) \
    DECLARE(UInt64, max_format_parsing_thread_pool_free_size, 0, R"(
Maximum number of idle standby threads to keep in the thread pool for parsing input.
)", 0) \
    DECLARE(UInt64, format_parsing_thread_pool_queue_size, 10000, R"(
The maximum number of jobs that can be scheduled on thread pool for parsing input.

<Note>
A value of `0` means unlimited.
</Note>
)", 0) \
    DECLARE(UInt64, max_fetch_partition_thread_pool_size, 64, R"(The number of threads for ALTER TABLE FETCH PARTITION.)", 0) \
    DECLARE(UInt64, max_active_parts_loading_thread_pool_size, 64, R"(The number of threads to load active set of data parts (Active ones) at startup.)", 0) \
    DECLARE(UInt64, max_shared_merge_tree_cache_hints_thread_pool_size, 128, R"(The number of threads, shared by all tables, that fill the disk metadata cache of `SharedMergeTree` parts at table startup.)", 0) \
    DECLARE(UInt64, max_snapshot_commit_thread_pool_size, 16, R"(The number of threads to commit snapshot.)", 0) \
    DECLARE(UInt64, max_snapshot_commit_thread_pool_free_size, 0, R"(If the number of idle threads in the snapshot commit thread pool exceeds `max_snapshot_commit_thread_pool_free_size`, ClickHouse will release resources occupied by idling threads and decrease the pool size. Threads can be created again if necessary.)", 0) \
    DECLARE(UInt64, max_outdated_parts_loading_thread_pool_size, 32, R"(The number of threads to load inactive set of data parts (Outdated ones) at startup.)", 0) \
    DECLARE(UInt64, max_unexpected_parts_loading_thread_pool_size, 8, R"(The number of threads to load inactive set of data parts (Unexpected ones) at startup.)", 0) \
    DECLARE(UInt64, max_parts_cleaning_thread_pool_size, 128, R"(The number of threads for concurrent removal of inactive data parts.)", 0) \
    DECLARE(UInt64, max_mutations_bandwidth_for_server, 0, R"(The maximum read speed of all mutations on server in bytes per second. Zero means unlimited.)", 0) \
    DECLARE(UInt64, max_merges_bandwidth_for_server, 0, R"(The maximum read speed of all merges on server in bytes per second. Zero means unlimited.)", 0) \
    DECLARE(UInt64, max_replicated_fetches_network_bandwidth_for_server, 0, R"(The maximum speed of data exchange over the network in bytes per second for replicated fetches. Zero means unlimited.)", 0) \
    DECLARE(UInt64, max_replicated_sends_network_bandwidth_for_server, 0, R"(The maximum speed of data exchange over the network in bytes per second for replicated sends. Zero means unlimited.)", 0) \
    DECLARE(UInt64, max_distributed_cache_read_bandwidth_for_server, 0, R"(The maximum total read speed from distributed cache on server in bytes per second. Zero means unlimited.)", 0) \
    DECLARE(UInt64, max_distributed_cache_write_bandwidth_for_server, 0, R"(The maximum total write speed to distributed cache on server in bytes per second. Zero means unlimited.)", 0) \
    DECLARE(UInt64, max_remote_read_network_bandwidth_for_server, 0, R"(
The maximum speed of data exchange over the network in bytes per second for read.

<Note>
A value of `0` (default) means unlimited.
</Note>
)", 0) \
    DECLARE(UInt64, max_remote_write_network_bandwidth_for_server, 0, R"(
The maximum speed of data exchange over the network in bytes per second for write.

<Note>
A value of `0` (default) means unlimited.
</Note>
)", 0) \
    DECLARE(UInt64, max_local_read_bandwidth_for_server, 0, R"(
The maximum speed of local reads in bytes per second.

The limit applies to the data read from the block devices: reads that are served from the OS page cache are not accounted for, as long as the read method can detect them (which is the case for the default `local_filesystem_read_method = 'pread_threadpool'`, for `pread`, and for the reads of the filesystem cache files).

<Note>
A value of `0` means unlimited.
</Note>
)", 0) \
    DECLARE(UInt64, max_local_write_bandwidth_for_server, 0, R"(
The maximum speed of local writes in bytes per seconds.

<Note>
A value of `0` means unlimited.
</Note>
)", 0) \
    DECLARE(UInt64, max_backups_io_thread_pool_size, 1000, R"(ClickHouse uses threads from the Backups IO Thread pool to do S3 backup IO operations. `max_backups_io_thread_pool_size` limits the maximum number of threads in the pool.)", 0) \
    DECLARE(UInt64, max_backups_io_thread_pool_free_size, 0, R"(If the number of **idle** threads in the Backups IO Thread pool exceeds `max_backup_io_thread_pool_free_size`, ClickHouse will release resources occupied by idling threads and decrease the pool size. Threads can be created again if necessary.)", 0) \
    DECLARE(UInt64, backups_io_thread_pool_queue_size, 0, R"(
The maximum number of jobs that can be scheduled on the Backups IO Thread pool. It is recommended to keep this queue unlimited due to the current S3 backup logic.

<Note>
A value of `0` (default) means unlimited.
</Note>
)", 0) \
    DECLARE(NonZeroUInt64, backup_threads, 16, R"(The maximum number of threads to execute `BACKUP` requests.)", 0) \
    DECLARE(UInt64, max_backup_bandwidth_for_server, 0, R"(The maximum read speed in bytes per second for all backups on server. Zero means unlimited.)", 0) \
    DECLARE(NonZeroUInt64, restore_threads, 16, R"(The maximum number of threads to execute RESTORE requests.)", 0) \
    DECLARE(Bool, shutdown_wait_backups_and_restores, true, R"(If set to true ClickHouse will wait for running backups and restores to finish before shutdown.)", 0) \
    DECLARE(UInt64, max_held_snapshots, 0, R"(Maximum number of lightweight snapshots that can be held at the same time. Zero means unlimited. If the number of snapshots reaches this limit, an exception is thrown when trying to create a new snapshot.)", 0) \
    DECLARE(Double, cannot_allocate_thread_fault_injection_probability, 0, R"(For testing purposes.)", 0) \
    DECLARE(Int32, max_connections, 4096, R"(Max server connections. Since version 26.12, the calls of the gRPC server are served by the same threads, so they count against this limit too.)", 0) \
    DECLARE(UInt32, asynchronous_metrics_update_period_s, 1, R"(Period in seconds for updating asynchronous metrics.)", 0) \
    DECLARE(Bool, asynchronous_metrics_enable_heavy_metrics, false, R"(Enable the calculation of heavy asynchronous metrics.)", 0) \
    DECLARE(UInt32, asynchronous_heavy_metrics_update_period_s, 120, R"(Period in seconds for updating heavy asynchronous metrics.)", 0) \
    DECLARE(Bool, asynchronous_metrics_keeper_metrics_only, false, R"(Make asynchronous metrics calculate the keeper-related metrics only.)", 0) \
    DECLARE(AsynchronousMetricsKeyValuesMode, asynchronous_metrics_key_values_mode, AsynchronousMetricsKeyValuesMode::KeyValues, R"(
In which form the key-value asynchronous metrics - those broken down per CPU core, block device, network interface, disk, temperature sensor, memory controller or logging channel - are published to [`system.asynchronous_metrics`](/reference/system-tables/asynchronous_metrics), [`system.asynchronous_metric_log`](/reference/system-tables/asynchronous_metric_log), the Prometheus endpoint and Graphite.

Possible values:

- `key_values` - every family is a single key-value metric: a `Map` in the `key_values` column of `system.asynchronous_metrics`, one row per key in `system.asynchronous_metric_log`, one Prometheus sample per key carrying a label such as `device="sda"`, and a `<prefix>.<Metric>.<key>` Graphite path.
- `legacy_names` - every key is a separate scalar metric with the key mangled into its name, as it was before version 26.8: `OSUserTimeCPU3`, `CPUFrequencyMHz_0`, `BlockReadBytes_sda`, `NetworkReceiveBytes_eth0`, `DiskTotal_default`, `Temperature0`, `EDAC0_Correctable`, and so on.
- `both` - both forms are published at once, which is useful while the monitoring is being migrated. Beware of double counting in this mode: an aggregate over metric names matching a prefix, such as `sum(value) ... WHERE metric LIKE 'NetworkReceiveBytes%'`, counts every value twice.

A key-value metric family introduced after version 26.8 has no legacy name and is always published in the key-value form.

The setting is applied on the fly: it is re-read on every update of the asynchronous metrics, so `SYSTEM RELOAD CONFIG` is enough to switch the form without a restart.
)", 0) \
    DECLARE(String, default_database, "default", R"(The default database name.)", 0) \
    DECLARE(String, default_session_user, "default", R"(
The user name that is used for authentication when a client connects without specifying a user name: an HTTP request without the `user` parameter and `X-ClickHouse-User` header, a native protocol `Hello` packet with an empty user name, a MySQL or PostgreSQL handshake with an empty user name, a gRPC query without `user_name`, an Arrow Flight call without an `authorization` header (or with Basic credentials with an empty user name), or a [web terminal](/concepts/features/interfaces/web-terminal) WebSocket `auth` message with an omitted or empty `user` field.

The empty user name is resolved to this value before authentication, so the connection is still subject to the substituted user's authentication: the password, network, and other access checks apply as usual. An empty user name is merely an alias for the configured user name, and accepting it grants no access beyond what specifying the same user name explicitly already gives. While this user (or the `default_session_user` of an endpoint in the `protocols` section) has no password and accepts connections from any host (like `default` in the shipped `users.xml`), anyone who can reach the listening port gets its access without a secret. A server that authenticates users on a non-loopback address (a listener that only exposes Prometheus metrics does not count) reports in [`system.warnings`](/reference/system-tables/warnings) all users that can connect without a password (a `bcrypt_password` is not checked, because verifying it is expensive by design), including those restricted to some hosts (a query can make the server connect to itself or to the other servers of its clusters with any user name and password, for example with the `remote` table function, and such a connection comes from an address of the server); `TRUNCATE TABLE system.warnings` hides this warning until the listen addresses or the reported users change. In versions before this setting was introduced, the fallback of an empty user name to `default` existed only for the plain HTTP query-parameter path, gRPC queries, Arrow Flight calls, and the web terminal, while the native, MySQL, and PostgreSQL protocols rejected an empty user name; now all of them accept it. HTTP Basic authentication with an empty user name and requests with `X-ClickHouse-Key` but without `X-ClickHouse-User` also rejected an empty user name before this setting was introduced.

If set to an empty string, connections without a user name are rejected. HTTP handlers with a fixed user (the `user` key inside `handler` of an `http_handlers` rule, or the `user` key inside `handler` of a `prometheus.handlers` rule) authenticate as their configured user and are not affected.

When the `session_log` section is enabled in the server configuration, every such reject is recorded in [`system.session_log`](/reference/system-tables/session_log) as a `LoginFailure` event with an empty `user`, so that prohibited connections without a user name can be audited on every interface.

The default session user is never applied to interserver connections: they identify themselves with a special marker instead of a user name and are authenticated by the cluster secret and the initial user.

The value can be overridden for a specific endpoint of a composable protocol with the `default_session_user` key in the `protocols` section, see [Composable protocols](/concepts/features/configuration/server-config/composable-protocols).
)", 0) \
    DECLARE(String, tmp_policy, "", R"(
Policy for storage with temporary data. All files with `tmp` prefix will be removed at start.

<Note>
Recommendations for using object storage as `tmp_policy`:
- Use separate `bucket:path` on each server
- Use `metadata_type=plain`
- You may also want to set TTL for this bucket
</Note>

<Note>
- `tmp_path` is not used if `tmp_policy` is set.
- `tmp_policy` can be used together with [`temporary_data_in_cache`](/reference/settings/server-settings/settings/temporary-data#temporary_data_in_cache): temporary data is then written to the cache, and the data that the cache has no space for is written to the volume of the policy.
- `move_factor`, `keep_free_space_bytes`,`max_data_part_size_bytes` and are ignored.
- Policy should have exactly *one volume*

For more information see the [MergeTree Table Engine](/reference/engines/table-engines/mergetree-family/mergetree) documentation.
</Note>

**Example**

When `/disk1` is full, temporary data will be stored on `/disk2`.

```xml highlight={13-20,24}
<clickhouse>
<storage_configuration>
    <disks>
        <disk1>
            <path>/disk1/</path>
        </disk1>
        <disk2>
            <path>/disk2/</path>
        </disk2>
    </disks>

    <policies>
        <tmp_two_disks>
            <volumes>
                <main>
                    <disk>disk1</disk>
                    <disk>disk2</disk>
                </main>
            </volumes>
        </tmp_two_disks>
    </policies>
</storage_configuration>

<tmp_policy>tmp_two_disks</tmp_policy>
</clickhouse>
```
)", 0) \
    DECLARE(UInt64, max_temporary_data_on_disk_size, 0, R"(
The maximum amount of storage that could be used for external aggregation, joins or sorting.
Queries that exceed this limit will fail with an exception.

<Note>
A value of `0` means unlimited.
</Note>

See also:
- [`max_temporary_data_on_disk_size_for_user`](/reference/settings/session-settings/max-temporary#max_temporary_data_on_disk_size_for_user)
- [`max_temporary_data_on_disk_size_for_query`](/reference/settings/session-settings/max-temporary#max_temporary_data_on_disk_size_for_query)
)", 0) \
    DECLARE(UInt64, max_temporary_data_on_disk_size_for_serialization_spills, 0, R"(
The maximum compressed bytes of serialized data that all part writes together spill to the temporary storage when they buffer more than `serialization_spill_max_bytes_to_buffer` (the regions of the `SHARED` typed paths of JSON columns written with `object_typed_shared_data_serialization_version = 'v2'`). Data that does not fit is spilled to the part's disk instead.

<Note>
A value of `0` means that `max_temporary_data_on_disk_ratio_for_serialization_spills` defines the limit.
</Note>

The limit is within `max_temporary_data_on_disk_size`. The MergeTree setting `serialization_spill_max_temporary_data_size` can lower it for the part writes of a table.
)", 0) \
    DECLARE(Double, max_temporary_data_on_disk_ratio_for_serialization_spills, 0.3, R"(
The limit of `max_temporary_data_on_disk_size_for_serialization_spills`, when it is `0`, as a ratio of `max_temporary_data_on_disk_size` when it is set (or of the total size of the temporary storage if that is smaller), otherwise of the total size of the temporary storage: of the disks of `tmp_path` or `tmp_policy` (a local disk counts its whole filesystem), or of the cache of `temporary_data_in_cache`. The size is taken at the server's start.

<Note>
A value of `0` means no limit of its own; `max_temporary_data_on_disk_size` still applies.
</Note>
)", 0) \
    DECLARE(String, temporary_data_in_cache, "", R"(
With this option, temporary data will be stored in the cache for the particular disk.
In this section, you should specify the disk name with the type `cache`. The disk of the cache must be an object storage disk, for example, `local_blob_storage`.
In that case, the cache and temporary data will share the same space, and the disk cache can be evicted to create temporary data.

<Note>
`tmp_path` is not used if `temporary_data_in_cache` is set.
</Note>

If the cache has no space for the temporary data of a query, the query fails with the `NOT_ENOUGH_SPACE` error.
To avoid that, set [`tmp_policy`](/reference/settings/server-settings/settings/tmp#tmp_policy) as well, for example, with a disk in object storage.
A temporary file is then written to the cache while the cache, and the filesystem of the cache, have space for it, and the rest of the file is written to the volume of the policy.
The space of the cache for temporary data is limited by the `max_size` of the cache, so [`min_free_disk_space_for_temporary_data`](/reference/settings/session-settings/min-free#min_free_disk_space_for_temporary_data) is checked only on the volume of the policy, when the file starts its part there.
The profile events `ExternalProcessingFilesFallbackFromCache` and `ExternalProcessingCompressedBytesFallbackFromCache` show how much temporary data did not fit in the cache.

**Example**

Both the cache for `local_disk`, and temporary data will be stored in `/tiny_local_cache` on the filesystem, managed by `tiny_local_cache`.

```xml highlight={9-16,20}
<clickhouse>
<storage_configuration>
    <disks>
        <local_disk>
            <type>local_blob_storage</type>
            <path>/local_disk/</path>
        </local_disk>

        <tiny_local_cache>
            <type>cache</type>
            <disk>local_disk</disk>
            <path>/tiny_local_cache/</path>
            <max_size_rows>10M</max_size_rows>
            <max_file_segment_size>1M</max_file_segment_size>
            <cache_on_write_operations>1</cache_on_write_operations>
        </tiny_local_cache>
    </disks>
</storage_configuration>

<temporary_data_in_cache>tiny_local_cache</temporary_data_in_cache>
</clickhouse>
```

**Example**

Temporary data is stored in the cache `tiny_local_cache`, and the data that the cache has no space for is stored in the object storage of `s3_tmp`.

```xml highlight={16-21,24-32,35-36}
<clickhouse>
<storage_configuration>
    <disks>
        <local_disk>
            <type>local_blob_storage</type>
            <path>/local_disk/</path>
        </local_disk>

        <tiny_local_cache>
            <type>cache</type>
            <disk>local_disk</disk>
            <path>/tiny_local_cache/</path>
            <max_size>10G</max_size>
        </tiny_local_cache>

        <s3_tmp>
            <type>s3_plain</type>
            <endpoint>https://s3.eu-west-1.amazonaws.com/bucket/tmp/server1/</endpoint>
            <access_key_id>...</access_key_id>
            <secret_access_key>...</secret_access_key>
        </s3_tmp>
    </disks>

    <policies>
        <tmp_in_s3>
            <volumes>
                <main>
                    <disk>s3_tmp</disk>
                </main>
            </volumes>
        </tmp_in_s3>
    </policies>
</storage_configuration>

<temporary_data_in_cache>tiny_local_cache</temporary_data_in_cache>
<tmp_policy>tmp_in_s3</tmp_policy>
</clickhouse>
```
)", 0) \
    DECLARE(Bool, temporary_data_in_distributed_cache, 0, R"(Store temporary data in the distributed cache.)", 0) \
    DECLARE(UInt64, aggregate_function_group_array_max_element_size, 0xFFFFFF, R"(Max array element size in bytes for groupArray function. This limit is checked at serialization and help to avoid large state size.)", 0) \
    DECLARE(GroupArrayActionWhenLimitReached, aggregate_function_group_array_action_when_limit_is_reached, GroupArrayActionWhenLimitReached::THROW, R"(Action to execute when max array element size is exceeded in groupArray: `throw` exception, or `discard` extra values)", 0) \
    DECLARE(UInt64, max_server_memory_usage, 0, R"(
The maximum amount of memory the server is allowed to use, expressed in bytes.

<Note>
The maximum memory consumption of the server is further restricted by setting `max_server_memory_usage_to_ram_ratio`.
</Note>

As a special case, a value of `0` (default) means the server may consume all available memory (excluding further restrictions imposed by `max_server_memory_usage_to_ram_ratio`).
)", 0) \
    DECLARE(UInt64, max_per_cpu_untracked_memory, (8 * 1024 * 1024), R"(
Upper bound, in bytes, on the untracked memory all threads running on one CPU may hold at once before it is flushed to the memory tracker. While `max_untracked_memory` bounds a single thread, this bounds the per-CPU total, so many threads cannot multiply their per-thread allowance into a large server-wide overcommit. The total untracked memory is therefore bounded by roughly `number_of_cpus * max_per_cpu_untracked_memory`. A value of `0` disables the per-CPU bound (only the per-thread `max_untracked_memory` applies). Linux only.
)", 0) \
    DECLARE(UInt64, per_cpu_untracked_memory_thread_buffer, (32 * 1024), R"(
Amount of untracked memory, in bytes, each thread may hold without touching the shared per-CPU budget. It amortizes the cost of the per-CPU bookkeeping for small allocations and is the slack added on top of `max_per_cpu_untracked_memory * number_of_cpus` in the worst case. A value of `0` removes the slack: every allocation updates the shared per-CPU counter (most precise, but more contention). Linux only.
)", 0) \
    DECLARE(UInt64, min_allocation_size_to_throw_on_memory_limit, 0, R"(
Minimum size, in bytes, of a generic C++ allocation (the kind made by standard containers, strings, `std::vector` growth, smart pointers, etc.) that is allowed to raise `MEMORY_LIMIT_EXCEEDED` once `max_server_memory_usage` is reached. Smaller generic allocations are still counted against the memory tracker but are allowed to succeed even past the limit, which reduces spurious failures during cleanup and exception-handling paths near OOM.

Allocations made by ClickHouse's own large buffers — column data, hash tables, arenas, query pipelines, IO buffers — always honour the memory limit and may throw regardless of this value. This setting only affects implicit allocations that flow through `operator new`.

A value of `0` (default) preserves the legacy behaviour: implicit `operator new` allocations are never refused by the memory tracker, and only explicit ClickHouse allocations can raise `MEMORY_LIMIT_EXCEEDED`.

Note, to avoid side effects it is recommended to set value greater then `max_untracked_memory`.
)", 0) \
    DECLARE(UInt64, min_allocation_size_to_log_stack_trace, 0, R"(
Minimum size, in bytes, of a single charge to the global (server-wide) memory tracker for which a stack trace is captured, written to the server log at `Warning` level and inserted into [`system.trace_log`](/reference/system-tables/trace_log) with trace type `MemoryLargeAllocation`.

The size compared against the threshold, and reported, is what one tracker call charges, which is not necessarily one allocation: a thread defers its small allocations and flushes them as a single charge, so the reported size can exceed the allocation at the top of the reported stack by up to `max_untracked_memory`. Keeping the threshold well above `max_untracked_memory` keeps that difference immaterial.

This is a diagnostic for a global tracked total that has grown far beyond the process's real memory usage. In that state the server refuses every allocation, down to zero-byte ones, while using a fraction of its limit, and ordinary telemetry cannot attribute the step: allocations charged under a `MemoryTrackerBlockerInThread` skip the limit check and the traces that accompany it, and the `system.trace_log` inserts that would carry the rest fail once the server is wedged. The server log keeps being written, so the stack trace reaches it.

At most 10 traces are captured per server run, because capturing and symbolizing a stack is expensive and the trigger tends to repeat. Changing this setting at runtime, in either direction, does not raise that bound.

Requires `trace_log` to be configured. Without a running trace collector the value is ignored and reported as `0` in [`system.server_settings`](/reference/system-tables/server_settings), since the trace could only be captured and discarded. A trace the collector processes before that table is attached, which happens late in startup, reaches the server log only.

A value of `0` (default) disables the diagnostic. Set it well above the largest allocation the server legitimately makes, otherwise ordinary large allocations are logged too and startup can spend the whole budget.
)", 0) \
    DECLARE(Double, max_server_memory_usage_to_ram_ratio, 0.9, R"(
The maximum amount of memory the server is allowed to use, expressed as a ratio to all available memory.

For example, a value of `0.9` (default) means that the server may consume 90% of the available memory.

Allows lowering the memory usage on low-memory systems.
On hosts with low RAM and swap, you may possibly need setting [`max_server_memory_usage_to_ram_ratio`](#max_server_memory_usage_to_ram_ratio) set larger than 1.

This ratio is applied in two ways:

- At startup (and on configuration reload) it caps the server's hard memory limit at this fraction of the total physical RAM, as described above.
- At runtime, the background memory worker periodically recomputes the hard memory limit as `(resident memory + system available memory) * max_server_memory_usage_to_ram_ratio`, so the server leaves headroom for other processes running on the same host. When running inside a cgroup with a finite memory limit, the cgroup's available memory is used instead of the host-wide value. As other processes grow and the available memory shrinks, the server's hard limit follows it down, capping growth before the host (or the cgroup) runs out of memory.

Setting the ratio to `0` disables both the startup cap and the runtime adjustment. The runtime adjustment is also a no-op on non-Linux systems and in `clickhouse-keeper`, which does not expose this setting. To keep the static startup/reload cap but disable the runtime adjustment (the behavior of previous versions), set `memory_worker_dynamic_hard_limit` to `0`.

<Note>
The maximum memory consumption of the server is further restricted by setting `max_server_memory_usage`.
</Note>
)", 0) \
    DECLARE(UInt64, merges_mutations_memory_usage_soft_limit, 0, R"(
Sets the limit on how much RAM is allowed to use for performing merge and mutation operations.
If ClickHouse reaches the limit set, it won't schedule any new background merge or mutation operations but will continue to execute already scheduled tasks.

<Note>
A value of `0` means unlimited.
</Note>

**Example**

```xml
<merges_mutations_memory_usage_soft_limit>0</merges_mutations_memory_usage_soft_limit>
```
)", 0) \
    DECLARE(Double, merges_mutations_memory_usage_to_ram_ratio, 0.5, R"(
The default `merges_mutations_memory_usage_soft_limit` value is calculated as `memory_amount * merges_mutations_memory_usage_to_ram_ratio`.

**See also:**

- [max_memory_usage](/reference/settings/session-settings/max-memory-usage#max_memory_usage)
- [merges_mutations_memory_usage_soft_limit](/reference/settings/server-settings/settings/merges-mutations#merges_mutations_memory_usage_soft_limit)
)", 0) \
    DECLARE(Bool, allow_use_jemalloc_memory, true, R"(Allows to use jemalloc memory.)", 0) \
    DECLARE(Bool, use_separate_cache_arena, true, R"(
Enable a dedicated jemalloc arena for cache allocations (mark cache, uncompressed cache, page cache).
Isolates cache data from query-processing allocations, reducing memory fragmentation.
)", 0) \
    DECLARE(UInt64, cgroups_memory_usage_observer_wait_time, 15, R"(
Interval in seconds during which the server's maximum allowed memory consumption is adjusted by the corresponding threshold in cgroups.

To disable the cgroup observer, set this value to `0`.
)", 0) \
    DECLARE(UInt64, async_insert_threads, 16, R"(Maximum number of threads to actually parse and insert data in background. Zero means asynchronous mode is disabled)", 0) \
    DECLARE(Bool, async_insert_queue_flush_on_shutdown, true, R"(If true queue of asynchronous inserts is flushed on graceful shutdown)", 0) \
    DECLARE(Bool, ignore_empty_sql_security_in_create_view_query, true, R"(
If true, a `CREATE VIEW` or `CREATE MATERIALIZED VIEW` query that specifies neither `DEFINER` nor `SQL SECURITY` is stored as written, and the view gets an empty SQL security type. Specifying `DEFINER` alone counts as `SQL SECURITY DEFINER`, so such a query is unaffected by this setting. A normal view with an empty SQL security type runs with the permissions of the invoker. For a materialized view with an explicitly specified target table, the access checks on the target table are skipped: inserting into the source table does not require the `INSERT` privilege on the target table, and reading from the view does not require the `SELECT` privilege on it.

If false, the defaults from the [`default_normal_view_sql_security`](/reference/settings/session-settings#default_normal_view_sql_security), [`default_materialized_view_sql_security`](/reference/settings/session-settings#default_materialized_view_sql_security), and [`default_view_definer`](/reference/settings/session-settings#default_view_definer) settings are written into the view definition at creation time. With the default values of those settings, a materialized view created with neither clause records the creating user as its definer and runs with that user's permissions.

Refreshable materialized views always receive the defaults, regardless of this setting.

<Note>
Changing this setting affects only views created afterwards; the stored definitions of existing views stay unchanged.
</Note>
)", 0)  \
    DECLARE(Bool, apply_default_sql_security_to_streaming_tables, false, R"(
If true, a `CREATE TABLE` query of a table of a streaming engine (`Kafka`, `RabbitMQ`, `NATS`, `Pulsar`, `FileLog`, `S3Queue`, `AzureQueue`) that specifies neither `DEFINER` nor `SQL SECURITY` gets the default from the [`default_streaming_table_sql_security`](/reference/settings/session-settings/default#default_streaming_table_sql_security) setting. With its default value, the table records the creating user as its definer and parses the data it consumes in the background with that user's permissions.

If false, such a query is stored as written. The table parses the data it consumes without a user, as with `SQL SECURITY INVOKER`, so only literals are accepted where the format would evaluate an expression. To parse with the permissions of the creating user, specify `SQL SECURITY DEFINER`.

A table can't have a definer if it takes the source of the data or the format from a [named collection](/reference/statements/create/named-collection). With this setting on, the injected default `DEFINER` makes `CREATE TABLE` of such a table fail, even though no clause was written. Either set the source and the format in the table definition instead of the named collection, or create the table with `SQL SECURITY INVOKER`. For `CREATE TABLE ... AS`, which can't carry the clause, set [`default_streaming_table_sql_security`](/reference/settings/session-settings/default#default_streaming_table_sql_security) to `INVOKER` for the query.

A server of version 26.11 or older can't load a table with the `SQL SECURITY` clause. Enable this setting only when no server of a cluster, or of a `Replicated` database, runs such a version and no downgrade to it is planned.

<Note>
Changing this setting affects only tables created afterwards; the stored definitions of existing tables stay unchanged.
</Note>
)", 0)  \
    DECLARE(Bool, create_table_as_table_function_with_engine, true, R"(
If true, a new `CREATE TABLE t AS merge(...)` query is stored as `CREATE TABLE t (columns) ENGINE = Merge(...)`. The arguments are evaluated once, by the server that receives the query. The other hosts of `ON CLUSTER` and the other replicas of a `Replicated` database get the rewritten query.

If false, the query is stored as written.

Tables created before are not changed. Available since version 27.1.
)", 0) \
    DECLARE(UInt64, max_build_vector_similarity_index_thread_pool_size, 16, R"(
The maximum number of threads to use for building vector indexes.

<Note>
A value of `0` means all cores.
</Note>
)", 0) \
    \
    /* Database Catalog */ \
    DECLARE(UInt64, database_atomic_delay_before_drop_table_sec, 8 * 60, R"(
The delay during which a dropped table can be restored using the [`UNDROP`](/reference/statements/undrop) statement. If `DROP TABLE` ran with a `SYNC` modifier, the setting is ignored.
The default for this setting is `480` (8 minutes).
)", 0) \
    DECLARE(UInt64, database_catalog_unused_dir_hide_timeout_sec, 60 * 60, R"(Parameter of the background task that cleaned up garbage from the `store/` directory: the time after which the task revoked all access rights from an unused directory. The setting is deprecated and has no effect: the task was removed, and ClickHouse never hides or removes unused directories in `store/` automatically.)", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, database_catalog_unused_dir_rm_timeout_sec, 30 * 24 * 60 * 60, R"(Parameter of the background task that cleaned up garbage from the `store/` directory: the time after which the task removed an unused directory. The setting is deprecated and has no effect: the task was removed, and ClickHouse never hides or removes unused directories in `store/` automatically.)", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, database_catalog_unused_dir_cleanup_period_sec, 24 * 60 * 60, R"(Parameter of the background task that cleaned up garbage from the `store/` directory: the scheduling period of the task. The setting is deprecated and has no effect: the task was removed, and ClickHouse never hides or removes unused directories in `store/` automatically.)", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, database_catalog_drop_error_cooldown_sec, 5, R"(In case of a failed table drop, ClickHouse will wait for this time-out before retrying the operation.)", 0) \
    DECLARE(UInt64, database_catalog_drop_table_concurrency, 16, R"(The size of the threadpool used for dropping tables.)", 0) \
    DECLARE(UInt64, database_catalog_shutdown_table_concurrency, 0, R"(The size of the threadpool used for shutting down tables when the server is stopping. Zero means the number of threads is equal to the number of cores.)", 0) \
    \
    \
    DECLARE(UInt64, max_remote_read_connections, 1000, R"(Maximum number of open remote read connections kept alive by `ReaderExecutor` for sequential read optimization. 0 disables connection reuse.)", EXPERIMENTAL) \
    DECLARE(UInt64, reader_executor_memory_pressure_elevated_level_pct, DEFAULT_MEMORY_PRESSURE_ELEVATED_PCT, R"(Memory-pressure threshold, as a percent of a memory tracker's hard limit, at which the experimental `ReaderExecutor` enters the `Elevated` memory-pressure level and starts shrinking its read window. The thresholds are applied to three scopes independently - the server total (`max_server_memory_usage`), the user (`max_memory_usage_for_user`) and the query (`max_memory_usage`) - and a reader takes the highest of the three, so one query near its own limit shrinks its window even while the server is idle. A scope with no hard limit contributes nothing. Must be in `[1, 100]` and satisfy `elevated <= high <= critical`; an out-of-range or out-of-order triple is rejected at startup and on `SYSTEM RELOAD CONFIG`. Zero is rejected because an `elevated` of 0 would put every scope at `Elevated`, including one with no hard limit.)", EXPERIMENTAL) \
    DECLARE(UInt64, reader_executor_memory_pressure_high_level_pct, DEFAULT_MEMORY_PRESSURE_HIGH_PCT, R"(Memory-pressure threshold at which the experimental `ReaderExecutor` enters the `High` memory-pressure level. See `reader_executor_memory_pressure_elevated_level_pct` for the scopes, range and ordering rules.)", EXPERIMENTAL) \
    DECLARE(UInt64, reader_executor_memory_pressure_critical_level_pct, DEFAULT_MEMORY_PRESSURE_CRITICAL_PCT, R"(Memory-pressure threshold at which the experimental `ReaderExecutor` enters the `Critical` memory-pressure level, its most aggressive read-window reduction. See `reader_executor_memory_pressure_elevated_level_pct` for the scopes, range and ordering rules.)", EXPERIMENTAL) \
    DECLARE(UInt64, max_concurrent_queries, 0, R"(
Limit on total number of concurrently executed queries. Note that limits on `INSERT` and `SELECT` queries, and on the maximum number of queries for users must also be considered.

See also:
- [`max_concurrent_insert_queries`](/reference/settings/server-settings/settings/max-concurrent#max_concurrent_insert_queries)
- [`max_concurrent_select_queries`](/reference/settings/server-settings/settings/max-concurrent#max_concurrent_select_queries)
- [`max_concurrent_queries_for_all_users`](/reference/settings/session-settings/max-concurrent#max_concurrent_queries_for_all_users)

<Note>

A value of `0` (default) means unlimited.

This setting can be modified at runtime and will take effect immediately. Queries that are already running will remain unchanged.
</Note>
)", 0) \
    DECLARE(UInt64, max_concurrent_insert_queries, 0, R"(
Limit on total number of concurrent insert queries.

<Note>

A value of `0` (default) means unlimited.

This setting can be modified at runtime and will take effect immediately. Queries that are already running will remain unchanged.
</Note>
)", 0) \
    DECLARE(UInt64, max_concurrent_select_queries, 0, R"(
Limit on total number of concurrently select queries.

<Note>

A value of `0` (default) means unlimited.

This setting can be modified at runtime and will take effect immediately. Queries that are already running will remain unchanged.
</Note>
)", 0) \
    DECLARE(UInt64, max_waiting_queries, 0, R"(
Limit on the number of queries that are waiting to start executing because an asynchronous load or startup job
they need is still running: loading a table, starting up a table or a database, or starting up the distributed
DDL worker (see [`async_load_databases`](/reference/settings/server-settings/settings/async-load#async_load_databases)).
Internal queries are not counted.

<Note>

A value of `0` (default) means unlimited.

This setting can be modified at runtime and will take effect immediately. The limit is checked when a query
starts to wait, so lowering it refuses new queries and leaves queries that are already waiting in place.
</Note>
)", 0) \
    \
    DECLARE(Double, cache_size_to_ram_max_ratio, 0.5, R"(Set cache size to RAM max ratio. Allows lowering the cache size on low-memory systems.)", 0) \
    DECLARE(String, uncompressed_cache_policy, DEFAULT_UNCOMPRESSED_CACHE_POLICY, R"(Uncompressed cache eviction policy name. Possible values: `LRU`, `SLRU`, `SIEVE`.)", 0) \
    DECLARE(UInt64, uncompressed_cache_size, DEFAULT_UNCOMPRESSED_CACHE_MAX_SIZE, R"(
Maximum size (in bytes) for uncompressed data used by table engines from the MergeTree family.

There is one shared cache for the server. Memory is allocated on demand. The cache is used if the option `use_uncompressed_cache` is enabled.

The uncompressed cache is advantageous for very short queries in individual cases.

<Note>
A value of `0` means disabled.

This setting can be modified at runtime and will take effect immediately.
</Note>
)", 0) \
    DECLARE(Double, uncompressed_cache_size_ratio, DEFAULT_UNCOMPRESSED_CACHE_SIZE_RATIO, R"(The size of the protected queue (in case of SLRU policy) in the uncompressed cache relative to the cache's total size.)", 0) \
    DECLARE(String, mark_cache_policy, DEFAULT_MARK_CACHE_POLICY, R"(Cache eviction policy for the mark cache (index of MergeTree family tables). Possible values: `LRU`, `SLRU`, `SIEVE`. See [`mark_cache_size`](#mark_cache_size) for cache capacity and [`mark_cache_size_ratio`](#mark_cache_size_ratio) for the protected queue size in SLRU policy.)", 0) \
    DECLARE(UInt64, mark_cache_size, DEFAULT_MARK_CACHE_MAX_SIZE, R"(
Maximum size of cache for marks (index of [`MergeTree`](/reference/engines/table-engines/mergetree-family/index) family of tables).

<Note>
This setting can be modified at runtime and will take effect immediately.
</Note>
)", 0) \
    DECLARE(Double, mark_cache_size_ratio, DEFAULT_MARK_CACHE_SIZE_RATIO, R"(The size of the protected queue (in case of SLRU policy) in the mark cache relative to the cache's total size.)", 0) \
    DECLARE(Double, mark_cache_prewarm_ratio, 0.95, R"(The ratio of total size of mark cache to fill during prewarm.)", 0) \
    DECLARE(String, unique_key_index_cache_policy, "SLRU", R"(UNIQUE KEY index cache eviction policy name. Possible values: `LRU`, `SLRU`, `SIEVE`.)", 0) \
    DECLARE(UInt64, unique_key_index_cache_size_bytes, 1_GiB, R"(Maximum size (bytes) of the in-process cache for UNIQUE KEY index (SST) blocks. Set to 0 to disable the cache.)", 0) \
    DECLARE(Double, unique_key_index_cache_size_ratio, 0.5, R"(The size of the protected queue (in case of SLRU policy) in the UNIQUE KEY index cache relative to the cache's total size.)", 0) \
    DECLARE(String, unique_key_bitmap_cache_policy, "SLRU", R"(UNIQUE KEY delete-bitmap cache eviction policy name. Possible values: `LRU`, `SLRU`, `SIEVE`.)", 0) \
    DECLARE(UInt64, unique_key_bitmap_cache_size_bytes, 1_GiB, R"(Maximum size in bytes of the in-process cache for UNIQUE KEY per-part delete bitmaps. Set to 0 to disable the cache.)", 0) \
    DECLARE(Double, unique_key_bitmap_cache_size_ratio, 0.5, R"(The size of the protected queue (in case of SLRU policy) in the UNIQUE KEY delete-bitmap cache relative to the cache's total size.)", 0) \
    DECLARE(String, unique_key_sst_reader_cache_policy, "SLRU", R"(UNIQUE KEY SST reader cache eviction policy name. Possible values: `LRU`, `SLRU`, `SIEVE`.)", 0) \
    DECLARE(UInt64, unique_key_sst_reader_cache_size_bytes, 1_GiB, R"(Maximum size in bytes of the in-process cache for opened UNIQUE KEY SST readers. A cached reader pins the part's SST index and filter blocks in memory. Set to 0 to disable the cache.)", 0) \
    DECLARE(Double, unique_key_sst_reader_cache_size_ratio, 0.5, R"(The size of the protected queue (in case of SLRU policy) in the UNIQUE KEY SST reader cache relative to the cache's total size.)", 0) \
    DECLARE(String, primary_index_cache_policy, DEFAULT_PRIMARY_INDEX_CACHE_POLICY, R"(Primary index cache eviction policy name. Possible values: `LRU`, `SLRU`, `SIEVE`.)", 0) \
    DECLARE(UInt64, primary_index_cache_size, DEFAULT_PRIMARY_INDEX_CACHE_MAX_SIZE, R"(Maximum size of cache for primary index (index of MergeTree family of tables).)", 0) \
    DECLARE(Double, primary_index_cache_size_ratio, DEFAULT_PRIMARY_INDEX_CACHE_SIZE_RATIO, R"(The size of the protected queue (in case of SLRU policy) in the primary index cache relative to the cache's total size.)", 0) \
    DECLARE(Double, primary_index_cache_prewarm_ratio, 0.95, R"(The ratio of total size of mark cache to fill during prewarm.)", 0) \
    DECLARE(String, statistics_cache_policy, DEFAULT_STATISTICS_CACHE_POLICY, R"(Statistics cache eviction policy name. Possible values: `LRU`, `SLRU`, `SIEVE`.)", 0) \
    DECLARE(UInt64, statistics_cache_size, DEFAULT_STATISTICS_CACHE_MAX_SIZE, R"(Maximum size of the cache of column statistics of data parts of MergeTree family of tables. The statistics are cached per data part and column, loaded on demand, and merged on the fly for every query.)", 0) \
    DECLARE(Double, statistics_cache_size_ratio, DEFAULT_STATISTICS_CACHE_SIZE_RATIO, R"(The size of the protected queue (in case of SLRU policy) in the statistics cache relative to the cache's total size.)", 0) \
    DECLARE(Double, statistics_cache_prewarm_ratio, 0.95, R"(The ratio of total size of the statistics cache to fill during prewarm.)", 0) \
    DECLARE(String, iceberg_metadata_files_cache_policy, DEFAULT_ICEBERG_METADATA_CACHE_POLICY, "Iceberg metadata cache eviction policy name. Possible values: `LRU`, `SLRU`, `SIEVE`.", 0) \
    DECLARE(UInt64, iceberg_metadata_files_cache_size, DEFAULT_ICEBERG_METADATA_CACHE_MAX_SIZE, "Maximum size of iceberg metadata cache in bytes. Zero means disabled.", 0) \
    DECLARE(UInt64, iceberg_metadata_files_cache_max_entries, DEFAULT_ICEBERG_METADATA_CACHE_MAX_ENTRIES, "Maximum size of iceberg metadata files cache in entries. Zero means disabled.", 0) \
    DECLARE(Double, iceberg_metadata_files_cache_size_ratio, DEFAULT_ICEBERG_METADATA_CACHE_SIZE_RATIO, "The size of the protected queue (in case of SLRU policy) in the iceberg metadata cache relative to the cache's total size.", 0) \
    DECLARE(String, paimon_metadata_files_cache_policy, DEFAULT_PAIMON_METADATA_CACHE_POLICY, "Paimon metadata cache eviction policy name. Possible values: `LRU`, `SLRU`, `SIEVE`.", 0) \
    DECLARE(UInt64, paimon_metadata_files_cache_size, DEFAULT_PAIMON_METADATA_CACHE_MAX_SIZE, "Maximum size of paimon metadata cache in bytes. Zero means disabled.", 0) \
    DECLARE(UInt64, paimon_metadata_files_cache_max_entries, DEFAULT_PAIMON_METADATA_CACHE_MAX_ENTRIES, "Maximum size of paimon metadata files cache in entries. Zero means no entry-count limit.", 0) \
    DECLARE(Double, paimon_metadata_files_cache_size_ratio, DEFAULT_PAIMON_METADATA_CACHE_SIZE_RATIO, "The size of the protected queue (in case of SLRU policy) in the paimon metadata cache relative to the cache's total size.", 0) \
    DECLARE(String, parquet_metadata_cache_policy, DEFAULT_PARQUET_METADATA_CACHE_POLICY, "Parquet metadata cache eviction policy name. Possible values: `LRU`, `SLRU`, `SIEVE`.", 0) \
    DECLARE(UInt64, parquet_metadata_cache_size, DEFAULT_PARQUET_METADATA_CACHE_MAX_SIZE, "Maximum size of parquet metadata cache in bytes. Zero means disabled.", 0) \
    DECLARE(UInt64, parquet_metadata_cache_max_entries, DEFAULT_PARQUET_METADATA_CACHE_MAX_ENTRIES, "Maximum size of parquet metadata files cache in entries. Zero means disabled.", 0) \
    DECLARE(Double, parquet_metadata_cache_size_ratio, DEFAULT_PARQUET_METADATA_CACHE_SIZE_RATIO, "The size of the protected queue (in case of SLRU policy) in the parquet metadata cache relative to the cache's total size.", 0) \
    DECLARE(UInt64, vortex_metadata_cache_size, DEFAULT_VORTEX_METADATA_CACHE_MAX_SIZE, "Maximum size in bytes of the cache of parsed footers of Vortex files, see the setting `use_vortex_metadata_cache`. A footer counts with an estimate of its memory, including the layouts that queries build from it later. Zero means disabled.", 0) \
    DECLARE(UInt64, vortex_metadata_cache_max_entries, DEFAULT_VORTEX_METADATA_CACHE_MAX_ENTRIES, "Maximum number of files in the cache of parsed footers of Vortex files. Zero means no limit.", 0) \
    DECLARE(String, allowed_disks_for_table_engines, "", "List of disks allowed for use with Iceberg", 0) \
    DECLARE(String, vector_similarity_index_cache_policy, DEFAULT_VECTOR_SIMILARITY_INDEX_CACHE_POLICY, "Vector similarity index cache eviction policy name. Possible values: `LRU`, `SLRU`, `SIEVE`.", 0) \
    DECLARE(UInt64, vector_similarity_index_cache_size, DEFAULT_VECTOR_SIMILARITY_INDEX_CACHE_MAX_SIZE, R"(Size of cache for vector similarity indexes. Zero means disabled.

<Note>
This setting can be modified at runtime and will take effect immediately.
</Note>

<Note>
In ClickHouse Cloud, the maximum cache size depends on the pod size. The exact size can be checked in `system.server_settings`. As server settings cannot be changed from SQL or the console, contact support to configure a bigger size.
</Note>
)", 0) \
    DECLARE(UInt64, vector_similarity_index_cache_max_entries, DEFAULT_VECTOR_SIMILARITY_INDEX_CACHE_MAX_ENTRIES, "Size of cache for vector similarity index in entries. Zero means disabled.", 0) \
    DECLARE(Double, vector_similarity_index_cache_size_ratio, DEFAULT_VECTOR_SIMILARITY_INDEX_CACHE_SIZE_RATIO, "The size of the protected queue (in case of SLRU policy) in the vector similarity index cache relative to the cache's total size.", 0) \
    DECLARE(Double, vector_similarity_index_cache_prewarm_ratio, 0.95, "Fraction of the vector similarity index cache to fill during prewarming. Loads already in progress may exceed this threshold.", 0) \
    DECLARE(String, text_index_tokens_cache_policy, DEFAULT_TEXT_INDEX_TOKENS_CACHE_POLICY, "Text index tokens cache eviction policy name. Possible values: `LRU`, `SLRU`, `SIEVE`.", 0) \
    DECLARE(UInt64, text_index_tokens_cache_size, DEFAULT_TEXT_INDEX_TOKENS_CACHE_MAX_SIZE, R"(Size of cache for text index tokens. Zero means disabled.

<Note>
This setting can be modified at runtime and will take effect immediately.
</Note>
)", 0) \
    DECLARE(UInt64, text_index_tokens_cache_max_entries, DEFAULT_TEXT_INDEX_TOKENS_CACHE_MAX_ENTRIES, "Size of cache for text index tokens in entries. Zero means disabled.", 0) \
    DECLARE(Double, text_index_tokens_cache_size_ratio, DEFAULT_TEXT_INDEX_TOKENS_CACHE_SIZE_RATIO, "The size of the protected queue (in case of SLRU policy) in the text index tokens cache relative to the cache's total size.", 0) \
    DECLARE(String, text_index_header_cache_policy, DEFAULT_TEXT_INDEX_HEADER_CACHE_POLICY, "Cache eviction policy for the text index header cache. Possible values: `LRU`, `SLRU`, `SIEVE`. See [`text_index_header_cache_size`](#text_index_header_cache_size) and [`text_index_header_cache_max_entries`](#text_index_header_cache_max_entries) for cache capacity and [`text_index_header_cache_size_ratio`](#text_index_header_cache_size_ratio) for the protected queue size in SLRU policy.", 0) \
    DECLARE(UInt64, text_index_header_cache_size, DEFAULT_TEXT_INDEX_HEADER_CACHE_MAX_SIZE, R"(Size of cache for text index headers. Zero means disabled.

<Note>
This setting can be modified at runtime and will take effect immediately.
</Note>
)", 0) \
    DECLARE(UInt64, text_index_header_cache_max_entries, DEFAULT_TEXT_INDEX_HEADER_CACHE_MAX_ENTRIES, "Size of cache for text index header in entries. Zero means disabled.", 0) \
    DECLARE(Double, text_index_header_cache_size_ratio, DEFAULT_TEXT_INDEX_HEADER_CACHE_SIZE_RATIO, "The size of the protected queue (in case of SLRU policy) in the text index header cache relative to the cache's total size.", 0) \
    DECLARE(String, text_index_postings_cache_policy, DEFAULT_TEXT_INDEX_POSTINGS_CACHE_POLICY, "Text index posting list cache eviction policy name. Possible values: `LRU`, `SLRU`, `SIEVE`.", 0) \
    DECLARE(UInt64, text_index_postings_cache_size, DEFAULT_TEXT_INDEX_POSTINGS_CACHE_MAX_SIZE, R"(Size of cache for text index posting lists. Zero means disabled.

<Note>
This setting can be modified at runtime and will take effect immediately.
</Note>
)", 0) \
    DECLARE(UInt64, text_index_postings_cache_max_entries, DEFAULT_TEXT_INDEX_POSTINGS_CACHE_MAX_ENTRIES, "Size of cache for text index posting list in entries. Zero means disabled.", 0) \
    DECLARE(Double, text_index_postings_cache_size_ratio, DEFAULT_TEXT_INDEX_POSTINGS_CACHE_SIZE_RATIO, "The size of the protected queue (in case of SLRU policy) in the text index posting list cache relative to the cache's total size.", 0) \
    DECLARE(String, columns_cache_policy, DEFAULT_COLUMNS_CACHE_POLICY, R"(Columns cache eviction policy name. Possible values: `LRU`, `SLRU`, `SIEVE`.)", 0) \
    DECLARE(UInt64, columns_cache_size, DEFAULT_COLUMNS_CACHE_MAX_SIZE, R"(
Maximum size (in bytes) for the columns cache, which stores deserialized columns from MergeTree tables.

The columns cache eliminates repeated decompression and deserialization for frequently accessed columns.
The cache is used if the query-level option `use_columns_cache` is enabled.

When this setting is not present in the server configuration, the cache is sized to `columns_cache_size_to_ram_ratio`
of the memory available to the server (10% by default), so that a server with more memory gets a cache large enough
to hold the working set of heavier queries. The built-in value of this setting is used only when the amount of
memory cannot be determined. Like the other caches, the size is capped by `cache_size_to_ram_max_ratio`.

The limit applies to the memory the cache retains: an entry is charged the allocated size of its column,
which can exceed the logical size of the rows in it, plus a small per-entry overhead. `system.columns_cache`
reports the same quantity per entry, and `CurrentMetrics.ColumnsCacheBytes` its total.

`system.server_settings` reports this setting as configured. The limit actually in effect can be lower while the
rest of the server is short of memory, see `columns_cache_free_memory_ratio`; that value is published separately
as `CurrentMetrics.ColumnsCacheSizeLimit`.

<Note>
A value of `0` means disabled.

This setting can be modified at runtime and will take effect immediately.
</Note>
)", 0) \
    DECLARE(Double, columns_cache_size_to_ram_ratio, 0.1, R"(
The size of the columns cache as a fraction of the memory available to the server. It is used when `columns_cache_size`
is not present in the server configuration: the cache is then sized to this fraction of the RAM (subject to the
`cache_size_to_ram_max_ratio` cap), so that a large server gets a cache that can hold the working set of heavier queries,
while a small one gives up only a small part of its memory to it. Memory is allocated only on demand, and only when
queries run with `use_columns_cache` enabled.

A value of `0` disables the cache unless `columns_cache_size` is set explicitly.
)", 0) \
    DECLARE(Double, columns_cache_size_ratio, DEFAULT_COLUMNS_CACHE_SIZE_RATIO, R"(The size of the protected queue (in case of SLRU policy) in the columns cache relative to the cache's total size.)", 0) \
    DECLARE(Double, columns_cache_free_memory_ratio, 0.15, R"(
Fraction of the server memory limit (`max_server_memory_usage`) that the columns cache keeps free for the queries.

The memory of the cache counts against the same limit as the queries do, so the size of the cache in effect is lowered
while the rest of the server uses more than `max_server_memory_usage * (1 - columns_cache_free_memory_ratio) - columns_cache_size`,
and raised back towards `columns_cache_size` once that usage subsides. An allocation that would exceed the limit also evicts
from the cache before a query is stopped for it. Analogous to `page_cache_free_memory_ratio`.

The limit in effect is reported by `CurrentMetrics.ColumnsCacheSizeLimit`, while `system.server_settings` keeps reporting
the configured `columns_cache_size`.
)", 0) \
    DECLARE(UInt64, columns_cache_history_window_ms, 1000, R"(
The columns cache takes the peak memory usage of the rest of the server over this many milliseconds (and the same window
before it) when it decides how much memory it may use, so that a brief dip of the usage does not let the cache grow
only to be evicted again a moment later. Analogous to `page_cache_history_window_ms`.
)", 0) \
    DECLARE(String, index_uncompressed_cache_policy, DEFAULT_INDEX_UNCOMPRESSED_CACHE_POLICY, R"(Secondary index uncompressed cache eviction policy name. Possible values: `LRU`, `SLRU`, `SIEVE`.)", 0) \
    DECLARE(UInt64, index_uncompressed_cache_size, DEFAULT_INDEX_UNCOMPRESSED_CACHE_MAX_SIZE, R"(
Maximum size of cache for uncompressed blocks of `MergeTree` indices.

<Note>
A value of `0` means disabled.

This setting can be modified at runtime and will take effect immediately.
</Note>
)", 0) \
    DECLARE(Double, index_uncompressed_cache_size_ratio, DEFAULT_INDEX_UNCOMPRESSED_CACHE_SIZE_RATIO, R"(The size of the protected queue (in case of SLRU policy) in the secondary index uncompressed cache relative to the cache's total size.)", 0) \
    DECLARE(String, index_mark_cache_policy, DEFAULT_INDEX_MARK_CACHE_POLICY, R"(Cache eviction policy for the secondary index mark cache. Possible values: `LRU`, `SLRU`, `SIEVE`. See [`index_mark_cache_size`](#index_mark_cache_size) for cache capacity and [`index_mark_cache_size_ratio`](#index_mark_cache_size_ratio) for the protected queue size in SLRU policy.)", 0) \
    DECLARE(UInt64, index_mark_cache_size, DEFAULT_INDEX_MARK_CACHE_MAX_SIZE, R"(
Maximum size of cache for index marks.

<Note>

A value of `0` means disabled.

This setting can be modified at runtime and will take effect immediately.
</Note>
)", 0) \
    DECLARE(Double, index_mark_cache_size_ratio, DEFAULT_INDEX_MARK_CACHE_SIZE_RATIO, R"(The size of the protected queue (in case of SLRU policy) in the secondary index mark cache relative to the cache's total size.)", 0) \
    DECLARE(Double, index_mark_cache_prewarm_ratio, 0.95, R"(The ratio of total size of index mark cache to fill during prewarm.)", 0) \
    DECLARE(UInt64, page_cache_history_window_ms, 1000, "Delay before freed memory can be used by userspace page cache.", 0) \
    DECLARE(String, page_cache_policy, DEFAULT_PAGE_CACHE_POLICY, "Cache eviction policy for the userspace page cache. Possible values: `LRU`, `SLRU`, `SIEVE`. See [`page_cache_max_size`](#page_cache_max_size) for cache capacity and [`page_cache_size_ratio`](#page_cache_size_ratio) for the protected queue size in SLRU policy.", 0) \
    DECLARE(Double, page_cache_size_ratio, DEFAULT_PAGE_CACHE_SIZE_RATIO, "The size of the protected queue in the userspace page cache relative to the cache's total size.", 0) \
    DECLARE(UInt64, page_cache_min_size, DEFAULT_PAGE_CACHE_MIN_SIZE, "Minimum size of the userspace page cache.", 0) \
    DECLARE(UInt64, page_cache_max_size, DEFAULT_PAGE_CACHE_MAX_SIZE, "Maximum size of the userspace page cache. Set to 0 to disable the cache. If greater than page_cache_min_size, the cache size will be continuously adjusted within this range, to use most of the available memory while keeping the total memory usage below the limit (max_server_memory_usage[_to_ram_ratio]).", 0) \
    DECLARE(Double, page_cache_free_memory_ratio, 0.15, "Fraction of the memory limit to keep free from the userspace page cache. Analogous to Linux min_free_kbytes setting.", 0) \
    DECLARE(UInt64, page_cache_shards, 4, "Stripe userspace page cache over this many shards to reduce mutex contention. Experimental, not likely to improve performance.", 0) \
    DECLARE(UInt64, mmap_cache_size, DEFAULT_MMAP_CACHE_MAX_SIZE, R"(
This setting allows avoiding frequent open/close calls (which are very expensive due to consequent page faults), and to reuse mappings from several threads and queries. The setting value is the number of mapped regions (usually equal to the number of mapped files).

The amount of data in mapped files can be monitored in the following system tables with the following metrics:

- `MMappedFiles`/`MMappedFileBytes`/`MMapCacheCells` in [`system.metrics`](/reference/system-tables/metrics), [`system.metric_log`](/reference/system-tables/metric_log)
- `CreatedReadBufferMMap`/`CreatedReadBufferMMapFailed`/`MMappedFileCacheHits`/`MMappedFileCacheMisses` in [`system.events`](/reference/system-tables/events), [`system.processes`](/reference/system-tables/processes), [`system.query_log`](/reference/system-tables/query_log), [`system.query_thread_log`](/reference/system-tables/query_thread_log), [`system.query_views_log`](/reference/system-tables/query_views_log)

<Note>
The amount of data in mapped files does not consume memory directly and is not accounted for in query or server memory usage — because this memory can be discarded similar to the OS page cache. The cache is dropped (the files are closed) automatically on the removal of old parts in tables of the MergeTree family, also it can be dropped manually by the `SYSTEM DROP MMAP CACHE` query.

This setting can be modified at runtime and will take effect immediately.
</Note>
)", 0) \
    DECLARE(UInt64, compiled_expression_cache_size, DEFAULT_COMPILED_EXPRESSION_CACHE_MAX_SIZE, R"(Sets the cache size (in bytes) for [compiled expressions](/concepts/features/performance/caches/caches).)", 0) \
    \
    DECLARE(UInt64, compiled_expression_cache_elements_size, DEFAULT_COMPILED_EXPRESSION_CACHE_MAX_ENTRIES, R"(Sets the cache size (in elements) for [compiled expressions](/concepts/features/performance/caches/caches).)", 0) \
    DECLARE(UInt64, point_in_polygon_cache_size, DEFAULT_POINT_IN_POLYGON_CACHE_MAX_SIZE, R"(
Maximum size in bytes of the cache of preprocessed polygons used by the function `pointInPolygon` with a constant polygon argument.
Entries above the limit are evicted in least recently used order.
Setting it to `0` disables the cache: all cached polygons are evicted, and every subsequent query preprocesses its constant polygon anew.
The cache can also be cleared manually, without changing this limit, with the [`SYSTEM DROP POINT IN POLYGON CACHE`](/reference/statements/system#drop-point-in-polygon-cache) query.
<Note>
This setting can be modified at runtime and will take effect immediately.
</Note>
)", 0) \
    DECLARE(String, query_condition_cache_policy, DEFAULT_QUERY_CONDITION_CACHE_POLICY, "Cache eviction policy for the query condition cache. Possible values: `LRU`, `SLRU`, `SIEVE`. See [`query_condition_cache_size`](#query_condition_cache_size) for cache capacity and [`query_condition_cache_size_ratio`](#query_condition_cache_size_ratio) for the protected queue size in SLRU policy.", 0) \
    DECLARE(UInt64, query_condition_cache_size, DEFAULT_QUERY_CONDITION_CACHE_MAX_SIZE, R"(
Maximum size of the query condition cache.
<Note>
This setting can be modified at runtime and will take effect immediately.
</Note>
)", 0) \
    DECLARE(Double, query_condition_cache_size_ratio, DEFAULT_QUERY_CONDITION_CACHE_SIZE_RATIO, "The size of the protected queue (in case of SLRU policy) in the query condition cache relative to the cache's total size.", 0) \
    DECLARE(String, encryption_header_cache_policy, DEFAULT_ENCRYPTION_HEADER_CACHE_POLICY, "Cache eviction policy for the encryption header cache. Possible values: `LRU`, `SLRU`, `SIEVE`. See [`encryption_header_cache_size`](#encryption_header_cache_size) for cache capacity and [`encryption_header_cache_size_ratio`](#encryption_header_cache_size_ratio) for the protected queue size in SLRU policy.", 0) \
    DECLARE(UInt64, encryption_header_cache_size, DEFAULT_ENCRYPTION_HEADER_CACHE_MAX_SIZE, R"(
Maximum size of the cache of encryption headers read from encrypted files on disks with random blob paths, such as `s3` disks. The cache avoids re-reading the header of a file from the object storage.
<Note>
This setting can be modified at runtime and will take effect immediately.
</Note>
)", 0) \
    DECLARE(Double, encryption_header_cache_size_ratio, DEFAULT_ENCRYPTION_HEADER_CACHE_SIZE_RATIO, "The size of the protected queue (in case of SLRU policy) in the encryption header cache relative to the cache's total size.", 0) \
    \
    DECLARE(Bool, disable_internal_dns_cache, false, "Disables the internal DNS cache. Recommended for operating ClickHouse in systems with frequently changing infrastructure such as Kubernetes.", 0) \
    DECLARE(UInt64, dns_cache_max_entries, 10000, R"(Internal DNS cache max entries.)", 0) \
    DECLARE(Int32, dns_cache_update_period, 15, "Internal DNS cache update period in seconds.", 0) \
    DECLARE(UInt32, dns_max_consecutive_failures, 5, R"(
Stop further attempts to update a hostname's DNS cache after this number of consecutive failures. The information still remains in the DNS cache. Zero means unlimited.

**See also**

- [`SYSTEM DROP DNS CACHE`](/reference/statements/system#drop-dns-cache)
)", 0) \
    DECLARE(Bool, dns_allow_resolve_names_to_ipv4, true, "Allows resolve names to ipv4 addresses.", 0) \
    DECLARE(Bool, dns_allow_resolve_names_to_ipv6, true, "Allows resolve names to ipv6 addresses.", 0) \
    \
    DECLARE(UInt64, max_table_size_to_drop, 50000000000lu, R"(
Restriction on deleting tables.

If the size of a [MergeTree](/reference/engines/table-engines/mergetree-family/mergetree) table exceeds `max_table_size_to_drop` (in bytes), you can't delete it using a [`DROP`](/reference/statements/drop) query or [`TRUNCATE`](/reference/statements/truncate) query.

<Note>
A value of `0` means that you can delete all tables without any restrictions.

This setting does not require a restart of the ClickHouse server to apply. Another way to disable the restriction is to create the `<clickhouse-path>/flags/force_drop_table` file.
</Note>

**Example**

```xml
<max_table_size_to_drop>0</max_table_size_to_drop>
```
)", 0) \
    DECLARE(UInt64, max_partition_size_to_drop, 50000000000lu, R"(
Restriction on dropping partitions.

If the size of a [MergeTree](/reference/engines/table-engines/mergetree-family/mergetree) table exceeds [`max_partition_size_to_drop`](#max_partition_size_to_drop) (in bytes), you can't drop a partition using a [DROP PARTITION](/reference/statements/alter/partition#drop-partitionpart) query.
This setting does not require a restart of the ClickHouse server to apply. Another way to disable the restriction is to create the `<clickhouse-path>/flags/force_drop_table` file.

<Note>
The value `0` means that you can drop partitions without any restrictions.

This limitation does not restrict drop table and truncate table, see [max_table_size_to_drop](/reference/settings/session-settings/max#max_table_size_to_drop)
</Note>

**Example**

```xml
<max_partition_size_to_drop>0</max_partition_size_to_drop>
```
)", 0) \
    DECLARE(UInt64, max_named_collection_num_to_warn, 1000lu, R"(
If the number of named collections exceeds the specified value, clickhouse server will add warning messages to `system.warnings` table.

**Example**

```xml
<max_named_collection_num_to_warn>400</max_named_collection_num_to_warn>
```
)", 0) \
    DECLARE(UInt64, max_table_num_to_warn, 5000lu, R"(
If the number of attached tables exceeds the specified value, clickhouse server will add warning messages to `system.warnings` table.

**Example**

```xml
<max_table_num_to_warn>400</max_table_num_to_warn>
```
)", 0) \
    DECLARE(UInt64, max_replicated_table_num_to_warn, 3000lu, R"(
If the number of attached replicated tables exceeds the specified value, ClickHouse server will add warning messages to `system.warnings` table.

**Example**

```xml
<max_replicated_table_num_to_warn>400</max_replicated_table_num_to_warn>
```
)", 0) \
    DECLARE(UInt64, max_pending_mutations_to_warn, 500lu, R"(
If the number of pending mutations exceeds the specified value, clickhouse server will add warning messages to `system.warnings` table.

**Example**

```xml
<max_pending_mutations_to_warn>400</max_pending_mutations_to_warn>
```
)", 0) \
    DECLARE(UInt64, max_pending_mutations_execution_time_to_warn, 86400lu, R"(
If any of the pending mutations exceeds the specified value in seconds, clickhouse server will add warning messages to `system.warnings` table.

**Example**

```xml
<max_pending_mutations_execution_time_to_warn>10000</max_pending_mutations_execution_time_to_warn>
```
)", 0) \
    DECLARE(UInt64, max_view_num_to_warn, 10000lu, R"(
If the number of attached views exceeds the specified value, clickhouse server will add warning messages to `system.warnings` table.

**Example**

```xml
<max_view_num_to_warn>400</max_view_num_to_warn>
```
)", 0) \
    DECLARE(UInt64, max_dictionary_num_to_warn, 1000lu, R"(
If the number of attached dictionaries exceeds the specified value, clickhouse server will add warning messages to `system.warnings` table.

**Example**

```xml
<max_dictionary_num_to_warn>400</max_dictionary_num_to_warn>
```
)", 0) \
    DECLARE(UInt64, max_database_num_to_warn, 1000lu, R"(
If the number of attached databases exceeds the specified value, clickhouse server will add warning messages to `system.warnings` table.

**Example**

```xml
<max_database_num_to_warn>50</max_database_num_to_warn>
```
)", 0) \
    DECLARE(UInt64, max_part_num_to_warn, 100000lu, R"(
If the number of active parts exceeds the specified value, clickhouse server will add warning messages to `system.warnings` table.

**Example**

```xml
<max_part_num_to_warn>400</max_part_num_to_warn>
```
)", 0) \
    DECLARE(UInt64, max_named_collection_num_to_throw, 0lu, R"(
If number of named collections is greater than this value, server will throw an exception.

<Note>
A value of `0` means no limitation.
</Note>

**Example**
```xml
<max_named_collection_num_to_throw>400</max_named_collection_num_to_throw>
```
)", 0) \
    DECLARE(Bool, ai_function_allow_sql_named_collections, true, R"(
Allows AI functions (such as `aiGenerate`, `aiEmbed`, `aiSimilarity`) to use named collections created with `CREATE NAMED COLLECTION`.
When disabled, AI functions accept only named collections defined in the server configuration file, and using any other collection throws an exception.
This applies both to the `credentials` parameter and to the `ai_function_text_default_credentials` and `ai_function_embedding_default_credentials` settings.
)", 0) \
    DECLARE(UInt64, max_table_num_to_throw, 0lu, R"(
If number of tables is greater than this value, server will throw an exception.

The following tables are not counted:
- view
- remote
- dictionary
- system

Only counts tables for database engines:
- Atomic
- Ordinary
- Replicated
- Lazy

<Note>
A value of `0` means no limitation.
</Note>

**Example**
```xml
<max_table_num_to_throw>400</max_table_num_to_throw>
```
)", 0) \
    DECLARE(UInt64, max_replicated_table_num_to_throw, 0lu, R"(
If the number of replicated tables is greater than this value, the server will throw an exception.

Only counts tables for database engines:
- Atomic
- Ordinary
- Replicated
- Lazy

<Note>
A value of `0` means no limitation.
</Note>

**Example**
```xml
<max_replicated_table_num_to_throw>400</max_replicated_table_num_to_throw>
```
)", 0) \
    DECLARE(UInt64, max_dictionary_num_to_throw, 0lu, R"(
If the number of dictionaries is greater than this value, the server will throw an exception.

Only counts tables for database engines:
- Atomic
- Ordinary
- Replicated
- Lazy

<Note>
A value of `0` means no limitation.
</Note>

**Example**
```xml
<max_dictionary_num_to_throw>400</max_dictionary_num_to_throw>
```
)", 0) \
    DECLARE(UInt64, max_view_num_to_throw, 0lu, R"(
If the number of views is greater than this value, the server will throw an exception.

Only counts tables for database engines:
- Atomic
- Ordinary
- Replicated
- Lazy

<Note>
A value of `0` means no limitation.
</Note>

**Example**
```xml
<max_view_num_to_throw>400</max_view_num_to_throw>
```
)", 0) \
    DECLARE(UInt64, max_database_num_to_throw, 0lu, R"(If number of databases is greater than this value, server will throw an exception. 0 means no limitation.)", 0) \
    DECLARE(UInt64, max_authentication_methods_per_user, 100, R"(
The maximum number of authentication methods a user can be created with or altered to.
Changing this setting does not affect existing users. Create/alter authentication-related queries will fail if they exceed the limit specified in this setting.
Non authentication create/alter queries will succeed.

<Note>
A value of `0` means unlimited.
</Note>
)", 0) \
    DECLARE(UInt64, concurrent_threads_soft_limit_num, 0, R"(
The maximum number of query processing threads, excluding threads for retrieving data from remote servers, allowed to run all queries. This is not a hard limit. In case if the limit is reached the query will still get at least one thread to run. Query can upscale to desired number of threads during execution if more threads become available.

<Note>
A value of `0` (default) means unlimited.
</Note>
)", 0) \
    DECLARE(UInt64, concurrent_threads_soft_limit_ratio_to_cores, 2, "Same as [`concurrent_threads_soft_limit_num`](#concurrent_threads_soft_limit_num), but with ratio to cores.", 0) \
    DECLARE(Bool, concurrent_threads_lazy_allocation, true, R"(
Controls how CPU slots are allocated to queries.

When `true` (default), a query starts with one CPU slot and requests additional slots from the scheduler only when its pipeline actually pushes more parallelizable work. This avoids the situation where a query reserves up to `max_threads` slots but only ever uses a fraction of them, starving other concurrent queries. Applies both to concurrency control and to the preemptive CPU scheduler for workloads.

When `false`, the query requests all `max_threads` slots up front at start.
)", 0) \
    DECLARE(String, concurrent_threads_scheduler, "max_min_fair", R"(
The policy on how to perform a scheduling of CPU slots specified by `concurrent_threads_soft_limit_num` and `concurrent_threads_soft_limit_ratio_to_cores`. Algorithm used to govern how limited number of CPU slots are distributed among concurrent queries. Scheduler may be changed at runtime without server restart.

Possible values:

- `round_robin` — Every query with setting `use_concurrency_control` = 1 allocates up to `max_threads` CPU slots. One slot per thread. On contention CPU slot are granted to queries using round-robin. Note that the first slot is granted unconditionally, which could lead to unfairness and increased latency of queries having high `max_threads` in presence of high number of queries with `max_threads` = 1.
- `fair_round_robin` — Every query with setting `use_concurrency_control` = 1 allocates up to `max_threads - 1` CPU slots. Variation of `round_robin` that does not require a CPU slot for the first thread of every query. This way queries having `max_threads` = 1 do not require any slot and could not unfairly allocate all slots. There are no slots granted unconditionally.
- `max_min_fair` — Every query with setting `use_concurrency_control` = 1 allocates up to `max_threads - 1` CPU slots. Similar to `fair_round_robin`, but released slots are always granted to the query with the minimum number of currently allocated slots. This provides better fairness under high oversubscription, where many queries compete for limited CPU slots. Short-running queries are not penalized by long-running queries that have accumulated more slots over time.
)", 0) \
    DECLARE(UInt64, background_pool_size, 16, R"(
Sets the number of threads performing background merges and mutations for tables with MergeTree engines.

<Note>
- This setting could also be applied at server startup from the `default` profile configuration for backward compatibility at the ClickHouse server start.
- You can only increase the number of threads at runtime.
- To lower the number of threads you have to restart the server.
- By adjusting this setting, you manage CPU and disk load.
</Note>

<Danger>
Smaller pool size utilizes less CPU and disk resources, but background processes advance slower which might eventually impact query performance.
</Danger>

Before changing it, please also take a look at related MergeTree settings, such as:
- [`number_of_free_entries_in_pool_to_lower_max_size_of_merge`](/reference/settings/merge-tree-settings/number-of#number_of_free_entries_in_pool_to_lower_max_size_of_merge).
- [`number_of_free_entries_in_pool_to_execute_mutation`](/reference/settings/merge-tree-settings/number-of#number_of_free_entries_in_pool_to_execute_mutation).
- [`number_of_free_entries_in_pool_to_execute_optimize_entire_partition`](/reference/settings/merge-tree-settings/number-of#number_of_free_entries_in_pool_to_execute_optimize_entire_partition)

**Example**

```xml
<background_pool_size>16</background_pool_size>
```
)", 0) \
    DECLARE(Float, background_merges_mutations_concurrency_ratio, 2, R"(
Sets a ratio between the number of threads and the number of background merges and mutations that can be executed concurrently.

For example, if the ratio equals to 2 and [`background_pool_size`](/reference/settings/server-settings/settings/background#background_pool_size) is set to 16 then ClickHouse can execute 32 background merges concurrently. This is possible, because background operations could be suspended and postponed. This is needed to give small merges more execution priority.

<Note>
You can only increase this ratio at runtime. To lower it you have to restart the server.

As with the [`background_pool_size`](/reference/settings/server-settings/settings/background#background_pool_size) setting [`background_merges_mutations_concurrency_ratio`](/reference/settings/server-settings/settings/background-merges#background_merges_mutations_concurrency_ratio) could be applied from the `default` profile for backward compatibility.
</Note>
)", 0) \
    DECLARE(String, background_merges_mutations_scheduling_policy, "round_robin", R"(
The policy on how to perform a scheduling for background merges and mutations. Possible values are: `round_robin` and `shortest_task_first`.

Algorithm used to select next merge or mutation to be executed by background thread pool. Policy may be changed at runtime without server restart.
Could be applied from the `default` profile for backward compatibility.

Possible values:

- `round_robin` — Every concurrent merge and mutation is executed in round-robin order to ensure starvation-free operation. Smaller merges are completed faster than bigger ones just because they have fewer blocks to merge.
- `shortest_task_first` — Always execute smaller merge or mutation. Merges and mutations are assigned priorities based on their resulting size. Merges with smaller sizes are strictly preferred over bigger ones. This policy ensures the fastest possible merge of small parts but can lead to indefinite starvation of big merges in partitions heavily overloaded by `INSERT`s.
)", 0) \
    DECLARE(UInt64, background_move_pool_size, 8, R"(The maximum number of threads that will be used for moving data parts to another disk or volume for *MergeTree-engine tables in a background.)", 0) \
    DECLARE(UInt64, background_fetches_pool_size, 16, R"(The maximum number of threads that will be used for fetching data parts from another replica for [*MergeTree-engine](/reference/engines/table-engines/mergetree-family/index) tables in the background.)", 0) \
    DECLARE(UInt64, background_common_pool_size, 8, R"(The maximum number of threads that will be used for performing a variety of operations (mostly garbage collection) for [*MergeTree-engine](/reference/engines/table-engines/mergetree-family/index) tables in the background.)", 0) \
    DECLARE(UInt64, background_buffer_flush_schedule_pool_size, 16, R"(The maximum number of threads that will be used for performing flush operations for [Buffer-engine tables](/reference/engines/table-engines/special/buffer) in the background.)", 0) \
    DECLARE(UInt64, background_schedule_pool_size, 512, R"(The cap on the number of threads used to execute lightweight periodic operations for replicated tables, Kafka streaming, DNS cache updates, and similar tasks. Threads are spawned lazily on demand up to this cap, so a server with light background load uses far fewer threads than this number.)", 0) \
    DECLARE(UInt64, background_schedule_pool_initial_size, 16, R"(Initial number of worker threads allocated for each background schedule pool. Each pool grows lazily up to its configured cap (`background_schedule_pool_size` and friends) when demand exceeds the current set of workers. Lower values reduce startup overhead and idle thread counts; higher values eliminate first-task scheduling latency on busy servers.)", 0) \
    DECLARE(Float, background_schedule_pool_max_parallel_tasks_per_type_ratio, 0.8f, R"(The maximum ratio of threads in the pool that can execute tasks of the same type simultaneously.)", 0) \
    DECLARE(UInt64, background_message_broker_schedule_pool_size, 16, R"(The maximum number of threads that will be used for executing background operations for message streaming.)", 0) \
    DECLARE(UInt64, background_distributed_schedule_pool_size, 16, R"(The maximum number of threads that will be used for executing distributed sends.)", 0) \
    DECLARE(UInt64, background_streaming_schedule_pool_size, 16, R"(The maximum number of threads that will be used for executing streaming background operations.)", 0) \
    DECLARE(UInt64, tables_loader_foreground_pool_size, 0, R"(
Sets the number of threads performing load jobs in foreground pool. The foreground pool is used for loading table synchronously before server start listening on a port and for loading tables that are waited for. Foreground pool has higher priority than background pool. It means that no job starts in background pool while there are jobs running in foreground pool.

<Note>
A value of `0` means all available CPUs will be used.
</Note>
)", 0) \
    DECLARE(UInt64, tables_loader_background_pool_size, 0, R"(
Sets the number of threads performing asynchronous load jobs in background pool. The background pool is used for loading tables asynchronously after server start in case there are no queries waiting for the table. It could be beneficial to keep low number of threads in background pool if there are a lot of tables. It will reserve CPU resources for concurrent query execution.

<Note>
A value of `0` means all available CPUs will be used.
</Note>
)", 0) \
    DECLARE(Bool, async_load_databases, true, R"(
Asynchronous loading of databases and tables.

- If `true` all non-system databases with `Ordinary`, `Atomic` and `Replicated` engine will be loaded asynchronously after the ClickHouse server start up. See `system.asynchronous_loader` table, `tables_loader_background_pool_size` and `tables_loader_foreground_pool_size` server settings. Any query that tries to access a table, that is not yet loaded, will wait for exactly this table to be started up. If load job fails, query will rethrow an error (instead of shutting down the whole server in case of `async_load_databases = false`). The table that is waited for by at least one query will be loaded with higher priority. DDL queries on a database will wait for exactly that database to be started up. Also consider setting a limit `max_waiting_queries` for the total number of waiting queries.
- If `false`, all databases are loaded when the server starts.

**Example**

```xml
<async_load_databases>true</async_load_databases>
```
)", 0) \
    DECLARE(Bool, async_load_system_database, false, R"(
Asynchronous loading of system tables. Helpful if there is a high amount of log tables and parts in the `system` database. Independent of the `async_load_databases` setting.

- If set to `true`, all system databases with `Ordinary`, `Atomic`, and `Replicated` engines will be loaded asynchronously after the ClickHouse server starts. See `system.asynchronous_loader` table, `tables_loader_background_pool_size` and `tables_loader_foreground_pool_size` server settings. Any query that tries to access a system table, that is not yet loaded, will wait for exactly this table to be started up. The table that is waited for by at least one query will be loaded with higher priority. Also consider setting the `max_waiting_queries` setting to limit the total number of waiting queries.
- If set to `false`, system database loads before server start.

**Example**

```xml
<async_load_system_database>true</async_load_system_database>
```
)", 0) \
    DECLARE(Bool, display_secrets_in_show_and_select, false, R"(
Enables or disables showing secrets in `SHOW` and `SELECT` queries for tables, databases, table functions, and dictionaries.

User wishing to see secrets must also have
[`format_display_secrets_in_show_and_select` format setting](/reference/settings/formats/format#format_display_secrets_in_show_and_select)
turned on and a
[`displaySecretsInShowAndSelect`](/reference/statements/grant#displaysecretsinshowandselect) privilege.

Possible values:

- `0` — Disabled.
- `1` — Enabled.
)", 0) \
    DECLARE(Seconds, http_shutdown_poll_interval, 1, R"(
How often, in seconds, an idle HTTP connection checks whether the server is shutting down
while waiting for the first or next request. Smaller intervals let the server stop sooner
at the cost of more frequent wakeups. This does not change the request or keep-alive timeout.

Set to `0` to disable periodic checks and wait for socket activity or the full timeout.
)", 0) \
    DECLARE(Seconds, keep_alive_timeout, DEFAULT_HTTP_KEEP_ALIVE_TIMEOUT, R"(
The number of seconds that ClickHouse waits for incoming requests for HTTP protocol before closing the connection.

**Example**

```xml
<keep_alive_timeout>30</keep_alive_timeout>
```
)", 0) \
    DECLARE(UInt64, max_http_index_page_size, 10 * 1024 * 1024, R"(
Maximum size of an HTTP index page response used for directory listing over HTTP.
If the response exceeds this limit, the query fails with an error.

Default: `10485760` (10 MiB).
)", 0) \
    DECLARE(Bool, http_allow_path_requests, true, R"(
Allow the HTTP interface to route path-style requests (such as `/my_db/my_table.csv`) to the query handler.

This flag gates the routing decision only, which is made before the request is authenticated, so it cannot depend on a per-user setting. After routing, the per-user settings [`http_allow_database_as_path`](/reference/settings/session-settings#http_allow_database_as_path), [`http_allow_table_as_file`](/reference/settings/session-settings#http_allow_table_as_file), and [`http_allow_filters_as_path`](/reference/settings/session-settings#http_allow_filters_as_path) control whether the routed path is actually interpreted for the authenticated user. When this flag is off, unknown paths return a plain `404`.

Enabled by default. Set it to `0` to restore the previous behavior, in which every path that is not a configured handler returns `404`.

**Example**

```xml
<http_allow_path_requests>0</http_allow_path_requests>
```
)", 0) \
    DECLARE(UInt64, max_keep_alive_requests, 10000, R"(
Maximal number of requests through a single keep-alive connection until it will be closed by ClickHouse server.

**Example**

```xml
<max_keep_alive_requests>10</max_keep_alive_requests>
```
)", 0) \
    DECLARE(Seconds, replicated_fetches_http_connection_timeout, 0, R"(HTTP connection timeout for part fetch requests. Inherited from default profile `http_connection_timeout` if not set explicitly.)", 0) \
    DECLARE(Seconds, replicated_fetches_http_send_timeout, 0, R"(HTTP send timeout for part fetch requests. Inherited from default profile `http_send_timeout` if not set explicitly.)", 0) \
    DECLARE(Seconds, replicated_fetches_http_receive_timeout, 0, R"(HTTP receive timeout for fetch part requests. Inherited from default profile `http_receive_timeout` if not set explicitly.)", 0) \
    DECLARE(UInt64, total_memory_profiler_step, 0, R"(Whenever server memory usage becomes larger than every next step in number of bytes the memory profiler will collect the allocating stack trace. Zero means disabled memory profiler. Values lower than a few megabytes will slow down server.)", 0) \
    DECLARE(Double, total_memory_tracker_sample_probability, 0, R"(
Allows to collect random allocations and de-allocations and writes them in the [system.trace_log](/reference/system-tables/trace_log) system table with `trace_type` equal to a `MemorySample` with the specified probability. The probability is for every allocation or deallocations, regardless of the size of the allocation. Note that sampling happens only when the amount of untracked memory exceeds the untracked memory limit (default value is `4` MiB). It can be lowered if [total_memory_profiler_step](/reference/settings/server-settings/settings/total-memory#total_memory_profiler_step) is lowered. You can set `total_memory_profiler_step` equal to `1` for extra fine-grained sampling.

Possible values:

- Positive double.
- `0` — Writing of random allocations and de-allocations in the `system.trace_log` system table is disabled.
)", 0) \
    DECLARE(UInt64, total_memory_profiler_sample_min_allocation_size, 0, R"(Collect random allocations of size greater or equal than specified value with probability equal to `total_memory_profiler_sample_probability`. 0 means disabled. You may want to set 'max_untracked_memory' to 0 to make this threshold to work as expected.)", 0) \
    DECLARE(UInt64, total_memory_profiler_sample_max_allocation_size, 0, R"(Collect random allocations of size less or equal than specified value with probability equal to `total_memory_profiler_sample_probability`. 0 means disabled. You may want to set 'max_untracked_memory' to 0 to make this threshold to work as expected.)", 0) \
    DECLARE(Bool, collect_connection_metrics, false, R"(Enables the collection of connections for the `system.connections` table. This table shows the connections of the native TCP and HTTP query interfaces. It does not show connections of MySQL, PostgreSQL, gRPC, or other protocols.

When you set this setting to `true`, the server keeps a list of connections in memory:
- The server adds a native TCP connection to the list after authentication.
- The server adds an HTTP connection to the list when the connection gets its first query.
- The server removes a connection from the list when the connection closes. Between the requests, an HTTP keep-alive connection has the status `idle`.

Each connection and each query has a small synchronization cost. Thus, the default value is `false`.

A user without the `SHOW CONNECTIONS` privilege sees only the connections of this user.

You can change this setting without a restart. When you change it to `false`, `system.connections` becomes empty and the server stops the registration of new connections. When you change it to `true`, an open connection shows in `system.connections` on its next query.

Example configuration:

```xml
<collect_connection_metrics>true</collect_connection_metrics>
```

See also: `system.connections`, `system.processes`.)", 0) \
    DECLARE(Bool, user_profile_events_per_cpu, true, R"(Shard per-user `ProfileEvents` counters per CPU to avoid cross-CPU cache-line contention under high thread counts. Each user pays `getNumCPUs() * num_events * sizeof(atomic)` of memory (hundreds of KiB on machines with many cores). Disable to fall back to a single shared atomic per event per user, trading throughput for memory.)", 0) \
    DECLARE(Bool, validate_tcp_client_information, false, R"(Enabled validation of the client information in a query packet against the one from the connection handshake. The setting is deprecated and has no effect: the validation was removed, because it did not apply to secondary queries, and the query kind is reported by the client.)", SettingsTierType::OBSOLETE) \
    DECLARE(Bool, storage_metadata_write_full_object_key, true, R"(Write disk metadata files with VERSION_FULL_OBJECT_KEY format. This is enabled by default. The setting is deprecated.)", SettingsTierType::OBSOLETE) \
    DECLARE(Bool, disk_transaction_wait_for_blob_removal, true, R"(Former default value for the per-disk `wait_for_blob_removal` setting. The setting is deprecated and has no effect: disk transactions do not wait for background blob removal, and the queue of blobs pending removal is persisted by the `persistent_removal_log` disk setting instead.)", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, max_materialized_views_count_for_table, 0, R"(
A limit on the number of materialized views attached to a table.

<Note>
Only directly dependent views are considered here, and the creation of one view on top of another view is not considered.
</Note>
)", 0) \
    DECLARE(UInt32, max_database_replicated_create_table_thread_pool_size, 1, R"(The number of threads to create tables during replica recovery in DatabaseReplicated. Zero means number of threads equal number of cores.)", 0) \
    DECLARE(Bool, database_replicated_allow_detach_permanently, true, R"(Allow detaching tables permanently in Replicated databases)", 0) \
    DECLARE(Bool, database_replicated_drop_broken_tables, false, R"(Drop unexpected tables from Replicated databases instead of moving them to a separate local database)", 0) \
    DECLARE(Bool, distributed_ddl_use_initial_user_and_roles, false, R"(If enabled, ON CLUSTER queries will preserve and use the initiator's user and roles for execution on remote shards. This ensures consistent access control across the cluster but requires that the user and roles exist on all nodes. Since version 27.1, this does not depend on `distributed_ddl_entry_format_version`, and the replicas of a `Replicated` database also execute the queries as the user who submitted them. The user and its roles must exist on every replica. A user whose name contains a tab or a line feed cannot run such queries.)", 0) \
    DECLARE(String, default_replica_path, "/clickhouse/tables/{uuid}/{shard}", R"(
The path to the table in ZooKeeper.

**Example**

```xml
<default_replica_path>/clickhouse/tables/{uuid}/{shard}</default_replica_path>
```
)", 0) \
    DECLARE(String, default_replica_name, "{replica}", R"(
The replica name in ZooKeeper.

**Example**

```xml
<default_replica_name>{replica}</default_replica_name>
```
)", 0) \
    DECLARE(UInt64, disk_connections_soft_limit, 5000, R"(Connections above this limit have significantly shorter time to live. While the number of connections in the group, in use and idle together, is at or above this limit, reads from S3 disks stop keeping a connection open between buffer fills: each fill is a separate request whose connection returns to the pool as soon as the fill completes. This bounds the connections held by readers that keep many streams open at once, such as merges of parts with a `JSON` column, at the cost of one request per fill. The limit applies to the disks connections.)", 0) \
    DECLARE(UInt64, disk_connections_warn_limit, 8000, R"(Warning massages are written to the logs if number of in-use connections are higher than this limit. The limit applies to the disks connections.)", 0) \
    DECLARE(UInt64, disk_connections_store_limit, 10000, R"(The maximum number of idle connections kept in the pool for reuse. Once this many connections are stored, further connections are reset after use instead of being kept. The limit does not bound the connections in use. Set to 0 to turn connection cache off. The limit applies to the disks connections.)", 0) \
    DECLARE(UInt64, disk_connections_hard_limit, 200000, R"(Exception is thrown at a creation attempt when this limit is reached. Set to 0 to turn off hard limitation. The limit applies to the disks connections.)", 0) \
    DECLARE(UInt64, storage_connections_soft_limit, 100, R"(Connections above this limit have significantly shorter time to live. The limit applies to the storages connections.)", 0) \
    DECLARE(UInt64, storage_connections_warn_limit, 500, R"(Warning massages are written to the logs if number of in-use connections are higher than this limit. The limit applies to the storages connections.)", 0) \
    DECLARE(UInt64, storage_connections_store_limit, 1000, R"(The maximum number of idle connections kept in the pool for reuse. Once this many connections are stored, further connections are reset after use instead of being kept. The limit does not bound the connections in use. Set to 0 to turn connection cache off. The limit applies to the storages connections.)", 0) \
    DECLARE(UInt64, storage_connections_hard_limit, 200000, R"(Exception is thrown at a creation attempt when this limit is reached. Set to 0 to turn off hard limitation. The limit applies to the storages connections.)", 0) \
    DECLARE(UInt64, http_connections_soft_limit, 100, R"(Connections above this limit have significantly shorter time to live. The limit applies to the http connections which do not belong to any disk or storage.)", 0) \
    DECLARE(UInt64, http_connections_warn_limit, 500, R"(Warning massages are written to the logs if number of in-use connections are higher than this limit. The limit applies to the http connections which do not belong to any disk or storage.)", 0) \
    DECLARE(UInt64, http_connections_store_limit, 1000, R"(The maximum number of idle connections kept in the pool for reuse. Once this many connections are stored, further connections are reset after use instead of being kept. The limit does not bound the connections in use. Set to 0 to turn connection cache off. The limit applies to the http connections which do not belong to any disk or storage.)", 0) \
    DECLARE(UInt64, http_connections_hard_limit, 200000, R"(Exception is thrown at a creation attempt when this limit is reached. Set to 0 to turn off hard limitation. The limit applies to the http connections which do not belong to any disk or storage.)", 0) \
    DECLARE(UInt64, amber_connections_soft_limit, 5000, R"(Connections above this limit have significantly shorter time to live. The limit applies to the Amber connections.)", 0) \
    DECLARE(UInt64, amber_connections_warn_limit, 8000, R"(Warning massages are written to the logs if number of in-use connections are higher than this limit. The limit applies to the Amber connections.)", 0) \
    DECLARE(UInt64, amber_connections_store_limit, 10000, R"(The maximum number of idle connections kept in the pool for reuse. Once this many connections are stored, further connections are reset after use instead of being kept. The limit does not bound the connections in use. Set to 0 to turn connection cache off. The limit applies to the Amber connections.)", 0) \
    DECLARE(UInt64, amber_connections_hard_limit, 200000, R"(Exception is thrown at a creation attempt when this limit is reached. Set to 0 to turn off hard limitation. The limit applies to the Amber connections.)", 0) \
    DECLARE(UInt64, disk_connections_rcvbuf, 204800, R"(The size of the SO_RCVBUF option for disk (S3, Azure, GCS) connections. Defaults to 204800 (200 KB): object storage is reached intra-region where the bandwidth-delay product is well below 100 KB, so a small cap delivers full throughput while avoiding the multi-MiB per-socket buffers kernel autotuning would otherwise allocate. Set to 0 to use kernel TCP autotuning for the receive buffer instead. Note: changing this setting back to 0 restores autotuning only for newly created connections; existing pooled connections retain fixed buffer sizes until they are recreated.)", 0) \
    DECLARE(UInt64, disk_connections_sndbuf, 0, R"(The size of the SO_SNDBUF option for disk (S3, Azure, GCS) connections. If set to a value greater than 0, overrides the kernel TCP autotuning for the send buffer. 0 = kernel default (autotuning). Note: changing this setting back to 0 restores autotuning only for newly created connections; existing pooled connections retain fixed buffer sizes until they are recreated.)", 0) \
    DECLARE(UInt64, storage_connections_rcvbuf, 0, R"(The size of the SO_RCVBUF option for storage connections (replication, distributed queries). If set to a value greater than 0, overrides the kernel TCP autotuning for the receive buffer. 0 = kernel default (autotuning). Note: changing this setting back to 0 restores autotuning only for newly created connections; existing pooled connections retain fixed buffer sizes until they are recreated.)", 0) \
    DECLARE(UInt64, storage_connections_sndbuf, 0, R"(The size of the SO_SNDBUF option for storage connections (replication, distributed queries). If set to a value greater than 0, overrides the kernel TCP autotuning for the send buffer. 0 = kernel default (autotuning). Note: changing this setting back to 0 restores autotuning only for newly created connections; existing pooled connections retain fixed buffer sizes until they are recreated.)", 0) \
    DECLARE(UInt64, http_connections_rcvbuf, 0, R"(The size of the SO_RCVBUF option for general HTTP connections. If set to a value greater than 0, overrides the kernel TCP autotuning for the receive buffer. 0 = kernel default (autotuning). Note: changing this setting back to 0 restores autotuning only for newly created connections; existing pooled connections retain fixed buffer sizes until they are recreated.)", 0) \
    DECLARE(UInt64, http_connections_sndbuf, 0, R"(The size of the SO_SNDBUF option for general HTTP connections. If set to a value greater than 0, overrides the kernel TCP autotuning for the send buffer. 0 = kernel default (autotuning). Note: changing this setting back to 0 restores autotuning only for newly created connections; existing pooled connections retain fixed buffer sizes until they are recreated.)", 0) \
    DECLARE(UInt64, amber_connections_rcvbuf, 204800, R"(The size of the SO_RCVBUF option for Amber connections. Defaults to 204800 (200 KB): object storage is reached intra-region where the bandwidth-delay product is well below 100 KB, so a small cap delivers full throughput while avoiding the multi-MiB per-socket buffers kernel autotuning would otherwise allocate. Set to 0 to use kernel TCP autotuning for the receive buffer instead. Note: changing this setting back to 0 restores autotuning only for newly created connections; existing pooled connections retain fixed buffer sizes until they are recreated.)", 0) \
    DECLARE(UInt64, amber_connections_sndbuf, 0, R"(The size of the SO_SNDBUF option for Amber connections. If set to a value greater than 0, overrides the kernel TCP autotuning for the send buffer. 0 = kernel default (autotuning). Note: changing this setting back to 0 restores autotuning only for newly created connections; existing pooled connections retain fixed buffer sizes until they are recreated.)", 0) \
    DECLARE(UInt64, streaming_exchange_sndbuf, 0, R"(The size of the SO_SNDBUF option for streaming exchange sockets of multi-stage distributed queries. 0 = kernel default (TCP autotuning). A value greater than 0 caps the per-socket send buffer (clamped by net.core.wmem_max), at the cost of capping the stream at sndbuf/RTT on high-RTT links. Read per connection, so a config reload applies to new connections only.)", 0) \
    DECLARE(UInt64, streaming_exchange_rcvbuf, 0, R"(The size of the SO_RCVBUF option for streaming exchange sockets of multi-stage distributed queries. 0 = kernel default (TCP autotuning). A value greater than 0 caps the per-socket receive buffer (clamped by net.core.rmem_max). Read per connection, so a config reload applies to new connections only.)", 0) \
    DECLARE(UInt64, distributed_query_temporary_files_remover_threads, 2, R"(The maximum number of background threads that remove the temporary files of multi-stage distributed queries. The threads are taken from the global thread pool only while there are files to remove. With 0, a query removes its temporary files before it sends the end of the result to the client.)", 0) \
    DECLARE(UInt64, distributed_query_temporary_files_remover_max_pending_files, 100000, R"(The largest number of temporary files of multi-stage distributed queries that wait for removal in background threads. When more files wait, a query removes its temporary files itself before it sends the end of the result to the client.)", 0) \
    DECLARE(UInt64, global_profiler_real_time_period_ns, default_global_profiler_period_ns, R"(Period for real clock timer of global profiler (in nanoseconds). Set 0 value to turn off the real clock global profiler. Recommended value is at least 10000000 (100 times a second) for single queries or 1000000000 (once a second) for cluster-wide profiling. Defaults to 0 in MemorySanitizer builds, where the sampling profiler is disabled.)", 0) \
    DECLARE(UInt64, global_profiler_cpu_time_period_ns, default_global_profiler_period_ns, R"(Period for CPU clock timer of global profiler (in nanoseconds). Set 0 value to turn off the CPU clock global profiler. Recommended value is at least 10000000 (100 times a second) for single queries or 1000000000 (once a second) for cluster-wide profiling. Defaults to 0 in MemorySanitizer builds, where the sampling profiler is disabled.)", 0) \
    DECLARE(Bool, enable_azure_sdk_logging, false, R"(Enables logging from Azure sdk)", 0) \
    DECLARE(Bool, s3queue_disable_streaming, false, "Disable streaming in S3Queue even if the table is created and there are attached materialized views", 0) \
    DECLARE(Bool, message_queue_disable_insertion, false, "Disable insertion from message queue engines (Kafka, RabbitMQ, NATS, Pulsar) into attached materialized views", 0) \
    DECLARE(UInt64, stream_kafka_locks_refresh_polls, 15, "Number of polls after which a Kafka consumer with offsets in Keeper re-checks which partitions it owns", 0) \
    DECLARE(UInt64, max_entries_for_hash_table_stats, 10'000, R"(How many entries hash table statistics collected during aggregation is allowed to have)", 0) \
    DECLARE(String, merge_workload, "default", R"(
Used to regulate how resources are utilized and shared between merges and other workloads. Specified value is used as `workload` setting value for all background merges. Can be overridden by a merge tree setting.

**See Also**
- [Workload Scheduling](/concepts/features/configuration/server-config/workload-scheduling)
)", 0) \
    DECLARE(String, mutation_workload, "default", R"(
Used to regulate how resources are utilized and shared between mutations and other workloads. Specified value is used as `workload` setting value for all background mutations. Can be overridden by a merge tree setting.

**See Also**
- [Workload Scheduling](/concepts/features/configuration/server-config/workload-scheduling)
)", 0) \
    DECLARE(Bool, throw_on_unknown_workload, false, R"(
Defines behaviour on access to unknown WORKLOAD with query setting 'workload'.

- If `true`, RESOURCE_ACCESS_DENIED exception is thrown from a query that is trying to access unknown workload. Useful to enforce resource scheduling for all queries after WORKLOAD hierarchy is established and contains WORKLOAD default.
- If `false` (default), unlimited access w/o resource scheduling is provided to a query with 'workload' setting pointing to unknown WORKLOAD. This is important during setting up hierarchy of WORKLOAD, before WORKLOAD default is added.

**Example**

```xml
<throw_on_unknown_workload>true</throw_on_unknown_workload>
```

**See Also**
- [Workload Scheduling](/concepts/features/configuration/server-config/workload-scheduling)
)", 0) \
    DECLARE(Bool, workloads_respect_server_cpu_limit, false, R"(
When enabled, the server-wide CPU concurrency limit is applied through the workload scheduler. A CPU resource `__server_cpu__` (for `MASTER THREAD` and `WORKER THREAD`) is created implicitly if no resource is defined for either role, and the `max_concurrent_threads` of the root workload (the workload with an empty name) is derived from `concurrent_threads_soft_limit_num` and `concurrent_threads_soft_limit_ratio_to_cores`, so every workload shares one CPU-slot budget taken from those settings. CPU scheduling then goes through the workload scheduler instead of the built-in concurrency control.

Enable `implicit_default_workload` together with this setting (or define a `default` workload). Only queries classified into a workload are limited by this budget. Without a `default` workload, a query using the default `workload` setting value is not CPU-limited at all: the built-in concurrency control (`concurrent_threads_soft_limit_num`) no longer applies to it either. With `throw_on_unknown_workload = 1`, such queries fail instead. Merges and mutations do not take CPU slots, so this budget does not limit them.

Changeable at runtime. Disabled by default.

**Example**

```xml
<workloads_respect_server_cpu_limit>true</workloads_respect_server_cpu_limit>
```

**See Also**
- [Workload Scheduling](/concepts/features/configuration/server-config/workload-scheduling)
)", 0) \
    DECLARE(Bool, workloads_respect_server_memory_limit, false, R"(
When enabled, the server-wide memory limit is applied through the workload scheduler as a memory-reservation budget. A `MEMORY RESERVATION` resource `__server_memory__` is created implicitly if none is defined, and the `max_memory` of the root workload (the workload with an empty name) is derived from `max_server_memory_usage` (and its RAM ratio), so every workload shares one memory-reservation budget taken from that setting. This is a reservation-admission budget and does not replace the process-wide memory limit, which continues to apply. The budget is taken from the configured `max_server_memory_usage` when the configuration is loaded or reloaded; it does not follow runtime adjustments of the process-wide limit made by `memory_worker_dynamic_hard_limit`, so between reloads it may be larger than the limit in effect. The root workload also gets a spill threshold from `workloads_server_memory_to_spill_ratio`.

Enable `implicit_default_workload` together with this setting (or define a `default` workload). Only queries classified into a workload reserve from this budget: without a `default` workload, a query using the default `workload` setting value does not reserve from it, and with `throw_on_unknown_workload = 1` such a query fails instead. Background merges and mutations, `BACKUP` and `RESTORE` never reserve memory from workloads, so their memory is not part of this budget in any case.

Changeable at runtime. Disabled by default.

**Example**

```xml
<workloads_respect_server_memory_limit>true</workloads_respect_server_memory_limit>
```

**See Also**
- [Workload Scheduling](/concepts/features/configuration/server-config/workload-scheduling)
)", 0) \
    DECLARE(Double, workloads_server_memory_to_spill_ratio, 0.8, R"(
The fraction of the server-wide memory-reservation budget (see `workloads_respect_server_memory_limit`) above which queries are asked to spill reclaimable memory to disk. It is applied as `max_memory_to_spill_ratio` of the root workload (the workload with an empty name), so it covers the memory reserved by all workloads together. Workloads can still define their own `max_memory_before_spill` or `max_memory_to_spill_ratio`. Must be in the range [0, 1]; `0` disables it. Has no effect unless `workloads_respect_server_memory_limit` is enabled and the server memory limit is finite.

Changeable at runtime. Default 0.8.

**Example**

```xml
<workloads_server_memory_to_spill_ratio>0.7</workloads_server_memory_to_spill_ratio>
```

**See Also**
- [Workload Scheduling](/concepts/features/configuration/server-config/workload-scheduling)
)", 0) \
    DECLARE(Bool, implicit_default_workload, false, R"(
When enabled, a `default` workload is created implicitly if one is not defined explicitly, so that queries using the default `workload` setting are scheduled. The implicit `default` workload cannot be a parent of other workloads; create `default` explicitly for that. Enable it together with `workloads_respect_server_cpu_limit` and `workloads_respect_server_memory_limit`: it brings those queries under the server-wide budgets. Changeable at runtime. Disabled by default.

**Example**

```xml
<implicit_default_workload>true</implicit_default_workload>
```

**See Also**
- [Workload Scheduling](/concepts/features/configuration/server-config/workload-scheduling)
)", 0) \
    DECLARE(Bool, query_slot_admission_uses_priority, true, R"(
Defines which workload setting orders the admission of waiting queries between sibling workloads for the `QUERY` resource.

- If `true` (default), queries are admitted according to the `priority` workload setting. This is the compatibility mode that keeps the behavior of previous versions.
- If `false`, queries are admitted according to the `precedence` workload setting, the same way as memory reservations. Query slots are never evicted, so `precedence` only affects the order of admission.

The default is going to change to `false` in a future release. The setting is applied on server startup.

**Example**

```xml
<query_slot_admission_uses_priority>false</query_slot_admission_uses_priority>
```

**See Also**
- [Workload Scheduling](/concepts/features/configuration/server-config/workload-scheduling)
)", 0) \
    DECLARE(Bool, cpu_slot_preemption, true, R"(The setting is deprecated and has no effect: workload scheduling of CPU resources is always preemptive.)", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, cpu_slot_quantum_ns, 10000000, R"(
It defines how many CPU nanoseconds a thread is allowed to consume after acquired a CPU slot and before it should request another CPU slot. Makes sense only if CPU resource is defined for MASTER THREAD or WORKER THREAD.

**Example**

```xml
<cpu_slot_quantum_ns>10000000</cpu_slot_quantum_ns>
```

**See Also**
- [Workload Scheduling](/concepts/features/configuration/server-config/workload-scheduling)
)", 0) \
    DECLARE(Bool, cpu_slot_parking, true, R"(
Defines whether a query thread releases (parks) its CPU slot while it is blocked on a non-CPU wait, such as some I/O operations or idling with no task available. A parked thread does not count against the CPU concurrency limit, so another thread can use the otherwise-idle CPU; the slot is re-acquired when the wait ends. Applies only when a single CPU resource defines both MASTER THREAD and WORKER THREAD; in other configurations it has no effect. Can be changed without a server restart.

**Example**

```xml
<cpu_slot_parking>true</cpu_slot_parking>
```

**See Also**
- [Workload Scheduling](/concepts/features/configuration/server-config/workload-scheduling)
)", 0) \
    DECLARE(UInt64, cpu_slot_preemption_timeout_ms, 1000, R"(
It defines how many milliseconds could a worker thread wait during preemption, i.e. while waiting for another CPU slot to be granted. After this timeout, if thread was unable to acquire a new CPU slot it will exit and the query is scaled down to a lower number of concurrently executing threads dynamically. Note that master thread never downscaled, but could be preempted indefinitely. Makes sense only when CPU resource is defined for WORKER THREAD.

**Example**

```xml
<cpu_slot_preemption_timeout_ms>1000</cpu_slot_preemption_timeout_ms>
```

**See Also**
- [Workload Scheduling](/concepts/features/configuration/server-config/workload-scheduling)
)", 0) \
    DECLARE(String, series_keeper_path, "/clickhouse/series", R"(
Path in Keeper with auto-incremental numbers, generated by the `generateSerialID` function. Each series will be a node under this path.
)", 0) \
    DECLARE(String, users_to_ignore_early_memory_limit_check, "", R"(
Comma-separated list of users to ignore an early memory limit check. If user is not in this list, a query will be rejected if the total memory usage exceeds the limit.
)", 0) \
    DECLARE(String, public_macros, "replica,shard,cluster", R"(
Comma-separated list of the [macros](/reference/settings/server-settings/settings/other#macros) that every user can read with the function [`getMacro`](/reference/functions/regular-functions/other-functions#getMacro) and in the table [`system.macros`](/reference/system-tables/macros), without the `SELECT` grant on `system.macros`. The other macros require that grant. An empty value makes every macro require it.
)", 0) \
    DECLARE(Bool, prepare_system_log_tables_on_startup, false, R"(
If true, ClickHouse creates all configured `system.*_log` tables before the startup. It can be helpful if some startup scripts depend on these tables.
)", 0) \
    DECLARE(Bool, use_shared_merge_tree_log_pipeline, false, R"(
Only available on ClickHouse Cloud. When enabled, the system logs are written through a `SharedMergeTree` pipeline
and the `system` database becomes a Shared database, so every replica sees the same log tables.

Each flush of a log writes a `Native` file with the `s3` (or `azureBlobStorage`) table function into the folder of the
log's generation, the hash of its columns and keys. Per generation the pipeline keeps the queue `system._<log>_s3queue_<hash>`
reading that folder, the materialized view `system._<log>_mv_<hash>` and the `SharedMergeTree` table `system.<log>_<hash>`.
`system.all_<log>` is a `Merge` table over the generations with the rows of all replicas, and `system.<log>` is a view of it
with the rows of the replica that is queried. A new schema creates a new generation; settings, TTL and indices
come from the `smt_settings`, `smt_ttl` and `smt_indices` keys of the log's configuration and are changed in place.
The objects are created on the first flush of a log, or at startup with `prepare_system_log_tables_on_startup`.
The sorting key of a table is the key of the log with `hostname` in front, so that the rows of a replica are read by the key.
The `smt_order_by` and `smt_partition_by` keys of the log's configuration replace the keys of the table.

The local `system` database is renamed to `system_local` while the setting is enabled. Requires `shared_database_catalog`
and `<shared_log_pipeline><endpoint>` in the server configuration.
See also: `shared_log_pipeline.enable_sync_flush`, `shared_log_pipeline.flush_timeout_seconds`.
)", EXPERIMENTAL) \
    DECLARE(UInt64, config_reload_interval_ms, 2000, R"(
How often clickhouse will reload config and check for new changes
)", 0) \
    DECLARE(UInt64, memory_worker_period_ms, 0, R"(
Tick period of background memory worker which corrects memory tracker memory usages and cleans up unused pages during higher memory usage. If set to 0, default value will be used depending on the memory usage source
)", 0) \
    DECLARE(Double, memory_worker_purge_dirty_pages_threshold_ratio, 0.2, R"(
The threshold ratio for jemalloc dirty pages relative to the memory available to ClickHouse server. When dirty pages size exceeds this ratio, the background memory worker forces purging of dirty pages. If set to 0, forced purging based on dirty pages ratio is disabled.
)", 0) \
    DECLARE(Double, memory_worker_purge_total_memory_threshold_ratio, 0.9, R"(
The threshold ratio for purging jemalloc relative to the memory available to ClickHouse server. When total memory usage exceeds this ratio, the background memory worker forces purging of dirty pages. If set to 0, forced purging based on total memory is disabled.
)", 0) \
    DECLARE(UInt64, memory_worker_decay_adjustment_period_ms, 5000, R"(
Duration in milliseconds that memory pressure must persist before dynamically adjusting jemalloc's `dirty_decay_ms`. When memory usage remains above the purge threshold for this period, automatic dirty page decay is disabled (`dirty_decay_ms=0`) to aggressively reclaim memory. When usage stays below the threshold for this period, the default decay behavior is restored. Set to 0 to disable dynamic adjustment and use jemalloc's default decay settings.
)", 0) \
    DECLARE(Bool, memory_worker_correct_memory_tracker, 1, R"(
Whether the background memory worker corrects the global memory tracker, on every tick, from an external measurement of the memory the process really uses: the cgroup memory usage when cgroups are available (see `memory_worker_use_cgroup`), otherwise jemalloc's `stats.resident`. The tracker is set to the maximum of this measurement and jemalloc's `stats.allocated`, so that memory which is allocated but not touched yet, and therefore not resident, stays accounted, and concurrent queries cannot be admitted past `max_server_memory_usage` before their pages are touched.

The global memory tracker is a counter: allocations add to it and deallocations subtract from it. Any accounting asymmetry stays in it for the lifetime of the process, because nothing else lowers it, and an upward drift is never worked off — the memory it describes has already been freed. Once the drift alone exceeds `max_server_memory_usage`, every allocation fails, down to the zero-byte check at the start of a connection, and the server rejects all queries while using a fraction of its limit. Correcting from a measurement bounds the lifetime of such a drift to one tick of the worker (`memory_worker_period_ms`, by default 50 ms when reading from cgroups and 100 ms when reading from jemalloc).

The correction does not hide the drift. `MemoryTrackingUncorrected` keeps the value the tracker would have had with no corrections applied (a snapshot of the plain counter, refreshed on every tick of the worker), so `MemoryTrackingUncorrected - MemoryTracking` is the drift accumulated so far.

Setting this to `0` restores the behavior of previous versions: the tracker is corrected only on the first tick of the worker and whenever it goes negative. These one-shot corrections set the tracker to the amount of live allocations (jemalloc's `stats.allocated`, or the sanitizer allocator bytes in sanitizer builds), not to the external measurement. Builds without jemalloc and without a sanitizer (e.g. built with `ENABLE_JEMALLOC=0`, or for LoongArch) have no counter of live allocations, so there the tracker is not corrected on the first tick, and a negative tracker is reset to zero.
)", 0) \
    DECLARE(Bool, memory_worker_use_cgroup, true, "Use current cgroup memory usage information to correct memory tracking.", 0) \
    DECLARE(Double, memory_worker_rss_speculative_reserve_ratio, getDefaultMemoryWorkerRssSpeculativeReserveRatio(), R"(
On each `MemoryWorker` tick, reserve an additional
`ratio * min(resident - previous_resident, resident - tracked)` on top of
the observed RSS, on the assumption that the next tick may grow by the same
amount as the last one (`resident - previous_resident` is the RSS growth
over the last tick). The growth is capped by `resident - tracked`, the part
of RSS not visible to the global memory tracker, because growth that is
already tracked is handled by the ordinary hard-limit check. The reservation
is applied to the `rss` counter that the global hard-limit check consults
via `MemoryTracker::allocImpl`, so when the extrapolated value crosses
`max_server_memory_usage`, subsequent allocations throw
`MEMORY_LIMIT_EXCEEDED` before the kernel OOM-killer fires. A value of `0`
disables speculation (falling back to `rss = resident`); the default `1`
reserves one full growth delta of headroom for the next interval. Under
sanitizers (`ASan`, `UBSan`, `MSan`, `TSan`) the default is `0`, because the
`resident - tracked` gap is dominated by sanitizer shadow / runtime overhead
rather than tracker bookkeeping lag.
)", 0) \
    DECLARE(Bool, memory_worker_dynamic_hard_limit, true, R"(
Whether the background memory worker periodically recomputes the server's hard memory limit at runtime as `(resident memory + system available memory) * max_server_memory_usage_to_ram_ratio`, so the server leaves headroom for other processes running on the same host.

When disabled, `max_server_memory_usage_to_ram_ratio` only caps the hard memory limit statically, at startup and on configuration reload, as in previous versions.

Has no effect when `max_server_memory_usage_to_ram_ratio` is `0`.
)", 0) \
    DECLARE(Bool, disable_insertion_and_mutation, false, R"(
Disables `INSERT`, `ALTER`, and `DELETE` queries so read-only replicas do not create data parts, mutations, or merge work that affects read performance.

Writes to external storage through engines such as `S3`, `DataLake`, `MySQL`, `PostgreSQL`, and `Kafka` remain allowed. Background streaming from `Kafka`, `RabbitMQ`, `NATS`, and `S3Queue` tables into attached materialized views is disabled because it produces `MergeTree` parts and merge work on this replica.
)", 0) \
    DECLARE(UInt64, parts_kill_delay_period, 30, R"(
Period to completely remove parts for SharedMergeTree. Only available in ClickHouse Cloud
)", 0) \
    DECLARE(UInt64, parts_kill_delay_period_random_add, 10, R"(
Add uniformly distributed value from 0 to x seconds to kill_delay_period to avoid thundering herd effect and subsequent DoS of ZooKeeper in case of very large number of tables. Only available in ClickHouse Cloud
)", 0) \
    DECLARE(UInt64, parts_killer_pool_size, 128, R"(
Threads for cleanup of shared merge tree parts killer threads. Only available in ClickHouse Cloud
)", 0) \
    DECLARE(NonZeroUInt64, parts_killer_max_condemned_parts_per_batch, 100000, R"(
Maximum number of condemned parts a SharedMergeTree table fetches from Keeper in a single cleanup cycle. Bounding the batch keeps the listing and multi-get within the Keeper operation timeout, so cleanup keeps making progress even when a table has accumulated a very large condemned-parts backlog. Must be greater than zero: a value of `0` would make Keeper return an empty listing every cycle, permanently stalling cleanup. Only available in ClickHouse Cloud
)", 0) \
    DECLARE(UInt64, snapshot_cleaner_period, 3600, R"(
Period in seconds to completely remove snapshot parts for SharedMergeTree. Only available in ClickHouse Cloud
)", 0) \
    DECLARE(UInt64, snapshot_cleaner_pool_size, 128, R"(
Threads for cleanup of shared merge tree snapshot cleaner threads. Only available in ClickHouse Cloud
)", 0) \
    DECLARE(UInt64, snapshot_cleaner_max_replicas, 3, R"(
Maximum number of replicas that run the snapshot cleaner for each table under the snapshot registry. Every replica running a cleaner advertises it with the `snapshot_cleaner_enabled` replica flag; the replicas rank the advertising replicas by a rendezvous hash of the table and the replica name, and a replica processes a table only when it is among the top entries, so the cleanup of different tables spreads across the fleet while duplicated work stays bounded. Replicas whose cleaner is disabled (`snapshot_cleaner_period = 0`) never advertise and are never elected. `0` means no limit: every replica processes every table. Only available in ClickHouse Cloud
)", 0) \
    DECLARE(UInt64, keeper_multiread_batch_size, 10'000, R"(
Maximum size of batch for MultiRead request to [Zoo]Keeper that support batching. If set to 0, batching is disabled. Available only in ClickHouse Cloud.
)", 0) \
    DECLARE(String, license_public_key_for_testing, "", "Licensing demo key, for CI use only", 0) \
    DECLARE(Bool, show_license_expiration_warnings, true, "Show the warning about the upcoming license expiration in system.warnings", 0) \
    DECLARE(NonZeroUInt64, prefetch_threadpool_pool_size, 100, R"(Size of background pool for prefetches for remote object storages)", 0) \
    DECLARE(UInt64, prefetch_threadpool_queue_size, 10000, R"(Number of tasks which is possible to push into prefetches pool)", 0) \
    DECLARE(UInt64, load_marks_threadpool_pool_size, 50, R"(Size of background pool for marks loading)", 0) \
    DECLARE(UInt64, load_marks_threadpool_queue_size, 10000, R"(Number of tasks which is possible to push into prefetches pool)", 0) \
    DECLARE(NonZeroUInt64, threadpool_writer_pool_size, 100, R"(Size of background pool for write requests to object storages)", 0) \
    DECLARE(UInt64, threadpool_writer_queue_size, 10000, R"(Number of tasks which is possible to push into background pool for write requests to object storages)", 0) \
    DECLARE(UInt64, iceberg_compaction_threadpool_pool_size, 50, R"(Size of background pool for iceberg compaction. The setting is deprecated and has no effect: the merges of the Iceberg compaction run on the pool of background merges and mutations, see `background_pool_size`.)", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, iceberg_compaction_threadpool_queue_size, 1000000, R"(Number of tasks which is possible to push into iceberg compaction pool. The setting is deprecated and has no effect: the merges of the Iceberg compaction run on the pool of background merges and mutations, see `background_pool_size`.)", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, iceberg_scheduler_compaction_threadpool_pool_size, 50, R"(Size of background pool for iceberg compaction scheduler. The setting is deprecated and has no effect: the Iceberg compaction is scheduled on the common background schedule pool, see `background_schedule_pool_size`.)", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, iceberg_scheduler_compaction_threadpool_queue_size, 1000000, R"(Number of tasks which is possible to push into iceberg compaction scheduler pool. The setting is deprecated and has no effect: the Iceberg compaction is scheduled on the common background schedule pool, see `background_schedule_pool_size`.)", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, iceberg_catalog_threadpool_pool_size, 50, R"(Size of background pool for iceberg catalog)", 0) \
    DECLARE(UInt64, iceberg_catalog_threadpool_queue_size, 10000, R"(Number of tasks which is possible to push into iceberg catalog pool)", 0) \
    DECLARE(UInt64, iceberg_background_schedule_pool_size, 10, "Size of thread pool to asynchronously fetch the latest metadata from a remote iceberg catalog; the pool is shared by all the active tables.", 0) \
    DECLARE(UInt64, drop_distributed_cache_pool_size, 8, R"(The size of the threadpool used for dropping distributed cache.)", 0) \
    DECLARE(UInt64, drop_distributed_cache_queue_size, 1000, R"(The queue size of the threadpool used for dropping distributed cache.)", 0) \
    DECLARE(UInt64, distributed_cache_write_pool_size, default_distributed_cache_write_pool_size, R"(The maximum number of background threads writing to the distributed cache, across all queries (one thread per file being written). When the limit is reached, an `INSERT` skips caching the current file segment (the data is still written to object storage), also with `distributed_cache_throw_on_error`. The query never waits for a thread. Writes of temporary data do not use background threads and are not affected by the limit.)", 0) \
    DECLARE(Bool, distributed_cache_apply_throttling_settings_from_client, true, R"(Whether cache server should apply throttling settings received from client.)", 0) \
    DECLARE(UInt64, distributed_cache_temporary_data_max_files_per_server, 100000, R"(Maximum number of committed temporary files retained by one distributed cache server. The default is high because the limit is only a backstop that bounds the memory used to track the files; the capacity is mainly limited by `distributed_cache_temporary_data_max_bytes_per_server`. When the limit is reached, the server rejects publication of new committed temporary files. `0` means unlimited.)", 0) \
    DECLARE(UInt64, distributed_cache_temporary_data_max_bytes_per_server, 1_TiB, R"(Maximum total size in bytes of committed temporary files retained by one distributed cache server. Committed temporary files are pinned in the file cache and cannot be evicted until they are released or expire, so this limit bounds how much of the cache they can occupy. The default is 1 TiB. When the limit is reached, the server rejects publication of new committed temporary files. `0` means unlimited.)", 0) \
    DECLARE(NonZeroUInt64, distributed_cache_temporary_data_max_control_batch_ids, 1024, R"(Maximum committed temporary-data IDs sent by the client in one control request. Values above 65536 are limited to 65536 (the protocol limit).)", 0) \
    DECLARE(NonZeroUInt64, distributed_cache_temporary_data_ttl_seconds, 3600, R"(Lifetime of a committed temporary file in seconds.)", 0) \
    DECLARE(NonZeroUInt64, distributed_cache_temporary_data_renewal_period_seconds, 900, R"(Period between committed temporary-data ownership renewals in seconds.)", 0) \
    DECLARE(NonZeroUInt64, distributed_cache_temporary_data_background_retry_delay_milliseconds, 30000, R"(Delay before a background committed temporary-data retry in milliseconds.)", 0) \
    DECLARE(UInt64, distributed_cache_temporary_data_confirmation_retry_delay_milliseconds, 500, R"(Delay before retrying committed temporary-data publication confirmation in milliseconds.)", 0) \
    DECLARE(NonZeroUInt64, distributed_cache_temporary_data_cleanup_period_milliseconds, 1000, R"(Period between committed temporary-data expiry cleanups in milliseconds.)", 0) \
    DECLARE(DistributedCachePoolBehaviourOnLimit, distributed_cache_temporary_data_pool_behaviour_on_limit, DistributedCachePoolBehaviourOnLimit::ALLOCATE_NEW_BYPASSING_POOL, R"(Only has an effect in ClickHouse Cloud. Behaviour of the distributed cache connections for temporary data when the connection pool limit is reached. Temporary data has no object storage to fall back to, so by default it opens a connection that bypasses the pool instead of failing. It applies to the temporary files of queries and of background operations (merges, backups). The short committed temporary-data control exchanges (confirmation, renewal, release) always open a new connection and do not use this setting. With `wait` it waits for a pooled connection for `distributed_cache_wait_connection_from_pool_milliseconds` and then fails. Can be changed without a restart.)", 0) \
    DECLARE(UInt64, distributed_cache_temporary_data_max_connections_bypassing_pool, 5000, R"(Only has an effect in ClickHouse Cloud. Maximum number of connections per distributed cache server that temporary files may open bypassing the connection pool. When the limit is reached, temporary data waits for a pooled connection for `distributed_cache_wait_connection_from_pool_milliseconds` and then fails. `0` means unlimited. The short committed temporary-data control exchanges (confirmation, renewal, release) always open a new connection and are not counted. Can be changed without a restart.)", 0) \
    DECLARE(NonZeroUInt64, distributed_cache_temporary_data_control_hello_timeout_milliseconds, 2000, R"(A committed temporary-data control extends the lifetime of a file at most to the time of the control connection hello + this timeout + the TTL, in milliseconds. The client waits for the response for the same time after the hello. The client uses its own value, read when a committed file is created (for background renewals, at startup). A different value on the client and on the distributed cache server does not reduce the lifetime of a file below the hello + the TTL.)", 0) \
    DECLARE(Bool, enable_read_through_distributed_cache, false, R"(Only has an effect in ClickHouse Cloud. Allow reading from distributed cache. This is a server-level switch, applied without a restart, so that background operations which do not have a query profile of their own (merges, mutations, `Buffer` table flushes) follow it as well. Individual queries can deviate from it with the `force_read_through_distributed_cache` setting.)", 0) \
    DECLARE(NonZeroUInt64, distributed_cache_warmer_max_file_segment_size, 32_MiB, R"(Only has an effect in ClickHouse Cloud. The size of the ranges in which the cache warmer reads a fetched part into the distributed cache when the disk of the part has no local filesystem cache (with a local cache the warmer uses its `max_file_segment_size`).)", 0) \
    DECLARE(UInt64, distributed_cache_warmer_max_bytes_in_queue, 100_GiB, R"(Only has an effect in ClickHouse Cloud. The maximum total size of the ranges the cache warmer keeps queued for a disk without a local filesystem cache; the oldest ranges are discarded beyond it (with a local cache the warmer uses its `max_size`). Zero means unlimited.)", 0) \
    DECLARE(UInt64, distributed_cache_warmer_max_segments_in_queue, 100000, R"(Only has an effect in ClickHouse Cloud. The maximum number of ranges the cache warmer keeps queued for a disk without a local filesystem cache; the oldest ranges are discarded beyond it (with a local cache the warmer uses its `max_elements`). Zero means unlimited.)", 0) \
    DECLARE(Bool, distributed_cache_warmer_skip_parts_produced_in_current_availability_zone, true, R"(Only has an effect in ClickHouse Cloud. When the cache warmer warms the distributed cache alone (the part's disk has no local filesystem cache, or the cache is disabled for reads), skip the parts that were produced by a replica in the current availability zone: written through the distributed cache, they are already in the cache of this zone. Parts of unknown origin are always warmed.)", 0) \
    DECLARE(Bool, enable_write_through_distributed_cache, false, R"(Only has an effect in ClickHouse Cloud. Allow writing to distributed cache (writing to s3 will also be done by distributed cache). This is a server-level switch, applied without a restart, so that background operations which do not have a query profile of their own (merges, mutations, `Buffer` table flushes) follow it as well. Individual queries can deviate from it with the `force_write_through_distributed_cache` setting.)", 0) \
    DECLARE(UInt32, allow_feature_tier, 0, R"(
Controls if the user can change settings related to the different feature tiers.

- `0` - Changes to any setting are allowed (experimental, private preview, beta, production).
- `1` - Only changes to private preview, beta and production feature settings are allowed. Changes to experimental settings are rejected.
- `2` - Only changes to beta and production feature settings are allowed. Changes to experimental or private preview settings are rejected.
- `3` - Only changes to production settings are allowed. Changes to experimental, private preview or beta settings are rejected.

This is equivalent to setting a readonly constraint on all `EXPERIMENTAL` / `PRIVATE PREVIEW` / `BETA` features.

A statement on a user, a role or a settings profile is rejected when it sets such a setting to a value other
than the one in effect for the session running it, and also when it moves such a setting for some user even
though it names no setting: granting or revoking a role that carries one, assigning a settings profile,
dropping a role or a profile, or dropping an override by omission. A user defined by SQL whose own settings or
whose roles' settings hold such a value cannot log in. Settings that the server itself puts in effect through
the configuration file, and users defined in it, are never rejected. The `compatibility` setting leaves a
setting of a disabled tier at its default instead of applying the default of the previous version.

<Note>
A value of `0` means that all settings can be changed.
</Note>

<Note>
`2` previously meant "production settings only". It now also allows beta settings, so a configuration
that pinned `2` to allow production settings only must use `3`.
</Note>
)", 0) \
    DECLARE(Bool, dictionaries_lazy_load, 1, R"(
Lazy loading of dictionaries.

- If `true`, then each dictionary is loaded on the first use. If the loading is failed, the function that was using the dictionary throws an exception.
- If `false`, then the server loads all dictionaries at startup.

<Note>
The server will wait at startup until all the dictionaries finish their loading before receiving any connections
(exception: if [`wait_dictionaries_load_at_startup`](/reference/settings/server-settings/settings/other#wait_dictionaries_load_at_startup) is set to `false`).
</Note>

**Example**

```xml
<dictionaries_lazy_load>true</dictionaries_lazy_load>
```
)", 0) \
    DECLARE(Bool, wait_dictionaries_load_at_startup, 1, R"(
This setting allows to specify behavior if `dictionaries_lazy_load` is `false`.
(If `dictionaries_lazy_load` is `true` this setting doesn't affect anything.)

If `wait_dictionaries_load_at_startup` is `false`, then the server
will start loading all the dictionaries at startup and it will receive connections in parallel with that loading.
When a dictionary is used in a query for the first time then the query will wait until the dictionary is loaded if it's not loaded yet.
Setting `wait_dictionaries_load_at_startup` to `false` can make ClickHouse start faster, however some queries can be executed slower
(because they will have to wait for some dictionaries to be loaded).

If `wait_dictionaries_load_at_startup` is `true`, then the server will wait at startup
until all the dictionaries finish their loading (successfully or not) before receiving any connections.

**Example**

```xml
<wait_dictionaries_load_at_startup>true</wait_dictionaries_load_at_startup>
```
)", 0) \
    DECLARE(Bool, process_query_plan_packet, false, R"(
This setting allows reading QueryPlan packet from a client. This packet is sent for distributed queries when serialize_query_plan is enabled.
Disabled by default to avoid possible security issues which can be caused by bugs in query plan binary deserialization.

A QueryPlan packet from another server of a cluster with a `secret` is accepted regardless of this setting.

**Example**

```xml
<process_query_plan_packet>true</process_query_plan_packet>
```
)", 0) \
    DECLARE(Bool, storage_shared_set_join_use_inner_uuid, true, "If enabled, an inner UUID is generated during the creation of SharedSet and SharedJoin. ClickHouse Cloud only", 0) \
    DECLARE(UInt64, startup_mv_delay_ms, 0, R"(Debug parameter to simulate materialized view creation delay)", 0) \
    DECLARE(UInt64, os_cpu_busy_time_threshold, 1'000'000, "Threshold of OS CPU busy time in microseconds (OSCPUVirtualTimeMicroseconds metric) to consider CPU doing some useful work, no CPU overload would be considered if busy time was below this value.", 0) \
    DECLARE(Bool, os_collect_psi_metrics, true, "Enable accounting PSI metrics from /proc/pressure/ files.", 0) \
    DECLARE(Float, min_os_cpu_wait_time_ratio_to_drop_connection, 0, R"(
Min ratio between OS CPU wait (OSCPUWaitMicroseconds metric) and busy (OSCPUVirtualTimeMicroseconds metric) times to consider dropping connections. Linear interpolation between min and max ratio is used to calculate the probability, the probability is 0 at this point.
See [Controlling behavior on server CPU overload](/concepts/features/configuration/settings/server-overload) for more details.
)", 0) \
    DECLARE(Float, max_os_cpu_wait_time_ratio_to_drop_connection, 0, R"(
Max ratio between OS CPU wait (OSCPUWaitMicroseconds metric) and busy (OSCPUVirtualTimeMicroseconds metric) times to consider dropping connections. Linear interpolation between min and max ratio is used to calculate the probability, the probability is 1 at this point.
See [Controlling behavior on server CPU overload](/concepts/features/configuration/settings/server-overload) for more details.
)", 0) \
    DECLARE(Float, distributed_cache_keep_up_free_connections_ratio, 0.1f, "Soft limit for number of active connection distributed cache will try to keep free. After the number of free connections goes below distributed_cache_keep_up_free_connections_ratio * max_connections, connections with oldest activity will be closed until the number goes above the limit.", 0) \
    DECLARE(UInt64, distributed_cache_stuck_request_no_progress_timeout_ms, 10000, R"(Distributed cache server closes a connection whose request exchanged no data for this many milliseconds, not counting time spent waiting for the client. The value 0 disables this limit; the stuck-request scan stops only when `distributed_cache_max_request_processing_time_ms` is 0 as well.)", 0) \
    DECLARE(UInt64, distributed_cache_max_request_processing_time_ms, 60000, R"(Distributed cache server ends a request it has been processing for this many milliseconds since the request's last `StartRequest` or `ContinueRequest`, not counting time spent waiting for the client; a new read range starts a new budget. The request is ended as soon as the server can report it, and a request that never gets there has its connection closed `distributed_cache_stuck_request_scan_interval_ms` later. The value 0 means unbounded.)", 0) \
    DECLARE(NonZeroUInt64, distributed_cache_stuck_request_scan_interval_ms, 5000, R"(Interval of the distributed cache server's stuck-request scan, in milliseconds.)", 0) \
    DECLARE(Double, distributed_cache_slow_down_stuck_requests_ratio, 0.2, R"(Distributed cache server asks a client to slow down once at least this share of its in-flight requests is stuck; idle connections do not count. The value 0 never asks.)", 0) \
    DECLARE(UInt64, distributed_cache_slow_down_min_stuck_requests, 10, R"(Distributed cache server asks a client to slow down only once at least this many of its requests are stuck, so that a client with a couple of requests in flight is not asked over a single one. The values 0 and 1 leave the decision to `distributed_cache_slow_down_stuck_requests_ratio` alone.)", 0) \
    DECLARE(UInt64, distributed_cache_slow_down_window_ms, 10000, R"(How long a distributed cache server asks a client to stay away once too many of its requests are stuck, in milliseconds. Must be at least twice `distributed_cache_stuck_request_scan_interval_ms`, so that a window lapses only when a scan does not renew it; the value 0 is rejected.)", 0) \
    DECLARE(UInt64, tcp_close_connection_after_queries_num, 0, R"(Maximum number of queries allowed per TCP connection before the connection is closed. Set to 0 for unlimited queries.)", 0) \
    DECLARE(UInt64, tcp_close_connection_after_queries_seconds, 0, R"(Maximum lifetime of a TCP connection in seconds before it is closed. Set to 0 for unlimited connection lifetime.)", 0) \
    DECLARE(Bool, tcp_with_proxy_allow_interserver_mode, true, R"(
Allows clients connected through `tcp_with_proxy_port` to use the native protocol's interserver mode. Disable this setting when `tcp_with_proxy_port` is exposed to untrusted clients through a proxy. Connections to `tcp_port` and `tcp_port_secure` are not affected.
)", 0) \
    DECLARE(UInt64, handshake_timeout_milliseconds, 30000, R"(Wall-clock timeout in milliseconds for the entire handshake phase of a native protocol (Hello and Addendum), MySQL or PostgreSQL connection, including the TLS negotiation. Limits how long an unauthenticated connection can hold a thread: the deadline is checked on every read, and the socket receive timeout is clamped to it, so a client that sends nothing cannot outlast the budget either. That clamp keeps a floor of 100 milliseconds, so a small value overdraws the budget slightly rather than cutting reads too short. Set to 0 to disable. Since version 26.12, it also limits how long a gRPC call can wait for its first `QueryInfo`, and how long a gRPC call that fails before authentication waits for the client to receive the error: the call is cancelled when either takes longer.)", 0) \
    DECLARE(Bool, skip_binary_checksum_checks, false, R"(Skips ClickHouse binary checksum integrity checks)", 0) \
    DECLARE(Bool, abort_on_logical_error, false, R"(Crash the server on LOGICAL_ERROR exceptions. Only for experts. Since version 27.1, a LOGICAL_ERROR that another server sends over the native protocol (for example, to a `remote()` query) does not crash the server.)", 0) \
    DECLARE(UInt64, jemalloc_merge_tree_arenas, 1, R"(Number of dedicated jemalloc arenas for long-lived MergeTree per-part and per-table metadata. `0` disables the dedicated arena (metadata uses the default per-CPU arenas). `1` uses a single shared arena. `N > 1` creates a pool of `N` arenas and routes allocations per CPU; on many-core machines this avoids serializing metadata allocation on a single arena's locks. Capped at the number of CPUs the process may run on (its affinity mask), so a large value (or the core count) yields one arena per allowed CPU. Applied at startup.)", 0) \
    DECLARE(UInt64, jemalloc_flush_profile_interval_bytes, 0, R"(Flushing jemalloc profile will be done after global peak memory usage increased by jemalloc_flush_profile_interval_bytes)", 0) \
    DECLARE(Bool, jemalloc_flush_profile_on_memory_exceeded, 0, R"(Flushing jemalloc profile will be done on total memory exceeded errors)", 0) \
    DECLARE(UInt64, jemalloc_flush_profile_on_memory_exceeded_interval, 0, R"(If non-zero, sets the minimum interval in seconds between flushing jemalloc profiles on total memory exceeded errors. For example, 5 means at most one profile flush every 5 seconds. Takes priority over `jemalloc_flush_profile_on_memory_exceeded`.)", 0) \
    DECLARE(Bool, jemalloc_enable_global_profiler, Jemalloc::default_enable_global_profiler, R"(Enable jemalloc's allocation profiler for all threads. Jemalloc will sample allocations and all deallocations for sampled allocations.
    Profiles can be flushed using SYSTEM JEMALLOC FLUSH PROFILE which can be used for allocation analysis.
    Samples can also be stored in system.trace_log using config jemalloc_collect_global_profile_samples_in_trace_log or with query setting jemalloc_collect_profile_samples_in_trace_log.
    See [Allocation Profiling](/concepts/features/performance/allocation-profiling))", 0) \
    DECLARE(Bool, jemalloc_collect_global_profile_samples_in_trace_log, Jemalloc::default_collect_global_profile_samples_in_trace_log, R"(Store jemalloc's sampled allocations in system.trace_log)", 0) \
    DECLARE(Bool, jemalloc_enable_background_threads, Jemalloc::default_enable_background_threads, R"(Enable jemalloc background threads. Jemalloc uses background threads to cleanup unused memory pages. Disabling it could lead to performance degradation.)", 0) \
    DECLARE(UInt64, jemalloc_max_background_threads_num, Jemalloc::default_max_background_threads_num, R"(Maximum amount of jemalloc background threads to create, set to 0 to use jemalloc's default value)", 0) \
    DECLARE(UInt64, jemalloc_profiler_sampling_rate, Jemalloc::default_profiler_sampling_rate, R"(
Controls jemalloc's `lg_prof_sample` — the base-2 logarithm of the average interval (in bytes) between allocation samples.
The default value of 19 corresponds to 512 KiB. Setting it to a smaller value increases sampling frequency (more overhead, more detail), and a larger value decreases it.
Changing this value calls `prof.reset` which resets all accumulated profiling statistics. Requires profiling to be enabled (`MALLOC_CONF=prof:true`).
)", 0) \
    DECLARE(NonZeroUInt64, threadpool_local_fs_reader_pool_size, 100, R"(The number of threads in the thread pool for reading from local filesystem when `local_filesystem_read_method = 'pread_threadpool'`.)", 0) \
    DECLARE(UInt64, threadpool_local_fs_reader_queue_size, 10000, R"(The maximum number of jobs that can be scheduled on the thread pool for reading from local filesystem.)", 0) \
    DECLARE(NonZeroUInt64, threadpool_remote_fs_reader_pool_size, 250, R"(Number of threads in the Thread pool used for reading from remote filesystem when `remote_filesystem_read_method = 'threadpool'`.)", 0) \
    DECLARE(UInt64, threadpool_remote_fs_reader_queue_size, 10000, R"(The maximum number of jobs that can be scheduled on the thread pool for reading from remote filesystem.)", 0) \
\
    DECLARE(UInt64, s3_max_redirects, S3::DEFAULT_MAX_REDIRECTS, R"(Max number of S3 redirects hops allowed.)", 0) \
    DECLARE(UInt64, s3_retry_attempts, S3::DEFAULT_RETRY_ATTEMPTS, R"(Setting for Aws::Client::RetryStrategy, Aws::Client does retries itself, 0 means no retries)", 0) \
    DECLARE_WITH_ALIAS(Bool, s3_load_table_anonymously_if_credentials_restricted, true, R"(
Controls what happens when a persistent `S3` or `S3Queue` table, a dynamic `disk(type = s3, ...)`, or a
`DataLakeCatalog` (Glue, BigLake) database is loaded from existing metadata (server startup or `RESTORE`) and
its definition would resolve the server's own (ambient) S3/cloud credentials that are blocked for user
queries by `s3_allow_server_credentials_in_user_queries`.

When enabled (the default), the object is loaded without those credentials instead of aborting startup: an
`S3`/`S3Queue` table or a dynamic S3 disk is built with an anonymous S3 client, and a `DataLakeCatalog`
database is left with an unavailable catalog. The server starts, but the object is inaccessible (its requests
to a private bucket are denied, or the catalog reports a clear error) until its credentials resolve to a
permitted source again. It never silently regains the server's identity. This keeps a single such object —
for example one created in an older version before the restriction existed, or one whose named collection was
later re-bound to `use_environment_credentials = 1` — from aborting server startup.

It applies to Azure the same way: a persistent `AzureBlobStorage` or `AzureQueue` table, or a table on a dynamic
`disk(type = azure_blob_storage, ...)`, whose definition would authenticate with the server's own Azure identity
(the AKS workload identity or the machine's managed identity) is loaded at server startup with a client that carries
no credentials. `RESTORE` creates Azure tables like `CREATE`, so such a table is refused there instead. A table on
such a dynamic Azure disk loads only if loading it reads nothing from Azure, for example an empty `MergeTree` table
with local metadata; a table with data parts, or a disk with `plain_rewritable` metadata, may still fail to load,
because those requests are denied as well. A dynamic Azure disk created with
`s3_allow_server_credentials_in_user_queries` keeps the server's identity and is not affected.

When disabled, loading such an object instead fails, which can prevent the server from starting. Use this only
if you prefer a hard failure over a silently inaccessible table, disk, or catalog database.

Also available under the alias `load_table_anonymously_if_credentials_restricted`, as it applies to Azure as well.
)", 0, load_table_anonymously_if_credentials_restricted) \
    DECLARE_WITH_ALIAS(Bool, s3_allow_server_credentials_for_system_table_disks, false, R"(
Allows a dynamic `disk(type = s3, ...)` of a table in the `system` database to use the server's own (ambient)
S3 credentials, exempting it from the `s3_allow_server_credentials_in_user_queries` restriction. This is for
server-internal infrastructure that ships system tables to S3 with the server's identity (attached by the
cloud operator into the `system` database). Unlike the session setting, it is a server-level setting, so the
exemption also applies when the table is reloaded from metadata on restart. It is scoped to the `system`
database, which ordinary users cannot create tables in, so it does not relax the restriction for user queries.

It applies to a dynamic `disk(type = azure_blob_storage, ...)` the same way: such a disk may use the server's own
Azure identity (the AKS workload identity or the machine's managed identity) despite
`s3_allow_server_credentials_in_user_queries`.

Also available under the alias `allow_server_credentials_for_system_table_disks`, as it applies to Azure as well.
)", 0, allow_server_credentials_for_system_table_disks) \
    DECLARE(Int32, os_threads_nice_value_merge_mutate, 0, R"(
Linux nice value for merge and mutation threads. Lower values mean higher CPU priority.

Requires CAP_SYS_NICE capability, otherwise no-op.

Possible values: -20 to 19.
)", 0) \
    DECLARE(Int32, os_threads_nice_value_zookeeper_client_send_receive, 0, R"(
Linux nice value for send and receive threads in ZooKeeper client. Lower values mean higher CPU priority.

Requires CAP_SYS_NICE capability, otherwise no-op.

Possible values: -20 to 19.
)", 0) \
    DECLARE(UInt64, max_zookeeper_pooled_connections, 0, R"(
Maximum number of lazily initialized ZooKeeper sessions per ZooKeeper cluster in the shared pool.

A value of `0` disables pooled connections and keeps using a single session.
)", 0) \
    DECLARE(Int32, os_threads_nice_value_distributed_cache_tcp_handler, 0, R"(
Linux nice value for the threads of distributed cache TCP handler. Lower values mean higher CPU priority.

Requires CAP_SYS_NICE capability, otherwise no-op.

Possible values: -20 to 19.
)", 0) \
    DECLARE(Bool, enforce_keeper_component_tracking, false, R"(
If enabled, every ZooKeeper request must have a component name set via `Coordination::setCurrentComponent`. Throws a `LOGICAL_ERROR` exception if the component is missing.
)", 0) \
    DECLARE(String, keeper_hosts, "", R"(Dynamic setting. Contains a set of [Zoo]Keeper hosts ClickHouse can potentially connect to. Doesn't expose information from `<auxiliary_zookeepers>`)", 0) \
    DECLARE(Bool, allow_experimental_webassembly_udf, false, R"(Enable experimental support for WebAssembly UDFs)", EXPERIMENTAL) \
    DECLARE(Bool, enable_silk_runtime, false, R"(Enable experimental support for the silk fiber runtime: initialize the silk fiber scheduler at server startup, so that subsystems supporting it can run their jobs on fibers)", EXPERIMENTAL) \
    DECLARE(Bool, enable_gpu, false, R"(Take the GPU at the start of the server to run queries on it. The server refuses to start if it is built without GPU support or there is no CUDA device.)", EXPERIMENTAL) \
    DECLARE(UInt64, gpu_pinned_memory_pool_release_threshold, 1024UL * 1024 * 1024, R"(The maximum size of freed pinned host memory that the GPU's pool of pinned host memory keeps for reuse instead of returning it to the system.)", EXPERIMENTAL) \
    DECLARE(UInt64, gpu_expression_kernel_cache_size, 256UL * 1024 * 1024, R"(The maximum size, in bytes of the PTX, of the cache of the kernels that the GPU engine compiles for expressions. The kernels over the limit are unloaded from the device. The change takes effect without a restart.)", EXPERIMENTAL) \
    DECLARE(UInt64, gpu_expression_kernel_cache_elements_size, DEFAULT_COMPILED_EXPRESSION_CACHE_MAX_ENTRIES, R"(The maximum number of kernels in the cache of the kernels that the GPU engine compiles for expressions. The change takes effect without a restart.)", EXPERIMENTAL) \
    DECLARE(UInt64, gpu_memory_pool_release_threshold, std::numeric_limits<uint64_t>::max(), R"(The amount of freed device memory that the GPU's default memory pool keeps instead of returning it to the driver. With the default, the pool grows to the peak of the queries and stays there until the server shuts down.)", EXPERIMENTAL) \
    DECLARE(Bool, allow_experimental_executable_udf_drivers, false, R"(Enable experimental support for drivers for executable user-defined functions, declared via `user_defined_executable_function_drivers_config`. A driver turns a user code snippet supplied in `CREATE FUNCTION ... ENGINE = DriverName(...) AS '...'` into a runnable executable UDF.)", EXPERIMENTAL) \
    DECLARE(Bool, enable_iceberg_rest_catalog, false, R"(Enable the experimental Iceberg REST catalog. It is used by (a) databases with `catalog_type = 'clickhouse'` and (b) external clients, through the listeners configured in the `iceberg_rest_catalog` section. A change takes effect after a server restart.)", EXPERIMENTAL) \
    DECLARE(Bool, enable_webterminal, true, R"(Enable the web terminal interface at the `/webterminal` HTTP endpoint. Provides an interactive `clickhouse-client` session in the browser via WebSocket. When `false`, requests to `/webterminal` return HTTP status `403 Forbidden`.)", 0) \
    DECLARE(String, webterminal_allowed_origins, "", R"(Comma-separated list of full origins (scheme + host + optional port) allowed to open `/webterminal` WebSocket sessions. When empty, the same-origin policy is enforced strictly (Origin must match the request scheme, host, and port). Set this for deployments behind a TLS-terminating reverse proxy where `request.isSecure()` is `false` even though the browser uses `https`. Example: `https://example.com,https://app.example.com:8443`.)", 0) \
    DECLARE(String, webassembly_udf_engine, "wasmtime", "The engine used to execute WebAssembly UDFs. The only supported value is 'wasmtime'.", EXPERIMENTAL) \
    DECLARE(Bool, allow_impersonate_user, false, R"(Enable/disable the IMPERSONATE feature (EXECUTE AS target_user). The setting is deprecated.)", SettingsTierType::OBSOLETE) \
    DECLARE(String, allow_experimental_cluster_discovery, "", R"(Cluster discovery is no longer experimental and is always enabled for clusters with the `discovery` section in `remote_servers`. The setting is deprecated and has no effect. It is kept as a `String` so that any previously accepted value, including an empty tag, is still accepted.)", SettingsTierType::OBSOLETE) \
    DECLARE(Bool, allow_experimental_webterminal, true, R"(Former (experimental) name of `enable_webterminal`. Still honored for backward compatibility when `enable_webterminal` is not set. The setting is deprecated.)", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, s3_credentials_provider_max_cache_size, 100, R"(The maximum number of S3 credentials providers that can be cached)", 0) \
    DECLARE(UInt64, max_open_files, 0, R"(
The maximum number of open files.

<Note>
We recommend using this option in macOS since the getrlimit() function returns an incorrect value.
</Note>
)", 0) \
    DECLARE(String, path, DBMS_DEFAULT_PATH, R"(
The path to the directory containing data.

<Note>
The trailing slash is mandatory.
</Note>

**Example**

```xml
<path>/var/lib/clickhouse/</path>
```
)", 0) \
    DECLARE(String, user_files_path, "/var/lib/clickhouse/user_files/", R"(
The directory with user files. Used in the table function [file()](/reference/functions/table-functions/file), [fileCluster()](/reference/functions/table-functions/fileCluster).

**Example**

```xml
<user_files_path>/var/lib/clickhouse/user_files/</user_files_path>
```
)", 0) \
    DECLARE(String, dictionaries_lib_path, "/var/lib/clickhouse/dictionaries_lib/", R"(The directory with shared libraries for the `library` dictionary source. The setting is deprecated: the `library` dictionary source was removed.)", SettingsTierType::OBSOLETE) \
    DECLARE(String, user_scripts_path, "/var/lib/clickhouse/user_scripts/", R"(
The directory with user scripts files. Used for Executable user defined functions [Executable User Defined Functions](/reference/functions/regular-functions/udf#executable-user-defined-functions).

**Example**

```xml
<user_scripts_path>/var/lib/clickhouse/user_scripts/</user_scripts_path>
```
)", 0) \
    DECLARE(String, dynamic_user_defined_executable_functions_path, "/var/lib/clickhouse/dynamic_user_defined_executable_functions/", R"(
The directory used to keep configuration files of executable UDFs created dynamically by drivers (see `CREATE FUNCTION ... ENGINE = DriverName(...)`).
On server restart, the directory is scanned for configuration files and the corresponding UDFs are loaded without invoking the driver again.

**Example**

```xml
<dynamic_user_defined_executable_functions_path>/var/lib/clickhouse/dynamic_user_defined_executable_functions/</dynamic_user_defined_executable_functions_path>
```
)", 0) \
    DECLARE(String, top_level_domains_path, "/var/lib/clickhouse/top_level_domains/", R"(
The directory with top level domains.

**Example**

```xml
<top_level_domains_path>/var/lib/clickhouse/top_level_domains/</top_level_domains_path>
```
)", 0) \
    DECLARE(Bool, interserver_tables_status_require_auth, true, R"(
Require interserver `TablesStatusRequest` to be authenticated with the cluster
`<secret>`. Clients new enough to send a secret hash (protocol revision
`DBMS_MIN_REVISION_WITH_INTERSERVER_SECRET_TABLES_STATUS`) are always validated; this
setting additionally rejects older clients that send no hash, which is what closes the
unauthenticated table-status disclosure by default.

Defaults to `true` (secure by default). During a rolling upgrade a not-yet-upgraded
node speaks the old protocol and sends no hash, so a `Distributed` query initiated on
such a node against an already-upgraded node would have its `TablesStatusRequest`
rejected. If you must run a mixed-version cluster, set this to `false` on the upgraded
nodes until every node is upgraded, then remove the override.
)", 0) \
    DECLARE(String, interserver_http_host, "", R"(
The hostname that can be used by other servers to access this server.

If omitted, it is defined in the same way as the `<hostname -f>` command.

Useful for breaking away from a specific network interface.

**Example**

```xml
<interserver_http_host>example.clickhouse.com</interserver_http_host>
```
)", 0) \
    DECLARE(UInt64, interserver_http_port, 0, R"(
Port for exchanging data between ClickHouse servers.

**Example**

```xml
<interserver_http_port>9009</interserver_http_port>
```
)", 0) \
    DECLARE(String, interserver_https_host, "", R"(
Similar to `<interserver_http_host>`, except that this hostname can be used by other servers to access this server over `<HTTPS>`.

**Example**

```xml
<interserver_https_host>example.clickhouse.com</interserver_https_host>
```
)", 0) \
    DECLARE(UInt64, interserver_https_port, 0, R"(
Port for exchanging data between ClickHouse servers over `<HTTPS>`.

**Example**

```xml
<interserver_https_port>9010</interserver_https_port>
```
)", 0) \
    DECLARE(String, include_from, "", R"(
The path to the file with substitutions. Both XML and YAML formats are supported.

For more information, see the section [Configuration files](/concepts/features/configuration/server-config/configuration-files).
Empty by default, which means that no substitutions file is used. Before version 26.8 the file `/etc/metrika.xml` was used implicitly whenever it existed; if you rely on it, specify the path explicitly.

Note that configuration files that are loaded separately from the main server configuration — the users' configuration (e.g. `users.xml` when it is not included in the main file) and XML dictionary configurations — read the `include_from` element from their own contents, not from the server configuration. Each such file that relies on substitutions needs its own `include_from` element.

**Example**

```xml
<include_from>/etc/clickhouse-server/substitutions.xml</include_from>
```
)", 0) \
    DECLARE(String, tmp_path, "/var/lib/clickhouse/tmp/", R"(
Path on the local filesystem to store temporary data for processing large queries.

<Note>
- `tmp_path` is not used if `tmp_policy` or `temporary_data_in_cache` is set.
- The trailing slash is mandatory.
</Note>

**Example**

```xml
<tmp_path>/var/lib/clickhouse/tmp/</tmp_path>
```
)", 0) \
    DECLARE(String, format_schema_path, "/var/lib/clickhouse/format_schemas/", R"(
The path to the directory with the schemes for the input data, such as schemas for the [CapnProto](/reference/formats/CapnProto) format.

**Example**

```xml
<!-- Directory containing schema files for various input formats. -->
<format_schema_path>/var/lib/clickhouse/format_schemas/</format_schema_path>
```
)", 0) \
    DECLARE(UInt64, format_schema_cache_max_entries, 1000, R"(
The maximum number of schemas given in the `format_schema` setting with [`format_schema_source`](/reference/settings/formats/format-schema#format_schema_source) = `'string'` or `'query'` that are kept as files in the `__cache__` subdirectory of [`format_schema_path`](#format_schema_path), and the maximum number of compiled [Protobuf](/reference/formats/Protobuf/Protobuf) schemas kept in memory. When there are more, the least recently used ones are deleted. 0 means no limit. Applied at server startup.
)", 0) \
    DECLARE(String, google_protos_path, "/usr/share/clickhouse/protos/", R"(
Defines a directory containing proto files for Protobuf types.

**Example**

```xml
<google_protos_path>/usr/share/clickhouse/protos/</google_protos_path>
```
)", 0) \
    DECLARE(String, filesystem_caches_path, "", R"(
This setting specifies the cache path.

**Example**

```xml
<filesystem_caches_path>/var/lib/clickhouse/filesystem_caches/</filesystem_caches_path>
```
)", 0) \
    DECLARE(Int32, oom_score, getDefaultOomScore(), R"(On Linux systems this can control the behavior of OOM killer.)", 0) \
    DECLARE(Bool, oom_canary_enable, false, R"(
Experimental. Enable the OOM canary: a sacrificial child process that attracts the Linux OOM killer
before the main ClickHouse server process, giving the server a chance to shed load.
Requires Linux >= 5.3 (for `pidfd_open`); the canary is disabled at startup on older kernels.
The OOM response requires cgroup v2 `memory.events.local` OOM-kill evidence and may run global
query cancellation, merge cancellation, and `system.crash_log` writes.
The canary cannot protect the server when cgroup v2 `memory.oom.group` is enabled for the
server's cgroup: the kernel then kills the whole cgroup as one unit, including the server,
so the OOM response never runs. A warning is logged at startup in this mode.
Behavior may change between ClickHouse versions until production validation is complete.
)", EXPERIMENTAL) \
    DECLARE(UInt64, oom_canary_size, 104857600, R"(
Size in bytes of the memory region that the OOM canary child process allocates and touches.
Locking the region with `mlock` is best-effort: it requires `CAP_IPC_LOCK` or a sufficient
`RLIMIT_MEMLOCK`, and when locking fails the canary logs a warning and the memory remains
allocated but may be swapped out.
Default is 100 MB (104857600). Larger values make the canary a more attractive OOM target.
)", 0) \
    DECLARE(Bool, oom_canary_relaunch, true, R"(
When true, the OOM canary is automatically relaunched after the canary process dies for any
reason other than a permanent setup failure or server shutdown — including OOM kills, other
signals, and transient exits — subject to `oom_canary_max_rapid_relaunches` and the backoff
settings. The OOM response sequence itself runs only when cgroup v2 `memory.events.local`
provides OOM-kill evidence.
)", 0) \
    DECLARE(UInt64, oom_canary_max_rapid_relaunches, 10, R"(
Maximum number of consecutive rapid OOM canary relaunches before automatic relaunch is disabled
to avoid thrashing under sustained memory pressure. The counter and the relaunch backoff reset
once a canary survives longer than `oom_canary_max_backoff_seconds`, so a canary that dies only
sporadically over a long uptime is not eventually disabled.
Applies only when `oom_canary_relaunch` is true.
)", 0) \
    DECLARE(UInt64, oom_canary_initial_backoff_seconds, 1, R"(
Initial backoff delay in seconds between consecutive OOM canary relaunches.
The delay doubles on each relaunch up to `oom_canary_max_backoff_seconds`.
)", 0) \
    DECLARE(UInt64, oom_canary_max_backoff_seconds, 60, R"(
Maximum backoff delay in seconds between consecutive OOM canary relaunches.
)", 0) \
    DECLARE(Bool, remap_executable, false, R"(
Setting to reallocate memory for machine code ("text") using huge pages.

<Note>
This feature is highly experimental.
</Note>

**Example**

```xml
<remap_executable>false</remap_executable>
```
)", 0) \
    DECLARE(Bool, mlock_executable, false, R"(
Perform `<mlockall>` after startup to lower first queries latency and to prevent clickhouse executable from being paged out under high IO load.

<Note>
Enabling this option is recommended but will lead to increased startup time for up to a few seconds. Keep in mind that this setting would not work without "CAP_IPC_LOCK" capability.
</Note>

**Example**

```xml
<mlock_executable>false</mlock_executable>
```
)", 0) \
    DECLARE(UInt64, mlock_executable_min_total_memory_amount_bytes, 5000000000, R"(The minimum memory threshold for performing `<mlockall>`)", 0) \
    DECLARE(Bool, quick_startup, false, R"(
Start up as fast as possible by skipping the optional work that the server does at startup:
- `<mlock>` of the executable, as with `mlock_executable` = `false`;
- remapping of the executable to huge pages, as with `remap_executable` = `false`;
- the integrity check of the executable, as with `skip_binary_checksum_checks` = `true`;
- the checks of the environment (such as the clock source, transparent huge pages, memory overcommit, kernel limits, delay accounting and disk readahead), which only produce warnings in `system.warnings`.

The validation of the configuration is not skipped.

The executable code is about 500 MiB, and both the `<mlock>` and the integrity check read all of it. On a cold page cache and a network disk, that takes several seconds, most of the startup time. It is useful where the server is often restarted, such as in tests, benchmarks and short-lived instances. The cost is that the code can be paged out under memory pressure, and a corrupted executable is not detected at startup.

When the server is ready for connections, a background thread asks the kernel to read the code into the page cache (`madvise` with `MADV_WILLNEED`), so that the first queries wait less for the code to be read from the disk.

**Example**

```xml
<quick_startup>true</quick_startup>
```
)", 0) \
    DECLARE(SeccompMode, seccomp, SeccompMode::Log, R"(
What the Linux kernel does when the server makes a system call that it is not supposed to make.

At startup the server installs a [`seccomp`](https://man7.org/linux/man-pages/man2/seccomp.2.html) filter on itself, allowing only the system calls ClickHouse uses. An attacker who manages to run code inside the server process is then left without the kernel interfaces that turn code execution into something worse: loading kernel modules, rebooting, mounting filesystems, `chroot`, changing the process identity, creating namespaces, `ptrace` and reading another process's memory, eBPF, the kernel keyring, `userfaultfd` and `vmsplice`, file handles, `fanotify`, swap and quota control, setting the system clock or the host name, and System V and POSIX message queues. The two requests of `ioctl` that let a process take over the terminal it holds, `TIOCSTI` and `TIOCLINUX`, are refused as well. The `io_uring` system calls are allowed, because `local_filesystem_read_method = io_uring` uses them, and the filter does not see the operations submitted through a ring - so the operations `io_uring` implements, such as the extended-attribute ones, stay reachable that way even though their system calls are refused. In every mode but `disabled` the server also sets `PR_SET_NO_NEW_PRIVS`, so that neither it nor anything it starts can gain privileges by running a setuid program.

Creating a namespace is refused in every form it takes: `unshare` and `setns` are not allowed at all, a `clone` that asks for a namespace among its flags is refused, and `clone3` - whose arguments live in a structure that a filter cannot read, so that a namespace cannot be told from a thread - is refused as a whole, with `ENOSYS`. That is how a libc discovers that it has to use `clone` instead, so making threads and processes keeps working; `docker` and `systemd` refuse `clone3` the same way in their own policies.

The extended-attribute system calls are refused with `ENOSYS` as well. ClickHouse does not use them, but the NSS modules of the host run inside the server process, and `nss-resolve` of `systemd` probes whether it may tag its socket with an attribute before doing so; `ENOSYS` is the answer it takes for "no" and goes on without the tag, whereas `SIGSYS` in the `trap` mode would terminate the server at the first host name lookup.

Possible values:

- `trap` - the kernel sends `SIGSYS` to the offending thread. ClickHouse treats it as any other fatal signal: the system call number and a stack trace go to the log, and the server terminates.
- `kill` - the kernel kills the whole process at once. Nothing is written to the log, because no signal handler gets to run.
- `errno` - the system call fails with `EPERM` and the server keeps running. Whatever made the call sees an error it most likely does not expect.
- `log` - the system call is allowed, and only recorded. No system call is refused, so this mode enforces no policy at all; use it to check the policy against your workload before turning it on. `PR_SET_NO_NEW_PRIVS` is still set in this mode, because the kernel asks for it before it accepts a filter at all, so a setuid program the server runs does not get to elevate even here.
- `disabled` - no filter is installed.

The default is `log`, so that the policy enforces nothing until it has been validated against a workload: run the server with it, watch the kernel audit log for a system call the policy does not cover, and only then switch the setting to `trap`, `kill` or `errno`. The configuration file shipped with the server packages and the Docker image sets it to `trap`.

Where the kernel cannot install a filter with the `log` action - it predates Linux 4.14, it is built without `CONFIG_SECCOMP_FILTER`, or an outer sandbox such as a container runtime refuses the `seccomp` system call - the `log` mode logs a warning with the reason and the server runs without a filter, since there is nothing the filter would have enforced. `PR_SET_NO_NEW_PRIVS` is set all the same. The enforcing modes do not do that: if their filter cannot be installed, the server does not start.

In every mode but `disabled` the kernel also records the offending system call in its audit log, naming the process and the system call number - which is the only evidence left behind in the `kill` mode, where the server does not get to write to its own log.

A filter cannot be removed or relaxed once installed, and it is inherited across both `fork` and `execve`, so it also applies to executable dictionaries and executable user defined functions, to the library and ODBC bridges, and to the OOM canary. A script run by one of those is subject to the same policy, which is worth keeping in mind if it does something unusual.

The policy is only implemented for x86-64 and AArch64, since it is a list of architecture-specific system call numbers. On any other architecture the server logs a warning at startup and runs without a filter, but `PR_SET_NO_NEW_PRIVS`, which does not depend on the architecture, is still set in every mode but `disabled`. seccomp is a facility of the Linux kernel: on other operating systems the server logs a warning at startup for any mode but `disabled` and runs without a filter.

`system.server_settings` reports the mode of the filter in force, not the configured one: `disabled` wherever the server runs without a filter - on an operating system other than Linux, on an architecture without a policy, or in the `log` mode when the kernel cannot install its filter - and the mode set at startup otherwise, even after the configuration is reloaded with another value.

**Example**

```xml
<seccomp>log</seccomp>
```
)", 0) \
    DECLARE(FilesystemIsolationMode, filesystem_isolation, FilesystemIsolationMode::Disabled, R"(
Whether the server isolates itself from the filesystem of the host at startup, keeping visible only the paths it needs, like a container does. An attacker who manages to run code inside the server process then finds no shell or other program to run, and cannot read or modify the files of the host outside the paths listed below, neither directly nor through the `/proc` entries of other processes.

At startup, before it starts any thread, the server moves into a new [mount namespace](https://man7.org/linux/man-pages/man7/mount_namespaces.7.html) whose root is an empty read-only `tmpfs`, bind-mounts into it, at their usual locations, only the paths it needs, and removes the original root with `pivot_root`. With `CAP_SYS_ADMIN`, it also runs in a new [PID namespace](https://man7.org/linux/man-pages/man7/pid_namespaces.7.html), with a new `/proc` (see below). What stays visible:

- The paths from the configuration that the server writes: `path`, `tmp_path`, `user_files_path`, `format_schema_path`, `filesystem_caches_path`, the directories of the local disks and of the metadata of the other disks in `storage_configuration`, the directories of the log files, of `core_path` and, without `CAP_SYS_ADMIN`, of the pid file, the storage directories of the embedded Keeper, `access_control_path`, the paths of all the `local_directory` entries in `user_directories`, `user_defined_path`, `workload_path`, `named_collections_storage.path`, `backups.allowed_path`, the working directory of every `distributed_cache_server` section and the cache directory of each. They are mounted read-write, but with `noexec`, so that nothing written there can be executed.
- The paths from the configuration that the server only reads, mounted read-only: the directory of the configuration file, the directories of the included files and of the targets of the symbolic links among the configuration files, `users_config`, `user_scripts_path` (programs in it can be executed), `top_level_domains_path`, `google_protos_path`, the directories of the TLS certificates and keys in `openSSL`, `grpc`, `ldap_servers`, of the certificate and the key of every `distributed_cache_server` section and of the certificate chain of `distributed_cache_client`, the Kerberos keytab, and the `clickhouse-odbc-bridge` program next to the server's executable, with its dynamic loader and the shared libraries it needs, as the dynamic loader finds them. The locations of the logs of the bridge (`logger.odbc_bridge_log`, `logger.odbc_bridge_errlog`, `logger.odbc_bridge_stdout`, `logger.odbc_bridge_stderr`) are writable.
- The executable of the server and the shared libraries it is linked with, with the symbolic links next to them that name them (such as `libc.so.6`), and the directory of the heap profiles of jemalloc if its `prof_prefix` option is set.
- What a program on Linux needs: `/proc` (a new one of the PID namespace of the server with `CAP_SYS_ADMIN`, the original one otherwise, with `/proc/sys`, `/proc/sysrq-trigger`, `/proc/bus`, `/proc/fs` and `/proc/irq` and the mounts inside them read-only, as in the containers of Docker), `/sys` (read-only), `/dev/null`, `/dev/zero`, `/dev/full`, `/dev/random`, `/dev/urandom`, a private instance of `devpts` at `/dev/pts` with `/dev/ptmx` for the pseudoterminals of the web terminal and the SSH server, the network configuration in `/etc` (`hosts`, `resolv.conf`, `nsswitch.conf`, `host.conf`, `gai.conf`, `services`, `protocols`), `/etc/passwd`, `/etc/group`, `/etc/localtime`, the time zone database and the CA certificates (`/etc/ssl`, `/etc/pki`, `/etc/ca-certificates`, `/usr/share/ca-certificates`, `/usr/local/share/ca-certificates`) with the targets of the links inside them, as in a CA directory given in `caConfig`, `/usr/lib/debug` for the symbols in stack traces, without `CAP_SYS_ADMIN` the socket of the service manager from the `NOTIFY_SOCKET` environment variable, and `/dev/log` if `logger.use_syslog` is enabled. If `/dev/log` is a symbolic link, as `/dev/log -> /run/systemd/journal/dev-log` with systemd, the directory of its target is visible, so that a socket recreated there by a restarted service is seen. A socket directly in `/dev` that the syslog daemon recreates when it restarts is not seen again until the server restarts, because the `/dev` of the host is not visible.
- The credentials of the clouds, read-only: the secrets that container runtimes mount in `/run/secrets` and `/var/run/secrets`, such as the tokens of the service accounts that Kubernetes projects into a pod, the files named by the environment variables `AWS_WEB_IDENTITY_TOKEN_FILE` (set by EKS for the IAM roles of service accounts), `AWS_CONTAINER_AUTHORIZATION_TOKEN_FILE` (EKS Pod Identity), `AWS_CONFIG_FILE`, `AWS_SHARED_CREDENTIALS_FILE` and `AZURE_FEDERATED_TOKEN_FILE` (the workload identity of Azure), and `~/.aws` if it is an accessible directory. The directories of these files and of the targets of the links to them are visible, so that a token that the kubelet rotates is seen, except for a file directly in `/` or in `/tmp`, which is visible on its own.
- A private empty `/tmp`.
- The paths listed in the `filesystem_isolation_paths` section of the configuration, with `<read_only>`, `<read_write>` and `<read_write_executable>` elements. A `<read_write>` path is mounted with `noexec`, as the other writable paths are. A `<read_write_executable>` path is writable and executable, so the server can run the programs it writes there: use it only for a directory that needs it, such as `dynamic_user_defined_executable_functions_path` for drivers (see below). For a path that is visible anyway, the element that allows more wins.

Symbolic links on the way to a path are recreated inside, and their targets are made visible as well. A directory that is a file's location in the configuration, such as that of a certificate, is mounted whole, so that a renewed file replaced by a new one is visible. If such a file is a symbolic link, as the certificates of Let's Encrypt are, the directories of the targets of the links are mounted as well. Writable directories that do not exist are created before the isolation, as the server would do anyway.

Nothing else is visible, in particular no shell: [executable user defined functions](/sql-reference/functions/udf), executable dictionaries, the `executable` table function and the `Executable` table engine can run only programs that do not need anything outside the visible paths. To run a script, make its interpreter and the libraries it is linked with visible, for example:

```xml
<filesystem_isolation_paths>
    <read_only>/bin</read_only>
    <read_only>/usr/bin</read_only>
    <read_only>/lib</read_only>
    <read_only>/lib64</read_only>
    <read_only>/usr/lib</read_only>
</filesystem_isolation_paths>
```

or disable the isolation. The same applies to a file that a table engine, a table function or a dictionary refers to by an absolute path outside of the visible paths. Drivers of executable user defined functions (`allow_experimental_executable_udf_drivers`) generate their programs in `dynamic_user_defined_executable_functions_path`, which is writable and therefore not executable: `CREATE FUNCTION` with a driver is refused, unless that directory is declared as `<read_write_executable>`. The drivers and the programs they generate also need their interpreters and the libraries they use to be visible, as `/usr/bin/env`, which starts the drivers. The `clickhouse-odbc-bridge` runs inside the isolation too, so the ODBC drivers and their configuration (`/etc/odbc.ini`, `/etc/odbcinst.ini`) have to be made visible to use the `odbc` table function and dictionaries.

If the process has `CAP_SYS_ADMIN`, it creates no user namespace, and the server keeps the capabilities it uses, such as `CAP_NET_BIND_SERVICE`, `CAP_IPC_LOCK`, `CAP_SYS_NICE` and `CAP_NET_ADMIN`, dropping those that would let it undo the isolation (`CAP_SYS_ADMIN`, `CAP_SYS_CHROOT`, `CAP_SYS_PTRACE`, `CAP_DAC_READ_SEARCH`, `CAP_SETUID`, `CAP_SETGID`, `CAP_MKNOD`, `CAP_SYS_MODULE`, `CAP_SYS_RAWIO` and similar). Otherwise, it creates a user namespace as well, mapping only its own user and group to themselves, and loses all its capabilities, because they are not valid outside of the new user namespace: it can then no longer listen on a port below 1024, lock its executable in memory, raise the priority of threads, or collect the per-thread metrics of `taskstats`. A warning at startup names the lost capabilities. In both cases the server sets `PR_SET_NO_NEW_PRIVS`, and every mount is `nosuid`.

Creating a user namespace without privileges is not always allowed: it is disabled by the `kernel.unprivileged_userns_clone` and `user.max_user_namespaces` sysctls on some systems, and Ubuntu since 24.04 allows it only to the programs with an AppArmor profile permitting it (see the `kernel.apparmor_restrict_unprivileged_userns` sysctl). Container runtimes such as Docker refuse it as well, unless the container has `CAP_SYS_ADMIN`. The server checks in a child process whether it can create the namespaces and mount the filesystems it needs before doing it, so a failure does not leave it in a namespace without its capabilities.

In a user namespace, the kernel does not let the server reach the files of any process outside of it through `/proc/<pid>/root`, `/proc/<pid>/cwd` and `/proc/<pid>/fd`, because the server has no capabilities over them. The `/proc` of the host (or of the container) stays visible inside, so the server sees the list of processes outside and their command lines, but not their files. With `CAP_SYS_ADMIN`, the server keeps capabilities that the kernel does not refuse it there for a process of the same user without capabilities, so the server runs in a new PID namespace, in which no process outside of it is visible, as follows.

The original process creates a child in new PID and mount namespaces, which is the init of the PID namespace (`clickhouse-init`, PID 1 in it); the server runs in its child and mounts a new `/proc` of the PID namespace. A visible path that is in a mount of another `proc`, such as a `/host/proc` of a monitoring agent, or has one inside, would show the processes outside again: then `enforce` does not start, and `best_effort` runs without the isolation. The original process stays outside of the namespaces as a supervisor (`clickhouse-isol`). It keeps the original PID, which it writes to the pid file and which systemd knows as the main PID. The server inside does not see the pid file. Because the supervisor creates and removes it outside of the isolation, the pid file must not be writable inside, nor any directory on the way to it, under any name, and a symbolic link on its path is followed only to a directory, and only if the link and its directory are owned by root and the directory is not writable by the group or by others, as `/var/run -> /run` on many systems: otherwise `enforce` does not start, and `best_effort` runs without the isolation. The server finds a writable path by its name, through bind mounts and through the upper directory of an overlay, but not every way a storage can be visible under other names, such as the same network share mounted twice: keep the pid file on a storage that is not visible to the server at all, as `/run`. The supervisor drops all its capabilities, sets `PR_SET_NO_NEW_PRIVS` and runs under a narrow seccomp filter of its own, which is implemented for x86_64 and AArch64: on the other architectures the filesystem is not isolated. It sends `SIGHUP`, `SIGINT`, `SIGQUIT`, `SIGTERM`, `SIGTSTP` and `SIGABRT` that it gets, such as from `clickhouse stop` through the pid file, directly to the process that serves (the server, or the child of the watchdog), as when the pid file had its PID; one that arrives before that process has started is delivered when it has. The processes inside are in a process group of their own, so a signal to the process group of the supervisor, such as `SIGINT` on Ctrl+C in a terminal or `kill -TERM -<pgid>`, reaches the server once, through the supervisor. With `CLICKHOUSE_WATCHDOG_NO_FORWARD=1`, as set in the systemd unit, the supervisor does not send a signal of its parent, the service manager, which signals every process of the service. It holds the process that serves by a pidfd, which needs Linux 5.3 or newer: on an older kernel the filesystem is not isolated. It relays to systemd only the `READY=1` notification of the server, from its own PID, and the server fails if it cannot be relayed, as it does without the isolation. When the server exits, the init and the supervisor exit with the same code, or the supervisor is terminated by the same signal (without a core dump) if the server was. If the supervisor dies, the init and every process of the PID namespace are killed. The watchdog process (`clickhouse-watchdog`) is forked after the isolation and runs inside it too, as do the processes the server starts.

Inside the PID namespace (with `CAP_SYS_ADMIN`), the processes have their own PIDs: the PIDs and thread IDs in the logs of the server, in `system.processes`, `system.stack_trace`, `system.trace_log` and other system tables are those of the PID namespace, not of the host. The startup log names the PID of the server inside and outside of the namespace, and the PID of the supervisor. On the host, the `NSpid` line of `/proc/<pid>/status` (of `/proc/<pid>/task/<tid>/status` for a thread) of a process of the namespace gives its PID outside and inside of it.

`noexec` on the writable paths is not a boundary for an attacker who already runs code inside the server: `memfd_create`, `execveat` and `mprotect` remain allowed by the seccomp policy. The isolation limits what such code can reach on the filesystem, not what it can execute.

The mounts are private: a filesystem mounted on the host under a visible path after the server has started is not visible inside, which sees the directory under it instead, until the server restarts.

The isolation is applied once, at startup, before the server starts any thread, and cannot be changed afterwards: a changed value or `filesystem_isolation_paths` in a reloaded configuration takes effect after a restart, and a path that comes from ZooKeeper through `from_zk` is not seen by it. It is applied before the [`seccomp`](#seccomp) filter, which refuses the system calls that would undo it.

Possible values:

- `disabled` - the server does not isolate the filesystem.
- `best_effort` - the server isolates the filesystem, as with `enforce`, if it is allowed to create the namespaces and to mount the filesystems in them, and otherwise logs a warning with the reason and runs without any isolation, reported as `disabled`.
- `enforce` - the server isolates the filesystem, or does not start.

A failure after the server has entered the new namespace, such as a path that cannot be mounted, stops the startup in both `best_effort` and `enforce` modes.

`system.server_settings` reports the mode in force: `disabled` if the server runs without the isolation.

The isolation is a facility of the Linux kernel. On other operating systems, `best_effort` logs a warning, and `enforce` does not let the server start.

**Example**

```xml
<filesystem_isolation>best_effort</filesystem_isolation>
```
)", 0) \
    DECLARE(UInt32, listen_backlog, 4096, R"(
Backlog (queue size of pending connections) of the listen socket. The default value of `<4096>` is the same as that of linux 5.4+).

It also limits the accepted connections of each listener that wait for one of the `max_connections` connection threads: when that many wait, the listener refuses new connections. Since version 26.12, it also limits the calls of each gRPC listener that wait for a thread: when that many wait, new calls are refused.

Usually this value does not need to be changed, since:
- The default value is large enough,
- For accepting client's connections server has separate thread.

So even if you have `<TcpExtListenOverflows>` (from `<nstat>`) non-zero and this counter grows for ClickHouse server it does not mean that this value needs to be increased, since:
- Usually if `<4096>` is not enough it shows some internal ClickHouse scaling issue, so it is better to report an issue.
- It does not mean that the server can handle more connections later (and even if it could, by that moment clients may be gone or disconnected).

**Example**

```xml
<listen_backlog>4096</listen_backlog>
```
)", 0) \
    DECLARE(Bool, listen_reuse_port, false, R"(
Allow multiple servers to listen on the same address:port. Requests will be routed to a random server by the operating system. Enabling this setting is not recommended.

**Example**

```xml
<listen_reuse_port>0</listen_reuse_port>
```
)", 0) \
    DECLARE(Bool, listen_try, false, R"(
The server will not exit if IPv6 or IPv4 networks are unavailable while trying to listen.

**Example**

```xml
<listen_try>0</listen_try>
```
)", 0) \
    DECLARE(Bool, mysql_require_secure_transport, false, R"(If set to true, secure communication is required with clients over [mysql_port](/reference/settings/server-settings/settings/mysql#mysql_port). Connection with option `<--ssl-mode=none>` will be refused. Use it with [OpenSSL](/reference/settings/server-settings/settings/other#openssl) settings.)", 0) \
    DECLARE(Bool, postgresql_require_secure_transport, false, R"(If set to true, secure communication is required with clients over [postgresql_port](/reference/settings/server-settings/settings/postgresql#postgresql_port). Connection with option `<sslmode=disable>` will be refused. Use it with [OpenSSL](/reference/settings/server-settings/settings/other#openssl) settings.)", 0) \
    DECLARE(String, sftp_known_hosts_file, "", R"(
The path to a file with the host keys of the SFTP servers that the [sftp](/reference/functions/table-functions/sftp) table function and the [SFTP](/reference/engines/table-engines/integrations/sftp) table engine can connect to, in the format of the `known_hosts` file of OpenSSH. A server that is not in this file is refused, unless its host key is specified in the `host_key` argument, or, for a table function only, the `sftp_strict_host_key_checking` setting is disabled. A table always verifies the host key.

If it is not specified, the server knows no host keys besides the ones in the `host_key` arguments: the `known_hosts` files of the OS account of the server are never used. Only `clickhouse-local` uses `~/.ssh/known_hosts` and `/etc/ssh/ssh_known_hosts` in this case, the same as `ssh` does.

The file is read on every connection, so a change of it does not require a restart of the server.
)", 0) \
    DECLARE(Bool, skip_check_for_incorrect_settings, false, R"(
If set to true, server settings will not be checked for correctness.

It also disables the check of the definitions of disks in `storage_configuration`, where an element
that no disk of this type reads is reported as `UNKNOWN_ELEMENT_IN_CONFIG` instead of being ignored.

**Example**

```xml
<skip_check_for_incorrect_settings>1</skip_check_for_incorrect_settings>
```
)", 0)

/// Settings with a path are server settings with at least one layer of nesting that have a fixed structure (no lists, lists, enumerations, repetitions, ...).
#define LIST_OF_SERVER_SETTINGS_WITH_PATH(DECLARE, DECLARE_WITH_ALIAS) \
    DECLARE(String, named_collections_storage_type, "local", R"(
The storage type for named collections. Possible values are `local`, `local_encrypted`, `keeper`,
`keeper_encrypted`, `zookeeper`, and `zookeeper_encrypted`.
Configured as `named_collections_storage.type` (`<named_collections_storage><type>` in XML).
)", 0, "named_collections_storage.type") \
    DECLARE(UInt64, query_cache_max_size_in_bytes, 1073741824, R"(The maximum cache size in bytes. 0 means the query cache is disabled.)", 0, "query_cache.max_size_in_bytes") \
    DECLARE(UInt64, query_cache_max_entries, 1024, R"(The maximum number of SELECT query results stored in the cache.)", 0, "query_cache.max_entries") \
    DECLARE(UInt64, query_cache_max_entry_size_in_bytes, 1048576, R"(The maximum size in bytes SELECT query results may have to be saved in the cache.)", 0, "query_cache.max_entry_size_in_bytes") \
    DECLARE(UInt64, query_cache_max_entry_size_in_rows, 30000000, R"(The maximum number of rows SELECT query results may have to be saved in the cache.)", 0, "query_cache.max_entry_size_in_rows") \
    DECLARE(String, logger_level, "trace", R"(Log level. Acceptable values: `<none>` (turn logging off), `<fatal>`, `<critical>`, `<error>`, `<warning>`, `<notice>`, `<information>`, `<debug>`, `<trace>`, `<test>`.)", 0, "logger.level") \
    DECLARE(String, logger_log, "", R"(The path to the log file.)", 0, "logger.log") \
    DECLARE(String, logger_errorlog, "", R"(The path to the error log file.)", 0, "logger.errorlog") \
    DECLARE(String, logger_size, "100M", R"(Rotation policy: Maximum size of the log files in bytes. Once the log file size exceeds this threshold, it is renamed and archived, and a new log file is created.)", 0, "logger.size") \
    DECLARE(String, logger_rotation, "100M", R"(Rotation policy: Controls when log files are rotated. Rotation can be based on size, time, or a combination of both. Examples: 100M, daily, 100M,daily. Once the log file exceeds the specified size or when the specified time interval is reached, it is renamed and archived, and a new log file is created.)", 0, "logger.rotation") \
    DECLARE(UInt64, logger_count, 1, R"(Rotation policy: How many historical log files ClickHouse are kept at most.)", 0, "logger.count") \
    DECLARE(Bool, logger_stream_compress, false, R"(Compress log messages using LZ4. Set to `<1>` or `<true>` to enable.)", 0, "logger.stream_compress") \
    DECLARE(Bool, logger_console, false, R"(Enable logging to the console. Set to `<1>` or `<true>` to enable. Default is `<1>` if ClickHouse does not run in daemon mode, `<0>` otherwise.)", 0, "logger.console") \
    DECLARE(String, logger_console_log_level, "trace", R"(Log level for console output. Defaults to `<level>`.)", 0, "logger.console_log_level") \
    DECLARE(String, logger_formatting_type, "json", R"(Log format for console output. Currently, only `<json>` is supported.)", 0, "logger.formatting.type") \
    DECLARE(Bool, logger_use_syslog, false, R"(Also forward log output to syslog.)", 0, "logger.use_syslog") \
    DECLARE(String, logger_syslog_level, "trace", R"(Log level for logging to syslog.)", 0, "logger.syslog_level") \
    DECLARE(Bool, logger_async, true, R"(When `<true>` (default) logging will happen asynchronously (one background thread per output channel). Otherwise it will log inside the thread calling LOG.)", 0, "logger.async") \
    DECLARE(UInt64, logger_async_queue_max_size, 65536, R"(When using async logging, the max amount of messages that will be kept in the queue waiting for flushing. Extra messages will be dropped. Rounded up to the next power of two (e.g. `100000` becomes `131072`).)", 0, "logger.async_queue_max_size") \
    DECLARE(UInt64, logger_max_message_size, 1048576, R"(The maximum size in bytes of one log message, and of each argument of its format string. A longer one is cut: its head and tail are kept and the middle is replaced with a marker with the number of removed bytes. Sensitive data is masked before the cut. It is applied to all log outputs, `system.text_log` and the logs sent to clients. `0` means no limit.)", 0, "logger.max_message_size") \
    DECLARE(String, logger_startup_level, "", R"(Startup level is used to set the root logger level at server startup. After startup log level is reverted to the `<level>` setting.)", 0, "logger.startup_level") \
    DECLARE(String, logger_shutdown_level, "", R"(Shutdown level is used to set the root logger level at server Shutdown.)", 0, "logger.shutdown_level") \
    DECLARE(String, openssl_server_private_key_file, "", R"(Path to the file with the secret key of the PEM certificate. The file may contain a key and certificate at the same time.)", 0, "openSSL.server.privateKeyFile") \
    DECLARE(String, openssl_server_certificate_file, "", R"(Path to the client/server certificate file in PEM format. You can omit it if `<privateKeyFile>` contains the certificate.)", 0, "openSSL.server.certificateFile") \
    DECLARE(String, openssl_server_ca_config, "", R"(Path to the file or directory that contains trusted CA certificates. If this points to a file, it must be in PEM format and can contain several CA certificates. If this points to a directory, it must contain one .pem file per CA certificate. The filenames are looked up by the CA subject name hash value. Details can be found in the man page of [SSL_CTX_load_verify_locations](https://docs.openssl.org/3.0/man3/SSL_CTX_load_verify_locations/). The CA certificates are reloaded without a restart when the file changes or on `SYSTEM RELOAD CONFIG`; new connections are verified against the reloaded certificates.)", 0, "openSSL.server.caConfig") \
    DECLARE(String, openssl_server_verification_mode, "relaxed", R"(The method for checking the node's certificates. Details are in the description of the [Context](https://github.com/ClickHouse/poco/blob/master/NetSSL_OpenSSL/include/Poco/Net/Context.h) class. Possible values: `<none>`, `<relaxed>`, `<strict>`, `<once>`.)", 0, "openSSL.server.verificationMode") \
    DECLARE(UInt64, openssl_server_verification_depth, 9, R"(The maximum length of the verification chain. Verification will fail if the certificate chain length exceeds the set value.)", 0, "openSSL.server.verificationDepth") \
    DECLARE(Bool, openssl_server_load_default_ca_file, true, R"(Determines whether the default CA certificates will be used. ClickHouse looks for them in the file `</etc/ssl/cert.pem>` (resp. the directory `</etc/ssl/certs>`), in the file (resp. directory) specified by the environment variable `<SSL_CERT_FILE>` (resp. `<SSL_CERT_DIR>`), and in other well-known locations of various distributions. If no CA certificates are found on the filesystem, no explicit `caConfig` is configured, and the binary was built with embedded CA certificates (the default, controlled by the `ENABLE_EMBEDDED_CA_CERTIFICATES` build option), the embedded certificates are used instead, so TLS works even in a minimal environment without any files, e.g. in a container built "from scratch". In builds without embedded CA certificates, an error is thrown in this case.)", 0, "openSSL.server.loadDefaultCAFile") \
    DECLARE(String, openssl_server_chipher_list, "ALL:!ADH:!LOW:!EXP:!MD5:!3DES:@STRENGTH", R"(Supported OpenSSL encryptions.)", 0, "openSSL.server.cipherList") \
    DECLARE(String, openssl_server_cipher_suites, "", R"(Supported TLS 1.3 cipher suites in OpenSSL notation. An empty value leaves the OpenSSL default suites in place. `<cipherList>` only applies to TLS 1.2 and below. Suite names OpenSSL does not recognize are ignored; a value that leaves no recognized suite is an error and the TLS context fails to initialize.)", 0, "openSSL.server.cipherSuites") \
    DECLARE(Bool, openssl_server_cache_sessions, false, R"(Enables or disables caching sessions. Must be used in combination with `<sessionIdContext>`. Acceptable values: `<true>`, `<false>`.)", 0, "openSSL.server.cacheSessions") \
    DECLARE(String, openssl_server_session_id_context, "application.name", R"(A unique set of random characters that the server appends to each generated identifier. The length of the string must not exceed `<SSL_MAX_SSL_SESSION_ID_LENGTH>`. This parameter is always recommended since it helps avoid problems both if the server caches the session and if the client requested caching.)", 0, "openSSL.server.sessionIdContext") \
    DECLARE(UInt64, openssl_server_session_cache_size, 20480, R"(The maximum number of sessions that the server caches. A value of 0 means unlimited sessions.)", 0, "openSSL.server.sessionCacheSize") \
    DECLARE(UInt64, openssl_server_session_timeout, 2, R"(Time for caching the session on the server in hours.)", 0, "openSSL.server.sessionTimeout") \
    DECLARE(Bool, openssl_server_extended_verification, false, R"(If enabled, verify that the certificate CN or SAN matches the peer hostname.)", 0, "openSSL.server.extendedVerification") \
    DECLARE(Bool, openssl_server_required_tls_v1, false, R"(Accept TLSv1 and newer instead of only TLSv1.2 and newer (the default). TLSv1 and TLSv1.1 also need a lower OpenSSL security level, e.g. `@SECLEVEL=0` in `cipherList`. Since version 27.1. Acceptable values: `<true>`, `<false>`.)", 0, "openSSL.server.requireTLSv1") \
    DECLARE(Bool, openssl_server_required_tls_v1_1, false, R"(Accept TLSv1.1 and newer instead of only TLSv1.2 and newer (the default). TLSv1.1 also needs a lower OpenSSL security level, e.g. `@SECLEVEL=0` in `cipherList`. Since version 27.1. Acceptable values: `<true>`, `<false>`.)", 0, "openSSL.server.requireTLSv1_1") \
    DECLARE(Bool, openssl_server_required_tls_v1_2, false, R"(Require TLSv1.2 or newer. Since version 27.1, this is also the default, whatever the OpenSSL security level. Acceptable values: `<true>`, `<false>`.)", 0, "openSSL.server.requireTLSv1_2") \
    DECLARE(Bool, openssl_server_fips, false, R"(Activates OpenSSL FIPS mode. Supported if the library's OpenSSL version supports FIPS.)", 0, "openSSL.server.fips") \
    DECLARE(String, openssl_server_private_key_passphrase_handler, "KeyConsoleHandler", R"(Class (PrivateKeyPassphraseHandler subclass) that requests the passphrase for accessing the private key. For example: `<<privateKeyPassphraseHandler>>`, `<<name>KeyFileHandler</name>>`, `<<options><password>test</password></options>>`, `<</privateKeyPassphraseHandler>>`)", 0, "openSSL.server.privateKeyPassphraseHandler.name") \
    DECLARE(String, openssl_server_invalid_certificate_handler, "RejectCertificateHandler", R"(Class (a subclass of CertificateHandler) for verifying invalid certificates. For example: `<<invalidCertificateHandler> <name>RejectCertificateHandler</name> </invalidCertificateHandler>>`.)", 0, "openSSL.server.invalidCertificateHandler.name") \
    DECLARE(String, openssl_server_disable_protocols, "", R"(Protocols that are not allowed to be used.)", 0, "openSSL.server.disableProtocols") \
    DECLARE(Bool, openssl_server_prefer_server_ciphers, false, R"(Client-preferred server ciphers.)", 0, "openSSL.server.preferServerCiphers") \
    DECLARE(String, openssl_client_private_key_file, "", R"(Path to the file with the secret key of the PEM certificate. The file may contain a key and certificate at the same time.)", 0, "openSSL.client.privateKeyFile") \
    DECLARE(String, openssl_client_certificate_file, "", R"(Path to the client/server certificate file in PEM format. You can omit it if `<privateKeyFile>` contains the certificate.)", 0, "openSSL.client.certificateFile") \
    DECLARE(String, openssl_client_ca_config, "", R"(Path to the file or directory that contains trusted CA certificates. If this points to a file, it must be in PEM format and can contain several CA certificates. If this points to a directory, it must contain one .pem file per CA certificate. The filenames are looked up by the CA subject name hash value. Details can be found in the man page of [SSL_CTX_load_verify_locations](https://docs.openssl.org/3.0/man3/SSL_CTX_load_verify_locations/). The CA certificates are reloaded without a restart when the file changes or on `SYSTEM RELOAD CONFIG`; new connections are verified against the reloaded certificates.)", 0, "openSSL.client.caConfig") \
    DECLARE(String, openssl_client_verification_mode, "relaxed", R"(The method for checking the node's certificates. Details are in the description of the [Context](https://github.com/ClickHouse/poco/blob/master/NetSSL_OpenSSL/include/Poco/Net/Context.h) class. Possible values: `<none>`, `<relaxed>`, `<strict>`, `<once>`.)", 0, "openSSL.client.verificationMode") \
    DECLARE(UInt64, openssl_client_verification_depth, 9, R"(The maximum length of the verification chain. Verification will fail if the certificate chain length exceeds the set value.)", 0, "openSSL.client.verificationDepth") \
    DECLARE(Bool, openssl_client_load_default_ca_file, true, R"(Determines whether the default CA certificates will be used. ClickHouse looks for them in the file `</etc/ssl/cert.pem>` (resp. the directory `</etc/ssl/certs>`), in the file (resp. directory) specified by the environment variable `<SSL_CERT_FILE>` (resp. `<SSL_CERT_DIR>`), and in other well-known locations of various distributions. If no CA certificates are found on the filesystem, no explicit `caConfig` is configured, and the binary was built with embedded CA certificates (the default, controlled by the `ENABLE_EMBEDDED_CA_CERTIFICATES` build option), the embedded certificates are used instead, so TLS works even in a minimal environment without any files, e.g. in a container built "from scratch". In builds without embedded CA certificates, an error is thrown in this case.)", 0, "openSSL.client.loadDefaultCAFile") \
    DECLARE(String, openssl_client_chipher_list, "ALL:!ADH:!LOW:!EXP:!MD5:!3DES:@STRENGTH", R"(Supported OpenSSL encryptions.)", 0, "openSSL.client.cipherList") \
    DECLARE(String, openssl_client_cipher_suites, "", R"(Supported TLS 1.3 cipher suites in OpenSSL notation. An empty value leaves the OpenSSL default suites in place. `<cipherList>` only applies to TLS 1.2 and below. Suite names OpenSSL does not recognize are ignored; a value that leaves no recognized suite is an error and the TLS context fails to initialize.)", 0, "openSSL.client.cipherSuites") \
    DECLARE(Bool, openssl_client_cache_sessions, false, R"(Enables or disables caching sessions. Must be used in combination with `<sessionIdContext>`. Acceptable values: `<true>`, `<false>`.)", 0, "openSSL.client.cacheSessions") \
    DECLARE(Bool, openssl_client_extended_verification, true, R"(If enabled, verify that the certificate CN or SAN matches the peer hostname.)", 0, "openSSL.client.extendedVerification") \
    DECLARE(Bool, openssl_client_required_tls_v1, false, R"(Accept TLSv1 and newer instead of only TLSv1.2 and newer (the default). TLSv1 and TLSv1.1 also need a lower OpenSSL security level, e.g. `@SECLEVEL=0` in `cipherList`. Since version 27.1. Acceptable values: `<true>`, `<false>`.)", 0, "openSSL.client.requireTLSv1") \
    DECLARE(Bool, openssl_client_required_tls_v1_1, false, R"(Accept TLSv1.1 and newer instead of only TLSv1.2 and newer (the default). TLSv1.1 also needs a lower OpenSSL security level, e.g. `@SECLEVEL=0` in `cipherList`. Since version 27.1. Acceptable values: `<true>`, `<false>`.)", 0, "openSSL.client.requireTLSv1_1") \
    DECLARE(Bool, openssl_client_required_tls_v1_2, false, R"(Require TLSv1.2 or newer. Since version 27.1, this is also the default, whatever the OpenSSL security level. Acceptable values: `<true>`, `<false>`.)", 0, "openSSL.client.requireTLSv1_2") \
    DECLARE(Bool, openssl_client_fips, false, R"(Activates OpenSSL FIPS mode. Supported if the library's OpenSSL version supports FIPS.)", 0, "openSSL.client.fips") \
    DECLARE(String, openssl_client_private_key_passphrase_handler, "KeyConsoleHandler", R"(Class (PrivateKeyPassphraseHandler subclass) that requests the passphrase for accessing the private key. For example: `<<privateKeyPassphraseHandler>>`, `<<name>KeyFileHandler</name>>`, `<<options><password>test</password></options>>`, `<</privateKeyPassphraseHandler>>`)", 0, "openSSL.client.privateKeyPassphraseHandler.name") \
    DECLARE(String, openssl_client_invalid_certificate_handler, "RejectCertificateHandler", R"(Class (a subclass of CertificateHandler) for verifying invalid certificates. For example: `<<invalidCertificateHandler> <name>RejectCertificateHandler</name> </invalidCertificateHandler>>`.)", 0, "openSSL.client.invalidCertificateHandler.name") \
    DECLARE(String, openssl_client_disable_protocols, "", R"(Protocols that are not allowed to be used.)", 0, "openSSL.client.disableProtocols") \
    DECLARE(Bool, openssl_client_prefer_server_ciphers, false, R"(Client-preferred server ciphers.)", 0, "openSSL.client.preferServerCiphers") \
    DECLARE(String, distributed_ddl_path, "/clickhouse/task_queue/ddl/", R"(the path in Keeper for the `<task_queue>` for DDL queries)", 0, "distributed_ddl.path") \
    DECLARE(String, distributed_ddl_replicas_path, "/clickhouse/task_queue/replicas/", R"(the path in Keeper for the `<task_queue>` for replicas)", 0, "distributed_ddl.replicas_path") \
    DECLARE(String, distributed_ddl_profile, "", R"(the profile used to execute the DDL queries)", 0, "distributed_ddl.profile") \
    DECLARE(Int32, distributed_ddl_pool_size, 1, R"(how many `<ON CLUSTER>` queries can be run simultaneously)", 0, "distributed_ddl.pool_size") \
    DECLARE(UInt64, distributed_ddl_max_tasks_in_queue, 1000, R"(the maximum number of tasks that can be in the queue.)", 0, "distributed_ddl.max_tasks_in_queue") \
    DECLARE(UInt64, distributed_ddl_task_max_lifetime, 604800, R"(delete node if its age is greater than this value.)", 0, "distributed_ddl.task_max_lifetime") \
    DECLARE(UInt64, distributed_ddl_cleanup_delay_period, 60, R"(cleaning starts after new node event is received if the last cleaning wasn't made sooner than `<cleanup_delay_period>` seconds ago.)", 0, "distributed_ddl.cleanup_delay_period") \
    DECLARE(Bool, prometheus_keeper_metrics_only, false, R"(Expose the keeper related metrics)", 0, "prometheus.keeper_metrics_only") \
    DECLARE(Bool, startup_scripts_throw_on_error, false, R"(If set to true, the server will not start if an error occurs during script execution.)", 0, "startup_scripts.throw_on_error") \
    DECLARE(UInt64, keeper_server_socket_receive_timeout_sec, DBMS_DEFAULT_RECEIVE_TIMEOUT_SEC, R"(Keeper socket receive timeout.)", 0, "keeper_server.socket_receive_timeout_sec") \
    DECLARE(UInt64, keeper_server_socket_send_timeout_sec, DBMS_DEFAULT_SEND_TIMEOUT_SEC, R"(Keeper socket send timeout.)", 0, "keeper_server.socket_send_timeout_sec") \
    DECLARE(String, hdfs_libhdfs3_conf, "", R"(The path to the configuration file of the HDFS client in the format of `hdfs-site.xml`, for example, with the namenode HA. The name is kept from libhdfs3, the HDFS client library that was used before.)", 0, "hdfs.libhdfs3_conf") \
    DECLARE(String, config_file, "config.xml", R"(Points to the server config file.)", 0, "config-file")

// clang-format on

/// If you add a setting which can be updated at runtime, please update the 'changeable_settings' map in collectChangeableServerSettings below

DECLARE_SETTINGS_TRAITS_WITH_PATH(ServerSettingsTraits, LIST_OF_SERVER_SETTINGS_WITHOUT_PATH, LIST_OF_SERVER_SETTINGS_WITH_PATH, SERVER_SETTINGS_SUPPORTED_TYPES)

struct ServerSettingsImpl : public BaseSettings<ServerSettingsTraits>
{
    void loadSettingsFromConfig(const Poco::Util::AbstractConfiguration & config);
    void set(std::string_view name, const Field & value);
};

void ServerSettingsImpl::set(std::string_view name, const Field & value)
{
#if defined(MEMORY_SANITIZER)
    if (name == "global_profiler_real_time_period_ns" || name == "global_profiler_cpu_time_period_ns")
    {
        if (BaseSettings::castValueUtil(name, value).safeGet<UInt64>() != 0)
        {
            throw Exception(
                ErrorCodes::NOT_IMPLEMENTED,
                "The server setting `{}` is not supported in a MemorySanitizer build",
                name);
        }
    }
#endif

    BaseSettings::set(name, value);
}

void ServerSettingsImpl::loadSettingsFromConfig(const Poco::Util::AbstractConfiguration & config)
{
    // settings which can be loaded from the the default profile, see also MAKE_DEPRECATED_BY_SERVER_CONFIG in src/Core/Settings.h
    UnorderedSetWithMemoryTracking<std::string> settings_from_profile_allowlist = {
        "background_pool_size",
        "background_merges_mutations_concurrency_ratio",
        "background_merges_mutations_scheduling_policy",
        "background_move_pool_size",
        "background_fetches_pool_size",
        "background_common_pool_size",
        "background_buffer_flush_schedule_pool_size",
        "background_schedule_pool_size",
        "background_message_broker_schedule_pool_size",
        "background_distributed_schedule_pool_size",

        "max_remote_read_network_bandwidth_for_server",
        "max_remote_write_network_bandwidth_for_server",
        "max_local_read_bandwidth_for_server",
        "max_local_write_bandwidth_for_server",
    };

    for (const auto & setting : all())
    {
        const auto & name = setting.getName();
        String path {setting.getPath()};
        const String * path_or_name = path.empty() ? &name : &path;

        /// A setting may also be configured under one of its aliases, but only under one name.
        String configured_alias;
        if (path.empty())
        {
            const auto & aliases = ServerSettingsTraits::settingsToAliases();
            if (auto it = aliases.find(name); it != aliases.end())
            {
                for (const auto & alias : it->second)
                {
                    if (!config.has(String(alias)))
                        continue;
                    const String & other = configured_alias.empty() && config.has(name) ? name : configured_alias;
                    if (!other.empty())
                        throw Exception(ErrorCodes::BAD_ARGUMENTS,
                            "Server setting `{}` is configured under more than one name: `{}` and `{}`", name, other, alias);
                    configured_alias = alias;
                }
            }
        }
        if (!configured_alias.empty())
            path_or_name = &configured_alias;

        /// A setting backed by a dotted config path (e.g. `query_cache.max_entries`) may also be
        /// present under its flat name (`query_cache_max_entries`): `argsToConfig` stores the whole
        /// command line under the flat argument names (the last occurrence wins), while the direct
        /// program options registered in `addToProgramOptions` bind the dotted path. The flat name
        /// takes precedence over the path so that the command line overrides the configuration
        /// file, and a value after the `--` separator (the last occurrence) overrides a direct
        /// option, same as for the settings without a path.
        /// `set` names the setting and the value it was given, so nothing has to be added here.
        if (!path.empty() && config.has(name))
            set(name, config.getString(name));
        else if (config.has(*path_or_name))
            set(name, config.getString(*path_or_name));
        else if (settings_from_profile_allowlist.contains(name) && config.has("profiles.default." + *path_or_name))
            set(name, config.getString("profiles.default." + *path_or_name));
    }
}

IMPLEMENT_SETTINGS_TRAITS_WITH_PATH_CUSTOM_IMPL(ServerSettingsTraits, LIST_OF_SERVER_SETTINGS_WITHOUT_PATH, LIST_OF_SERVER_SETTINGS_WITH_PATH, ServerSettings, ServerSetting)

ServerSettings::ServerSettings() : impl(std::make_unique<ServerSettingsImpl>())
{
}

ServerSettings::ServerSettings(const ServerSettings & settings) : impl(std::make_unique<ServerSettingsImpl>(*settings.impl))
{
}

ServerSettings::~ServerSettings() = default;

SERVER_SETTINGS_SUPPORTED_TYPES(ServerSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)

Field ServerSettings::get(std::string_view name) const
{
    return impl->get(name);
}

void ServerSettings::set(std::string_view name, const Field & value)
{
    impl->set(name, value);
}

std::vector<std::string_view> ServerSettings::getAllRegisteredNames() const
{
    std::vector<std::string_view> setting_names;
    for (const auto & setting : impl->all())
        setting_names.emplace_back(setting.getName());
    return setting_names;
}

std::string_view ServerSettings::getDescription(std::string_view name) const
{
    return impl->getDescription(name);
}

std::string_view ServerSettings::getTypeName(std::string_view name) const
{
    return impl->getTypeName(name);
}

String ServerSettings::getDefaultValueString(std::string_view name) const
{
    return impl->getDefaultValueString(name);
}

SettingsTierType ServerSettings::getTier(std::string_view name) const
{
    return impl->getTier(name);
}

void ServerSettings::loadSettingsFromConfig(const Poco::Util::AbstractConfiguration & config)
{
    impl->loadSettingsFromConfig(config);
}

void ServerSettings::addToProgramOptions(Poco::Util::OptionSet & options)
{
    /// Snapshot the options already defined by the daemon and the server (e.g. `config-file`, `pid-file`)
    /// before we start adding new ones - `addOption` may reallocate the underlying storage and invalidate
    /// iterators and references into the set.
    std::vector<std::string> builtin_options;
    for (const auto & option : options)
        builtin_options.push_back(option.fullName());

    const auto & accessor = ServerSettingsTraits::Accessor::instance();
    for (size_t i = 0; i < accessor.size(); ++i)
    {
        const String & name = accessor.getName(i);

        /// A setting named exactly like a built-in option cannot be registered - `addOption` rejects the
        /// duplicate - and it would shadow that option anyway. It remains available in the configuration
        /// file and after the `--` separator.
        ///
        /// The abbreviations of the built-in options, which `Poco::Util::OptionSet` accepts because it
        /// resolves a long option by any unique prefix, do not need such a treatment: the server expands
        /// them into the full option name before the command line is processed (see
        /// `expandBuiltinOptionAbbreviations`), so registering a setting that starts with one of them
        /// (`compiled_expression_cache_size` and the `--co` abbreviation of `--config-file`, every
        /// `logger_*` setting and `--log`, ...) does not make the abbreviation ambiguous.
        if (std::ranges::contains(builtin_options, name))
            continue;

        std::string_view path = accessor.getPath(i);

        /// For settings backed by a dotted config path (e.g. `query_cache_max_entries` ->
        /// `query_cache.max_entries`), bind the option to the path: the components that consume such
        /// settings read the dotted key from the raw configuration, so binding the flat name would
        /// leave them unaffected. Independently of the binding, `argsToConfig` stores the whole
        /// command line under the flat argument names in a higher-priority configuration layer, and
        /// `loadSettingsFromConfig` reads the flat name with precedence over the path, so a value
        /// given after the `--` separator still overrides a direct option for these settings, same
        /// as for the settings without a path.
        std::string binding = path.empty() ? name : std::string(path);

        std::string argument_placeholder = "<" + std::string(accessor.getTypeName(i)) + ">";

        options.addOption(
            Poco::Util::Option(name, "" /* no short name */, std::string(accessor.getDescription(i)))
                .required(false)
                .repeatable(false)
                .argument(argument_placeholder)
                .binding(binding));
    }
}

namespace
{

/// Resolve a long option the same way as `Poco::Util::OptionSet::getOption`: case-insensitively, by the name
/// up to the first `:` or `=`, preferring a full match over a unique partial one. Returns null for an unknown
/// or an ambiguous option.
const Poco::Util::Option * resolveLongOption(const Poco::Util::OptionSet & options, const std::string & name_and_value)
{
    const Poco::Util::Option * resolved = nullptr;
    bool ambiguous = false;
    for (const auto & option : options)
    {
        if (option.matchesFull(name_and_value))
            return &option;
        if (option.matchesPartial(name_and_value))
        {
            ambiguous = resolved != nullptr;
            resolved = &option;
        }
    }
    return ambiguous ? nullptr : resolved;
}

/// Rewrite every option before the `--` separator into the form `--<full name>=<value>` (or `--<full name>`
/// for an option given without a value), resolving it the same way as `Poco::Util::OptionProcessor` does, so
/// that `argsToConfig` records it under the option's own name. `Poco` matches a long option
/// case-insensitively and by a unique prefix, accepts both `:` and `=` between the name and the value,
/// takes the value of a short option from the rest of the argument (`-Lfile`), and takes the value of an
/// option that requires one from the next argument when it is not given inline - while `argsToConfig` only
/// splits on `=` and stores the raw spelling. Without this, a later `--LOGGER_LOG b` or `--logger_log:b`
/// accepted by `Poco` would not be recognized as an occurrence of `logger_log`, and an earlier spelling
/// would win. The arguments after the separator are not options for `Poco` and are kept verbatim.
std::vector<std::string> canonicalizeOptions(const std::vector<std::string> & argv, const Poco::Util::OptionSet & options)
{
    std::vector<std::string> result;
    result.reserve(argv.size());

    const Poco::Util::Option * deferred = nullptr;
    bool options_ended = false;
    for (size_t i = 0; i < argv.size(); ++i)
    {
        const auto & argument = argv[i];

        /// The first argument is the name of the program.
        if (i == 0 || options_ended)
        {
            result.push_back(argument);
            continue;
        }

        if (deferred)
        {
            result.push_back("--" + deferred->fullName() + "=" + argument);
            deferred = nullptr;
            continue;
        }

        if (argument == "--")
        {
            options_ended = true;
            result.push_back(argument);
            continue;
        }

        const Poco::Util::Option * option = nullptr;
        std::optional<std::string> value;
        if (argument.starts_with("--"))
        {
            std::string name_and_value = argument.substr(2);
            option = resolveLongOption(options, name_and_value);
            size_t value_position = name_and_value.find_first_of(":=");
            if (value_position != std::string::npos)
                value = name_and_value.substr(value_position + 1);
        }
        else if (argument.starts_with("-"))
        {
            std::string name_and_value = argument.substr(1);
            for (const auto & candidate : options)
            {
                if (candidate.matchesShort(name_and_value))
                {
                    option = &candidate;
                    break;
                }
            }
            /// Take the value the same way as `Poco::Util::Option::process`: if the argument up to the first
            /// `:` or `=` is a case-insensitive prefix of the full name (e.g. `-C=/path` for `config-file`),
            /// the separator is stripped, otherwise the value is the rest of the argument after the short
            /// name (`-C/path`).
            if (option)
            {
                size_t separator_position = name_and_value.find_first_of(":=");
                size_t name_length = separator_position == std::string::npos ? name_and_value.size() : separator_position;
                if (Poco::icompare(name_and_value, 0, name_length, option->fullName(), 0, name_length) == 0)
                {
                    if (separator_position != std::string::npos)
                        value = name_and_value.substr(separator_position + 1);
                }
                else if (name_and_value.size() > option->shortName().size())
                    value = name_and_value.substr(option->shortName().size());
            }
        }

        if (!option)
            result.push_back(argument);
        else if (value)
            result.push_back("--" + option->fullName() + "=" + *value);
        else if (option->argumentRequired())
            deferred = option;
        else
            result.push_back("--" + option->fullName());
    }

    if (deferred)
        result.push_back("--" + deferred->fullName());

    return result;
}

}

std::vector<std::string> ServerSettings::canonicalizeCommandLine(
    const std::vector<std::string> & argv, const Poco::Util::OptionSet & builtin_options)
{
    Poco::Util::OptionSet all_options(builtin_options);
    addToProgramOptions(all_options);
    return canonicalizeOptions(argv, all_options);
}

void ServerSettings::mirrorCommandLineToConfigPaths(
    const std::vector<std::string> & argv, const Poco::Util::OptionSet & builtin_options, Poco::Util::LayeredConfiguration & config)
{
    /// A setting backed by a nested config key can be given on the command line under two spellings: the
    /// flat setting name (`openssl_server_required_tls_v1_2`, as a direct option or after the `--`
    /// separator) and, after the `--` separator, the nested key itself (`openSSL.server.requireTLSv1_2`),
    /// because `argsToConfig` stores any `--key value` argument verbatim. The two spellings land in
    /// different config keys, `loadSettingsFromConfig` reads the flat name with precedence, and the
    /// components that read the raw configuration instead of `ServerSettings` (e.g. `TLSHandler` reading
    /// `openSSL.server.*`) only look at the nested key - so without the normalization below the "last
    /// occurrence wins" contract would not hold across spellings, and `system.server_settings` and the
    /// actual behaviour of the server would disagree for a mixed invocation such as
    /// `clickhouse-server --openssl_server_required_tls_v1_2 0 -- --openSSL.server.requireTLSv1_2 1`.
    ///
    /// For every such setting, find the last occurrence of either spelling on the command line and publish
    /// the winning value under both keys. Only the command line is inspected here - the configuration file
    /// is deliberately not consulted, because a value that comes from the file must keep being read from
    /// its own (nested) key. Therefore this function has to be called before the configuration file is
    /// loaded, and it parses the command line into a throwaway configuration instead of looking at
    /// `config`, which by then already contains the bindings of the direct options.
    ///
    /// The options before the separator are canonicalized first (see `canonicalizeOptions`), so that every
    /// spelling `Poco` accepts for an option is recognized below.
    Poco::AutoPtr<Poco::Util::LayeredConfiguration> command_line(new Poco::Util::LayeredConfiguration);
    std::vector<std::pair<std::string, std::string>> ordered_args;
    argsToConfig(canonicalizeCommandLine(argv, builtin_options), *command_line, 0, nullptr, &ordered_args);

    /// Both spellings of every affected setting, mapped to the setting's index. Every setting backed by
    /// a config key different from the setting name is affected. This includes `config_file`, whose key
    /// (`config-file`) belongs to the built-in option of the same name: `BaseDaemon::loadConfiguration`
    /// resolves the configuration file from the `config-file` key of the layered configuration, and this
    /// function runs before that, so publishing the winning value under `config-file` makes the flat
    /// spelling (`-- --config_file ...`) actually select the configuration file instead of only being
    /// reported by `system.server_settings` (and consumed by e.g. the relative `hdfs_libhdfs3_conf`
    /// resolution) while the server runs on a different config.
    ///
    /// A built-in option of the application that binds the config key of such a setting is a third spelling
    /// of it: `--log-file` (`-L`) binds `logger.log`, the key of `logger_log`, and `--errorlog-file` (`-E`)
    /// binds `logger.errorlog`, the key of `logger_errorlog`. Poco stores the value of a direct option in
    /// the application layer, where the later of `--logger_log a --log-file b` wins, but the mirrored layer
    /// below has a higher priority - so if the built-in spellings were not recognized here, the value of
    /// `--logger_log` would be published over the later `--log-file` and the earlier occurrence would win.
    const auto & accessor = ServerSettingsTraits::Accessor::instance();
    std::unordered_map<std::string_view, size_t> spellings;
    std::unordered_map<std::string_view, size_t> settings_by_key;
    for (size_t i = 0; i < accessor.size(); ++i)
    {
        std::string_view path = accessor.getPath(i);
        if (path.empty())
            continue;
        spellings[accessor.getName(i)] = i;
        spellings[path] = i;
        settings_by_key[path] = i;
    }

    /// Every spelling of a built-in option before the separator (`-L b`, `--LOG-FILE:b`, ...) reaches
    /// `argsToConfig` under its full name (`log-file`), see `canonicalizeOptions`.
    for (const auto & option : builtin_options)
    {
        auto it = settings_by_key.find(option.binding());
        if (it == settings_by_key.end())
            continue;
        spellings[option.fullName()] = it->second;
    }

    /// The last occurrence on the command line wins, whichever spelling it uses.
    std::unordered_map<size_t, std::string> winning_values;
    for (const auto & [arg_key, arg_value] : ordered_args)
    {
        auto it = spellings.find(arg_key);
        if (it != spellings.end())
            winning_values[it->second] = arg_value;
    }

    if (winning_values.empty())
        return;

    /// The values are published in a configuration layer with a higher priority than the one `argsToConfig`
    /// adds for the whole command line in `BaseDaemon::initialize` (`PRIO_APPLICATION - 100`), so that they
    /// override a losing spelling stored there, and than the configuration file (`PRIO_DEFAULT`), so that
    /// the command line keeps taking precedence over it, also after a configuration reload.
    Poco::AutoPtr<Poco::Util::MapConfiguration> mirrored(new Poco::Util::MapConfiguration);
    for (const auto & [i, value] : winning_values)
    {
        mirrored->setString(accessor.getName(i), value);
        mirrored->setString(std::string(accessor.getPath(i)), value);
    }
    config.add(mirrored, Poco::Util::Application::PRIO_APPLICATION - 200);
}

const std::unordered_set<String> & ServerSettings::allNames()
{
    static const std::unordered_set<String> names = []
    {
        const auto & accessor = ServerSettingsTraits::Accessor::instance();
        std::unordered_set<String> result;
        result.reserve(accessor.size());
        for (size_t i = 0; i < accessor.size(); ++i)
            result.emplace(accessor.getName(i));
        return result;
    }();
    return names;
}

void ServerSettings::checkUnknownSettings(const Poco::Util::AbstractConfiguration & config, const String & config_path, bool skip_check)
{
    /// `skip_check` carries the escape hatch resolved from the layered config (so a command-line
    /// `--skip_check_for_incorrect_settings=1` is honored); `config.getBool` covers the same flag
    /// set inside the validated config file itself.
    if (skip_check || config.getBool("skip_check_for_incorrect_settings", false))
        return;

    /// Collect all known top-level keys from ServerSettings:
    /// - For settings without paths, the setting name itself is the top-level key.
    /// - For settings with paths, the first segment of the path (before any dot) is the top-level key.
    std::unordered_set<String> known_keys;
    {
        ServerSettingsImpl settings;
        for (const auto & setting : settings.all())
        {
            String path{setting.getPath()};
            if (path.empty())
            {
                known_keys.insert(String(setting.getName()));
            }
            else
            {
                auto dot_pos = path.find('.');
                if (dot_pos != String::npos)
                    known_keys.insert(path.substr(0, dot_pos));
                else
                    known_keys.insert(path);
            }
        }
        for (const auto & [alias, _] : ServerSettingsTraits::aliasesToSettings())
            known_keys.insert(String(alias));
    }

    /// Known config sections that have complex/dynamic structure
    /// and cannot be represented as simple scalar ServerSettings.
    /// If you add a new config section, add it here to avoid throwing on unknown config.
    static const std::unordered_set<String> known_complex_sections = {
        /// Network
        "listen_host",
        "interserver_listen_host",

        /// Ports
        "http_port",
        "https_port",
        "tcp_port",
        "tcp_port_secure",
        "mysql_port",
        "postgresql_port",
        "grpc_port",
        "interserver_http_port",
        "interserver_https_port",
        "tcp_with_proxy_port",
        "tcp_ssh_port",
        "arrowflight_port",

        /// Cluster and replication
        "remote_servers",
        "zookeeper",
        "keeper",
        "auxiliary_zookeepers",
        "macros",
        "interserver_http_credentials",
        "replica_group_name",
        "is_shadow_replica",

        /// Storage
        "storage_configuration",
        "backups",
        "compression",
        "encryption_codecs",
        "disk_encrypted_keys",
        "merge_tree",
        "replicated_merge_tree",
        "database_replicated",
        "filesystem_caches",
        "custom_cached_disks_base_directory",
        "custom_local_disks_base_directory",
        "system_tables",

        /// Dictionaries and functions
        "dictionaries_config",
        "user_defined_executable_functions_config",
        "user_defined_executable_function_drivers_config",
        "nb_models",
        /// Definition elements of the files loaded by the three `*_config` globs above;
        /// they are top-level keys when those files are placed in `config.d`.
        "dictionary",
        "function",
        "functions",
        "driver",
        "lemmatizers",
        "path_to_regions_hierarchy_file",
        "path_to_regions_names_files",

        /// Access control
        "users",
        "profiles",
        "quotas",
        "roles",
        "masking_policies",
        "users_config",
        "user_directories",
        "filesystem_isolation_paths",
        "ldap_servers",
        "kerberos",
        "jwt",
        "jwt_authenticators",
        "http_authentication_servers",
        "connections_credentials",
        "custom_settings_prefixes",
        "default_profile",
        "system_profile",
        "buffer_profile",
        "background_profile",
        "access_control_path",
        "access_control_improvements",
        "password_complexity",
        "default_password_type",
        "bcrypt_workfactor",
        "max_bcrypt_workfactor",
        "allow_implicit_no_password",
        "allow_no_password",
        "allow_plaintext_password",

        /// Named collections
        "named_collections",
        "named_collections_storage",

        /// SQL-defined HTTP handlers
        "query_rules_storage",

        /// Networking and protocols
        "protocols",
        "grpc",
        "http_options_response",
        "http_server_default_response",
        "http_forbid_headers",
        "remote_url_allow_hosts",
        "http_handlers",
        "arrowflight",
        "iceberg_rest_catalog",
        "proxy",
        "enable_http_stacktrace",
        "enable_verbose_replicas_status",
        "proto_caps",
        "enable_http_close_session",
        "enable_arrow_close_session",

        /// Monitoring and metrics
        "graphite",
        "send_crash_reports",

        /// System log tables
        "query_log",
        "query_thread_log",
        "part_log",
        "background_schedule_pool_log",
        "trace_log",
        "crash_log",
        "text_log",
        "metric_log",
        "transposed_metric_log",
        "histogram_metric_log",
        "predicate_statistics_log",
        "error_log",
        "filesystem_cache_log",
        "filesystem_read_prefetches_log",
        "s3queue_log",
        "azure_queue_log",
        "asynchronous_metric_log",
        "opentelemetry_span_log",
        "query_views_log",
        "zookeeper_log",
        "session_log",
        "transactions_info_log",
        "processors_profile_log",
        "asynchronous_insert_log",
        "backup_log",
        "blob_storage_log",
        "query_metric_log",
        "dead_letter_queue",
        "zookeeper_connection_log",
        "aggregated_zookeeper_log",
        "iceberg_metadata_log",
        "delta_lake_metadata_log",
        "distributed_cache_log",
        "distributed_cache_server_log",
        "instrumentation_trace_log",
        "default_system_log_flush_policy",
        "create_union_system_log_tables",
        /// Legacy system log section names that older releases (or cloud deployments) read but the
        /// current server does not. A config carried over an upgrade may still contain them
        /// (e.g. `latency_log`, deprecated in favor of `histogram_metric_log`); such sections are
        /// harmless no-ops and must not turn into startup failures.
        "latency_log",
        "query_condition_cache_log",

        /// Other logging
        "query_masking_rules",

        /// Engine-specific
        "kafka",
        "rabbitmq",
        "nats",
        "s3",
        "azure",
        "rocksdb",
        "distributed",
        "mqs",
        "kafka_consumer_hang",
        "iceberg_biglake_metadata_service_hosts",

        /// External bridges
        "library_bridge",
        "odbc_bridge",
        "jdbc_bridge",

        /// The license text. Read directly from the config by the enterprise build and deliberately not
        /// declared as a server setting: a `ServerSettings` entry is returned verbatim by
        /// `system.server_settings` and by `getServerSetting`, and no user needs to read the license.
        "license_file",

        /// Sections used in private builds (shared catalog, distributed cache, stateless workers, cloud readiness)
        "shared_database_catalog",
        "shared_merge_tree",
        "shared_log_pipeline",
        "distributed_cache_client",
        "distributed_cache_server",
        "distributed_query",
        "stateless_worker_client",
        "stateless_worker_server",
        "stateless_worker_discovery_service",
        "_functional_tests_helper_shared_catalog",
        /// Shared-catalog analog of `_functional_tests_helper_database_replicated_replace_args_macros`,
        /// injected into the server config by the private SharedCatalog functional-test setup
        /// (`tests/config/config.d/shared_catalog.xml`).
        "_functional_tests_helper_shared_catalog_replace_args_macros",
        "server_uuid_from_replica_name",
        "cloud",
        "default_user_for_system_dictionaries",
        "default_user_for_backups",

        /// Miscellaneous
        "core_dump",
        "core_path",
        "resources",
        "resources_and_workloads",
        "workload_classifiers",
        "top_level_domains_lists",
        "url_scheme_mappers",
        "tokenizer",
        "dashboards",
        "acme",
        "ai",
        "placement_info",
        "placement",
        "display_name",
        "database_disk",
        "allow_system_allocate_memory",
        "timezone",
        "allow_experimental_transactions",
        "transaction_log",
        "allow_moving_table_directory_to_trash",
        "allow_remove_stale_moving_parts",
        "allow_zookeeper_write",
        "auth_use_forwarded_address",
        "builtin_dictionaries_reload_interval",
        "default_session_timeout",
        "max_session_timeout",
        "keeper_map_path_prefix",
        "keeper_map_keys_limit",
        "user_defined_zookeeper_path",
        "user_defined_path",
        "workload_zookeeper_path",
        "workload_path",
        "warning_supress_regexp",
        "enable_system_unfreeze",
        "disable_insertion_and_mutation",
        "streaming_storage_shutdown_threads",
        "local_disk_check_period_ms",
        "page_cache_size",
        "replicated_merge_tree_paranoid_check_on_drop_range",
        "replicated_merge_tree_paranoid_check_on_startup",
        "test",
        /// Note: a literal top-level `include` key is intentionally NOT allowlisted here.
        /// `ConfigProcessor::doIncludesRecursive` either throws on an `<include>` element that
        /// does not carry exactly one substitution attribute (`incl`, `from_env`, `from_zk`)
        /// or removes the node after expanding it, so `include` can never appear as a key of
        /// the merged config this check inspects. The valid substitution forms are handled
        /// explicitly below by collecting top-level `<include .../>` references from the raw
        /// pre-merge fragments.
        "include_endpoint",
        "ignore_table_dependencies_on_metadata_loading",
        "allow_reserved_database_name_tmp_convert",
        "resource_overload_warnings",
        "distributed_ddl_keeper_max_retries",
        "distributed_ddl_keeper_initial_backoff_ms",
        "distributed_ddl_keeper_max_backoff_ms",

        /// Daemon-level settings (read by `BaseDaemon` before the server starts)
        "umask",
        "pid",
        "pending_signals",

        /// Obsolete settings that may still appear in long-lived configurations
        /// (e.g., cloud installations carrying historical settings). Kept here so
        /// that upgrading installations don't fail to start due to leftover keys.
        "format_alter_operations_with_parentheses",
        /// The CatBoost integration is removed, but a leftover `catboost_lib_path` must not prevent the server from starting.
        "catboost_lib_path",
        /// The `synonyms` function is removed, but a leftover `synonyms_extensions` section must not prevent the server from starting.
        "synonyms_extensions",

        /// Background pool settings (legacy, moved to merge_tree section)
        "background_processing_pool_thread_sleep_seconds",
        "background_processing_pool_thread_sleep_seconds_if_nothing_to_do",
        "background_processing_pool_thread_sleep_seconds_random_part",
        "background_processing_pool_task_sleep_seconds_when_no_work_min",
        "background_processing_pool_task_sleep_seconds_when_no_work_max",
        "background_processing_pool_task_sleep_seconds_when_no_work_multiplier",
        "background_processing_pool_task_sleep_seconds_when_no_work_random_part",
        "background_move_processing_pool_thread_sleep_seconds",
        "background_move_processing_pool_thread_sleep_seconds_if_nothing_to_do",
        "background_move_processing_pool_thread_sleep_seconds_random_part",
        "background_move_processing_pool_task_sleep_seconds_when_no_work_min",
        "background_move_processing_pool_task_sleep_seconds_when_no_work_max",
        "background_move_processing_pool_task_sleep_seconds_when_no_work_multiplier",
        "background_move_processing_pool_task_sleep_seconds_when_no_work_random_part",
        /// Read directly by `Context::getBackgroundStreamingTaskSchedulingSettings`, not via `ServerSettings`.
        "background_streaming_processing_pool_thread_sleep_seconds",
        "background_streaming_processing_pool_thread_sleep_seconds_random_part",
        "background_streaming_processing_pool_thread_sleep_seconds_if_nothing_to_do",
        "background_streaming_processing_pool_task_sleep_seconds_when_no_work_min",
        "background_streaming_processing_pool_task_sleep_seconds_when_no_work_max",
        "background_streaming_processing_pool_task_sleep_seconds_when_no_work_multiplier",
        "background_streaming_processing_pool_task_sleep_seconds_when_no_work_random_part",

        /// Schema inference cache settings
        "schema_inference_cache_max_elements_for_s3",
        "schema_inference_cache_max_elements_for_file",
        "schema_inference_cache_max_elements_for_url",
        "schema_inference_cache_max_elements_for_azure",
        "schema_inference_cache_max_elements_for_hdfs",
        "schema_inference_cache_max_elements_for_sftp",
        "schema_inference_cache_max_elements_for_local",

        /// Config processing
        "include_from",

        /// Startup
        "startup_scripts",
        "fail_points_active",

        /// SSL and security
        "ssh",
        "ssh_server",

        /// Silk fiber runtime
        "silk",

        /// Amber
        "amber",

        /// Testing
        "_functional_tests_helper_database_replicated_replace_args_macros",
    };

    /// Some config sections have user-defined names (e.g., graphite rollup rules, HTTP handlers).
    /// We recognize them by known prefixes: exact match or prefix followed by '_' separator.
    /// This prevents typos like "graphite_rollupTypo" from silently passing.
    /// Do NOT add a blanket `users` prefix here: every legitimate top-level `users_*` key
    /// (`users`, `users_config`, `users_to_ignore_early_memory_limit_check`, ...) is already
    /// covered by `known_keys` (from `ServerSettings`) or by `known_complex_sections`,
    /// and a prefix would silently accept typos like `<users_cnfig>` (typo of `users_config`).
    static const std::vector<String> known_prefixes = {
        "graphite_rollup",
        "http_handlers",
        /// Per-user HDFS client sections: `<hdfs_USERNAME>` where USERNAME is arbitrary
        /// (the global `<hdfs>` section is covered by the `hdfs.libhdfs3_conf` setting path).
        "hdfs",
    };

    /// Normalize a config path to its top-level component: strip at the first unescaped `.` or `[`
    /// so `custom.handlers` -> `custom` and `my_payload[1].field` -> `my_payload`. A backslash
    /// escapes the next character (mirroring `Poco::Util::XMLConfiguration::findNode`, which is how
    /// `config.keys("")` reports a literal dot in a tag name, e.g. `<my.payload>` -> key `my\.payload`,
    /// see `gtest_config_dot.cpp`), so `my\.payload` is one top-level component, not `my` + `.payload`.
    /// The final validation below sees only top-level section names, so every exemption must be
    /// reduced to the top-level component it actually shields.
    auto top_level_component = [](const String & path) -> String
    {
        for (size_t i = 0; i < path.size(); ++i)
        {
            if (path[i] == '\\' && i + 1 < path.size())
            {
                ++i;
                continue;
            }
            if (path[i] == '.' || path[i] == '[')
                return path.substr(0, i);
        }
        return path;
    };

    /// A raw DOM node name imported from an include source (e.g. a tag `<my.payload>`) becomes a
    /// top-level key of the merged config, but the final unknown-key check below compares against the
    /// keys `AbstractConfiguration::keys("")` reports, and `Poco::Util::XMLConfiguration::enumerate`
    /// escapes a literal dot in a tag name as `\.` there (the same escaping `top_level_component`
    /// already accounts for, see `gtest_config_dot.cpp`). Mirror that escaping when recording an
    /// imported tag as an exemption: otherwise a dotted section would be stored raw as `my.payload`
    /// while its top-level key is `my\.payload`, and the valid, in-use key would be wrongly rejected
    /// with `UNKNOWN_ELEMENT_IN_CONFIG`.
    auto escape_dom_name_as_config_key = [](std::string_view name) -> String
    {
        String escaped;
        escaped.reserve(name.size());
        for (char c : name)
        {
            if (c == '.')
                escaped += '\\';
            escaped += c;
        }
        return escaped;
    };

    /// Two distinct concepts, kept in separate sets so they cannot cross-contaminate:
    ///
    ///  - `handler_group_paths`: full config prefixes whose rules we scan for `config://`
    ///    references. A handler group is a *prefix*, not necessarily a top-level section:
    ///    `<protocols><X><handlers>custom.handlers</handlers></X></protocols>` points
    ///    `createHandlerFactory` at the prefix `custom.handlers` (rules live under
    ///    `<custom><handlers>...</handlers></custom>`), whose top-level section is `custom`.
    ///
    ///  - `referenced_top_level_keys`: the actual top-level section names to exempt from the
    ///    final unknown-key check (always normalized via `top_level_component`).
    ///
    /// Mixing the two (as a single `referenced_keys` set once did) lets a `config://` payload
    /// section that merely happens to contain handler-shaped children be re-scanned as if it
    /// were a handler group, whitelisting a second unrelated top-level key — a false negative.
    std::unordered_set<String> handler_group_paths;
    std::unordered_set<String> referenced_top_level_keys;

    /// (a) Handler sections referenced by `<protocols>...<handlers>NAME</handlers>...</protocols>`.
    /// Only HTTP protocol endpoints actually consult `handlers` (see `buildProtocolStackFromConfig`
    /// in `Server.cpp`), so gate the allowlist on `type == "http"` to keep typos in non-HTTP
    /// protocols rejected. The referenced value is a config *prefix*: scan it in full, but exempt
    /// only its top-level component.
    if (config.has("protocols"))
    {
        Poco::Util::AbstractConfiguration::Keys protocols;
        config.keys("protocols", protocols);
        for (const auto & proto : protocols)
        {
            String type_key = "protocols." + proto + ".type";
            if (!config.has(type_key) || config.getString(type_key) != "http")
                continue;
            String handlers_key = "protocols." + proto + ".handlers";
            if (config.has(handlers_key))
            {
                String handler_section = config.getString(handlers_key);
                /// `createHTTPHandlerFactory` consults the named handler prefix only when it
                /// actually exists (`config.has(handler_section)`); otherwise it falls back to
                /// the default `http_handlers` and never reads the named section. Exempting the
                /// top-level component when the referenced prefix is absent would whitelist a
                /// misspelled or missing section the server does not consume — a false negative
                /// (e.g. `<handlers>custom.handlers</handlers>` while the config only has
                /// `<custom><typo>...</typo></custom>`, so `custom.handlers` does not exist and
                /// the top-level `<custom>` is a genuine unknown key). Gate the exemption (and
                /// the `config://` scan below) on the prefix existing, mirroring the consumer.
                if (!handler_section.empty() && config.has(handler_section))
                {
                    handler_group_paths.insert(handler_section);
                    referenced_top_level_keys.insert(top_level_component(handler_section));
                }
            }
        }
    }

    /// Also scan the default `http_handlers` group for `config://` references. The HTTP handler
    /// factory (`createHTTPHandlerFactory`) consults exactly two handler groups: the default
    /// `http_handlers`, and the group named by an HTTP protocol's `<handlers>` (already added
    /// above from the `protocols` block). Any *other* top-level `http_handlers*` section is dead
    /// config the server never reads, so exempting a `config://` payload it references would
    /// whitelist a genuinely unknown top-level key that no server code consumes — a false negative
    /// (e.g. a stray `<http_handlers_alt>` block referencing `config://<typo>` would mask the typo).
    /// Mirror the consumer and scan only the default group here (it is itself exempt as a top-level
    /// key via `known_complex_sections`/`known_prefixes`; it only needs to enter
    /// `handler_group_paths` for the `config://` scan below).
    if (config.has("http_handlers"))
        handler_group_paths.insert("http_handlers");

    /// (b) Top-level keys referenced by `config://` inside HTTP handler sections.
    /// Only a handler of `type == "static"` consumes a `config://` reference, and it reads
    /// it exclusively from `handler.response_content` (see `createStaticHandlerFactory` and
    /// `StaticRequestHandler`). Exempting any other field, or `response_content` on a
    /// non-static handler (e.g. `redirect`, which ignores it), would whitelist a top-level
    /// key that no server code reads — a false negative that lets a genuinely unknown
    /// section pass validation. So gate the scan on the handler type and the single
    /// consumed field. We iterate only the known handler-group prefixes, never the growing
    /// exemption set, so a discovered payload key can never be mistaken for a handler group.
    {
        static const String config_prefix = "config://";
        for (const auto & group : handler_group_paths)
        {
            if (!config.has(group))
                continue;
            Poco::Util::AbstractConfiguration::Keys rules;
            config.keys(group, rules);
            for (const auto & rule : rules)
            {
                String type_path = group + "." + rule + ".handler.type";
                if (!config.has(type_path) || config.getString(type_path) != "static")
                    continue;
                String path = group + "." + rule + ".handler.response_content";
                if (!config.has(path))
                    continue;
                String value = config.getString(path);
                if (value.starts_with(config_prefix))
                {
                    /// `StaticRequestHandler::writeResponse` reads the referenced path with
                    /// `getString(referenced_path, "Ok.\n")`: when the full path is absent it
                    /// serves the default `Ok.\n` and never consumes the referenced section. So a
                    /// `config://payload.suffix` whose exact path `payload.suffix` does not exist
                    /// must not exempt the top-level `<payload>` — doing so would whitelist a
                    /// section no server code reads (a false negative). Exempt the top-level
                    /// component only when the full referenced path exists, mirroring the consumer.
                    String referenced_path = value.substr(config_prefix.size());
                    if (!referenced_path.empty() && config.has(referenced_path))
                    {
                        String ref = top_level_component(referenced_path);
                        if (!ref.empty())
                            referenced_top_level_keys.insert(ref);
                    }
                }
            }
        }
    }

    /// (c) Top-level keys that act as substitution sources for `<elem incl="X"/>` references.
    /// An `incl` attribute is resolved by `ConfigProcessor` *exclusively* from the
    /// `<include_from>` source document (see `doIncludesRecursive`: the lookup is
    /// `getRootNode(include_from)->getNodeByPath(name)`), never from arbitrary top-level keys
    /// of the merged config. The substitution replaces the *contents* of the referencing
    /// element while the element keeps its own name, so an `incl` source tag becomes a
    /// top-level key of the merged config only when the source file is itself merged — i.e.
    /// when the `<include_from>` source is placed under `config.d/`.
    ///
    /// We therefore derive the exemption from the *actual* top-level tags of the parsed
    /// `<include_from>` source, not from `incl` attribute names: keying off the reference name
    /// alone would exempt an unrelated top-level key that merely happens to share a name with
    /// some `incl` reference (even when no such tag exists in the real source), masking exactly
    /// the typo/misplaced-section class this check is meant to catch.
    ///
    /// The `<include_from>` directive may live in either the main config or the users config
    /// (or any `*.d/*` fragment merged into them), so scan all standard config files to collect
    /// the source paths, then exempt every top-level tag of each parsed source.
    {
        /// Use the same enlarged name pool as `ConfigProcessor`: a default-sized pool overflows on
        /// files with many unique element names (e.g. a users config with thousands of users),
        /// aborting the scan of a file `ConfigProcessor` itself parses fine. The size is prime
        /// because `Poco::XML::NamePool` uses a bad hash function internally, and its size was
        /// prime by default.
        Poco::AutoPtr<Poco::XML::NamePool> name_pool(new Poco::XML::NamePool(65521));
        Poco::XML::DOMParser dom_parser(name_pool);
        std::unordered_set<std::string> include_from_paths;

        /// The server-side `<include_from>` substitution source(s): the single merged value that
        /// `ConfigProcessor` actually uses, plus the server's default substitution source. This is
        /// derived from the merged `config` below, *never* from the raw pre-merge fragments: a
        /// `config.d` fragment may `replace`/`remove` the main config's `<include_from>`, so only the
        /// merged value reflects the source `ConfigProcessor` consults (see `processConfig`, which
        /// reads the single merged `<include_from>` node). `ConfigProcessor` resolves a top-level
        /// server `<include incl="X"/>` only against this server source, never against the users
        /// config's — so top-level include refs must be resolved against it only. Resolving them
        /// against a users-config `<include_from>` source, or against a stale/overridden pre-merge
        /// source, would let a genuinely unknown top-level server key pass validation merely because
        /// that other source happens to define a node of the referenced name.
        std::unordered_set<std::string> server_include_from_paths;

        /// Reference names of *top-level* `<include incl="X"/>` elements found in the server config
        /// (the main config or a merged `config.d`/`conf.d` fragment). `ConfigProcessor` expands such
        /// an element by inserting the *children* of node `X` (resolved from the `<include_from>`
        /// source) into the root, so those child tags become real top-level keys of the merged config
        /// even when the source is external and not merged. Collected only from server-config files
        /// (never the users config, whose `<include>` targets a separate tree).
        ///
        /// Known limitation (deliberately fail-open): these references are collected as the *union* of
        /// the top-level `<include .../>` elements seen across the raw pre-merge fragments; the merge's
        /// `replace`/`remove` semantics on the `<include>` element itself are not replayed. Unlike
        /// `<include_from>` (whose single merged value survives on the `config` object and is read back
        /// below), a top-level `<include>` element is *expanded and removed* during processing, so the
        /// merged `config` no longer contains it and there is nothing to read back — a faithful
        /// reconstruction would have to replay `ConfigProcessor::merge` (where every `<include>`
        /// collapses to one merge identifier and is consumed positionally). The union therefore
        /// over-approximates: if a later fragment `replace`s or `remove`s a top-level `<include>`, the
        /// old reference is still resolved and its imported keys stay exempt. This only ever *widens*
        /// the exemption set (a rare false negative — an unknown key colliding with a no-longer-imported
        /// name passes), never rejects a valid config, so it fails open; tightening it is intentionally
        /// left to a full merge replay rather than a partial one that could refuse to start a valid
        /// config.
        std::unordered_set<Poco::XML::XMLString> top_level_include_refs;

        /// Whether a server-config file contains a *top-level* `<include from_zk="..."/>`. Such an
        /// element imports the children of a ZooKeeper node as top-level keys, but resolving it would
        /// need a ZooKeeper connection at config-validation time (before `<zookeeper>` itself is
        /// validated), so the imported keys cannot be determined here — the check bails out below.
        /// Same fail-open over-approximation as `top_level_include_refs` above: a later fragment that
        /// `remove`s the `<include from_zk=.../>` is not replayed, so the whole check may still be
        /// skipped even though the merged config imports nothing from ZooKeeper — again only ever
        /// widening what is tolerated, never rejecting a valid config.
        bool has_unresolvable_top_level_from_zk_include = false;

        /// Canonicalize paths so that symlinks (e.g. a symlinked `/etc/clickhouse-server`) and
        /// relative segments do not defeat the merge-set membership test below.
        auto to_canonical = [](const fs::path & p) -> std::string
        {
            std::error_code ec;
            fs::path c = fs::weakly_canonical(p, ec);
            return ec ? p.string() : c.string();
        };

        /// Canonical paths of the files whose top-level tags actually become top-level keys of the
        /// *validated* (main server) config — i.e. the main config and the `config.d`/`conf.d`
        /// fragments `ConfigProcessor` merges into it. The users config is a separate tree that is
        /// not merged into the server config, so it is intentionally excluded here.
        std::unordered_set<std::string> merge_files;

        /// A scanned *server*-config file that exists but is not a regular file (e.g. a pipe such as
        /// `/dev/fd/X`). `ConfigProcessor::parseConfig` explicitly accepts such a path, but it cannot
        /// be re-read here (see the bail-out below), so the scan cannot see its `<include .../>`
        /// directives and the whole check is skipped — fail open, never refuse to start a valid config.
        ///
        /// Only *server*-config files set this: they are the files whose top-level tags (and whose
        /// `<include .../>` expansions) become top-level keys of the validated config. A non-regular
        /// *users* config is a separate tree that contributes no top-level server key, so it must not
        /// disable validation of the server config — see the warning at its scan site below.
        std::string non_regular_server_config_path;

        /// A scanned *users*-config file that exists but is not a regular file. Recorded only to warn:
        /// unlike a server-config file it contributes no top-level server key, so the check keeps
        /// running (see the warning at the scan site below).
        std::string non_regular_users_config_path;

        /// Whether the active users config (or a fragment merged into it) declares
        /// `<include_from from_zk="..."/>`. `ConfigProcessor` resolves that substitution against
        /// ZooKeeper (`processConfig` runs `doIncludesRecursive` on the `<include_from>` node itself
        /// before reading its value), which is impossible here — validation runs before `<zookeeper>`
        /// is itself validated. The users-side substitution source is therefore unknown, so a source
        /// file kept under `config.d`/`conf.d` (whose top-level tags would otherwise be exempted
        /// below) could be rejected as unknown. Bail out instead — fail open, exactly like the
        /// unresolvable top-level `<include from_zk=.../>` case.
        bool has_unresolvable_users_include_from_from_zk = false;

        /// One raw top-level `<include_from>` sibling of one users-config file, before the
        /// users-config merge. `UsersConfigAccessStorage::load` feeds each active users config
        /// through its own `ConfigProcessor`, which merges the file with its `users.d`/`conf.d`
        /// fragments *first* and only then reads the single merged `<include_from>` — so a later
        /// fragment can `replace` or `remove` an earlier source, and a file may carry several
        /// `<include_from>` siblings (e.g. a `remove` followed by a fresh declaration, which the
        /// merger appends after dropping the old node). Record every sibling of every file, in
        /// document order, and let the caller replay the merger's semantics over the whole chain;
        /// unioning the raw pre-merge values instead would keep a stale/overridden source, letting
        /// it exempt an unrelated unknown server key (or latch an already-removed `from_zk`
        /// bail-out), while reading only the first sibling per file would lose a source that a
        /// later sibling of the same file re-declares.
        struct UsersIncludeFromDecl
        {
            bool has_remove = false;
            bool has_replace = false;
            String text;
            bool has_from_env = false;
            String from_env_name;
            bool has_from_zk = false;
            /// The merge identity of the node: `mergeRecursive` pairs a fragment element with an
            /// element of the accumulated tree that has the same name and the same
            /// non-substitution, non-`remove`/`replace` attributes (see `getElementIdentifier`),
            /// so two `<include_from>` nodes whose remaining attributes differ never merge.
            String merge_identity;
        };

        /// Returns true iff the file is an actual merge candidate — i.e. it exists, parses, and has
        /// a root the merger accepts. Only such files contribute their top-level tags to the merged
        /// config, so only they belong in `merge_files`. When `is_server_file` is set, also collects
        /// any top-level `<include incl="X"/>` reference name; otherwise records the file's raw
        /// top-level `<include_from>` siblings into `users_include_from` for the caller to fold.
        auto scan_file = [&](const fs::path & p, bool is_server_file, std::vector<UsersIncludeFromDecl> * users_include_from = nullptr) -> bool
        {
            if (!fs::exists(p))
                return false;
            if (!fs::is_regular_file(p))
            {
                if (is_server_file)
                    non_regular_server_config_path = p.string();
                else
                    non_regular_users_config_path = p.string();
                return false;
            }
            try
            {
                Poco::AutoPtr<Poco::XML::Document> doc = ConfigProcessor::parseConfig(p.string(), dom_parser);
                if (!doc)
                    return false;
                /// Align with `ConfigProcessor::merge`: it merges only files whose root matches the
                /// main config root (`clickhouse` and `yandex` are treated as equivalent). A fragment
                /// with any other root is not merged, so its top-level tags never become top-level
                /// keys of the validated config — it must not enter `merge_files`, and walking it
                /// would inject bogus `incl` references and mask real typos in the merged config.
                auto * root = doc->documentElement();
                if (!root)
                    return false;
                const auto & root_name = root->nodeName();
                if (root_name != "clickhouse" && root_name != "yandex")
                    return false;
                /// Pick up a top-level `<include_from>` so we can later parse the source.
                /// Also resolve `from_env="VAR"` substitutions, which leave `innerText()` empty
                /// in the raw XML (the value lives in the environment, not the document).
                /// From server-config files also pick up top-level `<include incl="X"/>` reference
                /// names, whose expansion imports `<X>`'s children as top-level keys (see above).
                for (auto * child = root->firstChild(); child; child = child->nextSibling())
                {
                    if (child->nodeType() != Poco::XML::Node::ELEMENT_NODE)
                        continue;
                    if (child->nodeName() == "include_from")
                    {
                        /// Server-side `<include_from>` is intentionally NOT collected from these raw
                        /// pre-merge fragments: a `config.d`/`conf.d` fragment may `replace`/`remove`
                        /// the main config's `<include_from>`, so only the single merged value (read
                        /// from the merged `config` below) reflects the source `ConfigProcessor`
                        /// actually uses. Unioning the raw pre-merge sources here would keep a
                        /// stale/overridden source, causing false negatives (the stale source
                        /// whitelists an unknown key). The users config is a separate
                        /// `ConfigProcessor` invocation whose merged `<include_from>` is not exposed
                        /// on the server `config`, so record its raw declarations for the caller to
                        /// replay the merge across the users config's own fragment chain. Every
                        /// sibling matters, not just the first: the merger walks a fragment's
                        /// siblings in document order, so e.g. an `<include_from remove="remove"/>`
                        /// followed by a plain `<include_from>` drops the old node and appends the
                        /// new one, which then becomes the first — and hence effective — node that
                        /// `processConfig` later reads via `getNodeByPath`.
                        if (is_server_file)
                            continue;
                        if (users_include_from)
                        {
                            auto * elem = static_cast<Poco::XML::Element *>(child);
                            UsersIncludeFromDecl decl;
                            decl.has_remove = elem->hasAttribute("remove");
                            decl.has_replace = elem->hasAttribute("replace");
                            decl.text = child->innerText();
                            decl.has_from_env = elem->hasAttribute("from_env");
                            if (decl.has_from_env)
                                decl.from_env_name = elem->getAttribute("from_env");
                            decl.has_from_zk = elem->hasAttribute("from_zk");

                            Poco::AutoPtr<Poco::XML::NamedNodeMap> attrs(elem->attributes());
                            std::vector<std::pair<String, String>> identity_attrs;
                            for (const auto * attr = attrs->item(0); attr; attr = attr->nextSibling())
                            {
                                const auto & attr_name = attr->nodeName();
                                if (attr_name == "remove" || attr_name == "replace"
                                    || std::find(
                                           ConfigProcessor::SUBSTITUTION_ATTRS.begin(),
                                           ConfigProcessor::SUBSTITUTION_ATTRS.end(),
                                           attr_name)
                                        != ConfigProcessor::SUBSTITUTION_ATTRS.end())
                                    continue;
                                identity_attrs.emplace_back(attr_name, attr->getNodeValue());
                            }
                            ::sort(identity_attrs.begin(), identity_attrs.end());
                            for (const auto & [attr_name, attr_value] : identity_attrs)
                            {
                                decl.merge_identity += attr_name;
                                decl.merge_identity += '\0';
                                decl.merge_identity += attr_value;
                                decl.merge_identity += '\0';
                            }

                            users_include_from->push_back(std::move(decl));
                        }
                    }
                    else if (is_server_file && child->nodeName() == "include")
                    {
                        /// A top-level `<include .../>` is expanded by `doIncludesRecursive` by
                        /// importing the *children* of the referenced node into the root, so those
                        /// child tags become real top-level keys of the merged config. `<include>`
                        /// accepts exactly one of the substitution attributes `incl`, `from_env`,
                        /// `from_zk` (see `ConfigProcessor::SUBSTITUTION_ATTRS`); mirror all three so
                        /// none of them makes a previously valid config rejected as unknown.
                        auto * elem = static_cast<Poco::XML::Element *>(child);
                        if (elem->hasAttribute("incl"))
                        {
                            /// Resolved later against each `<include_from>` source (a lookup table),
                            /// exactly as `doIncludesRecursive` resolves an `incl` reference.
                            auto ref = elem->getAttribute("incl");
                            if (!ref.empty())
                                top_level_include_refs.insert(std::move(ref));
                        }
                        else if (elem->hasAttribute("from_env"))
                        {
                            /// `from_env` is fully resolvable here: the processor wraps the environment
                            /// variable's value as `<from_env>VALUE</from_env>` and imports its
                            /// children, so parse it the same way and exempt those imported keys.
                            const auto & env_name = elem->getAttribute("from_env");
                            if (const char * env_val = clickhouseGetEnv(env_name.c_str()))
                            {
                                try
                                {
                                    Poco::AutoPtr<Poco::XML::Document> env_doc
                                        = dom_parser.parseString("<from_env>" + std::string{env_val} + "</from_env>");
                                    if (auto * env_root = env_doc ? env_doc->documentElement() : nullptr)
                                    {
                                        for (auto * c = env_root->firstChild(); c; c = c->nextSibling())
                                        {
                                            if (c->nodeType() == Poco::XML::Node::ELEMENT_NODE)
                                                referenced_top_level_keys.insert(escape_dom_name_as_config_key(c->nodeName()));
                                        }
                                    }
                                }
                                catch (...) // NOLINT(bugprone-empty-catch)
                                {
                                    /// A malformed value would already have failed `ConfigProcessor`
                                    /// before validation is reached; tolerate it here. Ok.
                                }
                            }
                        }
                        else if (elem->hasAttribute("from_zk"))
                        {
                            /// `from_zk` imports the children of a ZooKeeper node, which cannot be
                            /// resolved without a live connection at config-validation time. Record it
                            /// so the check bails out rather than falsely rejecting the imported keys.
                            has_unresolvable_top_level_from_zk_include = true;
                        }
                    }
                }
                return true;
            }
            catch (...) // NOLINT(bugprone-empty-catch)
            {
                /// Best-effort scan: ignore parse failures (broken or non-config XML in the dir). Ok.
                return false;
            }
        };

        /// Scan the main config and every fragment `ConfigProcessor` actually merges into it.
        /// Mirror `ConfigProcessor::getConfigMergeFiles` (it merges `<config-name>.d` and legacy
        /// `conf.d`, accepting `.xml`, `.conf`, `.yaml`, and `.yml`) instead of hard-coding
        /// `config.d` with an `.xml`/`.yaml` filter — otherwise a substitution source kept in a
        /// `.conf` file or a `conf.d` directory would be missed and the merged config rejected.
        /// A file enters `merge_files` only when `scan_file` confirms the merger would merge it
        /// (matching root), so a fragment the merger would skip cannot exempt its top-level tags.
        fs::path config_dir = fs::path(config_path).remove_filename();
        if (scan_file(config_path, /*is_server_file=*/true))
            merge_files.insert(to_canonical(config_path));
        for (const auto & merge_file : ConfigProcessor::getConfigMergeFiles(config_path))
        {
            if (scan_file(merge_file, /*is_server_file=*/true))
                merge_files.insert(to_canonical(merge_file));
        }

        /// The single active server `<include_from>` source is the *merged* one. `ConfigProcessor`
        /// reads exactly one `<include_from>` node from the merged config (with `from_env`/`from_zk`
        /// already resolved), so the merged `config` is the authoritative — not merely fallback —
        /// source here: it is the value that survives any `config.d` `replace`/`remove` of the main
        /// config's `<include_from>`.
        if (String resolved_include_from = config.getString("include_from", ""); !resolved_include_from.empty())
        {
            /// `config` is the merged *server* config, so this is a server-side source.
            server_include_from_paths.insert(resolved_include_from);
            include_from_paths.insert(std::move(resolved_include_from));
        }

        /// Resolve the *active* users config path exactly as `AccessControl::addStoragesFromMainConfig`
        /// does, so we never pull `incl`/`include_from` exemptions from an inactive users config tree
        /// (which would let a real unknown top-level server-config key slip through):
        ///   - explicit `<users_config>`: resolve a relative path against the main config dir;
        ///   - empty `<users_config>` and no `<user_directories>`: the main config doubles as the
        ///     users config (`config_path`), which is already scanned above;
        ///   - empty `<users_config>` with `<user_directories>`: there is no users config file at all.
        String users_config_value = config.getString("users_config", "");
        bool has_user_directories = config.has("user_directories");
        std::vector<fs::path> users_paths;
        if (users_config_value.empty())
        {
            if (!has_user_directories)
                users_paths.emplace_back(config_path);
        }
        else
        {
            fs::path users_path{users_config_value};
            if (users_path.is_relative() && fs::exists(config_dir / users_path))
                users_path = config_dir / users_path;
            users_paths.push_back(std::move(users_path));
        }

        /// `<user_directories>` adds *more* active users config files, and
        /// `addStoragesFromUserDirectoriesConfig` loads each of them with its own `ConfigProcessor`
        /// invocation, which honors that file's own `<include_from>`. Mirror the entry types it maps to
        /// `UsersConfigAccessStorage` (`users_xml` — its storage type — plus the `users.xml` and
        /// `users_config` aliases, with the `[N]` suffix Poco appends to repeated keys stripped, exactly
        /// as that function does) and the same relative-path resolution, so a substitution source
        /// named by such a users file — and itself merged into the server config from `config.d`/`conf.d`
        /// — is not mistaken for an unknown top-level key. The stock `programs/server/config.xml` uses
        /// exactly this path, so missing it would reject valid configs.
        if (has_user_directories)
        {
            Strings keys_in_user_directories;
            config.keys("user_directories", keys_in_user_directories);
            for (const String & key_in_user_directories : keys_in_user_directories)
            {
                String type = key_in_user_directories;
                if (size_t bracket_pos = type.find('['); bracket_pos != String::npos)
                    type.resize(bracket_pos);
                if (type != "users_xml" && type != "users.xml" && type != "users_config")
                    continue;
                String path = config.getString("user_directories." + key_in_user_directories + ".path", "");
                if (path.empty())
                    continue;
                fs::path users_path{path};
                if (users_path.is_relative() && fs::exists(config_dir / users_path))
                    users_path = config_dir / users_path;
                users_paths.push_back(std::move(users_path));
            }
        }

        /// Scan every active users config and the fragments merged into it, unless it is the main
        /// config (already scanned). Fold each config's raw `<include_from>` declarations into the
        /// single *effective* value its own `ConfigProcessor` invocation would read from the merged
        /// tree, replaying `mergeRecursive`'s semantics across the fragment chain over an ordered
        /// model of the merged tree's `<include_from>` nodes: `remove` erases the paired node,
        /// `replace` substitutes it in place, a default merge edits it in place, and an unpaired
        /// fragment node is appended at the end. `processConfig` then reads the *first* surviving
        /// node (`getNodeByPath`). Only that effective source may exempt keys or trigger the
        /// `from_zk` bail-out — a stale, overridden source must do neither, and a source
        /// re-declared by a later sibling of the same fragment must not be lost.
        for (const auto & users_path : users_paths)
        {
            if (users_path == fs::path(config_path))
                continue;

            /// The `<include_from>` elements of the merged users-config tree, in document order.
            std::vector<UsersIncludeFromDecl> merged_include_from_nodes;

            auto fold_users_file = [&](const fs::path & users_file, bool is_merge_fragment)
            {
                std::vector<UsersIncludeFromDecl> decls;
                if (!scan_file(users_file, /*is_server_file=*/false, &decls))
                    return;

                if (!is_merge_fragment)
                {
                    /// The users config itself is the merge *base*: `mergeRecursive` interprets
                    /// `remove`/`replace` only on the fragment side, so the base file's own nodes
                    /// simply seed the tree in document order, attributes uninterpreted.
                    for (auto & decl : decls)
                    {
                        decl.has_remove = false;
                        decl.has_replace = false;
                        merged_include_from_nodes.push_back(std::move(decl));
                    }
                    return;
                }

                /// Replay `mergeRecursive` for this fragment: it indexes the tree's nodes once (a
                /// multimap in document order), then walks the fragment's siblings in document
                /// order; each sibling pairs with the first not-yet-paired tree node of the same
                /// merge identity. Nodes appended by this same fragment are not in the index, so a
                /// later sibling of the same fragment cannot merge into them.
                const size_t matchable_count = merged_include_from_nodes.size();
                std::vector<char> paired(matchable_count, 0);
                std::vector<char> erased(matchable_count, 0);
                for (auto & decl : decls)
                {
                    size_t match = matchable_count;
                    for (size_t i = 0; i < matchable_count; ++i)
                    {
                        if (!paired[i] && merged_include_from_nodes[i].merge_identity == decl.merge_identity)
                        {
                            match = i;
                            break;
                        }
                    }
                    if (match == matchable_count)
                    {
                        /// No pair in the tree: a `remove` is dropped, anything else (including a
                        /// dangling `replace`) is appended as-is at the end.
                        if (!decl.has_remove)
                        {
                            decl.has_remove = false;
                            decl.has_replace = false;
                            merged_include_from_nodes.push_back(std::move(decl));
                        }
                        continue;
                    }
                    paired[match] = 1;
                    UsersIncludeFromDecl & target = merged_include_from_nodes[match];
                    if (decl.has_remove)
                    {
                        erased[match] = 1;
                    }
                    else if (decl.has_replace)
                    {
                        decl.has_remove = false;
                        decl.has_replace = false;
                        target = std::move(decl);
                    }
                    else
                    {
                        /// Default merge edits the paired node in place: `mergeRecursive` strips
                        /// the target's non-whitespace text and appends the fragment's, so the
                        /// fragment's text always wins (even when empty). When the fragment node
                        /// carries a value, the target's substitution attributes are removed
                        /// (`SUBSTITUTION_ATTRS`); `mergeAttributes` then overlays the fragment
                        /// node's attributes on whatever remains.
                        target.text = decl.text;
                        if (!decl.text.empty())
                        {
                            target.has_from_env = false;
                            target.from_env_name.clear();
                            target.has_from_zk = false;
                        }
                        if (decl.has_from_env)
                        {
                            target.has_from_env = true;
                            target.from_env_name = decl.from_env_name;
                        }
                        if (decl.has_from_zk)
                            target.has_from_zk = true;
                    }
                }
                /// Drop the nodes this fragment removed, preserving the order of the survivors
                /// (appended nodes sit past `matchable_count` and are never erased here).
                for (size_t i = matchable_count; i > 0;)
                {
                    --i;
                    if (erased[i])
                        merged_include_from_nodes.erase(merged_include_from_nodes.begin() + i);
                }
            };
            fold_users_file(users_path, /*is_merge_fragment=*/false);
            for (const auto & merge_file : ConfigProcessor::getConfigMergeFiles(users_path.string()))
                fold_users_file(merge_file, /*is_merge_fragment=*/true);

            if (merged_include_from_nodes.empty())
                continue;

            /// Resolve the effective declaration — the first surviving node, which is what
            /// `processConfig` reads via `getNodeByPath` — exactly like `doIncludesRecursive`
            /// resolves the merged node: a literal value wins; otherwise `from_env` is resolvable
            /// here, while `from_zk` cannot be resolved at config-validation time, so record it and
            /// bail out below rather than risk rejecting the source's top-level tags — fail open,
            /// never refuse to start a valid config.
            const UsersIncludeFromDecl & effective_include_from = merged_include_from_nodes.front();
            String src = effective_include_from.text;
            if (src.empty())
            {
                if (effective_include_from.has_from_env)
                {
                    if (const char * env_val = clickhouseGetEnv(effective_include_from.from_env_name.c_str()))
                        src = env_val;
                }
                else if (effective_include_from.has_from_zk)
                {
                    has_unresolvable_users_include_from_from_zk = true;
                }
            }
            if (!src.empty())
                include_from_paths.insert(std::move(src));
        }

        /// `ConfigProcessor::parseConfig` accepts a non-regular config path (it has an explicit
        /// carve-out: "Suppose non regular file parsed as XML, such as pipe: /dev/fd/X"), so the
        /// server can legitimately be started with e.g. `--config-file=/dev/fd/N`. Such a file cannot
        /// be re-read by the scan above: the processor has already consumed it (a drained pipe
        /// re-parses as empty and diverges from what the processor saw) and opening a FIFO for reading
        /// blocks until a writer appears. The scan therefore misses its top-level `<include .../>`
        /// directives — which `ConfigProcessor` already expanded and removed, so the merged config
        /// contains the imported keys while nothing records that they were imported — and an
        /// unrecognized top-level key would be rejected even though the very same config was valid
        /// before this check existed. Skip the whole check in this rare case — fail open, exactly like
        /// a non-regular `<include_from>` source below — and log so a genuine typo remains visible.
        ///
        /// Scoped to *server*-config files on purpose: the users config is a separate
        /// `ConfigProcessor` tree that contributes no top-level key to the validated server config, so
        /// a non-regular `users_config` must not silence the check for the whole server config (a typo
        /// such as `<max_thred_pool_size>` in `config.xml` has to stay visible).
        if (!non_regular_server_config_path.empty())
        {
            LOG_WARNING(
                getLogger("ServerSettings"),
                "Not checking for unknown config options in '{}': the config file '{}' is not a regular "
                "file, so the top-level keys its <include> directives contribute cannot be determined "
                "at config-validation time.",
                config_path,
                non_regular_server_config_path);
            return;
        }

        /// A users config that is not a regular file cannot be re-read either, so a users-side
        /// `<include_from>` it declares stays invisible. Unlike a server-config file it contributes no
        /// top-level server key, so keep validating; the only thing lost is the exemption for the
        /// top-level tags of a substitution source that both that users config points at *and* is
        /// itself merged into the server config. Warn so such a setup is diagnosable — the fix is
        /// `<skip_check_for_incorrect_settings>` — rather than disabling the check for everything.
        if (!non_regular_users_config_path.empty())
        {
            LOG_WARNING(
                getLogger("ServerSettings"),
                "The users config file '{}' is not a regular file, so its <include_from> directives "
                "cannot be read at config-validation time. Still checking '{}' for unknown config "
                "options; use <skip_check_for_incorrect_settings> if this rejects a valid config.",
                non_regular_users_config_path,
                config_path);
        }

        /// The users-side `<include_from>` path itself comes from ZooKeeper, so the substitution source
        /// — and hence the set of top-level tags it legitimately contributes — cannot be determined
        /// here. Skip the whole check, mirroring the top-level `<include from_zk=.../>` bail-out below.
        if (has_unresolvable_users_include_from_from_zk)
        {
            LOG_WARNING(
                getLogger("ServerSettings"),
                "Not checking for unknown config options in '{}': the users config contains "
                "<include_from from_zk=.../>, whose substitution source cannot be resolved without a "
                "ZooKeeper connection at config-validation time.",
                config_path);
            return;
        }

        /// A top-level `<include from_zk="..."/>` in the server config imports the children of a
        /// ZooKeeper node as top-level keys, but resolving it needs a ZooKeeper connection that is
        /// unavailable at config-validation time (it runs before `<zookeeper>` is validated and, on
        /// the initial load, before any connection exists). The set of legitimately imported keys
        /// therefore cannot be determined, so rejecting an unrecognized top-level key would be a
        /// false positive for a previously valid config. Skip the whole check in this rare case —
        /// fail open, never refuse to start a valid config — and log so a genuine typo remains
        /// visible. `<skip_check_for_incorrect_settings>` is not required for such setups.
        if (has_unresolvable_top_level_from_zk_include)
        {
            LOG_WARNING(
                getLogger("ServerSettings"),
                "Not checking for unknown config options in '{}': it contains a top-level "
                "<include from_zk=.../>, whose imported top-level keys cannot be resolved without a "
                "ZooKeeper connection at config-validation time.",
                config_path);
            return;
        }

        for (const auto & include_from_path : include_from_paths)
        {
            if (!fs::exists(include_from_path))
                continue;

            /// A source's own top-level tags become top-level keys of the merged config only when
            /// the source file is itself merged into the server config (it lives under
            /// `config.d`/`conf.d`, so `ConfigProcessor` copies its top-level children into the
            /// loaded config). An external `<include_from>` source that is *only* a substitution
            /// lookup table contributes no top-level key of its own —
            /// `ConfigProcessor::processIncludes` reads it solely to resolve `incl` references — so
            /// exempting its tags would let a genuinely unknown top-level key pass merely because the
            /// lookup table happens to define a tag of the same name, masking exactly the typo /
            /// misplaced-section class this check catches. The one way an external source *does*
            /// contribute a top-level key is a top-level `<include incl="X"/>`, handled below.
            const bool source_is_merged = merge_files.contains(to_canonical(include_from_path));
            /// A top-level server `<include incl="X"/>` resolves only against server-side sources
            /// (mirrors `ConfigProcessor`, which never consults the users config's `<include_from>`
            /// for a server include). A users-config source is thus consulted only for the
            /// merged-fragment exemption below, never for include-ref resolution.
            const bool source_is_server = server_include_from_paths.contains(include_from_path);
            if (!source_is_merged && !(source_is_server && !top_level_include_refs.empty()))
                continue;

            /// `ConfigProcessor::parseConfig` accepts a non-regular `include_from` source (e.g. a
            /// pipe such as `/dev/fd/X`), but such a source cannot be reliably re-read here: the
            /// processor may already have consumed it (a drained pipe re-parses as empty and
            /// diverges from what the processor saw), and opening a FIFO for reading blocks until a
            /// writer appears. The keys it legitimately contributes therefore cannot be determined
            /// at config-validation time, and rejecting an unrecognized top-level key would be a
            /// false positive for a valid config. Fail open like the unresolvable `from_zk` case:
            /// skip the whole check and log, so a valid config is never refused.
            if (!fs::is_regular_file(include_from_path))
            {
                LOG_WARNING(
                    getLogger("ServerSettings"),
                    "Not checking for unknown config options in '{}': its <include_from> source '{}' "
                    "is not a regular file, so the top-level keys it contributes cannot be determined "
                    "at config-validation time.",
                    config_path,
                    include_from_path);
                return;
            }
            try
            {
                Poco::AutoPtr<Poco::XML::Document> include_from_doc = ConfigProcessor::parseConfig(include_from_path, dom_parser);
                auto * root = include_from_doc ? include_from_doc->documentElement() : nullptr;
                if (!root)
                    continue;

                /// The source is a merged fragment: `ConfigProcessor` copies every one of its
                /// top-level tags into the loaded config, so exempt them all.
                if (source_is_merged)
                {
                    for (auto * child = root->firstChild(); child; child = child->nextSibling())
                    {
                        if (child->nodeType() == Poco::XML::Node::ELEMENT_NODE)
                            referenced_top_level_keys.insert(escape_dom_name_as_config_key(child->nodeName()));
                    }
                }

                /// A top-level `<include incl="X"/>` is expanded by `doIncludesRecursive` by
                /// inserting the *children* of node `X` from this `<include_from>` source into the
                /// root, so those child tags become real top-level keys of the merged config even
                /// when the source is external and not merged. Resolve `<X>` exactly as the processor
                /// does (`getRootNode(include_from)->getNodeByPath(name)`) and exempt only the
                /// imported children — nothing else, so an unrelated typo elsewhere stays rejected.
                /// Only server-side sources are consulted (see `source_is_server` above): a server
                /// `<include>` is never resolved against the users config's `<include_from>`.
                if (source_is_server)
                {
                    for (const auto & ref : top_level_include_refs)
                    {
                        if (auto * referenced = root->getNodeByPath(ref))
                        {
                            for (auto * child = referenced->firstChild(); child; child = child->nextSibling())
                            {
                                if (child->nodeType() == Poco::XML::Node::ELEMENT_NODE)
                                    referenced_top_level_keys.insert(escape_dom_name_as_config_key(child->nodeName()));
                            }
                        }
                    }
                }
            }
            catch (...) // NOLINT(bugprone-empty-catch)
            {
                /// Best-effort: tolerate a missing or malformed include source. Ok.
            }
        }
    }

    /// A `GraphiteMergeTree` rollup configuration section can have an *arbitrary* top-level name:
    /// the name is taken from the table definition `GraphiteMergeTree('<section>')` (see
    /// `setGraphitePatternsFromConfig`), not from a fixed allowlist, so such sections cannot be
    /// matched by name or by prefix. They have a fixed *shape* instead. We recognize that shape so a
    /// deployment that names its rollup section e.g. `<retention_5m>` (valid before this check
    /// existed) keeps starting, while a typo is still rejected.
    ///
    /// The shape mirrors exactly what `setGraphitePatternsFromConfig` accepts: it iterates the
    /// section's children and throws `UNKNOWN_ELEMENT_IN_CONFIG` unless *every* child is a
    /// `<pattern>` rule, the single `<default>` rule, or one of the four column-name overrides
    /// (`path_column_name`, `time_column_name`, `value_column_name`, `version_column_name`). A
    /// section that *only* overrides column names (no patterns) is still a valid `GraphiteMergeTree`
    /// config (`selectPatternForPath` just yields no rollup rule), so it must be accepted too.
    ///
    /// An *existing* section with zero children is a valid (degenerate) `GraphiteMergeTree` config
    /// too: `setGraphitePatternsFromConfig` only throws `NO_ELEMENTS_IN_CONFIG` when the section is
    /// *missing*, so a present-but-empty section (e.g. `<retention_cfg/>`) keeps the default column
    /// names and an empty pattern list and starts fine. It must be exempted, not rejected.
    ///
    /// We therefore accept the section iff every child (if any) is one of those recognized keys.
    /// This must mirror the parser exactly: accepting a section just because *some* child looks like
    /// a rollup rule would let a typo'd top-level section that merely happens to contain a
    /// `<pattern>` (alongside an unrelated child the parser rejects) pass validation — a false
    /// negative for exactly the unknown top-level sections this check is meant to catch.
    ///
    /// The check is also recursive into each rollup rule.
    /// A `<pattern>`/`<default>` rollup rule is accepted by `appendGraphitePattern` only when it is
    /// structurally *and* semantically valid. Mirror all of its config-level checks so a typo'd
    /// section that merely resembles a rollup rule is not exempted from the unknown-key check:
    ///  - every child is `regexp`, `function`, `rule_type` or a `retention*` block (anything else
    ///    throws `UNKNOWN_ELEMENT_IN_CONFIG`). A `<retention*>` block is materialized by reading
    ///    `.age` and `.precision` with `getUInt`, so both must be present and parse as unsigned
    ///    integers, otherwise the parser throws; only those two grandchildren are read;
    ///  - the rule carries at least one `function` or `retention*` child, otherwise the parser throws
    ///    `NO_ELEMENTS_IN_CONFIG` ("at least one of an aggregate function or retention rules is
    ///    mandatory");
    ///  - every `rule_type` value parses to a known type (`all`/`plain`/`tagged`/`tag_list`), otherwise
    ///    `ruleType` throws `BAD_ARGUMENTS`;
    ///  - the `<default>` rule keeps `rule_type` as `all` (it defaults to `all` when absent), otherwise
    ///    the parser throws `BAD_ARGUMENTS` ("Default must have rule_type all").
    /// Mirroring only the child *names* (as an earlier version did) would exempt e.g.
    /// `<pattern><regexp>.*</regexp></pattern>` — a rule the parser rejects — while never rejecting a
    /// section the parser would accept.
    auto graphite_rule_valid = [&config](const String & rule_element, bool is_default) -> bool
    {
        Poco::Util::AbstractConfiguration::Keys rule_children;
        config.keys(rule_element, rule_children);
        bool has_function_or_retention = false;
        /// Whether the rule carries a non-empty `<regexp>`. `appendGraphitePattern` only rewrites a
        /// `tag_list` rule into the dispatchable `tagged` type when its `<regexp>` is non-empty; see
        /// the `tag_list` check after the loop.
        bool has_nonempty_regexp = false;
        /// The rule's `<rule_type>` value; the parser defaults to `all` when the child is absent.
        String rule_type = "all";
        /// `(age, precision)` pairs collected in config order, to mirror `appendGraphitePattern`'s
        /// final `::sort(..., compareRetentions)` after the child loop (see below).
        std::vector<std::pair<UInt64, UInt64>> retentions;
        for (const auto & rule_child : rule_children)
        {
            const bool ok = rule_child == "regexp" || rule_child == "function"
                || rule_child == "rule_type" || rule_child.starts_with("retention");
            if (!ok)
                return false;

            if (rule_child == "regexp" && !config.getString(rule_element + ".regexp").empty())
                has_nonempty_regexp = true;

            if (rule_child == "function")
                has_function_or_retention = true;

            if (rule_child.starts_with("retention"))
            {
                /// `appendGraphitePattern` materializes a `retention*` block by reading `.age` and
                /// `.precision` with `getUInt`. A block missing either child, or whose value is not
                /// an unsigned integer, makes the parser throw, so it is not a valid rollup rule and
                /// the section must not be exempted. Only `age`/`precision` are read (matching the
                /// parser), so other grandchildren are ignored.
                const String retention = rule_element + "." + rule_child;
                if (!config.has(retention + ".age") || !config.has(retention + ".precision"))
                    return false;
                try
                {
                    retentions.emplace_back(config.getUInt(retention + ".age"), config.getUInt(retention + ".precision"));
                }
                catch (const Poco::Exception &)
                {
                    return false;
                }
                has_function_or_retention = true;
            }

            if (rule_child == "rule_type")
            {
                rule_type = config.getString(rule_element + ".rule_type");
                const bool known_rule_type = rule_type == "all" || rule_type == "plain"
                    || rule_type == "tagged" || rule_type == "tag_list";
                if (!known_rule_type)
                    return false;
                /// `appendGraphitePattern` rejects a `<default>` whose `rule_type` is not `all`.
                if (is_default && rule_type != "all")
                    return false;
            }
        }

        /// `appendGraphitePattern` only rewrites a `tag_list` rule into the dispatchable `tagged`
        /// type when its `<regexp>` is non-empty (`buildTaggedRegex` needs the tag spec). A
        /// `tag_list` rule without a non-empty `<regexp>` therefore keeps the internal
        /// `RuleTypeTagList`, which `setGraphitePatternsFromConfig`'s final dispatch rejects with
        /// `Unhandled rule_type in config`. Such a rule is not a valid rollup rule, so the section
        /// must not be exempted. This mirrors the parser and only ever rejects sections the parser
        /// also rejects — a valid `tag_list` rule always carries a non-empty `<regexp>` — so it can
        /// never turn a valid config into a startup failure.
        if (rule_type == "tag_list" && !has_nonempty_regexp)
            return false;

        /// `appendGraphitePattern` finishes a rule by sorting its `retention*` blocks with
        /// `compareRetentions`, which throws `BAD_ARGUMENTS` ("Age and precision should only grow up")
        /// unless, for every compared pair, `age` and `precision` grow together. A rule whose
        /// retentions are not co-monotonic is therefore rejected by the parser and must not be
        /// exempted here. Replicate that exact `::sort` — same comparator logic, same config-order
        /// input — rather than an all-pairs invariant: for a co-monotonic (valid) rule no comparison
        /// ever throws regardless of the sort's internal order, so this only rejects sections the
        /// parser also rejects and never turns a valid rollup config into a startup failure.
        try
        {
            ::sort(
                retentions.begin(),
                retentions.end(),
                [](const std::pair<UInt64, UInt64> & a, const std::pair<UInt64, UInt64> & b) -> bool
                {
                    if (a.first > b.first && a.second > b.second)
                        return true;
                    if (a.first < b.first && a.second < b.second)
                        return false;
                    throw Exception(ErrorCodes::BAD_ARGUMENTS, "Retention age and precision must grow together");
                });
        }
        catch (const Exception &)
        {
            return false;
        }

        return has_function_or_retention;
    };

    auto looks_like_graphite_rollup = [&config, &graphite_rule_valid](const String & section) -> bool
    {
        Poco::Util::AbstractConfiguration::Keys children;
        config.keys(section, children);

        /// A present-but-empty *container* section is a valid (degenerate) `GraphiteMergeTree`
        /// config: `setGraphitePatternsFromConfig` accepts it, keeping the default column names and
        /// no rollup rules. Rejecting it would make a previously valid config fail to start.
        ///
        /// But `config.keys` reports only child *elements*, so a scalar leaf key such as
        /// `<max_thred_pool_size>16</max_thred_pool_size>` (a typo'd setting — exactly what this
        /// check must catch) also has zero children. A `GraphiteMergeTree` section never carries a
        /// scalar value of its own, so a childless section with a non-empty value is not a rollup
        /// section: exempt the empty container, but let the valued leaf fall through and be rejected.
        if (children.empty())
            return Poco::trim(config.getString(section, "")).empty();

        for (const auto & child : children)
        {
            /// Poco yields repeated `<pattern>` elements as `pattern`, `pattern[1]`, ...; the parser
            /// matches them all with `startsWith(key, "pattern")`. A second `<default>` would be
            /// `default[1]`, which the parser does NOT accept, so only the exact `default` is matched.
            const bool is_pattern = child.starts_with("pattern");
            const bool is_default = child == "default";
            const bool is_column = child == "path_column_name" || child == "time_column_name"
                || child == "value_column_name" || child == "version_column_name";

            if (!is_pattern && !is_default && !is_column)
                return false;

            /// Recurse into rollup rules: a `<pattern>`/`<default>` that `appendGraphitePattern` would
            /// reject (a foreign nested key, no `function`/`retention`, or an invalid or
            /// `default`-incompatible `rule_type`) makes the whole section an unknown top-level key.
            if ((is_pattern || is_default) && !graphite_rule_valid(section + "." + child, is_default))
                return false;
        }
        return true;
    };

    Poco::Util::AbstractConfiguration::Keys top_level_keys;
    config.keys("", top_level_keys);

    /// Collect every unknown key instead of failing on the first one, so a user fixing a
    /// misconfigured server sees the whole list at once rather than one key per restart.
    std::vector<String> unknown_keys;

    for (auto key : top_level_keys)
    {
        /// Strip array indices like "listen_host[1]"
        auto bracket_pos = key.find('[');
        if (bracket_pos != String::npos)
            key.resize(bracket_pos);

        if (known_keys.contains(key) || known_complex_sections.contains(key) || referenced_top_level_keys.contains(key))
            continue;

        bool matches_prefix = false;
        for (const auto & prefix : known_prefixes)
        {
            if (key == prefix || (key.starts_with(prefix) && key.size() > prefix.size() && key[prefix.size()] == '_'))
            {
                matches_prefix = true;
                break;
            }
        }
        if (matches_prefix)
            continue;

        /// Arbitrary-named `GraphiteMergeTree` rollup sections, recognized by their structure.
        if (looks_like_graphite_rollup(key))
            continue;

        /// Repeated elements (`listen_host`, `listen_host[1]`, ...) reduce to the same key after
        /// the index is stripped — report each unknown key once.
        if (std::find(unknown_keys.begin(), unknown_keys.end(), key) == unknown_keys.end())
            unknown_keys.push_back(std::move(key));
    }

    if (!unknown_keys.empty())
    {
        throw Exception(
            ErrorCodes::UNKNOWN_ELEMENT_IN_CONFIG,
            "Unknown element{} '{}' found in config {}."
            " If it is a new option, it should be added to ServerSettings or to the known config sections."
            " You can also disable this check with <skip_check_for_incorrect_settings>1</skip_check_for_incorrect_settings>.",
            unknown_keys.size() == 1 ? "" : "s",
            fmt::join(unknown_keys, "', '"),
            config_path);
    }
}


namespace
{

/// The live value is empty for a setting whose component is not built in, so its configured value is shown.
using ChangeableSettingsMap = std::unordered_map<String, std::pair<std::optional<String>, ServerSettings::ChangeableWithoutRestart>>;

/// When the server configuration file is periodically re-loaded from disk, the server components (e.g. memory tracking) are updated
/// with new the setting values but the settings themselves are not stored between re-loads. As a result, if one wants to know the
/// current setting values, one needs to ask the components directly.
ChangeableSettingsMap collectChangeableServerSettings(ContextPtr context)
{
    using ChangeableWithoutRestart = ServerSettings::ChangeableWithoutRestart;

    const MemoryPressureThresholds memory_pressure_thresholds = getMemoryPressureThresholds();
#if USE_ROCKSDB
    /// One read: a reload with size 0 resets the cache to nullptr.
    const auto unique_key_sst_reader_cache = context->getUniqueKeySSTReaderCache();
#endif

    /// A process may lack a cache, e.g. `clickhouse-client` evaluating `getServerSetting` in `INSERT ... VALUES`.
    auto cache_max_size = [](const auto & cache) { return std::to_string(cache ? cache->maxSizeInBytes() : 0); };
    auto cache_max_count = [](const auto & cache) { return std::to_string(cache ? cache->maxCount() : 0); };
    const auto query_result_cache = context->getQueryResultCache();
    const auto ai_call_result_cache = context->getAICallResultCache();

    ChangeableSettingsMap changeable_settings
        = {
            {"max_server_memory_usage", {std::to_string(total_memory_tracker.getHardLimit()), ChangeableWithoutRestart::Yes}},
            {"min_allocation_size_to_throw_on_memory_limit", {std::to_string(CurrentMemoryTracker::getMinAllocationSizeBytesToThrow()), ChangeableWithoutRestart::Yes}},
            {"min_allocation_size_to_log_stack_trace", {std::to_string(MemoryTracker::getMinAllocationSizeToLogStackTrace()), ChangeableWithoutRestart::Yes}},
            {"max_per_cpu_untracked_memory", {std::to_string(per_cpu_memory.budgetCapacity()), ChangeableWithoutRestart::Yes}},
            {"per_cpu_untracked_memory_thread_buffer", {std::to_string(per_cpu_memory.threadBuffer()), ChangeableWithoutRestart::Yes}},

            /// Report the live thresholds, not the values captured at startup. One snapshot for all
            /// three rows: reading three times could straddle a reload and report thresholds that were
            /// never published, such as an out-of-order one.
            {"reader_executor_memory_pressure_elevated_level_pct",
             {std::to_string(memory_pressure_thresholds.elevated_pct), ChangeableWithoutRestart::Yes}},
            {"reader_executor_memory_pressure_high_level_pct",
             {std::to_string(memory_pressure_thresholds.high_pct), ChangeableWithoutRestart::Yes}},
            {"reader_executor_memory_pressure_critical_level_pct",
             {std::to_string(memory_pressure_thresholds.critical_pct), ChangeableWithoutRestart::Yes}},

            /// Named collections metadata storage is initialized once, so use its effective startup type.
            {"named_collections_storage_type",
             {context->getServerSettingsCopy()[ServerSetting::named_collections_storage_type].toString(), ChangeableWithoutRestart::No}},

            /// Re-read from the live configuration on every update of the asynchronous metrics.
            {"asynchronous_metrics_key_values_mode",
             {SettingFieldAsynchronousMetricsKeyValuesMode(getAsynchronousMetricsKeyValuesMode(context->getConfigRefSlow())).toString(),
              ChangeableWithoutRestart::Yes}},

            {"collect_connection_metrics", {ConnectionRegistry::instance().isEnabled() ? "1" : "0", ChangeableWithoutRestart::Yes}},

            {"max_table_size_to_drop", {std::to_string(context->getMaxTableSizeToDrop()), ChangeableWithoutRestart::Yes}},
            {"max_named_collection_num_to_warn", {std::to_string(context->getMaxNamedCollectionNumToWarn()), ChangeableWithoutRestart::Yes}},
            {"max_table_num_to_warn", {std::to_string(context->getMaxTableNumToWarn()), ChangeableWithoutRestart::Yes}},
            {"max_replicated_table_num_to_warn", {std::to_string(context->getMaxReplicatedTableNumToWarn()), ChangeableWithoutRestart::Yes}},
            {"max_view_num_to_warn", {std::to_string(context->getMaxViewNumToWarn()), ChangeableWithoutRestart::Yes}},
            {"max_dictionary_num_to_warn", {std::to_string(context->getMaxDictionaryNumToWarn()), ChangeableWithoutRestart::Yes}},
            {"max_database_num_to_warn", {std::to_string(context->getMaxDatabaseNumToWarn()), ChangeableWithoutRestart::Yes}},
            {"max_part_num_to_warn", {std::to_string(context->getMaxPartNumToWarn()), ChangeableWithoutRestart::Yes}},
            {"max_pending_mutations_to_warn", {std::to_string(context->getMaxPendingMutationsToWarn()), ChangeableWithoutRestart::Yes}},
            {"max_pending_mutations_execution_time_to_warn", {std::to_string(context->getMaxPendingMutationsExecutionTimeToWarn()), ChangeableWithoutRestart::Yes}},
            {"max_named_collection_num_to_throw", {std::to_string(context->getMaxNamedCollectionNumToThrow()), ChangeableWithoutRestart::Yes}},
            {"max_table_num_to_throw", {std::to_string(context->getMaxTableNumToThrow()), ChangeableWithoutRestart::Yes}},
            {"max_replicated_table_num_to_throw", {std::to_string(context->getMaxReplicatedTableNumToThrow()), ChangeableWithoutRestart::Yes}},
            {"max_view_num_to_throw", {std::to_string(context->getMaxViewNumToThrow()), ChangeableWithoutRestart::Yes}},
            {"max_dictionary_num_to_throw", {std::to_string(context->getMaxDictionaryNumToThrow()), ChangeableWithoutRestart::Yes}},
            {"max_database_num_to_throw", {std::to_string(context->getMaxDatabaseNumToThrow()), ChangeableWithoutRestart::Yes}},
            {"max_partition_size_to_drop", {std::to_string(context->getMaxPartitionSizeToDrop()), ChangeableWithoutRestart::Yes}},

            {"min_os_cpu_wait_time_ratio_to_drop_connection", {std::to_string(context->getMinOSCPUWaitTimeRatioToDropConnection()), ChangeableWithoutRestart::Yes}},
            {"max_os_cpu_wait_time_ratio_to_drop_connection", {std::to_string(context->getMaxOSCPUWaitTimeRatioToDropConnection()), ChangeableWithoutRestart::Yes}},

            {"max_concurrent_queries", {std::to_string(context->getProcessList().getMaxSize()), ChangeableWithoutRestart::Yes}},
            {"max_concurrent_insert_queries",
            {std::to_string(context->getProcessList().getMaxInsertQueriesAmount()), ChangeableWithoutRestart::Yes}},
            {"max_concurrent_select_queries",
            {std::to_string(context->getProcessList().getMaxSelectQueriesAmount()), ChangeableWithoutRestart::Yes}},
            {"max_waiting_queries", {std::to_string(context->getProcessList().getMaxWaitingQueriesAmount()), ChangeableWithoutRestart::Yes}},
            {"concurrent_threads_soft_limit_num", {std::to_string(context->getConcurrentThreadsSoftLimitNum()), ChangeableWithoutRestart::Yes}},
            {"concurrent_threads_soft_limit_ratio_to_cores", {std::to_string(context->getConcurrentThreadsSoftLimitRatioToCores()), ChangeableWithoutRestart::Yes}},
            {"concurrent_threads_scheduler", {context->getConcurrentThreadsScheduler(), ChangeableWithoutRestart::Yes}},
            {"concurrent_threads_lazy_allocation", {context->getConcurrentThreadsLazyAllocation() ? "true" : "false", ChangeableWithoutRestart::Yes}},

            {"background_buffer_flush_schedule_pool_size",
                {std::to_string(CurrentMetrics::get(CurrentMetrics::BackgroundBufferFlushSchedulePoolSize)), ChangeableWithoutRestart::IncreaseOnly}},
            {"background_schedule_pool_size",
                {std::to_string(CurrentMetrics::get(CurrentMetrics::BackgroundSchedulePoolSize)), ChangeableWithoutRestart::IncreaseOnly}},
            {"background_message_broker_schedule_pool_size",
                {std::to_string(CurrentMetrics::get(CurrentMetrics::BackgroundMessageBrokerSchedulePoolSize)), ChangeableWithoutRestart::IncreaseOnly}},
            {"background_distributed_schedule_pool_size",
                {std::to_string(CurrentMetrics::get(CurrentMetrics::BackgroundDistributedSchedulePoolSize)), ChangeableWithoutRestart::IncreaseOnly}},
            {"background_streaming_schedule_pool_size",
                {std::to_string(CurrentMetrics::get(CurrentMetrics::BackgroundStreamingSchedulePoolSize)), ChangeableWithoutRestart::IncreaseOnly}},

            {"mark_cache_size", {cache_max_size(context->getMarkCache()), ChangeableWithoutRestart::Yes}},
            {"uncompressed_cache_size", {cache_max_size(context->getUncompressedCache()), ChangeableWithoutRestart::Yes}},
            {"index_mark_cache_size", {cache_max_size(context->getIndexMarkCache()), ChangeableWithoutRestart::Yes}},
            {"index_uncompressed_cache_size", {cache_max_size(context->getIndexUncompressedCache(/*only_if_enabled=*/ false)), ChangeableWithoutRestart::Yes}},
            {"mmap_cache_size", {cache_max_size(context->getMMappedFileCache()), ChangeableWithoutRestart::Yes}},
            {"query_condition_cache_size", {cache_max_size(context->getQueryConditionCache()), ChangeableWithoutRestart::Yes}},
            {"ai_call_result_cache_size", {cache_max_size(ai_call_result_cache), ChangeableWithoutRestart::Yes}},
            {"ai_call_result_cache_ttl", {std::to_string(ai_call_result_cache ? ai_call_result_cache->getTTL() : 0), ChangeableWithoutRestart::Yes}},
            {"encryption_header_cache_size", {cache_max_size(context->getEncryptionHeaderCache()), ChangeableWithoutRestart::Yes}},
            {"primary_index_cache_size", {cache_max_size(context->getPrimaryIndexCache()), ChangeableWithoutRestart::Yes}},
            {"statistics_cache_size", {cache_max_size(context->getStatisticsCache()), ChangeableWithoutRestart::Yes}},
            {"columns_cache_size", {std::to_string(context->getColumnsCache() ? context->getColumnsCache()->configuredMaxSizeInBytes() : 0), ChangeableWithoutRestart::Yes}},
            {"vector_similarity_index_cache_size", {cache_max_size(context->getVectorSimilarityIndexCache()), ChangeableWithoutRestart::Yes}},
            {"vector_similarity_index_cache_max_entries", {cache_max_count(context->getVectorSimilarityIndexCache()), ChangeableWithoutRestart::Yes}},
            {"text_index_tokens_cache_size", {cache_max_size(context->getTextIndexTokensCache()), ChangeableWithoutRestart::Yes}},
            {"text_index_tokens_cache_max_entries", {cache_max_count(context->getTextIndexTokensCache()), ChangeableWithoutRestart::Yes}},
            {"text_index_header_cache_size", {cache_max_size(context->getTextIndexHeaderCache()), ChangeableWithoutRestart::Yes}},
            {"text_index_header_cache_max_entries", {cache_max_count(context->getTextIndexHeaderCache()), ChangeableWithoutRestart::Yes}},
            {"text_index_postings_cache_size", {cache_max_size(context->getTextIndexPostingsCache()), ChangeableWithoutRestart::Yes}},
            {"text_index_postings_cache_max_entries", {cache_max_count(context->getTextIndexPostingsCache()), ChangeableWithoutRestart::Yes}},
            {"query_cache_max_size_in_bytes", {cache_max_size(query_result_cache), ChangeableWithoutRestart::Yes}},
            {"query_cache_max_entries", {cache_max_count(query_result_cache), ChangeableWithoutRestart::Yes}},
            {"query_cache_max_entry_size_in_bytes", {std::to_string(query_result_cache ? query_result_cache->maxEntrySizeInBytes() : 0), ChangeableWithoutRestart::Yes}},
            {"point_in_polygon_cache_size", {std::to_string(CurrentMetrics::get(CurrentMetrics::PointInPolygonCacheSizeLimit)), ChangeableWithoutRestart::Yes}},
            {"unique_key_bitmap_cache_size_bytes",
                {std::to_string(context->getDeleteBitmapCache() ? context->getDeleteBitmapCache()->maxSizeInBytes() : 0), ChangeableWithoutRestart::Yes}},
#if USE_ROCKSDB
            {"unique_key_sst_reader_cache_size_bytes",
                {std::to_string(unique_key_sst_reader_cache ? unique_key_sst_reader_cache->maxSizeInBytes() : 0), ChangeableWithoutRestart::Yes}},
#endif

            {"merge_workload", {context->getMergeWorkload(), ChangeableWithoutRestart::Yes}},
            {"mutation_workload", {context->getMutationWorkload(), ChangeableWithoutRestart::Yes}},
            {"show_license_expiration_warnings", {std::to_string(context->getShowLicenseExpirationWarnings()), ChangeableWithoutRestart::Yes}},
            {"throw_on_unknown_workload", {std::to_string(context->getThrowOnUnknownWorkload()), ChangeableWithoutRestart::Yes}},
            {"workloads_respect_server_cpu_limit", {std::to_string(context->getConfigRefSlow().getBool("workloads_respect_server_cpu_limit", false)), ChangeableWithoutRestart::Yes}},
            {"workloads_respect_server_memory_limit", {std::to_string(context->getConfigRefSlow().getBool("workloads_respect_server_memory_limit", false)), ChangeableWithoutRestart::Yes}},
            {"workloads_server_memory_to_spill_ratio", {fmt::format("{}", context->getWorkloadEntityStoragePtr()->getImplicitEntitiesConfig().memory_to_spill_ratio), ChangeableWithoutRestart::Yes}},
            {"implicit_default_workload", {std::to_string(context->getConfigRefSlow().getBool("implicit_default_workload", false)), ChangeableWithoutRestart::Yes}},
            {"cpu_slot_quantum_ns", {std::to_string(context->getCPUSlotQuantum()), ChangeableWithoutRestart::Yes}},
            {"cpu_slot_preemption_timeout_ms", {std::to_string(context->getCPUSlotPreemptionTimeout()), ChangeableWithoutRestart::Yes}},
            {"cpu_slot_parking", {std::to_string(context->getCPUSlotParking()), ChangeableWithoutRestart::Yes}},
            {"config_reload_interval_ms", {std::to_string(context->getConfigReloaderInterval()), ChangeableWithoutRestart::Yes}},

            {"allow_feature_tier",
                {std::to_string(context->getAccessControl().getAllowTierSettings()), ChangeableWithoutRestart::Yes}},
            {"s3queue_disable_streaming",
             {std::to_string(context->getServerSettingsCopy().get("s3queue_disable_streaming").safeGet<bool>()), ChangeableWithoutRestart::Yes}},
            {"message_queue_disable_insertion", {std::to_string(context->getMessageQueueDisableInsertion()), ChangeableWithoutRestart::No}},
            {"stream_kafka_locks_refresh_polls",
             {std::to_string(context->getKafkaLocksRefreshPolls()), ChangeableWithoutRestart::Yes}},
            {"enable_read_through_distributed_cache", {std::to_string(context->getReadThroughDistributedCache()), ChangeableWithoutRestart::Yes}},
            {"enable_write_through_distributed_cache", {std::to_string(context->getWriteThroughDistributedCache()), ChangeableWithoutRestart::Yes}},
            {"distributed_cache_temporary_data_pool_behaviour_on_limit",
             {SettingFieldDistributedCachePoolBehaviourOnLimit(context->getDistributedCacheTemporaryDataPoolBehaviourOnLimit()).toString(), ChangeableWithoutRestart::Yes}},
            {"distributed_cache_temporary_data_max_connections_bypassing_pool",
             {std::to_string(context->getDistributedCacheTemporaryDataMaxConnectionsBypassingPool()), ChangeableWithoutRestart::Yes}},

            /// The server-wide throttlers, not `getRemoteReadThrottler()` and friends: those compose the
            /// reading request's own per-query limit, and (for the remote pair and the distributed-cache
            /// read) its per-user limit, on top of the server-wide one.
            {"max_remote_read_network_bandwidth_for_server",
             {context->getServerWideRemoteReadThrottler() ? std::to_string(context->getServerWideRemoteReadThrottler()->getMaxSpeed()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_remote_write_network_bandwidth_for_server",
             {context->getServerWideRemoteWriteThrottler() ? std::to_string(context->getServerWideRemoteWriteThrottler()->getMaxSpeed()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_local_read_bandwidth_for_server",
             {context->getServerWideLocalReadThrottler() ? std::to_string(context->getServerWideLocalReadThrottler()->getMaxSpeed()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_local_write_bandwidth_for_server",
             {context->getServerWideLocalWriteThrottler() ? std::to_string(context->getServerWideLocalWriteThrottler()->getMaxSpeed()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_distributed_cache_read_bandwidth_for_server",
             {context->getServerWideDistributedCacheReadThrottler() ? std::to_string(context->getServerWideDistributedCacheReadThrottler()->getMaxSpeed()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_distributed_cache_write_bandwidth_for_server",
             {context->getServerWideDistributedCacheWriteThrottler() ? std::to_string(context->getServerWideDistributedCacheWriteThrottler()->getMaxSpeed()) : "0", ChangeableWithoutRestart::Yes}},
#if USE_GPU
            {"gpu_expression_kernel_cache_size", {std::to_string(context->getGPUKernelCacheLimits().first), ChangeableWithoutRestart::Yes}},
            {"gpu_expression_kernel_cache_elements_size", {std::to_string(context->getGPUKernelCacheLimits().second), ChangeableWithoutRestart::Yes}},
#else
            {"gpu_expression_kernel_cache_size", {std::nullopt, ChangeableWithoutRestart::Yes}},
            {"gpu_expression_kernel_cache_elements_size", {std::nullopt, ChangeableWithoutRestart::Yes}},
#endif
#if ENABLE_DISTRIBUTED_CACHE
            {"distributed_cache_write_pool_size",
             {std::to_string(DistributedCacheBackgroundWriter::instance().getMaxWriters()), ChangeableWithoutRestart::Yes}},
#else
            {"distributed_cache_write_pool_size", {std::nullopt, ChangeableWithoutRestart::Yes}},
#endif
            {"max_io_thread_pool_size",
             {getIOThreadPool().isInitialized() ? std::to_string(getIOThreadPool().get().getMaxThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_io_thread_pool_free_size",
             {getIOThreadPool().isInitialized() ? std::to_string(getIOThreadPool().get().getMaxFreeThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"io_thread_pool_queue_size",
             {getIOThreadPool().isInitialized() ? std::to_string(getIOThreadPool().get().getQueueSize()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_backups_io_thread_pool_size",
             {getBackupsIOThreadPool().isInitialized() ? std::to_string(getBackupsIOThreadPool().get().getMaxThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_backups_io_thread_pool_free_size",
             {getBackupsIOThreadPool().isInitialized() ? std::to_string(getBackupsIOThreadPool().get().getMaxFreeThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"backups_io_thread_pool_queue_size",
             {getBackupsIOThreadPool().isInitialized() ? std::to_string(getBackupsIOThreadPool().get().getQueueSize()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_fetch_partition_thread_pool_size",
             {getFetchPartitionThreadPool().isInitialized() ? std::to_string(getFetchPartitionThreadPool().get().getMaxThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_active_parts_loading_thread_pool_size",
             {getActivePartsLoadingThreadPool().isInitialized() ? std::to_string(getActivePartsLoadingThreadPool().get().getMaxThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_shared_merge_tree_cache_hints_thread_pool_size",
             {getSharedMergeTreeCacheHintsThreadPool().isInitialized() ? std::to_string(getSharedMergeTreeCacheHintsThreadPool().get().getMaxThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_snapshot_commit_thread_pool_size",
             {getSnapshotCommitThreadPool().isInitialized() ? std::to_string(getSnapshotCommitThreadPool().get().getMaxThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_snapshot_commit_thread_pool_free_size",
             {getSnapshotCommitThreadPool().isInitialized() ? std::to_string(getSnapshotCommitThreadPool().get().getMaxFreeThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_outdated_parts_loading_thread_pool_size",
             {getOutdatedPartsLoadingThreadPool().isInitialized() ? std::to_string(getOutdatedPartsLoadingThreadPool().get().getMaxThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_parts_cleaning_thread_pool_size",
             {getPartsCleaningThreadPool().isInitialized() ? std::to_string(getPartsCleaningThreadPool().get().getMaxThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_prefixes_deserialization_thread_pool_size",
             {getMergeTreePrefixesDeserializationThreadPool().isInitialized() ? std::to_string(getMergeTreePrefixesDeserializationThreadPool().get().getMaxThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_prefixes_deserialization_thread_pool_free_size",
             {getMergeTreePrefixesDeserializationThreadPool().isInitialized() ? std::to_string(getMergeTreePrefixesDeserializationThreadPool().get().getMaxFreeThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"prefixes_deserialization_thread_pool_thread_pool_queue_size",
             {getMergeTreePrefixesDeserializationThreadPool().isInitialized() ? std::to_string(getMergeTreePrefixesDeserializationThreadPool().get().getQueueSize()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_index_analysis_thread_pool_size",
             {getMergeTreeIndexAnalysisThreadPool().isInitialized() ? std::to_string(getMergeTreeIndexAnalysisThreadPool().get().getMaxThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_index_analysis_thread_pool_free_size",
             {getMergeTreeIndexAnalysisThreadPool().isInitialized() ? std::to_string(getMergeTreeIndexAnalysisThreadPool().get().getMaxFreeThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"index_analysis_thread_pool_queue_size",
             {getMergeTreeIndexAnalysisThreadPool().isInitialized() ? std::to_string(getMergeTreeIndexAnalysisThreadPool().get().getQueueSize()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_format_parsing_thread_pool_size",
             {getFormatParsingThreadPool().isInitialized() ? std::to_string(getFormatParsingThreadPool().get().getMaxThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"max_format_parsing_thread_pool_free_size",
             {getFormatParsingThreadPool().isInitialized() ? std::to_string(getFormatParsingThreadPool().get().getMaxFreeThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"format_parsing_thread_pool_queue_size",
             {getFormatParsingThreadPool().isInitialized() ? std::to_string(getFormatParsingThreadPool().get().getQueueSize()) : "0", ChangeableWithoutRestart::Yes}},
            {"ai_function_max_thread_pool_size",
             {getAIRequestThreadPool().isInitialized() ? std::to_string(getAIRequestThreadPool().get().getMaxThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"ai_function_max_thread_pool_free_size",
             {getAIRequestThreadPool().isInitialized() ? std::to_string(getAIRequestThreadPool().get().getMaxFreeThreads()) : "0", ChangeableWithoutRestart::Yes}},
            {"ai_function_thread_pool_queue_size",
             {getAIRequestThreadPool().isInitialized() ? std::to_string(getAIRequestThreadPool().get().getQueueSize()) : "0", ChangeableWithoutRestart::Yes}},

            {"abort_on_logical_error", {std::to_string(DB::abort_on_logical_error), ChangeableWithoutRestart::Yes}},

            {"dns_allow_resolve_names_to_ipv4", {std::to_string(DNSResolver::instance().getFilterIPv4()), ChangeableWithoutRestart::Yes}},
            {"dns_allow_resolve_names_to_ipv6", {std::to_string(DNSResolver::instance().getFilterIPv6()), ChangeableWithoutRestart::Yes}},

            {"disk_connections_rcvbuf",
             {std::to_string(HTTPConnectionPools::instance().getSocketBufferSizes(HTTPConnectionGroupType::DISK).rcvbuf), ChangeableWithoutRestart::Yes}},
            {"disk_connections_sndbuf",
             {std::to_string(HTTPConnectionPools::instance().getSocketBufferSizes(HTTPConnectionGroupType::DISK).sndbuf), ChangeableWithoutRestart::Yes}},
            {"storage_connections_rcvbuf",
             {std::to_string(HTTPConnectionPools::instance().getSocketBufferSizes(HTTPConnectionGroupType::STORAGE).rcvbuf), ChangeableWithoutRestart::Yes}},
            {"storage_connections_sndbuf",
             {std::to_string(HTTPConnectionPools::instance().getSocketBufferSizes(HTTPConnectionGroupType::STORAGE).sndbuf), ChangeableWithoutRestart::Yes}},
            {"http_connections_rcvbuf",
             {std::to_string(HTTPConnectionPools::instance().getSocketBufferSizes(HTTPConnectionGroupType::HTTP).rcvbuf), ChangeableWithoutRestart::Yes}},
            {"http_connections_sndbuf",
             {std::to_string(HTTPConnectionPools::instance().getSocketBufferSizes(HTTPConnectionGroupType::HTTP).sndbuf), ChangeableWithoutRestart::Yes}},
            {"amber_connections_rcvbuf",
             {std::to_string(HTTPConnectionPools::instance().getSocketBufferSizes(HTTPConnectionGroupType::AMBER).rcvbuf), ChangeableWithoutRestart::Yes}},
            {"amber_connections_sndbuf",
             {std::to_string(HTTPConnectionPools::instance().getSocketBufferSizes(HTTPConnectionGroupType::AMBER).sndbuf), ChangeableWithoutRestart::Yes}},
            {"streaming_exchange_sndbuf",
             {std::to_string(StreamingExchangeProtocol::getSocketBufferSizes().sndbuf), ChangeableWithoutRestart::Yes}},
            {"streaming_exchange_rcvbuf",
             {std::to_string(StreamingExchangeProtocol::getSocketBufferSizes().rcvbuf), ChangeableWithoutRestart::Yes}},
    };

    if (context->areBackgroundExecutorsInitialized())
    {
        changeable_settings.insert(
            {"background_pool_size",
             {std::to_string(context->getMergeMutateExecutor()->getMaxThreads()), ChangeableWithoutRestart::IncreaseOnly}});
        changeable_settings.insert(
            {"background_move_pool_size",
             {std::to_string(context->getMovesExecutor()->getMaxThreads()), ChangeableWithoutRestart::IncreaseOnly}});
        changeable_settings.insert(
            {"background_fetches_pool_size",
             {std::to_string(context->getFetchesExecutor()->getMaxThreads()), ChangeableWithoutRestart::IncreaseOnly}});
        changeable_settings.insert(
            {"background_common_pool_size",
             {std::to_string(context->getCommonExecutor()->getMaxThreads()), ChangeableWithoutRestart::IncreaseOnly}});
    }

#if USE_AVRO
    if (context->getIcebergMetadataFilesCache())
    {
        changeable_settings.insert(
            {"iceberg_metadata_files_cache_size",
             {std::to_string(context->getIcebergMetadataFilesCache()->maxSizeInBytes()), ChangeableWithoutRestart::Yes}});
        changeable_settings.insert(
            {"iceberg_metadata_files_cache_max_entries",
             {std::to_string(context->getIcebergMetadataFilesCache()->maxCount()), ChangeableWithoutRestart::Yes}});
    }
    if (context->getPaimonMetadataFilesCache())
    {
        changeable_settings.insert(
            {"paimon_metadata_files_cache_size",
             {std::to_string(context->getPaimonMetadataFilesCache()->maxSizeInBytes()), ChangeableWithoutRestart::Yes}});
        changeable_settings.insert(
            {"paimon_metadata_files_cache_max_entries",
             {std::to_string(context->getPaimonMetadataFilesCache()->maxCount()), ChangeableWithoutRestart::Yes}});
    }
#endif
#if USE_PARQUET
    if (const auto parquet_metadata_cache = context->tryGetParquetMetadataCache())
    {
        changeable_settings.insert(
            {"parquet_metadata_cache_size",
             {std::to_string(parquet_metadata_cache->maxSizeInBytes()), ChangeableWithoutRestart::Yes}});
        changeable_settings.insert(
            {"parquet_metadata_cache_max_entries",
             {std::to_string(parquet_metadata_cache->maxCount()), ChangeableWithoutRestart::Yes}});
    }
#endif
#if USE_VORTEX
    if (const auto vortex_metadata_cache = context->tryGetVortexMetadataCache())
    {
        changeable_settings.insert(
            {"vortex_metadata_cache_size",
             {std::to_string(vortex_metadata_cache->maxSizeInBytes()), ChangeableWithoutRestart::Yes}});
        changeable_settings.insert(
            {"vortex_metadata_cache_max_entries",
             {std::to_string(vortex_metadata_cache->maxCount()), ChangeableWithoutRestart::Yes}});
    }
#endif

#if ENABLE_DISTRIBUTED_CACHE
    /// Pushed to the connection registry at startup and on each reload whose values are valid.
    if (const auto scan_settings = DistributedCacheServerConnectionRegistry::instance().getStuckRequestScanSettings())
    {
        changeable_settings.insert({"distributed_cache_stuck_request_no_progress_timeout_ms",
            {std::to_string(scan_settings->no_progress_timeout_ms), ChangeableWithoutRestart::Yes}});
        changeable_settings.insert({"distributed_cache_max_request_processing_time_ms",
            {std::to_string(scan_settings->max_processing_time_ms), ChangeableWithoutRestart::Yes}});
        changeable_settings.insert({"distributed_cache_stuck_request_scan_interval_ms",
            {std::to_string(scan_settings->scan_interval_ms), ChangeableWithoutRestart::Yes}});
        changeable_settings.insert({"distributed_cache_slow_down_stuck_requests_ratio",
            {fmt::format("{}", scan_settings->slow_down_stuck_requests_ratio), ChangeableWithoutRestart::Yes}});
        changeable_settings.insert({"distributed_cache_slow_down_min_stuck_requests",
            {std::to_string(scan_settings->slow_down_min_stuck_requests), ChangeableWithoutRestart::Yes}});
        changeable_settings.insert({"distributed_cache_slow_down_window_ms",
            {std::to_string(scan_settings->slow_down_window_ms), ChangeableWithoutRestart::Yes}});
    }
#endif

    /// The seccomp filter is installed once at startup and cannot be changed afterwards, so a reloaded
    /// configuration that says otherwise does not describe the policy in force.
    /// The filesystem is isolated once at startup and cannot be changed afterwards, so a reloaded configuration
    /// does not describe the mode in force.
    if (const auto filesystem_isolation_mode = getAppliedFilesystemIsolationMode())
        changeable_settings.insert(
            {"filesystem_isolation", {SettingFieldFilesystemIsolationMode(*filesystem_isolation_mode).toString(), ChangeableWithoutRestart::No}});
    if (const auto seccomp_mode = getInstalledSeccompMode())
        changeable_settings.insert(
            {"seccomp", {SettingFieldSeccompMode(*seccomp_mode).toString(), ChangeableWithoutRestart::No}});

    /// `keeper_hosts` is not a regular config setting; it is derived from the `<zookeeper>` config and follows
    /// it on config reload, so the live value diverges from the empty default stored in `ServerSettings`.
    const auto & config = context->getConfigRefSlow();

    changeable_settings.insert(
        {"public_macros", {fmt::format("{}", fmt::join(context->getMacros()->getPublicMacros(), ",")), ChangeableWithoutRestart::Yes}});
    if (zkutil::hasZooKeeperConfig(config))
    {
        zkutil::ZooKeeperArgs args(config, zkutil::getZooKeeperConfigName(config));
        changeable_settings.insert(
            {"keeper_hosts", {fmt::format("{}", fmt::join(args.hosts, ",")), ChangeableWithoutRestart::Yes}});
    }

    return changeable_settings;
}

}

void ServerSettings::dumpToSystemServerSettingsColumns(ServerSettingColumnsParams & params) const
{
    MutableColumns & res_columns = params.res_columns;
    ContextPtr context = params.context;

    const auto changeable_settings = collectChangeableServerSettings(context);

    for (const auto & setting : impl->all())
    {
        const auto & setting_name = setting.getName();
        String setting_path {setting.getPath()};

        const auto & changeable_settings_it = changeable_settings.find(setting_name);
        const bool is_changeable = (changeable_settings_it != changeable_settings.end());
        const bool has_live_value = is_changeable && changeable_settings_it->second.first.has_value();

        res_columns[0]->insert(setting_path.empty() ? setting_name : setting_path);
        res_columns[1]->insert(has_live_value ? *changeable_settings_it->second.first : setting.getValueString(/* show_secrets */ true));
        res_columns[2]->insert(setting.getDefaultValueString(/* show_secrets */ true));
        res_columns[3]->insert(setting.isValueChanged());
        res_columns[4]->insert(setting.getDescription());
        res_columns[5]->insert(setting.getTypeName());
        res_columns[6]->insert(is_changeable ? changeable_settings_it->second.second : ChangeableWithoutRestart::No);
        res_columns[7]->insert(setting.getTier() == SettingsTierType::OBSOLETE);
    }
}

std::optional<String> ServerSettings::tryGetLiveValueAsString(ContextPtr context, std::string_view name) const
{
    const auto changeable_settings = collectChangeableServerSettings(context);
    auto it = changeable_settings.find(String{name});
    if (it == changeable_settings.end())
        return std::nullopt;
    return it->second.first;
}
}
