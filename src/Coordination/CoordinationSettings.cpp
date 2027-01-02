#include <Coordination/CoordinationSettings.h>
#include <Coordination/KeeperConstants.h>
#include <Core/BaseSettings.h>
#include <Core/BaseSettingsFwdMacrosImpl.h>
#include <Common/Exception.h>
#include <IO/WriteHelpers.h>
#include <IO/WriteIntText.h>
#include <Common/ZooKeeper/ZooKeeperConstants.h>
#include <base/sanitizer_defs.h>
#include <base/unit.h>

#include <Poco/Util/AbstractConfiguration.h>

#include "config.h"


namespace DB
{
namespace ErrorCodes
{
    extern const int UNKNOWN_SETTING;
    extern const int NOT_IMPLEMENTED;
    extern const int BAD_ARGUMENTS;
    extern const int INVALID_CONFIG_PARAMETER;
}

/** These settings represent fine tunes for internal details of Coordination storages
  * and should not be changed by the user without a reason.
  */
#define LIST_OF_COORDINATION_SETTINGS(DECLARE, ALIAS) \
    DECLARE(Milliseconds, min_session_timeout_ms, Coordination::DEFAULT_MIN_SESSION_TIMEOUT_MS, "Min client session timeout", 0) \
    DECLARE(Milliseconds, session_timeout_ms, Coordination::DEFAULT_MAX_SESSION_TIMEOUT_MS, "Max client session timeout", 0) \
    DECLARE(Milliseconds, operation_timeout_ms, Coordination::DEFAULT_OPERATION_TIMEOUT_MS, "Default client operation timeout", 0) \
    DECLARE(Milliseconds, dead_session_check_period_ms, 500, "How often leader will check sessions to consider them dead and remove", 0) \
    DECLARE(Milliseconds, ttl_gc_period_ms, 250, "How often leader scans TTL nodes and enqueues TryRemove for expired nodes", 0) \
    DECLARE(NonZeroUInt64, ttl_gc_batch_size, 256, "The size of the batch of nodes to be removed by the garbage collector", 0) \
    DECLARE(Milliseconds, container_gc_period_ms, 60000, "How often leader scans container nodes and enqueues TryRemove for childless ones", 0) \
    DECLARE(NonZeroUInt64, container_gc_batch_size, 256, "The size of the batch of container nodes to be removed by the garbage collector", 0) \
    DECLARE(Milliseconds, container_gc_max_never_used_interval_ms, 0, "How long an empty container node that never had any children is kept before GC deletes it. 0 = disabled (default, container is kept indefinitely).", 0) \
    DECLARE(Milliseconds, heart_beat_interval_ms, 500, "Heartbeat interval between quorum nodes", 0) \
    DECLARE(Milliseconds, election_timeout_lower_bound_ms, 1000, "Lower bound of election timer (avoid too often leader elections)", 0) \
    DECLARE(Milliseconds, election_timeout_upper_bound_ms, 2000, "Upper bound of election timer (avoid too often leader elections)", 0) \
    DECLARE(Milliseconds, leadership_expiry_ms, 0, "Duration after which a leader will expire if it fails to receive responses from peers. Set it lower or equal to election_timeout_lower_bound_ms to avoid multiple leaders.", 0) \
    DECLARE(UInt64, reserved_log_items, 100000, "How many log items to store (don't remove during compaction)", 0) \
    DECLARE(UInt64, snapshot_distance, 100000, "How many log items we have to collect to write new snapshot", 0) \
    DECLARE(Bool, auto_forwarding, true, "Allow followers to forward cluster configuration changes (for example `reconfig`) to the leader. Other client requests do not depend on it: the request dispatcher forwards writes itself.", 0) \
    DECLARE(Milliseconds, shutdown_timeout, 5000, "How much time we will wait until RAFT shutdown", 0) \
    DECLARE(Milliseconds, session_shutdown_timeout, 10000, "How much time we will wait until sessions are closed during shutdown", 0) \
    DECLARE(Milliseconds, startup_timeout, 180000, "How much time we will wait until RAFT to start.", 0) \
    DECLARE(Milliseconds, sleep_before_leader_change_ms, 8000, "How much time we will wait before removing leader (so as leader could commit accepted but non-committed commands and they won't be lost -- leader removal is not synchronized with committing)", 0) \
    DECLARE(LogsLevel, raft_logs_level, LogsLevel::information, "Log internal RAFT logs into main server log level. Valid values: 'trace', 'debug', 'information', 'warning', 'error', 'fatal', 'none'", 0) \
    DECLARE(NonZeroUInt64, rotate_log_storage_interval, 100000, "How many records will be stored in one log storage file", 0) \
    DECLARE(UInt64, snapshots_to_keep, 3, "How many compressed snapshots to keep on disk", 0) \
    DECLARE(UInt64, stale_log_gap, 10000, "When node became stale and should receive snapshots from leader", 0) \
    DECLARE(UInt64, fresh_log_gap, 200, "When node became fresh", 0) \
    DECLARE(UInt64, max_request_queue_size, 100000, "Maximum number of request that can be in queue for processing", 0) \
    DECLARE(NonZeroUInt64, max_requests_batch_size, 100, "Max size of batch of requests that can be sent to RAFT", HOT_RELOAD) \
    DECLARE(UInt64, max_requests_batch_bytes_size, 100*1024, "Max size in bytes of batch of requests that can be sent to RAFT", HOT_RELOAD) \
    DECLARE(UInt64, max_read_batch_size, 100000, "Max size of batch of consecutive read requests that can be executed at once, possibly in parallel", HOT_RELOAD) \
    DECLARE(UInt64, max_read_batch_bytes_size, 10000000, "Max size in bytes of batch of consecutive read requests that can be executed at once, possibly in parallel", HOT_RELOAD) \
    DECLARE(UInt64, parallel_read_threads, 8, "Number of threads for parallel local read request processing. 0 means disabled.", HOT_RELOAD) \
    DECLARE(UInt64, parallel_read_chunk_size, 16, "Number of read requests each worker picks up atomically when parallel reads are enabled.", HOT_RELOAD) \
    DECLARE(UInt64, parallel_read_min_batch, 128, "Minimum batch size to trigger parallel read processing. Smaller batches are processed sequentially.", HOT_RELOAD) \
    DECLARE(UInt64, max_request_size, 0, "Max request size (in bytes). Zero means unlimited.", HOT_RELOAD) \
    DECLARE(NonZeroUInt64, max_requests_append_size, 100, "Max size of batch of requests that can be sent to replica in append request", 0) \
    DECLARE(UInt64, max_requests_append_bytes_size, 10*1024*1024, "Max size in bytes of batch of requests that can be sent to replica in append request", 0) \
    DECLARE(UInt64, max_flush_batch_size, 1000, "Max size of batch of requests that can be flushed together", 0) \
    DECLARE(UInt64, min_time_between_fsyncs_ms, 0, "Min time between changelog flushes (fsyncs if force_sync is enabled), counted from the start of the previous flush. Flush requests that arrive earlier are delayed to batch more appends into one flush", 0) \
    DECLARE(UInt64, max_requests_quick_batch_size, 100, "Obsolete setting, does nothing." , SettingsTierType::OBSOLETE) \
    DECLARE(Bool, quorum_reads, false, "Execute read requests as writes through whole RAFT consensus with similar speed", HOT_RELOAD) \
    DECLARE(Bool, force_sync, true, "Call fsync on each change in RAFT changelog", 0) \
    DECLARE(Bool, compress_logs, false, "Write compressed coordination logs in ZSTD format", 0) \
    DECLARE(Bool, compress_snapshots_with_zstd_format, true, "Write compressed snapshots in ZSTD format (instead of custom LZ4)", 0) \
    DECLARE(Int64, snapshot_zstd_compression_level, DEFAULT_KEEPER_SNAPSHOT_ZSTD_COMPRESSION_LEVEL, "ZSTD compression level for snapshots. Lower levels use less CPU but produce larger snapshots. Used only when compress_snapshots_with_zstd_format is enabled.", 0) \
    DECLARE(UInt64, snapshot_zstd_window_log, 23, "ZSTD window size of a chunked snapshot (see `snapshot_nodes_per_chunk`), as a power of two: 23 is 8 MiB. A wider window can make the snapshot smaller, but writing and loading it takes more memory. Must be 0 (the window of the compression level) or between 10 and 27. The window is never narrower than that of the compression level. Does not apply when `snapshot_nodes_per_chunk` is 0. Used only when compress_snapshots_with_zstd_format is enabled.", 0) \
    DECLARE(UInt64, snapshot_nodes_per_chunk, 100000, "Number of nodes in each independently compressed ZSTD frame of a written snapshot (a chunk also ends after about 32 MiB of uncompressed data). The frames are followed by a ZSTD skippable frame with an index of them, so that a snapshot can be loaded on several threads (see `snapshot_load_threads`). Any ZSTD decoder, also of older versions, reads such a snapshot as one stream. 0 writes the whole snapshot as one frame. Must be 0 or at least 1000. Used only when compress_snapshots_with_zstd_format is enabled.", 0) \
    DECLARE(UInt64, snapshot_load_threads, 0, "Number of threads that load a snapshot: they read the chunks of a chunked snapshot (see `snapshot_nodes_per_chunk`) and build the in-memory tree. 0 = automatically use the number of CPU cores, at most 16. 1 = use one thread. At most 256.", 0) \
    DECLARE(UInt64, snapshot_load_read_ahead_chunks, 0, "Number of chunks of a chunked snapshot (see `snapshot_nodes_per_chunk`) that each thread loading the snapshot from its file reads ahead of the chunk that it decompresses, each on a thread of its own. Each chunk read ahead holds its compressed bytes, a thread and an open reader of the file (on a remote disk, a connection and its read buffer) for each loading thread. 0 = automatically: 1 on a local disk, 4 on a remote disk, where each read first waits for the response to a request. At most 64.", 0) \
    DECLARE(UInt64, configuration_change_tries_count, 20, "How many times we will try to apply configuration change (add/remove server) to the cluster", 0) \
    DECLARE(Milliseconds, configuration_change_timeout_ms, 3600000, "Total time the leader tries to apply one change of `raft_configuration` from the config file (with `enable_reconfiguration` off). A refusal because another membership change is pending does not count toward `configuration_change_tries_count`, this limit ends the wait instead. 0 means no limit.", 0) \
    DECLARE(UInt64, max_log_file_size, 50 * 1024 * 1024, "Max size of the Raft log file. If possible, each created log file will preallocate this amount of bytes on disk. Set to 0 to disable the limit", 0) \
    DECLARE(UInt64, log_file_overallocate_size, 50 * 1024 * 1024, "If max_log_file_size is not set to 0, this value will be added to it for preallocating bytes on disk. If a log record is larger than this value, it could lead to uncaught out-of-space issues so a larger value is preferred", 0) \
    DECLARE(Bool, changelog_prefill_next_file, false, "If true, a background thread writes zeros into the next changelog file before the writer needs it, so that a changelog fsync does not wait for a filesystem journal commit. It helps with force_sync where an fsync is slow, such as network block storage (EBS). Works on Linux, with a local latest log disk, a non-zero max_log_file_size and uncompressed changelogs. Before a downgrade to a version without this setting, follow the steps in the Keeper documentation", 0) \
    DECLARE(UInt64, min_request_size_for_cache, 50 * 1024, "Obsolete setting, does nothing.", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, raft_limits_reconnect_limit, 50, "If connection to a peer is silent longer than this limit * (multiplied by heartbeat interval), we re-establish the connection.", 0) \
    DECLARE(UInt64, raft_limits_response_limit, 20, "Total wait time for a response is calculated by multiplying response_limit with heart_beat_interval_ms", 0) \
    DECLARE(Bool, async_replication, true, "Enable async replication. All write and read guarantees are preserved while better performance is achieved.", 0) \
    DECLARE(Bool, use_lsmt_storage, false, "Use LSM tree storage for nodes. Has about the same performance but lower memory usage.", 0) \
    DECLARE(Bool, storage_memory_only, false, "LSMT: keep all data in memory, don't write to files", 0) \
    DECLARE(UInt64, block_cache_size, 0, "LSMT: size of the in-memory cache of blocks read from files, in bytes. 0 means the size is block_cache_size_ratio of the amount of physical memory.", 0) \
    DECLARE(Float, block_cache_size_ratio, 0.7f, "LSMT: size of the in-memory cache of blocks read from files, as a fraction of the amount of physical memory. Used only when block_cache_size is 0.", 0) \
    DECLARE(UInt64, committed_memtable_size, 64 * 1024 * 1024, "LSMT: rotate the memtable when it exceeds this many bytes.", HOT_RELOAD) \
    DECLARE(UInt64, uncommitted_memtable_size, 16 * 1024 * 1024, "LSMT: rotate the uncommitted-state memtable when it exceeds this many bytes.", HOT_RELOAD) \
    DECLARE(UInt64, memtable_block_size, 32 * 1024, "LSMT: target size of memtable blocks, in bytes.", HOT_RELOAD) \
    DECLARE(UInt64, file_block_size, 32 * 1024, "LSMT: target size of blocks in files, in bytes.", HOT_RELOAD) \
    DECLARE(UInt64, file_block_group_compressed_size, 512 * 1024, "LSMT: target size of compressed group of blocks that are read together.", HOT_RELOAD) \
    DECLARE(UInt64, sorted_file_uncompressed_size, 32 * 1024 * 1024, "LSMT: target uncompressed size of a single file within a sorted run, in bytes.", HOT_RELOAD) \
    DECLARE(NonZeroUInt64, flush_threads, 2, "LSMT: number of background threads flushing memtables to files.", 0) \
    DECLARE(NonZeroUInt64, merge_threads, 3, "LSMT: number of background threads merging files.", 0) \
    DECLARE(UInt64, min_files_to_merge, 3, "LSMT: background merge will merge at least this many sorted runs at once.", HOT_RELOAD) \
    DECLARE(UInt64, max_files_to_merge, 20, "LSMT: background merge will merge at most this many sorted runs at once.", HOT_RELOAD) \
    DECLARE(Float, max_size_ratio, 0.7f, "LSMT: background merge will merge a range of sorted runs if the ratio [bytes in the lowest-numbered selected sorted run] / [bytes in all selected sorted runs] is less than this. Smaller values reduce write amplification, bigger values reduce the number of sorted runs.", HOT_RELOAD) \
    DECLARE(UInt64, unflushed_memtables_soft_limit, 4, "LSMT: throttle writes if there are at least this many memtables waiting for flush.", HOT_RELOAD) \
    DECLARE(UInt64, sorted_runs_soft_limit, 100, "LSMT: throttle writes if there are at least this many active sorted runs, implying merges are not keeping up or are misconfigured.", HOT_RELOAD) \
    DECLARE(UInt64, write_throttling_min_delay_us, 10000, "LSMT: when write throttling kicks in, this is the smallest delay added to a write, in microseconds. The delay grows exponentially (by write_throttling_factor) the further background work falls behind, up to write_throttling_max_delay_ms.", HOT_RELOAD) \
    DECLARE(UInt64, write_throttling_max_delay_us, 1000000, "LSMT: the maximum delay added to a write by write throttling, in microseconds.", HOT_RELOAD) \
    DECLARE(Float, write_throttling_factor, 32.0f, "LSMT: write throttling delay is multiplied by this factor if soft limit is exceeded by 2x. Should be greater than 1. Delay = write_throttling_min_delay_us * pow(write_throttling_factor, value / soft_limit - 1).", HOT_RELOAD) \
    DECLARE(UInt64, latest_logs_cache_size_threshold, 1_GiB, "Maximum memory held by the in-memory cache of latest log entries, counting the per-entry allocation overhead and not just the entries themselves. Ignored when `compress_logs` is enabled or Keeper reads compressed changelog files at startup, the cache is then unlimited.", 0) \
    DECLARE(UInt64, latest_logs_cache_entry_count_threshold, 200'000, "Maximum number of entries in in-memory cache of latest log entries. Ignored when `compress_logs` is enabled or Keeper reads compressed changelog files at startup, the cache is then unlimited.", 0) \
    DECLARE(UInt64, commit_logs_cache_size_threshold, 500_MiB, "Deprecated. Used as the value of log_readahead_commit_window_bytes if that setting is not itself set.", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, commit_logs_cache_entry_count_threshold, 100'000, "Deprecated, has no effect. Use log_readahead_commit_window_bytes instead.", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, disk_move_retries_wait_ms, 1000, "How long to wait between retries after a failure which happened while a file was being moved between disks.", 0) \
    DECLARE(UInt64, disk_move_retries_during_init, 100, "The amount of retries after a failure which happened while a file was being moved between disks during initialization.", 0) \
    DECLARE(UInt64, log_slow_total_threshold_ms, 5000, "Requests for which the total latency is larger than this settings will be logged", 0) \
    DECLARE(UInt64, log_slow_cpu_threshold_ms, 100, "Requests for which the CPU (preprocessing and processing) latency is larger than this settings will be logged", 0) \
    DECLARE(UInt64, log_slow_connection_operation_threshold_ms, 1000, "Log message if a certain operation took too long inside a single connection", 0) \
    DECLARE(Bool, use_xid_64, false, "Enable 64-bit XID. It is disabled by default because of backward compatibility", 0) \
    DECLARE(UInt64, write_log_entry_version, 0, "Raft log entry format to write. 0: one log entry per request (readable by all versions). 1: one log entry per batch of write requests. Increase only after all servers in the cluster are upgraded to a version that supports the new format.", HOT_RELOAD) \
    DECLARE(Bool, check_node_acl_on_remove, false, "When trying to remove a node, check ACLs from both the node itself and the parent node. If disabled, default behaviour will be used where only ACL from the parent node is checked", 0) \
    DECLARE(Bool, list_watch_on_child_data_change, false, "If enabled, the watch set by a list request that returns children stats or data (`FilteredListWithStatsAndData`, or `ListWithOptions` with `with_stat` or `with_data`) also fires, as a children-changed event on the listed path, when the data of a direct child that passes the request's filter changes or the ACL of any direct child changes. If disabled, such a request sets a plain children watch, which fires only when a child is created or removed, as in ZooKeeper. A change of the setting applies to watches set after it: a watch that is already set keeps its kind until it fires.", HOT_RELOAD) \
    DECLARE(UInt64, snapshot_transfer_chunk_size, 0, "Chunk size in bytes for snapshot transfer between Keeper nodes. Larger values reduce round-trips but increase per-message memory usage. 0 means disabled: the whole snapshot is sent as a single NuRaft object (compatibility behaviour with Keeper versions before 26.5). Must not exceed 1 GiB. With 0, snapshots of 2 GiB or larger cannot be transferred, because a single NuRaft message cannot exceed 2 GiB.", 0) \
    DECLARE(Bool, snapshot_transfer_remote_disk_streaming, false, "Send remote-disk snapshots to followers without caching the whole file in memory. Needs nonzero `snapshot_transfer_chunk_size`.", 0) \
    DECLARE(UInt64, write_snapshot_version, 8, "Snapshot format version to write. Increase only after all nodes in the cluster are upgraded to a version that supports the new format", HOT_RELOAD) \
    DECLARE(Bool, nuraft_test_mode, false, "Nuraft test mode. not enabled for production use", 0) \
    DECLARE(Bool, use_new_dispatcher, true, "Obsolete setting, does nothing.", SettingsTierType::OBSOLETE) \
    DECLARE(UInt64, max_in_flight_request_batches, 20, "Maximum number of request batches in flight in the request dispatcher pipeline", 0) \
    DECLARE(UInt64, max_request_queue_bytes_size, 100 * 1024 * 1024, "Maximum total bytes in the request queue before blocking new requests", 0) \
    DECLARE(UInt64, max_response_queue_bytes_size, 100 * 1024 * 1024, "Maximum total bytes across all response queues; the dispatch thread throttles at half this limit", 0) \
    DECLARE(Bool, optimize_read_order, true, "Reorder read requests within a batch to group them together for parallel execution, without changing ordering guarantees within each session", 0) \
    DECLARE(UInt64, dispatch_busy_wait_sleep_us, 100, "Dispatch and response threads periodically poll to check for work to do, sleeping between checks if idle (as opposed to waiting on something like a futex). The sleep duration is dispatch_busy_wait_sleep_us if there was recent activity, gradually backing off to dispatch_busy_wait_long_sleep_us when idle. Reducing these settings reduces request latency by about the same amount but increases cpu usage when the server is idle.", 0) \
    DECLARE(UInt64, dispatch_busy_wait_long_sleep_us, 10000, "See dispatch_busy_wait_sleep_us", 0) \
    DECLARE(Milliseconds, stream_suspect_retry_delay_ms, 1000, "Delay before reconnecting to the leader after a stream breaks while the new stream is suspected to be unhealthy", 0) \
    DECLARE(Milliseconds, stream_in_flight_drain_timeout_ms, 5000, "Maximum time to wait for in-flight requests to drain after a stream break (e.g. leader change) before dropping them", 0) \
    DECLARE(Bool, nuraft_use_bg_thread_for_snapshot_io, false, "Use a background thread for NuRaft snapshot IO instead of reading snapshot objects synchronously from Raft worker threads.", 0) \
    DECLARE(Bool, nuraft_streaming_mode, true, "Enable NuRaft streaming mode, which allows multiple in-flight AppendEntries requests to followers instead of strict one-by-one pipeline. Increases write throughput, especially in high-latency environments (e.g. cross-zone Kubernetes).", 0) \
    DECLARE(UInt64, nuraft_max_log_gap_in_stream, 0, "Maximum number of in-flight log entries per follower when streaming mode is enabled. Acts as a throttling cap. Only effective when nuraft_streaming_mode is true.", 0) \
    DECLARE(UInt64, commit_profiler_real_time_period_ns, 0, "Period for real clock timer of the query profiler on the Keeper commit thread (in nanoseconds). The profiling results appear in system.trace_log with query_id = 'KeeperCommit'. 0 means disabled.", 0) \
    DECLARE(UInt64, nuraft_max_bytes_in_flight_in_stream, 32 * 1024 * 1024, "Maximum bytes of in-flight data per follower when streaming mode is enabled. Acts as a data volume throttle. Only effective when nuraft_streaming_mode is true.", 0) \
    DECLARE(UInt64, nuraft_max_uncommitted_log_entries, 100000, "Maximum number of uncommitted NuRaft log entries on the leader before rejecting new client requests. 0 disables the limit.", 0) \
    DECLARE(Milliseconds, slow_member_backpressure_no_progress_timeout_ms, 300000, "How long the leader keeps waiting for a replica that makes no progress at all, while the slow member backpressure is switched on with the `bpon` four letter command, before leaving it behind. Progress means an accepted response: log entries taken, or a snapshot object saved, so a replica that is merely slow keeps resetting this and only one that is stuck stops being waited for. The default is five minutes, and it is meant to be that large: a replica applying a large snapshot can be quiet for minutes and is exactly the one worth waiting for, so a timeout in seconds would abandon it just as waiting started to pay off. A replica the leader cannot reach at all is dropped straight away, without waiting for this. 0 means the leader never stops waiting for a replica it can reach.", 0) \
    DECLARE(UInt64, slow_member_backpressure_max_uncommitted_log_entries, 0, "The value `nuraft_max_uncommitted_log_entries` takes while the slow member backpressure is switched on with the `bpon` four letter command. Holding the commit index back does not stop the leader appending, so without a tighter limit the log runs further ahead and the replica falls further behind instead of catching up. Tightening it makes the leader refuse new requests with a retriable error until the replica closes the gap. 0 leaves the limit unchanged.", 0) \
    DECLARE(UInt64, nuraft_append_entries_backward_probe_throttle_threshold, 5, "Number of consecutive backward log-match probes after which NuRaft limits append entries payloads to one log entry. 0 disables the throttle.", 0) \
    DECLARE(Milliseconds, nuraft_snapshot_sync_ctx_timeout_ms, 0, "Timeout for a single snapshot-install round trip to a follower. 0 means derive it from raft_limits_response_limit * heart_beat_interval_ms (~10 s), which is a request-responsiveness budget and is usually far below the time a large snapshot needs to apply, so a follower that installed the snapshot successfully can have its acknowledgement discarded. Also applies to the add-server snapshot path. Size it against the slowest single-object install round trip - read, queue, transfer, save, apply and response delivery - not against apply time alone. Requires a restart.", 0) \
    DECLARE(UInt64, nuraft_thread_pool_size, 0, "Number of NuRaft asio worker threads, which do the Raft network communication between Keeper servers and run the handlers of the Raft messages. 0 means max(16, number of CPU cores), as in older versions. At most 256. Requires a restart. The best value depends on the number of servers: on a 3-server cluster fewer threads (for example 2) lowered the CPU usage and raised the write throughput, but a 5-server cluster needed about 8 threads to match 16.", 0) \
    DECLARE(Bool, log_readahead_enabled, true, "Enable per-peer decoded read-ahead for changelog catch-up reads.", 0) \
    DECLARE(NonZeroUInt64, log_readahead_window_bytes, 64_MiB, "Maximum bytes of decoded entries buffered per peer reader. Should be at least as large as a typical append-entries batch.", 0) \
    DECLARE(NonZeroUInt64, log_readahead_max_peer_readers, 8, "Maximum number of concurrent per-peer read-ahead readers.", 0) \
    DECLARE(NonZeroUInt64, log_readahead_eviction_timeout_ms, 30000, "Idle timeout in milliseconds after which an inactive per-peer reader, or the commit reader, is evicted. Worst case is approximately twice this value due to the scan gate interval.", 0) \
    DECLARE(UInt64, log_readahead_pool_threads, 0, "Number of threads in the dedicated read-ahead thread pool. 0 = derive from max_peer_readers.", 0) \
    DECLARE(UInt64, log_readahead_serve_wait_timeout_ms, 200, "Maximum time in milliseconds to wait for the background fill before falling back to a direct read.", 0) \
    DECLARE(NonZeroUInt64, log_readahead_chunk_size, 16, "Number of log entries decoded per chunk under file_mutex in the read-ahead fill task. Smaller values improve responsiveness to rewinds at the cost of more lock overhead.", 0) \
    DECLARE(UInt64, log_readahead_commit_window_bytes, 16_MiB, "Maximum total size of decoded log entries buffered ahead of the commit thread. This is a prefetch window, not a cache: entries are produced in order by one fill task and popped by the commit thread as it consumes them, so the window only has to cover the gap between the two rates, and a value in the tens of MiB is already hundreds of thousands of entries. 0 disables commit read-ahead (commit reads entries from disk one by one).", 0) \
    DECLARE(UInt64, log_startup_read_max_streams, 0, "Maximum number of changelog files read concurrently during Keeper startup. 0 = automatically use the number of CPU cores. 1 = use the serial (pre-parallel) startup read. Effective parallelism is capped by the number of changelog files that need to be read; consider lowering on seek-bound storage (HDD, IOPS-capped volumes).", 0) \
    DECLARE(NonZeroUInt64, log_startup_read_buffer_size, 8 * 1024 * 1024, "Per-stream read buffer size (bytes) used while reading changelogs at Keeper startup. Must be greater than 0. The buffer is additionally clamped to the file size.", 0) \

DECLARE_SETTINGS_TRAITS(CoordinationSettingsTraits, LIST_OF_COORDINATION_SETTINGS, COORDINATION_SETTINGS_SUPPORTED_TYPES)

struct CoordinationSettingsImpl : public BaseSettings<CoordinationSettingsTraits>
{
    void loadFromConfig(const String & config_elem, const Poco::Util::AbstractConfiguration & config);
};

IMPLEMENT_SETTINGS_TRAITS_CUSTOM_IMPL(CoordinationSettingsTraits, LIST_OF_COORDINATION_SETTINGS, CoordinationSettings, CoordinationSetting)

void CoordinationSettingsImpl::loadFromConfig(const String & config_elem, const Poco::Util::AbstractConfiguration & config)
{
    if (!config.has(config_elem))
        return;

    Poco::Util::AbstractConfiguration::Keys config_keys;
    config.keys(config_elem, config_keys);

    try
    {
        for (const String & key : config_keys)
            set(key, config.getString(config_elem + "." + key));
    }
    catch (Exception & e)
    {
        if (e.code() == ErrorCodes::UNKNOWN_SETTING)
            e.addMessage("in Coordination settings config");
        throw;
    }

    /// for backwards compatibility we set max_requests_append_size to max_requests_batch_size
    /// if max_requests_append_size was not changed
    if (!(*this)[CoordinationSetting::max_requests_append_size].changed)
        (*this)[CoordinationSetting::max_requests_append_size] = (*this)[CoordinationSetting::max_requests_batch_size];

    /// commit_logs_cache_size_threshold is OBSOLETE; map it onto log_readahead_commit_window_bytes
    /// if the new setting was not itself explicitly set.
    if ((*this)[CoordinationSetting::commit_logs_cache_size_threshold].changed
        && !(*this)[CoordinationSetting::log_readahead_commit_window_bytes].changed)
        (*this)[CoordinationSetting::log_readahead_commit_window_bytes] = (*this)[CoordinationSetting::commit_logs_cache_size_threshold];

    if ((*this)[CoordinationSetting::snapshot_transfer_chunk_size] > 1_GiB)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The Keeper setting `snapshot_transfer_chunk_size` must not exceed {} bytes, got {}",
            1_GiB, (*this)[CoordinationSetting::snapshot_transfer_chunk_size].value);

    if ((*this)[CoordinationSetting::snapshot_transfer_remote_disk_streaming].value
        && (*this)[CoordinationSetting::snapshot_transfer_chunk_size].value == 0)
        throw Exception(
            ErrorCodes::INVALID_CONFIG_PARAMETER,
            "The Keeper setting `snapshot_transfer_remote_disk_streaming` requires a nonzero `snapshot_transfer_chunk_size`");

    /// NuRaft starts one thread per worker and keeps their number in an `unsigned int`.
    if (const UInt64 pool_size = (*this)[CoordinationSetting::nuraft_thread_pool_size]; pool_size > 256)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The Keeper setting `nuraft_thread_pool_size` must be at most 256, got {}", pool_size);

    /// One frame per handful of nodes would cost compression ratio and time for no gain.
    if (const UInt64 nodes_per_chunk = (*this)[CoordinationSetting::snapshot_nodes_per_chunk]; nodes_per_chunk != 0 && nodes_per_chunk < 1000)
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The Keeper setting `snapshot_nodes_per_chunk` must be 0 or at least 1000, got {}",
            nodes_per_chunk);

    /// A ZSTD decoder with default settings, such as the one of `KeeperSnapshotReader`, refuses a window above 2^27 bytes.
    if (const UInt64 window_log = (*this)[CoordinationSetting::snapshot_zstd_window_log]; window_log != 0 && (window_log < 10 || window_log > 27))
        throw Exception(
            ErrorCodes::BAD_ARGUMENTS,
            "The Keeper setting `snapshot_zstd_window_log` must be 0 or between 10 and 27, got {}",
            window_log);

    if (const UInt64 load_threads = (*this)[CoordinationSetting::snapshot_load_threads]; load_threads > 256)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The Keeper setting `snapshot_load_threads` must be at most 256, got {}", load_threads);
    if (const UInt64 read_ahead = (*this)[CoordinationSetting::snapshot_load_read_ahead_chunks]; read_ahead > 64)
        throw Exception(ErrorCodes::BAD_ARGUMENTS, "The Keeper setting `snapshot_load_read_ahead_chunks` must be at most 64, got {}", read_ahead);

#if defined(MEMORY_SANITIZER)
    if ((*this)[CoordinationSetting::commit_profiler_real_time_period_ns].changed
        && (*this)[CoordinationSetting::commit_profiler_real_time_period_ns].value != 0)
        throw Exception(
            ErrorCodes::NOT_IMPLEMENTED,
            "The Keeper setting `commit_profiler_real_time_period_ns` is not supported in a MemorySanitizer build");
#endif
}

CoordinationSettings::CoordinationSettings() : impl(std::make_unique<CoordinationSettingsImpl>())
{
}

CoordinationSettings::CoordinationSettings(const CoordinationSettings & settings)
    : impl(std::make_unique<CoordinationSettingsImpl>(*settings.impl))
{
}

CoordinationSettings::~CoordinationSettings() = default;

COORDINATION_SETTINGS_SUPPORTED_TYPES(CoordinationSettings, IMPLEMENT_SETTING_SUBSCRIPT_OPERATOR)

void CoordinationSettings::loadFromConfig(const String & config_elem, const Poco::Util::AbstractConfiguration & config)
{
    impl->loadFromConfig(config_elem, config);
}

void CoordinationSettings::dump(WriteBufferFromOwnString & buf) const
{
    for (const auto & field : impl->all())
    {
        writeText(field.getName(), buf);
        buf.write('=');
        Field val = field.getValue();
        /// Format bool as "true"/"false" instead of "1"/"0" for compatibility.
        if (val.getType() == Field::Types::Bool)
            writeText(val.safeGet<UInt64>() ? "true" : "false", buf);
        else
            writeText(field.getValueString(/* show_secrets */ true), buf);
        buf.write('\n');
    }
}

void CoordinationSettings::updateHotReloadableSettings(const CoordinationSettings & new_settings)
{
    impl->updateHotReloadableSettings(*new_settings.impl);
}

[[clang::no_destroy]] const String KeeperConfiguration::DEFAULT_FOUR_LETTER_WORD_CMD =
#if USE_JEMALLOC
"jmst,jmfp,jmep,jmdp,"
#endif
"conf,cons,crst,envi,ruok,srst,srvr,stat,wchs,dirs,mntr,isro,rcvr,apiv,csnp,lgif,rqld,rclc,clrs,ftfl,ydld,bpon,bpof,pfev,lgrq";

KeeperConfiguration::KeeperConfiguration()
    : server_id(NOT_EXIST)
    , enable_ipv6(true)
    , tcp_port(NOT_EXIST)
    , tcp_port_secure(NOT_EXIST)
    , standalone_keeper(false)
{
}


void KeeperConfiguration::dump(WriteBufferFromOwnString & buf) const
{
    auto write_int = [&buf](int64_t value)
    {
        writeIntText(value, buf);
        buf.write('\n');
    };

    auto write_bool = [&buf](bool value)
    {
        String str_val = value ? "true" : "false";
        writeText(str_val, buf);
        buf.write('\n');
    };

    writeText("server_id=", buf);
    write_int(server_id);

    writeText("enable_ipv6=", buf);
    write_bool(enable_ipv6);

    if (tcp_port != NOT_EXIST)
    {
        writeText("tcp_port=", buf);
        write_int(tcp_port);
    }
    if (tcp_port_secure != NOT_EXIST)
    {
        writeText("tcp_port_secure=", buf);
        write_int(tcp_port_secure);
    }

    writeText("four_letter_word_allow_list=", buf);
    writeText(four_letter_word_allow_list, buf);
    buf.write('\n');
}

KeeperConfigurationPtr
KeeperConfiguration::loadFromConfig(const Poco::Util::AbstractConfiguration & config, bool standalone_keeper_)
{
    auto ret = std::make_shared<KeeperConfiguration>();

    ret->server_id = config.getInt("keeper_server.server_id");
    ret->standalone_keeper = standalone_keeper_;

    ret->enable_ipv6 = config.getBool("keeper_server.enable_ipv6", true);

    if (config.has("keeper_server.tcp_port"))
    {
        ret->tcp_port = config.getInt("keeper_server.tcp_port");
    }
    if (config.has("keeper_server.tcp_port_secure"))
    {
        ret->tcp_port_secure = config.getInt("keeper_server.tcp_port_secure");
    }
    if (config.has("keeper_server.superdigest"))
    {
        ret->super_digest = config.getString("keeper_server.superdigest");
    }

    ret->four_letter_word_allow_list = config.getString(
        "keeper_server.four_letter_word_allow_list",
        config.getString("keeper_server.four_letter_word_white_list",
                         DEFAULT_FOUR_LETTER_WORD_CMD));

    return ret;
}

}
