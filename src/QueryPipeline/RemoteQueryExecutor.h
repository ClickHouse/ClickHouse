#pragma once

#include <Client/ConnectionPool.h>
#include <Client/IConnections.h>
#include <Client/ConnectionPoolWithFailover.h>
#include <Common/OpenTelemetryTraceContext.h>
#include <Common/UniqueLock.h>
#include <Common/VectorWithMemoryTracking.h>
#include <Core/SettingsEnums.h>
#include <Core/UUID.h>
#include <Interpreters/ClientInfo.h>
#include <IO/Progress.h>
#include <Common/TimerDescriptor.h>
#include <Storages/IStorage_fwd.h>
#include <Parsers/StorageID.h>
#include <sys/types.h>
#include <atomic>
#include <chrono>
#include <condition_variable>


namespace DB
{

class Context;

struct UnavailableShardTracker;
using UnavailableShardTrackerPtr = std::shared_ptr<UnavailableShardTracker>;

class IThrottler;
using ThrottlerPtr = std::shared_ptr<IThrottler>;

struct Progress;
using ProgressCallback = std::function<void(const Progress & progress)>;

struct ProfileInfo;
using ProfileInfoCallback = std::function<void(const ProfileInfo & info)>;

using ProfileEventsCallback = std::function<void(const Block & block)>;

struct ClusterFunctionReadTaskResponse;
using ClusterFunctionReadTaskResponsePtr = std::shared_ptr<ClusterFunctionReadTaskResponse>;

class RemoteQueryExecutorReadContext;

class ParallelReplicasReadingCoordinator;

/// Takes the number of the replica and a flag that becomes true when the replica's query executor is cancelled or finished.
using TaskIterator = std::function<ClusterFunctionReadTaskResponsePtr(size_t, const std::atomic_bool &)>;

/// This class allows one to launch queries on remote replicas of one shard and get results
class RemoteQueryExecutor
{
public:
    using ReadContext = RemoteQueryExecutorReadContext;

    /// To avoid deadlock in case of OOM and timeout in CancellationChecker
    using LockAndBlocker = LockAndOverCommitTrackerBlocker<std::lock_guard, std::mutex>;

    /// We can provide additional logic for RemoteQueryExecutor
    /// For example for s3Cluster table function we provide an Iterator over tasks to do.
    /// Nodes involved into the query send request for a new task and we answer them using this object.
    /// In case of parallel reading from replicas we provide a Coordinator object
    /// Every replica will tell us about parts and mark ranges it wants to read and coordinator will
    /// decide whether to deny or to accept that request.
    struct Extension
    {
        std::shared_ptr<TaskIterator> task_iterator = nullptr;
        std::shared_ptr<ParallelReplicasReadingCoordinator> parallel_reading_coordinator = nullptr;
        std::optional<IConnections::ReplicaInfo> replica_info = {};
        /// Exclude a parallel replica that does not have a table of the query, or whose table differs from the one in the
        /// shipped plan, if it fails on it before it is given ranges, instead of failing the query. For a read of plan-based
        /// parallel replicas, whose connection checks no table, and for a distributed `INSERT SELECT`, whose replicas need
        /// the source and the target table.
        bool skip_replica_that_cannot_read_table = false;
        /// Lowest cluster function protocol version of the connected replicas, stored before the first task request.
        std::shared_ptr<std::atomic<UInt64>> min_worker_cluster_function_protocol_version = nullptr;
    };

    /// Identifies the shard this executor reads for, for introspection (OpenTelemetry span
    /// attributes). Filled only where the caller acts on behalf of a cluster shard.
    struct ShardScope
    {
        String cluster;
        UInt32 shard_num = 0;
        /// With parallel replicas the executor reads for one replica of the shard rather than
        /// for the shard as a whole. Optional because 0 is a valid replica number.
        std::optional<size_t> replica_num = {};
    };

    /// Takes a connection pool for a node (not cluster)
    RemoteQueryExecutor(
        ConnectionPoolPtr pool,
        const String & query_,
        SharedHeader header_,
        ContextPtr context_,
        ThrottlerPtr throttler = nullptr,
        const Scalars & scalars_ = Scalars(),
        const Tables & external_tables_ = Tables(),
        QueryProcessingStage::Enum stage_ = QueryProcessingStage::Complete,
        const std::optional<Extension> & extension_ = std::nullopt,
        ConnectionPoolWithFailoverPtr connection_pool_with_failover_ = nullptr,
        std::shared_ptr<const QueryPlan> query_plan_ = nullptr);

    /// Takes already set connection.
    RemoteQueryExecutor(
        Connection & connection,
        const String & query_,
        SharedHeader header_,
        ContextPtr context_,
        ThrottlerPtr throttler_ = nullptr,
        const Scalars & scalars_ = Scalars(),
        const Tables & external_tables_ = Tables(),
        QueryProcessingStage::Enum stage_ = QueryProcessingStage::Complete,

        const std::optional<Extension> & extension_ = std::nullopt);

    /// Accepts several connections already taken from pool.
    /// The optional `pool` parameter keeps the connection pool alive while entries are in use,
    /// preventing use-after-free when the pool would otherwise be destroyed before the entries.
    RemoteQueryExecutor(
        ConnectionPoolEntries && connections_,
        const String & query_,
        SharedHeader header_,
        ContextPtr context_,
        const ThrottlerPtr & throttler = nullptr,
        const Scalars & scalars_ = Scalars(),
        const Tables & external_tables_ = Tables(),
        QueryProcessingStage::Enum stage_ = QueryProcessingStage::Complete,
        std::shared_ptr<const QueryPlan> query_plan_ = nullptr,
        std::optional<Extension> extension_ = std::nullopt,
        ConnectionPoolWithFailoverPtr pool = nullptr);

    /// Takes a pool and gets one or several connections from it.
    RemoteQueryExecutor(
        const ConnectionPoolWithFailoverPtr & pool,
        const String & query_,
        SharedHeader header_,
        ContextPtr context_,
        const ThrottlerPtr & throttler = nullptr,
        const Scalars & scalars_ = Scalars(),
        const Tables & external_tables_ = Tables(),
        QueryProcessingStage::Enum stage_ = QueryProcessingStage::Complete,
        std::shared_ptr<const QueryPlan> query_plan_ = nullptr,
        std::optional<Extension> extension_ = std::nullopt,
        GetPriorityForLoadBalancing::Func priority_func = {});

    ~RemoteQueryExecutor();

    /// Create connection and send query, external tables and scalars.
    ///
    /// @param query_kind - kind of query, usually it is SECONDARY_QUERY,
    ///                     since this is the queries between servers
    ///                     (for which this code was written in general).
    ///                     But clickhouse-benchmark uses the same code,
    ///                     and it should pass INITIAL_QUERY.
    void sendQuery(ClientInfo::QueryKind query_kind = ClientInfo::QueryKind::SECONDARY_QUERY, AsyncCallback async_callback = {});
    void sendQueryUnlocked(ClientInfo::QueryKind query_kind = ClientInfo::QueryKind::SECONDARY_QUERY, AsyncCallback async_callback = {}) TSA_REQUIRES(was_cancelled_mutex);

    /// Stage used when a remote replica is too old to receive the query plan and the executor sends SQL instead.
    void setQueryPlanFallbackStage(QueryProcessingStage::Enum stage_) { query_plan_fallback_stage = stage_; }

    int sendQueryAsync();

    struct ReadResult
    {
        enum class Type : uint8_t
        {
            Data,
            ParallelReplicasToken,
            FileDescriptor,
            Finished,
            Nothing
        };

        explicit ReadResult(Block block_)
            : type(Type::Data)
            , block(std::move(block_))
        {}

        explicit ReadResult(int fd_)
            : type(Type::FileDescriptor)
            , fd(fd_)
        {}

        explicit ReadResult(Type type_)
            : type(type_)
        {
            chassert(type != Type::Data && type != Type::FileDescriptor);
        }

        [[nodiscard]] Type getType() const { return type; }

        Block getBlock()
        {
            chassert(type == Type::Data);
            return std::move(block);
        }

        [[nodiscard]] int getFileDescriptor() const
        {
            chassert(type == Type::FileDescriptor);
            return fd;
        }

        const Type type;
        Block block;
        const int fd{-1};
    };

    /// Read next block of data. Returns empty block if query is finished.
    Block readBlock();

    ReadResult read();

    /// Async variant of read. Returns ready block or file descriptor which may be used for polling.
    ReadResult readAsync();

    /// Receive all remain packets and finish query.
    /// It should be cancelled after read returned empty block.
    void finish();

    /// Cancel query execution. Sends Cancel packet and ignore others.
    /// This method may be called from separate thread.
    void cancel();

    /// Get totals and extremes if any.
    Block getTotals() { return std::move(totals); }
    Block getExtremes() { return std::move(extremes); }

    /// Set callback for progress. It will be called on Progress packet.
    void setProgressCallback(ProgressCallback callback);

    /// Set callback for profile info. It will be called on ProfileInfo packet.
    void setProfileInfoCallback(ProfileInfoCallback callback);

    /// Set callback for profile events. It will be called on ProfileEvents packet.
    void setProfileEventsCallback(ProfileEventsCallback callback);

    /// Set the query_id. For now, used by performance test to later find the query
    /// in the server query_log. Must be called before sending the query to the server.
    void setQueryId(const std::string& query_id_) { chassert(!sent_query); query_id = query_id_; }

    /// Specify how we allocate connections on a shard.
    void setPoolMode(PoolMode pool_mode_) { pool_mode = pool_mode_; }

    void setMainTable(StorageID main_table_) { main_table = std::move(main_table_); }

    /// Must be called before sending the query.
    void setShardScope(ShardScope shard_scope_) { chassert(!sent_query); shard_scope = std::move(shard_scope_); }

    void setLogger(LoggerPtr logger) { log = logger; }

    void setUnavailableShardTracker(UnavailableShardTrackerPtr tracker) { unavailable_shard_tracker = std::move(tracker); }

    void setDistributedFanout(size_t total_connections) { distributed_fanout = total_connections; }

    /// Opt in to network-error retries (`distributed_query_retries`). Default is off: only proven
    /// read-only paths may enable this, and the executor must have a `ConnectionPoolWithFailover`
    /// to reacquire the connections from (the retry is silently impossible otherwise).
    /// Retries stay disabled if a quota of the user limits the rows or bytes to read, see the definition.
    void enableQueryRetries();

    /// Opt out of them again: `RemoteSource` does so when the limits of the query, possibly inherited from
    /// an outer query, are checked against the progress that a retry would defer (see `mayRetryAfterNetworkError`).
    void disableQueryRetries() { allow_query_retry = false; }

    /// The header is the structure of the result of the remote query: the blocks received are adapted to it,
    /// and a header with no columns means a result whose rows carry no values. A caller that does not know
    /// the structure passes no header (`nullptr`) and gets the blocks as the remote server sends them.
    const Block & getHeader() const { return *header; }
    const SharedHeader & getSharedHeader() const { return header; }

    IConnections & getConnections() { return *connections; }

    /// The skip decision on its own; `needToSkipUnavailableShard` also reports it.
    bool shouldSkipUnavailableShard() const;
    bool needToSkipUnavailableShard();

    /// Reports a skipped shard to `unavailable_shard_tracker` (if any), enforcing the
    /// `max_skip_unavailable_shards_num` / `max_skip_unavailable_shards_ratio` limits.
    /// Throws `TOO_MANY_UNAVAILABLE_SHARDS` once the limits are exceeded, and
    /// `ALL_CONNECTION_TRIES_FAILED` once every execution unit was skipped without returning data.
    /// Because it throws, finish the skipped shard's fragment span first, or the skip is lost from it.
    void reportShardSkipped();

    bool isReplicaUnavailable() const { return extension && extension->parallel_reading_coordinator && connections->size() == 0; }

    /// return true if parallel replica packet was processed
    bool processParallelReplicaPacketIfAny();

    bool isFinished() const { return finished; }

    bool isCancelled() const { LockAndBlocker lock(was_cancelled_mutex); return was_cancelled; }

private:
    RemoteQueryExecutor(
        const String & query_,
        SharedHeader header_,
        ContextPtr context_,
        const Scalars & scalars_,
        const Tables & external_tables_,
        QueryProcessingStage::Enum stage_,
        std::shared_ptr<const QueryPlan> query_plan_,
        std::optional<Extension> extension_,
        GetPriorityForLoadBalancing::Func priority_func = {});

    SharedHeader header;
    Block totals;
    Block extremes;

    std::function<std::unique_ptr<IConnections>(AsyncCallback)> create_connections;
    std::unique_ptr<IConnections> connections;
    std::unique_ptr<ReadContext> read_context;

    const String query;
    std::shared_ptr<const QueryPlan> query_plan;
    String query_id;
    ContextPtr context;

    ProgressCallback progress_callback;
    ProfileInfoCallback profile_info_callback;
    ProfileEventsCallback profile_events_callback;

    /// Scalars needed to be sent to remote servers
    Scalars scalars;
    /// Temporary tables needed to be sent to remote servers
    Tables external_tables;
    QueryProcessingStage::Enum stage;
    QueryProcessingStage::Enum query_plan_fallback_stage = QueryProcessingStage::Complete;

    /// Shard identification for the OpenTelemetry span covering this executor.
    ShardScope shard_scope;

    /// Span covering the whole fragment execution: establishing the connections, sending the query
    /// and reading the data until `EndOfStream`, an exception or a cancel. Owned and finished by the
    /// executor on both the synchronous and the asynchronous path; the read context fiber runs inside it.
    /// Empty until the query is sent, and for a query that is not traced.
    std::optional<OpenTelemetry::ManualSpan> fragment_span TSA_GUARDED_BY(was_cancelled_mutex);
    /// The context the fragment runs in: the query trace with `fragment_span` as the current span. Seeds the read context fiber.
    OpenTelemetry::TracingContextOnThread fragment_trace_context TSA_GUARDED_BY(was_cancelled_mutex);

    std::optional<Extension> extension;
    /// Initiator identifier for distributed task processing
    std::shared_ptr<TaskIterator> task_iterator;

    /// Streams for reading from temporary tables and following sending of data
    /// to remote servers for GLOBAL-subqueries
    std::vector<ExternalTablesData> external_tables_data; // STYLE_CHECK_ALLOW_STD_CONTAINERS
    std::mutex external_tables_mutex;

    /// Connections to replicas are established, but no queries are sent yet
    bool established = false;

    /// Query is sent (used before getting first block)
    bool sent_query { false };

    /** All data from all replicas are received, before EndOfStream packet.
      * To prevent desynchronization, if not all data is read before object
      * destruction, it's required to send cancel query request to replicas and
      * read all packets before EndOfStream
      */
    bool finished = false;

    /** Cancel query request was sent to all replicas because data is not needed anymore
      * This behaviour may occur when:
      * - data size is already satisfactory (when using LIMIT, for example)
      * - an exception was thrown from client side
      */
    mutable std::mutex was_cancelled_mutex;
    bool was_cancelled TSA_GUARDED_BY(was_cancelled_mutex) = false;
    /// Notified when `was_cancelled` is set, to interrupt the wait before a retry after a network error.
    std::condition_variable retry_backoff_cv;

    /// Set by `cancel` and `finish` before they take `was_cancelled_mutex`, which is held while the task iterator
    /// chooses a task, so that it can stop waiting for one.
    std::atomic_bool stop_waiting_for_read_task = false;

    /// Non-zero while a thread is inside `finish`, the state in which `cancel` has nothing to add:
    /// `finish` reaches its drain only after `tryCancel` sent the Cancel packet, and on every earlier
    /// return `cancelUnlocked` would find `finished`, `hasThrownException` or `was_cancelled` already
    /// set. A counter because `work` and `onUpdatePorts` can enter `finish` on different threads.
    /// Lock order is this mutex before `was_cancelled_mutex`; only the `cancel_in_finish_drain`
    /// failpoint reverses it, and there the counter is non-zero so `cancel` returns without locking.
    mutable std::mutex finish_gate_mutex;
    size_t finish_in_progress TSA_GUARDED_BY(finish_gate_mutex) = 0;

    /// Whether this replica has sent its initial announcement. Until it does, the only packet it can
    /// owe us is that announcement - see `tryCancel`.
    std::atomic_bool announcement_received = false;

    /// Set when `tryCancel` left a packet undrained, so the destructor knows the connection is
    /// unsynchronised and must be disconnected rather than returned to the pool.
    std::atomic_bool drain_was_skipped = false;

    /** An exception from replica was received. No need in receiving more packets or
      * requesting to cancel query execution
      */
    bool got_exception_from_replica = false;

    /** Whether the shard has already returned any data block with rows.
      * Used by `skip_unavailable_shards_mode = unavailable_or_exception_before_processing`
      * to decide whether an exception arrived before the shard started returning results.
      */
    bool got_data_from_replica = false;

    /// Cached `skip_unavailable_shards` settings, read once at construction time.
    const bool skip_unavailable_shards;
    const SkipUnavailableShardsMode skip_unavailable_shards_mode;

    /** Returns true if an exception packet received from the shard should be silently
      * ignored according to `skip_unavailable_shards` and `skip_unavailable_shards_mode`.
      */
    bool shouldIgnoreShardException(int exception_code) const;

    /// Excludes a parallel replica that does not have a table of the query, if it failed on it before it was given ranges.
    bool skipParallelReplicaThatCannotReadTable(const Exception & exception) TSA_REQUIRES(was_cancelled_mutex);

    /** Unknown packet was received from replica. No need in receiving more packets or
      * requesting to cancel query execution
      */
    bool got_unknown_packet_from_replica = false;

#if defined(OS_LINUX) || defined(OS_DARWIN)
    bool packet_in_progress = false;
#endif

    PoolMode pool_mode = PoolMode::GET_MANY;
    StorageID main_table = StorageID::createEmpty();

    /// The failover pool the connections are taken from, if any. Used to reacquire the connections
    /// for a retry after a network error and to penalize the replica whose established connection
    /// failed, so that the retry prefers another replica even under deterministic `load_balancing`
    /// policies. A retry is impossible without it.
    ConnectionPoolWithFailoverPtr failover_pool;

    LoggerPtr log = getLogger("RemoteQueryExecutor");

    UnavailableShardTrackerPtr unavailable_shard_tracker;
    bool shard_skip_reported = false;

    /// Total number of remote connections across all shards, used to scale interactive_delay.
    size_t distributed_fanout = 0;

    GetPriorityForLoadBalancing::Func priority_func;

    const bool read_packet_type_separately = false;

    /// Send all scalars to remote servers
    void sendScalars();

    /// Send all temporary tables to remote servers
    void sendExternalTables();

    void processReadTaskRequest();

    /// Accounts the `ProfileEvents` packet of a remote server for the quotas over profile events and
    /// passes it on to the client.
    void processProfileEventsPacket(Block block);

    void processMergeTreeReadTaskRequest(ParallelReadRequest request);
    void processMergeTreeInitialReadAnnouncement(InitialAllRangesAnnouncement announcement);

    /// The body of finish(): cancels the query and drains the remaining packets.
    void finishUnlocked() TSA_REQUIRES(was_cancelled_mutex);

    /// If wasn't sent yet, send request to cancel all connections to replicas
    void cancelUnlocked() TSA_REQUIRES(was_cancelled_mutex);
    /// `reason` goes to the log. `wait_for_packet_in_flight` keeps the connections on a packet boundary, for `finish` to drain.
    void tryCancel(const char * reason, bool wait_for_packet_in_flight) TSA_REQUIRES(was_cancelled_mutex);

    /// Returns true if query was sent
    bool isQueryPending() const;

    /// Returns true if exception was thrown
    bool hasThrownException() const;

    /// Process packet for read and return data block if possible.
    ReadResult processPacket(Packet packet) TSA_REQUIRES(was_cancelled_mutex);

    /// Adapt a received block to the header, if there is one.
    Block adaptBlock(Block block) const;

    /// Refuse a result with no columns from a server too old to send its rows.
    void throwIfColumnLessResultFromOldServer() const;

    /// Attributes identifying the query fragment this executor runs, for the OpenTelemetry span
    /// covering it (the read context fiber span or the synchronous-path fragment span).
    OpenTelemetry::SpanAttributes getFragmentSpanAttributes() const;

    /// Open the fragment span, if the query is traced and the span is not open yet.
    void openFragmentSpan() TSA_REQUIRES(was_cancelled_mutex);

    /// Add an attribute to the fragment span. No-op when the fragment is not traced.
    void addFragmentSpanAttribute(OpenTelemetry::SpanAttribute attribute) noexcept TSA_REQUIRES(was_cancelled_mutex);

    /// Finish the fragment span with its outcome and write it to the span log.
    /// OK only for a fragment that delivered its full result (`EndOfStream`),
    /// ERROR for a genuine failure.
    /// UNSET plus an explaining attribute otherwise.
    void finishFragmentSpan(OpenTelemetry::SpanStatus status, String status_message = {}) noexcept TSA_REQUIRES(was_cancelled_mutex);

    /// Finish the span of a fragment cancelled by the initiator: UNSET, tagged `clickhouse.cancelled = 1`
    /// and `clickhouse.cancel_reason = reason`, reason can be: `limit`, `initiator`, `destroyed`.
    void finishFragmentSpanCancelled(std::string_view reason) noexcept TSA_REQUIRES(was_cancelled_mutex);

    /// Record a shard failure tolerated by `skip_unavailable_shards`
    void finishFragmentSpanForSkippedShard(String status_message) noexcept TSA_REQUIRES(was_cancelled_mutex);

    /// Close the fragment span of a parallel replica that became unavailable.
    void finishFragmentSpanForUnavailableReplica() noexcept TSA_REQUIRES(was_cancelled_mutex);

    /// Record the fragment as failed, from a `SCOPE_FAIL` at the entry points of the executor
    /// Takes the lock itself: declare the `SCOPE_FAIL` before the `LockAndBlocker` of the entry point.
    void failFragmentSpan() noexcept;


    /// Acquire the connections for the query from a failover pool according to `pool_mode`,
    /// `main_table`, `priority_func` and the `use_hedged_requests` setting.
    std::unique_ptr<IConnections> createConnectionsFromPool(
        const ConnectionPoolWithFailoverPtr & pool, const ThrottlerPtr & throttler, AsyncCallback async_callback);

    /// `sendQuery` without the retries after network errors.
    void sendQueryOnce(ClientInfo::QueryKind query_kind = ClientInfo::QueryKind::SECONDARY_QUERY, AsyncCallback async_callback = {});

    ReadResult readImpl();
    ReadResult readAsyncImpl();

    /// Whether a retry after a network error may still happen if a network error occurs now
    /// (regardless of any particular exception), according to the `distributed_query_retries` setting.
    bool mayRetryAfterNetworkError() const TSA_REQUIRES(was_cancelled_mutex);

    /// If the query may be sent again after the network error `e`, drop the failed connections and
    /// reset the executor state so that the next attempt re-sends the query (possibly to another
    /// replica), and return true. The check and the reset are done under `was_cancelled_mutex`, so
    /// that they do not race with a concurrent `finish` or `cancel`. Does not wait for the retry
    /// interval: see `waitBeforeRetry` and `startRetryBackoff`.
    bool tryPrepareRetryAfterNetworkError(const Exception & e);

    /// Block the current thread for the retry interval, or until the executor is cancelled.
    void waitBeforeRetry();

#if defined(OS_LINUX) || defined(OS_DARWIN)
    /// Arm `retry_backoff_timer` for the retry interval and return its descriptor, so that the
    /// asynchronous reading waits for the retry without blocking a thread of the pipeline executor,
    /// which may be needed by another source (e.g. a healthy shard that can satisfy a `LIMIT`).
    /// Returns -1 if there is nothing to wait for.
    int startRetryBackoff();

    /// The descriptor to wait for if the retry interval started by `startRetryBackoff` has not
    /// elapsed yet, otherwise -1 (and the timer is disarmed).
    int getPendingRetryBackoffDescriptor() TSA_REQUIRES(was_cancelled_mutex);

    /// Fires when the retry interval elapses, or right away when the executor is cancelled.
    std::unique_ptr<TimerDescriptor> retry_backoff_timer TSA_GUARDED_BY(was_cancelled_mutex);
    std::chrono::steady_clock::time_point retry_backoff_deadline TSA_GUARDED_BY(was_cancelled_mutex);
    bool retry_backoff_armed TSA_GUARDED_BY(was_cancelled_mutex) = false;
#endif

    /// The indices (in `failover_pool`) of the replicas whose established connections failed with a
    /// network error. A retry tries them last, see `tryPrepareRetryAfterNetworkError`.
    VectorWithMemoryTracking<size_t> failed_replica_indices;

    /// Report the progress accumulated in `deferred_progress` and reset it.
    void flushDeferredProgress();

    /// Report the progress accumulated in `deferred_progress` and reset it, and close the retry
    /// window: the work reported by the remote server will not be replayed by a retry.
    void finishRetryWindow();

    /// How many retries after a network error were done so far, see `distributed_query_retries`.
    size_t network_error_retries_count = 0;

    bool allow_query_retry = false;

    /** Whether a packet carrying the final statistics of the query (`Totals`, `Extremes` or
      * `ProfileInfo`) was received. Such packets are sent by the remote server in the suffix of a
      * successful query, even if it returned no rows, and they are forwarded to the initiator's
      * pipeline right away. `ProfileInfo` in particular is accumulated by `RemoteSource`, so a
      * retry after it has been forwarded would double-count `rows_before_limit` and
      * `rows_before_aggregation`.
      */
    bool got_final_metadata_from_replica = false;

    /** Progress received from the remote server while a retry after a network error is still
      * possible. It is deferred until a retry becomes impossible (the first data block, an
      * exception, the end of the stream, or `finish()`), and dropped only when a retry is
      * committed by a successful re-send in `sendQueryUnlocked`. Dropping it earlier would lose
      * real work if `finish()` then prevents the resend. Reporting a failed attempt that is later
      * replayed would double-count rows and bytes in the read limits and quotas on the initiator.
      */
    Progress deferred_progress;
};

ThrottlerPtr getThrottler(const ContextPtr & context);
}
