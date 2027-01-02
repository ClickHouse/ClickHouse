#pragma once

#include <Coordination/KeeperSnapshotManager.h>
#include <Coordination/KeeperSnapshotManagerS3.h>
#include <Coordination/KeeperContext.h>
#include <Common/SharedMutex.h>
#include <Interpreters/OpenTelemetrySpanLog.h>

#include <base/defines.h>
#include <libnuraft/nuraft.hxx>
#include <Common/ConcurrentBoundedQueue.h>
#include <functional>
#include <limits>
#include <optional>

namespace DB
{
class ResponseForSession;

struct CoordinationSettings;
using CoordinationSettingsPtr = std::shared_ptr<CoordinationSettings>;
using KeeperResponseCallback = std::function<void(KeeperResponseForSession)>; // noexcept
using SnapshotsQueue = ConcurrentBoundedQueue<CreateSnapshotTask>;

struct KeeperStorageStats;
class KeeperLogStore;

struct AsynchronousMetricValue;
using AsynchronousMetricValues = std::unordered_map<std::string, AsynchronousMetricValue>;

struct ISnapshotLoader;

struct KeeperSnapshotStatus
{
    uint64_t last_log_index;
    String path;
    DiskPtr disk;
    SnapshotFileInfoPtr pin;
    bool is_received;
};

/// ClickHouse Keeper state machine. Wrapper for KeeperStorage.
/// Responsible for entries commit, snapshots creation and so on.
class KeeperStateMachine : public nuraft::state_machine
{
public:
    /// Called for every committed request: (log idx, request, dispatcher_server_id of its batch).
    /// dispatcher_server_id is -1 if the server that produced the request is unknown (legacy entry).
    using CommitCallback = std::function<void(uint64_t, const KeeperRequestForSession &, int32_t)>;

    KeeperStateMachine(
        KeeperResponseCallback response_callback_,
        SnapshotsQueue & snapshots_queue_,
        const KeeperContextPtr & keeper_context_,
        KeeperSnapshotManagerS3 * snapshot_manager_s3_,
        CommitCallback commit_callback_ = {},
        const std::string & superdigest_ = "");

    /// Read state from the latest snapshot
    void init();

    void setLogStore(KeeperLogStore * log_store_);
    KeeperLogStore * getLogStore() { return log_store; }

    enum ZooKeeperLogSerializationVersion
    {
        /// Versions of the legacy single-request format, sniffed from the buffer length by
        /// `parseRequestInOldFormat`. New entries use `REQUEST_BATCH` if
        /// `write_log_entry_version` is at least 1, otherwise the legacy format.
        INITIAL = 0,
        WITH_TIME = 1,
        WITH_ZXID_DIGEST = 2,
        WITH_XID_64 = 3,
        WITH_OPTIONAL_TRACING_CONTEXT = 4,
        /// Format where one log entry contains a batch of keeper requests.
        REQUEST_BATCH = 5,
    };

    /// A batch entry of format version `v` starts with the int64 `BATCH_ENTRY_MARKER_BASE + v`.
    /// The first `BATCH_ENTRY_VERSION_RANGE` values are reserved for it. Legacy entries start with
    /// a session id, which is never in this range.
    ///
    /// Rules for changing the batch format:
    /// 1. A field that an older reader may ignore can be appended to the header (skipped via
    ///    `header_size`) or after a request body (skipped via the request size).
    /// 2. Any other change needs a new version and a new `write_log_entry_version` value.
    ///    Older readers throw `UNKNOWN_FORMAT_VERSION`.
    /// 3. Bytes 0 to 36 keep their layout in all versions, because a leader patches entries
    ///    serialized by other servers.
    static constexpr int64_t BATCH_ENTRY_MARKER_BASE = std::numeric_limits<int64_t>::min();
    static constexpr int64_t BATCH_ENTRY_VERSION_RANGE = 1 << 16;
    static constexpr size_t BATCH_ENTRY_PATCHABLE_FIELDS_OFFSET = sizeof(int64_t) + sizeof(uint32_t);

    /// Serialize the batch according to `write_log_entry_version`.
    /// 0: one legacy entry per request. 1: one batch entry. Other values throw `LOGICAL_ERROR`.
    static std::vector<nuraft::ptr<nuraft::buffer>> serializeRequestBatch(const KeeperRequestBatch & batch, uint64_t log_entry_version);

    /// Overwrite the leader-assigned fields (zxid, digest, and for batch entries also
    /// committed_log_idx) of a log entry produced by serializeRequestBatch, in either format.
    /// serialization_version and patched_fields_offset come from parseRequestBatch.
    static void patchSerializedRequestBatch(nuraft::buffer & data, ZooKeeperLogSerializationVersion serialization_version, size_t patched_fields_offset, const KeeperRequestBatch & batch);

    /// Parses both a batch entry and a legacy single-request entry (returned as a batch of one).
    ///
    /// Lifetime of a parsed batch is:
    /// [preprocess/PreAppendLog -> commit]
    /// [preprocess/PreAppendLog -> rollback]
    /// If `entry` is given, the parsed batch is kept in `entry->user_data` and returned by later
    /// parses of the same entry.
    /// final - whether it's the final time we will fetch the batch so we can drop it from the entry
    /// serialization_version - which format/fields were parsed from the buffer so we can modify the buffer accordingly
    /// patched_fields_offset - where the leader-patched fields live: for batch entries it is
    /// BATCH_ENTRY_PATCHABLE_FIELDS_OFFSET; for legacy entries it is the request end position
    /// (which of the fields are present there follows from `serialization_version`).
    KeeperRequestBatchPtr parseRequestBatch(
        nuraft::buffer & data,
        bool final,
        ZooKeeperLogSerializationVersion * serialization_version = nullptr,
        size_t * patched_fields_offset = nullptr,
        nuraft::log_entry * entry = nullptr);

    /// Preprocess all requests of the batch in order. The batch must have first_zxid assigned.
    /// Returns the digest after the last request, or nullopt if the storage is finalized.
    /// Idempotent on the leader: if the batch was already preprocessed (in the PreAppendLogLeader
    /// callback), only stamps batch.log_idx on its transactions.
    std::optional<KeeperDigest> preprocessBatch(const KeeperRequestBatch & batch, bool lock_mutex);

    nuraft::ptr<nuraft::buffer> pre_commit(uint64_t log_idx, nuraft::buffer & data) override;
    nuraft::ptr<nuraft::buffer> pre_commit_ext(const nuraft::state_machine::ext_op_params & params) override;

    nuraft::ptr<nuraft::buffer> commit(const uint64_t log_idx, nuraft::buffer & data) override; /// NOLINT
    nuraft::ptr<nuraft::buffer> commit_ext(const nuraft::state_machine::ext_op_params & params) override;

    void commit_config(const uint64_t log_idx, nuraft::ptr<nuraft::cluster_config> & new_conf) override; /// NOLINT

    void rollback(uint64_t log_idx, nuraft::buffer & data) override;
    void rollback_ext(const nuraft::state_machine::ext_op_params & params) override;

    // Roll back the batch's requests in reverse zxid order.
    // allow_missing - whether the transactions we want to rollback can be missing from storage
    // (can happen in case of exception during preprocessing)
    void rollbackRequestBatch(const KeeperRequestBatch & batch, bool allow_missing);

    uint64_t last_commit_index() override { return keeper_context->lastCommittedIndex(); }

    /// Decides whether the leader should be asked to stop sending log entries.
    void setAppendEntriesPauseCondition(std::function<bool()> condition)
    {
        append_entries_pause_condition = std::move(condition);
    }

    /// -1 makes the leader fall back to heartbeats instead of resending entries.
    ///  0 means any batch size is welcome.
    int64_t get_next_batch_size_hint_in_bytes() override
    {
        return append_entries_pause_condition && append_entries_pause_condition() ? -1 : 0;
    }

    nuraft::ptr<nuraft::snapshot> last_snapshot() override;

    /// Apply preliminarily saved (save_logical_snp_obj) snapshot to our state.
    bool apply_snapshot(nuraft::snapshot & s) override;

    /// Create new snapshot from current state.
    void create_snapshot(nuraft::snapshot & s, nuraft::async_result<bool>::handler_type & when_done) override;

    /// Save snapshot which was send by leader to us. After that we will apply it in apply_snapshot.
    void save_logical_snp_obj(nuraft::snapshot & s, uint64_t & obj_id, nuraft::buffer & data, bool is_first_obj, bool is_last_obj) override;

    /// Received objects go to a separate snapshot file; only `apply_snapshot` replaces the storage.
    bool keeps_received_snapshot_apart() override { return true; }

    int read_logical_snp_obj(
        nuraft::snapshot & s, void *& user_snp_ctx, uint64_t obj_id, nuraft::ptr<nuraft::buffer> & data_out, bool & is_last_obj) override;

    void free_user_snp_ctx(void *& user_snp_ctx) override;

    // This should be used only for tests or keeper-data-dumper because it violates
    // TSA -- we can't acquire the lock outside of this class or return a storage under lock
    // in a reasonable way.
    KeeperStorage & getStorageUnsafe()
    {
        chassert(storage);
        return *storage;
    }

    /// Issues a lock-free MVCC-style read view of the storage container.
    std::unique_ptr<KeeperNodesReadView> getStorageReadView() const;

    void shutdownStorage();

    ClusterConfigPtr getClusterConfig() const;

    /// Log index of the last committed configuration that contained the server, 0 if none did.
    /// A configuration that an applied snapshot skipped counts for every server, as it may have contained it.
    uint64_t getLastConfigLogIdxWithServer(int32_t server_id) const;

    /// Process local read requests
    void processReadRequests(const KeeperRequestsForSessions & requests);

    std::vector<int64_t> getDeadSessions();

    int64_t getNextZxid() const;

    KeeperDigest getNodesDigest() const;

    /// Introspection functions for 4lw commands
    int64_t getLastProcessedZxid() const;

    KeeperStorageStats getStorageStats() const;

    /// Like getStorageStats, but also populates `new_values` with node-storage-specific metrics
    /// (see KeeperNodesStorage::fillAsynchronousMetrics).
    KeeperStorageStats getStorageStatsAndAsynchronousMetrics(AsynchronousMetricValues & new_values) const;

    void dumpWatches(WriteBufferFromOwnString & buf) const;
    void dumpWatchesByPath(WriteBufferFromOwnString & buf) const;
    void dumpSessionsAndEphemerals(WriteBufferFromOwnString & buf) const;

    uint64_t getLatestSnapshotSize() const;

    void recalculateStorageStats();

    void reconfigure(const KeeperRequestForSession& request_for_session);
    std::vector<std::pair<std::string, Int32>> getExpiredTTLPathsForGarbageCollector(size_t batch_size) const;
    std::vector<std::pair<std::string, Int32>> getContainerCandidatesForGarbageCollector(size_t batch_size, UInt64 max_never_used_interval_ms) const;

    std::vector<KeeperSnapshotStatus> getSnapshotsStatus() const;

    /// Cancel an in-progress snapshot receive: remove partial files and reset the context.
    void cancelIfHasUnfinishedSnapshotReceive() TSA_REQUIRES(snapshots_lock);

    /// Return a pin for `log_idx`, or `nullptr` if absent. The pin defers
    /// unlink and cross-disk moves until the transfer releases it.
    /// Caller must hold `snapshots_lock`.
    SnapshotFileInfoPtr getSnapshotPinUnlocked(uint64_t log_idx) const TSA_REQUIRES(snapshots_lock);

    /// Call after loading `storage` from snapshot.
    /// Does preprocessRequest on log entries to populate storage's UncommittedState.
    void preprocessUncommittedLogEntries(uint64_t start_idx, uint64_t end_idx, bool lock_mutex);

    /// Why a local log entry above the snapshot cannot be replayed after orphaned nodes were removed.
    struct OrphanLogTailConflict
    {
        uint64_t log_idx = 0;
        /// Empty when the entry could not be parsed at all.
        std::string op_num;
        /// Empty when the request's paths could not be determined.
        std::string request_path;
        /// Empty when the entry itself could not be verified rather than a specific path conflicting.
        std::string subtree_root;
        std::string reason;
    };

    /// Startup-only, called from `KeeperServer::startup` once the log store is available.
    ///
    /// After `init()` removed orphaned nodes from the snapshot, verify that no local log entry in
    /// `[start_idx, end_idx)` references the damaged region of the tree. Those entries are
    /// re-preprocessed and committed right after startup, and with digest checking disabled (which
    /// orphan removal requires) a reference to a removed path would silently resolve differently --
    /// e.g. `Create`/`Set` returning `ZNONODE` and parent `cversion`/`numChildren` bumps disappearing --
    /// instead of being caught.
    ///
    /// Fails closed: anything that cannot be verified (missing log store, truncated log range,
    /// unparseable entry, unrecognised request type) is reported as a conflict.
    ///
    /// Returns `nullopt` when nothing was removed or when the tail is provably clean. In the latter
    /// case, persists the repaired snapshot before clearing the recorded roots. A write failure
    /// propagates to abort startup; a second successful call is a no-op.
    std::optional<OrphanLogTailConflict> findOrphanConflictInLogTail(uint64_t start_idx, uint64_t end_idx);

    /// Discards the whole log if it does not continue the latest snapshot: its entry at the snapshot's index has another
    /// term or, when the log starts right after the snapshot, its first entry has a lower term. Called by
    /// `KeeperServer::startup` before the raft server starts. Returns true if the log was discarded.
    bool discardLogNotContinuingSnapshot();

    /// Non-empty only between `init()` and `findOrphanConflictInLogTail()`. For tests/introspection.
    const std::vector<std::string> & getRemovedOrphanSubtreeRoots() const { return removed_orphan_subtree_roots; }
    const std::vector<int64_t> & getRemovedOrphanEphemeralSessions() const { return removed_orphan_ephemeral_sessions; }

private:
    /// Persist the repaired tree at the loaded snapshot's index before Raft can serve it to peers.
    void persistRepairedSnapshot();

    /// Advance the mark (no-op if older; LOGICAL_ERROR backstop on equal index with a
    /// different term) and re-point retention protection at its backing snapshot file.
    void advanceLatestSnapshotMeta(const SnapshotMetadataPtr & candidate) TSA_REQUIRES(snapshots_lock);

    /// NuRaft neither applies nor receives more of a snapshot that its commit index covers, so a pending install or an
    /// unfinished receive covered by local commits up to `log_idx` is dropped with its retention pin or its partial file.
    void releaseReceivedSnapshotCoveredByCommits(uint64_t log_idx);

    KeeperResponseForSession processReconfiguration(const KeeperRequestForSession & request_for_session);

    CommitCallback commit_callback;

    /// Monotonic high-water mark reported to NuRaft via `last_snapshot`. Advanced only via
    /// `advanceLatestSnapshotMeta`; never regresses; retention pins its registry entry.
    /// A saved-but-not-applied install does not advance it, so the manager's map max may
    /// exceed it; `init` adopts the newest disk snapshot.
    SnapshotMetadataPtr latest_snapshot_meta TSA_GUARDED_BY(snapshots_lock) = nullptr;

    /// Per-install context: stamped by the `save_logical_snp_obj` tail, validated and
    /// consumed by the matching `apply_snapshot` on every exit (identity =
    /// (last_log_idx, last_log_term)). May move to ANY index — a lower-index re-install
    /// after leadership churn is valid. A lingering value is harmless; the next stamp
    /// overwrites it.
    SnapshotMetadataPtr pending_snapshot_to_apply TSA_GUARDED_BY(snapshots_lock) = nullptr;
    /// Last log index of `pending_snapshot_to_apply`, 0 if none; read by the commit paths without `snapshots_lock`.
    std::atomic<uint64_t> pending_snapshot_to_apply_log_idx{0};

    /// Follower snapshot receive context.
    /// Kept for the duration of snapshot transfer, reset on completion/error.
    std::unique_ptr<SnapshotReceiveCtx> snapshot_receive_ctx TSA_GUARDED_BY(snapshots_lock);
    /// Log index of `snapshot_receive_ctx`, 0 if none; read by the commit paths without `snapshots_lock`.
    std::atomic<uint64_t> snapshot_receive_log_idx{0};

    /// Leader snapshot loader info, stored only in case of remote disk.
    /// Shared across concurrent followers transferring the same snapshot.
    /// Reset when a new snapshot is created or when the loader encounters an error.
    std::shared_ptr<ISnapshotLoader> snapshot_loader_info TSA_GUARDED_BY(snapshots_lock);

    /// `log_idx` for the cached remote `snapshot_loader_info`.
    /// Requests for a different retained snapshot reset the cache.
    uint64_t snapshot_loader_info_log_idx TSA_GUARDED_BY(snapshots_lock) = 0;

    /// Cached size of the newest REGISTERED snapshot (the manager's map max). Updated under
    /// `snapshots_lock` only when the written index is the map max; read lock-free by
    /// `getLatestSnapshotSize` (`mntr`). Stale values self-correct on the next snapshot.
    std::atomic<uint64_t> latest_snapshot_size{0};

    CoordinationSettingsPtr coordination_settings;

    /// Function to put processed responses into a queue for sending to the client.
    KeeperResponseCallback response_callback;

    /// Snapshots to create by snapshot thread
    SnapshotsQueue & snapshots_queue;

    /// Mutex for snapshots
    mutable std::mutex snapshots_lock;

    /// Lock for the storage
    /// Storage works in thread-safe way ONLY for preprocessing/processing
    /// In any other case, unique storage lock needs to be taken
    mutable SharedMutex state_machine_storage_mutex;
    /// Lock for processing and response_callback. It's important to process requests
    /// and push them to the responses queue while holding this lock. Otherwise
    /// we can get strange cases when, for example client send read request with
    /// watch and after that receive watch response and only receive response
    /// for request.
    mutable std::mutex process_and_responses_lock;

    static nuraft::ptr<nuraft::buffer> serializeRequestInOldFormat(const KeeperRequestForSession & request_for_session);

    KeeperRequestBatchPtr parseRequestInOldFormat(
        nuraft::buffer & data,
        bool final,
        ZooKeeperLogSerializationVersion * serialization_version,
        size_t * patched_fields_offset,
        nuraft::log_entry * entry);

    nuraft::ptr<nuraft::buffer> preCommitImpl(uint64_t log_idx, nuraft::buffer & data, nuraft::log_entry * entry);
    nuraft::ptr<nuraft::buffer> commitImpl(uint64_t log_idx, nuraft::buffer & data, nuraft::log_entry * entry);
    void rollbackImpl(uint64_t log_idx, nuraft::buffer & data, nuraft::log_entry * entry);

    LoggerPtr log;

    /// Cluster config for our quorum.
    /// It's a copy of config stored in StateManager, but here
    /// we also write it to disk during snapshot. Must be used with lock.
    mutable std::mutex cluster_config_lock;
    ClusterConfigPtr cluster_config;
    /// See `getLastConfigLogIdxWithServer`
    std::unordered_map<int32_t, uint64_t> last_config_log_idx_with_server;
    uint64_t last_skipped_config_log_idx = 0;
    void setClusterConfig(ClusterConfigPtr config, bool from_snapshot);

    ThreadPool read_pool;
    /// Special part of ACL system -- superdigest specified in server config.
    const std::string superdigest;

    KeeperContextPtr keeper_context;

    /// Set once, before the Raft server starts, and only read afterwards.
    std::function<bool()> append_entries_pause_condition;

    KeeperSnapshotManagerS3 * snapshot_manager_s3;

    KeeperLogStore * log_store = nullptr;

    /// Written by `init()` when orphaned nodes were removed from the snapshot, consumed and cleared by
    /// `findOrphanConflictInLogTail()`. Both run single-threaded from `KeeperServer::startup` before the
    /// raft server is launched, so no synchronisation is needed.
    std::vector<std::string> removed_orphan_subtree_roots;
    /// Sessions that owned a removed ephemeral node; same lifecycle as `removed_orphan_subtree_roots`.
    std::vector<int64_t> removed_orphan_ephemeral_sessions;

    struct DetachedSnapshotReceiveFiles
    {
        DiskPtr disk;
        std::string snapshot_file_name;
        uint64_t log_idx = 0;
    };

    std::optional<DetachedSnapshotReceiveFiles> detachUnfinishedSnapshotReceiveForCleanup() TSA_REQUIRES(snapshots_lock);
    void cleanupDetachedSnapshotReceive(const DetachedSnapshotReceiveFiles & files);
    void runSnapshotMaintenance(SnapshotMaintenanceTasks && tasks);

    /// Phase 2 of the create task: write+sync under a fresh unique name, outside `snapshots_lock`.
    SnapshotFileInfoPtr writeSnapshotToDisk(const KeeperStorageSnapshot & snapshot);

    struct LocalSnapshotPublishOutcome
    {
        SnapshotFileInfoPtr published;       /// entry to report to NuRaft / S3
        SnapshotFileInfoPtr loser_to_remove; /// retired; unlinked outside the lock when the last ref drops
        bool won = false;                    /// true iff our written file became the registered entry
    };

    /// Phase 3: metadata-only publication with adopt-on-conflict. No disk IO.
    /// Adopt-on-conflict: the caller unlinks loser_to_remove outside the lock.
    LocalSnapshotPublishOutcome publishWrittenSnapshot(
        const SnapshotFileInfoPtr & written_file_info,
        const SnapshotMetadataPtr & written_snapshot_meta,
        std::optional<uint64_t> written_size) TSA_REQUIRES(snapshots_lock);

    /// Main state machine logic. Swapped by `apply_snapshot` under the exclusive
    /// storage lock; in-flight create tasks capture their own reference.
    std::shared_ptr<KeeperStorage> storage;

    /// Save/Load and Serialize/Deserialize logic for snapshots.
    KeeperSnapshotManager snapshot_manager;
};

}
