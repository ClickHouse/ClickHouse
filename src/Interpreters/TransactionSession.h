#pragma once

#include <atomic>
#include <mutex>
#include <optional>
#include <unordered_map>
#include <unordered_set>
#include <vector>

#include <base/types.h>
#include <Common/TransactionID.h>
#include <Common/ZooKeeperNodeVersion.h>
#include <Common/ZooKeeper/ZooKeeper.h>
#include <Common/logger_useful.h>

namespace DB
{

/// Answers "is this TID still alive?". A TID dies either because its replica's session identity
/// moved on — the Keeper version of `<uuid>_session`, embedded in every TID that replica mints,
/// bumped by a restart or by a peer's `markDeadReplicas` — or because it was invalidated one
/// `(tid, job_id)` at a time through `invalid_jobs/<key>`.
///
/// `invalid_jobs/<key>` and `succeeded_jobs/<key>` exclude each other: each is created together with
/// a `CheckNotExists` of the other in one Multi, so a job that succeeded cannot be invalidated.
/// The in-memory set follows Keeper: an invalidation counts only once its record is written.
///
/// Owned by `TransactionManager`, which passes the Keeper handle to each method.
class TransactionSession
{
public:
    TransactionSession(
        String replicas_path_,
        String invalid_jobs_path_,
        String succeeded_jobs_path_,
        UUID my_replica_id_,
        Int64 dead_replica_threshold_ms_,
        LoggerPtr log_);

    /// Which call site is asking, so the log line can name the situation.
    enum class SessionCheck : uint8_t { AtStartup, AfterReconnect };

    ZooKeeperNodeVersion getVersion() const { return session_node_version.load(); }
    void setVersion(ZooKeeperNodeVersion version) { session_node_version.store(version); }

    /// Create or bump `_session` and adopt its version as our session identity.
    void initSessionNode(const zkutil::ZooKeeperPtr & zookeeper);
    void initJobStatusNodes(const zkutil::ZooKeeperPtr & zookeeper);

    /// Create the ephemeral `_active`, dropping any node a previous session left behind.
    void createActiveNode(const zkutil::ZooKeeperPtr & zookeeper);
    /// Call before releasing the Keeper handle: the holder stores a raw `ZooKeeper &`.
    void releaseActiveNode();

    /// After a reconnect: re-advertise `_active`, then reconcile `_session`.
    std::optional<ZooKeeperNodeVersion> renewSession(const zkutil::ZooKeeperPtr & zookeeper);

    /// Take `_session` back if a peer bumped it to "DEAD". Returns the new version, or nullopt when
    /// it still matches ours. Only call once `_active` exists, or a peer can mark us dead again
    /// right after.
    std::optional<ZooKeeperNodeVersion> updateSessionVersionIfChanged(const zkutil::ZooKeeperPtr & zookeeper, SessionCheck check);

    void loadReplicaMap(const zkutil::ZooKeeperPtr & zookeeper);
    /// Bump `_session` to "DEAD" for peers whose `_active` has been absent past the threshold.
    void markDeadReplicas(const zkutil::ZooKeeperPtr & zookeeper);

    /// True if the whole transaction is done for: `invalid_jobs/<tid>` exists, or the owning replica's
    /// `_session` version has moved past the TID.
    bool isTIDInvalid(const TransactionID & tid) const;
    /// False if the job is invalid (`invalid_jobs/<tid, job_id>`) or its transaction is: its locks can be reclaimed.
    bool isJobValid(const TransactionID & tid, JobId job_id) const;

    /// Only the invalidation records — no session check. `getCSN` needs exactly this: a
    /// `RolledBackCSN` from a live replica's own rollback must not imply a dead session.
    bool isInvalidated(TIDHash tid_hash) const;
    const String & invalidJobsPath() const { return invalid_jobs_path; }

    /// The whole transaction is over (rolled back, or its rollback cleanup failed): every job of it
    /// is invalid. Never throws: queued for the worker, which marks it in memory only once Keeper
    /// has the record, so this is safe on the noexcept rollback paths.
    void invalidateTID(const TransactionID & tid, const String & reason) noexcept;
    /// One job failed before its commit (acquire or marker publish), so its locks can be reclaimed.
    /// Queued like `invalidateTID`. Not for a job whose commit response was lost: it may have succeeded.
    void invalidateJob(const TransactionID & tid, JobId job_id, const String & reason) noexcept;
    /// In-memory half, for a caller that wrote the record itself in its own Multi.
    void markTIDInvalidInMemory(const TransactionID & tid, JobId job_id) noexcept;
    String getInvalidTIDRecordPath(const TransactionID & tid, JobId job_id) const;
    String getSucceededJobRecordPath(const TransactionID & tid, JobId job_id) const;
    /// Appends `CreateIfNotExists invalid_jobs/<key>` and `CheckNotExists succeeded_jobs/<key>`, for a
    /// caller needing the record to land atomically with its own write. Pair with
    /// `markTIDInvalidInMemory` once the Multi succeeds.
    void addInvalidateRequests(
        Coordination::Requests & ops, const zkutil::ZooKeeper & zookeeper, const TransactionID & tid, JobId job_id, const String & reason) const;
    /// Appends `Create succeeded_jobs/<key>` and `CheckNotExists invalid_jobs/<key>`, for the commit Multi
    /// of a job or a transaction: the commit fails if it was invalidated, and a later invalidation fails.
    void addSucceededRequests(
        Coordination::Requests & ops, const zkutil::ZooKeeper & zookeeper, const TransactionID & tid, JobId job_id) const;

    enum class JobOutcome : uint8_t { Invalidated, Succeeded, Unknown };
    /// Settles a job whose commit response was lost: invalidates it unless it succeeded. A write, so the
    /// answer is final; `Unknown` only when Keeper does not answer. Marks memory on `Invalidated`.
    JobOutcome tryInvalidateJob(const zkutil::ZooKeeperPtr & zookeeper, const TransactionID & tid, JobId job_id, const String & reason) noexcept;

    /// A non-transactional job whose outcome is known: nothing checks its `succeeded_jobs` record any more.
    /// Never throws; `removeForgottenSucceededJobs` removes it.
    void forgetSucceededJob(const TransactionID & tid, JobId job_id) noexcept;
    void removeForgottenSucceededJobs(const zkutil::ZooKeeperPtr & zookeeper);

    void storePendingInvalidTids(const zkutil::ZooKeeperPtr & zookeeper);
    /// Rebuild the in-memory copy from Keeper. Queued invalidations are not in it until written.
    void loadInvalidTids(const zkutil::ZooKeeperPtr & zookeeper);
    /// Drop an `invalid_jobs` or `succeeded_jobs` record once the owning replica's session has moved past
    /// its TID: the session check then reports it anyway. This also removes what a
    /// restarted or dead owner left. At most 1024 records per call, so a backlog does not block `/log` loading.
    void evictInvalidTids(const zkutil::ZooKeeperPtr & zookeeper);

    const String & replicasPath() const { return replicas_path; }
    String replicaTailPtrPath() const;
    String replicaActivePath() const;
    String replicaSessionPath() const;
    String replicaTailPtrPath(const UUID & id) const;
    String replicaActivePath(const UUID & id) const;
    String replicaSessionPath(const UUID & id) const;

private:
    /// The owning replica's `_session` version has moved past the TID.
    bool isSessionGone(const TransactionID & tid) const;

    const String replicas_path;
    const String invalid_jobs_path;
    const String succeeded_jobs_path;
    const UUID my_replica_id;
    /// Tunable via `transaction_log.dead_replica_threshold_ms`. Default 30s.
    const Int64 dead_replica_threshold_ms;
    LoggerPtr log;

    AtomicZooKeeperNodeVersion session_node_version;

    /// No lock: only the updating thread touches them, and `shutdown` releases them after joining.
    /// Keeps alive the handle that `active_node_holder` references. Reset after the holder.
    zkutil::ZooKeeperPtr active_node_zookeeper;
    zkutil::EphemeralNodeHolderPtr active_node_holder;

    /// Own mutex so `invalidateTID`, called from noexcept paths, never waits on the locks the
    /// worker holds.
    mutable std::mutex invalid_tids_mutex;
    /// Keyed by `invalidationKey(tid.getHash(), job_id)`; only records Keeper has. `pending_invalid_store`
    /// holds what the worker has not written yet, with the full TID so the record can carry it.
    std::unordered_set<TIDHash> invalid_tids TSA_GUARDED_BY(invalid_tids_mutex);
    struct PendingInvalidation
    {
        TransactionID tid;
        JobId job_id = Tx::MainJobId;
        String reason;  /// Diagnosis only, never parsed back.
        /// Set on the copy in `storePendingInvalidTids`.
        JobOutcome outcome = JobOutcome::Unknown;
    };
    std::vector<PendingInvalidation> pending_invalid_store TSA_GUARDED_BY(invalid_tids_mutex);
    /// Keys of `pending_invalid_store`, for a constant-time duplicate check.
    std::unordered_set<TIDHash> pending_invalid_keys TSA_GUARDED_BY(invalid_tids_mutex);
    /// One Multi for `entry` alone. `Succeeded` if its `succeeded_jobs` record exists, `Unknown` on other errors.
    JobOutcome storeInvalidation(zkutil::ZooKeeper & zookeeper, const PendingInvalidation & entry);
    /// `succeeded_jobs` record paths queued by `forgetSucceededJob`.
    std::vector<String> succeeded_records_to_remove TSA_GUARDED_BY(invalid_tids_mutex);

    mutable std::mutex replicas_mutex;
    /// Per-peer liveness, refreshed each iteration of the updating thread.
    struct ReplicaInfo
    {
        ZooKeeperNodeVersion session_node_version;  /// Last observed `_session` Keeper version.
        Int64 last_active_ts_ms{0};     /// Monotonic ms when `_active` was last observed.
        /// Peer's `_session` holds the "DEAD" sentinel, so `markDeadReplicas` skips it instead of
        /// re-firing the bump every iteration while the replica stays down.
        bool already_marked_dead{false};
    };
    std::unordered_map<UUID, ReplicaInfo> replica_info_map TSA_GUARDED_BY(replicas_mutex);
    /// Replicas named by a TID but missing from `replica_info_map` at lookup time. `loadReplicaMap`
    /// re-checks after the next scan and warns only if still absent. Value is a sample TID.
    mutable std::unordered_map<UUID, TransactionID> replicas_pending_session_check TSA_GUARDED_BY(replicas_mutex);
};

}
