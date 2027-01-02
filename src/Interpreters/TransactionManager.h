#pragma once
#include "config.h"
#include <mutex>
#include <optional>
#include <set>
#include <unordered_map>
#include <unordered_set>
#include <vector>
#include <Core/SettingsEnums.h>
#include <Interpreters/MergeTreeTransaction.h>
#include <Interpreters/MergeTreeTransactionHolder.h>
#include <Interpreters/TransactionLog.h>
#include <Interpreters/TransactionPayloads.h>
#include <Interpreters/TransactionSession.h>
#include <base/types.h>
#include <boost/noncopyable.hpp>
#include <Common/ThreadPool_fwd.h>
#include <Common/ZooKeeper/ZooKeeper.h>

namespace DB
{

/// We want to create a TransactionManager object lazily and avoid creation if it's not needed.
/// But we also want to call shutdown() in a specific place to avoid race conditions.
/// We cannot simply use return-static-variable pattern,
/// because a call to shutdown() may construct unnecessary object in this case.
template <typename Derived>
class SingletonHelper : private boost::noncopyable
{
public:
    static Derived & instance()
    {
        Derived * ptr = instance_raw_ptr.load();
        if (likely(ptr))
            return *ptr;

        return createInstanceOrThrow();
    }

    static void shutdownIfAny()
    {
        std::lock_guard lock{instance_mutex};
        if (instance_holder)
            instance_holder->shutdown();
    }

    /// The instance if one was created, else `nullptr`; never constructs one.
    static Derived * instanceIfAny()
    {
        return instance_raw_ptr.load();
    }

private:
    static Derived & createInstanceOrThrow();

    static inline std::atomic<Derived *> instance_raw_ptr;
    /// `no_destroy`: the members are constant-initialized, and skipping the exit-time destructor means
    /// no static initializer at all in the translation units including this header.
    [[clang::no_destroy]] static inline std::shared_ptr<Derived> instance_holder;
    [[clang::no_destroy]] static inline std::mutex instance_mutex;
};

class TransactionsInfoLog;
class StorageSharedMergeTree;
using TransactionsInfoLogPtr = std::shared_ptr<TransactionsInfoLog>;
using ZooKeeperPtr = std::shared_ptr<zkutil::ZooKeeper>;

/// This class maintains transaction log in ZooKeeper and a list of currently running transactions in memory.
///
/// Each transaction has unique ID (TID, see details below).
/// TransactionID is allocated when transaction begins.
///
/// We use TransactionID to associate changes (created/removed data parts) with transaction that has made/is going to make these changes.
/// To commit a transaction we create sequential node "/path_to_log/log/csn-" in ZK and write TID into this node.
/// Allocated sequential number is a commit timestamp or Commit Sequence Number (CSN). It indicates a (logical) point in time
/// when transaction is committed and all its changes became visible. So we have total order of all changes.
///
/// Also CSNs are used as snapshots: all changes that were made by a transaction that was committed with a CSN less or equal than some_csn
/// are visible in some_csn snapshot.
///
/// TransactionID consists of four parts: (start_csn, local_tid, host_id, session_node_version)
///   - start_csn is the newest CSN that existed when the transaction was started. Together with `local_tid` and `host_id`
///     it gives the TID a globally unique identity. It is not the visibility snapshot. Visibility checks use
///     `MergeTreeTransaction::getSnapshot`: `getGlobalWatermark` at `BEGIN`, which can be lower than `start_csn`,
///     or the value of `SET TRANSACTION SNAPSHOT`. See "Bounded read snapshots" below.
///   - local_tid is local sequential number of the transaction, each server allocates local_tids independently without requests to ZK
///   - host_id is persistent UUID of host that has started the transaction, it's kind of tie-breaker that makes ID unique across all servers
///   - session_node_version is the Keeper version of `<host_id>_session` at begin time; lets peers detect ghost commits from a dead session
///
/// To check if some transaction is committed or not we fetch "csn-xxxxxx" nodes from ZK and construct TID -> CSN mapping,
/// so for committed transactions we know commit timestamps.
/// However, if we did not find a mapping for some TID, it means one of the following cases:
///    1. Transaction is not committed (yet)
///    2. Transaction is rolled back (quite similar to the first case, but it will never be committed)
///    3. Transactions was committed a long time ago and we removed its entry from the log
/// To distinguish the third case we store a "tail pointer" — see multi-replica notes below.
///
/// Multi-replica model (SharedMergeTree)
/// -------------------------------------
/// Per-replica state under `/replicas/<uuid>_*`:
///   * `_tail_ptr` — this replica's oldest live snapshot CSN. Log cleanup uses
///     `min(live tail_ptrs)` so no replica is stranded reading evicted entries.
///   * `_session`  — persistent znode whose Keeper version is the replica's session
///     identity. Bumped on (re)connect; embedded in every TID this replica produces.
///   * `_active`   — ephemeral, signals liveness. Drops on session expiry.
///
/// Dead-replica detection: if a peer's `_active` is missing for longer than
/// `dead_replica_threshold_ms`, the cleaner replica atomically bumps the peer's
/// `_session` to "DEAD" via Keeper multi. The peer's in-flight commits then fail their
/// `Check(_session, version)` op and are rejected.
///
/// Single-owner cleanup lease: a `cleanup_lock` ephemeral grants the holder exclusive
/// rights to run `markDeadReplicas` and `removeOldEntries`. Lease passes automatically
/// on session expiry and eliminates concurrent read-modify-write on `/log`.
///
/// Bounded read snapshots for SharedMergeTree
/// ------------------------------------------
/// A transactional `SELECT` on an SMT replica must not use a snapshot CSN above what
/// the local `virtual_parts` view can serve. Each SMT table is identified across
/// replicas by a `cross_replica_id`: the `czxid` of its root znode at `zookeeper_path`,
/// which is the same on every replica. `getStorageID().uuid` can differ across replicas
/// in plain `Atomic` databases.
///
/// State, per SMT table (keyed by `cross_replica_id`):
///   * `/clickhouse/txn/tables/stamp_csn/<cross_replica_id>` — `Tx::StampData`,
///     the table stamp: the TID of the table's last commit. Written in the commit Multi.
///   * `/clickhouse/txn/tables/processed_csn/<cross_replica_id>` — `Tx::ProcessedData`,
///     written by `TransactionalPartsFinalizer`. The cleanup-lease holder reads it in
///     `removeOldEntries` and keeps every CSN whose parts are not reconciled yet.
///   * `table_affected_csns` (in-memory) — sorted CSNs that touched the table; filled by
///     the CSN log consumer.
///   * `table_stamp_csns` (in-memory) — the newest stamp CSN whose parts this replica has picked up;
///     filled by parts discovery and, at startup, from the stamp znodes.
///   * `table_processed_csns` (in-memory) — the `processed_csn` values; filled on the
///     cleanup-lease holder from Keeper.
///
/// `BEGIN` uses `getGlobalWatermark`. A table's watermark is the CSN just below its first
/// commit whose parts this replica has not picked up yet. A missing `table_stamp_csns` entry counts
/// as 0, so a commit seen in the log but not yet discovered still counts. The snapshot is the minimum
/// over all tables.
///
/// Orphan-stamp cleanup: the last replica's `DROP TABLE` removes the table's `stamp_csn` and
/// `processed_csn` znodes. The cleanup-lease holder also runs `cleanupOrphanStampZnodes` every
/// `transaction_log.stamp_cleanup_interval_seconds` (default 600). It removes stamps whose
/// `zk_path` is missing or has a different `cross_replica_id`. At the same interval every
/// replica runs `pruneInMemoryStampOrphans`.
///
/// `_tail_ptr`: `updateOwnTailPtr` writes
/// `MIN(getOldestSnapshot, getGlobalWatermark, oldest_unfinalized_start_csn)`.
/// The cluster-wide `processed_csn` limit is applied only in `removeOldEntries`.
///
/// On-Keeper payloads and their formats live in `TransactionPayloads.h`.
///
/// Log retention
/// -------------
/// `removeOldEntries` keeps the newest `transaction_log.csn_log_retention` entries (default 1000)
/// below `global_min` (min live `_tail_ptr`, clamped by `processed_csn`) and removes older ones.
/// So a part whose `setAndStoreCreationCSN` write was interrupted can still resolve its TID
/// from `/log` for that many commits.
class TransactionManager final : public SingletonHelper<TransactionManager>
{
    friend class SingletonHelper<TransactionManager>;

public:

    ~TransactionManager();

    void shutdown();

    /// Returns the newest snapshot available for reading
    CSN getLatestSnapshot() const { return txn_log.getLatestSnapshot(); }
    /// Returns the oldest snapshot that is visible for some running transaction
    CSN getOldestSnapshot() const;
    /// True if no running transaction reads at a snapshot in `[begin, end)`, and `end` is at or below
    /// the watermark, which no later snapshot goes below.
    bool isSnapshotRangeUnused(CSN begin, CSN end) const;
    /// `SET TRANSACTION SNAPSHOT`, for introspection. Rejects a non-reserved snapshot below the
    /// watermark: parts only it could see may be gone.
    void setTransactionSnapshot(MergeTreeTransaction & txn, CSN snapshot) const;

    /// True while any transaction's outcome is undetermined -- `multi()` threw a hardware error
    /// and `tryFinalizeUnknownStateTransactions` has not resolved it yet. A caller that cannot
    /// fail closed on an unresolvable commit must refuse to proceed while this holds.
    bool hasUnknownStateTransactions() const;

    /// Allocates TID, returns new transaction object
    MergeTreeTransactionPtr beginTransaction();

    /// Tries to commit transaction. Returns Commit Sequence Number.
    /// Throw if transaction was concurrently killed or if some precommit check failed.
    /// May throw if ZK connection is lost. Transaction status is unknown in this case.
    /// Returns CommittingCSN if throw_on_unknown_status is false and connection was lost.
    /// With a `finalizer`, returns once the created parts have the csn in memory, and `finalizer` gets the rest of the commit.
    /// The caller must run it soon: until then the csn is not stored, and the transaction keeps its snapshot.
    /// `finalizer` stays empty if nothing is left to the caller: CommittingCSN is returned, or the transaction was read-only.
    CSN commitTransaction(const MergeTreeTransactionPtr & txn, bool throw_on_unknown_status, scope_guard * finalizer = nullptr);

    /// Commits following `wait_changes_become_visible_after_commit_mode`.
    /// With `WAIT_UNKNOWN`, a lost commit response waits for the outcome instead of throwing.
    CSN commitTransaction(const MergeTreeTransactionPtr & txn, TransactionsWaitCSNMode mode);

    /// For `WAIT_VISIBLE`, waits until a new transaction on this replica sees `csn`; throws `TIMEOUT_EXCEEDED`
    /// after `timeout_ms`. Other modes return at once.
    void waitForCSN(CSN csn, TransactionsWaitCSNMode mode, UInt64 timeout_ms) const;

    /// Releases locks that were acquired by transaction, releases snapshot, removes transaction from the list of active transactions.
    /// Normally it should not throw, but if it does for some reason (global memory limit exceeded, disk failure, etc)
    /// then we should terminate server and reinitialize it to avoid corruption of data structures. That's why it's noexcept.
    /// `already_claimed` means the caller already won the rollback CAS via `claimRollbackFor`.
    void rollbackTransaction(const MergeTreeTransactionPtr & txn, bool already_claimed = false) noexcept;

    /// Claims the rollback without performing it. A successful claim obliges the caller to call
    /// `rollbackTransaction` with `already_claimed`.
    static bool claimRollbackFor(const MergeTreeTransactionPtr & txn) noexcept { return txn->claimRollback(); }

    /// Returns CSN if transaction with specified ID was committed and UnknownCSN if it was not.
    /// Returns NonTransactionalCSN for any non-transactional TID (sentinel or host-stamped)
    /// without creating a TransactionManager instance.
    ///
    /// On miss in the local `tid_to_csn` map, reads the Keeper `/log` tail directly before
    /// reporting UnknownCSN, so the returned UnknownCSN is authoritative ("not committed")
    /// rather than "consumer is behind Keeper". A RUNNING transaction of this server is answered UnknownCSN
    /// without the read. Throws on persistent Keeper error.
    /// `memory_only`: no Keeper read, so `UnknownCSN` may mean "not loaded yet".
    static CSN getCSN(const TransactionID & tid, bool memory_only = false);

    /// With a `snapshot_version` at or below `getLatestSnapshot`, Keeper is not read and UnknownCSN means only
    /// "no CSN at or below `snapshot_version`". Otherwise same as `getCSN`.
    static CSN getCSNWithSnapshot(const TransactionID & tid, CSN snapshot_version);

    /// Ensures that getCSN returned UnknownCSN because transaction is not committed and not because entry was removed from the log.
    static void assertTIDIsNotOutdated(const TransactionID & tid);


    /// Returns a pointer to transaction object if it's running or nullptr.
    MergeTreeTransactionPtr tryGetRunningTransaction(const TIDHash & tid);

    /// Snapshot of transactions that were started on this replica and are still RUNNING. Used by
    /// background maintenance that acts on a transaction's own uncommitted data (e.g. SharedMergeTree
    /// merging a transaction's uncommitted parts). Other replicas' transactions are excluded because
    /// their uncommitted data is not local here.
    std::vector<MergeTreeTransactionPtr> getLocalRunningTransactions() const;

    /// See `TransactionSession::isTIDInvalid`.
    bool isTIDInvalid(const TransactionID & tid) const { return session.isTIDInvalid(tid); }
    /// See `TransactionSession::isJobValid`.
    bool isJobValid(const TransactionID & tid, JobId job_id) const { return session.isJobValid(tid, job_id); }

    /// Like `getCSN`, but also returns `RolledBackCSN` when there is no CSN and `isTIDInvalid` is
    /// true. `getCSN` sees only an `invalid_jobs` record, and a dead session writes no record.
    CSN tryResolveCSN(const TransactionID & tid) const;

    /// Non-transactional TID stamped with this replica's `host_id` and current
    /// `session_node_version`. Use it when a non-transactional op (on a transactions-
    /// enabled table) takes a part-scoped lock: if we die while holding the lock, peers
    /// can detect that and reclaim it. `start_csn` stays `NonTransactionalCSN`, so
    /// `isNonTransactional()` still returns true even though `local_tid` is a unique
    /// per-operation value.
    TransactionID getMyNonTransactionalTID() const;

    /// Same as above, but avoids creating the `TransactionManager` singleton when transactions
    /// are disabled on the calling table — in that case we don't need `host_id` or
    /// `session_node_version`, so returning the sentinel `Tx::NonTransactionalTID` is
    /// sufficient. Use this on call paths that may run on tx-disabled tables.
    static TransactionID getMyNonTransactionalTID(bool transactions_enabled);

    /// This replica's current `_session` Keeper version. Embedded in every TID we
    /// produce, and bumped by `handleReconnection` if a peer declared us dead during a
    /// Keeper disconnection. Lock holders re-check it before commit so they abort if
    /// their own session was bumped while they were holding the lock.
    Int64 getCurrentSessionNodeVersion() const { return session.getVersion().toInt64(); }

    /// Server-wide transactions gate, mirrored from the `allow_experimental_transactions` server
    /// config. Readable without constructing the log, which requires Keeper. The gate is monotonic:
    /// it is never lowered, because transactional state may still require cleanup.
    static void allowTransactions();
    static bool areTransactionsAllowed();

    /// Mark a whole transaction, or one job of it, as invalid so every replica can reclaim its locks
    /// and parts, while leaving other running transactions untouched. See `TransactionSession`.
    void invalidateTID(const TransactionID & tid, const String & reason = {}) noexcept
    {
        session.invalidateTID(tid, reason);
    }
    void invalidateJob(const TransactionID & tid, JobId job_id, const String & reason = {}) noexcept
    {
        session.invalidateJob(tid, job_id, reason);
    }

    void addInvalidateRequests(
        Coordination::Requests & ops, const zkutil::ZooKeeper & keeper, const TransactionID & tid, JobId job_id, const String & reason) const
    {
        session.addInvalidateRequests(ops, keeper, tid, job_id, reason);
    }
    void addSucceededRequests(Coordination::Requests & ops, const zkutil::ZooKeeper & keeper, const TransactionID & tid, JobId job_id) const
    {
        session.addSucceededRequests(ops, keeper, tid, job_id);
    }
    /// See `TransactionSession::tryInvalidateJob`. No Keeper session also gives `Unknown`.
    TransactionSession::JobOutcome tryInvalidateJob(const TransactionID & tid, JobId job_id, const String & reason) noexcept;
    /// Settles an unresolved job of `txn` in the background and stores the outcome on it.
    void settleJobLater(const MergeTreeTransactionPtr & txn, JobId job_id);
    /// See `TransactionSession::forgetSucceededJob`.
    void forgetSucceededJob(const TransactionID & tid, JobId job_id) noexcept { session.forgetSucceededJob(tid, job_id); }
    String getInvalidTIDRecordPath(const TransactionID & tid, JobId job_id) const
    {
        return session.getInvalidTIDRecordPath(tid, job_id);
    }

    /// In-memory half of `invalidateTID`, for a caller that wrote the record itself. Needed because
    /// `getCSN` reads this set, and waiting for the worker's next `loadInvalidTids` is too late for a
    /// caller that resolves the TID in the same query (a `DROP PART` reloading parts after a takeover).
    void markTIDInvalidInMemory(const TransactionID & tid, JobId job_id) noexcept
    {
        session.markTIDInvalidInMemory(tid, job_id);
    }

    using TransactionsList = std::unordered_map<TIDHash, MergeTreeTransactionPtr>;
    /// Returns copy of list of running transactions.
    TransactionsList getTransactionsList() const;

    /// Waits for provided CSN (and all previous ones) to be loaded from the log.
    /// Returns false if waiting was interrupted by shutdown or a cancelled query.
    bool waitForCSNLoaded(CSN csn) const { return txn_log.waitForCSNLoaded(csn); }
    bool waitForWatermark(CSN csn, UInt64 timeout_ms) const { return txn_log.waitForWatermark(csn, timeout_ms); }

    bool isShuttingDown() const { return stop_flag.load(); }

    CSN sync() const { return txn_log.sync([this] { return getZooKeeper(); }); }

    static void increaseAsyncTablesLoadingJobNumber();
    static void decreaseAsyncTablesLoadingJobNumber();
    static Int64 asyncTablesLoadingJobNumber();

private:
    TransactionManager();
    /// Establishes this replica's Keeper state. Its two ephemeral node holders are members, released
    /// after a constructor body's locals and therefore after any component guard `pushRequest` needs.
    void start();

    void loadLogFromZooKeeper() TSA_REQUIRES(mutex);
    /// Background loop, woken by a new `/log` entry or after `update_interval_ms`. Loads new entries on
    /// every pass; syncs other state with Keeper and runs cleanup at most once per `update_interval_ms`.
    void runUpdatingThread();

    /// Restore our `_tail_ptr` and claim our session.
    void initOwnReplicaState() TSA_REQUIRES(mutex);
    void initReplicaNodes() TSA_REQUIRES(mutex);
    /// If `getZooKeeper` swapped the handle, re-establish replica presence on `current_zookeeper`.
    /// Returns the new `session_node_version` if a peer declared us dead; caller passes it to
    /// `advanceSessionVersionAndRollbackStaleTxns`. `nullopt` otherwise.
    std::optional<ZooKeeperNodeVersion> handleReconnection(const ZooKeeperPtr & current_zookeeper);
    void updateOwnTailPtr(const ZooKeeperPtr & current_zookeeper);
    /// Store new `_session` version and roll back txns stamped with a smaller
    /// `session_node_version`. Store and `running_list` snapshot happen under one
    /// `running_list_mutex` so post-bump txns can't slip into the rollback set
    /// (`beginTransaction` reads `session_node_version` under the same lock).
    void advanceSessionVersionAndRollbackStaleTxns(ZooKeeperNodeVersion new_session_v);
    /// Publish the new snapshot and reset `local_tid_counter`. Under `running_list_mutex`, as
    /// `beginTransaction` reads both together.
    void publishLoadedSnapshot(std::optional<CSN> new_snapshot);

    CSN finalizeCommittedTransaction(MergeTreeTransaction * txn, CSN allocated_csn, bool memory_is_ahead = false) noexcept;

    void tryFinalizeUnknownStateTransactions();

public:
    /// The table's bounded-snapshot stamp, or `EmptyTID` with transactions off or no znode. Uses the
    /// caller's Keeper session, so the caller can order it against its own reads.
    static TransactionID readLastCommittedTidStamp(const zkutil::ZooKeeperPtr & zookeeper, const StorageSharedMergeTree & storage);

    String tableLastCommittedTidPath(Int64 cross_replica_id) const { return txn_log.tableLastCommittedTidPath(cross_replica_id); }
    String tableProcessedCSNPath(Int64 cross_replica_id) const { return txn_log.tableProcessedCSNPath(cross_replica_id); }

    /// Last-replica DROP cleanup, so the cleanup floor can advance without waiting for the
    /// orphan sweep.
    void forgetDroppedTable(Int64 cross_replica_id) { txn_log.forgetDroppedTable(getZooKeeper(), cross_replica_id); }

    /// Highest CSN this replica may use as a transactional visibility snapshot.
    CSN getGlobalWatermark() const { return txn_log.getGlobalWatermark(); }

    /// Discovery hooks that advance this replica's `table_stamp_csns` entry (monotonic).
    void updateTableStamp(Int64 cross_replica_id, CSN stamp_csn) { txn_log.updateTableStamp(cross_replica_id, stamp_csn); }
    /// Resolves `stamp_tid` via `getCSN` first. A no-op if the log consumer has not caught
    /// up yet — the next discovery cycle retries.
    void updateTableStampFromTID(Int64 cross_replica_id, const TransactionID & stamp_tid);

    void updateTableProcessedCSN(Int64 cross_replica_id, CSN processed_csn)
    {
        txn_log.updateTableProcessedCSN(cross_replica_id, processed_csn);
    }

    /// The default Keeper, which tx-enabled SMT tables must use. Swaps in a new session once the
    /// handle expires; `handleReconnection` then renews our replica session. A query stops waiting
    /// for the new session at its Keeper timeout or on `KILL QUERY`.
    ZooKeeperPtr getZooKeeper() const;

private:
    String cleanupLockPath() const;
    bool tryAcquireCleanupLock(const ZooKeeperPtr & current_zookeeper) TSA_REQUIRES(mutex);

    /// Defined out of line: a definition in the header gives every shared object its own copy.
    static std::atomic<Int64> async_tables_loading_job_number;

    /// Out of line for the same reason. See `allowTransactions`.
    static std::atomic<bool> transactions_allowed;

    /// On miss, resolves the TID straight from Keeper via `TransactionLog::resolveGapCSNFromKeeper`
    /// instead of
    /// `sync()`. We must not wait for `runUpdatingThread` here: the caller may hold a data-parts
    /// lock that the updating thread needs, so waiting on it would deadlock. May throw on Keeper
    /// error. Returns the committed CSN, or `Tx::UnknownCSN` (not in the log up to the Keeper
    /// tip read here) / `Tx::RolledBackCSN`. Applies the host-self rolled-back rule: if this
    /// replica is the host that minted `tid` (same `host_id` AND same
    /// `session_node_version`) and there's no `/log` entry for it, then
    /// absence from `running_list` is conclusive — the txn was rolled back.
    CSN getCSNImpl(const TransactionID & tid, bool memory_only);

    const ContextPtr global_context;
    LoggerPtr const log;

    /// Guards `zookeeper`, `session_renewal_pending` and the cleanup-lease holder.
    mutable std::mutex mutex;

    mutable std::mutex running_list_mutex;
    /// Transactions that are currently processed
    TransactionsList running_list TSA_GUARDED_BY(running_list_mutex);
    /// If we lost connection on attempt to create csn- node then we don't know transaction's state.
    /// In-memory only; lost on crash. Transactional storages must recover persistent state
    /// independently — see `StorageSharedMergeTree::processPartsUpdate`.
    using UnknownStateList = std::vector<std::pair<MergeTreeTransactionPtr, scope_guard>>;
    UnknownStateList unknown_state_list TSA_GUARDED_BY(running_list_mutex);
    UnknownStateList unknown_state_list_loaded TSA_GUARDED_BY(running_list_mutex);

    void settlePendingJobs();
    /// The job did not commit: release its locks, one `multi` each, skipping the ones taken over since.
    void releaseNotCommittedJob(MergeTreeTransaction & txn, JobId job_id) noexcept;
    struct PendingJobSettle
    {
        std::weak_ptr<MergeTreeTransaction> txn;
        TransactionID tid;
        JobId job_id = Tx::MainJobId;
    };
    std::mutex pending_job_settles_mutex;
    std::vector<PendingJobSettle> pending_job_settles TSA_GUARDED_BY(pending_job_settles_mutex);

    /// Transactions of this replica that ended, whose `succeeded_jobs` records are still to remove. Lost on
    /// restart; the session rule removes those records then.
    struct EndedTransaction
    {
        TransactionID tid;
        CSN csn = Tx::UnknownCSN;
        /// Its records belong to jobs `Tx::MainJobId` .. `last_job_id`.
        JobId last_job_id = Tx::MainJobId;
    };
    void rememberEndedTransaction(const TransactionID & tid, CSN csn, JobId last_job_id) noexcept;
    /// Removes the records of ready transactions in batched `multi`s, keeping each transaction's records in one.
    void removeEndedTransactionsJobs();
    std::mutex ended_transactions_mutex;
    std::vector<EndedTransaction> ended_transactions TSA_GUARDED_BY(ended_transactions_mutex);
    /// Set while `tryFinalizeUnknownStateTransactions` holds the swapped-out list: those
    /// transactions are in neither list and are still undetermined, so a reader of
    /// `hasUnknownStateTransactions` would otherwise see a window where none exist.
    bool unknown_state_finalizing TSA_GUARDED_BY(running_list_mutex) = false;
    /// Ordered list of snapshots that are currently used by some transactions. Needed for background cleanup.
    std::list<CSN> snapshots_in_use TSA_GUARDED_BY(running_list_mutex);

    mutable ZooKeeperPtr zookeeper TSA_GUARDED_BY(mutex);
    /// Set by the swap in `getZooKeeper`, cleared by `handleReconnection`.
    mutable bool session_renewal_pending TSA_GUARDED_BY(mutex) = false;
    const String zookeeper_path;

    const String zookeeper_path_replicas;          /// `/clickhouse/txn/replicas/`
    const String zookeeper_path_invalid_jobs;      /// `/clickhouse/txn/invalid_jobs/`
    const String zookeeper_path_succeeded_jobs;    /// `/clickhouse/txn/succeeded_jobs/`
    const UUID my_replica_id;                      /// = ServerUUID

    std::atomic_bool stop_flag = false;

    /// This replica's session identity and the per-TID invalidation list.
    TransactionSession session;
    /// The CSN log and this replica's view of it. Must be declared after `session` and
    /// `stop_flag`, which it holds by reference.
    TransactionLog txn_log;

    /// `local_tid` of transactional TIDs. Reset for each new snapshot by `publishLoadedSnapshot`.
    mutable std::atomic<LocalTID> local_tid_counter;
    /// Per-operation counter for the `local_tid` of non-transactional TIDs (`getMyNonTransactionalTID`).
    /// Makes each non-transactional operation's TID unique so its locks, removal stamp, and marker
    /// share one identity distinct from other operations. Starts above `MaxReservedLocalTID` so it
    /// never collides with the reserved `NonTransactionalLocalTID` / `DummyLocalTID` sentinels.
    /// Combined with `(host_id, session_node_version)` it is unique across replicas and restarts.
    mutable std::atomic<LocalTID> non_transactional_local_tid_counter{Tx::MaxReservedLocalTID + 1};
    /// RAII holder for the cluster-wide cleanup lease. Non-null only on the cleaner replica.
    /// Keeps alive the handle that `cleanup_lock_holder` references. Reset after the holder.
    ZooKeeperPtr cleanup_lock_zookeeper TSA_GUARDED_BY(mutex);
    zkutil::EphemeralNodeHolderPtr cleanup_lock_holder TSA_GUARDED_BY(mutex);
    /// czxid of the cleanup-lease ephemeral, captured at acquire from the Multi
    /// response's transaction zxid. Used to detect peer re-creation.
    int64_t cleanup_lock_czxid TSA_GUARDED_BY(mutex){0};

    /// Latches once the first `_tail_ptr` update runs, so async table loading only defers it at
    /// startup.
    std::atomic<bool> updated_tail_ptr{false};
    std::unique_ptr<ThreadFromGlobalPool> updating_thread;

    const Float64 fault_probability_before_commit = 0;
    const Float64 fault_probability_after_commit = 0;
    /// `transaction_log.update_interval_ms`: the longest `runUpdatingThread` waits between passes.
    const UInt64 update_interval_ms = 1000;
    /// Updating thread only.
    std::chrono::steady_clock::time_point last_housekeeping_time{};
    /// Cleared only after `reloadCSNLogs` succeeds. Updating thread only.
    bool csn_log_reload_pending = false;
};

template <typename Derived>
Derived & SingletonHelper<Derived>::createInstanceOrThrow()
{
    std::lock_guard lock{instance_mutex};
    if (!instance_holder)
    {
        /// `start()` commits Keeper state it cannot roll back, so a failed instance is never published.
        std::shared_ptr<Derived> new_instance{new Derived()};
        new_instance->start();
        instance_holder = std::move(new_instance);
        instance_raw_ptr = instance_holder.get();
    }
    return *instance_holder;
}

}
