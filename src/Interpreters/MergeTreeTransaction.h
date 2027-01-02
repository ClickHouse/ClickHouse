#pragma once
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>
#include <Storages/IStorage_fwd.h>
#include <Storages/TableLockHolder.h>
#include <base/scope_guard.h>
#include <boost/noncopyable.hpp>
#include <Common/Stopwatch.h>
#include <Common/TransactionID.h>
#include <Common/ZooKeeper/IKeeper.h>

#include <condition_variable>
#include <cstdint>
#include <list>
#include <shared_mutex>
#include <unordered_set>
#include <Common/SharedMutex.h>

namespace DB
{

class IMergeTreeDataPart;
using DataPartPtr = std::shared_ptr<const IMergeTreeDataPart>;
using DataPartsVector = std::vector<DataPartPtr>;

class NonTransactionalRemovalLocks;

/// This object is responsible for tracking all changes that some transaction is making in MergeTree tables.
/// It collects all changes that queries of current transaction made in data part sets of all MergeTree tables
/// to either make them visible when transaction commits or undo when transaction rolls back.
class MergeTreeTransaction : public std::enable_shared_from_this<MergeTreeTransaction>, private boost::noncopyable
{
    friend class TransactionManager;
public:
    enum State
    {
        RUNNING,
        COMMITTING,
        COMMITTED,
        ROLLED_BACK,
    };

    CSN getSnapshot() const { return snapshot.load(std::memory_order_relaxed); }
    void setSnapshot(CSN new_snapshot);
    State getState() const;

    const TransactionID tid;

    MergeTreeTransaction(CSN snapshot_, LocalTID local_tid_, UUID host_id, Int64 session_version_, std::list<CSN>::iterator snapshot_it_);

    void addNewPart(const StoragePtr & storage, const DataPartPtr & new_part);
    void removeOldPart(
        const StoragePtr & storage, const DataPartPtr & part_to_remove, const TransactionInfoContext & context,
        LockKind kind, const LockFingerprint & held_lock_fingerprint = {});

    void addMutation(const StoragePtr & table, const String & mutation_id);

    /// Record that this transaction holds `part`'s `<part>/removal_lock` znode, so rollback
    /// can release every held lock in one place. `acquired` is the lock's fingerprint at
    /// acquire time, used on release to tell our lock apart from one recreated by someone else.
    void addLockedPart(
        const StoragePtr & storage,
        const DataPartPtr & part,
        LockKind kind,
        LockFingerprint acquired = {});

    struct LockedPart
    {
        StoragePtr storage;
        DataPartPtr part;
        LockKind kind;
        LockFingerprint acquired;

        bool operator==(const LockedPart &) const = default;
    };

    static void addNewPart(const StoragePtr & storage, const DataPartPtr & new_part, MergeTreeTransaction * txn);

    /// With a null `txn` and a `removal_locks` batch, the part is not removed right away: it is only
    /// locked into the batch, and the caller stamps the whole batch with
    /// `NonTransactionalRemovalLocks::store`. Pass no batch to remove it inline, as before.
    /// A lock taken here has no kind, so only plain `MergeTree` locks here. SharedMergeTree uses the
    /// `removeOldPart` overload with a held lock.
    static void removeOldPart(
        const StoragePtr & storage, const DataPartPtr & part_to_remove, MergeTreeTransaction * txn,
        NonTransactionalRemovalLocks * removal_locks = nullptr);

    /// Same as `removeOldPart` above, for the parts that `new_part` covers.
    static void addNewPartAndRemoveCovered(
        const StoragePtr & storage, const DataPartPtr & new_part, const DataPartsVector & covered_parts,
        MergeTreeTransaction * txn, NonTransactionalRemovalLocks * removal_locks = nullptr);

    bool isReadOnly() const;

    void onException();

    String dumpDescription() const;

    Float64 elapsedSeconds() const { return elapsed.elapsedSeconds(); }

    enum class StateWaitResult : uint8_t
    {
        Changed,
        QueryCancelled,
        ShuttingDown,
    };

    /// Waits for a lost-reply commit to resolve: CommittingCSN -> csn, or CommittingCSN -> UnknownCSN -> RolledBackCSN.
    StateWaitResult waitForCommitOutcome() const;

    CSN getCSN() const { return csn; }

    /// Allocate a fresh, non-zero `JobId` for a background operation of this transaction (a
    /// merge/mutation of its own uncommitted parts). The operation carries this transaction's `tid`
    /// plus this job id, giving the operation's locks and marker a unique identity while its part
    /// version metadata keeps the plain `tid`. See `DB::JobId`.
    JobId allocateJobId()
    {
        return static_cast<JobId>(job_id_counter.fetch_add(1, std::memory_order_relaxed) + 1);
    }
    bool hasJobs() const { return job_id_counter.load(std::memory_order_relaxed) != 0; }
    /// The last `JobId` given by `allocateJobId`, or `Tx::MainJobId` if none.
    JobId getLastJobId() const { return job_id_counter.load(std::memory_order_relaxed); }

    /// Returns a shared lock on `commit_gate` if the transaction is still RUNNING, else an empty lock
    /// (`owns_lock() == false`). A background operation holds it so the transaction's own commit (which
    /// takes `commit_gate` exclusive) cannot create the CSN entry until the operation releases it.
    std::shared_lock<SharedMutex> isRunning()
    {
        std::shared_lock<SharedMutex> lock{commit_gate};
        if (getState() != RUNNING)
            return {};
        return lock;
    }

    void addRequestsOnCommit(const Coordination::Requests & requests);
    void addRequestOnCommit(Coordination::RequestPtr request);
    Coordination::Requests getRequestsOnCommit() const;

    void addRequestsOnRollback(const Coordination::Requests & requests);
    void addRequestOnRollback(Coordination::RequestPtr request);
    Coordination::Requests getRequestsOnRollback() const;

    /// A job's commit outcome is unknown, so its parts are not registered here and rollback cannot
    /// clean them up. Rollback then invalidates the TID.
    void markUntrackedChanges() { has_untracked_changes.store(true); }
    bool hasUntrackedChanges() const { return has_untracked_changes.load(); }

    /// A background merge or mutation whose commit outcome is unknown. Its locks stay with the transaction
    /// until `TransactionManager` settles it: if it committed, the commit seals or releases them; if not,
    /// they are released at once.
    ///
    /// Kept per lock: once the job is invalid, a later job of this transaction can take a lock over, and
    /// `forgetUnresolvedLocks` drops the stale requests.
    struct UnresolvedJob
    {
        enum class Outcome : uint8_t { Unknown, Committed, NotCommitted };
        struct Lock
        {
            String path;
            Coordination::Requests on_commit;        /// If the job committed: seal or release it.
            Coordination::Requests on_not_committed; /// If it did not: release it.
            Coordination::Requests on_rollback;      /// Release it. Empty for a source: `locked_parts` releases it.
        };
        JobId job_id = Tx::MainJobId;
        Outcome outcome = Outcome::Unknown;
        std::vector<Lock> locks;
        /// If the job committed: remove its blocking parts.
        Coordination::Requests remove_blocking_parts;
    };
    void addUnresolvedJob(UnresolvedJob job);
    std::vector<UnresolvedJob> getUnresolvedJobs() const;
    void setJobCommitted(JobId job_id);
    /// Returns the release requests of the job's locks, one per lock.
    std::vector<Coordination::Requests> setJobNotCommitted(JobId job_id);
    /// A job of this transaction acquired these locks, so other jobs' requests for them are stale.
    void forgetUnresolvedLocks(const std::vector<String> & lock_paths);

    /// One SMT table touched by this transaction. `zk_path` is embedded in the
    /// stamp znode for orphan cleanup. The part lists are audit/diagnostics.
    struct AffectedSMTTable
    {
        Int64 cross_replica_id;
        String zk_path;
        std::vector<String> added_part_names;
        std::vector<String> removed_part_names;
    };

    /// SMT tables this transaction touched (non-SMT storages skipped). Used by
    /// the bounded-snapshot mechanism and the per-CSN archive eligibility check.
    std::vector<AffectedSMTTable> getAffectedSMTTables() const;

private:
    scope_guard beforeCommit();
    void afterCommit(CSN assigned_csn, bool memory_is_ahead) noexcept;
    void setCreationCSNInMemory(CSN assigned_csn);

    /// Outcome of `rollback`. `NotNeeded`: committed/cancelled concurrently. `Ok`: rolled back
    /// cleanly. `Failed`: rolled back, but a best-effort Keeper write failed, so the caller bumps
    /// the session once for peer reclaim.
    enum class RollbackResult : uint8_t { NotNeeded, Ok, Failed };

    /// Restores the parts this transaction removed. A part keeps its removal lock unless the
    /// `removal_tid` stamp was cleared: stamped but unlocked looks free to the next remover,
    /// which then overwrites the stamp. Restart clears a kept stamp via `loadAndUpdateMetadata`.
    /// `already_claimed` skips the `UnknownCSN -> RolledBackCSN` CAS: the caller won it through `claimRollback`.
    RollbackResult rollback(bool already_claimed = false) noexcept;
    /// Claims the right to roll back, without performing it: CAS `UnknownCSN -> RolledBackCSN`.
    bool claimRollback() noexcept;
    void afterFinalize();

    void checkIsNotCancelled() const;

    StateWaitResult waitStateChange(CSN current_state_csn) const;

    /// Must follow every change of `csn`.
    void notifyStateChange() const;

    mutable std::mutex mutex;
    Stopwatch elapsed;

    /// Usually it's equal to tid.start_csn, but can be changed by SET SNAPSHOT query (for introspection purposes and time-traveling)
    std::atomic<CSN> snapshot;
    const std::list<CSN>::iterator snapshot_in_use_it;

    bool finalized TSA_GUARDED_BY(mutex) = false;

    /// Indicates if transaction was read-only before `afterFinalize`
    bool is_read_only TSA_GUARDED_BY(mutex) = false;

    /// Lists of changes made by transaction
    std::unordered_set<StoragePtr> storages TSA_GUARDED_BY(mutex);
    DataPartsVector creating_parts TSA_GUARDED_BY(mutex);
    /// Parts this transaction is removing, with the `<part>/removal_lock` fingerprint each
    /// arrived with: captured by `lockRemovalTID` on the plain path in `removeOldPart`, or
    /// handed over by a caller that already holds the lock. `afterCommit` and `rollback` pass
    /// it back to `unlockRemovalTID`, which needs it to identify the znode instance we
    /// acquired — a peer's `tryTakeOver` in between then surfaces as `ABORTED` instead of a
    /// release of the peer's lock. `kind` is the caller's: `NONE`, `DROP`, or the
    /// merge / mutation / optimize kind of a source that arrived holding its lock.
    std::vector<LockedPart> removing_parts TSA_GUARDED_BY(mutex);
    using RunningMutationsList = std::vector<std::pair<StoragePtr, String>>;
    RunningMutationsList mutations TSA_GUARDED_BY(mutex);

    /// `<part>/removal_lock` znodes a merge / mutation / optimize of this transaction holds on
    /// its source parts.
    /// Populated by `addLockedPart`; consumed by the rollback path.
    std::vector<LockedPart> locked_parts TSA_GUARDED_BY(mutex);

    Coordination::Requests requests_on_commit TSA_GUARDED_BY(mutex);
    Coordination::Requests requests_on_rollback TSA_GUARDED_BY(mutex);
    std::vector<UnresolvedJob> unresolved_jobs TSA_GUARDED_BY(mutex);

    std::atomic<CSN> csn;
    mutable std::mutex state_change_mutex;
    mutable std::condition_variable state_change_cv;

    /// Counter for `allocateJobId`. Each background operation of this transaction (a merge/mutation
    /// of its own uncommitted parts) takes the next value, so their locks and marker get distinct job
    /// ids. Foreground work uses `tid` with `Tx::MainJobId` (0).
    std::atomic<JobId> job_id_counter{0};
    std::atomic<bool> has_untracked_changes{false};

    /// Serialises a background operation's commit `multi` (which stamps this transaction's main TID
    /// onto part metadata) against this transaction's own commit. `isRunning` takes it shared;
    /// commit and rollback (in `TransactionManager`, a friend) take it exclusive around the point the
    /// transaction becomes committed/rolled-back. See `isRunning`.
    SharedMutex commit_gate;
};

/// Holds the removal locks of a batch of data parts that are being removed without a transaction.
///
/// A non-transactional removal cannot be undone: writing `removal_tid = Tx::NonTransactionalTID`
/// also sets `removal_csn = Tx::NonTransactionalCSN`, which hides the part for good, and no
/// rollback path clears it. Removing a batch part by part therefore means that a conflict on the
/// third part leaves the first two durably invisible even though the statement failed.
///
/// This class splits the removal in two phases: `lock` takes the removal lock of every part of the
/// batch and reports conflicts before anything is written, `store` then stamps them all. Locks that
/// are never stored are released by the destructor, so a failed statement leaves the parts intact
/// and can be retried.
///
/// The locks have no kind (`LockKind::NONE`), so only `VersionMetadataOnDisk` parts are locked.
/// SharedMergeTree parts stop before the lock: marked removed in memory (transactions off), or
/// found removed or gone by the re-read (transactions on).
class NonTransactionalRemovalLocks : private boost::noncopyable
{
public:
    NonTransactionalRemovalLocks() = default;
    ~NonTransactionalRemovalLocks();

    /// Locks every part of `parts_to_remove` for removal. `covering_part` is only used for error
    /// messages and system log events, and may be null when the parts are removed without being
    /// covered by a new one.
    /// Skips a part that is already removed, or whose metadata is gone. Throws `SERIALIZATION_ERROR`
    /// if another transaction is already removing one of the parts, or if the transaction that
    /// created one of them has not committed yet.
    void lock(const StoragePtr & storage, const DataPartPtr & covering_part, const DataPartsVector & parts_to_remove);

    /// Writes `removal_tid` to every locked part and releases the locks.
    /// If it throws, the parts it has already written stay removed: see the class comment.
    void store();

    /// No part is locked: `store` has nothing to write.
    [[nodiscard]] bool empty() const { return locked_parts.empty(); }

private:
    struct LockedPart
    {
        DataPartPtr part;
        TransactionInfoContext context;
        /// Acquire-time fingerprint, so the release path can tell our lock from a recreated one.
        LockFingerprint acquired;
    };

    std::vector<LockedPart> locked_parts;
};

using MergeTreeTransactionPtr = std::shared_ptr<MergeTreeTransaction>;

}
