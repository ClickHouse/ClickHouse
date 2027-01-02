#pragma once

#include <Storages/MergeTree/UniqueKey/DeleteBitmapStore.h>
#include <Interpreters/MergeTreeTransaction.h>
#include <Interpreters/MergeTreeTransactionHolder.h>
#include <Interpreters/Context_fwd.h>
#include <Common/Logger.h>
#include <base/scope_guard.h>

#include <functional>
#include <unordered_map>
#include <mutex>
#include <memory>
#include <optional>
#include <string_view>
#include <vector>

namespace DB
{

class IMergeTreeDataPart;
class MergeTreeData;
using MergeTreeMutableDataPartPtr = std::shared_ptr<IMergeTreeDataPart>;
class IDataPartStorage;
using MutableDataPartStoragePtr = std::shared_ptr<IDataPartStorage>;

/// Proof that the caller holds a partition's write guard. `UniqueKeyTxnManager::commitTransaction`
/// is the only thing that can construct one, and it hands the same one to `stage` and `publish`.
class PartitionWriteGuard;

/// One unique-key write (INSERT, DELETE, MERGE): its part and the bitmaps that kill the rows it replaces
/// become visible at one csn:
///   0. prepare: work that needs no guard, before it is taken.
/// Then inside the partition's critical section, so `stage` sees every committed write:
///   1. refuse the write while a part's creation csn is not stamped yet (`UniqueKeyTxnManager::throwIfUnresolvedPart`);
///   2. stage: write the bitmaps, unless `prepare` wrote the same ones. Not visible;
///   3. publish: register the part on the transaction. Active, not visible; `addNewPart` refuses a
///      committing transaction, so this precedes the commit;
///   4. commit. A lost Keeper reply is waited out here, so the next writer never stages beside a part that
///      may be live.
/// Then wait for the watermark to reach the csn, so the writer reads its own write. A write that staged nothing, or
/// that `abort` refused, waits for the newest committed part instead, so it reads the rows it lost to.
/// A throw at any step rolls the transaction back. `UniqueKeyTxnManager` drives the steps; the implementation supplies
/// `stage` and `publish`, and optionally `prepare`.
class IUniqueKeyCommit
{
public:
    struct StagedWrite
    {
        /// The parts a staged bitmap was written for
        std::vector<MergeTreePartInfo> targets;
        /// Whether a bitmap was staged for the part of this write itself
        bool kills_own_rows = false;
        /// The bitmaps this write carried from its sources (`DeleteBitmapStore::selectCarriedBitmaps`)
        std::vector<DeleteBitmapStore::BitmapLink> carried;

        /// `targets` plus the targets of `carried`
        [[nodiscard]] std::vector<MergeTreePartInfo> allTargets() const
        {
            std::vector<MergeTreePartInfo> all = targets;
            for (const auto & link : carried)
                all.push_back(link.target);
            return all;
        }
    };

    virtual ~IUniqueKeyCommit() = default;

    /// The partition this write publishes into
    [[nodiscard]] virtual String partitionId() const = 0;

    /// Names this write in the commit protocol's log lines
    [[nodiscard]] virtual std::string_view writeKind() const = 0;

    /// Work that needs no partition guard, run before it is taken; a throw rolls the transaction back like one from `stage`
    virtual void prepare() {}

    /// Whether to repeat `prepare` while this write is pending; `prepare` must then be repeatable
    [[nodiscard]] virtual bool optimizeRepeatedPrepare() const { return false; }

    /// Put everything on disk inside the part this write will publish
    virtual std::optional<StagedWrite> stage(const PartitionWriteGuard & guard) = 0;

    /// Register the part `stage` filled on `txn`, under the same guard hold as `stage`
    virtual const IMergeTreeDataPart & publish(
        const PartitionWriteGuard & guard, const MergeTreeTransactionPtr & txn, const StagedWrite & staged) = 0;
};

/// The creation csn of `part`, as stamped or from the transaction log.
CSN tryGetCreationCSN(const IMergeTreeDataPart & part);

/// Waits until a new read on this server sees `csn`, or throws `ABORTED`.
void waitForWatermarkOrThrow(const MergeTreeData & data, CSN csn, const ContextPtr & query_context);

/// Throws SUPPORT_IS_DISABLED if `current` is set: a unique-key write commits under its own transaction.
void throwIfInsideTransaction(const MergeTreeTransactionPtr & current, std::string_view operation);

/// Begin the transaction a unique-key write commits under, refusing the query's explicit one.
MergeTreeTransactionHolder beginUniqueKeyTransaction(const ContextPtr & context, std::string_view operation);

/// For a caller with no query context that knows the answer -- today only the background merge and
/// mutation tasks, which are handed the statement's transaction. Prefer the overload above: it
/// cannot be passed the wrong transaction.
MergeTreeTransactionHolder beginUniqueKeyTransaction(const MergeTreeTransactionPtr & current, std::string_view operation);

/// A partition's write lock. One waiter at a time is pending, as in Linux's `qspinlock`, and does its work before it
/// gets the lock:
///
///   A  |-------- locked --------|
///   B  |-- while_pending() --|  |-------- locked --------|
///   C     waits for `pending`   |-- while_pending() --|  |-- locked --
///
/// time ->
class PartitionLock
{
public:
    virtual ~PartitionLock() = default;

    [[nodiscard]] std::unique_lock<std::mutex> lock() { return std::unique_lock(locked); }

    [[nodiscard]] std::unique_lock<std::mutex> lock(const std::function<void()> & while_pending)
    {
        std::lock_guard pending_lock(pending);
        while_pending();
        return std::unique_lock(locked);
    }

    /// The transaction that the last writer left unfinished, if any. Used only under the lock; not kept alive.
    std::weak_ptr<MergeTreeTransaction> unfinished;

    /// Excludes the writers of other replicas until the returned `scope_guard` is destroyed, and loads what they committed.
    /// Call it while holding `lock`.
    [[nodiscard]] virtual scope_guard lockReplicas(const MergeTreeTransactionPtr & /*txn*/, const ContextPtr & /*context*/) { return {}; }

private:
    std::mutex locked;
    std::mutex pending;
};

class UniqueKeyTxnManager
{
public:
    UniqueKeyTxnManager(MergeTreeData & data_, DeleteBitmapStorePtr delete_bitmap_store_);

    DeleteBitmapStore & deleteBitmapStore() { return *delete_bitmap_store; }

    /// Commits one unique-key write (INSERT, DELETE, MERGE) under @transaction.
    /// Throws ABORTED if a lost commit reply resolves to a rollback, if the partition has an unresolved part:
    /// Active, with no creation csn stamped yet, or if an earlier write of the partition is not finished.
    /// Throws UNKNOWN_STATUS_OF_TRANSACTION if the wait for a lost reply is killed or ended by shutdown.
    ///
    /// Commit wait involve:
    /// - commits in flight: writers holding the partition guard;
    /// - a lost commit reply: the outcome of the writer's own transaction is unknown;
    /// - watermark: the snapshot that a read gets here has reached a csn.
    /// @context is the query's, or the background context for a merge or mutation.
    void commitTransaction(
        MergeTreeTransactionHolder & transaction, IUniqueKeyCommit & commit, const ContextPtr & context);

private:
    /// Throws ABORTED if an Active part in @partition_id is unresolved
    void throwIfUnresolvedPart(const String & partition_id, std::string_view kind) const;

    /// Waits until a new snapshot on this server reads @csn. Logs a warning if that takes too long.
    void waitForCSNVisible(CSN csn, const String & partition_id, const ContextPtr & context) const;

    /// Waits until the committed Active parts are visible. They are listed under the guard, as a merge in flight could hide
    /// the winner's part afterwards; their csns are read and waited for outside it, so it blocks no other writer.
    void waitForCommittedPartsVisible(
        const String & partition_id, const ContextPtr & context, std::optional<PartitionWriteGuard> & write_guard) const;

    /// The pessimistic write lock for a partition
    PartitionLock & partitionLock(const String & partition_id);

    /// Created on demand, never evicted.
    std::mutex partition_locks_mutex;
    std::unordered_map<String, std::unique_ptr<PartitionLock>> partition_locks;

    MergeTreeData & data;
    DeleteBitmapStorePtr delete_bitmap_store;

    LoggerPtr log;
};

using UniqueKeyTxnManagerPtr = std::unique_ptr<UniqueKeyTxnManager>;

}
