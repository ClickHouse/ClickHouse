#pragma once

#include <Storages/MergeTree/UniqueKey/DeleteBitmapStore.h>
#include <Interpreters/MergeTreeTransaction.h>
#include <Interpreters/MergeTreeTransactionHolder.h>
#include <Interpreters/Context_fwd.h>
#include <Common/Logger.h>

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
using MergeTreeDataPartPtr = std::shared_ptr<const IMergeTreeDataPart>;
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
///   2. stage: write the bitmaps. Not visible;
///   3. publish: register the part on the transaction. Active, not visible; `addNewPart` refuses a
///      committing transaction, so this precedes the commit;
///   4. commit. A lost Keeper reply is waited out here, so the next writer never stages beside a part that
///      may be live.
/// Then wait for `latest_snapshot` to reach the csn, so the writer reads its own write.
/// A throw at any step rolls the transaction back. `UniqueKeyTxnManager` drives the steps; the implementation supplies
/// `stage` and `publish`, and optionally `prepare`.
class IUniqueKeyCommit
{
public:
    struct StagedWrite
    {
        /// The parts a staged bitmap was written for
        std::vector<MergeTreePartInfo> targets;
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

/// Throws SUPPORT_IS_DISABLED if `current` is set: a unique-key write commits under its own transaction.
void throwIfInsideTransaction(const MergeTreeTransactionPtr & current, std::string_view operation);

/// Begin the transaction a unique-key write commits under, refusing the query's explicit one.
/// Its snapshot covers the creation csn of every part in `source_parts`.
MergeTreeTransactionHolder beginUniqueKeyTransaction(
    const ContextPtr & context, std::string_view operation, const std::vector<MergeTreeDataPartPtr> & source_parts = {});

/// For a caller with no query context that knows the answer -- today only the background merge task,
/// which is handed the OPTIMIZE query's transaction as a member. Prefer the overload above: it
/// cannot be passed the wrong transaction.
MergeTreeTransactionHolder beginUniqueKeyTransaction(
    const MergeTreeTransactionPtr & current, std::string_view operation, const std::vector<MergeTreeDataPartPtr> & source_parts = {});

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
    [[nodiscard]] std::unique_lock<std::mutex> lock() { return std::unique_lock(locked); }

    [[nodiscard]] std::unique_lock<std::mutex> lock(const std::function<void()> & while_pending)
    {
        std::lock_guard pending_lock(pending);
        while_pending();
        return std::unique_lock(locked);
    }

private:
    std::mutex locked;
    std::mutex pending;
};

class UniqueKeyTxnManager
{
public:
    UniqueKeyTxnManager(const MergeTreeData & data_, DeleteBitmapStorePtr delete_bitmap_store_);

    DeleteBitmapStore & deleteBitmapStore() { return *delete_bitmap_store; }

    /// Commits one unique-key write (INSERT, DELETE, MERGE) under @transaction, returning the csn of the commit point.
    /// Throws ABORTED if a lost commit reply resolves to a rollback, or if the partition has an unresolved part:
    /// Active, with no creation csn stamped yet. Throws UNKNOWN_STATUS_OF_TRANSACTION if the wait for a lost reply is
    /// killed or ended by shutdown.
    ///
    /// Commit wait involve:
    /// - commits in flight: writers holding the partition guard;
    /// - a lost commit reply: the outcome of the writer's own transaction is unknown;
    /// - csn loaded: `latest_snapshot` has reached a csn.
    CSN commitTransaction(
        MergeTreeTransactionHolder & transaction, IUniqueKeyCommit & commit);

    /// The creation csn of @part, a part of this table, once a commit still in flight for it has finished.
    /// Throws SERIALIZATION_ERROR if the creation is not committed.
    CSN creationCSN(const IMergeTreeDataPart & part);

private:
    /// Returns once every write that published a part into @partition_id before the call has left its commit.
    void waitForCommitsInFlight(const String & partition_id);

    /// Throws ABORTED if an Active part in @partition_id is unresolved
    void throwIfUnresolvedPart(const String & partition_id, std::string_view kind) const;

    /// The pessimistic write lock for a partition
    PartitionLock & partitionLock(const String & partition_id);

    /// Created on demand, never evicted. Node-based, so a reference survives a rehash.
    std::mutex partition_locks_mutex;
    std::unordered_map<String, PartitionLock> partition_locks;

    const MergeTreeData & data;
    DeleteBitmapStorePtr delete_bitmap_store;

    LoggerPtr log;
};

using UniqueKeyTxnManagerPtr = std::unique_ptr<UniqueKeyTxnManager>;

}
