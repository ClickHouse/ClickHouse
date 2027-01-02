#include <Storages/MergeTree/UniqueKey/UniqueKeyTxn.h>

#include <Storages/MergeTree/IMergeTreeDataPart.h>
#include <Interpreters/MergeTreeTransaction/VersionMetadata.h>

#include <Interpreters/TransactionManager.h>
#include <Interpreters/Context.h>
#include <Core/Settings.h>
#include <Storages/MergeTree/IDataPartStorage.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapFileOps.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapStore.h>

#include <Common/ElapsedTimeProfileEventIncrement.h>
#include <Common/Exception.h>
#include <Common/FailPoint.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ProfileEvents.h>
#include <Common/logger_useful.h>

#include <algorithm>
#include <optional>
#include <utility>

namespace ProfileEvents
{
    extern const Event UniqueKeyMutexHoldMicroseconds;
}

namespace DB
{

namespace FailPoints
{
    extern const char unique_key_insert_pause_before_partition_guard[];
}

namespace Setting
{
    extern const SettingsUInt64 wait_changes_become_visible_timeout_ms;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int SUPPORT_IS_DISABLED;
    extern const int UNKNOWN_STATUS_OF_TRANSACTION;
    extern const int VIOLATED_CONSTRAINT;
}

class PartitionWriteGuard
{
public:
    PartitionWriteGuard(std::unique_lock<std::mutex> lock, scope_guard replicas_guard_)
        : guard(std::move(lock)), replicas_guard(std::move(replicas_guard_)), measure(ProfileEvents::UniqueKeyMutexHoldMicroseconds)
    {
    }

private:
    /// Both taken over already locked, so `measure` times the hold, not the wait. `replicas_guard` is released first.
    std::unique_lock<std::mutex> guard;
    scope_guard replicas_guard;
    ProfileEventTimeIncrement<Time::Microseconds> measure;
};

namespace
{

/// Rolls back a running transaction. Returns once the rollback has finished, also when another thread runs it.
void rollbackTransaction(const MergeTreeTransactionPtr & txn) noexcept
{
    if (txn && txn->getState() == MergeTreeTransaction::RUNNING)
        TransactionManager::instance().rollbackTransaction(txn);
    if (txn && txn->getState() == MergeTreeTransaction::ROLLED_BACK)
        /// Until then the rows of a merge's source parts are in no active part.
        txn->waitFinalized();
}

/// The commit's Keeper reply was lost. The transaction log's updating thread resolves the transaction once
/// it knows whether the csn entry exists.
CSN waitForLostCommitReply(const MergeTreeTransactionPtr & txn, std::string_view kind)
{
    txn->waitForCommitOutcome();

    if (txn->getState() == MergeTreeTransaction::ROLLED_BACK)
        throw Exception(ErrorCodes::ABORTED,
            "UNIQUE KEY {}: transaction {} lost its commit reply and was rolled back, retry the query", kind, txn->tid);
    if (txn->getState() != MergeTreeTransaction::COMMITTED)
        throw Exception(ErrorCodes::UNKNOWN_STATUS_OF_TRANSACTION,
            "UNIQUE KEY {}: transaction {} lost its commit reply and is unresolved, will finalize it later", kind, txn->tid);
    return txn->getCSN();
}

}

UniqueKeyTxnManager::UniqueKeyTxnManager(MergeTreeData & data_, DeleteBitmapStorePtr delete_bitmap_store_)
    : data(data_)
    , delete_bitmap_store(std::move(delete_bitmap_store_))
    , log(getLogger("UniqueKeyTxnManager"))
{
    chassert(delete_bitmap_store, "UniqueKeyTxnManager requires a non-null delete bitmap store");
}

PartitionLock & UniqueKeyTxnManager::partitionLock(const String & partition_id)
{
    std::lock_guard registry_lock(partition_locks_mutex);
    auto & lock = partition_locks[partition_id];
    if (!lock)
        lock = data.createUniqueKeyPartitionLock(partition_id);
    return *lock;
}

CSN tryGetCreationCSN(const IMergeTreeDataPart & part)
{
    const VersionInfo info = part.version->getInfo();
    return info.creation_csn != Tx::UnknownCSN ? info.creation_csn : TransactionManager::getCSN(info.creation_tid);
}

void waitForWatermarkOrThrow(const MergeTreeData & data, CSN csn, const ContextPtr & query_context)
{
    const UInt64 timeout_ms = query_context->getSettingsRef()[Setting::wait_changes_become_visible_timeout_ms];
    if (!TransactionManager::instance().waitForWatermark(csn, timeout_ms))
        throw Exception(ErrorCodes::ABORTED,
            "UNIQUE KEY table {}: csn {} did not become visible on this replica within {} ms, retry the query",
            data.getStorageID().getNameForLogs(), csn, timeout_ms);
}

void throwIfInsideTransaction(const MergeTreeTransactionPtr & current, std::string_view operation)
{
    if (current)
        throw Exception(ErrorCodes::SUPPORT_IS_DISABLED,
            "{} on a UNIQUE KEY table is not supported inside an explicit transaction", operation);
}

MergeTreeTransactionHolder beginUniqueKeyTransaction(const MergeTreeTransactionPtr & current, std::string_view operation)
{
    throwIfInsideTransaction(current, operation);
    return MergeTreeTransactionHolder(TransactionManager::instance().beginTransaction(), /*autocommit=*/false);
}

MergeTreeTransactionHolder beginUniqueKeyTransaction(const ContextPtr & context, std::string_view operation)
{
    return beginUniqueKeyTransaction(context->getCurrentTransaction(), operation);
}

void UniqueKeyTxnManager::commitTransaction(
    MergeTreeTransactionHolder & transaction, IUniqueKeyCommit & commit, const ContextPtr & context)
{
    const MergeTreeTransactionPtr txn = transaction.getTransaction();
    chassert(txn, "UNIQUE KEY commit requires the transaction the part was written under");

    std::optional<IUniqueKeyCommit::StagedWrite> staged;
    std::optional<MergeTreePartInfo> registered_holder;
    CSN csn = Tx::UnknownCSN;

    const std::string_view kind = commit.writeKind();
    const String partition_id = commit.partitionId();

    /// Declared outside the `try`, so the catch rolls back while the guard, if taken, is still held: the next writer
    /// stages only after.
    std::optional<PartitionWriteGuard> write_guard;
    scope_guard finalizer;

    try
    {
        commit.prepare();

        LOG_TRACE(log, "UNIQUE KEY {} (partition {}): waiting for the partition guard, tid {}",
            kind, partition_id, txn->tid);
        PartitionLock & partition_lock = partitionLock(partition_id);
        auto local_lock = commit.optimizeRepeatedPrepare()
            ? partition_lock.lock([&]
            {
                commit.prepare();
                FailPointInjection::pauseFailPoint(FailPoints::unique_key_insert_pause_before_partition_guard);
            })
            : partition_lock.lock();
        auto replicas_guard = partition_lock.lockReplicas(txn, context);
        write_guard.emplace(std::move(local_lock), std::move(replicas_guard));

        /// Before staging, it needs to see the latest state.
        /// TODO(unique-key): wait for the part's writer again once commit waits can be interrupted.
        throwIfUnresolvedPart(partition_id, kind);

        /// The rollback of a merge may have removed the merged part and not returned its sources yet.
        if (const auto unfinished = partition_lock.unfinished.lock(); unfinished && !unfinished->isFinalized())
            throw Exception(ErrorCodes::ABORTED,
                "UNIQUE KEY {} (partition {}): transaction {} is not finished yet; retry the query", kind, partition_id, unfinished->tid);

        staged = commit.stage(*write_guard);
        if (!staged)
        {
            LOG_DEBUG(log, "UNIQUE KEY {} (partition {}): staged nothing, rolling back tid {}",
                kind, partition_id, txn->tid);
            rollbackTransaction(txn);

            /// The rows this write lost to, or the block it repeats, may be committed but not visible yet.
            waitForCommittedPartsVisible(partition_id, context, write_guard);
            return;
        }

        LOG_TRACE(log, "UNIQUE KEY {} (partition {}): staged bitmaps for {} target(s), carried {}",
            kind, partition_id, staged->targets.size(), staged->carried.size());

        /// Must precede the commit, which moves the transaction to `CommittingCSN`: `addNewPart`
        /// rejects a transaction already there. The part is Active but not yet visible.
        const IMergeTreeDataPart & holder = commit.publish(*write_guard, txn, *staged);

        LOG_TRACE(log, "UNIQUE KEY {} (partition {}): published part {}, not yet visible",
            kind, partition_id, holder.name);

        if (staged->kills_own_rows)
            staged->targets.push_back(holder.info);

        /// Before the commit point, so the moment this part becomes visible its staged bitmaps
        /// are already discoverable from their targets.
        deleteBitmapStore().registerStagedBitmaps(holder.info, staged->targets);
        deleteBitmapStore().registerLinks(holder.info, staged->carried);
        registered_holder = holder.info;

        /// Commit point
        csn = TransactionManager::instance().commitTransaction(txn, /*throw_on_unknown_status=*/false, &finalizer);

        /// Still inside the guard: without it the next writer is refused, as this part has no csn yet.
        if (csn == Tx::CommittingCSN)
        {
            LOG_DEBUG(log, "UNIQUE KEY {} (partition {}): lost the commit reply, waiting for tid {} to resolve",
                kind, partition_id, txn->tid);
            csn = waitForLostCommitReply(txn, kind);
        }

        LOG_TRACE(log, "UNIQUE KEY {} (partition {}): committed part {} at csn {}",
            kind, partition_id, holder.name, csn);
    }
    catch (...)
    {
        LOG_DEBUG(log, "UNIQUE KEY {} (partition {}): threw, rolling back tid {}",
            kind, partition_id, txn->tid);
        rollbackTransaction(txn);

        /// The wait for a lost commit reply ended before the outcome was known.
        if (!txn->isFinalized())
            partitionLock(partition_id).unfinished = txn;

        if (registered_holder && txn && txn->getState() == MergeTreeTransaction::ROLLED_BACK)
            deleteBitmapStore().removeStagedBitmaps(*registered_holder, staged->allTargets());

        /// `abort` refused a key: the client must be able to read it, as above.
        if (getCurrentExceptionCode() == ErrorCodes::VIOLATED_CONSTRAINT)
            waitForCommittedPartsVisible(partition_id, context, write_guard);

        throw;
    }

    /// The guard goes first: the next writer needs this csn in memory only, and `finalizer` stores it.
    write_guard.reset();
    finalizer.reset();

    waitForCSNVisible(csn, partition_id, context);
}

void UniqueKeyTxnManager::throwIfUnresolvedPart(const String & partition_id, std::string_view kind) const
{
    const auto parts = data.getDataPartsVectorInPartitionForInternalUsage(MergeTreeData::DataPartState::Active, partition_id);

    /// Normally nothing is unresolved: every writer resolves inside the guard.
    const auto it = std::ranges::find_if(parts, [](const auto & part) { return part->version->getInfo().creation_csn == Tx::UnknownCSN; });
    if (it != parts.end())
        throw Exception(ErrorCodes::ABORTED,
            "UNIQUE KEY {} (partition {}): part {} has no creation csn yet; retry the query", kind, partition_id, (*it)->name);
}

void UniqueKeyTxnManager::waitForCSNVisible(CSN csn, const String & partition_id, const ContextPtr & context) const
{
    if (!TransactionManager::instance().waitForCSNLoaded(csn))
        return;

    /// The outcome of the write is known, so a cancelled query must not change it here.
    ThreadStatus::QueryCancellationBlocker cancellation_blocker;
    const UInt64 timeout_ms = context->getSettingsRef()[Setting::wait_changes_become_visible_timeout_ms];
    if (!TransactionManager::instance().waitForWatermark(csn, timeout_ms))
        LOG_WARNING(log, "UNIQUE KEY (partition {}): csn {} did not become visible on this replica within {} ms", partition_id, csn, timeout_ms);
}

void UniqueKeyTxnManager::waitForCommittedPartsVisible(
    const String & partition_id, const ContextPtr & context, std::optional<PartitionWriteGuard> & write_guard) const
{
    const auto parts = data.getDataPartsVectorInPartitionForInternalUsage(MergeTreeData::DataPartState::Active, partition_id);
    write_guard.reset();

    CSN newest = Tx::NonTransactionalCSN;
    for (const auto & part : parts)
    {
        const CSN csn = tryGetCreationCSN(*part);
        if (csn != Tx::UnknownCSN && csn != Tx::RolledBackCSN)
            newest = std::max(newest, csn);
    }

    waitForCSNVisible(newest, partition_id, context);
}

}
