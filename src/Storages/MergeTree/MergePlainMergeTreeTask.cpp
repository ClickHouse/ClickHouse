#include <Storages/MergeTree/MergePlainMergeTreeTask.h>
#include <Storages/MergeTree/StatisticsCache.h>
#include <Common/ThreadGroupSwitcher.h>

#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyTxn.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyTxnCommit.h>
#include <Storages/StorageMergeTree.h>
#include <Storages/MergeTree/MergeTreeDataMergerMutator.h>
#include <Interpreters/TransactionManager.h>
#include <Common/setThreadName.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadFuzzer.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/ThreadStatus.h>
#include <Interpreters/Context.h>


namespace DB
{

namespace FailPoints
{
    extern const char unique_key_merge_pause_before_commit[];
    extern const char mt_merge_task_pause_before_transaction_commit[];
}

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
}


MergePlainMergeTreeTask::MergePlainMergeTreeTask(
    StorageMergeTree & storage_,
    StorageMetadataPtr metadata_snapshot_,
    bool deduplicate_,
    Names deduplicate_by_columns_,
    bool cleanup_,
    MergeMutateSelectedEntryPtr merge_mutate_entry_,
    TableLockHolder table_lock_holder_,
    IExecutableTask::TaskResultCallback & task_result_callback_,
    ThreadGroupPtr query_thread_group_)
    : storage(storage_)
    , metadata_snapshot(std::move(metadata_snapshot_))
    , deduplicate(deduplicate_)
    , deduplicate_by_columns(std::move(deduplicate_by_columns_))
    , cleanup(cleanup_)
    , merge_mutate_entry(std::move(merge_mutate_entry_))
    , table_lock_holder(std::move(table_lock_holder_))
    , future_part(merge_mutate_entry->future_part)
    , task_result_callback(task_result_callback_)
{
    for (auto & item : future_part->parts)
        priority.value += item->getBytesOnDisk();

    task_context = createTaskContext();
    thread_group = ThreadGroup::createForMergeMutate(task_context, std::move(query_thread_group_));

    merge_list_entry = storage.getContext()->getMergeList().insert(
        storage.getStorageID(),
        future_part,
        task_context,
        thread_group);
    (*merge_list_entry)->setAssigned();
}

StorageID MergePlainMergeTreeTask::getStorageID() const
{
    return storage.getStorageID();
}

void MergePlainMergeTreeTask::setWaitingForPoolSlot(bool waiting) noexcept
{
    (*merge_list_entry)->setWaitingForPoolSlot(waiting);
}

void MergePlainMergeTreeTask::onCompleted()
{
    bool delay = state == State::SUCCESS;
    task_result_callback(delay);
}

bool MergePlainMergeTreeTask::executeStep()
{
    auto component_guard = Coordination::setCurrentComponent("MergePlainMergeTreeTask::executeStep");

    /// Make out memory tracker a parent of current thread memory tracker
    ThreadGroupSwitcher switcher(thread_group, ThreadName::MERGE_MUTATE, /*allow_existing_group*/ true);

    switch (state)
    {
        case State::NEED_PREPARE :
        {
            prepare();
            state = State::NEED_EXECUTE;
            return true;
        }
        case State::NEED_EXECUTE :
        {
            try
            {
                if (merge_task->execute())
                    return true;

                state = State::NEED_FINISH;
                return true;
            }
            catch (...)
            {
                tryLogCurrentException(__PRETTY_FUNCTION__, "Exception is in merge_task.");
                write_part_log(ExecutionStatus::fromCurrentException("", true));
                throw;
            }
        }
        case State::NEED_FINISH :
        {
            finish();

            state = State::SUCCESS;
            return false;
        }
        case State::SUCCESS:
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Task with state SUCCESS mustn't be executed again");
        }
    }
}


void MergePlainMergeTreeTask::prepare()
{
    stopwatch_ptr = std::make_unique<Stopwatch>();

    /// Use the leadership epoch sampled before the source parts were selected (not the current
    /// one: a foreground merge may reach `prepare` only after a leadership loss and reacquire).
    /// `finish` re-checks it before publishing, so such a merge is rejected rather than publishing
    /// a part whose source set and block range were chosen under the previous epoch.
    admission_epoch = merge_mutate_entry->leadership_epoch;

    /// Reads and commits under its own transaction, which replaces the one a background merge was selected under.
    if (metadata_snapshot->hasUniqueKey())
    {
        const MergeTreeTransactionPtr query_txn = txn_holder.getTransaction() ? nullptr : txn;
        txn_holder = beginUniqueKeyTransaction(query_txn, "OPTIMIZE");
        txn = txn_holder.getTransaction();
    }

    /// The merge has been listed in `system.merges` since it was assigned; its execution starts now.
    (*merge_list_entry)->onExecutionStart();

    storage.writePartLog(
        PartLogElement::MERGE_PARTS_START, {}, 0,
        future_part->name, new_part, future_part->parts, merge_list_entry.get(), {}, {}, {});

    write_part_log = [this] (const ExecutionStatus & execution_status)
    {
        auto profile_counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(thread_group->performance_counters.getPartiallyAtomicSnapshot());
        auto projections_duration_ms = merge_task ? merge_task->grabProjectionsMergeTime() : std::map<String, UInt64>{};
        storage.writePartLog(
            PartLogElement::MERGE_PARTS,
            execution_status,
            stopwatch_ptr->elapsed(),
            future_part->name,
            new_part,
            future_part->parts,
            merge_list_entry.get(),
            std::move(profile_counters_snapshot),
            {},
            projections_duration_ms);
    };

    merge_task = storage.merger_mutator.mergePartsToTemporaryPart(
        future_part,
        metadata_snapshot,
        merge_list_entry.get(),
        {} /* projection_merge_list_element */,
        table_lock_holder,
        time(nullptr),
        task_context,
        merge_mutate_entry->tagger->reserved_space,
        deduplicate,
        deduplicate_by_columns,
        cleanup,
        storage.merging_params,
        txn);
}


void MergePlainMergeTreeTask::finish()
{
    new_part = merge_task->takeResultPart();
    new_part->getDataPartStorage().commitTransaction();

    /// Under `leader_election`, enforce the writable-leader check BEFORE the rename inside
    /// `renameMergedTemporaryPart` publishes the covering part on shared storage. `transaction.commit`
    /// re-checks leadership, but by then the rename has already happened, so a node that lost
    /// leadership during the merge could leave a covering part a new leader then activates. Use the
    /// epoch captured when the merge was *selected* (not the current one): a merge that started
    /// under a previous lease and only reaches `finish` after a leadership loss+reacquire must be
    /// rejected, because its source parts and block range belong to the previous epoch.
    storage.assertWritableLeaderAtEpoch(admission_epoch);

    if (metadata_snapshot->hasUniqueKey())
    {
        /// `leader_election` is not allowed for UNIQUE KEY tables (see `StorageMergeTree`), so no publish fence is needed here.
        /// Holds open the window between the merge's snapshot and its commit, where a kill is a late one.
        FailPointInjection::pauseFailPoint(FailPoints::unique_key_merge_pause_before_commit);

        UniqueKeyTxnCommit::merge(
            storage,
            {.transaction = txn_holder,
            .source_parts = future_part->parts,
            .merged_part = new_part,
            .merge_task = merge_task.get(),
            .publish = [&](const MergeTreeTransactionPtr & commit_txn)
            {
                storage.publishUniqueKeyMerge(new_part, future_part->parts, commit_txn);
            }});
        /// Committed or rolled back already, so the commit below is the stock path's alone.
        txn_holder = {};
    }
    else
    {
        MergeTreeData::Transaction transaction(storage, txn.get());

        /// Also arm the publish fence: `transaction.commit` then re-checks the same epoch (a lease
        /// lost and reacquired between the rename and the commit would pass a plain leadership
        /// check). If the check fails, the merged part is not activated by this leadership epoch.
        /// It is not renamed back either: it holds the rows of its source parts, and a rename back
        /// that reaches the storage late could take it away from a leader that has adopted it and
        /// removed the sources. It stays published, and this node gives up the epoch, so that the
        /// next takeover loads it from the storage (see `Transaction::undoPublishedRenames`).
        if (storage.hasLeaderElection())
            transaction.setPublishFenceEpoch(admission_epoch);

        storage.merger_mutator.renameMergedTemporaryPart(new_part, future_part->parts, txn, transaction);
        transaction.commit();
    }

    ThreadFuzzer::maybeInjectSleep();
    ThreadFuzzer::maybeInjectMemoryLimitException();

    auto prewarm_caches = storage.getCachesToPrewarm(new_part->getBytesUncompressedOnDisk());

    if (prewarm_caches.mark_cache)
    {
        auto marks = merge_task->releaseCachedMarks();
        addMarksToCache(*new_part, marks, prewarm_caches.mark_cache.get());
    }

    if (prewarm_caches.index_mark_cache)
    {
        auto index_marks = merge_task->releaseCachedIndexMarks();
        addMarksToCache(*new_part, index_marks, prewarm_caches.index_mark_cache.get());
    }

    if (prewarm_caches.primary_index_cache)
    {
        /// Move index to cache and reset it here because we need
        /// a correct part name after rename for a key of cache entry.
        new_part->moveIndexToCache(*prewarm_caches.primary_index_cache);
    }

    if (prewarm_caches.statistics_cache)
        new_part->loadStatisticsToCache(*prewarm_caches.statistics_cache);

    write_part_log({});

    StorageMergeTree::incrementMergedPartsProfileEvent(new_part->getType());

    if (auto txn_ = txn_holder.getTransaction())
    {
        /// Explicitly commit the transaction if we own it (it's a background merge, not OPTIMIZE)
        FailPointInjection::pauseFailPoint(FailPoints::mt_merge_task_pause_before_transaction_commit);
        TransactionManager::instance().commitTransaction(txn_, /* throw_on_unknown_status */ false);
        ThreadFuzzer::maybeInjectSleep();
        ThreadFuzzer::maybeInjectMemoryLimitException();
    }

    /// While still under the merge's tracker, which its writer buffers were charged to; before `finalize`, as in `cancel`.
    merge_task.reset();

    merge_mutate_entry->finalize();
}

void MergePlainMergeTreeTask::cancel() noexcept
{
    auto component_guard = Coordination::setCurrentComponent("MergePlainMergeTreeTask::cancel");
    if (merge_task)
        merge_task->cancel();

    if (new_part)
        new_part->removeIfNeeded();

    /// We need to destroy task here because it holds RAII wrapper for
    /// temp directories which guards temporary dir from background removal which can
    /// conflict with the next scheduled merge because it will be possible after merge_mutate_entry->finalize()
    merge_task.reset();

    if (merge_mutate_entry)
        merge_mutate_entry->finalize();
}

ContextMutablePtr MergePlainMergeTreeTask::createTaskContext() const
{
    auto context = Context::createCopy(storage.getContext()->getBackgroundContext());
    context->makeQueryContextForMerge(*storage.getSettings());
    /// Called from the constructor, hence the qualified name.
    auto query_id = MergePlainMergeTreeTask::getQueryId();
    context->setCurrentQueryId(query_id);
    return context;
}

}
