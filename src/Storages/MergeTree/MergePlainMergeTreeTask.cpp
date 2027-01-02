#include <Storages/MergeTree/MergePlainMergeTreeTask.h>
#include <Storages/MergeTree/StatisticsCache.h>
#include <Common/ThreadGroupSwitcher.h>

#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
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
    extern const char plain_merge_task_pause_before_prepare[];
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

    /// Test hook: hold a selected merge here, between selection and execution, so tests can
    /// deterministically let a TTL boundary pass in that window.
    FailPointInjection::pauseFailPoint(FailPoints::plain_merge_task_pause_before_prepare);

    /// Re-price the memory reservation against the LIVE state just before the merge constructs its writers.
    /// The context, the MergeTree settings and time_of_merge are pinned at selection time (see below), but two
    /// inputs of the estimate cannot be:
    ///  - the pending mutations: MergeTask builds its own mutations snapshot from the live
    ///    current_mutations_by_version when it starts, so an ALTER / RENAME COLUMN registered while the merge
    ///    waits in the background queue is applied on the fly by the merge, and a reservation priced against
    ///    the selection-time snapshot would miss its conversions. The snapshot below is taken with the same
    ///    parameters MergeTask uses, and MergeTask is handed this very snapshot, so a mutation registered
    ///    after this point is not applied by the merge without being priced;
    ///  - the destination disk's request settings: WriteBufferFromS3 / WriteBufferFromAzureBlobStorage read
    ///    them from the disk's object storage when they are constructed, and a config reload (applyNewSettings)
    ///    that raises *_strict_upload_part_size / *_max_upload_part_size / *_max_inflight_parts_for_one_file
    ///    while the merge waits would let the writers outgrow a reservation priced with the old values.
    /// The replicated path prices its reservation at task start for the same reason
    /// (MergeFromLogEntryTask::prepare); reserve unconditionally, like it does - the merge is committed to
    /// run, and the refreshed reservation still throttles selection of further merges. A change between this
    /// point and a writer's construction mid-merge is the irreducible remainder, covered by the reactive
    /// background_memory_tracker.
    const DiskPtr output_disk = merge_mutate_entry->tagger->reserved_space->getDisk();
    MergeTreeData::MutationsSnapshotPtr mutations_snapshot;
    {
        const auto parts_info = MergeTreeData::getPartsSnapshotInfo(future_part->parts);
        Int64 min_patch_metadata_version = std::numeric_limits<Int64>::max();
        for (const auto & patch : future_part->patch_parts)
            min_patch_metadata_version = std::min<Int64>(min_patch_metadata_version, patch->getMetadataVersion());
        const MergeTreeData::IMutationsSnapshot::Params mutations_params
        {
            .metadata_version = metadata_snapshot->getMetadataVersion(),
            .min_part_metadata_version = parts_info.min_metadata_version,
            .min_patch_metadata_version = min_patch_metadata_version,
            .min_part_data_versions = nullptr,
            .max_mutation_versions = nullptr,
            .need_data_mutations = false,
            .need_alter_mutations = !future_part->patch_parts.empty(),
            .need_patch_parts = false,
            .has_lightweight_delete_parts = parts_info.has_lightweight_delete_parts,
        };
        mutations_snapshot = storage.getMutationsSnapshot(mutations_params);
        /// `replace` swaps the selection-time reservation for the refreshed one in a single critical
        /// section; a fresh `reserve` moved over the old value would transiently expose `old + new`
        /// to concurrent selectors and spuriously reject merges that fit.
        merge_mutate_entry->tagger->memory_reservation = MergeMemoryReservation::replace(
            std::move(merge_mutate_entry->tagger->memory_reservation),
            CompactionStatistics::estimateNeededMemoryForMerge(
                *future_part,
                metadata_snapshot,
                merge_mutate_entry->merge_context,
                *merge_mutate_entry->data_settings,
                mutations_snapshot,
                merge_mutate_entry->time_of_merge,
                /*output_on_remote_disk=*/ output_disk->isRemote(),
                {CompactionStatistics::getDiskWriteBufferMemory(output_disk, merge_mutate_entry->merge_context->getWriteSettings())},
                deduplicate,
                cleanup));
    }

    /// The merge runs with the timestamp it was SELECTED at, not with a fresh one: its up-front memory
    /// reservation priced the TTL trigger of merge_may_reduce_rows against that clock
    /// (CompactionStatistics::estimateNeededMemoryForMerge), and a merge that waits in the background
    /// queue while a TTL boundary passes must not execute as a row-reducing TTL merge that the
    /// reservation priced as an ordinary one. The replicated path pins the clock the same way, via
    /// entry.create_time (see MergeFromLogEntryTask); rows whose TTL expires while the merge is queued
    /// are removed by a later TTL merge.
    /// ... and with the MergeTree settings snapshot taken at selection time, for the same reason: the
    /// reservation priced the merge's writer decisions against those settings, so a concurrent
    /// ALTER ... MODIFY SETTING must not change them while the merge waits in the queue.
    merge_task = storage.merger_mutator.mergePartsToTemporaryPart(
        future_part,
        metadata_snapshot,
        merge_mutate_entry->data_settings,
        merge_list_entry.get(),
        {} /* projection_merge_list_element */,
        table_lock_holder,
        merge_mutate_entry->time_of_merge,
        task_context,
        merge_mutate_entry->tagger->reserved_space,
        deduplicate,
        deduplicate_by_columns,
        cleanup,
        storage.merging_params,
        txn,
        mutations_snapshot);
}


void MergePlainMergeTreeTask::finish()
{
    new_part = merge_task->takeResultPart();
    new_part->getDataPartStorage().commitTransaction();

    /// Under `leader_election`, enforce the writable-leader check BEFORE the rename inside
    /// `renameMergedTemporaryPart` publishes the covering part on shared storage. `transaction.commit`
    /// re-checks the lease, but by then the rename has already happened, so a node that lost
    /// leadership during the merge could leave a covering part a new leader then activates.
    if (storage.hasLeaderElection())
        storage.assertNotReadonly();

    if (metadata_snapshot->hasUniqueKey())
    {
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
    /// The merge runs under the context created at SELECTION time (StorageMergeTree::selectPartsToMerge),
    /// not under a freshly built one: the up-front memory reservation was estimated against that exact
    /// context, and MergeTask snapshots its reader/writer settings from the context it is given. Building
    /// a fresh copy of the background context here would let a merge that waited in the background queue
    /// pick up a different background_profile / read buffer sizes / max_compress_block_size than the
    /// reservation was priced with. The replicated path pins the context the same way, by estimating and
    /// merging with the same task_context in MergeFromLogEntryTask.
    auto context = merge_mutate_entry->merge_context;
    /// Called from the constructor, hence the qualified name.
    context->setCurrentQueryId(MergePlainMergeTreeTask::getQueryId());
    return context;
}

}
