#include <cstddef>
#include <Storages/MergeTree/MutatePlainMergeTreeTask.h>

#include <Storages/StorageMergeTree.h>
#include <Storages/MergeTree/MergedPartOffsets.h>
#include <Storages/MergeTree/UniqueKey/DeleteBitmapSnapshot.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyTxn.h>
#include <Storages/MergeTree/UniqueKey/UniqueKeyTxnCommit.h>
#include <Interpreters/TransactionManager.h>
#include <Interpreters/Context.h>
#include <Interpreters/PreparedSets.h>
#include <Common/ErrorCodes.h>
#include <Common/FailPoint.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/setThreadName.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Core/Settings.h>

namespace DB
{
namespace Setting
{
    extern const SettingsBool enable_sharing_sets_for_mutations;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int LOGICAL_ERROR;
}

namespace FailPoints
{
    extern const char mt_mutate_task_pause_before_rename_part[];
    extern const char unique_key_merge_pause_before_commit[];
}


MutatePlainMergeTreeTask::MutatePlainMergeTreeTask(
    StorageMergeTree & storage_,
    StorageMetadataPtr metadata_snapshot_,
    MergeMutateSelectedEntryPtr merge_mutate_entry_,
    TableLockHolder table_lock_holder_,
    IExecutableTask::TaskResultCallback & task_result_callback_)
    : storage(storage_)
    , metadata_snapshot(std::move(metadata_snapshot_))
    , merge_mutate_entry(std::move(merge_mutate_entry_))
    , table_lock_holder(std::move(table_lock_holder_))
    , future_part(merge_mutate_entry->future_part)
    , task_result_callback(task_result_callback_)
{
    for (auto & part : future_part->parts)
        priority.value += part->getBytesOnDisk();

    task_context = createTaskContext();
    thread_group = ThreadGroup::createForMergeMutate(task_context);

    merge_list_entry = storage.getContext()->getMergeList().insert(
        storage.getStorageID(),
        future_part,
        task_context,
        thread_group);
    (*merge_list_entry)->setAssigned();

    /// `KILL MUTATION` cancels only the entries already in the merge list, and this task took its commands when it
    /// was selected. Check after the insert: a kill that comes later finds the entry.
    if (!storage.areMutationsRegistered(merge_mutate_entry->mutation_ids))
        (*merge_list_entry)->is_cancelled = true;
}

StorageID MutatePlainMergeTreeTask::getStorageID() const
{
    return storage.getStorageID();
}

void MutatePlainMergeTreeTask::setWaitingForPoolSlot(bool waiting) noexcept
{
    (*merge_list_entry)->setWaitingForPoolSlot(waiting);
}

void MutatePlainMergeTreeTask::onCompleted()
{
    bool delay = state == State::SUCCESS;
    task_result_callback(delay);
}

void MutatePlainMergeTreeTask::prepare()
{
    /// The mutation has been listed in `system.merges` since it was assigned; its execution starts now.
    (*merge_list_entry)->onExecutionStart();

    stopwatch = std::make_unique<Stopwatch>();

    const auto & mutation_ids = merge_mutate_entry->mutation_ids;
    chassert(!mutation_ids.empty());

    storage.writePartLog(
        PartLogElement::MUTATE_PART_START, {}, 0,
        future_part->name, new_part, future_part->parts, merge_list_entry.get(), {}, mutation_ids, {});

    write_part_log = [this, mutation_ids] (const ExecutionStatus & execution_status)
    {
        auto profile_counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(thread_group->performance_counters.getPartiallyAtomicSnapshot());
        storage.writePartLog(
            PartLogElement::MUTATE_PART,
            execution_status,
            stopwatch->elapsed(),
            future_part->name,
            new_part,
            future_part->parts,
            merge_list_entry.get(),
            std::move(profile_counters_snapshot),
            mutation_ids, {});
    };

    if (task_context->getSettingsRef()[Setting::enable_sharing_sets_for_mutations])
    {
        /// If we have a prepared sets cache for this mutations, we will use it.
        /// The task gets a cache of its own on top of it, so that it never waits for a set that it builds itself.
        auto mutation_id = future_part->part_info.mutation;
        auto prepared_sets_cache_for_mutation = storage.getPreparedSetsCache(mutation_id);
        task_context->setPreparedSetsCache(std::make_shared<PreparedSetsCache>(prepared_sets_cache_for_mutation));
    }

    if (metadata_snapshot->hasUniqueKey())
        uk_txn = beginUniqueKeyTransaction(merge_mutate_entry->txn, "MUTATE", future_part->parts);

    /// The part's creation tid must be the committing transaction's.
    mutate_task = storage.merger_mutator.mutatePartToTemporaryPart(
            future_part, metadata_snapshot, merge_mutate_entry->commands, merge_list_entry.get(),
            time(nullptr), task_context,
            uk_txn.getTransaction() ? uk_txn.getTransaction() : merge_mutate_entry->txn,
            merge_mutate_entry->tagger->reserved_space, table_lock_holder);
}

void MutatePlainMergeTreeTask::finish()
{
    if (merge_mutate_entry)
        merge_mutate_entry->finalize();
}

bool MutatePlainMergeTreeTask::executeStep()
{
    auto component_guard = Coordination::setCurrentComponent("MutatePlainMergeTreeTask::executeStep");

    /// Make out memory tracker a parent of current thread memory tracker
    ThreadGroupSwitcher switcher(thread_group, ThreadName::MERGE_MUTATE, /*allow_existing_group*/ true);

    switch (state)
    {
        case State::NEED_PREPARE:
        {
            prepare();
            state = State::NEED_EXECUTE;
            return true;
        }
        case State::NEED_EXECUTE:
        {
            try
            {
                if (mutate_task->execute())
                    return true;

                new_part = mutate_task->takeResultPart();

                /// A `KILL MUTATION` can land after `mutate_task->execute()` returned (it only
                /// re-checks cancellation before handing the part over) but before this part is
                /// renamed into place. Do not publish the result of a mutation that was killed in
                /// that window: the thrown exception reports the mutation as failed and the executor
                /// calls `cancel()`, which removes the temporary part.
                if ((*merge_list_entry)->is_cancelled)
                    throw Exception(ErrorCodes::ABORTED, "Cancelled mutating parts");
                auto & data_part_storage = new_part->getDataPartStorage();
#if CLICKHOUSE_CLOUD
                data_part_storage.setPreferredFileOrder(new_part->getPreferredFileOrder());
#endif
                if (data_part_storage.hasActiveTransaction())
                    data_part_storage.commitTransaction();

                FailPointInjection::pauseFailPoint(FailPoints::mt_mutate_task_pause_before_rename_part);

                /// Before `mutation_wait_mutex`, so nothing waits on the pause.
                if (uk_txn.getTransaction())
                    FailPointInjection::pauseFailPoint(FailPoints::unique_key_merge_pause_before_commit);

                /// Taken before the commit: it allocates, and an exception after the commit would report a committed part as failed.
                const auto affected_rows = mutate_task->getAffectedRows();

                /// `waitForMutation` considers the mutation done as soon as the mutated part is visible,
                /// and it re-checks on any wakeup (a timeout or an unrelated notification), not only on
                /// `updateMutationEntriesErrors`. Hold `mutation_wait_mutex` (which the waiter holds while
                /// checking) from the commit until the part log entry is queued, otherwise a synchronous
                /// mutation (`mutations_sync`) may return to the client between the two, and a subsequent
                /// `SYSTEM FLUSH LOGS` misses the `MutatePart` row.
                std::unique_lock mutation_wait_lock(storage.mutation_wait_mutex);

                if (uk_txn.getTransaction())
                {
                    /// Rows stay in place: read below every version, each source kill is a late kill at the same offset,
                    /// so the row mapping is the identity.
                    const DeleteBitmapSnapshot nothing_dead(storage.uniqueKeyTxnManager().deleteBitmapStore(), Tx::UnknownCSN);
                    MergedPartOffsets rows_in_place(1);
                    const UInt64 source_rows = future_part->parts.front()->rows_count;
                    if (new_part->rows_count != source_rows)
                        throw Exception(ErrorCodes::LOGICAL_ERROR,
                            "UNIQUE KEY mutation: mutated part {} has {} rows, its source part {} had {}",
                            new_part->name, new_part->rows_count, future_part->parts.front()->name, source_rows);
                    const std::vector<UInt64> source_part_index(std::min<UInt64>(source_rows, 65536), 0);
                    for (UInt64 mapped = 0; mapped < source_rows; mapped += source_part_index.size())
                    {
                        const size_t batch = std::min<UInt64>(source_part_index.size(), source_rows - mapped);
                        rows_in_place.insert(source_part_index.data(), source_part_index.data() + batch);
                    }
                    rows_in_place.flush();

                    UniqueKeyTxnCommit::merge(
                        storage,
                        {.transaction = uk_txn,
                        .source_parts = future_part->parts,
                        .merged_part = new_part,
                        .read_snapshot = nothing_dead,
                        .merged_part_offsets = rows_in_place});
                }
                else
                {
                    MergeTreeData::Transaction transaction(storage, merge_mutate_entry->txn.get());

                    /// Hold data_parts_lock across both renameTempPartAndReplace and commit to prevent
                    /// a race with REPLACE PARTITION. Without this, there is a window where the mutation
                    /// result is PreActive (not yet committed): REPLACE PARTITION's
                    /// removePartsInRangeFromWorkingSet only removes Active parts and misses the PreActive
                    /// mutation result. After REPLACE releases the lock, the mutation's commit promotes
                    /// the PreActive part to Active, "resurrecting" old data.
                    auto lock = storage.lockParts();
                    /// Re-check under the parts lock, immediately before the rename: a `KILL MUTATION`
                    /// that lands between the earlier check above and here must not publish the part
                    /// either. The `renameTempPartAndReplaceUnlocked` that follows is the publication
                    /// point for the non-replicated path, so the check has to sit right next to it.
                    /// Throwing here is safe: the `transaction` object's destructor rolls back the
                    /// operation if it has not committed when the exception unwinds.
                    if ((*merge_list_entry)->is_cancelled)
                        throw Exception(ErrorCodes::ABORTED, "Cancelled mutating parts");

                    storage.renameTempPartAndReplaceUnlocked(new_part, transaction, lock, /*rename_in_transaction=*/ false);

                    /// Keep the pre-rename re-check above and pass the same cancellation check into
                    /// `transaction.commit(lock)`: a `KILL MUTATION` that lands between the pre-rename
                    /// check and the Active promotion inside `commit` must not publish the part. The
                    /// check runs inside the commit path, under the parts lock, early and again at
                    /// the publication handoff immediately before covered parts are irreversibly
                    /// removed and the part is promoted to Active. Throwing is safe: the part is
                    /// already PreActive inside `transaction`; the non-empty destructor calls
                    /// `rollback()`, which sets the part to Outdated and removes it from the working
                    /// set. The exception propagates to `cancel()`, which removes the files on disk.
                    transaction.commit(lock, /*is_refresh=*/ false, [&]
                    {
                        if ((*merge_list_entry)->is_cancelled)
                            throw Exception(ErrorCodes::ABORTED, "Cancelled mutating parts");
                    });
                }

                mutate_task->updateProfileEvents();

                /// Add the rows affected by each mutation command in this part to the mutation entries.
                storage.addAffectedRowsToMutationEntries(affected_rows);

                /// Write the part log entry before reporting the mutation as done, otherwise a
                /// synchronous mutation (mutations_sync) may return to the client before the
                /// MutatePart row is queued, so a subsequent SYSTEM FLUSH LOGS misses it.
                write_part_log({});

                /// `updateMutationEntriesErrors` locks `mutation_wait_mutex` itself to notify the waiters.
                mutation_wait_lock.unlock();

                storage.updateMutationEntriesErrors(future_part, true, "", "");

                state = State::NEED_FINISH;
                return true;
            }
            catch (...)
            {
                if (merge_mutate_entry->txn)
                    merge_mutate_entry->txn->onException();
                PreformattedMessage exception_message = getCurrentExceptionMessageAndPattern(/* with_stacktrace */ false);
                LOG_ERROR(getLogger("MutatePlainMergeTreeTask"), exception_message);
                String error_code_name(ErrorCodes::getName(getCurrentExceptionCode()));
                mutate_task->updateProfileEvents();

                /// Same ordering as the success path: queue the failed part log entry before
                /// publishing the mutation error, otherwise a synchronous mutation (mutations_sync)
                /// may return to the client (it also unblocks on the failure reason) before the
                /// MutatePart row is queued, so a subsequent SYSTEM FLUSH LOGS misses it.
                write_part_log(ExecutionStatus::fromCurrentException("", true));

                /// If `KILL MUTATION` removed one of the mutations, the others are retried without it: this is not their failure.
                if (storage.areMutationsRegistered(merge_mutate_entry->mutation_ids))
                    storage.updateMutationEntriesErrors(future_part, false, exception_message.text, error_code_name);
                tryLogCurrentException(__PRETTY_FUNCTION__);
                throw;
            }
        }
        case State::NEED_FINISH:
        {
            // Nothing to do
            finish();
            state = State::SUCCESS;
            return false;
        }
        case State::SUCCESS:
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Task with state SUCCESS mustn't be executed again");
        }
    }

    return false;
}

void MutatePlainMergeTreeTask::cancel() noexcept
{
    auto component_guard = Coordination::setCurrentComponent("MutatePlainMergeTreeTask::cancel");
    if (mutate_task)
        mutate_task->cancel();

    if (new_part)
        new_part->removeIfNeeded();

    /// We need to destroy task here because it holds RAII wrapper for
    /// temp directories which guards temporary dir from background removal which can
    /// conflict with the next scheduled merge because it will be possible after merge_mutate_entry->finalize()
    mutate_task.reset();

    if (merge_mutate_entry)
        merge_mutate_entry->finalize();
}


ContextMutablePtr MutatePlainMergeTreeTask::createTaskContext() const
{
    auto context = Context::createCopy(storage.getContext()->getBackgroundContext());
    context->makeQueryContextForMutate(*storage.getSettings());
    /// Called from the constructor, hence the qualified name.
    auto queryId = MutatePlainMergeTreeTask::getQueryId();
    context->setCurrentQueryId(queryId);
    return context;
}

}
