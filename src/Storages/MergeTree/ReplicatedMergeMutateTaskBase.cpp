#include <Storages/MergeTree/ReplicatedMergeMutateTaskBase.h>

#include <Interpreters/Context.h>
#include <Storages/MergeTree/FutureMergedMutatedPart.h>
#include <Storages/MergeTree/MergeList.h>
#include <Storages/MergeTree/MergeTreeData.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/ReplicatedMergeTreeLogEntry.h>
#include <Storages/MergeTree/ReplicatedMergeTreeQueue.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/setThreadName.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ErrorCodes.h>
#include <Common/ThreadStatus.h>


namespace DB
{
namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool always_fetch_merged_part;
    extern const MergeTreeSettingsBool always_fetch_mutated_part;
    extern const MergeTreeSettingsBool fetch_merged_part_within_region_only;
    extern const MergeTreeSettingsUInt64 max_postpone_time_for_failed_mutations_ms;
    extern const MergeTreeSettingsUInt64 zero_copy_merge_mutation_min_parts_size_sleep_no_scale_before_lock;
    extern const MergeTreeSettingsUInt64 zero_copy_merge_mutation_min_parts_size_sleep_before_lock;
}

namespace ErrorCodes
{
    extern const int NO_REPLICA_HAS_PART;
    extern const int LOGICAL_ERROR;
    extern const int ABORTED;
    extern const int PART_IS_TEMPORARILY_LOCKED;
}

ReplicatedMergeMutateTaskBase::ReplicatedMergeMutateTaskBase(
    LoggerPtr log_,
    StorageReplicatedMergeTree & storage_,
    ReplicatedMergeTreeQueue::SelectedEntryPtr & selected_entry_,
    IExecutableTask::TaskResultCallback & task_result_callback_)
    : storage(storage_)
    , selected_entry(selected_entry_)
    , entry(*selected_entry->log_entry)
    , log(log_)
    /// This is needed to ask an asssignee to assign a new merge/mutate operation
    /// It takes bool argument and true means that current task is successfully executed.
    , task_result_callback(task_result_callback_)
    , rng(randomSeed())
{
    listAsWaitingForPoolSlot();
}

StorageID ReplicatedMergeMutateTaskBase::getStorageID() const
{
    return storage.getStorageID();
}

void ReplicatedMergeMutateTaskBase::listAsWaitingForPoolSlot()
{
    const bool is_mutation = entry.type == ReplicatedMergeTreeLogEntryData::MUTATE_PART;
    const auto storage_settings = storage.getSettings();

    /// Such a replica never executes the entry itself: it waits for another replica and fetches the result.
    if ((*storage_settings)[is_mutation ? MergeTreeSetting::always_fetch_mutated_part : MergeTreeSetting::always_fetch_merged_part])
        return;

    auto result_part_info = MergeTreePartInfo::fromPartName(entry.new_part_name, storage.format_version);

    MergeTreeData::DataPartsVector source_parts;
    source_parts.reserve(entry.source_parts.size());
    for (const String & source_part_name : entry.source_parts)
    {
        /// Without a source part the replica is going to fetch the result from another replica: there is no merge
        /// to list. An entry that names parts which its result does not cover is reported by `prepare`.
        auto source_part = storage.getActiveContainingPart(source_part_name);
        if (!source_part || source_part->name != source_part_name || !result_part_info.contains(source_part->info))
            return;
        source_parts.push_back(std::move(source_part));
    }

    if (source_parts.empty())
        return;

    auto future_part = std::make_shared<FutureMergedMutatedPart>();
    future_part->name = entry.new_part_name;
    future_part->part_info = result_part_info;
    future_part->parts = std::move(source_parts);
    future_part->merge_type = entry.merge_type;

    auto context = Context::createCopy(storage.getContext()->getBackgroundContext());
    if (is_mutation)
        context->makeQueryContextForMutate(*storage_settings);
    else
        context->makeQueryContextForMerge(*storage_settings);

    waiting_merge_list_entry = storage.getContext()->getMergeList().insert(storage.getStorageID(), future_part, context);
    (*waiting_merge_list_entry)->setAssigned();
}

void ReplicatedMergeMutateTaskBase::onCompleted()
{
    /// `common_assignee_trigger` treats the argument as "delay the next attempt": a successfully
    /// finished task does not have to be retried, and a failed one is paced by the queue's
    /// exponential backoff. A task that intentionally did nothing because it waits for another
    /// replica has no such pacing, so ask for a delay explicitly.
    bool delay_next_attempt = state == State::SUCCESS || postpone_next_attempt;
    task_result_callback(delay_next_attempt);
}


bool ReplicatedMergeMutateTaskBase::executeStep()
{
    std::exception_ptr saved_exception;

    bool need_to_save_exception = true;

    auto component_guard = Coordination::setCurrentComponent("ReplicatedMergeMutateTaskBase::executeStep");
    try
    {
        /// We don't have any backoff for failed entries
        /// we just count amount of tries for each of them.

        try
        {
            return executeImpl();
        }
        catch (const Exception & e)
        {
            if (e.code() == ErrorCodes::NO_REPLICA_HAS_PART)
            {
                /// If no one has the right part, probably not all replicas work; We will not write to log with Error level.
                LOG_INFO(log, getExceptionMessageAndPattern(e, /* with_stacktrace */ false));
                print_exception = false;
            }
            else if (e.code() == ErrorCodes::ABORTED)
            {
                /// Interrupted merge or downloading a part is not an error.
                LOG_INFO(log, getExceptionMessageAndPattern(e, /* with_stacktrace */ false));
                print_exception = false;
                need_to_save_exception = false;
            }
            else if (e.code() == ErrorCodes::PART_IS_TEMPORARILY_LOCKED)
            {
                /// Part cannot be added temporarily
                LOG_INFO(log, getExceptionMessageAndPattern(e, /* with_stacktrace */ false));
                print_exception = false;
                need_to_save_exception = false;
                storage.cleanup_thread.wakeup();
            }
            else
                tryLogCurrentException(log, __PRETTY_FUNCTION__);

            /// This exception will be written to the queue element, and it can be looked up using `system.replication_queue` table.
            /// The thread that performs this action will sleep a few seconds after the exception.
            /// See `queue.processEntry` function.
            throw;
        }
        catch (...)
        {
            tryLogCurrentException(log, __PRETTY_FUNCTION__);
            throw;
        }

    }
    catch (...)
    {
        saved_exception = std::current_exception();
    }

    if (need_to_save_exception && saved_exception)
    {
        std::lock_guard lock(storage.queue.state_mutex);

        auto & log_entry = selected_entry->log_entry;
        log_entry->updateLastExeption(saved_exception);

        if (log_entry->type == ReplicatedMergeTreeLogEntryData::MUTATE_PART)
        {
            /// Record the exception in the system.mutations table.
            Int64 result_data_version = MergeTreePartInfo::fromPartName(log_entry->new_part_name, storage.queue.format_version)
                .getDataVersion();
            auto source_part_info = MergeTreePartInfo::fromPartName(
                log_entry->source_parts.at(0), storage.queue.format_version);

            auto in_partition = storage.queue.mutations_by_partition.find(source_part_info.getPartitionId());
            if (in_partition != storage.queue.mutations_by_partition.end())
            {
                auto mutations_begin_it = in_partition->second.upper_bound(source_part_info.getDataVersion());
                auto mutations_end_it = in_partition->second.upper_bound(result_data_version);
                for (auto it = mutations_begin_it; it != mutations_end_it; ++it)
                {
                    auto & src_part = log_entry->source_parts.at(0);
                    ReplicatedMergeTreeQueue::MutationStatus & status = *it->second;
                    status.latest_failed_part = src_part;
                    status.latest_failed_part_info = source_part_info;
                    status.latest_fail_time = time(nullptr);
                    status.latest_fail_reason = getExceptionMessage(saved_exception, false);
                    status.latest_fail_error_code_name = ErrorCodes::getName(getExceptionErrorCode(saved_exception));
                }
            }
        }
    }

    if (saved_exception)
        std::rethrow_exception(saved_exception);

    return false;
}


bool ReplicatedMergeMutateTaskBase::executeImpl()
{
    if (!thread_group)
    {
        task_context = createTaskContext();
        thread_group = ThreadGroup::createForMergeMutate(task_context);
    }

    ThreadGroupSwitcher switcher(thread_group, ThreadName::MERGE_MUTATE, /*allow_existing_group*/ true);

    auto remove_processed_entry = [&] () -> bool
    {
        try
        {
            storage.queue.removeProcessedEntry(storage.getZooKeeper(), selected_entry->log_entry);
            state = State::SUCCESS;
        }
        catch (...)
        {
            tryLogCurrentException(__PRETTY_FUNCTION__);
        }

        return false;
    };


    auto execute_fetch = [&] (bool need_to_check_missing_part, bool fetch_within_region_only) -> bool
    {
        try
        {
            if (storage.executeFetch(entry, need_to_check_missing_part, fetch_within_region_only))
                return remove_processed_entry();
        }
        catch (...)
        {
            part_log_writer(ExecutionStatus::fromCurrentException("", true));
            throw;
        }

        return false;
    };


    switch (state)
    {
        case State::NEED_PREPARE :
        {
            {
                auto res = checkExistingPart();
                /// Depending on condition there is no need to execute a merge
                if (res == CheckExistingPartResult::PART_EXISTS)
                    return remove_processed_entry();

                /// The entry waits for the part check thread instead of producing a part that is
                /// already there. No exception is thrown, so the queue cannot apply its exponential
                /// backoff - ask the background assignee to postpone the next attempt instead.
                if (res == CheckExistingPartResult::PART_MISSING_IN_ZOOKEEPER)
                {
                    postpone_next_attempt = true;
                    return false;
                }
            }

            auto prepare_result = prepare();

            /// From now on the entry is listed in `system.merges` by the element that `prepare` has created,
            /// or not listed, if the replica fetches the result from another replica.
            waiting_merge_list_entry.reset();

            part_log_writer = prepare_result.part_log_writer;
            postpone_next_attempt = prepare_result.postpone_next_attempt;

            /// Avoid rescheduling, execute fetch here, in the same thread.
            if (!prepare_result.prepared_successfully)
                return execute_fetch(prepare_result.need_to_check_missing_part_in_fetch, (*storage.getSettings())[MergeTreeSetting::fetch_merged_part_within_region_only]);

            state = State::NEED_EXECUTE_INNER_MERGE;
            return true;
        }
        case State::NEED_EXECUTE_INNER_MERGE :
        {
            try
            {
                if (!executeInnerTask())
                {
                    state = State::NEED_FINALIZE;
                    return true;
                }
            }
            catch (...)
            {
                part_log_writer(ExecutionStatus::fromCurrentException("", true));
                throw;
            }

            return true;
        }
        case State::NEED_FINALIZE :
        {
            if (!finalize(part_log_writer))
                return execute_fetch(/* need_to_check_missing = */true, false);

            return remove_processed_entry();
        }
        case State::SUCCESS :
        {
            throw Exception(ErrorCodes::LOGICAL_ERROR, "Do not call execute on previously succeeded task");
        }
    }
    return false;
}


ReplicatedMergeMutateTaskBase::CheckExistingPartResult ReplicatedMergeMutateTaskBase::checkExistingPart()
{
    /// If we already have this part or a part covering it, we do not need to do anything.
    /// The part may be still in the PreActive -> Active transition so we first search
    /// among PreActive parts to definitely find the desired part if it exists.
    MergeTreeData::DataPartPtr existing_part = storage.getPartIfExists(entry.new_part_name, {MergeTreeDataPartState::PreActive});

    if (!existing_part)
        existing_part = storage.getActiveContainingPart(entry.new_part_name);

    if (!existing_part)
        return CheckExistingPartResult::OK;

    /// Even if the part is local, it (in exceptional cases) may not be in ZooKeeper. Let's check that it is there.
    if (storage.getZooKeeper()->exists(zkutil::joinZooKeeperPath(storage.replica_path, "parts", existing_part->name)))
    {
        LOG_DEBUG(log, "Skipping action for part {} because part {} already exists.", entry.new_part_name, existing_part->name);

        /// We will exit from all the execution process
        return CheckExistingPartResult::PART_EXISTS;
    }

    /** The part is in the working set but has no node in ZooKeeper, a state crash recovery can leave
      * behind. Executing the entry cannot get out of it: whichever way it produces the part - a merge
      * or a mutation of the local source parts, or a fetch from a peer when `prepare` declines the
      * local execution - `renameTempPartAndReplaceImpl` throws `DUPLICATE_DATA_PART` for the part
      * that is already there, and nothing in the retry path reconciles the two, so the entry is
      * retried forever. The part check thread is what reconciles it: it adds the missing node when
      * the local part is intact, and detaches the part when it is not, after which this entry is
      * either skipped above or has nothing in its way. The same handling is in
      * `StorageReplicatedMergeTree::executeLogEntry` for `GET_PART` and `ATTACH_PART`, which never
      * reach this task.
      */
    storage.enqueuePartForCheck(existing_part->name);

    LOG_INFO(
        log,
        "Part {} exists locally but has no node in ZooKeeper. Enqueued it for check; the log entry {} for part {} will be retried.",
        existing_part->name,
        entry.znode_name,
        entry.new_part_name);

    return CheckExistingPartResult::PART_MISSING_IN_ZOOKEEPER;
}


void ReplicatedMergeMutateTaskBase::maybeSleepBeforeZeroCopyLock(uint64_t estimated_space_for_result)
{
    const auto storage_settings_ptr = storage.getSettings();
    uint64_t min_parts_size_sleep_no_scale = (*storage_settings_ptr)[MergeTreeSetting::zero_copy_merge_mutation_min_parts_size_sleep_no_scale_before_lock].value;
    uint64_t min_parts_size_sleep_log_scale = (*storage_settings_ptr)[MergeTreeSetting::zero_copy_merge_mutation_min_parts_size_sleep_before_lock].value;
    uint64_t min_parts_size_sleep = 0;
    bool log_scale = false;
    String task_for_log = (entry.type == ReplicatedMergeTreeLogEntryData::MERGE_PARTS) ? "merge" : "mutation";

    if (min_parts_size_sleep_no_scale != 0 && estimated_space_for_result >= min_parts_size_sleep_no_scale)
        min_parts_size_sleep = min_parts_size_sleep_no_scale;

    if (min_parts_size_sleep_log_scale != 0 && estimated_space_for_result >= min_parts_size_sleep_log_scale)
    {
        min_parts_size_sleep = min_parts_size_sleep_log_scale;
        log_scale = true;
    }

    if (min_parts_size_sleep != 0)
    {
        /// In zero copy replication only one replica execute merge/mutation, others just download merged parts metadata.
        /// Here we are trying to mitigate the skew of merges execution because of faster/slower replicas.
        /// Replicas can be slow because of different reasons like bigger latency for ZooKeeper or just slight step behind because of bigger queue.
        /// In this case faster replica can pick up all merges execution, especially large merges while other replicas can just idle. And even in this case
        /// the fast replica is not overloaded because amount of executing merges doesn't affect the ability to acquire locks for new merges.
        ///
        /// So here we trying to solve it with the simplest solution -- sleep random time up to 500ms if there's no scale.
        /// If log scale is used, then we will sleep depending on the part size. E.g. up to 500ms for 1GB part and up to 7 seconds for 300GB part.
        /// It can sound too much, but we are trying to acquire these locks in background tasks which can be scheduled each 5 seconds or so.
        /// Using no scale helps in a situation when we have a lot of merges small in size (e.g. 256KB), and we still want to balance the merges load by adding some sleep.
        /// But at the same time we don't want to ruin really big parts merges by introducing long sleeps.
        uint64_t right_border_to_sleep_ms = 500;

        if (log_scale)
        {
            double start_to_sleep_seconds = static_cast<double>(std::logf(static_cast<float>(min_parts_size_sleep)));
            right_border_to_sleep_ms = static_cast<uint64_t>((std::log(estimated_space_for_result) - start_to_sleep_seconds + 0.5) * 1000);
        }

        uint64_t time_to_sleep_milliseconds = std::min<uint64_t>(10000UL, std::uniform_int_distribution<uint64_t>(1, 1 + right_border_to_sleep_ms)(rng));

        LOG_INFO(log, "Size of {} is {} bytes (it's more than sleep threshold {} for {} scale) so will intentionally sleep for {} ms to allow other replicas to take this big {}",
            task_for_log, estimated_space_for_result, min_parts_size_sleep, (log_scale ? "log" : "no"), time_to_sleep_milliseconds, task_for_log);

        std::this_thread::sleep_for(std::chrono::milliseconds(time_to_sleep_milliseconds));
    }
}


}
