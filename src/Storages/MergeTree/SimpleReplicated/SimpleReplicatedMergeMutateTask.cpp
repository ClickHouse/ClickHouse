#include <Storages/MergeTree/SimpleReplicated/SimpleReplicatedMergeMutateTask.h>

#include <Core/BackgroundSchedulePool.h>
#include <Interpreters/Context.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/MergeTree/MergeTreeMarksLoader.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Common/ErrorCodes.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadGroupSwitcher.h>
#include <Common/ThreadStatus.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/setThreadName.h>


namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
}

namespace ErrorCodes
{
    extern const int ABORTED;
    extern const int BAD_DATA_PART_NAME;
    extern const int CHECKSUM_DOESNT_MATCH;
    extern const int LOGICAL_ERROR;
    extern const int PART_IS_TEMPORARILY_LOCKED;
}

SimpleReplicatedMergeMutateTask::SimpleReplicatedMergeMutateTask(
    StorageSimpleReplicatedMergeTree & storage_,
    StorageSimpleReplicatedMergeTree::PartTask && task_,
    IExecutableTask::TaskResultCallback & task_result_callback_)
    : storage(storage_)
    , task(std::move(task_))
    , task_result_callback(task_result_callback_)
    , log(getLogger(storage.getStorageID().getNameForLogs() + " (SimpleReplicatedMergeMutateTask)"))
{
    for (const auto & part : task.source_parts)
        priority.value += part->getBytesOnDisk();
}

StorageID SimpleReplicatedMergeMutateTask::getStorageID() const
{
    return storage.getStorageID();
}

void SimpleReplicatedMergeMutateTask::onCompleted()
{
    auto component_guard = Coordination::setCurrentComponent("SimpleReplicatedMergeMutateTask::onCompleted");
    /// The argument means "delay the next attempt": nothing has to be repeated right now after a success,
    /// and the attempts after a failure are postponed by the storage.
    task_result_callback(state != State::SUCCESS);
}

ContextMutablePtr SimpleReplicatedMergeMutateTask::createTaskContext() const
{
    auto context = Context::createCopy(storage.getContext()->getBackgroundContext());
    if (isMerge())
        context->makeQueryContextForMerge(*storage.getSettings());
    else
        context->makeQueryContextForMutate(*storage.getSettings());
    context->setCurrentQueryId(getQueryId());
    return context;
}

void SimpleReplicatedMergeMutateTask::writePartLog(const ExecutionStatus & execution_status)
{
    auto profile_counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(thread_group->performance_counters.getPartiallyAtomicSnapshot());
    auto projections_duration_ms = merge_task ? merge_task->grabProjectionsMergeTime() : std::map<String, UInt64>{};

    storage.writePartLog(
        isMerge() ? PartLogElement::MERGE_PARTS : PartLogElement::MUTATE_PART,
        execution_status,
        stopwatch ? stopwatch->elapsed() : 0,
        task.part_name,
        new_part,
        task.source_parts,
        merge_list_entry.get(),
        std::move(profile_counters_snapshot),
        mutation_ids,
        projections_duration_ms);
}

bool SimpleReplicatedMergeMutateTask::executeStep()
{
    auto component_guard = Coordination::setCurrentComponent("SimpleReplicatedMergeMutateTask::executeStep");
    try
    {
        return executeImpl();
    }
    catch (...)
    {
        const int code = getCurrentExceptionCode();
        const String message = getCurrentExceptionMessage(false);

        /// An interrupted merge is not an error.
        if (code == ErrorCodes::ABORTED || code == ErrorCodes::PART_IS_TEMPORARILY_LOCKED)
            LOG_INFO(log, "Cannot produce part {}: {}", task.part_name, message);
        else if (code == ErrorCodes::CHECKSUM_DOESNT_MATCH)
            LOG_WARNING(log, "The result of producing part {} differs from the result of another replica, the part will be fetched: {}", task.part_name, message);
        else
            tryLogCurrentException(log, fmt::format("Cannot produce part {}", task.part_name));

        if (thread_group)
        {
            try
            {
                writePartLog(ExecutionStatus::fromCurrentException("", true));
            }
            catch (...)
            {
                tryLogCurrentException(log);
            }
        }

        /// If the result differs from the result of another replica, the part will be fetched: it is not a failure of the mutation.
        /// It happens, for example, if a mutation was killed and the replicas have applied different sets of mutations to the part.
        /// An interruption is not a failure of the mutation either: the next attempt may succeed.
        if (!isMerge() && code != ErrorCodes::ABORTED && code != ErrorCodes::PART_IS_TEMPORARILY_LOCKED
            && code != ErrorCodes::CHECKSUM_DOESNT_MATCH)
        {
            Int64 from_version = task.source_parts.front()->info.getDataVersion();
            Int64 to_version = MergeTreePartInfo::fromPartName(task.part_name, storage.format_version).mutation;
            storage.updateMutationEntriesErrors(
                task.source_parts.front()->name, from_version, to_version, mutation_ids, false, message, String(ErrorCodes::getName(code)));
        }

        state = State::FAILED;

        /// If the result differs from the result of another replica, the part will be fetched.
        storage.finishPartTask(task.target_part_name, false, message, /*must_fetch=*/ code == ErrorCodes::CHECKSUM_DOESNT_MATCH);
        throw;
    }
}

bool SimpleReplicatedMergeMutateTask::executeImpl()
{
    if (!thread_group)
    {
        task_context = createTaskContext();
        thread_group = ThreadGroup::createForMergeMutate(task_context);
    }

    /// Make our memory tracker a parent of the memory tracker of the current thread.
    ThreadGroupSwitcher switcher(thread_group, ThreadName::MERGE_MUTATE, /*allow_existing_group=*/ true);

    switch (state)
    {
        case State::NEED_PREPARE:
        {
            /// Another replica could have written the part to the storage of this replica while the task was waiting for a thread.
            if (storage.tryUseExistingLocalPart(
                    storage.getZooKeeper(), MergeTreePartInfo::fromPartName(task.part_name, storage.format_version), task.part_name))
            {
                state = State::SUCCESS;
                storage.finishPartTask(task.target_part_name, true, "");
                storage.sync_task->schedule();
                return false;
            }

            prepare();
            state = State::NEED_EXECUTE;
            return true;
        }
        case State::NEED_EXECUTE:
        {
            bool has_more_work = isMerge() ? merge_task->execute() : mutate_task->execute();
            if (has_more_work)
                return true;

            state = State::NEED_FINALIZE;
            return true;
        }
        case State::NEED_FINALIZE:
        {
            finalize();
            state = State::SUCCESS;
            return false;
        }
        case State::SUCCESS:
        case State::FAILED:
            throw Exception(ErrorCodes::LOGICAL_ERROR, "The task is already finished");
    }
}

void SimpleReplicatedMergeMutateTask::prepare()
{
    const auto settings = storage.getSettings();
    const auto & entry = task.entry;

    stopwatch = std::make_unique<Stopwatch>();

    /// The lock is held until the task is destroyed.
    table_lock_holder = storage.lockForShare(RWLockImpl::NO_QUERY, (*settings)[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);

    auto metadata_snapshot_handle = storage.getInMemoryMetadataPtr(storage.getContext(), false);
    metadata_snapshot = metadata_snapshot_handle;

    for (const auto & part : task.source_parts)
    {
        if (part->getState() != MergeTreeDataPartState::Active)
            throw Exception(ErrorCodes::ABORTED, "The source part {} is not active anymore", part->name);

        /// A fetched part can be written with the metadata that this replica has not applied yet.
        if (part->getMetadataVersion() > metadata_snapshot->getMetadataVersion())
            throw Exception(ErrorCodes::ABORTED,
                "The metadata version {} of the source part {} is newer than the metadata version {} of the table, the new metadata is not applied yet",
                part->getMetadataVersion(), part->name, metadata_snapshot->getMetadataVersion());
    }

    const auto new_part_info = MergeTreePartInfo::fromPartName(task.part_name, storage.format_version);

    if (isMerge())
    {
        /// The table can have the metadata of the later ALTER queries already, and their mutations are not applied to the parts yet.
        metadata_snapshot = storage.getMetadataAsOfDataVersion(
            metadata_snapshot, task.source_parts, new_part_info.getDataVersion(), /*for_merge=*/ true);

        LOG_TRACE(log, "Merging {} parts from {} to {} into {}",
            task.source_parts.size(), task.source_parts.front()->name, task.source_parts.back()->name, task.part_name);

        future_part = std::make_shared<FutureMergedMutatedPart>();

        MergeTreeDataPartFormat part_format;
        if (entry.part_type.empty())
        {
            future_part->assign(task.source_parts, {}, /*projection=*/ nullptr);
        }
        else
        {
            part_format.part_type.fromString(entry.part_type);
            part_format.storage_type.fromString(entry.storage_type);
            future_part->assign(task.source_parts, {}, part_format);
        }

        if (future_part->name != task.part_name)
            throw Exception(ErrorCodes::BAD_DATA_PART_NAME,
                "The name of the part {} that would be the result of the merge differs from the name of the part {} in the common set of parts",
                backQuote(future_part->name), backQuote(task.part_name));

        /// The time when the merge was assigned is used as the current time for TTL, so all replicas produce the same result.
        size_t estimated_space = CompactionStatistics::estimateNeededDiskSpaceForMerge(task.source_parts, true, entry.create_time);

        IMergeTreeDataPart::TTLInfos ttl_infos;
        size_t max_volume_index = 0;
        for (const auto & part : task.source_parts)
        {
            ttl_infos.update(part->ttl_infos);
            /// A source part that is read from another replica (in `DistributedMergeTree`) is not on a disk of the table.
            auto disk_name = part->getDataPartStorage().getDiskName();
            if (auto volume_index = storage.getStoragePolicy()->tryGetVolumeIndexByDiskName(disk_name))
                max_volume_index = std::max(max_volume_index, *volume_index);
        }

        reserved_space = storage.balancedReservation(
            metadata_snapshot,
            estimated_space,
            max_volume_index,
            future_part->name,
            future_part->part_info,
            future_part->parts,
            &tagger,
            &ttl_infos,
            /*is_insert=*/ false,
            entry.create_time);

        if (!reserved_space)
            reserved_space = storage.reserveSpacePreferringTTLRules(metadata_snapshot, estimated_space, ttl_infos, entry.create_time, max_volume_index);

        future_part->updatePath(storage, reserved_space.get());
        future_part->merge_type = entry.merge_type;
        /// A merge with cleanup is always a merge of all parts of a partition.
        future_part->final = entry.cleanup;

        merge_list_entry = storage.getContext()->getMergeList().insert(storage.getStorageID(), future_part, task_context, thread_group);

        storage.writePartLog(
            PartLogElement::MERGE_PARTS_START, {}, 0,
            task.part_name, new_part, task.source_parts, merge_list_entry.get(), {}, {}, {});

        merge_task = storage.merger_mutator.mergePartsToTemporaryPart(
            future_part,
            metadata_snapshot,
            merge_list_entry.get(),
            {} /* projection_merge_list_element */,
            table_lock_holder,
            entry.create_time,
            task_context,
            reserved_space,
            entry.deduplicate,
            entry.deduplicate_by_columns,
            entry.cleanup,
            storage.merging_params,
            NO_TRANSACTION_PTR);
    }
    else
    {
        const auto & source_part = task.source_parts.front();

        Int64 max_alter_version = -1;
        commands = storage.getMutationCommands(
            source_part->info.getDataVersion(), new_part_info.mutation, entry.mutations_version, mutation_ids, max_alter_version);

        /// The commands of a mutation that belongs to an ALTER can be executed only with the metadata of that ALTER.
        if (max_alter_version > metadata_snapshot->getMetadataVersion())
            throw Exception(ErrorCodes::ABORTED,
                "The mutation requires the metadata version {}, but the metadata version of the table is {}, the new metadata is not applied yet",
                max_alter_version, metadata_snapshot->getMetadataVersion());

        /// The table can have the metadata of the later ALTER queries already, and their mutations are not applied to the part yet.
        metadata_snapshot = storage.getMetadataAsOfDataVersion(
            metadata_snapshot, task.source_parts, new_part_info.getDataVersion(), /*for_merge=*/ false);

        LOG_TRACE(log, "Mutating part {} to {} with {} commands of mutations {}",
            source_part->name, task.part_name, commands->size(), fmt::join(mutation_ids, ", "));

        future_part = std::make_shared<FutureMergedMutatedPart>();
        future_part->name = task.part_name;
        future_part->part_info = new_part_info;
        future_part->parts.push_back(source_part);
        future_part->part_format = source_part->getFormat();

        size_t estimated_space = CompactionStatistics::estimateNeededDiskSpaceForMutation(source_part);

        /// The space is reserved on the same disk, because a mutation can create hardlinks to the files of the source part.
        reserved_space = MergeTreeData::reserveSpace(estimated_space, source_part->getDataPartStorage());
        future_part->updatePath(storage, reserved_space.get());

        merge_list_entry = storage.getContext()->getMergeList().insert(storage.getStorageID(), future_part, task_context, thread_group);

        storage.writePartLog(
            PartLogElement::MUTATE_PART_START, {}, 0,
            task.part_name, new_part, task.source_parts, merge_list_entry.get(), {}, mutation_ids, {});

        mutate_task = storage.merger_mutator.mutatePartToTemporaryPart(
            future_part, metadata_snapshot, commands, merge_list_entry.get(),
            entry.create_time, task_context, NO_TRANSACTION_PTR, reserved_space, table_lock_holder);
    }
}

void SimpleReplicatedMergeMutateTask::finalize()
{
    /// The marks that were collected while the part was being written, to put them into the caches.
    PlainMarksByName cached_marks;
    PlainMarksByName cached_index_marks;

    if (isMerge())
    {
        new_part = merge_task->takeResultPart();
        cached_marks = merge_task->releaseCachedMarks();
        cached_index_marks = merge_task->releaseCachedIndexMarks();
    }
    else
    {
        new_part = mutate_task->takeResultPart();
    }

    auto & data_part_storage = new_part->getDataPartStorage();
    if (data_part_storage.hasActiveTransaction())
        data_part_storage.commitTransaction();

    MergeTreeData::Transaction transaction(storage, NO_TRANSACTION_RAW);

    /// Throws if the result differs from the result of another replica.
    bool committed = storage.commitMergedOrMutatedPart(new_part, task.part_name, transaction);

    if (!committed)
    {
        LOG_INFO(log, "Part {} is produced, but it is not needed anymore: it was removed from the common set of parts", task.part_name);
        new_part.reset();
    }
    else if (isMerge())
    {
        auto prewarm_caches = storage.getCachesToPrewarm(new_part->getBytesUncompressedOnDisk());

        if (prewarm_caches.mark_cache)
            addMarksToCache(*new_part, cached_marks, prewarm_caches.mark_cache.get());

        if (prewarm_caches.index_mark_cache)
            addMarksToCache(*new_part, cached_index_marks, prewarm_caches.index_mark_cache.get());

        /// The index is moved to the cache here, because the key of the cache entry needs the name of the part after the rename.
        if (prewarm_caches.primary_index_cache)
            new_part->moveIndexToCache(*prewarm_caches.primary_index_cache);

        if (prewarm_caches.statistics_cache)
            new_part->loadStatisticsToCache(*prewarm_caches.statistics_cache);
    }
    else
    {
        mutate_task->updateProfileEvents();
    }

    writePartLog({});

    if (committed)
    {
        if (isMerge())
        {
            StorageSimpleReplicatedMergeTree::incrementMergedPartsProfileEvent(new_part->getType());
        }
        else
        {
            Int64 from_version = task.source_parts.front()->info.getDataVersion();
            Int64 to_version = new_part->info.mutation;
            storage.updateMutationEntriesErrors(task.source_parts.front()->name, from_version, to_version, mutation_ids, true, "", "");
        }
    }

    /// The tasks hold the temporary directories, destroy them before the storage is told that the part is ready.
    merge_task.reset();
    mutate_task.reset();
    merge_list_entry.reset();

    storage.finishPartTask(task.target_part_name, true, "");

    /// The state of the mutations could change.
    storage.sync_task->schedule();
}

void SimpleReplicatedMergeMutateTask::cancel() noexcept
{
    auto component_guard = Coordination::setCurrentComponent("SimpleReplicatedMergeMutateTask::cancel");
    if (merge_task)
        merge_task->cancel();
    if (mutate_task)
        mutate_task->cancel();

    if (new_part)
        new_part->removeIfNeeded();

    merge_task.reset();
    mutate_task.reset();

    /// If the task was not finished, the part will be selected again.
    if (state != State::SUCCESS && state != State::FAILED)
    {
        state = State::FAILED;
        try
        {
            storage.finishPartTask(task.target_part_name, false, "The task was cancelled");
        }
        catch (...)
        {
            tryLogCurrentException(log);
        }
    }
}

}
