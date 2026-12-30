
#include <Storages/MergeTree/MergeFromLogEntryTask.h>
#include <Storages/MergeTree/StatisticsCache.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/MergeTree/Compaction/CompactionStatistics.h>
#include <Storages/StorageReplicatedMergeTree.h>
#include <Interpreters/Context.h>

#include <Common/logger_useful.h>
#include <Common/quoteString.h>
#include <Common/ProfileEvents.h>
#include <Common/ThreadStatus.h>
#include <Common/FailPoint.h>
#include <Common/ZooKeeper/ZooKeeperCommon.h>

#include <Common/DateLUTImpl.h>

#include <Core/BackgroundSchedulePool.h>

namespace ProfileEvents
{
    extern const Event DataAfterMergeDiffersFromReplica;
    extern const Event MergeCommitMilliseconds;
    extern const Event MergeTotalMilliseconds;
    extern const Event ReplicatedPartMerges;
}

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool allow_remote_fs_zero_copy_replication;
    extern const MergeTreeSettingsBool always_fetch_merged_part;
    extern const MergeTreeSettingsBool detach_not_byte_identical_parts;
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
    extern const MergeTreeSettingsUInt64 prefer_fetch_merged_part_size_threshold;
    extern const MergeTreeSettingsSeconds prefer_fetch_merged_part_time_threshold;
    extern const MergeTreeSettingsSeconds try_fetch_recompressed_part_timeout;
}

namespace FailPoints
{
    extern const char rmt_merge_task_sleep_in_prepare[];
    extern const char rmt_merge_task_pause_after_reserve[];
}

namespace ErrorCodes
{
    extern const int BAD_DATA_PART_NAME;
    extern const int LOGICAL_ERROR;
}

MergeFromLogEntryTask::MergeFromLogEntryTask(
    ReplicatedMergeTreeQueue::SelectedEntryPtr selected_entry_,
    StorageReplicatedMergeTree & storage_,
    IExecutableTask::TaskResultCallback & task_result_callback_)
    : ReplicatedMergeMutateTaskBase(
        getLogger(
            storage_.getStorageID().getShortName() + "::" + selected_entry_->log_entry->new_part_name + " (MergeFromLogEntryTask)"),
        storage_,
        selected_entry_,
        task_result_callback_)
{
}

MergeFromLogEntryTask::~MergeFromLogEntryTask()
{
    /// zero_copy_lock's destructor can perform a real ZooKeeper request (releasing the exclusive
    /// lock's ephemeral node) if the task is destroyed while still holding the lock, e.g. on
    /// cancellation before the explicit unlock in prepare()/finalize() is reached. That request
    /// has no component scope by default when this destructor runs from generic background-task
    /// cleanup (MergeTreeBackgroundExecutor::routine), so set one explicitly here.
    auto component_guard = Coordination::setCurrentComponent("MergeFromLogEntryTask::~MergeFromLogEntryTask");
    zero_copy_lock.reset();
}


ContextMutablePtr MergeFromLogEntryTask::createTaskContext() const
{
    auto context = Context::createCopy(storage.getContext()->getBackgroundContext());
    context->makeQueryContextForMerge(*storage.getSettings());
    context->setCurrentQueryId(getQueryId());
    return context;
}

ReplicatedMergeMutateTaskBase::PrepareResult MergeFromLogEntryTask::prepare()
{
    LOG_TRACE(log, "Executing log entry to merge parts {} to {}",
        fmt::join(entry.source_parts, ", "), entry.new_part_name);

    fiu_do_on(FailPoints::rmt_merge_task_sleep_in_prepare,
    {
        std::this_thread::sleep_for(std::chrono::milliseconds(3000));
    });

    const auto metadata_snapshot = storage.getInMemoryMetadataPtr(storage.getContext(), false);
    int32_t metadata_version = metadata_snapshot->getMetadataVersion();
    const auto storage_settings_ptr = storage.getSettings();

    stopwatch_ptr = std::make_unique<Stopwatch>();
    auto part_log_writer = [this, stopwatch = *stopwatch_ptr](const ExecutionStatus & execution_status)
    {
        auto profile_counters_snapshot = std::make_shared<ProfileEvents::Counters::Snapshot>(thread_group->performance_counters.getPartiallyAtomicSnapshot());
        storage.writePartLog(
            PartLogElement::MERGE_PARTS, execution_status, stopwatch.elapsed(),
            entry.new_part_name, part, parts, merge_mutate_entry.get(), std::move(profile_counters_snapshot),
            {}, this->projections_merge_time);
    };

    if ((*storage_settings_ptr)[MergeTreeSetting::always_fetch_merged_part])
    {
        LOG_INFO(log, "Will fetch part {} because setting 'always_fetch_merged_part' is true", entry.new_part_name);
        return PrepareResult{
            .prepared_successfully = false,
            .need_to_check_missing_part_in_fetch = true,
            .part_log_writer = part_log_writer,
        };
    }

    if (entry.merge_type == MergeType::TTLRecompress &&
        (time(nullptr) - entry.create_time) <= (*storage_settings_ptr)[MergeTreeSetting::try_fetch_recompressed_part_timeout].totalSeconds() &&
        entry.source_replica != storage.replica_name)
    {
        LOG_INFO(log, "Will try to fetch part {} until '{}' because this part assigned to recompression merge. "
            "Source replica {} will try to merge this part first", entry.new_part_name,
            DateLUT::serverTimezoneInstance().timeToString(entry.create_time + (*storage_settings_ptr)[MergeTreeSetting::try_fetch_recompressed_part_timeout].totalSeconds()), entry.source_replica);
            /// Waiting other replica to recompress part. No need to check it.
            return PrepareResult{
                .prepared_successfully = false,
                .need_to_check_missing_part_in_fetch = false,
                .part_log_writer = part_log_writer,
            };
    }

    /// In some use cases merging can be more expensive than fetching
    /// and it may be better to spread merges tasks across the replicas
    /// instead of doing exactly the same merge cluster-wise

    if (storage.merge_strategy_picker.shouldMergeOnSingleReplica(entry))
    {
        std::optional<String> replica_to_execute_merge = storage.merge_strategy_picker.pickReplicaToExecuteMerge(entry);
        if (replica_to_execute_merge)
        {
            LOG_DEBUG(log,
                "Prefer fetching part {} from replica {} due to execute_merges_on_single_replica_time_threshold",
                entry.new_part_name, replica_to_execute_merge.value());

            return PrepareResult{
                .prepared_successfully = false,
                .need_to_check_missing_part_in_fetch = true,
                .part_log_writer = part_log_writer,
            };
        }
    }

    auto new_part_info = MergeTreePartInfo::fromPartName(entry.new_part_name, storage.format_version);

    for (const String & source_part_name : entry.source_parts)
    {
        MergeTreeData::DataPartPtr source_part_or_covering = storage.getActiveContainingPart(source_part_name);

        if (!source_part_or_covering)
        {
            /// We do not have one of source parts locally, try to take some already merged part from someone.
            LOG_DEBUG(log, "Don't have all parts (at least {} is missing) for merge {}; will try to fetch it instead. "
                "Either pool for fetches is starving, see background_fetches_pool_size, or none of active replicas has it",
               source_part_name, entry.new_part_name);
            return PrepareResult{
                .prepared_successfully = false,
                .need_to_check_missing_part_in_fetch = true,
                .part_log_writer = part_log_writer,
            };
        }

        if (source_part_or_covering->name != source_part_name)
        {
            /// We do not have source part locally, but we have some covering part. Possible options:
            /// 1. We already have merged part (source_part_or_covering->name == new_part_name)
            /// 2. We have some larger merged part which covers new_part_name (and therefore it covers source_part_name too)
            /// 3. We have two intersecting parts, both cover source_part_name. It's logical error.
            /// TODO Why 1 and 2 can happen? Do we need more assertions here or somewhere else?
            constexpr auto fmt_string = "Part {} is covered by {} but should be merged into {}. This shouldn't happen often.";
            String message;
            LOG_WARNING(LogToStr(message, log), fmt_string, source_part_name, source_part_or_covering->name, entry.new_part_name);
            if (!source_part_or_covering->info.contains(new_part_info))
                throw Exception::createDeprecated(message, ErrorCodes::LOGICAL_ERROR);

            return PrepareResult{
                .prepared_successfully = false,
                .need_to_check_missing_part_in_fetch = true,
                .part_log_writer = part_log_writer,
            };
        }

        int32_t part_metadata_version = source_part_or_covering->getMetadataVersion();
        if (part_metadata_version > metadata_version)
        {
            LOG_DEBUG(log, "Source part metadata version {} is newer then the table metadata version {}. ALTER_METADATA is still in progress.",
                part_metadata_version, metadata_version);
            return PrepareResult{
                .prepared_successfully = false,
                .need_to_check_missing_part_in_fetch = false,
                .part_log_writer = part_log_writer,
            };
        }

        parts.push_back(source_part_or_covering);
    }

    for (const auto & patch_part_name : entry.patch_parts)
    {
        auto patch_part = storage.getActiveContainingPart(patch_part_name);

        if (!patch_part || patch_part->name != patch_part_name)
        {
            /// We do not have one of source parts locally, try to take some already merged part from someone.
            LOG_DEBUG(log, "Don't have all patch parts (at least {} is missing) for merge {}; "
                "will try to fetch part instead. Either pool for fetches is starving, see background_fetches_pool_size, or none of active replicas has it",
                patch_part_name, entry.new_part_name);

            return PrepareResult{
                .prepared_successfully = false,
                .need_to_check_missing_part_in_fetch = true,
                .part_log_writer = part_log_writer,
            };
        }

        patch_parts.push_back(patch_part);
    }

    /// All source parts are found locally, we can execute merge

    if (entry.create_time + (*storage_settings_ptr)[MergeTreeSetting::prefer_fetch_merged_part_time_threshold].totalSeconds() <= time(nullptr))
    {
        /// If entry is old enough, and have enough size, and part are exists in any replica,
        ///  then prefer fetching of merged part from replica.

        size_t sum_parts_bytes_on_disk = 0;
        for (const auto & item : parts)
            sum_parts_bytes_on_disk += item->getBytesOnDisk();

        if (sum_parts_bytes_on_disk >= (*storage_settings_ptr)[MergeTreeSetting::prefer_fetch_merged_part_size_threshold])
        {
            String replica = storage.findReplicaHavingPart(entry.new_part_name, true);    /// NOTE excessive ZK requests for same data later, may remove.
            if (!replica.empty())
            {
                LOG_DEBUG(log, "Prefer to fetch {} from replica {}", entry.new_part_name, replica);
                /// We found covering part, no checks for missing part.
                return PrepareResult{
                    .prepared_successfully = false,
                    .need_to_check_missing_part_in_fetch = false,
                    .part_log_writer = part_log_writer,
                };
            }
        }
    }

    /// Start to make the main work
    /// Size and place the reservation for the moment the merge itself evaluates TTL at (entry.create_time, passed
    /// to mergePartsToTemporaryPart below), not for the local clock, which may lag behind the assigning replica's.
    size_t estimated_space_for_merge = CompactionStatistics::estimateNeededDiskSpaceForMerge(parts, true, entry.create_time);

    /// Can throw an exception while reserving space.
    IMergeTreeDataPart::TTLInfos ttl_infos;
    size_t max_volume_index = 0;
    for (auto & part_ptr : parts)
    {
        ttl_infos.update(part_ptr->ttl_infos);
        auto disk_name = part_ptr->getDataPartStorage().getDiskName();
        size_t volume_index = storage.getStoragePolicy()->getVolumeIndexByDiskName(disk_name);
        max_volume_index = std::max(max_volume_index, volume_index);
    }

    /// It will live until the whole task is being destroyed
    table_lock_holder = storage.lockForShare(RWLockImpl::NO_QUERY, (*storage_settings_ptr)[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);

    /// The MergeTree settings the merge will run with, frozen once here - under the table share lock the
    /// merge itself holds - and used for everything the merge does: its context (makeQueryContextForMerge),
    /// its up-front memory reservation, and MergeTask's own writer decisions. Reading them again later, as
    /// MergeTask does by default, would let a concurrent ALTER ... MODIFY SETTING (a replicated
    /// ALTER_METADATA entry executed on this replica) change `max_compress_block_size`, the projection
    /// decisions or the vertical-merge rules after this reservation priced the merge.
    const auto merge_data_settings = storage.getSettings();

    auto future_merged_part = std::make_shared<FutureMergedMutatedPart>();
    future_merged_part->assign(parts, patch_parts, entry.new_part_format);

    if (future_merged_part->name != entry.new_part_name)
    {
        throw Exception(ErrorCodes::BAD_DATA_PART_NAME, "Future merged part name {} differs from part name in log entry: {}",
            backQuote(future_merged_part->name), backQuote(entry.new_part_name));
    }

    std::optional<CurrentlySubmergingEmergingTagger> tagger;
    ReservationSharedPtr reserved_space = storage.balancedReservation(
        metadata_snapshot,
        estimated_space_for_merge,
        max_volume_index,
        future_merged_part->name,
        future_merged_part->part_info,
        future_merged_part->parts,
        &tagger,
        &ttl_infos,
        /*is_insert=*/false,
        entry.create_time);

    if (!reserved_space)
        reserved_space = storage.reserveSpacePreferringTTLRules(
            metadata_snapshot, estimated_space_for_merge, ttl_infos, entry.create_time, max_volume_index);

    future_merged_part->uuid = entry.new_part_uuid;
    future_merged_part->updatePath(storage, reserved_space.get());
    future_merged_part->merge_type = entry.merge_type;
    /// If a merge is a cleanup merge we need to mark the future part as final as cleanup merges can only be performed when merging all parts in a partition down to a single part.
    future_merged_part->final = entry.cleanup;

    if ((*storage_settings_ptr)[MergeTreeSetting::allow_remote_fs_zero_copy_replication])
    {
        if (auto disk = reserved_space->getDisk(); disk->supportZeroCopyReplication())
        {
            if (storage.findReplicaHavingCoveringPart(entry.new_part_name, true))
            {
                LOG_DEBUG(log, "Merge of part {} finished by some other replica, will fetch merged part", entry.new_part_name);
                /// We found covering part, no checks for missing part.
                return PrepareResult{
                    .prepared_successfully = false,
                    .need_to_check_missing_part_in_fetch = false,
                    .part_log_writer = part_log_writer,
                };
            }

            maybeSleepBeforeZeroCopyLock(estimated_space_for_merge);
            zero_copy_lock = storage.tryCreateZeroCopyExclusiveLock(entry.new_part_name, disk);

            if (!zero_copy_lock || !zero_copy_lock->isLocked())
            {
                LOG_DEBUG(
                    log,
                    "Merge of part {} started by some other replica, will wait for it and fetch merged part. Number of tries {}",
                    entry.new_part_name,
                    entry.num_tries);
                storage.watchZeroCopyLock(entry.new_part_name, disk);
                /// Don't check for missing part -- it's missing because other replica still not
                /// finished merge.
                return PrepareResult{
                    .prepared_successfully = false,
                    .need_to_check_missing_part_in_fetch = false,
                    .part_log_writer = part_log_writer,
                };
            }
            if (storage.findReplicaHavingCoveringPart(entry.new_part_name, /* active */ false))
            {
                /// Why this if still needed? We can check for part in zookeeper, don't find it and sleep for any amount of time. During this sleep part will be actually committed from other replica
                /// and exclusive zero copy lock will be released. We will take the lock and execute merge one more time, while it was possible just to download the part from other replica.
                ///
                /// It's also possible just because reads in [Zoo]Keeper are not lineariazable.
                ///
                /// NOTE: In case of mutation and hardlinks it can even lead to extremely rare dataloss (we will produce new part with the same hardlinks, don't fetch the same from other replica), so this check is important.
                zero_copy_lock->lock->unlock();

                LOG_DEBUG(
                    log,
                    "We took zero copy lock, but merge of part {} finished by some other replica, will release lock and download merged "
                    "part to avoid data duplication",
                    entry.new_part_name);
                return PrepareResult{
                    .prepared_successfully = false,
                    .need_to_check_missing_part_in_fetch = true,
                    .part_log_writer = part_log_writer,
                };
            }

            LOG_DEBUG(log, "Zero copy lock taken, will merge part {}", entry.new_part_name);
        }
    }

    /// The merge context - a copy of the background context with the merge query settings applied - was
    /// created by `createTaskContext` at the start of this very `executeStep` call, and the task's thread
    /// group refers to it, so it must not be replaced by another copy here. Only apply the frozen MergeTree
    /// settings to it, so that the merge workload matches the settings everything else below uses.
    /// The reservation is then estimated against the exact read/upload buffer sizes the merge will actually
    /// run with. A non-default background_profile can raise max_read_buffer_size_* or the object-storage
    /// multipart sizes above the storage/global settings, and the reservation must reflect it.
    task_context->makeQueryContextForMerge(*merge_data_settings);

    /// Reserve memory for the merge's input/output IO buffers up front (see MergeMemoryReservation).
    /// This replica is already committed to running this merge locally, so reserve unconditionally;
    /// the reservation still throttles selection of further merges via canEnqueueBackgroundTask.
    /// The destination disk is already chosen here, so size the write buffers from that disk's own
    /// multipart upload settings (a background writer ignores the query/session settings); a zero ceiling
    /// means the disk - local, or remote like HDFS - has no multipart upload buffers and the local
    /// per-stream estimate applies.
    const DiskPtr output_disk = reserved_space->getDisk();
    /// Snapshot of the pending mutations for the source parts, built with the same parameters MergeTask
    /// builds its own: the estimate must observe the same pending RENAME COLUMN mutations the merge will
    /// apply on-fly, or a not-yet-materialized rename target would be priced as expired while the merge
    /// reads and rewrites it (see the pending-rename handling in estimateNeededMemoryForMerge). The same
    /// snapshot is handed to the merge below, so a mutation registered after this point is not applied by
    /// it without being priced.
    const auto parts_info = MergeTreeData::getPartsSnapshotInfo(future_merged_part->parts);
    Int64 min_patch_metadata_version = std::numeric_limits<Int64>::max();
    for (const auto & patch : future_merged_part->patch_parts)
        min_patch_metadata_version = std::min<Int64>(min_patch_metadata_version, patch->getMetadataVersion());
    const MergeTreeData::IMutationsSnapshot::Params mutations_params
    {
        .metadata_version = metadata_snapshot->getMetadataVersion(),
        .min_part_metadata_version = parts_info.min_metadata_version,
        .min_patch_metadata_version = min_patch_metadata_version,
        .min_part_data_versions = nullptr,
        .max_mutation_versions = nullptr,
        .need_data_mutations = false,
        .need_alter_mutations = !future_merged_part->patch_parts.empty(),
        .need_patch_parts = false,
        .has_lightweight_delete_parts = parts_info.has_lightweight_delete_parts,
    };
    const auto mutations_snapshot = storage.getMutationsSnapshot(mutations_params);
    /// The merge below runs with entry.create_time as its time_of_merge, so the TTL trigger of
    /// merge_may_reduce_rows is priced against that same clock - never against a fresher one that could
    /// disagree with the merge about whether a TTL boundary has passed.
    /// The codec of the result part is resolved once here, from the same frozen settings and clock the
    /// estimate uses, and the merge compresses with exactly it (see FutureMergedMutatedPart::merged_part_codec).
    future_merged_part->merged_part_codec = CompactionStatistics::resolveMergedPartCodec(
        *future_merged_part, metadata_snapshot, *merge_data_settings, entry.create_time);
    memory_reservation = MergeMemoryReservation::reserve(
        CompactionStatistics::estimateNeededMemoryForMerge(
            *future_merged_part, metadata_snapshot, task_context, *merge_data_settings, mutations_snapshot, entry.create_time,
            output_disk->isRemote(), {CompactionStatistics::getDiskWriteBufferMemory(output_disk, task_context->getWriteSettings())},
            entry.deduplicate, entry.cleanup));

    /// Holds the task right after the reservation above, so a test can observe the reserved amount
    /// (the MergesMutationsMemoryReservation metric) while a replicated merge is committed to run
    /// but has not started executing yet.
    FailPointInjection::pauseFailPoint(FailPoints::rmt_merge_task_pause_after_reserve);

    /// Account TTL merge. The slot belongs to this task, so it is given back when the task dies,
    /// whether or not the merge it was taken for ever ran.
    if (isTTLMergeType(future_merged_part->merge_type))
        ttl_merge_slot = MergeList::TTLMergeSlot(storage.getContext()->getMergeList());

    auto table_id = storage.getStorageID();

    /// Add merge to list
    /// The merge has been listed in `system.merges` since the task was created; from now on the new element lists it.
    waiting_merge_list_entry.reset();

    merge_mutate_entry = storage.getContext()->getMergeList().insert(
        storage.getStorageID(),
        future_merged_part,
        task_context,
        thread_group);

    storage.writePartLog(
        PartLogElement::MERGE_PARTS_START, {}, 0,
        entry.new_part_name, part, parts, merge_mutate_entry.get(), {}, {}, {});

    transaction_ptr = std::make_unique<MergeTreeData::Transaction>(storage, NO_TRANSACTION_RAW);

    merge_task = storage.merger_mutator.mergePartsToTemporaryPart(
            future_merged_part,
            metadata_snapshot,
            merge_data_settings,
            merge_mutate_entry.get(),
            {} /* projection_merge_list_element */,
            table_lock_holder,
            entry.create_time,
            task_context,
            reserved_space,
            entry.deduplicate,
            entry.deduplicate_by_columns,
            entry.cleanup,
            storage.merging_params,
            NO_TRANSACTION_PTR,
            mutations_snapshot);

    /// Adjust priority
    for (auto & item : future_merged_part->parts)
        priority.value += item->getBytesOnDisk();

    return PrepareResult{
        .prepared_successfully = true,
        .need_to_check_missing_part_in_fetch = true,
        .part_log_writer = part_log_writer,
    };
}


bool MergeFromLogEntryTask::finalize(ReplicatedMergeMutateTaskBase::PartLogWriter write_part_log)
{
    part = merge_task->takeResultPart();
    auto cached_marks = merge_task->releaseCachedMarks();
    auto cached_index_marks = merge_task->releaseCachedIndexMarks();
    projections_merge_time = merge_task->grabProjectionsMergeTime();
#if CLICKHOUSE_CLOUD
    part->is_prewarmed = true;
#endif

    storage.merger_mutator.renameMergedTemporaryPart(part, parts, NO_TRANSACTION_PTR, *transaction_ptr);
    part->getDataPartStorage().commitTransaction();
    /// Why we reset task here? Because it holds shared pointer to part and tryRemovePartImmediately will
    /// not able to remove the part and will throw an exception (because someone holds the pointer).
    ///
    /// Why we cannot reset task right after obtaining part from takeResultPart()? Because it holds RAII wrapper for
    /// temp directories which guards temporary dir from background removal. So it's right place to reset the task
    /// and it's really needed.
    merge_task.reset();
    /// The IO buffers the reservation stands for were owned by the merge task, so give it back now rather
    /// than when the background executor destroys this task after `onCompleted`.
    memory_reservation.release();

    Stopwatch commit_watch;

    try
    {
        storage.checkPartChecksumsAndCommit(*transaction_ptr, part);
    }
    catch (const Exception & e)
    {
        if (MergeTreeDataPartChecksums::isBadChecksumsErrorCode(e.code()))
        {
            transaction_ptr->rollback();

            UInt64 commit_elapsed_ms = commit_watch.elapsedMilliseconds();
            ProfileEvents::increment(ProfileEvents::MergeCommitMilliseconds, commit_elapsed_ms);
            ProfileEvents::increment(ProfileEvents::MergeTotalMilliseconds, commit_elapsed_ms);
            ProfileEvents::increment(ProfileEvents::DataAfterMergeDiffersFromReplica);

            Strings files_with_size;
            for (const auto & file : part->getFilesChecksums())
            {
                files_with_size.push_back(fmt::format("{}: {} ({})",
                    file.first, file.second.file_size, getHexUIntLowercase(file.second.file_hash)));
            }

            LOG_ERROR(log,
                "{}. Data after merge is not byte-identical to data on another replicas. There could be several reasons:"
                " 1. Using newer version of compression library after server update."
                " 2. Using another compression method."
                " 3. Non-deterministic compression algorithm (highly unlikely)."
                " 4. Non-deterministic merge algorithm due to logical error in code."
                " 5. Data corruption in memory due to bug in code."
                " 6. Data corruption in memory due to hardware issue."
                " 7. Manual modification of source data after server startup."
                " 8. Manual modification of checksums stored in ZooKeeper."
                " 9. Part format related settings like 'enable_mixed_granularity_parts' are different on different replicas."
                " We will download merged part from replica to force byte-identical result."
                " List of files in local parts:\n{}",
                getCurrentExceptionMessage(false),
                fmt::join(files_with_size, "\n"));

            write_part_log(ExecutionStatus::fromCurrentException("", true));

            if ((*storage.getSettings())[MergeTreeSetting::detach_not_byte_identical_parts])
                storage.forcefullyMovePartToDetachedAndRemoveFromMemory(std::move(part), "merge-not-byte-identical");
            else
                storage.tryRemovePartImmediately(std::move(part));

            /// No need to delete the part from ZK because we can be sure that the commit transaction
            /// didn't go through.

            return false;
        }

        throw;
    }

    if (zero_copy_lock)
        zero_copy_lock->lock->unlock();

    /** Removing old parts from ZK and from the disk is delayed - see ReplicatedMergeTreeCleanupThread, clearOldParts.
     */

    /** With `ZSESSIONEXPIRED` or `ZOPERATIONTIMEOUT`, we can inadvertently roll back local changes to the parts.
     * This is not a problem, because in this case the merge will remain in the queue, and we will try again.
     */
    UInt64 commit_elapsed_ms = commit_watch.elapsedMilliseconds();
    ProfileEvents::increment(ProfileEvents::MergeCommitMilliseconds, commit_elapsed_ms);
    ProfileEvents::increment(ProfileEvents::MergeTotalMilliseconds, commit_elapsed_ms);

    finish_callback = [storage_ptr = &storage]() { storage_ptr->merge_selecting_task->schedule(); };
    ProfileEvents::increment(ProfileEvents::ReplicatedPartMerges);

    auto prewarm_caches = storage.getCachesToPrewarm(part->getBytesUncompressedOnDisk());

    if (prewarm_caches.mark_cache)
        addMarksToCache(*part, cached_marks, prewarm_caches.mark_cache.get());

    if (prewarm_caches.index_mark_cache)
        addMarksToCache(*part, cached_index_marks, prewarm_caches.index_mark_cache.get());

    /// Move index to cache and reset it here because we need
    /// a correct part name after rename for a key of cache entry.
    if (prewarm_caches.primary_index_cache)
        part->moveIndexToCache(*prewarm_caches.primary_index_cache);

    if (prewarm_caches.statistics_cache)
        part->loadStatisticsToCache(*prewarm_caches.statistics_cache);

    write_part_log({});
    StorageReplicatedMergeTree::incrementMergedPartsProfileEvent(part->getType());

    return true;
}


}
