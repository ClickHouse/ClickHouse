#include <Storages/MergeTree/MergeTreeCleanupThread.h>

#include <Common/ZooKeeper/ZooKeeperCommon.h>
#include <Storages/MergeTree/MergeTreeSettings.h>
#include <Storages/StorageMergeTree.h>

#include <algorithm>

namespace DB
{

namespace MergeTreeSetting
{
    extern const MergeTreeSettingsBool leader_election;
    extern const MergeTreeSettingsSeconds lock_acquire_timeout_for_background_operations;
    extern const MergeTreeSettingsUInt64 max_cleanup_delay_period;
    extern const MergeTreeSettingsUInt64 merge_tree_clear_old_parts_interval_seconds;
    extern const MergeTreeSettingsUInt64 merge_tree_clear_old_temporary_directories_interval_seconds;
    extern const MergeTreeSettingsSeconds temporary_directories_lifetime;
}

MergeTreeCleanupThread::MergeTreeCleanupThread(StorageMergeTree & storage_)
    : IMergeTreeCleanupThread(storage_)
    , storage(storage_)
{
}

void MergeTreeCleanupThread::start()
{
    time_after_previous_cleanup_parts.restart();
    time_after_previous_cleanup_temporary_directories.restart();
    IMergeTreeCleanupThread::start();
}

void MergeTreeCleanupThread::wakeupAfterLoadingParts()
{
    auto storage_settings = storage.getSettings();
    /// An iteration that starts before this interval has passed since the previous one skips the parts,
    /// and the thread then sleeps for `max_cleanup_delay_period`.
    const UInt64 interval_seconds = (*storage_settings)[MergeTreeSetting::merge_tree_clear_old_parts_interval_seconds];
    task->scheduleAfter(std::min<UInt64>(interval_seconds, (*storage_settings)[MergeTreeSetting::max_cleanup_delay_period]) * 1000);
}

Float32 MergeTreeCleanupThread::iterate()
{
    auto component_guard = Coordination::setCurrentComponent("MergeTreeCleanupThread");
    size_t cleaned_other = 0;
    size_t cleaned_part_like = 0;
    size_t cleaned_parts = 0;

    /// The workers of a table are disabled while a settings `ALTER` commits a `table_readonly`
    /// change (see `StorageMergeTree::alter`): a cleanup that ran in that window would modify the
    /// disk of a table whose commit may still fail and leave it read-only.
    /// Nothing is cleaned up after `shutdown` either: a wake-up racing with a concurrent `shutdown`
    /// (see `StorageMergeTree::wakeupBackgroundWorkers`) may still schedule one iteration.
    if (!storage.background_workers_enabled || storage.shutdown_called.load())
        return 0;

    auto storage_settings = storage.getSettings();

    /// Under `leader_election`, every operation below is destructive against shared object
    /// storage and must only run while we hold a fresh lease. The cleanup thread is started
    /// and stopped by the leadership callbacks, but a stalled heartbeat can delay the
    /// leadership-loss callback (which calls `cleanup_thread.stop()`) past the freshness
    /// threshold while another node legitimately takes over. Re-check leadership here so a
    /// stale leader fails closed even when its stop callback is delayed.
    if (!storage.canRunDestructiveCleanup())
        return 0.0f;

    auto shared_lock
        = storage.lockForShare(RWLockImpl::NO_QUERY, (*storage_settings)[MergeTreeSetting::lock_acquire_timeout_for_background_operations]);
    /// Re-check leadership again immediately before each destructive group: a single iteration can
    /// be slow (object-storage listings/deletes), so the lease can age out mid-iteration while the
    /// heartbeat — and thus the leadership-loss callback that stops this thread — is delayed. The
    /// check is placed before `compareAndRestartDeferred` so a stale leader does not reset the
    /// interval timer while skipping the work.
    if (storage.canRunDestructiveCleanup())
    {
        if (auto lock = time_after_previous_cleanup_temporary_directories.compareAndRestartDeferred(
                static_cast<double>((*storage_settings)[MergeTreeSetting::merge_tree_clear_old_temporary_directories_interval_seconds])))
        {
            /// Both use relative_data_path which changes during rename, so we do it under share lock.
            /// Under `leader_election`, also include `delete_tmp_`: the unconditional startup cleanup
            /// is skipped there (a follower must not delete the leader's data), so this periodic pass
            /// is the only place where `delete_tmp_<name>` leftovers of a remove interrupted by a crash
            /// are ever cleaned up. Concurrent removal of the same directory is tolerated by the remove
            /// path (see `DataPartStorageOnDiskBase::remove`). Tables without `leader_election` already
            /// get `delete_tmp_` swept once at startup, so keep the default prefixes here for them —
            /// widening this periodic sweep unconditionally would add a recurring race window (against
            /// the normal remove path) that startup-only cleanup never had.
            cleaned_part_like += (*storage_settings)[MergeTreeSetting::leader_election]
                ? storage.clearOldTemporaryDirectories(
                    (*storage.getSettings())[MergeTreeSetting::temporary_directories_lifetime].totalSeconds(),
                    MergeTreeData::ROOT_TEMPORARY_DIRECTORY_PREFIXES_FOR_RECOVERY)
                : storage.clearOldTemporaryDirectories(
                    (*storage.getSettings())[MergeTreeSetting::temporary_directories_lifetime].totalSeconds());
        }
    }

    if (storage.canRunDestructiveCleanup())
    {
        if (auto lock = time_after_previous_cleanup_parts.compareAndRestartDeferred(
                static_cast<double>((*storage_settings)[MergeTreeSetting::merge_tree_clear_old_parts_interval_seconds])))
        {
            /// Each helper below lists and deletes on the shared object storage and can run long on
            /// its own — in particular `clearOldPartsFromFilesystem` has an internal pause point
            /// (`storage_merge_tree_background_clear_old_parts_pause`). Re-check lease freshness
            /// before each one so that if an earlier helper consumes most of
            /// `leader_election_session_timeout` and another node legitimately takes over, the
            /// remaining destructive helpers fail closed instead of running as a stale leader.
            cleaned_parts += storage.clearOldPartsFromFilesystem(/* force */ false, /* with_pause_point */ true);
            if (storage.canRunDestructiveCleanup())
                cleaned_other += storage.clearOldMutations();
            if (storage.canRunDestructiveCleanup())
                cleaned_part_like += storage.clearEmptyParts();
            if (storage.canRunDestructiveCleanup())
                cleaned_part_like += storage.clearUnusedPatchParts();
            if (storage.canRunDestructiveCleanup())
                cleaned_part_like += storage.unloadPrimaryKeysAndClearCachesOfOutdatedParts();
        }
    }

    constexpr Float32 parts_number_amplification = 1.3f; /// Assuming we merge 4-5 parts each time
    Float32 cleaned_inserted_parts = static_cast<Float32>(cleaned_parts) / parts_number_amplification;
    return cleaned_inserted_parts + static_cast<Float32>(cleaned_part_like) + static_cast<Float32>(cleaned_other);
}

}
