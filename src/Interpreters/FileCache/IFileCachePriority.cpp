#include <Interpreters/FileCache/IFileCachePriority.h>
#include <Interpreters/FileCache/FileCacheMaintenanceTask.h>
#include <Interpreters/FileCache/EvictionCandidates.h>
#include <Interpreters/FileCache/Metadata.h>
#include <Interpreters/FileCache/FileSegmentInfo.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/logger_useful.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>

namespace ProfileEvents
{
    extern const Event FilesystemCacheInvalidatedEntriesCleanupThreadWorkMilliseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int LOGICAL_ERROR;
    extern const int NOT_IMPLEMENTED;
}

IFileCachePriority::IFileCachePriority(QueueType queue_type_, size_t max_size_, size_t max_elements_)
    : queue_type(queue_type_), max_size(max_size_), max_elements(max_elements_)
{
}

void IFileCachePriority::registerMaintenanceJobs(FileCacheMaintenanceTask & task, const FileCachePrioritySettings & settings)
{
    setMaintenanceTask(task, settings);
    task.addJob(
        "clean up invalidated entries",
        [this](MaintenanceTimePoint now, MaintenanceTimePoint & next_due_time) { cleanUpInvalidatedEntriesIfDue(now, next_due_time); });
    task.addJob(
        "apply priority increases",
        [this](MaintenanceTimePoint now, MaintenanceTimePoint & next_due_time) { applyPriorityIncreasesIfDue(now, next_due_time); });
}

void IFileCachePriority::setMaintenanceTask(FileCacheMaintenanceTask & task, const FileCachePrioritySettings & settings)
{
    priority_settings = &settings;
    maintenance_task = &task;
    wake_maintenance_task = [&task] { task.wake(); };
}

void IFileCachePriority::cleanUpInvalidatedEntriesIfDue(MaintenanceTimePoint now, MaintenanceTimePoint & next_due_time)
{
    const auto interval = priority_settings->invalidated_entries_cleanup_interval.load(std::memory_order_relaxed);
    const auto max_batch = priority_settings->invalidated_entries_cleanup_max_batch.load(std::memory_order_relaxed);
    /// Computed from the current interval, so that a reloaded interval applies at the next `wake`.
    const auto interval_due_time = last_invalidated_entries_cleanup_time + interval;
    if (getInvalidatedEntriesCountApprox() < priority_settings->invalidated_entries_cleanup_threshold.load(std::memory_order_relaxed)
        && now < next_due_time && now < interval_due_time)
    {
        next_due_time = interval_due_time;
        return;
    }

    last_invalidated_entries_cleanup_time = now;
    next_due_time = now + interval;
    Stopwatch watch;
    const size_t removed_entries = removeInvalidatedEntries(max_batch);
    ProfileEvents::increment(ProfileEvents::FilesystemCacheInvalidatedEntriesCleanupThreadWorkMilliseconds, watch.elapsedMilliseconds());

    /// A full batch likely means that there is more to remove.
    if (removed_entries == max_batch)
        next_due_time = now;
}

void IFileCachePriority::applyPriorityIncreasesIfDue(MaintenanceTimePoint now, MaintenanceTimePoint & next_due_time)
{
    /// The first increase after an apply wakes the task, so with nothing pending the job waits for that. The apply resets
    /// that wake, which a hit applying a full buffer by itself leaves set.
    if (!getPendingPriorityIncreasesApprox())
    {
        next_due_time = FileCacheMaintenanceTask::never;
        applyAllPendingPriorityIncreases();
        return;
    }

    /// The maximum delay starts with the first increase since the last apply.
    if (next_due_time == FileCacheMaintenanceTask::never)
        next_due_time = now + priority_settings->priority_increase_max_delay;
    if (now < next_due_time && !hasHalfFullPriorityIncreasesBufferApprox())
        return;

    next_due_time = FileCacheMaintenanceTask::never;
    applyAllPendingPriorityIncreases();
}

IFileCachePriority::Entry::Entry(
    const Key & key_,
    size_t offset_,
    size_t size_,
    KeyMetadataPtr key_metadata_,
    State initial_state)
    : key(key_)
    , offset(offset_)
    , key_metadata(key_metadata_)
    , size(key_metadata_ && key_metadata_->useRealDiskSize() ? key_metadata_->alignFileSize(size_) : size_)
    , state(initial_state)
{
}

IFileCachePriority::Entry::Entry(const Entry & other)
    : key(other.key)
    , offset(other.offset)
    , key_metadata(other.key_metadata)
    , size(other.size.load())
{
}

std::string IFileCachePriority::Entry::toString(const std::string & prefix) const
{
    return fmt::format(
        "{}{}:{}:{} (state: {})",
        prefix, key, offset, size.load(),
        magic_enum::enum_name(state.load(std::memory_order_relaxed)));
}

KeyMetadataPtr IFileCachePriority::Entry::getKeyMetadata() const
{
    auto locked = key_metadata.lock();
    if (!locked)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Key metadata is expired for entry {}", toString());
    return locked;
}

void IFileCachePriority::check(const CacheStateGuard::Lock & lock) const
{
    if ((max_size != 0 && getSize(lock) > max_size) || (max_elements != 0 && getElementsCount(lock) > max_elements))
    {
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cache limits violated. "
                        "{}", getStateInfoForLog(lock));
    }

    if (getSize(lock) > (1ull << 63) || getElementsCount(lock) > (1ull << 63))
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Cache became inconsistent. There must be a bug");
}

std::unordered_map<std::string, IFileCachePriority::UsageStat> IFileCachePriority::getUsageStatPerClient()
{
    throw Exception(
        ErrorCodes::NOT_IMPLEMENTED,
        "getUsageStatPerClient() is not implemented for {} policy",
        magic_enum::enum_name(getType()));
}

IFileCachePriority::IPriorityDump::IPriorityDump() = default;
IFileCachePriority::IPriorityDump::~IPriorityDump() = default;

IFileCachePriority::IPriorityDump::IPriorityDump(const std::vector<FileSegmentInfo> & infos_)
    : infos(infos_)
{
}

void IFileCachePriority::IPriorityDump::merge(const IPriorityDump & other)
{
    infos.insert(infos.end(), other.infos.begin(), other.infos.end());
}

}
