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

void IFileCachePriority::registerMaintenanceJobs(FileCacheMaintenanceTask & task, const InvalidatedEntriesRemovalSettings & settings)
{
    if (maintenance_jobs_registered)
        throw Exception(ErrorCodes::LOGICAL_ERROR, "Maintenance jobs of a filesystem cache priority are registered twice");
    maintenance_jobs_registered = true;

    invalidated_entries_removal_settings = settings;
    /// So that the first removal waits for a whole interval.
    last_invalidated_entries_removal_time = FileCacheMaintenanceTask::Clock::now();
    task.addJob("remove invalidated entries", [this](MaintenanceTimePoint now) { return removeInvalidatedEntriesIfDue(now); });
    setMaintenanceTask(task, settings.threshold);
}

void IFileCachePriority::setMaintenanceTask(FileCacheMaintenanceTask & task, size_t threshold)
{
    invalidated_entries_removal_threshold.store(threshold, std::memory_order_relaxed);
    maintenance_task = &task;
}

void IFileCachePriority::passMaintenanceTaskTo(IFileCachePriority & inner_priority) const
{
    if (maintenance_task)
        inner_priority.setMaintenanceTask(*maintenance_task, invalidated_entries_removal_threshold.load(std::memory_order_relaxed));
}

void IFileCachePriority::wakeMaintenanceTaskIfInvalidatedEntriesReached(size_t invalidated_entries_count) const
{
    const size_t threshold = invalidated_entries_removal_threshold.load(std::memory_order_relaxed);
    if (maintenance_task && threshold && invalidated_entries_count == threshold)
        maintenance_task->wake();
}

IFileCachePriority::MaintenanceTimePoint IFileCachePriority::removeInvalidatedEntriesIfDue(MaintenanceTimePoint now)
{
    /// Each queue wakes the task at its own threshold, while this compares the count of all queues of the priority.
    const auto & settings = invalidated_entries_removal_settings;
    if (getInvalidatedEntriesCountApprox() < settings.threshold && now - last_invalidated_entries_removal_time < settings.interval)
        return last_invalidated_entries_removal_time + settings.interval;

    last_invalidated_entries_removal_time = now;
    Stopwatch watch;
    size_t removed_entries = 0;
    try
    {
        removed_entries = removeInvalidatedEntries(settings.max_batch);
    }
    catch (...)
    {
        /// Not retried earlier than the next interval.
        tryLogCurrentException(__PRETTY_FUNCTION__);
    }
    ProfileEvents::increment(ProfileEvents::FilesystemCacheInvalidatedEntriesCleanupThreadWorkMilliseconds, watch.elapsedMilliseconds());

    /// A full batch likely means that there is more to remove.
    return removed_entries == settings.max_batch ? now : now + settings.interval;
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
