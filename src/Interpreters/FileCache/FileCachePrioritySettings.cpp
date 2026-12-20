#include <Interpreters/FileCache/FileCachePrioritySettings.h>

#include <Interpreters/FileCache/FileCacheSettings.h>
#include <Common/saturatedDuration.h>

namespace DB
{

namespace FileCacheSetting
{
    extern const FileCacheSettingsNonZeroUInt64 invalidated_entries_cleanup_threshold;
    extern const FileCacheSettingsNonZeroUInt64 invalidated_entries_cleanup_interval_ms;
    extern const FileCacheSettingsNonZeroUInt64 invalidated_entries_cleanup_remove_batch;
}

FileCachePrioritySettings::FileCachePrioritySettings(const FileCacheSettings & settings)
{
    set(settings);
}

void FileCachePrioritySettings::set(const FileCacheSettings & settings)
{
    invalidated_entries_cleanup_threshold.store(settings[FileCacheSetting::invalidated_entries_cleanup_threshold], std::memory_order_relaxed);
    /// Capped, so that adding the interval to a time point cannot overflow.
    invalidated_entries_cleanup_interval.store(
        saturatedMilliseconds(settings[FileCacheSetting::invalidated_entries_cleanup_interval_ms].value), std::memory_order_relaxed);
    invalidated_entries_cleanup_max_batch.store(settings[FileCacheSetting::invalidated_entries_cleanup_remove_batch], std::memory_order_relaxed);
}

}
