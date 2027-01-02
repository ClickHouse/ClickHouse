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
    extern const FileCacheSettingsBool lru_batch_priority_increase;
    extern const FileCacheSettingsNonZeroUInt64 lru_batch_priority_increase_max_applied_per_lock;
    extern const FileCacheSettingsNonZeroUInt64 lru_batch_priority_increase_max_delay_ms;
    extern const FileCacheSettingsNonZeroUInt64 lru_batch_priority_increase_buffer_size;
}

FileCachePrioritySettings::FileCachePrioritySettings(const FileCacheSettings & settings)
    : batch_priority_increase_buffer_size(settings[FileCacheSetting::lru_batch_priority_increase_buffer_size])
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
    batch_priority_increase_enabled.store(settings[FileCacheSetting::lru_batch_priority_increase], std::memory_order_relaxed);
    batch_priority_increase_max_applied_per_lock.store(settings[FileCacheSetting::lru_batch_priority_increase_max_applied_per_lock], std::memory_order_relaxed);
    batch_priority_increase_max_delay.store(
        saturatedMilliseconds(settings[FileCacheSetting::lru_batch_priority_increase_max_delay_ms].value), std::memory_order_relaxed);
}

}
