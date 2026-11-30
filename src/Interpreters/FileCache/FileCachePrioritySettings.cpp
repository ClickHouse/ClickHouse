#include <Interpreters/FileCache/FileCachePrioritySettings.h>

#include <Interpreters/FileCache/FileCacheSettings.h>

namespace DB
{

namespace FileCacheSetting
{
    extern const FileCacheSettingsNonZeroUInt64 invalidated_entries_cleanup_threshold;
    extern const FileCacheSettingsNonZeroUInt64 invalidated_entries_cleanup_interval_ms;
    extern const FileCacheSettingsNonZeroUInt64 invalidated_entries_cleanup_remove_batch;
}

FileCachePrioritySettings::FileCachePrioritySettings(const FileCacheSettings & settings)
    : invalidated_entries_removal_threshold(settings[FileCacheSetting::invalidated_entries_cleanup_threshold])
    , invalidated_entries_removal_interval(settings[FileCacheSetting::invalidated_entries_cleanup_interval_ms].value)
    , invalidated_entries_removal_max_batch(settings[FileCacheSetting::invalidated_entries_cleanup_remove_batch])
{
}

}
