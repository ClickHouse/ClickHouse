#pragma once

#include <chrono>
#include <base/types.h>

namespace DB
{

struct FileCacheSettings;

/// The settings which a priority queue reads, taken from the settings of its cache.
struct FileCachePrioritySettings
{
    FileCachePrioritySettings() = default;
    explicit FileCachePrioritySettings(const FileCacheSettings & settings);

    /// Invalidated entries are cleaned up when a queue has `threshold` of them or when `interval` has passed since
    /// the last cleanup. One cleanup takes at most `max_batch` entries.
    size_t invalidated_entries_cleanup_threshold = 0;
    std::chrono::milliseconds invalidated_entries_cleanup_interval{0};
    size_t invalidated_entries_cleanup_max_batch = 0;
};

}
