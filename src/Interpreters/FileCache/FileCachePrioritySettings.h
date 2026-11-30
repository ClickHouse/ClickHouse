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

    /// Invalidated entries are removed once the queue has this many of them, or once per interval.
    size_t invalidated_entries_removal_threshold = 0;
    std::chrono::milliseconds invalidated_entries_removal_interval{0};
    size_t invalidated_entries_removal_max_batch = 0;
};

}
