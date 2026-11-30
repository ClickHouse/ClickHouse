#pragma once

#include <atomic>
#include <chrono>
#include <base/types.h>

namespace DB
{

struct FileCacheSettings;

/// The settings which a priority queue reads, taken from the settings of its cache. Owned by `FileCache`, which
/// changes them on a settings reload while the queues read them.
struct FileCachePrioritySettings
{
    explicit FileCachePrioritySettings(const FileCacheSettings & settings);

    void set(const FileCacheSettings & settings);

    /// Invalidated entries are cleaned up when a queue has `threshold` of them or when `interval` has passed since
    /// the last cleanup. One cleanup takes at most `max_batch` entries.
    std::atomic<size_t> invalidated_entries_cleanup_threshold;
    std::atomic<std::chrono::milliseconds> invalidated_entries_cleanup_interval;
    std::atomic<size_t> invalidated_entries_cleanup_max_batch;

    /// Not reloadable, so `set` keeps it.
    const std::chrono::milliseconds priority_increase_max_delay;
};

}
