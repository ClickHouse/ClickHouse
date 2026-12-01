#pragma once

#include <atomic>
#include <chrono>
#include <base/types.h>

namespace DB
{

struct FileCacheSettings;

/// The settings which a priority queue reads, taken from the settings of its cache. A settings reload changes them
/// while the queues read them.
struct FileCachePrioritySettings
{
    explicit FileCachePrioritySettings(const FileCacheSettings & settings);

    void set(const FileCacheSettings & settings);

    /// Invalidated entries are cleaned up when a queue has `threshold` of them or when `interval` has passed since
    /// the last cleanup. One cleanup takes at most `max_batch` entries.
    std::atomic<size_t> invalidated_entries_cleanup_threshold;
    std::atomic<std::chrono::milliseconds> invalidated_entries_cleanup_interval;
    std::atomic<size_t> invalidated_entries_cleanup_max_batch;

    /// Whether a hit records its priority increase so that increases are applied in batches, and the most increases
    /// applied under one lock of a queue.
    std::atomic<bool> batch_priority_increase_enabled;
    std::atomic<size_t> batch_priority_increase_max_batch_size;

    /// Not reloadable, so `set` keeps them.
    const std::chrono::milliseconds priority_increase_max_delay;
    const size_t priority_increase_buffer_size;
};

}
