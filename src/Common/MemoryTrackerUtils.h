#pragma once

#include <memory>
#include <optional>
#include <string_view>
#include <base/types.h>
#include <Common/MemoryTracker.h>

/// What the current query can still allocate under the strictest hard limit of the query, user or server, counting the
/// releasable page cache as free. None without a limit, or outside a query.
std::optional<UInt64> getAvailableMemoryForSpilling();

/// The query memory threshold at which an operator spills to disk, from its absolute setting `max_bytes` and
/// its ratio setting `max_bytes_ratio`, where 0 disables either. The ratio applies to the memory available
/// under the strictest query (`max_memory_usage`), user or server limit, where the userspace page cache above
/// its minimum size counts as available because the server tracker evicts it on demand, and has no effect
/// without such a limit. When both apply, the smaller threshold is used. An enabled ratio gives at least one
/// byte, because 0 disables spilling. `ratio_setting_name` names the ratio setting in the error for a ratio
/// outside [0, 1) and in the log.
size_t getMaxBytesBeforeExternalProcessing(size_t max_bytes, double max_bytes_ratio, std::string_view ratio_setting_name);

/// Memory the current thread can still allocate before the strictest hard limit of its query, user or the server; none if no limit is set.
std::optional<UInt64> getCurrentQueryAvailableMemory();

/// Snapshot of allocation headroom under the current query, user and server hard limits, including this
/// thread's deferred allocations and the server's RSS limit check. It does not reserve memory against concurrent allocations.
std::optional<UInt64> getCurrentQueryAvailableMemoryForAllocation();

/// Return current query tracked memory usage
Int64 getCurrentQueryMemoryUsage();

/// The current query deliberately leaves memory to something that outlives it (e.g. the data of an in-memory table).
void setCurrentQueryMemoryDriftExpected();

/// `size` bytes the current query allocated now belong to the server, see `MemoryTracker::handOverToServer`.
void handOverCurrentQueryMemoryToServer(Int64 size);

/// The tracker of the user the current thread's memory is charged to, or `nullptr`.
MemoryTracker * getCurrentUserMemoryTracker();

/// Create a memory tracker under the current query memory tracker.
std::unique_ptr<MemoryTracker> tryCreateMemoryTrackerUnderCurrentQuery(VariableContext level = VariableContext::Thread);

/// The server memory limit minus tracked memory, or `nullopt` if no server memory limit is set.
std::optional<Int64> getServerFreeMemory();

/// Limit number of threads based on free memory (see `getServerFreeMemory`).
/// If free memory is less than threads * min_free_per_thread,
/// returns the number of threads that fit, but at least 1.
/// Returns max_threads unchanged if min_free_per_thread is 0 or free_memory is `nullopt`.
size_t getMaxThreadsForFreeMemory(size_t max_threads, UInt64 min_free_per_thread, std::optional<Int64> free_memory);
