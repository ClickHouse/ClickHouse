#pragma once

#include <cstddef>
#include <optional>

namespace DB::JemallocCacheArena
{

/// Enable or disable the dedicated cache arena. Must be called before any allocation.
/// When disabled, getArenaIndex() returns 0 (default arena) and purge() is a no-op.
void setEnabled(bool value);

/// Whether the dedicated cache arena is enabled.
bool isEnabled();

/// Returns the jemalloc arena index dedicated to cache allocations
/// (mark cache, uncompressed cache, etc.).
/// Creates the arena on first call (thread-safe via Meyers singleton).
/// Returns 0 (meaning "use default arena selection") if disabled or jemalloc is not available.
unsigned getArenaIndex();

/// Arena index if the arena has already been created, `std::nullopt` otherwise.
/// Unlike `getArenaIndex`, never creates the arena — for read-only inspection
/// paths (e.g. system tables) that must not mutate allocator state or throw.
std::optional<unsigned> tryGetCreatedArenaIndex();

/// Returns the jemalloc arena index for the large column buffers the columns cache keeps.
/// The arena backs new extents of at least one transparent huge page with huge pages
/// (aligned to the huge page and `MADV_HUGEPAGE`), so filling the cache does not fault
/// in every 4 KiB page of each cached granule. Allocations route here for a bounded scope
/// via `ScopedJemallocThreadArena`. Creates the arena on first call. Returns 0 ("use default
/// arena selection") if the cache arena is disabled, huge pages are not available or jemalloc
/// is not available.
unsigned getHugePageArenaIndex();

/// `getHugePageArenaIndex` for a buffer of `bytes`, but 0 for a buffer smaller than a huge page.
/// A small buffer would get memory advised for huge pages there as well, since jemalloc grows the
/// arena by extents of at least a huge page, but routing to the arena costs two `thread.arena`
/// calls, each moving the thread cache from one arena to the other: for the small columns copied
/// per granule, that costs more than the huge pages save.
unsigned getHugePageArenaIndex(size_t bytes);

/// Purge dirty pages only in the cache arena, returning memory to the OS.
/// No-op if disabled or jemalloc is not available.
void purge();

}
