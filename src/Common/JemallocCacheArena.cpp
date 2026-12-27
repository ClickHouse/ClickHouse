#include <Common/JemallocCacheArena.h>

#include "config.h"

#if USE_JEMALLOC

#include <jemalloc/jemalloc.h>

#include <Common/Exception.h>
#include <Common/Jemalloc.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>

#include <base/getPageSize.h>

#include <fmt/format.h>
#include <sys/mman.h>
#include <string>
#include <atomic>
#include <cstdint>

namespace ProfileEvents
{
    extern const Event MemoryAllocatorPurge;
    extern const Event MemoryAllocatorPurgeTimeMicroseconds;
}

namespace DB
{

namespace ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
}

}

namespace DB::JemallocCacheArena
{

std::atomic<bool> enabled{true};

namespace
{

/// Published after `arenas.create` succeeds; -1 while the arena does not exist.
/// Lets read-only inspection paths see the index without materializing the arena.
std::atomic<int64_t> created_index{-1};

/// The same for the arena of `getHugePageArenaIndex`.
std::atomic<int64_t> created_huge_page_index{-1};

unsigned createArena()
{
    unsigned arena_index = 0;
    size_t arena_index_size = sizeof(arena_index);
    int err = je_mallctl("arenas.create", &arena_index, &arena_index_size, nullptr, 0);
    if (err)
        throw DB::Exception(DB::ErrorCodes::CANNOT_ALLOCATE_MEMORY, "JemallocCacheArena: Failed to create jemalloc arena, error: {}", err);
    created_index.store(arena_index, std::memory_order_relaxed);
    return arena_index;
}

#if defined(MADV_HUGEPAGE)
/// The size of a transparent huge page (a PMD) with 4 KiB pages.
constexpr size_t huge_page_size = 2 * 1024 * 1024;

extent_hooks_t * default_extent_hooks = nullptr;
extent_hooks_t huge_page_extent_hooks;

/// New extents of at least a huge page are aligned to it and advised to be backed by huge pages:
/// a fresh 12 MiB column then costs 6 page faults instead of 3072. Everything else is jemalloc's
/// default, see `createHugePageArena`.
void * allocHugePageExtent(
    extent_hooks_t * /*extent_hooks*/, void * new_addr, size_t size, size_t alignment, bool * zero, bool * commit, unsigned arena_ind)
{
    const bool huge = new_addr == nullptr && size >= huge_page_size;
    if (huge && alignment < huge_page_size)
        alignment = huge_page_size;
    void * addr = default_extent_hooks->alloc(default_extent_hooks, new_addr, size, alignment, zero, commit, arena_ind);
    if (addr && huge)
        ::madvise(addr, size, MADV_HUGEPAGE);
    return addr;
}
#endif

unsigned createHugePageArena()
{
#if defined(MADV_HUGEPAGE)
    /// Transparent huge pages of `huge_page_size` exist only with 4 KiB pages.
    if (::getPageSize() != 4096)
        return 0;

    size_t hooks_size = sizeof(default_extent_hooks);
    int err = je_mallctl("arena.0.extent_hooks", &default_extent_hooks, &hooks_size, nullptr, 0);
    if (err || !default_extent_hooks)
        throw DB::Exception(DB::ErrorCodes::CANNOT_ALLOCATE_MEMORY, "JemallocCacheArena: Failed to get the default extent hooks, error: {}", err);
    huge_page_extent_hooks = *default_extent_hooks;
    huge_page_extent_hooks.alloc = allocHugePageExtent;
    /// Never unmap: retain unused extents as jemalloc does with its default hooks (`retain`).
    huge_page_extent_hooks.dalloc = nullptr;

    unsigned arena_index = 0;
    size_t arena_index_size = sizeof(arena_index);
    extent_hooks_t * hooks = &huge_page_extent_hooks;
    err = je_mallctl("arenas.create", &arena_index, &arena_index_size, &hooks, sizeof(hooks));
    if (err)
        throw DB::Exception(DB::ErrorCodes::CANNOT_ALLOCATE_MEMORY, "JemallocCacheArena: Failed to create the huge page arena, error: {}", err);
    created_huge_page_index.store(arena_index, std::memory_order_relaxed);
    return arena_index;
#else
    return 0;
#endif
}

}

unsigned getHugePageArenaIndex()
{
    if (!enabled.load(std::memory_order_relaxed))
        return 0;

    static unsigned index = createHugePageArena();
    return index;
}

unsigned getHugePageArenaIndex([[maybe_unused]] size_t bytes)
{
#if defined(MADV_HUGEPAGE)
    if (bytes >= huge_page_size)
        return getHugePageArenaIndex();
#endif
    return 0;
}

void setEnabled(bool value)
{
    chassert(created_index.load(std::memory_order_relaxed) < 0 || value);
    enabled.store(value, std::memory_order_relaxed);
}

bool isEnabled()
{
    return enabled.load(std::memory_order_relaxed);
}

unsigned getArenaIndex()
{
    if (!enabled.load(std::memory_order_relaxed))
        return 0;

    static unsigned index = createArena();
    return index;
}

std::optional<unsigned> tryGetCreatedArenaIndex()
{
    int64_t index = created_index.load(std::memory_order_relaxed);
    if (index < 0)
        return std::nullopt;
    return static_cast<unsigned>(index);
}

void purge()
{
    if (!enabled.load(std::memory_order_relaxed))
        return;

    static Jemalloc::MibCache<unsigned> purge_mib(fmt::format("arena.{}.purge", getArenaIndex()).c_str());

    Stopwatch watch;
    purge_mib.run();

    /// The columns the columns cache keeps are in the huge page arena.
    if (int64_t huge_page_index = created_huge_page_index.load(std::memory_order_relaxed); huge_page_index > 0)
    {
        static Jemalloc::MibCache<unsigned> huge_page_purge_mib(fmt::format("arena.{}.purge", huge_page_index).c_str());
        huge_page_purge_mib.run();
    }

    ProfileEvents::increment(ProfileEvents::MemoryAllocatorPurge);
    ProfileEvents::increment(ProfileEvents::MemoryAllocatorPurgeTimeMicroseconds, watch.elapsedMicroseconds());
}

}

#else

namespace DB::JemallocCacheArena
{

void setEnabled(bool) {}
bool isEnabled() { return false; }
unsigned getArenaIndex() { return 0; }
unsigned getHugePageArenaIndex() { return 0; }
unsigned getHugePageArenaIndex(size_t) { return 0; }
std::optional<unsigned> tryGetCreatedArenaIndex() { return std::nullopt; }
void purge() {}

}

#endif
