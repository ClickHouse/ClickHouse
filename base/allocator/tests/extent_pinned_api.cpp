/// Pinned extents through the public API of the fully initialized allocator (the test links API.cpp, whose
/// constructor initializes the allocator with `MALLOC_CONF` from the environment). A custom extent alloc hook ORs
/// `EXTENT_ALLOC_FLAG_PINNED` into the returned address; the allocator must strip it, keep the extent out of the
/// decay/purge pipeline and reuse it preferentially. Ports of the main cases of jemalloc's
/// `test/unit/extent_alloc_flags.c`, plus the alignment of aligned allocations from a tagging hook.

#include <allocator/Arena.h>
#include <allocator/Arenas.h>
#include <allocator/ExtentHooks.h>
#include <allocator/SizeClasses.h>

#include "Test.h"

#include <cstdint>
#include <cstdio>
#include <cstring>

extern "C" {
#include <jemalloc/jemalloc_defs.h>
#include <jemalloc/jemalloc_macros.h>
#include <jemalloc/jemalloc_protos.h>
}

using namespace jemalloc;

namespace
{

extent_hooks_t * defaultHooks()
{
    return const_cast<extent_hooks_t *>(&extent_hooks_default_extent_hooks);
}

void * pinnedExtentAlloc(extent_hooks_t *, void * new_addr, size_t size, size_t alignment, bool * zero, bool * commit, unsigned arena_idx)
{
    extent_hooks_t * hooks = defaultHooks();
    void * result = hooks->alloc(hooks, new_addr, size, alignment, zero, commit, arena_idx);
    if (result == nullptr)
        return nullptr;
    if (!*commit)
    {
        if (hooks->commit != nullptr && hooks->commit(hooks, result, size, 0, size, arena_idx))
        {
            hooks->dalloc(hooks, result, size, *commit, arena_idx);
            return nullptr;
        }
        *commit = true;
    }
    return reinterpret_cast<void *>(reinterpret_cast<uintptr_t>(result) | EXTENT_ALLOC_FLAG_PINNED);
}

unsigned pinned_split_calls = 0;
unsigned pinned_destroy_calls = 0;
size_t pinned_destroy_bytes = 0;

bool pinnedExtentSplit(extent_hooks_t *, void * addr, size_t size, size_t size_a, size_t size_b, bool committed, unsigned arena_idx)
{
    ++pinned_split_calls;
    extent_hooks_t * hooks = defaultHooks();
    return hooks->split(hooks, addr, size, size_a, size_b, committed, arena_idx);
}

bool pinnedExtentMerge(extent_hooks_t *, void * addr_a, size_t size_a, void * addr_b, size_t size_b, bool committed, unsigned arena_idx)
{
    extent_hooks_t * hooks = defaultHooks();
    return hooks->merge(hooks, addr_a, size_a, addr_b, size_b, committed, arena_idx);
}

void pinnedExtentDestroy(extent_hooks_t *, void * addr, size_t size, bool committed, unsigned arena_idx)
{
    ++pinned_destroy_calls;
    pinned_destroy_bytes += size;
    extent_hooks_t * hooks = defaultHooks();
    hooks->destroy(hooks, addr, size, committed, arena_idx);
}

/// No dalloc (forces retain), no commit/decommit/purge: pinned memory is never reclaimed.
extent_hooks_t pinned_hooks = {
    pinnedExtentAlloc,
    nullptr,
    pinnedExtentDestroy,
    nullptr,
    nullptr,
    nullptr,
    nullptr,
    pinnedExtentSplit,
    pinnedExtentMerge,
};

unsigned createPinnedArena()
{
    pinned_split_calls = 0;
    pinned_destroy_calls = 0;
    pinned_destroy_bytes = 0;
    unsigned arena_idx = 0;
    size_t size = sizeof(arena_idx);
    extent_hooks_t * hooks = &pinned_hooks;
    REQUIRE(je_mallctl("arenas.create", &arena_idx, &size, &hooks, sizeof(hooks)) == 0);
    return arena_idx;
}

void arenaControl(unsigned arena_idx, const char * operation)
{
    char name[64];
    std::snprintf(name, sizeof(name), "arena.%u.%s", arena_idx, operation);
    CHECK_EQ(je_mallctl(name, nullptr, nullptr, nullptr, 0), 0);
}

size_t arenaStat(unsigned arena_idx, const char * stat)
{
    uint64_t epoch = 1;
    size_t epoch_size = sizeof(epoch);
    CHECK_EQ(je_mallctl("epoch", &epoch, &epoch_size, &epoch, sizeof(epoch)), 0);
    char name[64];
    std::snprintf(name, sizeof(name), "stats.arenas.%u.%s", arena_idx, stat);
    size_t value = 0;
    size_t size = sizeof(value);
    CHECK_EQ(je_mallctl(name, &value, &size, nullptr, 0), 0);
    return value;
}

size_t pinnedPages(unsigned arena_idx)
{
    Arena * arena = arenaGet(nullptr, arena_idx, false);
    REQUIRE(arena != nullptr);
    return arena->page_allocator_shard.page_allocator.extent_cache_pinned.numPagesGet();
}

}

TEST(ExtentPinned, AlignedAllocationStripsFlag)
{
    unsigned arena_idx = createPinnedArena();
    constexpr size_t alignment = 65536;
    void * p = je_mallocx(2 * 1024 * 1024, MALLOCX_ARENA(arena_idx) | MALLOCX_TCACHE_NONE | MALLOCX_ALIGN(alignment));
    REQUIRE(p != nullptr);
    CHECK_EQ(reinterpret_cast<uintptr_t>(p) % alignment, uintptr_t(0));
    std::memset(p, 1, 2 * 1024 * 1024);
    je_dallocx(p, MALLOCX_TCACHE_NONE);
    arenaControl(arena_idx, "destroy");
}

TEST(ExtentPinned, Stats)
{
    unsigned arena_idx = createPinnedArena();
    void * p = je_mallocx(PAGE * 4, MALLOCX_ARENA(arena_idx) | MALLOCX_TCACHE_NONE);
    REQUIRE(p != nullptr);
    je_dallocx(p, MALLOCX_TCACHE_NONE);

    /// The freed extent stays in the pinned cache: it is not dirty (no decay) and counts as mapped.
    size_t pinned = arenaStat(arena_idx, "pinned");
    CHECK(pinned > 0);
    CHECK_EQ(arenaStat(arena_idx, "pdirty"), size_t(0));
    CHECK(arenaStat(arena_idx, "mapped") >= pinned);

    /// Decay and purge do not touch pinned extents.
    arenaControl(arena_idx, "purge");
    CHECK_EQ(arenaStat(arena_idx, "pinned"), pinned);
    arenaControl(arena_idx, "destroy");
}

TEST(ExtentPinned, Reuse)
{
    unsigned arena_idx = createPinnedArena();
    int flags = MALLOCX_ARENA(arena_idx) | MALLOCX_TCACHE_NONE;
    void * p1 = je_mallocx(PAGE * 2, flags);
    REQUIRE(p1 != nullptr);
    je_dallocx(p1, MALLOCX_TCACHE_NONE);
    void * p2 = je_mallocx(PAGE * 2, flags);
    /// The pinned extent is reused at the same address.
    CHECK(p1 == p2);
    je_dallocx(p2, MALLOCX_TCACHE_NONE);
    arenaControl(arena_idx, "destroy");
}

TEST(ExtentPinned, Shrink)
{
    unsigned arena_idx = createPinnedArena();
    int flags = MALLOCX_ARENA(arena_idx) | MALLOCX_TCACHE_NONE;
    void * p = je_mallocx(SIZE_CLASS_LARGE_MIN_CLASS * 4, flags);
    REQUIRE(p != nullptr);
    unsigned split_calls_before = pinned_split_calls;
    void * shrunk = je_rallocx(p, SIZE_CLASS_LARGE_MIN_CLASS, flags);
    REQUIRE(shrunk != nullptr);
    CHECK(pinned_split_calls > split_calls_before);
    /// The trail goes to the pinned cache.
    CHECK(pinnedPages(arena_idx) > 0);
    je_dallocx(shrunk, MALLOCX_TCACHE_NONE);
    arenaControl(arena_idx, "destroy");
}

TEST(ExtentPinned, Realloc)
{
    unsigned arena_idx = createPinnedArena();
    int flags = MALLOCX_ARENA(arena_idx) | MALLOCX_TCACHE_NONE;
    /// Reallocs within the large-class range shrink/grow in place.
    void * p = je_mallocx(SIZE_CLASS_LARGE_MIN_CLASS * 7, flags);
    REQUIRE(p != nullptr);
    void * original = p;
    p = je_rallocx(p, SIZE_CLASS_LARGE_MIN_CLASS * 3, flags);
    CHECK(p == original);
    p = je_rallocx(p, SIZE_CLASS_LARGE_MIN_CLASS * 6, flags);
    CHECK(p == original);
    je_dallocx(p, MALLOCX_TCACHE_NONE);
    arenaControl(arena_idx, "destroy");
}

TEST(ExtentPinned, ResetAndDestroy)
{
    unsigned arena_idx = createPinnedArena();
    int flags = MALLOCX_ARENA(arena_idx) | MALLOCX_TCACHE_NONE;
    size_t total = 0;
    for (int i = 0; i < 4; ++i)
    {
        REQUIRE(je_mallocx(SIZE_CLASS_LARGE_MIN_CLASS * (i + 1), flags) != nullptr);
        total += SIZE_CLASS_LARGE_MIN_CLASS * (i + 1);
    }

    /// Reset returns the live allocations to the caches without destroying anything: pinned extents stay pinned.
    arenaControl(arena_idx, "reset");
    CHECK_EQ(pinned_destroy_calls, 0u);
    CHECK(pinnedPages(arena_idx) > 0);
    void * p = je_mallocx(SIZE_CLASS_LARGE_MIN_CLASS, flags);
    REQUIRE(p != nullptr);
    je_dallocx(p, MALLOCX_TCACHE_NONE);

    /// Destroy hands everything back to the destroy hook.
    arenaControl(arena_idx, "destroy");
    CHECK(pinned_destroy_calls > 0);
    CHECK(pinned_destroy_bytes >= total);
}
