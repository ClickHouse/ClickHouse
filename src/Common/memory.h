#pragma once

#include <cstdlib>
#include <new>
#include <base/defines.h>

#include <Common/AllocationInterceptors.h>
#include <Common/Concepts.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/MemoryTrackerUntrackedAllocationsBlockerInThread.h>

/// Emscripten's libc++ defines `_GNU_SOURCE`, and its musl-derived libc does declare
/// `malloc_usable_size` in `<malloc.h>` - it just does not get pulled in by anything else,
/// so it has to be included explicitly for the unsized-delete accounting path below.
#if defined(OS_LINUX) || defined(OS_WASM)
#    include <malloc.h>
#elif defined(OS_DARWIN)
#    include <malloc/malloc.h>
#endif

/// Guard pages interface.
///
/// Uses MADV_GUARD_INSTALL/MADV_GUARD_REMOVE (since Linux 6.13+) which does
/// not splits VMA (unlike mprotect()), or fallback to mprotect()
///
/// Uses MADV_GUARD_INSTALL if available, or mprotect() if not
void memoryGuardInstall(void *addr, size_t len);
/// Uses MADV_GUARD_REMOVE if available, or mprotect() if not
void memoryGuardRemove(void *addr, size_t len);
/// Whether the guard pages are installed with `MADV_GUARD_INSTALL`.
/// Such a guard page does not split the mapping: it does not count against `vm.max_map_count`,
/// and installing it does not take the lock of the address space for writing.
///
/// The first calls ask the kernel, and throw if there is no memory to do that.
/// Once a guard page is installed, the answer is known, so the removal of the guard page does not ask.
bool memoryGuardIsLightweight();

namespace Memory
{

inline ALWAYS_INLINE size_t alignToSizeT(std::align_val_t align) noexcept
{
    return static_cast<size_t>(align);
}

inline ALWAYS_INLINE size_t alignUp(size_t size, size_t align) noexcept
{
    return (size + align - 1) / align * align;
}

#if USE_JEMALLOC
/// `flags` argument of the jemalloc `*allocx` functions for an optional `operator new` alignment.
template <std::same_as<std::align_val_t>... TAlign>
requires DB::OptionalArgument<TAlign...>
inline ALWAYS_INLINE int jemallocFlags(TAlign... align [[maybe_unused]]) noexcept
{
    if constexpr (sizeof...(TAlign) == 1)
        return MALLOCX_ALIGN(alignToSizeT(align...));
    else
        return 0;
}
#endif

inline ALWAYS_INLINE void * newNoExcept(std::size_t size) noexcept
{
    return __real_malloc(size);
}

#if !USE_JEMALLOC
inline ALWAYS_INLINE size_t alignmentForAlignedNew(std::align_val_t align) noexcept
{
    size_t alignment = static_cast<size_t>(align);
    /// POSIX `aligned_alloc` requires alignment >= `sizeof(void *)` (strictly enforced on macOS).
    /// Mirror libc++'s `operator_new_aligned_impl` in `contrib/llvm-project/libcxx/src/new.cpp`.
    if (alignment < sizeof(void *))
        alignment = sizeof(void *);
    return alignment;
}
#endif

inline ALWAYS_INLINE void * newNoExcept(std::size_t size, std::align_val_t align) noexcept
{
#if USE_JEMALLOC
    /// Allocate with the same size and flags that `getActualAllocationSize` (`je_nallocx`) and `deleteSized`
    /// (`je_sdallocx`) use, so that the charged, credited and freed size classes are the same.
    /// Rounding `size` up to the alignment would give a larger size class for alignments above the page size.
    return je_mallocx(size ? size : 1, jemallocFlags(align));
#else
    size_t alignment = alignmentForAlignedNew(align);
#if defined(OS_WINDOWS)
    /// `alignedAlloc` would serve zero bytes with one anyway; doing it before rounding up keeps the
    /// size of the block equal to what `getActualAllocationSize` charged for it.
    if (size == 0)
        size = 1;
#endif
    return __real_aligned_alloc(alignment, alignUp(size, alignment));
#endif
}

inline ALWAYS_INLINE void deleteImpl(void * ptr) noexcept
{
    __real_free(ptr);
}

#if USE_JEMALLOC

template <std::same_as<std::align_val_t>... TAlign>
requires DB::OptionalArgument<TAlign...>
inline ALWAYS_INLINE void deleteSized(void * ptr, std::size_t size, TAlign... align) noexcept
{
    if (ptr == nullptr) [[unlikely]]
        return;

    je_sdallocx(ptr, size, jemallocFlags(align...));
}

#elif USE_ALT_ALLOCATOR

template <std::same_as<std::align_val_t>... TAlign>
requires DB::OptionalArgument<TAlign...>
inline ALWAYS_INLINE void deleteSized(void * ptr, std::size_t size, TAlign... align) noexcept
{
    if (ptr == nullptr) [[unlikely]]
        return;

    /// The aligned `operator new` requests the size rounded up to the alignment (see `newNoExcept`).
    if constexpr (sizeof...(TAlign) == 1)
    {
        size_t alignment = alignmentForAlignedNew(align...);
        alt_free_aligned_sized(ptr, alignUp(size, alignment), alignment);
    }
    else
        alt_free_sized(ptr, size);
}

#else

template <std::same_as<std::align_val_t>... TAlign>
requires DB::OptionalArgument<TAlign...>
inline ALWAYS_INLINE void deleteSized(void * ptr, std::size_t size [[maybe_unused]], TAlign... /* align */) noexcept
{
    __real_free(ptr);
}

#endif

template <std::same_as<std::align_val_t>... TAlign>
requires DB::OptionalArgument<TAlign...>
inline ALWAYS_INLINE size_t getActualAllocationSize(size_t size, TAlign... align [[maybe_unused]])
{
    size_t actual_size = size;

#if USE_JEMALLOC
    /// The nallocx() function allocates no memory, but it performs the same size computation as the mallocx() function
    /// @note je_mallocx() != je_malloc(). It's expected they don't differ much in allocation logic.
    size_t size_for_nallocx = size;
    if (size_for_nallocx == 0) [[unlikely]]
        size_for_nallocx = 1;

    actual_size = je_nallocx(size_for_nallocx, jemallocFlags(align...));
#elif defined(OS_WINDOWS)
    /// Charge exactly the size of the block `newNoExcept` requests, because that is what
    /// `alignedAllocationSize` reports back when an unsized `operator delete` frees it - and on
    /// Windows every `operator delete` is unsized. Zero bytes are served with one.
    if (actual_size == 0) [[unlikely]]
        actual_size = 1;

    if constexpr (sizeof...(TAlign) == 1)
        actual_size = alignUp(actual_size, alignmentForAlignedNew(align...));
#elif USE_ALT_ALLOCATOR
    /// The size of the size class, like `nallocx` of jemalloc.
    size_t size_for_good_size = size;
    if (size_for_good_size == 0) [[unlikely]]
        size_for_good_size = 1;

    if constexpr (sizeof...(TAlign) == 1)
        actual_size = alt_good_size(alignUp(size_for_good_size, alignmentForAlignedNew(align...)));
    else
        actual_size = alt_good_size(size_for_good_size);
#endif

    return actual_size;
}

/// Throwing variant — used by the throwing `operator new` overloads. The
/// tracker may raise `MEMORY_LIMIT_EXCEEDED` when the allocation size is at
/// least `min_allocation_size_to_throw_on_memory_limit`.
template <std::same_as<std::align_val_t>... TAlign>
requires DB::OptionalArgument<TAlign...>
inline ALWAYS_INLINE size_t trackMemory(std::size_t size, AllocationTrace & trace, TAlign... align)
{
    std::size_t actual_size = getActualAllocationSize(size, align...);
    trace = CurrentMemoryTracker::allocThrow(actual_size);
    return actual_size;
}

/// Nothrow variant — call sites spell it out via `std::nothrow`, matching the
/// standard `operator new(..., std::nothrow_t)` convention. The tracker never
/// raises through this path.
template <std::same_as<std::align_val_t>... TAlign>
requires DB::OptionalArgument<TAlign...>
inline ALWAYS_INLINE size_t trackMemory(std::size_t size, AllocationTrace & trace, std::nothrow_t, TAlign... align)
{
    std::size_t actual_size = getActualAllocationSize(size, align...);
    trace = CurrentMemoryTracker::allocNoThrow(actual_size);
    return actual_size;
}

/// We cannot throw from C API
template <std::same_as<std::align_val_t>... TAlign>
requires DB::OptionalArgument<TAlign...>
inline ALWAYS_INLINE size_t trackMemoryFromC(std::size_t size, AllocationTrace & trace, TAlign... align)
{
    [[maybe_unused]] MemoryTrackerUntrackedAllocationsBlockerInThread blocker;
    std::size_t actual_size = getActualAllocationSize(size, align...);
    trace = CurrentMemoryTracker::allocNoThrow(actual_size);
    return actual_size;
}

template <std::same_as<std::align_val_t>... TAlign>
requires DB::OptionalArgument<TAlign...>
inline ALWAYS_INLINE size_t untrackMemory(void * ptr [[maybe_unused]], AllocationTrace & trace, std::size_t size [[maybe_unused]] = 0, TAlign... align [[maybe_unused]]) noexcept
{
    std::size_t actual_size = 0;

    try
    {
#if USE_JEMALLOC

        if (ptr != nullptr) [[likely]]
        {
            if (size)
            {
                /// Sized delete: derive the size class from `size` with `je_nallocx` (a pure computation),
                /// exactly as `trackMemory` charged it, instead of the rtree lookup in `je_sallocx`.
                actual_size = getActualAllocationSize(size, align...);
                chassert(actual_size == je_sallocx(ptr, jemallocFlags(align...)));
            }
            else
            {
                /// @note It's also possible to use je_malloc_usable_size() here.
                actual_size = je_sallocx(ptr, jemallocFlags(align...));
            }
        }
#elif USE_ALT_ALLOCATOR
        /// With a known size, the same computation as on allocation, without a lookup of the pointer.
        if (size)
            actual_size = getActualAllocationSize(size, align...);
        else if (ptr != nullptr) [[likely]]
            actual_size = alt_usable_size(ptr);
#else
        if (size)
            actual_size = size;
#    if defined(_GNU_SOURCE)
        /// It's innaccurate resource free for sanitizers. malloc_usable_size() result is greater or equal to allocated size.
        else
            actual_size = malloc_usable_size(ptr);
#    elif defined(OS_DARWIN)
        else
            actual_size = malloc_size(ptr);
#    elif defined(OS_WINDOWS)
        /// `__mingw_aligned_msize` has to be told the alignment the block was allocated with.
        else if (ptr != nullptr)
        {
            if constexpr (sizeof...(TAlign) == 1)
                actual_size = DB::alignedAllocationSize(ptr, alignmentForAlignedNew(align...));
            else
                actual_size = DB::alignedAllocationSize(ptr, DB::DEFAULT_MALLOC_ALIGNMENT);
        }
#    endif
#endif
        trace = CurrentMemoryTracker::free(actual_size);
    }
    catch (...) // NOLINT(bugprone-empty-catch) Ok: operator delete must not throw
    {
    }

    return actual_size;
}

}
