#pragma once

/// A uniform interface to an allocator other than jemalloc. For benchmarks only.
///
/// The allocator is chosen at configure time with `-DENABLE_JEMALLOC=0 -DALT_ALLOCATOR=<name>`.
/// The functions are called directly (no extra indirection), in the same way as the `je_*` functions of jemalloc.

#include <stddef.h>

#if defined(ALT_ALLOCATOR_MIMALLOC)

#include <mimalloc.h>

#define alt_malloc(size) mi_malloc(size)
#define alt_calloc(nmemb, size) mi_calloc(nmemb, size)
#define alt_realloc(ptr, size) mi_realloc(ptr, size)
#define alt_posix_memalign(memptr, alignment, size) mi_posix_memalign(memptr, alignment, size)
#define alt_aligned_alloc(alignment, size) mi_aligned_alloc(alignment, size)
#define alt_free mi_free
#define alt_free_sized(ptr, size) mi_free_sized(ptr, size)
#define alt_free_aligned_sized(ptr, size, alignment) mi_free_sized_aligned(ptr, size, alignment)
#define alt_good_size(size) mi_good_size(size)
#define alt_usable_size(ptr) mi_usable_size(ptr)

#elif defined(ALT_ALLOCATOR_TCMALLOC)

extern "C"
{
void * TCMallocInternalMalloc(size_t size) noexcept;
void TCMallocInternalFree(void * ptr) noexcept;
void TCMallocInternalFreeSized(void * ptr, size_t size) noexcept;
void TCMallocInternalFreeAlignedSized(void * ptr, size_t align, size_t size) noexcept;
void * TCMallocInternalRealloc(void * ptr, size_t size) noexcept;
void * TCMallocInternalCalloc(size_t n, size_t size) noexcept;
void * TCMallocInternalAlignedAlloc(size_t align, size_t size) noexcept;
int TCMallocInternalPosixMemalign(void ** ptr, size_t align, size_t size) noexcept;
size_t TCMallocInternalMallocSize(void * ptr) noexcept;
size_t nallocx(size_t size, int flags) noexcept;
}

#define alt_malloc(size) TCMallocInternalMalloc(size)
#define alt_calloc(nmemb, size) TCMallocInternalCalloc(nmemb, size)
#define alt_realloc(ptr, size) TCMallocInternalRealloc(ptr, size)
#define alt_posix_memalign(memptr, alignment, size) TCMallocInternalPosixMemalign(memptr, alignment, size)
#define alt_aligned_alloc(alignment, size) TCMallocInternalAlignedAlloc(alignment, size)
#define alt_free TCMallocInternalFree
#define alt_free_sized(ptr, size) TCMallocInternalFreeSized(ptr, size)
#define alt_free_aligned_sized(ptr, size, alignment) TCMallocInternalFreeAlignedSized(ptr, alignment, size)
#define alt_good_size(size) nallocx(size, 0)
#define alt_usable_size(ptr) TCMallocInternalMallocSize(ptr)

#elif defined(ALT_ALLOCATOR_SNMALLOC)

/// Implemented in `snmalloc_shim.cpp` on top of the header-only library.
extern "C"
{
void * sn_alt_malloc(size_t size) noexcept;
void * sn_alt_calloc(size_t nmemb, size_t size) noexcept;
void * sn_alt_realloc(void * ptr, size_t size) noexcept;
int sn_alt_posix_memalign(void ** memptr, size_t alignment, size_t size) noexcept;
void * sn_alt_aligned_alloc(size_t alignment, size_t size) noexcept;
void sn_alt_free(void * ptr) noexcept;
void sn_alt_free_sized(void * ptr, size_t size) noexcept;
void sn_alt_free_aligned_sized(void * ptr, size_t size, size_t alignment) noexcept;
size_t sn_alt_good_size(size_t size) noexcept;
size_t sn_alt_usable_size(void * ptr) noexcept;
}

#define alt_malloc(size) sn_alt_malloc(size)
#define alt_calloc(nmemb, size) sn_alt_calloc(nmemb, size)
#define alt_realloc(ptr, size) sn_alt_realloc(ptr, size)
#define alt_posix_memalign(memptr, alignment, size) sn_alt_posix_memalign(memptr, alignment, size)
#define alt_aligned_alloc(alignment, size) sn_alt_aligned_alloc(alignment, size)
#define alt_free sn_alt_free
#define alt_free_sized(ptr, size) sn_alt_free_sized(ptr, size)
#define alt_free_aligned_sized(ptr, size, alignment) sn_alt_free_aligned_sized(ptr, size, alignment)
#define alt_good_size(size) sn_alt_good_size(size)
#define alt_usable_size(ptr) sn_alt_usable_size(ptr)

#elif defined(ALT_ALLOCATOR_RPMALLOC)

#include <rpmalloc.h>

/// rpmalloc has neither a sized free nor a function that returns the size class of a request.
#define alt_malloc(size) rpmalloc(size)
#define alt_calloc(nmemb, size) rpcalloc(nmemb, size)
#define alt_realloc(ptr, size) rprealloc(ptr, size)
#define alt_posix_memalign(memptr, alignment, size) rpposix_memalign(memptr, alignment, size)
#define alt_aligned_alloc(alignment, size) rpaligned_alloc(alignment, size)
#define alt_free rpfree
#define alt_free_sized(ptr, size) (static_cast<void>(size), rpfree(ptr))
#define alt_free_aligned_sized(ptr, size, alignment) (static_cast<void>(size), static_cast<void>(alignment), rpfree(ptr))
#define alt_good_size(size) (size)
#define alt_usable_size(ptr) rpmalloc_usable_size(ptr)

#elif defined(ALT_ALLOCATOR_FIBMALLOC)

/// fibmalloc is a C++23 header-only library with its own basic types: its interface is in `fibmalloc_shim.cpp`.
extern "C"
{
void * fib_alt_malloc(size_t size) noexcept;
void * fib_alt_calloc(size_t nmemb, size_t size) noexcept;
void * fib_alt_realloc(void * ptr, size_t size) noexcept;
int fib_alt_posix_memalign(void ** memptr, size_t alignment, size_t size) noexcept;
void * fib_alt_aligned_alloc(size_t alignment, size_t size) noexcept;
void fib_alt_free(void * ptr) noexcept;
void fib_alt_free_sized(void * ptr, size_t size) noexcept;
void fib_alt_free_aligned_sized(void * ptr, size_t size, size_t alignment) noexcept;
size_t fib_alt_good_size(size_t size) noexcept;
size_t fib_alt_usable_size(void * ptr) noexcept;
}

#define alt_malloc(size) fib_alt_malloc(size)
#define alt_calloc(nmemb, size) fib_alt_calloc(nmemb, size)
#define alt_realloc(ptr, size) fib_alt_realloc(ptr, size)
#define alt_posix_memalign(memptr, alignment, size) fib_alt_posix_memalign(memptr, alignment, size)
#define alt_aligned_alloc(alignment, size) fib_alt_aligned_alloc(alignment, size)
#define alt_free fib_alt_free
#define alt_free_sized(ptr, size) fib_alt_free_sized(ptr, size)
#define alt_free_aligned_sized(ptr, size, alignment) fib_alt_free_aligned_sized(ptr, size, alignment)
#define alt_good_size(size) fib_alt_good_size(size)
#define alt_usable_size(ptr) fib_alt_usable_size(ptr)

#else
#error "Unknown alternative allocator"
#endif
