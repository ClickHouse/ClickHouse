/// The entry points of snmalloc for `alt_allocator.h`. snmalloc is a header-only library: this is its only translation unit.

#include <snmalloc/snmalloc.h>

extern "C"
{

void * sn_alt_malloc(size_t size) noexcept
{
    return snmalloc::libc::malloc(size);
}

void * sn_alt_calloc(size_t nmemb, size_t size) noexcept
{
    return snmalloc::libc::calloc(nmemb, size);
}

void * sn_alt_realloc(void * ptr, size_t size) noexcept
{
    return snmalloc::libc::realloc(ptr, size);
}

int sn_alt_posix_memalign(void ** memptr, size_t alignment, size_t size) noexcept
{
    return snmalloc::libc::posix_memalign(memptr, alignment, size);
}

void * sn_alt_aligned_alloc(size_t alignment, size_t size) noexcept
{
    return snmalloc::libc::aligned_alloc(alignment, size);
}

void sn_alt_free(void * ptr) noexcept
{
    snmalloc::libc::free(ptr);
}

void sn_alt_free_sized(void * ptr, size_t size) noexcept
{
    snmalloc::libc::free_sized(ptr, size);
}

void sn_alt_free_aligned_sized(void * ptr, size_t size, size_t alignment) noexcept
{
    snmalloc::libc::free_aligned_sized(ptr, alignment, size);
}

size_t sn_alt_good_size(size_t size) noexcept
{
    return snmalloc::round_size(size);
}

size_t sn_alt_usable_size(void * ptr) noexcept
{
    return snmalloc::libc::malloc_usable_size(ptr);
}

}
