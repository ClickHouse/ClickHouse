/// The interface of `alt_allocator.h` over fibmalloc (https://github.com/rfgplk/fibmalloc), a header-only allocator.
///
/// `ALT_ALLOCATOR_SOURCE_DIR` is the directory made by `python3 scripts/standalone.py --headers-only --prefix <dir>`
/// of fibmalloc: the headers of the `micron` library at the commit that fibmalloc pins, with fibmalloc inside them.
/// `ABCMALLOC_DISABLE` removes the weak `malloc`, `free`, ... of fibmalloc: ClickHouse defines these symbols itself.
///
/// The headers of `micron` come first and no header of the standard library is included: `micron` has its own types.

#include <fibmalloc.hpp>

#if defined(FIB_CH_STATS)
/// Counters by the binary logarithm of the size, filled by the patched fibmalloc (`patches/fibmalloc_clickhouse.py`) and by
/// this file; `bench/fibstats.py` reads them from a running server. Rows: a mapping of its own taken from the cache of the
/// thread, mapped anew, freed by its owner, freed by another thread, unmapped; `realloc` in place, `realloc` with a copy; `calloc`;
/// mapped outside the address space reservation of fibmalloc (these are also counted as mapped anew); in the bin of 2 MiB,
/// also the windows (the regions for blocks up to 256 KiB) that were mapped and unmapped.
extern "C" unsigned long fib_ch_stats[12][48];
unsigned long fib_ch_stats[12][48];

/// Also printed when the process exits normally: a line per size bin that was used.
extern "C" int dprintf(int fd, const char * format, ...);

[[gnu::destructor]] static void fibPrintStats()
{
    for (unsigned bin = 0; bin < 48; ++bin)
    {
        bool used = false;
        for (unsigned row = 0; row < 12; ++row)
            used |= fib_ch_stats[row][bin] != 0;
        if (used)
            dprintf(2, "fib_ch_stats bin %u: cached %lu mapped %lu freed_local %lu freed_remote %lu unmapped %lu"
                " realloc_kept %lu realloc_moved %lu calloc %lu outside %lu windows_mapped %lu windows_unmapped %lu\n", bin,
                fib_ch_stats[0][bin], fib_ch_stats[1][bin], fib_ch_stats[2][bin], fib_ch_stats[3][bin], fib_ch_stats[4][bin],
                fib_ch_stats[5][bin], fib_ch_stats[6][bin], fib_ch_stats[7][bin], fib_ch_stats[8][bin], fib_ch_stats[9][bin],
                fib_ch_stats[10][bin]);
    }
}
#endif
/// The patched fibmalloc defines the macro; this is for the sources as they are upstream.
#if !defined(FIB_CH_COUNT)
#define FIB_CH_COUNT(row, bin) (static_cast<void>(0))
#endif

namespace
{

/// fibmalloc returns a null pointer for a request of zero bytes; ClickHouse expects a unique pointer, as from jemalloc.
[[gnu::always_inline]] inline usize nonZero(usize size) noexcept
{
    return size ? size : 1;
}

/// An over-aligned pointer sits inside a larger block: the bytes that can be used start at the pointer.
[[gnu::always_inline]] inline usize usableSize(byte * ptr) noexcept
{
    byte * base = abc::__aligned_base_of(ptr);
    const usize block = abc::query_size(base ? base : ptr);
    const usize displacement = base ? static_cast<usize>(ptr - base) : 0;
    return block > displacement ? block - displacement : 0;
}

}

extern "C"
{

void * fib_alt_malloc(usize size) noexcept
{
    return abc::alloc(nonZero(size));
}

void * fib_alt_calloc(usize number, usize size) noexcept
{
    if (number == 0 || size == 0)
    {
        byte * res = abc::alloc(1);
        if (res)
            *res = 0;
        return res;
    }
    FIB_CH_COUNT(7, micron::log2_floor(number * size));
    return abc::calloc(number, size);
}

void * fib_alt_realloc(void * ptr, usize size) noexcept
{
    if (!ptr)
        return abc::alloc(nonZero(size));

    if (size == 0)
    {
        abc::free(ptr);
        return nullptr;
    }

#if defined(FIB_CH_REALLOC_IN_PLACE)
    /// `abc::realloc` keeps the block when the new size fits into it.
    void * res = abc::realloc(ptr, size);
    FIB_CH_COUNT(res == ptr ? 5 : 6, micron::log2_floor(size));
    return res;
#else
    FIB_CH_COUNT(6, micron::log2_floor(size));
    /// The same as the `realloc` that fibmalloc exports for C: always a new block and a copy.
    byte * old = static_cast<byte *>(ptr);
    byte * base = abc::__aligned_base_of(old);
    const usize block = abc::query_size(base ? base : old);
    const usize displacement = base ? static_cast<usize>(old - base) : 0;
    const usize old_size = block > displacement ? block - displacement : 0;

    byte * res = abc::alloc(size);
    if (!res)
        return nullptr;

    const usize copy_size = old_size < size ? old_size : size;
    if (copy_size)
        micron::memcpy(res, old, copy_size);

    abc::dealloc(base ? base : old);
    return res;
#endif
}

int fib_alt_posix_memalign(void ** res, usize alignment, usize size) noexcept
{
    if (!res || alignment < sizeof(void *) || (alignment & (alignment - 1)) != 0)
        return 22; /// EINVAL

    void * ptr = abc::aligned_balloc(alignment, nonZero(size)).ptr;
    if (!ptr)
        return 12; /// ENOMEM

    *res = ptr;
    return 0;
}

void * fib_alt_aligned_alloc(usize alignment, usize size) noexcept
{
    return abc::aligned_balloc(alignment, nonZero(size)).ptr;
}

void fib_alt_free(void * ptr) noexcept
{
    abc::free(ptr);
}

/// The sized `abc::dealloc` checks the size against the block and raises an error on a mismatch, and it does not
/// take an over-aligned pointer. `abc::free` is the path that fibmalloc itself uses for `free`.
void fib_alt_free_sized(void * ptr, usize) noexcept
{
    abc::free(ptr);
}

void fib_alt_free_aligned_sized(void * ptr, usize, usize) noexcept
{
    abc::free(ptr);
}

/// The number of bytes that a request of `size` bytes gets, like `nallocx` of jemalloc. fibmalloc has no such function,
/// so this repeats the choice of `__arena::allocate`: a slot of a size class under 4 KiB, a run of a Fibonacci number
/// of 4 KiB pages up to `__fib_direct_limit`, and a mapping of its own above it.
usize fib_alt_good_size(usize size) noexcept
{
    size = nonZero(size);

    if (size < abc::__fib_unit)
        return usize(abc::__fib_classes_by_size.entries[(size - 1) / 32].cls) * 32;

    if (size <= abc::__fib_direct_limit - abc::__fib_diagnostic)
    {
        const auto rank = abc::__fib_ranks.entries[(size + abc::__fib_diagnostic + abc::__fib_unit - 1) / abc::__fib_unit];
        return usize(abc::__fib_topology.sizes[rank]) * abc::__fib_unit - abc::__fib_diagnostic;
    }

    const usize bin = micron::log2_floor(size);
    const usize step = micron::max(abc::__system_pagesize, micron::min(abc::__sheet_align, (usize{1} << bin) / 16));
    return ((size + step - 1 + abc::__fib_diagnostic) & ~(step - 1)) - abc::__fib_diagnostic;
}

usize fib_alt_usable_size(void * ptr) noexcept
{
    if (!ptr)
        return 0;
    return usableSize(static_cast<byte *>(ptr));
}

}
