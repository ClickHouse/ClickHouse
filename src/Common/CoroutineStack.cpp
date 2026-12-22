#if !defined(OS_WINDOWS)

#include <base/defines.h>
#include <base/MemorySanitizer.h>
#include <Common/formatReadable.h>
#include <Common/CurrentMemoryTracker.h>
#include <Common/CurrentMetrics.h>
#include <Common/Exception.h>
#include <Common/ErrnoException.h>
#include <Common/memory.h>
#include <Common/ProfileEvents.h>
#include <Common/Stopwatch.h>
#include <base/getPageSize.h>
#include <sys/time.h>
#include <sys/resource.h>
#include <sys/mman.h>
#include <Common/CoroutineStack.h>

#if defined(BOOST_USE_VALGRIND)
#include <valgrind/valgrind.h>
#endif

/// Required for older Darwin builds, that lack definition of MAP_ANONYMOUS
#ifndef MAP_ANONYMOUS
#define MAP_ANONYMOUS MAP_ANON
#endif

namespace
{

/// A stack of fewer pages does not give a page away: where the pages are of 64 KiB,
/// the guard page would take a fifth of the default stack.
constexpr size_t min_pages_to_take_guard_page_from = 16;

}

namespace DB::ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
}

namespace ProfileEvents
{
    extern const Event FiberStackAllocs;
    extern const Event FiberStackAllocBytes;
    extern const Event FiberStackAllocNanoseconds;
    extern const Event FiberStackFreeNanoseconds;
}

namespace CurrentMetrics
{
    extern const Metric FiberStacks;
    extern const Metric FiberStackBytes;
}


CoroutineStack::GuardPage CoroutineStack::defaultGuardPage()
{
#ifdef DEBUG_OR_SANITIZER_BUILD
    /// The size of the stack is selected to be just enough for the tests in these builds, so the stack keeps all of it.
    return GuardPage::Additional;
#else
    /// A guard page installed with `mprotect` splits the mapping. Every coroutine adds two mappings, up to
    /// the limit `vm.max_map_count`, and takes the lock of the address space for writing twice, which was measured
    /// as a quarter of the throughput of a query to 32 shards. So release builds have the guard page only when
    /// it is installed with `MADV_GUARD_INSTALL`, which does neither (about 1% of the CPU time of such a query).
    ///
    /// It is the lowest page of the stack instead of one more page, so that the allocation stays in the same
    /// size class of the allocator: with one more page, a stack of 320 KiB takes (and is charged to the query as) 384 KiB.
    return memoryGuardIsLightweight() ? GuardPage::Lowest : GuardPage::None;
#endif
}

CoroutineStack::CoroutineStack(size_t stack_size_)
    : CoroutineStack(stack_size_, defaultGuardPage())
{
}

CoroutineStack::CoroutineStack(size_t stack_size_, GuardPage guard_page_)
    : stack_size(stack_size_)
    , page_size(getPageSize())
    , guard_page(guard_page_)
{
}

boost::context::stack_context CoroutineStack::allocate()
{
    Stopwatch watch;

    size_t num_pages = 1 + (stack_size - 1) / page_size;
    size_t guard_bytes = 0;

    if (guard_page != GuardPage::None)
    {
        guard_bytes = page_size;

        if (guard_page == GuardPage::Additional || num_pages < min_pages_to_take_guard_page_from)
            num_pages += 1;
    }

    size_t num_bytes = num_pages * page_size;
    void * data = ::aligned_alloc(page_size, num_bytes);

    if (!data)
        throw DB::ErrnoException(DB::ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Cannot allocate CoroutineStack");

    if (guard_page != GuardPage::None)
    {
        /// TODO: make reports on illegal guard page access more clear.
        /// Currently we will see segfault and almost random stacktrace.
        try
        {
            memoryGuardInstall(data, page_size);
        }
        catch (...)
        {
            ::free(data);
            throw;
        }
    }

    boost::context::stack_context sctx;
    sctx.size = num_bytes;
    sctx.sp = static_cast< char * >(data) + sctx.size;
#if defined(BOOST_USE_VALGRIND)
    sctx.valgrind_stack_id = VALGRIND_STACK_REGISTER(sctx.sp, data);
#endif

    last_allocated_bounds = {static_cast<const char *>(data) + guard_bytes, num_bytes - guard_bytes};

    ProfileEvents::increment(ProfileEvents::FiberStackAllocs);
    ProfileEvents::increment(ProfileEvents::FiberStackAllocBytes, num_bytes);
    ProfileEvents::increment(ProfileEvents::FiberStackAllocNanoseconds, watch.elapsedNanoseconds());
    CurrentMetrics::add(CurrentMetrics::FiberStacks);
    CurrentMetrics::add(CurrentMetrics::FiberStackBytes, num_bytes);

    return sctx;
}

void CoroutineStack::deallocate(boost::context::stack_context & sctx) const
{
    Stopwatch watch;

#if defined(BOOST_USE_VALGRIND)
    VALGRIND_STACK_DEREGISTER(sctx.valgrind_stack_id);
#endif
    void * data = static_cast< char * >(sctx.sp) - sctx.size;

    if (guard_page != GuardPage::None)
        memoryGuardRemove(data, page_size);

    ::free(data);

    CurrentMetrics::sub(CurrentMetrics::FiberStacks);
    CurrentMetrics::sub(CurrentMetrics::FiberStackBytes, sctx.size);
    ProfileEvents::increment(ProfileEvents::FiberStackFreeNanoseconds, watch.elapsedNanoseconds());
}

#endif
