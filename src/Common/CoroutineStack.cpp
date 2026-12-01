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

#include <cstdlib>
#include <mutex>
#include <string_view>
#include <vector>

#if defined(BOOST_USE_VALGRIND)
#include <valgrind/valgrind.h>
#endif

/// Required for older Darwin builds, that lack definition of MAP_ANONYMOUS
#ifndef MAP_ANONYMOUS
#define MAP_ANONYMOUS MAP_ANON
#endif

namespace DB::ErrorCodes
{
    extern const int CANNOT_ALLOCATE_MEMORY;
    extern const int SYSTEM_ERROR;
}

#if !defined(MADV_GUARD_INSTALL)
#define MADV_GUARD_INSTALL 102
#endif

#if !defined(MADV_GUARD_REMOVE)
#define MADV_GUARD_REMOVE 103
#endif

namespace
{

/// EXPERIMENT: the way the guard page of a coroutine stack is installed is chosen at startup
/// by the environment variable CLICKHOUSE_COROUTINE_STACK_GUARD (none, madvise, mprotect),
/// so that one binary can be measured in all three modes.
enum class GuardMode : uint8_t
{
    None,
    Madvise,
    Mprotect,
    /// Stacks are kept in a process-wide pool with the guard page (MADV_GUARD_INSTALL) left installed.
    Pool,
};

GuardMode chooseGuardMode()
{
    if (const char * value = getenv("CLICKHOUSE_COROUTINE_STACK_GUARD")) // NOLINT(concurrency-mt-unsafe)
    {
        std::string_view mode(value);
        if (mode == "none")
            return GuardMode::None;
        if (mode == "madvise")
            return GuardMode::Madvise;
        if (mode == "mprotect")
            return GuardMode::Mprotect;
        if (mode == "pool")
            return GuardMode::Pool;
    }

#ifdef DEBUG_OR_SANITIZER_BUILD
    return GuardMode::Mprotect;
#else
    return GuardMode::None;
#endif
}

const GuardMode guard_mode = chooseGuardMode();

bool guardPagesEnabled()
{
    return guard_mode != GuardMode::None;
}

void installGuard(void * data, size_t size)
{
    if (guard_mode == GuardMode::Madvise || guard_mode == GuardMode::Pool)
    {
        if (0 != madvise(data, size, MADV_GUARD_INSTALL))
            throw DB::ErrnoException(DB::ErrorCodes::SYSTEM_ERROR, "Cannot madvise(MADV_GUARD_INSTALL)");
    }
    else if (guard_mode == GuardMode::Mprotect)
    {
        if (0 != mprotect(data, size, PROT_NONE))
            throw DB::ErrnoException(DB::ErrorCodes::SYSTEM_ERROR, "Cannot mprotect(PROT_NONE)");
    }
}

void removeGuard(void * data, size_t size)
{
    if (guard_mode == GuardMode::Madvise || guard_mode == GuardMode::Pool)
    {
        if (0 != madvise(data, size, MADV_GUARD_REMOVE))
            throw DB::ErrnoException(DB::ErrorCodes::SYSTEM_ERROR, "Cannot madvise(MADV_GUARD_REMOVE)");
    }
    else if (guard_mode == GuardMode::Mprotect)
    {
        if (0 != mprotect(data, size, PROT_READ | PROT_WRITE))
            throw DB::ErrnoException(DB::ErrorCodes::SYSTEM_ERROR, "Cannot mprotect(PROT_READ | PROT_WRITE)");
    }
}

/// EXPERIMENT: a process-wide pool of stacks of one size, whose guard pages stay installed.
/// A coroutine is often created in one thread and destroyed in another, so the pool is not per thread.
class GuardedStackPool
{
public:
    static GuardedStackPool & instance()
    {
        static GuardedStackPool pool;
        return pool;
    }

    void * tryPop(size_t num_bytes)
    {
        std::lock_guard lock(mutex);
        if (stacks.empty() || num_bytes != stack_bytes)
            return nullptr;
        void * data = stacks.back();
        stacks.pop_back();
        return data;
    }

    bool tryPush(void * data, size_t num_bytes)
    {
        std::lock_guard lock(mutex);
        if (stacks.size() >= max_stacks)
            return false;
        if (stacks.empty() && stack_bytes == 0)
            stack_bytes = num_bytes;
        if (num_bytes != stack_bytes)
            return false;
        stacks.push_back(data);
        return true;
    }

private:
    static constexpr size_t max_stacks = 1024;

    std::mutex mutex;
    std::vector<void *> stacks;
    size_t stack_bytes = 0;
};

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


CoroutineStack::CoroutineStack(size_t stack_size_)
    : stack_size(stack_size_)
    , page_size(getPageSize())
{
}

boost::context::stack_context CoroutineStack::allocate()
{
    Stopwatch watch;

    size_t num_pages = 1 + (stack_size - 1) / page_size;
    size_t guard_bytes = 0;

    if (guardPagesEnabled())
    {
        /// Add one page at bottom that will be used as guard-page
        num_pages += 1;
        guard_bytes = page_size;
    }

    size_t num_bytes = num_pages * page_size;
    void * data = guard_mode == GuardMode::Pool ? GuardedStackPool::instance().tryPop(num_bytes) : nullptr;
    const bool from_pool = data != nullptr;

    if (!data)
        data = ::aligned_alloc(page_size, num_bytes);

    if (!data)
        throw DB::ErrnoException(DB::ErrorCodes::CANNOT_ALLOCATE_MEMORY, "Cannot allocate CoroutineStack");

    if (guardPagesEnabled() && !from_pool)
    {
        /// TODO: make reports on illegal guard page access more clear.
        /// Currently we will see segfault and almost random stacktrace.
        try
        {
            installGuard(data, page_size);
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

    if (guard_mode != GuardMode::Pool || !GuardedStackPool::instance().tryPush(data, sctx.size))
    {
        if (guardPagesEnabled())
            removeGuard(data, page_size);

        ::free(data);
    }

    CurrentMetrics::sub(CurrentMetrics::FiberStacks);
    CurrentMetrics::sub(CurrentMetrics::FiberStackBytes, sctx.size);
    ProfileEvents::increment(ProfileEvents::FiberStackFreeNanoseconds, watch.elapsedNanoseconds());
}
