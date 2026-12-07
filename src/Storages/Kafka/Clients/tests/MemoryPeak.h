#pragma once

#include <Common/CurrentMemoryTracker.h>
#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <base/types.h>

#include <exception>
#include <thread>
#include <tuple>
#include <utility>

namespace DB::ErrorCodes
{
    extern const int MEMORY_LIMIT_EXCEEDED;
}

namespace DB::Kafka::Tests
{

/// The peak of the memory that `function` allocates, in bytes.
///
/// For the tests of what a malformed answer of a broker makes the client allocate: such an allocation is
/// released before the exception gets to the test, so only the peak shows it. The function runs in a
/// thread of its own, with a memory tracker of its own, so the rest of the tests does not get into the peak.
template <typename F>
Int64 peakMemoryOf(F && function)
{
    MemoryTracker tracker(&total_memory_tracker, VariableContext::Process, false);
    std::thread([&]
    {
        ThreadStatus thread_status;
        thread_status.memory_tracker.setParent(&tracker);
        /// Every allocation is accounted at once.
        thread_status.untracked_memory_limit = 0;
        std::forward<F>(function)();
    }).join();
    return tracker.getPeak();
}

/// What a limit of the memory does to a function, see `runUnderMemoryLimit`.
struct LimitedRun
{
    /// The limit has refused an allocation of the function.
    bool is_refused = false;
    /// The peak of the memory of the function. What a container `*WithMemoryTracking` asks for above the
    /// limit is refused and is not in the peak. What the other containers allocate is only counted: a peak
    /// above the limit shows such an allocation, also when something has been refused after it.
    Int64 peak = 0;
};

/// Runs `function` under a limit of the memory of `limit` bytes.
///
/// The limit is like the one of a query: the containers `*WithMemoryTracking` check it, and what the other
/// containers allocate is only counted. The function runs in a thread of its own, as in `peakMemoryOf`.
/// An exception of it that is not about the limit is thrown to the caller.
template <typename F>
LimitedRun runUnderMemoryLimit(Int64 limit, F && function)
{
    MemoryTracker tracker(&total_memory_tracker, VariableContext::Process, false);
    tracker.setHardLimit(limit);
    std::exception_ptr exception;
    std::thread([&]
    {
        ThreadStatus thread_status;
        thread_status.memory_tracker.setParent(&tracker);
        thread_status.untracked_memory_limit = 0;
        try
        {
            std::forward<F>(function)();
        }
        catch (...)
        {
            exception = std::current_exception();
        }
    }).join();

    LimitedRun run;
    run.peak = tracker.getPeak();
    if (!exception)
        return run;
    try
    {
        std::rethrow_exception(exception);
    }
    catch (const DB::Exception & e)
    {
        if (e.code() != ErrorCodes::MEMORY_LIMIT_EXCEEDED)
            throw;
    }
    run.is_refused = true;
    return run;
}

/// The memory of the current thread that something else has taken: `size` bytes are counted, in the way
/// that a limit does not refuse, until the object is destroyed.
///
/// This is what an allocation of a container without memory tracking does to the tracker. Nothing is
/// allocated here, because such an allocation is not counted in every build: in the builds with sanitizers
/// the tracker sees nothing of what `operator new` allocates (the tests of the interception of allocations,
/// `gtest_allocation_interceptors.cpp`, are not built there either), so a test that takes the memory with
/// a `String` takes none there.
class TakenMemory
{
public:
    explicit TakenMemory(Int64 size_) : size(size_) { std::ignore = CurrentMemoryTracker::allocNoThrow(size); }
    ~TakenMemory() { std::ignore = CurrentMemoryTracker::free(size); }

    TakenMemory(const TakenMemory &) = delete;
    TakenMemory & operator=(const TakenMemory &) = delete;

private:
    const Int64 size;
};

/// Whether a limit of the memory of `limit` bytes refuses what `function` allocates.
template <typename F>
bool memoryLimitRefuses(Int64 limit, F && function)
{
    return runUnderMemoryLimit(limit, std::forward<F>(function)).is_refused;
}

}
