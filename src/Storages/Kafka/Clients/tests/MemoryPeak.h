#pragma once

#include <Common/Exception.h>
#include <Common/MemoryTracker.h>
#include <Common/ThreadStatus.h>
#include <base/types.h>

#include <exception>
#include <thread>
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

/// Whether a limit of the memory of `limit` bytes refuses what `function` allocates.
///
/// The limit is like the one of a query: the containers `*WithMemoryTracking` check it, and what the other
/// containers allocate is only counted. The function runs in a thread of its own, as in `peakMemoryOf`.
/// An exception of it that is not about the limit is thrown to the caller.
template <typename F>
bool memoryLimitRefuses(Int64 limit, F && function)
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
    if (!exception)
        return false;
    try
    {
        std::rethrow_exception(exception);
    }
    catch (const DB::Exception & e)
    {
        if (e.code() != ErrorCodes::MEMORY_LIMIT_EXCEEDED)
            throw;
    }
    return true;
}

}
